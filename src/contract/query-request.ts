import type {
  QueryCaller,
  QueryOutcome,
  QueryRequest,
  QuerySource,
  StoreRuntime,
} from "./runtime.ts";
import { __internal as reactiveInternal } from "../reactive.ts";
import { addSignalAbortWithDefaultReason } from "../utils.ts";
import { Fault } from "../fault.ts";
import { AbortError, assertStoreOpen, reportContinuationError } from "./faults.ts";
import {
  isCurrentRequest,
  createCaller,
  asWindow,
  writeAllStatuses,
  writeElapsedStatuses,
} from "./status.ts";
import { interact, scheduleSweep, touch, updateCollectionCandidate } from "./collection.ts";
import { issue, nextGeneration, recordLanding, retirePredictions } from "./store-state.ts";
import { noteTransferChange, registerTransferWork } from "./query-policy.ts";
import {
  beginQueryProgress,
  completeQueryProgress,
  failQueryProgress,
  interruptQueryProgress,
  reportQueryProgress,
} from "./query-progress.ts";

import { beginBindingAddress, changeBoundAddress, endBindingAddress } from "./registry.ts";
import {
  beginPhysicalWork,
  canReplacePhysicalCarrier,
  createPhysicalCompletion,
  finishPhysicalWork,
  normalizePhysicalPromise,
  physicalCleanup,
} from "./retirement.ts";

const MAX_TIMER_DELAY_MS = 2_147_483_647;
const nativeApply = Reflect.apply;

/** @internal Authority that applies only until one query acquisition is admitted. */
interface QueryAdmissionAuthority {
  assertCurrent(): void;
  admitted(): void;
}

function bindingContextClosed<T>(runtime: StoreRuntime<T>): boolean {
  return runtime.binding?.context.disposed === true;
}

export function finishRequest<T>(runtime: StoreRuntime<T>, request: QueryRequest): boolean {
  if (request.settled) return false;
  noteTransferChange(runtime);
  request.settled = true;
  changeBoundAddress(runtime);
  let cleanupFailed = false;
  let cleanupError: unknown;

  for (const remove of [request.removeCallerAbort, request.removeRequestAbort]) {
    if (remove === undefined) continue;

    try {
      remove();
    } catch (error) {
      if (!cleanupFailed) cleanupError = error;
      cleanupFailed = true;
    }
  }

  request.removeRequestAbort = undefined;
  runtime.graph.__runtime.activeControllers.delete(request.controller);
  runtime.requests.delete(request);
  updateCollectionCandidate(runtime);
  const current =
    !request.superseded &&
    request.generation === runtime.generation &&
    request.resetEpoch === runtime.graph.__runtime.resetEpoch;

  if (current) runtime.lastSettledAt = Date.now();
  if (cleanupFailed) throw cleanupError;
  return current;
}

function reportRequestOutcome(
  request: QueryRequest,
  outcome: { readonly ok: true } | { readonly ok: false; readonly error: unknown },
): void {
  if (request.outcomeReported) return;
  request.outcomeReported = true;
  request.resolveOutcome(outcome);
}

function retireUndispatchedRequest<T>(runtime: StoreRuntime<T>, request: QueryRequest): void {
  if (request.settled) return;
  const state = runtime.graph.__runtime;
  const signal = request.controller.signal;
  const reason =
    state.disposed || runtime.disposed || bindingContextClosed(runtime)
      ? new Fault("disposed", [String(runtime.key)])
      : signal.aborted
        ? signal.reason
        : new AbortError("Query request was superseded before dispatch.");

  request.superseded = true;
  reportRequestOutcome(request, { ok: false, error: reason });

  try {
    finishRequest(runtime, request);
  } catch (cleanupError) {
    reportContinuationError(state, cleanupError);
  } finally {
    if (runtime.activeRequest === request) {
      noteTransferChange(runtime);
      runtime.activeRequest = undefined;
    }

    scheduleSweep(state);
  }
}

function mayPublishSettledProgress<T>(runtime: StoreRuntime<T>, request: QueryRequest): boolean {
  const state = runtime.graph.__runtime;

  return (
    request.settled &&
    runtime.activeRequest === request &&
    !request.superseded &&
    request.generation === runtime.generation &&
    request.resetEpoch === state.resetEpoch &&
    request.incarnation === runtime.incarnation &&
    !runtime.disposed &&
    !state.disposed &&
    runtime.binding?.context.disposed !== true
  );
}

export function settleQuerySuccess<T>(
  runtime: StoreRuntime<T>,
  request: QueryRequest,
  value: T,
): void {
  reportRequestOutcome(request, { ok: true });
  const state = runtime.graph.__runtime;
  let current: boolean;

  try {
    current = finishRequest(runtime, request);
  } catch (finishError) {
    try {
      if (mayPublishSettledProgress(runtime, request)) completeQueryProgress(runtime, request);
    } catch (progressError) {
      reportContinuationError(state, progressError);
    }

    throw finishError;
  }

  const wasActive = runtime.activeRequest === request;

  if (wasActive) {
    noteTransferChange(runtime);
    runtime.activeRequest = undefined;
  }

  if (!current || runtime.disposed || !wasActive) {
    scheduleSweep(runtime.graph.__runtime);
    return;
  }

  if (runtime.recoveryDisarmed) noteTransferChange(runtime);
  runtime.recoveryDisarmed = false;

  try {
    reactiveInternal.batch(() => {
      retirePredictions(runtime, request.predictionIds);
      recordLanding(runtime, value, request.generation);
    });
  } catch (error) {
    if (!runtime.disposed && request.resetEpoch === state.resetEpoch)
      reportContinuationError(state, error);
  }

  completeQueryProgress(runtime, request);

  if (!runtime.disposed && request.resetEpoch === state.resetEpoch) {
    try {
      armStoreTimer(runtime);
    } catch (error) {
      if (!runtime.disposed && request.resetEpoch === state.resetEpoch)
        reportContinuationError(state, error);
    }
  }
}

export function settleQueryFailure<T>(
  runtime: StoreRuntime<T>,
  request: QueryRequest,
  reason: unknown,
): void {
  reportRequestOutcome(request, { ok: false, error: reason });
  const state = runtime.graph.__runtime;
  let current: boolean;

  try {
    current = finishRequest(runtime, request);
  } catch (finishError) {
    try {
      if (mayPublishSettledProgress(runtime, request)) {
        if (request.controller.signal.aborted) interruptQueryProgress(runtime, request, reason);
        else failQueryProgress(runtime, request, reason);
      }
    } catch (progressError) {
      reportContinuationError(state, progressError);
    }

    throw finishError;
  }

  const wasActive = runtime.activeRequest === request;

  if (wasActive) {
    noteTransferChange(runtime);
    runtime.activeRequest = undefined;
  }

  if (!current || runtime.disposed || !wasActive) {
    scheduleSweep(runtime.graph.__runtime);
    return;
  }

  if (runtime.recoveryDisarmed !== request.automaticRecovery) noteTransferChange(runtime);
  runtime.recoveryDisarmed = request.automaticRecovery;

  try {
    noteTransferChange(runtime);
    reactiveInternal.batch(() => {
      runtime.failing = true;
      runtime.invalidated = true;
      runtime.errorCell.set(reason);

      if (request.controller.signal.aborted) interruptQueryProgress(runtime, request, reason);
      else failQueryProgress(runtime, request, reason);

      touch(runtime);
      writeAllStatuses(runtime);
    });
  } catch (error) {
    if (!runtime.disposed && request.resetEpoch === state.resetEpoch)
      reportContinuationError(state, error);
  }

  if (runtime.disposed || request.resetEpoch !== state.resetEpoch) return;

  if (request.automaticRecovery)
    reportContinuationError(
      state,
      new Fault("contract", [runtime.key as string, "automatic query recovery exhausted"]),
    );

  if (!runtime.disposed && request.resetEpoch === state.resetEpoch) {
    try {
      armStoreTimer(runtime);
    } catch (error) {
      if (!runtime.disposed && request.resetEpoch === state.resetEpoch)
        reportContinuationError(state, error);
    }
  }
}

export function startQuery<T>(
  runtime: StoreRuntime<T>,
  caller: QueryCaller<T>,
  force: boolean,
  abortSignal?: AbortSignal,
  automaticRecovery = false,
  expectedIncarnation?: object,
  authority?: QueryAdmissionAuthority,
): Promise<void> {
  return (
    startQueryRequest(
      runtime,
      caller,
      force,
      abortSignal,
      automaticRecovery,
      expectedIncarnation,
      authority,
    )?.promise ?? Promise.resolve()
  );
}

export function startQueryRequest<T>(
  runtime: StoreRuntime<T>,
  caller: QueryCaller<T>,
  force: boolean,
  abortSignal?: AbortSignal,
  automaticRecovery = false,
  expectedIncarnation?: object,
  authority?: QueryAdmissionAuthority,
): QueryRequest | undefined {
  assertStoreOpen(runtime);
  reactiveInternal.assertWritesAllowed(runtime.committed);
  const state = runtime.graph.__runtime;
  let expectedGeneration = runtime.generation;
  const entryIncarnation =
    runtime.binding === undefined ? undefined : (expectedIncarnation ?? runtime.incarnation);

  if (entryIncarnation !== undefined && runtime.incarnation !== entryIncarnation) return undefined;

  if ((force || isCurrentRequest(runtime) === undefined) && (force || !runtime.recoveryDisarmed))
    nextGeneration(runtime.generation);

  const owner = runtime.binding?.context.retirement ?? state.retirement;
  const acquisition = beginPhysicalWork(owner, "acquisition");
  let admission: object | undefined;

  try {
    const resetEpoch = state.resetEpoch;

    admission = beginBindingAddress(runtime.binding, String(runtime.key));
    // Effects supply their ticket before interaction can collect or replace the entry.
    interact(state);
    authority?.assertCurrent();

    if (runtime.binding !== undefined) {
      assertStoreOpen(runtime);

      if (
        state.resetEpoch !== resetEpoch ||
        (entryIncarnation !== undefined && runtime.incarnation !== entryIncarnation)
      )
        return undefined;
    }

    if (!force) {
      const existing = isCurrentRequest(runtime);

      if (existing != null) {
        if (runtime.refreshOnActivation) noteTransferChange(runtime);
        runtime.refreshOnActivation = false;

        if (authority !== undefined) {
          authority.assertCurrent();
          const current = isCurrentRequest(runtime);

          if (current === undefined)
            throw new AbortError("Query acquisition lost its current request.");

          authority.admitted();
          return current;
        }

        return existing;
      }
    }

    if (authority !== undefined && runtime.generation !== expectedGeneration)
      throw new AbortError("Query acquisition lost its generation.");

    if (!force && runtime.recoveryDisarmed) return undefined;
    if (runtime.refreshOnActivation) noteTransferChange(runtime);
    runtime.refreshOnActivation = false;

    if (authority !== undefined) {
      authority.assertCurrent();
      const existing = isCurrentRequest(runtime);

      if (existing !== undefined) {
        authority.admitted();
        return existing;
      }

      if (runtime.generation !== expectedGeneration)
        throw new AbortError("Query acquisition lost its generation.");

      if (!force && runtime.recoveryDisarmed) return undefined;
    }

    if (force) {
      if (runtime.recoveryDisarmed) noteTransferChange(runtime);
      runtime.recoveryDisarmed = false;
    }

    if (runtime.activeRequest != null && !runtime.activeRequest.settled) {
      const predecessor = runtime.activeRequest;

      noteTransferChange(runtime);
      predecessor.superseded = true;
      predecessor.controller.abort();
      interruptQueryProgress(runtime, predecessor, predecessor.controller.signal.reason);
      if (state.resetEpoch !== resetEpoch || state.disposed) return undefined;

      if (runtime.binding !== undefined) {
        assertStoreOpen(runtime);

        if (entryIncarnation !== undefined && runtime.incarnation !== entryIncarnation)
          return undefined;
      }
    }

    if (authority !== undefined) {
      authority.assertCurrent();
      const existing = isCurrentRequest(runtime);

      if (existing !== undefined) {
        authority.admitted();
        return existing;
      }

      if (runtime.generation !== expectedGeneration)
        throw new AbortError("Query acquisition lost its generation.");

      if (!force && runtime.recoveryDisarmed) return undefined;
    }

    nextGeneration(runtime.generation);

    if (runtime.timer != null) {
      clearTimeout(runtime.timer);
      runtime.timer = undefined;
    }

    if (runtime.binding !== undefined) {
      assertStoreOpen(runtime);
      if (state.resetEpoch !== resetEpoch) return undefined;
    }

    let incarnation = runtime.incarnation;

    if (incarnation === undefined) {
      noteTransferChange(runtime);
      incarnation = runtime.incarnation = {};
    }

    const controller = new AbortController();
    const unlinkCallerAbort = addSignalAbortWithDefaultReason(
      abortSignal,
      controller,
      (remove) => physicalCleanup(owner, remove),
      () =>
        !state.disposed &&
        !runtime.disposed &&
        runtime.binding?.context.disposed !== true &&
        state.resetEpoch === resetEpoch &&
        runtime.incarnation === incarnation,
    );
    const removeCallerAbort = (): void => physicalCleanup(owner, unlinkCallerAbort);
    let callerUnlinked = false;
    const releaseUnadmittedCaller = (): void => {
      if (callerUnlinked) return;
      callerUnlinked = true;
      removeCallerAbort();
    };
    const refuseUnadmitted = (cause: unknown): never => {
      try {
        releaseUnadmittedCaller();
      } catch (cleanup) {
        throw new AggregateError([cause, cleanup], "Query acquisition and signal cleanup failed");
      }

      throw cause;
    };
    const releaseAndRecheck = (): void => {
      let cleanupFailed = false;
      let cleanupCause: unknown;

      try {
        releaseUnadmittedCaller();
      } catch (cause) {
        cleanupFailed = true;
        cleanupCause = cause;
      }

      try {
        authority!.assertCurrent();
      } catch (cause) {
        if (cleanupFailed)
          throw new AggregateError(
            [cause, cleanupCause],
            "Query acquisition and signal cleanup failed",
          );

        throw cause;
      }

      if (cleanupFailed) throw cleanupCause;
    };
    const disarmed = "disarmed" as const;
    const checkAuthorityOrJoin = (): QueryRequest | typeof disarmed | undefined => {
      if (authority === undefined) return undefined;
      authority.assertCurrent();
      const existing = isCurrentRequest(runtime);

      if (existing === undefined) {
        if (runtime.generation !== expectedGeneration)
          throw new AbortError("Query acquisition lost its generation.");

        if (!force && runtime.recoveryDisarmed) {
          releaseAndRecheck();
          const current = isCurrentRequest(runtime);

          if (current !== undefined) {
            authority.admitted();
            return current;
          }

          if (!runtime.recoveryDisarmed || runtime.generation !== expectedGeneration)
            throw new AbortError("Query acquisition changed during signal cleanup.");

          return disarmed;
        }

        return undefined;
      }

      releaseAndRecheck();
      const current = isCurrentRequest(runtime);

      if (current === undefined)
        throw new AbortError("Query acquisition lost its current request.");

      authority.admitted();
      return current;
    };

    if (authority !== undefined) {
      try {
        const existing = checkAuthorityOrJoin();

        if (existing === disarmed) return undefined;
        if (existing !== undefined) return existing;
      } catch (cause) {
        refuseUnadmitted(cause);
      }
    }

    if (
      runtime.disposed ||
      state.disposed ||
      runtime.binding?.context.disposed === true ||
      state.resetEpoch !== resetEpoch ||
      runtime.incarnation !== incarnation
    ) {
      try {
        removeCallerAbort();
      } catch (error) {
        if (runtime.binding !== undefined) assertStoreOpen(runtime);
        throw error;
      }

      if (runtime.binding !== undefined) assertStoreOpen(runtime);
      return undefined;
    }

    let generation: number;

    try {
      generation = issue(runtime);
      expectedGeneration = generation;
    } catch (error) {
      if (authority !== undefined) refuseUnadmitted(error);

      try {
        releaseUnadmittedCaller();
      } catch (cleanupError) {
        reportContinuationError(state, cleanupError);
      }

      throw error;
    }

    if (authority !== undefined) {
      try {
        const existing = checkAuthorityOrJoin();

        if (existing === disarmed) return undefined;
        if (existing !== undefined) return existing;

        if (runtime.generation !== generation)
          throw new AbortError("Query acquisition lost its generation.");
      } catch (cause) {
        refuseUnadmitted(cause);
      }
    }

    const source: QuerySource<T> = { query: caller.query, input: caller.input };

    noteTransferChange(runtime);
    let resolveOutcome!: QueryRequest["resolveOutcome"];
    const outcome = new Promise<QueryOutcome>((resolve) => {
      resolveOutcome = resolve;
    });
    const request: QueryRequest = {
      controller,
      generation,
      resetEpoch,
      incarnation,
      progressIdentity: Object.freeze({}),
      automaticRecovery,
      predictionIds: reactiveInternal
        .signalValue(runtime.predictionStack)
        .filter((prediction) => prediction.succeeded && !prediction.dead)
        .map((prediction) => prediction.id),
      promise: Promise.resolve(),
      outcome,
      resolveOutcome,
      outcomeReported: false,
      callerAbortSignal: abortSignal,
      removeCallerAbort,
      settled: false,
      superseded: false,
    };

    noteTransferChange(runtime);

    if (authority !== undefined) {
      try {
        const existing = checkAuthorityOrJoin();

        if (existing === disarmed) return undefined;
        if (existing !== undefined) return existing;

        if (runtime.generation !== generation)
          throw new AbortError("Query acquisition lost its generation.");

        authority.admitted();
      } catch (cause) {
        refuseUnadmitted(cause);
      }
    }

    runtime.source = source;
    runtime.requests.add(request);
    updateCollectionCandidate(runtime);
    const predecessor = runtime.activeRequest;

    if (
      state.resetOperation?.epoch === resetEpoch &&
      predecessor !== undefined &&
      !predecessor.settled &&
      !predecessor.outcomeReported &&
      predecessor.resetEpoch === resetEpoch
    ) {
      predecessor.outcomeReported = true;
      void outcome.then((result) => predecessor.resolveOutcome(result));
    }

    noteTransferChange(runtime);
    runtime.activeRequest = request;
    state.activeControllers.add(controller);
    let setupError: unknown;
    let setupFailed = false;

    try {
      reactiveInternal.batch(() => {
        beginQueryProgress(runtime, request);
        runtime.failing = false;
        runtime.errorCell.set(undefined);
        touch(runtime);
        writeAllStatuses(runtime);
      });
    } catch (error) {
      setupError = error;
      setupFailed = true;
    }

    if (
      state.resetEpoch !== resetEpoch ||
      state.disposed ||
      runtime.disposed ||
      bindingContextClosed(runtime)
    ) {
      retireUndispatchedRequest(runtime, request);
      if (setupFailed) reportContinuationError(state, setupError);
      return request;
    }

    const onRequestAbort = (): void => {
      if (
        !request.superseded &&
        !request.settled &&
        runtime.activeRequest === request &&
        request.generation === runtime.generation &&
        request.resetEpoch === state.resetEpoch &&
        !runtime.disposed
      )
        settleQueryFailure(runtime, request, controller.signal.reason);
    };

    request.removeRequestAbort = () =>
      physicalCleanup(owner, () => controller.signal.removeEventListener("abort", onRequestAbort));

    try {
      controller.signal.addEventListener("abort", onRequestAbort, { once: true });
    } catch (error) {
      try {
        finishRequest(runtime, request);
      } catch (cleanupError) {
        reportContinuationError(state, cleanupError);
      }

      throw error;
    }

    if (controller.signal.aborted) onRequestAbort();

    if (
      request.resetEpoch !== state.resetEpoch ||
      runtime.disposed ||
      bindingContextClosed(runtime)
    ) {
      retireUndispatchedRequest(runtime, request);
      return request;
    }

    const original = beginPhysicalWork(owner, "query");

    registerTransferWork(runtime, original);
    registerTransferWork(request, original);
    let fetched: unknown;
    let fetchedReturned = false;
    let acknowledged = true;
    let result: Promise<T>;

    try {
      const options = {
        abortSignal: controller.signal,
        graph: state.graph.id,
        key: runtime.key,
        reportProgress: (value: unknown) => reportQueryProgress(runtime, request, value),
      };
      const settledBeforeFetchRead = request.settled;
      const activeBeforeFetchRead = runtime.activeRequest;
      const fetch = caller.query.fetch;

      if (
        state.disposed ||
        runtime.disposed ||
        bindingContextClosed(runtime) ||
        runtime.incarnation !== incarnation ||
        runtime.activeRequest !== activeBeforeFetchRead ||
        request.settled !== settledBeforeFetchRead ||
        (settledBeforeFetchRead
          ? !controller.signal.aborted || activeBeforeFetchRead !== undefined
          : activeBeforeFetchRead !== request) ||
        request.superseded ||
        request.generation !== runtime.generation ||
        request.resetEpoch !== state.resetEpoch
      ) {
        try {
          retireUndispatchedRequest(runtime, request);
        } finally {
          finishPhysicalWork(original);
        }

        return request;
      }

      fetched = nativeApply(fetch, caller.query, [caller.input, options]);
      fetchedReturned = true;
      original.original = fetched;
      result = normalizePhysicalPromise(fetched as T | PromiseLike<T>);
    } catch (error) {
      if (
        fetchedReturned &&
        fetched !== null &&
        (typeof fetched === "object" || typeof fetched === "function")
      )
        acknowledged = false;

      const rejected = createPhysicalCompletion<T>();

      rejected.reject(error);
      result = rejected.promise;
    }

    try {
      const observer = result.then;

      if (!canReplacePhysicalCarrier(result, observer)) acknowledged = false;
      request.promise = nativeApply(observer, result, [
        (value: T) => {
          try {
            settleQuerySuccess(runtime, request, value);
          } finally {
            if (acknowledged) finishPhysicalWork(original);
          }
        },
        (error: unknown) => {
          try {
            settleQueryFailure(runtime, request, error);
          } finally {
            if (acknowledged) finishPhysicalWork(original);
          }
        },
      ]) as Promise<void>;
    } catch (error) {
      original.original = fetched;
      throw error;
    }

    if (original.active) original.continuation = request.promise;
    if (setupFailed) throw setupError;
    return request;
  } finally {
    try {
      endBindingAddress(runtime.binding, String(runtime.key), admission);
    } finally {
      finishPhysicalWork(acquisition);
    }
  }
}

export function callerForSource<T>(
  runtime: StoreRuntime<T>,
  source: QuerySource<T>,
): QueryCaller<T> {
  const existing = runtime.callers.find(
    (entry) => entry.query === source.query && Object.is(entry.input, source.input),
  );

  if (existing != null) return existing;
  const caller = createCaller(
    runtime,
    source.query,
    source.input,
    asWindow(undefined, source.query.revalidateAfterMs),
  );

  noteTransferChange(runtime);
  runtime.callers.push(caller);
  return caller;
}

// Caller lists only grow within an incarnation. Collection changes the incarnation,
// and passive publication replaces the list. After expiry each caller's status matters.
const futureDeadlines = new WeakMap<
  object,
  { incarnation: object; count: number; base: number; deadline: number }
>();

export function armStoreTimer<T>(runtime: StoreRuntime<T>): void {
  assertStoreOpen(runtime);

  if (runtime.timer != null) {
    clearTimeout(runtime.timer);
    runtime.timer = undefined;
  }

  if (runtime.recoveryDisarmed) return;
  if (runtime.dropped || isCurrentRequest(runtime) != null) return;
  const base = Math.max(runtime.lastLandingAt ?? 0, runtime.lastSettledAt ?? 0);

  if (base === 0 && runtime.lastLandingAt === undefined && runtime.lastSettledAt === undefined)
    return;

  const at = Date.now();
  const { callers, incarnation } = runtime;
  const cached = callers.length > 1 ? futureDeadlines.get(callers) : undefined;

  if (
    cached !== undefined &&
    cached.incarnation === incarnation &&
    cached.count === callers.length &&
    cached.base === base &&
    cached.deadline > at &&
    !runtime.invalidated
  )
    return scheduleStoreTimer(runtime, base, at, cached.deadline);

  let elapsed = false;
  let deadline: number | undefined =
    runtime.invalidated && !runtime.failing && runtime.valueLive ? at : undefined;

  for (const caller of runtime.callers) {
    if (!Number.isFinite(caller.windowMs)) continue;
    const candidate = base + caller.windowMs;

    if (candidate <= at) {
      elapsed = true;
      if (runtime.valueLive || caller.statusCell.peek() === "ready") deadline = at;
      continue;
    }

    if (deadline === undefined || candidate < deadline) deadline = candidate;
  }

  if (deadline === undefined) return;

  if (!elapsed && !runtime.invalidated && incarnation !== undefined && callers.length > 1)
    futureDeadlines.set(callers, { incarnation, count: callers.length, base, deadline });

  scheduleStoreTimer(runtime, base, at, deadline);
}

function scheduleStoreTimer<T>(
  runtime: StoreRuntime<T>,
  base: number,
  at: number,
  deadline: number,
): void {
  const delay = Math.min(MAX_TIMER_DELAY_MS, Math.max(0, deadline - at));

  runtime.timer = setTimeout(() => {
    runtime.timer = undefined;
    if (runtime.disposed || runtime.dropped) return;
    const firedAt = Date.now();

    if (firedAt < deadline) {
      armStoreTimer(runtime);
      return;
    }

    try {
      writeElapsedStatuses(runtime, base, firedAt);
    } catch (error) {
      reportContinuationError(runtime.graph.__runtime, error);
    }

    if (runtime.valueLive && runtime.source != null) {
      const source = runtime.source;
      const caller = callerForSource(runtime, source);
      const recovering = runtime.failing;

      try {
        void startQuery(runtime, caller, false, undefined, recovering);
      } catch (error) {
        reportContinuationError(runtime.graph.__runtime, error);
      }

      return;
    }

    armStoreTimer(runtime);
  }, delay);
}

export function invalidateStore<T>(runtime: StoreRuntime<T>): void {
  if (runtime.disposed) return;
  interact(runtime.graph.__runtime);

  if (runtime.invalidated) {
    // Repeated invalidation is still an interaction for collection's idle
    // period, even though it does not create another state transition.
    touch(runtime);
    return;
  }

  noteTransferChange(runtime);
  runtime.invalidated = true;
  touch(runtime);
  writeAllStatuses(runtime);
  armStoreTimer(runtime);
}
