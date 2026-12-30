import type {
  QueryCaller,
  QueryOutcome,
  QueryRequest,
  QuerySource,
  StoreRuntime,
} from "./runtime.ts";
import { __internal as reactiveInternal } from "../reactive.ts";
import { addSignalAbort } from "../utils.ts";
import { Fault } from "../fault.ts";
import { AbortError, assertStoreOpen, reportContinuationError } from "./faults.ts";
import {
  beginQueryProgress,
  completeQueryProgress,
  failQueryProgress,
  interruptQueryProgress,
  reportQueryProgress,
} from "./query-progress.ts";
import {
  isCurrentRequest,
  createCaller,
  asWindow,
  writeAllStatuses,
  writeElapsedStatuses,
} from "./status.ts";
import { interact, scheduleSweep, touch, updateCollectionCandidate } from "./collection.ts";
import { nextGeneration, recordLanding, retirePredictions } from "./store-state.ts";
import {
  beginPhysicalWork,
  canReplacePhysicalCarrier,
  createPhysicalCompletion,
  finishPhysicalWork,
  normalizePhysicalPromise,
  physicalCleanup,
} from "./retirement.ts";

const MAX_TIMER_DELAY_MS = 2_147_483_647;

interface QueryAdmission {
  assertCurrent(): void;
  admitted(): void;
}

export function retainQueryProviderRetirement(request: QueryRequest, complete: () => void): void {
  if (request.providerFinished) complete();
  else (request.providerRetirement ??= new Set()).add(complete);
}

function finishQueryProvider(request: QueryRequest): void {
  request.providerFinished = true;
  const pending = request.providerRetirement;

  request.providerRetirement = undefined;
  if (pending) for (const complete of pending) complete();
}

export function finishRequest<T>(runtime: StoreRuntime<T>, request: QueryRequest): boolean {
  if (request.settled) return false;
  request.settled = true;
  request.removeCallerAbort();
  request.removeRequestAbort?.();
  request.removeRequestAbort = undefined;
  runtime.graph.__runtime.activeControllers.delete(request.controller);
  runtime.requests.delete(request);
  updateCollectionCandidate(runtime);
  const current =
    !request.superseded &&
    request.generation === runtime.generation &&
    request.resetEpoch === runtime.graph.__runtime.resetEpoch;

  if (current) runtime.lastSettledAt = Date.now();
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

export function settleQuerySuccess<T>(
  runtime: StoreRuntime<T>,
  request: QueryRequest,
  value: T,
): void {
  reportRequestOutcome(request, { ok: true });
  const state = runtime.graph.__runtime;
  const current = finishRequest(runtime, request);
  const wasActive = runtime.activeRequest === request;

  if (wasActive) runtime.activeRequest = undefined;

  if (!current || runtime.disposed || !wasActive) {
    scheduleSweep(runtime.graph.__runtime);
    return;
  }

  runtime.recoveryDisarmed = false;

  try {
    reactiveInternal.batch(() => {
      retirePredictions(runtime, request.predictionIds);
      recordLanding(runtime, value, request.generation, request.retainCommitted === true);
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
  const current = finishRequest(runtime, request);
  const wasActive = runtime.activeRequest === request;

  if (wasActive) runtime.activeRequest = undefined;

  if (!current || runtime.disposed || !wasActive) {
    scheduleSweep(runtime.graph.__runtime);
    return;
  }

  runtime.recoveryDisarmed = request.automaticRecovery;

  try {
    reactiveInternal.batch(() => {
      runtime.failing = true;
      runtime.invalidated = true;
      runtime.errorCell.set(reason);
      touch(runtime);
      writeAllStatuses(runtime);
    });
  } catch (error) {
    if (!runtime.disposed && request.resetEpoch === state.resetEpoch)
      reportContinuationError(state, error);
  }

  if (request.controller.signal.aborted) interruptQueryProgress(runtime, request, reason);
  else failQueryProgress(runtime, request, reason);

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
  admission?: QueryAdmission,
): Promise<void> {
  return (
    startQueryRequest(runtime, caller, force, abortSignal, automaticRecovery, admission)?.promise ??
    Promise.resolve()
  );
}

export function startQueryRequest<T>(
  runtime: StoreRuntime<T>,
  caller: QueryCaller<T>,
  force: boolean,
  abortSignal?: AbortSignal,
  automaticRecovery = false,
  admission?: QueryAdmission,
): QueryRequest | undefined {
  assertStoreOpen(runtime);
  reactiveInternal.assertWritesAllowed(runtime.committed);
  const providerScope = caller.providerScope;

  if (providerScope?.closed) return undefined;

  const state = runtime.graph.__runtime;
  const expectedGeneration = runtime.generation;
  const joinCurrent = (): QueryRequest | undefined => {
    if (force) return undefined;
    const existing = isCurrentRequest(runtime);

    if (existing !== undefined) {
      runtime.refreshOnActivation = false;
      providerScope?.retain(existing);
      admission?.admitted();
    }

    return existing;
  };
  const checkAdmission = (): QueryRequest | undefined => {
    admission?.assertCurrent();
    if (providerScope?.closed) throw new AbortError("The Query caller has retired.");

    const existing = joinCurrent();

    if (
      existing === undefined &&
      admission !== undefined &&
      runtime.generation !== expectedGeneration
    )
      throw new AbortError("Query acquisition lost its generation.");

    return existing;
  };

  if (force || (!runtime.recoveryDisarmed && isCurrentRequest(runtime) === undefined))
    nextGeneration(runtime.generation);

  const acquisition = beginPhysicalWork(state.retirement, "acquisition");
  let issued: QueryRequest | undefined;
  let providerReserved = false;

  try {
    const resetEpoch = state.resetEpoch;

    interact(state);

    const joined = checkAdmission();

    if (joined !== undefined) return joined;

    if (!force && runtime.recoveryDisarmed) {
      admission?.admitted();
      return undefined;
    }

    if (runtime.activeRequest != null && !runtime.activeRequest.settled) {
      const predecessor = runtime.activeRequest;

      predecessor.superseded = true;
      predecessor.controller.abort();
      interruptQueryProgress(runtime, predecessor, predecessor.controller.signal.reason);
      if (state.resetEpoch !== resetEpoch || state.disposed) return undefined;
    }

    if (admission !== undefined || providerScope !== undefined) {
      const existing = checkAdmission();

      if (existing !== undefined) return existing;
    }

    nextGeneration(runtime.generation);

    const controller = new AbortController();
    const unlinkCallerAbort = addSignalAbort(
      abortSignal,
      controller,
      (remove) => physicalCleanup(state.retirement, remove),
      () => !state.disposed && state.resetEpoch === resetEpoch,
      (signal) => {
        try {
          return signal.reason;
        } catch (cause) {
          reportContinuationError(state, cause);

          return undefined;
        }
      },
    );
    const removeCallerAbort = (): void => physicalCleanup(state.retirement, unlinkCallerAbort);

    if (state.resetEpoch !== resetEpoch || state.disposed) {
      removeCallerAbort();
      return undefined;
    }

    let generation: QueryRequest["generation"];

    try {
      if (admission !== undefined || providerScope !== undefined) {
        const existing = checkAdmission();

        if (existing !== undefined) {
          removeCallerAbort();
          return existing;
        }
      }

      generation = nextGeneration(runtime.generation);
    } catch (error) {
      removeCallerAbort();
      throw error;
    }

    if (runtime.timer !== undefined) {
      clearTimeout(runtime.timer);
      runtime.timer = undefined;
    }

    runtime.generation = generation;
    runtime.refreshOnActivation = false;
    if (force) runtime.recoveryDisarmed = false;
    const source: QuerySource<T> =
      providerScope === undefined ? { query: caller.query, input: caller.input } : caller;
    let resolveOutcome!: QueryRequest["resolveOutcome"];
    const outcome = new Promise<QueryOutcome>((resolve) => {
      resolveOutcome = resolve;
    });
    const request: QueryRequest = {
      controller,
      progressIdentity: Object.freeze({}),
      generation,
      resetEpoch,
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

    issued = request;

    runtime.source = source;
    // Admission invalidates a miss for the current generation.
    runtime.requestMissGeneration = undefined;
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

    runtime.activeRequest = request;
    state.activeControllers.add(controller);
    providerScope?.retain(request);
    admission?.admitted();
    let setupError: unknown;
    let setupFailed = false;

    try {
      reactiveInternal.batch(() => {
        runtime.failing = false;
        runtime.errorCell.set(undefined);
        touch(runtime);
        writeAllStatuses(runtime);
      });
    } catch (error) {
      setupError = error;
      setupFailed = true;
    }

    if (state.resetEpoch !== resetEpoch || state.disposed) {
      if (setupFailed) reportContinuationError(state, setupError);
      return request;
    }

    beginQueryProgress(runtime, request);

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

    controller.signal.addEventListener("abort", onRequestAbort, { once: true });
    request.removeRequestAbort = () =>
      physicalCleanup(state.retirement, () =>
        controller.signal.removeEventListener("abort", onRequestAbort),
      );
    if (controller.signal.aborted) onRequestAbort();
    if (request.resetEpoch !== state.resetEpoch || runtime.disposed) return request;
    const original = beginPhysicalWork(state.retirement, "query");

    providerReserved = true;
    const finishOriginal = (): void => {
      finishPhysicalWork(original);
      finishQueryProvider(request);
    };
    let fetched: unknown;
    let fetchedReturned = false;
    let acknowledged = true;
    let result: Promise<T>;

    try {
      const options = {
        abortSignal: controller.signal,
        execution: request.progressIdentity,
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
        runtime.activeRequest !== activeBeforeFetchRead ||
        request.settled !== settledBeforeFetchRead ||
        (settledBeforeFetchRead
          ? !controller.signal.aborted || activeBeforeFetchRead !== undefined
          : activeBeforeFetchRead !== request) ||
        request.superseded ||
        request.generation !== runtime.generation ||
        request.resetEpoch !== state.resetEpoch
      ) {
        finishOriginal();
        return request;
      }

      fetched = Reflect.apply(fetch, caller.query, [caller.input, options]);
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

    const observer = result.then;

    if (!canReplacePhysicalCarrier(result, observer)) acknowledged = false;
    request.promise = Reflect.apply(observer, result, [
      (value: T) => {
        try {
          settleQuerySuccess(runtime, request, value);
        } finally {
          if (acknowledged) finishOriginal();
        }
      },
      (error: unknown) => {
        try {
          settleQueryFailure(runtime, request, error);
        } finally {
          if (acknowledged) finishOriginal();
        }
      },
    ]) as Promise<void>;
    if (original.active) original.continuation = request.promise;
    if (setupFailed) throw setupError;
    return request;
  } finally {
    if (issued !== undefined && !providerReserved) finishQueryProvider(issued);
    finishPhysicalWork(acquisition);
  }
}

export function callerForSource<T>(
  runtime: StoreRuntime<T>,
  source: QuerySource<T>,
): QueryCaller<T> {
  const existing = activeCallerForSource(runtime, source);

  if (existing != null) return existing;
  const caller = createCaller(
    runtime,
    source.query,
    source.input,
    asWindow(undefined, source.query.revalidateAfterMs),
  );

  runtime.queryDeadline = undefined;
  runtime.callers.push(caller);
  return caller;
}

export function activeCallerForSource<T>(
  runtime: StoreRuntime<T>,
  source: QuerySource<T>,
): QueryCaller<T> | undefined {
  return (
    runtime.callers.find((entry) => entry === source) ??
    runtime.callers.find(
      (entry) => entry.query === source.query && Object.is(entry.input, source.input),
    )
  );
}

function storeTimerSchedule<T>(runtime: StoreRuntime<T>, at: number) {
  if (runtime.recoveryDisarmed) return;
  if (runtime.dropped || isCurrentRequest(runtime) != null) return;
  const base = Math.max(runtime.lastLandingAt ?? 0, runtime.lastSettledAt ?? 0);

  if (base === 0 && runtime.lastLandingAt === undefined && runtime.lastSettledAt === undefined)
    return;

  let deadline: number | undefined =
    runtime.source !== undefined && runtime.invalidated && !runtime.failing && runtime.valueLive
      ? at
      : undefined;

  if (deadline === undefined && !runtime.hasFiniteQueryWindow) return;

  const cached = runtime.queryDeadline;

  if (!runtime.invalidated && cached?.base === base && cached.deadline > at) return cached;

  let elapsed = false;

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
  const schedule = { base, deadline };

  // Elapsed windows depend on current status. Only reuse future deadlines.
  if (!elapsed && !runtime.invalidated && deadline > at) runtime.queryDeadline = schedule;
  return schedule;
}

export function armStoreTimer<T>(runtime: StoreRuntime<T>): void {
  assertStoreOpen(runtime);

  if (runtime.timer != null) {
    clearTimeout(runtime.timer);
    runtime.timer = undefined;
  }

  const at = Date.now();
  const schedule = storeTimerSchedule(runtime, at);

  if (schedule === undefined) return;
  const { base, deadline } = schedule;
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

    // A stale-status subscriber can retire the caller that supplied this deadline.
    if (runtime.disposed || runtime.graph.__runtime.disposed || runtime.dropped) return;

    if (
      runtime.valueLive &&
      runtime.source != null &&
      storeTimerSchedule(runtime, firedAt)?.deadline === firedAt
    ) {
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

  runtime.invalidated = true;
  touch(runtime);
  writeAllStatuses(runtime);
  armStoreTimer(runtime);
}
