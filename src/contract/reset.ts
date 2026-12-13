import { __internal as reactiveInternal } from "../reactive.ts";
import { AbortError, assertGraphOpen, reportContinuationError } from "./faults.ts";
import { endStream, isLive, touch, updateCollectionCandidate } from "./collection.ts";
import { nextGeneration } from "./store-state.ts";
import { interruptQueryProgress } from "./query-progress.ts";
import { callerForSource, startQueryRequest } from "./query-request.ts";
import { openStream } from "./stream.ts";
import { discardPendingStoreClaims } from "./passive-query.ts";
import {
  beginPhysicalWork,
  finishPhysicalWork,
  observeUnreturnedPromise,
  retainResetCleanup,
} from "./retirement.ts";
import type { ResetCleanupScope } from "./retirement.ts";
import type { Contract } from "./types.ts";
import type {
  GraphResetOperation,
  GraphRuntimeState,
  QueryCaller,
  QueryRequest,
  StreamSource,
  StoreRuntime,
} from "./runtime.ts";

interface ActiveQuery<T> {
  readonly runtime: StoreRuntime<T>;
  readonly caller: QueryCaller<T>;
}

interface ActiveStream<T> {
  readonly runtime: StoreRuntime<T>;
  readonly source: StreamSource<T>;
  readonly key: StoreRuntime<T>["key"];
}

interface ResetWork {
  readonly requests: QueryRequest[];
  readonly failures: unknown[];
}

function detachRequest<C extends Contract>(
  state: GraphRuntimeState<C>,
  runtime: StoreRuntime<unknown>,
  request: QueryRequest,
  reason: unknown,
): AbortController | undefined {
  if (request.settled) return undefined;
  request.superseded = true;
  request.settled = true;
  request.removeCallerAbort();
  request.removeRequestAbort?.();
  request.removeRequestAbort = undefined;
  request.outcomeReported = true;
  request.resolveOutcome({ ok: false, error: reason });
  runtime.requests.delete(request);
  if (runtime.activeRequest === request) runtime.activeRequest = undefined;
  state.activeControllers.delete(request.controller);
  return request.controller;
}

function clearRuntime(
  runtime: StoreRuntime<unknown>,
  generation: number,
  current: () => boolean,
): void {
  const streamToken = runtime.streamToken;
  const owns = (): boolean =>
    current() &&
    !runtime.disposed &&
    runtime.streamToken === streamToken &&
    runtime.generation === generation;

  if (!owns()) return;
  if (runtime.timer !== undefined) clearTimeout(runtime.timer);
  runtime.timer = undefined;
  const resetInitial =
    runtime.declared || (runtime.restoredReaderStore === true && runtime.initialSpecified);

  runtime.hasCommitted = resetInitial;
  runtime.initial = resetInitial ? runtime.initial : undefined;
  runtime.initialSpecified = resetInitial;
  runtime.refreshOnActivation = !runtime.declared && runtime.source !== undefined;
  runtime.failing = false;
  runtime.recoveryDisarmed = false;
  runtime.invalidated = false;
  runtime.lastLandingAt = resetInitial ? Date.now() : undefined;
  runtime.lastSettledAt = undefined;
  runtime.errorCell.set(undefined);
  if (!owns()) return;

  for (const prediction of reactiveInternal.signalValue(runtime.predictionStack))
    prediction.dead = true;

  runtime.predictionStack.set([]);
  if (!owns()) return;
  const write = reactiveInternal.prepareStateWrite(
    runtime.committed,
    resetInitial ? runtime.initial : undefined,
  );

  if (!owns() || !write.current()) return;
  write.publish();
  if (!owns()) return;
  runtime.presence.set(resetInitial);
  if (!owns()) return;
  runtime.streamStatusCell.set(
    runtime.restoredReaderStore || runtime.streamSource?.abortSignal?.aborted ? "closed" : "empty",
  );

  for (const caller of runtime.callers) {
    if (!owns()) return;
    caller.statusCell.set("empty");
  }

  if (!owns()) return;
  runtime.hasCommittedSignal.set(resetInitial);
  touch(runtime);
  updateCollectionCandidate(runtime);
}

/** Clear the previous scoped incarnation before a new session can attach. @internal */
export function resetScopedStore(runtime: StoreRuntime<unknown>): void {
  const state = runtime.graph.__runtime;
  const epoch = state.resetEpoch;
  const registered = (): boolean =>
    !state.disposed &&
    !runtime.disposed &&
    state.resetEpoch === epoch &&
    state.scopedStores.has(runtime) &&
    runtime.stream === undefined;

  if (!registered()) throw new TypeError("Expected an idle scoped Stream Store");
  reactiveInternal.assertWritesAllowed(runtime.committed);
  const generation = nextGeneration(runtime.generation);

  runtime.generation = generation;
  runtime.streamSource = undefined;
  runtime.dropped = false;
  reactiveInternal.batch(() => clearRuntime(runtime, generation, registered));

  if (!registered() || runtime.generation !== generation || runtime.hasCommitted)
    throw new AbortError("The scoped Store changed during reopening");
}

function currentOperation<C extends Contract>(
  state: GraphRuntimeState<C>,
  operation: GraphResetOperation,
): boolean {
  return (
    !state.disposed && state.resetOperation === operation && state.resetEpoch === operation.epoch
  );
}

function dispatchStreams<C extends Contract>(
  state: GraphRuntimeState<C>,
  operation: GraphResetOperation,
  streams: readonly ActiveStream<unknown>[],
): void {
  for (const active of streams) {
    if (!currentOperation(state, operation)) return;
    const runtime = active.runtime;

    if (runtime.disposed) continue;
    if (active.source.abortSignal?.aborted) continue;
    if (runtime.stream !== undefined && !runtime.stream.ended) continue;

    try {
      openStream(
        runtime,
        active.source.stream,
        active.source.input,
        active.key,
        active.source.abortSignal,
      );
    } catch (error) {
      reportContinuationError(state, error);
    }

    if (!currentOperation(state, operation)) return;
  }
}

function dispatchQueries<C extends Contract>(
  state: GraphRuntimeState<C>,
  operation: GraphResetOperation,
  queries: readonly ActiveQuery<unknown>[],
  work: ResetWork,
): void {
  const seen = new Set<QueryRequest>();

  for (const active of queries) {
    if (!currentOperation(state, operation)) return;
    const runtime = active.runtime;

    if (runtime.disposed) continue;
    const existing = runtime.activeRequest;

    if (existing !== undefined && !existing.settled && existing.resetEpoch === operation.epoch) {
      if (!seen.has(existing)) {
        seen.add(existing);
        work.requests.push(existing);
      }

      continue;
    }

    let started: QueryRequest | undefined;

    try {
      started = startQueryRequest(
        runtime,
        active.caller,
        true,
        state.resetOperation === operation ? operation.signal : undefined,
      );
    } catch (error) {
      const current = runtime.activeRequest;

      if (current !== undefined && !current.settled && current.resetEpoch === operation.epoch)
        reportContinuationError(state, error);
      else work.failures.push(error);
    }

    if (!currentOperation(state, operation)) return;
    const current = runtime.activeRequest;
    const required =
      current !== undefined && !current.settled && current.resetEpoch === operation.epoch
        ? current
        : started?.resetEpoch === operation.epoch
          ? started
          : undefined;

    if (required !== undefined && !seen.has(required)) {
      seen.add(required);
      work.requests.push(required);
    }
  }
}

function awaitOutcomes<C extends Contract>(
  state: GraphRuntimeState<C>,
  operation: GraphResetOperation,
  work: ResetWork,
  promise: Promise<void>,
  resolve: () => void,
  reject: (error: unknown) => void,
): void {
  const cancellation = new Promise<never>((_resolve, rejectCancellation) => {
    const signal = operation.signal;

    if (signal.aborted) rejectCancellation(signal.reason);
    else signal.addEventListener("abort", () => rejectCancellation(signal.reason), { once: true });
  });

  void Promise.race([promise, cancellation]).then(
    () => {
      if (!currentOperation(state, operation)) return;
      state.resetOperation = undefined;

      if (work.failures.length === 1) reject(work.failures[0]);
      else if (work.failures.length > 1)
        reject(new AggregateError(work.failures, "Several graph reset operations failed"));
      else resolve();
    },
    (error) => {
      if (!currentOperation(state, operation)) return;
      state.resetOperation = undefined;
      reject(error);
    },
  );
}

export function drainResetCleanups<C extends Contract>(state: GraphRuntimeState<C>): void {
  for (const scope of state.resetCleanupScopes) {
    if (scope.active) continue;
    // Cleanup can reenter reset or retirement while this scope drains.
    const cleanups = [...scope.pending];

    for (const cleanup of cleanups) {
      try {
        cleanup();
      } catch (error) {
        reportContinuationError(state, error);
      }
    }

    if (scope.pending.size === 0) state.resetCleanupScopes.delete(scope);
  }
}

function resetGenerations<C extends Contract>(state: GraphRuntimeState<C>) {
  const generations = new Map<StoreRuntime<unknown>, number>();

  for (const runtime of [...state.stores.values(), ...state.scopedStores]) {
    if (runtime.disposed) continue;
    const generation = nextGeneration(runtime.generation);

    if (isLive(runtime) && runtime.source !== undefined) nextGeneration(generation);
    generations.set(runtime, generation);
  }

  return generations;
}

export function resetGraph<C extends Contract>(state: GraphRuntimeState<C>): Promise<void> {
  assertGraphOpen(state);
  reactiveInternal.assertWritesAllowed(state.resetVersion);
  resetGenerations(state);
  nextGeneration(state.resetEpoch);
  const acquisition = beginPhysicalWork(state.retirement, "acquisition");
  const scope: ResetCleanupScope = { pending: new Set(), active: true };
  const previousScope = state.resetCleanupScope;

  state.resetCleanupScope = scope;
  state.resetCleanupScopes.add(scope);
  let unreturnedPromise: Promise<void> | undefined;
  const observeUnreturned = (): void => {
    if (unreturnedPromise === undefined) return;

    try {
      observeUnreturnedPromise(unreturnedPromise);
    } catch {
      // An observer failure must not replace the synchronous reset error.
    }
  };

  try {
    const queries: ActiveQuery<unknown>[] = [];
    const streams: ActiveStream<unknown>[] = [];

    // Only ordinary sources can restart. Scoped Streams need a fresh explicit opening.
    for (const runtime of state.stores.values()) {
      if (!isLive(runtime)) continue;

      if (runtime.source !== undefined)
        queries.push({
          runtime,
          caller: callerForSource(runtime, runtime.source),
        });

      if (runtime.streamSource !== undefined && isLive(runtime, false))
        streams.push({ runtime, source: runtime.streamSource, key: runtime.key });
    }

    const projections = [...state.projections];
    const generations = resetGenerations(state);
    const previous = state.resetOperation;
    const epoch = nextGeneration(state.resetEpoch);

    state.resetEpoch = epoch;
    discardPendingStoreClaims(state);
    let resolvePromise!: () => void;
    let rejectPromise!: (error: unknown) => void;
    let settled = false;
    const promise = new Promise<void>((resolve, reject) => {
      resolvePromise = resolve;
      rejectPromise = reject;
    });

    unreturnedPromise = promise;
    const controller = new AbortController();
    const operation: GraphResetOperation = {
      epoch,
      signal: controller.signal,
      reject(error) {
        if (settled) return;
        settled = true;
        rejectPromise(error);
      },
      abort(reason) {
        if (!controller.signal.aborted) controller.abort(reason);
      },
    };

    state.resetOperation = operation;
    for (const [runtime, generation] of generations) runtime.generation = generation;
    previous?.reject(new AbortError("A newer graph reset superseded this reset."));

    const oldControllers: AbortController[] = [];
    const interrupted: Array<{
      runtime: StoreRuntime<unknown>;
      request: QueryRequest;
      reason: AbortError;
    }> = [];
    const streamCleanup: Array<() => void> = [];

    for (const runtime of generations.keys()) {
      for (const request of runtime.requests) {
        const reason = new AbortError("A graph reset canceled this query request.");
        const detached = detachRequest(state, runtime, request, reason);

        if (detached !== undefined) {
          oldControllers.push(detached);
          interrupted.push({ runtime, request, reason });
        }
      }

      runtime.requests.clear();
      runtime.activeRequest = undefined;

      if (state.scopedStores.has(runtime)) {
        runtime.streamSource = undefined;
        runtime.onScopedInvalidation?.("reset");
      }

      const session = runtime.stream;

      if (session !== undefined && !session.ended) {
        const cleanup = endStream(runtime, session, "closed", undefined, {
          abortReason: new AbortError("A graph reset canceled work from the previous state."),
          deferCleanup: true,
        });

        if (cleanup !== undefined) streamCleanup.push(retainResetCleanup(scope, cleanup));
      }
    }

    oldControllers.push(...state.activeControllers);
    state.activeControllers.clear();

    const projectionCleanup: Array<() => void> = [];

    try {
      reactiveInternal.batch(() => {
        for (const projection of projections) {
          if (!currentOperation(state, operation)) return;

          try {
            const cleanup = projection.reset();

            if (cleanup !== undefined) projectionCleanup.push(cleanup);
          } catch (error) {
            reportContinuationError(state, error);
          }
        }

        for (const [runtime, generation] of generations) {
          if (!currentOperation(state, operation)) return;

          try {
            clearRuntime(runtime, generation, () => currentOperation(state, operation));
          } catch (error) {
            reportContinuationError(state, error);
          }
        }

        if (currentOperation(state, operation)) state.resetVersion.set(epoch);
      });
    } catch (error) {
      reportContinuationError(state, error);
    }

    for (const { runtime, request, reason } of interrupted)
      interruptQueryProgress(runtime, request, reason, { authorityChanged: true });

    previous?.abort(new AbortError("A newer graph reset superseded this reset."));

    for (const controller of oldControllers)
      controller.abort(new AbortError("A graph reset canceled work from the previous state."));

    for (const cleanup of [...streamCleanup, ...projectionCleanup]) {
      try {
        cleanup();
      } catch (error) {
        reportContinuationError(state, error);
      }
    }

    if (!currentOperation(state, operation)) return promise;

    dispatchStreams(state, operation, streams);
    if (!currentOperation(state, operation)) return promise;

    for (const projection of projections) {
      try {
        projection.restart();
      } catch (error) {
        reportContinuationError(state, error);
      }

      if (!currentOperation(state, operation)) return promise;
    }

    const work: ResetWork = { requests: [], failures: [] };

    dispatchQueries(state, operation, queries, work);
    const outcomes = Promise.all(work.requests.map((request) => request.outcome)).then(
      (settlements) => {
        work.failures.push(
          ...settlements.flatMap((settlement) => (settlement.ok ? [] : [settlement.error])),
        );
      },
    );

    awaitOutcomes(
      state,
      operation,
      work,
      outcomes,
      () => {
        if (settled) return;
        settled = true;
        resolvePromise();
      },
      (error) => {
        operation.reject(error);
      },
    );
    return promise;
  } catch (error) {
    observeUnreturned();
    throw error;
  } finally {
    try {
      scope.active = false;
      state.resetCleanupScope = previousScope;
      if (state.disposed && state.retirement.promise !== undefined) drainResetCleanups(state);
      if (scope.pending.size === 0) state.resetCleanupScopes.delete(scope);
      finishPhysicalWork(acquisition);
    } catch (error) {
      observeUnreturned();
      // oxlint-disable-next-line eslint/no-unsafe-finally -- A cleanup failure prevents returning the reset promise.
      throw error;
    }
  }
}
