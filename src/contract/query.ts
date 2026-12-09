import type {
  QueryDefinition,
  QueryProgressCohortEntry,
  QueryProgressObservation,
  QueryStore,
  StoreOptions,
  StoreStatus,
} from "./types.ts";
import { isCancellationOptions } from "./types.ts";
import { Fault, type Unsubscribe } from "../fault.ts";
import { __internal as reactiveInternal, computed, subscribe } from "../reactive.ts";
import type { Computed, Readable } from "../reactive.ts";
import type { GraphRuntimeState, QueryCaller, StoreRuntime } from "./runtime.ts";
import {
  AbortError,
  assertGraphOpen,
  assertStoreOpen,
  graphFault,
  reportContinuationError,
} from "./faults.ts";
import { getOrCreateStore } from "./store.ts";
import { observeStoreReadable } from "./store.ts";
import { configureKeyedValue, nextGeneration } from "./store-state.ts";
import { startQuery, armStoreTimer } from "./query-request.ts";
import {
  asWindow,
  createCaller,
  queryIsStale,
  writeAllStatuses,
  writeCallerStatus,
} from "./status.ts";
import { storeKey } from "./identity.ts";
import { interact, touch } from "./collection.ts";
import {
  captureQueryProgressCohort,
  enrollQueryProgressCohort,
  queryProgressObservation,
  queryProgressReadable,
} from "./query-progress.ts";
import type { queryOptions } from "./query-options.ts";
import { nativeTransferReadables } from "./registry.ts";

export interface ProgressCall {
  readonly entries: readonly QueryProgressCohortEntry<unknown, unknown>[];
  readonly assertCurrent: () => void;
  admitted(): void;
}

interface QueryMemberRegistration {
  readonly state: GraphRuntimeState<any>;
  readonly query: QueryDefinition<any, unknown, any, any>;
  readonly acquire: (args: readonly unknown[], call: ProgressCall) => unknown;
}

const queryMembers = new WeakMap<object, QueryMemberRegistration>();
const queryRuntimeByStore = new WeakMap<
  object,
  {
    readonly runtime: StoreRuntime<unknown>;
    readonly epoch: number;
    readonly lifecycle: number;
  }
>();
const nativePromiseThen = Promise.prototype.then;

export function registerQueryMember(member: object, registration: QueryMemberRegistration): void {
  queryMembers.set(member, registration);
}

export function queryMemberRegistration(member: object): QueryMemberRegistration | undefined {
  return queryMembers.get(member);
}

export function registerNativeQueryStore<T, P>(
  store: QueryStore<T, P>,
  runtime: StoreRuntime<T>,
  caller: QueryCaller<T>,
): void {
  const native = runtime as StoreRuntime<unknown>;
  const ownership = { runtime: native, store: store as QueryStore<unknown> };
  const registration = { ...ownership, caller: caller as QueryCaller<unknown> };

  queryRuntimeByStore.set(store, {
    runtime: native,
    epoch: runtime.graph.__runtime.resetEpoch,
    lifecycle: runtime.lifecycle.peek(),
  });
  nativeTransferReadables.set(store.value, { ...ownership, facet: "value" });
  nativeTransferReadables.set(store.available, { ...ownership, facet: "available" });
  nativeTransferReadables.set(store.error, { ...ownership, facet: "error" });
  nativeTransferReadables.set(store.status, { ...registration, facet: "query-status" });
  nativeTransferReadables.set(store.pending, { ...registration, facet: "query-pending" });
}

/** Acquire a genuine query member with progress listeners enrolled before dispatch. */
export function callQueryWithProgress<T, P>(
  member: (input: void, options?: StoreOptions<T>) => QueryStore<T, P>,
  args:
    | readonly []
    | readonly [input: undefined, options?: StoreOptions<T>]
    | readonly [
        options: ReturnType<typeof queryOptions<StoreOptions<T>>>,
        overrides?: StoreOptions<T>,
      ],
  entries: readonly QueryProgressCohortEntry<T, P>[],
  assertCurrent?: () => void,
): QueryStore<T, P>;
export function callQueryWithProgress<I, T, P>(
  member: (input: I, options?: StoreOptions<T>) => QueryStore<T, P>,
  args: readonly [input: I, options?: StoreOptions<T>],
  entries: readonly QueryProgressCohortEntry<T, P>[],
  assertCurrent?: () => void,
): QueryStore<T, P>;
export function callQueryWithProgress<T, P>(
  member: (...args: any[]) => QueryStore<T, P>,
  args: readonly unknown[],
  entries: readonly QueryProgressCohortEntry<T, P>[],
  assertCurrent?: () => void,
): QueryStore<T, P> {
  const invoke = queryMemberRegistration(member)?.acquire;

  if (invoke === undefined) throw new TypeError("Expected a genuine query member.");

  if (assertCurrent !== undefined && typeof assertCurrent !== "function")
    throw new TypeError("Query acquisition authority must be a function.");

  if (!Array.isArray(args)) throw new TypeError("Expected query arguments.");
  let guard = assertCurrent;

  return invoke(args, {
    entries: entries as readonly QueryProgressCohortEntry<unknown, unknown>[],
    assertCurrent() {
      const result: unknown = guard?.();

      if ((typeof result === "object" && result !== null) || typeof result === "function") {
        void Reflect.apply(nativePromiseThen, result, [undefined, () => undefined]);
        throw new TypeError("Query acquisition authority must be synchronous.");
      }
    },
    admitted() {
      guard = undefined;
    },
  }) as QueryStore<T, P>;
}

/** Observe current progress and ordered events for a genuine query store. */
export function observeQueryProgress<T, P>(store: QueryStore<T, P>): QueryProgressObservation<P> {
  const entry = queryRuntimeByStore.get(store);

  if (entry === undefined) throw new TypeError("The value is not an Aeolia query store");
  return queryProgressObservation<unknown, P>(entry.runtime);
}

/** Passive lifetime of one acquired query Store handle. */
export interface QueryStoreLifetime {
  /** Becomes false after collection, reset, or disposal. A later acquisition leaves it false. */
  readonly active: Readable<boolean>;
  /** Checks authority synchronously, including during reset before notifications are delivered. */
  isCurrent(): boolean;
}

/** A snapshot of whether a query Store has committed a value, including `undefined`. */
export type QueryCommitSnapshot<T> =
  | { readonly hasValue: false }
  | { readonly hasValue: true; readonly value: T };

/**
 * Observe the committed base of a genuine query Store without observing its
 * displayed value. The observer receives the current snapshot immediately and
 * then receives committed changes that pass the Store's equality function.
 *
 * The snapshot distinguishes no committed value from a committed `undefined`.
 * Predictions do not produce notifications or run as a result of this
 * observation. It does not activate the displayed Store or start a fetch.
 * Observation ends when the Store incarnation is collected, reset, or disposed.
 * Calling it with an already retired handle returns an unsubscribe without
 * delivering a snapshot.
 *
 * @param store - The original query Store handle.
 * @param observer - Synchronous callback receiving the current snapshot and
 *   later committed changes.
 * @returns An idempotent function that stops observation.
 * @throws TypeError if the handle is not an Aeolia query Store or the observer
 *   is not a function.
 * @throws Lifecycle and callback failures synchronously, following the
 *   underlying subscription behavior.
 */
export function observeQueryCommits<T, P>(
  store: QueryStore<T, P>,
  observer: (snapshot: QueryCommitSnapshot<T>) => void,
): Unsubscribe {
  const entry = queryRuntimeByStore.get(store);

  if (entry === undefined) throw new TypeError("The value is not an Aeolia query store");

  if (typeof observer !== "function")
    throw new TypeError("Query commit observer must be a function");

  const { runtime } = entry;
  const lifetime = queryStoreLifetime(store);

  if (!lifetime.isCurrent()) return () => undefined;

  const state = runtime.graph.__runtime;
  const snapshot = computed<QueryCommitSnapshot<T>>(
    () => {
      runtime.hasCommittedSignal.get();
      if (!runtime.hasCommitted) return Object.freeze({ hasValue: false as const });
      return Object.freeze({ hasValue: true as const, value: runtime.committed.get() as T });
    },
    {
      equals: (a, b) => {
        if (a.hasValue !== b.hasValue) return false;
        if (!a.hasValue || !b.hasValue) return true;
        return Object.is(a.value, b.value);
      },
      label: `query:${String(runtime.key)}:committed-observation`,
    },
  );

  reactiveInternal.bindReadable(snapshot, {
    graphId: state.graph.id,
    reportFault: (fault) => graphFault(state, fault),
  });

  let stopped = false;
  let stopSnapshot: Unsubscribe | undefined;
  let stopLifetime: Unsubscribe | undefined;
  let previousHasValue: boolean | undefined;
  const stop = (): void => {
    if (stopped) return;
    stopped = true;
    stopSnapshot?.();
    stopLifetime?.();
  };

  try {
    stopLifetime = subscribe(lifetime.active, (active) => {
      if (!active) stop();
    });

    if (stopped) {
      stopLifetime();
      return stop;
    }

    stopSnapshot = subscribe(snapshot, (next) => {
      if (stopped) return;

      if (!lifetime.isCurrent()) {
        stop();
        return;
      }

      if (previousHasValue === true && !next.hasValue) {
        stop();
        return;
      }

      previousHasValue = next.hasValue;
      observer(next);
    });
    if (stopped) stopSnapshot();
    return stop;
  } catch (error) {
    stop();
    throw error;
  }
}

/**
 * Observe the lifetime of an actual query acquisition without retaining its value,
 * requesting a refresh, or acquiring a new Store.
 *
 * @param store - The genuine handle returned by a query member.
 * @returns Passive currentness for the incarnation in which the handle was acquired.
 * @throws TypeError if the handle did not come from an Aeolia query member.
 */
export function queryStoreLifetime<T, P>(store: QueryStore<T, P>): QueryStoreLifetime {
  const entry = queryRuntimeByStore.get(store);

  if (entry === undefined) throw new TypeError("The value is not an Aeolia query store");

  const { runtime, epoch, lifecycle } = entry;
  const state = runtime.graph.__runtime;

  const isCurrent = (): boolean =>
    !state.disposed &&
    !runtime.disposed &&
    !runtime.dropped &&
    state.resetEpoch === epoch &&
    runtime.lifecycle.peek() === lifecycle;

  const active = computed(() => {
    state.resetVersion.get();
    runtime.lifecycle.get();

    return isCurrent();
  });

  return Object.freeze({ active, isCurrent });
}

export function addCaller<T>(runtime: StoreRuntime<T>, caller: QueryCaller<T>): void {
  if (!runtime.callers.includes(caller)) runtime.callers.push(caller);
  runtime.dropped = false;
  touch(runtime);
}

export function readinessState<T>(
  caller: QueryCaller<T>,
): Computed<StoreStatus | "pending" | "disposed"> {
  return computed(
    () => {
      caller.runtime.lifecycle.get();
      if (caller.runtime.disposed || caller.runtime.graph.__runtime.disposed) return "disposed";
      const status = caller.statusCell.get();
      const pending = status === "fetching" || status === "revalidating";

      return pending ? "pending" : status;
    },
    { label: `query:${String(caller.runtime.key)}:ready-state` },
  );
}

export function ready<T>(runtime: StoreRuntime<T>, caller: QueryCaller<T>): Promise<T> {
  assertStoreOpen(runtime);

  if (!runtime.callers.includes(caller)) {
    addCaller(runtime, caller);
    writeCallerStatus(caller);
  }

  const state = readinessState(caller);

  runtime.readyWaiterCount += 1;
  touch(runtime);
  let waiterHeld = true;
  const releaseWaiter = (): void => {
    if (!waiterHeld) return;
    waiterHeld = false;
    runtime.readyWaiterCount = Math.max(0, runtime.readyWaiterCount - 1);
    touch(runtime);
  };
  let settled = false;
  let stop: Unsubscribe | undefined;
  const promise = new Promise<T>((resolve, reject) => {
    const finish = (complete: () => void): void => {
      if (settled) return;
      settled = true;

      if (stop !== undefined) {
        const cleanup = stop;

        stop = undefined;

        try {
          cleanup();
        } finally {
          releaseWaiter();
          complete();
        }

        return;
      }

      releaseWaiter();
      complete();
    };
    const observe = (current: StoreStatus | "pending" | "disposed"): void => {
      if (current === "ready")
        finish(() => resolve(reactiveInternal.signalValue(runtime.committed) as T));
      else if (current === "failed") finish(() => reject(runtime.error.peek()));
      else if (current === "disposed")
        finish(() => reject(new Fault("disposed", [runtime.key as string])));
    };

    try {
      const subscription = subscribe(state, observe);

      if (settled) subscription();
      else stop = subscription;
    } catch (error) {
      finish(() => reject(error));
    }
  });

  return promise;
}

export function queryError<T>(runtime: StoreRuntime<T>): QueryStore<T>["error"] {
  if (runtime.queryError !== undefined) return runtime.queryError;
  const state = runtime.graph.__runtime;
  const error = computed(
    () => {
      runtime.lifecycle.get();
      assertStoreOpen(runtime);
      return runtime.errorCell.get();
    },
    { label: `query:${String(runtime.key)}:error` },
  );
  const clear = (): void => {
    assertStoreOpen(runtime);
    reactiveInternal.assertWritesAllowed(runtime.errorCell);
    if (!runtime.failing) return;
    interact(state);

    reactiveInternal.batch(() => {
      runtime.failing = false;
      runtime.errorCell.set(undefined);
      touch(runtime);
      writeAllStatuses(runtime);
    });
  };

  runtime.queryError = Object.assign(error, { clear });
  reactiveInternal.bindReadable(error, {
    graphId: state.graph.id,
    reportFault: (fault) => graphFault(state, fault),
  });
  observeStoreReadable(runtime, error, { armsFreshness: true });
  return runtime.queryError;
}

export function revalidateQuery<T>(
  runtime: StoreRuntime<T>,
  caller: QueryCaller<T>,
  options?: { readonly abortSignal?: AbortSignal },
): Promise<void> {
  assertStoreOpen(runtime);

  if (options !== undefined && !isCancellationOptions(options, () => assertStoreOpen(runtime)))
    throw new TypeError("Invalid query revalidation options.");

  assertStoreOpen(runtime);
  const abortSignal = options?.abortSignal ?? caller.abortSignal;

  assertStoreOpen(runtime);
  nextGeneration(runtime.generation);
  addCaller(runtime, caller);
  return startQuery(runtime, caller, true, abortSignal);
}

export function queryReadableActivation<T>(runtime: StoreRuntime<T>): () => void {
  return () => {
    if (!runtime.refreshOnActivation || runtime.source === undefined) return;
    const activeSource = runtime.source;
    const activeCaller = runtime.callers.find(
      (candidate) =>
        candidate.query === activeSource.query && Object.is(candidate.input, activeSource.input),
    );

    if (activeCaller === undefined) return;

    try {
      void startQuery(runtime, activeCaller, false, activeCaller.abortSignal, runtime.failing);
    } catch (error) {
      reportContinuationError(runtime.graph.__runtime, error);
    }
  };
}

export function makeQueryStore<T, P = never>(
  state: GraphRuntimeState<any>,
  query: QueryDefinition<any, T, any, P>,
  input: unknown,
  options: StoreOptions<T> | undefined,
  progressCall?: ProgressCall,
): QueryStore<T, P> {
  const epoch = state.resetEpoch;
  const assertCurrent = (): void => {
    assertGraphOpen(state);
    progressCall?.assertCurrent();
    assertGraphOpen(state);

    if (progressCall !== undefined && state.resetEpoch !== epoch)
      throw new AbortError("Query acquisition crossed a graph reset.");
  };
  const cohort =
    progressCall === undefined
      ? undefined
      : captureQueryProgressCohort<T, P>(progressCall.entries, assertCurrent);

  assertCurrent();
  const requestedWindow = options?.revalidateAfterMs;

  assertCurrent();
  const window = asWindow(requestedWindow, query.revalidateAfterMs);

  assertCurrent();
  const keyForInput = query.key;

  assertCurrent();
  const keyValue = Reflect.apply(keyForInput, query, [input]);

  assertCurrent();
  const key = storeKey(keyValue);
  const runtime = getOrCreateStore(state, key) as StoreRuntime<T>;

  configureKeyedValue(runtime, query, options);
  assertCurrent();
  const abortSignal = options?.abortSignal;

  assertCurrent();
  const caller = createCaller(runtime, query, input, window, abortSignal);

  addCaller(runtime, caller);
  runtime.keyedKind = "query";
  runtime.source = { query, input };
  runtime.onReadableActivation = queryReadableActivation(runtime);
  writeCallerStatus(caller);
  const status = caller.status;
  const pending = caller.pending;
  const queryStore = Object.create(runtime.store) as QueryStore<T, P>;
  const revalidate = (options?: { readonly abortSignal?: AbortSignal }): Promise<void> =>
    revalidateQuery(runtime, caller, options);

  Object.assign(queryStore, { pending, error: queryError(runtime), status, revalidate });
  Object.defineProperty(queryStore, "ready", {
    configurable: false,
    enumerable: true,
    get: () => ready(runtime, caller),
  });
  Object.defineProperty(queryStore, "progress", {
    configurable: false,
    enumerable: true,
    get: () => queryProgressReadable<T, P>(runtime),
  });
  Object.freeze(queryStore);
  registerNativeQueryStore(queryStore, runtime, caller);
  observeStoreReadable(runtime, status, { armsFreshness: true });
  observeStoreReadable(runtime, pending, { armsFreshness: true });
  reactiveInternal.bindReadable(pending, {
    graphId: state.graph.id,
    reportFault: (fault) => graphFault(state, fault),
  });
  let rollback: Unsubscribe | undefined;
  const callerWasAborted = cohort !== undefined && caller.abortSignal?.aborted === true;
  const assertNativeCurrent = (): void => {
    const callerAborted = caller.abortSignal?.aborted === true;

    assertStoreOpen(runtime);

    if (state.resetEpoch !== epoch)
      throw new AbortError("Query acquisition crossed a graph reset.");

    if (!callerWasAborted && callerAborted)
      throw new AbortError("Query acquisition caller was aborted.");

    if (runtime.source?.query !== query || !Object.is(runtime.source.input, input))
      throw new AbortError("Query acquisition lost its current source.");
  };
  const assertCohortCurrent = (): void => {
    assertNativeCurrent();
    assertCurrent();
    assertNativeCurrent();
  };

  try {
    if (cohort !== undefined)
      rollback = enrollQueryProgressCohort(runtime, queryStore, cohort, assertCohortCurrent);

    const admission =
      progressCall === undefined
        ? undefined
        : {
            assertCurrent: assertCohortCurrent,
            admitted: progressCall.admitted,
          };

    if (queryIsStale(caller))
      void startQuery(runtime, caller, false, caller.abortSignal, runtime.failing, admission);
    else {
      admission?.assertCurrent();
      admission?.admitted();
      armStoreTimer(runtime);
    }

    if (admission !== undefined) assertCohortCurrent();
    touch(runtime);
    return queryStore;
  } catch (cause) {
    try {
      rollback?.();
    } catch (cleanup) {
      throw new AggregateError([cause, cleanup], "Query acquisition and cohort cleanup failed");
    }

    throw cause;
  }
}
