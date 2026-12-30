import { registerPullLease } from "../reactive/private-pull.ts";
import { explicitFor, inProvider, rememberPrepared } from "./private-force.ts";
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
import type {
  GraphRuntimeState,
  QueryCaller,
  QueryProviderScope,
  QueryRequest,
  StoreRuntime,
} from "./runtime.ts";
import {
  AbortError,
  assertGraphOpen,
  assertStoreOpen,
  graphFault,
  reportContinuationError,
} from "./faults.ts";
import { getOrCreateStore } from "./store.ts";
import { observeStoreReadable } from "./store.ts";
import {
  configureKeyedValue,
  finishCommittedPublication,
  nextGeneration,
  removePrediction,
} from "./store-state.ts";
import {
  activeCallerForSource,
  armStoreTimer,
  retainQueryProviderRetirement,
  startQuery,
  startQueryRequest,
} from "./query-request.ts";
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
import { createPhysicalCompletion } from "./retirement.ts";

export interface ProgressCall {
  readonly entries: readonly QueryProgressCohortEntry<unknown, unknown>[];
  readonly assertCurrent: () => void;
  readonly providerScope?: QueryProviderScope;
  readonly admitStore?: (identity: object) => void;
  admitted(): void;
}

interface QueryMemberRegistration {
  readonly state: GraphRuntimeState<any>;
  readonly query: QueryDefinition<any, unknown, any, any>;
  readonly acquire: (args: readonly unknown[], call: ProgressCall) => unknown;
}

const queryMembers = new WeakMap<object, QueryMemberRegistration>();

interface QueryAcquisition {
  readonly scope: QueryProviderScope | undefined;
  readonly runtime: StoreRuntime<unknown>;
  readonly epoch: number;
  readonly lifecycle: number;
}

const queryRuntimeByStore = new WeakMap<object, QueryAcquisition>();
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
    scope: caller.providerScope,
    runtime: native,
    epoch: runtime.graph.__runtime.resetEpoch,
    lifecycle: runtime.lifecycle.peek(),
  });
  const issuedLease = queryRuntimeByStore.get(store)!;

  registerPullLease(store, native, () => {
    const state = native.graph.__runtime;

    return (
      caller.providerScope?.closed !== true &&
      !state.disposed &&
      !native.disposed &&
      !native.dropped &&
      state.stores.get(native.key) === native &&
      state.resetEpoch === issuedLease.epoch &&
      reactiveInternal.signalValue(native.lifecycle) === issuedLease.lifecycle
    );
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
  return acquireQueryWithProgress(member, args, entries, assertCurrent);
}

function acquireQueryWithProgress<T, P>(
  member: object,
  args: readonly unknown[],
  entries: readonly QueryProgressCohortEntry<T, P>[],
  assertCurrent?: () => void,
  providerScope?: QueryProviderScope,
  admitStore?: (identity: object) => void,
): QueryStore<T, P> {
  const invoke = queryMemberRegistration(member)?.acquire;

  if (invoke === undefined) throw new TypeError("Expected a genuine query member.");

  if (assertCurrent !== undefined && typeof assertCurrent !== "function")
    throw new TypeError("Query acquisition authority must be a function.");

  if (!Array.isArray(args)) throw new TypeError("Expected query arguments.");
  let guard = assertCurrent;

  return invoke(args, {
    entries: entries as readonly QueryProgressCohortEntry<unknown, unknown>[],
    providerScope,
    admitStore,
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

const queryStoreIdentities = new WeakMap<object, object>();

/** @internal Match acquisitions without exposing the underlying value readable. */
export function queryStoreIdentity(value: object): object {
  let identity = queryStoreIdentities.get(value);

  if (identity === undefined) {
    identity = Object.freeze(Object.create(null) as object);
    queryStoreIdentities.set(value, identity);
  }

  return identity;
}

/**
 * Own the providers admitted through one acquired Query caller.
 * @param member Query member of the original Graph.
 * @param args Input and optional Store settings.
 * @param entries Progress observers for the acquisition.
 * @param assertCurrent Check that the acquisition is still allowed.
 * @param admitStore Receives the same opaque identity as a scoped passive claim on this Store.
 * Throw synchronously to refuse the acquisition before configuration or provider dispatch.
 * @returns A one-use acquisition with a close operation and a promise for admitted work.
 */
export function prepareQueryProviderCall<I, T, P>(
  member: (input: I, options?: StoreOptions<T>) => QueryStore<T, P>,
  args: readonly [input: I, options?: StoreOptions<T>],
  entries: readonly QueryProgressCohortEntry<T, P>[],
  assertCurrent?: () => void,
  admitStore?: (identity: object) => void,
) {
  const provider = prepareQueryProviderWork<QueryStore<T, P>>((scope): QueryStore<T, P> =>
    inProvider(provider, scope, () =>
      acquireQueryWithProgress(member, args, entries, assertCurrent, scope, admitStore),
    ),
  );

  return rememberPrepared(provider);
}

/** Retain the actual providers selected by one live or delivered Query caller. @internal */
export function prepareQueryProviderWork<Result>(acquire: (scope: QueryProviderScope) => Result) {
  const completion = createPhysicalCompletion<void>();
  const providers = new Set<QueryRequest>();
  let used = false;
  let acquiring = false;
  let closed = false;
  let removeCaller: (() => void) | undefined;
  let beforeClose: (() => void) | undefined;
  const finish = (): void => {
    if (closed && !acquiring && providers.size === 0) completion.resolve();
  };
  const close = (): void => {
    if (closed) return;
    beforeClose?.();
    closed = true;

    try {
      removeCaller?.();
    } finally {
      beforeClose = undefined;
      removeCaller = undefined;
      finish();
    }
  };
  const providerScope: QueryProviderScope = {
    close,
    retired: completion.promise,
    get closed() {
      return closed;
    },
    connect(remove, check) {
      beforeClose = check;
      if (closed) throw new AbortError("The Query caller has retired.");
      removeCaller = remove;
    },
    retain(request) {
      if (providers.has(request)) return;
      providers.add(request);
      retainQueryProviderRetirement(request, () => {
        providers.delete(request);
        finish();
      });
    },
  };

  return Object.freeze({
    retired: completion.promise,
    close,
    acquire(): Result {
      if (used || closed) throw new TypeError("The prepared Query acquisition cannot be reused.");
      used = true;
      acquiring = true;

      try {
        return acquire(providerScope);
      } catch (cause) {
        close();
        throw cause;
      } finally {
        acquiring = false;
        finish();
      }
    },
  });
}

/** Associate a caller with the provider scope reserved before its acquisition. @internal */
export function attachQueryProviderScope<T>(
  caller: QueryCaller<T>,
  scope: QueryProviderScope,
): void {
  const { runtime } = caller;
  const owned = () =>
    reactiveInternal
      .signalValue(runtime.predictionStack)
      .filter((layer) => layer.queryOwner === scope);

  scope.connect(
    () => {
      const position = runtime.callers.indexOf(caller);

      if (position !== -1) {
        runtime.queryDeadline = undefined;
        runtime.callers.splice(position, 1);
      }

      if (runtime.source === caller) runtime.source = runtime.callers.at(-1);

      // A removed caller no longer receives status updates from the shared Store.
      const pending = caller.pendingReadiness;

      if (pending) {
        caller.pendingReadiness = undefined;

        for (const cancel of pending) {
          try {
            cancel();
          } catch (cause) {
            reportContinuationError(runtime.graph.__runtime, cause);
          }
        }
      }

      if (
        position !== -1 &&
        Number.isFinite(caller.windowMs) &&
        runtime.timer !== undefined &&
        !runtime.disposed &&
        !runtime.graph.__runtime.disposed
      ) {
        try {
          armStoreTimer(runtime);
        } catch (cause) {
          reportContinuationError(runtime.graph.__runtime, cause);
        }
      }

      if (!runtime.disposed && !runtime.graph.__runtime.disposed) {
        reactiveInternal.batch(() => {
          for (const layer of owned()) removePrediction(runtime, layer.id);
        });
      }
    },
    () => {
      if (owned().length > 0) reactiveInternal.assertWritesAllowed(runtime.predictionStack);
    },
  );
  caller.providerScope = scope;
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

  const { runtime } = entry;
  const state = runtime.graph.__runtime;

  const isCurrent = (): boolean => queryAcquisitionCurrent(entry);

  const active = computed(() => {
    state.resetVersion.get();
    runtime.lifecycle.get();

    return isCurrent();
  });

  return Object.freeze({ active, isCurrent });
}

/** Resolve only a native Query acquisition and its original lifetime. @internal */
export function queryPredictionTarget(store: object) {
  const entry = queryRuntimeByStore.get(store);

  if (!entry) throw new TypeError("Expected a native Query store");
  const reference = new WeakRef(entry.runtime);
  const provider = entry.scope && new WeakRef(entry.scope);
  const { epoch, lifecycle } = entry;

  return () => {
    const runtime = reference.deref();
    const scope = provider?.deref();

    if (!runtime || (provider && !scope)) return;
    const current = () =>
      !scope?.closed &&
      runtime.keyedKind === "query" &&
      queryAcquisitionCurrent({ runtime, epoch, lifecycle, scope });

    if (current()) return { runtime, scope, current };
  };
}

function queryAcquisitionCurrent({ runtime, epoch, lifecycle }: QueryAcquisition): boolean {
  const state = runtime.graph.__runtime;

  return (
    !state.disposed &&
    !runtime.disposed &&
    !runtime.dropped &&
    state.stores.get(runtime.key) === runtime &&
    state.resetEpoch === epoch &&
    reactiveInternal.signalValue(runtime.lifecycle) === lifecycle
  );
}

interface ObservedQueryPublication {
  /** Checks the accepted write, even if equality kept the previous value. */
  isLatestWrite(): boolean;
  /** Also requires that the Store retained the exact input. */
  isCurrent(): boolean;
}

/** Whether this current genuine Query Store has a transferable committed base. @internal */
export function queryStoreHasTransferBase(store: QueryStore<unknown, unknown>): boolean {
  const entry = queryRuntimeByStore.get(store);

  return (
    entry !== undefined &&
    queryAcquisitionCurrent(entry) &&
    entry.runtime.snapshot &&
    entry.runtime.hasCommitted
  );
}

/**
 * Publish a current observation beneath any active predictions. Supplying the
 * exact active execution lets an accepted observation take over its value.
 * That request still settles normally, including progress, failure and freshness.
 */
export function publishObservedQueryValue<T, P>(
  store: QueryStore<T, P>,
  value: T,
  eligible: () => boolean,
  execution?: object,
): false | ObservedQueryPublication {
  const entry = queryRuntimeByStore.get(store);

  if (entry === undefined) throw new TypeError("The value is not an Aeolia query store");
  const { runtime } = entry;
  const state = runtime.graph.__runtime;
  const isCurrent = (): boolean => queryAcquisitionCurrent(entry) && runtime.keyedKind === "query";
  const request = execution === undefined ? undefined : runtime.activeRequest;
  const valid = (): boolean =>
    isCurrent() &&
    (execution === undefined ||
      (request !== undefined &&
        request.progressIdentity === execution &&
        !request.controller.signal.aborted &&
        !request.settled &&
        !request.superseded &&
        runtime.activeRequest === request &&
        runtime.generation === request.generation &&
        state.resetEpoch === request.resetEpoch &&
        runtime.queryProgressAuthority?.current.execution === execution &&
        runtime.queryProgressAuthority.current.status === "active"));
  const mayPublish = (): boolean => valid() && eligible() && valid();

  if (!mayPublish()) return false;
  reactiveInternal.assertWritesAllowed(runtime.committed);
  interact(state);
  if (!mayPublish()) return false;

  const write = reactiveInternal.prepareStateWrite(runtime.committed, value);

  if (!mayPublish() || !write.current()) return false;

  try {
    reactiveInternal.batch(() => {
      runtime.dropped = false;
      write.publish();
      if (request) request.retainCommitted = true;
      finishCommittedPublication(runtime);
    });
  } finally {
    armStoreTimer(runtime);
  }

  return Object.freeze({
    isLatestWrite: () => isCurrent() && write.publishedCurrent(),
    isCurrent: () => isCurrent() && write.publishedValueCurrent(),
  });
}

export function addCaller<T>(runtime: StoreRuntime<T>, caller: QueryCaller<T>): void {
  if (caller.providerScope?.closed) throw new AbortError("The Query caller has retired.");

  if (!runtime.callers.includes(caller)) {
    runtime.queryDeadline = undefined;
    runtime.callers.push(caller);
  }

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
  if (caller.providerScope?.closed) throw new AbortError("The Query caller has retired.");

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
  let cancel: (() => void) | undefined;
  const promise = new Promise<T>((resolve, reject) => {
    const finish = (complete: () => void): void => {
      if (settled) return;
      settled = true;
      if (cancel) caller.pendingReadiness?.delete(cancel);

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

    if (caller.providerScope) {
      cancel = () => finish(() => reject(new AbortError("The Query caller has retired.")));

      if (caller.providerScope.closed) {
        cancel();
        return;
      }

      caller.pendingReadiness ??= new Set();
      caller.pendingReadiness.add(cancel);
    }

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
  return revalidateInScope(runtime, caller, options);
}

function revalidateInScope<T>(
  runtime: StoreRuntime<T>,
  caller: QueryCaller<T>,
  options?: { readonly abortSignal?: AbortSignal },
  admission?: Parameters<typeof startQuery>[5],
): Promise<void> {
  assertStoreOpen(runtime);
  if (caller.providerScope?.closed) throw new AbortError("The Query caller has retired.");

  if (options !== undefined && !isCancellationOptions(options, () => assertStoreOpen(runtime)))
    throw new TypeError("Invalid query revalidation options.");

  assertStoreOpen(runtime);
  const abortSignal = options?.abortSignal ?? caller.abortSignal;

  admission?.assertCurrent();
  assertStoreOpen(runtime);
  nextGeneration(runtime.generation);
  addCaller(runtime, caller);

  if (admission) {
    const request = startQueryRequest(runtime, caller, true, abortSignal, false, admission);

    if (!request) throw new AbortError("Forced Query acquisition lost admission.");
    return request.promise;
  }

  return startQuery(runtime, caller, true, abortSignal);
}

export function queryReadableActivation<T>(runtime: StoreRuntime<T>): () => void {
  return () => {
    if (!runtime.refreshOnActivation || runtime.source === undefined) return;
    const activeCaller = activeCallerForSource(runtime, runtime.source);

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

  if (progressCall?.admitStore) {
    progressCall.admitStore(queryStoreIdentity(runtime.store.value));
    assertCurrent();
  }

  configureKeyedValue(runtime, query, options);
  assertCurrent();
  const abortSignal = options?.abortSignal;

  assertCurrent();
  const caller = createCaller(runtime, query, input, window, abortSignal);
  const providerScope = progressCall?.providerScope;

  if (providerScope !== undefined) attachQueryProviderScope(caller, providerScope);

  addCaller(runtime, caller);
  if (providerScope?.closed) throw new AbortError("The Query caller has retired.");
  runtime.keyedKind = "query";
  runtime.source = providerScope === undefined ? { query, input } : caller;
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
    if (providerScope?.closed) throw new AbortError("The Query caller has retired.");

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

    const explicit = explicitFor(providerScope);

    if (explicit !== undefined && admission !== undefined)
      explicit.promise = revalidateInScope(runtime, caller, explicit.options, admission);
    else if (queryIsStale(caller))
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
