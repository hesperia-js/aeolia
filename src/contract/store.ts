import type { Readable, Store, StoreDefinition, StreamStatus } from "./types.ts";
import { storeKey } from "./identity.ts";
import { Fault } from "../fault.ts";
import type { Unsubscribe } from "../fault.ts";
import { storeSubscribe } from "../subscribe.ts";
import { __internal as reactiveInternal, computed, signal, subscribe } from "../reactive.ts";
import { assertStoreOpen, graphFault } from "./faults.ts";
import type { GraphRuntimeState, Prediction, StoreRuntime } from "./runtime.ts";
import {
  configureDeclaredStore,
  issue,
  nextGeneration,
  predictionFault,
  publishCommittedValue,
  recordLanding,
} from "./store-state.ts";
import {
  endStream,
  interact,
  isLive,
  scheduleSweep,
  touch,
  updateCollectionCandidate,
} from "./collection.ts";
import { armStoreTimer } from "./query-request.ts";
import { nativeTransferReadables, runtimeByStore } from "./registry.ts";

export const STORE_ABSENT = Symbol("aeolia.store-absent");

export function storeEquals<T>(
  runtime: StoreRuntime<T>,
  a: T | undefined,
  b: T | undefined,
): boolean {
  if (a === undefined && b === undefined) return true;
  if (a === undefined || b === undefined) return false;

  try {
    return runtime.equals(a, b);
  } catch {
    graphFault(runtime.graph.__runtime, new Fault("equals", [runtime.key as string]));
    return false;
  }
}

interface StoreReadableObservation {
  readonly isValue?: boolean;
  readonly isAvailability?: boolean;
  readonly armsFreshness?: boolean;
}

export function observeStoreReadable<T>(
  runtime: StoreRuntime<T>,
  readable: Readable<unknown>,
  observation: StoreReadableObservation = {},
): void {
  const state = runtime.graph.__runtime;

  reactiveInternal.bindSubscriptionScope(readable, state.subscriptionScope);
  runtime.readStops.push(
    reactiveInternal.onActualRead(readable, () => {
      assertStoreOpen(runtime);
      touch(runtime);
    }),
  );
  runtime.livenessStops.push(
    reactiveInternal.onLivenessChange(readable, (live) => {
      runtime.liveReadableCount += live ? 1 : -1;
      if (runtime.liveReadableCount < 0) runtime.liveReadableCount = 0;
      if (observation.isValue === true) runtime.valueLive = live;
      if (observation.isAvailability === true) runtime.availabilityLive = live;

      if (runtime.stream !== undefined) {
        if (live) runtime.stream.unobservedSince = undefined;
        else if (!isLive(runtime)) runtime.stream.unobservedSince = Date.now();
      }

      if (live) {
        touch(runtime);

        if (
          observation.isAvailability !== true &&
          (runtime.keyedKind !== "stream" || observation.isValue === true)
        )
          runtime.onReadableActivation?.();

        if (observation.armsFreshness === true && !runtime.disposed && !state.disposed)
          armStoreTimer(runtime);
      }

      updateCollectionCandidate(runtime);
      scheduleSweep(state);
    }),
  );
}

export function subscribeStore<T>(
  runtime: StoreRuntime<T>,
  observer: (value: T) => void,
): Unsubscribe {
  assertStoreOpen(runtime);
  const presentValue = computed<symbol | T | undefined>(
    () => {
      runtime.lifecycle.get();
      // Disposal clears presence before notifying lifecycle readers.
      runtime.presence.get();
      if (runtime.disposed || runtime.graph.__runtime.disposed) return STORE_ABSENT;
      const value = runtime.value.get();

      return runtime.store.available.get() ? value : STORE_ABSENT;
    },
    {
      equals: () => false,
      label: `store:${String(runtime.key)}:subscription-value`,
    },
  );

  reactiveInternal.bindSubscriptionScope(presentValue, runtime.graph.__runtime.subscriptionScope);
  return subscribe(presentValue, (value) => {
    if (value !== STORE_ABSENT) observer(value as T);
  });
}

function isQueryWrite<T>(runtime: StoreRuntime<T>): boolean {
  return !runtime.declared && runtime.keyedKind === "query" && runtime.streamSource === undefined;
}

export function directWrite<T>(runtime: StoreRuntime<T>, value: T): void {
  assertStoreOpen(runtime);
  reactiveInternal.assertWritesAllowed(runtime.committed);

  const isQuery = isQueryWrite(runtime);

  if (!isQuery) issue(runtime);
  interact(runtime.graph.__runtime);

  try {
    if (isQuery) {
      runtime.dropped = false;
      reactiveInternal.batch(() => publishCommittedValue(runtime, value));
    } else {
      recordLanding(runtime, value);
    }
  } finally {
    if (!runtime.disposed && !runtime.graph.__runtime.disposed) armStoreTimer(runtime);
  }
}

export function makeStore<T>(
  state: GraphRuntimeState<any>,
  key: ReturnType<typeof storeKey>,
  definition?: StoreDefinition<T>,
  retain = true,
): StoreRuntime<T> {
  let runtime!: StoreRuntime<T>;
  const committed = signal<T | undefined>(definition?.initial, {
    label: `store:${String(key)}:committed`,
    equals: (a, b) => storeEquals(runtime, a, b),
  });
  const hasCommittedSignal = signal(definition != null, {
    label: `store:${String(key)}:has-committed`,
  });
  const predictionStack = signal<readonly Prediction<T>[]>([], {
    label: `store:${String(key)}:predictions`,
  });
  const presence = signal(definition != null, {
    label: `store:${String(key)}:presence`,
  });
  const lifecycle = signal(0, { label: `store:${String(key)}:lifecycle` });
  const errorCell = signal<unknown>(undefined, { label: `store:${String(key)}:error` });
  const streamStatusCell = signal<StreamStatus>("empty", {
    label: `store:${String(key)}:stream-status`,
  });
  const error = computed(
    () => {
      runtime.lifecycle.get();
      assertStoreOpen(runtime);
      return errorCell.get();
    },
    { label: `store:${String(key)}:error-read` },
  );
  const streamStatus = computed(
    () => {
      runtime.lifecycle.get();
      assertStoreOpen(runtime);
      return streamStatusCell.get();
    },
    { label: `store:${String(key)}:stream-status-read` },
  );
  const folded = computed(
    () => {
      runtime.lifecycle.get();
      assertStoreOpen(runtime);
      let predictions = reactiveInternal.signalValue(predictionStack);

      try {
        // A projector or fault observer can retire an owner or land a new base.
        // Never expose the stale prefix to another layer. Allow one restart per
        // original layer so reentrant writes cannot keep this read running forever.
        for (let remaining = predictions.length; remaining >= 0; remaining--) {
          const base = reactiveInternal.signalValue(committed);
          let result = base;

          let stable = true;

          for (const prediction of predictions) {
            result = prediction.apply(result);
            const current = reactiveInternal.signalValue(predictionStack);

            if (
              current !== predictions ||
              !Object.is(reactiveInternal.signalValue(committed), base)
            ) {
              assertStoreOpen(runtime);
              predictions = current;
              stable = false;
              break;
            }
          }

          if (stable) return result;
        }

        throw predictionFault(runtime);
      } finally {
        // Transfer must witness the same revisions as the result, even for a cold read.
        committed.get();
        predictionStack.get();
      }
    },
    { equals: (a, b) => storeEquals(runtime, a, b), label: `store:${String(key)}` },
  );
  const available = computed(
    () => {
      lifecycle.get();
      assertStoreOpen(runtime);
      if (presence.get()) return true;
      const predictions = predictionStack.get();

      if (predictions.length === 0) return false;
      // Check effective predictions without adding a live dependency on the value.
      committed.get();
      folded.peek();
      assertStoreOpen(runtime);
      return predictionStack.peek().some((prediction) => !prediction.dead) || presence.peek();
    },
    { label: `store:${String(key)}:available` },
  );

  const store: Store<T> = {
    key,
    graph: state.graph.id,
    value: folded,
    available,
    set(value: T): void {
      directWrite(runtime, value);
    },
    update(next: (current: T | undefined) => T): void {
      assertStoreOpen(runtime);
      reactiveInternal.assertWritesAllowed(runtime.committed);
      if (!isQueryWrite(runtime)) nextGeneration(runtime.generation);
      interact(state);
      directWrite(runtime, next(reactiveInternal.signalValue(runtime.committed)));
    },
  };

  Object.defineProperty(store, storeSubscribe, {
    configurable: false,
    enumerable: false,
    value: (observer: (value: T) => void): Unsubscribe => subscribeStore(runtime, observer),
  });
  runtime = {
    graph: state.graph,
    key,
    store,
    committed,
    hasCommittedSignal,
    predictionStack,
    presence,
    value: folded,
    lifecycle,
    error,
    errorCell,
    streamStatusCell,
    streamStatus,
    callers: [],
    requests: new Set(),
    livenessStops: [],
    readStops: [],
    streamToken: undefined,
    ...(definition?.initial === undefined ? {} : { initial: definition.initial }),
    equals: definition?.equals ?? Object.is,
    snapshot: definition?.snapshot ?? false,
    configured: definition != null,
    declared: definition != null,
    initialSpecified: definition != null,
    equalsSpecified: definition?.equals != null,
    snapshotSpecified: definition?.snapshot != null,
    hasCommitted: definition != null,
    failing: false,
    recoveryDisarmed: false,
    invalidated: false,
    ...(definition === undefined ? {} : { lastLandingAt: Date.now() }),
    refreshOnActivation: false,
    generation: 0,
    lastInteraction: Date.now(),
    collectionIndex: -1,
    liveReadableCount: 0,
    progressReadableCount: 0,
    availabilityLive: false,
    readyWaiterCount: 0,
    valueLive: false,
    dropped: false,
    disposed: false,
  };
  const report = (fault: Fault): void => graphFault(state, fault);

  for (const readable of [
    committed,
    hasCommittedSignal,
    predictionStack,
    presence,
    folded,
    available,
    lifecycle,
    errorCell,
    error,
    streamStatusCell,
    streamStatus,
  ])
    reactiveInternal.bindReadable(readable, { graphId: state.graph.id, reportFault: report });

  observeStoreReadable(runtime, folded, { isValue: true, armsFreshness: true });
  observeStoreReadable(runtime, available, { isAvailability: true });
  observeStoreReadable(runtime, error, { armsFreshness: true });
  const native = runtime as StoreRuntime<unknown>;

  runtimeByStore.set(store, native);

  for (const [facet, readable] of Object.entries({
    committed,
    predictions: predictionStack,
    presence,
    value: folded,
    available,
    lifecycle,
    "error-cell": errorCell,
    error,
    "stream-status-cell": streamStatusCell,
    "stream-status": streamStatus,
  }))
    nativeTransferReadables.set(readable, { runtime: native, facet });

  if (definition != null && retain) touch(runtime);
  return runtime;
}

/** End one scope-owned Store without retiring other addresses on the Graph. @internal */
export function disposeScopedStore(runtime: StoreRuntime<unknown>, reason?: unknown): void {
  const state = runtime.graph.__runtime;

  if (!state.scopedStores.has(runtime)) return;
  const failures: unknown[] = [];
  const attempt = (action: () => void): void => {
    try {
      action();
    } catch (error) {
      failures.push(error);
    }
  };
  const session = runtime.stream;

  if (session !== undefined && !session.ended)
    attempt(() => endStream(runtime, session, "closed", undefined, { abortReason: reason }));

  state.scopedStores.delete(runtime);
  runtime.onScopedInvalidation = undefined;
  runtime.disposed = true;
  runtime.streamSource = undefined;
  updateCollectionCandidate(runtime);
  for (const stop of runtime.livenessStops.splice(0)) attempt(stop);
  for (const stop of runtime.readStops.splice(0)) attempt(stop);
  attempt(() => runtime.lifecycle.update((value) => value + 1));

  if (failures.length === 1) throw failures[0];

  if (failures.length > 1)
    throw new AggregateError(failures, "Several scoped Stream cleanup operations failed");
}

export function getOrCreateStore<T>(
  state: GraphRuntimeState<any>,
  key: ReturnType<typeof storeKey>,
  definition?: StoreDefinition<T>,
): StoreRuntime<T> {
  interact(state);
  const existing = state.stores.get(String(key));

  if (existing != null) {
    if (definition != null) configureDeclaredStore(existing as StoreRuntime<T>, definition);
    touch(existing);
    return existing as StoreRuntime<T>;
  }

  const runtime = makeStore(state, key, definition);

  state.stores.set(String(key), runtime as StoreRuntime<unknown>);
  return runtime;
}
