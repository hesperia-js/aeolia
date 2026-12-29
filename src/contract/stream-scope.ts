import { __internal as reactive, computed, signal, subscribe } from "../reactive.ts";
import { storeSubscribe } from "../subscribe.ts";
import { endStream, isLive, touch, updateCollectionCandidate } from "./collection.ts";
import { observeGraphDisposal } from "./engine.ts";
import { AbortError, assertGraphOpen, graphFault, reportContinuationError } from "./faults.ts";
import { storeKey } from "./identity.ts";
import type { StoreKey } from "./identity.ts";
import { prepareScopedStreamClaim, registeredStreamMember } from "./passive-query.ts";
import type { PassiveTransferClaim } from "./passive-query.ts";
import { graphRuntimeByGraph, runtimeByStore } from "./registry.ts";
import { resetScopedStore } from "./reset.ts";
import {
  beginPhysicalWork,
  finishPhysicalWork,
  physicalCleanup,
  prepareResourceRetirement,
} from "./retirement.ts";
import type {
  GraphRuntimeState,
  OrdinaryStreamDetachment,
  OrdinaryStreamTerminal,
  StoreRuntime,
  StreamSession,
} from "./runtime.ts";
import { configureKeyedValue, issue } from "./store-state.ts";
import { disposeScopedStore, makeStore, STORE_ABSENT } from "./store.ts";
import {
  activateStreamSession,
  prepareStreamSession,
  publishScopedStreamValue,
  registerNativeStreamView,
  registerScopedStreamView,
} from "./stream.ts";
import type { Graph, MemberOf, Readable, StreamDefinition, StreamStore } from "./types.ts";

/** Own streams on one Graph without sharing their Stores with other scopes. */
export interface StreamScope {
  /** True until the scope or its Graph starts closing. */
  readonly active: Readable<boolean>;
  /**
   * Look up an ordinary Stream without running its key or opening its source.
   *
   * @param definition - The original Stream definition in the Graph's contract.
   * @param member - The member the Graph issued for this definition.
   * @returns The same binding on subsequent calls for this member in this scope.
   * @throws TypeError for a retired scope, a foreign member or a mismatched definition.
   * @throws A {@link Fault} if the Graph has been disposed.
   */
  bind<I, T, K extends string>(
    definition: StreamDefinition<I, T, K>,
    member: NoInfer<MemberOf<StreamDefinition<I, T, K>>>,
  ): ScopedStreamBinding<I, T>;
  /**
   * Close this scope immediately. Sessions in other scopes stay independent.
   *
   * @param reason - Reason for closing this scope's current sessions.
   * @returns One promise for the original reads and cleanup, including work from
   * earlier sessions. Owned cleanup errors reject it with the cause or an AggregateError.
   * @throws A {@link Fault} synchronously if the first call occurs with writes restricted.
   */
  retire(reason?: unknown): Promise<void>;
}

/** A scoped binding to one actual Graph member and definition. */
export interface ScopedStreamBinding<I, T> {
  /**
   * Resolve the key once and prepare a session without opening the source.
   *
   * @param input - Input for the key and, on first activation, the source.
   * @returns A dormant session or the exact active session for this key.
   * @throws If the key fails, the binding has expired, another opening is
   * incomplete, or the previous session is still detaching.
   * @throws A {@link Fault} if replacing a previous session, resetting a
   * dropped Store or consuming an import would require a restricted write.
   */
  prepare(input: I): ScopedStreamSession<T>;
  /**
   * Reserve an address without evaluating the key or opening a source.
   * Keep a committed local value, including undefined. A prepared or active
   * session that has no value stays empty until a local write or message.
   *
   * @param key - The original nonempty key string without normalization.
   * @returns A dormant claim. Discard unused claims and await their retirement.
   * @throws If the key is invalid, the binding expired, or the address is
   * reserved, changing or unable to establish a stable local state.
   */
  prepareAdoption(key: string): PassiveTransferClaim<T, never, StreamStore<T>>;
}

/** A fixed Stream view and its exact opening lifetime. */
export interface ScopedStreamSession<T> {
  /** Reads and projections stay on this session even after another session opens. */
  readonly store: StreamStore<T>;
  /** The exact signal passed to the source at activation. */
  readonly abortSignal: AbortSignal;
  /** Resolves on logical detachment, before physical cleanup necessarily finishes. */
  readonly detached: Promise<{
    /** Empty after collection, closed on completion or cancellation, failed on source error. */
    readonly status: "empty" | "closed" | "failed";
    /** Original failure or close reason, if supplied. */
    readonly reason: unknown;
  }>;
  /** Waits for the original opening, reads and iterator return. Rejects on owned cleanup failure. */
  readonly retired: Promise<void>;
  /** Whether this session still owns its scoped address. */
  isCurrent(): boolean;
  /**
   * Start the original source at most once. Source errors reach the Store and detachment.
   *
   * @throws TypeError if a session ended before its first activation.
   * @throws A {@link Fault} if writes are restricted on first activation.
   */
  activate(): void;
  /**
   * End this session. Calling close again has no effect.
   *
   * @param reason - Reason to pass to the session's abort signal and detachment.
   * @throws A {@link Fault} before closing a live session if writes are restricted.
   */
  close(reason?: unknown): void;
}

interface ScopeRecord {
  readonly state: GraphRuntimeState<any>;
  readonly subscriptionScope: GraphRuntimeState<any>["subscriptionScope"];
  readonly retirement: ReturnType<typeof prepareResourceRetirement>;
  readonly bindings: Map<object, BindingRecord>;
  readonly addresses: Set<ScopedAddress>;
  open: boolean;
}

interface BindingRecord {
  readonly scope: ScopeRecord;
  readonly definition: StreamDefinition<unknown, unknown>;
  readonly member: object;
  readonly binding: ScopedStreamBinding<unknown, unknown>;
  readonly addresses: Map<StoreKey, ScopedAddress>;
  readonly addressReads: Map<StoreKey, { count: number }>;
}

interface ScopedAddress {
  readonly binding: BindingRecord;
  readonly runtime: StoreRuntime<unknown>;
  session?: ScopedOpening;
  pending?: { revoke?: () => void };
  waiting?: WaitingViews;
  preparing: boolean;
}

interface ScopedOpening {
  readonly native: StreamSession<unknown>;
  readonly view: ScopedStreamSession<unknown>;
  readonly attachDemand: (store: StreamStore<unknown>) => void;
  canReplace: boolean;
  phase: "prepared" | "opening" | "active";
}

// Empty and committed views can both wait for the first actual session.
// Only the physical Store establishes whether a value is present.
interface WaitingViews {
  readonly selectStore: ReturnType<typeof signal<StreamStore<unknown> | undefined>>;
  readonly views: StreamStore<unknown>[];
  opening?: ScopedOpening;
}

const scopedBindings = new WeakMap<object, BindingRecord>();
const scopedAddresses = new WeakMap<StoreRuntime<unknown>, ScopedAddress>();
const scopedViews = new WeakMap<object, { address: ScopedAddress; current: () => boolean }>();

function assertScopeOpen(scope: ScopeRecord): void {
  assertGraphOpen(scope.state);
  if (!scope.open) throw new TypeError("The Stream scope has retired");
}

function addressIsCurrent(address: ScopedAddress): boolean {
  const { binding, runtime } = address;
  const { scope } = binding;

  return (
    scope.open &&
    !scope.state.disposed &&
    !runtime.disposed &&
    scope.state.scopedStores.has(runtime) &&
    binding.addresses.get(runtime.key) === address
  );
}

function addressFor(binding: BindingRecord, key: StoreKey): ScopedAddress {
  const previous = binding.addresses.get(key);

  if (previous !== undefined) return previous;

  const { scope } = binding;
  const runtime = makeStore(scope.state, key, undefined, false);
  const address: ScopedAddress = { binding, runtime, preparing: true };

  // The physical Store is never exposed. Individual session views own its demand.
  for (const stop of runtime.livenessStops.splice(0)) stop();
  for (const stop of runtime.readStops.splice(0)) stop();

  binding.addressReads.delete(key);
  binding.addresses.set(key, address);
  scope.addresses.add(address);
  runtime.scopedValueRevision = 0;
  scope.state.scopedStores.add(runtime);
  scopedAddresses.set(runtime, address);
  runtime.onScopedInvalidation = (event) => {
    address.waiting = undefined;
    if (event === "reset") return;
    if (binding.addresses.get(key) !== address) return;
    binding.addresses.delete(key);
    scope.addresses.delete(address);

    try {
      address.pending?.revoke?.();
    } finally {
      disposeScopedStore(runtime);
    }
  };

  try {
    configureKeyedValue(runtime, binding.definition, undefined, false, false);
    runtime.keyedKind = "stream";

    if (!addressIsCurrent(address)) throw new AbortError("Scoped Store preparation was revoked");
  } catch (cause) {
    try {
      disposeScopedStore(runtime);
    } catch (cleanupCause) {
      reportContinuationError(scope.state, cleanupCause);
    } finally {
      binding.addresses.delete(key);
      scope.addresses.delete(address);
    }

    throw cause;
  } finally {
    address.preparing = false;
  }

  return address;
}

function terminalValue(terminal: OrdinaryStreamTerminal | undefined) {
  if (terminal?.kind === "sample") return terminal;
  if (terminal?.kind === "fault") throw terminal.cause;
  throw new TypeError("The scoped Stream has no current terminal capture");
}

function makeScopedView(
  address: ScopedAddress,
  native: StreamSession<unknown>,
  detached: Readable<OrdinaryStreamDetachment | undefined>,
  isCurrent: () => boolean,
): StreamStore<unknown> {
  const { runtime } = address;
  const { scope } = address.binding;
  const assertReadable = (): void => {
    assertScopeOpen(scope);

    if (native.ended && detached.peek() === undefined)
      throw new TypeError("The scoped Stream is sealing its terminal capture");
  };
  const assertWritable = (): void => {
    assertReadable();

    if (!isCurrent()) throw new TypeError("The scoped Stream session has retired");
    reactive.assertWritesAllowed(runtime.committed);
  };
  const facet = <T>(
    live: () => T,
    terminal: (receipt: OrdinaryStreamDetachment) => T,
  ): ReturnType<typeof computed<T>> => {
    const result = computed(() => {
      const receipt = detached.get() ?? native.terminal?.detachment;

      if (receipt !== undefined) return terminal(receipt);
      if (native.ended) throw new TypeError("The scoped Stream is sealing its terminal capture");
      return live();
    });

    reactive.bindReadable(result, {
      graphId: scope.state.graph.id,
      reportFault: (fault) => graphFault(scope.state, fault),
    });
    reactive.bindSubscriptionScope(result, scope.subscriptionScope);
    reactive.onActualRead(result, () => {
      assertReadable();
      if (isCurrent()) touch(runtime);
    });
    return result;
  };
  const value = facet(
    () => runtime.value.get(),
    () => terminalValue(native.terminal?.sample).value,
  );
  const available = facet(
    () => runtime.store.available.get(),
    () => terminalValue(native.terminal?.sample).available,
  );
  const write = (next: unknown): void => {
    assertWritable();

    if (!publishScopedStreamValue(runtime, isCurrent, next, issue(runtime), "store"))
      throw new AbortError("Scoped Stream write lost its original session");
  };
  const store: StreamStore<unknown> = {
    key: runtime.key,
    graph: runtime.graph.id,
    value,
    available,
    status: facet(
      () => runtime.streamStatus.get(),
      (receipt) => receipt.status,
    ),
    pending: facet(
      () => runtime.streamStatus.get() === "opening",
      () => false,
    ),
    error: facet(
      () => runtime.error.get(),
      (receipt) => (receipt.status === "failed" ? receipt.reason : undefined),
    ),
    set: write,
    update(next) {
      assertWritable();
      write(next(reactive.signalValue(runtime.committed)));
    },
  };

  Object.defineProperty(store, storeSubscribe, {
    value(observer: (item: unknown) => void) {
      assertReadable();
      const presentValue = computed(
        () => {
          if (!scope.open || scope.state.disposed) return STORE_ABSENT;
          return available.get() ? value.get() : STORE_ABSENT;
        },
        { equals: () => false },
      );

      reactive.bindSubscriptionScope(presentValue, scope.subscriptionScope);
      return subscribe(presentValue, (item) => {
        if (item !== STORE_ABSENT) observer(item);
      });
    },
  });
  Object.freeze(store);
  runtimeByStore.set(store, runtime);
  registerScopedStreamView(store, runtime, native);
  return store;
}

function prepare(binding: BindingRecord, input: unknown): ScopedStreamSession<unknown> {
  const { scope, definition, member } = binding;

  assertScopeOpen(scope);
  const epoch = scope.state.resetEpoch;
  const resolveKey = definition.key;
  const assertCurrent = (): void => {
    assertScopeOpen(scope);

    if (scope.state.resetEpoch !== epoch)
      throw new AbortError("Scoped Stream preparation crossed a graph reset");
  };

  assertCurrent();
  const key = storeKey(Reflect.apply(resolveKey, definition, [input]));

  assertCurrent();
  const address = addressFor(binding, key);
  const { runtime } = address;
  const previous = address.session;

  assertCurrent();

  if (address.preparing) throw new TypeError("The scoped Stream is preparing an opening");

  if (previous?.native.ended === false) {
    if (!previous.view.isCurrent() || previous.phase !== "active")
      throw new TypeError("The scoped Stream is completing an opening");

    return previous.view;
  }

  if (previous !== undefined && !previous.canReplace)
    throw new TypeError("The scoped Stream is completing detachment");

  // Refuse a write-restricted replacement before revoking the existing claim.
  if (previous !== undefined || runtime.dropped || address.waiting !== undefined)
    reactive.assertWritesAllowed(runtime.committed);

  address.preparing = true;
  const pending = address.pending;

  address.pending = undefined;
  const waiting = address.waiting;
  let preparedNative: StreamSession<unknown> | undefined;

  try {
    pending?.revoke?.();

    if (waiting === undefined && (previous !== undefined || runtime.dropped))
      resetScopedStore(runtime);

    assertCurrent();

    if (!addressIsCurrent(address)) throw new AbortError("Scoped Stream preparation was revoked");

    const detached = signal<OrdinaryStreamDetachment | undefined>(undefined);
    const liveFacets = new Set<Readable<unknown>>();
    const demandStops: (() => void)[] = [];
    let opening!: ScopedOpening;

    runtime.streamSource = { stream: definition, member, input };
    const native = prepareStreamSession(
      runtime,
      definition,
      undefined,
      undefined,
      assertCurrent,
      false,
      true,
      {
        owner: scope.retirement.owner,
        onDetached() {
          for (const stop of demandStops) stop();
          demandStops.length = 0;
          runtime.liveReadableCount -= liveFacets.size;
          liveFacets.clear();
          updateCollectionCandidate(runtime);
          detached.set(preparedNative?.terminal?.detachment);
        },
        // Register before exposing detached. Its first caller can then prepare
        // the successor even while the previous iterator is still returning.
        onDetachmentSettled() {
          if (opening !== undefined) opening.canReplace = true;
        },
      },
    );

    preparedNative = native;

    if (native?.retirement === undefined || native.detachment === undefined)
      throw new TypeError("The scoped Stream did not issue a native session");

    const isCurrent = (): boolean =>
      addressIsCurrent(address) &&
      address.session === opening &&
      runtime.stream === native &&
      !native.ended &&
      native.resetEpoch === scope.state.resetEpoch;
    const attachDemand = (store: StreamStore<unknown>): void => {
      if (!isCurrent()) return;

      for (const facet of [
        store.value,
        store.available,
        store.pending,
        store.status,
        store.error,
      ]) {
        const setLive = (live: boolean): void => {
          if (live && isCurrent() && !liveFacets.has(facet)) {
            liveFacets.add(facet);
            runtime.liveReadableCount++;
            native.unobservedSince = undefined;
          } else if (!live && liveFacets.delete(facet)) {
            runtime.liveReadableCount--;
            if (!isLive(runtime)) native.unobservedSince = Date.now();
          }

          if (isCurrent()) touch(runtime);
        };

        demandStops.push(reactive.onLivenessChange(facet, setLive));
        if (reactive.isLive(facet)) setLive(true);
      }
    };
    const view: ScopedStreamSession<unknown> = Object.freeze({
      store: makeScopedView(address, native, detached, isCurrent),
      abortSignal: native.controller.signal,
      detached: native.detachment.promise,
      retired: native.retirement.retired,
      isCurrent,
      activate() {
        if (opening.phase !== "prepared") return;
        if (!isCurrent()) throw new TypeError("The prepared scoped Stream has retired");
        reactive.assertWritesAllowed(runtime.streamStatusCell);
        opening.phase = "opening";
        activateStreamSession(runtime, definition, input, key, native);
        if (isCurrent() && native.consuming) opening.phase = "active";
      },
      close(reason?: unknown) {
        if (!isCurrent()) return;
        reactive.assertWritesAllowed(detached);
        endStream(runtime, native, "closed", undefined, { abortReason: reason });
      },
    });

    opening = { native, view, attachDemand, canReplace: false, phase: "prepared" };
    address.session = opening;
    attachDemand(view.store);
    scopedViews.set(view.store, {
      address,
      current: () =>
        address.session === opening &&
        address.waiting === undefined &&
        native.resetEpoch === scope.state.resetEpoch,
    });

    touch(runtime);

    if (waiting !== undefined) {
      const selection = reactive.prepareStateWrite(waiting.selectStore, view.store);

      for (const store of waiting.views) attachDemand(store);

      if (!isCurrent() || address.waiting !== waiting || !selection.current())
        throw new AbortError("The reserved Stream changed during preparation");

      for (const store of waiting.views) registerScopedStreamView(store, runtime, native);

      // Switch all published views together. A subscriber error after the switch
      // belongs to delivery and cannot turn this opening into an unused import.
      waiting.opening = opening;
      address.waiting = undefined;
      waiting.views.length = 0;

      try {
        selection.publish();
      } catch (cause) {
        if (!selection.publishedCurrent()) throw cause;
        reportContinuationError(scope.state, cause);
      }
    }

    return view;
  } catch (cause) {
    if (preparedNative !== undefined && !preparedNative.ended) {
      try {
        endStream(runtime, preparedNative, "failed", cause);
      } catch (cleanupCause) {
        reportContinuationError(scope.state, cleanupCause);
      }
    }

    if (waiting !== undefined && address.waiting === waiting && addressIsCurrent(address))
      address.session = previous;

    throw cause;
  } finally {
    address.preparing = false;
  }
}

/** Read the exact binding identity and source definition for transfer. */
export function readScopedStreamBinding(binding: object) {
  const record = scopedBindings.get(binding);

  return record === undefined || !record.scope.open || record.scope.state.disposed
    ? undefined
    : { state: record.scope.state, definition: record.definition, member: record.member };
}

/** Read a private address witness for a Graph-owned committed base. */
export function readScopedStreamAddress(runtime: StoreRuntime<unknown>) {
  const address = scopedAddresses.get(runtime);

  if (address === undefined) return undefined;
  const epoch = address.binding.scope.state.resetEpoch;
  const original = address.session;
  const waiting = address.waiting;
  const valueRevision = runtime.scopedValueRevision;
  const phase = original?.phase;
  const active = runtime.stream;

  return {
    runtime,
    valueRevision,
    binding: address.binding.binding,
    current: () =>
      addressIsCurrent(address) &&
      !address.preparing &&
      !runtime.dropped &&
      address.binding.scope.state.resetEpoch === epoch &&
      address.session === original &&
      address.waiting === waiting &&
      original?.phase === phase &&
      runtime.stream === active &&
      runtime.scopedValueRevision === valueRevision &&
      (original === undefined || !original.native.ended || original.canReplace),
  };
}

// A temporary reservation can disappear before seal. Remember only the
// addresses selected by outstanding captures, without allocating a Store.
function watchAddress(
  record: BindingRecord,
  key: StoreKey,
  releases: (() => void)[],
): () => boolean {
  const reads = record.addressReads;
  const witness = reads.get(key) ?? { count: 0 };

  if (witness.count === 0) reads.set(key, witness);
  witness.count++;
  releases.push(() => {
    witness.count--;
    if (witness.count === 0 && reads.get(key) === witness) reads.delete(key);
  });

  return () => reads.get(key) === witness;
}

function observeAddress(record: BindingRecord, key: StoreKey, releases: (() => void)[]) {
  const { scope } = record;
  const epoch = scope.state.resetEpoch;
  const address = record.addresses.get(key);
  const existing = address && readScopedStreamAddress(address.runtime);
  const unchanged = watchAddress(record, key, releases);
  const current = () =>
    scope.open &&
    !scope.state.disposed &&
    scope.state.resetEpoch === epoch &&
    unchanged() &&
    record.addresses.get(key) === address &&
    (!address || (!address.pending && existing?.current() === true));

  return { address, existing, current };
}

/**
 * Observe a binding and key without allocating a Store or consuming a waiting adoption.
 * @internal
 */
export function readScopedStreamKey(binding: object, key: string, releases: (() => void)[]) {
  const record = scopedBindings.get(binding);

  if (!record) throw new TypeError("Scoped capture requires a genuine Stream binding");

  assertScopeOpen(record.scope);
  const { address, current } = observeAddress(record, storeKey(key), releases);

  if (!current()) throw new TypeError("The scoped Stream address is changing");

  return { graph: record.scope.state.graph, runtime: address?.runtime, current };
}

/** A fixed view can only witness the address and session that issued it. */
export function readScopedStreamStore(store: object, releases: (() => void)[]) {
  const row = scopedViews.get(store);

  if (row === undefined) return undefined;

  const { binding, runtime } = row.address;
  const { address, existing, current } = observeAddress(binding, runtime.key, releases);

  if (address !== row.address || !existing) return undefined;

  return { ...existing, current: () => row.current() && current() };
}

/** Reserve a scoped address without replacing an existing local commitment. */
export function reserveScopedStreamStore(binding: object, key: StoreKey) {
  const record = scopedBindings.get(binding);

  if (record === undefined)
    throw new TypeError("Scoped adoption requires a genuine Stream binding");

  const { scope } = record;

  assertScopeOpen(scope);
  const epoch = scope.state.resetEpoch;
  const previous = record.addresses.get(key);
  const address = addressFor(record, key);
  const { runtime } = address;
  const original = address.session;
  const active = runtime.stream;
  const committed = runtime.hasCommitted;
  const existing = address.waiting;
  const local =
    existing === undefined && (committed || active !== undefined) ? original : undefined;
  const phase = local?.phase;

  // An ended session's terminal sample alone cannot prove that the Graph still holds its base.
  const sameBase = (): boolean => {
    if (local === undefined)
      return (
        runtime.hasCommitted === committed &&
        (!committed || existing !== undefined) &&
        runtime.stream === undefined &&
        (original === undefined || original.canReplace)
      );

    return (
      runtime.hasCommitted === committed &&
      !runtime.dropped &&
      local.native.resetEpoch === epoch &&
      runtime.streamToken === local.native.token &&
      runtime.stream === active &&
      (active === undefined
        ? local.native.ended && local.canReplace
        : active === local.native &&
          phase !== "opening" &&
          local.phase === phase &&
          local.view.isCurrent())
    );
  };

  if (
    !addressIsCurrent(address) ||
    scope.state.resetEpoch !== epoch ||
    address.preparing ||
    address.pending !== undefined ||
    !sameBase()
  )
    throw new TypeError("Scoped adoption requires an empty address or a stable committed Stream");

  const token: { revoke?: () => void } = {};
  const waiting: WaitingViews | undefined =
    local === undefined
      ? (existing ?? {
          selectStore: signal<StreamStore<unknown> | undefined>(undefined),
          views: [],
        })
      : undefined;
  const revision = runtime.scopedValueRevision;
  const generation = runtime.generation;
  const revisionsCurrent = reactive.captureStateRevisions([
    runtime.committed,
    runtime.hasCommittedSignal,
    runtime.presence,
    runtime.lifecycle,
  ]);

  record.addressReads.delete(key);
  address.pending = token;
  const work = beginPhysicalWork(scope.retirement.owner, "acquisition");
  const current = (): boolean =>
    addressIsCurrent(address) &&
    !address.preparing &&
    address.pending === token &&
    address.session === original &&
    address.waiting === existing &&
    runtime.scopedValueRevision === revision &&
    sameBase() &&
    runtime.generation === generation &&
    scope.state.resetEpoch === epoch &&
    revisionsCurrent();
  const readable = (): boolean =>
    addressIsCurrent(address) &&
    scope.state.resetEpoch === epoch &&
    !runtime.dropped &&
    (waiting === undefined
      ? address.session === local && address.waiting === undefined
      : address.waiting === waiting ||
        (waiting.opening !== undefined && address.session === waiting.opening));
  const idle = () =>
    waiting !== undefined && address.waiting === waiting && !address.preparing && readable();
  const writeIdle = (next: unknown) => {
    if (!idle()) throw new TypeError("The waiting Stream view has retired");
    reactive.assertWritesAllowed(runtime.committed);

    if (!publishScopedStreamValue(runtime, idle, next, issue(runtime), "store"))
      throw new AbortError("The waiting Stream changed during a write");
  };

  return {
    state: scope.state,
    subscriptionScope: scope.subscriptionScope,
    binding: record.binding,
    runtime,
    current,
    readable,
    preservesLocalBase: committed,
    preservesLocalAbsence: local !== undefined && !committed,
    selectStore: () => local?.view.store ?? waiting?.selectStore.get(),
    idleWriter: {
      set: writeIdle,
      update(next: (value: unknown) => unknown) {
        if (!idle()) throw new TypeError("The waiting Stream view has retired");
        reactive.assertWritesAllowed(runtime.committed);
        writeIdle(next(reactive.signalValue(runtime.committed)));
      },
    },
    onRevocation(revoke: () => void) {
      token.revoke = revoke;
    },
    finish() {
      finishPhysicalWork(work);
    },
    assertDiscardAllowed() {
      if (previous === undefined && address.pending === token && addressIsCurrent(address))
        reactive.assertWritesAllowed(runtime.lifecycle);
    },
    discard() {
      if (address.pending !== token) return;
      address.pending = undefined;
      if (previous !== undefined || !addressIsCurrent(address)) return;

      disposeScopedStore(runtime);
      record.addresses.delete(key);
      scope.addresses.delete(address);
    },
    publish() {
      address.pending = undefined;
      if (waiting !== undefined) address.waiting = waiting;
    },
    deliver(store: StreamStore<unknown>) {
      if (!readable()) return;
      if (waiting !== undefined && waiting.opening === undefined) waiting.views.push(store);
      scopedViews.set(store, { address, current: readable });
      const opening = local ?? waiting?.opening;

      if (opening !== undefined) {
        registerScopedStreamView(store, runtime, opening.native);
        opening.attachDemand(store);
      } else registerNativeStreamView(store, runtime, false);

      touch(runtime);
    },
  };
}

/**
 * Create a native scope on the actual Graph. Addresses are private to this
 * scope and use the Graph's real Stream and idle lifecycle.
 *
 * @param graph - Graph issued by the original Aeolia constructor.
 * @returns A scope for the Graph's ordinary Stream definitions.
 * @throws TypeError if the value is not an Aeolia Graph.
 * @throws Fault if the Graph is disposed.
 */
export function createStreamScope(graph: Graph): StreamScope {
  const state = graphRuntimeByGraph.get(graph);

  if (state === undefined) throw new TypeError("A Stream scope requires a genuine Aeolia Graph");
  assertGraphOpen(state);

  const scope: ScopeRecord = {
    state,
    subscriptionScope: { closed: false, readables: new Set() },
    retirement: prepareResourceRetirement(state.retirement),
    bindings: new Map(),
    addresses: new Set(),
    open: true,
  };
  const active = signal(true);
  let removeDisposal: () => void;
  const retire = (reason?: unknown): Promise<void> => {
    const { retirement } = scope;

    if (!scope.open) return retirement.retired;
    scope.open = false;
    scope.subscriptionScope.closed = true;
    const cleanup = (action: () => void): void => {
      try {
        physicalCleanup(retirement.owner, action);
      } catch (cause) {
        reportContinuationError(state, cause);
      }
    };

    try {
      cleanup(removeDisposal);

      for (const readable of scope.subscriptionScope.readables)
        cleanup(() => reactive.retireSubscriptions(readable));

      cleanup(() => active.set(false));

      for (const address of scope.addresses) {
        if (address.pending?.revoke !== undefined) cleanup(address.pending.revoke);
        cleanup(() => disposeScopedStore(address.runtime, reason));
      }
    } finally {
      scope.addresses.clear();

      for (const binding of scope.bindings.values()) {
        binding.addresses.clear();
        binding.addressReads.clear();
      }

      scope.bindings.clear();
      retirement.close();
    }

    return retirement.retired;
  };

  removeDisposal = observeGraphDisposal(graph, () => {
    void retire();
  });

  return Object.freeze({
    active: computed(() => active.get()),
    bind<I, T, K extends string>(
      definition: StreamDefinition<I, T, K>,
      member: NoInfer<MemberOf<StreamDefinition<I, T, K>>>,
    ): ScopedStreamBinding<I, T> {
      assertScopeOpen(scope);
      const registered = registeredStreamMember(graph, definition, member);
      const previous = scope.bindings.get(member);

      if (previous !== undefined) return previous.binding as ScopedStreamBinding<I, T>;

      const binding: ScopedStreamBinding<unknown, unknown> = Object.freeze({
        prepare(input: unknown) {
          return prepare(record, input);
        },
        prepareAdoption(key: string) {
          return prepareScopedStreamClaim(reserveScopedStreamStore(binding, storeKey(key)));
        },
      });
      const record: BindingRecord = {
        scope,
        definition: registered,
        member,
        binding,
        addresses: new Map(),
        addressReads: new Map(),
      };

      scope.bindings.set(member, record);
      scopedBindings.set(binding, record);
      return binding as ScopedStreamBinding<I, T>;
    },
    retire(reason?: unknown) {
      if (scope.open) reactive.assertWritesAllowed(active);
      return retire(reason);
    },
  });
}
