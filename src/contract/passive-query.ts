import { __internal as reactive, computed, subscribe as subscribeReadable } from "../reactive.ts";
import { captureReactiveConstruction } from "../reactive/engine.ts";
import type { Computed, Readable, WritableSignal } from "../reactive.ts";
import { storeSubscribe } from "../subscribe.ts";
import { touch } from "./collection.ts";
import { assertGraphOpen, assertStoreOpen, graphFault } from "./faults.ts";
import { storeKey } from "./identity.ts";
import {
  attachQueryProviderScope,
  prepareQueryProviderCall,
  prepareQueryProviderWork,
  queryError,
  queryMemberRegistration,
  queryStoreIdentity,
  queryReadableActivation,
  ready,
  registerNativeQueryStore,
  revalidateQuery,
} from "./query.ts";
import { normalizeQueryCall } from "./query-options.ts";
import { queryProgressReadable } from "./query-progress.ts";
import { armStoreTimer } from "./query-request.ts";
import { makeStore, observeStoreReadable, STORE_ABSENT, subscribeStore } from "./store.ts";
import { configureKeyedValue } from "./store-state.ts";
import { nextGeneration } from "./store-state.ts";
import { asWindow, createCaller, statusFor } from "./status.ts";
import {
  passiveStreamActivation,
  registerNativeStreamView,
  type OrdinaryStreamOpening,
} from "./stream.ts";
import { stagePositionedStoreRestore } from "./positioned-restore.ts";
import { positionedMembers } from "./positioned-stream.ts";
import type { ProjectionPolicy } from "./projection.ts";
import type {
  PositionedStorePolicyValues,
  PositionedStoreRestoration,
  PositionedStoreRestoreSeed,
  PositionedStreamMember,
} from "./positioned-types.ts";
import { nativeTransferReadables } from "./registry.ts";
import type { reserveScopedStreamStore } from "./stream-scope.ts";
import type {
  GraphProjection,
  GraphRuntimeState,
  QueryCaller,
  QueryProviderScope,
  StoreRuntime,
  StreamSource,
} from "./runtime.ts";
import {
  beginPhysicalWork,
  createPhysicalCompletion,
  finishPhysicalWork,
  positionedReaderNow,
} from "./retirement.ts";
import { isValueOptions } from "./types.ts";
import type {
  Graph,
  QueryStore,
  Store,
  StoreDefinition,
  StoreOptions,
  StreamDefinition,
  StreamStore,
  ValueOptions,
} from "./types.ts";

declare const claimBrand: unique symbol;

/** A pending claim on the native keyed Store of a genuine graph member. */
export interface PassiveTransferClaim<T, P = never, S extends Store<T> = QueryStore<T, P>> {
  readonly store: S;
  readonly retired: Promise<void>;
  /**
   * Release this reservation. Repeated calls have no effect.
   *
   * @throws When a scoped Stream reservation would dispose a new Store
   * while writes are restricted. The claim stays pending for a later retry.
   */
  discard(): void;
  readonly [claimBrand]: true;
}

interface ScopedQueryClaim<T, P> extends PassiveTransferClaim<T, P> {
  /**
   * Compare by reference with another scoped claim or the identity supplied to
   * prepareQueryProviderCall. This identifies the physical Store only.
   */
  readonly storeIdentity: object;
  /** The lifetime of this caller's providers, independent of claim delivery. */
  readonly provider: {
    /** Stop this caller admitting new work. Other callers can keep using the Store. */
    close(): void;
    /** Resolves after close and settlement of all original providers this caller started or joined. */
    readonly retired: Promise<void>;
  };
}

interface PassiveFacet {
  readonly target: Computed<unknown>;
  readonly source: Readable<unknown>;
}

interface StoreClaimRecord<S extends Store<unknown>> {
  readonly state: GraphRuntimeState<any>;
  readonly runtime: StoreRuntime<unknown>;
  readonly store: S;
  readonly facets: readonly PassiveFacet[];
  readonly current: () => boolean;
  publish(): void;
  deliver(): void;
}

interface QueryClaimRecord extends StoreClaimRecord<QueryStore<unknown, unknown>> {
  readonly kind: "query";
  readonly caller: QueryCaller<unknown>;
  readonly delivered: () => boolean;
  readonly options: StoreOptions<unknown> | undefined;
}

interface StreamClaimRecord extends StoreClaimRecord<StreamStore<unknown>> {
  readonly kind: "stream";
  readonly source: StreamSource<unknown>;
  readonly options: ValueOptions<unknown> | undefined;
}

type PositionedClaimRecord = StoreClaimRecord<StreamStore<unknown>> & {
  readonly kind: "positioned";
  readonly current: (now?: number) => boolean;
  readonly seed: PositionedStoreRestoreSeed<unknown, unknown, readonly unknown[]>;
  readonly importedBase: boolean;
  readonly localBase: boolean;
  readonly borrowed: boolean;
  readonly snapshotAllowed: boolean;
  readonly configure: (planned: StoreRuntime<unknown>) => void;
  readonly recheckReader: () => void;
  readonly restoration: PositionedStoreRestoration<unknown, readonly unknown[]>;
  readonly entries: readonly GraphProjection[];
};

type NativeClaimRecord =
  | QueryClaimRecord
  | StreamClaimRecord
  | PositionedClaimRecord
  | (StoreClaimRecord<Store<unknown>> & { readonly kind: "store" });

export function pendingNativeStoreClaim(claim: object) {
  return claims.get(claim);
}

export function preservesNativeStoreBase(record: NativeClaimRecord): boolean {
  const { runtime } = record;

  if (record.kind === "query") return runtime.hasCommitted;
  if (record.kind === "stream") return runtime.hasCommitted || runtime.stream !== undefined;
  if (record.kind === "positioned") return false;
  return runtime.generation !== 0 || reactive.stateWasWritten(runtime.committed);
}

export interface NativeTransferLanding {
  readonly claim: object;
  readonly value: unknown;
  readonly generation: number;
  readonly landingAt: number | undefined;
}

interface PendingStore {
  readonly runtime: StoreRuntime<unknown>;
  references: number;
}

const claims = new WeakMap<object, NativeClaimRecord>();

interface ScopedStreamClaimRecord extends StoreClaimRecord<StreamStore<unknown>> {
  readonly kind: "scoped";
  readonly binding: object;
  readonly preservesLocalBase: boolean;
  readonly preservesLocalAbsence: boolean;
  assertDiscardAllowed(): void;
}

const scopedClaims = new WeakMap<object, ScopedStreamClaimRecord>();
const pendingStores = new WeakMap<GraphRuntimeState<any>, Map<string, PendingStore>>();
const pendingCleanups = new WeakMap<GraphRuntimeState<any>, Set<() => void>>();
const declaredMembers = new WeakMap<
  object,
  {
    readonly state: GraphRuntimeState<any>;
    readonly definition: StoreDefinition<unknown>;
  }
>();
const streamMembers = new WeakMap<
  object,
  {
    readonly state: GraphRuntimeState<any>;
    readonly definition: StreamDefinition<unknown, unknown, string>;
    readonly acquireTerminal: (
      input: unknown,
      options: ValueOptions<unknown> | undefined,
      observeOpening?: (opening: OrdinaryStreamOpening) => void,
    ) => StreamStore<unknown>;
  }
>();

export interface PositionedTransferInput<
  Event,
  Position,
  Reader,
  Policies extends readonly ProjectionPolicy<Event, any>[],
> {
  readonly policies: Policies;
  readonly seed: PositionedStoreRestoreSeed<
    Event,
    Position,
    PositionedStorePolicyValues<Event, Policies>
  >;
  readonly reader: Reader;
}

export type PositionedTransferClaim<
  Event,
  Values extends readonly unknown[],
> = PassiveTransferClaim<Event, never, StreamStore<Event>> & {
  readonly restoration: PositionedStoreRestoration<Event, Values>;
};

function preparePositionedClaim(
  graph: Graph,
  member: PositionedStreamMember<unknown, unknown, unknown, unknown>,
  input: unknown,
  options: ValueOptions<unknown> | undefined,
  transfer: PositionedTransferInput<
    unknown,
    unknown,
    unknown,
    readonly ProjectionPolicy<unknown, any>[]
  >,
): PositionedTransferClaim<unknown, readonly unknown[]> {
  if (positionedMembers.get(member)?.state.graph !== graph)
    throw new TypeError("A positioned claim needs the genuine member of this graph");

  const staged = stagePositionedStoreRestore(
    member,
    input,
    transfer.policies,
    transfer.seed,
    transfer.reader,
    options,
  );
  const { state, runtime, restoration } = staged;
  const completion = createPhysicalCompletion<void>();
  let cleanups = pendingCleanups.get(state);

  if (cleanups === undefined) {
    cleanups = new Set();
    pendingCleanups.set(state, cleanups);
  }

  const owner = cleanups;
  let pending = true;
  const finish = (): void => {
    owner.delete(discard);
    if (owner.size === 0) pendingCleanups.delete(state);
    completion.resolve(undefined);
  };
  const discard = (): void => {
    if (!pending) return;
    pending = false;

    try {
      restoration.discard();
    } finally {
      finish();
    }
  };
  const claim = Object.freeze({
    store: restoration.source,
    restoration,
    discard,
    retired: completion.promise,
  }) as PositionedTransferClaim<unknown, readonly unknown[]>;

  claims.set(claim, {
    kind: "positioned",
    state,
    runtime,
    store: restoration.source,
    facets: [],
    seed: transfer.seed,
    importedBase: staged.importedBase,
    localBase: staged.localBase,
    borrowed: staged.borrowed,
    snapshotAllowed: staged.snapshotAllowed,
    configure: staged.configure,
    recheckReader: staged.recheckReader,
    restoration,
    entries: staged.entries,
    current: (now?: number) => pending && staged.current(now),
    publish() {
      pending = false;
      staged.publish();
    },
    deliver() {
      try {
        staged.deliver();
      } finally {
        finish();
      }
    },
  });
  owner.add(discard);
  staged.watchClose(() => {
    if (!pending) return;
    pending = false;
    finish();
  });
  return claim;
}

export function registerDeclaredTransferMember(
  member: object,
  state: GraphRuntimeState<any>,
  definition: StoreDefinition<unknown>,
): void {
  declaredMembers.set(member, { state, definition });
}

export function registerStreamTransferMember(
  member: object,
  state: GraphRuntimeState<any>,
  definition: StreamDefinition<unknown, unknown, string>,
  acquireTerminal: (
    input: unknown,
    options: ValueOptions<unknown> | undefined,
    observeOpening?: (opening: OrdinaryStreamOpening) => void,
  ) => StreamStore<unknown>,
): void {
  streamMembers.set(member, { state, definition, acquireTerminal });
}

/** Read the original graph registration for an exact ordinary Stream tuple. */
export function registeredStreamMember(
  graph: Graph,
  definition: object,
  member: object,
): StreamDefinition<unknown, unknown> {
  const registration = streamMembers.get(member);

  if (registration?.state.graph !== graph || registration.definition !== definition)
    throw new TypeError("A scoped Stream requires the genuine registered member of this graph");

  return registration.definition;
}

/** Internal acquisition for the exact ordinary member of the requesting graph. */
export function acquireTerminalStream<I, T>(
  graph: Graph,
  definition: StreamDefinition<I, T>,
  member: object,
  input: I,
  options?: ValueOptions<T>,
  observeOpening?: (opening: OrdinaryStreamOpening) => void,
): StreamStore<T> {
  const registration = streamMembers.get(member);

  if (registration?.state.graph !== graph || registration.definition !== definition)
    throw new TypeError("Terminal capture requires the genuine registered stream member");

  return registration.acquireTerminal(
    input,
    options as ValueOptions<unknown> | undefined,
    observeOpening,
  ) as StreamStore<T>;
}

export function discardPendingStoreClaims(state: GraphRuntimeState<any>): void {
  const cleanups = pendingCleanups.get(state);

  if (cleanups === undefined) return;
  for (const cleanup of cleanups) cleanup();
}

function reserveStore(
  state: GraphRuntimeState<any>,
  key: ReturnType<typeof storeKey>,
  definition?: StoreDefinition<unknown>,
) {
  const existing = state.stores.get(key);

  if (existing !== undefined)
    return { runtime: existing, current: () => state.stores.get(key) === existing, release() {} };

  let group = pendingStores.get(state);

  if (group === undefined) {
    group = new Map();
    pendingStores.set(state, group);
  }

  let row = group.get(key);

  if (row === undefined) {
    row = { runtime: makeStore(state, key, definition, false), references: 0 };
    group.set(key, row);
  }

  const reservation = row;

  reservation.references += 1;
  return {
    runtime: reservation.runtime,
    current: () => group.get(key) === reservation && !state.stores.has(key),
    release() {
      reservation.references -= 1;
      if (reservation.references !== 0) return;
      group.delete(key);
      if (group.size === 0) pendingStores.delete(state);
      if (state.stores.get(key) === reservation.runtime) return;
      reservation.runtime.disposed = true;
      for (const stop of reservation.runtime.readStops) stop();
      for (const stop of reservation.runtime.livenessStops) stop();
    },
  };
}

const restoredFacetReads = new WeakSet<Computed<unknown>>();

function storePresentation(
  runtime: StoreRuntime<unknown>,
  isPublished: () => boolean,
  selectStore?: () => StreamStore<unknown> | undefined,
  idleWriter?: Pick<Store<unknown>, "set" | "update">,
  subscriptionScope = runtime.graph.__runtime.subscriptionScope,
) {
  const facets: PassiveFacet[] = [];
  const assertPublished = (): void => {
    if (!isPublished()) throw new TypeError("The passive Store is dormant");
    assertStoreOpen(runtime);
  };
  const registerFacet = <T>(target: Computed<T>, source: Readable<unknown>): Computed<T> => {
    reactive.bindReadable(target, {
      graphId: runtime.graph.id,
      reportFault: (fault) => graphFault(runtime.graph.__runtime, fault),
    });

    reactive.bindSubscriptionScope(target, subscriptionScope);

    reactive.onActualRead(target, () => {
      assertPublished();

      // A transferred cache skips the wrapped Store read that records this interaction.
      if (restoredFacetReads.delete(target as Computed<unknown>) && selectStore === undefined)
        touch(runtime);
    });
    facets.push({ target: target as Computed<unknown>, source });
    return target;
  };
  const facet = <T>(
    source: Readable<T>,
    select?: (store: StreamStore<unknown>) => Readable<T>,
  ): Computed<T> =>
    registerFacet(
      computed(() => {
        const store = select === undefined ? undefined : selectStore?.();

        return (store === undefined ? source : select!(store)).get();
      }),
      source,
    );
  const value = facet(runtime.value, (store) => store.value);
  const available = facet(runtime.store.available, (store) => store.available);
  const base = {
    key: runtime.key,
    graph: runtime.graph.id,
    value,
    available,
    set(next: unknown) {
      assertPublished();
      (selectStore?.() ?? idleWriter ?? runtime.store).set(next);
    },
    update(next: (value: unknown) => unknown) {
      assertPublished();
      (selectStore?.() ?? idleWriter ?? runtime.store).update(next);
    },
    [storeSubscribe](observer: (value: unknown) => void) {
      assertPublished();

      if (selectStore === undefined) return subscribeStore(runtime, observer);
      const presentValue = computed(() => (available.get() ? value.get() : STORE_ABSENT), {
        equals: () => false,
      });

      reactive.bindSubscriptionScope(presentValue, subscriptionScope);
      return subscribeReadable(presentValue, (item) => {
        if (item !== STORE_ABSENT) observer(item);
      });
    },
  };

  return { base, facet, registerFacet, facets, assertPublished };
}

function dormantStreamView(
  runtime: StoreRuntime<unknown>,
  isPublished: () => boolean,
  selectStore?: () => StreamStore<unknown> | undefined,
  idleWriter?: Pick<Store<unknown>, "set" | "update">,
  subscriptionScope = runtime.graph.__runtime.subscriptionScope,
) {
  const { base, facet, registerFacet, facets } = storePresentation(
    runtime,
    isPublished,
    selectStore,
    idleWriter,
    subscriptionScope,
  );
  const status = facet(runtime.streamStatus, (store) => store.status);
  const error = facet(runtime.error, (store) => store.error);
  const pending = registerFacet(
    computed(() => selectStore?.()?.pending.get() ?? runtime.streamStatus.get() === "opening"),
    runtime.streamStatus,
  );
  const store: StreamStore<unknown> = Object.freeze({ ...base, status, pending, error });

  return { store, facets };
}

/** Read a genuine pending scoped claim without routing it to the raw Store publisher. */
export function pendingScopedStreamClaim(claim: object) {
  return scopedClaims.get(claim);
}

/** Issue a passive presentation for the actual address reserved by the binding. */
export function prepareScopedStreamClaim(
  reservation: ReturnType<typeof reserveScopedStreamStore>,
): PassiveTransferClaim<unknown, never, StreamStore<unknown>> {
  const { state, runtime, binding } = reservation;
  const completion = createPhysicalCompletion<void>();
  let cleanups = pendingCleanups.get(state);

  if (cleanups === undefined) {
    cleanups = new Set();
    pendingCleanups.set(state, cleanups);
  }

  const owner = cleanups;
  let phase: "prepared" | "published" | "delivered" | "discarded" = "prepared";
  const isPublished = (): boolean =>
    (phase === "published" || phase === "delivered") && reservation.readable();
  const finish = (): void => {
    owner.delete(discard);
    if (owner.size === 0) pendingCleanups.delete(state);
    reservation.finish();
    completion.resolve(undefined);
  };
  const discard = (): void => {
    if (phase !== "prepared") return;
    phase = "discarded";

    try {
      reservation.discard();
    } finally {
      finish();
    }
  };

  try {
    const { store, facets } = dormantStreamView(
      runtime,
      isPublished,
      reservation.selectStore,
      reservation.idleWriter,
      reservation.subscriptionScope,
    );
    const claim = Object.freeze({
      store,
      discard() {
        if (phase === "prepared") reservation.assertDiscardAllowed();
        discard();
      },
      retired: completion.promise,
    }) as PassiveTransferClaim<unknown, never, StreamStore<unknown>>;

    scopedClaims.set(claim, {
      kind: "scoped",
      binding,
      preservesLocalBase: reservation.preservesLocalBase,
      preservesLocalAbsence: reservation.preservesLocalAbsence,
      assertDiscardAllowed() {
        if (phase === "prepared") reservation.assertDiscardAllowed();
      },
      state,
      runtime,
      store,
      facets,
      current: () => phase === "prepared" && reservation.current(),
      publish() {
        if (phase !== "prepared" || !reservation.current())
          throw new TypeError("The scoped Stream reservation is stale");

        reservation.publish();
        phase = "published";
      },
      deliver() {
        if (phase !== "published")
          throw new TypeError("Expected a published scoped Stream reservation");

        phase = "delivered";

        try {
          reservation.deliver(store);
        } finally {
          finish();
        }
      },
    });
    owner.add(discard);
    reservation.onRevocation(discard);
    return claim;
  } catch (cause) {
    discard();
    throw cause;
  }
}

function queryView(
  runtime: StoreRuntime<unknown>,
  caller: QueryCaller<unknown>,
  isPublished: () => boolean,
) {
  const { base, facet, facets, assertPublished } = storePresentation(runtime, isPublished);
  const status = facet(caller.status);
  const pending = facet(caller.pending);
  const error = Object.assign(facet(runtime.error), {
    clear() {
      assertPublished();
      queryError(runtime).clear();
    },
  });
  const store: QueryStore<unknown, unknown> = Object.freeze({
    ...base,
    status,
    pending,
    error,
    get ready() {
      assertPublished();
      return ready(runtime, caller);
    },
    get progress() {
      assertPublished();
      return queryProgressReadable(runtime);
    },
    revalidate(options?: { readonly abortSignal?: AbortSignal }) {
      assertPublished();
      return revalidateQuery(runtime, caller, options);
    },
  });

  return { store, facets };
}

/** Prepare the real graph-owned Store without invoking its member. */
export function preparePassiveTransferClaim<
  Input,
  Event,
  Position,
  Reader,
  const Policies extends readonly ProjectionPolicy<NoInfer<Event>, any>[],
>(
  graph: Graph,
  member: PositionedStreamMember<Input, Event, Position, Reader>,
  input: Input,
  options: ValueOptions<NoInfer<Event>> | undefined,
  transfer: PositionedTransferInput<NoInfer<Event>, NoInfer<Position>, NoInfer<Reader>, Policies>,
): PositionedTransferClaim<Event, PositionedStorePolicyValues<Event, Policies>>;
export function preparePassiveTransferClaim<T>(
  graph: Graph,
  member: () => Store<T>,
): PassiveTransferClaim<T, never, Store<T>>;
export function preparePassiveTransferClaim<I, T>(
  graph: Graph,
  member: (input: I, options?: ValueOptions<T>) => StreamStore<T>,
  input: I,
  options?: ValueOptions<T>,
): PassiveTransferClaim<T, never, StreamStore<T>>;
/**
 * Prepare one Query caller and retain its scoped provider lifetime.
 * @param graph The receiving Graph.
 * @param member The Graph's original Query member.
 * @param input Input used for this claim's single key evaluation.
 * @param options Store settings for the caller.
 * @param transfer Opt in to physical Store comparison and scoped provider retirement.
 * @returns The original dormant claim. Discard an unpublished claim or close
 * its provider after use. Closing before publication prevents publication.
 * @throws If the member does not belong to the Graph or preparation fails.
 */
export function preparePassiveTransferClaim<I, T, P>(
  graph: Graph,
  member: (input: I, options?: StoreOptions<T>) => QueryStore<T, P>,
  input: I,
  options: StoreOptions<T> | undefined,
  transfer: { readonly scopedProvider: true },
): ScopedQueryClaim<T, P>;
export function preparePassiveTransferClaim<I, T, P>(
  graph: Graph,
  member: (input: I, options?: StoreOptions<T>) => QueryStore<T, P>,
  input: I,
  options?: StoreOptions<T>,
): PassiveTransferClaim<T, P>;
export function preparePassiveTransferClaim(
  graph: Graph,
  member: object,
  input?: unknown,
  options?: unknown,
  transfer?:
    | PositionedTransferInput<unknown, unknown, unknown, readonly ProjectionPolicy<unknown, any>[]>
    | { readonly scopedProvider: true },
): PassiveTransferClaim<unknown, unknown, Store<unknown>> {
  if (transfer === undefined) return prepareStoreClaim(graph, member, input, options, undefined);

  if (queryMemberRegistration(member)?.state.graph !== graph)
    return prepareStoreClaim(
      graph,
      member,
      input,
      options,
      transfer as Parameters<typeof preparePositionedClaim>[4],
    );

  if ((transfer as { readonly scopedProvider?: unknown }).scopedProvider !== true)
    throw new TypeError("Invalid Query transfer options");

  return prepareQueryProviderWork((scope) =>
    prepareStoreClaim(graph, member, input, options, undefined, scope),
  ).acquire();
}

/**
 * Reserve provider retirement before preparing the genuine receiver Query claim.
 * The claim's retirement still tracks preparation and delivery or discard.
 * Close revokes provider admission. The holder discards any unpublished claim separately.
 * @internal
 */
export function preparePassiveQueryProviderCall<I, T, P>(
  graph: Graph,
  member: (input: I, options?: StoreOptions<T>) => QueryStore<T, P>,
  input: I,
  options?: StoreOptions<T>,
  admitStore?: (identity: object) => void,
) {
  let claim: PassiveTransferClaim<T, P> | undefined;
  const provider = prepareQueryProviderWork((scope) => {
    claim = prepareStoreClaim(
      graph,
      member,
      input,
      options,
      undefined,
      scope,
      admitStore,
    ) as PassiveTransferClaim<T, P>;

    return claim;
  });

  return Object.freeze({
    ...provider,
    prepareRecovery(assertCurrent: () => void) {
      const record = claim && claims.get(claim);

      if (record?.kind !== "query" || !record.delivered())
        throw new TypeError("Query recovery requires the original delivered passive claim");

      const check = (): void => {
        assertCurrent();

        if (record.caller.providerScope?.closed)
          throw new TypeError("The original passive Query caller has retired");
      };

      check();

      return prepareQueryProviderCall(member, [input, options], [], check, (identity) => {
        if (identity !== queryStoreIdentity(record.runtime.store.value))
          throw new TypeError("Query recovery changed the authenticated passive Store");
      });
    },
  });
}

function prepareStoreClaim(
  graph: Graph,
  member: object,
  input: unknown,
  options: unknown,
  positioned:
    | PositionedTransferInput<unknown, unknown, unknown, readonly ProjectionPolicy<unknown, any>[]>
    | undefined,
  providerScope?: QueryProviderScope,
  admitStore?: (identity: object) => void,
): PassiveTransferClaim<unknown, unknown, Store<unknown>> {
  if (positioned !== undefined)
    return preparePositionedClaim(
      graph,
      member as PositionedStreamMember<unknown, unknown, unknown, unknown>,
      input,
      options as ValueOptions<unknown> | undefined,
      positioned,
    );

  const registration = queryMemberRegistration(member);
  const declared = declaredMembers.get(member);
  const stream = streamMembers.get(member);
  const state = registration?.state ?? declared?.state ?? stream?.state;

  if (
    state === undefined ||
    state.graph !== graph ||
    (providerScope !== undefined && registration === undefined)
  )
    throw new TypeError("Passive transfer requires a genuine Store member of the target graph");

  if (declared !== undefined && (input !== undefined || options !== undefined))
    throw new TypeError("Declared Store claims do not take inputs or options");

  assertGraphOpen(state);
  const epoch = state.resetEpoch;
  const work = beginPhysicalWork(state.retirement, "acquisition");
  let releaseStore: (() => void) | undefined;
  const recheck = (): void => {
    assertGraphOpen(state);

    if (state.resetEpoch !== epoch)
      throw new TypeError("Passive Store preparation crossed a reset");
  };

  try {
    const call =
      registration === undefined ? undefined : normalizeQueryCall(input, options, recheck);
    const supplied = call?.options === undefined ? undefined : Object.freeze({ ...call.options });
    let streamOptions: ValueOptions<unknown> | undefined;

    if (stream !== undefined && options !== undefined) {
      if (!isValueOptions(options, recheck)) throw new TypeError("Invalid passive stream options");
      streamOptions = Object.freeze({ ...options });
    }

    const key = storeKey(
      registration !== undefined
        ? registration.query.key(call!.input)
        : stream !== undefined
          ? stream.definition.key(input)
          : declared!.definition.name,
    );

    recheck();
    const reservation = reserveStore(state, key, declared?.definition);

    releaseStore = reservation.release;
    const { runtime } = reservation;

    if (
      (declared !== undefined && (!runtime.declared || runtime.keyedKind !== undefined)) ||
      (registration !== undefined &&
        (runtime.declared || runtime.keyedKind === "stream" || runtime.stream !== undefined)) ||
      (stream !== undefined &&
        (runtime.declared || runtime.keyedKind === "query" || runtime.restoredReaderStore === true))
    )
      throw new TypeError("Passive claim would replace a different native Store");

    if (admitStore !== undefined) {
      admitStore(queryStoreIdentity(runtime.store.value));
      recheck();

      if (!reservation.current() || providerScope?.closed)
        throw new TypeError("Passive Store admission changed during preparation");
    }

    const caller =
      registration === undefined
        ? undefined
        : createCaller(
            runtime,
            registration.query,
            call!.input,
            asWindow(supplied?.revalidateAfterMs, registration.query.revalidateAfterMs),
            supplied?.abortSignal,
          );

    if (caller !== undefined && providerScope !== undefined)
      attachQueryProviderScope(caller, providerScope);

    const existingSource = runtime.streamSource;

    if (
      stream !== undefined &&
      runtime.stream !== undefined &&
      (existingSource?.stream !== stream.definition ||
        existingSource.member !== member ||
        !Object.is(existingSource.input, input))
    )
      throw new TypeError("The live stream belongs to a different native member or input");

    const source =
      stream === undefined
        ? undefined
        : runtime.stream === undefined
          ? {
              stream: stream.definition,
              member,
              input,
              ...(streamOptions?.abortSignal === undefined
                ? {}
                : { abortSignal: streamOptions.abortSignal }),
            }
          : existingSource!;
    const completion = createPhysicalCompletion<void>();
    let cleanups = pendingCleanups.get(state);

    if (cleanups === undefined) {
      cleanups = new Set();
      pendingCleanups.set(state, cleanups);
    }

    const owner = cleanups;
    const sourcesCurrent = reactive.captureStateRevisions([
      runtime.committed,
      runtime.predictionStack,
      runtime.presence,
      runtime.errorCell,
      runtime.lifecycle,
    ]);
    const original = { ...runtime };
    let phase: "prepared" | "published" | "delivered" | "discarded" = "prepared";
    const finish = (): void => {
      owner.delete(discard);
      if (owner.size === 0) pendingCleanups.delete(state);
      reservation.release();
      finishPhysicalWork(work);
      completion.resolve(undefined);
    };
    const discard = (): void => {
      if (phase !== "prepared") return;
      phase = "discarded";
      providerScope?.close();
      finish();
    };
    const isPublished = (): boolean => phase === "published" || phase === "delivered";
    const query = caller === undefined ? undefined : queryView(runtime, caller, isPublished);
    const streaming = source === undefined ? undefined : dormantStreamView(runtime, isPublished);
    const declaredView =
      query === undefined && streaming === undefined
        ? storePresentation(runtime, isPublished)
        : undefined;
    const store = query?.store ?? streaming?.store ?? Object.freeze(declaredView!.base);
    const facets = query?.facets ?? streaming?.facets ?? declaredView!.facets;
    const current = (): boolean =>
      phase === "prepared" &&
      providerScope?.closed !== true &&
      !state.disposed &&
      state.resetEpoch === epoch &&
      reservation.current() &&
      !runtime.disposed &&
      runtime.dropped === original.dropped &&
      runtime.generation === original.generation &&
      runtime.callers === original.callers &&
      runtime.source === original.source &&
      runtime.activeRequest === original.activeRequest &&
      runtime.stream === original.stream &&
      runtime.streamSource === original.streamSource &&
      runtime.keyedKind === original.keyedKind &&
      runtime.declared === original.declared &&
      runtime.hasCommitted === original.hasCommitted &&
      runtime.configured === original.configured &&
      runtime.equals === original.equals &&
      runtime.snapshot === original.snapshot &&
      runtime.equalsSpecified === original.equalsSpecified &&
      runtime.snapshotSpecified === original.snapshotSpecified &&
      runtime.initialSpecified === original.initialSpecified &&
      Object.is(runtime.initial, original.initial) &&
      runtime.lastLandingAt === original.lastLandingAt &&
      runtime.failing === original.failing &&
      runtime.invalidated === original.invalidated &&
      runtime.refreshOnActivation === original.refreshOnActivation &&
      sourcesCurrent();
    const claim = Object.freeze({
      store,
      discard,
      retired: completion.promise,
      ...(providerScope === undefined
        ? {}
        : {
            storeIdentity: queryStoreIdentity(runtime.store.value),
            provider: Object.freeze({ close: providerScope.close, retired: providerScope.retired }),
          }),
    }) as unknown as PassiveTransferClaim<unknown, unknown, Store<unknown>>;

    const record = {
      state,
      runtime,
      facets,
      current,
      publish() {
        phase = "published";
      },
      deliver() {
        phase = "delivered";

        try {
          if (!runtime.disposed && !state.disposed && caller !== undefined) {
            if (providerScope?.closed !== true) {
              registerNativeQueryStore(query!.store, runtime, caller);
              observeStoreReadable(runtime, caller.status, { armsFreshness: true });
              observeStoreReadable(runtime, caller.pending, { armsFreshness: true });
            }
          } else if (!runtime.disposed && !state.disposed && streaming !== undefined) {
            registerNativeStreamView(streaming.store, runtime);
            observeStoreReadable(runtime, streaming.store.status);
            observeStoreReadable(runtime, streaming.store.pending);
          } else if (!runtime.disposed && !state.disposed) {
            nativeTransferReadables.set(store.value, { store, runtime, facet: "value" });
            nativeTransferReadables.set(store.available, { store, runtime, facet: "available" });
          }
        } finally {
          finish();
        }
      },
    };

    claims.set(
      claim,
      caller !== undefined
        ? {
            ...record,
            kind: "query",
            store: query!.store,
            caller,
            delivered: () => phase === "delivered",
            options: supplied,
          }
        : source !== undefined
          ? { ...record, kind: "stream", store: streaming!.store, source, options: streamOptions }
          : { ...record, kind: "store", store },
    );
    owner.add(discard);
    return claim;
  } catch (cause) {
    releaseStore?.();
    finishPhysicalWork(work);
    throw cause;
  }
}

function asWrite(target: WritableSignal<unknown>, value: unknown) {
  return { target, construction: captureReactiveConstruction(target), value };
}

function asLink(target: Computed<unknown>, sources: readonly Readable<unknown>[]) {
  return { target, construction: captureReactiveConstruction(target), sources };
}

type ReactiveInputs = Parameters<typeof reactive.prepareReactivePublication>;

/** Prebuild the keyed Store map, native callers and reactive publication for one receiver. */
export function preparePassiveTransferPublication(
  inputs: readonly object[],
  writes: NonNullable<ReactiveInputs[0]> = [],
  adoptions: NonNullable<ReactiveInputs[1]> = [],
  extraLinks: NonNullable<ReactiveInputs[2]> = [],
  landings: readonly NativeTransferLanding[] = [],
) {
  const seen = new Set<object>();
  const groups = new Map<GraphRuntimeState<any>, Map<StoreRuntime<unknown>, NativeClaimRecord[]>>();
  const scoped = new Map<StoreRuntime<unknown>, ScopedStreamClaimRecord>();
  const records = inputs.map((claim) => {
    const record = claims.get(claim) ?? scopedClaims.get(claim);

    if (record === undefined || seen.has(claim) || !record.current())
      throw new TypeError("Expected a distinct current native Store claim");

    seen.add(claim);

    // Scoped addresses may share a key with each other and an ordinary Store.
    // Never install them into the Graph's raw key index.
    if (record.kind === "scoped") {
      if (scoped.has(record.runtime))
        throw new TypeError("Expected one claim per scoped Stream address");

      scoped.set(record.runtime, record);
      return record;
    }

    let group = groups.get(record.state);

    if (group === undefined) {
      group = new Map();
      groups.set(record.state, group);
    }

    const sameKey = group.get(record.runtime);

    if (sameKey === undefined) group.set(record.runtime, [record]);
    else sameKey.push(record);

    return record;
  });
  const nativeWrites = [...writes];
  const incoming = new Map<StoreRuntime<unknown>, NativeTransferLanding>();

  for (const landing of landings) {
    const record = claims.get(landing.claim) ?? scopedClaims.get(landing.claim);

    if (record === undefined || !seen.has(landing.claim) || incoming.has(record.runtime))
      throw new TypeError("Expected one landing per selected native Store");

    incoming.set(record.runtime, landing);
  }

  const scopedLandings: {
    runtime: StoreRuntime<unknown>;
    landingAt: number;
    generation: number;
    revision: number;
  }[] = [];

  for (const [runtime, record] of scoped) {
    const landing = incoming.get(runtime);

    if (landing === undefined) continue;
    const { landingAt, generation, value } = landing;

    if (landingAt === undefined || !Number.isFinite(landingAt))
      throw new TypeError("A scoped Stream value requires a known landing time");

    if (record.preservesLocalBase || record.preservesLocalAbsence) continue;

    if (!runtime.snapshot) throw new TypeError("The scoped Stream does not accept a saved value");

    scopedLandings.push({
      runtime,
      landingAt,
      generation: nextGeneration(runtime.generation, generation),
      revision: nextGeneration(runtime.scopedValueRevision ?? 0),
    });
    nativeWrites.push(
      asWrite(runtime.committed, value),
      asWrite(runtime.presence, true),
      asWrite(runtime.hasCommittedSignal, true),
    );
  }

  const cachedAdoptions = [...adoptions];
  const links = [...extraLinks];
  const linkedTargets = new Set([...adoptions, ...extraLinks].map((row) => row.target));
  const cachedStoreFacets: Computed<unknown>[] = [];
  const linkCold = (
    target: Computed<unknown>,
    sources: readonly Readable<unknown>[],
    cache?: { readonly value: unknown },
  ): boolean => {
    if (linkedTargets.has(target)) return false;
    const cached = reactive.captureReactiveTransfer([target]).nodes[0]!;

    if (cached.hasRun) return false;
    const link = asLink(target, sources);

    if (cache === undefined) links.push(link);
    else
      cachedAdoptions.push({
        ...link,
        hasValue: true,
        hasError: false,
        value: cache.value,
        error: undefined,
      });

    linkedTargets.add(target);
    return true;
  };
  const plans = [...groups].map(([state, group]) => {
    const before = state.stores;
    const retained = [...before];
    const after = new Map(before);
    const originalProjections = state.projections;
    const retainedProjections = [...originalProjections];
    const nextProjections = new Set(retainedProjections);
    const stores = [...group].map(([runtime, callers]) => {
      const planned = { ...runtime };
      const participatingQueries = callers.filter((record) => record.kind === "query");
      const participatingStreams = callers.filter((record) => record.kind === "stream");
      const landing = incoming.get(runtime);
      const first = callers[0]!;

      if (callers.some((record) => record.kind !== first.kind))
        throw new TypeError("Passive claims cross native Store kinds");

      const previous = after.get(runtime.key);

      if (previous !== undefined && previous !== runtime)
        throw new TypeError("Passive claims selected distinct native Stores for one key");

      if (first.kind === "positioned") {
        if (callers.length !== 1 || landing !== undefined)
          throw new TypeError("A positioned Store needs its own unique reader claim and seed");

        first.configure(planned);
        for (const entry of first.entries) nextProjections.add(entry);
      }

      if (first.kind === "positioned" && !first.borrowed) {
        const available = runtime.store.available as Computed<unknown>;
        const availabilitySources = runtime.hasCommitted
          ? [runtime.lifecycle, runtime.presence]
          : [runtime.lifecycle, runtime.presence, runtime.predictionStack];

        if (linkedTargets.has(runtime.value) || linkedTargets.has(available))
          throw new TypeError("A positioned Store owns its native read caches");

        cachedAdoptions.push(
          {
            ...asLink(runtime.value, [
              runtime.lifecycle,
              runtime.committed,
              runtime.predictionStack,
            ]),
            hasValue: true,
            hasError: false,
            value: reactive.signalValue(runtime.committed),
            error: undefined,
          },
          {
            ...asLink(available, availabilitySources),
            hasValue: true,
            hasError: false,
            value: runtime.hasCommitted,
            error: undefined,
          },
        );
        linkedTargets.add(runtime.value);
        linkedTargets.add(available);
      }

      if (
        participatingQueries.length !== 0 &&
        (participatingQueries.length !== callers.length ||
          planned.declared ||
          planned.stream !== undefined ||
          (planned.keyedKind !== undefined && planned.keyedKind !== "query"))
      )
        throw new TypeError("Passive claims would replace a different native operation");

      for (const { caller, options } of participatingQueries)
        configureKeyedValue(planned, caller.query, options, false, false);

      const streamOwner = participatingStreams[0]?.source;

      if (streamOwner !== undefined) {
        for (const { source, options } of participatingStreams) {
          if (
            source.stream !== streamOwner.stream ||
            source.member !== streamOwner.member ||
            !Object.is(source.input, streamOwner.input)
          )
            throw new TypeError("Passive stream aliases need one native source and input");

          configureKeyedValue(planned, source.stream, options, false, false);
        }

        planned.keyedKind = "stream";
        planned.streamSource = streamOwner;

        if (runtime.stream === undefined)
          planned.onReadableActivation = passiveStreamActivation(runtime, streamOwner);
      }

      const importsLanding =
        landing !== undefined && planned.snapshot && !preservesNativeStoreBase(first);
      const restoredQuery =
        importsLanding &&
        first.kind === "query" &&
        reactive.signalValue(runtime.predictionStack).length === 0
          ? landing
          : undefined;

      if (importsLanding) {
        planned.generation = nextGeneration(runtime.generation, landing.generation);
        planned.hasCommitted = true;
        planned.lastLandingAt = landing.landingAt;
        nativeWrites.push(
          asWrite(runtime.committed, landing.value),
          asWrite(runtime.presence, true),
          asWrite(runtime.hasCommittedSignal, true),
        );
      } else if (
        !planned.hasCommitted &&
        !runtime.initialSpecified &&
        planned.initialSpecified &&
        (!runtime.configured || runtime.generation === 0 || state.resetEpoch > 0)
      ) {
        planned.hasCommitted = true;
        planned.lastLandingAt = Date.now();
        nativeWrites.push(
          asWrite(runtime.committed, planned.initial),
          asWrite(runtime.presence, true),
          asWrite(runtime.hasCommittedSignal, true),
        );
      }

      const priorCallers = [...runtime.callers];
      const last = participatingQueries.at(-1)?.caller;

      if (last !== undefined) {
        planned.keyedKind = "query";
        planned.callers = [...priorCallers, ...participatingQueries.map((record) => record.caller)];
        planned.source =
          last.providerScope === undefined ? { query: last.query, input: last.input } : last;
        planned.onReadableActivation = queryReadableActivation(runtime);
      }

      after.set(runtime.key, runtime);
      const valueCache = restoredQuery === undefined ? undefined : { value: restoredQuery.value };
      const availableCache = restoredQuery === undefined ? undefined : { value: true };

      for (const record of callers) {
        const caller = record.kind === "query" ? record.caller : undefined;
        let statusCache: { readonly value: "ready" } | undefined;

        if (caller !== undefined) {
          const status = statusFor({ ...caller, runtime: planned });

          nativeWrites.push(asWrite(caller.statusCell, status));
          if (restoredQuery !== undefined && status === "ready") statusCache = { value: status };
        }

        for (const { target, source } of record.facets) {
          const cache =
            source === runtime.value
              ? valueCache
              : source === runtime.store.available
                ? availableCache
                : source === caller?.status
                  ? statusCache
                  : undefined;

          if (linkCold(target, [source], cache) && cache !== undefined)
            cachedStoreFacets.push(target);
        }

        if (caller === undefined) continue;

        linkCold(
          caller.status as Computed<unknown>,
          [runtime.lifecycle, caller.statusCell],
          statusCache,
        );
        linkCold(caller.pending as Computed<unknown>, [caller.status]);
      }

      linkCold(
        runtime.value,
        [runtime.lifecycle, runtime.committed, runtime.predictionStack],
        valueCache,
      );
      linkCold(runtime.error, [runtime.lifecycle, runtime.errorCell]);

      if (streamOwner !== undefined)
        linkCold(runtime.streamStatus, [runtime.lifecycle, runtime.streamStatusCell]);

      linkCold(
        runtime.store.available as Computed<unknown>,
        restoredQuery === undefined
          ? [runtime.lifecycle, runtime.presence, runtime.predictionStack, runtime.committed]
          : [runtime.lifecycle, runtime.presence],
        availableCache,
      );

      return {
        runtime,
        planned,
        current: () =>
          runtime.callers.length === priorCallers.length &&
          priorCallers.every((caller, index) => runtime.callers[index] === caller),
      };
    });

    return {
      state,
      after,
      nextProjections:
        nextProjections.size === originalProjections.size ? undefined : nextProjections,
      stores,
      current: () =>
        state.stores === before &&
        state.projections === originalProjections &&
        originalProjections.size === retainedProjections.length &&
        retainedProjections.every((projection) => originalProjections.has(projection)) &&
        before.size === retained.length &&
        retained.every(([key, runtime]) => before.get(key) === runtime) &&
        stores.every((store) => store.current()),
    };
  });
  const scopedRecords = [...scoped.values()];
  const prepared = reactive.prepareReactivePublication(nativeWrites, cachedAdoptions, links);

  const positioned = records.some((record) => record.kind === "positioned");
  let phase: "prepared" | "sealed" | "published" | "delivered" = "prepared";
  const current = (): boolean => {
    if (phase !== "prepared" || !plans.every((plan) => plan.current()) || !prepared.current())
      return false;

    const now = positioned ? positionedReaderNow() : undefined;

    return records.every((record) =>
      record.kind === "positioned" ? record.current(now) : record.current(),
    );
  };

  if (positioned) {
    if (!current()) throw new TypeError("Positioned reader group changed during preparation");

    for (const record of records) {
      if (record.kind !== "positioned") continue;
      record.recheckReader();
      if (!current()) throw new TypeError("Positioned reader group changed during preparation");
    }
  }

  const commit = Object.freeze({
    publish() {
      if (phase !== "sealed") throw new TypeError("Expected the sealed passive query publication");

      if (records.some((record) => record.kind === "query" && record.caller.providerScope?.closed))
        throw new TypeError("A scoped Query caller retired before passive publication");

      for (let index = 0; index < scopedRecords.length; index++)
        if (!scopedRecords[index]!.current())
          throw new TypeError("The scoped Stream reservation is stale");

      phase = "published";
      for (let index = 0; index < scopedRecords.length; index++) scopedRecords[index]!.publish();
      prepared.publish();

      for (let index = 0; index < scopedLandings.length; index++) {
        const { runtime, landingAt, generation, revision } = scopedLandings[index]!;

        runtime.hasCommitted = true;
        runtime.lastLandingAt = landingAt;
        runtime.generation = generation;
        runtime.scopedValueRevision = revision;
      }

      for (let index = 0; index < plans.length; index += 1) {
        const { state, after, stores, nextProjections } = plans[index]!;

        state.stores = after;
        if (nextProjections !== undefined) state.projections = nextProjections;

        for (let at = 0; at < stores.length; at += 1) {
          const { runtime, planned } = stores[at]!;

          runtime.keyedKind = planned.keyedKind;
          runtime.configured = planned.configured;
          runtime.declared = planned.declared;
          runtime.initial = planned.initial;
          runtime.initialSpecified = planned.initialSpecified;
          runtime.equals = planned.equals;
          runtime.equalsSpecified = planned.equalsSpecified;
          runtime.snapshot = planned.snapshot;
          runtime.snapshotSpecified = planned.snapshotSpecified;
          runtime.hasCommitted = planned.hasCommitted;
          runtime.lastLandingAt = planned.lastLandingAt;
          runtime.generation = planned.generation;
          runtime.dropped = false;
          runtime.queryDeadline = undefined;
          runtime.callers = planned.callers;
          runtime.source = planned.source;
          runtime.streamSource = planned.streamSource;
          runtime.onReadableActivation = planned.onReadableActivation;
        }
      }

      for (const facet of cachedStoreFacets) restoredFacetReads.add(facet);

      for (let index = 0; index < records.length; index++) {
        const record = records[index]!;

        if (record.kind !== "scoped") record.publish();
      }
    },
    notify() {
      if (phase !== "published")
        throw new TypeError("Passive query publication has no pending notification");

      phase = "delivered";
      const errors: unknown[] = [];

      for (const record of records) {
        try {
          record.deliver();
        } catch (error) {
          errors.push(error);
        }
      }

      try {
        prepared.notify();
      } catch (error) {
        errors.push(error);
      }

      for (const { stores } of plans) {
        for (const { runtime } of stores) {
          try {
            touch(runtime);
            if (runtime.keyedKind === "query") armStoreTimer(runtime);
          } catch (error) {
            errors.push(error);
          }
        }
      }

      if (errors.length === 1) throw errors[0];

      if (errors.length > 1)
        throw new AggregateError(errors, "Passive query publication notification failed");
    },
  });

  return Object.freeze({
    current,
    seal(isCurrent?: () => boolean) {
      if (phase !== "prepared" || isCurrent?.() === false) return undefined;
      if (!current()) return undefined;
      phase = "sealed";
      return commit;
    },
  });
}
