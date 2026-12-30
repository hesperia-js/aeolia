import type {
  Contract,
  Graph,
  QueryDefinition,
  QueryProgressSnapshot,
  QueryProgressEvent,
  Readable,
  Store,
  StoreDefinition,
  StoreKey,
  StoreStatus,
  StreamStatus,
} from "./types.ts";
import type { Fault, Unsubscribe } from "../fault.ts";
import type { Computed, WritableSignal } from "../reactive.ts";
import type { NativeStreamDefinition, PositionedStreamEvent } from "./positioned-types.ts";
import type { PositionedFrame, PositionedSession } from "./positioned-stream.ts";
import type {
  PhysicalWork,
  ResetCleanupScope,
  RetirementOwner,
  prepareResourceRetirement,
  createPhysicalCompletion,
} from "./retirement.ts";

export type TimerHandle = ReturnType<typeof setTimeout>;

export interface QuerySource<T> {
  readonly query: QueryDefinition<unknown, T, any, any>;
  readonly input: unknown;
}

export interface Prediction<T> {
  readonly id: number;
  readonly apply: (current: T | undefined) => T | undefined;
  /** A reversible Query layer belongs to its provider scope or a standalone owner. */
  readonly queryOwner?: object;
  /** Whether the mutation that created this prediction completed successfully. */
  succeeded: boolean;
  dead: boolean;
  reported: boolean;
}

export interface QueryCaller<T> extends QuerySource<T> {
  providerScope?: QueryProviderScope;
  pendingReadiness?: Set<() => void>;
  readonly windowMs: number;
  readonly runtime: StoreRuntime<T>;
  readonly statusCell: WritableSignal<StoreStatus>;
  readonly status: Readable<StoreStatus>;
  readonly pending: Readable<boolean>;
  readonly abortSignal?: AbortSignal;
}

export interface QueryProviderScope {
  readonly retired: Promise<void>;
  close(): void;
  readonly closed: boolean;
  connect(removeCaller: () => void, beforeClose?: () => void): void;
  retain(request: QueryRequest): void;
}

export interface QueryRequest {
  readonly controller: AbortController;
  readonly progressIdentity: object;
  readonly generation: number;
  /** Reset identity under which this request was issued. */
  readonly resetEpoch: number;
  /** Whether this request is the one automatic recovery allowed after a failure. */
  readonly automaticRecovery: boolean;
  /** Successful predictions present when this request was issued. */
  readonly predictionIds: readonly number[];
  promise: Promise<void>;
  providerFinished?: true;
  providerRetirement?: Set<() => void>;
  outcome: Promise<QueryOutcome>;
  resolveOutcome: (outcome: QueryOutcome) => void;
  outcomeReported: boolean;
  retainCommitted?: true;
  readonly callerAbortSignal?: AbortSignal;
  removeCallerAbort: () => void;
  removeRequestAbort?: () => void;
  settled: boolean;
  superseded: boolean;
}

export interface QueryProgressListener {
  readonly observer: (event: QueryProgressEvent<unknown>) => void;
  active: boolean;
  frontier: number;
  /** Stops a call-owned listener when its signal, caller, or native owner retires. */
  cohortStop?: (retiring?: boolean) => void;
}

export interface QueryProgressDelivery {
  readonly sequence: number;
  readonly event: QueryProgressEvent<unknown>;
  readonly request?: QueryRequest;
  readonly target?: QueryProgressListener;
}

/** Plain per-query authority behind the coalescing reactive projection. */
export interface QueryProgressAuthority {
  current: QueryProgressSnapshot<unknown>;
  request?: QueryRequest;
  sequence: number;
  readonly listeners: Set<QueryProgressListener>;
  readonly queue: (QueryProgressDelivery | undefined)[];
  readonly continuationErrors: unknown[];
  dispatching: boolean;
}

export type QueryOutcome = { readonly ok: true } | { readonly ok: false; readonly error: unknown };

export interface OrdinaryStreamDetachment {
  readonly session: object;
  readonly status: "empty" | "closed" | "failed";
  readonly reason: unknown;
}

export type OrdinaryStreamTerminal =
  | { readonly kind: "changed" }
  | { readonly kind: "fault"; readonly cause: unknown }
  | {
      readonly kind: "sample";
      readonly available: boolean;
      readonly value: unknown;
    };

export interface StreamSession<T> {
  readonly physical: PhysicalWork;
  readonly detachment?: ReturnType<typeof createPhysicalCompletion<OrdinaryStreamDetachment>> & {
    readCallerAbortReason(): unknown;
  };
  readonly retirement?: ReturnType<typeof prepareResourceRetirement>;
  readonly registeredMember?: object;
  readonly terminal?: {
    sample?: OrdinaryStreamTerminal;
    detachment?: OrdinaryStreamDetachment;
  };
  readonly controller: AbortController;
  readonly token: object;
  /** Reset identity under which this session was opened. */
  readonly resetEpoch: number;
  readonly listeners: Set<(event: StreamEvent<T>) => void>;
  readonly positioned?: PositionedSession<T>;
  iterator?: AsyncIterator<T | PositionedStreamEvent<unknown, T>>;
  removeCallerAbort?: () => void;
  removeControllerAbort?: () => void;
  /** Disconnect a scoped view after sealing its final sample and before external cleanup. */
  readonly onDetached?: () => void;
  /** Start of the current uninterrupted interval without live readables. */
  unobservedSince?: number;
  ended: boolean;
  emitted: boolean;
  consuming: boolean;
}

export interface StreamSource<T> {
  readonly stream: NativeStreamDefinition<unknown, T, any>;
  readonly input: unknown;
  readonly member?: object;
  readonly abortSignal?: AbortSignal;
}

export interface GraphResetOperation {
  readonly epoch: number;
  readonly signal: AbortSignal;
  readonly reject: (reason: unknown) => void;
  readonly abort: (reason: unknown) => void;
}

export interface GraphProjection {
  readonly captureCancellation: () => ((reason: unknown) => void) | undefined;
  readonly reset: () => (() => void) | undefined;
  readonly restart: () => void;
  readonly dispose: () => void;
}

export type StreamEvent<T> =
  | { readonly kind: "value"; readonly value: T; readonly positioned?: PositionedFrame<T> }
  | { readonly kind: "gap" }
  | { readonly kind: "close"; readonly failed: boolean; readonly reason?: unknown };

export interface CollectionCandidate {
  readonly runtime: StoreRuntime<unknown>;
  deadline: number;
}

export interface StoreRuntime<T> {
  readonly graph: GraphRuntime<any>;
  readonly key: StoreKey;
  readonly store: Store<T>;
  readonly committed: WritableSignal<T | undefined>;
  readonly hasCommittedSignal: WritableSignal<boolean>;
  readonly predictionStack: WritableSignal<readonly Prediction<T>[]>;
  /** A Query projector is running before its first publication or during an edit. */
  queryPredictionTrial?: boolean;
  readonly presence: WritableSignal<boolean>;
  readonly value: Computed<T | undefined>;
  readonly lifecycle: WritableSignal<number>;
  readonly error: Computed<unknown>;
  readonly errorCell: WritableSignal<unknown>;
  readonly streamStatusCell: WritableSignal<StreamStatus>;
  readonly streamStatus: Computed<StreamStatus>;
  callers: QueryCaller<T>[];
  /** A finite window has been created for this runtime at least once. */
  hasFiniteQueryWindow?: true;
  queryDeadline?: { base: number; deadline: number };
  readonly requests: Set<QueryRequest>;
  requestMissGeneration?: number;
  readonly livenessStops: Unsubscribe[];
  readonly readStops: Unsubscribe[];
  keyedKind?: "query" | "stream";
  queryError?: Computed<unknown> & { clear(): void };
  source?: QuerySource<T>;
  streamSource?: StreamSource<T>;
  restoredReaderStore?: boolean;
  onReadableActivation?: () => void;
  refreshOnActivation: boolean;
  activeRequest?: QueryRequest;
  stream?: StreamSession<T>;
  streamToken?: object;
  /** Only accepted scoped values advance this counter, including equal writes. */
  scopedValueRevision?: number;
  /** Invalidate an imported base on reset or release an address on collection. */
  onScopedInvalidation?: (event: "reset" | "collected") => void;
  timer?: TimerHandle;
  initial?: T;
  equals: (a: T, b: T) => boolean;
  snapshot: boolean;
  configured: boolean;
  declared: boolean;
  initialSpecified: boolean;
  equalsSpecified: boolean;
  snapshotSpecified: boolean;
  hasCommitted: boolean;
  failing: boolean;
  /** True after failed automatic recovery until explicit retry re-arms the query. */
  recoveryDisarmed: boolean;
  invalidated: boolean;
  lastLandingAt?: number;
  lastSettledAt?: number;
  generation: number;
  lastInteraction: number;
  liveReadableCount: number;
  progressReadableCount: number;
  queryProgressAuthority?: QueryProgressAuthority;
  queryProgressCell?: WritableSignal<QueryProgressSnapshot<unknown>>;
  queryProgressReadable?: Readable<QueryProgressSnapshot<unknown>>;
  availabilityLive: boolean;
  readyWaiterCount: number;
  valueLive: boolean;
  collectionIndex: number;
  dropped: boolean;
  disposed: boolean;
}

export interface GraphRuntime<C extends Contract> extends Graph<C> {
  readonly __runtime: GraphRuntimeState<C>;
}

export interface GraphRuntimeState<C extends Contract> {
  readonly graph: GraphRuntime<C>;
  readonly namespace: string;
  readonly idleMs: number;
  readonly maxPredictions: number;
  readonly onUnobservedFault?: (error: unknown) => void;
  stores: Map<string, StoreRuntime<unknown>>;
  /** Whether the contract declares any ordinary or positioned stream members. */
  hasStreamMembers: boolean;
  /** Stream addresses are owned by their bindings and stay outside the raw key map. */
  readonly scopedStores: Set<StoreRuntime<unknown>>;
  readonly subscriptionScope: { closed: boolean; readonly readables: Set<Readable<unknown>> };
  readonly declaredStores: Map<string, StoreDefinition<unknown>>;
  readonly faultObservers: Set<(fault: Fault) => void>;
  readonly activeControllers: Set<AbortController>;
  readonly retirement: RetirementOwner;
  readonly resetCleanupScopes: Set<ResetCleanupScope>;
  resetCleanupScope?: ResetCleanupScope;
  disposalObservers?: Set<() => void>;
  disposal?: {
    readonly steps: Generator<() => void, void, void>;
    active: boolean;
    complete: boolean;
    resumeWork?: PhysicalWork;
  };
  projections: Set<GraphProjection>;
  readonly collectionHeap: CollectionCandidate[];
  stopAbort?: Unsubscribe;
  collectionTimer?: TimerHandle;
  sweepScheduled: boolean;
  nextPredictionId: number;
  resetEpoch: number;
  readonly resetVersion: WritableSignal<number>;
  resetOperation?: GraphResetOperation;
  disposed: boolean;
}

/**
 * Graph-owned store state exposed only to Aeolia's realm-crossing implementation.
 *
 * @internal
 */
export interface RealmStoreState {
  /** Exact graph-local key for this runtime. */
  readonly key: StoreKey;

  /** Whether the committed value is eligible for snapshot encoding. */
  readonly snapshot: boolean;

  /** Whether the runtime currently contains a committed value. */
  readonly hasCommitted: boolean;

  /** Generation attached to the current committed value. */
  readonly generation: number;

  /** Host timestamp of the most recent committed landing, when one exists. */
  readonly lastLandingAt?: number;

  /** Reads the committed base without folding optimistic predictions over it. */
  readonly committedValue: () => unknown;
}
