import { storeKey } from "./identity.ts";
import { readOrdinaryStreamOpening, selectedProjectionSession } from "./stream.ts";
import type { Graph, OpenOptions, StreamDefinition, StreamStore } from "./types.ts";
import {
  graphRuntimeByGraph,
  registerProjection,
  scopedProjectionReadables,
  reportGraphContinuationError,
} from "./registry.ts";
import { Fault } from "../fault.ts";
import { isObject } from "../utils.ts";
import { Signal, signal, __internal as reactiveInternal } from "../reactive.ts";
import type { Readable } from "../reactive.ts";
import { assertStoreOpen } from "./faults.ts";
import { isLive, scheduleSweep, updateCollectionCandidate } from "./collection.ts";
import type {
  GraphProjection,
  GraphRuntimeState,
  StreamEvent,
  StoreRuntime,
  StreamSession,
} from "./runtime.ts";
import {
  currentPositionedSession,
  notePositionedCaptureChange,
  positionedCaptureEnd,
  streamViews,
} from "./positioned-stream.ts";
import type {
  PositionedCaptureEnd,
  PositionedCaptureTerminal,
  PositionedFrame,
} from "./positioned-stream.ts";
import type {
  PositionedFoldReceipt,
  PositionedStoreCheckpoint,
  PositionedStoreProjectionValues,
} from "./positioned-types.ts";
import type { RetirementOwner } from "./retirement.ts";
import {
  beginPhysicalWork,
  finishPhysicalWork,
  observePhysicalWork,
  physicalCleanup,
  retainResetCleanup,
  returnPhysicalIterator,
} from "./retirement.ts";

const projectionInitialByValueCell = new WeakMap<object, unknown>();

interface TerminalProjectionCleanup {
  remainingReadables: number;
  readonly state: WeakRef<GraphRuntimeState<any>>;
  readonly projection: WeakRef<GraphProjection>;
}

const terminalProjectionReadableFinalizer = new FinalizationRegistry<TerminalProjectionCleanup>(
  (cleanup) => {
    cleanup.remainingReadables -= 1;

    if (cleanup.remainingReadables === 0) {
      const state = cleanup.state.deref();
      const projection = cleanup.projection.deref();

      if (state !== undefined && projection !== undefined) state.projections.delete(projection);
    }
  },
);

/**
 * Lifecycle state of a stream projection.
 *
 * A projection starts `open`, becomes `closed` on explicit close, normal
 * iterator completion, or graph disposal, and becomes `failed` when its
 * source reports a gap, the iterator fails, accumulation overflows with the
 * default policy, or a reducer throws.
 */
export type ProjectionStatus = "open" | "closed" | "failed";

/**
 * Accumulates stream emissions in a bounded array.
 *
 * `max` must be a finite positive integer. When the bound is reached,
 * `onOverflow` defaults to `"fail"`; `"drop-oldest"` keeps the newest `max`
 * items instead.
 */
export type AccumulatePolicy = {
  /** Selects bounded array accumulation. */
  readonly kind: "accumulate";

  /** Maximum number of emissions retained in the projected value. */
  readonly max: number;

  /** Overflow behavior; defaults to `"fail"`. */
  readonly onOverflow?: "drop-oldest" | "fail";
};

/**
 * Folds each stream emission into one projected value.
 *
 * The initial value is exposed before the first emission. `step` is called
 * once per emission with the previous projected value and the new item.
 */
export type ReducePolicy<T, V> = {
  /** Selects reducer-based projection. */
  readonly kind: "reduce";

  /** Projected value before the first stream item is received. */
  readonly initial: V;

  /** Computes the next projected value from the previous value and an item. */
  readonly step: (accumulator: V, item: T) => V;
};

/** The accumulation or reduction policy used by {@link project}. */
export type ProjectionPolicy<T, V> = AccumulatePolicy | ReducePolicy<T, V>;

/** Validates policy fields without executing the reducer or inspecting its data. */
function isProjectionPolicy(value: unknown): value is ProjectionPolicy<unknown, unknown> {
  if (!isObject(value) || !("kind" in value)) return false;

  if (value.kind === "reduce")
    return "initial" in value && "step" in value && typeof value.step === "function";

  if (value.kind !== "accumulate") return false;
  return (
    "max" in value &&
    typeof value.max === "number" &&
    (!("onOverflow" in value) ||
      value.onOverflow === undefined ||
      value.onOverflow === "fail" ||
      value.onOverflow === "drop-oldest")
  );
}

/**
 * A value maintained from stream emissions.
 *
 * The graph/definition overload of {@link project} opens an independent source.
 * The StreamStore overload consumes future emissions from its existing shared
 * session. Closing a shared projection releases only that projection's listener;
 * the source remains subject to the graph's normal listener/collection lifetime.
 */
export interface Projection<V> {
  /** The accumulated array or reduced value produced so far. */
  readonly value: Readable<V>;

  /** The projection's current lifecycle state. */
  readonly status: Readable<ProjectionStatus>;

  /** The failure reason, or `undefined` until a failure occurs. */
  readonly error: Readable<unknown>;

  /**
   * Terminates the projection and releases its source listener.
   * An independently opened source is also aborted.
   *
   * Closing is idempotent. It sets `status` to `"closed"`, does not create an
   * error, and ignores later source emissions. A projection that has already
   * failed remains `"failed"` when closed again.
   */
  close(): void;
}

interface ProjectionSource<T> {
  readonly retirement: RetirementOwner;
  readonly controller: AbortController;
  readonly generation: number;
  iterator?: AsyncIterator<T>;
  detach?: () => void;
  retired: boolean;
}

interface ProjectionRuntime<T, V> {
  readonly graph: Graph;
  readonly valueCell: ReturnType<typeof signal<V>>;
  readonly statusCell: ReturnType<typeof signal<ProjectionStatus>>;
  readonly errorCell: ReturnType<typeof signal<unknown>>;
  readonly policy: ProjectionPolicy<T, V>;
  source: ProjectionSource<T>;
  unregister?: () => void;
  restartSource?: () => void;
  closed: boolean;
  positionedFrame?: PositionedFrame<T>;
  selectedSession?: StreamSession<T>;
  sharedSession?: StreamSession<T>;
  sharedStore?: StoreRuntime<T>;
}

const sharedProjections = new WeakMap<object, ProjectionRuntime<unknown, unknown>>();
const positionedFoldEnds = new WeakMap<object, WeakMap<object, PositionedCaptureEnd>>();
const positionedCaptures = new WeakMap<
  object,
  {
    readonly current: () => boolean;
    readonly source: StreamStore<unknown>;
    readonly projections: readonly Projection<unknown>[];
    readonly store: StoreRuntime<unknown>;
    readonly session: StreamSession<unknown>;
    readonly folds: readonly ProjectionRuntime<unknown, unknown>[];
  }
>();

interface StagedProjections {
  readonly entries: GraphProjection[];
  readonly retained: () => boolean;
  readonly assertPublished: () => void;
  readonly session?: StreamSession<any>;
}

export function positionedCaptureRecord(checkpoint: object) {
  return positionedCaptures.get(checkpoint);
}
const foldReceipts = new WeakMap<
  object,
  {
    readonly fold: ProjectionRuntime<unknown, unknown>;
    readonly session: StreamSession<unknown>;
    readonly frame: PositionedFrame<unknown>;
  }
>();
const acknowledgedFrames = new WeakSet<PositionedFrame<unknown>>();

function validateMax(max: number): void {
  // short-circuit to avoid the more expensive Number.isInteger check when max is not finite
  if (!(Number.isFinite(max) && max >= 1 && Number.isInteger(max))) {
    throw new Fault("contract", ["max"]);
  }
}

function reportProjectionError<T, V>(runtime: ProjectionRuntime<T, V>, error: unknown): void {
  reportGraphContinuationError(runtime.graph, error);
}

function safeSet<T, V>(runtime: ProjectionRuntime<T, V>, set: () => void): void {
  try {
    set();
  } catch (error) {
    reportProjectionError(runtime, error);
  }
}

function stopSource<T>(source: ProjectionSource<T>, reason?: unknown): (() => void) | undefined {
  if (source.retired) return undefined;
  source.retired = true;
  const detach = source.detach;
  const iterator = source.iterator;

  source.detach = undefined;
  source.iterator = undefined;
  const cleanupWork = beginPhysicalWork(source.retirement, "cleanup");
  let cleaned = false;

  return () => {
    if (cleaned) return;
    cleaned = true;

    try {
      const failures: unknown[] = [];
      const attempt = (action: () => void): void => {
        try {
          physicalCleanup(source.retirement, action);
        } catch (error) {
          failures.push(error);
        }
      };

      if (detach !== undefined) attempt(detach);
      attempt(() => source.controller.abort(reason));
      attempt(() => {
        if (iterator == null) return;
        const close = iterator.return;

        if (typeof close !== "function") return;

        try {
          returnPhysicalIterator(source.retirement, iterator, "projection-return", close);
        } catch {
          // A source's close error does not replace its current lifecycle result.
        }
      });
      if (failures.length === 1) throw failures[0];

      if (failures.length > 1)
        throw new AggregateError(failures, "Several projection cleanup operations failed");
    } finally {
      finishPhysicalWork(cleanupWork);
    }
  };
}

function registerTerminalReset<V>(
  graph: Graph,
  terminalStatus: ProjectionStatus,
  valueCell: WeakRef<ReturnType<typeof signal<V>>>,
  statusCell: WeakRef<ReturnType<typeof signal<ProjectionStatus>>>,
  errorCell: WeakRef<ReturnType<typeof signal<unknown>>>,
): void {
  const state = graphRuntimeByGraph.get(graph as object);

  if (state === undefined || state.disposed) return;

  let unregister: (() => void) | undefined;
  const finalizerToken = {};
  let active = true;
  const reset = (): void => {
    if (!active) return;
    active = false;
    const resetEpoch = state.resetEpoch;
    const current = (): boolean => state.resetEpoch === resetEpoch;

    terminalProjectionReadableFinalizer.unregister(finalizerToken);
    unregister?.();
    unregister = undefined;

    const value = valueCell.deref();
    const status = statusCell.deref();
    const error = errorCell.deref();
    const initial =
      value !== undefined && projectionInitialByValueCell.has(value)
        ? projectionInitialByValueCell.get(value)
        : ([] as unknown as V);

    if (value !== undefined) projectionInitialByValueCell.delete(value);

    if (status !== undefined) {
      try {
        status.set(terminalStatus);
      } catch (reason) {
        reportGraphContinuationError(graph, reason);
      }
    }

    if (current() && value !== undefined) {
      try {
        value.set(initial as V);
      } catch (reason) {
        reportGraphContinuationError(graph, reason);
      }
    }

    if (current() && error !== undefined) {
      try {
        error.set(undefined);
      } catch (reason) {
        reportGraphContinuationError(graph, reason);
      }
    }
  };
  const projection: GraphProjection = {
    captureCancellation: () => undefined,
    reset: () => {
      reset();
      return undefined;
    },
    restart: () => undefined,
    dispose: () => undefined,
  };

  unregister = registerProjection(graph, projection);
  const cleanup: TerminalProjectionCleanup = {
    remainingReadables: 0,
    state: new WeakRef(state),
    projection: new WeakRef(projection),
  };

  for (const readable of [valueCell, statusCell, errorCell]) {
    const cell = readable.deref();

    if (cell === undefined) continue;
    cleanup.remainingReadables += 1;
    terminalProjectionReadableFinalizer.register(cell, cleanup, finalizerToken);
  }
}

function finish<T, V>(
  runtime: ProjectionRuntime<T, V>,
  failed: boolean,
  reason?: unknown,
  source = runtime.source,
  abortReason?: unknown,
): void {
  const cleanup = stopSource(source, abortReason);

  if (cleanup === undefined) return;

  if (runtime.source !== source || runtime.closed) {
    cleanup();
    return;
  }

  runtime.closed = true;
  const session = runtime.sharedSession;
  const positioned = session?.positioned;

  if (session !== undefined && positioned !== undefined) {
    let ends = positionedFoldEnds.get(runtime);

    if (ends === undefined) positionedFoldEnds.set(runtime, (ends = new WeakMap()));
    ends.set(
      session,
      positionedCaptureEnd(
        positioned,
        failed ? { kind: "failed", cause: reason } : { kind: "invalidated" },
      ),
    );
    notePositionedCaptureChange(positioned);
  }

  const state = graphRuntimeByGraph.get(runtime.graph as object);
  const resetEpoch = state?.resetEpoch;
  const resetVersion = state?.resetVersion.peek();
  const current = (): boolean =>
    runtime.source === source &&
    state?.resetEpoch === resetEpoch &&
    state?.resetVersion.peek() === resetVersion;
  const unregister = runtime.unregister;

  runtime.unregister = undefined;
  const terminalStatus = failed ? "failed" : "closed";

  if (unregister !== undefined) physicalCleanup(source.retirement, unregister);

  if (current())
    registerTerminalReset(
      runtime.graph,
      terminalStatus,
      new WeakRef(runtime.valueCell),
      new WeakRef(runtime.statusCell),
      new WeakRef(runtime.errorCell),
    );

  let cleanupError: unknown;
  let cleanupFailed = false;

  try {
    cleanup();
  } catch (error) {
    cleanupFailed = true;
    cleanupError = error;
  }

  if (current() && failed && reason != null) safeSet(runtime, () => runtime.errorCell.set(reason));

  if (current())
    safeSet(runtime, () =>
      physicalCleanup(source.retirement, () => runtime.statusCell.set(terminalStatus)),
    );

  if (cleanupFailed) throw cleanupError;
}

function prepareReset<T, V>(runtime: ProjectionRuntime<T, V>): (() => void) | undefined {
  if (runtime.closed) return undefined;
  const previous = runtime.source;
  const state = graphRuntimeByGraph.get(runtime.graph as object);
  const detached = stopSource(previous);
  const cleanup =
    detached === undefined ? undefined : retainResetCleanup(state?.resetCleanupScope, detached);
  const source: ProjectionSource<T> = {
    retirement: previous.retirement,
    controller: new AbortController(),
    generation: previous.generation + 1,
    retired: false,
  };

  runtime.source = source;
  const resetEpoch = state?.resetEpoch;
  const current = (): boolean =>
    isCurrentGeneration(runtime, source.controller, source.generation) &&
    state?.resetEpoch === resetEpoch;

  safeSet(runtime, () => {
    const initial =
      runtime.policy.kind === "reduce" ? runtime.policy.initial : ([] as unknown as V);

    if (current()) runtime.valueCell.set(initial);
  });
  if (current()) safeSet(runtime, () => runtime.errorCell.set(undefined));
  if (current()) safeSet(runtime, () => runtime.statusCell.set("open"));
  return cleanup;
}

function fail<T, V>(runtime: ProjectionRuntime<T, V>, reason: unknown): void {
  finish(runtime, true, reason);
}

function isCurrentGeneration<T, V>(
  runtime: ProjectionRuntime<T, V>,
  controller: AbortController,
  generation: number,
): boolean {
  return (
    !runtime.closed &&
    !runtime.source.retired &&
    runtime.source.controller === controller &&
    runtime.source.generation === generation
  );
}

function accept<T, V>(
  runtime: ProjectionRuntime<T, V>,
  item: T,
  controller: AbortController,
  generation: number,
): void {
  if (!isCurrentGeneration(runtime, controller, generation)) return;
  const policy = runtime.policy;

  if (policy.kind === "reduce") {
    let next: V;

    try {
      next = policy.step(runtime.valueCell.peek(), item);
    } catch (error) {
      if (isCurrentGeneration(runtime, controller, generation)) fail(runtime, error);
      return;
    }

    if (!isCurrentGeneration(runtime, controller, generation)) return;
    safeSet(runtime, () => runtime.valueCell.set(next));
    return;
  }

  const current = runtime.valueCell.peek() as unknown as readonly T[];

  if (current.length >= policy.max) {
    if ((policy.onOverflow ?? "fail") === "fail") {
      fail(runtime, new Error("Aeolia projection accumulation exceeded max"));
      return;
    }

    safeSet(runtime, () => runtime.valueCell.set([...current.slice(1), item] as unknown as V));
    return;
  }

  safeSet(runtime, () => runtime.valueCell.set([...current, item] as unknown as V));
}

async function consume<T, V>(
  runtime: ProjectionRuntime<T, V>,
  controller: AbortController,
  generation: number,
): Promise<void> {
  const iterator = runtime.source.iterator;

  if (iterator === undefined) return;

  try {
    while (isCurrentGeneration(runtime, controller, generation)) {
      const next = iterator.next;

      if (!isCurrentGeneration(runtime, controller, generation)) return;
      const result = await Reflect.apply(next, iterator, []);

      if (!isCurrentGeneration(runtime, controller, generation)) return;

      if (result.done) {
        finish(runtime, false);
        return;
      }

      accept(runtime, result.value, controller, generation);
    }
  } catch (error) {
    if (isCurrentGeneration(runtime, controller, generation)) fail(runtime, error);
  }
}

function initializeProjection<T, V>(
  graph: Graph,
  policy: ProjectionPolicy<T, V>,
  staged?: StagedProjections,
): { runtime: ProjectionRuntime<T, V>; projection: Projection<V> } {
  const valueCell = signal<V>(policy.kind === "reduce" ? policy.initial : ([] as unknown as V));
  const statusCell = signal<ProjectionStatus>("open");
  const errorCell = signal<unknown>(undefined);
  const controller = new AbortController();
  const runtime: ProjectionRuntime<T, V> = {
    graph,
    valueCell,
    statusCell,
    errorCell,
    policy,
    source: {
      retirement: graphRuntimeByGraph.get(graph as object)!.retirement,
      controller,
      generation: 0,
      retired: false,
    },
    closed: false,
  };

  if (policy.kind === "reduce") projectionInitialByValueCell.set(valueCell, policy.initial);

  const close = (): void => finish(runtime, false);
  const projection: Projection<V> = Object.freeze({
    value: valueCell,
    status: statusCell,
    error: errorCell,
    close,
  });

  const entry: GraphProjection = {
    captureCancellation: () => {
      const source = runtime.source;

      return runtime.closed || source.retired
        ? undefined
        : (reason) => finish(runtime, false, undefined, source, reason);
    },
    reset: () => {
      const cleanup = prepareReset(runtime);

      if (runtime.selectedSession !== undefined) finish(runtime, false);

      return cleanup;
    },
    restart: () => {
      if (!runtime.closed) runtime.restartSource?.();
    },
    dispose: close,
  };

  if (staged === undefined) runtime.unregister = registerProjection(graph, entry);
  else {
    const state = graphRuntimeByGraph.get(graph)!;

    staged.entries.push(entry);
    runtime.unregister = () => {
      state.projections.delete(entry);
    };

    for (const readable of [valueCell, statusCell, errorCell])
      reactiveInternal.onActualRead(readable, staged.assertPublished);
  }

  return { runtime, projection };
}

function makeProjection<T, V>(
  graph: Graph,
  stream: StreamDefinition<any, T, any>,
  input: unknown,
  policy: ProjectionPolicy<T, V>,
): Projection<V> {
  const { runtime, projection } = initializeProjection(graph, policy);

  runtime.restartSource = () => openIndependent(runtime, graph, stream, input);
  openIndependent(runtime, graph, stream, input, true);
  return projection;
}

function openIndependent<T, V>(
  runtime: ProjectionRuntime<T, V>,
  graph: Graph,
  stream: StreamDefinition<any, T, any>,
  input: unknown,
  propagateKeyError = false,
): void {
  const source = runtime.source;
  const physical = beginPhysicalWork(source.retirement, "projection");
  let observed = false;

  try {
    const controller = source.controller;
    const generation = source.generation;
    let key: ReturnType<typeof storeKey>;

    try {
      const keyForInput = stream.key;

      if (!isCurrentGeneration(runtime, controller, generation)) return;
      key = storeKey(Reflect.apply(keyForInput, stream, [input]));
    } catch (error) {
      if (!isCurrentGeneration(runtime, controller, generation)) return;

      if (propagateKeyError) {
        runtime.unregister?.();
        runtime.unregister = undefined;
        runtime.closed = true;
        stopSource(source)?.();
        throw error;
      }

      fail(runtime, error);
      return;
    }

    if (!isCurrentGeneration(runtime, controller, generation)) return;
    const options: OpenOptions = {
      abortSignal: controller.signal,
      graph: graph.id,
      key,
      reportGap: () => {
        if (isCurrentGeneration(runtime, controller, generation))
          fail(runtime, new Error("Aeolia projection stream reported a gap"));
      },
    };
    let iterable: AsyncIterable<T>;

    try {
      const open = stream.open;

      if (!isCurrentGeneration(runtime, controller, generation)) return;
      iterable = Reflect.apply(open, stream, [input, options]);
      if (!isCurrentGeneration(runtime, controller, generation)) return;
      const iterator = iterable[Symbol.asyncIterator]();

      if (!isCurrentGeneration(runtime, controller, generation)) {
        try {
          returnPhysicalIterator(source.retirement, iterator, "projection-return");
        } catch {
          // The source generation has already been retired.
        }

        return;
      }

      source.iterator = iterator;
    } catch (error) {
      if (!isCurrentGeneration(runtime, controller, generation)) return;
      fail(runtime, error);
      return;
    }

    const consuming = consume(runtime, controller, generation);

    observed = true;
    observePhysicalWork(physical, consuming);
  } finally {
    if (!observed) finishPhysicalWork(physical);
  }
}

function makeSharedProjection<T, V>(
  source: StreamStore<T>,
  policy: ProjectionPolicy<T, V>,
  seed?: { readonly value: V; readonly frame: PositionedFrame<T> | undefined },
  staged?: StagedProjections,
): Projection<V> {
  const store = streamViews.get(source) as StoreRuntime<T> | undefined;

  if (store === undefined)
    throw new TypeError("A shared projection requires an Aeolia StreamStore");

  assertStoreOpen(store);
  const selected = selectedProjectionSession(source);
  const opening = selected === undefined ? undefined : readOrdinaryStreamOpening(source);

  if (selected?.ended && opening?.readDetachment?.() === undefined)
    throw new TypeError("The selected stream is completing detachment");

  const { runtime, projection } = initializeProjection(store.graph, policy, staged);

  runtime.selectedSession = selected;

  if (store.scopedValueRevision !== undefined) {
    scopedProjectionReadables.add(projection.value);
    scopedProjectionReadables.add(projection.status);
    scopedProjectionReadables.add(projection.error);
  }

  sharedProjections.set(projection, runtime as unknown as ProjectionRuntime<unknown, unknown>);
  runtime.restartSource = () => attachSharedProjection(runtime, store, source);
  attachSharedProjection(runtime, store, source, staged?.retained, selected ?? staged?.session);

  if (seed !== undefined) {
    runtime.valueCell.set(seed.value);
    runtime.positionedFrame = seed.frame;
  }

  return projection;
}

function attachSharedProjection<T, V>(
  runtime: ProjectionRuntime<T, V>,
  store: StoreRuntime<T>,
  source: StreamStore<T>,
  retained: () => boolean = () => true,
  session = runtime.selectedSession ?? store.stream,
): void {
  if (runtime.closed || runtime.source.retired || runtime.source.detach !== undefined) return;
  const generationSource = runtime.source;

  if (session === undefined || session.ended) {
    const selected = runtime.selectedSession;
    const receipt =
      selected === undefined ? undefined : readOrdinaryStreamOpening(source)?.readDetachment?.();
    const failed =
      selected === undefined ? source.status.peek() === "failed" : receipt?.status === "failed";

    finish(
      runtime,
      failed,
      failed ? (selected === undefined ? source.error.peek() : receipt?.reason) : undefined,
    );
    return;
  }

  const controller = generationSource.controller;
  const generation = generationSource.generation;

  runtime.sharedSession = session;
  runtime.sharedStore = store;
  runtime.positionedFrame = undefined;
  const listener = (event: StreamEvent<unknown>): void => {
    if (
      !isCurrentGeneration(runtime, controller, generation) ||
      store.stream !== session ||
      session.resetEpoch !== store.graph.__runtime.resetEpoch
    )
      return;

    if (event.kind === "value") {
      accept(runtime, event.value as T, controller, generation);

      if (isCurrentGeneration(runtime, controller, generation))
        runtime.positionedFrame = event.positioned as PositionedFrame<T> | undefined;
    } else if (event.kind === "gap")
      fail(runtime, new Error("Aeolia projection stream reported a gap"));
    else finish(runtime, event.failed, event.reason);
  };

  session.listeners.add(listener);
  session.unobservedSince = undefined;

  if (retained()) {
    updateCollectionCandidate(store);
    scheduleSweep(store.graph.__runtime);
  }

  generationSource.detach = () => {
    runtime.sharedSession = undefined;
    runtime.sharedStore = undefined;
    runtime.positionedFrame = undefined;
    session.listeners.delete(listener);
    if (store.stream === session && !isLive(store)) session.unobservedSince = Date.now();

    if (retained()) {
      updateCollectionCandidate(store);
      scheduleSweep(store.graph.__runtime);
    }
  };
}

/**
 * Captures one completed positioned Store cut and its shared folds without pulling the source.
 * A capture taken during delivery has no eligible continuation.
 */
export function capturePositionedStore<Event, const Views extends readonly Projection<any>[]>(
  source: StreamStore<Event>,
  projections: Views,
): PositionedStoreCheckpoint<Event, PositionedStoreProjectionValues<Views>> {
  const store = streamViews.get(source);

  if (store === undefined) throw new TypeError("Expected an Aeolia StreamStore.");
  assertStoreOpen(store);
  const session = store.stream;
  const positioned = session?.positioned;

  if (
    session === undefined ||
    positioned === undefined ||
    !currentPositionedSession(store, session)
  )
    throw new TypeError("Expected a current positioned Store session.");

  if (!Array.isArray(projections)) throw new TypeError("Expected a projection tuple.");
  const folds = Array.from({ length: projections.length }, (_, index) => {
    const projection = projections[index];

    if (projection === undefined) throw new TypeError("Expected an Aeolia projection.");
    const fold = sharedProjections.get(projection);

    if (fold === undefined || fold.sharedSession !== session)
      throw new TypeError("Expected projections of the same positioned Store session.");

    return fold;
  });
  const frame = positioned.frame;
  const initial = frame === undefined ? positioned.initial : undefined;
  const generation = store.generation;
  const { consuming } = session;
  const { delivering, gap } = positioned;
  const foldFrames = folds.map((fold) => fold.positionedFrame);
  const current = (): boolean =>
    currentPositionedSession(store, session) &&
    session.consuming === consuming &&
    positioned.delivering === delivering &&
    positioned.gap === gap &&
    positioned.frame === frame &&
    (frame !== undefined || positioned.initial === initial) &&
    store.generation === generation &&
    folds.every(
      (fold, index) =>
        !fold.closed &&
        fold.sharedSession === session &&
        fold.positionedFrame === foldFrames[index],
    );
  const resumable =
    consuming &&
    !delivering &&
    !gap &&
    (frame?.generation ?? initial?.generation) === generation &&
    foldFrames.every((foldFrame) => foldFrame === frame) &&
    current();
  const present = resumable && store.hasCommitted;
  const capture = Object.freeze({
    sourceIdentity: store.store,
    sessionIdentity: session.token,
    position: resumable ? (frame === undefined ? initial?.after : frame.position) : undefined,
    hasPosition: resumable,
    ...(resumable ? { boundary: frame === undefined ? "initial" : "event" } : {}),
    values: Object.freeze(folds.map((fold) => reactiveInternal.signalValue(fold.valueCell))),
    resumable,
    ...(present
      ? { present: true, latest: reactiveInternal.signalValue(store.committed) }
      : { present: false }),
  });

  positionedCaptures.set(capture, {
    current,
    source: source as StreamStore<unknown>,
    projections: Object.freeze([...projections]),
    store,
    session,
    folds,
  });
  return capture as unknown as PositionedStoreCheckpoint<
    Event,
    PositionedStoreProjectionValues<Views>
  >;
}

/** Checks the original native cut. A current cut can still be non-resumable. */
export function isPositionedStoreCheckpointCurrent(
  checkpoint: PositionedStoreCheckpoint<unknown, readonly unknown[]>,
): boolean {
  return positionedCaptureRecord(checkpoint)?.current() ?? false;
}

/** A notice asks the consumer to recapture. Terminal notices preserve the original cause. */
export type PositionedStoreCaptureNotice =
  | { readonly kind: "changed"; readonly revision: object }
  | PositionedCaptureTerminal;

/** Observes the exact native session and folds without opening or retaining a source. */
export function observePositionedStoreCaptureState<Event, Values extends readonly unknown[]>(
  checkpoint: PositionedStoreCheckpoint<Event, Values>,
): Readable<PositionedStoreCaptureNotice> {
  const record = positionedCaptureRecord(checkpoint);

  if (record === undefined)
    throw new TypeError("Expected an authentic positioned Store checkpoint.");

  return createPositionedCaptureReadable(
    new WeakRef(record.store),
    new WeakRef(record.session),
    record.folds.map((fold) => new WeakRef(fold)),
  );
}

function createPositionedCaptureReadable(
  storeRef: WeakRef<StoreRuntime<unknown>>,
  sessionRef: WeakRef<StreamSession<unknown>>,
  foldRefs: readonly WeakRef<ProjectionRuntime<unknown, unknown>>[],
): Readable<PositionedStoreCaptureNotice> {
  let terminal: PositionedCaptureTerminal | undefined;
  let active = false;
  let queued = false;
  let enrollment = 0;
  const detach = (): void => {
    const positioned = sessionRef.deref()?.positioned;

    positioned?.captureListeners?.delete(schedule);

    if (positioned?.captureListeners?.size === 0) positioned.captureListeners = undefined;
  };
  const readTerminal = (): PositionedCaptureTerminal | undefined => {
    const store = storeRef.deref();
    const session = sessionRef.deref();
    let first = session?.positioned?.captureTerminal;
    let invalidated = false;

    if (session === undefined) return { kind: "invalidated" };

    for (const ref of foldRefs) {
      const fold = ref.deref();
      const end = fold === undefined ? undefined : positionedFoldEnds.get(fold)?.get(session);

      if (end !== undefined && (first === undefined || end.order < first.order)) first = end;
      if (fold === undefined || fold.closed || fold.sharedSession !== session) invalidated = true;
    }

    if (first !== undefined) return first.notice;

    if (invalidated || store === undefined || !currentPositionedSession(store, session))
      return { kind: "invalidated" };

    return undefined;
  };
  const deliver = (): void => {
    terminal ??= readTerminal();

    if (terminal !== undefined) {
      Object.freeze(terminal);
      detach();
    }

    cell.set(terminal ?? { kind: "changed", revision: {} });
  };
  const schedule = (): void => {
    if (!active || terminal !== undefined) return;

    // A fold can fail before the owning Stream closes in the same turn.
    terminal = readTerminal();
    if (queued) return;

    queued = true;
    const scheduledEnrollment = enrollment;

    // Stream and fold publication must finish before a subscriber can capture again.
    queueMicrotask(() => {
      if (!active || enrollment !== scheduledEnrollment) return;
      queued = false;

      try {
        deliver();
      } catch (cause) {
        const graph = storeRef.deref()?.graph;

        if (graph !== undefined) reportGraphContinuationError(graph, cause);
      }
    });
  };
  const cell = signal<PositionedStoreCaptureNotice>(
    { kind: "changed", revision: {} },
    {
      [Signal.subtle.watched]() {
        active = true;
        const positioned = sessionRef.deref()?.positioned;

        if (
          positioned !== undefined &&
          terminal === undefined &&
          positioned.captureTerminal === undefined
        )
          (positioned.captureListeners ??= new Set()).add(schedule);

        deliver();
      },
      [Signal.subtle.unwatched]() {
        active = false;
        queued = false;
        enrollment += 1;
        detach();
      },
    },
  );

  return cell;
}

/** @internal Validates a full target tuple before a provider reservation is admitted. */
export function capturePositionedPolicies<T>(
  policies: readonly ProjectionPolicy<T, any>[],
  values: readonly unknown[],
): readonly ProjectionPolicy<T, unknown>[] {
  return Array.from(policies, (policy, index): ProjectionPolicy<T, unknown> => {
    if (!isProjectionPolicy(policy)) throw new TypeError("Invalid projection policy.");
    const captured = Object.freeze({ ...policy });

    if (!isProjectionPolicy(captured)) throw new TypeError("Invalid projection policy.");

    if (captured.kind === "accumulate") {
      validateMax(captured.max);
      const value = values[index];

      if (!Array.isArray(value) || value.length > captured.max)
        throw new TypeError("Invalid positioned accumulation seed.");
    }

    return captured;
  });
}

/** @internal Uses the actual shared projection owner without replaying the checkpoint event. */
export function seedPositionedProjections<T>(
  source: StreamStore<T>,
  session: StreamSession<T>,
  frame: PositionedFrame<T> | undefined,
  policies: readonly ProjectionPolicy<T, unknown>[],
  values: readonly unknown[],
  staged?: StagedProjections,
): readonly Projection<unknown>[] {
  const projections = policies.map((policy, index) =>
    makeSharedProjection(source, policy, { value: values[index], frame }, staged),
  );
  const owners = projections.map((projection) => sharedProjections.get(projection)!);

  session.positioned!.foldsCurrent = (event) =>
    owners.every(
      (fold) => !fold.closed && fold.sharedSession === session && fold.positionedFrame === event,
    );
  return Object.freeze(projections);
}

/** Returns the native receipt for the latest completed event of a restored projection. */
export function positionedFoldReceipt(
  projection: Projection<unknown>,
): PositionedFoldReceipt<unknown> | undefined {
  const fold = sharedProjections.get(projection);
  const session = fold?.sharedSession;
  const frame = fold?.positionedFrame;

  if (
    fold === undefined ||
    session === undefined ||
    frame === undefined ||
    frame.restoredSeed === true ||
    session.positioned?.reader === undefined ||
    session.positioned.delivering ||
    session.positioned.gap ||
    session.positioned.frame !== frame ||
    fold.sharedStore?.generation !== frame.generation ||
    session.positioned.foldsCurrent?.(frame) !== true
  )
    return undefined;

  const receipt = Object.freeze({ position: frame.position });

  foldReceipts.set(receipt, { fold, session, frame });
  return receipt as PositionedFoldReceipt<unknown>;
}

/** Acknowledges a completed native fold through the provider that owns its reader. */
export function acknowledgePositionedFold(
  projection: Projection<unknown>,
  receipt: PositionedFoldReceipt<unknown>,
): void {
  const record = foldReceipts.get(receipt);
  const positioned = record?.session.positioned;
  const reader = positioned?.reader;

  if (
    record === undefined ||
    positioned === undefined ||
    reader === undefined ||
    record.fold !== sharedProjections.get(projection)
  )
    throw new TypeError("Expected the native receipt for this positioned projection.");

  const assertCurrent = (): void => {
    const { fold, session, frame } = record;
    const store = fold.sharedStore;

    if (
      store === undefined ||
      !currentPositionedSession(store, session) ||
      fold.closed ||
      positioned.delivering ||
      positioned.gap ||
      fold.sharedSession !== session ||
      positioned.frame !== frame ||
      fold.positionedFrame !== frame ||
      store.generation !== frame.generation ||
      acknowledgedFrames.has(frame) ||
      positioned.foldsCurrent?.(frame) !== true
    )
      throw new TypeError("The positioned fold receipt is no longer current.");
  };

  assertCurrent();
  reader.assertCurrent();
  assertCurrent();
  acknowledgedFrames.add(record.frame);
  reader.acknowledge(receipt);
}

/**
 * Opens an independent stream source and projects its emissions.
 *
 * Accumulation starts with an empty array and reduction starts with the
 * policy's `initial` value. Every source gap is terminal for the projection.
 * A normal iterator completion closes it; iterator failures, source gaps,
 * reducer failures, and fatal accumulation overflow set `error` and move the
 * status to `"failed"`. The value remains at its last successful state when a
 * projection fails.
 *
 * `project` does not reuse or write the keyed stream store. Its source is
 * opened separately and its abort signal belongs to this projection alone.
 * The graph closes registered projections during graph disposal.
 *
 * @param graph - The open graph that owns the projection lifecycle.
 * @param stream - The stream definition whose source is opened independently.
 * @param input - Input passed to the stream key and open callbacks.
 * @param policy - Bounded accumulation or reducer policy.
 * @returns A projection whose reactive value and lifecycle readables are
 * updated as source items arrive.
 * @throws {@link Fault} With kind `contract` when an accumulation maximum is
 * not a finite positive integer, or kind `disposed` when the graph is closed.
 * The stream key's synchronous error is rethrown. Errors from opening or
 * consuming the source are represented by a failed projection instead.
 * @throws TypeError if the policy fields or reducer type are malformed.
 *
 * @example
 * ```ts
 * import { project, subscribe, type Graph, type StreamDefinition } from "aeolia";
 *
 * declare const graph: Graph;
 * declare const events: StreamDefinition<void, number>;
 *
 * const projection = project(graph, events, undefined, {
 *   kind: "accumulate",
 *   max: 50,
 *   onOverflow: "drop-oldest",
 * });
 * const stop = subscribe(projection.value, (value) => console.log(value));
 * // Later:
 * stop();
 * projection.close();
 *
 * const total = project(graph, events, undefined, {
 *   kind: "reduce",
 *   initial: 0,
 *   step: (sum, item) => sum + item,
 * });
 * ```
 */
export function project<I, T, V, K extends "reduce" | "accumulate">(
  graph: Graph,
  stream: StreamDefinition<I, T>,
  input: I,
  policy: ProjectionPolicy<T, V> & { readonly kind: K },
): Projection<K extends "accumulate" ? readonly T[] : V>;
/**
 * Projects future emissions from an existing keyed stream session.
 *
 * Does not open a source or replay the store's retained value. Every subsequent
 * source emission is consumed, including equal values suppressed by the store's
 * equality rule. Direct store writes are not source emissions. Each projection
 * has separate accumulation/reduction state and counts as a source listener until
 * it closes or fails. Source gaps fail this projection without closing the shared
 * source. Normal source completion closes it; source failure preserves the reason.
 * A later source reopen does not reopen an already-terminal projection.
 *
 * @param source - StreamStore whose current session supplies emissions.
 * @param policy - Bounded accumulation or reduction, with the same rules as the
 * independent overload.
 * @returns An eager projection with its own value and lifecycle readables.
 * @throws TypeError if source is not an Aeolia StreamStore or the policy is malformed.
 * @throws Fault if its graph is disposed or the accumulation maximum is invalid.
 */
export function project<T, V, K extends "reduce" | "accumulate">(
  source: StreamStore<T>,
  policy: ProjectionPolicy<T, V> & { readonly kind: K },
): Projection<K extends "accumulate" ? readonly T[] : V>;
export function project<I, T, V>(
  graphOrSource: Graph | StreamStore<T>,
  streamOrPolicy: StreamDefinition<I, T> | ProjectionPolicy<T, V>,
  input?: I,
  suppliedPolicy?: ProjectionPolicy<T, V>,
): Projection<V> {
  const policy = suppliedPolicy ?? (streamOrPolicy as ProjectionPolicy<T, V>);

  if (!isProjectionPolicy(policy)) throw new TypeError("Invalid projection policy.");
  if (policy.kind === "accumulate") validateMax(policy.max);

  if (suppliedPolicy === undefined)
    return makeSharedProjection(graphOrSource as StreamStore<T>, policy);

  return makeProjection(
    graphOrSource as Graph,
    streamOrPolicy as StreamDefinition<I, T>,
    input,
    policy,
  );
}
