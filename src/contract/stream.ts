import type { OpenOptions, StreamStore, ValueOptions } from "./types.ts";
import type { NativeStreamDefinition, PositionedStreamEvent } from "./positioned-types.ts";
import { isValueOptions } from "./types.ts";
import { __internal as reactiveInternal, computed } from "../reactive.ts";
import { addSignalAbort } from "../utils.ts";
import type {
  GraphRuntimeState,
  OrdinaryStreamDetachment,
  OrdinaryStreamTerminal,
  StoreRuntime,
  StreamSession,
  StreamSource,
} from "./runtime.ts";
import { nativeTransferReadables } from "./registry.ts";
import { storeSubscribe } from "../subscribe.ts";
import { assertGraphOpen, graphFault, reportContinuationError } from "./faults.ts";
import { storeKey } from "./identity.ts";
import {
  configureKeyedValue,
  finishCommittedPublication,
  issue,
  nextGeneration,
  recordLanding,
} from "./store-state.ts";
import { getOrCreateStore, observeStoreReadable, subscribeStore } from "./store.ts";
import { endStream, setStreamStatus, touch } from "./collection.ts";
import { writeAllStatuses } from "./status.ts";
import { publishStreamEvent } from "./stream-events.ts";
import {
  notePositionedCaptureChange,
  streamViews,
  unpackInitialBoundary,
  unpackPositionedEvent,
} from "./positioned-stream.ts";
import type { PositionedReader } from "./positioned-stream.ts";
import {
  beginPhysicalWork,
  createPhysicalCompletion,
  finishPhysicalWork,
  observePhysicalWork,
  physicalCleanup,
  prepareResourceRetirement,
  recordCleanupFailure,
  returnPhysicalIterator,
} from "./retirement.ts";
import type { RetirementOwner } from "./retirement.ts";

export interface OrdinaryStreamOpening {
  readonly identity: object;
  readonly admission: "opened" | "joined";
  readonly abortSignal: AbortSignal;
  readonly detached: Promise<OrdinaryStreamDetachment>;
  readonly retired: Promise<void>;
  readonly readTerminal?: () => OrdinaryStreamTerminal | undefined;
  readonly readDetachment?: () => OrdinaryStreamDetachment | undefined;
  isCurrent(): boolean;
}

const ordinaryOpenings = new WeakMap<object, OrdinaryStreamOpening>();
const selectedProjectionSessions = new WeakMap<object, StreamSession<unknown>>();

/** Internal identity of an explicitly selected ordinary opening. */
export function selectedProjectionSession<T>(store: StreamStore<T>): StreamSession<T> | undefined {
  return selectedProjectionSessions.get(store) as StreamSession<T> | undefined;
}

/** Internal readback for the opening selected by the original registered member call. */
export function readOrdinaryStreamOpening(store: object): OrdinaryStreamOpening | undefined {
  return ordinaryOpenings.get(store);
}

function sameSessionEpoch<T>(runtime: StoreRuntime<T>, session: StreamSession<T>): boolean {
  return (
    session.resetEpoch === runtime.graph.__runtime.resetEpoch &&
    runtime.streamToken === session.token
  );
}

function isCurrentSession<T>(runtime: StoreRuntime<T>, session: StreamSession<T>): boolean {
  return (
    !session.ended &&
    runtime.stream === session &&
    sameSessionEpoch(runtime, session) &&
    (session.onDetached === undefined || (!runtime.disposed && !runtime.graph.__runtime.disposed))
  );
}

export function failStream<T>(
  runtime: StoreRuntime<T>,
  session: StreamSession<T>,
  reason: unknown,
): void {
  try {
    endStream(runtime, session, "failed", reason);
  } catch (error) {
    if (sameSessionEpoch(runtime, session)) reportContinuationError(runtime.graph.__runtime, error);
  }
}

export async function consumeStream<T>(
  runtime: StoreRuntime<T>,
  session: StreamSession<T>,
): Promise<void> {
  const iterator = session.iterator;

  if (iterator === undefined) return;

  try {
    while (!session.ended) {
      const next = iterator.next;

      if (!isCurrentSession(runtime, session)) return;
      const result = await Reflect.apply(next, iterator, []);

      if (!isCurrentSession(runtime, session)) return;

      const done = result.done;

      if (session.onDetached !== undefined && !isCurrentSession(runtime, session)) return;

      if (done) {
        endStream(runtime, session, "closed");
        return;
      }

      const positioned = session.positioned;

      positioned?.reader?.assertCurrent();
      const event = positioned === undefined ? undefined : unpackPositionedEvent<T>(result.value);

      if (!isCurrentSession(runtime, session)) return;
      const value = event === undefined ? (result.value as T) : event.value;

      if (session.onDetached !== undefined && !isCurrentSession(runtime, session)) return;
      const generation = issue(runtime);
      const frame = event === undefined ? undefined : Object.freeze({ ...event, generation });

      if (session.onDetached === undefined) session.emitted = true;
      if (positioned !== undefined) positioned.delivering = true;

      try {
        if (session.onDetached === undefined) landStreamValue(runtime, session, value);
        else if (
          !publishScopedStreamValue(
            runtime,
            () => isCurrentSession(runtime, session),
            value,
            generation,
            "source",
          )
        ) {
          if (!isCurrentSession(runtime, session)) return;
          continue;
        } else session.emitted = true;

        if (!isCurrentSession(runtime, session)) return;
        publishStreamEvent(runtime, session, {
          kind: "value",
          value,
          ...(frame === undefined ? {} : { positioned: frame }),
        });
        if (!isCurrentSession(runtime, session)) return;
        setLiveStatus(runtime, session);

        if (positioned !== undefined && frame !== undefined && runtime.generation === generation)
          positioned.frame = frame;
      } finally {
        if (positioned !== undefined) {
          positioned.delivering = false;
          notePositionedCaptureChange(positioned);
        }
      }
    }
  } catch (error) {
    if (isCurrentSession(runtime, session)) failStream(runtime, session, error);
  }
}

/** Publish only after equality has returned under the original scoped session. */
export function publishScopedStreamValue<T>(
  runtime: StoreRuntime<T>,
  current: () => boolean,
  value: T,
  generation: number,
  origin: "store" | "source",
): boolean {
  const revision = nextGeneration(runtime.scopedValueRevision ?? 0);
  const write = reactiveInternal.prepareStateWrite(runtime.committed, value);

  if (!current() || runtime.generation !== generation || !write.current()) return false;

  let committed = false;

  try {
    reactiveInternal.batch(() => {
      runtime.lastLandingAt = Date.now();
      runtime.failing = false;
      runtime.invalidated = false;
      runtime.refreshOnActivation = false;
      runtime.dropped = false;
      runtime.errorCell.set(undefined);
      write.publish();
      runtime.scopedValueRevision = revision;
      finishCommittedPublication(runtime);
      committed = true;
    });
  } catch (error) {
    // Subscriber delivery runs as the outer batch drains, after the Store has committed.
    if (!committed || origin === "store") throw error;
    reportContinuationError(runtime.graph.__runtime, error);
  }

  return true;
}

function landStreamValue<T>(runtime: StoreRuntime<T>, session: StreamSession<T>, value: T): void {
  try {
    reactiveInternal.batch(() => recordLanding(runtime, value));
  } catch (error) {
    if (isCurrentSession(runtime, session)) reportContinuationError(runtime.graph.__runtime, error);
  }
}

function setLiveStatus<T>(runtime: StoreRuntime<T>, session: StreamSession<T>): void {
  try {
    setStreamStatus(runtime, "live");
  } catch (error) {
    if (session.onDetached !== undefined || isCurrentSession(runtime, session))
      reportContinuationError(runtime.graph.__runtime, error);
  }
}

export function prepareStreamSession<T>(
  runtime: StoreRuntime<T>,
  stream: NativeStreamDefinition<any, T, any>,
  abortSignal: AbortSignal | undefined,
  reader?: PositionedReader,
  assertUnclaimed?: () => void,
  deferIndex = false,
  retainTerminal = false,
  scoped?: {
    readonly owner: RetirementOwner;
    readonly onDetached: () => void;
    readonly onDetachmentSettled: () => void;
  },
): StreamSession<T> | undefined {
  const state = runtime.graph.__runtime;
  const source = runtime.streamSource;
  const registeredMember = source?.stream === stream ? source.member : undefined;
  const ordinaryRetirement =
    stream.kind === "stream"
      ? prepareResourceRetirement(scoped?.owner ?? state.retirement)
      : undefined;
  const retirement = reader?.retirement ?? ordinaryRetirement?.owner ?? state.retirement;
  const physical = beginPhysicalWork(retirement, "stream");
  let admitted = false;

  try {
    const resetEpoch = state.resetEpoch;
    const previous = runtime.stream;
    const controller = new AbortController();
    let callerAbortReason: unknown;
    const removeSignalAbort = addSignalAbort(
      abortSignal,
      controller,
      (remove) => physicalCleanup(retirement, remove),
      () => !state.disposed && state.resetEpoch === resetEpoch,
      (signal) => {
        try {
          callerAbortReason = signal.reason;

          return callerAbortReason;
        } catch (cause) {
          reportContinuationError(state, cause);

          return undefined;
        }
      },
    );
    let callerAttached = true;
    const removeAbort = (): void => {
      if (!callerAttached) return;
      callerAttached = false;
      physicalCleanup(retirement, removeSignalAbort);
    };

    if (state.disposed || state.resetEpoch !== resetEpoch || runtime.stream !== previous) {
      removeAbort();
      return;
    }

    try {
      assertUnclaimed?.();
    } catch (error) {
      removeAbort();
      throw error;
    }

    const session: StreamSession<T> = {
      physical,
      ...(ordinaryRetirement === undefined ? {} : { retirement: ordinaryRetirement }),
      ...(ordinaryRetirement !== undefined && registeredMember !== undefined
        ? {
            detachment: {
              ...createPhysicalCompletion<OrdinaryStreamDetachment>(scoped?.onDetachmentSettled),
              readCallerAbortReason: () => callerAbortReason,
            },
          }
        : {}),
      ...(registeredMember === undefined ? {} : { registeredMember }),
      ...(retainTerminal ? { terminal: {} } : {}),
      ...(scoped === undefined ? {} : { onDetached: scoped.onDetached }),
      controller,
      token: {},
      resetEpoch: state.resetEpoch,
      listeners: new Set(),
      ended: false,
      emitted: false,
      consuming: false,
      ...(stream.kind === "positioned-stream"
        ? {
            positioned: {
              delivering: false,
              gap: false,
              ...(reader === undefined ? {} : { reader }),
            },
          }
        : {}),
      removeCallerAbort: removeAbort,
      unobservedSince: runtime.liveReadableCount === 0 ? Date.now() : undefined,
    };

    if (!deferIndex) {
      runtime.stream = session;
      runtime.streamToken = session.token;
    }

    state.activeControllers.add(controller);

    admitted = true;
    return session;
  } finally {
    if (!admitted) {
      finishPhysicalWork(physical);
      ordinaryRetirement?.close();
    }
  }
}

export function watchStreamAbort<T>(runtime: StoreRuntime<T>, session: StreamSession<T>): void {
  if (session.removeControllerAbort !== undefined) return;
  const state = runtime.graph.__runtime;
  const signal = session.controller.signal;
  const close = (): void => {
    if (session.ended) return;

    try {
      endStream(runtime, session, "closed");
    } catch (error) {
      if (sameSessionEpoch(runtime, session)) reportContinuationError(state, error);
    }
  };

  if (signal.aborted) {
    close();
    return;
  }

  signal.addEventListener("abort", close, { once: true });
  let attached = true;

  session.removeControllerAbort = (): void => {
    if (!attached) return;
    attached = false;
    physicalCleanup(session.physical.owner, () => signal.removeEventListener("abort", close));
  };
}

export function activateStreamSession<T>(
  runtime: StoreRuntime<T>,
  stream: NativeStreamDefinition<any, T, any>,
  input: unknown,
  key: ReturnType<typeof storeKey>,
  session: StreamSession<T>,
): void {
  const state = runtime.graph.__runtime;
  const controller = session.controller;
  const removeAbort = session.removeCallerAbort ?? (() => undefined);

  if (!isCurrentSession(runtime, session) || session.consuming) return;
  const hasPositionedReader = session.positioned?.reader !== undefined;
  // Opening can end the session before the iterator and its return work are known.
  const opening =
    hasPositionedReader || session.retirement !== undefined
      ? beginPhysicalWork(session.physical.owner, "acquisition")
      : undefined;

  try {
    try {
      reactiveInternal.batch(() => {
        runtime.failing = false;
        runtime.invalidated = false;
        runtime.errorCell.set(undefined);
        if (isCurrentSession(runtime, session)) setStreamStatus(runtime, "opening");
      });
    } catch (error) {
      if (sameSessionEpoch(runtime, session)) reportContinuationError(state, error);
    }

    if (!isCurrentSession(runtime, session)) {
      removeAbort();
      return;
    }

    if (controller.signal.aborted) {
      endStream(runtime, session, "closed");
      removeAbort();
      return;
    }

    let iterable: AsyncIterable<T | PositionedStreamEvent<unknown, T>>;
    let captureInitialBoundary: (() => void) | undefined;

    try {
      const source = stream.kind === "positioned-stream" ? stream.source : stream;
      const open = source.open;

      if (!isCurrentSession(runtime, session)) {
        removeAbort();
        return;
      }

      const options: OpenOptions = {
        abortSignal: controller.signal,
        graph: state.graph.id,
        key,
        reportGap: () => {
          if (!isCurrentSession(runtime, session)) return;

          if (session.positioned !== undefined) {
            session.positioned.gap = true;
            notePositionedCaptureChange(session.positioned);
          }

          publishStreamEvent(runtime, session, { kind: "gap" });
          if (!isCurrentSession(runtime, session)) return;
          if (!session.emitted) return;
          runtime.invalidated = true;

          try {
            reactiveInternal.batch(() => {
              writeAllStatuses(runtime);
              if (isCurrentSession(runtime, session)) setStreamStatus(runtime, "stale");
            });
          } catch (error) {
            if (sameSessionEpoch(runtime, session)) reportContinuationError(state, error);
          }
        },
      };

      const reader = session.positioned?.reader;

      reader?.assertCurrent();
      if (!isCurrentSession(runtime, session)) return;
      const sourceOptions =
        reader === undefined ? options : { ...options, after: reader.after, reader: reader.reader };
      const positioned = session.positioned;
      const initialBoundary =
        stream.kind === "positioned-stream" ? stream.source.initialBoundary : undefined;

      if (
        positioned !== undefined &&
        initialBoundary !== undefined &&
        positioned.frame === undefined
      ) {
        Object.freeze(sourceOptions);
        captureInitialBoundary = () => {
          const generation = runtime.generation;
          const boundary = unpackInitialBoundary(initialBoundary(input, sourceOptions));

          if (!isCurrentSession(runtime, session)) return;

          if (
            reader?.initial &&
            (boundary === undefined || !Object.is(boundary.after, reader.after))
          )
            throw new TypeError("The provider opened a different positioned initial boundary.");

          if (boundary !== undefined && runtime.generation === generation && !positioned.gap)
            positioned.initial = Object.freeze({ after: boundary.after, generation });
        };
      }

      iterable = Reflect.apply(open, source, [input, sourceOptions]);
    } catch (error) {
      removeAbort();

      if (session.onDetached !== undefined && !isCurrentSession(runtime, session)) {
        if (opening !== undefined) recordCleanupFailure(opening, error);
        reportContinuationError(state, error);
        return;
      }

      failStream(runtime, session, error);
      return;
    }

    if (
      !isCurrentSession(runtime, session) &&
      !hasPositionedReader &&
      session.onDetached === undefined
    ) {
      removeAbort();
      return;
    }

    let iterator: AsyncIterator<T | PositionedStreamEvent<unknown, T>>;

    try {
      iterator = iterable[Symbol.asyncIterator]();
    } catch (error) {
      removeAbort();

      if (session.onDetached !== undefined && !isCurrentSession(runtime, session)) {
        if (opening !== undefined) recordCleanupFailure(opening, error);
        reportContinuationError(state, error);
        return;
      }

      failStream(runtime, session, error);
      return;
    }

    if (!isCurrentSession(runtime, session)) {
      try {
        returnPhysicalIterator(session.physical.owner, iterator, "stream-return");
      } catch {
        /* A reset owns the current session now. */
      }

      removeAbort();
      return;
    }

    session.iterator = iterator;
    watchStreamAbort(runtime, session);
    if (!isCurrentSession(runtime, session)) return;

    try {
      captureInitialBoundary?.();
    } catch (error) {
      failStream(runtime, session, error);
      return;
    }

    if (!isCurrentSession(runtime, session)) return;
    session.consuming = true;
    notePositionedCaptureChange(session.positioned);
    const consuming = consumeStream(runtime, session);

    void consuming
      .finally(() => {
        session.removeControllerAbort?.();
        removeAbort();
        state.activeControllers.delete(controller);
      })
      .catch((error) => {
        if (sameSessionEpoch(runtime, session)) reportContinuationError(state, error);
      });
    observePhysicalWork(session.physical, consuming);
  } finally {
    if (!session.consuming) finishPhysicalWork(session.physical);
    if (opening !== undefined) finishPhysicalWork(opening);
  }
}

function describeOrdinaryOpening<T>(
  runtime: StoreRuntime<T>,
  member: object | undefined,
  opening: StreamSession<T> | undefined,
  admission: OrdinaryStreamOpening["admission"],
  retainTerminal: boolean,
): OrdinaryStreamOpening | undefined {
  const retirement = opening?.retirement;
  const detachment = opening?.detachment;
  const terminal = opening?.terminal;

  if (
    opening === undefined ||
    retirement === undefined ||
    detachment === undefined ||
    member === undefined ||
    opening.registeredMember !== member
  )
    return;

  return Object.freeze({
    identity: opening.token,
    admission,
    abortSignal: opening.controller.signal,
    detached: detachment.promise,
    retired: retirement.retired,
    ...(retainTerminal && terminal !== undefined
      ? {
          readDetachment: () => terminal.detachment,
          readTerminal: (): OrdinaryStreamTerminal | undefined =>
            opening.ended ? (terminal.sample ?? Object.freeze({ kind: "changed" })) : undefined,
        }
      : {}),
    isCurrent: () => !runtime.graph.__runtime.disposed && isCurrentSession(runtime, opening),
  });
}

/** Enroll the fixed projection target and private native facets of an issued scoped view. */
export function registerScopedStreamView<T>(
  store: StreamStore<T>,
  runtime: StoreRuntime<T>,
  session: StreamSession<T>,
): void {
  const opening = describeOrdinaryOpening(
    runtime,
    session.registeredMember,
    session,
    "opened",
    true,
  );

  if (opening === undefined) throw new TypeError("The scoped Stream has no original opening");

  registerNativeStreamView(store, runtime);
  selectedProjectionSessions.set(store, session as StreamSession<unknown>);
  ordinaryOpenings.set(store, opening);
}

export function openStream<T>(
  runtime: StoreRuntime<T>,
  stream: NativeStreamDefinition<any, T, any>,
  input: unknown,
  key: ReturnType<typeof storeKey>,
  abortSignal: AbortSignal | undefined,
  retainTerminal = false,
  observeSession?: (session: StreamSession<T>) => void,
): StreamSession<T> | undefined {
  const session = prepareStreamSession(
    runtime,
    stream,
    abortSignal,
    undefined,
    undefined,
    false,
    retainTerminal,
  );

  if (session !== undefined) {
    try {
      observeSession?.(session);
    } catch (cause) {
      failStream(runtime, session, cause);
      throw cause;
    }

    activateStreamSession(runtime, stream, input, key, session);
  }

  return session;
}

export function streamMember<T>(
  state: GraphRuntimeState<any>,
  stream: NativeStreamDefinition<any, T, any>,
  input: unknown,
  options: ValueOptions<T> | undefined,
  member?: object,
  retainTerminal = false,
  observeOpening?: (opening: OrdinaryStreamOpening) => void,
): StreamStore<T> {
  assertGraphOpen(state);

  if (options !== undefined && !isValueOptions(options, () => assertGraphOpen(state)))
    throw new TypeError("Invalid stream options.");

  assertGraphOpen(state);
  const keyForInput = stream.key;

  assertGraphOpen(state);
  const keyValue = Reflect.apply(keyForInput, stream, [input]);

  assertGraphOpen(state);
  const key = storeKey(keyValue);
  const runtime = getOrCreateStore(state, key) as StoreRuntime<T>;
  const checkTerminalOpening = (): void => {
    const active = runtime.stream;

    if (
      retainTerminal &&
      (member === undefined ||
        stream.kind !== "stream" ||
        runtime.restoredReaderStore === true ||
        (active !== undefined &&
          (active.ended || active.registeredMember !== member || active.terminal === undefined)))
    )
      throw new TypeError("Terminal capture needs a matching ordinary stream opening");
  };

  checkTerminalOpening();
  configureKeyedValue(runtime, stream, options, runtime.restoredReaderStore !== true);
  assertGraphOpen(state);
  checkTerminalOpening();
  runtime.keyedKind = "stream";

  const active = runtime.stream;
  let selected = active;
  let observation: OrdinaryStreamOpening | undefined;
  const observeSelected = (
    session: StreamSession<T>,
    admission: OrdinaryStreamOpening["admission"],
  ): void => {
    const opening = describeOrdinaryOpening(runtime, member, session, admission, retainTerminal);

    if (opening === undefined)
      throw new TypeError("The registered stream did not issue an opening");

    observation = opening;
    observeOpening?.(opening);
  };

  if (active === undefined && runtime.restoredReaderStore !== true) {
    const abortSignal = options?.abortSignal;

    assertGraphOpen(state);
    runtime.streamSource = {
      stream,
      input,
      ...(member === undefined ? {} : { member }),
      ...(abortSignal === undefined ? {} : { abortSignal }),
    };
    selected = openStream(
      runtime,
      stream,
      input,
      key,
      abortSignal,
      retainTerminal,
      observeOpening === undefined ? undefined : (session) => observeSelected(session, "opened"),
    );
    assertGraphOpen(state);
  } else if (active !== undefined && observeOpening !== undefined) {
    observeSelected(active, "joined");
    assertGraphOpen(state);
  }

  if (retainTerminal && selected?.terminal === undefined)
    throw new TypeError("The registered ordinary stream did not admit a terminal capture");

  const store = streamView(runtime, stream.name);

  if (retainTerminal && selected !== undefined)
    selectedProjectionSessions.set(store, selected as StreamSession<unknown>);

  const opening =
    observation ??
    describeOrdinaryOpening(
      runtime,
      member,
      selected,
      selected === active ? "joined" : "opened",
      retainTerminal,
    );

  if (opening !== undefined) ordinaryOpenings.set(store, opening);

  return store;
}

export function streamView<T>(
  runtime: StoreRuntime<T>,
  name: string,
  assertPublished?: () => void,
  borrowPublishedStore = false,
): StreamStore<T> {
  const state = runtime.graph.__runtime;
  const status = borrowPublishedStore
    ? computed(() => runtime.streamStatus.get())
    : runtime.streamStatus;
  const error = borrowPublishedStore ? computed(() => runtime.error.get()) : runtime.error;
  const pending = computed(() => status.get() === "opening", {
    label: `stream:${name}:${String(runtime.key)}:pending`,
  });
  const streamStore = Object.create(runtime.store) as StreamStore<T>;

  Object.assign(streamStore, { pending, error, status });

  if (assertPublished !== undefined) {
    Object.assign(streamStore, {
      set(value: T) {
        assertPublished();
        runtime.store.set(value);
      },
      update(next: (current: T | undefined) => T) {
        assertPublished();
        runtime.store.update(next);
      },
    });
    Object.defineProperty(streamStore, storeSubscribe, {
      value(observer: (value: T) => void) {
        assertPublished();
        return subscribeStore(runtime, observer);
      },
    });

    const privateReadables = borrowPublishedStore
      ? [pending, error, status]
      : [streamStore.value, streamStore.available, pending, error, status];

    for (const readable of privateReadables)
      reactiveInternal.onActualRead(readable, assertPublished);
  }

  Object.freeze(streamStore);

  if (borrowPublishedStore) streamViews.set(streamStore, runtime as StoreRuntime<unknown>);
  else enrollStreamView(streamStore, runtime);

  reactiveInternal.bindReadable(pending, {
    graphId: state.graph.id,
    reportFault: (fault) => graphFault(state, fault),
  });

  if (borrowPublishedStore) {
    const binding = {
      graphId: state.graph.id,
      reportFault: (fault: Parameters<typeof graphFault>[1]) => graphFault(state, fault),
    };

    reactiveInternal.bindReadable(status, binding);
    reactiveInternal.bindReadable(error, binding);
  }

  if (assertPublished === undefined) touch(runtime);
  return streamStore;
}

/** Enrolls native metadata and liveness after the actual stream view is published. */
export function enrollStreamView<T>(store: StreamStore<T>, runtime: StoreRuntime<T>): void {
  registerNativeStreamView(store, runtime);
  observeStoreReadable(runtime, store.status);
  observeStoreReadable(runtime, store.pending);
}

export function registerNativeStreamView<T>(
  store: StreamStore<T>,
  runtime: StoreRuntime<T>,
  attachProjectionSource = true,
): void {
  const native = runtime as StoreRuntime<unknown>;
  const owner = { runtime: native, store: store as StoreRuntime<unknown>["store"] };

  if (attachProjectionSource) streamViews.set(store, native);
  nativeTransferReadables.set(store.value, { ...owner, facet: "value" });
  nativeTransferReadables.set(store.available, { ...owner, facet: "available" });
  nativeTransferReadables.set(store.error, { ...owner, facet: "error" });
  nativeTransferReadables.set(store.status, { ...owner, facet: "stream-status" });
  nativeTransferReadables.set(store.pending, { ...owner, facet: "stream-pending" });
}

/** Prepare the live-value activation belonging to an ordinary dormant stream. */
export function passiveStreamActivation<T>(
  runtime: StoreRuntime<T>,
  source: StreamSource<T>,
): () => void {
  const state = runtime.graph.__runtime;
  const epoch = state.resetEpoch;
  let opened = false;

  return () => {
    if (
      opened ||
      runtime.disposed ||
      state.disposed ||
      state.resetEpoch !== epoch ||
      runtime.stream !== undefined ||
      runtime.streamSource !== source
    )
      return;

    opened = true;

    try {
      openStream(runtime, source.stream, source.input, runtime.key, source.abortSignal);
    } catch (error) {
      reportContinuationError(state, error);
    }
  };
}
