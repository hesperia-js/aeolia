import type { OpenOptions, StreamStore, ValueOptions } from "./types.ts";
import type { NativeStreamDefinition, PositionedStreamEvent } from "./positioned-types.ts";
import { isValueOptions } from "./types.ts";
import { __internal as reactiveInternal, computed } from "../reactive.ts";
import { addSignalAbort } from "../utils.ts";
import type { StreamSession, StoreRuntime, GraphRuntimeState, StreamSource } from "./runtime.ts";
import { nativeTransferReadables } from "./registry.ts";
import { storeSubscribe } from "../subscribe.ts";
import { assertGraphOpen, graphFault, reportContinuationError } from "./faults.ts";
import { storeKey } from "./identity.ts";
import { configureKeyedValue, issue, recordLanding } from "./store-state.ts";
import { getOrCreateStore, observeStoreReadable, subscribeStore } from "./store.ts";
import { endStream, setStreamStatus, touch } from "./collection.ts";
import { writeAllStatuses } from "./status.ts";
import { publishStreamEvent } from "./stream-events.ts";
import { streamViews, unpackInitialBoundary, unpackPositionedEvent } from "./positioned-stream.ts";
import type { PositionedReader } from "./positioned-stream.ts";
import {
  beginPhysicalWork,
  finishPhysicalWork,
  observePhysicalWork,
  physicalCleanup,
  returnPhysicalIterator,
} from "./retirement.ts";

function sameSessionEpoch<T>(runtime: StoreRuntime<T>, session: StreamSession<T>): boolean {
  return (
    session.resetEpoch === runtime.graph.__runtime.resetEpoch &&
    runtime.streamToken === session.token
  );
}

function isCurrentSession<T>(runtime: StoreRuntime<T>, session: StreamSession<T>): boolean {
  return !session.ended && runtime.stream === session && sameSessionEpoch(runtime, session);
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

      if (result.done) {
        endStream(runtime, session, "closed");
        return;
      }

      const positioned = session.positioned;

      positioned?.reader?.assertCurrent();
      const event = positioned === undefined ? undefined : unpackPositionedEvent<T>(result.value);

      if (!isCurrentSession(runtime, session)) return;
      const value = event === undefined ? (result.value as T) : event.value;
      const generation = issue(runtime);
      const frame = event === undefined ? undefined : Object.freeze({ ...event, generation });

      session.emitted = true;
      if (positioned !== undefined) positioned.delivering = true;

      try {
        landStreamValue(runtime, session, value);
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
        if (positioned !== undefined) positioned.delivering = false;
      }
    }
  } catch (error) {
    if (isCurrentSession(runtime, session)) failStream(runtime, session, error);
  }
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
    if (isCurrentSession(runtime, session)) reportContinuationError(runtime.graph.__runtime, error);
  }
}

export function prepareStreamSession<T>(
  runtime: StoreRuntime<T>,
  stream: NativeStreamDefinition<any, T, any>,
  abortSignal: AbortSignal | undefined,
  reader?: PositionedReader,
  assertUnclaimed?: () => void,
  deferIndex = false,
): StreamSession<T> | undefined {
  const state = runtime.graph.__runtime;
  const retirement = reader?.retirement ?? state.retirement;
  const physical = beginPhysicalWork(retirement, "stream");
  let admitted = false;

  try {
    const resetEpoch = state.resetEpoch;
    const previous = runtime.stream;
    const controller = new AbortController();
    const removeSignalAbort = addSignalAbort(
      abortSignal,
      controller,
      (remove) => physicalCleanup(retirement, remove),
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
    if (!admitted) finishPhysicalWork(physical);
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
  const readerOpening =
    session.positioned?.reader === undefined
      ? undefined
      : beginPhysicalWork(session.physical.owner, "acquisition");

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
          if (session.positioned !== undefined) session.positioned.gap = true;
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
      failStream(runtime, session, error);
      return;
    }

    if (!isCurrentSession(runtime, session) && readerOpening === undefined) {
      removeAbort();
      return;
    }

    let iterator: AsyncIterator<T | PositionedStreamEvent<unknown, T>>;

    try {
      iterator = iterable[Symbol.asyncIterator]();
    } catch (error) {
      removeAbort();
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
    if (readerOpening !== undefined) finishPhysicalWork(readerOpening);
  }
}

export function openStream<T>(
  runtime: StoreRuntime<T>,
  stream: NativeStreamDefinition<any, T, any>,
  input: unknown,
  key: ReturnType<typeof storeKey>,
  abortSignal: AbortSignal | undefined,
): void {
  const session = prepareStreamSession(runtime, stream, abortSignal);

  if (session !== undefined) activateStreamSession(runtime, stream, input, key, session);
}

export function streamMember<T>(
  state: GraphRuntimeState<any>,
  stream: NativeStreamDefinition<any, T, any>,
  input: unknown,
  options: ValueOptions<T> | undefined,
  member?: object,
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

  configureKeyedValue(runtime, stream, options, runtime.restoredReaderStore !== true);
  assertGraphOpen(state);
  runtime.keyedKind = "stream";

  const active = runtime.stream;

  if (active === undefined && runtime.restoredReaderStore !== true) {
    const abortSignal = options?.abortSignal;

    assertGraphOpen(state);
    runtime.streamSource = {
      stream,
      input,
      ...(member === undefined ? {} : { member }),
      ...(abortSignal === undefined ? {} : { abortSignal }),
    };
    openStream(runtime, stream, input, key, abortSignal);
    assertGraphOpen(state);
  }

  return streamView(runtime, stream.name);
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

export function registerNativeStreamView<T>(store: StreamStore<T>, runtime: StoreRuntime<T>): void {
  const native = runtime as StoreRuntime<unknown>;
  const owner = { runtime: native, store: store as StoreRuntime<unknown>["store"] };

  streamViews.set(store, native);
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
