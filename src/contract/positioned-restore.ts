import { __internal as reactiveInternal } from "../reactive.ts";
import { isObject } from "../utils.ts";
import { endStream, touch } from "./collection.ts";
import { AbortError, assertGraphOpen, reportContinuationError } from "./faults.ts";
import { storeKey } from "./identity.ts";
import { currentPositionedSession, positionedMembers } from "./positioned-stream.ts";
import type { PositionedReader } from "./positioned-stream.ts";
import type {
  LegacyPositionedStoreRestoreSeed,
  PositionedStorePolicyValues,
  PositionedStoreRestoration,
  PositionedStoreRestoreSeed,
  PositionedStreamMember,
} from "./positioned-types.ts";
import { capturePositionedPolicies, seedPositionedProjections } from "./projection.ts";
import type { Projection, ProjectionPolicy } from "./projection.ts";
import type { GraphProjection, StoreRuntime } from "./runtime.ts";
import {
  beginPhysicalWork,
  finishPhysicalWork,
  physicalCleanup,
  prepareReaderLifetime,
  prepareResourceRetirement,
  releasePhysicalReader,
} from "./retirement.ts";
import { getOrCreateStore, makeStore } from "./store.ts";
import { configureKeyedValue, issue, nextGeneration } from "./store-state.ts";
import {
  activateStreamSession,
  enrollStreamView,
  prepareStreamSession,
  streamView,
  watchStreamAbort,
} from "./stream.ts";
import { isValueOptions } from "./types.ts";
import type { StreamStore, ValueOptions } from "./types.ts";

function ownSeedValue(value: object, field: string): unknown {
  const descriptor = Object.getOwnPropertyDescriptor(value, field);

  if (descriptor === undefined || !("value" in descriptor))
    throw new TypeError("Positioned Store seeds require own data fields.");

  return descriptor.value;
}

function readPositionedSeed(seed: object, allowLegacy: boolean) {
  const values = ownSeedValue(seed, "values");

  if (!Object.hasOwn(seed, "boundary")) {
    if (!allowLegacy || Object.hasOwn(seed, "base") || Object.hasOwn(seed, "kind"))
      throw new TypeError("Required positioned Store seed needs a boundary and base.");

    return {
      boundary: undefined,
      base: undefined,
      kind: "event" as const,
      after: ownSeedValue(seed, "after"),
      present: true,
      value: ownSeedValue(seed, "latest"),
      values,
    };
  }

  const boundary = ownSeedValue(seed, "boundary");
  const base = ownSeedValue(seed, "base");

  if (
    !isObject(boundary) ||
    !isObject(base) ||
    Object.hasOwn(seed, "after") ||
    Object.hasOwn(seed, "latest") ||
    Object.hasOwn(seed, "kind")
  )
    throw new TypeError("Invalid positioned Store boundary or base.");

  const kind = ownSeedValue(boundary, "kind");
  const present = ownSeedValue(base, "present");

  if (
    (kind !== "event" && kind !== "initial") ||
    typeof present !== "boolean" ||
    (!present && Object.hasOwn(base, "value"))
  )
    throw new TypeError("Invalid positioned Store boundary kind or presence.");

  return {
    boundary,
    base,
    kind,
    after: ownSeedValue(boundary, "after"),
    present,
    value: present ? ownSeedValue(base, "value") : undefined,
    values,
  };
}

/**
 * Prepares the actual keyed reader Store and its dormant shared projections.
 * Activation opens the same native session after the authenticated boundary.
 */
export function preparePositionedStoreRestore<
  Input,
  Event,
  Position,
  Reader,
  const Policies extends readonly ProjectionPolicy<NoInfer<Event>, any>[],
>(
  member: PositionedStreamMember<Input, Event, Position, Reader>,
  input: Input,
  policies: Policies,
  seed:
    | PositionedStoreRestoreSeed<
        NoInfer<Event>,
        NoInfer<Position>,
        NoInfer<PositionedStorePolicyValues<Event, Policies>>
      >
    | LegacyPositionedStoreRestoreSeed<
        NoInfer<Event>,
        NoInfer<Position>,
        NoInfer<PositionedStorePolicyValues<Event, Policies>>
      >,
  reader: NoInfer<Reader>,
  options?: ValueOptions<NoInfer<Event>>,
): PositionedStoreRestoration<Event, PositionedStorePolicyValues<Event, Policies>> {
  return stagePositionedStoreRestore(member, input, policies, seed, reader, options, false)
    .restoration;
}

/** Build the real reader and fold tuple before graph enrollment. */
export function stagePositionedStoreRestore<
  Input,
  Event,
  Position,
  Reader,
  const Policies extends readonly ProjectionPolicy<NoInfer<Event>, any>[],
>(
  member: PositionedStreamMember<Input, Event, Position, Reader>,
  input: Input,
  policies: Policies,
  seed:
    | PositionedStoreRestoreSeed<
        NoInfer<Event>,
        NoInfer<Position>,
        NoInfer<PositionedStorePolicyValues<Event, Policies>>
      >
    | LegacyPositionedStoreRestoreSeed<
        NoInfer<Event>,
        NoInfer<Position>,
        NoInfer<PositionedStorePolicyValues<Event, Policies>>
      >,
  reader: NoInfer<Reader>,
  options?: ValueOptions<NoInfer<Event>>,
  detached = true,
) {
  const owner = positionedMembers.get(member);

  if (owner === undefined) throw new TypeError("Expected a genuine positioned stream member.");
  const { state, definition } = owner;

  assertGraphOpen(state);
  const epoch = state.resetEpoch;
  const assertEpoch = (): void => {
    assertGraphOpen(state);

    if (state.resetEpoch !== epoch)
      throw new AbortError("Positioned Store preparation crossed a reset.");
  };
  const work = beginPhysicalWork(state.retirement, "acquisition");

  try {
    if (!isObject(seed)) throw new TypeError("Invalid positioned Store seed.");
    const fields = readPositionedSeed(seed, !detached);
    const { after, present, values: supplied } = fields;
    const initial = fields.kind === "initial";

    if (!Array.isArray(supplied) || !Array.isArray(policies) || supplied.length !== policies.length)
      throw new TypeError("Positioned Store seed values must match the projection policies.");

    const values = Array.from({ length: supplied.length }, (_, index) =>
      ownSeedValue(supplied, String(index)),
    );
    const captures = capturePositionedPolicies<Event>(policies, values);
    const capturedOptions = options === undefined ? undefined : Object.freeze({ ...options });

    if (
      options !== undefined &&
      (!isObject(options) ||
        typeof options === "function" ||
        Array.isArray(options) ||
        !isValueOptions(capturedOptions, assertEpoch))
    )
      throw new TypeError("Invalid stream options.");

    const signal = capturedOptions?.abortSignal;
    const checkCaller = (): void => {
      if (signal?.aborted) throw new AbortError("Positioned Store caller was aborted.");
      assertEpoch();
    };

    checkCaller();
    const key = storeKey(definition.key(input));

    assertEpoch();
    const before = state.stores.get(key) as StoreRuntime<Event> | undefined;
    const borrowed = detached && before !== undefined;
    const generation = before?.generation ?? 0;
    const borrowedCurrent = (): boolean =>
      borrowed &&
      state.stores.get(key) === before &&
      !before.disposed &&
      !before.dropped &&
      !before.configured &&
      before.keyedKind === undefined &&
      before.stream === undefined &&
      before.source === undefined &&
      before.streamSource === undefined &&
      before.hasCommitted &&
      before.generation === generation &&
      before.requests.size === 0 &&
      reactiveInternal.signalValue(before.predictionStack).length === 0;

    const checkVacant = (expected: object | undefined): void => {
      checkCaller();
      const current = state.stores.get(key);

      if (borrowed) {
        if (!borrowedCurrent()) throw new TypeError("The positioned Store key is already in use.");
        return;
      }

      if (
        current !== expected ||
        current?.configured ||
        current?.hasCommitted ||
        (current?.generation ?? 0) !== generation ||
        current?.stream !== undefined ||
        current?.requests.size
      )
        throw new TypeError("The positioned Store key is already in use.");
    };

    checkVacant(before);
    nextGeneration(generation);
    const provider = definition.source;
    let lifetime: ReturnType<typeof prepareReaderLifetime> | undefined;

    if (detached && provider.readerLifetime === undefined)
      throw new TypeError("Required positioned transfer needs an observable reader lifetime.");

    if (provider.validateReader(input, reader, after, undefined, seed) !== true)
      throw new TypeError("The provider refused positioned Store history.");

    const checkReader = (): void => {
      if (
        lifetime?.current() === false ||
        provider.isReaderCurrent(input, reader, after, seed) !== true
      )
        throw new TypeError("The positioned Store reader is no longer current.");

      const current = readPositionedSeed(seed, !detached);

      if (
        current.boundary !== fields.boundary ||
        current.base !== fields.base ||
        current.kind !== fields.kind ||
        current.present !== present ||
        !Object.is(current.after, after) ||
        !Object.is(current.value, fields.value) ||
        current.values !== supplied ||
        supplied.length !== values.length ||
        values.some((value, index) => !Object.is(ownSeedValue(supplied, String(index)), value))
      )
        throw new TypeError("The positioned Store seed changed after validation.");

      assertEpoch();

      if (lifetime?.current() === false)
        throw new TypeError("The positioned Store reader is no longer current.");
    };

    checkReader();
    checkVacant(before);
    const runtime = detached
      ? (before ?? makeStore<Event>(state, key))
      : getOrCreateStore<Event>(state, key);
    let published = !detached;
    const assertPublished = (): void => {
      if (!published) throw new TypeError("The positioned reader Store is dormant");
    };
    const entries: GraphProjection[] = [];
    let projections: readonly Projection<unknown>[] = [];
    const resource = prepareResourceRetirement(state.retirement);
    let onClose: (() => void) | undefined;
    let ownsReader = false;
    let released = false;
    const lease: PositionedReader = {
      reader,
      after,
      initial,
      retirement: resource.owner,
      assertCurrent: checkReader,
      acknowledge(receipt) {
        provider.acknowledge(input, reader, receipt);
      },
      release() {
        if (released) return;
        released = true;

        try {
          if (lifetime !== undefined) physicalCleanup(resource.owner, lifetime.dispose);
        } finally {
          if (ownsReader)
            releasePhysicalReader(resource.owner, () => provider.releaseReader(input, reader));
        }
      },
      closeRetirement() {
        try {
          if (borrowed && !published) for (const projection of projections) projection.close();
        } finally {
          resource.close();
          onClose?.();
        }
      },
    };
    const session = prepareStreamSession(
      runtime,
      definition,
      signal,
      lease,
      () => checkVacant(detached ? before : runtime),
      borrowed,
    );

    if (session === undefined) throw new AbortError("Positioned Store preparation was displaced.");
    const sessionCurrent = (): boolean =>
      borrowed && !published
        ? !session.ended && !state.disposed && state.resetEpoch === epoch && borrowedCurrent()
        : currentPositionedSession(runtime, session);
    const discard = (reason?: unknown): void => {
      try {
        if (!session.ended && ((borrowed && !published) || runtime.stream === session))
          endStream(runtime, session, "closed", undefined, { abortReason: reason });
      } finally {
        if (detached && !published) {
          for (const projection of projections) projection.close();
          if (!borrowed) runtime.disposed = true;
        }
      }
    };
    let opened = false;

    try {
      watchStreamAbort(runtime, session);

      if (!sessionCurrent()) throw new AbortError("Positioned Store preparation was cancelled.");

      if (provider.readerLifetime !== undefined) {
        const providerLifetime = provider.readerLifetime(input, reader, after, seed);

        if (!sessionCurrent()) throw new AbortError("Positioned Store lifetime crossed a reset.");

        lifetime = prepareReaderLifetime(providerLifetime, (reason) => {
          try {
            discard(reason);
          } catch (cause) {
            reportContinuationError(state, cause);
          }
        });

        if (!sessionCurrent()) {
          lifetime.dispose();
          throw new AbortError("Positioned Store lifetime crossed a reset.");
        }

        checkReader();
      }

      const configured = borrowed ? { ...runtime } : runtime;

      configureKeyedValue(configured, definition, capturedOptions, false, !detached);

      if (detached && present && !configured.snapshot)
        throw new TypeError("The positioned Store policy excludes the imported base.");

      const localBase = borrowed || (!present && configured.initialSpecified);
      const hasBase = present || localBase;

      configured.keyedKind = "stream";
      configured.restoredReaderStore = true;
      const source = streamView(
        runtime,
        definition.name,
        detached ? assertPublished : undefined,
        borrowed,
      );
      const seedGeneration = borrowed ? generation : issue(runtime);
      const frame = initial
        ? undefined
        : Object.freeze({
            restoredSeed: true as const,
            position: after,
            generation: seedGeneration,
          });
      const boundary = initial ? Object.freeze({ after, generation: seedGeneration }) : undefined;

      projections = seedPositionedProjections(
        source,
        session,
        frame,
        captures,
        values,
        detached ? { entries, retained: () => published, assertPublished, session } : undefined,
      );

      session.positioned!.frame = frame;
      session.positioned!.initial = boundary;

      if (!borrowed) {
        reactiveInternal.batch(() => {
          if (hasBase) runtime.committed.set(present ? (fields.value as Event) : runtime.initial);
          runtime.hasCommitted = hasBase;
          runtime.dropped = false;
          runtime.presence.set(hasBase);
          runtime.hasCommittedSignal.set(hasBase);
          if (!detached) touch(runtime);
        });
      }

      const restoration = Object.freeze({
        source,
        projections,
        retired: resource.retired,
        activate(): StreamStore<Event> {
          assertPublished();

          if (opened || !currentPositionedSession(runtime, session))
            throw new TypeError("The positioned Store cannot be activated.");

          opened = true;

          try {
            checkReader();

            if (!currentPositionedSession(runtime, session))
              throw new TypeError("The positioned Store reader was displaced.");
          } catch (error) {
            discard();
            throw error;
          }

          activateStreamSession(runtime, definition, input, key, session);
          return source;
        },
        discard() {
          discard();
        },
      });

      const prepared = {
        runtime,
        state,
        entries,
        localBase,
        borrowed,
        snapshotAllowed: configured.snapshot,
        importedBase: present,
        recheckReader: checkReader,
        restoration: restoration as unknown as PositionedStoreRestoration<
          Event,
          PositionedStorePolicyValues<Event, Policies>
        >,
        watchClose(listener: () => void) {
          onClose = listener;
        },
        current: (now?: number) =>
          !published &&
          lifetime?.current(now) !== false &&
          sessionCurrent() &&
          state.stores.get(key) === before &&
          runtime.generation === seedGeneration &&
          session.positioned?.frame === frame &&
          session.positioned?.initial === boundary &&
          session.positioned?.foldsCurrent?.(frame) === true,
        publish() {
          if (borrowed) {
            runtime.restoredReaderStore = true;
            runtime.stream = session;
            runtime.streamToken = session.token;
          }

          published = true;
        },
        configure(planned: StoreRuntime<Event>) {
          if (borrowed) Object.assign(planned, configured);
        },
        deliver() {
          if (borrowed && !session.ended && !state.disposed) enrollStreamView(source, runtime);
        },
      };

      if (detached) checkVacant(before);

      if (!sessionCurrent() || lifetime?.current() === false)
        throw new TypeError("The positioned Store reader is no longer current.");

      ownsReader = true;
      return prepared;
    } catch (error) {
      discard();
      throw error;
    }
  } finally {
    finishPhysicalWork(work);
  }
}
