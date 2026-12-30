import { afterEach, beforeEach, expect, it, jest } from "bun:test";
import {
  acknowledgePositionedFold,
  capturePositionedStore,
  createGraph,
  createPositionedStream,
  createStream,
  defineContract,
  isPositionedStoreCheckpointCurrent,
  positionedFoldReceipt,
  preparePassiveTransferClaim,
  preparePositionedStoreRestore,
  prepareRequiredTransferAdoption,
  prepareRequiredTransferCapture,
  project,
  subscribe,
  watch,
  type ClosedEncodedValue,
  type Readable,
  type RequiredTransferCodec,
} from "../../src/index.ts";
import { observePositionedStoreCaptureState } from "../../src/contract/index.ts";
import { testBackend } from "../../src/testing.ts";

beforeEach(() => {
  jest.useFakeTimers();
  jest.setSystemTime(0);
});
afterEach(() => {
  jest.clearAllTimers();
  jest.useRealTimers();
});

function until<T>(readable: Readable<T>, matches: (value: T) => boolean): Promise<void> {
  const ready = Promise.withResolvers<void>();
  const stop = subscribe(readable, (value) => {
    if (matches(value)) ready.resolve();
  });

  return ready.promise.finally(stop);
}

it("captures a positioned Store only after its own shared folds finish the provider event", async () => {
  const backend = testBackend();

  type Event = { position: number; value: number | undefined };
  const stream = createPositionedStream<string, number | undefined, string, number, object>({
    name: "positioned-shared",
    key: (id) => `positioned/${id}`,
    source: {
      open: backend.stream<string, Event>("positioned-shared"),
      validateReader: () => false,
      isReaderCurrent: () => false,
      acknowledge: () => undefined,
      releaseReader: () => undefined,
    },
  });
  const graph = createGraph({
    contract: defineContract({ namespace: "positioned-shared", operations: { stream } }),
  });
  const source = graph.api.stream("one");
  const history = project(source, { kind: "accumulate", max: 4 });
  const total = project(source, {
    kind: "reduce",
    initial: 10,
    step: (sum: number, value: number | undefined) => sum + (value ?? 0),
  });
  const views = [history, total] as const;
  const early: boolean[] = [];
  const stop = subscribe(source.value, (value) => {
    if (value === 4) early.push(capturePositionedStore(source, views).resumable);
  });

  try {
    expect(backend.calls).toHaveLength(1);
    const pending = capturePositionedStore(source, views);

    expect(pending.resumable).toBe(false);
    expect(isPositionedStoreCheckpointCurrent(pending)).toBe(true);
    const firstDelivery = until(total.value, (value) => value === 14);

    backend.emit("positioned-shared", { position: 5, value: 4 });
    await firstDelivery;

    const first = capturePositionedStore(source, views);

    expect(early).toEqual([false]);
    expect(first).toMatchObject({
      present: true,
      latest: 4,
      position: 5,
      values: [[4], 14],
      resumable: true,
    });
    expect(isPositionedStoreCheckpointCurrent(first)).toBe(true);
    expect(isPositionedStoreCheckpointCurrent({ ...first })).toBe(false);

    const secondDelivery = until(history.value, (value) => value.length === 2);

    backend.emit("positioned-shared", { position: 6, value: undefined });
    await secondDelivery;

    const second = capturePositionedStore(source, views);

    expect(second).toMatchObject({
      present: true,
      latest: undefined,
      position: 6,
      values: [[4, undefined], 14],
      resumable: true,
    });
    expect(source.available.get()).toBe(true);
    expect(second.sessionIdentity).toBe(first.sessionIdentity);
    expect(isPositionedStoreCheckpointCurrent(first)).toBe(false);
    expect(isPositionedStoreCheckpointCurrent(second)).toBe(true);
    const other = project(graph.api.stream("another"), { kind: "accumulate", max: 4 });

    expect(() => capturePositionedStore(source, [other])).toThrow(TypeError);

    total.close();
    expect(isPositionedStoreCheckpointCurrent(second)).toBe(false);
  } finally {
    stop();
    graph.dispose();
  }
});

it.each(["provider", "fold"] as const)(
  "wakes a positioned capture on equal events and retains the original %s failure",
  async (failureOwner) => {
    const backend = testBackend();
    const name = "positioned-capture";
    const stream = createPositionedStream<string, number, string, number, object>({
      name,
      key: (id) => `positioned/${id}`,
      source: {
        open: backend.stream<string, { position: number; value: number }>(name),
        validateReader: () => false,
        isReaderCurrent: () => false,
        acknowledge: () => undefined,
        releaseReader: () => undefined,
      },
    });
    const graph = createGraph({
      contract: defineContract({ namespace: name, operations: { stream } }),
    });
    const source = graph.api.stream("one");
    let failFold = false;
    const fold = project(source, {
      kind: "reduce",
      initial: 0,
      step: (sum) => {
        if (failFold) throw false;
        return sum;
      },
    });
    const capture = () => capturePositionedStore(source, [fold]);
    const sourceValues: unknown[] = [];
    const foldValues: unknown[] = [];
    const sourceChanges: unknown[] = [];
    const stopSource = subscribe(source.value, (value) => sourceValues.push(value));
    const stopFold = subscribe(fold.value, (value) => foldValues.push(value));
    const stopWatch = watch(source.value, () => sourceChanges.push(source.value.get()));
    let stopOnFailure: (() => void) | undefined;

    try {
      const first = until(source.value, (value) => value === 4);

      backend.emit(name, { position: 1, value: 4 });
      await first;
      expect(capture().position).toBe(1);

      source.set(4);
      const cut = capture();

      expect(cut.resumable).toBe(false);
      expect(isPositionedStoreCheckpointCurrent(cut)).toBe(true);
      const before = [sourceValues.length, foldValues.length, sourceChanges.length];
      const observed = observePositionedStoreCaptureState(cut);
      const ignored = observePositionedStoreCaptureState(cut);
      const ignoredNotices: unknown[] = [];
      const stopIgnored = subscribe(ignored, (notice) => ignoredNotices.push(notice));

      stopIgnored();
      const resumed = until(observed, (notice) => notice.kind === "changed" && capture().resumable);

      backend.emit(name, { position: 2, value: 4 });
      await resumed;
      expect(capture()).toMatchObject({ position: 2, latest: 4, values: [0], resumable: true });
      expect(isPositionedStoreCheckpointCurrent(cut)).toBe(false);
      expect([sourceValues.length, foldValues.length, sourceChanges.length]).toEqual(before);
      expect(ignoredNotices).toHaveLength(1);

      const failed = until(observed, (notice) => notice.kind !== "changed");

      if (failureOwner === "provider") {
        backend.end(name, false);
      } else {
        failFold = true;
        stopOnFailure = subscribe(fold.status, (status) => {
          if (status === "failed") graph.dispose();
        });
        backend.emit(name, { position: 3, value: 4 });
      }

      await failed;
      const terminal = observed.peek();

      expect(terminal).toEqual({ kind: "failed", cause: false });
      graph.dispose();
      const late: unknown[] = [];
      const stopLate = subscribe(observed, (notice) => late.push(notice));

      stopLate();
      expect(late).toHaveLength(1);
      expect(late[0]).toBe(terminal);
      const stopReopened = subscribe(ignored, (notice) => ignoredNotices.push(notice));

      stopReopened();
      expect(ignoredNotices).toHaveLength(2);
      expect(ignoredNotices[1]).toBe(terminal);
      expect(backend.calls).toHaveLength(1);
    } finally {
      stopOnFailure?.();
      stopWatch();
      stopFold();
      stopSource();
      graph.dispose();
    }
  },
);

it("restores the reserved provider Store and folds only its suffix before acknowledging", async () => {
  const backend = testBackend();
  const prefix = backend.stream<string, { position: number; value: number }>("prefix");
  const suffix = backend.stream<string, { position: number; value: number }>("suffix");
  const cleanup = Promise.withResolvers<void>();
  const reservations = new WeakMap<object, { after: number; seed: unknown }>();
  const acknowledgements: number[] = [];
  const released: object[] = [];
  const openedBoundaries: { after: number | undefined; reader: object }[] = [];
  const isReserved = (_id: string, reader: object, after: number, seed: unknown): boolean => {
    const reservation = reservations.get(reader);

    return reservation?.after === after && reservation.seed === seed;
  };
  const stream = createPositionedStream<string, number, string, number, object>({
    name: "positioned-restore",
    key: (id) => `positioned/${id}`,
    source: {
      open(id, options) {
        if (options.reader === undefined) return prefix(id, options);
        openedBoundaries.push({ after: options.after, reader: options.reader });
        return suffix(id, options);
      },
      validateReader: (id, reader, after, _checkpoint, seed) => isReserved(id, reader, after, seed),
      isReaderCurrent: isReserved,
      acknowledge(_id, reader, receipt) {
        expect(reservations.has(reader)).toBe(true);
        acknowledgements.push(receipt.position);
      },
      releaseReader(_id, reader) {
        released.push(reader);
        return cleanup.promise;
      },
    },
  });
  const contract = defineContract({ namespace: "positioned-restore", operations: { stream } });
  const input = createGraph({ contract });
  const target = createGraph({ contract });
  const policies = [
    { kind: "accumulate", max: 4 },
    { kind: "reduce", initial: 10, step: (sum: number, value: number) => sum + value },
  ] as const;

  try {
    const source = input.api.stream("item");
    const folds = [project(source, policies[0]), project(source, policies[1])] as const;
    const receivedPrefix = until(folds[1].value, (value) => value === 14);

    backend.emit("prefix", { position: 5, value: 4 });
    await receivedPrefix;
    const checkpoint = capturePositionedStore(source, folds);

    if (!checkpoint.present || typeof checkpoint.position !== "number")
      throw new Error("Expected the live provider checkpoint.");

    const seed = {
      after: checkpoint.position,
      latest: checkpoint.latest,
      values: checkpoint.values,
    };
    const reader = {};

    expect(() =>
      preparePositionedStoreRestore(target.api.stream, "item", policies, seed, reader),
    ).toThrow("The provider refused positioned Store history.");
    expect(backend.calls).toHaveLength(1);
    reservations.set(reader, { after: seed.after, seed });
    const restored = preparePositionedStoreRestore(
      target.api.stream,
      "item",
      policies,
      seed,
      reader,
      { initial: 91 },
    );
    const [history, total] = restored.projections;
    const lateProjection = project(restored.source, policies[0]);
    const earlyReceipts: unknown[] = [];
    const stop = subscribe(restored.source.value, (value) => {
      if (value === 3) earlyReceipts.push(positionedFoldReceipt(history));
    });

    try {
      expect(restored.source.available.get()).toBe(true);
      expect(restored.source.value.get()).toBe(4);
      expect(history.value.get()).toEqual([4]);
      expect(total.value.get()).toBe(14);
      expect(lateProjection.value.get()).toEqual([]);
      expect(positionedFoldReceipt(history)).toBeUndefined();
      expect(target.api.stream("item").value).toBe(restored.source.value);
      expect(backend.calls).toHaveLength(1);
      expect(restored.activate()).toBe(restored.source);
      expect(restored.activate).toThrow("The positioned Store cannot be activated.");
      expect(backend.calls).toHaveLength(2);
      expect(openedBoundaries).toEqual([{ after: 5, reader }]);
      const receivedSuffix = until(total.value, (value) => value === 17);

      backend.emit("suffix", { position: 6, value: 3 });
      await receivedSuffix;

      expect(earlyReceipts).toEqual([undefined]);
      expect(restored.source.value.get()).toBe(3);
      expect(history.value.get()).toEqual([4, 3]);
      expect(lateProjection.value.get()).toEqual([3]);
      const receipt = positionedFoldReceipt(history);

      expect(receipt?.position).toBe(6);
      expect(() => acknowledgePositionedFold(history, { ...receipt! })).toThrow(TypeError);
      expect(() => acknowledgePositionedFold(total, receipt!)).toThrow(TypeError);
      acknowledgePositionedFold(history, receipt!);
      expect(acknowledgements).toEqual([6]);
      expect(() => acknowledgePositionedFold(history, receipt!)).toThrow(TypeError);

      stop();
      await target.reset();
      expect(restored.source.value.get()).toBe(91);
      expect(backend.calls).toHaveLength(2);
      expect(released).toEqual([reader]);
      let retired = false;
      const retirement = target.retire().then(() => {
        retired = true;
      });

      await Promise.resolve();
      await Promise.resolve();
      await Promise.resolve();
      expect(retired).toBe(false);
      cleanup.resolve();
      await retirement;
      expect(released).toEqual([reader]);
    } finally {
      stop();
    }
  } finally {
    cleanup.resolve();
    input.dispose();
    target.dispose();
  }
});

function setup() {
  const backend = testBackend();
  const stream = createStream({
    name: "shared-events",
    key: () => "shared-events/one",
    open: backend.stream<void, number>("shared-events"),
  });
  const graph = createGraph({
    contract: defineContract({ namespace: "shared-projections", operations: { stream } }),
    idleMs: 10,
  });

  return { backend, graph, source: graph.api.stream() };
}

it("delivers shared close before nested cancellation without replacing the outer source reason", async () => {
  const backend = testBackend();
  const open = backend.stream<void, number>("nested-cancel");
  let sourceSignal: AbortSignal | undefined;
  let returns = 0;
  const stream = createStream({
    name: "nested-cancel",
    key: () => "nested-cancel/one",
    open: (input: void, options): AsyncIterable<number> => {
      sourceSignal = options.abortSignal;
      const iterable = open(input, options);

      return {
        [Symbol.asyncIterator]() {
          const iterator = iterable[Symbol.asyncIterator]();

          return {
            next: () => iterator.next(),
            return: () => {
              returns += 1;
              return iterator.return!();
            },
          };
        },
      };
    },
  });
  const graph = createGraph({
    contract: defineContract({ namespace: "nested-cancel", operations: { stream } }),
  });
  const source = graph.api.stream(undefined);
  const history = project(source, { kind: "accumulate", max: 3 });
  const outerReason = new Error("outer cancellation");
  const innerReason = new Error("nested cancellation");
  let nestedCalls = 0;
  const stop = subscribe(history.status, (status) => {
    if (status !== "closed") return;
    nestedCalls += 1;
    graph.cancelPending(innerReason);
  });

  try {
    const received = until(history.value, (items) => items.length === 1);

    backend.emit("nested-cancel", 5);
    await received;
    graph.cancelPending(outerReason);
    expect(nestedCalls).toBe(1);
    expect(sourceSignal!.reason).toBe(outerReason);
    expect(returns).toBe(1);
    expect(source.status.get()).toBe("closed");
    expect(history.status.get()).toBe("closed");
    expect(history.error.get()).toBeUndefined();
    expect(history.value.get()).toEqual([5]);
    expect(source.value.get()).toBe(5);
    graph.cancelPending();
    expect(nestedCalls).toBe(1);
    expect(returns).toBe(1);
  } finally {
    stop();
    graph.dispose();
  }
});

it("projects every shared emission without reopening, replaying, or observing direct writes", async () => {
  const { backend, graph, source } = setup();

  try {
    const history = project(source, { kind: "accumulate", max: 10 });
    const count = project(source, { kind: "reduce", initial: 0, step: (n) => n + 1 });

    expect(backend.calls).toHaveLength(1);
    const first = until(history.value, (items) => items.length === 1);

    backend.emit("shared-events", 4);
    await first;
    const joined = project(source, { kind: "accumulate", max: 10 });

    expect(joined.value.get()).toStrictEqual([]);
    const second = until(history.value, (items) => items.length === 2);

    backend.emit("shared-events", 4);
    await second;
    expect(history.value.get()).toStrictEqual([4, 4]);
    expect(joined.value.get()).toStrictEqual([4]);
    expect(count.value.get()).toBe(2);
    source.set(99);
    expect(history.value.get()).toStrictEqual([4, 4]);
    history.close();
    expect(backend.calls[0]!.aborted).toBe(false);
    const third = until(joined.value, (items) => items.length === 2);

    backend.emit("shared-events", 5);
    await third;
    expect(history.value.get()).toStrictEqual([4, 4]);
    expect(joined.value.get()).toStrictEqual([4, 5]);
    expect(count.value.get()).toBe(3);
    expect(backend.calls).toHaveLength(1);
  } finally {
    graph.dispose();
  }
});

it("retains a stream for a projection then collects after its final listener closes", async () => {
  const { backend, graph, source } = setup();

  try {
    const history = project(source, { kind: "accumulate", max: 2, onOverflow: "drop-oldest" });

    await Promise.resolve();
    jest.advanceTimersByTime(50);
    expect(backend.calls[0]!.aborted).toBe(false);
    const stopValue = subscribe(source.value, () => undefined);

    history.close();
    jest.advanceTimersByTime(50);
    expect(backend.calls[0]!.aborted).toBe(false);
    stopValue();
    await Promise.resolve();
    jest.advanceTimersByTime(10);
    expect(backend.calls[0]!.aborted).toBe(true);
  } finally {
    graph.dispose();
  }
});

it("fails independent projection state on overflow or gaps without aborting the shared source", async () => {
  const { backend, graph, source } = setup();

  try {
    const bounded = project(source, { kind: "accumulate", max: 1 });
    const sum = project(source, { kind: "reduce", initial: 0, step: (total, n) => total + n });
    const first = until(sum.value, (value) => value === 2);

    backend.emit("shared-events", 2);
    await first;
    const second = until(sum.value, (value) => value === 5);

    backend.emit("shared-events", 3);
    await second;
    expect(bounded.status.get()).toBe("failed");
    expect(bounded.value.get()).toStrictEqual([2]);
    expect(sum.status.get()).toBe("open");
    expect(backend.calls[0]!.aborted).toBe(false);
    backend.gap("shared-events");
    expect(sum.status.get()).toBe("failed");
    expect(sum.value.get()).toBe(5);
    expect(source.status.get()).toBe("stale");
    expect(backend.calls[0]!.aborted).toBe(false);
  } finally {
    graph.dispose();
  }
});

it("ends projections with their source session and does not reconnect them on reopen", async () => {
  const { backend, graph, source } = setup();

  try {
    const history = project(source, { kind: "accumulate", max: 10 });
    const closed = until(history.status, (status) => status === "closed");

    backend.end("shared-events");
    await closed;
    const reopened = graph.api.stream();

    expect(backend.calls).toHaveLength(2);
    const sum = project(reopened, { kind: "reduce", initial: 0, step: (total, n) => total + n });
    const first = until(sum.value, (value) => value === 1);

    backend.emit("shared-events", 1);
    await first;
    expect(history.value.get()).toStrictEqual([]);
    const reason = new Error("source failed");
    const failed = until(sum.status, (status) => status === "failed");

    backend.end("shared-events", reason);
    await failed;
    expect(sum.error.get()).toBe(reason);
    const late = project(reopened, { kind: "accumulate", max: 2 });

    expect(late.status.get()).toBe("failed");
    expect(late.error.get()).toBe(reason);
  } finally {
    graph.dispose();
  }
});

it("refuses a changed positioned seed without publishing and accepts the restored seed", async () => {
  async function transfer(changeSeed: boolean) {
    const backend = testBackend();

    type Event = { position: number; value: number };

    const openPrefix = backend.stream<string, Event>("positioned-prefix");
    const openSuffix = backend.stream<string, Event>("positioned-suffix");
    const reader = { signal: new AbortController().signal };
    const released: object[] = [];
    const opened: object[] = [];
    const acknowledged: number[] = [];
    let reservedSeed: unknown;
    let currentChecks = 0;
    const current = (id: string, candidate: typeof reader, after: number, seed: unknown) => {
      currentChecks += 1;
      return id === "item" && candidate === reader && after === 5 && seed === reservedSeed;
    };
    const stream = createPositionedStream<string, number, string, number, typeof reader>({
      name: "positioned-seed",
      key: (id) => "positioned/" + id,
      snapshot: true,
      source: {
        open(id, options) {
          if (options.reader === undefined) return openPrefix(id, options);
          opened.push(options.reader);
          return openSuffix(id, options);
        },
        readerLifetime: () => ({ signal: reader.signal }),
        validateReader: (id, candidate, after, _checkpoint, seed) =>
          current(id, candidate, after, seed),
        isReaderCurrent: current,
        acknowledge: (_id, _reader, receipt) => {
          acknowledged.push(receipt.position);
        },
        releaseReader(_id, candidate) {
          released.push(candidate);
        },
      },
    });
    const contract = defineContract({ namespace: "positioned-seed", operations: { stream } });
    const sender = createGraph({ contract });
    const receiver = createGraph({ contract });
    const policies = [
      { kind: "accumulate", max: 4 },
      { kind: "reduce", initial: 10, step: (sum: number, value: number) => sum + value },
    ] as const;
    let retireClaim: (() => Promise<void>) | undefined;

    try {
      const source = sender.api.stream("item");
      const history = project(source, policies[0]);
      const total = project(source, policies[1]);
      const delivery = until(total.value, (value) => value === 14);

      backend.emit("positioned-prefix", { position: 5, value: 4 });
      await delivery;
      const checkpoint = capturePositionedStore(source, [history, total]);

      expect(checkpoint).toMatchObject({
        boundary: "event",
        position: 5,
        present: true,
        latest: 4,
        values: [[4], 14],
        resumable: true,
      });
      const seedFields = {
        boundary: { kind: "event" as const, after: 5 },
        base: { present: true as const, value: 4 },
        values: [[4], 14] as [readonly number[], number],
      };

      let refuseDescriptor = false;
      let descriptorReads = 0;
      const seed = new Proxy(seedFields, {
        getOwnPropertyDescriptor(target, key) {
          if (key === "values") {
            descriptorReads += 1;

            if (refuseDescriptor) {
              return { configurable: true, enumerable: true, get: () => target.values };
            }
          }

          return Reflect.getOwnPropertyDescriptor(target, key);
        },
      });

      reservedSeed = seed;
      let positionedSlot: string | undefined;
      const codec: RequiredTransferCodec = {
        encodeValue: (value) => value as ClosedEncodedValue,
        decodeValue: (value, target) => (target.slot === positionedSlot ? seed : value),
        encodeFailure() {
          throw new Error("Unexpected capture failure.");
        },
        decodeFailure() {
          throw new Error("Unexpected adoption failure.");
        },
      };
      const capture = prepareRequiredTransferCapture({
        graphs: [sender],
        roots: [],
        positioned: [checkpoint],
        codec,
      });
      const captured = capture.seal();

      if (!captured) throw new Error("Positioned capture did not seal.");
      captured.publish();
      captured.notifications.deliver();
      await capture.retired;
      const image = capture.image;
      const group = image.positioned?.[0];

      if (!group) throw new Error("Missing positioned group.");
      expect(group.projections).toBe(2);
      positionedSlot = group.slot;
      const receiverClaim = preparePassiveTransferClaim(
        receiver,
        receiver.api.stream,
        "item",
        undefined,
        { policies, seed, reader },
      );

      retireClaim = async () => {
        receiverClaim.discard();
        await receiverClaim.retired;
        await receiverClaim.restoration.retired;
      };
      const prepare = () =>
        prepareRequiredTransferAdoption(image, {
          graphs: [receiver],
          sources: [{ slot: group.store, claim: receiverClaim }],
          positioned: [{ slot: group.slot, claim: receiverClaim, seed }],
          reactive: [],
          mappedStateWrites: [],
          codec,
        });

      expect(() => receiverClaim.store.value.get()).toThrow(
        "The positioned reader Store is dormant",
      );
      expect(opened).toEqual([]);

      if (changeSeed) {
        seed.values[1] = 99;
        expect(prepare).toThrow("The positioned Store seed changed after validation.");
        expect(() => receiverClaim.store.value.get()).toThrow(
          "The positioned reader Store is dormant",
        );
        expect(opened).toEqual([]);
        expect(released).toEqual([]);
        seed.values[1] = 14;

        const readsBefore = descriptorReads;
        const checksBefore = currentChecks;

        refuseDescriptor = true;
        expect(prepare).toThrow("Positioned Store seeds require own data fields.");
        expect(descriptorReads).toBeGreaterThan(readsBefore);
        expect(currentChecks).toBeGreaterThan(checksBefore);
        expect(() => receiverClaim.store.value.get()).toThrow(
          "The positioned reader Store is dormant",
        );
        expect(opened).toEqual([]);
        expect(acknowledged).toEqual([]);
        expect(released).toEqual([]);
        refuseDescriptor = false;
      }

      const adoption = prepare();
      const cut = adoption.seal();

      if (!cut) throw new Error("Positioned adoption did not seal.");
      cut.publish();
      cut.notifications.deliver();
      await adoption.retired;
      const [restoredHistory, restoredTotal] = receiverClaim.restoration.projections;

      expect(receiverClaim.store.value.get()).toBe(4);
      expect(restoredHistory.value.get()).toEqual([4]);
      expect(restoredTotal.value.get()).toBe(14);
      receiverClaim.restoration.activate();
      expect(opened).toEqual([reader]);
      expect(acknowledged).toEqual([]);
      const suffix = until(restoredTotal.value, (value) => value === 17);

      backend.emit("positioned-suffix", { position: 6, value: 3 });
      await suffix;
      expect(restoredHistory.value.get()).toEqual([4, 3]);
      expect(restoredTotal.value.get()).toBe(17);
      expect(acknowledged).toEqual([]);
      const receipt = positionedFoldReceipt(restoredHistory);

      if (!receipt) throw new Error("Missing positioned suffix receipt.");
      acknowledgePositionedFold(restoredHistory, receipt);
      expect(acknowledged).toEqual([6]);
    } finally {
      receiver.dispose();
      sender.dispose();
      await retireClaim?.();
    }

    expect(released).toEqual([reader]);
  }

  await transfer(false);
  await transfer(true);
});
