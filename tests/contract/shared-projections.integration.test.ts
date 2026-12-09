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
  preparePositionedStoreRestore,
  project,
  subscribe,
  type Readable,
} from "../../src/index.ts";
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
