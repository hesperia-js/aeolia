import { afterEach, beforeEach, expect, it, jest } from "bun:test";
import { createStreamScope } from "../../src/contract/index.ts";
import { pendingScopedStreamClaim } from "../../src/contract/passive-query.ts";
import { testBackend } from "../../src/testing.ts";
import { createGraph, createStream, defineContract, subscribe } from "../../src/index.ts";

beforeEach(() => {
  jest.useFakeTimers();
  jest.setSystemTime(0);
});

afterEach(() => {
  jest.clearAllTimers();
  jest.useRealTimers();
});

function setup() {
  let item = Promise.withResolvers<IteratorResult<number>>();
  let nextPull = Promise.withResolvers<void>();
  let sourceSignal: AbortSignal | undefined;
  let returns = 0;
  const stream = createStream({
    name: "retention-events",
    key: () => "retention-events/one",
    open: (_input: void, { abortSignal }) => {
      sourceSignal = abortSignal;
      return {
        [Symbol.asyncIterator]() {
          return {
            next() {
              nextPull.resolve();
              return item.promise;
            },
            return() {
              returns += 1;
              return Promise.resolve({ done: true as const, value: undefined });
            },
          };
        },
      };
    },
  });
  const graph = createGraph({
    contract: defineContract({ namespace: "retention", operations: { stream } }),
    idleMs: 10,
  });
  const store = graph.api.stream();

  return {
    graph,
    store,
    signal: () => sourceSignal!,
    returns: () => returns,
    async emit(value: number) {
      const pending = item;

      item = Promise.withResolvers<IteratorResult<number>>();
      nextPull = Promise.withResolvers<void>();
      pending.resolve({ done: false, value });
      await nextPull.promise;
    },
    async emitAfterClosure(value: number) {
      item.resolve({ done: false, value });
      await item.promise;
    },
  };
}

it("collects an unobserved emitting stream from its last listener departure", async () => {
  const source = setup();

  try {
    const stop = subscribe(source.store.value, () => undefined);

    await source.emit(1);
    jest.advanceTimersByTime(20);
    expect(source.signal().aborted).toBe(false);
    stop();
    jest.advanceTimersByTime(6);
    await source.emit(2);
    // An untracked read is not a new listener or a renewal of stream retention.
    expect(source.store.value.get()).toBe(2);
    jest.advanceTimersByTime(3);
    await source.emit(3);
    expect(source.signal().aborted).toBe(false);
    jest.advanceTimersByTime(1);
    expect(source.signal().aborted).toBe(true);
    expect(source.returns()).toBe(1);
    await source.emitAfterClosure(99);
    expect(source.store.status.get()).toBe("empty");
    expect(source.store.value.get()).toBeUndefined();
  } finally {
    source.graph.dispose();
  }
});

it("starts a new complete retention period after a returning listener departs", async () => {
  const source = setup();

  try {
    const stopFirst = subscribe(source.store.value, () => undefined);

    await source.emit(1);
    stopFirst();
    jest.advanceTimersByTime(8);
    const stopSecond = subscribe(source.store.status, () => undefined);

    jest.advanceTimersByTime(50);
    expect(source.signal().aborted).toBe(false);
    stopSecond();
    await Promise.resolve();
    jest.advanceTimersByTime(9);
    expect(source.signal().aborted).toBe(false);
    jest.advanceTimersByTime(1);
    expect(source.signal().aborted).toBe(true);
  } finally {
    source.graph.dispose();
  }
});

it("expires a never-observed stream despite continuous source activity", async () => {
  const source = setup();

  try {
    jest.advanceTimersByTime(4);
    await source.emit(1);
    jest.advanceTimersByTime(4);
    await source.emit(2);
    jest.advanceTimersByTime(2);
    expect(source.signal().aborted).toBe(true);
    expect(source.returns()).toBe(1);
  } finally {
    source.graph.dispose();
  }
});

it("an old scoped listener cannot keep a successor or another scope alive", async () => {
  const backend = testBackend();
  const stream = createStream({
    name: "isolated-idle",
    key: () => "shared-key",
    open: backend.stream<void, number>("isolated-idle"),
  });
  const graph = createGraph({
    contract: defineContract({ namespace: "scope-idle", operations: { stream } }),
    idleMs: 10,
  });
  const a = createStreamScope(graph);
  const b = createStreamScope(graph);
  const binding = a.bind(stream, graph.api.stream);
  const original = binding.prepare(undefined);

  original.activate();
  const stop = subscribe(original.store.status, () => undefined);

  try {
    await Promise.resolve();
    jest.advanceTimersByTime(11);
    expect(original.isCurrent()).toBe(true);
    original.close();
    await original.retired;
    const successor = binding.prepare(undefined);
    const sibling = b.bind(stream, graph.api.stream).prepare(undefined);

    successor.activate();
    sibling.activate();
    const stopSibling = subscribe(sibling.store.value, () => undefined);

    try {
      successor.store.set(12);
      const claim = binding.prepareAdoption("shared-key");
      const occupied = pendingScopedStreamClaim(claim)!;

      expect(occupied.preservesLocalBase).toBe(true);
      expect(occupied.current()).toBe(true);
      await Promise.resolve();
      jest.advanceTimersByTime(11);
      expect(successor.abortSignal.aborted).toBe(true);
      expect((await successor.detached).status).toBe("empty");
      await claim.retired;
      expect(occupied.current()).toBe(false);
      expect(occupied.runtime.disposed).toBe(true);
      const fresh = binding.prepareAdoption("shared-key");
      const reservation = pendingScopedStreamClaim(fresh)!;

      expect(reservation.runtime).not.toBe(occupied.runtime);
      expect(reservation.preservesLocalBase).toBe(false);
      fresh.discard();
      await fresh.retired;
      expect(sibling.isCurrent()).toBe(true);
      await a.retire();
      expect(sibling.isCurrent()).toBe(true);
    } finally {
      stopSibling();
    }
  } finally {
    stop();
    await a.retire();
    await b.retire();
    await graph.retire();
  }
});
