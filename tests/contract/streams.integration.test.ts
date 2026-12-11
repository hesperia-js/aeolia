import { afterEach, beforeEach, describe, expect, it, jest } from "bun:test";
import {
  createGraph,
  defineContract,
  createStream,
  project,
  snapshot,
  subscribe,
  watch,
  type Graph,
  type StreamDefinition,
  type StreamStore,
  type ValueOptions,
} from "../../src/index.ts";
import { testBackend, type TestBackend } from "../../src/testing.ts";
import { __internal as graphInternal } from "../../src/contract/engine.ts";
import { acquireTerminalStream } from "../../src/contract/passive-query.ts";
import {
  readOrdinaryStreamOpening,
  type OrdinaryStreamOpening,
} from "../../src/contract/stream.ts";

beforeEach(() => {
  jest.useFakeTimers();
  jest.setSystemTime(0);
});

afterEach(() => {
  jest.clearAllTimers();
  jest.useRealTimers();
});

async function flush(): Promise<void> {
  await Promise.resolve();
  await Promise.resolve();
  await Promise.resolve();
  await Promise.resolve();
}

function streamGraph<T>(stream: StreamDefinition<void, T>): Graph {
  return createGraph({
    contract: defineContract({ namespace: "stream-tests", operations: { stream } }),
    idleMs: 10,
  });
}

function numberStream(backend: TestBackend, name = "numbers"): StreamDefinition<void, number> {
  return createStream({
    name,
    key: () => `${name}/one`,
    open: backend.stream<void, number>(name),
  });
}

function streamMember<T>(graph: Graph): StreamStore<T> {
  const api = graph.api as unknown as {
    readonly stream: (input: void, options?: ValueOptions<T>) => StreamStore<T>;
  };

  return api.stream(undefined);
}

describe("stream stores", () => {
  it("retires an admitted opening when its observer refuses before activation", async () => {
    const reason = new Error("opening observer refused");
    let issued: OrdinaryStreamOpening | undefined;
    let opens = 0;
    const stream = createStream({
      name: "observer-refusal",
      key: () => "observer-refusal/one",
      open(_input: void): AsyncIterable<string> {
        opens += 1;
        throw new Error("the rejected opening reached its source");
      },
    });
    const graph = createGraph({
      contract: defineContract({ namespace: "observer-refusal", operations: { stream } }),
    });

    try {
      let thrown: unknown;

      try {
        acquireTerminalStream(graph, stream, graph.api.stream, undefined, undefined, (receipt) => {
          issued = receipt;
          throw reason;
        });
      } catch (cause) {
        thrown = cause;
      }

      expect(thrown).toBe(reason);
      expect(opens).toBe(0);

      if (issued === undefined) throw new Error("The admitted opening was not issued");

      const detachment = await issued.detached;

      expect(detachment.status).toBe("failed");
      expect(detachment.reason).toBe(reason);
      await issued.retired;
    } finally {
      await graph.retire();
    }
  });

  it("issues the original retirement before reentrant disposal in iterator acquisition", async () => {
    const returned = Promise.withResolvers<void>();
    let issued: OrdinaryStreamOpening | undefined;
    let callingOpen = false;
    let returnedCount = 0;
    const stream = createStream({
      name: "reentrant-original",
      key: () => "reentrant-original/one",
      open(_input: void): AsyncIterable<string> {
        callingOpen = true;

        return {
          [Symbol.asyncIterator]() {
            graph.dispose();

            return {
              next: () => Promise.resolve({ done: true as const, value: undefined }),
              async return() {
                returnedCount += 1;
                await returned.promise;

                return { done: true as const, value: undefined };
              },
            };
          },
        };
      },
    });
    const graph = createGraph({
      contract: defineContract({ namespace: "reentrant-original", operations: { stream } }),
    });
    const opening = (): OrdinaryStreamOpening => {
      if (issued === undefined)
        throw new Error("The original opening was not issued before disposal");

      return issued;
    };

    try {
      expect(() =>
        acquireTerminalStream(graph, stream, graph.api.stream, undefined, undefined, (receipt) => {
          expect(callingOpen).toBe(false);
          issued = receipt;
        }),
      ).toThrow();
      expect(callingOpen).toBe(true);
      expect(opening().admission).toBe("opened");
      expect(opening().isCurrent()).toBe(false);
      expect((await opening().detached).session).toBe(opening().identity);
      expect(returnedCount).toBe(1);

      let settled = false;
      const observed = opening().retired.then(() => {
        settled = true;
      });

      await Promise.resolve();

      expect(settled).toBe(false);
      returned.resolve();
      await observed;
    } finally {
      returned.resolve();
      await graph.retire();
    }
  });

  it("refuses a terminal sample when authored equality resets its graph", async () => {
    const backend = testBackend();
    const controller = new AbortController();
    let startReset = false;
    let reset: Promise<void> | undefined;
    const stream = createStream({
      name: "terminal-reset",
      key: () => "terminal-reset/one",
      open: backend.stream<void, string>("terminal-reset"),
      equals(before: string, after: string): boolean {
        if (startReset) {
          startReset = false;
          reset = graph.reset();
          void reset.catch(() => undefined);
        }

        return Object.is(before, after);
      },
    });
    const graph = createGraph({
      contract: defineContract({ namespace: "terminal-reset", operations: { stream } }),
    });
    const store = acquireTerminalStream(graph, stream, graph.api.stream, undefined, {
      abortSignal: controller.signal,
    });
    const opening = readOrdinaryStreamOpening(store);

    try {
      if (opening?.readTerminal === undefined) throw new Error("Missing registered terminal read");

      store.set("warm");
      expect(store.value.get()).toBe("warm");
      store.set("retiring");
      startReset = true;
      controller.abort();
      expect(reset).toBeDefined();
      expect(opening.readTerminal()).toEqual({ kind: "changed" });
      expect(opening.readDetachment?.()?.status).toBe("closed");
      expect(opening.readDetachment?.()).toBe(await opening.detached);
      await reset;
    } finally {
      controller.abort();
      await graph.retire();
    }
  });

  it("closes the selected projection on reset without following the replacement", async () => {
    const backend = testBackend();
    const stream = numberStream(backend, "projection-reset");
    const graph = createGraph({
      contract: defineContract({ namespace: "projection-test", operations: { stream } }),
    });
    const original = acquireTerminalStream(graph, stream, graph.api.stream, undefined);
    const projection = project(original, { kind: "accumulate", max: 4 });
    const stop = watch(original.status, () => undefined);

    try {
      backend.emit("projection-reset", 1);
      await flush();
      expect(projection.value.get()).toEqual([1]);
      await graph.reset();
      expect(backend.calls).toHaveLength(2);
      expect(projection.status.get()).toBe("closed");
      expect(projection.value.get()).toEqual([]);
      backend.emit("projection-reset", 2);
      await flush();
      expect(original.value.get()).toBe(2);
      expect(projection.value.get()).toEqual([]);
      expect(projection.status.get()).toBe("closed");
    } finally {
      stop();
      projection.close();
      await graph.retire();
    }
  });

  it("uses the failed original opening for a late projection after a successor opens", async () => {
    const backend = testBackend();
    const stream = numberStream(backend, "projection-failed");
    const graph = createGraph({
      contract: defineContract({ namespace: "projection-test", operations: { stream } }),
    });
    const original = acquireTerminalStream(graph, stream, graph.api.stream, undefined);
    const opening = readOrdinaryStreamOpening(original);
    const failure = new Error("original stream failed");

    try {
      backend.end("projection-failed", failure);
      await flush();
      expect(opening?.readDetachment?.()?.status).toBe("failed");
      expect(opening?.readDetachment?.()?.reason).toBe(failure);
      const successor = acquireTerminalStream(graph, stream, graph.api.stream, undefined);
      const late = project(original, { kind: "accumulate", max: 4 });

      expect(backend.calls).toHaveLength(2);
      expect(successor.status.get()).toBe("opening");
      expect(late.status.get()).toBe("failed");
      expect(late.error.get()).toBe(failure);
      expect(late.value.get()).toEqual([]);
      backend.emit("projection-failed", 2);
      await flush();
      expect(successor.value.get()).toBe(2);
      expect(late.status.get()).toBe("failed");
      expect(late.error.get()).toBe(failure);
      expect(late.value.get()).toEqual([]);
      late.close();
    } finally {
      await graph.retire();
    }
  });

  it("retains a cold terminal sample while a same-key successor publishes", async () => {
    const controller = new AbortController();
    const next = Promise.withResolvers<IteratorResult<string | undefined>>();
    const release = Promise.withResolvers<void>();
    let opens = 0;
    const stream = createStream({
      name: "terminal-sample",
      key: () => "terminal-sample/one",
      open: (_input: void, { abortSignal }): AsyncIterable<string | undefined> => {
        opens += 1;
        const first = abortSignal !== undefined && opens === 1;

        return {
          [Symbol.asyncIterator]: () => ({
            next: () => (first ? next.promise : Promise.resolve({ done: true, value: undefined })),
            async return() {
              if (first) {
                await release.promise;
                next.resolve({ done: true, value: undefined });
              }

              return { done: true, value: undefined };
            },
          }),
        };
      },
    });
    const contract = defineContract({ namespace: "terminal", operations: { stream } });
    const graph = createGraph({ contract });
    const foreign = createGraph({ contract });
    const member = graph.api.stream;

    try {
      expect(() => acquireTerminalStream(graph, stream, foreign.api.stream, undefined)).toThrow(
        "Terminal capture requires the genuine registered stream member",
      );
      expect(opens).toBe(0);
    } finally {
      await foreign.retire();
    }

    let issued: OrdinaryStreamOpening | undefined;
    const original = acquireTerminalStream(
      graph,
      stream,
      member,
      undefined,
      { abortSignal: controller.signal },
      (receipt) => {
        issued = receipt;
      },
    );
    const opening = readOrdinaryStreamOpening(original);

    try {
      if (opening?.readTerminal === undefined) throw new Error("Missing registered terminal read");

      expect(issued).toBe(opening);
      let joinedReceipt: OrdinaryStreamOpening | undefined;
      const joined = acquireTerminalStream(
        graph,
        stream,
        member,
        undefined,
        undefined,
        (receipt) => {
          joinedReceipt = receipt;
        },
      );
      const joinedRead = readOrdinaryStreamOpening(joined);

      if (joinedRead === undefined) throw new Error("Missing joined opening");

      expect(joinedReceipt).toBe(joinedRead);
      expect(joinedRead.admission).toBe("joined");
      expect(joinedRead.identity).toBe(opening.identity);
      expect(joinedRead.abortSignal).toBe(opening.abortSignal);
      expect(joinedRead.detached).toBe(opening.detached);
      expect(joinedRead.retired).toBe(opening.retired);
      expect(() =>
        acquireTerminalStream(graph, stream, member, undefined, undefined, () => {
          throw new Error("join observer refused");
        }),
      ).toThrow("join observer refused");
      expect(opening.isCurrent()).toBe(true);
      expect(opens).toBe(1);

      original.set(undefined);
      expect(opening.readTerminal()).toBeUndefined();
      controller.abort(new Error("original channel closed"));
      const sample = opening.readTerminal();
      const report = opening.readDetachment?.();

      expect(report?.session).toBe(opening.identity);
      expect(report?.status).toBe("closed");

      expect(sample).toEqual({
        kind: "sample",
        available: true,
        value: undefined,
      });
      const successor = acquireTerminalStream(graph, stream, member, undefined);
      const late = project(original, { kind: "accumulate", max: 4 });
      const successorProjection = project(successor, { kind: "accumulate", max: 4 });

      successor.set("successor");
      expect(late.value.get()).toEqual([]);
      expect(late.status.get()).toBe("closed");
      expect(late.error.get()).toBeUndefined();
      expect(successorProjection.status.get()).toBe("open");
      late.close();
      successorProjection.close();
      expect(opens).toBe(2);
      expect(successor.value.get()).toBe("successor");
      expect(original.value.get()).toBe("successor");
      expect(opening.readTerminal()).toBe(sample);
    } finally {
      controller.abort();
      release.resolve();
      await opening?.retired;
      await graph.retire();
    }
  });

  it("detaches the selected ordinary opening before its original iterator retires", async () => {
    const nextStarted = Promise.withResolvers<void>();
    const next = Promise.withResolvers<IteratorResult<number>>();
    const returnStarted = Promise.withResolvers<void>();
    const releaseReturn = Promise.withResolvers<void>();
    const controller = new AbortController();
    const reason = new Error("close original opening");
    const stream = createStream({
      name: "held-return",
      key: () => "held-return/one",
      open: (_input: void): AsyncIterable<number> => ({
        [Symbol.asyncIterator]: () => ({
          next() {
            nextStarted.resolve();
            return next.promise;
          },
          async return() {
            returnStarted.resolve();
            await releaseReturn.promise;
            next.resolve({ done: true, value: undefined });
            return { done: true, value: undefined };
          },
        }),
      }),
    });
    const graph = createGraph({
      contract: defineContract({ namespace: "retirement", operations: { stream } }),
    });
    const store = graph.api.stream(undefined, { abortSignal: controller.signal });
    const opening = readOrdinaryStreamOpening(store);
    const joined = readOrdinaryStreamOpening(graph.api.stream(undefined));
    let retired = false;

    try {
      if (opening === undefined || joined === undefined)
        throw new Error("Missing registered opening");

      expect(opening.admission).toBe("opened");
      expect(joined.admission).toBe("joined");
      expect(joined.detached).toBe(opening.detached);
      expect(joined.retired).toBe(opening.retired);
      expect(opening.isCurrent()).toBe(true);
      void opening.retired.then(
        () => {
          retired = true;
        },
        () => undefined,
      );
      await nextStarted.promise;

      controller.abort(reason);
      await returnStarted.promise;
      const detached = await opening.detached;

      expect(detached.session).toBe(opening.identity);
      expect(detached.status).toBe("closed");
      expect(detached.reason).toBe(reason);
      expect(opening.isCurrent()).toBe(false);
      expect(retired).toBe(false);
    } finally {
      controller.abort(reason);
      releaseReturn.resolve();
      await opening?.retired;
      await graph.retire();
    }

    expect(retired).toBe(true);
  });

  for (const phase of ["open", "iterator"] as const) {
    it(`retires a stream cancelled during ${phase} and admits a later session`, async () => {
      const backend = testBackend();
      const openSuccessor = backend.stream<void, number>("cancel-setup.successor");
      const reason = new Error(`cancel during ${phase}`);
      let opens = 0;
      let acquisitions = 0;
      let nextCalls = 0;
      let returns = 0;
      let firstSignal: AbortSignal | undefined;
      const stream = createStream({
        name: "cancel-setup",
        key: () => "cancel-setup/one",
        open: (input: void, options): AsyncIterable<number> => {
          opens += 1;
          if (opens > 1) return openSuccessor(input, options);
          firstSignal = options.abortSignal;
          if (phase === "open") graph.cancelPending(reason);
          return {
            [Symbol.asyncIterator]() {
              acquisitions += 1;
              if (phase === "iterator") graph.cancelPending(reason);
              return {
                next: () => {
                  nextCalls += 1;
                  return Promise.resolve({ done: false as const, value: 99 });
                },
                return: () => {
                  returns += 1;
                  return Promise.resolve({ done: true as const, value: undefined });
                },
              };
            },
          };
        },
      });
      const graph = createGraph({
        contract: defineContract({ namespace: "cancel-setup", operations: { stream } }),
      });

      try {
        const cancelled = graph.api.stream(undefined, { initial: 7 });

        expect(firstSignal!.reason).toBe(reason);
        expect(cancelled.status.get()).toBe("closed");
        expect(cancelled.pending.get()).toBe(false);
        expect(cancelled.value.get()).toBe(7);
        expect(acquisitions).toBe(phase === "open" ? 0 : 1);
        expect(returns).toBe(phase === "open" ? 0 : 1);
        expect(nextCalls).toBe(0);
        const successor = graph.api.stream(undefined);
        const received = Promise.withResolvers<void>();
        const stop = subscribe(successor.value, (value) => {
          if (value === 8) received.resolve();
        });

        try {
          backend.emit("cancel-setup.successor", 8);
          await received.promise;
        } finally {
          stop();
        }

        expect(successor.value.get()).toBe(8);
        expect(successor.status.get()).toBe("live");
        expect(backend.calls[0]!.aborted).toBe(false);
        expect(nextCalls).toBe(0);
        expect(opens).toBe(2);
        expect(graph.resetVersion.get()).toBe(0);
      } finally {
        graph.dispose();
      }
    });
  }

  it("keeps a same-epoch successor failure when old iterator cleanup reopens and closes the source", () => {
    const failure = new Error("successor cannot open");
    const signals: AbortSignal[] = [];
    let opens = 0;
    let returns = 0;
    const stream = createStream({
      name: "cancel-successor",
      key: () => "cancel-successor/one",
      open: (_input: void, options): AsyncIterable<number> => {
        opens += 1;
        signals.push(options.abortSignal);
        if (opens === 2) throw failure;
        return {
          [Symbol.asyncIterator]() {
            return {
              next: () => new Promise<IteratorResult<number>>(() => undefined),
              return: () => {
                returns += 1;
                graph.api.stream(undefined);
                return Promise.resolve({ done: true as const, value: undefined });
              },
            };
          },
        };
      },
    });
    const graph = createGraph({
      contract: defineContract({ namespace: "cancel-successor", operations: { stream } }),
    });

    try {
      const store = graph.api.stream(undefined, { initial: 4 });
      const reason = new Error("cancel old source");

      graph.cancelPending(reason);
      expect(opens).toBe(2);
      expect(returns).toBe(1);
      expect(signals[0]!.reason).toBe(reason);
      expect(signals[1]!.aborted).toBe(true);
      expect(store.status.get()).toBe("failed");
      expect(store.error.get()).toBe(failure);
      expect(store.value.get()).toBe(4);
      expect(graph.resetVersion.get()).toBe(0);
      graph.cancelPending();
      expect(returns).toBe(1);
      expect(store.status.get()).toBe("failed");
      expect(store.error.get()).toBe(failure);
    } finally {
      graph.dispose();
    }
  });

  it("accepts a later explicit snapshot policy after an opener omitted it", () => {
    const backend = testBackend();
    const stream = numberStream(backend, "snapshot-policy");
    const graph = streamGraph(stream);
    const api = graph.api as unknown as {
      readonly stream: (input: void, options?: ValueOptions<number>) => StreamStore<number>;
    };

    api.stream(undefined, { initial: 1 });
    expect(() => api.stream(undefined, { snapshot: false })).not.toThrow();
    expect(snapshot(graph).entries).not.toHaveProperty("snapshot-policy/one");
    graph.dispose();
  });

  it("opens on the member call, shares one source, and writes every emission", async () => {
    const backend = testBackend();
    const stream = numberStream(backend);
    const graph = streamGraph(stream);

    const first = streamMember<number>(graph);

    expect(backend.calls).toHaveLength(1);
    expect(first.status.get()).toBe("opening");
    expect(first.pending.get()).toBe(true);
    expect(first.value.get()).toBeUndefined();

    // Reads do not open a second source. A second member call gets a new
    // StreamStore view over the same keyed Store and stream lifecycle.
    first.value.get();
    const second = streamMember<number>(graph);

    expect(backend.calls).toHaveLength(1);
    expect(second.value).toBe(first.value);
    expect(second.status.get()).toBe("opening");

    backend.emit("numbers", 1);
    await flush();
    expect(first.value.get()).toBe(1);
    expect(second.value.get()).toBe(1);
    expect(first.pending.get()).toBe(false);
    expect(first.status.get()).toBe("live");

    backend.emit("numbers", 2);
    await flush();
    expect(first.value.get()).toBe(2);
    expect(second.value.get()).toBe(2);
    graph.dispose();
  });

  it("marks a committed stream stale on a gap, ignores an initial gap, and recovers on emission", async () => {
    const backend = testBackend();
    const stream = numberStream(backend, "gaps");
    const graph = streamGraph(stream);
    const store = streamMember<number>(graph);

    backend.gap("gaps");
    await flush();
    expect(store.status.get()).toBe("opening");
    expect(store.pending.get()).toBe(true);

    backend.emit("gaps", 4);
    await flush();
    backend.gap("gaps");
    await flush();
    expect(store.status.get()).toBe("stale");
    expect(store.pending.get()).toBe(false);

    backend.gap("gaps");
    await flush();
    expect(store.status.get()).toBe("stale");
    backend.emit("gaps", 5);
    await flush();
    expect(store.status.get()).toBe("live");
    expect(store.value.get()).toBe(5);
    graph.dispose();
  });

  it("closes normally, fails on iterator errors, and reopens either ended stream", async () => {
    const backend = testBackend();
    const stream = numberStream(backend, "lifecycle");
    const graph = streamGraph(stream);
    const first = streamMember<number>(graph);

    backend.emit("lifecycle", 1);
    await flush();
    backend.end("lifecycle");
    await flush();
    expect(first.status.get()).toBe("closed");
    expect(first.pending.get()).toBe(false);
    expect(first.value.get()).toBe(1);

    const reopened = streamMember<number>(graph);

    expect(backend.calls).toHaveLength(2);
    expect(reopened.status.get()).toBe("opening");
    expect(reopened.pending.get()).toBe(true);
    expect(reopened.value.get()).toBe(1);
    // Every StreamStore is a view over the shared stream lifecycle, including
    // a caller that retained the store from before the reopen.
    expect(first.status.get()).toBe("opening");

    const streamFailure = new Error("source failed");

    backend.end("lifecycle", streamFailure);
    await flush();
    expect(reopened.status.get()).toBe("failed");
    expect(reopened.pending.get()).toBe(false);
    expect(reopened.error.get()).toBe(streamFailure);
    const third = streamMember<number>(graph);

    expect(backend.calls).toHaveLength(3);
    expect(third.status.get()).toBe("opening");
    graph.dispose();
  });

  it("turns a synchronous open throw into a failed StreamStore", () => {
    const reason = new Error("cannot open");
    const stream = createStream({
      name: "open-throw",
      key: () => "open-throw/one",
      open: () => {
        throw reason;
      },
    });
    const graph = streamGraph(stream);
    const store = streamMember<number>(graph);

    expect(store.status.get()).toBe("failed");
    expect(store.pending.get()).toBe(false);
    expect(store.error.get()).toBe(reason);
    graph.dispose();
  });

  it("aborts an open stream on graph disposal and ignores late source activity", async () => {
    const backend = testBackend();
    const stream = numberStream(backend, "dispose");
    const graph = streamGraph(stream);
    const store = streamMember<number>(graph);
    const call = backend.calls[0]!;

    graph.dispose();
    expect(call.aborted).toBe(true);
    expect(() => store.value.get()).toThrow("disposed");
    expect(() => store.status.get()).toThrow("disposed");
    backend.emit("dispose", 99);
    await flush();
    expect(() => store.value.peek()).toThrow("disposed");
  });

  it("aborts an open stream when its unwatched store reaches collection", async () => {
    const backend = testBackend();
    const stream = numberStream(backend, "collect");
    const graph = streamGraph(stream);
    const store = streamMember<number>(graph);
    const call = backend.calls[0]!;
    const stop = watch(store.value, () => undefined);

    backend.emit("collect", 1);
    await flush();
    stop();
    jest.advanceTimersByTime(11);
    await flush();

    expect(call.aborted).toBe(true);
    expect(store.status.get()).toBe("empty");
    expect(store.value.get()).toBeUndefined();
    graph.dispose();
  });

  it("forwards the opener's reason only to its own keyed stream", async () => {
    const backend = testBackend();
    const signals = new Map<string, AbortSignal>();
    const open = backend.stream<string, number>("shared-abort");
    const stream = createStream({
      name: "shared-abort",
      key: (input: string) => input,
      open: (input, options) => {
        signals.set(input, options.abortSignal);
        return open(input, options);
      },
    });
    const graph = createGraph({
      contract: defineContract({ namespace: "stream-abort-scope", operations: { stream } }),
    });
    const opener = new AbortController();
    const joiner = new AbortController();
    const reason = new Error("the opening caller cancelled");

    try {
      const first = graph.api.stream("shared", { abortSignal: opener.signal });
      const other = graph.api.stream("other");

      graph.api.stream("shared", { abortSignal: joiner.signal });
      expect(backend.calls).toHaveLength(2);

      const sourceSignal = signals.get("shared")!;
      const otherSignal = signals.get("other")!;

      joiner.abort(new Error("the joining caller cancelled"));
      expect(sourceSignal.aborted).toBe(false);
      opener.abort(reason);
      expect(sourceSignal.aborted).toBe(true);
      expect(otherSignal.aborted).toBe(false);
      expect(sourceSignal.reason === reason).toBe(true);

      await flush();
      expect(first.status.get()).toBe("closed");
      expect(other.status.get()).toBe("opening");

      const reopened = graph.api.stream("shared");

      expect(backend.calls).toHaveLength(3);
      expect(reopened.status.get()).toBe("opening");
      expect(signals.get("shared")?.aborted).toBe(false);
    } finally {
      await graph.retire();
    }
  });

  it("does not open a source for an already-aborted opener", () => {
    const backend = testBackend();
    const stream = numberStream(backend, "pre-aborted");
    const graph = streamGraph(stream);
    const opener = new AbortController();

    opener.abort();
    const api = graph.api as unknown as {
      readonly stream: (input: void, options?: ValueOptions<number>) => StreamStore<number>;
    };

    const store = api.stream(undefined, { abortSignal: opener.signal });

    expect(backend.calls).toHaveLength(0);
    expect(store.status.get()).toBe("closed");
    graph.dispose();
  });

  it("keeps a normal owner abort quiet when the pending iterator read rejects", async () => {
    const opener = new AbortController();
    const faults: unknown[] = [];
    let rejectNext!: (reason: unknown) => void;
    const stream = createStream({
      name: "owner-abort-pending-next",
      key: () => "owner-abort-pending-next/one",
      open: () => ({
        [Symbol.asyncIterator]: () => ({
          next: () =>
            new Promise<IteratorResult<number>>((_resolve, reject) => {
              rejectNext = reject;
            }),
          return: async () => ({ done: true, value: undefined }),
        }),
      }),
    });
    const graph = createGraph({
      contract: defineContract({ namespace: "owner-abort-pending-next", operations: { stream } }),
      onUnobservedFault: (error) => faults.push(error),
    });
    const api = graph.api as unknown as {
      readonly stream: (input: void, options?: ValueOptions<number>) => StreamStore<number>;
    };
    const store = api.stream(undefined, { abortSignal: opener.signal });
    const stop = watch(store.status, () => undefined);

    opener.abort();
    rejectNext(new DOMException("The stream owner aborted.", "AbortError"));
    await flush();

    expect(store.status.get()).toBe("closed");
    expect(faults).toEqual([]);
    stop();
    graph.dispose();
  });

  it("keeps the opener signal across reset and never revives an aborted owner", async () => {
    const backend = testBackend();
    const source = backend.stream<void, number>("reset-owner");
    const signals: AbortSignal[] = [];
    const stream = createStream({
      name: "reset-owner",
      key: () => "reset-owner/one",
      open: (input: void, options) => {
        signals.push(options.abortSignal);
        return source(input, options);
      },
    });
    const graph = createGraph({
      contract: defineContract({ namespace: "reset-owner", operations: { stream } }),
    });
    const api = graph.api as unknown as {
      readonly stream: (input: void, options?: ValueOptions<number>) => StreamStore<number>;
    };
    const owner = new AbortController();
    const store = api.stream(undefined, { abortSignal: owner.signal });
    const stop = watch(store.status, () => undefined);
    const reset = graph.reset();

    expect(backend.calls).toHaveLength(2);
    expect(signals).toHaveLength(2);
    expect(backend.calls[0]!.aborted).toBe(true);
    expect(backend.calls[1]!.aborted).toBe(false);
    owner.abort();
    expect(backend.calls[1]!.aborted).toBe(true);
    await expect(reset).resolves.toBeUndefined();
    expect(store.status.get()).toBe("closed");
    stop();
    graph.dispose();

    const preAbortedBackend = testBackend();
    const preAbortedStream = numberStream(preAbortedBackend, "reset-pre-aborted-owner");
    const secondGraph = createGraph({
      contract: defineContract({
        namespace: "reset-pre-aborted-owner",
        operations: { stream: preAbortedStream },
      }),
    });
    const secondApi = secondGraph.api as unknown as {
      readonly stream: (input: void, options?: ValueOptions<number>) => StreamStore<number>;
    };
    const preAbortedOwner = new AbortController();

    preAbortedOwner.abort();
    const closed = secondApi.stream(undefined, { abortSignal: preAbortedOwner.signal });
    const stopClosed = watch(closed.status, () => undefined);

    await expect(secondGraph.reset()).resolves.toBeUndefined();
    expect(preAbortedBackend.calls).toHaveLength(0);
    expect(closed.status.get()).toBe("closed");
    stopClosed();
    secondGraph.dispose();
  });

  it("increments the keyed store generation for every stream emission", async () => {
    const backend = testBackend();
    const stream = numberStream(backend, "zero-max");
    const graph = streamGraph(stream);
    const stored = streamMember<number>(graph);
    const runtime = graphInternal.runtimeOf(stored);
    const before = runtime.generation;

    backend.emit("zero-max", 2);
    await flush();
    expect(runtime.generation).toBe(before + 1);
    stored.set(3);
    const afterWrite = runtime.generation;

    backend.emit("zero-max", 4);
    await flush();
    expect(runtime.generation).toBe(afterWrite + 1);
    graph.dispose();
  });
});
