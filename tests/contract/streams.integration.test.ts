import { afterEach, beforeEach, describe, expect, it, jest } from "bun:test";
import {
  createGraph,
  createStore,
  preparePassiveTransferClaim,
  prepareRequiredTransferCapture,
  prepareRequiredTransferAdoption,
  defineContract,
  createPositionedStream,
  createStream,
  project,
  snapshot,
  storeKey,
  subscribe,
  watch,
  withoutWrites,
  type Graph,
  type StreamDefinition,
  type StreamStore,
  type ValueOptions,
  type RequiredTransferCodec,
} from "../../src/index.ts";
import { createStreamScope } from "../../src/contract/index.ts";
import { testBackend, type TestBackend } from "../../src/testing.ts";
import { __internal as graphInternal } from "../../src/contract/engine.ts";
import {
  acquireTerminalStream,
  pendingScopedStreamClaim,
} from "../../src/contract/passive-query.ts";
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
  const codec: RequiredTransferCodec = {
    encodeValue(value) {
      return value === undefined ? { absentValue: true } : Number(value);
    },
    decodeValue(value) {
      return typeof value === "object" && value !== null ? undefined : value;
    },
    encodeFailure() {
      throw new Error("Unexpected failure");
    },
    decodeFailure() {
      throw new Error("Unexpected failure");
    },
  };

  it("captures named scoped addresses without preparing a Stream session", async () => {
    const backend = testBackend();
    let keys = 0;
    const stream = createStream({
      name: "stream-address",
      key: () => {
        keys++;
        return "room";
      },
      open: backend.stream<void, number | undefined>("stream-address"),
    });
    const contract = defineContract({ namespace: "stream-address", operations: { stream } });
    const server = createGraph({ contract });
    const receiver = createGraph({ contract });
    const supportScope = createStreamScope(server);
    const salesScope = createStreamScope(server);
    const receiverSupportScope = createStreamScope(receiver);
    const receiverSalesScope = createStreamScope(receiver);
    const support = supportScope.bind(stream, server.api.stream);
    const sales = salesScope.bind(stream, server.api.stream);
    const receiverSupport = receiverSupportScope.bind(stream, receiver.api.stream);
    const receiverSales = receiverSalesScope.bind(stream, receiver.api.stream);
    const references = [
      { binding: support, reference: "support", keys: ["room"] },
      { binding: sales, reference: "sales", keys: ["room"] },
    ];
    const capture = () =>
      prepareRequiredTransferCapture({
        graphs: [server],
        roots: [],
        streamBindings: references,
        codec,
      });

    try {
      const legacy = prepareRequiredTransferCapture({ graphs: [server], roots: [], codec });

      expect(legacy.image.version).toBe(1);
      expect(legacy.image.scopedStreams).toBeUndefined();
      legacy.discard();

      const empty = capture();

      expect(empty.image.version).toBe(3);
      expect(empty.image.scopedStreams).toHaveLength(2);
      expect(empty.image.scopedStreams?.map((row) => row.address)).toEqual([
        { kind: "stream-binding", reference: "support", key: "room" },
        { kind: "stream-binding", reference: "sales", key: "room" },
      ]);
      expect(empty.image.scopedStreams?.every((row) => !row.hasValue)).toBe(true);
      expect(keys).toBe(0);
      expect(backend.calls).toHaveLength(0);
      empty.discard();

      expect(() =>
        prepareRequiredTransferCapture({
          graphs: [receiver],
          roots: [],
          streamBindings: references,
          codec,
        }),
      ).toThrow(TypeError);
      expect(() =>
        prepareRequiredTransferCapture({
          graphs: [server],
          roots: [],
          streamBindings: [{ binding: support, reference: "support", keys: ["room", "room"] }],
          codec,
        }),
      ).toThrow(TypeError);

      const beforeTemporary = capture();
      const onlySales = prepareRequiredTransferCapture({
        graphs: [server],
        roots: [],
        streamBindings: [{ binding: sales, reference: "sales", keys: ["room"] }],
        codec,
      });
      const temporary = support.prepareAdoption("room");

      temporary.discard();
      await temporary.retired;
      const replacement = capture();

      expect(beforeTemporary.seal()).toBeUndefined();
      beforeTemporary.discard();
      beforeTemporary.discard();

      const otherKey = support.prepareAdoption("other");

      try {
        const salesCommit = onlySales.seal()!;

        salesCommit.publish();
        salesCommit.notifications.deliver();
        const fresh = replacement.seal()!;

        fresh.publish();
        fresh.notifications.deliver();
        expect(replacement.image.scopedStreams?.every((row) => !row.hasValue)).toBe(true);
        expect(keys).toBe(0);
        expect(backend.calls).toHaveLength(0);
      } finally {
        otherKey.discard();
        await otherKey.retired;
        onlySales.discard();
        replacement.discard();
      }

      const beforeReservation = capture();
      const left = support.prepareAdoption("room");
      const right = sales.prepareAdoption("room");

      expect(beforeReservation.seal()).toBeUndefined();
      beforeReservation.discard();
      expect(capture).toThrow(TypeError);

      const seed = graphInternal
        .preparePassiveTransferPublication(
          [left, right],
          [],
          [],
          [],
          [
            { claim: left, value: undefined, generation: 1, landingAt: Date.now() },
            { claim: right, value: 8, generation: 1, landingAt: Date.now() },
          ],
        )
        .seal()!;

      seed.publish();
      seed.notify();
      await Promise.all([left.retired, right.retired]);

      const stale = capture();

      right.store.set(8);
      expect(stale.seal()).toBeUndefined();
      stale.discard();
      const selected = capture();
      const commit = selected.seal()!;

      commit.publish();
      commit.notifications.deliver();
      const rows = selected.image.scopedStreams!;
      const supportRow = rows.find((row) => row.address.reference === "support")!;
      const salesRow = rows.find((row) => row.address.reference === "sales")!;

      expect(supportRow.slot).not.toBe(salesRow.slot);
      expect(supportRow.hasValue).toBe(true);
      expect(supportRow.value).toEqual({ absentValue: true });
      expect(salesRow.value).toBe(8);

      const receiverLeft = receiverSupport.prepareAdoption("room");
      const receiverRight = receiverSales.prepareAdoption("room");

      try {
        const adoption = prepareRequiredTransferAdoption(selected.image, {
          graphs: [receiver],
          sources: [
            { slot: supportRow.slot, claim: receiverLeft },
            { slot: salesRow.slot, claim: receiverRight },
          ],
          streamBindings: [
            { binding: receiverSupport, reference: "support" },
            { binding: receiverSales, reference: "sales" },
          ],
          reactive: [],
          mappedStateWrites: [],
          codec,
        });
        const restored = adoption.seal()!;

        restored.publish();
        restored.notifications.deliver();
        await adoption.retired;
        expect(receiverLeft.store.available.get()).toBe(true);
        expect(receiverLeft.store.value.get()).toBeUndefined();
        expect(receiverRight.store.available.get()).toBe(true);
        expect(receiverRight.store.value.get()).toBe(8);

        const beforeReset = capture();

        await server.reset();
        expect(beforeReset.seal()).toBeUndefined();
        beforeReset.discard();
        await salesScope.retire();
        expect(capture).toThrow(TypeError);
        expect(keys).toBe(0);
        expect(backend.calls).toHaveLength(0);
      } finally {
        receiverLeft.discard();
        receiverRight.discard();
      }
    } finally {
      await Promise.all([
        supportScope.retire(),
        salesScope.retire(),
        receiverSupportScope.retire(),
        receiverSalesScope.retire(),
      ]);
      await Promise.all([server.retire(), receiver.retire()]);
    }
  });

  it("captures the last scoped value after completion while the iterator is returning", async () => {
    const cleanup = Promise.withResolvers<IteratorResult<number>>();
    let keys = 0;
    let opens = 0;
    let returns = 0;
    const stream = createStream({
      name: "completed-room",
      key: () => {
        keys++;
        return "room/7";
      },
      open(_input: void): AsyncIterable<number> {
        opens++;
        const values = [7][Symbol.iterator]();

        return {
          [Symbol.asyncIterator]: () => ({
            next: () => Promise.resolve(values.next()),
            return() {
              returns++;
              return cleanup.promise;
            },
          }),
        };
      },
    });
    const graph = createGraph({
      contract: defineContract({ namespace: "completed-room", operations: { stream } }),
    });
    const scope = createStreamScope(graph);
    const binding = scope.bind(stream, graph.api.stream);
    const session = binding.prepare(undefined);

    try {
      session.activate();
      expect((await session.detached).status).toBe("closed");
      expect(session.store.value.get()).toBe(7);
      expect(returns).toBe(1);
      jest.setSystemTime(40);
      const capture = prepareRequiredTransferCapture({
        graphs: [graph],
        roots: [],
        streamBindings: [{ binding, reference: "support", keys: ["room/7"] }],
        codec,
      });

      try {
        const commit = capture.seal()!;

        commit.publish();
        commit.notifications.deliver();
        expect(capture.image.scopedStreams).toHaveLength(1);
        expect(capture.image.scopedStreams?.[0]).toMatchObject({
          address: { kind: "stream-binding", reference: "support", key: "room/7" },
          hasValue: true,
          value: 7,
          age: 40,
        });
        expect(keys).toBe(1);
        expect(opens).toBe(1);
        expect(await Promise.race([session.retired, Promise.resolve("pending")])).toBe("pending");
      } finally {
        capture.discard();
      }

      cleanup.resolve({ done: true, value: undefined });
      await session.retired;
      expect(returns).toBe(1);
    } finally {
      cleanup.resolve({ done: true, value: undefined });
      await scope.retire();
      await graph.retire();
    }
  });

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

  it("keeps the scoped close reason when the provider then throws during opening", async () => {
    const backend = testBackend();
    const sibling = numberStream(backend, "sibling");
    const failure = new Error("provider after close");
    const faults: unknown[] = [];
    let close!: () => void;
    const stream = createStream({
      name: "close-in-open",
      key: () => "one",
      open(_input: void): AsyncIterable<number> {
        close();
        throw failure;
      },
    });
    const graph = createGraph({
      contract: defineContract({ namespace: "close-in-open", operations: { stream, sibling } }),
      onUnobservedFault: (error) => faults.push(error),
    });
    const scope = createStreamScope(graph);
    const otherScope = createStreamScope(graph);
    const first = scope.bind(stream, graph.api.stream).prepare(undefined);
    const other = otherScope.bind(sibling, graph.api.sibling).prepare(undefined);
    const delivered = Promise.withResolvers<number>();
    const stop = subscribe(other.store, (value) => delivered.resolve(value));

    close = () => first.close("closed by provider");

    try {
      other.activate();
      first.activate();
      const terminal = await first.detached;

      expect(terminal.status).toBe("closed");
      expect(terminal.reason).toBe("closed by provider");
      await expect(first.retired).rejects.toBe(failure);
      await expect(scope.retire()).rejects.toBe(failure);
      backend.emit("sibling", 17);
      expect(await Promise.race([delivered.promise, other.detached])).toBe(17);
      expect(other.isCurrent()).toBe(true);
      backend.end("sibling");
      await other.retired;
      await otherScope.retire();
      await expect(graph.retire()).rejects.toBe(failure);
      expect(faults).toHaveLength(1);
      expect(faults[0]).toBe(failure);
    } finally {
      stop();
      backend.end("sibling");
      await Promise.allSettled([scope.retire(), otherScope.retire(), graph.retire()]);
    }
  });

  it("joins the original iterator returned after a scoped opening closes itself", async () => {
    const cleanup = Promise.withResolvers<IteratorResult<number>>();
    let stop!: () => void;
    let pulls = 0;
    let returns = 0;
    const iterator: AsyncIterator<number> = {
      next() {
        pulls++;
        return Promise.resolve({ done: true, value: undefined });
      },
      return() {
        expect(this).toBe(iterator);
        returns++;
        return cleanup.promise;
      },
    };
    const stream = createStream({
      name: "late-iterator",
      key: () => "same",
      open(_input: void): AsyncIterable<number> {
        stop();
        return { [Symbol.asyncIterator]: () => iterator };
      },
    });
    const graph = createGraph({
      contract: defineContract({ namespace: "late-iterator", operations: { stream } }),
    });
    const scope = createStreamScope(graph);
    const binding = scope.bind(stream, graph.api.stream);
    const session = binding.prepare(undefined);

    stop = () => {
      expect(() => binding.prepareAdoption("same")).toThrow("stable committed Stream");
      session.close("closed in open");
      expect(() => binding.prepare(undefined)).toThrow("completing detachment");
    };

    try {
      session.store.set(7);
      const replacement = session.detached.then(() => binding.prepare(undefined));

      void replacement.catch(() => undefined);
      session.activate();
      const successor = await replacement;

      expect((await session.detached).reason).toBe("closed in open");
      expect(successor.isCurrent()).toBe(true);
      expect(successor.store.available.get()).toBe(false);
      expect(session.store.value.get()).toBe(7);
      expect(returns).toBe(1);
      expect(pulls).toBe(0);
      let retired = false;
      const completion = session.retired.then(() => {
        retired = true;
      });

      await flush();
      expect(retired).toBe(false);
      cleanup.resolve({ done: true, value: undefined });
      await completion;
      expect(retired).toBe(true);
      expect(returns).toBe(1);
      expect(successor.isCurrent()).toBe(true);
    } finally {
      cleanup.resolve({ done: true, value: undefined });
      await scope.retire();
      await graph.retire();
    }
  });

  it("waits for the read that closed its own session and retains its iterator cleanup failure", async () => {
    const backend = testBackend();
    const pending = Promise.withResolvers<IteratorResult<number>>();
    const cleanup = Promise.withResolvers<IteratorResult<number>>();
    const failure = new Error("iterator cleanup failed");
    let close!: () => void;
    let returns = 0;
    const stream = createStream({
      name: "close-inside-next",
      key: () => "same",
      open(_input: void): AsyncIterable<number> {
        return {
          [Symbol.asyncIterator]() {
            return {
              next() {
                close();
                return pending.promise;
              },
              return() {
                returns++;
                return cleanup.promise;
              },
            };
          },
        };
      },
    });
    const sibling = numberStream(backend, "still-open");
    const graph = createGraph({
      contract: defineContract({ namespace: "close-inside-next", operations: { stream, sibling } }),
    });
    const scope = createStreamScope(graph);
    const otherScope = createStreamScope(graph);
    const first = scope.bind(stream, graph.api.stream).prepare(undefined);
    const other = otherScope.bind(sibling, graph.api.sibling).prepare(undefined);
    const delivered = Promise.withResolvers<number>();
    const values: number[] = [];
    const stop = subscribe(other.store, (value) => {
      values.push(value);
      delivered.resolve(value);
    });

    close = () => first.close("during read");

    try {
      other.activate();
      first.activate();
      const detached = await first.detached;

      expect(detached.status).toBe("closed");
      expect(detached.reason).toBe("during read");
      expect(returns).toBe(1);
      const retirement = scope.retire();
      const settled: string[] = [];

      const observe = (name: string, completion: Promise<void>) => {
        void completion.then(
          () => settled.push(name),
          () => settled.push(name),
        );
      };

      observe("session", first.retired);
      observe("scope", retirement);
      cleanup.reject(failure);
      backend.emit("still-open", 17);
      expect(await Promise.race([delivered.promise, other.detached])).toBe(17);
      expect(other.isCurrent()).toBe(true);
      expect(other.store.value.get()).toBe(17);
      const graphRetirement = graph.retire();

      observe("graph", graphRetirement);
      await other.retired;
      await otherScope.retire();
      expect(values).toStrictEqual([17]);
      expect(settled).toStrictEqual([]);
      pending.resolve({ done: false, value: 99 });
      await expect(first.retired).rejects.toBe(failure);
      await expect(retirement).rejects.toBe(failure);
      await expect(graphRetirement).rejects.toBe(failure);
      expect(returns).toBe(1);
    } finally {
      stop();
      pending.resolve({ done: true, value: undefined });
      cleanup.resolve({ done: true, value: undefined });
      backend.end("still-open");
      await Promise.allSettled([scope.retire(), otherScope.retire(), graph.retire()]);
    }
  });

  it("leaves scoped activation, updates, close and retirement retryable after a refused write", async () => {
    const backend = testBackend();
    const stream = numberStream(backend, "guarded");
    const graph = createGraph({
      contract: defineContract({ namespace: "guarded", operations: { stream } }),
    });
    const scope = createStreamScope(graph);
    const binding = scope.bind(stream, graph.api.stream);
    const session = binding.prepare(undefined);
    let updates = 0;

    try {
      expect(() => withoutWrites(() => session.activate())).toThrow("write-forbidden");
      expect(backend.calls).toHaveLength(0);
      expect(session.isCurrent()).toBe(true);
      const ordinary = graph.api.stream();

      session.activate();
      expect(backend.calls).toHaveLength(2);

      session.store.set(6);
      expect(() =>
        withoutWrites(() =>
          session.store.update(() => {
            updates++;
            return 7;
          }),
        ),
      ).toThrow("write-forbidden");
      expect(updates).toBe(0);
      expect(() => withoutWrites(() => session.close())).toThrow("write-forbidden");
      expect(() => withoutWrites(() => scope.retire())).toThrow("write-forbidden");
      expect(() => withoutWrites(() => graph.cancelPending())).toThrow("write-forbidden");
      expect(() => withoutWrites(() => graph.dispose())).toThrow("write-forbidden");
      expect(graph.active).toBe(true);
      expect(backend.calls[0]!.aborted).toBe(false);
      expect(ordinary.status.get()).toBe("opening");
      expect(scope.active.get()).toBe(true);
      expect(binding.prepare(undefined)).toBe(session);
      expect(session.abortSignal.aborted).toBe(false);
      expect(session.store.value.get()).toBe(6);

      session.store.update((value) => (value ?? 0) + 1);
      session.close("finished");
      expect((await session.detached).reason).toBe("finished");
      await session.retired;
      expect(session.store.value.get()).toBe(7);
      withoutWrites(() => session.close());

      const retained = binding.prepareAdoption(session.store.key);

      expect(() => withoutWrites(() => binding.prepare(undefined))).toThrow("write-forbidden");
      expect(pendingScopedStreamClaim(retained)!.current()).toBe(true);
      retained.discard();
      await retained.retired;
      const retirement = scope.retire();

      expect(scope.active.get()).toBe(false);
      expect(withoutWrites(() => scope.retire())).toBe(retirement);
      await retirement;
      expect(graph.active).toBe(true);
      expect(backend.calls[0]!.aborted).toBe(false);
      graph.cancelPending();
      expect(backend.calls[0]!.aborted).toBe(true);
    } finally {
      try {
        await scope.retire();
      } finally {
        await graph.retire();
      }
    }
  });

  it("keeps a scoped Stream and its projection running after a subscriber throws", async () => {
    const backend = testBackend();
    const stream = numberStream(backend, "scoped-observer");
    const faults: unknown[] = [];
    const graph = createGraph({
      contract: defineContract({ namespace: "scoped-observer", operations: { stream } }),
      onUnobservedFault: (error) => faults.push(error),
    });
    const scope = createStreamScope(graph);
    const session = scope.bind(stream, graph.api.stream).prepare(undefined);
    const directFailure = new Error("direct write subscriber");
    const observerFailure = new Error("source value subscriber");
    const sourceFailure = new Error("provider failed");
    const seen: number[] = [];
    const stop = subscribe(session.store, (value) => {
      seen.push(value);
      if (value === 0) throw directFailure;
      if (value === 1) throw observerFailure;
    });

    try {
      session.activate();
      expect(() => session.store.set(0)).toThrow(directFailure);
      expect(session.store.value.get()).toBe(0);
      expect(faults).toStrictEqual([]);
      const projection = project(session.store, { kind: "accumulate", max: 4 });

      try {
        backend.emit("scoped-observer", 1);
        backend.emit("scoped-observer", 2);
        backend.end("scoped-observer", sourceFailure);
        const terminal = await session.detached;

        expect(faults).toHaveLength(1);
        expect(faults[0]).toBe(observerFailure);
        expect(seen).toStrictEqual([0, 1, 2]);
        expect(projection.value.get()).toStrictEqual([1, 2]);
        expect(terminal.status).toBe("failed");
        expect(terminal.reason).toBe(sourceFailure);
        expect(session.store.error.get()).toBe(sourceFailure);
        expect(session.store.value.get()).toBe(2);
        expect(backend.calls).toHaveLength(1);
        await session.retired;
      } finally {
        projection.close();
      }
    } finally {
      stop();
      await scope.retire();
      await graph.retire();
    }
  });

  for (const delivery of ["value", "live status"] as const) {
    const name =
      delivery === "value"
        ? "reports a subscriber error after the subscriber has closed its session"
        : "reports a live status subscriber error after the subscriber has closed its session";

    it(name, async () => {
      const backend = testBackend();
      const stream = numberStream(backend, "close-on-value");
      const faults: unknown[] = [];
      const graph = createGraph({
        contract: defineContract({ namespace: "close-on-value", operations: { stream } }),
        onUnobservedFault: (error) => faults.push(error),
      });
      const scope = createStreamScope(graph);
      const session = scope.bind(stream, graph.api.stream).prepare(undefined);
      const failure = new Error("after close");
      const closeAndThrow = (): void => {
        stop();
        session.close("received");
        throw failure;
      };
      const stop =
        delivery === "value"
          ? subscribe(session.store, closeAndThrow)
          : subscribe(session.store.status, (status) => {
              if (status === "live") closeAndThrow();
            });

      try {
        session.activate();
        backend.emit("close-on-value", 7);
        backend.end("close-on-value");
        const terminal = await session.detached;

        await session.retired;
        expect(terminal.status).toBe("closed");
        expect(terminal.reason).toBe("received");
        expect(session.store.value.get()).toBe(7);
        expect(faults).toHaveLength(1);
        expect(faults[0]).toBe(failure);
      } finally {
        stop();
        await scope.retire();
        await graph.retire();
      }
    });
  }

  it("keeps equal events and old views on the session that received them", async () => {
    const backend = testBackend();
    const stream = numberStream(backend, "scoped-events");
    const graph = createGraph({
      contract: defineContract({ namespace: "scoped-events", operations: { stream } }),
    });
    const scope = createStreamScope(graph);
    const binding = scope.bind(stream, graph.api.stream);
    const raw = graph.at("scoped-events/one");

    raw.set(41);
    const first = binding.prepare(undefined);

    expect(backend.calls).toHaveLength(0);
    first.activate();
    first.activate();
    const projection = project(first.store, { kind: "accumulate", max: 4 });

    try {
      expect(binding.prepare(undefined)).toBe(first);
      expect(backend.calls).toHaveLength(1);

      for (const value of [5, 5]) {
        backend.emit("scoped-events", value);
        await flush();
      }

      expect(projection.value.get()).toStrictEqual([5, 5]);
      expect(first.store.value.get()).toBe(5);
      expect(raw.value.get()).toBe(41);
      first.close("done");
      expect((await first.detached).reason).toBe("done");
      await first.retired;
      const next = binding.prepare(undefined);

      expect(next.store.available.get()).toBe(false);
      expect(next.store.value.get()).toBeUndefined();
      next.activate();
      backend.emit("scoped-events", 8);
      await flush();
      expect(next.store.value.get()).toBe(8);
      expect(first.store.value.get()).toBe(5);
      expect(first.store.available.get()).toBe(true);
      expect(() => first.store.set(77)).toThrow();
      expect(projection.value.get()).toStrictEqual([5, 5]);
      expect(raw.value.get()).toBe(41);
    } finally {
      projection.close();
      await scope.retire();
      await graph.retire();
    }
  });

  it("restores one committed value per scoped address through its first successful preparation", async () => {
    const backend = testBackend();
    let keys = 0;
    const stream = createStream({
      name: "room",
      key: () => {
        keys++;
        return "room/7";
      },
      open: backend.stream<void, number | undefined>("room"),
    });
    const count = createStore({ name: "count", initial: 0, snapshot: true });
    const graph = createGraph({
      contract: defineContract({ namespace: "handoff", operations: { stream, count } }),
    });
    const support = createStreamScope(graph);
    const sales = createStreamScope(graph);
    const first = support.bind(stream, graph.api.stream);
    const second = sales.bind(stream, graph.api.stream);
    const ordinary = graph.at("room/7");
    const raw = preparePassiveTransferClaim(graph, graph.api.count);
    const a = first.prepareAdoption("room/7");
    const landing = (claim: typeof a | typeof raw, value: number | undefined) => ({
      claim,
      value,
      generation: 4,
      landingAt: Date.now() - 120,
    });

    try {
      ordinary.set(7);
      expect(() =>
        graphInternal.preparePassiveTransferPublication(
          [a],
          [],
          [],
          [],
          [{ ...landing(a, 3), landingAt: undefined }],
        ),
      ).toThrow("known landing time");
      const abandoned = second.prepareAdoption("room/7");
      const interrupted = graphInternal.preparePassiveTransferPublication(
        [raw, a, abandoned],
        [],
        [],
        [],
        [landing(raw, 31), landing(a, 2), landing(abandoned, 4)],
      );

      abandoned.discard();
      await abandoned.retired;
      expect(interrupted.seal()).toBeUndefined();
      expect(() => raw.store.value.get()).toThrow("dormant");
      expect(() => a.store.value.get()).toThrow("dormant");
      const b = second.prepareAdoption("room/7");
      const plan = graphInternal.preparePassiveTransferPublication(
        [raw, a, b],
        [],
        [],
        [],
        [landing(raw, 41), landing(a, undefined), landing(b, 8)],
      );

      expect(() => a.store.available.get()).toThrow("dormant");
      const commit = plan.seal()!;

      commit.publish();
      expect(a.store.available.get()).toBe(true);
      expect(a.store.value.get()).toBeUndefined();
      expect(b.store.value.get()).toBe(8);
      expect(graph.at("room/7")).toBe(ordinary);
      expect(ordinary.value.get()).toBe(7);
      expect(raw.store.value.get()).toBe(41);
      expect(graph.api.count().value.get()).toBe(41);
      commit.notify();
      await Promise.all([raw.retired, a.retired, b.retired]);
      const saved = pendingScopedStreamClaim(a)!.runtime;

      expect(saved.lastLandingAt).toBe(-120);
      expect(saved.scopedValueRevision).toBe(1);
      const staleA = first.prepareAdoption("room/7");
      const staleB = second.prepareAdoption("room/7");
      const rawAgain = preparePassiveTransferClaim(graph, graph.api.count);
      const stalePlan = graphInternal.preparePassiveTransferPublication([rawAgain, staleA, staleB]);

      b.store.update((value) => value);
      expect(pendingScopedStreamClaim(b)!.runtime.scopedValueRevision).toBe(2);
      expect(stalePlan.seal()).toBeUndefined();
      expect(() => staleA.store.value.get()).toThrow("dormant");
      expect(() => rawAgain.store.value.get()).toThrow("dormant");
      rawAgain.discard();
      staleA.discard();
      staleB.discard();
      await Promise.all([rawAgain.retired, staleA.retired, staleB.retired]);
      const repeated = first.prepareAdoption("room/7");
      const again = graphInternal
        .preparePassiveTransferPublication([repeated], [], [], [], [landing(repeated, 99)])
        .seal()!;

      again.publish();
      again.notify();
      await repeated.retired;
      expect(saved.scopedValueRevision).toBe(1);
      expect(saved.lastLandingAt).toBe(-120);
      expect(repeated.store.available.get()).toBe(true);
      expect(repeated.store.value.get()).toBeUndefined();
      expect(keys).toBe(0);
      expect(backend.calls).toHaveLength(0);
      expect(() => withoutWrites(() => first.prepare(undefined))).toThrow("write-forbidden");
      const session = first.prepare(undefined);

      expect(session.store.available.get()).toBe(true);
      expect(session.store.value.get()).toBeUndefined();
      session.store.set(12);
      expect(a.store.value.get()).toBe(12);
      expect(repeated.store.value.get()).toBe(12);
      session.close();
      await session.retired;
      const successor = first.prepare(undefined);

      expect(successor.store.available.get()).toBe(false);
      expect(b.store.value.get()).toBe(8);
      const other = second.prepare(undefined);

      expect(other.store.value.get()).toBe(8);
      other.close();
      await other.retired;
      expect(second.prepare(undefined).store.available.get()).toBe(false);
      expect(backend.calls).toHaveLength(0);
      expect(keys).toBe(5);
    } finally {
      raw.discard();
      await Promise.all([support.retire(), sales.retire()]);
      await graph.retire();
    }
  });

  it("keeps an empty scoped session through adoption and receives its first local value", async () => {
    const backend = testBackend();
    let keys = 0;
    const stream = createStream({
      name: "scoped-empty",
      key: () => {
        keys++;
        return "room/7";
      },
      open: backend.stream<void, number | undefined>("scoped-empty"),
    });
    const graph = createGraph({
      contract: defineContract({ namespace: "scoped-empty", operations: { stream } }),
    });
    const scope = createStreamScope(graph);
    const binding = scope.bind(stream, graph.api.stream);
    const session = binding.prepare(undefined);

    try {
      const dormant = binding.prepareAdoption("room/7");
      const waiting = pendingScopedStreamClaim(dormant)!;

      expect(waiting.preservesLocalBase).toBe(false);
      expect(waiting.preservesLocalAbsence).toBe(true);
      const preparedCut = graphInternal.preparePassiveTransferPublication([dormant]).seal()!;

      preparedCut.publish();
      preparedCut.notify();
      await dormant.retired;
      expect(dormant.store.available.get()).toBe(false);
      expect(dormant.store.value.get()).toBeUndefined();
      expect(backend.calls).toHaveLength(0);
      const prepared = binding.prepareAdoption("room/7");
      const before = pendingScopedStreamClaim(prepared)!;

      expect(before.preservesLocalAbsence).toBe(true);
      expect(before.current()).toBe(true);
      expect(backend.calls).toHaveLength(0);
      session.activate();
      expect(before.current()).toBe(false);
      expect(() => before.publish()).toThrow("stale");
      prepared.discard();
      await prepared.retired;
      const live = binding.prepareAdoption("room/7");
      const active = pendingScopedStreamClaim(live)!;

      expect(active.preservesLocalBase).toBe(false);
      expect(active.preservesLocalAbsence).toBe(true);
      expect(() => live.store.value.get()).toThrow("dormant");
      const cut = graphInternal
        .preparePassiveTransferPublication(
          [live],
          [],
          [],
          [],
          [{ claim: live, value: 42, generation: 3, landingAt: Date.now() }],
        )
        .seal()!;

      cut.publish();
      cut.notify();
      await live.retired;
      expect(live.store.available.get()).toBe(false);
      expect(live.store.value.get()).toBeUndefined();
      expect(session.isCurrent()).toBe(true);
      const received = Promise.withResolvers<void>();
      const stop = subscribe(session.store.available, (present) => {
        if (present) received.resolve();
      });

      try {
        backend.emit("scoped-empty", undefined);
        await received.promise;
      } finally {
        stop();
      }

      expect(dormant.store.available.get()).toBe(true);
      expect(dormant.store.value.get()).toBeUndefined();
      expect(session.store.available.get()).toBe(true);
      expect(live.store.available.get()).toBe(true);
      expect(live.store.value.get()).toBeUndefined();
      const committed = binding.prepareAdoption("room/7");
      const current = pendingScopedStreamClaim(committed)!;

      expect(current.preservesLocalBase).toBe(true);
      expect(current.preservesLocalAbsence).toBe(false);
      expect(current.current()).toBe(true);
      session.store.set(undefined);
      expect(current.current()).toBe(false);
      expect(() => current.publish()).toThrow("stale");
      committed.discard();
      await committed.retired;
      expect(keys).toBe(1);
      expect(backend.calls).toHaveLength(1);
    } finally {
      session.close();
      await scope.retire();
      await graph.retire();
    }
  });

  it("reserves committed undefined by Stream binding and key without another key call or source", async () => {
    const backend = testBackend();
    let keys = 0;
    const stream = createStream({
      name: "scoped-local",
      key: () => {
        keys++;
        return "room/7";
      },
      open: backend.stream<void, number | undefined>("scoped-local"),
    });
    const sibling = createStream({
      name: "scoped-sibling",
      key: (key: string) => {
        keys++;
        return key;
      },
      open: backend.stream<string, number | undefined>("scoped-sibling"),
    });
    const graph = createGraph({
      contract: defineContract({ namespace: "scoped-local", operations: { stream, sibling } }),
    });
    const scope = createStreamScope(graph);
    const binding = scope.bind(stream, graph.api.stream);
    const second = scope.bind(sibling, graph.api.sibling);
    const ordinary = graph.at("room/7");
    const session = binding.prepare(undefined);

    try {
      ordinary.set(41);
      session.store.set(undefined);
      expect(session.store.available.get()).toBe(true);
      const beforeOpen = binding.prepareAdoption("room/7");
      const reserved = pendingScopedStreamClaim(beforeOpen)!;

      expect(reserved.preservesLocalBase).toBe(true);
      expect(reserved.current()).toBe(true);
      expect(() => beforeOpen.store.value.get()).toThrow("dormant");
      expect(keys).toBe(1);
      expect(backend.calls).toHaveLength(0);

      session.activate();
      expect(reserved.current()).toBe(false);
      beforeOpen.discard();
      await beforeOpen.retired;
      expect(session.isCurrent()).toBe(true);
      backend.emit("scoped-local", undefined);
      await flush();
      expect(session.store.available.get()).toBe(true);
      expect(session.store.value.get()).toBeUndefined();
      const local = binding.prepareAdoption("room/7");
      const held = pendingScopedStreamClaim(local)!;
      const other = second.prepareAdoption("room/7");
      const otherHeld = pendingScopedStreamClaim(other)!;
      const escaped = second.prepareAdoption("room%2F7");

      expect(other.store.key).toBe(storeKey("room/7"));
      expect(escaped.store.key).toBe(storeKey("room%2F7"));
      expect(otherHeld.preservesLocalBase).toBe(false);
      expect(otherHeld.preservesLocalAbsence).toBe(false);
      expect(otherHeld.current()).toBe(true);
      expect(held.preservesLocalBase).toBe(true);
      expect(held.current()).toBe(true);
      expect(() => local.store.value.get()).toThrow("dormant");
      expect(() => binding.prepareAdoption("room/7")).toThrow();
      expect(keys).toBe(1);
      expect(backend.calls).toHaveLength(1);

      session.store.set(8);
      expect(held.current()).toBe(false);
      expect(() => held.publish()).toThrow("stale");
      local.discard();
      await local.retired;
      expect(otherHeld.current()).toBe(true);
      expect(() => second.prepareAdoption("room/7")).toThrow();
      expect(ordinary.value.get()).toBe(41);
      other.discard();
      await other.retired;
      expect(pendingScopedStreamClaim(escaped)!.current()).toBe(true);
      expect(() => second.prepareAdoption("room%2F7")).toThrow();
      expect(() => withoutWrites(() => escaped.discard())).toThrow("write-forbidden");
      expect(pendingScopedStreamClaim(escaped)!.current()).toBe(true);
      escaped.discard();
      await escaped.retired;

      for (const key of ["room/7", "room%2F7"]) {
        const reopened = second.prepareAdoption(key);

        expect(pendingScopedStreamClaim(reopened)!.current()).toBe(true);
        reopened.discard();
        await reopened.retired;
      }

      expect(session.isCurrent()).toBe(true);
      expect(session.store.value.get()).toBe(8);
      const observed = binding.prepareAdoption("room/7");

      expect(() => held.publish()).toThrow("stale");
      expect(() => held.deliver()).toThrow("published");
      expect(pendingScopedStreamClaim(observed)!.current()).toBe(true);
      session.close();
      await session.retired;
      expect(pendingScopedStreamClaim(observed)!.current()).toBe(false);
      observed.discard();
      await observed.retired;
      const retained = binding.prepareAdoption("room/7");

      expect(pendingScopedStreamClaim(retained)!.preservesLocalBase).toBe(true);
      expect(pendingScopedStreamClaim(retained)!.current()).toBe(true);
      await graph.reset();
      await retained.retired;
      expect(pendingScopedStreamClaim(retained)!.current()).toBe(false);
      const empty = binding.prepareAdoption("room/7");

      expect(pendingScopedStreamClaim(empty)!.preservesLocalBase).toBe(false);
      empty.discard();
      await empty.retired;
      expect(keys).toBe(1);
      expect(backend.calls).toHaveLength(1);
    } finally {
      await scope.retire();
      await graph.retire();
    }
  });

  it("detaches a scoped opening on reset without replaying its carrier", async () => {
    const backend = testBackend();
    const stream = numberStream(backend, "scoped-reset");
    const graph = createGraph({
      contract: defineContract({ namespace: "scoped-reset", operations: { stream } }),
    });
    const scope = createStreamScope(graph);
    const binding = scope.bind(stream, graph.api.stream);
    const first = binding.prepare(undefined);
    const stop = watch(first.store.status, () => undefined);

    try {
      first.activate();
      backend.emit("scoped-reset", 7);
      await flush();
      expect(first.store.value.get()).toBe(7);
      await graph.reset();
      await first.retired;
      expect(first.isCurrent()).toBe(false);
      expect(first.abortSignal.aborted).toBe(true);
      expect(backend.calls).toHaveLength(1);
      const next = binding.prepare(undefined);

      expect(next.store.available.get()).toBe(false);
      next.activate();
      expect(backend.calls).toHaveLength(2);
      backend.emit("scoped-reset", 8);
      await flush();
      expect(next.store.value.get()).toBe(8);
      expect(first.store.status.get()).toBe("closed");
      expect(first.store.available.get()).toBe(true);
      expect(first.store.value.get()).toBe(7);
      expect(() => first.store.set(9)).toThrow();
      expect(next.store.value.get()).toBe(8);
      graph.cancelPending();
      await next.retired;
      expect(next.isCurrent()).toBe(false);
      expect(next.abortSignal.aborted).toBe(true);
      expect(graph.active).toBe(true);
    } finally {
      stop();
      await scope.retire();
      await graph.retire();
    }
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

it("cancels nested ordinary and positioned streams and ignores their late reads", async () => {
  const ordinaryNext = Promise.withResolvers<IteratorResult<number>>();
  const positionedNext =
    Promise.withResolvers<IteratorResult<{ position: number; value: number }>>();
  const signals: AbortSignal[] = [];
  const ordinary = createStream({
    name: "nested-ordinary",
    key: () => "nested-ordinary/one",
    open(_input: void, { abortSignal }): AsyncIterable<number> {
      signals.push(abortSignal);
      return {
        [Symbol.asyncIterator]: () => ({
          next: () => ordinaryNext.promise,
          return: async () => ({ done: true as const, value: undefined }),
        }),
      };
    },
  });
  const positioned = createPositionedStream<void, number, string, number, object>({
    name: "nested-positioned",
    key: () => "nested-positioned/one",
    source: {
      open(_input, { abortSignal }) {
        signals.push(abortSignal);
        return {
          [Symbol.asyncIterator]: () => ({
            next: () => positionedNext.promise,
            return: async () => ({ done: true as const, value: undefined }),
          }),
        };
      },
      validateReader: () => false,
      isReaderCurrent: () => false,
      acknowledge: () => undefined,
      releaseReader: () => undefined,
    },
  });
  const graph = createGraph({
    contract: defineContract({
      namespace: "nested-streams",
      operations: { nested: { ordinary, deeper: { positioned } } },
    }),
  });
  const first = graph.api.nested.ordinary(undefined, { initial: 1 });
  const second = graph.api.nested.deeper.positioned();
  const reason = new Error("cancel nested streams");

  try {
    expect(signals).toHaveLength(2);
    graph.cancelPending(reason);
    expect(signals.map((signal) => signal.reason)).toStrictEqual([reason, reason]);
    expect(first.status.get()).toBe("closed");
    expect(second.status.get()).toBe("closed");
    ordinaryNext.resolve({ done: false, value: 9 });
    positionedNext.resolve({ done: false, value: { position: 1, value: 10 } });
    await flush();
    expect(first.value.get()).toBe(1);
    expect(second.available.get()).toBe(false);
    expect(graph.resetVersion.get()).toBe(0);
  } finally {
    ordinaryNext.resolve({ done: true, value: undefined });
    positionedNext.resolve({ done: true, value: undefined });
    await graph.retire();
  }
});

it("guards cancellation before closing same-key scoped and ordinary streams", async () => {
  const backend = testBackend();
  const stream = numberStream(backend, "same-key-cancel");
  const graph = createGraph({
    contract: defineContract({ namespace: "same-key-cancel", operations: { stream } }),
  });
  const firstScope = createStreamScope(graph);
  const secondScope = createStreamScope(graph);
  const first = firstScope.bind(stream, graph.api.stream).prepare(undefined);
  const second = secondScope.bind(stream, graph.api.stream).prepare(undefined);
  const reason = new Error("cancel all sessions");

  try {
    const ordinary = graph.api.stream(undefined, { initial: 1 });

    first.activate();
    second.activate();
    first.store.set(2);
    second.store.set(3);

    expect(() => withoutWrites(() => graph.cancelPending(reason))).toThrow("write-forbidden");
    expect(backend.calls.map((call) => call.aborted)).toStrictEqual([false, false, false]);
    expect(first.isCurrent()).toBe(true);
    expect(second.isCurrent()).toBe(true);
    expect([ordinary.value.get(), first.store.value.get(), second.store.value.get()]).toStrictEqual(
      [1, 2, 3],
    );

    graph.cancelPending(reason);
    expect(backend.calls.map((call) => call.aborted)).toStrictEqual([true, true, true]);
    expect(first.abortSignal.reason).toBe(reason);
    expect(second.abortSignal.reason).toBe(reason);
    expect((await first.detached).reason).toBe(reason);
    expect((await second.detached).reason).toBe(reason);
    expect([ordinary.value.get(), first.store.value.get(), second.store.value.get()]).toStrictEqual(
      [1, 2, 3],
    );
    await Promise.all([first.retired, second.retired]);
  } finally {
    await Promise.allSettled([firstScope.retire(), secondScope.retire(), graph.retire()]);
  }
});
