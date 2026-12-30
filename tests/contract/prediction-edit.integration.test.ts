import { expect, test } from "bun:test";
import {
  affects,
  computed,
  createGraph,
  createMutation,
  createQuery,
  onFault,
  signal,
  snapshot,
  subscribe,
} from "../../src/index.ts";
import {
  observeQueryCommits,
  predictionEditReceipt,
  prepareMutationPrediction,
  prepareQueryPrediction,
  prepareQueryProviderCall,
  queryStoreLifetime,
  querySuccessToken,
  refreshPreparedQuery,
  trackQuerySuccess,
} from "../../src/contract/index.ts";
import { __internal, batch } from "../../src/reactive/engine.ts";
import { testBackend } from "../../src/testing.ts";

async function ledger(maxPredictions = 64) {
  const backend = testBackend();
  const read = createQuery({
    name: "total",
    key: () => "balance",
    fetch: backend.respond<void, number>("total"),
  });
  const effect = affects(read, {
    select: (_delta: number) => undefined,
    on: "invalidate",
    optimistic: (current, delta) => (current ?? 0) + delta,
  });
  const add = createMutation({
    name: "deposit",
    run: backend.perform<number, void>("deposit"),
    affects: [effect],
  });
  const graph = createGraph({
    contract: { namespace: "ledger", operations: { read, add } },
    maxPredictions,
  });
  const store = graph.api.read(undefined);
  const ready = store.ready;

  backend.resolve(backend.calls[0]!, 4);
  await ready;

  return { graph, backend, effect, store };
}

test("revises a live prediction in place while keeping the younger layer in order", async () => {
  const { graph, backend, effect, store } = await ledger();
  const seen: Array<number | undefined> = [];
  const stop = subscribe(store.value, (value) => seen.push(value));
  const deposit = prepareMutationPrediction<number, number>(
    effect,
    "5",
    (base, amount) => (base ?? 0) + Number(amount),
  );
  const scale = prepareMutationPrediction<number, number>(
    effect,
    "2",
    (base, factor) => (base ?? 0) * Number(factor),
  );

  try {
    const first = deposit.issue(graph.api.add, 5);
    const second = scale.issue(graph.api.add, 2);

    expect(seen).toStrictEqual([4, 9, 18]);
    const receipt = predictionEditReceipt();

    expect(receipt.installed).toBe(false);
    expect(deposit.replace(0n, "6", receipt)).toBe("installed");
    expect(receipt.installed).toBe(true);
    expect(store.value.get()).toBe(20);
    expect(seen).toStrictEqual([4, 9, 18, 20]);
    expect(() => deposit.replace(1n, "99", receipt)).toThrow(TypeError);
    expect(deposit.replace(0n, "99", predictionEditReceipt())).toBe("refused");
    expect(() => deposit.issue(graph.api.add, 5)).toThrow(TypeError);
    expect(backend.calls).toHaveLength(3);

    backend.resolve(backend.calls[2]!, undefined);
    await second;
    expect(scale.replace(0n, "5", predictionEditReceipt())).toBe("unavailable");
    expect(deposit.replace(1n, "7", predictionEditReceipt())).toBe("installed");
    expect(store.value.get()).toBe(22);
    const failure = new Error("deposit failed");

    backend.reject(backend.calls[1]!, failure);
    await expect(first).rejects.toBe(failure);
    expect(store.value.get()).toBe(8);
    expect(deposit.replace(2n, "8", predictionEditReceipt())).toBe("unavailable");
    expect(seen).toStrictEqual([4, 9, 18, 20, 22, 8]);
  } finally {
    stop();
    graph.dispose();
  }
});

test("a throwing projection and an unrelated live prediction cannot partly edit a stack", async () => {
  const { graph, backend, effect, store } = await ledger();
  const failure = new Error("invalid amount");
  const deposit = prepareMutationPrediction<number, number>(effect, "3", (base, amount) => {
    if (amount === "invalid") throw failure;
    return (base ?? 0) + Number(amount);
  });

  try {
    const first = deposit.issue(graph.api.add, 3);
    const receipt = predictionEditReceipt();

    expect(store.value.get()).toBe(7);
    expect(() => deposit.replace(0n, "invalid", receipt)).toThrow("invalid amount");
    expect(receipt.installed).toBe(false);
    expect(store.value.get()).toBe(7);
    expect(deposit.replace(0n, "4", predictionEditReceipt())).toBe("installed");
    const other = graph.api.add(10);
    const refused = predictionEditReceipt();

    expect(store.value.get()).toBe(18);
    expect(deposit.replace(1n, "40", refused)).toBe("refused");
    expect(refused.installed).toBe(false);
    expect(store.value.get()).toBe(18);
    backend.reject(backend.calls[2]!, failure);
    await expect(other).rejects.toBe(failure);
    expect(store.value.get()).toBe(8);
    expect(deposit.replace(1n, "6", predictionEditReceipt())).toBe("installed");
    expect(store.value.get()).toBe(10);
    backend.resolve(backend.calls[1]!, undefined);
    await first;
  } finally {
    graph.dispose();
  }
});

for (const cleanupThrows of [false, true]) {
  test(`a throwing initial prediction delivery retires only its own layer (cleanup throws: ${cleanupThrows})`, async () => {
    const { graph, backend, effect, store } = await ledger();
    const initialFailure = new Error("initial prediction observer failed");
    const cleanupFailure = new Error("cleanup observer failed");
    const seen: Array<number | undefined> = [];
    let armed = false;
    let failed = false;
    const scale = prepareMutationPrediction<number, number>(
      effect,
      "2",
      (base, factor) => (base ?? 0) * Number(factor),
    );
    const stop = subscribe(store.value, (value) => {
      seen.push(value);

      if (armed && value === 18) {
        failed = true;
        throw initialFailure;
      }

      if (cleanupThrows && failed && value === 9) throw cleanupFailure;
    });

    try {
      const sibling = graph.api.add(5);

      expect(store.value.get()).toBe(9);
      expect(backend.calls).toHaveLength(2);
      armed = true;
      let thrown: unknown;

      try {
        scale.issue(graph.api.add, 2);
      } catch (error) {
        thrown = error;
      }

      expect(thrown).toBe(initialFailure);
      expect(failed).toBe(true);
      expect(backend.calls).toHaveLength(2);
      expect(store.value.get()).toBe(9);
      expect(seen).toStrictEqual([4, 9, 18, 9]);

      stop();
      backend.resolve(backend.calls[1]!, undefined);
      await sibling;
      const refresh = store.revalidate();

      expect(backend.calls).toHaveLength(3);
      backend.resolve(backend.calls[2]!, 9);
      await refresh;
      expect(store.value.get()).toBe(9);

      if (cleanupThrows) await expect(graph.retire()).rejects.toBe(cleanupFailure);
      else await expect(graph.retire()).resolves.toBeUndefined();
    } finally {
      stop();
      graph.dispose();
    }
  });
}

test("a caller batch can throw after the mutation source has started", async () => {
  const { graph, backend, store } = await ledger();
  const failure = new Error("outer batch observer failed");
  const stop = subscribe(store.value, (value) => {
    if (value === 16) throw failure;
  });
  let second: Promise<void> | undefined;

  try {
    const sibling = graph.api.add(5);
    let thrown: unknown;

    try {
      batch(() => {
        second = graph.api.add(7);
      });
    } catch (error) {
      thrown = error;
    }

    expect(thrown).toBe(failure);
    expect(second).toBeDefined();
    expect(backend.calls).toHaveLength(3);
    expect(store.value.get()).toBe(16);
    stop();
    backend.resolve(backend.calls[1]!, undefined);
    backend.resolve(backend.calls[2]!, undefined);
    await sibling;
    await second;
    const refresh = store.revalidate();

    expect(backend.calls).toHaveLength(4);
    backend.resolve(backend.calls[3]!, 16);
    await refresh;
    expect(store.value.get()).toBe(16);
  } finally {
    stop();
    graph.dispose();
  }
});

test("a sibling started during a throwing prediction delivery survives cleanup", async () => {
  const { graph, backend, store } = await ledger();
  const failure = new Error("reentrant prediction observer failed");
  let reentrant: Promise<void> | undefined;
  let entered = false;
  const stop = subscribe(store.value, (value) => {
    if (value === 16 && !entered) {
      entered = true;
      reentrant = graph.api.add(3);
      throw failure;
    }
  });

  try {
    const sibling = graph.api.add(5);
    let thrown: unknown;

    try {
      graph.api.add(7);
    } catch (error) {
      thrown = error;
    }

    expect(thrown).toBe(failure);
    expect(reentrant).toBeDefined();
    expect(backend.calls).toHaveLength(3);
    expect(store.value.get()).toBe(12);
    stop();
    backend.resolve(backend.calls[1]!, undefined);
    backend.resolve(backend.calls[2]!, undefined);
    await sibling;
    await reentrant;
    const refresh = store.revalidate();

    expect(backend.calls).toHaveLength(4);
    backend.resolve(backend.calls[3]!, 12);
    await refresh;
    expect(store.value.get()).toBe(12);
  } finally {
    stop();
    graph.dispose();
  }
});

test("a prepared refresh returns its own completion and equal success invalidates a saved calculation", async () => {
  const { graph, backend, store } = await ledger();
  const call = prepareQueryProviderCall<void, number, never>(graph.api.read, [undefined], []);
  const stable = signal(7);
  const unchanged = __internal.captureStateRevisions([stable]);
  let reads = 0;
  const score = computed(() => {
    stable.get();
    trackQuerySuccess(store);
    return ++reads;
  });
  const outer = computed(() => score.get() * 2);

  try {
    const initial = querySuccessToken(store);

    expect(initial).toBeDefined();
    expect(score.get()).toBe(1);
    expect(score.get()).toBe(1);
    expect(outer.get()).toBe(2);
    const operation = refreshPreparedQuery(call);

    expect(backend.calls).toHaveLength(2);
    expect(querySuccessToken(operation.store)).toBe(initial);
    expect(score.get()).toBe(1);
    expect(() => refreshPreparedQuery(call)).toThrow(TypeError);
    backend.resolve(backend.calls[1]!, 4);
    await operation.promise;
    expect(store.value.get()).toBe(4);
    expect(querySuccessToken(operation.store)).toBe(querySuccessToken(store));
    expect(querySuccessToken(store)).not.toBe(initial);
    expect(unchanged()).toBe(true);
    expect(outer.get()).toBe(4);
    expect(score.get()).toBe(2);
    expect(score.get()).toBe(2);
    call.close();
    await call.retired;
    expect(() => querySuccessToken(operation.store)).toThrow(TypeError);
    expect(querySuccessToken(store)).toBeDefined();
  } finally {
    call.close();
    graph.dispose();
  }
});

const addFacts = (base: number | undefined, facts: string) => (base ?? 0) + Number(facts);

test("two independent ledgers expose predictions together while only one runs a mutation", async () => {
  const writer = await ledger();
  const peer = await ledger();
  const changes: Array<[number | undefined, number | undefined]> = [];
  const local = prepareMutationPrediction<number, number>(writer.effect, "5", addFacts);
  const remote = prepareQueryPrediction(peer.store, "5", addFacts);
  const sample = () => {
    changes.push([writer.store.value.get(), peer.store.value.get()]);
  };
  const stopWriter = subscribe(writer.store.value, sample);
  const stopPeer = subscribe(peer.store.value, sample);
  const success = querySuccessToken(peer.store);
  const commits: unknown[] = [];
  const stopCommits = observeQueryCommits(peer.store, (entry) => commits.push(entry));

  try {
    const pending = batch(() => {
      expect(remote.install(predictionEditReceipt())).toBe("installed");
      const result = local.issue(writer.graph.api.add, 5);

      expect(peer.store.value.get()).toBe(9);
      expect(writer.store.value.get()).toBe(9);
      expect(changes).toHaveLength(2);
      return result;
    });

    expect(changes.slice(2)).toStrictEqual([
      [9, 9],
      [9, 9],
    ]);
    expect(peer.backend.calls).toHaveLength(1);
    expect(await peer.store.ready).toBe(4);
    expect(peer.store.status.get()).toBe("ready");
    expect(peer.store.pending.get()).toBe(false);
    expect(querySuccessToken(peer.store)).toBe(success);
    expect(commits).toStrictEqual([{ hasValue: true, value: 4 }]);
    expect(snapshot(peer.graph).entries.balance?.value).toBe(4);

    const failed = new Error("withdrawn");

    writer.backend.reject(writer.backend.calls[1]!, failed);
    await expect(pending).rejects.toBe(failed);
    expect(writer.store.value.get()).toBe(4);
    expect(peer.store.value.get()).toBe(9);
    expect(remote.remove(0n, predictionEditReceipt())).toBe("removed");
    expect(peer.store.value.get()).toBe(4);
    expect(commits).toHaveLength(1);
  } finally {
    stopCommits();
    stopWriter();
    stopPeer();
    writer.graph.dispose();
    peer.graph.dispose();
  }
});

for (const olderFirst of [true, false]) {
  test(`Query and mutation layers preserve their positions across refresh and rollback (older first: ${olderFirst})`, async () => {
    const { graph, store, effect, backend } = await ledger();
    const extra = prepareQueryPrediction(store, "5", addFacts);
    const scale = prepareMutationPrediction<number, number>(
      effect,
      "2",
      (base, factor) => (base ?? 0) * Number(factor),
    );

    try {
      expect(extra.install(predictionEditReceipt())).toBe("installed");
      const pending = scale.issue(graph.api.add, 2);
      const saved = computed(() => store.value.get());

      expect(saved.get()).toBe(18);
      expect(extra.replace(0n, "6", predictionEditReceipt())).toBe("installed");
      expect(saved.get()).toBe(20);
      expect(scale.replace(0n, "3", predictionEditReceipt())).toBe("installed");
      expect(saved.get()).toBe(30);
      expect(extra.remove(0n, predictionEditReceipt())).toBe("refused");
      const refresh = store.revalidate();

      backend.resolve(backend.calls[2]!, 7);
      await refresh;
      expect(await store.ready).toBe(7);
      expect(saved.get()).toBe(39);
      const rollback = async () => {
        const cause = new Error("rollback");

        backend.reject(backend.calls[1]!, cause);
        await expect(pending).rejects.toBe(cause);
      };

      if (olderFirst) {
        expect(extra.remove(1n, predictionEditReceipt())).toBe("removed");
        expect(saved.get()).toBe(21);
        await rollback();
      } else {
        await rollback();
        expect(saved.get()).toBe(13);
        expect(extra.remove(1n, predictionEditReceipt())).toBe("removed");
      }

      expect(saved.get()).toBe(7);
      expect(extra.install(predictionEditReceipt())).toBe("unavailable");
      expect(extra.remove(1n, predictionEditReceipt())).toBe("unavailable");
      expect(backend.calls).toHaveLength(3);
    } finally {
      graph.dispose();
    }
  });
}

test("an uncommitted Query and committed undefined retain different bases under a layer", async () => {
  const backend = testBackend();
  const read = createQuery({
    name: "optional",
    key: () => "optional",
    fetch: backend.respond<void, number | undefined>("optional"),
  });
  const graph = createGraph({ contract: { namespace: "optional", operations: { read } } });
  const store = graph.api.read(undefined);
  const ready = store.ready;
  const commits: unknown[] = [];
  const stop = observeQueryCommits(store, (entry) => commits.push(entry));
  const trial = () => prepareQueryPrediction<number | undefined>(store, "5", addFacts);

  try {
    const early = trial();

    expect(store.available.get()).toBe(false);
    expect(early.install(predictionEditReceipt())).toBe("installed");
    expect(store.available.get()).toBe(true);
    expect(store.value.get()).toBe(5);
    expect(store.pending.get()).toBe(true);
    expect(commits).toStrictEqual([{ hasValue: false }]);
    expect(snapshot(graph).entries).not.toHaveProperty("optional");
    expect(early.remove(0n, predictionEditReceipt())).toBe("removed");
    expect(store.available.get()).toBe(false);
    backend.resolve(backend.calls[0]!, undefined);
    expect(await ready).toBeUndefined();
    const late = trial();

    expect(late.install(predictionEditReceipt())).toBe("installed");
    expect(await store.ready).toBeUndefined();
    expect(store.value.get()).toBe(5);
    expect(commits).toStrictEqual([{ hasValue: false }, { hasValue: true, value: undefined }]);
    expect(snapshot(graph).entries).toHaveProperty("optional");
    expect(late.remove(0n, predictionEditReceipt())).toBe("removed");
    expect(store.available.get()).toBe(true);
    expect(store.value.get()).toBeUndefined();
  } finally {
    stop();
    graph.dispose();
  }
});

test("a throwing subscriber can edit or remove the published layer before install returns", async () => {
  const { graph, store } = await ledger();
  const prediction = prepareQueryPrediction(store, "5", addFacts);
  const receipt = predictionEditReceipt();
  const fault = new Error("delivery");
  let seen = false;
  const stop = subscribe(store.value, (value) => {
    if (value !== 9 || seen) return;
    seen = true;
    expect(receipt.installed).toBe(true);
    expect(prediction.replace(0n, "8", predictionEditReceipt())).toBe("installed");
    expect(store.value.get()).toBe(12);
    expect(prediction.remove(1n, predictionEditReceipt())).toBe("removed");
    throw fault;
  });

  try {
    expect(() => prediction.install(receipt)).toThrow(fault);
    expect(seen).toBe(true);
    expect(receipt.installed).toBe(true);
    expect(store.value.get()).toBe(4);
    expect(() => prediction.install(receipt)).toThrow(TypeError);
    expect(prediction.replace(1n, "7", predictionEditReceipt())).toBe("unavailable");
  } finally {
    stop();
    graph.dispose();
  }
});

test("provider retirement withdraws only its own layers and frees capacity", async () => {
  const { graph, store } = await ledger(3);
  const call = prepareQueryProviderCall<void, number, never>(graph.api.read, [undefined], []);
  const scoped = call.acquire();
  const first = prepareQueryPrediction(scoped, "5", addFacts);
  const second = prepareQueryPrediction(scoped, "6", addFacts);
  const sibling = prepareQueryPrediction(
    store,
    "2",
    (base, factor) => (base ?? 0) * Number(factor),
  );
  const waiting = prepareQueryPrediction(store, "3", addFacts);
  const seen: Array<number | undefined> = [];
  const stop = subscribe(store.value, (value) => seen.push(value));
  const unbind = onFault(graph, () => {});

  try {
    expect(first.install(predictionEditReceipt())).toBe("installed");
    expect(sibling.install(predictionEditReceipt())).toBe("installed");
    expect(second.install(predictionEditReceipt())).toBe("installed");
    expect(waiting.install(predictionEditReceipt())).toBe("refused");
    call.close();
    expect(seen).toStrictEqual([4, 9, 18, 24, 8]);
    expect(first.remove(0n, predictionEditReceipt())).toBe("unavailable");
    expect(second.replace(0n, "8", predictionEditReceipt())).toBe("unavailable");
    expect(prepareQueryPrediction(scoped, "8", addFacts).install(predictionEditReceipt())).toBe(
      "unavailable",
    );
    expect(waiting.install(predictionEditReceipt())).toBe("installed");
    expect(store.value.get()).toBe(11);
  } finally {
    unbind();
    stop();
    call.close();
    graph.dispose();
  }
});

for (const operation of ["install", "replace"] as const) {
  for (const propagate of [false, true]) {
    test(`closing a provider during ${operation} unlinks its layer with a ${propagate ? "throwing" : "returning"} projector`, async () => {
      const read = createQuery<void, number, "total">({
        name: "total",
        key: () => "total",
        fetch: async () => 4,
      });
      const graph = createGraph({
        contract: { namespace: "owners", operations: { read } },
        idleMs: 0,
        maxPredictions: 2,
      });
      const a = prepareQueryProviderCall<void, number, never>(
        graph.api.read,
        [undefined, { initial: 4 }],
        [],
      );
      const b = prepareQueryProviderCall<void, number, never>(graph.api.read, [undefined], []);
      const first = prepareQueryPrediction(a.acquire(), "5", addFacts);
      const store = b.acquire();
      const lease = queryStoreLifetime(store);
      const failure = new Error("after close");
      let closed = false;
      const delivered: Array<number | undefined> = [];
      const trigger = (base: number | undefined, facts: string) => {
        if (facts === "7") {
          a.close();
          closed = true;
          if (propagate) throw failure;
        }

        return addFacts(base, facts);
      };
      const sibling = prepareQueryPrediction(store, "2", trigger);
      const stop = subscribe(store.value, (value) => {
        delivered.push(value);
      });
      const receipt = predictionEditReceipt();

      try {
        expect(first.install(predictionEditReceipt())).toBe("installed");
        expect(sibling.install(predictionEditReceipt())).toBe("installed");
        expect(store.value.get()).toBe(11);

        if (operation === "install") {
          const later = prepareQueryPrediction(store, "7", trigger);

          expect(later.install(receipt)).toBe("refused");
        } else if (propagate) {
          expect(() => sibling.replace(0n, "7", receipt)).toThrow(failure);
        } else {
          expect(sibling.replace(0n, "7", receipt)).toBe("refused");
        }

        expect(closed).toBe(true);
        expect(delivered).toStrictEqual([4, 9, 11, 6]);
        expect(receipt.installed).toBe(false);
        await a.retired;
        expect(first.remove(0n, predictionEditReceipt())).toBe("unavailable");
        expect(store.value.get()).toBe(6);
        expect(sibling.replace(0n, "3", predictionEditReceipt())).toBe("installed");
        const fresh = prepareQueryPrediction(store, "1", addFacts);

        expect(fresh.install(predictionEditReceipt())).toBe("installed");
        expect(store.value.get()).toBe(8);
        stop();
        b.close();
        expect(store.value.get()).toBe(4);
        await b.retired;
        expect(lease.isCurrent()).toBe(false);
      } finally {
        stop();
        a.close();
        b.close();
        graph.dispose();
      }
    });
  }
}

for (const live of [false, true]) {
  test(`a ${live ? "live" : "cold"} fold rebases a younger layer before trying a superseded commit`, async () => {
    const { graph, store } = await ledger();
    const rejectSeven = (base: number | undefined, facts: string) => {
      if (base === 7) throw new Error("cannot use seven");
      return addFacts(base, facts);
    };
    const older = prepareQueryPrediction(store, "5", rejectSeven);
    const younger = prepareQueryPrediction(store, "2", rejectSeven);
    const faults: string[] = [];
    let landed = false;
    const stopFault = onFault(graph, (fault) => {
      faults.push(fault.kind);

      if (faults.length === 1) {
        store.set(8);
        landed = true;
      }
    });
    const events: Array<number | undefined> = [];
    const stop = live
      ? subscribe(store.value, (value) => {
          events.push(value);
        })
      : undefined;

    try {
      expect(older.install(predictionEditReceipt())).toBe("installed");
      expect(younger.install(predictionEditReceipt())).toBe("installed");
      expect(store.value.get()).toBe(11);
      store.set(7);
      const direct = [store.value.get(), store.value.get()];

      expect({ landed, direct, events, faults }).toStrictEqual({
        landed: true,
        direct: [10, 10],
        events: live ? [4, 9, 11, 10] : [],
        faults: ["prediction"],
      });
      await Promise.resolve();
      expect(older.remove(0n, predictionEditReceipt())).toBe("unavailable");
      expect(younger.replace(0n, "3", predictionEditReceipt())).toBe("installed");
      expect(store.value.get()).toBe(11);
      expect(younger.remove(1n, predictionEditReceipt())).toBe("removed");
      expect(store.value.get()).toBe(8);
      expect(faults).toStrictEqual(["prediction"]);
    } finally {
      stop?.();
      stopFault();
      graph.dispose();
    }
  });

  for (const fault of [false, true]) {
    test(`a ${live ? "live" : "cold"} fold retires a preceding provider during ${fault ? "fault delivery" : "projection"}`, async () => {
      const read = createQuery<void, number, "amount">({
        name: "amount",
        key: () => "amount",
        fetch: async () => 4,
      });
      const graph = createGraph({
        contract: { namespace: "fold", operations: { read } },
        maxPredictions: 2,
        idleMs: 0,
      });
      const a = prepareQueryProviderCall<void, number, never>(
        graph.api.read,
        [undefined, { initial: 4 }],
        [],
      );
      const b = prepareQueryProviderCall<void, number, never>(graph.api.read, [undefined], []);
      const older = prepareQueryPrediction(a.acquire(), "5", addFacts);
      const store = b.acquire();
      const lifetime = queryStoreLifetime(store);
      const younger = prepareQueryPrediction(store, "2", (base, facts) => {
        if (base === 12) {
          if (fault) throw new Error("incompatible prefix");
          a.close();
        }

        return addFacts(base, facts);
      });
      const faults: string[] = [];
      const stopFault = onFault(graph, (failure) => {
        faults.push(failure.kind);
        a.close();
      });
      const events: Array<number | undefined> = [];
      const stop = live
        ? subscribe(store.value, (value) => {
            events.push(value);
          })
        : undefined;

      try {
        expect(older.install(predictionEditReceipt())).toBe("installed");
        expect(younger.install(predictionEditReceipt())).toBe("installed");
        expect(store.value.get()).toBe(11);
        store.set(7);
        const direct = [store.value.get(), store.value.get()];
        const expected = fault ? 7 : 9;

        expect({ direct, events, faults }).toStrictEqual({
          direct: [expected, expected],
          events: live ? [4, 9, 11, expected] : [],
          faults: fault ? ["prediction"] : [],
        });
        expect(older.remove(0n, predictionEditReceipt())).toBe("unavailable");
        const next = prepareQueryPrediction(store, "3", addFacts);

        expect(next.install(predictionEditReceipt())).toBe("installed");
        expect(store.value.get()).toBe(expected + 3);
        expect(next.remove(0n, predictionEditReceipt())).toBe("removed");
        expect(younger.remove(0n, predictionEditReceipt())).toBe(fault ? "unavailable" : "removed");
        expect(store.value.get()).toBe(7);
        stop?.();
        b.close();
        await Promise.all([a.retired, b.retired]);
        await Promise.resolve();
        expect(lifetime.isCurrent()).toBe(false);
      } finally {
        stop?.();
        stopFault();
        a.close();
        b.close();
        graph.dispose();
      }
    });
  }
}

test("a refresh can land under two reversible layers without claiming either one", async () => {
  const { graph, store, backend } = await ledger();
  const first = prepareQueryPrediction(store, "5", addFacts);
  const second = prepareQueryPrediction(store, "2", (base, facts) => (base ?? 0) * Number(facts));

  try {
    expect(first.install(predictionEditReceipt())).toBe("installed");
    expect(second.install(predictionEditReceipt())).toBe("installed");
    const refresh = store.revalidate();

    expect(store.pending.get()).toBe(true);
    expect(store.value.get()).toBe(18);
    backend.resolve(backend.calls[1]!, 7);
    await refresh;
    expect(store.pending.get()).toBe(false);
    expect(await store.ready).toBe(7);
    expect(store.value.get()).toBe(24);
    expect(first.replace(0n, "8", predictionEditReceipt())).toBe("installed");
    expect(store.value.get()).toBe(30);
    expect(second.remove(0n, predictionEditReceipt())).toBe("removed");
    expect(store.value.get()).toBe(15);
    expect(first.remove(1n, predictionEditReceipt())).toBe("removed");
    expect(store.value.get()).toBe(7);
  } finally {
    graph.dispose();
  }
});

test("a reentrant replacement survives a throwing install delivery and rejects stale cleanup", async () => {
  const { graph, store } = await ledger();
  const layer = prepareQueryPrediction(store, "5", addFacts);
  const initial = predictionEditReceipt();
  const replacement = predictionEditReceipt();
  const failed = new Error("subscriber interrupted publication");
  const stop = subscribe(store.value, (value) => {
    if (value !== 9) return;
    expect(initial.installed).toBe(true);
    expect(layer.replace(0n, "7", replacement)).toBe("installed");
    throw failed;
  });

  try {
    expect(() => layer.install(initial)).toThrow(failed);
    expect(initial.installed).toBe(true);
    expect(replacement.installed).toBe(true);
    expect(store.value.get()).toBe(11);
    expect(layer.remove(0n, predictionEditReceipt())).toBe("refused");
    expect(layer.remove(1n, predictionEditReceipt())).toBe("removed");
    expect(store.value.get()).toBe(4);
  } finally {
    stop();
    graph.dispose();
  }
});

test("a reset during initial delivery invalidates old owners even if the observer throws", async () => {
  const { graph, store } = await ledger();
  const layer = prepareQueryPrediction(store, "5", addFacts);
  const stale = prepareQueryPrediction(store, "6", addFacts);
  const receipt = predictionEditReceipt();
  const failure = new Error("reset during publication");
  let reset: Promise<void> | undefined;
  const stop = subscribe(store.value, (value) => {
    if (value !== 9) return;
    reset = graph.reset();
    throw failure;
  });

  try {
    expect(() => layer.install(receipt)).toThrow(failure);
    expect(receipt.installed).toBe(true);
    expect(reset).toBeDefined();
    expect(layer.remove(0n, predictionEditReceipt())).toBe("unavailable");
    expect(stale.install(predictionEditReceipt())).toBe("unavailable");
    stop();
    graph.dispose();
    await expect(reset!).rejects.toBeDefined();
  } finally {
    stop();
    graph.dispose();
  }
});

test("a retained Query edit handle cannot keep work open through physical Graph retirement", async () => {
  const { graph, store } = await ledger();
  const pending = prepareQueryPrediction(store, "6", addFacts);
  const installed = prepareQueryPrediction(store, "3", addFacts);

  expect(installed.install(predictionEditReceipt())).toBe("installed");
  await graph.retire();
  expect(installed.remove(0n, predictionEditReceipt())).toBe("unavailable");
  expect(installed.replace(0n, "9", predictionEditReceipt())).toBe("unavailable");
  expect(pending.install(predictionEditReceipt())).toBe("unavailable");
});

test("a failed replay releases capacity and the idle Store while a retained handle stays stale", async () => {
  const backend = testBackend();
  const read = createQuery({
    name: "unobserved",
    key: () => "balance",
    fetch: backend.respond<void, number>("unobserved"),
  });
  const graph = createGraph({
    contract: { namespace: "idle", operations: { read } },
    maxPredictions: 1,
    idleMs: 0,
  });
  const store = graph.api.read(undefined, { initial: 4 });
  const faults: string[] = [];
  const stop = onFault(graph, (fault) => faults.push(fault.kind));
  const lifetime = queryStoreLifetime(store);
  const held = prepareQueryPrediction(store, "3", (base, facts) => {
    if (base === 8) throw new Error("base no longer supported");
    return addFacts(base, facts);
  });

  try {
    expect(held.install(predictionEditReceipt())).toBe("installed");
    store.set(8);
    expect(store.value.get()).toBe(8);
    expect(faults).toStrictEqual(["prediction"]);
    await Promise.resolve();
    await Promise.resolve();
    expect(lifetime.isCurrent()).toBe(false);
    expect(backend.calls).toHaveLength(0);

    const acquired = graph.api.read(undefined, { initial: 4 });
    const current = queryStoreLifetime(acquired);
    const seen: Array<number | undefined> = [];
    const unsubscribe = subscribe(acquired.value, (value) => {
      seen.push(value);
    });

    try {
      const ready = acquired.ready;

      expect(backend.calls).toHaveLength(1);
      backend.resolve(backend.calls[0]!, 11);
      expect(await ready).toBe(11);
      expect(lifetime.isCurrent()).toBe(false);
      expect(current.isCurrent()).toBe(true);
      const next = prepareQueryPrediction(acquired, "1", addFacts);

      expect(next.install(predictionEditReceipt())).toBe("installed");
      expect(acquired.value.get()).toBe(12);
      expect(held.remove(0n, predictionEditReceipt())).toBe("unavailable");
      expect(held.replace(0n, "6", predictionEditReceipt())).toBe("unavailable");
      expect(acquired.value.get()).toBe(12);
      expect(next.remove(0n, predictionEditReceipt())).toBe("removed");
      expect(acquired.value.get()).toBe(11);
      expect(seen.at(-1)).toBe(11);
      expect(backend.calls).toHaveLength(1);
    } finally {
      unsubscribe();
    }
  } finally {
    stop();
    graph.dispose();
  }
});

test("removal can withdraw a layer even if an ordinary peer cannot participate in revision", async () => {
  const { graph, store, backend } = await ledger();
  const held = prepareQueryPrediction(store, "3", addFacts);

  try {
    expect(held.install(predictionEditReceipt())).toBe("installed");
    const sibling = graph.api.add(9);

    expect(store.value.get()).toBe(16);
    expect(held.replace(0n, "8", predictionEditReceipt())).toBe("refused");
    expect(held.remove(0n, predictionEditReceipt())).toBe("removed");
    expect(store.value.get()).toBe(13);
    const failure = new Error("sibling rejected");

    backend.reject(backend.calls[1]!, failure);
    await expect(sibling).rejects.toBe(failure);
    expect(store.value.get()).toBe(4);
  } finally {
    graph.dispose();
  }
});

test("a settled projection releases an idle key and cannot edit its replacement", async () => {
  let requests = 0;
  const read = createQuery<void, number, "total">({
    name: "total",
    key: () => "total",
    fetch: async () => {
      requests += 1;
      return 12;
    },
  });
  const graph = createGraph({
    contract: { namespace: "idle", operations: { read } },
    idleMs: 0,
  });
  const store = graph.api.read(undefined, { initial: 4 });
  const lease = queryStoreLifetime(store);
  const stale = prepareQueryPrediction(store, "9", addFacts);
  const active = prepareQueryPrediction(store, "5", addFacts);

  try {
    expect(active.install(predictionEditReceipt())).toBe("installed");
    await Promise.resolve();
    expect(lease.isCurrent()).toBe(true);
    expect(active.remove(0n, predictionEditReceipt())).toBe("removed");
    await Promise.resolve();
    expect(lease.isCurrent()).toBe(false);
    expect(requests).toBe(0);

    const replacement = graph.api.read(undefined, { initial: 4 });
    const current = queryStoreLifetime(replacement);
    const seen: Array<number | undefined> = [];
    const unsubscribe = subscribe(replacement.value, (value) => {
      seen.push(value);
    });

    try {
      expect(await replacement.ready).toBe(12);
      expect(requests).toBe(1);
      expect(lease.isCurrent()).toBe(false);
      expect(current.isCurrent()).toBe(true);
      const next = prepareQueryPrediction(replacement, "2", addFacts);

      expect(next.install(predictionEditReceipt())).toBe("installed");
      expect(replacement.value.get()).toBe(14);
      expect(stale.install(predictionEditReceipt())).toBe("unavailable");
      expect(active.replace(0n, "6", predictionEditReceipt())).toBe("unavailable");
      expect(replacement.value.get()).toBe(14);
      expect(next.remove(0n, predictionEditReceipt())).toBe("removed");
      expect(replacement.value.get()).toBe(12);
      expect(seen.at(-1)).toBe(12);
      expect(requests).toBe(1);
    } finally {
      unsubscribe();
    }
  } finally {
    graph.dispose();
  }
});

test("withdrawal publishes even when a younger projection throws against the exposed base", async () => {
  const { graph, store } = await ledger();
  const first = prepareQueryPrediction(store, "5", addFacts);
  const second = prepareQueryPrediction(store, "2", (base, facts) => {
    if (base === 4) throw new Error("incompatible base");
    return addFacts(base, facts);
  });
  const faults: string[] = [];
  const stop = onFault(graph, (fault) => faults.push(fault.kind));

  try {
    expect(first.install(predictionEditReceipt())).toBe("installed");
    expect(second.install(predictionEditReceipt())).toBe("installed");
    expect(store.value.get()).toBe(11);
    expect(() => first.replace(0n, "0", predictionEditReceipt())).toThrow("incompatible base");
    expect(store.value.get()).toBe(11);
    expect(first.remove(0n, predictionEditReceipt())).toBe("removed");
    expect(store.value.get()).toBe(4);
    expect(faults).toStrictEqual(["prediction"]);
    await Promise.resolve();
    expect(second.remove(0n, predictionEditReceipt())).toBe("unavailable");
  } finally {
    stop();
    graph.dispose();
  }
});
