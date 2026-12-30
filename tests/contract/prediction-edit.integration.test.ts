import { expect, test } from "bun:test";
import {
  affects,
  computed,
  createGraph,
  createMutation,
  createQuery,
  signal,
  subscribe,
} from "../../src/index.ts";
import {
  predictionEditReceipt,
  prepareMutationPrediction,
  prepareQueryProviderCall,
  querySuccessToken,
  refreshPreparedQuery,
  trackQuerySuccess,
} from "../../src/contract/index.ts";
import { __internal, batch } from "../../src/reactive/engine.ts";
import { testBackend } from "../../src/testing.ts";

async function ledger() {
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
  const graph = createGraph({ contract: { namespace: "ledger", operations: { read, add } } });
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
