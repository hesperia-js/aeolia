import { expect, jest, test } from "bun:test";
import {
  adopt,
  affects,
  createGraph,
  createMutation,
  createQuery,
  createStore,
  createStream,
  project,
  queryStoreLifetime,
  snapshot,
  subscribe,
} from "../../src/index.ts";
import { createStreamScope } from "../../src/contract/index.ts";
import { __internal as reactive } from "../../src/reactive.ts";
import { subscribe as subscribeReactive } from "../../src/reactive/index.ts";
import { testBackend } from "../../src/testing.ts";

for (const end of ["scope", "dispose", "abort"] as const) {
  for (const mode of ["store", "facets"] as const) {
    test(`retiring a scoped Stream detaches its ${mode} listeners (${end})`, async () => {
      const backend = testBackend();
      const sensor = createStream({
        name: "sensor",
        key: () => "inlet",
        open: backend.stream<void, number>("sensor"),
      });
      const controller = new AbortController();
      const faults: unknown[] = [];
      const graph = createGraph({
        contract: { namespace: "sensors", operations: { sensor } },
        abortSignal: controller.signal,
        onUnobservedFault: (fault) => faults.push(fault),
      });
      const scope = createStreamScope(graph);
      const other = createStreamScope(graph);
      const { store } = scope.bind(sensor, graph.api.sensor).prepare(undefined);
      const sibling = other.bind(sensor, graph.api.sensor).prepare(undefined).store;
      const observations: unknown[] = [];
      const separate: unknown[] = [];
      const record = (value: unknown) => observations.push(value);
      const facets = [store.value, store.available, store.status, store.pending, store.error];

      store.set(1);
      sibling.set(3);
      const stops =
        mode === "store"
          ? [subscribe(store, record)]
          : [
              subscribe(store.value, record),
              subscribe(store.available, record),
              subscribe(store.status, record),
              subscribe(store.pending, record),
              subscribe(store.error, record),
            ];
      const stopSibling = subscribe(sibling, (value) => separate.push(value));

      try {
        expect(observations).toEqual(mode === "store" ? [1] : [1, true, "empty", false, undefined]);
        store.set(2);
        expect(observations.at(-1)).toBe(2);
        expect(reactive.isLive(store.value)).toBe(true);
        const before = observations.slice();

        if (end === "scope") {
          await scope.retire();
          expect(graph.active).toBe(true);
          sibling.set(4);
          expect(separate).toEqual([3, 4]);
        } else {
          if (end === "abort") controller.abort();
          else graph.dispose();

          expect(graph.active).toBe(false);
          await graph.retire();
          expect(separate).toEqual([3]);
        }

        for (const facet of facets) expect(reactive.isLive(facet)).toBe(false);
        expect(observations).toEqual(before);
        expect(faults).toEqual([]);
        expect(() => store.set(5)).toThrow();
      } finally {
        for (const stop of stops) {
          stop();
          stop();
        }

        stopSibling();
        await graph.retire();
      }
    });
  }
}

async function flush() {
  for (let turn = 0; turn < 5; turn++) await Promise.resolve();
}

for (const action of ["open", "dispose", "abort"] as const) {
  test(`a first subscription respects graph lifetime during prediction replay (${action})`, async () => {
    const provider = Promise.withResolvers<void>();
    const controller = new AbortController();
    const query = createQuery({ name: "get", key: () => "item", fetch: async () => 11 });
    let atReplay: (() => void) | undefined;
    const mutation = createMutation({
      name: "set",
      run: (_input: number) => provider.promise,
      affects: [
        affects(query, {
          select: (_input: number) => undefined,
          on: "revalidate",
          optimistic: (_current, value) => {
            atReplay?.();
            return value;
          },
        }),
      ],
    });
    const graph = createGraph({
      contract: { namespace: "subscription", operations: { query, mutation } },
      abortSignal: controller.signal,
    });
    const store = graph.api.query(undefined);

    expect(await store.ready).toBe(11);
    const pending = graph.api.mutation(27);
    const seen: unknown[] = [];
    let replayed = false;

    atReplay = () => {
      atReplay = undefined;
      replayed = true;
      if (action === "abort") controller.abort();
      if (action === "dispose") graph.dispose();
    };
    const listen = () => subscribe(store.value, (value) => seen.push([value, graph.active]));

    try {
      if (action === "open") {
        const stop = listen();

        expect(seen).toEqual([[27, true]]);
        stop();
        stop();
      } else {
        expect(listen).toThrow("disposed");
        expect(graph.active).toBe(false);
        expect(listen).toThrow("disposed");
        expect(seen).toEqual([]);
      }

      expect(replayed).toBe(true);
    } finally {
      provider.resolve();
      await pending;
      await graph.retire();
    }
  });
}

test("graph retirement detaches active Store and Query subscriptions before invalidation", async () => {
  const query = createQuery({
    name: "sample",
    key: (key: string) => key,
    fetch: async (key: string) => key.length,
  });
  const faults: unknown[] = [];
  const graph = createGraph({
    contract: { namespace: "retirement", operations: { query } },
    onUnobservedFault: (fault) => faults.push(fault),
  });
  const left = graph.api.query("left");
  const right = graph.api.query("right");
  const extra = graph.at("extra");

  extra.set(21);
  expect(await Promise.all([left.ready, right.ready])).toEqual([4, 5]);
  const values: unknown[] = [];
  const stops = [
    subscribe(left.value, (value) => values.push([value, right.value.get()])),
    subscribeReactive(right.value, (value) => values.push(value)),
    subscribe(extra.value, (value) => values.push(value)),
    subscribe(left, (value) => values.push(value)),
    subscribe(left.available, (value) => values.push(value)),
    subscribe(left.status, (value) => values.push(value)),
    subscribe(left.pending, (value) => values.push(value)),
    subscribe(left.error, (value) => values.push(value)),
  ];

  try {
    expect(values).toEqual([[4, 5], 5, 21, 4, true, "ready", false, undefined]);
    extra.set(22);
    expect(values.at(-1)).toBe(22);
    const before = values.slice();

    await graph.retire();
    expect(values).toEqual(before);
    expect(faults).toEqual([]);
    expect(() => left.value.get()).toThrow("disposed");
    expect(() => extra.set(23)).toThrow("disposed");
  } finally {
    for (const stop of stops) {
      stop();
      stop();
    }

    await graph.retire();
  }
});

test("dispose cancels a pending Query with live subscriptions and joins its provider", async () => {
  const backend = testBackend();
  const query = createQuery({
    name: "held",
    key: () => "held",
    fetch: backend.respond<void, number>("held"),
  });
  const graph = createGraph({ contract: { namespace: "held", operations: { query } } });
  const store = graph.api.query();
  const call = backend.calls[0]!;
  const values: unknown[] = [];
  const stop = subscribe(store.value, (value) => values.push(value));
  let released = false;
  const stopProgress = subscribe(store.progress, (value) => values.push(value.status));

  try {
    expect(values).toHaveLength(2);
    expect(call.aborted).toBe(false);
    const before = values.slice();

    graph.dispose();
    expect(call.aborted).toBe(true);
    const retired = graph.retire();
    let joined = false;

    void retired.then(() => {
      joined = true;
    });
    await flush();
    expect(joined).toBe(false);
    backend.resolve(call, 42);
    released = true;
    await retired;
    expect(joined).toBe(true);
    expect(values).toEqual(before);
    expect(() => store.progress.get()).toThrow("disposed");
  } finally {
    stop();
    stopProgress();
    if (!released) backend.resolve(call, 42);
    await graph.retire();
  }
});

test("reset keeps active subscriptions and retirement inside delivery stops siblings", async () => {
  const graph = createGraph({ contract: { namespace: "counts", operations: {} } });
  const store = graph.at("count");
  const first: unknown[] = [];
  const second: unknown[] = [];
  const stop = subscribe(store.value, (value) => {
    first.push(value);
    if (value === 3) graph.dispose();
  });
  const stopSibling = subscribeReactive(store.value, (value) => second.push(value));

  try {
    store.set(1);
    await graph.reset();
    store.set(2);
    expect(first).toEqual([undefined, 1, undefined, 2]);
    expect(second).toEqual(first);
    store.set(3);
    expect(first.at(-1)).toBe(3);
    expect(second.at(-1)).toBe(2);
    await graph.retire();
  } finally {
    stop();
    stopSibling();
    await graph.retire();
  }
});

test("query lifetime observes idle collection without retaining the query", async () => {
  jest.useFakeTimers();
  jest.setSystemTime(0);

  const query = createQuery({
    name: "query-lifetime",
    key: () => "same-query",
    fetch: async () => 0,
  });
  const graph = createGraph({
    contract: { namespace: "query-lifetime", operations: { query } },
    idleMs: 10,
  });
  const source = graph.api.query(undefined, { initial: 1 });
  const original = queryStoreLifetime(source);
  const states: boolean[] = [];
  const stop = subscribe(original.active, (active) => states.push(active));

  try {
    await flush();
    jest.advanceTimersByTime(11);
    expect(states).toEqual([true, false]);
    expect(original.isCurrent()).toBe(false);
    expect(source.value.get()).toBeUndefined();

    const next = graph.api.query(undefined, { initial: 1 });

    expect(next.value).toBe(source.value);
    expect(queryStoreLifetime(next).isCurrent()).toBe(true);
    expect(queryStoreLifetime(source).active.get()).toBe(false);
  } finally {
    stop();
    await graph.retire();
    jest.clearAllTimers();
    jest.useRealTimers();
  }
});

test("query lifetime ends during reset and on graph disposal without refreshing", async () => {
  const originalFetch = Promise.withResolvers<number>();
  let fetches = 0;
  let currentDuringAbort: boolean | undefined;
  let lifetime: ReturnType<typeof queryStoreLifetime>;
  const query = createQuery({
    name: "reset-lifetime",
    key: () => "same-query",
    fetch: (_input: void, { abortSignal }) => {
      fetches++;
      abortSignal.addEventListener(
        "abort",
        () => {
          currentDuringAbort = lifetime.isCurrent();
        },
        { once: true },
      );

      return originalFetch.promise;
    },
  });
  const graph = createGraph({ contract: { namespace: "reset-lifetime", operations: { query } } });
  const first = graph.api.query();

  lifetime = queryStoreLifetime(first);
  const originalStates: boolean[] = [];
  const stop = subscribe(lifetime.active, (active) => originalStates.push(active));

  try {
    await graph.reset();
    expect(currentDuringAbort).toBe(false);
    expect(originalStates).toEqual([true, false]);
    expect(fetches).toBe(1);

    const next = graph.api.query(undefined, { initial: 2 });
    const successor = queryStoreLifetime(next);
    const nextStates: boolean[] = [];
    const stopNext = subscribe(successor.active, (active) => nextStates.push(active));

    try {
      expect(queryStoreLifetime(first).isCurrent()).toBe(false);
      graph.dispose();
      expect(successor.isCurrent()).toBe(false);
      expect(nextStates).toEqual([true, false]);
    } finally {
      stopNext();
    }
  } finally {
    stop();
    originalFetch.resolve(1);
    await graph.retire();
  }
});

function fixture(idleMs?: number) {
  const backend = testBackend();
  const stream = createStream({
    name: "values",
    key: (key: string) => `values/${key}`,
    open: backend.stream<string, number | undefined>("values"),
  });
  const graph = createGraph({
    contract: { namespace: "presence", operations: { stream } },
    idleMs,
  });

  return { backend, stream, graph };
}

test("store subscription skips absence but delivers a real undefined and retained values", async () => {
  const { backend, graph } = fixture();
  const store = graph.api.stream("one");
  const values: Array<number | undefined> = [];
  const raw: Array<number | undefined> = [];
  const stop = subscribe(store, (value) => values.push(value));
  const stopRaw = subscribe(store.value, (value) => raw.push(value));

  try {
    expect(values).toStrictEqual([]);
    expect(raw).toStrictEqual([undefined]);
    backend.emit("values", undefined);
    await flush();
    expect(values).toStrictEqual([undefined]);
    backend.emit("values", 1);
    await flush();
    backend.emit("values", 1);
    await flush();
    expect(values).toStrictEqual([undefined, 1]);
    const late: Array<number | undefined> = [];
    const stopLate = subscribe(store, (value) => late.push(value));

    expect(late).toStrictEqual([1]);
    stopLate();
    stop();
    backend.emit("values", 2);
    await flush();
    expect(values).toStrictEqual([undefined, 1]);
  } finally {
    stop();
    stopRaw();
    graph.dispose();
  }
});

test("explicit initial undefined is present even while the stream is waiting", () => {
  const { graph } = fixture();
  const store = graph.api.stream("seed", { initial: undefined });
  const values: Array<number | undefined> = [];
  const stop = subscribe(store, (value) => values.push(value));

  expect(values).toStrictEqual([undefined]);
  expect(store.pending.get()).toBe(true);
  stop();
  graph.dispose();
});

test("closing or failing a stream without an emission does not fabricate a value", async () => {
  for (const reason of [undefined, new Error("source failed")]) {
    const { backend, graph } = fixture();
    const store = graph.api.stream("empty");
    const values: Array<number | undefined> = [];
    const stop = subscribe(store, (value) => values.push(value));

    backend.end("values", reason);
    await flush();
    expect(values).toStrictEqual([]);
    expect(store.pending.get()).toBe(false);
    expect(store.status.get()).toBe(reason === undefined ? "closed" : "failed");
    stop();
    graph.dispose();
  }
});

test("query results and direct writes establish presence without placeholder callbacks", async () => {
  const backend = testBackend();
  const query = createQuery({
    name: "get",
    key: () => "query",
    fetch: backend.respond<void, number | undefined>("get"),
  });
  const local = createStore({ name: "local", initial: undefined as number | undefined });
  const graph = createGraph({ contract: { namespace: "presence", operations: { query, local } } });
  const store = graph.api.query(undefined);
  const values: Array<number | undefined> = [];
  const stop = subscribe(store, (value) => values.push(value));
  const localValues: Array<number | undefined> = [];
  const stopLocal = subscribe(graph.api.local(), (value) => localValues.push(value));

  try {
    expect(localValues).toStrictEqual([undefined]);
    expect(values).toStrictEqual([]);
    const ready = store.ready;

    backend.resolve(backend.calls[0]!, undefined);
    await ready;
    expect(values).toStrictEqual([undefined]);
    store.set(2);
    store.set(2);
    expect(values).toStrictEqual([undefined, 2]);
  } finally {
    stop();
    stopLocal();
    graph.dispose();
  }
});

test("adoption establishes presence for a held empty stream store", () => {
  const source = fixture();
  const seeded = source.graph.api.stream("adopt", { initial: undefined, snapshot: true });
  const encoded = snapshot(source.graph);
  const target = fixture();
  const store = target.graph.api.stream("adopt", { snapshot: true });
  const values: Array<number | undefined> = [];
  const stop = subscribe(store, (value) => values.push(value));

  expect(values).toStrictEqual([]);
  adopt(target.graph, encoded);
  expect(values).toStrictEqual([undefined]);
  expect(seeded.value.get()).toBeUndefined();
  stop();
  target.graph.dispose();
  source.graph.dispose();
});

test("projections retain seeds and consume repeated source events independently of store equality", async () => {
  const { graph, backend, stream } = fixture();
  const accumulation = project(graph, stream, "projection", { kind: "accumulate", max: 5 });
  const reduction = project(graph, stream, "projection", {
    kind: "reduce",
    initial: 0,
    step: (count) => count + 1,
  });
  const arrays: Array<readonly (number | undefined)[]> = [];
  const counts: number[] = [];
  const stopArray = subscribe(accumulation, (value) => arrays.push(value));
  const stopCount = subscribe(reduction, (value) => counts.push(value));

  try {
    expect(arrays).toStrictEqual([[]]);
    expect(counts).toEqual([0]);
    backend.emit("values", 1);
    await flush();
    backend.emit("values", 1);
    await flush();
    expect(arrays).toStrictEqual([[], [1], [1, 1]]);
    expect(counts).toEqual([0, 1, 2]);
  } finally {
    stopArray();
    stopCount();
    graph.dispose();
  }
});

test("store subscription respects forced same-reference changes and callback writes", () => {
  const item = { count: 0 };
  const local = createStore({ name: "item", initial: item, equals: () => false });
  const graph = createGraph({ contract: { namespace: "presence", operations: { local } } });
  const store = graph.api.local();
  const counts: number[] = [];
  const stop = subscribe(store, (value) => {
    counts.push(value.count);
    if (value.count === 1) store.set({ count: 2 });
  });

  item.count = 1;
  store.set(item);
  expect(counts).toEqual([0, 1, 2]);
  stop();
  store.set({ count: 3 });
  expect(counts).toEqual([0, 1, 2]);
  graph.dispose();
});

test("an empty held store can become present through a direct undefined write", () => {
  const { graph } = fixture();
  const store = graph.api.stream("direct");
  const values: Array<number | undefined> = [];
  const stop = subscribe(store, (value) => values.push(value));

  expect(values).toStrictEqual([]);
  store.set(undefined);
  expect(values).toStrictEqual([undefined]);
  store.set(undefined);
  expect(values).toStrictEqual([undefined]);
  stop();
  graph.dispose();
});

test("store subscriptions retain live streams and release them after unsubscribe or setup failure", async () => {
  jest.useFakeTimers();
  jest.setSystemTime(0);
  const { graph, backend } = fixture(1);

  try {
    const store = graph.api.stream("live");
    const stop = subscribe(store, () => undefined);

    await flush();
    jest.advanceTimersByTime(5);
    expect(backend.calls[0]!.aborted).toBe(false);
    stop();
    await flush();
    jest.advanceTimersByTime(1);
    expect(backend.calls[0]!.aborted).toBe(true);

    const seeded = graph.api.stream("throwing", { initial: 3 });
    const failure = new Error("observer failed");

    expect(() =>
      subscribe(seeded, () => {
        throw failure;
      }),
    ).toThrow(failure);
    await flush();
    jest.advanceTimersByTime(2);
    expect(backend.calls[1]!.aborted).toBe(true);
  } finally {
    graph.dispose();
    jest.clearAllTimers();
    jest.useRealTimers();
  }
});

test("an optimistic value is observable before the first committed query result", async () => {
  const backend = testBackend();
  const query = createQuery({
    name: "get",
    key: () => "item",
    fetch: backend.respond<void, number>("get"),
  });
  const mutation = createMutation({
    name: "set",
    run: backend.perform<number, void>("set"),
    affects: [
      affects(query, {
        select: (_value: number) => undefined,
        on: "revalidate",
        optimistic: (_old, value) => value,
      }),
    ],
  });
  const graph = createGraph({
    contract: { namespace: "presence", operations: { query, mutation } },
  });
  const store = graph.api.query(undefined);
  const values: number[] = [];
  const stop = subscribe(store, (value) => values.push(value));

  try {
    const changed = graph.api.mutation(42);

    expect(values).toStrictEqual([42]);
    backend.resolve(backend.calls[1]!, undefined);
    await changed;
    const ready = store.ready;

    backend.resolve(backend.calls[2]!, 42);
    expect(await ready).toBe(42);
    expect(values).toStrictEqual([42]);
  } finally {
    stop();
    graph.dispose();
  }
});

test("an empty store rejects a non-callable observer at registration", () => {
  const { graph } = fixture();

  try {
    const store = graph.api.stream("invalid-observer");

    expect(() => subscribe(store, null as never)).toThrow(TypeError);
  } finally {
    graph.dispose();
  }
});
