import { expect, test } from "bun:test";
import {
  affects,
  callQueryWithProgress,
  createGraph,
  createMutation,
  createQuery,
  queryStoreLifetime,
  subscribe,
} from "../../src/index.ts";
import { testBackend } from "../../src/testing.ts";

test("waits for initial query data and observes mutation-driven refresh without a second initial fetch", async () => {
  const backend = testBackend();
  const query = createQuery({
    name: "items.get",
    key: (index: number) => `items/${index}`,
    fetch: backend.respond<number, string>("items.get"),
  });
  const mutation = createMutation({
    name: "items.set",
    run: backend.perform<{ index: number; value: number }, void>("items.set"),
    affects: [
      affects(query, {
        select: (input: { index: number; value: number }) => input.index,
        on: "revalidate",
      }),
    ],
  });
  const graph = createGraph({
    contract: { namespace: "query-observation", operations: { query, mutation } },
  });
  const store = graph.api.query(0);
  const values: Array<string | undefined> = [];
  const stop = subscribe(store.value, (value) => {
    expect(store.value.peek()).toBe(value);
    values.push(value);
  });

  try {
    const initial = store.ready;

    expect(backend.calls).toHaveLength(1);
    expect(values).toEqual([undefined]);
    backend.resolve(backend.calls[0]!, "0");
    expect(await initial).toBe("0");
    expect(values).toEqual([undefined, "0"]);

    const changed = graph.api.mutation({ index: 0, value: 42 });

    backend.resolve(backend.calls[1]!, undefined);
    await changed;
    expect(backend.calls).toHaveLength(3);
    expect(backend.calls[2]!.input).toBe(0);
    expect(store.status.peek()).toBe("revalidating");
    expect(store.pending.peek()).toBe(true);
    let refreshSettled = false;
    const refreshed = store.ready.then((value) => {
      refreshSettled = true;
      return value;
    });

    await Promise.resolve();
    expect(refreshSettled).toBe(false);
    expect(store.value.peek()).toBe("0");
    expect(backend.calls).toHaveLength(3);

    backend.resolve(backend.calls[2]!, "42");
    expect(await refreshed).toBe("42");
    expect(store.pending.peek()).toBe(false);
    expect(store.status.peek()).toBe("ready");
    expect(values).toEqual([undefined, "0", "42"]);
    expect(await store.ready).toBe("42");

    const retry = store.revalidate();
    const failure = new Error("refresh failed");
    const waitingForRetry = store.ready;

    backend.reject(backend.calls[3]!, failure);
    await expect(waitingForRetry).rejects.toBe(failure);
    await retry;
    expect(store.status.peek()).toBe("failed");
    expect(store.pending.peek()).toBe(false);
    expect(store.error.peek()).toBe(failure);
    expect(store.value.peek()).toBe("42");
  } finally {
    stop();
    graph.dispose();
  }
});

test("a guarded refresh joins with an obsolete request still outstanding", async () => {
  const requests: PromiseWithResolvers<number>[] = [];
  const query = createQuery({
    name: "items.refresh",
    key: () => "items",
    revalidateAfterMs: 0,
    fetch: () => {
      const request = Promise.withResolvers<number>();

      requests.push(request);
      return request.promise;
    },
  });
  const graph = createGraph({ contract: { namespace: "refresh", operations: { query } } });
  const store = graph.api.query();

  try {
    const refresh = store.revalidate();

    expect(requests).toHaveLength(2);
    requests[1]!.resolve(7);
    await refresh;
    expect(store.value.get()).toBe(7);

    // The first transport remains outstanding after the replacement lands.
    const current = callQueryWithProgress(graph.api.query, [], [], () => {});
    const joined = graph.api.query();

    expect(requests).toHaveLength(3);
    expect(current.status.get()).toBe("revalidating");
    expect(joined.pending.get()).toBe(true);

    const obsolete = requests[0]!.promise.catch(() => undefined);

    requests[0]!.reject(new Error("obsolete request"));
    await obsolete;
    expect(store.value.get()).toBe(7);
    expect(current.status.get()).toBe("revalidating");
    expect(store.error.get()).toBeUndefined();

    requests[2]!.resolve(9);
    expect(await joined.ready).toBe(9);
    expect(current.value.get()).toBe(9);
    expect(requests).toHaveLength(3);
  } finally {
    graph.dispose();
  }
});

test("a fresh same-key request owns the query after reset despite late success", async () => {
  const requests: Array<{
    signal: AbortSignal;
    result: PromiseWithResolvers<number>;
  }> = [];
  const query = createQuery({
    name: "items.reset",
    key: (_input: void) => "items",
    fetch: (_input: void, { abortSignal }) => {
      const result = Promise.withResolvers<number>();

      requests.push({ signal: abortSignal, result });
      return result.promise;
    },
  });
  const graph = createGraph({ contract: { namespace: "reset-join", operations: { query } } });
  const store = graph.api.query();
  const lifetime = queryStoreLifetime(store);
  const stop = subscribe(store.status, () => undefined);

  try {
    const reset = graph.reset();

    void reset.catch(() => undefined);
    const current = callQueryWithProgress(graph.api.query, [], [], () => {});
    const joined = graph.api.query();

    expect(lifetime.isCurrent()).toBe(false);
    expect(queryStoreLifetime(current).isCurrent()).toBe(true);
    expect(requests).toHaveLength(2);
    expect(requests[0]!.signal.aborted).toBe(true);
    expect(requests[1]!.signal.aborted).toBe(false);
    expect(current.status.get()).toBe("fetching");
    expect(joined.pending.get()).toBe(true);

    requests[0]!.result.resolve(99);
    await requests[0]!.result.promise;
    expect(current.value.get()).toBeUndefined();
    expect(current.status.get()).toBe("fetching");
    expect(current.error.get()).toBeUndefined();

    requests[1]!.result.resolve(42);
    expect(await joined.ready).toBe(42);
    await reset;
    expect(current.value.get()).toBe(42);
    expect(current.status.get()).toBe("ready");
    expect(lifetime.isCurrent()).toBe(false);
    expect(queryStoreLifetime(current).isCurrent()).toBe(true);
    expect(requests).toHaveLength(2);
  } finally {
    stop();
    graph.dispose();
  }
});

test("a forced refresh wins over a query acquired synchronously by the predecessor abort", async () => {
  const requests: Array<{
    signal: AbortSignal;
    result: PromiseWithResolvers<number>;
  }> = [];
  let onAbort = (): void => undefined;
  const query = createQuery({
    name: "items.abort-join",
    key: (_input: void) => "items",
    fetch: (_input: void, { abortSignal }) => {
      const result = Promise.withResolvers<number>();

      requests.push({ signal: abortSignal, result });
      if (requests.length === 1) abortSignal.addEventListener("abort", onAbort, { once: true });
      return result.promise;
    },
  });
  const graph = createGraph({ contract: { namespace: "abort-join", operations: { query } } });
  const nested: Array<ReturnType<typeof graph.api.query>> = [];

  onAbort = () => {
    nested.push(graph.api.query());
  };
  const store = graph.api.query();

  try {
    const refresh = store.revalidate();

    expect(requests).toHaveLength(3);
    expect(nested).toHaveLength(1);
    expect(requests[0]!.signal.aborted).toBe(true);
    expect(requests[1]!.signal.aborted).toBe(false);
    expect(requests[2]!.signal.aborted).toBe(false);
    expect(store.status.get()).toBe("fetching");

    requests[2]!.result.resolve(42);
    await refresh;
    expect(store.value.get()).toBe(42);
    expect(await nested[0]!.ready).toBe(42);

    requests[1]!.result.resolve(2);
    requests[0]!.result.resolve(1);
    await Promise.all([requests[1]!.result.promise, requests[0]!.result.promise]);
    expect(store.value.get()).toBe(42);
    expect(store.status.get()).toBe("ready");
    expect(store.error.get()).toBeUndefined();
    expect(requests).toHaveLength(3);
  } finally {
    graph.dispose();
  }
});

test("a query reacquired during its initial fetch joins the registered request", async () => {
  const requests: PromiseWithResolvers<number>[] = [];
  let onFetch = (): void => undefined;
  const query = createQuery({
    name: "items.fetch-join",
    key: () => "items",
    fetch: () => {
      const result = Promise.withResolvers<number>();

      requests.push(result);
      if (requests.length === 1) onFetch();
      return result.promise;
    },
  });
  const graph = createGraph({ contract: { namespace: "fetch-join", operations: { query } } });
  const nested: Array<ReturnType<typeof graph.api.query>> = [];

  onFetch = () => {
    nested.push(graph.api.query());
  };

  try {
    const store = graph.api.query();

    expect(requests).toHaveLength(1);
    expect(nested).toHaveLength(1);
    expect(store.status.get()).toBe("fetching");
    expect(nested[0]!.pending.get()).toBe(true);

    requests[0]!.resolve(42);
    expect(await store.ready).toBe(42);
    expect(await nested[0]!.ready).toBe(42);
    expect(requests).toHaveLength(1);
  } finally {
    graph.dispose();
  }
});
