import { afterEach, beforeEach, describe, expect, it, jest } from "bun:test";
import { Fault, onFault } from "../../src/fault.ts";
import { subscribe, watch } from "../../src/reactive.ts";
import { createGraph, prepareQueryProviderCall } from "../../src/contract/index.ts";
import { snapshot } from "../../src/realm.ts";
import { preparePassiveTransferClaim } from "../../src/index.ts";
import {
  affects,
  defineContract,
  createMutation,
  createQuery,
  createStore,
} from "../../src/contract/index.ts";
import { testBackend } from "../../src/testing.ts";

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
}

function userQuery(backend: ReturnType<typeof testBackend>) {
  return createQuery({
    name: "users.get",
    key: (input: { readonly id: string }) => `users/${input.id}`,
    fetch: backend.respond<{ readonly id: string }, { readonly id: string }>("users.get"),
  });
}

describe("query stores and freshness", () => {
  it("joins the current refresh after a finite deadline and synchronous abort reentry", async () => {
    type Input = { readonly id: string; readonly source: string };
    const requests: Array<{
      source: string;
      at: number;
      signal: AbortSignal;
      result: PromiseWithResolvers<number>;
    }> = [];
    let onAbort = (): void => undefined;
    const query = createQuery({
      name: "users.deadline-join",
      key: (input: Input) => input.id,
      fetch: (input: Input, { abortSignal }) => {
        const result = Promise.withResolvers<number>();

        requests.push({ source: input.source, at: Date.now(), signal: abortSignal, result });
        if (requests.length === 2) abortSignal.addEventListener("abort", onAbort, { once: true });
        return result.promise;
      },
    });
    const graph = createGraph({
      contract: defineContract({ namespace: "deadlines", operations: { query } }),
    });
    const slowInput: Input = { id: "shared", source: "slow" };
    const fastInput: Input = { id: "shared", source: "fast" };
    const nestedInput: Input = { id: "shared", source: "nested" };
    const nested: Array<ReturnType<typeof graph.api.query>> = [];
    let nestedReady: Promise<number> | undefined;

    onAbort = () => {
      const acquired = graph.api.query(nestedInput, { revalidateAfterMs: 5 });

      nested.push(acquired);
      nestedReady = acquired.ready;
      void nestedReady.catch(() => undefined);
    };

    let stop: (() => void) | undefined;

    try {
      const slow = graph.api.query(slowInput, { revalidateAfterMs: 50 });
      const ready = slow.ready;

      requests[0]!.result.resolve(7);
      expect(await ready).toBe(7);
      const values: number[] = [];

      stop = subscribe(slow.value, (value) => {
        if (value !== undefined) values.push(value);
      });

      jest.advanceTimersByTime(1);
      const fast = graph.api.query(fastInput, { revalidateAfterMs: 5 });

      expect(fast.status.get()).toBe("ready");
      jest.advanceTimersByTime(3);
      expect(requests).toHaveLength(1);
      jest.advanceTimersByTime(1);
      expect(requests.map(({ source, at }) => [source, at])).toStrictEqual([
        ["slow", 0],
        ["fast", 5],
      ]);
      expect(slow.status.get()).toBe("revalidating");

      const forced = slow.revalidate();

      expect(requests.map(({ source, at }) => [source, at])).toStrictEqual([
        ["slow", 0],
        ["fast", 5],
        ["nested", 5],
        ["slow", 5],
      ]);
      expect(nested).toHaveLength(1);
      expect(requests[1]!.signal.aborted).toBe(true);
      expect(requests[2]!.signal.aborted).toBe(false);
      expect(requests[3]!.signal.aborted).toBe(false);
      expect(fast.status.get()).toBe("revalidating");

      requests[3]!.result.resolve(9);
      await forced;
      expect(await nestedReady).toBe(9);
      expect(values).toStrictEqual([7, 9]);

      requests[2]!.result.resolve(2);
      requests[1]!.result.reject(new Error("obsolete timed request"));
      await Promise.allSettled([requests[1]!.result.promise, requests[2]!.result.promise]);
      await flush();
      expect(slow.value.get()).toBe(9);
      expect(fast.status.get()).toBe("ready");
      expect(slow.error.get()).toBeUndefined();
      expect(values).toStrictEqual([7, 9]);

      const equal = slow.revalidate();

      expect(requests.map(({ source, at }) => [source, at])).toStrictEqual([
        ["slow", 0],
        ["fast", 5],
        ["nested", 5],
        ["slow", 5],
        ["slow", 5],
      ]);
      requests[4]!.result.resolve(9);
      await equal;
      expect(values).toStrictEqual([7, 9]);
      expect(slow.status.get()).toBe("ready");
    } finally {
      stop?.();
      graph.dispose();
    }
  });

  it("uses member calls as the fetch trigger and keeps reads inert", async () => {
    const backend = testBackend();
    const query = userQuery(backend);
    const graph = createGraph({
      contract: defineContract({ namespace: "operations", operations: { query } }),
    });
    const reached = graph.at("users/read-only");

    expect(reached.value.get()).toBeUndefined();
    expect(reached.value.peek()).toBeUndefined();
    await flush();
    expect(backend.calls).toHaveLength(0);

    const first = graph.api.query({ id: "read-only" });

    expect(backend.calls).toHaveLength(1);
    expect(first.status.get()).toBe("fetching");
    expect(first.pending.get()).toBe(true);
    expect(first.value.get()).toBeUndefined();
    expect(backend.calls).toHaveLength(1);
    backend.resolve(backend.calls[0]!, { id: "read-only" });
    await flush();
    expect(first.value.get()).toEqual({ id: "read-only" });
    expect(first.status.get()).toBe("ready");
    graph.dispose();
  });

  it("shares one store/request while retaining per-caller status and pending", async () => {
    const backend = testBackend();
    const query = createQuery({
      name: "users.get",
      key: (input: { id: string }) => `users/${input.id}`,
      revalidateAfterMs: 50,
      fetch: backend.respond("users.get"),
    });
    const graph = createGraph({
      contract: defineContract({ namespace: "operations", operations: { query } }),
    });
    const short = graph.api.query({ id: "7" }, { revalidateAfterMs: 5 });
    const long = graph.api.query({ id: "7" }, { revalidateAfterMs: 50 });

    expect(short.value).toBe(long.value);
    expect(short.key).toBe(long.key);
    expect(short.pending).not.toBe(long.pending);
    expect(short.status).not.toBe(long.status);
    expect(backend.calls).toHaveLength(1);
    backend.resolve(backend.calls[0]!, { id: "7" });
    await flush();
    jest.advanceTimersByTime(6);
    expect(short.status.get()).toBe("stale");
    expect(short.pending.get()).toBe(false);
    expect(long.status.get()).toBe("ready");
    // Reading the shared value does not choose a caller or issue a request.
    expect(long.value.get()).toEqual({ id: "7" });
    expect(backend.calls).toHaveLength(1);
    const refresh = short.revalidate();

    expect(short.status.get()).toBe("revalidating");
    expect(short.pending.get()).toBe(true);
    expect(long.status.get()).toBe("revalidating");
    expect(long.pending.get()).toBe(true);
    backend.resolve(backend.calls[1]!, { id: "8" });
    await refresh;
    graph.dispose();
  });

  it("retains different windows when two callers reuse the same input object", async () => {
    const backend = testBackend();
    const query = createQuery({
      name: "identity-window.query",
      key: (input: { id: string }) => input.id,
      fetch: backend.respond("identity-window.query"),
    });
    const graph = createGraph({
      contract: defineContract({ namespace: "operations", operations: { query } }),
    });
    const input = { id: "same-object" };
    const slow = graph.api.query(input, { revalidateAfterMs: 100 });
    const fast = graph.api.query(input, { revalidateAfterMs: 10 });

    backend.resolve(backend.calls[0]!, { id: "base" });
    await flush();
    const stop = watch(slow.value, () => undefined);

    jest.advanceTimersByTime(11);

    expect(backend.calls).toHaveLength(2);
    expect(fast.status.get()).toBe("revalidating");
    stop();
    graph.dispose();
  });

  it("publishes each caller window without fetching when value is not live", async () => {
    const backend = testBackend();
    const query = createQuery({
      name: "window-status.query",
      key: () => "window-status",
      fetch: backend.respond<undefined, number>("window-status.query"),
    });
    const graph = createGraph({
      contract: defineContract({ namespace: "operations", operations: { query } }),
    });
    const short = graph.api.query(undefined, { revalidateAfterMs: 5 });
    const long = graph.api.query(undefined, { revalidateAfterMs: 50 });

    backend.resolve(backend.calls[0]!, 1);
    await flush();

    jest.advanceTimersByTime(6);
    expect(short.status.get()).toBe("stale");
    expect(long.status.get()).toBe("ready");
    expect(backend.calls).toHaveLength(1);

    jest.advanceTimersByTime(44);
    expect(long.status.get()).toBe("stale");
    expect(backend.calls).toHaveLength(1);
    graph.dispose();
  });

  it("arms the first finite deadline when a ready callback adds a caller", async () => {
    const backend = testBackend();
    const query = userQuery(backend);
    const graph = createGraph({
      contract: defineContract({ namespace: "operations", operations: { query } }),
    });
    const input = { id: "joined" };
    const original = graph.api.query(input);
    const ready = original.ready;
    const joined: ReturnType<typeof graph.api.query>[] = [];
    const stop = subscribe(original.status, (status) => {
      if (status === "ready" && joined.length === 0)
        joined.push(graph.api.query(input, { revalidateAfterMs: 5 }));
    });

    backend.resolve(backend.calls[0]!, input);
    await ready;
    expect(joined).toHaveLength(1);
    expect(joined[0]!.status.get()).toBe("ready");
    jest.advanceTimersByTime(5);
    expect(joined[0]!.status.get()).toBe("stale");
    expect(original.status.get()).toBe("ready");
    expect(backend.calls).toHaveLength(1);
    stop();
    graph.dispose();
  });

  it("replaces a retired unlimited caller with an earlier finite deadline", async () => {
    const backend = testBackend();
    const query = userQuery(backend);
    const graph = createGraph({
      contract: defineContract({ namespace: "operations", operations: { query } }),
    });
    const input = { id: "replacement" };
    const slow = graph.api.query(input, { revalidateAfterMs: 50 });
    const provider = prepareQueryProviderCall(graph.api.query, [input], []);
    const unlimited = provider.acquire();
    const ready = slow.ready;

    backend.resolve(backend.calls[0]!, input);
    await ready;
    const stop = watch(slow.value, () => undefined);

    jest.advanceTimersByTime(1);
    provider.close();
    await provider.retired;
    const fast = graph.api.query(input, { revalidateAfterMs: 5 });

    jest.advanceTimersByTime(3);
    expect(backend.calls).toHaveLength(1);
    expect(fast.status.get()).toBe("ready");
    jest.advanceTimersByTime(1);
    expect(backend.calls).toHaveLength(2);
    expect(fast.status.get()).toBe("revalidating");
    expect(unlimited.status.get()).toBe("ready");
    stop();
    graph.dispose();
  });

  it("preserves a deadline added by a reentrant window getter", async () => {
    const backend = testBackend();
    const query = userQuery(backend);
    const graph = createGraph({
      contract: defineContract({ namespace: "operations", operations: { query } }),
    });
    const input = { id: "getter" };
    const slow = graph.api.query(input, {
      get revalidateAfterMs() {
        graph.api.query(input, { revalidateAfterMs: 5 });
        return 50;
      },
    });
    const stop = watch(slow.value, () => undefined);
    const ready = slow.ready;

    backend.resolve(backend.calls[0]!, input);
    await ready;
    jest.advanceTimersByTime(5);
    expect(backend.calls).toHaveLength(2);
    expect(slow.status.get()).toBe("revalidating");
    stop();
    graph.dispose();
  });

  it("uses the new deadline after collection and landing at the same clock time", async () => {
    const backend = testBackend();
    const query = userQuery(backend);
    const graph = createGraph({
      contract: defineContract({ namespace: "operations", operations: { query } }),
      idleMs: 0,
    });
    const input = { id: "same-clock" };
    const slow = graph.api.query(input, { revalidateAfterMs: 50 });
    const stopSlow = watch(slow.value, () => undefined);
    const ready = slow.ready;

    backend.resolve(backend.calls[0]!, input);
    await ready;
    stopSlow();
    await flush();
    expect(Date.now()).toBe(0);
    expect(slow.value.get()).toBeUndefined();

    const fast = graph.api.query(input, { revalidateAfterMs: 5 });
    const stopFast = watch(fast.value, () => undefined);
    const rejoined = fast.ready;

    backend.resolve(backend.calls[1]!, input);
    await rejoined;
    expect(Date.now()).toBe(0);
    jest.advanceTimersByTime(5);
    expect(backend.calls).toHaveLength(3);
    expect(fast.status.get()).toBe("revalidating");
    stopFast();
    graph.dispose();
  });

  it("preserves a finite deadline when a held caller rejoins after idle collection", async () => {
    const backend = testBackend();
    const query = userQuery(backend);
    const graph = createGraph({
      contract: defineContract({ namespace: "operations", operations: { query } }),
      idleMs: 20,
    });
    const input = { id: "rejoined" };
    const finite = graph.api.query(input, { revalidateAfterMs: 5 });
    const ready = finite.ready;

    backend.resolve(backend.calls[0]!, input);
    await ready;
    const stop = watch(finite.value, () => undefined);

    stop();
    await flush();
    jest.advanceTimersByTime(21);
    expect(finite.value.get()).toBeUndefined();

    const unlimited = graph.api.query(input);
    const rejoined = finite.ready;

    backend.resolve(backend.calls[1]!, input);
    await rejoined;
    expect(finite.status.get()).toBe("ready");
    jest.advanceTimersByTime(5);
    expect(finite.status.get()).toBe("stale");
    expect(unlimited.status.get()).toBe("ready");
    expect(backend.calls).toHaveLength(2);
    graph.dispose();
  });

  it("refreshes a stale query on value activation without a finite deadline", async () => {
    const backend = testBackend();
    const query = userQuery(backend);
    const invalidate = createMutation({
      name: "users.invalidate",
      affects: [affects(query, { select: (input: { id: string }) => input })],
      run: async (_input: { id: string }) => undefined,
    });
    const graph = createGraph({
      contract: defineContract({ namespace: "operations", operations: { query, invalidate } }),
    });
    const input = { id: "invalidated" };
    const result = graph.api.query(input);
    const ready = result.ready;

    backend.resolve(backend.calls[0]!, input);
    await ready;
    await graph.api.invalidate(input);
    expect(result.status.get()).toBe("stale");
    expect(backend.calls).toHaveLength(1);
    const stop = watch(result.value, () => undefined);

    jest.advanceTimersByTime(1);
    expect(backend.calls).toHaveLength(2);
    const refreshed = result.ready;

    backend.resolve(backend.calls[1]!, { id: "refreshed" });
    expect(await refreshed).toStrictEqual({ id: "refreshed" });
    stop();
    graph.dispose();
  });

  it("discards a passive finite claim without fetching or preventing a later finite deadline", async () => {
    const backend = testBackend();
    const query = userQuery(backend);
    const graph = createGraph({
      contract: defineContract({ namespace: "operations", operations: { query } }),
    });
    const input = { id: "passive-window" };
    const unlimited = graph.api.query(input);
    const ready = unlimited.ready;

    backend.resolve(backend.calls[0]!, input);
    await ready;
    const finite = graph.api.query(input, { revalidateAfterMs: 5 });
    const claim = preparePassiveTransferClaim(graph, graph.api.query, input, {
      revalidateAfterMs: 10,
    });

    expect(backend.calls).toHaveLength(1);
    claim.discard();
    claim.discard();
    await claim.retired;
    const stop = subscribe(unlimited.status, () => undefined);

    expect(finite.value).toBe(unlimited.value);
    expect(finite.status.get()).toBe("ready");
    jest.advanceTimersByTime(5);
    expect(finite.status.get()).toBe("stale");
    expect(unlimited.status.get()).toBe("ready");
    expect(backend.calls).toHaveLength(1);
    stop();
    graph.dispose();
  });

  it("keeps finite and unlimited windows distinct across reset and disposal", async () => {
    const backend = testBackend();
    const query = userQuery(backend);
    const graph = createGraph({
      contract: defineContract({ namespace: "operations", operations: { query } }),
    });
    const input = { id: "reset-windows" };
    const finite = graph.api.query(input, { revalidateAfterMs: 5 });
    const unlimited = graph.api.query(input);
    const ready = finite.ready;

    backend.resolve(backend.calls[0]!, input);
    await ready;
    const stop = watch(finite.value, () => undefined);
    const reset = graph.reset();

    await flush();
    expect(backend.calls).toHaveLength(2);
    backend.resolve(backend.calls[1]!, input);
    await reset;
    expect(finite.status.get()).toBe("ready");
    expect(unlimited.status.get()).toBe("ready");

    stop();
    jest.advanceTimersByTime(5);
    expect(finite.status.get()).toBe("stale");
    expect(unlimited.status.get()).toBe("ready");
    expect(backend.calls).toHaveLength(2);
    graph.dispose();
    graph.dispose();
    jest.advanceTimersByTime(50);
    expect(backend.calls).toHaveLength(2);
    expect(() => finite.status.get()).toThrow();
  });

  it("treats omitted value identity options as no opinion", () => {
    const backend = testBackend();
    const query = createQuery({
      name: "identity.query",
      key: () => "identity",
      fetch: backend.respond("identity.query"),
    });
    const graph = createGraph({
      contract: defineContract({ namespace: "operations", operations: { query } }),
    });

    graph.api.query(undefined, { initial: 1 });
    expect(() => graph.api.query(undefined, { snapshot: false })).not.toThrow();
    expect(snapshot(graph).entries).not.toHaveProperty("identity");
    graph.dispose();
  });

  it("rejects a first caller that contradicts query-level value identity", () => {
    const backend = testBackend();
    const declaredEquals = (left: number, right: number) => left === right;
    const callerEquals = (left: number, right: number) => left === right;
    const query = createQuery({
      name: "identity-conflict.query",
      key: () => "identity-conflict",
      equals: declaredEquals,
      snapshot: true,
      fetch: backend.respond<undefined, number>("identity-conflict.query"),
    });
    const contract = defineContract({ namespace: "operations", operations: { query } });

    const equalsGraph = createGraph({ contract });

    expect(() => equalsGraph.api.query(undefined, { equals: callerEquals })).toThrow("equals");
    equalsGraph.dispose();

    const snapshotGraph = createGraph({ contract });

    expect(() => snapshotGraph.api.query(undefined, { snapshot: false })).toThrow("snapshot");
    snapshotGraph.dispose();
  });

  it("allows Store.update as a watcher write", () => {
    const local = createStore({ name: "watcher-update", initial: 0 });
    const graph = createGraph({
      contract: defineContract({ namespace: "operations", operations: { local } }),
    });
    const store = graph.api.local();
    let updates = 0;
    const stop = watch(store.value, () => {
      if (updates > 0) return;
      updates += 1;
      store.update((current) => (current ?? 0) + 1);
    });

    store.set(1);

    expect(store.value.get()).toBe(2);
    expect(updates).toBe(1);
    stop();
    graph.dispose();
  });

  it("hands Store.update the committed value beneath an outstanding prediction", async () => {
    const backend = testBackend();
    const query = createQuery({
      name: "counter.get",
      key: () => "counter",
      fetch: backend.respond<undefined, number>("counter.get"),
    });
    const mutation = createMutation({
      name: "counter.increment",
      affects: [
        affects(query, {
          select: (_input: undefined) => undefined,
          on: "invalidate",
          optimistic: (current) => (current ?? 0) + 1,
        }),
      ],
      run: backend.perform<undefined, void>("counter.increment"),
    });

    const graph = createGraph({
      contract: defineContract({ namespace: "operations", operations: { query, mutation } }),
    });
    const store = graph.api.query(undefined);

    store.set(1);
    const settlement = graph.api.mutation(undefined);

    expect(store.value.get()).toBe(2);
    let received: number | undefined;

    store.update((current) => {
      received = current;
      return (current ?? 0) + 10;
    });

    expect(received).toBe(1);
    expect(store.value.get()).toBe(12);
    backend.reject(
      backend.calls.find((call) => call.name === "counter.increment")!,
      new Error("not committed"),
    );
    await expect(settlement).rejects.toThrow("not committed");
    expect(store.value.get()).toBe(11);
    graph.dispose();
  });

  it("uses the most recent fresh member call as the timer fetch source", async () => {
    const backend = testBackend();
    const query = createQuery({
      name: "pages.get",
      key: (_input: { page: number }) => "pages/shared",
      revalidateAfterMs: 10,
      fetch: backend.respond<{ page: number }, number>("pages.get"),
    });
    const graph = createGraph({
      contract: defineContract({ namespace: "operations", operations: { query } }),
    });
    const first = graph.api.query({ page: 1 }, { initial: 0 });

    graph.api.query({ page: 2 });
    expect(backend.calls).toHaveLength(0);
    const stop = watch(first.value, () => undefined);

    jest.advanceTimersByTime(11);

    expect(backend.calls).toHaveLength(1);
    expect(backend.calls[0]?.input).toEqual({ page: 2 });
    stop();
    graph.dispose();
  });

  it("revalidates on a value watch at the shortest live window and uses the latest source", async () => {
    const backend = testBackend();
    const query = createQuery({
      name: "users.get",
      key: (input: { id: string }) => `users/${input.id}`,
      revalidateAfterMs: 10,
      fetch: backend.respond("users.get"),
    });
    const graph = createGraph({
      contract: defineContract({ namespace: "operations", operations: { query } }),
    });
    const first = graph.api.query({ id: "first" });

    backend.resolve(backend.calls[0]!, { id: "first" });
    await flush();
    const stop = watch(first.value, () => undefined);

    await flush();
    jest.advanceTimersByTime(11);
    expect(backend.calls).toHaveLength(2);
    expect(backend.calls[1]?.input).toEqual({ id: "first" });
    backend.resolve(backend.calls[1]!, { id: "fresh" });
    await flush();
    expect(first.value.get()).toEqual({ id: "fresh" });
    jest.advanceTimersByTime(11);
    expect(backend.calls).toHaveLength(3);
    expect(backend.calls[2]?.input).toEqual({ id: "first" });
    stop();
    graph.dispose();
  });

  it("revalidates immediately when a live query's freshness window is zero", async () => {
    const backend = testBackend();
    const query = createQuery({
      name: "zero-window",
      key: () => "zero-window",
      revalidateAfterMs: 0,
      fetch: backend.respond<undefined, number>("zero-window"),
    });
    const graph = createGraph({
      contract: defineContract({ namespace: "operations", operations: { query } }),
    });
    const store = graph.api.query(undefined);

    expect(backend.calls).toHaveLength(1);
    const stop = watch(store.value, () => undefined);

    backend.resolve(backend.calls[0]!, 1);
    await flush();
    jest.advanceTimersByTime(0);

    expect(backend.calls).toHaveLength(2);
    expect(store.status.get()).toBe("revalidating");

    stop();
    graph.dispose();
  });

  it("drops an idle query's contents but keeps its Store and held QueryStore usable", async () => {
    const backend = testBackend();
    const query = createQuery({
      name: "users.get",
      key: (input: { id: string }) => `users/${input.id}`,
      fetch: backend.respond("users.get"),
    });
    const graph = createGraph({
      contract: defineContract({ namespace: "operations", operations: { query } }),
      idleMs: 10,
    });
    const held = graph.api.query({ id: "collect" });
    const base = graph.at("users/collect");

    backend.resolve(backend.calls[0]!, { id: "collect" });
    await flush();
    const stop = watch(held.value, () => undefined);

    stop();
    await flush();
    jest.advanceTimersByTime(11);
    expect(held.value.get()).toBeUndefined();
    expect(graph.at("users/collect")).toBe(base);

    const revalidation = held.revalidate();

    expect(backend.calls).toHaveLength(2);
    backend.resolve(backend.calls[1]!, { id: "refilled" });
    await revalidation;
    await flush();
    expect(held.value.get()).toEqual({ id: "refilled" });
    graph.dispose();
  });

  it("revalidation supersedes, aborts, and discards an older request", async () => {
    const backend = testBackend();
    const query = userQuery(backend);
    const graph = createGraph({
      contract: defineContract({ namespace: "operations", operations: { query } }),
    });
    const store = graph.api.query({ id: "supersede" });
    const first = backend.calls[0]!;
    const firstRevalidate = store.revalidate();

    await flush();
    const second = backend.calls[1]!;

    expect(first.aborted).toBe(true);
    backend.reject(first, new Error("superseded"));
    await flush();
    expect(store.status.get()).toBe("fetching");
    backend.resolve(second, { id: "new" });
    await firstRevalidate;
    await flush();
    expect(store.value.get()).toEqual({ id: "new" });
    graph.dispose();
  });

  it("fulfils explicit revalidation even when its backend call fails", async () => {
    const backend = testBackend();
    const query = userQuery(backend);
    const graph = createGraph({
      contract: defineContract({ namespace: "operations", operations: { query } }),
    });
    const store = graph.api.query({ id: "failure" });
    const initial = backend.calls[0]!;

    backend.resolve(initial, { id: "base" });
    await flush();
    const revalidation = store.revalidate();
    const call = backend.calls[1]!;
    const error = new Error("offline");

    backend.reject(call, error);
    await expect(revalidation).resolves.toBeUndefined();
    expect(store.error.get()).toBe(error);
    expect(store.status.get()).toBe("failed");
    expect(store.value.peek()).toEqual({ id: "base" });
    const retry = store.revalidate();

    expect(store.status.get()).toBe("revalidating");
    expect(store.pending.get()).toBe(true);
    backend.resolve(backend.calls[2]!, { id: "recovered" });
    await retry;
    expect(store.status.get()).toBe("ready");
    graph.dispose();
  });

  it("keeps the active response eligible after an equal direct write", async () => {
    const backend = testBackend();
    const query = createQuery({
      name: "equal-direct",
      key: () => "equal-direct",
      revalidateAfterMs: 10,
      fetch: backend.respond<undefined, { readonly version: number }>("equal-direct"),
    });
    const graph = createGraph({
      contract: defineContract({ namespace: "operations", operations: { query } }),
    });
    const local = { version: 1 };
    const store = graph.api.query(undefined, { initial: local });
    let notifications = 0;
    const stop = watch(store.value, () => {
      notifications += 1;
    });
    const refresh = store.revalidate();
    const call = backend.calls[0]!;

    store.set(local);
    expect(call.aborted).toBe(false);
    expect(notifications).toBe(0);
    expect(store.value.get()).toBe(local);
    expect(store.status.get()).toBe("revalidating");

    backend.resolve(call, { version: 2 });
    await refresh;

    expect(store.value.get()).toEqual({ version: 2 });
    expect(notifications).toBe(1);
    stop();
    graph.dispose();
  });

  it("keeps the original freshness deadline after a direct write", async () => {
    const backend = testBackend();
    const query = createQuery({
      name: "users.direct-deadline",
      key: (input: { id: string }) => input.id,
      revalidateAfterMs: 10,
      fetch: backend.respond("users.direct-deadline"),
    });
    const graph = createGraph({
      contract: defineContract({ namespace: "operations", operations: { query } }),
    });
    const store = graph.api.query({ id: "direct-deadline" });

    backend.resolve(backend.calls[0]!, { id: "remote" });
    await flush();
    const stop = watch(store.value, () => undefined);

    jest.advanceTimersByTime(5);
    store.set({ id: "local" });
    jest.advanceTimersByTime(4);
    expect(backend.calls).toHaveLength(1);
    expect(store.value.get()).toEqual({ id: "local" });

    jest.advanceTimersByTime(1);
    expect(backend.calls).toHaveLength(2);
    expect(store.status.get()).toBe("revalidating");

    stop();
    graph.dispose();
  });

  it("ignores an older request after explicit revalidation following a local write", async () => {
    const backend = testBackend();
    const query = createQuery({
      name: "users.moved-past",
      key: (input: { id: string }) => input.id,
      revalidateAfterMs: 10,
      fetch: backend.respond("users.moved-past"),
    });
    const graph = createGraph({
      contract: defineContract({ namespace: "operations", operations: { query } }),
    });
    const store = graph.api.query({ id: "moved-past" });
    const first = backend.calls[0]!;

    store.set({ id: "local" });
    const refresh = store.revalidate();

    expect(backend.calls).toHaveLength(2);
    expect(first.aborted).toBe(true);
    backend.resolve(first, { id: "late" });
    backend.resolve(backend.calls[1]!, { id: "refetched" });
    await refresh;
    expect(store.value.get()).toEqual({ id: "refetched" });
    graph.dispose();
  });

  it("routes a watcher-read fault from an async landing and continues later watchers", async () => {
    const backend = testBackend();
    const query = userQuery(backend);
    const graph = createGraph({
      contract: defineContract({ namespace: "operations", operations: { query } }),
      idleMs: 10,
    });
    const store = graph.api.query({ id: "watcher-read" });
    const faults: Fault[] = [];
    let laterWatcherCalls = 0;
    const stopFaults = onFault(graph, (fault) => faults.push(fault));
    const stop = watch(store.value, () => store.value.get());
    const stopSecond = watch(store.value, () => {
      laterWatcherCalls += 1;
    });

    jest.setSystemTime(7);
    backend.resolve(backend.calls[0]!, { id: "landed" });
    await flush();

    expect(faults.filter((fault) => fault.kind === "watcher-read")).toHaveLength(1);
    expect(laterWatcherCalls).toBe(1);
    expect(store.value.get()).toEqual({ id: "landed" });
    expect(store.status.get()).toBe("ready");
    stop();
    stopSecond();
    jest.advanceTimersByTime(9);
    await flush();
    expect(store.value.get()).toEqual({ id: "landed" });
    jest.advanceTimersByTime(10);
    await flush();
    expect(store.value.get()).toBeUndefined();
    stopFaults();
    graph.dispose();
  });

  it("reports raw watcher throws from async landings without wrapping or splitting them", async () => {
    const backend = testBackend();
    const query = userQuery(backend);
    const reported: unknown[] = [];
    const graph = createGraph({
      contract: defineContract({ namespace: "operations", operations: { query } }),
      onUnobservedFault: (error) => reported.push(error),
    });
    const store = graph.api.query({ id: "raw-watcher-throw" });
    const first = { watcher: 1 };
    const second = { watcher: 2 };
    const stopFirst = watch(store.value, () => {
      throw first;
    });
    const stopSecond = watch(store.value, () => {
      throw second;
    });

    backend.resolve(backend.calls[0]!, { id: "landed" });
    await flush();

    expect(reported).toHaveLength(1);
    expect(reported[0]).toBeInstanceOf(AggregateError);
    expect([...(reported[0] as AggregateError).errors]).toEqual([first, second]);

    stopFirst();
    stopSecond();
    graph.dispose();
  });
});
