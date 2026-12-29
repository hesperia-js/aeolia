import { afterEach, beforeEach, describe, expect, it, jest } from "bun:test";
import { isCurrentRequest, statusFor } from "../../src/contract/status.ts";
import type { QueryCaller, QueryRequest, StoreRuntime } from "../../src/contract/runtime.ts";
import { adopt, snapshot } from "../../src/realm.ts";
import { createGraph } from "../../src/contract/index.ts";
import { Fault } from "../../src/fault.ts";
import { affects, createMutation, createQuery, defineContract } from "../../src/contract/index.ts";
import { observeQueryCommits, type QueryCommitSnapshot } from "../../src/index.ts";
import { computed, watch, withoutWrites } from "../../src/reactive.ts";
import { subscribe } from "../../src/subscribe.ts";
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

function query(backend: ReturnType<typeof testBackend>) {
  return createQuery({
    name: "ready.query",
    key: (input: string) => `ready/${input}`,
    fetch: backend.respond<string, number | undefined>("ready.query"),
  });
}

function graphFor(
  backend: ReturnType<typeof testBackend>,
  options: { readonly idleMs?: number } = {},
) {
  return createGraph({
    contract: defineContract({ namespace: "query-ready", operations: { query: query(backend) } }),
    ...options,
  });
}

describe("QueryStore.ready", () => {
  it.each(["direct", "computed"] as const)(
    "refreshes on reset for a live %s availability reader without fetching on subscription",
    async (mode) => {
      const backend = testBackend();
      const graph = graphFor(backend);
      const store = graph.api.query("reset-availability", {
        initial: undefined,
        revalidateAfterMs: 1,
      });
      const readable = mode === "direct" ? store.available : computed(() => store.available.get());
      const values: boolean[] = [];
      const stop = subscribe(readable, (available) => values.push(available));
      let reset: Promise<void> | undefined;

      try {
        expect(values).toEqual([true]);
        jest.advanceTimersByTime(2);
        expect(backend.calls).toHaveLength(0);
        reset = graph.reset();
        void reset.catch(() => undefined);
        expect(backend.calls).toHaveLength(1);
        expect(values).toEqual([true, false]);
        backend.resolve(backend.calls[0]!, 8);
        await reset;
        expect(values).toEqual([true, false, true]);
        expect(store.value.get()).toBe(8);

        stop();
        await graph.reset();
        const stopNewReader = subscribe(readable, () => undefined);

        try {
          expect(backend.calls).toHaveLength(1);
        } finally {
          stopNewReader();
        }
      } finally {
        stop();
        graph.dispose();
        await reset?.catch(() => undefined);
      }
    },
  );

  it("refreshes an empty query on reset for a Store subscriber", async () => {
    const backend = testBackend();
    const graph = graphFor(backend);
    const store = graph.api.query("reset-empty-store-subscriber");
    const values: Array<number | undefined> = [];
    const stop = subscribe(store, (value) => values.push(value));
    let reset: Promise<void> | undefined;

    try {
      expect(store.available.get()).toBe(false);
      expect(values).toEqual([]);
      expect(backend.calls).toHaveLength(1);
      reset = graph.reset();
      void reset.catch(() => undefined);
      expect(backend.calls).toHaveLength(2);
      expect(backend.calls[0]?.aborted).toBe(true);
      backend.resolve(backend.calls[1]!, undefined);
      await reset;
      expect(store.available.get()).toBe(true);
      expect(values).toEqual([undefined]);
    } finally {
      stop();
      graph.dispose();
      await reset?.catch(() => undefined);
    }
  });

  it("is lazy, waits through stale state, and resolves initial or undefined values", async () => {
    const backend = testBackend();
    const graph = graphFor(backend);
    const initial = graph.api.query("initial", { initial: 7, revalidateAfterMs: 1 });
    const initialReady = initial.ready;

    expect(backend.calls).toHaveLength(0);
    await expect(initialReady).resolves.toBe(7);

    jest.advanceTimersByTime(2);
    expect(initial.status.get()).toBe("stale");
    const staleReady = initial.ready;

    expect(backend.calls).toHaveLength(0);
    const refresh = initial.revalidate();

    backend.resolve(backend.calls[0]!, 8);
    await refresh;
    await expect(staleReady).resolves.toBe(8);

    const undefinedStore = graph.api.query("undefined");
    const call = backend.calls[1]!;

    backend.resolve(call, undefined);
    await flush();
    await expect(undefinedStore.ready).resolves.toBeUndefined();
    expect(undefinedStore.value.peek()).toBeUndefined();
    graph.dispose();
  });

  it("observes committed changes while a constant prediction holds the displayed value", async () => {
    const backend = testBackend();
    let predictionEvaluations = 0;
    const queryInput = "masked";
    const query = createQuery({
      name: "commits.query",
      key: (input: string) => `commits/${input}`,
      fetch: backend.respond<string, number | undefined>("commits.query"),
    });
    const mutation = createMutation({
      name: "commits.mutation",
      run: backend.perform<number, void>("commits.mutation"),
      affects: [
        affects(query, {
          select: (_delta: number) => queryInput,
          on: "invalidate",
          optimistic: (_current, _delta) => {
            predictionEvaluations += 1;
            return 42;
          },
        }),
      ],
    });
    const graph = createGraph({
      contract: { namespace: "commits", operations: { query, mutation } },
    });
    const store = graph.api.query(queryInput);
    const ready = store.ready;
    const observed: QueryCommitSnapshot<number | undefined>[] = [];
    const displayed: Array<number | undefined> = [];
    let stopCommits: (() => void) | undefined;
    let stopDisplay: (() => void) | undefined;

    try {
      backend.resolve(backend.calls[0]!, 0);
      await ready;

      const mutationResult = graph.api.mutation(1);

      backend.resolve(backend.calls[1]!, undefined);
      await mutationResult;
      expect(backend.calls).toHaveLength(2);
      expect(store.value.get()).toBe(42);
      expect(predictionEvaluations).toBeGreaterThan(0);
      const evaluationsBeforeObservation = predictionEvaluations;

      stopCommits = observeQueryCommits(store, (snapshot) => observed.push(snapshot));
      expect(observed).toEqual([{ hasValue: true, value: 0 }]);
      expect(predictionEvaluations).toBe(evaluationsBeforeObservation);
      expect(backend.calls).toHaveLength(2);

      const secondMutation = graph.api.mutation(2);

      expect(observed).toEqual([{ hasValue: true, value: 0 }]);
      expect(backend.calls).toHaveLength(3);
      backend.resolve(backend.calls[2]!, undefined);
      await secondMutation;
      expect(observed).toEqual([{ hasValue: true, value: 0 }]);

      stopDisplay = subscribe(store, (value) => displayed.push(value));
      expect(displayed).toEqual([42]);
      expect(backend.calls).toHaveLength(3);

      store.set(1);
      expect(observed).toEqual([
        { hasValue: true, value: 0 },
        { hasValue: true, value: 1 },
      ]);
      expect(store.value.get()).toBe(42);
      expect(displayed).toEqual([42]);
      expect(backend.calls).toHaveLength(3);
    } finally {
      stopDisplay?.();
      stopCommits?.();
      graph.dispose();
    }
  });

  it("distinguishes a committed undefined and stops after reset retirement", async () => {
    const backend = testBackend();
    const graph = graphFor(backend);
    const store = graph.api.query("committed-undefined");
    const ready = store.ready;
    const observed: QueryCommitSnapshot<number | undefined>[] = [];
    const stop = observeQueryCommits(store, (snapshot) => observed.push(snapshot));

    try {
      expect(observed).toEqual([{ hasValue: false }]);
      expect(backend.calls).toHaveLength(1);

      backend.resolve(backend.calls[0]!, undefined);
      await expect(ready).resolves.toBeUndefined();
      expect(observed).toEqual([{ hasValue: false }, { hasValue: true, value: undefined }]);

      await graph.reset();
      store.set(9);
      expect(observed).toEqual([{ hasValue: false }, { hasValue: true, value: undefined }]);
    } finally {
      stop();
      graph.dispose();
    }
  });

  it("does not fetch after reset just because ready is waiting", async () => {
    const backend = testBackend();
    const graph = graphFor(backend);
    const store = graph.api.query("reset-ready");

    backend.resolve(backend.calls[0]!, 7);
    await flush();
    await expect(store.ready).resolves.toBe(7);

    await expect(graph.reset()).resolves.toBeUndefined();
    const ready = store.ready;

    expect(backend.calls).toHaveLength(1);

    const revalidation = store.revalidate();

    expect(backend.calls).toHaveLength(2);
    backend.resolve(backend.calls[1]!, 9);
    await revalidation;
    await expect(ready).resolves.toBe(9);
    graph.dispose();
  });

  for (const outcome of ["ready", "failed"] as const) {
    it(`releases its liveness after an immediate ${outcome} result`, async () => {
      const backend = testBackend();
      const graph = graphFor(backend);
      const store = graph.api.query(
        `settled-${outcome}`,
        outcome === "ready" ? { initial: 7 } : {},
      );

      if (outcome === "ready") await expect(store.ready).resolves.toBe(7);
      else {
        const failure = new Error("offline");

        backend.reject(backend.calls[0]!, failure);
        await flush();
        await expect(store.ready).rejects.toBe(failure);
      }

      await expect(graph.reset()).resolves.toBeUndefined();
      expect(backend.calls).toHaveLength(outcome === "ready" ? 0 : 1);
      graph.dispose();
    });
  }

  for (const readable of ["status", "pending"] as const) {
    it(`allows public ${readable} observation to reactivate after ready waits`, async () => {
      const backend = testBackend();
      const graph = graphFor(backend);
      const store = graph.api.query(`reset-ready-${readable}`);

      backend.resolve(backend.calls[0]!, 7);
      await flush();
      await expect(store.ready).resolves.toBe(7);

      await expect(graph.reset()).resolves.toBeUndefined();
      const ready = store.ready;

      expect(backend.calls).toHaveLength(1);

      const stop =
        readable === "status"
          ? subscribe(store.status, () => undefined)
          : subscribe(store.pending, () => undefined);

      expect(backend.calls).toHaveLength(2);
      backend.resolve(backend.calls[1]!, 9);
      await expect(ready).resolves.toBe(9);

      stop();
      graph.dispose();
    });
  }

  it("rejects a pending wait on failure when no committed value exists", async () => {
    const backend = testBackend();
    const graph = graphFor(backend);
    const store = graph.api.query("failure");
    const ready = store.ready;
    const failure = new Error("offline");

    backend.reject(backend.calls[0]!, failure);
    await expect(ready).rejects.toBe(failure);
    await expect(store.ready).rejects.toBe(failure);
    graph.dispose();
  });

  it("resolves a zero-window landing before status becomes stale without refetching", async () => {
    const backend = testBackend();
    const graph = graphFor(backend);
    const store = graph.api.query("zero-window", { revalidateAfterMs: 0 });
    const ready = store.ready;

    backend.resolve(backend.calls[0]!, 8);
    await expect(ready).resolves.toBe(8);
    expect(store.status.get()).toBe("ready");

    jest.advanceTimersByTime(1);
    expect(store.status.get()).toBe("stale");
    expect(backend.calls).toHaveLength(1);

    graph.dispose();
  });

  it("revalidates a zero-window landing when its value is live", async () => {
    const backend = testBackend();
    const graph = graphFor(backend);
    const store = graph.api.query("zero-live", { revalidateAfterMs: 0 });
    const stop = watch(store.value, () => undefined);
    const initialReady = store.ready;

    backend.resolve(backend.calls[0]!, 8);
    await expect(initialReady).resolves.toBe(8);
    expect(store.status.get()).toBe("ready");

    jest.advanceTimersByTime(1);
    expect(store.status.get()).toBe("revalidating");
    expect(backend.calls).toHaveLength(2);
    const refreshedReady = store.ready;

    backend.resolve(backend.calls[1]!, 9);
    await expect(refreshedReady).resolves.toBe(9);

    stop();
    graph.dispose();
  });

  it("does not refetch a stale zero-window caller beside a fresh status-only caller", async () => {
    const backend = testBackend();
    const graph = graphFor(backend);
    const zero = graph.api.query("mixed-window", { revalidateAfterMs: 0 });
    const long = graph.api.query("mixed-window", { revalidateAfterMs: 100 });

    backend.resolve(backend.calls[0]!, 8);
    await expect(zero.ready).resolves.toBe(8);
    await expect(long.ready).resolves.toBe(8);

    jest.advanceTimersByTime(1);
    expect(zero.status.get()).toBe("stale");
    expect(long.status.get()).toBe("ready");
    expect(backend.calls).toHaveLength(1);
    graph.dispose();
  });

  it("keeps an error subscriber's follow-up ready wait aligned with request-start status", async () => {
    const backend = testBackend();
    const graph = graphFor(backend);
    const store = graph.api.query("error-retry");
    const failure = new Error("offline");

    backend.reject(backend.calls[0]!, failure);
    await flush();

    let armed = false;
    let retryReady: Promise<number | undefined> | undefined;
    const stop = subscribe(store.error, (error) => {
      if (armed && error === undefined) retryReady = store.ready;
    });

    armed = true;
    const retry = store.revalidate();

    backend.resolve(backend.calls[1]!, 42);
    await retry;
    await expect(retryReady).resolves.toBe(42);
    stop();
    graph.dispose();
  });

  it("excludes a superseded request from status during its synchronous abort callback", async () => {
    const backend = testBackend();
    const respond = backend.respond<string, number>("refresh");
    const statuses: string[] = [];
    let readStatus: () => string;
    const refresh = createQuery({
      name: "refresh",
      key: (input: string) => input,
      fetch: (input, options) => {
        options.abortSignal.addEventListener("abort", () => statuses.push(readStatus()), {
          once: true,
        });
        return respond(input, options);
      },
    });
    const graph = createGraph({
      contract: defineContract({ namespace: "refresh", operations: { refresh } }),
    });

    try {
      const view = graph.api.refresh("same", { initial: 1 });

      readStatus = () => graph.api.refresh("same").status.get();
      const first = view.revalidate();

      expect(view.status.get()).toBe("revalidating");
      const latest = view.revalidate();

      expect(statuses).toStrictEqual(["ready"]);
      expect(backend.calls).toHaveLength(2);
      expect(view.status.get()).toBe("revalidating");
      backend.resolve(backend.calls[1]!, 3);
      await latest;
      backend.resolve(backend.calls[0]!, 2);
      await first;
      expect(view.value.get()).toBe(3);
      expect(view.status.get()).toBe("ready");
    } finally {
      graph.dispose();
    }
  });

  it("ignores reentrant progress from a superseded execution during abort", async () => {
    const backend = testBackend();
    const respond = backend.respond<string, number>("progress");
    const reporters: Array<(value: string) => void> = [];
    const duringAbort: Array<string | undefined> = [];
    const refresh = createQuery<string, number, string, string>({
      name: "progress",
      key: (input) => input,
      fetch: (input, options) => {
        reporters.push(options.reportProgress);

        if (reporters.length === 1) {
          options.abortSignal.addEventListener(
            "abort",
            () => {
              reporters[0]!("obsolete");
              duringAbort.push(view.progress.get().value);
            },
            { once: true },
          );
        }

        return respond(input, options);
      },
    });
    const graph = createGraph({
      contract: defineContract({ namespace: "refresh-progress", operations: { refresh } }),
    });
    const view = graph.api.refresh("same", { initial: 1 });

    try {
      const first = view.revalidate();

      reporters[0]!("first");
      expect(view.progress.get().value).toBe("first");
      const latest = view.revalidate();

      expect(duringAbort).toEqual(["first"]);
      expect(backend.calls).toHaveLength(2);
      reporters[1]!("latest");
      reporters[0]!("late");
      expect(view.progress.get().value).toBe("latest");
      backend.resolve(backend.calls[1]!, 3);
      await latest;
      backend.resolve(backend.calls[0]!, 2);
      await first;
      expect(view.value.get()).toBe(3);
      expect(view.status.get()).toBe("ready");
    } finally {
      graph.dispose();
    }
  });

  it("follows a superseding request and ignores the aborted request's failure", async () => {
    const backend = testBackend();
    const graph = graphFor(backend);
    const store = graph.api.query("supersede");
    const ready = store.ready;
    const first = backend.calls[0]!;

    store.revalidate();
    const second = backend.calls[1]!;

    expect(first.aborted).toBe(true);
    backend.reject(first, new Error("superseded"));
    await flush();
    backend.resolve(second, 42);
    await expect(ready).resolves.toBe(42);
    graph.dispose();
  });

  it.each(["fulfills", "rejects"] as const)(
    "preserves a waiting fetch that %s after a local write",
    async (outcome) => {
      const backend = testBackend();
      const graph = graphFor(backend);
      const store = graph.api.query("local");
      const values: Array<number | undefined> = [];
      const stop = subscribe(store.value, (value) => values.push(value));
      const ready = store.ready;
      const rejected = new Error("remote failed");
      let settled = false;
      const result = ready.then(
        (value) => {
          settled = true;
          return { value };
        },
        (error: unknown) => {
          settled = true;
          return { error };
        },
      );

      try {
        graph.at("ready/local").set(4);
        await flush();
        expect(values).toEqual([undefined, 4]);
        expect(store.pending.get()).toBe(true);
        expect(settled).toBe(false);
        expect(backend.calls).toHaveLength(1);

        if (outcome === "fulfills") {
          backend.resolve(backend.calls[0]!, 7);
          expect(await result).toEqual({ value: 7 });
          expect(values).toEqual([undefined, 4, 7]);
        } else {
          backend.reject(backend.calls[0]!, rejected);
          expect(await result).toEqual({ error: rejected });
          expect(store.error.get()).toBe(rejected);
          expect(values).toEqual([undefined, 4]);
        }
      } finally {
        stop();
        graph.dispose();
      }
    },
  );

  it("can still abort the active request after a local write", async () => {
    const backend = testBackend();
    const controller = new AbortController();
    const graph = graphFor(backend);
    const store = graph.api.query("active-abort", { abortSignal: controller.signal });
    const result = store.ready.catch((error: unknown) => error);

    try {
      store.set(9);
      expect(store.pending.get()).toBe(true);
      controller.abort();
      expect(backend.calls[0]?.aborted).toBe(true);
      const failure = await result;

      expect(failure).toHaveProperty("name", "AbortError");
      expect(store.error.get()).toBe(failure);
      expect(store.value.get()).toBe(9);
    } finally {
      graph.dispose();
    }
  });

  it("returns the committed base while an optimistic prediction is visible", async () => {
    const backend = testBackend();
    const queryDefinition = query(backend);
    const mutation = createMutation({
      name: "ready.mutate",
      affects: [
        affects<string, string, number | undefined>(queryDefinition, {
          select: (input: string) => input,
          on: "invalidate",
          optimistic: (current: number | undefined) => (current ?? 0) + 1,
        }),
      ],
      run: backend.perform<string, string>("ready.mutate"),
    });
    const graph = createGraph({
      contract: defineContract({
        namespace: "query-ready",
        operations: { query: queryDefinition, mutation },
      }),
    });
    const store = graph.api.query("optimistic", { initial: 0 });
    const pendingMutation = graph.api.mutation("optimistic");

    expect(store.value.get()).toBe(1);
    const ready = store.ready;

    await expect(ready).resolves.toBe(0);
    backend.resolve(backend.calls[0]!, "ok");
    await pendingMutation;
    graph.dispose();
  });

  it("resolves with the actual committed value after a landing watcher writes again", async () => {
    const backend = testBackend();
    const graph = graphFor(backend);
    const store = graph.api.query("reentrant");
    const ready = store.ready;
    let rewrites = 0;
    const stop = watch(store.value, () => {
      if (rewrites === 0) {
        rewrites += 1;
        store.set(2);
      }
    });

    backend.resolve(backend.calls[0]!, 1);
    await expect(ready).resolves.toBe(2);
    expect(store.value.get()).toBe(2);
    stop();
    graph.dispose();
  });

  it("keeps the shared fetch error across writes until it is explicitly cleared", async () => {
    const backend = testBackend();
    const graph = graphFor(backend);
    const definition = graph.api.query;
    const store = definition("retained", { revalidateAfterMs: 10 });
    const second = definition("retained", { revalidateAfterMs: 10 });
    const failure = new Error("offline");

    try {
      backend.resolve(backend.calls[0]!, 5);
      await store.ready;
      jest.advanceTimersByTime(11);
      const refresh = store.revalidate();

      backend.reject(backend.calls[1]!, failure);
      await refresh;
      const rejected = store.ready;

      await expect(rejected).rejects.toBe(failure);
      store.set(9);
      store.update((value) => (value ?? 0) + 1);
      expect(second.value.get()).toBe(10);
      expect(second.error).toBe(store.error);
      expect(second.error.get()).toBe(failure);
      expect(second.status.get()).toBe("failed");

      store.error.clear();
      expect(second.error.get()).toBeUndefined();
      expect(second.status.get()).toBe("stale");
      expect(backend.calls).toHaveLength(2);
      await expect(rejected).rejects.toBe(failure);
    } finally {
      graph.dispose();
    }
  });

  it("resolves from adoption without waiting for the superseded request", async () => {
    const sourceBackend = testBackend();
    const source = graphFor(sourceBackend);

    source.api.query("adopt");
    sourceBackend.resolve(sourceBackend.calls[0]!, 11);
    await flush();
    const encoded = snapshot(source);

    const targetBackend = testBackend();
    const target = graphFor(targetBackend);
    const targetStore = target.api.query("adopt");
    const ready = targetStore.ready;

    adopt(target, encoded);
    await expect(ready).resolves.toBe(11);
    source.dispose();
    target.dispose();
  });

  it("rejects immediately when the current request is cancelled, even if the host ignores abort", async () => {
    const backend = testBackend();
    const controller = new AbortController();
    const graph = createGraph({
      contract: defineContract({ namespace: "query-ready", operations: { query: query(backend) } }),
    });
    const store = graph.api.query("cancel", { abortSignal: controller.signal });
    const ready = store.ready;

    controller.abort();
    expect(store.pending.get()).toBe(false);
    expect(store.status.get()).toBe("failed");
    const cancellation = store.error.get();

    expect(cancellation).toMatchObject({ name: "AbortError" });
    await expect(ready).rejects.toBe(cancellation);
    graph.dispose();
  });

  it("rejects an already-aborted caller's readiness without waiting for its host callback", async () => {
    const backend = testBackend();
    const controller = new AbortController();

    controller.abort();
    const graph = createGraph({
      contract: defineContract({ namespace: "query-ready", operations: { query: query(backend) } }),
    });
    const store = graph.api.query("pre-aborted", { abortSignal: controller.signal });

    await expect(store.ready).rejects.toMatchObject({ name: "AbortError" });
    expect(backend.calls).toHaveLength(1);
    expect(backend.calls[0]!.aborted).toBe(true);

    let revalidationSettled = false;
    const revalidation = store.revalidate().then(() => {
      revalidationSettled = true;
    });

    expect(backend.calls).toHaveLength(2);
    await Promise.resolve();
    expect(revalidationSettled).toBe(false);
    backend.resolve(backend.calls[1]!, 17);
    await revalidation;
    expect(revalidationSettled).toBe(true);
    graph.dispose();
  });

  it("rejects held readiness on graph disposal while the host callback hangs", async () => {
    const backend = testBackend();
    const graph = graphFor(backend);
    const store = graph.api.query("dispose");
    const ready = store.ready;

    graph.dispose();
    await expect(ready).rejects.toMatchObject({
      constructor: Fault,
      kind: "disposed",
    });
  });

  it("keeps a held readiness wait across collection until a later member call lands", async () => {
    const backend = testBackend();
    const graph = graphFor(backend, { idleMs: 1 });
    const held = graph.api.query("collect");

    backend.resolve(backend.calls[0]!, 3);
    await flush();
    jest.advanceTimersByTime(2);
    expect(held.value.get()).toBeUndefined();
    const readyAfterCollection = held.ready;

    const reactivated = graph.api.query("collect");

    expect(backend.calls).toHaveLength(2);
    backend.resolve(backend.calls[1]!, 4);
    await expect(readyAfterCollection).resolves.toBe(4);
    await expect(reactivated.ready).resolves.toBe(4);
    graph.dispose();
  });

  it("refuses revalidation before touching an active request in a read-only scope", async () => {
    const backend = testBackend();
    const graph = graphFor(backend);
    const store = graph.api.query("active");
    const first = backend.calls[0]!;

    expect(() => withoutWrites(() => store.revalidate())).toThrow("write-forbidden");
    expect(backend.calls).toHaveLength(1);
    expect(first.aborted).toBe(false);
    expect(store.status.get()).toBe("fetching");

    backend.resolve(first, 9);
    await expect(store.ready).resolves.toBe(9);
    expect(store.value.get()).toBe(9);
    graph.dispose();
  });

  it("allows one automatic recovery after an initial failure and disarms after recovery failure", async () => {
    const backend = testBackend();
    const graph = graphFor(backend);
    const store = graph.api.query("automatic-recovery", { revalidateAfterMs: 1 });
    const stop = watch(store.value, () => undefined);
    const initialFailure = new Error("initial offline");

    backend.reject(backend.calls[0]!, initialFailure);
    await flush();
    expect(store.status.get()).toBe("failed");

    jest.advanceTimersByTime(2);
    expect(backend.calls).toHaveLength(2);
    const recoveryFailure = new Error("recovery offline");

    backend.reject(backend.calls[1]!, recoveryFailure);
    await flush();
    expect(store.status.get()).toBe("failed");

    jest.advanceTimersByTime(20);
    expect(backend.calls).toHaveLength(2);
    stop();
    graph.dispose();
  });

  it("re-arms automatic recovery after an explicit retry succeeds", async () => {
    const backend = testBackend();
    const graph = graphFor(backend);
    const store = graph.api.query("retry-recovery", { revalidateAfterMs: 1 });
    const stop = watch(store.value, () => undefined);

    backend.reject(backend.calls[0]!, new Error("initial offline"));
    await flush();

    jest.advanceTimersByTime(2);
    expect(backend.calls).toHaveLength(2);
    backend.reject(backend.calls[1]!, new Error("recovery offline"));
    await flush();
    expect(backend.calls).toHaveLength(2);

    const retry = store.revalidate();

    expect(backend.calls).toHaveLength(3);
    backend.resolve(backend.calls[2]!, 42);
    await retry;
    expect(store.status.get()).toBe("ready");

    jest.advanceTimersByTime(2);
    expect(backend.calls).toHaveLength(4);
    stop();
    graph.dispose();
  });

  it("counts a failed query-member retry as the shared automatic recovery", async () => {
    const backend = testBackend();
    const graph = graphFor(backend);
    const first = graph.api.query("member-recovery", { revalidateAfterMs: 1 });
    const initialFailure = new Error("initial offline");

    backend.reject(backend.calls[0]!, initialFailure);
    await flush();
    expect(first.status.get()).toBe("failed");

    const second = graph.api.query("member-recovery");

    expect(backend.calls).toHaveLength(2);
    const recoveryFailure = new Error("recovery offline");

    backend.reject(backend.calls[1]!, recoveryFailure);
    await flush();
    expect(second.status.get()).toBe("failed");

    const third = graph.api.query("member-recovery");

    expect(backend.calls).toHaveLength(2);
    expect(third.status.get()).toBe("failed");
    graph.dispose();
  });

  it("committing local data does not restart automatic requests after recovery is exhausted", async () => {
    const backend = testBackend();
    const graph = graphFor(backend);
    const store = graph.api.query("local-after-recovery", { revalidateAfterMs: 1 });
    const stop = watch(store.value, () => undefined);

    try {
      const initial = store.ready.catch((error: unknown) => error);

      backend.reject(backend.calls[0]!, new Error("initial failure"));
      await initial;
      jest.advanceTimersByTime(2);
      const recovery = store.ready.catch((error: unknown) => error);

      const failure = new Error("recovery failure");

      backend.reject(backend.calls[1]!, failure);
      await recovery;

      store.set(42);
      expect(store.error.get()).toBe(failure);
      store.error.clear();
      expect(store.error.get()).toBeUndefined();
      const second = graph.api.query("local-after-recovery", { revalidateAfterMs: 1 });

      expect(second.value.get()).toBe(42);
      jest.advanceTimersByTime(20);
      expect(backend.calls).toHaveLength(2);
      graph.api.query("local-after-recovery", { revalidateAfterMs: 1 });
      expect(backend.calls).toHaveLength(2);

      const retry = store.revalidate();

      expect(backend.calls).toHaveLength(3);
      backend.resolve(backend.calls[2]!, 43);
      await retry;
      expect(store.value.get()).toBe(43);
    } finally {
      stop();
      graph.dispose();
    }
  });

  it("successful recovery restores the timer and the allowance for a later failure", async () => {
    const backend = testBackend();
    const graph = graphFor(backend);
    const store = graph.api.query("successful-recovery", { revalidateAfterMs: 1 });
    const stop = watch(store.value, () => undefined);

    try {
      const initial = store.ready.catch((error: unknown) => error);

      backend.reject(backend.calls[0]!, new Error("initial failure"));
      await initial;
      jest.advanceTimersByTime(2);
      expect(backend.calls).toHaveLength(2);

      const recovered = store.ready;

      backend.resolve(backend.calls[1]!, 42);
      expect(await recovered).toBe(42);
      expect(store.status.get()).toBe("ready");
      jest.advanceTimersByTime(2);
      expect(backend.calls).toHaveLength(3);

      const refresh = store.ready.catch((error: unknown) => error);

      backend.reject(backend.calls[2]!, new Error("later refresh failure"));
      await refresh;
      jest.advanceTimersByTime(2);
      expect(backend.calls).toHaveLength(4);

      const failedRecovery = store.ready.catch((error: unknown) => error);
      const failure = new Error("later recovery failed");

      backend.reject(backend.calls[3]!, failure);
      expect(await failedRecovery).toBe(failure);
      jest.advanceTimersByTime(20);
      expect(backend.calls).toHaveLength(4);
      expect(store.value.get()).toBe(42);
    } finally {
      stop();
      graph.dispose();
    }
  });

  it("allows one recovery after a healthy timed refresh fails and routes its failure", async () => {
    const backend = testBackend();
    const faults: unknown[] = [];
    const queryDefinition = query(backend);
    const graph = createGraph({
      contract: defineContract({
        namespace: "query-ready",
        operations: { query: queryDefinition },
      }),
      onUnobservedFault: (error) => faults.push(error),
    });
    const store = graph.api.query("timed-recovery", { revalidateAfterMs: 1 });
    const stop = watch(store.value, () => undefined);

    backend.resolve(backend.calls[0]!, 1);
    await flush();

    jest.advanceTimersByTime(2);
    expect(backend.calls).toHaveLength(2);
    const refreshFailure = new Error("refresh offline");

    backend.reject(backend.calls[1]!, refreshFailure);
    await flush();
    expect(store.status.get()).toBe("failed");

    jest.advanceTimersByTime(2);
    expect(backend.calls).toHaveLength(3);
    const recoveryFailure = new Error("recovery offline");

    backend.reject(backend.calls[2]!, recoveryFailure);
    await flush();
    expect(faults).toHaveLength(1);
    expect(faults[0]).toMatchObject({
      constructor: Fault,
      kind: "contract",
      involved: ["ready/timed-recovery", "automatic query recovery exhausted"],
    });
    expect(store.error.get()).toBe(recoveryFailure);

    jest.advanceTimersByTime(20);
    expect(backend.calls).toHaveLength(3);
    stop();
    graph.dispose();
  });

  it("reports a status subscriber setup error when that subscriber resets the graph", async () => {
    const backend = testBackend();
    const faults: unknown[] = [];
    const graph = createGraph({
      contract: defineContract({ namespace: "query-ready", operations: { query: query(backend) } }),
      onUnobservedFault: (error) => faults.push(error),
    });
    const store = graph.api.query("reset-setup-error", { initial: 1 });
    const subscriberError = new Error("status subscriber failed");
    let reset: Promise<void> | undefined;
    let armed = true;
    const stop = subscribe(store.status, (status) => {
      if (!armed || status !== "revalidating") return;
      armed = false;
      reset = graph.reset();
      throw subscriberError;
    });

    await store.revalidate();
    expect(reset).toBeDefined();
    expect(backend.calls).toHaveLength(1);
    backend.resolve(backend.calls[0]!, 2);
    await expect(reset!).resolves.toBeUndefined();
    expect(faults).toHaveLength(1);
    expect(faults[0]).toBe(subscriberError);

    stop();
    graph.dispose();
  });
});

describe("query status request selection", () => {
  it("falls back to the ordered current request when the active pointer is ineligible", () => {
    const request = (overrides: Partial<QueryRequest> = {}): QueryRequest => ({
      controller: new AbortController(),
      progressIdentity: {},
      generation: 3,
      resetEpoch: 2,
      automaticRecovery: false,
      predictionIds: [],
      promise: Promise.resolve(),
      outcome: Promise.resolve({ ok: true }),
      resolveOutcome: () => undefined,
      outcomeReported: false,
      removeCallerAbort: () => undefined,
      settled: false,
      superseded: false,
      ...overrides,
    });
    const first = request();
    const second = request();
    const detached = request();
    const settled = request({ settled: true });
    const superseded = request({ superseded: true });
    const oldGeneration = request({ generation: 2 });
    const oldEpoch = request({ resetEpoch: 1 });
    const runtime = {
      graph: { __runtime: { resetEpoch: 2, disposed: false } },
      requests: new Set([settled, superseded, oldGeneration, oldEpoch, first, second]),
      activeRequest: detached as QueryRequest | undefined,
      generation: 3,
      disposed: false,
      hasCommitted: false,
      failing: false,
      invalidated: false,
      refreshOnActivation: false,
      lastLandingAt: 0,
    };
    const nativeRuntime = runtime as unknown as StoreRuntime<number | undefined>;
    const caller = { runtime: nativeRuntime, windowMs: 100 } as QueryCaller<number | undefined>;

    // Constructed states exercise fallback and insertion order without mutating a live graph.
    for (const active of [
      undefined,
      detached,
      settled,
      superseded,
      oldGeneration,
      oldEpoch,
      second,
    ]) {
      runtime.activeRequest = active;
      expect(isCurrentRequest(nativeRuntime)).toBe(first);
      expect(statusFor(caller, 0)).toBe("fetching");
      runtime.hasCommitted = true;
      expect(statusFor(caller, 0)).toBe("revalidating");
      runtime.hasCommitted = false;
    }

    runtime.requests.delete(first);
    expect(isCurrentRequest(nativeRuntime)).toBe(second);
    runtime.requests.delete(second);

    for (const active of [detached, settled, superseded, oldGeneration, oldEpoch]) {
      runtime.activeRequest = active;
      expect(isCurrentRequest(nativeRuntime)).toBeUndefined();
      expect(statusFor(caller, 0)).toBe("empty");
      runtime.hasCommitted = true;
      expect(statusFor(caller, 0)).toBe("ready");
      runtime.hasCommitted = false;
    }
  });
});
