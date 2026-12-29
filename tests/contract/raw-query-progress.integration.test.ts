import { expect, it, jest } from "bun:test";
import {
  adopt,
  affects,
  AEOLIA_TAGGED_ENCODING,
  callQueryWithProgress,
  createGraph,
  createMutation,
  createQuery,
  defineContract,
  observeQueryCommits,
  observeQueryProgress,
  queryOptions,
  subscribe,
} from "../../src/index.ts";
import type { Generation, QueryProgressCohortEntry, QueryProgressEvent } from "../../src/index.ts";
import {
  prepareQueryProviderCall,
  publishObservedQueryValue,
  queryStoreHasTransferBase,
} from "../../src/contract/query.ts";

type Progress = number | undefined;

it.each(["owner revocation", "caller abort"] as const)(
  "refuses a cohort before dispatch and removes its listeners after %s",
  (transition) => {
    const { graph, calls } = makeQuery();
    const cause = new Error("caller no longer owns this query");
    const caller = new AbortController();
    const seen: string[] = [];
    let revoked = false;
    const entry: QueryProgressCohortEntry<number, Progress> = {
      signal: new AbortController().signal,
      onEvent(event) {
        seen.push(event.kind);

        if (transition === "caller abort") caller.abort(cause);
        else revoked = true;
      },
    };

    try {
      expect(() =>
        callQueryWithProgress(
          graph.api.query,
          ["one", { abortSignal: caller.signal }],
          [entry],
          () => {
            if (revoked) throw cause;
          },
        ),
      ).toThrow(transition === "owner revocation" ? cause : "Query acquisition caller was aborted");
      expect(calls).toHaveLength(0);
      graph.api.query("one");
      expect(calls).toHaveLength(1);
      expect(seen).toEqual(["current"]);
    } finally {
      graph.dispose();
      for (const call of calls) call.resolve(0);
    }
  },
);

it.each(["cancelPending", "reset", "adopt"] as const)(
  "interrupts the displaced progress execution on %s and ignores its late reports",
  async (transition) => {
    const { graph, calls } = makeQuery();
    const store = graph.api.query("one");
    const observation = observeQueryProgress(store);
    const old = observation.capture();
    const reason = new Error("request cancelled");

    try {
      if (transition === "cancelPending") graph.cancelPending(reason);
      else if (transition === "reset") await graph.reset();
      else
        adopt(graph, {
          version: 1,
          namespace: "raw-progress",
          encoding: AEOLIA_TAGGED_ENCODING,
          entries: { one: { value: 7, generation: 0 as Generation, age: 0 } },
        });

      const interrupted = observation.capture();

      expect(interrupted).toMatchObject({
        execution: old.execution,
        status: "interrupted",
        reportRevision: 2,
        hasValue: true,
      });
      if (transition === "cancelPending") expect(interrupted.error).toBe(reason);
      expect(calls[0]!.signal.aborted).toBe(transition !== "adopt");
      expect(store.value.get()).toBe(transition === "adopt" ? 7 : undefined);
      calls[0]!.report(12);
      expect(observation.capture()).toBe(interrupted);
    } finally {
      graph.dispose();
      for (const call of calls) call.resolve(0);
    }
  },
);

function makeQuery() {
  const calls: Array<{
    readonly report: (value: Progress) => void;
    readonly resolve: (value: number) => void;
    readonly signal: AbortSignal;
  }> = [];
  const query = createQuery<string, number, string, Progress>({
    name: "raw-progress",
    key: (key) => key,
    fetch: (_key, { reportProgress, abortSignal }) => {
      const done = Promise.withResolvers<number>();

      calls.push({ report: reportProgress, resolve: done.resolve, signal: abortSignal });
      reportProgress(1);
      reportProgress(undefined);
      return done.promise;
    },
  });

  return {
    calls,
    graph: createGraph({
      contract: defineContract({ namespace: "raw-progress", operations: { query } }),
    }),
  };
}

it("rejects only the closing Query caller's pending waits while the shared fetch continues", async () => {
  const { graph, calls } = makeQuery();
  const first = prepareQueryProviderCall(graph.api.query, ["one"], []);
  const second = prepareQueryProviderCall(graph.api.query, ["one"], []);
  let retired = false;

  void first.retired.then(() => {
    retired = true;
  });

  try {
    const closing = first.acquire();
    const sibling = second.acquire();
    const ordinary = graph.api.query("one");

    expect(calls).toHaveLength(1);
    expect(closing.status.get()).toBe("fetching");
    const cancelled = Promise.allSettled([closing.ready, closing.ready]);
    const survivors = Promise.allSettled([sibling.ready, ordinary.ready]);

    first.close();
    first.close();
    expect(await cancelled).toMatchObject([
      { status: "rejected", reason: { name: "AbortError" } },
      { status: "rejected", reason: { name: "AbortError" } },
    ]);
    expect(retired).toBe(false);
    expect(calls[0]!.signal.aborted).toBe(false);
    expect(sibling.status.get()).toBe("fetching");

    calls[0]!.resolve(42);
    await first.retired;
    expect(await survivors).toStrictEqual([
      { status: "fulfilled", value: 42 },
      { status: "fulfilled", value: 42 },
    ]);
    expect(retired).toBe(true);
    expect(calls).toHaveLength(1);

    const settled = sibling.ready;

    second.close();
    expect(await settled).toBe(42);
    await second.retired;
  } finally {
    first.close();
    second.close();
    for (const call of calls) call.resolve(0);
    graph.dispose();
  }
});

it("keeps both same-key provider joins pending through abort and replacement", async () => {
  const { graph, calls } = makeQuery();
  const initiator = new AbortController();
  const first = prepareQueryProviderCall(
    graph.api.query,
    ["one", { abortSignal: initiator.signal }],
    [],
  );
  const second = prepareQueryProviderCall(graph.api.query, ["one"], []);
  let completedProviders = 0;
  const countCompletion = (): void => {
    completedProviders += 1;
  };

  void first.retired.then(countCompletion);
  void second.retired.then(countCompletion);

  try {
    const started = first.acquire();

    second.acquire();
    const sibling = graph.api.query("one");

    expect(calls).toHaveLength(1);
    const cause = new Error("initiator retired");

    first.close();
    second.close();
    initiator.abort(cause);
    expect(calls[0]!.signal.reason).toBe(cause);
    expect(observeQueryProgress(started).capture()).toMatchObject({
      status: "interrupted",
      error: cause,
    });

    const replacement = sibling.revalidate();

    expect(calls).toHaveLength(2);
    await Promise.resolve();
    expect(completedProviders).toBe(0);

    calls[0]!.resolve(1);
    await Promise.all([first.retired, second.retired]);
    expect(sibling.value.get()).toBeUndefined();

    calls[1]!.resolve(2);
    await replacement;
    expect(sibling.value.get()).toBe(2);

    const cached = prepareQueryProviderCall(graph.api.query, ["one"], []);

    expect(cached.acquire().value.get()).toBe(2);
    cached.close();
    await cached.retired;
    expect(calls).toHaveLength(2);
  } finally {
    first.close();
    second.close();
    graph.dispose();
    for (const call of calls) call.resolve(0);
  }
});

it("joins a timer-driven provider and stops future work for a retired caller", async () => {
  jest.useFakeTimers();
  jest.setSystemTime(0);
  const { graph, calls } = makeQuery();
  const first = prepareQueryProviderCall(
    graph.api.query,
    ["active", { initial: 1, revalidateAfterMs: 10 }],
    [],
  );
  const second = prepareQueryProviderCall(
    graph.api.query,
    ["closing", { initial: 3, revalidateAfterMs: 10 }],
    [],
  );
  const stop: Array<() => void> = [];

  try {
    const active = first.acquire();
    const closing = second.acquire();

    stop.push(subscribe(active.value, () => {}));
    stop.push(subscribe(closing.value, () => {}));
    expect(calls).toHaveLength(0);
    second.close();
    await second.retired;

    jest.advanceTimersByTime(10);
    expect(calls).toHaveLength(1);
    expect(active.pending.get()).toBe(true);
    expect(closing.value.get()).toBe(3);
    expect(() => closing.ready).toThrow("The Query caller has retired.");
    expect(() => closing.revalidate()).toThrow("The Query caller has retired.");

    let finished = false;

    void first.retired.then(() => {
      finished = true;
    });
    first.close();
    await Promise.resolve();
    expect(finished).toBe(false);
    expect(calls[0]!.signal.aborted).toBe(false);

    calls[0]!.resolve(2);
    await first.retired;
    expect(active.value.get()).toBe(2);
    jest.advanceTimersByTime(30);
    expect(calls).toHaveLength(1);
  } finally {
    for (const unsubscribe of stop) unsubscribe();
    first.close();
    second.close();
    graph.dispose();
    for (const call of calls) call.resolve(0);
    jest.clearAllTimers();
    jest.useRealTimers();
  }
});

it("keeps an invalidated Query idle until a new provider caller acquires it", async () => {
  jest.useFakeTimers();
  jest.setSystemTime(0);
  let fetches = 0;
  const query = createQuery({
    name: "scoped-refresh",
    key: (input: string) => input,
    fetch: async () => {
      fetches++;
      return 2;
    },
  });
  const invalidate = createMutation({
    name: "invalidate-scoped-refresh",
    run: async (input: string) => input,
    affects: [affects(query, { select: (input: string) => input, on: "invalidate" })],
  });
  const graph = createGraph({
    contract: defineContract({ namespace: "retired-refresh", operations: { query, invalidate } }),
  });
  const previous = prepareQueryProviderCall(graph.api.query, ["one", { initial: 1 }], []);
  const successor = prepareQueryProviderCall(graph.api.query, ["one"], []);
  let stop: (() => void) | undefined;

  try {
    const store = previous.acquire();

    await graph.api.invalidate("one");
    expect(store.status.peek()).toBe("stale");
    previous.close();
    await previous.retired;

    const pendingTimers = jest.getTimerCount();
    const values: Array<number | undefined> = [];

    stop = subscribe(store.value, (value) => values.push(value));
    expect(values).toEqual([1]);
    expect(jest.getTimerCount()).toBe(pendingTimers);
    expect(fetches).toBe(0);

    const reopened = successor.acquire();

    expect(await reopened.ready).toBe(2);
    expect(values).toEqual([1, 2]);
    expect(fetches).toBe(1);
  } finally {
    stop?.();
    previous.close();
    successor.close();
    graph.dispose();
    jest.clearAllTimers();
    jest.useRealTimers();
  }
});

it("publishes committed undefined only after the observed Query write is accepted", () => {
  const provider = Promise.withResolvers<number | undefined>();
  const query = createQuery<string, number | undefined, string>({
    name: "observed-undefined",
    key: (input) => input,
    fetch: () => provider.promise,
  });
  const graph = createGraph({
    contract: defineContract({ namespace: "observed-undefined", operations: { query } }),
  });
  const store = graph.api.query("one");
  const commits: unknown[] = [];
  const stop = observeQueryCommits(store, (sample) => commits.push(sample));

  try {
    expect(queryStoreHasTransferBase(store)).toBe(false);
    expect(publishObservedQueryValue(store, undefined, () => false)).toBe(false);
    expect(commits).toEqual([{ hasValue: false }]);
    const publication = publishObservedQueryValue(store, undefined, () => true);

    expect(publication && publication.isCurrent()).toBe(true);
    expect(queryStoreHasTransferBase(store)).toBe(true);
    expect(commits).toEqual([{ hasValue: false }, { hasValue: true, value: undefined }]);
    expect(store.value.get()).toBeUndefined();
  } finally {
    stop();
    graph.dispose();
    provider.resolve(undefined);
  }
});

it("binds an observed Query publication to its exact committed value and write", () => {
  const initial = { count: 1 };
  const equal = { count: 1 };
  const next = { count: 2 };
  const revoked = { count: 3 };
  const owner = new AbortController();
  const query = createQuery<string, { count: number }, string>({
    name: "observed-write",
    key: (input) => input,
    fetch: () => Promise.resolve(initial),
  });
  const graph = createGraph({
    contract: defineContract({ namespace: "observed-write", operations: { query } }),
  });

  try {
    const store = graph.api.query("one", {
      initial,
      equals: (current, candidate) => {
        if (candidate === revoked) owner.abort();

        return current.count === candidate.count;
      },
    });

    expect(publishObservedQueryValue(store, revoked, () => !owner.signal.aborted)).toBe(false);
    expect(owner.signal.aborted).toBe(true);
    expect(store.value.get()).toBe(initial);

    const retained = publishObservedQueryValue(store, equal, () => true);

    expect(retained && retained.isLatestWrite()).toBe(true);
    expect(retained && retained.isCurrent()).toBe(false);
    expect(store.value.get()).toBe(initial);

    const published = publishObservedQueryValue(store, next, () => true);

    expect(published && published.isCurrent()).toBe(true);
    expect(store.value.get()).toBe(next);

    store.set(next);
    expect(published && published.isLatestWrite()).toBe(false);
    expect(published && published.isCurrent()).toBe(false);
    expect(store.value.get()).toBe(next);
  } finally {
    graph.dispose();
  }
});

function listener(signal = new AbortController().signal) {
  const reports: Progress[] = [];
  const events: Array<QueryProgressEvent<Progress>> = [];
  let store: unknown;
  let receiver: unknown;
  const entry: QueryProgressCohortEntry<number, Progress> = {
    signal,
    onEvent(event, context) {
      store = context.store;
      receiver = this;
      events.push(event);
      if (event.kind === "report") reports.push(event.snapshot.value);
    },
  };

  return { entry, reports, events, store: () => store, receiver: () => receiver };
}

it("enrolls both call listeners before synchronous reports and joins a late listener without replay", async () => {
  const { graph, calls } = makeQuery();
  const firstSignal = new AbortController();
  const first = listener(firstSignal.signal);
  const second = listener();
  const late = listener();

  try {
    const store = callQueryWithProgress(graph.api.query, ["one"], [first.entry, second.entry]);

    expect(first.reports).toEqual([1, undefined]);
    expect(second.reports).toEqual([1, undefined]);
    expect(first.store()).toBe(store);
    expect(second.store()).toBe(store);
    expect(first.receiver()).toBe(first.entry);
    expect(store.value.get()).toBeUndefined();
    const joined = callQueryWithProgress(graph.api.query, ["one"], [late.entry]);

    expect(calls).toHaveLength(1);
    expect(
      late.events.map(({ kind, snapshot }) => [kind, snapshot.hasValue, snapshot.reportRevision]),
    ).toEqual([["current", true, 2]]);
    expect(observeQueryProgress(joined).capture().execution).toBe(store.progress.get().execution);
    firstSignal.abort();
    calls[0]!.report(4);
    expect(first.reports).toEqual([1, undefined]);
    expect(second.reports).toEqual([1, undefined, 4]);
    expect(late.reports).toEqual([4]);
    expect(calls[0]!.signal.aborted).toBe(false);
    calls[0]!.resolve(7);
    expect(await store.ready).toBe(7);
    expect(store.progress.get()).toMatchObject({ status: "complete", value: 4, reportRevision: 3 });
  } finally {
    graph.dispose();
    for (const call of calls) call.resolve(0);
  }
});

it("keeps reports on a local draft and discards reports from a replaced request", async () => {
  const { graph, calls } = makeQuery();
  const store = graph.api.query("one");
  const observation = observeQueryProgress(store);
  const previous = observation.capture().execution;
  const revisions: Progress[] = [];
  const stop = observation.subscribe((event) => {
    if (event.kind === "report") revisions.push(event.snapshot.value);
  });

  try {
    store.set(5);
    calls[0]!.report(3);
    expect(observation.capture().execution).toBe(previous);
    expect(store.value.get()).toBe(5);
    expect(revisions).toEqual([3]);
    const refresh = store.revalidate();

    expect(calls[0]!.signal.aborted).toBe(true);
    expect(observation.capture().execution).not.toBe(previous);
    calls[0]!.report(8);
    calls[1]!.report(9);
    expect(revisions).toEqual([3, 1, undefined, 9]);
    calls[0]!.resolve(8);
    calls[1]!.resolve(10);
    await refresh;
    expect(store.value.get()).toBe(10);
  } finally {
    stop();
    graph.dispose();
    for (const call of calls) call.resolve(0);
  }
});

it("enrolls a listener during delivery at the current frontier and queues its next report", async () => {
  const { graph, calls } = makeQuery();
  const store = graph.api.query("one");
  const late = listener();
  let duringDispatch: number | undefined;
  const stop = observeQueryProgress(store).subscribe((event) => {
    if (event.kind !== "report" || event.snapshot.value !== 3) return;
    callQueryWithProgress(graph.api.query, ["one"], [late.entry]);
    calls[0]!.report(4);
    duringDispatch = late.events.length;
  });

  try {
    calls[0]!.report(3);
    expect(duringDispatch).toBe(0);
    expect(late.events.map(({ kind, snapshot }) => [kind, snapshot.value])).toEqual([
      ["current", 3],
      ["report", 4],
    ]);
    expect(calls).toHaveLength(1);
  } finally {
    stop();
    graph.dispose();
    calls[0]!.resolve(0);
  }
});

it("passes branded options and explicit overrides through the normal member admission", () => {
  const query = createQuery<void, number, "one", number>({
    name: "progress-options",
    key: () => "one",
    fetch: () => Promise.resolve(3),
  });
  const graph = createGraph({
    contract: defineContract({ namespace: "progress-options", operations: { query } }),
  });

  try {
    let seen: number | undefined;
    const store = callQueryWithProgress(
      graph.api.query,
      [queryOptions({ initial: 1 }), { initial: 2 }],
      [
        {
          signal: new AbortController().signal,
          onEvent(_event, { store: acquired }) {
            seen = acquired.value.get();
          },
        },
      ],
    );

    expect(store.value.get()).toBe(2);
    expect(seen).toBe(2);
    const wrapper = () => graph.api.query();

    expect(() => callQueryWithProgress(wrapper, [], [])).toThrow(TypeError);
  } finally {
    graph.dispose();
  }
});

it("delivers a growing progress backlog and a late seed in FIFO order", async () => {
  const work = Promise.withResolvers<number>();
  let report!: (value: number) => void;
  let fetches = 0;
  const query = createQuery<string, number, string, number>({
    name: "progress-backlog",
    key: (input) => input,
    fetch: (_input, options) => {
      fetches++;
      report = options.reportProgress;
      return work.promise;
    },
  });
  const graph = createGraph({
    contract: defineContract({ namespace: "progress-backlog", operations: { query } }),
  });
  const store = graph.api.query("one");
  const observation = observeQueryProgress(store);
  const received: number[] = [];
  const late: Array<[string, number]> = [];
  let stopLate: (() => void) | undefined;
  const stop = observation.subscribe(({ kind, snapshot }) => {
    if (kind !== "report") return;
    received.push(snapshot.reportRevision);

    if (snapshot.reportRevision === 1) {
      for (let value = 2; value <= 8; value++) report(value);
    } else if (snapshot.reportRevision === 2) {
      report(9);
      stopLate = observation.subscribe((event) => {
        late.push([event.kind, event.snapshot.reportRevision]);
      });
    } else if (snapshot.reportRevision === 3) report(10);
  });

  try {
    report(1);
    report(11);
    work.resolve(1);
    expect(await store.ready).toBe(1);

    expect(received).toStrictEqual([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]);
    expect(late).toStrictEqual([
      ["current", 9],
      ["report", 10],
      ["report", 11],
      ["lifecycle", 11],
    ]);
    expect(store.progress.get()).toMatchObject({ status: "complete", reportRevision: 11 });
    expect(fetches).toBe(1);
  } finally {
    stopLate?.();
    stop();
    graph.dispose();
    work.resolve(0);
  }
});

it("retires queued progress and late seeds when a listener disposes the graph", () => {
  const work = Promise.withResolvers<number>();
  let report!: (value: number) => void;
  let signal!: AbortSignal;
  let fetches = 0;
  const query = createQuery<string, number, string, number>({
    name: "progress-retirement",
    key: (input) => input,
    fetch: (_input, options) => {
      fetches++;
      report = options.reportProgress;
      signal = options.abortSignal;
      return work.promise;
    },
  });
  const graph = createGraph({
    contract: defineContract({ namespace: "progress-retirement", operations: { query } }),
  });
  const store = graph.api.query("one");
  const observation = observeQueryProgress(store);
  const received: string[] = [];
  const late: string[] = [];
  let stopLate: (() => void) | undefined;
  const stop = observation.subscribe(({ kind, snapshot }) => {
    if (kind !== "report") return;
    received.push(String(snapshot.value));
    if (snapshot.reportRevision !== 1) return;

    for (let value = 2; value <= 8; value++) report(value);
    stopLate = observation.subscribe((event) => late.push(event.kind));
    report(9);
    graph.dispose();
  });

  try {
    report(1);
    report(10);
    expect(received).toStrictEqual(["1"]);
    expect(late).toStrictEqual([]);
    expect(signal.aborted).toBe(true);
    expect(fetches).toBe(1);
  } finally {
    stopLate?.();
    stop();
    graph.dispose();
    work.resolve(0);
  }
});
