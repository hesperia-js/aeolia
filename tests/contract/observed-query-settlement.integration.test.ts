import { expect, test } from "bun:test";
import {
  computed,
  createGraph,
  createQuery,
  defineContract,
  observeQueryProgress,
  signal,
  subscribe,
} from "../../src/index.ts";
import {
  publishObservedQueryValue,
  querySuccessToken,
  trackQuerySuccess,
} from "../../src/contract/index.ts";

interface Reading {
  readonly current: number;
  readonly origin: "meter" | "correction";
}
type Value = Reading | undefined;

async function openMeter() {
  const calls: Array<{
    readonly execution: object;
    readonly original: Promise<Value>;
    readonly signal: AbortSignal;
    resolve(value: Value): void;
    reject(reason: Error): void;
  }> = [];
  const read = createQuery<string, Value, string>({
    name: "reading",
    key: (name) => name,
    fetch: (_name, { abortSignal, execution }) => {
      if (!execution) throw new Error("Missing the execution for this fetch");
      let resolve!: (value: Value) => void;
      let reject!: (reason: Error) => void;
      const original = new Promise<Value>((accept, fail) => {
        resolve = accept;
        reject = fail;
      });

      calls.push({ signal: abortSignal, execution, original, resolve, reject });
      return original;
    },
  });
  const graph = createGraph({
    contract: defineContract({ namespace: "meter", operations: { read } }),
  });
  const store = graph.api.read("one");
  const observation = observeQueryProgress(store);

  expect(observation.capture().execution).toBe(calls[0]!.execution);
  calls[0]!.resolve({ current: 0, origin: "meter" });
  await store.ready;

  return {
    graph,
    store,
    calls,
    observation,
    close() {
      graph.dispose();
      for (const call of calls) call.resolve(undefined);
    },
  };
}

const response = { current: 2, origin: "meter" } as const;
const edit = { current: 102, origin: "correction" } as const;

test("a later observation survives the exact original request without changing its result", async () => {
  const { store, calls, observation, close } = await openMeter();
  let passes = 0;
  const view = computed(() => {
    trackQuerySuccess(store);
    return ++passes;
  });
  const seen: Value[] = [];
  const stop = subscribe(store.value, (value) => seen.push(value));

  try {
    expect(view.get()).toBe(1);
    const previous = querySuccessToken(store);
    const refresh = store.revalidate();
    const job = calls[1]!;

    expect(job.execution).not.toBe(calls[0]!.execution);
    expect(observation.capture().execution).toBe(job.execution);
    const receipt = publishObservedQueryValue(store, edit, () => true, job.execution);

    expect(receipt && receipt.isCurrent()).toBe(true);
    expect(store.value.get()).toBe(edit);
    expect(store.status.get()).toBe("revalidating");
    expect(querySuccessToken(store)).toBe(previous);
    expect(view.get()).toBe(1);
    job.resolve(response);
    await refresh;
    expect(await job.original).toBe(response);
    expect(store.status.get()).toBe("ready");
    expect(await store.ready).toBe(edit);
    expect(receipt && receipt.isCurrent()).toBe(true);
    expect(observation.capture().status).toBe("complete");
    expect(querySuccessToken(store)).not.toBe(previous);
    expect(view.get()).toBe(2);
    expect(view.get()).toBe(2);
    expect(seen.map((v) => v?.current)).toStrictEqual([0, 102]);

    const another = store.revalidate();

    expect(publishObservedQueryValue(store, edit, () => true, job.execution)).toBe(false);
    calls[2]!.resolve(response);
    await another;
    expect(store.value.get()).toBe(response);
    expect(seen.map((v) => v?.current)).toStrictEqual([0, 102, 2]);
  } finally {
    stop();
    close();
  }
});

test("reentrant correction is visible to the very next subscriber and survives an equal echo", async () => {
  const { store, calls, close } = await openMeter();
  const delivered: Value[] = [];
  const corrections: boolean[] = [];
  const a = subscribe(store.value, (value) => {
    if (value !== response) return;
    const write = publishObservedQueryValue(store, edit, () => true, calls[1]!.execution);

    corrections.push(!!write && write.isCurrent());
  });
  const b = subscribe(store.value, (value) => delivered.push(value));

  try {
    const refresh = store.revalidate();
    const first = publishObservedQueryValue(store, response, () => true);

    expect(first).toBeTruthy();
    expect(first && first.isLatestWrite()).toBe(false);
    expect(corrections).toStrictEqual([true]);
    expect(delivered.map((v) => v?.current)).toStrictEqual([0, 102]);
    expect(publishObservedQueryValue(store, edit, () => true)).toBeTruthy();
    calls[1]!.resolve(response);
    await refresh;
    expect(await calls[1]!.original).toBe(response);
    expect(await store.ready).toBe(edit);
    expect(delivered.map((v) => v?.current)).toStrictEqual([0, 102]);
  } finally {
    b();
    a();
    close();
  }
});

test("ordinary observations and refused writes retain the default landing rule", async () => {
  const { store, calls, close } = await openMeter();
  const other = await openMeter();

  try {
    const refresh = store.revalidate();
    const sibling = other.store.revalidate();
    const job = calls[1]!;

    expect(publishObservedQueryValue(store, edit, () => true)).toBeTruthy();
    expect(publishObservedQueryValue(store, edit, () => false, job.execution)).toBe(false);
    expect(publishObservedQueryValue(store, edit, () => true, other.calls[1]!.execution)).toBe(
      false,
    );
    expect(publishObservedQueryValue(store, edit, () => true, {})).toBe(false);
    job.resolve(response);
    other.calls[1]!.resolve(response);
    await Promise.all([refresh, sibling]);
    expect(store.value.get()).toBe(response);
    expect(other.store.value.get()).toBe(response);
    expect(publishObservedQueryValue(store, edit, () => true, job.execution)).toBe(false);
  } finally {
    other.close();
    close();
  }
});

test("a present undefined does not convert a failed fetch into success", async () => {
  const { store, calls, close, observation } = await openMeter();

  try {
    const before = querySuccessToken(store);
    const refresh = store.revalidate();
    const job = calls[1]!;
    const cause = new Error("Meter offline");

    expect(publishObservedQueryValue(store, undefined, () => true, job.execution)).toBeTruthy();
    expect(store.value.get()).toBeUndefined();
    expect(store.available.get()).toBe(true);
    job.reject(cause);
    await refresh;
    expect(store.error.get()).toBe(cause);
    expect(observation.capture().status).toBe("failed");
    expect(querySuccessToken(store)).toBe(before);
    expect(store.value.get()).toBeUndefined();
    expect(store.available.get()).toBe(true);
    expect(store.status.get()).toBe("failed");
  } finally {
    close();
  }
});

test("replacement during admission cannot protect the next request", async () => {
  const { store, calls, close } = await openMeter();

  try {
    const first = store.revalidate();
    const original = calls[1]!;
    let second: Promise<void> | undefined;

    expect(
      publishObservedQueryValue(
        store,
        edit,
        () => {
          second ??= store.revalidate();
          return true;
        },
        original.execution,
      ),
    ).toBe(false);
    expect(original.signal.aborted).toBe(true);
    expect(calls).toHaveLength(3);
    original.resolve(edit);
    await first;
    expect(store.value.get()?.current).toBe(0);
    calls[2]!.resolve(response);
    await second;
    expect(await store.ready).toBe(response);
  } finally {
    close();
  }
});

test("a qualified equal observation protects only that active execution, including a later write", async () => {
  const { store, calls, close } = await openMeter();
  const values: Value[] = [];
  const stop = subscribe(store.value, (value) => values.push(value));

  try {
    store.set(edit);
    const refresh = store.revalidate();
    const job = calls[1]!;
    const published = publishObservedQueryValue(store, edit, () => true, job.execution);

    expect(published && published.isCurrent()).toBe(true);
    expect(values.map((value) => value?.current)).toStrictEqual([0, 102]);
    const latest = { current: 103, origin: "correction" } as const;

    store.set(latest);
    expect(published && published.isLatestWrite()).toBe(false);
    job.resolve(response);
    await refresh;
    expect(await store.ready).toBe(latest);
    expect(values.map((value) => value?.current)).toStrictEqual([0, 102, 103]);

    const next = store.revalidate();

    expect(publishObservedQueryValue(store, latest, () => true)).toBeTruthy();
    calls[2]!.resolve(response);
    await next;
    expect(await store.ready).toBe(response);
  } finally {
    stop();
    close();
  }
});

for (const mode of ["root-only", "child-only"] as const) {
  test(`a cold total observes an equal Query success with a ${mode} pull check`, async () => {
    const { store, calls, close } = await openMeter();
    const amountState = signal(4);
    const feeState = signal(3);
    const previous = querySuccessToken(store);
    const amount = computed(() => {
      const value = amountState.get();

      if (mode !== "child-only") return value;
      if (!trackQuerySuccess(store)) throw new Error("Missing child pull tracking");
      return value + (querySuccessToken(store) === previous ? 0 : 10);
    });
    const fee = computed(() => feeState.get());
    const total = computed(() => {
      const value = amount.get() + fee.get();

      if (mode !== "root-only") return value;
      if (!trackQuerySuccess(store)) throw new Error("Missing total pull tracking");
      return value + (querySuccessToken(store) === previous ? 0 : 10);
    });

    try {
      expect(previous).toBeDefined();
      const original = store.value.get();

      expect([total.get(), total.get(), total.get(), total.get()]).toStrictEqual([7, 7, 7, 7]);

      const refresh = store.revalidate();

      expect(calls).toHaveLength(2);
      calls[1]!.resolve(original);
      await refresh;
      expect(store.value.get()).toBe(original);
      expect(querySuccessToken(store)).not.toBe(previous);

      expect(total.get()).toBe(17);
      expect(total.get()).toBe(17);

      amountState.set(6);
      expect([total.get(), total.get()]).toStrictEqual([19, 19]);
      feeState.set(4);
      expect([total.get(), total.get()]).toStrictEqual([20, 20]);
    } finally {
      close();
    }
  });
}
