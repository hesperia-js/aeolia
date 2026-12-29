import { expect, test } from "bun:test";
import {
  afterPropagation,
  batch,
  computed,
  signal,
  subscribe,
  withoutWrites,
} from "../../src/reactive/index.ts";

test("reads observe nested edits while existing subscribers get the final pair", () => {
  const x = signal(1);
  const y = signal(2);
  const pair = computed(() => [x.get(), y.get()]);
  const seen: number[][] = [];
  const stop = subscribe(pair, (v) => seen.push(v));

  try {
    const exact = {};

    expect(
      batch(() => {
        x.set(3);
        expect(pair.get()).toEqual([3, 2]);
        batch(() => y.set(4));
        expect(pair.get()).toEqual([3, 4]);
        expect(seen).toEqual([[1, 2]]);
        return exact;
      }),
    ).toBe(exact);
    expect(seen).toEqual([
      [1, 2],
      [3, 4],
    ]);
    expect(pair.get()).toEqual([3, 4]);
  } finally {
    stop();
  }
});

test("committed edits reach observers before a thrown callback returns to the caller", () => {
  const value = signal(0);
  const seen: number[] = [];
  const stop = subscribe(value, (v) => seen.push(v));
  const reason = new Error("interrupted edit");

  try {
    let caught: unknown;

    try {
      batch(() => {
        value.set(1);
        throw reason;
      });
    } catch (e) {
      caught = e;
    }

    expect(caught).toBe(reason);
    expect(seen).toEqual([0, 1]);
    expect(() => withoutWrites(() => batch(() => value.set(2)))).toThrow();
    expect(value.get()).toBe(1);
    value.set(3);
    expect(seen).toEqual([0, 1, 3]);
  } finally {
    stop();
  }
});

test("handoff waits for the outer scope, including an empty batch and cancellation", () => {
  const count = signal(0);
  const seen: number[] = [];
  const stop = subscribe(count, (v) => seen.push(v));

  try {
    batch(() => {
      count.set(1);
      afterPropagation(() => seen.push(count.get() * 10));
      batch(() => {
        const remove = afterPropagation(() => seen.push(999));

        remove();
        count.set(2);
      });
      expect(seen).toEqual([0]);
    });
    expect(seen).toEqual([0, 2, 20]);
    batch(() => {
      afterPropagation(() => seen.push(21));
      expect(seen).toEqual([0, 2, 20]);
    });
    expect(seen).toEqual([0, 2, 20, 21]);
  } finally {
    stop();
  }
});

test("a promise is returned unchanged and later writes propagate independently", async () => {
  const value = signal(0);
  const seen: number[] = [];
  const stop = subscribe(value, (n) => seen.push(n));

  try {
    const work = Promise.resolve().then(() => value.set(2));

    expect(
      batch(() => {
        value.set(1);
        return work;
      }),
    ).toBe(work);
    expect(seen).toEqual([0, 1]);
    await work;
    expect(seen).toEqual([0, 1, 2]);
  } finally {
    stop();
  }
});
