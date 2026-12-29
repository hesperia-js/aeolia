import { expect, test } from "bun:test";
import {
  afterPropagation,
  batch,
  computed,
  signal,
  subscribe,
  watch,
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

test("an intermediate read never changes which parity subscribers receive the final value", () => {
  const source = signal(1);
  const parity = computed(() => (source.get() % 2 ? "odd" : "even"));
  const early: string[] = [];
  const late: string[] = [];
  const stop = subscribe(parity, (value) => early.push(value));
  let stopLate: (() => void) | undefined;

  try {
    batch(() => {
      source.set(2);
      expect(parity.get()).toBe("even");
      stopLate = subscribe(parity, (value) => late.push(value));
      batch(() => source.set(3));
      expect(early).toStrictEqual(["odd"]);
      expect(late).toStrictEqual(["even"]);
    });
    expect(early).toStrictEqual(["odd"]);
    expect(late).toStrictEqual(["even", "odd"]);
    source.set(4);
    expect(early).toStrictEqual(["odd", "even"]);
    expect(late).toStrictEqual(["even", "odd", "even"]);
  } finally {
    stopLate?.();
    stop();
  }
});

test("a final comparison uses the source equality policy and retains a changed result", () => {
  const source = signal(1);
  const parity = computed(() => ({ n: source.get() }), {
    equals: (left, right) => left.n % 2 === right.n % 2,
  });
  const seen: number[] = [];
  const stop = subscribe(parity, ({ n }) => seen.push(n));

  try {
    batch(() => {
      source.set(2);
      expect(parity.get().n).toBe(2);
      source.set(3);
    });
    expect(seen).toStrictEqual([1]);
    expect(parity.get().n).toBe(3);
    batch(() => {
      source.set(4);
      expect(parity.get().n).toBe(4);
      source.set(5);
      expect(parity.get().n).toBe(5);
      source.set(6);
    });
    expect(seen).toStrictEqual([1, 6]);
  } finally {
    stop();
  }
});

test("net-equal State writes keep invalidation separate from value delivery", () => {
  const source = signal<number | undefined>(undefined);
  const values: Array<number | undefined> = [];
  const stop = subscribe(source, (value) => values.push(value));
  let invalidations = 0;
  const stopWatching = watch(source, () => {
    invalidations += 1;
  });

  try {
    batch(() => {
      source.set(1);
      expect(source.get()).toBe(1);
      source.set(undefined);
    });
    expect(values).toStrictEqual([undefined]);
    expect(invalidations).toBe(1);
    source.set(2);
    expect(values).toStrictEqual([undefined, 2]);
  } finally {
    stopWatching();
    stop();
  }
});

test("custom equality can still request delivery for a repeated reference", () => {
  const value = {};
  const source = signal(value, { equals: () => false });
  const seen: object[] = [];
  const stop = subscribe(source, (next) => seen.push(next));

  try {
    batch(() => {
      source.set(value);
      source.set(value);
    });
    expect(seen).toStrictEqual([value, value]);
  } finally {
    stop();
  }
});

test("a subscription closed by the final equality check receives no callback", () => {
  const seen: number[] = [];
  let stop: (() => void) | undefined;
  const source = signal(0, {
    equals(previous, next) {
      if (previous === 0 && next === 2) stop?.();

      return Object.is(previous, next);
    },
  });

  stop = subscribe(source, (value) => seen.push(value));

  try {
    batch(() => {
      source.set(1);
      source.set(2);
    });
    source.set(3);
    expect(source.get()).toBe(3);
    expect(seen).toStrictEqual([0]);
  } finally {
    stop();
  }
});

test("a suppressed representative never replaces the value last received", () => {
  const source = signal(0, { equals: (left, right) => Math.abs(left - right) <= 1 });
  const seen: number[] = [];
  const stop = subscribe(source, (value) => seen.push(value));

  try {
    batch(() => {
      source.set(3);
      source.set(1);
    });
    expect(source.get()).toBe(1);
    source.set(-1);
    expect(source.get()).toBe(-1);
    expect(seen).toStrictEqual([0]);
    source.set(4);
    expect(seen).toStrictEqual([0, 4]);
  } finally {
    stop();
  }
});

test("a comparison that writes defers delivery without repeating the comparison", () => {
  const side = signal(0);
  const source = signal(0, {
    equals(previous, next): boolean {
      if (previous === 0 && next === 2) side.set(side.get() + 1);

      return Object.is(previous, next);
    },
  });
  const seen: number[][] = [];
  const stop = subscribe(source, (value) => seen.push([value, side.get()]));

  try {
    batch(() => {
      source.set(1);
      source.set(2);
    });
    expect(seen).toStrictEqual([
      [0, 0],
      [2, 1],
    ]);
  } finally {
    stop();
  }
});

test("a write to the source during comparison supersedes the sampled candidate", () => {
  const source = signal(0, {
    equals(previous, next): boolean {
      if (previous === 0 && next === 2) source.set(3);

      return Object.is(previous, next);
    },
  });
  const seen: number[] = [];
  const stop = subscribe(source, (value) => seen.push(value));

  try {
    batch(() => {
      source.set(1);
      source.set(2);
    });
    expect(seen).toStrictEqual([0, 3]);
  } finally {
    stop();
  }
});

test("a failed final comparison leaves the delivered value intact for recovery", () => {
  const error = new Error("comparison failed");
  const source = signal(0, {
    equals(previous, next) {
      if (previous === 0 && next === 2) throw error;

      return Object.is(previous, next);
    },
  });
  const seen: number[] = [];
  const stop = subscribe(source, (value) => seen.push(value));

  try {
    expect(() =>
      batch(() => {
        source.set(1);
        source.set(2);
      }),
    ).toThrow(error);
    expect(source.get()).toBe(2);
    expect(seen).toStrictEqual([0]);
    source.set(0);
    expect(seen).toStrictEqual([0]);
    source.set(3);
    expect(seen).toStrictEqual([0, 3]);
  } finally {
    stop();
  }
});

test("equal computed samples retain the original delivery as the comparison baseline", () => {
  const source = signal(0);
  const view = computed(() => source.get(), {
    equals: (left, right) => Math.abs(left - right) <= 1,
  });
  const seen: number[] = [];
  const stop = subscribe(view, (value) => seen.push(value));

  try {
    batch(() => {
      source.set(1);
      expect(view.get()).toBe(1);
      source.set(2);
    });
    expect(seen).toStrictEqual([0, 2]);
    source.set(3);
    expect(seen).toStrictEqual([0, 2]);
    source.set(1);
    expect(view.get()).toBe(1);
    expect(seen).toStrictEqual([0, 2]);
  } finally {
    stop();
  }
});

test("a caught comparison failure cannot turn an equal recovery into a change", () => {
  const error = new Error("intermediate comparison failed");
  const source = signal(0);
  const view = computed(
    () => {
      const value = source.get();

      return value === 2 ? 0 : value;
    },
    {
      equals(previous, next) {
        if (previous === 0 && next === 1) throw error;

        return Object.is(previous, next);
      },
    },
  );
  const seen: number[] = [];
  const stop = subscribe(view, (value) => seen.push(value));
  const recover = (final: number) => {
    batch(() => {
      source.set(1);
      let caught: unknown;

      try {
        view.get();
      } catch (cause) {
        caught = cause;
      }

      expect(caught).toBe(error);
      expect(seen).toStrictEqual([0]);
      source.set(final);
    });
  };

  try {
    recover(2);
    expect(view.get()).toBe(0);
    expect(seen).toStrictEqual([0]);
    recover(3);
    expect(view.get()).toBe(3);
    expect(seen).toStrictEqual([0, 3]);
  } finally {
    stop();
  }
});
