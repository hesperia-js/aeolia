import { describe, expect, it } from "bun:test";
import {
  Fault,
  Signal,
  afterPropagation,
  computed,
  createObserver,
  signal,
  subscribe,
  withoutWrites,
} from "../../src/index.ts";
import { batch } from "../../src/reactive/index.ts";

describe("framework-controlled observers", () => {
  it("tracks dynamic dependencies and checks them after notification", () => {
    const branch = signal(true);
    const first = signal(0);
    const second = signal(0);
    let notifications = 0;
    let executions = 0;
    const observer = createObserver({
      notify() {
        notifications += 1;
        afterPropagation(() => {
          if (observer.check()) {
            observer.track(() => {
              executions += 1;
              return branch.get() ? first.get() : second.get();
            });
          }
        });
      },
    });

    observer.track(() => {
      executions += 1;
      return branch.get() ? first.get() : second.get();
    });
    expect(executions).toBe(1);

    first.set(1);
    expect(notifications).toBe(1);
    expect(executions).toBe(2);

    branch.set(false);
    expect(notifications).toBe(2);
    expect(executions).toBe(3);
    first.set(2);
    expect(notifications).toBe(2);
    second.set(1);
    expect(notifications).toBe(3);
    expect(executions).toBe(4);
    observer.dispose();
  });

  it("delivers a queued write to an observer attached later in the same handoff", () => {
    const amount = signal(1);
    const total = computed(() => amount.get() * 2);
    const changes: boolean[] = [];
    const observer = createObserver({
      notify() {
        afterPropagation(() => changes.push(observer.check()));
      },
    });

    expect(total.get()).toBe(2);
    amount.set(3);
    expect(total.get()).toBe(6);

    afterPropagation(() => {
      amount.set(4);
      expect(observer.track(() => total.get())).toBe(8);
    });
    expect(changes).toStrictEqual([false]);

    amount.update((value) => value + 1);
    expect(changes).toStrictEqual([false, true]);
    observer.dispose();
    amount.set(6);
    expect(total.get()).toBe(12);
    expect(changes).toStrictEqual([false, true]);
  });

  it("delivers the final batch value after attaching to a dormant computed", () => {
    const source = signal(0);
    const derived = computed(() => source.get() * 2);
    const values: number[] = [];
    const changes: boolean[] = [];
    const observer = createObserver({
      notify() {
        afterPropagation(() => changes.push(observer.check()));
      },
    });

    expect(derived.get()).toBe(0);
    let stop!: () => void;

    try {
      batch(() => {
        source.set(1);
        expect(observer.track(() => derived.get())).toBe(2);
        stop = subscribe(derived, (value) => values.push(value));
        expect(values).toStrictEqual([2]);
        expect(changes).toStrictEqual([]);
        batch(() => {
          source.set(2);
          expect(derived.get()).toBe(4);
          expect(values).toStrictEqual([2]);
          expect(changes).toStrictEqual([]);
        });
        source.set(3);
        expect(values).toStrictEqual([2]);
        expect(changes).toStrictEqual([]);
      });
      expect(values).toStrictEqual([2, 6]);
      expect(changes).toStrictEqual([true]);
      observer.dispose();

      batch(() => {
        source.set(4);
        source.set(3);
      });
      expect(values).toStrictEqual([2, 6]);

      const failure = new Error("batch body failed");

      expect(() =>
        batch(() => {
          source.set(4);
          throw failure;
        }),
      ).toThrow(failure);
      expect(values).toStrictEqual([2, 6, 8]);
      expect(derived.get()).toBe(8);
    } finally {
      observer.dispose();
      stop?.();
    }
  });

  it("delivers a sibling write when state equality throws", () => {
    const sibling = signal(0);
    const values: number[] = [];
    const stop = subscribe(sibling, (value) => values.push(value));
    const failure = new Error("state equality failed");
    let fail = true;
    const source = new Signal.State(1, {
      equals(a, b) {
        if (fail) {
          sibling.set(1);
          throw failure;
        }

        return Object.is(a, b);
      },
    });

    try {
      let caught: unknown;

      try {
        source.set(2);
      } catch (error) {
        caught = error;
      }

      expect(caught).toBe(failure);
      expect(source.get()).toBe(1);
      expect(values).toStrictEqual([0, 1]);
      fail = false;
      source.set(3);
      expect(source.get()).toBe(3);
    } finally {
      stop();
    }
  });

  it("preserves an invalidation caused while the initial tracking callback writes", () => {
    const source = signal(0);
    let notifications = 0;
    let executions = 0;
    const observer = createObserver({
      notify() {
        notifications += 1;
        afterPropagation(() => {
          if (observer.check()) {
            observer.track(() => {
              executions += 1;
              return source.get();
            });
          }
        });
      },
    });

    observer.track(() => {
      executions += 1;
      const value = source.get();

      if (value === 0) source.set(1);
      return value;
    });

    expect(source.get()).toBe(1);
    expect(notifications).toBe(1);
    expect(executions).toBe(2);
    observer.dispose();
  });

  it("uses computed change tokens so equal derived values do not rerun work", () => {
    const source = signal({ value: 0 });
    const derived = computed(() => source.get().value, { equals: Object.is });
    let notifications = 0;
    let executions = 0;
    const observer = createObserver({
      notify() {
        notifications += 1;
        afterPropagation(() => {
          if (observer.check()) {
            observer.track(() => {
              executions += 1;
              return derived.get();
            });
          }
        });
      },
    });

    observer.track(() => {
      executions += 1;
      return derived.get();
    });

    source.set({ value: 0 });
    expect(notifications).toBe(1);
    expect(executions).toBe(1);
    source.set({ value: 1 });
    expect(notifications).toBe(2);
    expect(executions).toBe(2);
    observer.dispose();
  });

  it("freezes notification callbacks and makes disposal terminal", () => {
    const source = signal(0);
    let observer!: ReturnType<typeof createObserver>;

    observer = createObserver({
      notify() {
        expect(() => source.get()).toThrow(Fault);
        expect(() => source.set(2)).toThrow(Fault);
      },
    });
    observer.track(() => source.get());
    source.set(1);
    observer.dispose();
    observer.dispose();
    expect(observer.check()).toBe(false);
    expect(() => observer.track(() => source.get())).toThrow("disposed");
    source.set(3);
  });

  it("forbids raw writes, including equal writes, only within nested synchronous scopes", () => {
    const source = signal(1);

    expect(() =>
      withoutWrites(() => {
        expect(source.get()).toBe(1);
        expect(() => source.set(1)).toThrow(Fault);
        withoutWrites(() => {
          expect(() => source.update((value) => value)).toThrow(Fault);
        });
      }),
    ).not.toThrow();
    expect(() =>
      withoutWrites(() => {
        throw new Error("cleanup failed");
      }),
    ).toThrow("cleanup failed");
    expect(() => source.set(2)).not.toThrow();
    expect(source.get()).toBe(2);
  });
});
