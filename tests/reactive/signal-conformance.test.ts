import { describe, expect, it } from "bun:test";
import { Fault, Signal } from "../../src/index.ts";
import { batch } from "../../src/reactive/index.ts";
import { __internal } from "../../src/reactive.ts";

function thrownBy(run: () => unknown): unknown {
  try {
    run();
  } catch (error) {
    return error;
  }

  return undefined;
}

describe("canonical Signals surface", () => {
  describe("constructor inputs", () => {
    it("uses each inherited option once across construction, writes and liveness changes", () => {
      for (const kind of ["state", "computed"]) {
        const reads: string[] = [];
        const hooks: unknown[] = [];
        const comparisons: unknown[] = [];

        class Options {
          get equals() {
            reads.push("equals");

            return function (this: unknown, left: number, right: number) {
              comparisons.push(this);

              return left === right;
            };
          }

          get label() {
            reads.push("label");

            return kind;
          }

          get [Signal.subtle.watched]() {
            reads.push("watched");

            return function (this: unknown) {
              hooks.push(["watched", this]);
            };
          }

          get [Signal.subtle.unwatched]() {
            reads.push("unwatched");

            return function (this: unknown) {
              hooks.push(["unwatched", this]);
            };
          }
        }

        const input = new Signal.State<number>(1);
        const options = new Options();
        const node =
          kind === "state"
            ? new Signal.State<number>(1, options)
            : new Signal.Computed(() => input.get(), options);
        const writer = node instanceof Signal.State ? node : input;
        const watcher = new Signal.subtle.Watcher(() => undefined);
        const expected = ["equals", "label", "watched", "unwatched"];

        expect(reads).toStrictEqual(expected);
        expect(node.get()).toBe(1);
        watcher.watch(node);
        writer.set(2);
        expect(node.get()).toBe(2);
        watcher.unwatch(node);
        watcher.watch(node);
        watcher.unwatch(node);

        expect(comparisons).toHaveLength(1);
        expect(comparisons[0]).toBe(node);
        expect(hooks).toStrictEqual([
          ["watched", node],
          ["unwatched", node],
          ["watched", node],
          ["unwatched", node],
        ]);
        expect(reads).toStrictEqual(expected);
      }
    });

    it("installs the comparator it validated even when a later getter changes it", () => {
      let compare = Object.is;
      const state = new Signal.State<number>(1, {
        get equals() {
          return compare;
        },
        get label() {
          compare = () => true;

          return "counter";
        },
      });

      state.set(2);
      expect(state.get()).toBe(2);
    });

    it("stops at the first invalid option and propagates getter errors", () => {
      const order = ["equals", "label", Signal.subtle.watched, Signal.subtle.unwatched];
      const failure = new Error("getter failed");

      for (const [index, key] of order.entries()) {
        const reads: PropertyKey[] = [];
        const options = new Proxy(
          {},
          {
            get(_, field) {
              reads.push(field);
              if (field === key) return null;
              if (reads.length > index + 1) throw failure;

              return undefined;
            },
          },
        );

        expect(() => new Signal.State(0, options)).toThrow(TypeError);
        expect(reads).toStrictEqual(order.slice(0, index + 1));
        reads.length = 0;
        expect(() => new Signal.Computed(() => 0, options)).toThrow(TypeError);
        expect(reads).toStrictEqual(order.slice(0, index + 1));
      }

      const options = {
        get equals(): never {
          throw failure;
        },
      };

      expect(thrownBy(() => new Signal.State(0, options))).toBe(failure);
      expect(thrownBy(() => new Signal.Computed(() => 0, options))).toBe(failure);
      expect(() => new Signal.Computed(null as never, options)).toThrow(TypeError);
    });

    it("rejects malformed Signal options before creating a signal", () => {
      const invalidOptions = [
        null,
        1,
        { equals: true },
        { label: 1 },
        { [Signal.subtle.watched]: true },
        { [Signal.subtle.unwatched]: true },
      ];

      for (const options of invalidOptions) {
        expect(() => new Signal.State(0, options as never)).toThrow(TypeError);
      }
    });

    it("rejects a non-function Computed callback at construction", () => {
      expect(() => new Signal.Computed(1 as never)).toThrow(TypeError);
    });
  });

  describe("classes, receivers, and subclassing", () => {
    it("exposes State, Computed, and Watcher as constructible classes", () => {
      const state = new Signal.State(1);
      const computed = new Signal.Computed(() => state.get() * 2);
      const watcher = new Signal.subtle.Watcher(() => undefined);

      expect(state).toBeInstanceOf(Signal.State);
      expect(computed).toBeInstanceOf(Signal.Computed);
      expect(watcher).toBeInstanceOf(Signal.subtle.Watcher);
      expect(Object.getPrototypeOf(state)).toBe(Signal.State.prototype);
      expect(Object.getPrototypeOf(computed)).toBe(Signal.Computed.prototype);
      expect(Object.getPrototypeOf(watcher)).toBe(Signal.subtle.Watcher.prototype);
      expect(state.get()).toBe(1);
      expect(computed.get()).toBe(2);
    });

    it("supports subclassing without losing graph behavior", () => {
      class ChildState extends Signal.State<number> {
        increment(): void {
          this.set(this.get() + 1);
        }
      }

      class ChildComputed extends Signal.Computed<number> {
        readonly kind = "child";
      }

      const state = new ChildState(1);
      const computed = new ChildComputed(() => state.get() * 2);

      state.increment();

      expect(state).toBeInstanceOf(ChildState);
      expect(computed).toBeInstanceOf(ChildComputed);
      expect(state.get()).toBe(2);
      expect(computed.get()).toBe(4);
      expect(computed.kind).toBe("child");
    });

    it("identifies canonical instances without accepting lookalikes", () => {
      const state = new Signal.State(1);
      const computed = new Signal.Computed(() => state.get());
      const watcher = new Signal.subtle.Watcher(() => undefined);

      expect(Signal.isState(state)).toBe(true);
      expect(Signal.isState(computed)).toBe(false);
      expect(Signal.isComputed(computed)).toBe(true);
      expect(Signal.isComputed(state)).toBe(false);
      expect(Signal.isWatcher(watcher)).toBe(true);
      expect(Signal.isWatcher({ watch() {}, unwatch() {}, getPending() {} })).toBe(false);
      expect(Signal.isState({ get: () => 1, set() {} })).toBe(false);
      expect(Signal.isComputed(null)).toBe(false);
    });

    it("rejects methods called with foreign receivers", () => {
      const state = new Signal.State(1);
      const computed = new Signal.Computed(() => 1);
      const watcher = new Signal.subtle.Watcher(() => undefined);

      expect(() => Signal.State.prototype.get.call({})).toThrow(TypeError);
      expect(() => Signal.State.prototype.set.call({}, 2)).toThrow(TypeError);
      expect(() => Signal.Computed.prototype.get.call({})).toThrow(TypeError);
      expect(() => Signal.subtle.Watcher.prototype.watch.call({}, state)).toThrow(TypeError);
      expect(() => Signal.subtle.Watcher.prototype.unwatch.call({}, state)).toThrow(TypeError);
      expect(() => Signal.subtle.Watcher.prototype.getPending.call({})).toThrow(TypeError);

      watcher.watch(computed);
      watcher.unwatch(computed);
    });
  });

  describe("State", () => {
    it("uses Object.is by default", () => {
      const state = new Signal.State(Number.NaN);
      let notifications = 0;
      const watcher = new Signal.subtle.Watcher(() => {
        notifications += 1;
      });

      watcher.watch(state);
      state.set(Number.NaN);
      expect(notifications).toBe(0);

      state.set(-0);
      expect(notifications).toBe(1);
      expect(Object.is(state.get(), -0)).toBe(true);

      watcher.watch();
      state.set(+0);
      expect(notifications).toBe(2);
      expect(Object.is(state.get(), +0)).toBe(true);
    });

    it("uses a custom equality function and binds it to the State", () => {
      const receiver = { value: undefined as unknown };
      let calls = 0;
      const state = new Signal.State(1, {
        equals: function (this: unknown, a: number, b: number): boolean {
          receiver.value = this;
          calls += 1;
          return a === b;
        },
      });

      state.set(1);
      state.set(2);

      expect(calls).toBe(2);
      expect(receiver.value).toBe(state);
      expect(state.get()).toBe(2);
    });

    it("aborts a State write when equality throws", () => {
      const failure = new Error("state equality failed");
      const state = new Signal.State(1, {
        equals: () => {
          throw failure;
        },
      });
      let notifications = 0;
      const watcher = new Signal.subtle.Watcher(() => {
        notifications += 1;
      });

      watcher.watch(state);

      expect(() => state.set(2)).toThrow(failure);
      expect(state.get()).toBe(1);
      expect(notifications).toBe(0);
    });
  });

  describe("Computed", () => {
    it("is lazy and memoized, then recomputes after a dependency changes", () => {
      const source = new Signal.State(1);
      let runs = 0;
      const value = new Signal.Computed(() => {
        runs += 1;
        return source.get() * 2;
      });

      expect(runs).toBe(0);
      expect(value.get()).toBe(2);
      expect(value.get()).toBe(2);
      expect(runs).toBe(1);

      source.set(2);
      expect(runs).toBe(1);
      expect(value.get()).toBe(4);
      expect(runs).toBe(2);
    });

    it("validates a detached value lazily when the first watcher arrives", () => {
      const source = new Signal.State(1);
      let runs = 0;
      const value = new Signal.Computed(() => {
        runs += 1;
        return source.get() * 2;
      });
      let notifications = 0;
      const watcher = new Signal.subtle.Watcher(() => {
        notifications += 1;
      });

      expect(value.get()).toBe(2);
      source.set(2);
      watcher.watch(value);
      expect(runs).toBe(1);
      expect(notifications).toBe(0);
      expect(watcher.getPending()).toStrictEqual([]);
      expect(value.peek()).toBe(4);
      expect(value.get()).toBe(4);
      expect(runs).toBe(2);
      watcher.unwatch(value);
      source.set(3);
      watcher.watch(value);
      expect(value.get()).toBe(6);
      expect(runs).toBe(3);
      expect(notifications).toBe(0);
      watcher.unwatch(value);
    });

    it("rechecks a value read before its watched hook writes the source", () => {
      const source = new Signal.State(1);
      const seen: number[] = [];
      const value = new Signal.Computed(() => source.get() * 2, {
        [Signal.subtle.watched](): void {
          seen.push(value.get());
          source.set(2);
          seen.push(value.get());
        },
      });
      const watcher = new Signal.subtle.Watcher(() => undefined);

      expect(value.get()).toBe(2);
      watcher.watch(value);
      expect(seen).toStrictEqual([2, 4]);
      expect(value.get()).toBe(4);
      expect(value.get()).toBe(4);
      watcher.unwatch(value);
    });

    it("rechecks a later input written while the first input becomes watched", () => {
      const later = new Signal.State(2);
      const seen: number[] = [];
      const first = new Signal.State(1, {
        [Signal.subtle.watched](): void {
          seen.push(sum.get());
          later.set(4);
        },
      });
      const sum = new Signal.Computed(() => first.get() + later.get());
      const watcher = new Signal.subtle.Watcher(() => undefined);

      expect(sum.get()).toBe(3);
      watcher.watch(sum);
      expect(seen).toStrictEqual([3]);
      expect(sum.get()).toBe(5);
      watcher.unwatch(sum);
    });

    it("stops attaching the new branch when a hook removes the last watcher", () => {
      const switchBranch = new Signal.State(false);
      const tail = new Signal.State(10);
      const watcher = new Signal.subtle.Watcher(() => undefined);
      const right = new Signal.State(2, {
        [Signal.subtle.watched](): void {
          watcher.unwatch(value);
        },
      });
      const value = new Signal.Computed(() => (switchBranch.get() ? right.get() + tail.get() : 1));

      expect(value.get()).toBe(1);
      switchBranch.set(true);
      watcher.watch(value);
      expect(value.get()).toBe(12);
      expect(Signal.subtle.hasSinks(value)).toBe(false);
      expect(Signal.subtle.hasSinks(right)).toBe(false);
      expect(Signal.subtle.hasSinks(tail)).toBe(false);
    });

    it("rechecks an equal child after its new input changes during attachment", () => {
      const switchBranch = new Signal.State(false);
      const right = new Signal.State(1, {
        [Signal.subtle.watched](): void {
          right.set(2);
        },
      });
      const inner = new Signal.Computed(() => (switchBranch.get() ? right.get() : 1));
      const outer = new Signal.Computed(() => inner.get());
      const watcher = new Signal.subtle.Watcher(() => undefined);

      expect(outer.get()).toBe(1);
      watcher.watch(outer);
      switchBranch.set(true);
      expect(outer.get()).toBe(1);
      expect(outer.get()).toBe(2);
      watcher.unwatch(outer);
    });

    it("keeps later inputs connected when an unwatched hook restores a watcher", () => {
      const original = new Signal.subtle.Watcher(() => undefined);
      const replacement = new Signal.subtle.Watcher(() => undefined);
      let restore = true;
      const first = new Signal.State(1, {
        [Signal.subtle.unwatched](): void {
          if (!restore) return;
          restore = false;
          first.set(3);
          replacement.watch(value);
        },
      });
      const tail = new Signal.State(2);
      const value = new Signal.Computed(() => first.get() + tail.get());

      expect(value.get()).toBe(3);
      original.watch(value);
      expect(value.get()).toBe(3);
      original.unwatch(value);
      expect(Signal.subtle.hasSinks(tail)).toBe(true);
      expect(value.get()).toBe(5);
      tail.set(4);
      expect(value.get()).toBe(7);
      replacement.unwatch(value);
      expect(Signal.subtle.hasSinks(first)).toBe(false);
      expect(Signal.subtle.hasSinks(tail)).toBe(false);
    });

    it("checks detached ancestors while keeping equal intermediate values quiet", () => {
      const source = new Signal.State(1);
      let innerRuns = 0;
      let outerRuns = 0;
      const inner = new Signal.Computed(() => {
        innerRuns += 1;
        return source.get() % 2;
      });
      const outer = new Signal.Computed(() => {
        outerRuns += 1;
        return inner.get() + 10;
      });
      const watcher = new Signal.subtle.Watcher(() => undefined);

      expect(outer.get()).toBe(11);
      source.set(3);
      watcher.watch(outer);
      expect([innerRuns, outerRuns]).toStrictEqual([1, 1]);
      expect(outer.get()).toBe(11);
      expect([innerRuns, outerRuns]).toStrictEqual([2, 1]);
      watcher.unwatch(outer);
      source.set(4);
      watcher.watch(outer);
      expect(outer.get()).toBe(10);
      expect([innerRuns, outerRuns]).toStrictEqual([3, 2]);
      watcher.unwatch(outer);
    });

    it("reports a real write before the first validation pull", () => {
      const source = new Signal.State(1);
      const value = new Signal.Computed(() => source.get() * 2);
      let notifications = 0;
      const watcher = new Signal.subtle.Watcher(() => {
        notifications += 1;
      });

      expect(value.get()).toBe(2);
      source.set(2);
      watcher.watch(value);
      expect(notifications).toBe(0);
      source.set(3);
      source.set(4);
      expect(notifications).toBe(1);
      expect(watcher.getPending()).toStrictEqual([value]);
      expect(value.get()).toBe(8);
      watcher.unwatch(value);
    });

    it("rechecks a cached failure after its detached source recovers", () => {
      const source = new Signal.State(0);
      const failure = new Error("not ready");
      let runs = 0;
      const value = new Signal.Computed(() => {
        runs += 1;
        if (source.get() === 0) throw failure;
        return source.get();
      });
      const watcher = new Signal.subtle.Watcher(() => undefined);

      expect(thrownBy(() => value.get())).toBe(failure);
      watcher.watch(value);
      expect(thrownBy(() => value.get())).toBe(failure);
      expect(runs).toBe(1);
      watcher.unwatch(value);
      source.set(2);
      watcher.watch(value);
      expect(runs).toBe(1);
      expect(value.get()).toBe(2);
      expect(runs).toBe(2);
      watcher.unwatch(value);
    });

    it("keeps a live computation failure cached until a dependency invalidates it", () => {
      const source = new Signal.State(0);
      const failure = new Error("not ready");
      let runs = 0;
      const value = new Signal.Computed(() => {
        runs += 1;
        if (source.get() === 0) throw failure;
        return source.get();
      });
      const watcher = new Signal.subtle.Watcher(() => undefined);

      expect(() => value.get()).toThrow(failure);
      watcher.watch(value);
      expect(() => value.get()).toThrow(failure);
      expect(runs).toBe(1);

      source.set(2);
      expect(watcher.getPending()).toEqual([value]);
      expect(value.get()).toBe(2);
      expect(runs).toBe(2);
    });

    it("tracks dynamic dependencies and drops branches no longer read", () => {
      const chooseLeft = new Signal.State(true);
      const left = new Signal.State("left");
      const right = new Signal.State("right");
      let runs = 0;
      const value = new Signal.Computed(() => {
        runs += 1;
        return chooseLeft.get() ? left.get() : right.get();
      });

      expect(value.get()).toBe("left");
      right.set("right-2");
      expect(value.get()).toBe("left");
      expect(runs).toBe(1);

      chooseLeft.set(false);
      expect(value.get()).toBe("right-2");
      left.set("left-2");
      expect(value.get()).toBe("right-2");
      right.set("right-3");
      expect(value.get()).toBe("right-3");
      expect(runs).toBe(3);
    });

    it("binds the callback and custom equality to the Computed instance", () => {
      const source = new Signal.State(1);
      const callbackReceiver = { value: undefined as unknown };
      const equalityReceiver = { value: undefined as unknown };
      const value = new Signal.Computed(
        function (this: unknown): number {
          callbackReceiver.value = this;
          return source.get();
        },
        {
          equals: function (this: unknown, a: number, b: number): boolean {
            equalityReceiver.value = this;
            return a === b;
          },
        },
      );

      expect(value.get()).toBe(1);
      source.set(2);
      expect(value.get()).toBe(2);
      expect(callbackReceiver.value).toBe(value);
      expect(equalityReceiver.value).toBe(value);
    });

    it("tracks equality reads on the inner Computed without leaking them to its caller", () => {
      const exact = new Signal.State(1);
      const tolerance = new Signal.State(0.1);
      const outerTrigger = new Signal.State(0);
      let innerRuns = 0;
      let outerRuns = 0;
      let equalityRuns = 0;
      const inner = new Signal.Computed(
        () => {
          innerRuns += 1;
          return exact.get();
        },
        {
          equals: (a, b) => {
            equalityRuns += 1;
            tolerance.get();
            return a === b;
          },
        },
      );
      const outer = new Signal.Computed(() => {
        outerRuns += 1;
        outerTrigger.get();
        return inner.get();
      });

      expect(outer.get()).toBe(1);
      exact.set(2);
      outerTrigger.set(1);
      expect(outer.get()).toBe(2);
      expect([innerRuns, outerRuns, equalityRuns]).toEqual([2, 2, 1]);

      tolerance.set(0.2);
      expect(outer.get()).toBe(2);
      expect([innerRuns, outerRuns, equalityRuns]).toEqual([3, 2, 2]);
    });

    it("caches a computed equality failure until a dependency changes", () => {
      const source = new Signal.State(0);
      const failure = new Error("computed equality failed");
      let runs = 0;
      let equalityRuns = 0;
      const value = new Signal.Computed(
        () => {
          runs += 1;
          return source.get();
        },
        {
          equals: () => {
            equalityRuns += 1;
            throw failure;
          },
        },
      );

      expect(value.get()).toBe(0);
      source.set(1);
      expect(() => value.get()).toThrow(failure);
      expect(() => value.get()).toThrow(failure);
      expect([runs, equalityRuns]).toEqual([2, 1]);

      source.set(2);
      expect(() => value.get()).toThrow(failure);
      expect([runs, equalityRuns]).toEqual([3, 2]);
    });

    it("does not propagate a computed equality match to its downstream readers", () => {
      const source = new Signal.State(0);
      let innerRuns = 0;
      let outerRuns = 0;
      const inner = new Signal.Computed(() => {
        innerRuns += 1;
        return Math.floor(source.get() / 2);
      });
      const outer = new Signal.Computed(() => {
        outerRuns += 1;
        return inner.get() + 1;
      });

      expect(outer.get()).toBe(1);
      source.set(1);
      expect(outer.get()).toBe(1);
      expect([innerRuns, outerRuns]).toEqual([2, 1]);

      source.set(2);
      expect(outer.get()).toBe(2);
      expect([innerRuns, outerRuns]).toEqual([3, 2]);
    });

    it("caches a computation failure and recovers after its dependency changes", () => {
      const source = new Signal.State(0);
      const failure = new Error("not ready");
      let runs = 0;
      const value = new Signal.Computed(() => {
        runs += 1;
        if (source.get() === 0) throw failure;
        return source.get() * 2;
      });

      expect(() => value.get()).toThrow(failure);
      expect(() => value.get()).toThrow(failure);
      expect(runs).toBe(1);
      source.set(2);
      expect(value.get()).toBe(4);
      expect(runs).toBe(2);
    });

    it("allows a computed callback to write State without making the write asynchronous", () => {
      const source = new Signal.State(0);
      let runs = 0;
      const value = new Signal.Computed(() => {
        runs += 1;
        const current = source.get();

        if (current === 0) source.set(1);
        return source.get();
      });

      expect(value.get()).toBe(1);
      expect(source.get()).toBe(1);
      expect(runs).toBe(1);
      expect(value.get()).toBe(1);
      expect(runs).toBe(1);
    });

    it("rejects thenable results as the Aeolia synchronous-computation extension", () => {
      let thenReads = 0;
      let thenCalls = 0;
      const thenable = {
        // oxlint-disable-next-line unicorn/no-thenable
        get then(): () => void {
          thenReads += 1;
          return () => {
            thenCalls += 1;
          };
        },
      };
      const value = new Signal.Computed(() => thenable);

      const error = thrownBy(() => value.get());

      expect(error).toBeInstanceOf(Fault);
      expect((error as Fault).kind).toBe("async-compute");
      expect(thenReads).toBe(1);
      expect(thenCalls).toBe(0);
    });
  });

  describe("tracking and graph introspection", () => {
    it("supports untrack and restores the current computation after a throw", () => {
      const tracked = new Signal.State(1);
      const untracked = new Signal.State(10);
      const failure = new Error("untrack callback failed");
      let value!: Signal.Computed<number>;
      let seenCurrent: unknown;
      let currentAfterThrow: unknown;

      value = new Signal.Computed(() => {
        seenCurrent = Signal.subtle.currentComputed();
        expect(() =>
          Signal.subtle.untrack(() => {
            untracked.get();
            throw failure;
          }),
        ).toThrow(failure);
        currentAfterThrow = Signal.subtle.currentComputed();
        return tracked.get() + Signal.subtle.untrack(() => untracked.get());
      });

      expect(Signal.subtle.currentComputed()).toBeNull();
      expect(value.get()).toBe(11);
      expect(seenCurrent).toBe(value);
      expect(currentAfterThrow).toBe(value);
      untracked.set(20);
      expect(value.get()).toBe(11);
      tracked.set(2);
      expect(value.get()).toBe(22);
    });

    it("reports ordered immediate sources and live sinks", () => {
      const first = new Signal.State(1);
      const second = new Signal.State(2);
      const value = new Signal.Computed(() => {
        second.get();
        first.get();
        second.get();
        return first.get() + second.get();
      });

      expect(Signal.subtle.hasSources(value)).toBe(false);
      expect(Signal.subtle.introspectSources(value)).toEqual([]);
      expect(Signal.subtle.hasSinks(first)).toBe(false);

      expect(value.get()).toBe(3);
      expect(Signal.subtle.hasSources(value)).toBe(true);
      expect(Signal.subtle.introspectSources(value)).toEqual([second, first]);
      expect(Signal.subtle.introspectSources(value)).not.toBe(
        Signal.subtle.introspectSources(value),
      );

      const watcher = new Signal.subtle.Watcher(() => undefined);

      watcher.watch(value);
      expect(Signal.subtle.hasSinks(value)).toBe(true);
      expect(Signal.subtle.hasSinks(first)).toBe(true);
      expect(Signal.subtle.hasSinks(second)).toBe(true);
      expect(Signal.subtle.introspectSinks(first)).toEqual([value]);
      expect(Signal.subtle.introspectSinks(value)).toEqual([watcher]);
      expect(Signal.subtle.introspectSources(watcher)).toEqual([value]);

      watcher.unwatch(value);
      expect(Signal.subtle.hasSinks(first)).toBe(false);
      expect(Signal.subtle.hasSinks(second)).toBe(false);
    });

    it("rejects values outside each subtle introspection domain", () => {
      const state = new Signal.State(1);
      const watcher = new Signal.subtle.Watcher(() => undefined);

      expect(() => Signal.subtle.introspectSources(state as never)).toThrow(TypeError);
      expect(() => Signal.subtle.hasSources(state as never)).toThrow(TypeError);
      expect(() => Signal.subtle.introspectSinks(watcher as never)).toThrow(TypeError);
      expect(() => Signal.subtle.hasSinks(watcher as never)).toThrow(TypeError);
    });

    it("does not evaluate an uninitialized computed merely because it is watched", () => {
      const source = new Signal.State(1);
      let runs = 0;
      const value = new Signal.Computed(() => {
        runs += 1;
        return source.get() * 2;
      });
      let notifications = 0;
      const watcher = new Signal.subtle.Watcher(() => {
        notifications += 1;
      });

      watcher.watch(value);
      expect(runs).toBe(0);
      expect(Signal.subtle.introspectSources(value)).toEqual([]);
      expect(notifications).toBe(0);

      source.set(2);
      expect(notifications).toBe(0);
      expect(value.get()).toBe(4);
      expect(runs).toBe(1);
      watcher.watch();
      source.set(3);
      expect(notifications).toBe(1);
      expect(value.get()).toBe(6);
      expect(runs).toBe(2);
    });
  });

  describe("liveness hooks", () => {
    it("fires watched and unwatched only on first and last live descendant", () => {
      const events: string[] = [];
      const watchedReceiver = { value: undefined as unknown };
      const unwatchedReceiver = { value: undefined as unknown };
      const state = new Signal.State(1, {
        [Signal.subtle.watched]: function (this: unknown): void {
          watchedReceiver.value = this;
          events.push("watched");
        },
        [Signal.subtle.unwatched]: function (this: unknown): void {
          unwatchedReceiver.value = this;
          events.push("unwatched");
        },
      });
      const derived = new Signal.Computed(() => state.get());
      const first = new Signal.subtle.Watcher(() => undefined);
      const second = new Signal.subtle.Watcher(() => undefined);

      derived.get();
      expect(events).toEqual([]);
      first.watch(derived);
      expect(events).toEqual(["watched"]);
      second.watch(derived);
      expect(events).toEqual(["watched"]);
      second.unwatch(derived);
      expect(events).toEqual(["watched"]);
      first.unwatch(derived);
      expect(events).toEqual(["watched", "unwatched"]);
      expect(watchedReceiver.value).toBe(state);
      expect(unwatchedReceiver.value).toBe(state);
    });

    it("retires the selected dependency after a watched hook reads a changed branch", () => {
      const chooseLeft = new Signal.State(true);
      const left = new Signal.State(1);
      const events: string[] = [];
      const right = new Signal.State(2, {
        [Signal.subtle.watched]() {
          events.push("attached");
        },
        [Signal.subtle.unwatched]() {
          events.push("released");
        },
      });
      const reads: number[] = [];
      const value = new Signal.Computed(() => (chooseLeft.get() ? left.get() : right.get()), {
        [Signal.subtle.watched](): void {
          reads.push(value.get());
        },
      });
      const watcher = new Signal.subtle.Watcher(() => {
        events.push("changed");
      });

      expect(value.get()).toBe(1);
      chooseLeft.set(false);
      watcher.watch(value);
      expect(reads).toStrictEqual([2]);
      expect(events).toStrictEqual(["attached"]);
      expect(Signal.subtle.hasSinks(left)).toBe(false);
      expect(Signal.subtle.introspectSinks(right)).toStrictEqual([value]);
      right.set(3);
      expect(events).toStrictEqual(["attached", "changed"]);
      expect(value.get()).toBe(3);
      watcher.unwatch(value);
      expect(events).toStrictEqual(["attached", "changed", "released"]);
      expect(Signal.subtle.hasSinks(chooseLeft)).toBe(false);
      expect(Signal.subtle.hasSinks(right)).toBe(false);
      right.set(4);
      watcher.watch(value);
      expect(reads).toStrictEqual([2, 4]);
      watcher.unwatch(value);
      expect(events).toStrictEqual(["attached", "changed", "released", "attached", "released"]);
    });

    it("releases a dependency first read by the activation hook", () => {
      const source = new Signal.State(5);
      const reads: number[] = [];
      const value = new Signal.Computed(() => source.get(), {
        [Signal.subtle.watched](): void {
          reads.push(value.get());
        },
      });
      const watcher = new Signal.subtle.Watcher(() => undefined);

      watcher.watch(value);
      expect(reads).toStrictEqual([5]);
      expect(Signal.subtle.introspectSinks(source)).toStrictEqual([value]);
      watcher.unwatch(value);
      expect(Signal.subtle.hasSinks(source)).toBe(false);
    });

    it("skips obsolete inputs when a source hook pulls a detached branch", () => {
      const reads: number[] = [];
      const chooseLeft = new Signal.State(true, {
        [Signal.subtle.watched](): void {
          reads.push(value.get());
        },
      });
      const left = new Signal.State(1);
      const right = new Signal.State(2);
      const offset = new Signal.State(10);
      const value = new Signal.Computed(() => {
        const selected = chooseLeft.get() ? left.get() : right.get();

        return selected + offset.get();
      });
      const watcher = new Signal.subtle.Watcher(() => undefined);

      expect(value.get()).toBe(11);
      chooseLeft.set(false);
      watcher.watch(value);
      expect(reads).toStrictEqual([12]);
      expect(Signal.subtle.hasSinks(left)).toBe(false);
      expect(Signal.subtle.hasSinks(right)).toBe(true);
      expect(Signal.subtle.hasSinks(offset)).toBe(true);
      offset.set(20);
      expect(value.get()).toBe(22);
      watcher.unwatch(value);
      expect(Signal.subtle.hasSinks(chooseLeft)).toBe(false);
      expect(Signal.subtle.hasSinks(right)).toBe(false);
      expect(Signal.subtle.hasSinks(offset)).toBe(false);
    });

    it("stops attaching inputs when a source hook removes the last watcher", () => {
      const watcher = new Signal.subtle.Watcher(() => undefined);
      const first = new Signal.State(1, {
        [Signal.subtle.watched](): void {
          watcher.unwatch(value);
        },
      });
      const second = new Signal.State(2);
      const value = new Signal.Computed(() => first.get() + second.get());

      expect(value.get()).toBe(3);
      watcher.watch(value);
      expect(Signal.subtle.hasSinks(value)).toBe(false);
      expect(Signal.subtle.hasSinks(first)).toBe(false);
      expect(Signal.subtle.hasSinks(second)).toBe(false);
    });

    it("fires lifecycle hooks for a Computed and binds them to that instance", () => {
      const source = new Signal.State(1);
      const events: string[] = [];
      const watchedReceiver = { value: undefined as unknown };
      const unwatchedReceiver = { value: undefined as unknown };
      const value = new Signal.Computed(() => source.get(), {
        [Signal.subtle.watched]: function (this: unknown): void {
          watchedReceiver.value = this;
          events.push("watched");
        },
        [Signal.subtle.unwatched]: function (this: unknown): void {
          unwatchedReceiver.value = this;
          events.push("unwatched");
        },
      });
      const watcher = new Signal.subtle.Watcher(() => undefined);

      value.get();
      watcher.watch(value);
      watcher.unwatch(value);

      expect(events).toEqual(["watched", "unwatched"]);
      expect(watchedReceiver.value).toBe(value);
      expect(unwatchedReceiver.value).toBe(value);
    });

    it("throws a watched-hook failure without rolling back the live edge", () => {
      const failure = new Error("watched hook failed");
      const state = new Signal.State(1, {
        [Signal.subtle.watched]: () => {
          throw failure;
        },
      });
      const watcher = new Signal.subtle.Watcher(() => undefined);

      expect(() => watcher.watch(state)).toThrow(failure);
      expect(Signal.subtle.hasSinks(state)).toBe(true);
      expect(Signal.subtle.introspectSinks(state)).toEqual([watcher]);

      expect(() => watcher.unwatch(state)).not.toThrow();
      expect(Signal.subtle.hasSinks(state)).toBe(false);
    });

    it("throws an unwatched-hook failure after removing the live edge", () => {
      const failure = new Error("unwatched hook failed");
      const state = new Signal.State(1, {
        [Signal.subtle.unwatched]: () => {
          throw failure;
        },
      });
      const watcher = new Signal.subtle.Watcher(() => undefined);

      watcher.watch(state);

      expect(() => watcher.unwatch(state)).toThrow(failure);
      expect(Signal.subtle.hasSinks(state)).toBe(false);
      expect(Signal.subtle.introspectSinks(state)).toEqual([]);
      expect(Signal.subtle.introspectSources(watcher)).toEqual([]);
      expect(() => watcher.unwatch(state)).not.toThrow();
    });

    it("runs cascading Computed and State lifecycle hooks before aggregating failures", () => {
      const computedFailure = new Error("computed watched hook failed");
      const stateFailure = new Error("state watched hook failed");
      let computedCalls = 0;
      let stateCalls = 0;
      const state = new Signal.State(1, {
        [Signal.subtle.watched]: () => {
          stateCalls += 1;
          throw stateFailure;
        },
      });
      const value = new Signal.Computed(() => state.get(), {
        [Signal.subtle.watched]: () => {
          computedCalls += 1;
          throw computedFailure;
        },
      });
      const watcher = new Signal.subtle.Watcher(() => undefined);

      expect(value.get()).toBe(1);
      const error = thrownBy(() => watcher.watch(value));

      expect(error).toBeInstanceOf(AggregateError);
      expect((error as AggregateError).errors).toEqual(
        expect.arrayContaining([computedFailure, stateFailure]),
      );
      expect(computedCalls).toBe(1);
      expect(stateCalls).toBe(1);
      expect(Signal.subtle.hasSinks(value)).toBe(true);
      expect(Signal.subtle.hasSinks(state)).toBe(true);

      expect(() => watcher.unwatch(value)).not.toThrow();
      expect(Signal.subtle.hasSinks(value)).toBe(false);
      expect(Signal.subtle.hasSinks(state)).toBe(false);
    });
  });

  describe("Watcher", () => {
    it("notifies once, exposes pending computed signals, and rearms with watch()", () => {
      const source = new Signal.State(1);
      const value = new Signal.Computed(() => source.get() * 2);
      const pending: Array<readonly unknown[]> = [];
      const receiver = { value: undefined as unknown };
      const watcher = new Signal.subtle.Watcher(function (this: unknown): void {
        receiver.value = this;
        pending.push(watcher.getPending());
      });

      expect(value.get()).toBe(2);
      watcher.watch(value);
      source.set(2);
      source.set(3);
      expect(pending).toHaveLength(1);
      expect(pending[0]).toEqual([value]);
      expect(receiver.value).toBe(watcher);
      expect(value.get()).toBe(6);

      watcher.watch();
      source.set(4);
      expect(pending).toHaveLength(2);
      expect(pending[1]).toEqual([value]);
    });

    it("can rearm with no arguments from its own notification", () => {
      const state = new Signal.State(0);
      let notifications = 0;
      const watcher = new Signal.subtle.Watcher(() => {
        notifications += 1;
        watcher.watch();
      });

      watcher.watch(state);
      state.set(1);
      state.set(2);
      expect(notifications).toBe(2);
    });

    it("rearms only retained sources after a watched hook detaches a source and throws", () => {
      const removed = new Signal.State(0);
      const other = new Signal.State(0);
      const failure = new Error("activation failed");
      let activations = 0;
      let notifications = 0;
      const watcher = new Signal.subtle.Watcher(() => {
        notifications += 1;
        watcher.watch();
      });
      const retained = new Signal.State(0, {
        [Signal.subtle.watched]: () => {
          activations += 1;
          watcher.unwatch(removed);
          watcher.watch();
          throw failure;
        },
      });

      expect(() => watcher.watch(removed, retained, other)).toThrow(failure);
      expect(Signal.subtle.introspectSources(watcher)).toStrictEqual([retained, other]);

      retained.set(1);
      removed.set(1);
      other.set(1);
      retained.set(2);
      expect(notifications).toBe(3);
      expect(activations).toBe(1);

      watcher.unwatch(retained, other);
      watcher.watch();
      retained.set(3);
      other.set(2);
      expect(notifications).toBe(3);
    });

    it("keeps a reattached source live when its original activation throws", () => {
      const failure = new Error("first activation");
      const samples: Array<readonly unknown[]> = [];
      const watcher = new Signal.subtle.Watcher(() => {
        samples.push(watcher.getPending());
        watcher.watch();
      });
      let activations = 0;
      const source = new Signal.State(1, {
        [Signal.subtle.watched](): void {
          if (++activations !== 1) return;

          watcher.unwatch(source);
          watcher.watch(source);
          watcher.watch();
          throw failure;
        },
      });
      const doubled = new Signal.Computed(() => source.get() * 2);

      expect(doubled.get()).toBe(2);
      expect(() => watcher.watch(source, doubled)).toThrow(failure);
      expect(activations).toBe(2);
      expect(Signal.subtle.introspectSources(watcher)).toStrictEqual([source, doubled]);

      source.set(2);
      source.set(3);
      expect(samples).toStrictEqual([[doubled], [doubled]]);
      expect(doubled.get()).toBe(6);
      expect(watcher.getPending()).toStrictEqual([]);

      watcher.unwatch(source, doubled);
      source.set(4);
      expect(samples).toHaveLength(2);
    });

    it("unwatches a signal and treats repeated valid unwatch calls as no-ops", () => {
      const state = new Signal.State(0);
      let notifications = 0;
      const watcher = new Signal.subtle.Watcher(() => {
        notifications += 1;
      });

      watcher.watch(state);
      watcher.unwatch(state);
      expect(() => watcher.unwatch(state)).not.toThrow();
      state.set(1);
      expect(notifications).toBe(0);
    });

    it("keeps pending order across pulls, overlapping writes and reattachment", () => {
      const a = new Signal.State(0);
      const b = new Signal.State(0);
      const first = new Signal.Computed(() => a.get());
      const second = new Signal.Computed(() => b.get());
      const watcher = new Signal.subtle.Watcher(() => undefined);
      const other = new Signal.subtle.Watcher(() => undefined);

      first.get();
      second.get();
      other.watch(second);
      watcher.watch(first, second);
      b.set(1);
      expect(watcher.getPending()[0]).toBe(second);
      second.get();
      a.set(1);
      expect(watcher.getPending()[0]).toBe(first);
      b.set(2);

      const snapshot = watcher.getPending();

      expect(snapshot[0]).toBe(second);
      expect(snapshot[1]).toBe(first);
      first.get();
      expect(watcher.getPending()).toHaveLength(1);
      expect(watcher.getPending()[0]).toBe(second);
      watcher.unwatch(second);
      expect(other.getPending()[0]).toBe(second);
      expect(watcher.getPending()).toStrictEqual([]);
      expect(snapshot).toHaveLength(2);

      second.get();
      watcher.watch(second);
      b.set(3);
      a.set(2);
      expect(watcher.getPending()[0]).toBe(first);
      expect(watcher.getPending()[1]).toBe(second);
      watcher.unwatch(first, second);
      other.unwatch(second);
    });

    it("returns independent snapshots across a sparse set of dirty computed sources", () => {
      const sources = Array.from({ length: 512 }, () => new Signal.State(0));
      const values = sources.map((source) => new Signal.Computed(() => source.get()));
      let notifications = 0;
      const watcher = new Signal.subtle.Watcher(() => {
        notifications += 1;
      });

      for (const value of values) expect(value.get()).toBe(0);
      watcher.watch(...values);
      for (const source of sources) source.set(1);
      for (const value of values) expect(value.get()).toBe(1);
      expect(notifications).toBe(1);
      expect(watcher.getPending()).toEqual([]);
      watcher.watch();
      notifications = 0;

      sources[400]!.set(2);
      const sparse = watcher.getPending();

      expect(notifications).toBe(1);
      expect(sparse).toEqual([values[400]!]);
      sources[7]!.set(2);
      sources[400]!.set(3);

      const first = watcher.getPending();
      const second = watcher.getPending();

      expect(notifications).toBe(1);
      expect(first).not.toBe(second);
      expect(first).toEqual([values[7]!, values[400]!]);
      expect(second).toEqual(first);
      first.pop();
      expect(watcher.getPending()).toEqual([values[7]!, values[400]!]);
      expect(values[400]!.get()).toBe(3);
      expect(watcher.getPending()).toEqual([values[7]!]);
      expect(second).toEqual([values[7]!, values[400]!]);
      watcher.unwatch(...values);
      expect(watcher.getPending()).toEqual([]);
    });

    it("keeps first-mark order when pulled values are marked again", () => {
      const source = new Signal.State(0);
      const first = new Signal.Computed(() => source.get());
      const second = new Signal.Computed(() => source.get() * 2);
      let notifications = 0;
      const watcher = new Signal.subtle.Watcher(() => {
        notifications += 1;
      });

      first.get();
      second.get();
      watcher.watch(first, second);
      source.set(1);
      const initial = watcher.getPending();

      expect(initial).toEqual([first, second]);
      expect(second.get()).toBe(2);
      expect(first.get()).toBe(1);
      watcher.watch();
      source.set(2);
      expect(notifications).toBe(2);
      expect(watcher.getPending()).toEqual([first, second]);
      expect(initial).toEqual([first, second]);
      watcher.unwatch(first, second);
    });

    it("revalidates a detached Computed after its source changes and rejoins", () => {
      const source = new Signal.State(1);
      const value = new Signal.Computed(() => source.get() * 2);
      let notifications = 0;
      const watcher = new Signal.subtle.Watcher(() => {
        notifications += 1;
      });

      expect(value.get()).toBe(2);
      watcher.watch(value);
      watcher.unwatch(value);
      source.set(3);
      expect(notifications).toBe(0);
      expect(value.get()).toBe(6);
      watcher.watch(value);
      source.set(4);
      expect(notifications).toBe(1);
      expect(watcher.getPending()).toEqual([value]);
      expect(value.get()).toBe(8);
      watcher.unwatch(value);
    });

    it("coalesces batched writes while allowing intermediate reads", () => {
      const source = new Signal.State(0);
      const value = new Signal.Computed(() => source.get() * 2);
      const pending: Array<readonly unknown[]> = [];
      const watcher = new Signal.subtle.Watcher(() => {
        pending.push(watcher.getPending());
      });

      expect(value.get()).toBe(0);
      watcher.watch(value);
      batch(() => {
        source.set(1);
        expect(value.get()).toBe(2);
        source.set(2);
        expect(pending).toHaveLength(0);
      });
      expect(pending).toHaveLength(1);
      expect(pending[0]).toEqual([value]);
      expect(value.get()).toBe(4);
      expect(watcher.getPending()).toEqual([]);
      watcher.unwatch(value);
    });

    it("preserves pending order when an unwatched hook reattaches and writes", () => {
      const a = new Signal.State(0);
      const b = new Signal.State(0);
      const during: Array<readonly unknown[]> = [];
      const notifications: Array<readonly unknown[]> = [];
      let reattach: () => void = () => undefined;
      const first = new Signal.Computed(() => a.get(), {
        [Signal.subtle.unwatched]: () => reattach(),
      });
      const second = new Signal.Computed(() => b.get());
      const watcher = new Signal.subtle.Watcher(() => {
        notifications.push(watcher.getPending());
      });

      reattach = () => {
        reattach = () => undefined;
        during.push(watcher.getPending());
        watcher.watch(first);
        a.set(2);
      };

      first.get();
      second.get();
      watcher.watch(first, second);
      a.set(1);
      b.set(1);
      expect(watcher.getPending()).toEqual([first, second]);
      expect(notifications).toEqual([[first]]);
      watcher.watch();
      watcher.unwatch(first);
      expect(during).toEqual([[second]]);
      expect(notifications).toEqual([[first], [second, first]]);
      expect(watcher.getPending()).toEqual([second, first]);
      expect(first.get()).toBe(2);
      expect(second.get()).toBe(1);
      expect(watcher.getPending()).toEqual([]);
      watcher.watch();
      a.set(3);
      expect(notifications).toEqual([[first], [second, first], [first]]);
      expect(watcher.getPending()).toEqual([first]);
      expect(first.get()).toBe(3);
      watcher.unwatch(first, second);
    });

    it("restores historical pending order when a terminal capture becomes stale", () => {
      const a = new Signal.State(0);
      const b = new Signal.State(0);
      const first = new Signal.Computed(() => a.get());
      const second = new Signal.Computed(() => b.get());
      const watcher = new Signal.subtle.Watcher(() => undefined);

      first.get();
      second.get();
      watcher.watch(first, second);
      a.set(1);
      expect(first.get()).toBe(1);
      b.set(1);
      expect(watcher.getPending()).toEqual([second]);
      expect(__internal.readForTerminalCapture(first, () => true)).toBe(1);
      expect(watcher.getPending()).toEqual([second]);
      expect(__internal.readForTerminalCapture(first, () => false)).toBe(1);
      expect(watcher.getPending()).toEqual([first, second]);
      watcher.unwatch(first, second);
    });

    it("marks overlapping computed sources before the first batched callback", () => {
      const a = new Signal.State(0);
      const b = new Signal.State(0);
      const first = new Signal.Computed(() => a.get() + b.get());
      const second = new Signal.Computed(() => b.get() - a.get());
      const pending: Array<readonly unknown[]> = [];
      const watcher = new Signal.subtle.Watcher(() => {
        pending.push(watcher.getPending());
      });

      first.get();
      second.get();
      watcher.watch(first, second);
      batch(() => {
        a.set(1);
        b.set(2);
        a.set(3);
        expect(pending).toHaveLength(0);
      });
      expect(pending).toHaveLength(1);
      expect(pending[0]).toEqual([first, second]);
      expect(first.get()).toBe(5);
      expect(second.get()).toBe(-1);
      expect(watcher.getPending()).toEqual([]);
      watcher.unwatch(first, second);
    });

    it("validates every watch argument before attaching any source", () => {
      const state = new Signal.State(0);
      const watcher = new Signal.subtle.Watcher(() => undefined);

      expect(() => watcher.watch(state, {} as never)).toThrow(TypeError);
      expect(Signal.subtle.introspectSources(watcher)).toEqual([]);
      expect(Signal.subtle.hasSinks(state)).toBe(false);

      watcher.watch(state);
      expect(() => watcher.unwatch(state, {} as never)).toThrow(TypeError);
      expect(Signal.subtle.introspectSources(watcher)).toEqual([state]);
      expect(Signal.subtle.hasSinks(state)).toBe(true);
    });

    it("notifies for state writes while only dirty computed sources appear as pending", () => {
      const source = new Signal.State(1);
      const direct = new Signal.State(0);
      const value = new Signal.Computed(() => source.get() * 2);
      const pending: Array<readonly unknown[]> = [];
      const watcher = new Signal.subtle.Watcher(() => {
        pending.push(watcher.getPending());
      });

      expect(value.get()).toBe(2);
      watcher.watch(source, value, direct);
      direct.set(1);
      watcher.watch(source);
      source.set(2);
      watcher.watch(direct);
      direct.set(2);
      expect(value.get()).toBe(4);
      expect(watcher.getPending()).toEqual([]);
      expect(pending).toEqual([[], [value], [value]]);
      watcher.unwatch(source, value, direct);
    });

    it("keeps notifying all watchers and aggregates notify failures", () => {
      const state = new Signal.State(0);
      const firstFailure = new Error("first notify");
      const secondFailure = new Error("second notify");
      let firstCalls = 0;
      let secondCalls = 0;
      const first = new Signal.subtle.Watcher(() => {
        firstCalls += 1;
        throw firstFailure;
      });
      const second = new Signal.subtle.Watcher(() => {
        secondCalls += 1;
        throw secondFailure;
      });

      first.watch(state);
      second.watch(state);

      const error = thrownBy(() => state.set(1));

      expect(firstCalls).toBe(1);
      expect(secondCalls).toBe(1);
      expect(error).toBeInstanceOf(AggregateError);
      expect((error as AggregateError).errors).toEqual(
        expect.arrayContaining([firstFailure, secondFailure]),
      );
      expect(state.get()).toBe(1);
    });

    it("forbids reads and writes while notify is frozen", () => {
      const state = new Signal.State(0);
      const readWatcher = new Signal.subtle.Watcher(() => {
        state.get();
      });

      readWatcher.watch(state);
      expect(() => state.set(1)).toThrow();
      readWatcher.unwatch(state);

      const writeWatcher = new Signal.subtle.Watcher(() => {
        state.set(2);
      });

      writeWatcher.watch(state);
      expect(() => state.set(3)).toThrow();
      writeWatcher.unwatch(state);
      expect(() => state.set(4)).not.toThrow();
      expect(state.get()).toBe(4);
    });

    it("does not let untrack bypass the frozen notification context", () => {
      const state = new Signal.State(0);
      const readWatcher = new Signal.subtle.Watcher(() => {
        Signal.subtle.untrack(() => state.get());
      });

      readWatcher.watch(state);
      expect(() => state.set(1)).toThrow();
      readWatcher.unwatch(state);

      const writeWatcher = new Signal.subtle.Watcher(() => {
        Signal.subtle.untrack(() => state.set(2));
      });

      writeWatcher.watch(state);
      expect(() => state.set(3)).toThrow();
      writeWatcher.unwatch(state);
    });

    it("does not allow graph mutations while notify is frozen", () => {
      const state = new Signal.State(0);
      let watchFailure: unknown;
      let unwatchFailure: unknown;
      const watcher = new Signal.subtle.Watcher(() => {
        watchFailure = thrownBy(() => watcher.watch(state));
        unwatchFailure = thrownBy(() => watcher.unwatch(state));
      });

      watcher.watch(state);
      expect(() => state.set(1)).not.toThrow();
      expect(watchFailure).toBeInstanceOf(Error);
      expect(unwatchFailure).toBeInstanceOf(Error);
      watcher.unwatch(state);
    });
  });

  describe("cycles", () => {
    it("detects a cycle without hanging and leaves the graph usable", () => {
      let self!: Signal.Computed<number>;

      self = new Signal.Computed(() => self.get());
      expect(() => self.get()).toThrow();

      let first!: Signal.Computed<number>;
      let second!: Signal.Computed<number>;

      first = new Signal.Computed(() => second.get());
      second = new Signal.Computed(() => first.get());

      expect(() => first.get()).toThrow();

      const state = new Signal.State(1);
      const recovered = new Signal.Computed(() => state.get() * 2);

      expect(recovered.get()).toBe(2);
      state.set(2);
      expect(recovered.get()).toBe(4);
    });
  });
});
