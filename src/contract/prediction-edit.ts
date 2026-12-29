import { nodeFor } from "../reactive/engine.ts";
import type { Affected, MutationOptions } from "./types.ts";
import type { Prediction, StoreRuntime } from "./runtime.ts";
import { __internal as reactiveInternal } from "../reactive.ts";

type Facts = string;
type Producer = (current: unknown, facts: Facts) => unknown;
type Layer = Prediction<unknown>;
type Physical = StoreRuntime<unknown>;
type Receipt = { readonly installed: boolean };
type Admission = { current: () => boolean; runtime: Physical; layer: Layer };
type Seat = { producer: Producer; facts: Facts; revision: bigint; owner?: Admission | undefined };
type Arm = { effect: object; seat: Seat };
const invocations = new WeakMap<object, Arm>();
const replay = new WeakMap<Layer, Seat>();
const trials = new WeakSet<object>();
const receipts = new WeakMap<object, { installed: boolean }>();

export function predictionEditReceipt(): Receipt {
  const cell = { installed: false };
  const receipt = Object.freeze({
    get installed() {
      return cell.installed;
    },
  });

  receipts.set(receipt, cell);
  return receipt;
}

// Retain only the primitive facts and fixed pure projector when replay survives settlement.
export function prepareMutationPrediction<I, T>(
  effect: Affected<I>,
  facts: Facts,
  project: (base: T | undefined, facts: Facts) => T,
) {
  if (typeof facts !== "string" || typeof project !== "function")
    throw new TypeError("Invalid prediction facts or projection");

  const seat: Seat = { producer: project as Producer, facts, revision: 0n };
  let used = false;

  return Object.freeze({
    issue<R>(
      member: (input: I, options?: MutationOptions) => Promise<R>,
      input: I,
      abortSignal?: AbortSignal,
    ): Promise<R> {
      if (used) throw new TypeError("Prediction already issued");
      used = true;
      const options: MutationOptions = Object.freeze(abortSignal ? { abortSignal } : {});

      invocations.set(options, { effect, seat });

      try {
        return member(input, options);
      } finally {
        invocations.delete(options);
      }
    },
    replace(expected: bigint, facts: Facts, witness: Receipt) {
      const outcome = receipts.get(witness);

      if (!outcome) throw new TypeError("Invalid edit receipt");
      receipts.delete(witness);
      return revise(seat, expected, facts, outcome);
    },
  });
}

// Each invocation selects exactly one declared occurrence.
export function claimContribution(
  options: MutationOptions | undefined,
  effects: readonly Affected<any>[],
) {
  if (!options) return;
  const arm = invocations.get(options);

  if (!arm) return;
  invocations.delete(options);

  if (effects.filter((effect) => effect === arm.effect).length !== 1 || options.optimistic)
    throw new TypeError("Expected one declared mutation effect");

  return arm;
}

export function prepareContribution(arm: Arm | undefined, effect: object) {
  if (arm?.effect !== effect) return;
  const seat = arm.seat;

  return (current: unknown) => seat.producer(current, seat.facts);
}

export function rememberContribution(arm: Arm | undefined, effect: object, layer: Layer) {
  if (arm?.effect === effect) replay.set(layer, arm.seat);
}

export function openContribution(
  arm: Arm | undefined,
  jobs: readonly { runtime: Physical; prediction: Layer }[],
  admitted: readonly { runtime: Physical; id: number }[],
  current: () => boolean,
) {
  if (!arm) return;
  const matched = jobs.find((job) => replay.get(job.prediction) === arm.seat);

  if (
    matched &&
    admitted.some((row) => row.runtime === matched.runtime && row.id === matched.prediction.id)
  )
    arm.seat.owner = { runtime: matched.runtime, layer: matched.prediction, current };
}

export function closeContribution(arm?: Arm) {
  if (arm) arm.seat.owner = undefined;
}

function revise(
  seat: Seat,
  expected: bigint,
  facts: string,
  outcome: { installed: boolean },
): "installed" | "refused" | "unavailable" {
  const owner = seat.owner;

  if (!owner || !owner.current()) return "unavailable";
  const { runtime, layer } = owner;
  const state = runtime.graph.__runtime;

  if (typeof facts !== "string" || seat.revision !== expected || trials.has(state))
    return "refused";

  const stack = runtime.predictionStack;

  reactiveInternal.assertWritesAllowed(stack);
  const read = reactiveInternal.signalValue;
  const entries = read(stack);
  const current = () =>
    seat.owner === owner &&
    owner.current() &&
    !runtime.disposed &&
    !runtime.dropped &&
    state.stores.get(String(runtime.key)) === runtime &&
    !layer.dead &&
    !layer.succeeded &&
    seat.revision === expected;

  if (!current() || !entries.includes(layer)) return "unavailable";
  const unchanged = reactiveInternal.captureStateRevisions([
    runtime.committed,
    runtime.presence,
    runtime.lifecycle,
    runtime.hasCommittedSignal,
    stack,
  ]);
  const write = reactiveInternal.prepareStateWrite(stack, entries.slice());
  const snapshots = entries.map((entry) => {
    const peer = replay.get(entry);

    return { entry, peer, revision: peer?.revision, dead: entry.dead, succeeded: entry.succeeded };
  });
  const valid = () =>
    current() &&
    unchanged() &&
    snapshots.every(
      (row) =>
        row.revision === row.peer?.revision &&
        row.dead === row.entry.dead &&
        row.succeeded === row.entry.succeeded,
    );
  const next = expected + 1n;

  trials.add(state);

  try {
    let value = read(runtime.committed);

    for (const { entry, peer, dead } of snapshots) {
      if (dead) continue;
      if (!peer || !valid()) return "refused";
      const input = entry === layer ? facts : peer.facts;

      value = reactiveInternal.withPredictionReadRefusal(() => peer.producer(value, input));
      if (!valid()) return "refused";
    }

    // The Store folds original objects. Keep each ID and the live failure closure.
    reactiveInternal.batch(() => {
      if (!valid() || !write.current()) return;
      write.publish();
      seat.facts = facts;
      seat.revision = next;
      const descendants = new Set(nodeFor(stack).dependents.keys());

      for (const node of descendants) {
        node.validatedWhileLive = false;
        for (const child of node.dependents.keys()) descendants.add(child);
      }

      outcome.installed = true;
      trials.delete(state);
    });
    return outcome.installed ? "installed" : "refused";
  } finally {
    trials.delete(state);
  }
}
