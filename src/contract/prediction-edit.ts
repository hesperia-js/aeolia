import { nodeFor } from "../reactive/engine.ts";
import { queryPredictionTarget } from "./query.ts";
import { preparePrediction, pushPrediction, removePrediction } from "./store-state.ts";
import type { Affected, MutationOptions, QueryStore } from "./types.ts";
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

/**
 * Create a single-use witness for a prediction change.
 * @returns A receipt whose installed flag records publication before observer delivery,
 * including removal. A later edit or a throwing subscriber cannot erase that outcome.
 */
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

function consumeReceipt(witness: Receipt) {
  const outcome = receipts.get(witness);

  if (!outcome) throw new TypeError("Invalid edit receipt");
  receipts.delete(witness);
  return outcome;
}

/** One reversible contribution to a Query Store's ordered prediction stack. */
export interface QueryPrediction {
  /**
   * Append this layer once, starting at revision 0n. No request is issued.
   * @param witness Fresh publication receipt from predictionEditReceipt().
   * @returns Installed on publication, refused on failed admission, or unavailable after retirement.
   */
  install(witness: Receipt): "installed" | "refused" | "unavailable";
  /**
   * Replay revised facts at the same position, advancing the revision by one on publication.
   * @param expected Current revision of this layer.
   * @param facts Replacement primitive input to the original projector.
   * @param witness Fresh publication receipt.
   * @returns Installed on publication, refused on stale revision or unsafe replay,
   * or unavailable after retirement.
   */
  replace(
    expected: bigint,
    facts: string,
    witness: Receipt,
  ): "installed" | "refused" | "unavailable";
  /**
   * Withdraw this contribution and fold surviving layers over the latest committed base.
   * @param expected Current revision of this layer.
   * @param witness Fresh publication receipt.
   * @returns Removed on publication, refused on stale revision, or unavailable once detached.
   */
  remove(expected: bigint, witness: Receipt): "removed" | "refused" | "unavailable";
}

/**
 * Prepare an independently owned prediction on a native Query without issuing a mutation.
 * Preparation does not reserve capacity. Installation counts toward the Store limit.
 * Committed reads, readiness and ordinary snapshots retain the base. An accepted
 * refresh rebases the live layer. Remove it when its owner finishes. Closing the
 * provider scope, resetting or disposing the Graph also retires it.
 *
 * Each edit consumes a fresh receipt. Synchronous delivery can throw after publication.
 * Inspect the receipt even when the call throws. An outer batch delays notifications
 * but direct reads see each accepted write.
 *
 * @param store Genuine Query acquisition to which this handle is bound.
 * @param facts Primitive input retained for replay.
 * @param project Pure deterministic projection of the preceding value and facts.
 * It must tolerate rebasing, avoid reactive reads and writes, and return the visible value.
 * @returns A single-install handle. Stale acquisitions cannot target a replacement Store.
 * @throws TypeError for invalid arguments or reused receipts. Write restrictions,
 * trial projection errors on replacement and subscriber errors propagate synchronously.
 */
export function prepareQueryPrediction<T, P = never>(
  store: QueryStore<T, P>,
  facts: string,
  project: (base: T | undefined, facts: string) => T,
): QueryPrediction {
  if (typeof facts !== "string" || typeof project !== "function")
    throw new TypeError("Invalid prediction facts or projection");

  return queryHandle(queryPredictionTarget(store), {
    producer: project as Producer,
    facts,
    revision: 0n,
  });
}

// The stack owns admitted layers. A retained handle must not keep a retired Graph alive.
function queryHandle(
  target: ReturnType<typeof queryPredictionTarget>,
  initial: Seat,
): QueryPrediction {
  let pending: Seat | undefined = initial;
  let live: WeakRef<Seat> | undefined;

  return Object.freeze<QueryPrediction>({
    install(witness: Receipt) {
      const outcome = consumeReceipt(witness);

      if (!pending) return "unavailable";
      const destination = target();

      if (!destination) return "unavailable";
      const { runtime, current, scope } = destination;
      const state = runtime.graph.__runtime;
      const seat = pending;
      const stack = runtime.predictionStack;

      if (trials.has(state)) return "refused";
      reactiveInternal.assertWritesAllowed(stack);
      const unchanged = reactiveInternal.captureStateRevisions([
        runtime.committed,
        runtime.presence,
        runtime.lifecycle,
        runtime.hasCommittedSignal,
        stack,
      ]);
      const valid = () => pending === seat && current() && unchanged();

      // Publish any reentrant provider retirement after the projection read guard unwinds.
      return reactiveInternal.batch(() => {
        trials.add(state);
        runtime.queryPredictionTrial = true;

        try {
          const layer = preparePrediction(
            runtime,
            (base) => seat.producer(base, seat.facts),
            undefined,
            current,
            scope ?? {},
            valid,
          );

          if (!layer || !valid()) return current() ? "refused" : "unavailable";

          if (!pushPrediction(runtime, layer)) return "refused";
          replay.set(layer, seat);
          seat.owner = { runtime, layer, current };
          pending = undefined;
          live = new WeakRef(seat);
          outcome.installed = true;
          return "installed";
        } finally {
          trials.delete(state);
          delete runtime.queryPredictionTrial;
        }
      });
    },
    replace(expected: bigint, facts: string, witness: Receipt) {
      const outcome = consumeReceipt(witness);
      const seat = live?.deref();

      return seat ? revise(seat, expected, facts, outcome) : "unavailable";
    },
    remove(expected: bigint, witness: Receipt) {
      const outcome = consumeReceipt(witness);
      const seat = live?.deref();
      const owner = seat?.owner;

      if (!seat || !owner || !owner.current()) return "unavailable";
      const { runtime, layer } = owner;
      const stack = runtime.predictionStack;

      if (!reactiveInternal.signalValue(stack).includes(layer)) return "unavailable";
      if (seat.revision !== expected || trials.has(runtime.graph.__runtime)) return "refused";
      reactiveInternal.assertWritesAllowed(stack);

      reactiveInternal.batch(() => {
        removePrediction(runtime, layer.id);
        seat.owner = undefined;
        live = undefined;
        outcome.installed = true;
      });
      return "removed";
    },
  });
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
      return revise(seat, expected, facts, consumeReceipt(witness));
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

  // Publish any reentrant provider retirement after the projection read guard unwinds.
  return reactiveInternal.batch(() => {
    trials.add(state);
    if (layer.queryOwner) runtime.queryPredictionTrial = true;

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
      if (!valid() || !write.current()) return "refused";
      write.publish();
      seat.facts = facts;
      seat.revision = next;
      const descendants = new Set(nodeFor(stack).dependents.keys());

      for (const node of descendants) {
        node.validatedWhileLive = false;
        for (const child of node.dependents.keys()) descendants.add(child);
      }

      outcome.installed = true;
      return "installed";
    } finally {
      trials.delete(state);
      if (layer.queryOwner) delete runtime.queryPredictionTrial;
    }
  });
}
