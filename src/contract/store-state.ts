import { acceptPhysicalSuccess } from "../reactive/private-pull.ts";
import type { Generation, QueryDefinition, StoreDefinition, ValueOptions } from "./types.ts";
import type { NativeStreamDefinition } from "./positioned-types.ts";
import { Fault } from "../fault.ts";
import { __internal as reactiveInternal } from "../reactive.ts";
import type { Prediction, StoreRuntime } from "./runtime.ts";
import { scheduleSweep, touch, updateCollectionCandidate } from "./collection.ts";
import { writeAllStatuses } from "./status.ts";
import { assertStoreOpen, graphFault, reportContinuationError } from "./faults.ts";
import { notePositionedCaptureChange } from "./positioned-stream.ts";

export function nextGeneration(current: number, minimum = current): Generation {
  const base = Math.max(current, minimum);

  if (
    !Number.isSafeInteger(current) ||
    !Number.isSafeInteger(minimum) ||
    current < 0 ||
    minimum < 0 ||
    base === Number.MAX_SAFE_INTEGER
  )
    throw new RangeError("Store generation exhausted");

  return (base + 1) as Generation;
}

export function issue<T>(runtime: StoreRuntime<T>): Generation {
  const generation = nextGeneration(runtime.generation);

  runtime.generation = generation;
  notePositionedCaptureChange(runtime.stream?.positioned);
  return generation;
}

export function recordLanding<T>(
  runtime: StoreRuntime<T>,
  value: T,
  landingGeneration?: number,
  retainCommitted = false,
): void {
  assertStoreOpen(runtime);
  runtime.lastLandingAt = Date.now();
  runtime.failing = false;
  runtime.invalidated = false;
  runtime.refreshOnActivation = false;
  runtime.dropped = false;
  const errors: unknown[] = [];

  try {
    runtime.errorCell.set(undefined);
  } catch (error) {
    errors.push(error);
  }

  publishCommittedValue(runtime, value, errors, landingGeneration, retainCommitted);
}

export function publishCommittedValue<T>(
  runtime: StoreRuntime<T>,
  value: T,
  errors: unknown[] = [],
  landingGeneration?: number,
  retainCommitted = false,
): void {
  try {
    if (!retainCommitted) runtime.committed.set(value);
  } catch (error) {
    errors.push(error);
  }

  if (
    landingGeneration !== undefined &&
    runtime.generation === landingGeneration &&
    runtime.keyedKind === "query" &&
    !runtime.disposed &&
    !runtime.dropped
  )
    acceptPhysicalSuccess(runtime);

  finishCommittedPublication(runtime, errors, landingGeneration);
}

export function finishCommittedPublication<T>(
  runtime: StoreRuntime<T>,
  errors: unknown[] = [],
  landingGeneration?: number,
): void {
  runtime.hasCommitted = true;

  try {
    runtime.presence.set(true);
  } catch (error) {
    errors.push(error);
  }

  touch(runtime);

  try {
    writeAllStatuses(runtime, Date.now(), landingGeneration);
  } catch (error) {
    errors.push(error);
  }

  runtime.hasCommittedSignal.set(true);

  if (errors.length === 1) throw errors[0];
  if (errors.length > 1) throw new AggregateError(errors, "Store landing propagation failed");
}

export type KeyedDefinition<T> =
  | QueryDefinition<any, T, any, any>
  | NativeStreamDefinition<any, T, any>;

export function optionConflict(
  runtime: StoreRuntime<unknown>,
  option: "initial" | "equals" | "snapshot",
): Fault {
  return new Fault("contract", [runtime.key as string, option]);
}

export function configureDeclaredStore<T>(
  runtime: StoreRuntime<T>,
  definition: StoreDefinition<T>,
): void {
  if (runtime.configured) return;
  runtime.configured = true;
  runtime.declared = true;
  runtime.initial = definition.initial;
  runtime.initialSpecified = true;
  runtime.equals = definition.equals ?? Object.is;
  runtime.equalsSpecified = definition.equals != null;
  runtime.snapshot = definition.snapshot ?? false;
  runtime.snapshotSpecified = definition.snapshot != null;

  if (!runtime.hasCommitted) {
    runtime.hasCommitted = true;
    runtime.lastLandingAt = Date.now();
    runtime.committed.set(definition.initial);
    runtime.presence.set(true);
    runtime.hasCommittedSignal.set(true);
  }

  touch(runtime);
}

export function configureKeyedValue<T>(
  runtime: StoreRuntime<T>,
  definition: KeyedDefinition<T>,
  options: ValueOptions<T> | undefined,
  seedInitial = true,
  retain = true,
): void {
  const initialStated = options != null && Object.prototype.hasOwnProperty.call(options, "initial");
  const callerEqualsStated = options?.equals != null;
  const definitionEqualsStated = definition.equals != null;
  const callerSnapshotStated = options?.snapshot != null;
  const definitionSnapshotStated = definition.snapshot != null;
  const equalsStated = callerEqualsStated || definitionEqualsStated;
  const snapshotStated = callerSnapshotStated || definitionSnapshotStated;
  const initial = initialStated ? options?.initial : undefined;
  const equals = options?.equals ?? definition.equals;
  const snapshot = options?.snapshot ?? definition.snapshot ?? true;

  if (callerEqualsStated && definitionEqualsStated && options?.equals !== definition.equals) {
    throw optionConflict(runtime as StoreRuntime<unknown>, "equals");
  }

  if (
    callerSnapshotStated &&
    definitionSnapshotStated &&
    !Object.is(options?.snapshot, definition.snapshot)
  ) {
    throw optionConflict(runtime as StoreRuntime<unknown>, "snapshot");
  }

  if (!runtime.configured) {
    runtime.configured = true;
    runtime.declared = false;
    runtime.initial = initial;
    runtime.initialSpecified = initialStated;
    runtime.equals = equals ?? Object.is;
    runtime.equalsSpecified = equalsStated;
    runtime.snapshot = snapshot;
    runtime.snapshotSpecified = snapshotStated;

    if (seedInitial && initialStated && !runtime.hasCommitted) {
      runtime.lastLandingAt = Date.now();
      runtime.committed.set(initial);
      runtime.hasCommitted = true;
      runtime.presence.set(true);
      runtime.hasCommittedSignal.set(true);
    }

    if (retain) touch(runtime);
    return;
  }

  if (initialStated && runtime.initialSpecified && !Object.is(runtime.initial, initial))
    throw optionConflict(runtime as StoreRuntime<unknown>, "initial");

  if (initialStated && !runtime.initialSpecified) {
    const state = runtime.graph.__runtime;
    const resetRequest = runtime.activeRequest;
    const reseedAfterReset =
      state.resetEpoch > 0 &&
      (runtime.hasCommitted ||
        (resetRequest !== undefined &&
          !resetRequest.settled &&
          resetRequest.resetEpoch === state.resetEpoch));

    if (reseedAfterReset) throw optionConflict(runtime as StoreRuntime<unknown>, "initial");
    runtime.initial = initial;
    runtime.initialSpecified = true;

    if (
      seedInitial &&
      !runtime.hasCommitted &&
      (runtime.generation === 0 || state.resetEpoch > 0)
    ) {
      runtime.lastLandingAt = Date.now();
      runtime.committed.set(initial);
      runtime.hasCommitted = true;
      runtime.presence.set(true);
      runtime.hasCommittedSignal.set(true);
      runtime.refreshOnActivation = false;
    }
  }

  if (equalsStated && runtime.equalsSpecified && runtime.equals !== (equals ?? Object.is))
    throw optionConflict(runtime as StoreRuntime<unknown>, "equals");

  if (equalsStated && !runtime.equalsSpecified) {
    runtime.equals = equals ?? Object.is;
    runtime.equalsSpecified = true;
  }

  if (snapshotStated && runtime.snapshotSpecified && runtime.snapshot !== snapshot)
    throw optionConflict(runtime as StoreRuntime<unknown>, "snapshot");

  if (snapshotStated && !runtime.snapshotSpecified) {
    runtime.snapshot = snapshot;
    runtime.snapshotSpecified = true;
  }

  if (retain) touch(runtime);
}

export function predictionFault<T>(runtime: StoreRuntime<T>): Fault {
  return new Fault("prediction", [runtime.key as string]);
}

export function preparePrediction<T>(
  runtime: StoreRuntime<T>,
  predictor: (current: T | undefined, input: unknown) => T,
  input: unknown,
  isCurrent: () => boolean = () => true,
  queryOwner?: object,
  canAdmit = isCurrent,
): Prediction<T> | undefined {
  try {
    // Query-only contributions must not activate an idle provider through value.peek().
    let current = queryOwner
      ? reactiveInternal.signalValue(runtime.committed)
      : runtime.value.peek();

    if (queryOwner) {
      for (const layer of reactiveInternal.signalValue(runtime.predictionStack)) {
        if (!canAdmit()) return undefined;
        current = layer.apply(current);
      }
    }

    if (!canAdmit()) return undefined;
    reactiveInternal.withPredictionReadRefusal(() => predictor(current, input));
  } catch (error) {
    if (!canAdmit()) return undefined;
    graphFault(
      runtime.graph.__runtime,
      error instanceof Fault && error.kind === "prediction" ? error : predictionFault(runtime),
    );
    return undefined;
  }

  if (!canAdmit()) return undefined;
  const prediction: Prediction<T> = {
    id: runtime.graph.__runtime.nextPredictionId++,
    ...(queryOwner && { queryOwner }),
    succeeded: false,
    dead: false,
    reported: false,
    apply(value: T | undefined): T | undefined {
      if (prediction.dead || !isCurrent()) return value;
      let next: T;

      try {
        next = reactiveInternal.withPredictionReadRefusal(() => predictor(value, input));
      } catch (error) {
        if (!isCurrent() || prediction.dead) return value;
        prediction.dead = true;

        // A failed Query layer has no later mutation settlement to unlink it.
        if (queryOwner)
          queueMicrotask(() => {
            if (
              runtime.disposed ||
              runtime.graph.__runtime.disposed ||
              !reactiveInternal.signalValue(runtime.predictionStack).includes(prediction)
            )
              return;

            try {
              reactiveInternal.batch(() => removePrediction(runtime, prediction.id));
            } catch (cause) {
              reportContinuationError(runtime.graph.__runtime, cause);
            }
          });

        if (!prediction.reported) {
          prediction.reported = true;
          graphFault(
            runtime.graph.__runtime,
            error instanceof Fault && error.kind === "prediction"
              ? error
              : predictionFault(runtime),
          );
        }

        return value;
      }

      return isCurrent() && !prediction.dead ? next : value;
    },
  };

  return prediction;
}

export function markPredictionSucceeded<T>(runtime: StoreRuntime<T>, id: number): void {
  const prediction = runtime.predictionStack.peek().find((entry) => entry.id === id);

  if (prediction !== undefined && !prediction.dead) prediction.succeeded = true;
}

export function retirePredictions<T>(runtime: StoreRuntime<T>, ids: readonly number[]): void {
  if (ids.length === 0) return;
  const covered = new Set(ids);
  const current = runtime.predictionStack.peek();
  const next = current.filter(
    (prediction) => !(prediction.succeeded && covered.has(prediction.id)),
  );

  if (next.length === current.length) return;
  runtime.predictionStack.set(next);
  updateCollectionCandidate(runtime);
  scheduleSweep(runtime.graph.__runtime);
}

export function pushPrediction<T>(runtime: StoreRuntime<T>, prediction: Prediction<T>): boolean {
  const live = runtime.predictionStack.peek().filter((entry) => !entry.dead);

  if (live.length >= runtime.graph.__runtime.maxPredictions) {
    graphFault(runtime.graph.__runtime, predictionFault(runtime));
    return false;
  }

  runtime.predictionStack.set([...live, prediction]);
  if (!runtime.hasCommitted) runtime.presence.set(true);
  touch(runtime);
  return true;
}

export function removePrediction<T>(runtime: StoreRuntime<T>, id: number): void {
  // A provider can retire inside another projection, where tracked reads and peek are refused.
  const current = reactiveInternal.signalValue(runtime.predictionStack);
  const next = current.filter((entry) => entry.id !== id && !entry.dead);

  if (next.length !== current.length) {
    if (!runtime.hasCommitted && next.length === 0) runtime.presence.set(false);
    runtime.predictionStack.set(next);
    updateCollectionCandidate(runtime);
    scheduleSweep(runtime.graph.__runtime);
  }
}
