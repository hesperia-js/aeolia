import type {
  Contract,
  ContractApi,
  Graph,
  GraphOptions,
  MutationDefinition,
  MutationOptions,
  OperationTree,
  QueryDefinition,
  Store,
  StoreAt,
  StoreDefinition,
  ValueOptions,
} from "./types.ts";
import {
  isMutationOptions,
  isCancellationOptions,
  isStoreDefinition,
  isOperationDefinition,
} from "./types.ts";
import { validateContract } from "./validation.ts";
import { storeKey } from "./identity.ts";
import { Fault, __registerFaultChannel, __unregisterFaultChannel } from "../fault.ts";
import type { Unsubscribe } from "../fault.ts";
import { __internal as reactiveInternal, computed, signal } from "../reactive.ts";
import {
  allocateGraphId,
  graphRuntimeByGraph,
  registerProjection,
  reportGraphContinuationError,
  runtimeForStore,
} from "./registry.ts";
import type { GraphRuntime, GraphRuntimeState, RealmStoreState, StoreRuntime } from "./runtime.ts";
import { collectDeclaredStores, finiteBound, graphIdleMs } from "./runtime-validation.ts";
import { AbortError, assertGraphOpen, reportContinuationError } from "./faults.ts";
import { collectExpired, endStream, touch } from "./collection.ts";
import { getOrCreateStore, makeStore } from "./store.ts";
import { makeQueryStore, registerQueryMember } from "./query.ts";
import type { ProgressCall } from "./query.ts";
import { interruptQueryProgress, retireQueryProgress } from "./query-progress.ts";
import { runMutation } from "./mutation.ts";
import { streamMember } from "./stream.ts";
import { notePositionedCaptureChange, positionedMembers } from "./positioned-stream.ts";
import { armStoreTimer } from "./query-request.ts";
import { normalizeOperationArguments, normalizeQueryCall } from "./query-options.ts";
import {
  discardPendingStoreClaims,
  preparePassiveTransferPublication,
  registerDeclaredTransferMember,
  registerStreamTransferMember,
} from "./passive-query.ts";
import { issue, nextGeneration } from "./store-state.ts";
import { writeAllStatuses } from "./status.ts";
import { drainResetCleanups, resetGraph } from "./reset.ts";
import {
  beginPhysicalWork,
  createRetirementOwner,
  finishPhysicalWork,
  physicalCleanup,
  recordCleanupFailure,
  retireOwner,
} from "./retirement.ts";
import type { PhysicalWork } from "./retirement.ts";

/** @internal Default keyed-store retention period, in milliseconds. */
export const DEFAULT_IDLE_MS = 300_000;

/** @internal Default maximum number of simultaneous predictions on one store. */
export const DEFAULT_MAX_PREDICTIONS = 64;

function realmStores(graph: Graph): readonly RealmStoreState[] {
  const state = (graph as GraphRuntime<any>).__runtime;

  assertGraphOpen(state);
  return [...state.stores.values()].map((runtime) => ({
    key: runtime.key,
    snapshot: runtime.snapshot,
    hasCommitted: runtime.hasCommitted,
    generation: runtime.generation,
    ...(runtime.lastLandingAt === undefined ? {} : { lastLandingAt: runtime.lastLandingAt }),
    committedValue: () => reactiveInternal.signalValue(runtime.committed),
  }));
}

function realmNamespace(graph: Graph): string {
  const state = (graph as GraphRuntime<any>).__runtime;

  assertGraphOpen(state);
  return state.namespace;
}

interface RealmAdoptionEntry {
  readonly key: string;
  readonly value: unknown;
  readonly generation: number;
  readonly landingAt: number | undefined;
}

function adoptRealmEntries(graph: Graph, entries: readonly RealmAdoptionEntry[]): void {
  const state = (graph as GraphRuntime<any>).__runtime;

  assertGraphOpen(state);
  const epoch = state.resetEpoch;

  const rows = entries.map((entry) => {
    const existing = state.stores.get(entry.key);
    const generation = nextGeneration(existing?.generation ?? 0, entry.generation);
    // Declared stores are enrolled at graph creation. An absent key stays detached until commit.
    const runtime = existing ?? makeStore<unknown>(state, storeKey(entry.key));
    const previous = runtime.generation;
    const value = reactiveInternal.signalValue(runtime.committed);
    const { configured, equals, hasCommitted, lastLandingAt } = runtime;

    return {
      entry,
      existing,
      generation,
      runtime,
      current: () =>
        state.stores.get(entry.key) === existing &&
        !runtime.disposed &&
        runtime.generation === previous &&
        runtime.configured === configured &&
        runtime.equals === equals &&
        runtime.hasCommitted === hasCommitted &&
        runtime.lastLandingAt === lastLandingAt &&
        Object.is(reactiveInternal.signalValue(runtime.committed), value),
    };
  });

  reactiveInternal.batch(() => {
    const check = (): void => {
      assertGraphOpen(state);

      for (const { entry } of rows)
        nextGeneration(state.stores.get(entry.key)?.generation ?? 0, entry.generation);

      for (const row of rows)
        if (state.resetEpoch !== epoch || !row.current())
          throw new Fault("snapshot", [row.entry.key]);
    };

    for (const { runtime } of rows) reactiveInternal.assertWritesAllowed(runtime.committed);
    const allFresh = rows.every(
      ({ entry, existing }) => existing === undefined && !state.declaredStores.has(entry.key),
    );

    // Fresh stores have no authored comparator to reenter during preparation.
    if (allFresh) check();
    const prepared = rows.map((row) => {
      const write = reactiveInternal.prepareStateWrite(row.runtime.committed, row.entry.value);

      if (!allFresh) check();
      return { ...row, write };
    });

    if (allFresh) check();

    for (const { entry, write } of prepared)
      if (!write.current()) throw new Fault("snapshot", [entry.key]);

    for (const { entry, generation, runtime, write } of prepared) {
      state.stores.set(entry.key, runtime);
      runtime.generation = generation;
      notePositionedCaptureChange(runtime.stream?.positioned);
      runtime.lastLandingAt = entry.landingAt;
      runtime.failing = false;
      runtime.invalidated = false;
      runtime.hasCommitted = true;
      runtime.dropped = false;
      runtime.errorCell.set(undefined);
      write.publish();
      runtime.presence.set(true);
      runtime.hasCommittedSignal.set(true);
    }

    for (const { runtime } of rows) {
      touch(runtime);
      writeAllStatuses(runtime);
      armStoreTimer(runtime);
    }

    for (const { runtime } of rows) {
      const request = runtime.activeRequest;

      if (request !== undefined && request.generation !== runtime.generation)
        interruptQueryProgress(runtime, request, undefined, { authorityChanged: true });
    }
  });
}

function graphAcquisition<T>(state: GraphRuntimeState<any>, action: () => T): T {
  assertGraphOpen(state);
  const work = beginPhysicalWork(state.retirement, "acquisition");

  try {
    return action();
  } finally {
    finishPhysicalWork(work);
  }
}

function buildApi<C extends Contract>(state: GraphRuntimeState<C>, tree: OperationTree): unknown {
  const api: Record<string, unknown> = {};

  for (const [property, value] of Object.entries(tree)) {
    if (isStoreDefinition(value)) {
      const invoke = () => getOrCreateStore(state, storeKey(value.name), value).store;

      api[property] = invoke;
      registerDeclaredTransferMember(invoke, state, value);
    } else if (isOperationDefinition(value)) {
      if (value.kind === "query") {
        const acquire = (args: readonly unknown[], progressCall?: ProgressCall) =>
          graphAcquisition(state, () => {
            const epoch = state.resetEpoch;
            const check = (): void => {
              assertGraphOpen(state);
              if (progressCall === undefined) return;
              progressCall.assertCurrent();
              assertGraphOpen(state);

              if (state.resetEpoch !== epoch)
                throw new AbortError("Query acquisition crossed a graph reset.");
            };

            check();
            const length = args.length;

            check();

            if (
              progressCall !== undefined &&
              (!Number.isSafeInteger(length) || length < 0 || length > 2)
            )
              throw new TypeError("Expected zero, one, or two query arguments.");

            const input = length > 0 ? args[0] : undefined;

            check();
            const options = length > 1 ? args[1] : undefined;

            check();
            const call = normalizeQueryCall(input, options, check);

            return makeQueryStore(
              state,
              value as QueryDefinition<unknown, unknown, any, any>,
              call.input,
              call.options,
              progressCall,
            );
          });
        const invoke = (...args: readonly unknown[]) => acquire(args);

        api[property] = invoke;
        registerQueryMember(invoke, { state, query: value, acquire });
      } else if (value.kind === "mutation")
        api[property] = (...args: [input?: unknown, options?: MutationOptions]) =>
          graphAcquisition(state, () => {
            const [input, options] = args;
            const call = normalizeMutationCall(
              input,
              options,
              () => assertGraphOpen(state),
              (cleanup) => physicalCleanup(state.retirement, cleanup),
            );

            return runMutation(
              state,
              value as MutationDefinition<unknown, unknown>,
              call.input,
              call.options,
            );
          });
      else {
        state.hasStreamMembers = true;
        const member = (
          input: unknown,
          options?: ValueOptions<unknown>,
        ): ReturnType<typeof streamMember<unknown>> =>
          graphAcquisition(state, () => streamMember(state, value, input, options, member));

        if (value.kind === "positioned-stream")
          positionedMembers.set(member, { state, definition: value });
        else
          registerStreamTransferMember(member, state, value, (input, options, observeOpening) =>
            graphAcquisition(state, () =>
              streamMember(state, value, input, options, member, true, observeOpening),
            ),
          );

        api[property] = member;
      }
    } else if (value !== null && typeof value === "object")
      api[property] = buildApi(state, value as OperationTree);
  }

  return Object.freeze(api);
}

function normalizeMutationCall(
  input: unknown,
  options: MutationOptions | undefined,
  afterRead: () => void,
  cleanup: (action: () => void) => void,
): {
  readonly input: unknown;
  readonly options?: MutationOptions;
} {
  const { input: callInput, options: callOptions } = normalizeOperationArguments(
    "mutation",
    input,
    options,
    afterRead,
  );

  if (callOptions === undefined) return { input: callInput };

  if (!isMutationOptions(callOptions, afterRead, cleanup))
    throw new TypeError("Invalid mutation options.");

  return { input: callInput, options: callOptions };
}

function cancelPending<C extends Contract>(state: GraphRuntimeState<C>, reason?: unknown): void {
  if (state.disposed) return;
  const cancellation = reason === undefined ? new AbortError("Graph work was canceled.") : reason;
  const operation = state.resetOperation;
  const controllers = [...state.activeControllers];
  const controllerSet = new Set(controllers);
  const resetRequests =
    operation === undefined
      ? []
      : [...state.stores.values()].flatMap((runtime) =>
          [...runtime.requests].filter(
            (request) =>
              request.callerAbortSignal === operation.signal &&
              controllerSet.has(request.controller),
          ),
        );
  const streams = [
    ...(state.hasStreamMembers ? state.stores.values() : []),
    ...state.scopedStores,
  ].flatMap((runtime) => {
    const session = runtime.stream;

    if (session === undefined || session.ended) return [];

    // Admission must precede cancellation of any sibling in this batch.
    if (state.scopedStores.has(runtime))
      reactiveInternal.assertWritesAllowed(runtime.streamStatusCell);

    return [{ runtime, session }];
  });
  const projections = [...state.projections].flatMap((projection) => {
    const cancel = projection.captureCancellation();

    return cancel === undefined ? [] : [cancel];
  });
  const streamControllers = new Set(streams.map(({ session }) => session.controller));
  const failures: unknown[] = [];
  const attempt = (action: () => void): void => {
    try {
      action();
    } catch (error) {
      failures.push(error);
    }
  };

  if (operation !== undefined) {
    if (state.resetOperation === operation) state.resetOperation = undefined;
    attempt(() => operation.reject(cancellation));
    // Preserve the cancellation reason for captured queries before aborting their reset signal.
    for (const request of resetRequests) attempt(() => request.removeCallerAbort());
    attempt(() => operation.abort(cancellation));
  }

  for (const controller of controllers)
    if (!streamControllers.has(controller)) attempt(() => controller.abort(cancellation));

  for (const { runtime, session } of streams)
    attempt(() => {
      endStream(runtime, session, "closed", undefined, { abortReason: cancellation });
    });

  for (const cancel of projections) attempt(() => cancel(cancellation));

  if (failures.length > 0)
    throw new AggregateError(failures, "Several graph cancellation operations failed");
}

/** Register revocation work on the genuine Graph before it starts disposal. */
export function observeGraphDisposal(graph: Graph, onDisposal: () => void): Unsubscribe {
  const state = graphRuntimeByGraph.get(graph);

  if (state === undefined) throw new TypeError("Disposal observation requires an Aeolia Graph");
  assertGraphOpen(state);
  const observers = (state.disposalObservers ??= new Set());
  const registration = (): void => onDisposal();

  observers.add(registration);

  return () => {
    observers.delete(registration);
  };
}

function notifyGraphDisposal(state: GraphRuntimeState<any>): void {
  const observers = state.disposalObservers;

  state.disposalObservers = undefined;
  if (observers === undefined) return;

  for (const observer of observers) {
    observers.delete(observer);

    try {
      physicalCleanup(state.retirement, observer);
    } catch (cause) {
      reportContinuationError(state, cause);
    }
  }
}

function* disposalSteps<C extends Contract>(
  state: GraphRuntimeState<C>,
): Generator<() => void, void, void> {
  for (const readable of state.subscriptionScope.readables) {
    yield () => {
      try {
        physicalCleanup(state.retirement, () => reactiveInternal.retireSubscriptions(readable));
      } catch (error) {
        reportContinuationError(state, error);
      }
    };
  }

  if (state.disposalObservers !== undefined) yield () => notifyGraphDisposal(state);

  yield () => discardPendingStoreClaims(state);

  if (state.resetOperation !== undefined) {
    const operation = state.resetOperation;

    yield () => operation.reject(new Fault("disposed", []));
    yield () => operation.abort(new Fault("disposed", []));
  }

  state.resetOperation = undefined;
  if (state.stopAbort !== undefined) yield () => state.stopAbort?.();
  state.stopAbort = undefined;
  const collectionTimer = state.collectionTimer;

  if (collectionTimer != null) yield () => clearTimeout(collectionTimer);
  state.collectionTimer = undefined;
  state.collectionHeap.length = 0;

  for (const projection of Array.from(state.projections)) {
    yield () => {
      try {
        projection.dispose();
      } catch (error) {
        reportContinuationError(state, error);
      }
    };
  }

  state.projections.clear();

  for (const runtime of state.stores.values()) {
    const timer = runtime.timer;

    if (timer != null) yield () => clearTimeout(timer);
    runtime.timer = undefined;
    for (const stop of runtime.livenessStops) yield stop;
    for (const stop of runtime.readStops) yield stop;
    runtime.livenessStops.length = 0;
    runtime.readStops.length = 0;
    yield () => retireQueryProgress(runtime);
    const stream = runtime.stream;

    if (stream != null && !stream.ended) {
      yield () => {
        try {
          endStream(runtime, stream, "closed");
        } catch (error) {
          reportContinuationError(state, error);
        }
      };
    }

    yield () => runtime.presence.set(false);
    runtime.disposed = true;
    const layers = reactiveInternal.signalValue(runtime.predictionStack);

    if (layers.some((layer) => layer.queryOwner !== undefined))
      yield () =>
        runtime.predictionStack.set(layers.filter((layer) => layer.queryOwner === undefined));

    runtime.collectionIndex = -1;
    yield () => {
      try {
        physicalCleanup(state.retirement, () => runtime.lifecycle.update((value) => value + 1));
      } catch (error) {
        reportContinuationError(state, error);
      }
    };
  }

  for (const controller of Array.from(state.activeControllers)) yield () => controller.abort();
  state.activeControllers.clear();
  yield () => __unregisterFaultChannel(state.graph);
  state.faultObservers.clear();
}

function disposeGraph<C extends Contract>(
  state: GraphRuntimeState<C>,
  physical?: PhysicalWork,
): void {
  if (physical === undefined && state.disposed) return;
  let progress = state.disposal;

  if (progress?.complete) return;

  if (progress?.active) {
    if (physical !== undefined && progress.resumeWork === undefined)
      progress.resumeWork = beginPhysicalWork(state.retirement, "cleanup");

    return;
  }

  const work = physical ?? beginPhysicalWork(state.retirement, "cleanup");

  try {
    if (progress === undefined) {
      progress = { steps: disposalSteps(state), active: false, complete: false };
      state.disposal = progress;
      state.disposed = true;
      state.subscriptionScope.closed = true;
    }

    progress.active = true;
    runDisposal(state, progress, physical !== undefined);
  } catch (cause) {
    recordCleanupFailure(work, cause);
    throw cause;
  } finally {
    if (progress !== undefined) {
      progress.active = false;
      const resume = progress.resumeWork;

      if (resume !== undefined) {
        progress.resumeWork = undefined;

        if (!progress.complete) {
          progress.active = true;

          try {
            runDisposal(state, progress, true);
          } catch (cause) {
            recordCleanupFailure(resume, cause);
            reportContinuationError(state, cause);
          } finally {
            progress.active = false;
          }
        }

        finishPhysicalWork(resume);
      }
    }

    finishPhysicalWork(work);
  }
}

function runDisposal<C extends Contract>(
  state: GraphRuntimeState<C>,
  progress: NonNullable<GraphRuntimeState<C>["disposal"]>,
  retiring: boolean,
): void {
  while (!progress.complete) {
    const step = progress.steps.next();

    if (step.done) {
      progress.complete = true;
      break;
    }

    if (!retiring) {
      step.value();
      continue;
    }

    try {
      physicalCleanup(state.retirement, step.value);
    } catch (cause) {
      reportContinuationError(state, cause);
    }
  }
}

/**
 * Creates an isolated state graph for a contract.
 *
 * @param options - Contract, lifetime signal, and resource bounds for the graph.
 * @returns A graph whose typed API is derived from `options.contract`.
 * @throws A {@link Fault} If a numeric resource bound is invalid.
 * @throws TypeError if the contract, cancellation signal, or diagnostic callback is malformed.
 */
export function createGraph<C extends Contract>(options: GraphOptions<C>): Graph<C> {
  if (!isCancellationOptions(options)) throw new TypeError("Invalid graph cancellation options.");

  if (options.onUnobservedFault !== undefined && typeof options.onUnobservedFault !== "function")
    throw new TypeError("Graph onUnobservedFault must be a function.");

  validateContract(options.contract);
  const idleMs = graphIdleMs(options.idleMs === undefined ? DEFAULT_IDLE_MS : options.idleMs);
  const maxPredictions = finiteBound(
    options.maxPredictions === undefined ? DEFAULT_MAX_PREDICTIONS : options.maxPredictions,
    "maxPredictions",
  );
  const id = allocateGraphId();
  const graph = {} as GraphRuntime<C>;
  const state: GraphRuntimeState<C> = {
    graph,
    namespace: options.contract.namespace,
    idleMs,
    maxPredictions,
    ...(options.onUnobservedFault === undefined
      ? {}
      : { onUnobservedFault: options.onUnobservedFault }),
    stores: new Map(),
    hasStreamMembers: false,
    scopedStores: new Set(),
    subscriptionScope: { closed: false, readables: new Set() },
    declaredStores: new Map(),
    faultObservers: new Set(),
    activeControllers: new Set(),
    retirement: createRetirementOwner(),
    resetCleanupScopes: new Set(),
    projections: new Set(),
    collectionHeap: [],
    sweepScheduled: false,
    nextPredictionId: 0,
    resetEpoch: 0,
    resetVersion: signal(0),
    disposed: false,
  };

  collectDeclaredStores(options.contract.operations, state.declaredStores);
  const graphStore = <T, N extends string>(definition: StoreDefinition<T, N>): Store<T> =>
    getOrCreateStore(state, storeKey(definition.name), definition).store;
  const graphAt = <K extends string>(key: K): StoreAt<C, K> => {
    assertGraphOpen(state);
    const branded = storeKey(key);
    const definition = state.declaredStores.get(key) as StoreDefinition<unknown> | undefined;

    return getOrCreateStore(state, branded, definition).store as StoreAt<C, K>;
  };
  const onFault = (observer: (fault: Fault) => void): Unsubscribe => {
    assertGraphOpen(state);
    state.faultObservers.add(observer);
    let active = true;

    return () => {
      if (!active) return;
      active = false;
      state.faultObservers.delete(observer);
    };
  };

  Object.assign(graph, {
    __runtime: state,
    id,
    api: buildApi(state, options.contract.operations) as ContractApi<C>,
    resetVersion: computed(() => state.resetVersion.get(), { label: `graph:${id}:reset-version` }),
    reset: () => resetGraph(state),
    cancelPending: (reason?: unknown) => cancelPending(state, reason),
    store: graphStore,
    at: graphAt,
    dispose: () => {
      // A live scope must publish its inactive state even before its first binding.
      if (!state.disposed && state.disposalObservers?.size)
        reactiveInternal.assertWritesAllowed(state.resetVersion);

      disposeGraph(state);
    },
    retire: () => {
      if (state.retirement.promise !== undefined) return state.retirement.promise;
      if (!state.disposed) reactiveInternal.assertWritesAllowed(state.resetVersion);
      return retireOwner(state.retirement, (work) => {
        try {
          disposeGraph(state, work);
        } finally {
          if (state.disposed) drainResetCleanups(state);
        }
      });
    },
  });
  Object.defineProperty(graph, "active", {
    enumerable: true,
    configurable: false,
    get() {
      if (this !== graph) throw new TypeError("The receiver is not this Aeolia graph");
      return !state.disposed;
    },
  });
  graphRuntimeByGraph.set(graph, state);
  __registerFaultChannel(graph, onFault);
  const acquisition = beginPhysicalWork(state.retirement, "acquisition");

  try {
    const abortSignal = options.abortSignal;

    if (abortSignal != null) {
      if (abortSignal.aborted || state.disposed) disposeGraph(state);
      else {
        const abort = (): void => disposeGraph(state);
        const stop = (): void => abortSignal.removeEventListener("abort", abort);

        state.stopAbort = stop;

        try {
          abortSignal.addEventListener("abort", abort, { once: true });
        } catch (cause) {
          state.stopAbort = undefined;

          try {
            physicalCleanup(state.retirement, stop);
          } catch (cleanupCause) {
            reportContinuationError(state, cleanupCause);
          }

          throw cause;
        }

        if (state.disposed) {
          state.stopAbort = undefined;
          physicalCleanup(state.retirement, stop);
        }
      }
    }

    return graph;
  } finally {
    finishPhysicalWork(acquisition);
  }
}

/** @internal Integration surface shared by Aeolia's graph-adjacent modules. */
export const __internal = Object.freeze({
  runtimeOf(store: Store<unknown>): StoreRuntime<unknown> {
    const runtime = runtimeForStore(store);

    if (runtime !== undefined) return runtime;
    throw new TypeError("The value is not an Aeolia graph store");
  },
  issueGeneration: issue,
  collectExpired,
  touch,
  registerProjection,
  reportContinuationError: reportGraphContinuationError,
  realmStores,
  realmNamespace,
  adoptRealmEntries,
  preparePassiveTransferPublication,
});
