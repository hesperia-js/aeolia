import type { GraphId } from "./identity.ts";
import type { Graph, Store } from "./types.ts";
import type { Unsubscribe } from "../fault.ts";
import { assertGraphOpen, reportContinuationError } from "./faults.ts";
import type { GraphProjection, GraphRuntimeState, QueryCaller, StoreRuntime } from "./runtime.ts";

let nextGraphId = 0;

export function allocateGraphId(): GraphId {
  return `graph-${nextGraphId++}` as GraphId;
}

/** Runtime lookup for public store shells and their prototype chain. */
export const runtimeByStore = new WeakMap<object, StoreRuntime<unknown>>();

/** Runtime lookup for graph objects used by internal adapters. */
export const graphRuntimeByGraph = new WeakMap<object, GraphRuntimeState<any>>();

export interface NativeTransferReadable {
  readonly runtime: StoreRuntime<unknown>;
  readonly facet: string;
  readonly caller?: QueryCaller<unknown>;
  readonly store?: Store<unknown>;
}

/** Native facets are discovered by their actual readable identity. */
export const nativeTransferReadables = new WeakMap<object, NativeTransferReadable>();

/** Scoped projections depend on local message history that a committed value cannot restore. */
export const scopedProjectionReadables = new WeakSet<object>();

export function registerProjection(graph: Graph, projection: GraphProjection): Unsubscribe {
  const state = graphRuntimeByGraph.get(graph as object);

  if (state === undefined) throw new TypeError("The value is not an Aeolia graph");
  assertGraphOpen(state);
  state.projections.add(projection);
  let active = true;

  return () => {
    if (!active) return;
    active = false;
    state.projections.delete(projection);
  };
}

export function reportGraphContinuationError(graph: Graph, error: unknown): void {
  const state = graphRuntimeByGraph.get(graph as object);

  if (state === undefined || state.disposed) return;
  reportContinuationError(state, error);
}

export function runtimeForStore(value: unknown): StoreRuntime<unknown> | undefined {
  if (value === null || (typeof value !== "object" && typeof value !== "function"))
    return undefined;

  let current: object | null = value;

  while (current !== null) {
    const runtime = runtimeByStore.get(current);

    if (runtime !== undefined) return runtime;
    current = Object.getPrototypeOf(current) as object | null;
  }

  return undefined;
}
