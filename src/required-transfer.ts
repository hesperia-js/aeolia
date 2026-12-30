import { __internal as reactive } from "./reactive.ts";
import type { Computed, Readable, WritableSignal } from "./reactive.ts";
import type { ReactiveConstruction } from "./reactive/engine.ts";
import type { Contract, Graph, Store, StoreStatus } from "./contract/types.ts";
import type { QueryCaller, StoreRuntime } from "./contract/runtime.ts";
import {
  graphRuntimeByGraph,
  nativeTransferReadables,
  scopedProjectionReadables,
} from "./contract/registry.ts";
import {
  readScopedStreamBinding,
  readScopedStreamKey,
  readScopedStreamStore,
  type ScopedStreamBinding,
} from "./contract/stream-scope.ts";
import { hasPendingStoreSpeculation } from "./contract/retirement.ts";
import { positionedCaptureRecord } from "./contract/projection.ts";
import { streamViews } from "./contract/positioned-stream.ts";
import type {
  PositionedStoreCheckpoint,
  PositionedStoreRestoreSeed,
} from "./contract/positioned-types.ts";
import {
  pendingNativeStoreClaim,
  pendingScopedStreamClaim,
  preparePassiveTransferPublication,
  preservesNativeStoreBase,
  type PassiveTransferClaim,
  type NativeTransferLanding,
} from "./contract/passive-query.ts";

export type TransferSlot = string;
export type ClosedEncodedValue =
  | null
  | undefined
  | boolean
  | number
  | string
  | readonly ClosedEncodedValue[]
  | { readonly [key: string]: ClosedEncodedValue };
export type ClosedEncodedFailure = ClosedEncodedValue;

export interface TransferSourceWitness {
  readonly slot: TransferSlot;
  readonly readable: Readable<unknown>;
  readonly store?: Store<unknown>;
  readonly physical?: TransferSlot;
}
export interface TransferTargetWitness {
  readonly slot: TransferSlot;
  readonly readable: Readable<unknown>;
  readonly store?: Store<unknown>;
}
export interface RequiredTransferCodec {
  encodeValue(value: unknown, source: TransferSourceWitness): ClosedEncodedValue;
  encodeFailure(cause: unknown, source: TransferSourceWitness): ClosedEncodedFailure;
  decodeValue(value: ClosedEncodedValue, target: TransferTargetWitness): unknown;
  decodeFailure(value: ClosedEncodedFailure, target: TransferTargetWitness): unknown;
}

export interface RequiredTransferNode {
  readonly slot: TransferSlot;
  readonly kind: "state" | "computed" | "native";
  readonly sources: readonly TransferSlot[];
  readonly hasValue: boolean;
  readonly hasError: boolean;
  readonly value?: ClosedEncodedValue;
  readonly error?: ClosedEncodedFailure;
  readonly store?: TransferSlot;
  readonly caller?: TransferSlot;
  readonly facet?: string;
  readonly positioned?: TransferSlot;
  readonly projection?: number;
}
export interface RequiredTransferStore {
  readonly slot: TransferSlot;
  readonly graph: number;
  readonly key: string;
  readonly bound: false;
  readonly kind: "query" | "store" | "stream";
  readonly hasValue: boolean;
  readonly value?: ClosedEncodedValue;
  readonly generation: number;
  readonly age?: number;
}
export type TransferCallerWindow =
  | { readonly kind: "infinite" }
  | { readonly kind: "finite"; readonly milliseconds: number };

export interface RequiredTransferCaller {
  readonly slot: TransferSlot;
  readonly store: TransferSlot;
  readonly window: TransferCallerWindow;
  readonly status: StoreStatus;
}
interface StreamBindingReference {
  /** Stable nonempty name, unique within this binding's Graph. */
  readonly reference: string;
  /** The local binding issued by createStreamScope(graph). */
  readonly binding: ScopedStreamBinding<never, unknown>;
}

interface ScopedStreamRow {
  readonly slot: TransferSlot;
  readonly graph: number;
  readonly address: {
    readonly kind: "stream-binding";
    readonly reference: string;
    readonly key: string;
  };
  readonly generation: number;
  readonly hasValue: boolean;
  readonly value?: ClosedEncodedValue;
  readonly valueRevision?: number;
  readonly age?: number;
}

export interface EncodedRequiredTransfer {
  readonly format: "aeolia-required-transfer";
  /** Version 3 carries scoped Streams. Versions 1 and 2 keep their existing shape. */
  readonly version: 1 | 2 | 3;
  /** A nonempty list for version 3 only. Each address selects a local binding and exact key. */
  readonly scopedStreams?: readonly ScopedStreamRow[];
  readonly graphs: readonly string[];
  readonly roots: readonly TransferSlot[];
  readonly nodes: readonly RequiredTransferNode[];
  readonly stores: readonly RequiredTransferStore[];
  readonly callers: readonly RequiredTransferCaller[];
  readonly positioned?: readonly RequiredTransferPositionedGroup[];
}
export interface RequiredTransferPositionedGroup {
  readonly slot: TransferSlot;
  readonly store: TransferSlot;
  readonly seed: ClosedEncodedValue;
  readonly projections: number;
}
// Transfer authenticates each Graph by identity. Its member signatures can
// differ, and the transfer never invokes an operation through this list.
type TransferGraph = Graph<Contract<Record<never, never>>>;

export interface RequiredTransferCaptureOptions {
  readonly graphs: readonly TransferGraph[];
  readonly roots: readonly {
    readonly source: Readable<unknown>;
    readonly construction: ReactiveConstruction<unknown>;
  }[];
  readonly codec: RequiredTransferCodec;
  /** Bind scoped roots and select additional keys without opening a session. */
  readonly streamBindings?: readonly (StreamBindingReference & {
    /** Original distinct logical keys to capture without preparing a session. */
    readonly keys?: readonly string[];
  })[];
  readonly positioned?: readonly PositionedStoreCheckpoint<unknown, readonly unknown[]>[];
}
export interface RequiredTransferAdoptionOptions {
  readonly graphs: readonly TransferGraph[];
  readonly sources: readonly {
    readonly slot: TransferSlot;
    readonly claim: PassiveTransferClaim<unknown, unknown, Store<unknown>>;
  }[];
  readonly reactive: readonly {
    readonly slot: TransferSlot;
    readonly target: Readable<unknown>;
    readonly construction: ReactiveConstruction<unknown>;
  }[];
  readonly codec: RequiredTransferCodec;
  /** Associate each selected scoped Stream binding with its name on this Graph. */
  readonly streamBindings?: readonly StreamBindingReference[];
  readonly mappedStateWrites: Parameters<typeof reactive.prepareReactivePublication>[0];
  readonly positioned?: readonly {
    readonly slot: TransferSlot;
    readonly claim: PassiveTransferClaim<unknown, unknown, Store<unknown>>;
    readonly seed: PositionedStoreRestoreSeed<unknown, unknown, readonly unknown[]>;
  }[];
}
export interface TransferCommit {
  publish(): void;
  readonly notifications: { deliver(): void };
}
export interface TransferPublication {
  seal(): TransferCommit | undefined;
  discard(): void;
  readonly retired: Promise<void>;
}

type NativeFacet =
  | "value"
  | "available"
  | "error"
  | "query-status"
  | "query-pending"
  | "stream-status"
  | "stream-pending";
const nativeFacets = new Set<string>([
  "value",
  "available",
  "error",
  "query-status",
  "query-pending",
  "stream-status",
  "stream-pending",
]);

function closedCopy<T>(input: T): T {
  const copied = new WeakMap<object, object>();
  const pending: { source: object; target: object }[] = [];
  const copy = (value: unknown): unknown => {
    if (
      value === null ||
      value === undefined ||
      typeof value === "string" ||
      typeof value === "boolean"
    )
      return value;

    if (typeof value === "number" && Number.isFinite(value)) return value;

    if (typeof value !== "object")
      throw new TypeError("Required transfer needs closed encoded data");

    const previous = copied.get(value);

    if (previous !== undefined) return previous;
    const array = Array.isArray(value);
    const prototype = Object.getPrototypeOf(value);

    if (!array && prototype !== Object.prototype && prototype !== null)
      throw new TypeError("Required transfer needs plain encoded records");

    const target: object = array ? [] : Object.create(null);

    copied.set(value, target);
    pending.push({ source: value, target });
    return target;
  };
  const result = copy(input);

  for (let index = 0; index < pending.length; index += 1) {
    const { source, target } = pending[index]!;
    const fields = Object.getOwnPropertyDescriptors(source);
    const array = Array.isArray(source);

    if (array && Object.keys(fields).length !== Number(fields.length?.value) + 1)
      throw new TypeError("Required transfer needs dense encoded arrays");

    for (const key of Reflect.ownKeys(fields)) {
      if (array && key === "length") continue;

      if (
        typeof key !== "string" ||
        (array && (!/^(0|[1-9][0-9]*)$/u.test(key) || Number(key) >= source.length))
      )
        throw new TypeError("Invalid encoded field in required transfer");

      const descriptor = fields[key]!;

      if (!descriptor.enumerable || !("value" in descriptor))
        throw new TypeError("Required transfer needs own data fields");

      Object.defineProperty(target, key, { enumerable: true, value: copy(descriptor.value) });
    }

    Object.freeze(target);
  }

  return result as T;
}

function graphWitnesses(graphs: readonly TransferGraph[]) {
  if (new Set(graphs).size !== graphs.length)
    throw new TypeError("Required transfer graphs must be distinct");

  return graphs.map((graph) => {
    const state = graphRuntimeByGraph.get(graph);

    if (state === undefined || state.disposed)
      throw new TypeError("Expected an open native transfer graph");

    const epoch = state.resetEpoch;

    return { state, current: () => !state.disposed && state.resetEpoch === epoch };
  });
}

function streamReferences(
  graphs: readonly TransferGraph[],
  supplied: readonly StreamBindingReference[] = [],
) {
  const names = new Map<object, string>();
  const used = new Map<Graph, Set<string>>();

  for (const { reference, binding } of supplied) {
    const owner = readScopedStreamBinding(binding);

    if (
      !owner ||
      !graphs.includes(owner.state.graph) ||
      typeof reference !== "string" ||
      !reference
    )
      throw new TypeError("Expected a named scoped Stream binding in a selected Graph");

    const graph = owner.state.graph;
    const references = used.get(graph) ?? new Set<string>();

    if (names.has(binding) || references.has(reference))
      throw new TypeError("Ambiguous scoped Stream binding or reference");

    names.set(binding, reference);
    references.add(reference);
    used.set(graph, references);
  }

  return names;
}

function storeIsCovered(runtime: StoreRuntime<unknown>): boolean {
  // Ordinary mutations resolve only through the raw Store index. A scoped
  // Stream may have the same key, but has its own physical Store.
  const layers = reactive.signalValue(runtime.predictionStack);

  if (runtime.scopedValueRevision !== undefined) return layers.length !== 0;

  if (
    runtime.queryPredictionTrial ||
    layers.some((layer) => layer.queryOwner !== undefined && !layer.dead)
  )
    return true;

  return hasPendingStoreSpeculation(runtime.graph.__runtime.retirement, runtime.key);
}

function storeWitness(runtime: StoreRuntime<unknown>, scoped?: () => boolean): () => boolean {
  const { generation, hasCommitted, snapshot, lastLandingAt, stream, streamSource } = runtime;
  const cells = reactive.captureStateRevisions([
    runtime.committed,
    runtime.presence,
    runtime.predictionStack,
    runtime.errorCell,
    runtime.lifecycle,
    runtime.streamStatusCell,
  ]);

  return () =>
    !runtime.disposed &&
    !runtime.dropped &&
    runtime.generation === generation &&
    runtime.hasCommitted === hasCommitted &&
    runtime.snapshot === snapshot &&
    runtime.lastLandingAt === lastLandingAt &&
    runtime.stream === stream &&
    runtime.streamSource === streamSource &&
    runtime.requests.size === 0 &&
    !storeIsCovered(runtime) &&
    (scoped === undefined
      ? runtime.graph.__runtime.stores.get(runtime.key) === runtime
      : scoped()) &&
    cells();
}

function releaseAddressReads(releases: (() => void)[]): void {
  for (let index = 0; index < releases.length; index++) releases[index]!();
  releases.length = 0;
}

function capturePublication(current: () => boolean, releases: (() => void)[]): TransferPublication {
  let phase: "prepared" | "sealed" | "published" | "discarded" = "prepared";
  const commit = Object.freeze({
    publish() {
      if (phase !== "sealed") throw new TypeError("The required capture is not sealed");
      phase = "published";
    },
    notifications: Object.freeze({ deliver() {} }),
  });

  return {
    seal() {
      if (phase !== "prepared" || !current()) return undefined;
      releaseAddressReads(releases);
      phase = "sealed";
      return commit;
    },
    discard() {
      if (phase !== "prepared") return;
      releaseAddressReads(releases);
      phase = "discarded";
    },
    retired: Promise.resolve(),
  };
}

/** Capture the cached dependencies of the supplied roots and scoped keys. */
export function prepareRequiredTransferCapture(
  options: RequiredTransferCaptureOptions,
): TransferPublication & {
  readonly image: EncodedRequiredTransfer;
  readonly sources: readonly TransferSourceWitness[];
} {
  const releases: (() => void)[] = [];

  try {
    return prepareCapture(options, releases);
  } catch (cause) {
    releaseAddressReads(releases);
    throw cause;
  }
}

function prepareCapture(
  options: RequiredTransferCaptureOptions,
  releases: (() => void)[],
): ReturnType<typeof prepareRequiredTransferCapture> {
  const graphs = [...options.graphs];
  const graphRecords = graphWitnesses(graphs);
  const roots = options.roots.map(({ source, construction }) => ({ source, construction }));
  const transfer = reactive.captureReactiveTransfer(roots.map(({ source }) => source));
  const table = new Map(transfer.nodes.map((node) => [node.source, node]));

  if (
    !transfer.current() ||
    roots.some(({ source, construction }) => table.get(source)?.construction !== construction)
  )
    throw new TypeError("Required capture needs the actual current native constructions");

  const codec = options.codec;
  const guards: (() => boolean)[] = [];
  const stores: RequiredTransferStore[] = [];
  const scopedStreams: ScopedStreamRow[] = [];
  const bindings = (options.streamBindings ?? []).map(({ reference, binding, keys }) => {
    if (keys !== undefined && !Array.isArray(keys))
      throw new TypeError("Scoped Stream keys must be an array");

    return { reference, binding, keys: keys === undefined ? [] : [...keys] };
  });
  const names = streamReferences(graphs, bindings);
  const callers: RequiredTransferCaller[] = [];
  const witnesses: TransferSourceWitness[] = [];
  const byRuntime = new Map<StoreRuntime<unknown>, TransferSlot>();
  const byCaller = new Map<QueryCaller<unknown>, TransferSlot>();
  const nodes: RequiredTransferNode[] = [];
  const slots = new Map<Readable<unknown>, TransferSlot>();
  const pending: Readable<unknown>[] = [];
  const positioned: RequiredTransferPositionedGroup[] = [];
  const groupByStore = new Map<StoreRuntime<unknown>, TransferSlot>();
  const foldFacets = new Map<
    Readable<unknown>,
    {
      readonly group: RequiredTransferPositionedGroup;
      readonly ordinal: number;
      readonly facet: "projection-value" | "projection-status" | "projection-error";
    }
  >();
  const now = Date.now();
  const slotFor = (source: Readable<unknown>): TransferSlot => {
    const existing = slots.get(source);

    if (existing !== undefined) return existing;
    const slot = "n" + slots.size;

    slots.set(source, slot);
    pending.push(source);
    return slot;
  };
  const imageRoots = [...new Set(roots.map(({ source }) => slotFor(source)))];

  // Check eligibility before a codec can see even a derived value of an excluded Stream.
  const selected = new Set<Readable<unknown>>(pending);
  const scopedSources = new Map<Readable<unknown>, { reference: string; current: () => boolean }>();

  for (const source of selected) {
    if (scopedProjectionReadables.has(source))
      throw new TypeError("Required capture cannot restore scoped Stream projection history");

    const native = nativeTransferReadables.get(source);

    if (!native) {
      for (const dependency of table.get(source)!.sources) selected.add(dependency);
      continue;
    }

    const { runtime, store } = native;

    if (runtime.scopedValueRevision === undefined) continue;
    const address = store === undefined ? undefined : readScopedStreamStore(store, releases);
    const reference = address === undefined ? undefined : names.get(address.binding);

    if (
      !address ||
      !reference ||
      address.runtime !== runtime ||
      !address.current() ||
      !graphs.includes(runtime.graph) ||
      (runtime.hasCommitted && (!runtime.snapshot || !Number.isFinite(runtime.lastLandingAt))) ||
      storeIsCovered(runtime) ||
      runtime.requests.size !== 0
    )
      throw new TypeError("Required capture needs a current eligible scoped Stream and binding");

    const current = storeWitness(runtime, address.current);

    guards.push(current);
    scopedSources.set(source, { reference, current });
  }

  const addresses = bindings.flatMap(({ reference, binding, keys }) => {
    if (new Set(keys).size !== keys.length)
      throw new TypeError("A scoped Stream key was selected twice");

    return keys.map((key) => {
      const address = readScopedStreamKey(binding, key, releases);
      const { runtime } = address;
      const graph = graphs.indexOf(address.graph);

      if (
        graph < 0 ||
        (runtime &&
          ((runtime.hasCommitted &&
            (!runtime.snapshot || !Number.isFinite(runtime.lastLandingAt))) ||
            storeIsCovered(runtime) ||
            runtime.requests.size !== 0))
      )
        throw new TypeError("The selected scoped Stream cannot be captured");

      const current = runtime ? storeWitness(runtime, address.current) : address.current;

      guards.push(current);

      return { graph, runtime, current, reference, key };
    });
  });

  for (const checkpoint of options.positioned ?? []) {
    const record = positionedCaptureRecord(checkpoint);
    const runtime = record === undefined ? undefined : streamViews.get(record.source);
    const graph = runtime === undefined ? -1 : graphs.indexOf(runtime.graph);

    if (
      record === undefined ||
      runtime === undefined ||
      graph < 0 ||
      !checkpoint.hasPosition ||
      checkpoint.boundary === undefined ||
      !record.current() ||
      groupByStore.has(runtime)
    )
      throw new TypeError("Required positioned capture needs a current native Store checkpoint");

    if (storeIsCovered(runtime))
      throw new TypeError("Required capture cannot transfer a Store with pending speculative work");

    const store = "s" + stores.length;
    const slot = "p" + positioned.length;
    const witness = Object.freeze({
      slot,
      readable: runtime.value,
      store: record.source,
      physical: store,
    });
    const seed = Object.freeze({
      boundary: Object.freeze({ kind: checkpoint.boundary, after: checkpoint.position }),
      base: Object.freeze(
        runtime.snapshot && checkpoint.present
          ? { present: true, value: checkpoint.latest }
          : { present: false },
      ),
      values: checkpoint.values,
    });
    const group = Object.freeze({
      slot,
      store,
      seed: closedCopy(codec.encodeValue(seed, witness)),
      projections: record.projections.length,
    });

    byRuntime.set(runtime, store);
    groupByStore.set(runtime, slot);
    guards.push(record.current, storeWitness(runtime));
    stores.push({
      slot: store,
      graph,
      key: runtime.key,
      bound: false,
      kind: "stream",
      hasValue: false,
      generation: runtime.generation,
    });
    positioned.push(group);
    witnesses.push(
      witness,
      Object.freeze({ slot: store, readable: runtime.value, store: record.source }),
    );

    for (const [ordinal, projection] of record.projections.entries()) {
      for (const [facet, readable] of [
        ["projection-value", projection.value],
        ["projection-status", projection.status],
        ["projection-error", projection.error],
      ] as const) {
        if (foldFacets.has(readable))
          throw new TypeError("A positioned fold cannot belong to two groups");

        foldFacets.set(readable, { group, ordinal, facet });
      }
    }
  }

  for (let index = 0; index < pending.length; index += 1) {
    const source = pending[index]!;
    const slot = slots.get(source)!;
    const node = table.get(source)!;
    const fold = foldFacets.get(source);

    if (fold !== undefined) {
      nodes.push({
        slot,
        kind: "native",
        sources: [],
        store: fold.group.store,
        facet: fold.facet,
        positioned: fold.group.slot,
        projection: fold.ordinal,
        hasValue: false,
        hasError: false,
      });
      continue;
    }

    const native = nativeTransferReadables.get(source);

    if (native === undefined) {
      if (!node.hasRun || (!node.hasValue && !node.hasError))
        throw new TypeError("Required capture reached an uninitialized application cache");

      const witness = Object.freeze({ slot, readable: source });

      witnesses.push(witness);
      nodes.push({
        slot,
        kind: node.kind,
        sources: node.sources.map(slotFor),
        hasValue: node.hasValue,
        hasError: node.hasError,
        ...(node.hasValue ? { value: closedCopy(codec.encodeValue(node.value, witness)) } : {}),
        ...(node.hasError ? { error: closedCopy(codec.encodeFailure(node.error, witness)) } : {}),
      });
      continue;
    }

    const { runtime, caller, facet } = native;

    if (storeIsCovered(runtime))
      throw new TypeError("Required capture cannot transfer a Store with pending speculative work");

    const graph = graphs.indexOf(runtime.graph);
    const scoped = scopedSources.get(source);

    if (scoped !== undefined) {
      if (!scoped.current() || native.store === undefined)
        throw new TypeError("Scoped Stream changed during capture");

      let slotId = byRuntime.get(runtime);

      if (slotId === undefined) {
        slotId = "s" + byRuntime.size;
        byRuntime.set(runtime, slotId);
        const witness = Object.freeze({
          slot: slotId,
          readable: runtime.value,
          store: native.store,
        });

        witnesses.push(witness);
        scopedStreams.push({
          slot: slotId,
          graph,
          address: { kind: "stream-binding", reference: scoped.reference, key: runtime.key },
          generation: runtime.generation,
          hasValue: runtime.hasCommitted,
          ...(runtime.hasCommitted
            ? {
                valueRevision: runtime.scopedValueRevision!,
                age: Math.max(0, now - runtime.lastLandingAt!),
                value: closedCopy(
                  codec.encodeValue(reactive.signalValue(runtime.committed), witness),
                ),
              }
            : {}),
        });
      }

      nodes.push({
        slot,
        kind: "native",
        sources: [],
        store: slotId,
        facet,
        hasValue: false,
        hasError: false,
      });
      continue;
    }

    const group = groupByStore.get(runtime);
    const kind =
      runtime.keyedKind === "query" && !runtime.declared
        ? "query"
        : runtime.keyedKind === undefined && runtime.declared
          ? "store"
          : group !== undefined ||
              (runtime.keyedKind === "stream" && runtime.streamSource?.stream.kind === "stream")
            ? "stream"
            : undefined;

    if (
      graph === -1 ||
      kind === undefined ||
      (kind === "store" &&
        (!graphRecords[graph]!.state.declaredStores.has(runtime.key) ||
          (facet !== "value" && facet !== "available"))) ||
      !nativeFacets.has(facet) ||
      runtime.requests.size !== 0 ||
      runtime.failing ||
      runtime.disposed ||
      runtime.dropped ||
      reactive.signalValue(runtime.predictionStack).length !== 0
    )
      throw new TypeError("Required capture needs an eligible native Store facet");

    let store = byRuntime.get(runtime);

    if (store === undefined) {
      store = "s" + byRuntime.size;
      byRuntime.set(runtime, store);
      guards.push(storeWitness(runtime));
      const witness = Object.freeze({
        slot: store,
        readable: runtime.value,
        store: native.store ?? runtime.store,
      });
      const hasValue = runtime.snapshot && runtime.hasCommitted;

      witnesses.push(witness);
      stores.push({
        slot: store,
        graph,
        key: runtime.key,
        bound: false,
        kind,
        hasValue,
        generation: runtime.generation,
        ...(runtime.lastLandingAt === undefined
          ? {}
          : { age: Math.max(0, now - runtime.lastLandingAt) }),
        ...(hasValue
          ? {
              value: closedCopy(
                codec.encodeValue(reactive.signalValue(runtime.committed), witness),
              ),
            }
          : {}),
      });
    }

    let callerSlot = caller === undefined ? undefined : byCaller.get(caller);

    if (caller !== undefined && callerSlot === undefined) {
      callerSlot = "c" + callers.length;
      byCaller.set(caller, callerSlot);
      guards.push(reactive.captureStateRevisions([caller.statusCell]));
      callers.push({
        slot: callerSlot,
        store,
        status: reactive.signalValue(caller.statusCell),
        window:
          caller.windowMs === Infinity
            ? { kind: "infinite" }
            : { kind: "finite", milliseconds: caller.windowMs },
      });
      witnesses.push(
        Object.freeze({
          slot: callerSlot,
          readable: source,
          store: native.store ?? runtime.store,
          physical: store,
        }),
      );
    }

    nodes.push({
      slot,
      kind: "native",
      sources: [],
      store,
      facet,
      ...(callerSlot === undefined ? {} : { caller: callerSlot }),
      ...(group === undefined ? {} : { positioned: group }),
      hasValue: false,
      hasError: false,
    });
  }

  // A selected address is a native value root even before the first session.
  // Reuse a Store already reached through a checked reactive dependency.
  for (const { graph, runtime, current, reference, key } of addresses) {
    if (!current()) throw new TypeError("The selected scoped Stream changed during capture");

    if (runtime && byRuntime.has(runtime)) continue;

    const store = "s" + (stores.length + scopedStreams.length);
    const slot = "n" + nodes.length;
    const witness = runtime ? Object.freeze({ slot: store, readable: runtime.value }) : undefined;

    if (witness) witnesses.push(witness);

    scopedStreams.push({
      slot: store,
      graph,
      address: { kind: "stream-binding", reference, key },
      generation: runtime?.generation ?? 0,
      hasValue: runtime?.hasCommitted ?? false,
      ...(runtime?.hasCommitted && witness
        ? {
            value: closedCopy(codec.encodeValue(reactive.signalValue(runtime.committed), witness)),
            valueRevision: runtime.scopedValueRevision!,
            age: Math.max(0, now - runtime.lastLandingAt!),
          }
        : {}),
    });
    nodes.push({
      slot,
      kind: "native",
      sources: [],
      store,
      facet: "value",
      hasValue: false,
      hasError: false,
    });
    imageRoots.push(slot);
  }

  const current = (): boolean =>
    graphRecords.every((row) => row.current()) &&
    guards.every((guard) => guard()) &&
    transfer.current();

  if (!current()) throw new TypeError("Required capture changed during codec preparation");
  const image = closedCopy<EncodedRequiredTransfer>({
    format: "aeolia-required-transfer",
    version: scopedStreams.length !== 0 ? 3 : positioned.length === 0 ? 1 : 2,
    ...(scopedStreams.length === 0 ? {} : { scopedStreams }),
    graphs: graphRecords.map(({ state }) => state.namespace),
    roots: imageRoots,
    nodes,
    stores,
    callers,
    ...(positioned.length === 0 ? {} : { positioned }),
  });

  return Object.freeze({
    ...capturePublication(current, releases),
    image,
    sources: Object.freeze(witnesses),
  });
}

function uniqueSlots<T extends { readonly slot: string }>(rows: readonly T[]): Map<string, T> {
  const indexed = new Map<string, T>();

  for (const row of rows) {
    if (
      row === null ||
      typeof row !== "object" ||
      typeof row.slot !== "string" ||
      row.slot.length === 0 ||
      indexed.has(row.slot)
    )
      throw new TypeError("Required transfer needs unique nonempty slots");

    indexed.set(row.slot, row);
  }

  return indexed;
}

function orderedNodes(
  image: EncodedRequiredTransfer,
  nodes: ReadonlyMap<string, RequiredTransferNode>,
) {
  const visiting = new Set<string>();
  const reached = new Set<string>();
  const ordered: RequiredTransferNode[] = [];

  for (const root of image.roots) {
    const pending: { slot: string; exit: boolean }[] = [{ slot: root, exit: false }];

    while (pending.length > 0) {
      const { slot, exit } = pending.pop()!;
      const row = nodes.get(slot);

      if (row === undefined) throw new TypeError("Required transfer references an unknown node");

      if (exit) {
        visiting.delete(slot);
        reached.add(slot);
        ordered.push(row);
        continue;
      }

      if (reached.has(slot)) continue;
      if (visiting.has(slot)) throw new TypeError("Required transfer has a dependency cycle");

      if (!Array.isArray(row.sources) || new Set(row.sources).size !== row.sources.length)
        throw new TypeError("Invalid required node dependencies");

      visiting.add(slot);
      pending.push({ slot, exit: true });

      for (let index = row.sources.length - 1; index >= 0; index -= 1)
        pending.push({ slot: row.sources[index]!, exit: false });
    }
  }

  if (reached.size !== nodes.size) throw new TypeError("Required transfer has unrelated nodes");
  return ordered;
}

function exactFields(row: object, fields: readonly string[]): boolean {
  return Object.keys(row).every((field) => fields.includes(field));
}

function validScopedRow(row: ScopedStreamRow): boolean {
  const address = row.address;

  return (
    exactFields(row, [
      "slot",
      "graph",
      "address",
      "generation",
      "hasValue",
      "value",
      "valueRevision",
      "age",
    ]) &&
    Number.isSafeInteger(row.graph) &&
    row.graph >= 0 &&
    Number.isSafeInteger(row.generation) &&
    row.generation >= 0 &&
    address !== null &&
    typeof address === "object" &&
    exactFields(address, ["kind", "reference", "key"]) &&
    address.kind === "stream-binding" &&
    typeof address.reference === "string" &&
    address.reference.length > 0 &&
    typeof address.key === "string" &&
    address.key.length > 0 &&
    typeof row.hasValue === "boolean" &&
    Object.hasOwn(row, "value") === row.hasValue &&
    Object.hasOwn(row, "valueRevision") === row.hasValue &&
    Object.hasOwn(row, "age") === row.hasValue &&
    (!row.hasValue ||
      (Number.isSafeInteger(row.valueRevision) &&
        row.valueRevision! >= 0 &&
        Number.isFinite(row.age) &&
        row.age! >= 0))
  );
}

type PendingStoreRecord =
  | NonNullable<ReturnType<typeof pendingNativeStoreClaim>>
  | NonNullable<ReturnType<typeof pendingScopedStreamClaim>>;
type PendingQueryRecord = Extract<PendingStoreRecord, { kind: "query" }>;
type PendingPositionedRecord = Extract<PendingStoreRecord, { kind: "positioned" }>;

function targetFacet(record: PendingStoreRecord, facet: NativeFacet): Readable<unknown> {
  if (facet === "value") return record.store.value;
  if (facet === "available") return record.store.available;

  if (record.kind === "query") {
    if (facet === "error") return record.store.error;
    if (facet === "query-status") return record.store.status;
    if (facet === "query-pending") return record.store.pending;
  }

  if (record.kind === "stream" || record.kind === "positioned" || record.kind === "scoped") {
    if (facet === "error") return record.store.error;
    if (facet === "stream-status") return record.store.status;
    if (facet === "stream-pending") return record.store.pending;
  }

  throw new TypeError("Required native Store facet has no receiver counterpart");
}

/** Match the closed image to genuine receiver resources before preparing one native cut. */
export function prepareRequiredTransferAdoption(
  input: unknown,
  options: RequiredTransferAdoptionOptions,
): TransferPublication {
  const image = closedCopy(input) as EncodedRequiredTransfer;
  const graphs = [...options.graphs];
  const graphRecords = graphWitnesses(graphs);

  if (
    image === null ||
    typeof image !== "object" ||
    image.format !== "aeolia-required-transfer" ||
    (image.version !== 1 && image.version !== 2 && image.version !== 3) ||
    (image.version === 3
      ? !exactFields(image, [
          "format",
          "version",
          "graphs",
          "roots",
          "nodes",
          "stores",
          "callers",
          "positioned",
          "scopedStreams",
        ]) ||
        !Array.isArray(image.scopedStreams) ||
        image.scopedStreams.length === 0
      : Object.hasOwn(image, "scopedStreams")) ||
    !Array.isArray(image.graphs) ||
    image.graphs.length !== graphRecords.length ||
    !graphRecords.every(({ state }, index) => state.namespace === image.graphs[index]) ||
    !Array.isArray(image.nodes) ||
    !Array.isArray(image.roots) ||
    new Set(image.roots).size !== image.roots.length ||
    !Array.isArray(image.stores) ||
    !Array.isArray(image.callers) ||
    (Object.hasOwn(image, "positioned")
      ? image.version === 1 || !Array.isArray(image.positioned) || image.positioned.length === 0
      : image.version === 2)
  )
    throw new TypeError("Invalid raw required-transfer image");

  const names = streamReferences(graphs, options.streamBindings);
  const scoped = uniqueSlots(image.scopedStreams ?? []);
  const stores = uniqueSlots(image.stores);
  const callers = uniqueSlots(image.callers);
  const positioned = uniqueSlots(image.positioned ?? []);
  const suppliedGroups = uniqueSlots(options.positioned ?? []);
  const nodes = uniqueSlots(image.nodes);

  for (const [slot, row] of scoped) {
    if (
      !validScopedRow(row) ||
      stores.has(slot) ||
      nodes.has(slot) ||
      callers.has(slot) ||
      positioned.has(slot)
    )
      throw new TypeError("Invalid scoped Stream row");
  }

  for (const row of callers.values())
    if (scoped.has(row.store)) throw new TypeError("A caller cannot target a scoped Stream");

  const ordered = orderedNodes(image, nodes);
  const supplied = uniqueSlots(options.sources.map(({ slot, claim }) => ({ slot, claim })));
  const mappings = uniqueSlots(
    options.reactive.map(({ slot, target, construction }) => ({ slot, target, construction })),
  );
  const writes = options.mappedStateWrites.map(({ target, construction, value }) => ({
    target,
    construction,
    value,
  }));
  const physical = new Map<string, { claim: object; record: PendingStoreRecord }>();
  const queryCallers = new Map<string, PendingQueryRecord>();
  const targetStores = new Set<StoreRuntime<unknown>>();
  const targetCallers = new Set<QueryCaller<unknown>>();
  const seenSources = new Set<string>();
  const claims = new Set<PassiveTransferClaim<unknown, unknown, Store<unknown>>>();

  for (const [slot, { claim }] of supplied) {
    const scopedRow = scoped.get(slot);

    if (scopedRow !== undefined) {
      const record = pendingScopedStreamClaim(claim);

      if (
        !record ||
        !record.current() ||
        record.state !== graphRecords[scopedRow.graph]?.state ||
        names.get(record.binding) !== scopedRow.address.reference ||
        record.runtime.key !== scopedRow.address.key ||
        targetStores.has(record.runtime) ||
        storeIsCovered(record.runtime) ||
        (scopedRow.hasValue && !record.runtime.snapshot)
      )
        throw new TypeError("Scoped Stream slot requires its own current binding and key");

      physical.set(slot, { claim, record });
      targetStores.add(record.runtime);
      claims.add(claim);
      continue;
    }

    const caller = callers.get(slot);
    const row = stores.get(caller?.store ?? slot);
    const record = pendingNativeStoreClaim(claim);
    const snapshotAllowed =
      record?.kind === "query"
        ? (record.options?.snapshot ??
          record.caller.query.snapshot ??
          (record.runtime.configured ? record.runtime.snapshot : true))
        : record?.kind === "stream"
          ? (record.options?.snapshot ??
            record.source.stream.snapshot ??
            (record.runtime.configured ? record.runtime.snapshot : true))
          : record?.runtime.snapshot;

    if (
      row === undefined ||
      record === undefined ||
      !record.current() ||
      row.bound !== false ||
      row.kind !== (record.kind === "positioned" ? "stream" : record.kind) ||
      !Number.isSafeInteger(row.graph) ||
      record.state !== graphRecords[row.graph]?.state ||
      row.key !== record.runtime.key ||
      typeof row.hasValue !== "boolean" ||
      (row.hasValue && snapshotAllowed !== true) ||
      row.hasValue !== Object.hasOwn(row, "value") ||
      !Number.isSafeInteger(row.generation) ||
      row.generation < 0 ||
      (row.age !== undefined && (!Number.isFinite(row.age) || row.age < 0))
    )
      throw new TypeError("Required Store slot has no genuine matching claim");

    const existing = physical.get(row.slot);

    if (
      (existing !== undefined && existing.record.runtime !== record.runtime) ||
      (existing === undefined && targetStores.has(record.runtime))
    )
      throw new TypeError("Required Store aliases cross physical owners");

    if (existing === undefined) {
      if (storeIsCovered(record.runtime))
        throw new TypeError(
          "Required adoption cannot transfer a Store with pending speculative work",
        );

      physical.set(row.slot, { claim, record });
      targetStores.add(record.runtime);
    }

    if (caller !== undefined) {
      const window =
        caller.window?.kind === "infinite"
          ? Infinity
          : caller.window?.kind === "finite" && Number.isFinite(caller.window.milliseconds)
            ? caller.window.milliseconds
            : NaN;

      if (
        record.kind !== "query" ||
        window !== record.caller.windowMs ||
        targetCallers.has(record.caller) ||
        (caller.status !== "ready" && caller.status !== "stale" && caller.status !== "empty")
      )
        throw new TypeError("Required caller does not match its native freshness or identity");

      queryCallers.set(slot, record);
      targetCallers.add(record.caller);
    }

    claims.add(claim);
  }

  if (physical.size !== stores.size + scoped.size || queryCallers.size !== callers.size)
    throw new TypeError("Required transfer has an incomplete Store mapping");

  const readerGroups = new Map<string, PendingPositionedRecord>();
  const readerStores = new Set<string>();

  if (suppliedGroups.size !== positioned.size)
    throw new TypeError("Required positioned transfer has an incomplete reader mapping");

  for (const [slot, row] of positioned) {
    const suppliedGroup = suppliedGroups.get(slot);
    const owner = physical.get(row.store);
    const record = owner?.record;

    if (
      suppliedGroup === undefined ||
      owner === undefined ||
      record?.kind !== "positioned" ||
      owner.claim !== suppliedGroup.claim ||
      stores.get(row.store)?.hasValue !== false ||
      readerStores.has(row.store) ||
      stores.has(slot) ||
      callers.has(slot) ||
      nodes.has(slot) ||
      row.projections !== record.restoration.projections.length ||
      !Object.hasOwn(row, "seed") ||
      suppliedGroup.seed !== record.seed ||
      (record.importedBase && !record.snapshotAllowed)
    )
      throw new TypeError("Required positioned group has no genuine matching reader");

    readerGroups.set(slot, record);
    readerStores.add(row.store);
    seenSources.add(row.store);
  }

  for (const [slot, { record }] of physical) {
    if (record.kind === "positioned" && !readerStores.has(slot))
      throw new TypeError("Required positioned Store is missing its reader group");
  }

  const targets = new Map<string, Readable<unknown>>();
  const invalidated = new Set<string>();
  const mapped = new Set(writes.map((row) => row.target));
  const exactTargets = new Set<Readable<unknown>>();

  for (const row of ordered) {
    if (row.kind === "native") {
      const owner = physical.get(row.store ?? "");
      const record = row.caller === undefined ? owner?.record : queryCallers.get(row.caller);
      const group = row.positioned === undefined ? undefined : readerGroups.get(row.positioned);
      const facet = row.facet;

      if (
        owner === undefined ||
        record === undefined ||
        owner.record.runtime !== record.runtime ||
        (record.kind === "scoped" &&
          (Object.hasOwn(row, "positioned") ||
            Object.hasOwn(row, "projection") ||
            Object.hasOwn(row, "caller"))) ||
        (row.positioned === undefined ? record.kind === "positioned" : group !== record) ||
        row.sources.length !== 0 ||
        row.hasValue !== false ||
        row.hasError !== false ||
        (facet === "query-status" || facet === "query-pending") !== (row.caller !== undefined) ||
        (row.caller !== undefined && callers.get(row.caller)?.store !== row.store) ||
        Object.hasOwn(row, "value") ||
        Object.hasOwn(row, "error")
      )
        throw new TypeError("Required native facet has no matching receiver");

      if (row.projection !== undefined) {
        const projection =
          Number.isSafeInteger(row.projection) && row.projection >= 0
            ? group?.restoration.projections[row.projection]
            : undefined;

        if (projection === undefined || row.caller !== undefined)
          throw new TypeError("Required positioned fold has no matching receiver");

        switch (facet) {
          case "projection-value":
            targets.set(row.slot, projection.value);
            break;
          case "projection-status":
            targets.set(row.slot, projection.status);
            break;
          case "projection-error":
            targets.set(row.slot, projection.error);
            break;
          default:
            throw new TypeError("Invalid positioned fold facet");
        }
      } else {
        if (facet === undefined || !nativeFacets.has(facet))
          throw new TypeError("Invalid required native facet");

        targets.set(row.slot, targetFacet(record, facet as NativeFacet));
      }

      seenSources.add(row.store!);
      if (row.caller !== undefined) seenSources.add(row.caller);

      if (
        (record.kind === "scoped"
          ? record.preservesLocalBase || record.preservesLocalAbsence || facet === "error"
          : preservesNativeStoreBase(record)) ||
        (record.kind === "positioned" &&
          record.localBase &&
          (facet === "value" || facet === "available")) ||
        facet === "stream-status" ||
        facet === "stream-pending"
      )
        invalidated.add(row.slot);

      continue;
    }

    const mapping = mappings.get(row.slot);

    if (
      mapping === undefined ||
      exactTargets.has(mapping.target) ||
      (row.kind !== "computed" && row.kind !== "state") ||
      typeof row.hasValue !== "boolean" ||
      typeof row.hasError !== "boolean" ||
      (!row.hasValue && !row.hasError) ||
      row.hasValue !== Object.hasOwn(row, "value") ||
      row.hasError !== Object.hasOwn(row, "error") ||
      (row.kind === "state" && (row.sources.length !== 0 || row.hasError))
    )
      throw new TypeError("Invalid required application cache mapping");

    const native = reactive.captureReactiveTransfer([mapping.target]).nodes[0]!;

    if (native.construction !== mapping.construction || native.kind !== row.kind)
      throw new TypeError("Required cache needs its actual receiver construction");

    exactTargets.add(mapping.target);
    targets.set(row.slot, mapping.target);

    if (
      row.sources.some((slot) => invalidated.has(slot)) ||
      (row.kind === "state" &&
        (mapped.has(mapping.target as WritableSignal<unknown>) ||
          reactive.stateWasWritten(mapping.target as WritableSignal<unknown>)))
    )
      invalidated.add(row.slot);
  }

  if (
    mappings.size !== exactTargets.size ||
    seenSources.size !== stores.size + scoped.size + callers.size
  )
    throw new TypeError("Required transfer has unrelated receiver mappings");

  const receiver = reactive.captureReactiveTransfer([...exactTargets, ...mapped]);

  if (!receiver.current()) throw new TypeError("Required receiver cache is not current");
  const adoptions: NonNullable<
    Parameters<typeof reactive.prepareReactivePublication>[1]
  >[number][] = [];
  const landings: NativeTransferLanding[] = [];
  const codec = options.codec;
  const now = Date.now();

  for (const [slot, row] of positioned) {
    const { store, seed } = readerGroups.get(slot)!;
    const target = Object.freeze({ slot, readable: store.value, store });

    if (codec.decodeValue(row.seed, target) !== seed)
      throw new TypeError("Required positioned reader needs the same decoded image seed");
  }

  for (const [slot, row] of scoped) {
    const { claim, record } = physical.get(slot)!;

    if (record.kind !== "scoped" || !record.current())
      throw new TypeError("Scoped Stream changed during decoding");

    if (!row.hasValue || record.preservesLocalBase || record.preservesLocalAbsence) continue;
    const target = Object.freeze({ slot, readable: record.store.value, store: record.store });

    landings.push({
      claim,
      value: codec.decodeValue(row.value, target),
      generation: row.generation,
      landingAt: now - row.age!,
    });
  }

  for (const [slot, row] of stores) {
    const { claim, record } = physical.get(slot)!;

    if (record.kind === "scoped") throw new TypeError("Unexpected scoped Stream in ordinary data");

    if (row.hasValue && !preservesNativeStoreBase(record)) {
      const target = Object.freeze({ slot, readable: record.store.value, store: record.store });

      landings.push({
        claim,
        value: codec.decodeValue(row.value, target),
        generation: row.generation,
        landingAt: row.age === undefined ? undefined : now - row.age,
      });
    }
  }

  for (const row of ordered) {
    if (row.kind === "native" || invalidated.has(row.slot)) continue;
    const { target, construction } = mappings.get(row.slot)!;
    const witness = Object.freeze({ slot: row.slot, readable: target });
    const value = row.hasValue ? codec.decodeValue(row.value, witness) : undefined;

    if (row.kind === "state")
      writes.push({ target: target as WritableSignal<unknown>, construction, value });
    else
      adoptions.push({
        target: target as Computed<unknown>,
        construction,
        sources: row.sources.map((slot) => targets.get(slot)!),
        hasValue: row.hasValue,
        hasError: row.hasError,
        value,
        error: row.hasError ? codec.decodeFailure(row.error, witness) : undefined,
      });
  }

  const current = (): boolean => {
    if (!graphRecords.every((row) => row.current()) || !receiver.current()) return false;
    for (const store of targetStores) if (storeIsCovered(store)) return false;
    for (const slot of scoped.keys()) if (!physical.get(slot)!.record.current()) return false;
    return true;
  };

  if (!current()) throw new TypeError("Required receiver changed during codec preparation");

  const plan = preparePassiveTransferPublication([...claims], writes, adoptions, [], landings);
  const retired = Promise.allSettled([...claims].map((claim) => claim.retired)).then((results) => {
    const errors = results.flatMap((result) =>
      result.status === "rejected" ? [result.reason] : [],
    );

    if (errors.length === 1) throw errors[0];

    if (errors.length > 1) throw new AggregateError(errors, "Required transfer retirement failed");
  });
  let pending = true;
  let cut: ReturnType<typeof plan.seal>;
  const commit = Object.freeze({
    publish() {
      if (cut === undefined) throw new TypeError("Expected the sealed required receiver");
      cut.publish();
    },
    notifications: Object.freeze({
      deliver() {
        if (cut === undefined) throw new TypeError("Expected the published required receiver");
        cut.notify();
      },
    }),
  });

  return Object.freeze({
    seal() {
      if (!pending || !graphRecords.every((row) => row.current())) return undefined;
      cut = plan.seal(() => pending && current());
      if (cut === undefined) return undefined;
      pending = false;
      return commit;
    },
    discard() {
      if (!pending) return;

      for (const slot of scoped.keys()) {
        const { record } = physical.get(slot)!;

        if (record.kind === "scoped") record.assertDiscardAllowed();
      }

      const errors: unknown[] = [];

      for (const claim of claims) {
        try {
          claim.discard();
        } catch (cause) {
          errors.push(cause);
        }
      }

      if (errors.length === 0) pending = false;
      if (errors.length === 1) throw errors[0];

      if (errors.length > 1)
        throw new AggregateError(errors, "Failed to release required transfer claims");
    },
    retired,
  });
}
