import { __internal as reactive } from "./reactive.ts";
import type { Computed, Readable, WritableSignal } from "./reactive.ts";
import type { ReactiveConstruction } from "./reactive/engine.ts";
import type { Graph, Store, StoreStatus } from "./contract/types.ts";
import type { QueryCaller, StoreRuntime } from "./contract/runtime.ts";
import { graphRuntimeByGraph, nativeTransferReadables } from "./contract/registry.ts";
import { hasPendingStoreSpeculation } from "./contract/retirement.ts";
import { positionedCaptureRecord } from "./contract/projection.ts";
import { streamViews } from "./contract/positioned-stream.ts";
import type {
  PositionedStoreCheckpoint,
  PositionedStoreRestoreSeed,
} from "./contract/positioned-types.ts";
import {
  pendingNativeStoreClaim,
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
export interface EncodedRequiredTransfer {
  readonly format: "aeolia-required-transfer";
  readonly version: 1 | 2;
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
export interface RequiredTransferCaptureOptions {
  readonly graphs: readonly Graph[];
  readonly roots: readonly {
    readonly source: Readable<unknown>;
    readonly construction: ReactiveConstruction<unknown>;
  }[];
  readonly codec: RequiredTransferCodec;
  readonly positioned?: readonly PositionedStoreCheckpoint<unknown, readonly unknown[]>[];
}
export interface RequiredTransferAdoptionOptions {
  readonly graphs: readonly Graph[];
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

function graphWitnesses(graphs: readonly Graph[]) {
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

function storeIsCovered(runtime: StoreRuntime<unknown>): boolean {
  return hasPendingStoreSpeculation(runtime.graph.__runtime.retirement, runtime.key);
}

function storeWitness(runtime: StoreRuntime<unknown>): () => boolean {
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
    runtime.graph.__runtime.stores.get(runtime.key) === runtime &&
    cells();
}

function capturePublication(current: () => boolean): TransferPublication {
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
      phase = "sealed";
      return commit;
    },
    discard() {
      if (phase === "prepared") phase = "discarded";
    },
    retired: Promise.resolve(),
  };
}

/** Capture the native cached closure selected by the actual response owner. */
export function prepareRequiredTransferCapture(
  options: RequiredTransferCaptureOptions,
): TransferPublication & {
  readonly image: EncodedRequiredTransfer;
  readonly sources: readonly TransferSourceWitness[];
} {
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
  const imageRoots = roots.map(({ source }) => slotFor(source));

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
      store = "s" + stores.length;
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

  const current = (): boolean =>
    graphRecords.every((row) => row.current()) &&
    guards.every((guard) => guard()) &&
    transfer.current();

  if (!current()) throw new TypeError("Required capture changed during codec preparation");
  const image = closedCopy<EncodedRequiredTransfer>({
    format: "aeolia-required-transfer",
    version: positioned.length === 0 ? 1 : 2,
    graphs: graphRecords.map(({ state }) => state.namespace),
    roots: imageRoots,
    nodes,
    stores,
    callers,
    ...(positioned.length === 0 ? {} : { positioned }),
  });

  return Object.freeze({
    ...capturePublication(current),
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

type PendingStoreRecord = NonNullable<ReturnType<typeof pendingNativeStoreClaim>>;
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

  if (record.kind === "stream" || record.kind === "positioned") {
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
    (image.version !== 1 && image.version !== 2) ||
    !Array.isArray(image.graphs) ||
    image.graphs.length !== graphRecords.length ||
    !graphRecords.every(({ state }, index) => state.namespace === image.graphs[index]) ||
    !Array.isArray(image.nodes) ||
    !Array.isArray(image.roots) ||
    new Set(image.roots).size !== image.roots.length ||
    !Array.isArray(image.stores) ||
    !Array.isArray(image.callers) ||
    (image.version === 1
      ? Object.hasOwn(image, "positioned")
      : !Array.isArray(image.positioned) || image.positioned.length === 0)
  )
    throw new TypeError("Invalid raw required-transfer image");

  const stores = uniqueSlots(image.stores);
  const callers = uniqueSlots(image.callers);
  const positioned = uniqueSlots(image.positioned ?? []);
  const suppliedGroups = uniqueSlots(options.positioned ?? []);
  const nodes = uniqueSlots(image.nodes);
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

  if (physical.size !== stores.size || queryCallers.size !== callers.size)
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
        preservesNativeStoreBase(record) ||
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

  if (mappings.size !== exactTargets.size || seenSources.size !== stores.size + callers.size)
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

  for (const [slot, row] of stores) {
    const { claim, record } = physical.get(slot)!;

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
    return true;
  };

  if (!current()) throw new TypeError("Required receiver changed during codec preparation");

  const plan = preparePassiveTransferPublication([...claims], writes, adoptions, [], landings);
  const retired = Promise.all([...claims].map((claim) => claim.retired)).then(() => undefined);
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
      pending = false;
      for (const claim of claims) claim.discard();
    },
    retired,
  });
}
