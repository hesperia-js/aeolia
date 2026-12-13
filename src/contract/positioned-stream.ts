import type {
  CreatePositionedStreamInput,
  PositionedStreamDefinition,
  PositionedStreamSource,
} from "./positioned-types.ts";
import type { GraphRuntimeState, StreamSession, StoreRuntime } from "./runtime.ts";
import type { RetirementOwner } from "./retirement.ts";
import type { StreamStore } from "./types.ts";
import { isObject } from "../utils.ts";

const declarations = new WeakSet<object>();

/** @internal Authenticates a declaration made by the native factory. */
export function isPositionedStreamDefinition(
  value: unknown,
): value is PositionedStreamDefinition<unknown, unknown, string, any, any> {
  return isObject(value) && declarations.has(value);
}

/**
 * Declares an ordered provider stream for an ordinary keyed graph store.
 *
 * The provider owns position ordering and reader validity. Reading the declaration
 * starts no work. The same provider opening supplies the Store and its projections.
 */
export function createPositionedStream<Input, Value, const Key extends string, Position, Reader>(
  input: CreatePositionedStreamInput<Input, Value, Key, Position, Reader>,
): PositionedStreamDefinition<Input, Value, Key, Position, Reader> {
  if (!isObject(input)) throw new TypeError("Invalid positioned stream declaration.");
  const { name, key, equals, snapshot, source } = input;

  if (
    typeof name !== "string" ||
    name.length === 0 ||
    typeof key !== "function" ||
    (equals !== undefined && typeof equals !== "function") ||
    (snapshot !== undefined && typeof snapshot !== "boolean") ||
    !isObject(source)
  )
    throw new TypeError("Invalid positioned stream declaration.");

  const {
    open,
    acquireReader,
    initialBoundary,
    readerLifetime,
    validateReader,
    isReaderCurrent,
    acknowledge,
    releaseReader,
  } = source;

  if (
    typeof open !== "function" ||
    (acquireReader !== undefined && typeof acquireReader !== "function") ||
    (initialBoundary !== undefined && typeof initialBoundary !== "function") ||
    (readerLifetime !== undefined && typeof readerLifetime !== "function") ||
    typeof validateReader !== "function" ||
    typeof isReaderCurrent !== "function" ||
    typeof acknowledge !== "function" ||
    typeof releaseReader !== "function"
  )
    throw new TypeError("Invalid positioned stream provider.");

  const captured: PositionedStreamSource<Input, Value, Position, Reader> = Object.freeze({
    open: open.bind(source),
    ...(acquireReader === undefined ? {} : { acquireReader: acquireReader.bind(source) }),
    ...(initialBoundary === undefined ? {} : { initialBoundary: initialBoundary.bind(source) }),
    ...(readerLifetime === undefined ? {} : { readerLifetime: readerLifetime.bind(source) }),
    validateReader: validateReader.bind(source),
    isReaderCurrent: isReaderCurrent.bind(source),
    acknowledge: acknowledge.bind(source),
    releaseReader: releaseReader.bind(source),
  });
  const definition = Object.freeze({
    kind: "positioned-stream" as const,
    name,
    key,
    source: captured,
    ...(equals === undefined ? {} : { equals }),
    ...(snapshot === undefined ? {} : { snapshot }),
  });

  declarations.add(definition);
  return definition;
}

/** @internal A delivery owns event bytes. A restored fold anchor owns only its position. */
export type PositionedFrame<T> = {
  readonly position: unknown;
  readonly generation: number;
} & ({ readonly value: T; readonly restoredSeed?: never } | { readonly restoredSeed: true });

/** @internal The current fold boundary is published only after synchronous delivery. */
export interface PositionedSession<T> {
  readonly reader?: PositionedReader;
  initial?: { readonly after: unknown; readonly generation: number };
  frame?: PositionedFrame<T>;
  delivering: boolean;
  gap: boolean;
  foldsCurrent?: (frame: PositionedFrame<T> | undefined) => boolean;
  captureListeners?: Set<() => void>;
  captureTerminal?: PositionedCaptureEnd;
  captureEndOrder?: number;
}

export type PositionedCaptureTerminal =
  | { readonly kind: "closed" }
  | { readonly kind: "invalidated" }
  | { readonly kind: "failed"; readonly cause: unknown };

export interface PositionedCaptureEnd {
  readonly order: number;
  readonly notice: PositionedCaptureTerminal;
}

/** Remembers terminal order across gaps with no active observers. */
export function positionedCaptureEnd<T>(
  positioned: PositionedSession<T>,
  notice: PositionedCaptureTerminal,
): PositionedCaptureEnd {
  const order = (positioned.captureEndOrder ?? 0) + 1;

  positioned.captureEndOrder = order;
  return { order, notice: Object.freeze(notice) };
}

/** Schedules capture readers without adding a source listener or retaining the Store. */
export function notePositionedCaptureChange<T>(positioned: PositionedSession<T> | undefined): void {
  if (positioned?.captureListeners === undefined) return;
  for (const schedule of positioned.captureListeners) schedule();
}

export interface PositionedReader {
  readonly reader: unknown;
  readonly after: unknown;
  readonly initial: boolean;
  readonly retirement: RetirementOwner;
  assertCurrent(): void;
  acknowledge(receipt: import("./positioned-types.ts").PositionedFoldReceipt<unknown>): void;
  release(): void;
  closeRetirement(): void;
}

/** @internal Reads the actual provider's answer without invoking accessors. */
export function unpackInitialBoundary(value: unknown): { readonly after: unknown } | undefined {
  if (!isObject(value)) throw new TypeError("Expected a positioned initial boundary.");
  const available = Object.getOwnPropertyDescriptor(value, "available");
  const after = Object.getOwnPropertyDescriptor(value, "after");

  if (available?.value === false && after === undefined) return undefined;

  if (available?.value !== true || after === undefined || !("value" in after))
    throw new TypeError("Invalid positioned initial boundary.");

  return { after: after.value };
}

export function unpackPositionedEvent<T>(event: unknown): { position: unknown; value: T } {
  if (!isObject(event)) throw new TypeError("Expected a positioned stream event.");
  const position = Object.getOwnPropertyDescriptor(event, "position");
  const value = Object.getOwnPropertyDescriptor(event, "value");

  if (
    position === undefined ||
    value === undefined ||
    !("value" in position) ||
    !("value" in value)
  )
    throw new TypeError("Positioned stream events need own data fields for position and value.");

  return { position: position.value, value: value.value as T };
}

// The graph installs these records for real members and their returned views.
export const positionedMembers = new WeakMap<
  object,
  {
    readonly state: GraphRuntimeState<any>;
    readonly definition: PositionedStreamDefinition<any, any, any, any, any>;
  }
>();
export const streamViews = new WeakMap<StreamStore<any>, StoreRuntime<unknown>>();

export function currentPositionedSession<T>(
  runtime: StoreRuntime<T>,
  session: StreamSession<T>,
): boolean {
  return (
    runtime.stream === session &&
    !session.ended &&
    !runtime.disposed &&
    !runtime.graph.__runtime.disposed &&
    runtime.graph.__runtime.resetEpoch === session.resetEpoch
  );
}
