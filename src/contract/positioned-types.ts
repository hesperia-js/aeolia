import type { OpenOptions, StreamDefinition, StreamStore, ValueOptions } from "./types.ts";
import type { AccumulatePolicy, Projection, ProjectionPolicy, ReducePolicy } from "./projection.ts";

/** One event and its position in the provider's ordering domain. */
export interface PositionedStreamEvent<Position, Value> {
  readonly position: Position;
  readonly value: Value;
}

/** Native stream options carrying the reader's exclusive replay boundary when restored. */
export interface PositionedStreamOpenOptions<Position, Reader> extends OpenOptions {
  readonly after?: Position;
  readonly reader?: Reader;
}

declare const foldReceiptBrand: unique symbol;

/** Receipt of a completed fold of one genuine provider event. */
export interface PositionedFoldReceipt<Position> {
  readonly position: Position;
  readonly [foldReceiptBrand]: true;
}

/** Borrowed source and projection values decoded for one target provider reservation. */
export interface PositionedStoreRestoreSeed<Event, Position, Values extends readonly unknown[]> {
  /** The authentic exclusive position of a completed event or initial provider opening. */
  readonly boundary: { readonly kind: "event" | "initial"; readonly after: Position };
  /** The transferable Store value. An own value of undefined is still present. */
  readonly base: { readonly present: false } | { readonly present: true; readonly value: Event };
  /** Fold values in the order of the Store's selected projections. */
  readonly values: Values;
}

/** Event seed accepted by ordinary positioned restoration. */
export interface LegacyPositionedStoreRestoreSeed<
  Event,
  Position,
  Values extends readonly unknown[],
> {
  readonly after: Position;
  readonly latest: Event;
  readonly values: Values;
}

declare const storeCheckpointBrand: unique symbol;

/** Native capture of a source Store and its completed projection values. */
export type PositionedStoreCheckpoint<Event, Values extends readonly unknown[]> = {
  readonly sourceIdentity: object;
  readonly sessionIdentity: object;
  readonly position: unknown;
  readonly hasPosition: boolean;
  /** Identifies a provider cut before the first event, or after a completed fold. */
  readonly boundary?: "initial" | "event";
  readonly values: Values;
  readonly resumable: boolean;
  readonly [storeCheckpointBrand]: true;
} & ({ readonly present: false } | { readonly present: true; readonly latest: Event });

/** @internal Tuple value relation for a native Store capture. */
export type PositionedStoreProjectionValues<Projections extends readonly Projection<any>[]> = {
  readonly [Index in keyof Projections]: Projections[Index] extends Projection<infer Value>
    ? Value
    : never;
};

/** @internal Tuple value relation for the target's ordered projection policies. */
export type PositionedStorePolicyValues<
  Event,
  Policies extends readonly ProjectionPolicy<Event, any>[],
> = {
  readonly [Index in keyof Policies]: PositionedPolicyValue<Event, Policies[Index]>;
};

type PositionedPolicyValue<Event, Policy> = Policy extends AccumulatePolicy
  ? readonly Event[]
  : Policy extends ReducePolicy<Event, infer Value>
    ? Value
    : never;

/** A dormant native Store and the independent projection states of its reader. */
export interface PositionedStoreRestoration<Event, Values extends readonly unknown[]> {
  readonly source: StreamStore<Event>;
  readonly projections: { readonly [Index in keyof Values]: Projection<Values[Index]> };
  /** Settles after the native reader, its iterator, and their original cleanup settle. */
  readonly retired: Promise<void>;
  activate(): StreamStore<Event>;
  discard(): void;
}

/** Provider source and the hooks that authenticate and release its own replay reader. */
export interface PositionedStreamSource<Input, Value, Position, Reader> {
  readonly open: (
    input: Input,
    options: PositionedStreamOpenOptions<Position, Reader>,
  ) => AsyncIterable<PositionedStreamEvent<Position, Value>>;
  /**
   * Acquires an opaque reader for the caller's exact decoded checkpoint.
   * The provider returns its original Promise. Aeolia captures the hook for the caller to use.
   */
  readonly acquireReader?: (request: {
    readonly input: Input;
    readonly checkpoint: PositionedStoreRestoreSeed<Value, Position, readonly unknown[]>;
    readonly signal: AbortSignal;
  }) => Promise<{ readonly reader: Reader }>;
  /**
   * Reports where the opened stream starts before an event has been pulled.
   * Receives the same options object as `open`. Reporting a boundary does not emit an event.
   */
  readonly initialBoundary?: (
    input: Input,
    options: PositionedStreamOpenOptions<Position, Reader>,
  ) => { readonly available: false } | { readonly available: true; readonly after: Position };
  /**
   * Provides the reservation's native invalidation signal and optional absolute epoch deadline.
   * Required transfer needs this hook. The provider signals every invalidation of the reservation.
   */
  readonly readerLifetime?: (
    input: Input,
    reader: Reader,
    after: Position,
    seed: unknown,
  ) => { readonly signal: AbortSignal; readonly expiresAt?: number };
  readonly validateReader: (
    input: Input,
    reader: Reader,
    after: Position,
    checkpoint: undefined,
    seed: unknown,
  ) => boolean;
  readonly isReaderCurrent: (
    input: Input,
    reader: Reader,
    after: Position,
    seed: unknown,
  ) => boolean;
  readonly acknowledge: (
    input: Input,
    reader: Reader,
    receipt: PositionedFoldReceipt<Position>,
  ) => void;
  readonly releaseReader: (input: Input, reader: Reader) => unknown;
}

/** Configuration for an ordinary keyed store backed by a positioned provider. */
export interface CreatePositionedStreamInput<Input, Value, Key extends string, Position, Reader> {
  readonly name: string;
  readonly key: (input: Input) => Key;
  readonly source: PositionedStreamSource<Input, Value, Position, Reader>;
  readonly snapshot?: boolean;
  readonly equals?: (a: NoInfer<Value>, b: NoInfer<Value>) => boolean;
}

/** Native declaration accepted by a graph's ordinary raw stream member. */
export interface PositionedStreamDefinition<
  Input,
  Value,
  Key extends string = string,
  Position = unknown,
  Reader = unknown,
> extends CreatePositionedStreamInput<Input, Value, Key, Position, Reader> {
  readonly kind: "positioned-stream";
}

export type NativeStreamDefinition<Input, Value, Key extends string = string> =
  | StreamDefinition<Input, Value, Key>
  | PositionedStreamDefinition<Input, Value, Key, any, any>;

declare const positionedMemberType: unique symbol;

/** The graph member retains its provider position and reader types. */
export type PositionedStreamMember<Input, Value, Position, Reader> = ((
  input: Input,
  options?: ValueOptions<Value>,
) => StreamStore<Value>) & {
  readonly [positionedMemberType]?: { readonly position: Position; readonly reader: Reader };
};
