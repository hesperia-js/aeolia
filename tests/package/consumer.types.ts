/* Typecheck-only fixture. The function is never called, so importing this file
 * does not open a stream or make a request. */
import {
  Signal,
  afterPropagation,
  affects,
  createGraph,
  defineContract,
  createMutation,
  createObserver,
  createQuery,
  createStore,
  createStream,
  observeQueryCommits,
  queryOptions,
  subscribe,
  type AffectSpec,
  type CreateMutationInput,
  type CreateQueryInput,
  type CreateStoreInput,
  type CreateStreamInput,
  type DefineContractInput,
  type Graph,
  type FetchOptions,
  type Observer,
  type QueryCommitSnapshot,
  type RequiredTransferCaptureOptions,
  type RequiredTransferAdoptionOptions,
  withoutWrites,
} from "aeolia";
import { testBackend } from "aeolia/testing";
import {
  observeQueryCommits as observeContractQueryCommits,
  type QueryCommitSnapshot as ContractQueryCommitSnapshot,
} from "aeolia/contract";

const backend = testBackend();
const store = createStore({ name: "draft", initial: 0 });
const query = createQuery({
  name: "items.get",
  key: (input: { readonly id: string }) => `items/${input.id}`,
  fetch: backend.respond<{ readonly id: string }, { readonly id: string }>("items.get"),
});
const mutation = createMutation({
  name: "items.save",
  affects: [
    affects(query, {
      select: (input: { readonly id: string }) => input,
      on: "revalidate",
    }),
  ],
  run: backend.perform<{ readonly id: string }, string>("items.save"),
});
const stream = createStream({
  name: "items.events",
  key: (input: { readonly id: string }) => `events/${input.id}`,
  open: backend.stream<{ readonly id: string }, { readonly id: string }>("items.events"),
});
const widenedQuery = createQuery({
  name: "wide.get",
  key: (input: string): string => input,
  fetch: backend.respond<string, number>("wide.get"),
});
// @ts-expect-error A required input still needs an explicit selector.
const requiredInputEffect = affects(widenedQuery, {});
const optionalInputQuery = createQuery({
  name: "optional.get",
  key: (input: string | undefined): string => input ?? "none",
  fetch: backend.respond<string | undefined, number>("optional.get"),
});
// @ts-expect-error An optional input still needs a selector; only a void query may omit it.
const optionalInputEffect = affects(optionalInputQuery, {});
const unknownInputQuery = createQuery({
  name: "unknown.get",
  key: (input: unknown): string => String(input),
  fetch: backend.respond<unknown, number>("unknown.get"),
});
// @ts-expect-error An unknown input still needs an explicit selector.
const unknownInputEffect = affects(unknownInputQuery, {});
const inputlessQuery = createQuery<void, number, string>({
  name: "inputless.get",
  key: () => "inputless",
  fetch: async () => 1,
});
const inferredInputlessQuery = createQuery({
  name: "inferred-inputless.get",
  key: () => "inferred-inputless",
  fetch: async () => 2,
});
const optionalObjectQuery = createQuery({
  name: "optional-object.get",
  key: (input?: { readonly id: string }) => `optional-object/${input?.id ?? "none"}`,
  fetch: async (input?: { readonly id: string }) => input?.id.length ?? 0,
});
const inferredInputlessMutation = createMutation({
  name: "inferred-inputless.save",
  affects: [],
  run: async () => "saved",
});
const inputlessEffect = affects(inputlessQuery, {});
const contract = defineContract({
  namespace: "types",
  operations: {
    store,
    query,
    mutation,
    stream,
    inferredInputlessQuery,
    optionalObjectQuery,
    inferredInputlessMutation,
  },
});
const widenedContract = defineContract({
  namespace: "types-wide",
  operations: { widenedQuery },
});

const collidingStore = createStore({ name: "users/1", initial: 0 });
const collidingQuery = createQuery({
  name: "users.get",
  key: (input: { readonly id: string }) => `users/${input.id}`,
  fetch: backend.respond<{ readonly id: string }, number>("users.get"),
});
// @ts-expect-error A declared store name cannot collide with a query key pattern.
const collidingContract = defineContract({
  namespace: "negative",
  operations: { collidingStore, collidingQuery },
});

interface AdapterGraph extends Graph<typeof contract> {
  readonly provider: object;
}

declare const adapterGraph: AdapterGraph;

function typecheckOnly(): void {
  const signalOptions: Signal.SignalOptions<number> = {
    [Signal.subtle.watched]() {
      void (this satisfies Signal<number>);
    },
  };
  const state: Signal.State<number> = new Signal.State(1, signalOptions);
  const derived: Signal.Computed<number> = new Signal.Computed(() => state.get());
  const readable: Signal<number> = derived;
  const watcher: Signal.subtle.Watcher = new Signal.subtle.Watcher(() => {});

  watcher.watch(readable);
  watcher.unwatch(readable);
  let controlled!: Observer;

  controlled = createObserver({
    notify() {
      afterPropagation(() => {
        if (controlled.check()) controlled.track(() => readable.get());
      });
    },
  });
  controlled.track(() => readable.get());
  controlled.dispose();
  withoutWrites(() => {
    void readable.get();
  });
  const storeInput: CreateStoreInput<number, "draft"> = store;
  const queryInput: CreateQueryInput<{ readonly id: string }, { readonly id: string }, string> =
    query;
  const mutationInput: CreateMutationInput<{ readonly id: string }, string> = mutation;
  const streamInput: CreateStreamInput<{ readonly id: string }, { readonly id: string }, string> =
    stream;
  const contractInput: DefineContractInput<typeof contract.operations> = contract;
  const erasedAffectSpec: AffectSpec<{ readonly id: string }, unknown, unknown> =
    mutation.affects[0]!;
  const graph = createGraph({ contract });
  const inputs = [adapterGraph, createGraph({ contract: widenedContract })] as const;

  inputs satisfies RequiredTransferCaptureOptions["graphs"];
  inputs satisfies RequiredTransferAdoptionOptions["graphs"];
  // @ts-expect-error A Graph's API alone is not a transfer participant.
  [graph.api] satisfies RequiredTransferCaptureOptions["graphs"];
  // @ts-expect-error Transfer does not make the query input optional.
  adapterGraph.api.query();
  const retirement: Promise<void> = graph.retire();

  void retirement;
  const declared = graph.api.store();
  const queried = graph.api.query({ id: "1" });

  const absentQueryCommit: QueryCommitSnapshot<{ readonly id: string }> = { hasValue: false };
  const undefinedQueryCommit: QueryCommitSnapshot<number | undefined> = {
    hasValue: true,
    value: undefined,
  };
  const stopQueryCommits = observeQueryCommits(queried, (commit) => {
    if (commit.hasValue) {
      const committed: { readonly id: string } = commit.value;

      void committed;
    }
  });
  const contractQueryCommit: ContractQueryCommitSnapshot<{ readonly id: string }> = {
    hasValue: false,
  };
  const stopContractQueryCommits = observeContractQueryCommits(queried, (commit) => {
    if (commit.hasValue) {
      const committed: { readonly id: string } = commit.value;

      void committed;
    }
  });

  stopQueryCommits();
  stopContractQueryCommits();
  void absentQueryCommit;
  void contractQueryCommit;
  void undefinedQueryCommit;

  graph.api.query({ id: "2" }, undefined);
  const changed = graph.api.mutation({ id: "1" });
  const streamed = graph.api.stream({ id: "1" });
  const inferredQuery = graph.api.inferredInputlessQuery();

  // @ts-expect-error A sole unbranded object is input, so an inputless query rejects it.
  graph.api.inferredInputlessQuery({ initial: 2 });
  graph.api.inferredInputlessQuery(undefined, { initial: 2 });
  graph.api.inferredInputlessQuery(queryOptions({}));
  graph.api.inferredInputlessQuery(queryOptions({ initial: 2 }));
  graph.api.inferredInputlessQuery(queryOptions({ initial: 2 }), { revalidateAfterMs: 20 });
  const readonlyQueryOptions = queryOptions({ initial: 2 });

  // @ts-expect-error Branded options are a readonly shallow copy.
  readonlyQueryOptions.initial = 3;
  // @ts-expect-error The branded option retains the query's number value type.
  graph.api.inferredInputlessQuery(queryOptions({ initial: "wrong" }));
  const inferredMutation = graph.api.inferredInputlessMutation();

  // @ts-expect-error A sole unbranded object is input, so an inputless mutation rejects it.
  graph.api.inferredInputlessMutation({ abortSignal: new AbortController().signal });
  graph.api.inferredInputlessMutation(undefined, { abortSignal: new AbortController().signal });
  graph.api.inferredInputlessMutation(queryOptions({}));
  graph.api.inferredInputlessMutation(queryOptions({}), {
    abortSignal: new AbortController().signal,
  });
  graph.api.optionalObjectQuery(undefined);
  graph.api.optionalObjectQuery({ id: "1" });
  // @ts-expect-error An optional object callback remains an input-bearing query.
  graph.api.optionalObjectQuery();
  // @ts-expect-error A branded options object is not an optional object input.
  graph.api.optionalObjectQuery(queryOptions({}));
  const addressed = graph.at("items/1");
  const unknown = graph.at("not-declared");

  void storeInput;
  void queryInput;
  void mutationInput;
  void streamInput;
  void contractInput;
  void erasedAffectSpec;
  const widenedGraph = createGraph({ contract: widenedContract });
  const widened = widenedGraph.at("anything");
  const fetchOptions: FetchOptions = {
    abortSignal: new AbortController().signal,
    graph: graph.id,
    key: queried.key,
  };

  void declared.value.get();
  void queried.status.get();
  void inferredQuery.value.get();
  void inferredMutation;
  const ready: Promise<{ readonly id: string }> = queried.ready;

  void ready;
  const stopValues = subscribe(queried.value, (value) => {
    void (value satisfies { readonly id: string } | undefined);
  });

  stopValues();
  const stopStoreValues = subscribe(queried, (value) => {
    void (value satisfies { readonly id: string });
  });

  stopStoreValues();
  const stopStreamValues = subscribe(streamed, (value) => {
    void (value satisfies { readonly id: string });
  });

  stopStreamValues();
  void queried.revalidate(fetchOptions);
  void changed;
  void streamed.pending.get();
  void addressed.value.get();

  type Equal<A, B> =
    (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
  type AddressedValue = ReturnType<typeof addressed.value.get>;
  type DeclaredValue = ReturnType<typeof declared.value.get>;
  type UnknownValue = ReturnType<typeof unknown.value.get>;
  type WidenedValue = ReturnType<typeof widened.value.get>;
  const addressedIsTyped: Equal<AddressedValue, { readonly id: string } | undefined> = true;
  const declaredSurvivesWidePattern: Equal<DeclaredValue, number | undefined> = true;
  const widenedPatternClaimsNothing: Equal<UnknownValue, unknown> = true;
  const widenedAtIsUnknown: Equal<WidenedValue, unknown> = true;

  void addressedIsTyped;
  void declaredSurvivesWidePattern;
  void widenedPatternClaimsNothing;
  void widenedAtIsUnknown;

  // @ts-expect-error graph.at returns Store, not QueryStore.
  void unknown.status.get();
  // @ts-expect-error StreamStore has no revalidate method.
  void streamed.revalidate();
  // @ts-expect-error Readiness belongs to a query, not to an unbounded stream.
  void streamed.ready;
  // @ts-expect-error Query readiness is read-only.
  queried.ready = Promise.resolve({ id: "1" });
  // @ts-expect-error Stream member options do not accept a freshness window.
  void graph.api.stream({ id: "1" }, { revalidateAfterMs: 1000 });
  const foreign = createStore({ name: "foreign", initial: 1 });

  // @ts-expect-error A graph accepts only store definitions declared by its contract.
  void graph.store(foreign);
}

void collidingContract;
void optionalInputEffect;
void inputlessEffect;
void requiredInputEffect;
void unknownInputEffect;
void typecheckOnly;
