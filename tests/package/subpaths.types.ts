import {
  affects,
  createGraph,
  observeQueryProgress,
  preparePassiveTransferClaim,
  type EncodedRequiredTransfer,
  type RequiredTransferCaptureOptions,
  type RequiredTransferAdoptionOptions,
  type Signal as RootSignal,
} from "aeolia";
import {
  callQueryWithProgress,
  createQuery,
  createStream,
  createStreamScope,
  defineContract,
  prepareQueryProviderCall,
  publishObservedQueryValue,
} from "aeolia/contract";
import { Signal, computed, signal } from "aeolia/reactive";
// @ts-expect-error Stream scopes are available only from the contract entry.
import { createStreamScope as rootStreamScope } from "aeolia";

function subpathConsumer(): void {
  const state: RootSignal.State<number> = signal(1);
  const derived: Signal.Computed<number> = computed(() => state.get() * 2);

  // @ts-expect-error The reactive subpath retains its signal value type.
  state.set("wrong");

  const item = createQuery<string, { id: string }, `items/${string}`, { sent: number }>({
    name: "item",
    key: (id: string) => `items/${id}`,
    fetch: async (id, { reportProgress }) => {
      reportProgress({ sent: 1 });
      return { id };
    },
  });

  affects(item, { select: (id: string) => id });
  affects<string, string, { id: string }, { sent: number }>(item, {
    select: (id) => id,
    optimistic: (current, id) => ({ id: current?.id ?? id }),
  });
  // @ts-expect-error An effect must select the Query's string input.
  affects(item, { select: (id: number) => id });
  // @ts-expect-error An optimistic update must retain the Query's completed value.
  affects(item, { select: (id: string) => id, optimistic: () => ({ id: 1 }) });
  const graph = createGraph({
    contract: defineContract({ namespace: "subpaths", operations: { item } }),
  });
  const stream = createStream<string, number, `streams/${string}`>({
    name: "typed-stream",
    key: (id) => `streams/${id}`,
    open: async function* () {
      yield 1;
    },
  });
  const streamGraph = createGraph({
    contract: defineContract({ namespace: "typed-stream", operations: { stream } }),
  });
  const streamScope = createStreamScope(streamGraph);
  const binding = streamScope.bind(stream, streamGraph.api.stream);
  const session = binding.prepare("one");
  const streamValue: number | undefined = session.store.value.get();

  // @ts-expect-error The input retains the Stream declaration's type.
  binding.prepare(1);
  const adoption = binding.prepareAdoption("streams/reserved");
  const streamBindings = [
    { reference: "inbox", binding },
  ] satisfies RequiredTransferCaptureOptions["streamBindings"];
  const receiver: Pick<RequiredTransferAdoptionOptions, "streamBindings" | "sources"> = {
    streamBindings,
    sources: [{ slot: "s0", claim: adoption }],
  };
  const version: EncodedRequiredTransfer["version"] = 3;

  const wrong: RequiredTransferAdoptionOptions["streamBindings"] = [
    // @ts-expect-error A session cannot identify the binding for another key.
    { reference: "inbox", binding: session },
  ];

  void [receiver, version, wrong];

  adoption.discard();
  session.activate();
  session.close();
  void [streamValue, session.retired, streamScope.retire(), rootStreamScope];
  const acquired = callQueryWithProgress(graph.api.item, ["one"], []);
  const prepared = prepareQueryProviderCall(graph.api.item, ["one"], []);
  const pending = preparePassiveTransferClaim(graph, graph.api.item, "one");

  // @ts-expect-error Ordinary passive claims do not own a scoped provider.
  pending.provider.close();
  const scoped = preparePassiveTransferClaim(graph, graph.api.item, "one", undefined, {
    scopedProvider: true,
  });
  const providerRetired: Promise<void> = scoped.provider.retired;
  const scopedValue: Promise<{ id: string }> = scoped.store.ready;
  const identity: object = scoped.storeIdentity;

  // @ts-expect-error Store identity gives no access to the dormant value.
  scoped.storeIdentity.get();
  scoped.provider.close();
  scoped.discard();
  void [providerRetired, scopedValue, identity];
  const preparedStore = prepared.acquire();
  const retirement: Promise<void> = prepared.retired;
  const publication = publishObservedQueryValue(preparedStore, { id: "one" }, () => true);

  if (publication) {
    const current: boolean = publication.isCurrent();

    void current;
  }

  // @ts-expect-error The adapter preserves the Query value type.
  publishObservedQueryValue(preparedStore, { id: 1 }, () => true);
  prepared.close();
  void retirement;

  const ready: Promise<{ id: string }> = acquired.ready;
  const sent: number | undefined = observeQueryProgress(acquired).capture().value?.sent;

  // @ts-expect-error The contract subpath retains the required input type.
  graph.api.item(1);
  void ready;
  void sent;
  void derived;
}

void subpathConsumer;
