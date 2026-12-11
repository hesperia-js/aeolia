import { createGraph, observeQueryProgress, type Signal as RootSignal } from "aeolia";
import {
  callQueryWithProgress,
  createQuery,
  defineContract,
  prepareQueryProviderCall,
  publishObservedQueryValue,
} from "aeolia/contract";
import { Signal, computed, signal } from "aeolia/reactive";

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
  const graph = createGraph({
    contract: defineContract({ namespace: "subpaths", operations: { item } }),
  });
  const acquired = callQueryWithProgress(graph.api.item, ["one"], []);
  const prepared = prepareQueryProviderCall(graph.api.item, ["one"], []);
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
