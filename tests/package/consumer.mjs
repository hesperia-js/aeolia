import {
  Fault,
  createGraph,
  defineContract,
  observeQueryProgress,
  preparePassiveTransferClaim,
  signal,
  subscribe,
} from "aeolia";
import {
  affects,
  callQueryWithProgress,
  createMutation,
  createQuery,
  prepareQueryProviderCall,
  publishObservedQueryValue,
  queryStoreLifetime,
} from "aeolia/contract";
import { computed, subscribe as subscribeSignal } from "aeolia/reactive";
import { testBackend } from "aeolia/testing";

function check(condition, message) {
  if (!condition) throw new Error(message);
}

export async function verifyConsumer() {
  const count = signal(2);
  const doubled = computed(() => count.get() * 2);
  const signalValues = [];
  const stopSignal = subscribeSignal(doubled, (value) => signalValues.push(value));

  try {
    count.set(3);
    check(JSON.stringify(signalValues) === "[4,6]", "Cross-entry signal propagation failed");
  } finally {
    stopSignal();
  }

  let resolveProvider;
  const provider = new Promise((resolve) => {
    resolveProvider = resolve;
  });
  const heldQuery = createQuery({
    name: "packed-adapter-query",
    key: (id) => `adapter/${id}`,
    fetch: () => provider,
  });
  const adapterGraph = createGraph({
    contract: defineContract({ namespace: "packed-adapter", operations: { heldQuery } }),
  });
  let admitted;
  const caller = prepareQueryProviderCall(
    adapterGraph.api.heldQuery,
    ["one"],
    [],
    undefined,
    (identity) => {
      admitted = identity;
    },
  );
  let stopAdapter;

  try {
    const store = caller.acquire();
    const pending = preparePassiveTransferClaim(
      adapterGraph,
      adapterGraph.api.heldQuery,
      "one",
      undefined,
      { scopedProvider: true },
    );

    check(admitted && pending.storeIdentity === admitted, "Cross-entry Query identity changed");
    pending.discard();
    await Promise.all([pending.retired, pending.provider.retired]);
    const values = [];

    stopAdapter = subscribe(store.value, (value) => values.push(value));
    check(
      publishObservedQueryValue(store, "denied", () => false) === false,
      "An ineligible adapter publication was accepted",
    );
    check(!values.includes("denied"), "An ineligible adapter publication notified subscribers");

    const publication = publishObservedQueryValue(store, "observed", () => true);

    check(publication && publication.isCurrent(), "The adapter publication was not current");
    check(values.at(-1) === "observed", "The adapter publication did not notify subscribers");
    caller.close();
    let retired = false;

    void caller.retired.then(() => {
      retired = true;
    });
    await Promise.resolve();
    check(!retired, "The adapter caller retired before its original provider settled");
    resolveProvider("provider result");
    await caller.retired;
    check(retired, "The adapter caller did not join its original provider");
  } finally {
    stopAdapter?.();
    caller.close();
    resolveProvider("cleanup");
    adapterGraph.dispose();
  }

  const backend = testBackend();
  const respond = backend.respond("item.get");
  const item = createQuery({
    name: "item.get",
    key: (id) => `items/${id}`,
    fetch(id, options) {
      options.reportProgress(`loading ${id}`);
      return respond(id, options);
    },
  });
  const save = createMutation({
    name: "item.save",
    affects: [affects(item, { select: (input) => input.id, on: "invalidate" })],
    run: backend.perform("item.save"),
  });
  const graph = createGraph({
    contract: defineContract({ namespace: "packed-consumer", operations: { item, save } }),
  });
  const pending = (name) => {
    const calls = backend.pending(name);

    check(calls.length === 1, `Expected one pending ${name} call, got ${calls.length}`);
    return calls[0];
  };
  const progressEvents = [];
  const listener = new AbortController();
  const store = callQueryWithProgress(
    graph.api.item,
    ["one"],
    [
      {
        signal: listener.signal,
        onEvent(event) {
          if (event.kind === "report") progressEvents.push(event.snapshot.value);
        },
      },
    ],
  );
  const observed = [];
  const stop = subscribe(store, (value) => observed.push(value));
  const lifetime = queryStoreLifetime(store);

  try {
    check(lifetime.isCurrent(), "The contract entry did not recognize the root graph's query");
    check(
      progressEvents.length === 1 && progressEvents[0] === "loading one",
      "Packed query lost its first synchronous progress report",
    );
    check(
      observeQueryProgress(store).capture().value === "loading one",
      "Root and contract entries disagree on the request's current progress",
    );
    listener.abort();
    backend.resolve(pending("item.get"), "initial");
    check((await store.ready) === "initial", "Packed query did not resolve");

    const mutation = graph.api.save({ id: "one" });

    backend.resolve(pending("item.save"), "saved");
    check((await mutation) === "saved", "Packed mutation did not resolve");
    check(store.status.get() === "revalidating", "Mutation did not refresh the observed query");
    backend.resolve(pending("item.get"), "updated");
    check((await store.ready) === "updated", "Refreshed data did not reach the query handle");

    const resetting = graph.reset();

    check(!lifetime.isCurrent(), "Reset left the old query lifetime current");
    check(store.value.get() === undefined, "Reset retained the previous identity's data");
    check(graph.resetVersion.get() === 1, "Reset version did not advance");
    backend.resolve(pending("item.get"), "new identity");
    await resetting;
    check(store.value.get() === "new identity", "Reset did not refresh the preserved handle");
    check(
      JSON.stringify(observed) === '["initial","updated","new identity"]',
      "The consumer received the wrong query updates",
    );

    const refreshing = store.revalidate();
    const call = pending("item.get");
    const disposedRead = store.ready.then(
      () => {
        throw new Error("Disposed query readiness unexpectedly resolved");
      },
      (error) =>
        check(error instanceof Fault && error.kind === "disposed", "Expected a disposal fault"),
    );
    const retirement = graph.retire();

    check(graph.retire() === retirement, "Retirement did not return the same promise");
    let retired = false;

    void retirement.then(
      () => {
        retired = true;
      },
      () => {
        retired = true;
      },
    );
    check(call.aborted, "Retirement did not abort the backend request");
    await disposedRead;
    check(!retired, "Retirement finished before the original query settled");
    backend.resolve(call, "late response");
    await refreshing;
    await retirement;
    check(!observed.includes("late response"), "Disposed graph published a late response");
  } finally {
    stop();
    graph.dispose();
  }
}
