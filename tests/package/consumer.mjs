import {
  Fault,
  captureReactiveConstruction,
  prepareRequiredTransferAdoption,
  prepareRequiredTransferCapture,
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
  capturePositionedStore,
  createMutation,
  createPositionedStream,
  createQuery,
  createStream,
  createStreamScope,
  isPositionedStoreCheckpointCurrent,
  observePositionedStoreCaptureState,
  prepareQueryProviderCall,
  refreshPreparedQuery,
  querySuccessToken,
  trackQuerySuccess,
  prepareMutationPrediction,
  predictionEditReceipt,
  project,
  publishObservedQueryValue,
  queryStoreLifetime,
} from "aeolia/contract";
import { batch, computed, subscribe as subscribeSignal } from "aeolia/reactive";
import { testBackend } from "aeolia/testing";

/**
 * @param {unknown} condition
 * @param {string} message
 */
function check(condition, message) {
  if (!condition) throw new Error(message);
}

async function verifyPositionedFeed() {
  const backend = testBackend();
  const name = "packed-positioned-feed";
  const open = backend.stream(name);
  const heldReturn = Promise.withResolvers();
  let returnCalls = 0;
  const stream = createPositionedStream({
    name,
    key: (id) => `feed/${id}`,
    source: {
      open(input, options) {
        const iterator = open(input, options)[Symbol.asyncIterator]();

        if (!iterator.return) throw new Error("The packed Feed iterator has no cleanup method");
        const close = iterator.return.bind(iterator);

        return {
          [Symbol.asyncIterator]: () => ({
            next: () => iterator.next(),
            return() {
              returnCalls += 1;
              return heldReturn.promise.then(() => close());
            },
          }),
        };
      },
      validateReader: () => false,
      isReaderCurrent: () => false,
      acknowledge() {},
      releaseReader() {},
    },
  });
  const graph = createGraph({
    contract: defineContract({ namespace: name, operations: { stream } }),
  });
  const stops = [];

  try {
    const store = graph.api.stream("one");
    const fold = project(store, { kind: "reduce", initial: 0, step: (value) => value });
    const capture = () => capturePositionedStore(store, [fold]);
    const sourceValues = [];
    const foldValues = [];

    stops.push(subscribe(fold.value, (value) => foldValues.push(value)));
    await new Promise((resolve) => {
      stops.push(
        subscribe(store.value, (value) => {
          sourceValues.push(value);
          if (value === 4) resolve(undefined);
        }),
      );
      backend.emit(name, { position: 1, value: 4 });
    });
    check(capture().position === 1, "The packed Feed did not acquire its first cut");

    store.set(4);
    const waiting = capture();
    const observed = observePositionedStoreCaptureState(waiting);
    const valuesBeforeEvent = sourceValues.length;
    const foldsBeforeEvent = foldValues.length;

    check(
      isPositionedStoreCheckpointCurrent(waiting) && !waiting.resumable,
      "The packed Feed lost its waiting cut",
    );
    await new Promise((resolve) => {
      stops.push(
        subscribe(observed, (notice) => {
          if (notice.kind === "changed" && capture().position === 2) resolve(undefined);
        }),
      );
      backend.emit(name, { position: 2, value: 4 });
    });
    check(
      capture().resumable && !isPositionedStoreCheckpointCurrent(waiting),
      "The packed Feed did not advance its cut",
    );
    check(
      sourceValues.length === valuesBeforeEvent && foldValues.length === foldsBeforeEvent,
      "The equal Feed event notified value subscribers",
    );

    await new Promise((resolve) => {
      stops.push(
        subscribe(observed, (notice) => {
          if (notice.kind === "closed") resolve(undefined);
        }),
      );
      backend.end(name);
    });
    check(
      backend.calls.length === 1 && backend.calls[0].settled,
      "The packed Feed lost its original stream completion",
    );
    check(returnCalls === 1, "The packed Feed did not start the original iterator return");

    for (const stop of stops.splice(0)) stop();

    const retirement = graph.retire();
    const stillPending = await Promise.race([
      retirement.then(() => false),
      new Promise((resolve) => setTimeout(() => resolve(true), 0)),
    ]);

    check(stillPending, "The packed Feed retired before its original iterator return settled");
    heldReturn.resolve(undefined);
    await retirement;
    check(returnCalls === 1, "The packed Feed repeated the original iterator return");
  } finally {
    heldReturn.resolve(undefined);

    try {
      for (const stop of stops) stop();
    } finally {
      await graph.retire();
    }
  }
}

/** @param {Array<() => unknown>} actions */
async function cleanupPacked(actions) {
  /** @type {unknown[]} */
  const errors = [];

  for (const action of actions) {
    try {
      await action();
    } catch (cause) {
      errors.push(cause);
    }
  }

  return errors;
}

async function verifyPackedGraphOperations() {
  const backend = testBackend();
  /** @type {(input: string, options: import("aeolia").FetchOptions) => Promise<number | undefined>} */
  const fetch = backend.respond("packed-graph-read");
  const read = createQuery({ name: "packed-graph-read", key: (input) => input, fetch });
  const effect = affects(read, {
    select: /** @param {number} _input */ (_input) => "balance",
    on: "invalidate",
  });
  const write = createMutation({
    name: "packed-graph-write",
    affects: [effect],
    run: backend.perform("packed-graph-write"),
  });
  const graph = createGraph({
    contract: { namespace: "packed-graph", operations: { read, write } },
  });
  const store = graph.api.read("balance");
  const older = prepareQueryProviderCall(graph.api.read, ["balance"], []);
  const newer = prepareQueryProviderCall(graph.api.read, ["balance"], []);
  const equal = prepareQueryProviderCall(graph.api.read, ["balance"], []);
  /** @type {(() => void) | undefined} */
  let stop;
  /** @type {unknown[]} */
  let cleanupErrors = [];

  try {
    check(!store.available.get(), "An unfulfilled Query was present");
    backend.resolve(backend.calls[0], undefined);
    check(
      (await store.ready) === undefined && store.available.get(),
      "Committed undefined was absent",
    );

    let firstFinished = false;
    const first = refreshPreparedQuery(older);

    void first.promise.then(
      () => {
        firstFinished = true;
      },
      () => {
        firstFinished = true;
      },
    );
    const second = refreshPreparedQuery(newer);

    void second.promise.catch(() => undefined);
    check(backend.calls.length === 3 && backend.calls[1].aborted, "Refresh did not supersede");
    backend.resolve(backend.calls[2], 4);
    await second.promise;
    check(!firstFinished && store.value.get() === 4, "Refresh followed a newer request");
    backend.resolve(backend.calls[1], 99);
    await first.promise;
    check(store.value.get() === 4, "A superseded refresh overwrote the current value");

    const token = querySuccessToken(store);

    check(token !== undefined && !trackQuerySuccess(store), "Untracked Query pull was recorded");
    let reads = 0;
    const derived = computed(() => {
      check(trackQuerySuccess(store), "Computed Query pull was not recorded");
      return ++reads;
    });
    /** @type {(number | undefined)[]} */
    const values = [];

    stop = subscribe(store.value, (value) => values.push(value));
    check(derived.get() === 1 && derived.get() === 1, "Saved Query calculation did not cache");
    const third = refreshPreparedQuery(equal);

    void third.promise.catch(() => undefined);
    check(
      querySuccessToken(third.store) === token && derived.get() === 1,
      "Pending success changed the token",
    );
    backend.resolve(backend.calls[3], 4);
    await third.promise;
    check(querySuccessToken(store) !== token, "Equal success did not advance the token");
    check(
      derived.get() === 2 && derived.get() === 2,
      "Equal success did not invalidate the saved pull",
    );
    check(JSON.stringify(values) === "[4]", "Equal success notified value subscribers");

    equal.close();
    await equal.retired;
    let retiredRefused = false;

    try {
      querySuccessToken(third.store);
    } catch (cause) {
      if (!(cause instanceof TypeError)) throw cause;
      retiredRefused = true;
    }

    check(
      retiredRefused && querySuccessToken(store) !== undefined,
      "A retired caller remained usable",
    );

    const prediction = prepareMutationPrediction(
      effect,
      "5",
      /**
       * @param {number | undefined} base
       * @param {string} amount
       */
      (base, amount) => (base ?? 0) + Number(amount),
    );
    const failure = new Error("packed prediction rejected");
    const mutation = prediction.issue(graph.api.write, 5);
    const rejected = mutation.then(
      () => false,
      (cause) => cause === failure,
    );

    check(store.value.get() === 9, "Prediction did not land");
    const receipt = predictionEditReceipt();

    check(
      prediction.replace(0n, "6", receipt) === "installed" &&
        receipt.installed &&
        store.value.get() === 10,
      "Prediction revision did not install",
    );
    backend.reject(backend.calls[4], failure);
    check(await rejected, "Prediction lost its mutation failure");
    const late = predictionEditReceipt();

    check(
      prediction.replace(1n, "7", late) === "unavailable" &&
        !late.installed &&
        store.value.get() === 4,
      "A retired prediction accepted a revision",
    );
  } finally {
    cleanupErrors = await cleanupPacked([
      () => stop?.(),
      () => older.close(),
      () => newer.close(),
      () => equal.close(),
      () => graph.dispose(),
      () => {
        for (const call of backend.pending("packed-graph-read")) backend.resolve(call, undefined);
      },
      () => {
        for (const call of backend.pending("packed-graph-write")) backend.resolve(call, undefined);
      },
      () => Promise.all([older.retired, newer.retired, equal.retired, graph.retire()]),
    ]);
  }

  if (cleanupErrors.length) throw cleanupErrors[0];
}

function verifyPackedBatch() {
  const x = signal(1);
  const y = signal(2);
  const pair = computed(() => [x.get(), y.get()]);
  /** @type {number[][]} */
  const seen = [];
  const stop = subscribeSignal(pair, (value) => seen.push(value));

  try {
    const result = batch(() => {
      x.set(3);
      check(JSON.stringify(pair.get()) === "[3,2]", "Batch hid an intermediate read");
      batch(() => y.set(4));
      check(JSON.stringify(pair.get()) === "[3,4]", "Nested batch hid an intermediate read");
      check(JSON.stringify(seen) === "[[1,2]]", "Batch delivered before completion");
      return 7;
    });

    check(result === 7 && JSON.stringify(seen) === "[[1,2],[3,4]]", "Batch lost final delivery");
  } finally {
    stop();
  }
}

async function verifyPackedCollection() {
  const backend = testBackend();
  /** @type {(input: void, options: import("aeolia").FetchOptions) => Promise<number>} */
  const fetch = backend.respond("packed-collection");
  const read = createQuery({ name: "packed-collection", key: () => "same", fetch });
  const graph = createGraph({
    contract: { namespace: "packed-collection", operations: { read } },
    idleMs: 0,
  });
  const store = graph.api.read(undefined);
  const lifetime = queryStoreLifetime(store);
  /** @type {PromiseWithResolvers<void>} */
  const collected = Promise.withResolvers();
  let stopValue = subscribe(store.value, () => undefined);
  const stopLifetime = subscribe(lifetime.active, (active) => {
    if (!active) collected.resolve(undefined);
  });
  /** @type {(() => void) | undefined} */
  let stopNext;
  /** @type {unknown[]} */
  let cleanupErrors = [];

  try {
    backend.resolve(backend.calls[0], 4);
    check((await store.ready) === 4, "The collection control lost its first response");
    const token = querySuccessToken(store);
    const saved = computed(() => trackQuerySuccess(store));

    check(token !== undefined && saved.get() && saved.get(), "The saved pull was not established");
    check(lifetime.isCurrent(), "The observed Store was collected");
    stopValue();
    stopValue = () => undefined;
    await collected.promise;
    check(!lifetime.isCurrent() && !lifetime.active.get(), "The idle Store remained current");
    /** @param {() => unknown} readRetired */
    function requireRetired(readRetired) {
      let refused = false;

      try {
        readRetired();
      } catch (cause) {
        if (!(cause instanceof TypeError)) throw cause;
        refused = true;
      }

      check(refused, "A collected Store still supplied a success token");
    }

    requireRetired(() => querySuccessToken(store));
    requireRetired(() => saved.get());

    const next = graph.api.read(undefined);

    stopNext = subscribe(next.value, () => undefined);

    check(backend.calls.length === 2, "Reacquisition did not start a new Query");
    backend.resolve(backend.calls[1], 4);
    check((await next.ready) === 4, "Reacquisition lost its response");
    const nextToken = querySuccessToken(next);

    check(
      nextToken !== undefined &&
        nextToken !== token &&
        !lifetime.isCurrent() &&
        !lifetime.active.get(),
      "Reacquisition reused the collected identity",
    );
    requireRetired(() => querySuccessToken(store));
  } finally {
    cleanupErrors = await cleanupPacked([
      () => stopValue(),
      () => stopNext?.(),
      () => stopLifetime(),
      () => graph.dispose(),
      () => {
        for (const call of backend.pending("packed-collection")) backend.resolve(call, 4);
      },
      () => graph.retire(),
    ]);
  }

  if (cleanupErrors.length) throw cleanupErrors[0];
}

export async function verifyConsumer() {
  await verifyPackedCollection();
  await verifyPackedGraphOperations();
  verifyPackedBatch();
  const count = signal(2);
  const doubled = computed(() => count.get() * 2);
  /** @type {number[]} */
  const signalValues = [];
  const stopSignal = subscribeSignal(doubled, (value) => signalValues.push(value));

  try {
    count.set(3);
    check(JSON.stringify(signalValues) === "[4,6]", "Cross-entry signal propagation failed");
  } finally {
    stopSignal();
  }

  /** @type {PromiseWithResolvers<string>} */
  const { promise: provider, resolve: resolveProvider } = Promise.withResolvers();
  /** @type {import("aeolia").QueryDefinition<string, string, string>} */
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
    /** @type {(string | undefined)[]} */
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
    const sibling = adapterGraph.api.heldQuery("one");

    check(sibling.value === store.value, "The packed Query callers lost their shared Store");
    check(store.status.get() === "revalidating", "The original provider was no longer pending");
    const closingWait = store.ready.then(
      () => false,
      (cause) => cause?.name === "AbortError",
    );
    const siblingReady = sibling.ready;

    caller.close();
    let retired = false;

    void caller.retired.then(() => {
      retired = true;
    });
    check(await closingWait, "Closing the packed Query caller did not cancel its pending wait");
    check(!retired, "The adapter caller retired before its original provider settled");
    resolveProvider("provider result");
    await caller.retired;
    check(retired, "The adapter caller did not join its original provider");
    check((await siblingReady) === "provider result", "The sibling lost the provider result");
  } finally {
    stopAdapter?.();
    caller.close();
    resolveProvider("cleanup");
    adapterGraph.dispose();
  }

  let streamKeys = 0;

  /** @typedef {PromiseWithResolvers<IteratorResult<number | undefined, void>>} StreamStep */
  /**
   * @param {AbortSignal} abortSignal
   * @param {boolean} hasMessage
   */
  function createOpening(abortSignal, hasMessage) {
    /** @type {StreamStep} */
    const read = Promise.withResolvers();
    /** @type {StreamStep} */
    const cleanup = Promise.withResolvers();
    /** @type {PromiseWithResolvers<boolean>} */
    const closing = Promise.withResolvers();
    /** @type {StreamStep | undefined} */
    const message = hasMessage ? Promise.withResolvers() : undefined;
    /** @type {PromiseWithResolvers<void>} */
    const reading = Promise.withResolvers();

    return { read, cleanup, closing, message, reading, abortSignal, returns: 0 };
  }

  /** @type {ReturnType<typeof createOpening>[]} */
  const openings = [];

  /** @param {number} start */
  function releaseOpenings(start) {
    for (const { read, cleanup, message } of openings.slice(start)) {
      message?.resolve({ done: true, value: undefined });
      read.resolve({ done: true, value: undefined });
      cleanup.resolve({ done: true, value: undefined });
    }
  }

  /** @type {import("aeolia").StreamDefinition<string, number | undefined, string>} */
  const stream = createStream({
    name: "packed-scoped-stream",
    key: (id) => {
      streamKeys++;
      return `stream/${id}`;
    },
    open: (_id, { abortSignal }) => {
      const opening = createOpening(abortSignal, openings.length > 0);
      const { message, reading, read, cleanup, closing } = opening;

      openings.push(opening);
      let sent = false;
      const iterator = {
        next() {
          if (message && !sent) {
            sent = true;
            return message.promise;
          }

          reading.resolve(undefined);
          return read.promise;
        },
        return() {
          opening.returns++;
          closing.resolve(this === iterator);
          return cleanup.promise;
        },
      };

      return { [Symbol.asyncIterator]: () => iterator };
    },
  });
  const unrelated = createStream({ name: "other-stream", key: stream.key, open: stream.open });
  let batchFetches = 0;
  /** @type {import("aeolia").QueryDefinition<string, number, string>} */
  const batchQuery = createQuery({
    name: "packed-batch-query",
    key: (id) => `stream/${id}`,
    fetch: async () => {
      batchFetches++;
      return 99;
    },
  });
  const contract = defineContract({
    namespace: "packed-stream-scope",
    operations: { stream, unrelated, batchQuery },
  });
  const streamGraph = createGraph({ contract });
  const foreignGraph = createGraph({ contract });
  const scope = createStreamScope(streamGraph);
  const sibling = createStreamScope(streamGraph);
  /** @type {(number | undefined)[]} */
  const successorValues = [];
  let stopSuccessor;

  try {
    let refused = false;

    try {
      scope.bind(stream, foreignGraph.api.stream);
    } catch (cause) {
      if (!(cause instanceof TypeError)) throw cause;
      refused = true;
    }

    check(refused && streamKeys === 0, "Foreign Stream member reached authored key");
    const binding = scope.bind(stream, streamGraph.api.stream);

    refused = false;

    try {
      scope.bind(unrelated, streamGraph.api.stream);
    } catch (cause) {
      if (!(cause instanceof TypeError)) throw cause;
      refused = true;
    }

    check(refused && streamKeys === 0, "A cached member accepted another Stream definition");
    const otherBinding = sibling.bind(stream, streamGraph.api.stream);
    const reservation = binding.prepareAdoption("stream/one");
    const siblingReservation = otherBinding.prepareAdoption("stream/one");

    check(streamKeys === 0 && openings.length === 0, "Reservation ran the key or opened a source");
    reservation.discard();
    await reservation.retired;
    const first = binding.prepare("one");

    refused = false;
    let duplicate;

    try {
      duplicate = otherBinding.prepareAdoption("stream/one");
    } catch (cause) {
      if (!(cause instanceof TypeError)) throw cause;
      refused = true;
    } finally {
      if (duplicate) {
        duplicate.discard();
        await duplicate.retired;
      }
    }

    check(refused, "Preparing one scope released its sibling's reservation");
    siblingReservation.discard();
    await siblingReservation.retired;
    const replacement = otherBinding.prepareAdoption("stream/one");

    check(streamKeys === 1 && openings.length === 0, "Reserving the sibling triggered work");
    replacement.discard();
    await replacement.retired;
    const other = otherBinding.prepare("one");

    check(streamKeys === 2 && openings.length === 0, "Scoped preparation opened a transport");
    first.activate();
    other.activate();
    check(openings.length === 2, "Two scopes shared an opening");

    for (const [index, session] of [first, other].entries()) {
      const { read, cleanup, closing, abortSignal } = openings[index];

      await openings[index].reading.promise;
      const [earlier, later] = index === 0 ? [cleanup, read] : [read, cleanup];

      const reason = new Error("Release the selected Stream");
      const scopeRetired = index === 0 ? scope.retire(reason) : undefined;

      if (index === 0) {
        check(!scope.active.get() && scope.retire() === scopeRetired, "Scope retirement changed");
        check(sibling.active.get() && other.isCurrent(), "Sibling stopped during scope retirement");
      } else session.close(reason);

      check(await closing.promise, "The scoped iterator lost its receiver");
      check(
        abortSignal === session.abortSignal && abortSignal.reason === reason,
        "Unexpected source abort",
      );
      check((await session.detached).reason === reason, "Lost the Stream's close reason");

      // Reuse the same address while the original read and iterator return are both pending.
      const successor = index === 1 ? otherBinding.prepare("one") : undefined;

      if (successor) {
        check(!successor.store.available.get(), "The successor inherited a closed session's value");
        stopSuccessor = subscribe(successor.store, (value) => successorValues.push(value));
        successor.activate();
        check(openings.length === 3, "The successor reused the retiring iterator");
        if (!openings[2].message) throw new Error("Missing the successor's first message");
        openings[2].message.resolve({ done: false, value: 11 });
        await openings[2].reading.promise;
        check(successor.store.value.get() === 11, "The successor missed its own delivery");
      }

      earlier.resolve(successor ? { done: false, value: 99 } : { done: true, value: undefined });
      await earlier.promise;

      if (index === 0) {
        const delivered = Promise.withResolvers();
        const stop = subscribe(other.store, (value) => delivered.resolve(value));

        try {
          if (!openings[1].message) throw new Error("Missing the sibling's first message");
          openings[1].message.resolve({ done: false, value: 7 });
          check((await delivered.promise) === 7, "Sibling lost its live delivery");
          await openings[1].reading.promise;
          check(other.store.value.get() === 7, "Sibling lost its committed value");
        } finally {
          stop();
        }
      }

      // Let all reactions to the first settlement drain while the second stays held.
      const retiredEarly = await Promise.race([
        session.retired.then(() => true),
        ...(scopeRetired ? [scopeRetired.then(() => true)] : []),
        new Promise((resolve) => setTimeout(() => resolve(false), 0)),
      ]);

      check(!retiredEarly, "Scoped retirement did not wait for both read and return");
      later.resolve({ done: true, value: undefined });
      await session.retired;
      await scopeRetired;
      check(openings[index].returns === 1, "Expected exactly one Stream iterator return");

      if (index === 0) {
        check(
          streamGraph.active && other.isCurrent(),
          "Closing a scoped Stream retired its sibling",
        );
        check(other.store.value.get() === 7, "Sibling lost its own Store");
      } else if (successor) {
        check(session.store.value.get() === 7, "A late read changed the closed session");
        check(
          successor.isCurrent() && successor.store.value.get() === 11,
          "The old iterator changed its successor during retirement",
        );
        check(
          JSON.stringify(successorValues) === "[11]",
          "The successor received a notification from another opening",
        );
        successor.close();
        const opening = openings[2];

        check(await opening.closing.promise, "The successor lost its iterator receiver");
        opening.read.resolve({ done: true, value: undefined });
        opening.cleanup.resolve({ done: true, value: undefined });
        await successor.retired;
        check(opening.returns === 1, "The successor did not return its iterator exactly once");
      }
    }

    const server = createStreamScope(streamGraph);
    const destination = createStreamScope(foreignGraph);
    const callsBefore = openings.length;

    try {
      const sender = server.bind(stream, streamGraph.api.stream);
      const receiver = destination.bind(stream, foreignGraph.api.stream);
      const sentArchive = server.bind(unrelated, streamGraph.api.unrelated);
      const receivedArchive = destination.bind(unrelated, foreignGraph.api.unrelated);
      const session = sender.prepare("batch");
      const archived = sentArchive.prepare("batch");
      const local = receivedArchive.prepare("batch");
      const ordinary = streamGraph.api.batchQuery("batch", { initial: 17 });

      archived.store.set(31);
      local.store.set(undefined);
      check(local.store.available.get(), "Missing the receiver's committed undefined");
      check(ordinary.value.get() === 17, "Missing the ordinary batch Query");
      const keysBefore = streamKeys;
      const source = session.store.value;
      /** @type {import("aeolia").RequiredTransferCodec} */
      const codec = {
        encodeValue(value) {
          if (typeof value !== "number") throw new Error("Expected a numeric batch value");
          return value;
        },
        decodeValue(value) {
          if (value === 31) throw new Error("Decoded a Stream value superseded in the receiver");
          return value;
        },
        encodeFailure() {
          throw new Error("Unexpected Stream capture failure");
        },
        decodeFailure() {
          throw new Error("Unexpected Stream adoption failure");
        },
      };

      session.store.set(23);
      check(source.get() === 23, "Missing sender value");
      const captureSender = () =>
        prepareRequiredTransferCapture({
          graphs: [streamGraph],
          roots: [source, ordinary.value].map((readable) => ({
            source: readable,
            construction: captureReactiveConstruction(readable),
          })),
          streamBindings: [
            { reference: "inbox", binding: sender },
            { reference: "archive", binding: sentArchive, keys: ["stream/batch", "stream/empty"] },
          ],
          codec,
        });
      const stale = captureSender();
      const temporary = sender.prepareAdoption("stream/batch");

      temporary.discard();
      await temporary.retired;
      check(stale.seal() === undefined, "A stale Stream capture survived reservation and discard");
      stale.discard();
      check(source.get() === 23, "Discarding a reservation changed the sender");
      const capture = captureSender();
      const sent = capture.seal();

      if (!sent) throw new Error("The batch Stream capture became stale");
      sent.publish();
      sent.notifications.deliver();
      /** @type {import("aeolia").EncodedRequiredTransfer} */
      const image = JSON.parse(JSON.stringify(capture.image));

      if (!image.scopedStreams) throw new Error("Missing the batch's scoped Streams");
      const row = image.scopedStreams.find(({ address }) => address.reference === "inbox");
      const archive = image.scopedStreams.find(
        ({ address }) => address.reference === "archive" && address.key === "stream/batch",
      );
      const empty = image.scopedStreams.find(
        ({ address }) => address.reference === "archive" && address.key === "stream/empty",
      );
      const [query] = image.stores;

      if (!row || !archive || !empty) throw new Error("Missing a selected Stream address");
      check(
        image.version === 3 && row.address.key === "stream/batch",
        "Wrong scoped batch address",
      );
      check(
        archive.hasValue && archive.value === 31 && empty.hasValue === false,
        "Lost a selected Stream address",
      );
      check(query.kind === "query" && query.key === row.address.key, "Lost the ordinary Query");
      let claim;
      let localClaim;
      let idle;
      const batch = preparePassiveTransferClaim(
        foreignGraph,
        foreignGraph.api.batchQuery,
        "batch",
        undefined,
        { scopedProvider: true },
      );

      try {
        claim = receiver.prepareAdoption(row.address.key);
        localClaim = receivedArchive.prepareAdoption(archive.address.key);
        idle = receivedArchive.prepareAdoption(empty.address.key);
        const restore = prepareRequiredTransferAdoption(image, {
          graphs: [foreignGraph],
          sources: [
            { slot: query.slot, claim: batch },
            { slot: empty.slot, claim: idle },
            { slot: archive.slot, claim: localClaim },
            { slot: row.slot, claim },
          ],
          streamBindings: [
            { reference: "archive", binding: receivedArchive },
            { reference: "inbox", binding: receiver },
          ],
          reactive: [],
          mappedStateWrites: [],
          codec,
        });
        const restored = restore.seal();

        if (!restored) throw new Error("The destination Stream reservation became stale");
        restored.publish();

        try {
          check(
            batch.store.value.get() === 17,
            "The ordinary Query did not publish with the batch",
          );
          check(claim.store.value.get() === 23, "The inbox did not publish with the batch");
          check(
            localClaim.store.available.get() && localClaim.store.value.get() === undefined,
            "The archive lost its local undefined",
          );
          check(!idle.store.available.get(), "The unopened Stream acquired a value");
        } finally {
          restored.notifications.deliver();
        }

        await restore.retired;
        check(
          (await batch.store.ready) === 17 && batchFetches === 0,
          "The restored Query refetched",
        );
        check(
          claim.store.value.get() === 23 && streamKeys === keysBefore,
          "Passive Stream replayed its key",
        );
        const resumed = receiver.prepare("batch");

        check(
          resumed.store.value.get() === 23,
          "The first destination session lost the saved value",
        );
        resumed.close();
        await resumed.retired;
        check(
          !receiver.prepare("batch").store.available.get(),
          "A later session reused the saved value",
        );
        check(openings.length === callsBefore, "Passive transfer opened a connection");

        const live = receivedArchive.prepare("empty");

        live.activate();
        const opening = openings[callsBefore];

        if (openings.length !== callsBefore + 1 || !opening?.message)
          throw new Error("Expected exactly one opening for the empty Stream");

        /** @type {PromiseWithResolvers<never>} */
        const deadline = Promise.withResolvers();
        let waitingFor = "the first message";
        const timer = setTimeout(() => {
          deadline.reject(new Error(`The restored Stream timed out waiting for ${waitingFor}`));
        }, 5_000);

        try {
          opening.message.resolve({ done: false, value: 41 });
          await Promise.race([
            opening.reading.promise,
            live.detached.then(({ reason }) => {
              throw new Error("The restored Stream stopped before reading again", {
                cause: reason,
              });
            }),
            deadline.promise,
          ]);
          check(
            live.store.value.get() === 41 &&
              idle.store.available.get() &&
              idle.store.value.get() === 41,
            "The first message missed the restored Stream",
          );
          waitingFor = "iterator return";
          live.close();
          check(
            await Promise.race([opening.closing.promise, deadline.promise]),
            "The restored Stream lost its iterator receiver",
          );
          waitingFor = "retirement";
          releaseOpenings(callsBefore);
          await Promise.race([live.retired, deadline.promise]);
        } finally {
          clearTimeout(timer);
          releaseOpenings(callsBefore);
        }

        check(opening.returns === 1, "The restored Stream did not close exactly once");
        check(
          local.isCurrent() &&
            local.store.available.get() &&
            local.store.value.get() === undefined &&
            batch.store.value.get() === 17 &&
            batchFetches === 0,
          "Closing the restored Stream displaced a sibling",
        );
      } finally {
        batch.provider.close();
        batch.discard();
        idle?.discard();
        localClaim?.discard();
        claim?.discard();
        await Promise.all([
          batch.provider.retired,
          batch.retired,
          idle?.retired,
          localClaim?.retired,
          claim?.retired,
        ]);
      }
    } finally {
      releaseOpenings(callsBefore);
      await Promise.all([server.retire(), destination.retire()]);
    }
  } finally {
    stopSuccessor?.();
    releaseOpenings(0);

    try {
      await Promise.all([scope.retire(), sibling.retire()]);
    } finally {
      try {
        streamGraph.dispose();
      } finally {
        foreignGraph.dispose();
      }
    }
  }

  await verifyPositionedFeed();

  const backend = testBackend();
  /** @type {(id: string, options: import("aeolia").FetchOptions) => Promise<string>} */
  const respond = backend.respond("item.get");
  /** @type {import("aeolia").CreateQueryInput<string, string, string, string>} */
  const itemInput = {
    name: "item.get",
    key: (id) => `items/${id}`,
    fetch(id, options) {
      options.reportProgress(`loading ${id}`);
      return respond(id, options);
    },
  };
  const item = createQuery(itemInput);
  const save = createMutation({
    name: "item.save",
    affects: [affects(item, { select: (input) => input.id, on: "invalidate" })],
    run: backend.perform("item.save"),
  });
  const graph = createGraph({
    contract: defineContract({ namespace: "packed-consumer", operations: { item, save } }),
  });
  /** @param {string} name */
  const pending = (name) => {
    const calls = backend.pending(name);

    check(calls.length === 1, `Expected one pending ${name} call, got ${calls.length}`);
    return calls[0];
  };
  /** @type {(string | undefined)[]} */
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
  /** @type {(string | undefined)[]} */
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
