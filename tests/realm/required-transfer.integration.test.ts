import assert from "node:assert/strict";
import { jest, test } from "bun:test";
import { createStreamScope, prepareQueryProviderCall } from "../../src/contract/index.ts";
import { preparePassiveQueryProviderCall } from "../../src/contract/passive-query.ts";
import { queryStoreHasTransferBase } from "../../src/contract/query.ts";
import {
  captureReactiveConstruction,
  computed,
  createGraph,
  createQuery,
  createStream,
  project,
  withoutWrites,
  defineContract,
  preparePassiveTransferClaim,
  prepareRequiredTransferAdoption,
  prepareRequiredTransferCapture,
  queryStoreLifetime,
  signal,
  snapshot,
  subscribe,
  type Computed,
  type EncodedRequiredTransfer,
  type PassiveTransferClaim,
  type Readable,
  type RequiredTransferAdoptionOptions,
  type WritableSignal,
  type RequiredTransferCodec,
} from "../../src/index.ts";

function committedNumber(source: Readable<number | undefined>): number {
  const value = source.get();

  assert.ok(value !== undefined, "Expected a committed query value");

  return value;
}

test("scoped transfer rejects stale claims and keeps local values", async () => {
  let opens = 0;
  const stream = createStream({
    name: "samples",
    key: (_input: void) => "room",
    open(_input: void): AsyncIterable<number | undefined> {
      opens++;
      throw new Error("Passive transfer opened the source");
    },
  });
  const contract = defineContract({ namespace: "samples", operations: { stream } });
  const sender = createGraph({ contract });
  const receiver = createGraph({ contract });
  const binding = createStreamScope(sender).bind(stream, sender.api.stream);
  const target = createStreamScope(receiver).bind(stream, receiver.api.stream);
  const codec: RequiredTransferCodec = {
    encodeValue: (value) => Number(value),
    decodeValue: (value) => value,
    encodeFailure() {
      throw new Error("Unexpected failure");
    },
    decodeFailure() {
      throw new Error("Unexpected failure");
    },
  };

  try {
    const session = binding.prepare(undefined);
    const source = session.store.value;

    session.store.set(8);
    const byView = () =>
      prepareRequiredTransferCapture({
        graphs: [sender],
        roots: [{ source, construction: captureReactiveConstruction(source) }],
        streamBindings: [{ binding, reference: "samples" }],
        codec,
      });
    const byKey = (key: string) =>
      prepareRequiredTransferCapture({
        graphs: [sender],
        roots: [],
        streamBindings: [{ binding, reference: "samples", keys: [key] }],
        codec,
      });
    const fixed = byView();
    const named = byKey("room");
    const independent = byKey("other");
    const absent = byKey("unused");
    const reserveAndRelease = async () => {
      const claim = binding.prepareAdoption("unused");

      claim.discard();
      await claim.retired;
    };

    await reserveAndRelease();
    const afterRelease = byKey("unused");

    assert.equal(absent.seal(), undefined);
    absent.discard();
    const absentCommit = afterRelease.seal()!;

    absentCommit.publish();
    absentCommit.notifications.deliver();
    assert.equal(afterRelease.image.scopedStreams![0]!.hasValue, false);
    const missing = byKey("unused");

    await reserveAndRelease();
    assert.equal(missing.seal(), undefined);
    missing.discard();
    const temporary = binding.prepareAdoption("room");

    temporary.discard();
    await temporary.retired;
    const fresh = byView();
    const unrelated = binding.prepareAdoption("unused");

    try {
      assert.equal(fixed.seal(), undefined);
      assert.equal(named.seal(), undefined);
      fixed.discard();
      named.discard();

      for (const capture of [fresh, independent]) {
        const commit = capture.seal()!;

        commit.publish();
        commit.notifications.deliver();
      }
    } finally {
      fixed.discard();
      named.discard();
      fresh.discard();
      independent.discard();
      unrelated.discard();
      await unrelated.retired;
    }

    const beforeReuse = byView();

    session.close();
    await session.retired;
    const replacement = binding.prepare(undefined);

    replacement.store.set(13);
    assert.equal(beforeReuse.seal(), undefined);
    beforeReuse.discard();
    assert.throws(byView, TypeError);
    const row = fresh.image.scopedStreams![0]!;
    const obsolete = target.prepareAdoption("room");
    const adopt = (claim: typeof obsolete, decoder = codec) =>
      prepareRequiredTransferAdoption(fresh.image, {
        graphs: [receiver],
        sources: [{ slot: row.slot, claim }],
        streamBindings: [{ binding: target, reference: "samples" }],
        mappedStateWrites: [],
        reactive: [],
        codec: decoder,
      });
    const abandoned = adopt(obsolete);

    obsolete.discard();
    await obsolete.retired;
    const successor = target.prepareAdoption("room");

    try {
      assert.equal(abandoned.seal(), undefined);
      abandoned.discard();
      await abandoned.retired;
      assert.throws(() => adopt(obsolete), TypeError);
      const next = adopt(successor);
      const commit = next.seal()!;

      commit.publish();
      commit.notifications.deliver();
      await next.retired;
      assert.equal(successor.store.value.get(), 8);
    } finally {
      successor.discard();
      await successor.retired;
    }

    const reserved = target.prepareAdoption("room");
    const beforeReset = adopt(reserved);

    await receiver.reset();
    assert.equal(beforeReset.seal(), undefined);
    beforeReset.discard();
    await beforeReset.retired;
    const local = target.prepare(undefined);
    const retain = async (present: boolean) => {
      const retained = target.prepareAdoption("room");

      try {
        const replay = adopt(retained, {
          ...codec,
          decodeValue() {
            throw new Error("A local session must bypass decoding");
          },
        });

        assert.throws(() => adopt(reserved), TypeError);
        const commit = replay.seal()!;

        commit.publish();
        commit.notifications.deliver();
        await replay.retired;
        assert.equal(retained.store.available.get(), present);
        assert.equal(retained.store.value.get(), undefined);
        assert.equal(opens, 0);
      } finally {
        retained.discard();
        await retained.retired;
      }
    };

    await retain(false);
    local.store.set(undefined);
    await retain(true);
  } finally {
    await Promise.all([sender.retire(), receiver.retire()]);
  }
});

test("distinct bindings share a key and keep committed undefined", async () => {
  let keys = 0;
  let opens = 0;
  const messages = createStream({
    name: "messages",
    key: () => {
      keys++;
      return "room/7";
    },
    open(_input: void): AsyncIterable<number | undefined> {
      opens++;
      throw new Error("Passive adoption opened a connection");
    },
  });
  const contract = defineContract({ namespace: "shop", operations: { messages } });
  const makeReplica = () => {
    const graph = createGraph({ contract });
    const support = createStreamScope(graph).bind(messages, graph.api.messages);
    const sales = createStreamScope(graph).bind(messages, graph.api.messages);

    return {
      graph,
      support,
      sales,
      streamBindings: [
        { reference: "support", binding: support },
        { reference: "sales", binding: sales },
      ],
    };
  };
  const server = makeReplica();
  const browser = makeReplica();
  const foreign = makeReplica();
  const decoded: unknown[] = [];
  const codec: RequiredTransferCodec = {
    encodeValue(value) {
      assert.equal(typeof value, "number");
      return Number(value);
    },
    decodeValue(value) {
      decoded.push(value);
      return value;
    },
    encodeFailure() {
      throw new Error("Unexpected failure");
    },
    decodeFailure() {
      throw new Error("Unexpected failure");
    },
  };

  try {
    const support = server.support.prepare(undefined);
    const sales = server.sales.prepare(undefined);

    support.store.set(3);
    sales.store.set(8);
    const total = computed(() => (support.store.value.get() ?? 0) + (sales.store.value.get() ?? 0));
    const badge = computed(() => total.get() * 2);

    assert.equal(badge.get(), 22);
    const inputs = {
      graphs: [server.graph],
      roots: [{ source: badge, construction: captureReactiveConstruction(badge) }],
      codec,
      streamBindings: server.streamBindings,
    };

    assert.throws(
      () => prepareRequiredTransferCapture({ ...inputs, streamBindings: [] }),
      /binding/,
    );
    const previous = prepareRequiredTransferCapture(inputs);

    support.store.set(3);
    assert.equal(previous.seal(), undefined);
    previous.discard();
    const capture = prepareRequiredTransferCapture(inputs);
    const commit = capture.seal()!;

    commit.publish();
    commit.notifications.deliver();
    const image: EncodedRequiredTransfer = JSON.parse(JSON.stringify(capture.image));

    assert.equal(image.version, 3);
    assert.deepEqual(image.stores, []);
    const rows = image.scopedStreams!;

    assert.equal(rows.length, 2);
    const a = rows.find((row) => row.address.reference === "support")!;
    const b = rows.find((row) => row.address.reference === "sales")!;

    assert.equal(a.address.key, "room/7");
    assert.equal(b.address.key, a.address.key);
    assert.equal(a.valueRevision, 2);
    assert.equal(b.valueRevision, 1);
    const local = browser.support.prepare(undefined);

    local.store.set(undefined);
    const left = browser.support.prepareAdoption(a.address.key);
    const right = browser.sales.prepareAdoption(b.address.key);
    const sibling = foreign.sales.prepareAdoption(b.address.key);
    const count = computed(() => (left.store.value.get() ?? 0) + (right.store.value.get() ?? 0));
    let runs = 0;
    const shown = computed(() => {
      runs++;
      return count.get() * 2;
    });
    const options: RequiredTransferAdoptionOptions = {
      graphs: [browser.graph],
      streamBindings: browser.streamBindings,
      sources: [
        { slot: a.slot, claim: left },
        { slot: b.slot, claim: right },
      ],
      reactive: capture.sources
        .filter((entry) => !entry.store)
        .map((entry) => {
          const target = entry.readable === badge ? shown : count;

          return { slot: entry.slot, target, construction: captureReactiveConstruction(target) };
        }),
      mappedStateWrites: [],
      codec,
    };

    assert.throws(
      () =>
        prepareRequiredTransferAdoption(image, {
          ...options,
          sources: [
            { slot: a.slot, claim: right },
            { slot: b.slot, claim: left },
          ],
        }),
      /binding/,
    );
    assert.throws(
      () =>
        prepareRequiredTransferAdoption(image, {
          ...options,
          sources: [
            { slot: a.slot, claim: left },
            { slot: b.slot, claim: sibling },
          ],
        }),
      /binding/,
    );
    sibling.discard();
    await sibling.retired;

    for (const invalid of [
      { ...image, version: 1 },
      { ...image, version: 2 },
      { ...image, typo: true },
      { ...image, scopedStreams: [] },
      { ...image, scopedStreams: [{ ...a, age: null }, b] },
      { ...image, scopedStreams: [{ ...a, valueRevision: -1 }, b] },
      { ...image, scopedStreams: [{ ...a, address: { ...a.address, key: "room%2F7" } }, b] },
      { ...image, scopedStreams: [a, { ...b, slot: a.slot }] },
    ])
      assert.throws(() => prepareRequiredTransferAdoption(invalid, options), TypeError);

    assert.deepEqual(decoded, []);
    const publication = prepareRequiredTransferAdoption(image, options);

    assert.deepEqual(decoded, [8]);
    assert.throws(() => right.store.value.get(), /dormant/);
    const adoption = publication.seal()!;

    adoption.publish();

    try {
      assert.equal(left.store.available.get(), true);
      assert.equal(left.store.value.get(), undefined);
      assert.equal(shown.get(), 16);
      assert.equal(runs, 1);
    } finally {
      adoption.notifications.deliver();
    }

    await publication.retired;
    assert.equal(keys, 3);
    assert.equal(opens, 0);
    const first = browser.sales.prepare(undefined);

    assert.equal(first.store.value.get(), 8);
    first.store.set(9);
    assert.equal(shown.get(), 18);
    assert.equal(opens, 0);
  } finally {
    await Promise.all([server.graph.retire(), browser.graph.retire(), foreign.graph.retire()]);
  }
});

test("scoped transfer rejects excluded dependencies and stale claims", async () => {
  const rooms = createStream({
    name: "rooms",
    key: () => "room/7",
    open(_input: void): AsyncIterable<number> {
      throw new Error("Unexpected connection");
    },
  });
  const privateRooms = createStream({
    name: "hidden",
    key: rooms.key,
    open: rooms.open,
    snapshot: false,
  });
  const contract = defineContract({
    namespace: "rooms",
    operations: { rooms, privateRooms },
  });
  const server = createGraph({ contract });
  const client = createGraph({ contract });
  const sender = createStreamScope(server);
  const receiver = createStreamScope(client);
  const binding = sender.bind(rooms, server.api.rooms);
  const hidden = sender.bind(privateRooms, server.api.privateRooms);
  const target = receiver.bind(rooms, client.api.rooms);
  let encodes = 0;
  const codec: RequiredTransferCodec = {
    encodeValue(value) {
      encodes++;
      return Number(value);
    },
    decodeValue: (value) => value,
    encodeFailure() {
      throw new Error("Unexpected failure");
    },
    decodeFailure() {
      throw new Error("Unexpected failure");
    },
  };
  const capture = (source: Readable<unknown>) =>
    prepareRequiredTransferCapture({
      graphs: [server],
      streamBindings: [
        { reference: "rooms", binding },
        { reference: "hidden", binding: hidden },
      ],
      roots: [{ source, construction: captureReactiveConstruction(source) }],
      codec,
    });

  try {
    const excluded = hidden.prepare(undefined);

    excluded.store.set(4);
    const derived = computed(() => excluded.store.value.get());

    assert.equal(derived.get(), 4);
    assert.throws(() => capture(derived), /eligible scoped Stream/);
    const selected = binding.prepare(undefined);
    const history = project(selected.store, { kind: "accumulate", max: 2 });

    assert.throws(() => capture(history.value), /projection history/);
    history.close();
    assert.equal(encodes, 0);
    selected.store.set(5);
    const prepared = capture(selected.store.value);
    const sent = prepared.seal()!;

    sent.publish();
    sent.notifications.deliver();
    const [row] = prepared.image.scopedStreams!;
    const claim = target.prepareAdoption("room/7");
    const opts = {
      graphs: [client],
      streamBindings: [{ reference: "rooms", binding: target }],
      sources: [{ slot: row!.slot, claim }],
      mappedStateWrites: [],
      reactive: [],
      codec,
    };

    try {
      assert.throws(
        () =>
          prepareRequiredTransferAdoption(prepared.image, {
            ...opts,
            codec: {
              ...codec,
              decodeValue(value) {
                claim.discard();
                return value;
              },
            },
          }),
        /changed|current/,
      );
    } finally {
      claim.discard();
      await claim.retired;
    }

    const retry = target.prepareAdoption("room/7");
    const publication = prepareRequiredTransferAdoption(prepared.image, {
      ...opts,
      sources: [{ slot: row!.slot, claim: retry }],
    });

    assert.throws(() => withoutWrites(() => publication.discard()), /write-forbidden/);
    publication.discard();
    await publication.retired;
    assert.equal(target.prepare(undefined).store.available.get(), false);
    assert.equal(encodes, 1);
  } finally {
    await Promise.all([server.retire(), client.retire()]);
  }
});

test("keeps an adopted Query derivation cold on the first status read and follows its refresh", async () => {
  let calls = 0;
  const next = Promise.withResolvers<number>();
  const query = createQuery<void, number, "stock">({
    name: "stock",
    key: () => "stock",
    fetch: () => (++calls === 1 ? Promise.resolve(7) : next.promise),
  });
  const contract = defineContract({ namespace: "query-status", operations: { query } });
  const server = createGraph({ contract });
  const browser = createGraph({ contract });
  const codec: RequiredTransferCodec = {
    encodeValue(value) {
      if (value === undefined) return { absentRepresentation: true };
      if (typeof value === "number" || typeof value === "string") return value;
      throw new TypeError("Unexpected captured value");
    },
    decodeValue: (value) =>
      value !== null && typeof value === "object" && "absentRepresentation" in value
        ? undefined
        : value,
    encodeFailure: (value) => String(value),
    decodeFailure: (value) => new Error(String(value)),
  };

  try {
    const actual = server.api.query(undefined);

    assert.equal(await actual.ready, 7);
    const summary = computed(() => actual.status.get() + ":" + actual.value.get());

    assert.equal(summary.get(), "ready:7");
    const capture = prepareRequiredTransferCapture({
      graphs: [server],
      codec,
      roots: [{ source: summary, construction: captureReactiveConstruction(summary) }],
    });
    const sent = capture.seal();

    assert.ok(sent);
    sent.publish();
    sent.notifications.deliver();
    const image: EncodedRequiredTransfer = JSON.parse(JSON.stringify(capture.image));
    const claim = preparePassiveTransferClaim<void, number, never>(
      browser,
      browser.api.query,
      undefined,
    );
    let reads = 0;
    const restored = computed(() => {
      reads++;
      return claim.store.status.get() + ":" + claim.store.value.get();
    });
    const mapping = capture.sources.find((row) => row.readable === summary);

    assert.ok(mapping);
    assert.equal(image.callers.length, 1);
    assert.equal(image.stores.length, 1);
    const adoption = prepareRequiredTransferAdoption(image, {
      graphs: [browser],
      codec,
      sources: [...image.stores, ...image.callers].map(({ slot }) => ({ slot, claim })),
      reactive: [
        {
          slot: mapping.slot,
          target: restored,
          construction: captureReactiveConstruction(restored),
        },
      ],
      mappedStateWrites: [],
    });

    assert.throws(() => claim.store.status.get(), /dormant/);
    const received = adoption.seal();

    assert.ok(received);
    received.publish();
    received.notifications.deliver();
    await adoption.retired;
    assert.equal(claim.store.status.get(), "ready");
    assert.equal(claim.store.value.get(), 7);
    assert.equal(restored.get(), "ready:7");
    assert.equal(reads, 0);
    assert.equal(calls, 1);
    const refreshing = claim.store.revalidate();

    assert.equal(restored.get(), "revalidating:7");
    next.resolve(8);
    await refreshing;
    assert.equal(restored.get(), "ready:8");
    assert.equal(calls, 2);
    assert.equal(reads, 2);
  } finally {
    next.resolve(8);
    browser.dispose();
    server.dispose();
  }
});

test("adopts required query caches with local precedence and ordered publication", async () => {
  let fetches = 0;
  const fetch = async () => {
    fetches++;
    return -1;
  };
  const privateQuery = createQuery<void, number, "private">({
    name: "private",
    key: () => "private",
    snapshot: false,
    fetch,
  });
  const transferable = createQuery<void, number, "transferable">({
    name: "transferable",
    key: () => "transferable",
    fetch,
  });
  const contract = defineContract({
    namespace: "image",
    operations: { privateQuery, transferable },
  });
  const server = createGraph({ contract });

  try {
    const actualPrivate = server.api.privateQuery(undefined, { initial: 3 });
    const actualBase = server.api.transferable(undefined, { initial: 8 });
    const serverState = signal(2);

    assert.equal(actualPrivate.available.get(), true);
    assert.equal(queryStoreHasTransferBase(actualPrivate), false);
    assert.equal(queryStoreHasTransferBase(actualBase), true);
    const serverView = computed(
      () =>
        committedNumber(actualPrivate.value) * 5 +
        committedNumber(actualBase.value) +
        serverState.get(),
    );
    const serverStatus = computed(() => actualPrivate.status.get());
    const serverError = computed(() => {
      throw new Error("captured error");
    });
    const serverUndefined = computed(() => undefined);
    const hidden: string[] = [];
    const codec: RequiredTransferCodec = {
      encodeValue(value, witness) {
        if (witness.store) hidden.push(witness.store.key);
        if (value === undefined) return { absentRepresentation: true };
        if (typeof value === "number" || typeof value === "string") return value;
        throw new TypeError("Unexpected captured value");
      },
      encodeFailure(error) {
        assert.ok(error instanceof Error);
        return error.message;
      },
      decodeValue(value) {
        return value !== null && typeof value === "object" && "absentRepresentation" in value
          ? undefined
          : value;
      },
      decodeFailure(message) {
        assert.equal(typeof message, "string");
        return new Error(String(message));
      },
    };

    assert.equal(serverView.get(), 25);
    assert.equal(serverStatus.get(), "ready");
    assert.throws(() => serverError.get(), /captured error/);
    assert.equal(serverUndefined.get(), undefined);
    const captured = prepareRequiredTransferCapture({
      graphs: [server],
      codec,
      roots: [serverView, serverStatus, serverError, serverUndefined].map((source) => ({
        source,
        construction: captureReactiveConstruction<unknown>(source),
      })),
    });
    const captureCut = captured.seal();

    assert.ok(captureCut);
    captureCut.publish();
    captureCut.notifications.deliver();
    assert.deepEqual(hidden, ["transferable"]);
    const image: EncodedRequiredTransfer = JSON.parse(JSON.stringify(captured.image));

    assert.deepEqual(
      image.stores.map(({ key, hasValue }) => [key, hasValue]),
      [
        ["private", false],
        ["transferable", true],
      ],
    );
    const appSource = new Map(
      captured.sources
        .filter((row) => row.store === undefined)
        .map((row) => [row.slot, row.readable]),
    );

    async function receiver(browserWins: boolean) {
      const graph = createGraph({ contract });
      const privateClaim = preparePassiveTransferClaim<void, number, never>(
        graph,
        graph.api.privateQuery,
        undefined,
        {
          initial: 3,
        },
      );
      const browserStore = browserWins
        ? graph.api.transferable(undefined, { initial: 60 })
        : undefined;
      const baseClaim = preparePassiveTransferClaim<void, number, never>(
        graph,
        graph.api.transferable,
        undefined,
      );
      const localState = signal(0);
      const mappedPage = signal("browser-old");
      const page = { root: "old" };
      let evaluations = 0;
      const view = computed(() => {
        evaluations++;
        return (
          committedNumber(privateClaim.store.value) * 5 +
          committedNumber(baseClaim.store.value) +
          localState.get()
        );
      });
      const status = computed(() => privateClaim.store.status.get());
      const error = computed(() => {
        throw new Error("receiver evaluation");
      });
      let undefinedReads = 0;
      const undef = computed(() => {
        undefinedReads++;
        return 2;
      });
      const mappedBySource = new Map<
        Readable<unknown>,
        WritableSignal<unknown> | Computed<unknown>
      >([
        [serverView, view],
        [serverStatus, status],
        [serverState, localState],
        [serverError, error],
        [serverUndefined, undef],
      ]);
      const observations: [number, string][] = [];
      const stop = subscribe(mappedPage, (value) => {
        if (value === "new") observations.push([view.get(), page.root]);
      });

      try {
        if (browserWins) localState.set(9);
        const claims = new Map(
          image.stores.map((row) => [row.slot, row.key === "private" ? privateClaim : baseClaim]),
        );
        const sources: RequiredTransferAdoptionOptions["sources"][number][] = [...claims].map(
          ([slot, claim]) => ({ slot, claim }),
        );

        for (const row of image.callers) {
          const claim = claims.get(row.store);

          assert.ok(claim);
          sources.push({ slot: row.slot, claim });
        }

        const mappings = image.nodes
          .filter((row) => row.kind !== "native")
          .map((row) => {
            const source = appSource.get(row.slot);

            assert.ok(source);
            const target = mappedBySource.get(source);

            assert.ok(target);
            return {
              slot: row.slot,
              target,
              construction: captureReactiveConstruction<unknown>(target),
            };
          });
        const options: RequiredTransferAdoptionOptions = {
          graphs: [graph],
          sources,
          codec,
          reactive: mappings,
          mappedStateWrites: [
            {
              target: mappedPage,
              construction: captureReactiveConstruction(mappedPage),
              value: "new",
            },
          ],
        };
        let unexpectedDecodes = 0;

        assert.throws(
          () =>
            prepareRequiredTransferAdoption(image, {
              ...options,
              reactive: mappings.slice(1),
              codec: {
                ...codec,
                decodeValue() {
                  unexpectedDecodes++;
                },
              },
            }),
          /cache mapping/,
        );
        assert.equal(unexpectedDecodes, 0);
        assert.equal(mappedPage.get(), "browser-old");
        assert.throws(() => privateClaim.store.value.get(), /dormant/);
        assert.throws(
          () =>
            prepareRequiredTransferAdoption(image, {
              ...options,
              codec: {
                ...codec,
                decodeValue(value, witness) {
                  mappedPage.set("browser-old");
                  return codec.decodeValue(value, witness);
                },
              },
            }),
          /receiver changed during codec preparation/,
        );
        assert.equal(mappedPage.get(), "browser-old");
        assert.deepEqual(observations, []);
        const prepared = prepareRequiredTransferAdoption(image, options);
        const cut = prepared.seal();

        assert.ok(cut);
        cut.publish();
        assert.deepEqual(observations, []);
        page.root = "new";
        cut.notifications.deliver();
        await prepared.retired;

        const expected = browserWins ? 84 : 25;

        assert.deepEqual(observations, [[expected, "new"]]);
        assert.equal(view.get(), expected);
        assert.equal(evaluations, browserWins ? 1 : 0);
        assert.equal(status.get(), "ready");
        assert.throws(() => error.get(), /captured error/);
        assert.equal(undef.get(), undefined);
        assert.equal(undefinedReads, 0);
        assert.equal(baseClaim.store.value.get(), browserWins ? 60 : 8);
        if (browserStore !== undefined) assert.equal(browserStore.value.get(), 60);
        assert.deepEqual(Object.keys(snapshot(graph).entries), ["transferable"]);
        privateClaim.store.set(4);
        assert.equal(view.get(), expected + 5);
        assert.equal(evaluations, browserWins ? 2 : 1);
      } finally {
        stop();
        graph.dispose();
      }
    }

    await receiver(false);
    await receiver(true);
    assert.equal(fetches, 0);
  } finally {
    server.dispose();
  }
});

test("a delivered passive Query scope joins its original provider without closing a sibling", async () => {
  const held = Promise.withResolvers<number>();
  const started = Promise.withResolvers<void>();
  const scopedInput = { key: "held" };
  const scopedHeld = Promise.withResolvers<number>();
  let scopedKeys = 0;
  const calls: string[] = [];
  const query = createQuery<{ key: string }, number, string>({
    name: "passive-provider-scope",
    snapshot: true,
    key(input) {
      if (input === scopedInput) scopedKeys++;
      return input.key;
    },
    fetch(input) {
      calls.push(input.key);

      if (input.key === "held") {
        if (input === scopedInput) return scopedHeld.promise;
        started.resolve();
        return held.promise;
      }

      return Promise.resolve(7);
    },
  });
  const contract = defineContract({ namespace: "passive-provider-scope", operations: { query } });
  const server = createGraph({ contract });
  const receiver = createGraph({ contract });
  const codec: RequiredTransferCodec = {
    encodeValue(value) {
      if (value === undefined) return { absentRepresentation: true };
      if (typeof value === "number" || typeof value === "string") return value;
      throw new TypeError("Unexpected captured value");
    },
    decodeValue: (value) =>
      value !== null && typeof value === "object" && "absentRepresentation" in value
        ? undefined
        : value,
    encodeFailure: (value) => String(value),
    decodeFailure: (value) => new Error(String(value)),
  };
  const input = { key: "held" };
  const scope = preparePassiveQueryProviderCall(receiver, receiver.api.query, input);
  let retired = false;
  const retiredOutcome = scope.retired.then(() => {
    retired = true;
  });

  try {
    const source = server.api.query({ key: "held" }, { initial: 1 });
    const sourceView = computed(() => source.value.get());
    const sourceStatus = computed(() => source.status.get());

    assert.equal(sourceView.get(), 1);
    assert.equal(sourceStatus.get(), "ready");
    const capture = prepareRequiredTransferCapture({
      graphs: [server],
      codec,
      roots: [sourceView, sourceStatus].map((readable) => ({
        source: readable,
        construction: captureReactiveConstruction<unknown>(readable),
      })),
    });
    const captureCut = capture.seal();

    assert.ok(captureCut);
    captureCut.publish();
    captureCut.notifications.deliver();
    const image: EncodedRequiredTransfer = JSON.parse(JSON.stringify(capture.image));

    assert.deepEqual(
      image.stores.map(({ key }) => key),
      ["held"],
    );
    assert.equal(image.callers.length, 1);

    function stage(claim: PassiveTransferClaim<number>, targetGraph = receiver) {
      const sources: RequiredTransferAdoptionOptions["sources"][number][] = [
        ...image.stores.map(({ slot }) => ({ slot, claim })),
        ...image.callers.map(({ slot }) => ({ slot, claim })),
      ];
      const view = computed(() => claim.store.value.get());
      const status = computed(() => claim.store.status.get());
      const targets = new Map<Readable<unknown>, Computed<unknown>>([
        [sourceView, view],
        [sourceStatus, status],
      ]);
      const reactive = capture.sources.flatMap(({ slot, readable, store }) => {
        if (store !== undefined) return [];

        const target = targets.get(readable);

        assert.ok(target);
        return [{ slot, target, construction: captureReactiveConstruction(target) }];
      });

      assert.equal(reactive.length, 2);
      return prepareRequiredTransferAdoption(image, {
        graphs: [targetGraph],
        sources,
        codec,
        reactive,
        mappedStateWrites: [],
      });
    }

    const revokedClaim = preparePassiveTransferClaim(
      receiver,
      receiver.api.query,
      input,
      undefined,
      {
        scopedProvider: true,
      },
    );
    const revoked = revokedClaim.provider;

    try {
      const refused = stage(revokedClaim).seal();

      assert.ok(refused);
      revoked.close();
      assert.throws(() => refused.publish(), /retired before passive publication/);
      assert.deepEqual(Object.keys(snapshot(receiver).entries), []);
      assert.deepEqual(calls, []);
    } finally {
      revokedClaim.discard();
      revoked.close();
      await revokedClaim.retired;
      await revoked.retired;
    }

    const collision = createGraph({ contract });
    const cold = preparePassiveTransferClaim(collision, collision.api.query, input, undefined, {
      scopedProvider: true,
    });
    let liveIdentity: object | undefined;
    const liveCaller = prepareQueryProviderCall(
      collision.api.query,
      [input, { initial: 2 }],
      [],
      undefined,
      (identity) => {
        liveIdentity = identity;
      },
    );

    try {
      const plan = stage(cold, collision);
      const live = liveCaller.acquire();

      assert.ok(liveIdentity);
      assert.notEqual(cold.storeIdentity, liveIdentity);
      assert.equal(plan.seal(), undefined);
      plan.discard();
      await Promise.all([plan.retired, cold.provider.retired]);
      assert.equal(live.value.get(), 2);
    } finally {
      cold.discard();
      liveCaller.close();
      await Promise.all([cold.retired, cold.provider.retired, liveCaller.retired]);
      collision.dispose();
    }

    const other = createGraph({ contract });
    const transfer = { scopedProvider: true, policies: [] } as const;
    const local = preparePassiveTransferClaim(
      other,
      other.api.query,
      scopedInput,
      undefined,
      transfer,
    );
    const peer = preparePassiveTransferClaim(other, other.api.query, input, undefined, {
      scopedProvider: true,
    });
    const sibling = prepareQueryProviderCall(other.api.query, [input], [], undefined, (identity) =>
      assert.equal(identity, local.storeIdentity),
    );
    let providerDone = false;

    try {
      assert.equal(local.storeIdentity, peer.storeIdentity);
      assert.notEqual(local.storeIdentity, revokedClaim.storeIdentity);
      assert.throws(() => local.store.value.get(), /dormant/);
      peer.discard();
      await Promise.all([peer.retired, peer.provider.retired]);

      const adoption = stage(local, other);
      const cut = adoption.seal();

      assert.ok(cut);
      cut.publish();
      cut.notifications.deliver();
      await Promise.all([adoption.retired, local.retired]);
      const delivered = queryStoreLifetime(local.store);
      const live = sibling.acquire();

      assert.equal(delivered.isCurrent(), true);
      assert.equal(queryStoreLifetime(live).isCurrent(), true);
      assert.notEqual(local.store.value, live.value);
      assert.equal(local.store.value.get(), 1);
      assert.equal(live.value.get(), 1);
      assert.deepEqual(calls, []);
      const refresh = local.store.revalidate();

      assert.equal(scopedKeys, 1);
      assert.deepEqual(calls, ["held"]);
      assert.equal(local.store.status.get(), "revalidating");
      const closedWait = assert.rejects(local.store.ready, { name: "AbortError" });
      const siblingWait = live.ready;

      local.provider.close();
      local.provider.close();
      void local.provider.retired.then(() => {
        providerDone = true;
      });
      await closedWait;
      assert.equal(providerDone, false);
      assert.throws(() => local.store.revalidate(), /caller has retired/);
      assert.equal(live.value.get(), 1);
      assert.deepEqual(calls, ["held"]);
      scopedHeld.resolve(9);
      await Promise.all([refresh, local.provider.retired]);
      assert.equal(await siblingWait, 9);
      assert.equal(providerDone, true);
      assert.equal(live.value.get(), 9);
      assert.equal(local.store.value.get(), 9);
      assert.equal(delivered.isCurrent(), true);
    } finally {
      scopedHeld.resolve(9);
      sibling.close();
      peer.discard();
      local.discard();
      local.provider.close();
      other.dispose();
    }

    const claim = scope.acquire();

    assert.throws(() => scope.prepareRecovery(() => {}), /original delivered passive claim/);
    const adoption = stage(claim);
    const cut = adoption.seal();

    assert.ok(cut);
    cut.publish();
    cut.notifications.deliver();
    await adoption.retired;
    await claim.retired;
    assert.equal(retired, false);
    assert.equal(claim.store.value.get(), source.value.get());

    input.key = "redirected";
    const redirected = scope.prepareRecovery(() => {});

    assert.throws(() => redirected.acquire(), /changed the authenticated passive Store/);
    await redirected.retired;
    assert.deepEqual(calls, ["held"]);
    input.key = "held";
    const recovered = scope.prepareRecovery(() => {});
    const recoveredStore = recovered.acquire();

    assert.equal(recoveredStore.key, claim.store.key);
    assert.equal(recoveredStore.value.get(), claim.store.value.get());
    recovered.close();
    await recovered.retired;

    const refresh = claim.store.revalidate();

    await started.promise;
    scope.close();
    await Promise.resolve();
    assert.equal(retired, false);
    assert.equal(await receiver.api.query({ key: "sibling" }).ready, 7);
    assert.deepEqual(calls, ["held", "held", "sibling"]);
    assert.equal(retired, false);
    held.resolve(9);
    await refresh;
    await retiredOutcome;
    assert.equal(retired, true);
    assert.deepEqual(calls, ["held", "held", "sibling"]);
  } finally {
    held.resolve(9);
    scope.close();
    await retiredOutcome;
    receiver.dispose();
    server.dispose();
  }
});

test.each(["before expiry", "during stale notification", "with only a status observer"] as const)(
  "keeps the surviving Query's deadline when a shorter restored caller closes %s",
  async (phase) => {
    jest.useFakeTimers();
    jest.setSystemTime(0);
    const calls: string[] = [];
    const response = Promise.withResolvers<number>();
    const query = createQuery<string, number, "shared">({
      name: "shared",
      key: () => "shared",
      snapshot: true,
      fetch(input) {
        calls.push(input);
        return response.promise;
      },
    });
    const contract = defineContract({ namespace: "restored-windows", operations: { query } });
    const server = createGraph({ contract });
    const client = createGraph({ contract });
    const codec: RequiredTransferCodec = {
      encodeValue(value) {
        if (typeof value !== "number") throw new TypeError("Expected the captured Query value");
        return value;
      },
      decodeValue: (value) => value,
      encodeFailure: (error) => String(error),
      decodeFailure: (error) => new Error(String(error)),
    };
    const stops: Array<() => void> = [];

    try {
      const long = server.api.query("long", { initial: 1, revalidateAfterMs: 50 });
      const short = server.api.query("short", { revalidateAfterMs: 10 });

      assert.equal(long.status.get(), "ready");
      assert.equal(short.status.get(), "ready");
      const capture = prepareRequiredTransferCapture({
        graphs: [server],
        codec,
        roots: [long.status, short.status].map((source) => ({
          source,
          construction: captureReactiveConstruction(source),
        })),
      });
      const captured = capture.seal();

      assert.ok(captured);
      captured.publish();
      captured.notifications.deliver();
      const image: EncodedRequiredTransfer = JSON.parse(JSON.stringify(capture.image));

      assert.equal(image.stores.length, 1);
      assert.equal(image.callers.length, 2);
      server.dispose();

      const claim = (input: string, revalidateAfterMs: number) =>
        preparePassiveTransferClaim(
          client,
          client.api.query,
          input,
          { revalidateAfterMs },
          { scopedProvider: true },
        );
      const survivor = claim("long", 50);
      const closing = claim("short", 10);

      try {
        assert.equal(survivor.storeIdentity, closing.storeIdentity);
        const adoption = prepareRequiredTransferAdoption(image, {
          graphs: [client],
          sources: image.callers.map(({ slot, window }) => {
            assert.equal(window.kind, "finite");
            assert.ok(window.milliseconds === 50 || window.milliseconds === 10);
            return { slot, claim: window.milliseconds === 50 ? survivor : closing };
          }),
          codec,
          reactive: [],
          mappedStateWrites: [],
        });
        const cut = adoption.seal();

        assert.ok(cut);
        cut.publish();
        cut.notifications.deliver();
        await Promise.all([adoption.retired, survivor.retired, closing.retired]);
        const values: Array<number | undefined> = [];
        let closedOnStale = false;

        const statuses: string[] = [];
        const idle = phase === "with only a status observer";

        if (idle) stops.push(subscribe(survivor.store.status, (status) => statuses.push(status)));
        else stops.push(subscribe(survivor.store.value, (value) => values.push(value)));

        stops.push(
          subscribe(closing.store.status, (status) => {
            if (status === "stale" && phase === "during stale notification") {
              closedOnStale = true;
              closing.provider.close();
            }
          }),
        );

        if (idle) assert.deepEqual(statuses, ["ready"]);
        else assert.deepEqual(values, [1]);

        jest.advanceTimersByTime(5);
        if (phase !== "during stale notification") closing.provider.close();
        jest.advanceTimersByTime(5);
        assert.equal(closedOnStale, phase === "during stale notification");
        assert.deepEqual(calls, []);
        assert.equal(survivor.store.status.get(), "ready");
        await closing.provider.retired;
        jest.advanceTimersByTime(39);
        assert.deepEqual(calls, []);
        jest.advanceTimersByTime(1);

        if (idle) {
          assert.deepEqual(calls, []);
          assert.deepEqual(statuses, ["ready", "stale"]);
          return;
        }

        assert.deepEqual(calls, ["long"]);
        assert.equal(survivor.store.status.get(), "revalidating");
        response.resolve(2);
        assert.equal(await survivor.store.ready, 2);
        assert.deepEqual(values, [1, 2]);
      } finally {
        for (const stop of stops) stop();
        closing.discard();
        survivor.discard();
        closing.provider.close();
        survivor.provider.close();
        response.resolve(2);
        await Promise.all([closing.provider.retired, survivor.provider.retired]);
      }
    } finally {
      response.resolve(2);
      client.dispose();
      server.dispose();
      jest.clearAllTimers();
      jest.useRealTimers();
    }
  },
);
