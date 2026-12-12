import assert from "node:assert/strict";
import { test } from "bun:test";
import { prepareQueryProviderCall } from "../../src/contract/index.ts";
import { preparePassiveQueryProviderCall } from "../../src/contract/passive-query.ts";
import { queryStoreHasTransferBase } from "../../src/contract/query.ts";
import {
  captureReactiveConstruction,
  computed,
  createGraph,
  createQuery,
  defineContract,
  preparePassiveTransferClaim,
  prepareRequiredTransferAdoption,
  prepareRequiredTransferCapture,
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
      const live = sibling.acquire();

      assert.equal(live.value.get(), 1);
      assert.deepEqual(calls, []);
      const refresh = local.store.revalidate();

      assert.equal(scopedKeys, 1);
      assert.deepEqual(calls, ["held"]);
      local.provider.close();
      local.provider.close();
      void local.provider.retired.then(() => {
        providerDone = true;
      });
      await Promise.resolve();
      assert.equal(providerDone, false);
      assert.throws(() => local.store.revalidate(), /caller has retired/);
      assert.equal(live.value.get(), 1);
      assert.deepEqual(calls, ["held"]);
      scopedHeld.resolve(9);
      await Promise.all([refresh, local.provider.retired]);
      assert.equal(providerDone, true);
      assert.equal(live.value.get(), 9);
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
