import assert from "node:assert/strict";
import { test } from "bun:test";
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
