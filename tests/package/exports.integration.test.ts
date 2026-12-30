import { expect, test } from "bun:test";

interface PackageManifest {
  readonly name: string;
  readonly dependencies?: Readonly<Record<string, string>>;
  readonly exports?: Readonly<
    Record<
      string,
      {
        readonly types?: string;
        readonly import?: string;
        readonly default?: string;
      }
    >
  >;
}

test("the published entry point resolves to the built ESM artifact", async () => {
  const manifest = (await Bun.file(
    new URL("../../package.json", import.meta.url),
  ).json()) as PackageManifest;
  const entry = manifest.exports?.["."];

  expect(manifest.name).toBe("aeolia");
  expect(manifest.dependencies ?? {}).toEqual({});
  expect(entry).toEqual({
    types: "./dist/index.d.ts",
    import: "./dist/index.js",
    default: "./dist/index.js",
  });

  for (const entry of Object.values(manifest.exports ?? {})) {
    for (const path of [entry.import, entry.types]) {
      expect(path).toBeDefined();
      expect(await Bun.file(new URL(`../../${path}`, import.meta.url)).exists()).toBe(true);
    }
  }

  const packageName = manifest.name;
  const publicApi = await import(packageName);

  expect(Object.keys(publicApi).sort()).toEqual([
    "AEOLIA_TAGGED_ENCODING",
    "Fault",
    "Signal",
    "acknowledgePositionedFold",
    "adopt",
    "affects",
    "afterPropagation",
    "callQueryWithProgress",
    "capturePositionedStore",
    "captureReactiveConstruction",
    "computed",
    "createGraph",
    "createMutation",
    "createObserver",
    "createPositionedStream",
    "createQuery",
    "createStore",
    "createStream",
    "defineContract",
    "isPositionedStoreCheckpointCurrent",
    "normalizeOperationArguments",
    "observeQueryCommits",
    "observeQueryProgress",
    "onFault",
    "positionedFoldReceipt",
    "preparePassiveTransferClaim",
    "preparePositionedStoreRestore",
    "prepareRequiredTransferAdoption",
    "prepareRequiredTransferCapture",
    "project",
    "queryOptions",
    "queryStoreLifetime",
    "readableBrand",
    "signal",
    "snapshot",
    "storeKey",
    "subscribe",
    "watch",
    "withoutWrites",
  ]);

  const state = new publicApi.Signal.State(2);
  const doubled = new publicApi.Signal.Computed(() => state.get() * 2);

  expect(doubled.get()).toBe(4);

  for (const [subpath, names, subpathOnlyNames] of [
    [
      "contract",
      [
        "acknowledgePositionedFold",
        "affects",
        "callQueryWithProgress",
        "capturePositionedStore",
        "createGraph",
        "createMutation",
        "createPositionedStream",
        "createQuery",
        "createStore",
        "createStream",
        "defineContract",
        "isPositionedStoreCheckpointCurrent",
        "project",
        "normalizeOperationArguments",
        "observeQueryCommits",
        "observeQueryProgress",
        "positionedFoldReceipt",
        "preparePositionedStoreRestore",
        "queryOptions",
        "queryStoreLifetime",
        "storeKey",
      ],
      [
        "createStreamScope",
        "observePositionedStoreCaptureState",
        "prepareQueryProviderCall",
        "publishObservedQueryValue",
        "predictionEditReceipt",
        "prepareMutationPrediction",
        "prepareQueryPrediction",
        "querySuccessToken",
        "refreshPreparedQuery",
        "trackQuerySuccess",
      ],
    ],
  ] as const) {
    const subsystem = await import(`${packageName}/${subpath}`);

    expect(Object.keys(subsystem).sort()).toEqual([...names, ...subpathOnlyNames].sort());
    for (const name of names) expect(subsystem[name]).toBe(publicApi[name]);

    for (const name of subpathOnlyNames) {
      expect(typeof subsystem[name]).toBe("function");
      expect(Object.hasOwn(publicApi, name)).toBe(false);
    }
  }

  const reactivePackageName = `${packageName}/reactive`;
  const reactivePackage = await import(reactivePackageName);

  expect(Object.keys(reactivePackage).sort()).toEqual([
    "Signal",
    "afterPropagation",
    "batch",
    "computed",
    "createObserver",
    "readableBrand",
    "signal",
    "subscribe",
    "watch",
    "withoutWrites",
  ]);
  expect(reactivePackage.Signal).toBe(publicApi.Signal);
  expect(reactivePackage.signal).toBe(publicApi.signal);
  expect(reactivePackage.subscribe).not.toBe(publicApi.subscribe);
  expect(reactivePackage.readableBrand).toBe(publicApi.readableBrand);
  const factoryState = reactivePackage.signal(3);

  expect(publicApi.Signal.isState(factoryState)).toBe(true);
  const mixed = new publicApi.Signal.Computed(() => factoryState.get() + state.get());
  let notifications = 0;
  const stop = reactivePackage.watch(mixed, () => {
    notifications += 1;
  });

  factoryState.set(4);
  expect(notifications).toBe(1);
  expect(mixed.get()).toBe(6);
  expect(publicApi.Signal.subtle.introspectSources(mixed)).toEqual([factoryState, state]);
  stop();

  const values: number[] = [];
  const stopValues = reactivePackage.subscribe(mixed, (value: number) => values.push(value));

  state.set(3);
  expect(values).toEqual([6, 7]);
  reactivePackage.batch(() => {
    state.set(4);
    factoryState.set(5);
    expect(values).toEqual([6, 7]);
  });
  expect(values).toEqual([6, 7, 9]);
  stopValues();
});

test("bundled public functions and classes retain their runtime names", async () => {
  const packageName = "aeolia";
  const publicApi = await import(packageName);

  for (const name of ["signal", "computed", "Fault", "createGraph", "createQuery"]) {
    expect(publicApi[name].name).toBe(name);
  }
});

test("built argument normalization exposes effective caller options without consuming input", async () => {
  const { normalizeOperationArguments, queryOptions } = await import("aeolia");
  const input = { abortSignal: "authored filter" };
  const direct = normalizeOperationArguments("mutation", input);

  expect(direct.input).toBe(input);
  expect(direct.options).toBeUndefined();

  const caller = new AbortController();
  const override = new AbortController();
  const branded = queryOptions({ abortSignal: caller.signal });
  const call = normalizeOperationArguments("mutation", branded, { abortSignal: override.signal });

  expect(call.input).toBeUndefined();
  expect(call.options).toMatchObject({ abortSignal: override.signal });

  const expired = new Error("adapter owner expired");
  let authorityExpired = false;
  let laterReads = 0;

  expect(() =>
    normalizeOperationArguments(
      "query",
      queryOptions({ initial: 1 }),
      {
        get initial() {
          authorityExpired = true;

          return 2;
        },
        get revalidateAfterMs() {
          laterReads++;

          return 5_000;
        },
      },
      () => {
        if (authorityExpired) throw expired;
      },
    ),
  ).toThrow(expired);
  expect(laterReads).toBe(0);
});
