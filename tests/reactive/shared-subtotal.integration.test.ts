import { expect, it } from "bun:test";
import {
  captureReactiveConstruction,
  computed,
  createGraph,
  createQuery,
  defineContract,
  preparePassiveTransferClaim,
  prepareRequiredTransferAdoption,
  prepareRequiredTransferCapture,
  Signal,
  signal,
  type ClosedEncodedValue,
  type Readable,
  type RequiredTransferCodec,
} from "../../src/index.ts";

const requiredTransferCodec: RequiredTransferCodec = {
  encodeValue: (value) => value as ClosedEncodedValue,
  encodeFailure: String,
  decodeValue: (value) => value,
  decodeFailure: (failure) => new Error(String(failure)),
};

it("invalidates adopted siblings only through the inputs each one shares", async () => {
  const codec: RequiredTransferCodec = {
    encodeValue: (value) => value as ClosedEncodedValue,
    encodeFailure: String,
    decodeValue: (value) => value,
    decodeFailure: (failure) => new Error(String(failure)),
  };

  function make() {
    let runs = 0;
    const amount = new Signal.State(5);
    const subtotal = new Signal.Computed(() => amount.get() * 2);
    const first = new Signal.Computed(() => {
      runs += 1;
      return subtotal.get() + 1;
    });
    const second = new Signal.Computed(() => {
      runs += 1;
      return subtotal.get() + 2;
    });
    const other = new Signal.State(20);
    const independent = new Signal.Computed(() => {
      runs += 1;
      return other.get() + 3;
    });
    const rate = new Signal.State(2);
    const quote = (factor: Signal.State<number>, fee: number) =>
      new Signal.Computed(() => {
        runs += 1;
        return subtotal.get() * factor.get() + fee;
      });
    const quotes = [quote(rate, 1), quote(rate, 2), quote(other, 3)];

    return {
      amount,
      other,
      rate,
      quotes,
      roots: [first, second, independent, ...quotes, subtotal, amount, other, rate],
      runs: () => runs,
    };
  }

  const server = make();

  const initial = [11, 12, 23, 21, 22, 203, 10, 5, 20, 2];

  expect(server.roots.map((row) => row.get())).toStrictEqual(initial);
  const capture = prepareRequiredTransferCapture({
    graphs: [],
    roots: server.roots.map((source) => ({
      source,
      construction: captureReactiveConstruction(source),
    })),
    codec,
  });
  const seal = capture.seal();

  if (!seal) throw new Error("Capture did not seal");
  seal.publish();
  seal.notifications.deliver();
  await capture.retired;
  const image = capture.image;
  const browser = make();
  const options = {
    graphs: [],
    sources: [],
    mappedStateWrites: [],
    reactive: browser.roots.map((target, index) => ({
      slot: image.roots[index]!,
      target,
      construction: captureReactiveConstruction(target),
    })),
    codec,
  };
  const plan = prepareRequiredTransferAdoption(image, options);
  const commit = plan.seal();

  if (!commit) throw new Error("Adoption did not seal");
  commit.publish();
  commit.notifications.deliver();
  await plan.retired;
  expect(browser.roots.map((row) => row.get())).toStrictEqual(initial);
  expect(browser.runs()).toBe(0);

  browser.other.set(30);
  expect(browser.roots[2]!.get()).toBe(33);
  expect(browser.quotes.map((row) => row.get())).toStrictEqual([21, 22, 303]);
  expect(browser.runs()).toBe(2);
  browser.rate.set(3);
  expect(browser.quotes.map((row) => row.get())).toStrictEqual([31, 32, 303]);
  expect(browser.runs()).toBe(4);
  browser.amount.set(6);
  expect(browser.roots.map((row) => row.get())).toStrictEqual([
    13, 14, 33, 37, 38, 363, 12, 6, 30, 3,
  ]);
  expect(browser.runs()).toBe(9);
});

it("invalidates only the adopted siblings owned by a disposed query graph", async () => {
  const query = createQuery({
    name: "required.siblings",
    key: (input: number) => String(input),
    fetch: (input) => Promise.resolve(input),
    snapshot: true,
  });
  const contract = defineContract({ namespace: "siblings", operations: { query } });
  const senders = [createGraph({ contract }), createGraph({ contract })] as const;
  const receivers = [createGraph({ contract }), createGraph({ contract })] as const;

  function siblings(left: Readable<number | undefined>, right: Readable<number | undefined>) {
    const runs = [0, 0, 0, 0];
    const weight = signal(1);
    const roots = [left, left, right, right].map((value, index) =>
      computed(() => {
        runs[index]! += 1;
        return weight.get() * (value.get() ?? 0) + index;
      }),
    );

    return { roots, runs, weight };
  }

  async function publish(plan: ReturnType<typeof prepareRequiredTransferAdoption>) {
    const commit = plan.seal();

    if (commit === undefined) {
      plan.discard();
      await plan.retired;
      throw new Error("Sibling transfer did not seal");
    }

    commit.publish();
    commit.notifications.deliver();
    await plan.retired;
  }

  try {
    const left = senders[0].api.query(5);
    const right = senders[1].api.query(8);

    await Promise.all([left.ready, right.ready]);
    const server = siblings(left.value, right.value);

    expect(server.roots.map((row) => row.get())).toStrictEqual([5, 6, 10, 11]);
    const capture = prepareRequiredTransferCapture({
      graphs: senders,
      roots: [...server.roots, server.weight].map((source) => ({
        source,
        construction: captureReactiveConstruction(source),
      })),
      codec: requiredTransferCodec,
    });

    await publish(capture);
    const image = capture.image;
    const claims = receivers.map((graph, index) =>
      preparePassiveTransferClaim(graph, graph.api.query, index === 0 ? 5 : 8),
    );
    const client = siblings(claims[0]!.store.value, claims[1]!.store.value);

    await publish(
      prepareRequiredTransferAdoption(image, {
        graphs: receivers,
        sources: image.stores.map((row) => ({ slot: row.slot, claim: claims[row.graph]! })),
        reactive: [...client.roots, client.weight].map((target, index) => ({
          slot: image.roots[index]!,
          target,
          construction: captureReactiveConstruction(target),
        })),
        codec: requiredTransferCodec,
        mappedStateWrites: [],
      }),
    );
    expect(client.roots.map((row) => row.get())).toStrictEqual([5, 6, 10, 11]);
    expect(client.runs).toStrictEqual([0, 0, 0, 0]);

    receivers[0].dispose();
    await receivers[0].retire();
    expect(receivers[0].active).toBe(false);
    expect(receivers[1].active).toBe(true);
    expect(() => client.roots[0]!.get()).toThrow("disposed");
    expect(() => client.roots[1]!.get()).toThrow("disposed");
    expect(client.roots.slice(2).map((row) => row.get())).toStrictEqual([10, 11]);
    expect(client.runs).toStrictEqual([1, 1, 0, 0]);
    client.weight.set(2);
    expect(client.roots.slice(2).map((row) => row.get())).toStrictEqual([18, 19]);
    expect(client.runs).toStrictEqual([1, 1, 1, 1]);
  } finally {
    for (const graph of [...senders, ...receivers]) graph.dispose();
  }
});

it("checks the adopted amount of each row before its shared subtotal", async () => {
  function ledger(initial: number) {
    const amounts = [signal(initial), signal(initial * 2), signal(initial * 3)];
    const subtotal = computed(() => amounts[2]!.get() + 1);
    const runs = [0, 0, 0];
    const rows = amounts.map((amount, index) =>
      computed(() => {
        runs[index]! += 1;
        return amount.get() / subtotal.get();
      }),
    );

    return {
      amounts,
      runs,
      roots: [...rows, subtotal, ...amounts],
      read: () => rows.map((row) => row.get()),
    };
  }

  const source = ledger(1);
  const target = ledger(0);

  expect(source.read()).toStrictEqual([0.25, 0.5, 0.75]);
  const capture = prepareRequiredTransferCapture({
    graphs: [],
    roots: source.roots.map((source) => ({
      source,
      construction: captureReactiveConstruction(source),
    })),
    codec: requiredTransferCodec,
  });
  const sealed = capture.seal()!;

  sealed.publish();
  sealed.notifications.deliver();
  await capture.retired;
  const plan = prepareRequiredTransferAdoption(capture.image, {
    graphs: [],
    sources: [],
    reactive: target.roots.map((target, index) => ({
      slot: capture.image.roots[index]!,
      target,
      construction: captureReactiveConstruction(target),
    })),
    codec: requiredTransferCodec,
    mappedStateWrites: [],
  });
  const commit = plan.seal()!;
  const amountLabel = computed(() => target.amounts[2]!.get().toString());
  const heading = computed(() => "Source " + amountLabel.get());

  expect([heading.get(), heading.get(), heading.get()]).toStrictEqual([
    "Source 0",
    "Source 0",
    "Source 0",
  ]);
  commit.publish();
  expect(heading.get()).toBe("Source 3");
  commit.notifications.deliver();
  await plan.retired;
  expect(target.read()).toStrictEqual([0.25, 0.5, 0.75]);
  expect(target.runs).toStrictEqual([0, 0, 0]);
  target.amounts[1]!.set(4);
  expect(target.read()).toStrictEqual([0.25, 1, 0.75]);
  expect(target.runs).toStrictEqual([0, 1, 0]);
  target.amounts[0]!.set(2);
  expect(target.read()).toStrictEqual([0.5, 1, 0.75]);
  expect(target.runs).toStrictEqual([1, 1, 0]);
  target.amounts[2]!.set(7);
  expect(target.read()).toStrictEqual([0.25, 0.5, 0.875]);
  expect(target.runs).toStrictEqual([2, 2, 1]);
});

it("restores a reversed ledger with a shared trailing subtotal across 3000 rows", async () => {
  function ledger(initial: boolean) {
    const amounts = Array.from({ length: 3000 }, (_, index) => signal(initial ? index + 1 : 0));
    const rate = signal(initial ? 2 : 0);
    const subtotal = computed(() => rate.get() * 10);
    const runs = Array<number>(3000).fill(0);
    const rows = amounts.map((amount, index) =>
      computed(() => {
        runs[index]! += 1;
        if (index % 2 === 0) return subtotal.get() + amount.get();
        return amount.get() + subtotal.get();
      }),
    );
    const roots = rows
      .toReversed()
      .flatMap<Readable<number>>((row, index) => [row, amounts[index]!]);

    roots.splice(1500, 0, rate, subtotal);

    return { amounts, rate, rows, roots, runs };
  }

  const source = ledger(true);
  const target = ledger(false);
  const expected = source.rows.map((row) => row.get());

  expect(expected).toStrictEqual(Array.from({ length: 3000 }, (_, index) => index + 21));
  const capture = prepareRequiredTransferCapture({
    graphs: [],
    roots: source.roots.map((source) => ({
      source,
      construction: captureReactiveConstruction(source),
    })),
    codec: requiredTransferCodec,
  });
  const sealed = capture.seal();

  if (!sealed) throw new Error("Capture did not seal");
  sealed.publish();
  sealed.notifications.deliver();
  await capture.retired;

  const plan = prepareRequiredTransferAdoption(capture.image, {
    graphs: [],
    sources: [],
    reactive: target.roots.map((target, index) => ({
      slot: capture.image.roots[index]!,
      target,
      construction: captureReactiveConstruction(target),
    })),
    codec: requiredTransferCodec,
    mappedStateWrites: [],
  });
  const commit = plan.seal();

  if (!commit) throw new Error("Adoption did not seal");
  commit.publish();
  commit.notifications.deliver();
  await plan.retired;

  expect(target.rows.map((row) => row.get())).toStrictEqual(expected);
  expect(target.runs).toStrictEqual(Array<number>(3000).fill(0));
  target.amounts[1500]!.set(9000);
  const edited = expected.slice();

  edited[1500] = 9020;
  expect(target.rows.map((row) => row.get())).toStrictEqual(edited);
  expect(target.runs).toStrictEqual(Array.from({ length: 3000 }, (_, index) => +(index === 1500)));
  target.rate.set(3);
  expect(target.rows.map((row) => row.get())).toStrictEqual(edited.map((value) => value + 10));
  expect(target.runs).toStrictEqual(
    Array.from({ length: 3000 }, (_, index) => 1 + +(index === 1500)),
  );
});
