import { expect, it } from "bun:test";
import {
  bindOperation,
  callQueryWithProgress,
  createBindingContext,
  createGraph,
  createMutation,
  createQuery,
  defineContract,
  queryOptions,
} from "../../src/contract/index.ts";

it("passes option-shaped input to raw and bound operations including progress calls", async () => {
  const seen: unknown[] = [];
  const query = createQuery<{ initial: number }, number, string>({
    name: "input-query",
    key: (input) => String(input?.initial),
    fetch: (input) => {
      seen.push(input);
      return Promise.resolve(input.initial);
    },
  });
  const mutation = createMutation({
    name: "input-mutation",
    affects: [],
    run: (input: { optimistic: string }) => {
      seen.push(input);
      return Promise.resolve(input.optimistic);
    },
  });
  const graph = createGraph({
    contract: defineContract({ namespace: "option-input", operations: { query, mutation } }),
  });
  const context = createBindingContext(graph);
  const boundQuery = bindOperation(graph, query, { context, profile: {}, fetch: query.fetch });
  const boundMutation = bindOperation(graph, mutation, {
    context,
    profile: {},
    run: mutation.run,
    effects: [],
  });

  try {
    const a = { initial: 1 },
      b = { initial: 2 },
      c = { initial: 3 },
      d = { initial: 4 };

    expect(await graph.api.query(a).ready).toBe(1);
    expect(await boundQuery.member(b).ready).toBe(2);
    expect(await callQueryWithProgress(graph.api.query, [c], []).ready).toBe(3);
    expect(await callQueryWithProgress(boundQuery.member, [d], []).ready).toBe(4);
    const e = { optimistic: "raw" },
      f = { optimistic: "bound" };

    expect(await graph.api.mutation(e)).toBe("raw");
    expect(await boundMutation.member(f)).toBe("bound");
    expect(seen).toEqual([a, b, c, d, e, f]);
  } finally {
    graph.dispose();
  }
});

it("accepts branded options and explicit undefined options", () => {
  const query = createQuery<void, number, string>({
    name: "inputless",
    key: () => "one",
    fetch: () => Promise.resolve(3),
  });
  const graph = createGraph({
    contract: defineContract({ namespace: "option-controls", operations: { query } }),
  });

  try {
    expect(graph.api.query(queryOptions({ initial: 1 }), { initial: 2 }).value.get()).toBe(2);
    graph.dispose();
    const other = createGraph({
      contract: defineContract({ namespace: "option-controls-2", operations: { query } }),
    });

    try {
      expect(other.api.query(undefined, { initial: 4 }).value.get()).toBe(4);
    } finally {
      other.dispose();
    }
  } finally {
    graph.dispose();
  }
});
