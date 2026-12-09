import type { MutationOptions, StoreOptions } from "./types.ts";
import { isStoreOptions } from "./types.ts";
import { isObject } from "../utils.ts";
import { queryOptionsBrand } from "./symbols.ts";

type SupportedOptions = StoreOptions<any> | MutationOptions;

/**
 * Mark query or mutation options for use in the first argument position when
 * the operation has no input.
 *
 * The returned object is a frozen shallow copy with the same option fields and
 * a private Aeolia brand. Use this helper to pass options as the sole argument.
 * Unbranded objects in that position are operation input.
 * For an inputless query or mutation, a second options argument may override
 * matching fields in the branded object. The helper does not validate
 * operation-specific option values; the graph validates them when called.
 *
 * @param options - Store options for a query or invocation options for a mutation.
 * @returns A shallow-frozen, readonly copy with a private brand used by graph
 * members.
 * @throws A `TypeError` when `options` is not a non-array object.
 */
export function queryOptions<T extends SupportedOptions>(
  options: T,
): Readonly<T> & {
  readonly [queryOptionsBrand]: true;
} {
  if (!isObject(options) || typeof options === "function" || Array.isArray(options))
    throw new TypeError("queryOptions expects an options object.");

  return Object.freeze({ ...options, [queryOptionsBrand]: true }) as Readonly<T> & {
    readonly [queryOptionsBrand]: true;
  };
}

export function hasQueryOptionsBrand(
  value: unknown,
  afterRead?: () => void,
): value is {
  readonly [queryOptionsBrand]: true;
} {
  if (!isObject(value) || typeof value === "function") return false;
  const hasBrand = Object.hasOwn(value, queryOptionsBrand);

  afterRead?.();
  if (!hasBrand) return false;
  const brand = (value as { readonly [queryOptionsBrand]?: unknown })[queryOptionsBrand];

  afterRead?.();
  return brand === true;
}

/**
 * Resolve input and effective call options before an adapter dispatches a query
 * or mutation. Plain input keeps its identity. A branded first argument supplies
 * options, and supplied second-argument options override its matching fields.
 *
 * This function starts no operation. The native member validates operation-specific
 * options when the adapter dispatches the normalized argument pair.
 *
 * @param kind - The native operation's kind.
 * @param input - The first argument as supplied by the caller.
 * @param options - The explicit second argument, if supplied.
 * @param afterRead - Optional adapter authority check after reading caller data.
 * @returns The native input and effective options.
 * @throws TypeError if an explicit override for branded options is not an object.
 */
export function normalizeOperationArguments(
  kind: "query" | "mutation",
  input: unknown,
  options?: unknown,
  afterRead?: () => void,
): { readonly input: unknown; readonly options: unknown } {
  if (!hasQueryOptionsBrand(input, afterRead)) return { input, options };

  if (
    options !== undefined &&
    (!isObject(options) || typeof options === "function" || Array.isArray(options))
  )
    throw new TypeError(kind === "query" ? "Invalid query options." : "Invalid mutation options.");

  const merged = {};

  copyOptionFields(merged, input, afterRead);
  copyOptionFields(merged, options, afterRead);

  return { input: undefined, options: merged };
}

export function normalizeQueryCall(
  input: unknown,
  options: unknown,
  afterRead: () => void,
): { readonly input: unknown; readonly options?: StoreOptions<unknown> } {
  const { input: callInput, options: callOptions } = normalizeOperationArguments(
    "query",
    input,
    options,
    afterRead,
  );

  if (callOptions === undefined) return { input: callInput };
  if (!isStoreOptions(callOptions, afterRead)) throw new TypeError("Invalid query options.");
  return { input: callInput, options: callOptions };
}

function copyOptionFields(
  target: object,
  source: object | undefined,
  afterRead: (() => void) | undefined,
): void {
  if (source === undefined) return;
  const keys = Reflect.ownKeys(source);

  afterRead?.();

  for (const key of keys) {
    const descriptor = Object.getOwnPropertyDescriptor(source, key);

    afterRead?.();
    if (!descriptor?.enumerable) continue;
    const value: unknown = Reflect.get(source, key);

    afterRead?.();
    Object.defineProperty(target, key, {
      value,
      writable: true,
      enumerable: true,
      configurable: true,
    });
  }
}
