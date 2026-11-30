const NativePromise = Promise;
const nativePromisePrototype = NativePromise.prototype;
const nativeResolve = NativePromise.resolve;

export const nativeThen = nativePromisePrototype.then;
export const nativeApply = Reflect.apply;
export const readerGetterArguments: [] = [];
const defineOwnProperty = Object.defineProperty;
const deleteOwnProperty = Reflect.deleteProperty;
const ownDescriptor = Object.getOwnPropertyDescriptor;
const prototypeOf = Object.getPrototypeOf;
const speciesKey: typeof Symbol.species = Symbol.species;
const nativeConstructorDescriptor = ownDescriptor(nativePromisePrototype, "constructor");
const nativeSpeciesDescriptor = ownDescriptor(NativePromise, speciesKey);
const completionConstructor = { [speciesKey]: NativePromise };
const genuinePromises = new WeakSet<object>();
const promiseSetAdd = WeakSet.prototype.add;
const promiseSetHas = WeakSet.prototype.has;

function retainGenuinePromise<T>(promise: Promise<T>): Promise<T> {
  nativeApply(promiseSetAdd, genuinePromises, [promise]);
  return promise;
}

function descriptorField(descriptor: PropertyDescriptor, key: string): unknown {
  return ownDescriptor(descriptor, key)?.value;
}

function sameDescriptor(
  current: PropertyDescriptor | undefined,
  expected: PropertyDescriptor | undefined,
): boolean {
  if (current === undefined || expected === undefined) return current === expected;
  return (
    descriptorField(current, "value") === descriptorField(expected, "value") &&
    descriptorField(current, "writable") === descriptorField(expected, "writable") &&
    descriptorField(current, "get") === descriptorField(expected, "get") &&
    descriptorField(current, "set") === descriptorField(expected, "set") &&
    descriptorField(current, "enumerable") === descriptorField(expected, "enumerable") &&
    descriptorField(current, "configurable") === descriptorField(expected, "configurable")
  );
}

/** Normalize once with the captured constructor, yielding a genuine non-proxy Promise. */
export function normalizePhysicalPromise<T>(value: T | PromiseLike<T>): Promise<T> {
  return retainGenuinePromise(nativeApply(nativeResolve, NativePromise, [value]) as Promise<T>);
}

/** Construct a private native continuation without consulting mutable global constructors. */
export function createPhysicalPromise<T>(
  executor: (
    resolve: (value: T | PromiseLike<T>) => void,
    reject: (cause: unknown) => void,
  ) => void,
): Promise<T> {
  return retainGenuinePromise(new NativePromise<T>(executor));
}

/** Observe a private promise that could not be returned to its caller. */
export function observeUnreturnedPromise(promise: Promise<unknown>): void {
  const previous = ownDescriptor(promise, "constructor");

  defineOwnProperty(promise, "constructor", {
    configurable: true,
    value: completionConstructor,
  });

  try {
    void nativeApply(nativeThen, promise, [undefined, () => undefined]);
  } finally {
    if (previous === undefined) deleteOwnProperty(promise, "constructor");
    else defineOwnProperty(promise, "constructor", previous);
  }
}

/** Create completion before authored setup can expose or mutate the output Promise. */
export function createPhysicalCompletion<T>(settled?: () => void): {
  readonly promise: Promise<T>;
  readonly resolve: (value: T | PromiseLike<T>) => void;
  readonly reject: (cause: unknown) => void;
} {
  let resolve!: (value: T | PromiseLike<T>) => void;
  let reject!: (cause: unknown) => void;
  const promise = createPhysicalPromise<T>((resolvePromise, rejectPromise) => {
    resolve = resolvePromise;
    reject = rejectPromise;
  });

  if (settled !== undefined) {
    // This promise is still private; restore its public shape before returning it.
    defineOwnProperty(promise, "constructor", {
      configurable: true,
      value: completionConstructor,
    });

    try {
      void nativeApply(nativeThen, promise, [settled, settled]);
    } finally {
      deleteOwnProperty(promise, "constructor");
    }
  }

  return { promise, resolve, reject };
}

/**
 * Check only an already-normalized genuine Promise, immediately before its
 * captured observer runs. Descriptors reject accessors without evaluating them.
 */
export function canReplacePhysicalCarrier(promise: Promise<unknown>, observer: unknown): boolean {
  if (
    !nativeApply(promiseSetHas, genuinePromises, [promise]) ||
    observer !== nativeThen ||
    prototypeOf(promise) !== nativePromisePrototype
  )
    return false;

  const constructor = ownDescriptor(promise, "constructor");

  if (constructor !== undefined && descriptorField(constructor, "value") !== NativePromise)
    return false;

  return (
    nativeConstructorDescriptor !== undefined &&
    descriptorField(nativeConstructorDescriptor, "value") === NativePromise &&
    sameDescriptor(
      ownDescriptor(nativePromisePrototype, "constructor"),
      nativeConstructorDescriptor,
    ) &&
    sameDescriptor(ownDescriptor(NativePromise, speciesKey), nativeSpeciesDescriptor)
  );
}

/** Carry provenance through one existing native continuation invocation. */
export function continuePhysicalPromise<T, R = unknown>(
  promise: Promise<T>,
  callbacks: (certified: boolean) => {
    readonly fulfilled?: (value: T) => unknown;
    readonly rejected?: (cause: unknown) => unknown;
  },
): { readonly promise: Promise<R>; readonly certified: boolean } {
  const observer = promise.then;
  const certified = canReplacePhysicalCarrier(promise, observer);
  const handlers = callbacks(certified);
  const fulfilled = ownDescriptor(handlers, "fulfilled");
  const rejected = ownDescriptor(handlers, "rejected");
  const observerArguments =
    rejected !== undefined
      ? [fulfilled?.value, rejected.value]
      : fulfilled !== undefined
        ? [fulfilled.value]
        : [];
  const carrier = nativeApply(observer, promise, observerArguments) as Promise<R>;

  if (certified) retainGenuinePromise(carrier);
  return { promise: carrier, certified };
}
