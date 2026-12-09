type PhysicalWorkKind =
  | "acquisition"
  | "query"
  | "mutation"
  | "mutation-phase"
  | "stream"
  | "stream-return"
  | "projection"
  | "projection-return"
  | "cleanup";

const NativePromise = Promise;
const nativePromisePrototype = NativePromise.prototype;
const nativeResolve = NativePromise.resolve;
const nativeThen = nativePromisePrototype.then;
const nativeApply = Reflect.apply;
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

interface CleanupFailure {
  readonly order: number;
  readonly cause: unknown;
  readonly work: PhysicalWork;
}

/** Cleanup detached by one synchronous reset invocation. */
export interface ResetCleanupScope {
  readonly pending: Set<() => void>;
  active: boolean;
}

export function retainResetCleanup(
  scope: ResetCleanupScope | undefined,
  action: () => void,
): () => void {
  if (scope === undefined) return action;
  let pending = true;
  const cleanup = (): void => {
    if (!pending) return;
    pending = false;
    scope.pending.delete(cleanup);
    action();
  };

  scope.pending.add(cleanup);
  return cleanup;
}

/** Native graph/context completion, independent of publication collections. */
export interface RetirementOwner {
  readonly parent?: RetirementOwner;
  readonly work: Set<PhysicalWork>;
  readonly failures: CleanupFailure[];
  nextOrder: number;
  closing: boolean;
  closed: boolean;
  promise?: Promise<void>;
  resolve?: () => void;
  reject?: (cause: unknown) => void;
}

/** One actual native acquisition, original operation or cleanup invocation. */
export interface PhysicalWork {
  readonly owner: RetirementOwner;
  readonly kind: PhysicalWorkKind;
  readonly order: number;
  original?: unknown;
  continuation?: Promise<unknown>;
  speculativeStoreKeys?: Set<string>;
  active: boolean;
  cleanupFailed: boolean;
}

/** Whether original native mutation work still covers this logical Store address. */
export function hasPendingStoreSpeculation(owner: RetirementOwner, key: string): boolean {
  for (const work of owner.work) if (work.speculativeStoreKeys?.has(key)) return true;
  return false;
}

export function createRetirementOwner(parent?: RetirementOwner): RetirementOwner {
  return {
    parent,
    work: new Set(),
    failures: [],
    nextOrder: 0,
    closing: false,
    closed: false,
  };
}

/** Preallocates the lifetime of one resource within its graph's retirement. */
export function prepareResourceRetirement(parent: RetirementOwner) {
  const owner = createRetirementOwner(parent);
  const completion = createPhysicalCompletion<void>();

  owner.resolve = completion.resolve;
  owner.reject = completion.reject;
  observeUnreturnedPromise(completion.promise);
  return {
    owner,
    retired: completion.promise,
    close() {
      owner.closed = true;
      completeRetirement(owner);
    },
  };
}

const readerClock = Date.now;
const readerGetterArguments: readonly [] = [];
const readerAborted =
  typeof AbortSignal === "undefined"
    ? undefined
    : ownDescriptor(AbortSignal.prototype, "aborted")?.get;
const readerAbortReason =
  typeof AbortSignal === "undefined"
    ? undefined
    : ownDescriptor(AbortSignal.prototype, "reason")?.get;
const addReaderListener =
  typeof EventTarget === "undefined" ? undefined : EventTarget.prototype.addEventListener;
const removeReaderListener =
  typeof EventTarget === "undefined" ? undefined : EventTarget.prototype.removeEventListener;
const setReaderTimer = setTimeout;
const clearReaderTimer = clearTimeout;

/** Samples the captured platform clock before checking a group of reservations. */
export function positionedReaderNow(): number {
  return readerClock();
}

/** Retains the actual provider signal and deadline for one reader reservation. */
export function prepareReaderLifetime(value: unknown, invalidate: (reason: unknown) => void) {
  if (
    value === null ||
    typeof value !== "object" ||
    readerAborted === undefined ||
    addReaderListener === undefined ||
    removeReaderListener === undefined
  )
    throw new TypeError("Expected a positioned reader lifetime");

  const signalField = ownDescriptor(value, "signal");
  const deadlineField = ownDescriptor(value, "expiresAt");

  if (
    signalField === undefined ||
    !("value" in signalField) ||
    (deadlineField !== undefined && !("value" in deadlineField))
  )
    throw new TypeError("Positioned reader lifetime needs own data fields");

  const signal = signalField.value as AbortSignal;
  const expiresAt: unknown = deadlineField?.value;

  if (expiresAt !== undefined && (typeof expiresAt !== "number" || !Number.isFinite(expiresAt)))
    throw new TypeError("Positioned reader expiry needs a finite epoch deadline");

  let listening = true;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const current = (now = readerClock()): boolean =>
    listening &&
    nativeApply(readerAborted, signal, readerGetterArguments) === false &&
    (expiresAt === undefined || now < expiresAt);

  if (!current()) throw new TypeError("Positioned reader reservation is already invalid");
  const listener = (): void => {
    if (listening)
      invalidate(
        readerAbortReason === undefined ? undefined : nativeApply(readerAbortReason, signal, []),
      );
  };
  const schedule = (): void => {
    if (!listening || expiresAt === undefined) return;
    timer = setReaderTimer(
      () => {
        timer = undefined;
        if (!listening) return;

        if (readerClock() < expiresAt) schedule();
        else invalidate(new TypeError("Positioned reader reservation expired"));
      },
      Math.max(0, Math.min(expiresAt - readerClock(), 2_147_483_647)),
    );
  };
  const dispose = (): void => {
    if (!listening) return;
    listening = false;
    if (timer !== undefined) clearReaderTimer(timer);
    nativeApply(removeReaderListener, signal, ["abort", listener]);
  };

  nativeApply(addReaderListener, signal, ["abort", listener, { once: true }]);

  try {
    schedule();
  } catch (cause) {
    dispose();
    throw cause;
  }

  return { current, dispose };
}

function rootOwner(owner: RetirementOwner): RetirementOwner {
  return owner.parent === undefined ? owner : rootOwner(owner.parent);
}

function completeRetirement(owner: RetirementOwner): void {
  if (!owner.closed || owner.closing || owner.work.size !== 0 || owner.resolve === undefined)
    return;

  const resolve = owner.resolve;
  const reject = owner.reject!;
  let failures: CleanupFailure[];
  let rejection: unknown;

  try {
    failures = [...owner.failures].sort((left, right) => left.order - right.order);

    if (failures.length === 1) rejection = failures[0]!.cause;
    else if (failures.length > 1)
      rejection = new AggregateError(
        failures.map((failure) => failure.cause),
        "Native retirement cleanup failed",
      );
  } catch (cause) {
    owner.resolve = undefined;
    owner.reject = undefined;
    reject(cause);
    return;
  }

  owner.resolve = undefined;
  owner.reject = undefined;

  if (failures.length === 0) resolve();
  else reject(rejection);
}

export function beginPhysicalWork(owner: RetirementOwner, kind: PhysicalWorkKind): PhysicalWork {
  const work: PhysicalWork = {
    owner,
    kind,
    order: rootOwner(owner).nextOrder++,
    active: true,
    cleanupFailed: false,
  };

  for (
    let current: RetirementOwner | undefined = owner;
    current !== undefined;
    current = current.parent
  )
    current.work.add(work);

  return work;
}

export function finishPhysicalWork(work: PhysicalWork): void {
  if (!work.active) return;
  work.active = false;

  if (!work.cleanupFailed) {
    work.original = undefined;
    work.continuation = undefined;
  }

  for (
    let current: RetirementOwner | undefined = work.owner;
    current !== undefined;
    current = current.parent
  ) {
    current.work.delete(work);
    completeRetirement(current);
  }
}

export function recordCleanupFailure(work: PhysicalWork, cause: unknown): void {
  if (work.cleanupFailed) return;
  work.cleanupFailed = true;
  const failure = { order: work.order, cause, work };

  for (
    let current: RetirementOwner | undefined = work.owner;
    current !== undefined;
    current = current.parent
  )
    current.failures.push(failure);
}

export function observePhysicalWork(
  work: PhysicalWork,
  original: Promise<unknown>,
  cleanup = false,
  source?: unknown,
): void {
  work.original = arguments.length >= 4 ? source : original;
  work.continuation = original;
  void nativeApply(nativeThen, original, [
    () => finishPhysicalWork(work),
    (cause: unknown) => {
      if (cleanup) recordCleanupFailure(work, cause);
      finishPhysicalWork(work);
    },
  ]);
}

export function physicalCleanup(owner: RetirementOwner, action: () => void): void {
  const work = beginPhysicalWork(owner, "cleanup");

  try {
    action();
  } catch (cause) {
    recordCleanupFailure(work, cause);
    throw cause;
  } finally {
    finishPhysicalWork(work);
  }
}

/** Retains the original cleanup Promise returned by a genuine positioned reader. */
export function releasePhysicalReader(owner: RetirementOwner, release: () => unknown): void {
  const work = beginPhysicalWork(owner, "stream-return");
  let original: unknown;

  try {
    original = release();
  } catch (cause) {
    recordCleanupFailure(work, cause);
    finishPhysicalWork(work);
    throw cause;
  }

  if (original === null || (typeof original !== "object" && typeof original !== "function")) {
    finishPhysicalWork(work);
    return;
  }

  // Intrinsic observation joins the original Promise without calling a foreign thenable.
  observePhysicalWork(work, original as Promise<unknown>, true);
}

export function retireOwner(
  owner: RetirementOwner,
  dispose: (work: PhysicalWork) => void,
): Promise<void> {
  if (owner.promise !== undefined) return owner.promise;
  owner.promise = createPhysicalPromise<void>((resolve, reject) => {
    owner.resolve = resolve;
    owner.reject = reject;
  });
  // Disposal may synchronously reenter retirement before it returns.
  owner.closing = true;
  const work = beginPhysicalWork(owner, "cleanup");

  try {
    dispose(work);
  } catch (cause) {
    recordCleanupFailure(work, cause);
  } finally {
    finishPhysicalWork(work);
    owner.closed = true;
    owner.closing = false;
    completeRetirement(owner);
  }

  return owner.promise;
}

/** Track the original iterator return separately from its logical close. */
export function returnPhysicalIterator<T>(
  owner: RetirementOwner,
  iterator: AsyncIterator<T>,
  kind: "stream-return" | "projection-return",
  suppliedClose?: AsyncIterator<T>["return"],
): void {
  const work = beginPhysicalWork(owner, kind);
  let hasOriginal = false;

  try {
    let close: AsyncIterator<T>["return"];

    try {
      close = suppliedClose ?? iterator.return;
    } catch (cause) {
      recordCleanupFailure(work, cause);
      throw cause;
    }

    if (typeof close !== "function") return;
    let original: unknown;

    try {
      original = close.call(iterator);
    } catch (cause) {
      recordCleanupFailure(work, cause);
      return;
    }

    hasOriginal = true;
    work.original = original;

    try {
      observePhysicalWork(work, normalizePhysicalPromise(original), true, original);
    } catch {
      /* The returned original remains unacknowledged. */
    }
  } finally {
    if (!hasOriginal) finishPhysicalWork(work);
  }
}
