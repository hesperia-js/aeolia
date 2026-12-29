type Operation = { readonly abortSignal?: AbortSignal };
type Force = {
  readonly options: Operation;
  promise?: Promise<void>;
};
const prepared = new WeakMap<object, Force>();
const scoped = new WeakMap<object, Force>();
const genuine = new WeakSet<object>();

export function rememberPrepared<P extends object>(provider: P): P {
  genuine.add(provider);
  return provider;
}
export function inProvider<T>(provider: object, scope: object, run: () => T): T {
  const request = prepared.get(provider);

  if (!request) return run();
  prepared.delete(provider);
  scoped.set(scope, request);

  try {
    return run();
  } finally {
    scoped.delete(scope);
  }
}
export function explicitFor(scope: object | undefined) {
  return scope && scoped.get(scope);
}

export function refreshPreparedQuery<S>(
  provider: { readonly acquire: () => S },
  options: Operation = {},
): Readonly<{ store: S; promise: Promise<void> }> {
  if (!genuine.delete(provider)) throw new TypeError("Unrecognized or spent Query provider");
  const request: Force = { options };

  prepared.set(provider, request);

  try {
    const store = provider.acquire();
    const promise = request.promise;

    if (promise === undefined) throw new TypeError("Missing forced Query admission");
    return Object.freeze({ store, promise });
  } finally {
    prepared.delete(provider);
  }
}
