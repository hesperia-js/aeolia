type Check = () => boolean;
let capture: ((check: Check) => boolean) | undefined;

type Lease = { physical: object; current: () => boolean };
const leases = new WeakMap<object, Lease>();
const successes = new WeakMap<object, object>();

export function bindPullRecorder(record: (check: Check) => boolean) {
  if (capture) throw new TypeError("Duplicate pull recorder");
  capture = record;
}

export function registerPullLease(store: object, physical: object, current: () => boolean) {
  leases.set(store, { physical, current });
}

function sampled(lease: Lease): Check {
  if (!lease.current()) throw new TypeError("Retired Query caller");
  const reference = new WeakRef(lease);
  const token = successes.get(lease.physical);

  return () => {
    const found = reference.deref();

    return !!found && found.current() && successes.get(found.physical) === token;
  };
}

export function acceptPhysicalSuccess(physical: object) {
  successes.set(physical, Object.freeze({}));
}

// Passive identity only. No reactive edge, subscription, clock interaction or allocation.
export function querySuccessToken(store: object): object | undefined {
  const sample = leases.get(store);

  if (!sample || !capture) throw new TypeError("No live Query pull");
  if (!sample.current()) throw new TypeError("Retired Query caller");
  return successes.get(sample.physical);
}

export function trackQuerySuccess(store: object): boolean {
  const sample = leases.get(store);

  if (!sample || !capture) throw new TypeError("No live Query pull");
  return capture(sampled(sample));
}
