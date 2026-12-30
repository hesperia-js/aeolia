import { bindPullRecorder } from "./private-pull.ts";
import { Fault } from "../fault.ts";
import type { Unsubscribe } from "../fault.ts";
import { isObject, isPromiseLike } from "../utils.ts";
import { readableBrand, unwatched, watched } from "./symbols.ts";
import type {
  ComputedOptions,
  Readable,
  SignalOptions,
  WritableSignal,
  Computed,
  Signal,
  LifecycleCallback,
} from "./types.ts";
import type { Watcher } from "./classes.ts";
import type { Observer } from "./types.ts";

interface ListenerList<T extends { slot: number }> {
  readonly slots: (T | undefined)[];
  size: number;
}

interface WatchRecord {
  readonly source: Node<unknown>;
  readonly observer: () => void;
  slot: number;
  active: boolean;
}

interface SubscriptionRecord {
  readonly source: Node<unknown>;
  readonly observer: (value: unknown) => void;
  lastToken: number;
  lastSample: number;
  lastValue: unknown;
  comparison?: { sample: number; equal: boolean } | undefined;
  slot: number;
  active: boolean;
  initializing: boolean;
}

interface ComputationFrame {
  readonly owner: ComputedNode<unknown> | ObserverState;
  readonly dependencies: Node<unknown>[];
  readonly firstReads: Map<Node<unknown>, number>;
  readonly dependencyTokens: Map<Node<unknown>, number>;
  changedDuringReads?: boolean;
  nextReadIndex: number;
  reorderDependencies: boolean;
  graphId?: string;
}

type FaultReporter = (fault: Fault) => void;
type LivenessObserver = (live: boolean) => void;
type ReadObserver = (operation: "get" | "peek") => void;

interface NodeBase<T> {
  readonly name: string;
  readonly api: Readable<T>;
  readonly equals: (this: Signal<T>, a: T, b: T) => boolean;
  dependents: Map<ComputedNode<unknown>, number>;
  watchers?: ListenerList<WatchRecord>;
  subscriptions?: ListenerList<SubscriptionRecord>;
  subscriptionScope?: { readonly closed: boolean; readonly readables: Set<Readable<unknown>> };
  readonly canonicalWatchers: Set<Watcher>;
  readonly observers: Set<ObserverState>;
  readonly watchedCallback?: LifecycleCallback<T>;
  readonly unwatchedCallback?: LifecycleCallback<T>;
  readonly livenessObservers: Set<LivenessObserver>;
  readonly readObservers: Set<ReadObserver>;
  faultReporter?: FaultReporter;
  explicitGraphId?: string;
  graphId?: string;
  token: number;
  liveDependentRefs: number;
  watcherRefs: number;
  live: boolean;
}

interface SignalNode<T> extends NodeBase<T> {
  readonly kind: "signal";
  value: T;
  writeEpoch: number;
}

interface ComputedNode<T> extends NodeBase<T> {
  readonly kind: "computed";
  sample: number;
  readonly compute: (this: Computed<T>) => T;
  dependencies: Node<unknown>[];
  dependencyTokens: Map<Node<unknown>, number>;
  validatedSignals?: object;
  capturedReadTokens?: ReadonlyMap<Node<unknown>, number>;
  changedDuringReads?: boolean;
  hasRun: boolean;
  hasValue: boolean;
  hasError: boolean;
  value?: T;
  error?: unknown;
  computing: boolean;
  marked: boolean;
  validatedWhileLive: boolean;
  adoptedBaseline?: AdoptedBaseline;
}

type Node<T> = SignalNode<T> | ComputedNode<T>;

interface AdoptedBaseline {
  readonly leading?: SignalNode<unknown>;
  readonly leadingToken?: number;
  readonly revisions: readonly DependencyRevision[];
  readonly semanticCurrent?: () => boolean;
}

interface DependencyRevision {
  readonly node: Node<unknown>;
  readonly token: number;
  readonly sources: readonly Node<unknown>[] | undefined;
}

interface ObserverState {
  readonly observer: Observer;
  readonly notifyCallback: (this: Observer) => void;
  dependencies: Node<unknown>[];
  dependencyTokens: Map<Node<unknown>, number>;
  pending: boolean;
  active: boolean;
  tracking: boolean;
}

let validatedTotals: WeakSet<ComputedNode<unknown>> | undefined;
const nodeByReadable = new WeakMap<object, Node<unknown>>();
const constructionByNode = new WeakMap<Node<unknown>, ReactiveConstruction<unknown>>();
const reactiveConstructionBrand = Symbol("Aeolia reactive construction");
const watcherNodes = new WeakSet<object>();
const sourceNodesByWatcher = new WeakMap<object, Set<Node<unknown>>>();

interface WatcherState {
  readonly notifyCallback: () => void;
  readonly sources: Set<Node<unknown>>;
  readonly pending: Set<Node<unknown>>;
  singlePending: ComputedNode<unknown> | undefined | "scan";
  armed: boolean;
}

const watcherStates = new WeakMap<object, WatcherState>();
const observerStates = new WeakMap<object, ObserverState>();

let anonymousReadableId = 0;
let unchangedSignals: object | undefined;

const trackingStack: ComputationFrame[] = [];
let trackingSuppressed = 0;
let stateEqualityDepth = 0;
let predictionReadRefusalDepth = 0;
let stalenessWalkDepth = 0;
let activationDepth = 0;
let livenessRevision = 0;
let terminalReadDepth = 0;
let activeWalk: Set<Node<unknown>> | undefined;
let helperNotificationDepth = 0;
let canonicalNotificationDepth = 0;
let subscriptionDeliveryDepth = 0;
let observerNotificationDepth = 0;
let writeRefusalDepth = 0;

interface PropagationState {
  readonly pendingSeeds: Set<Node<unknown>>;
  readonly batchSeeds: Set<Node<unknown>>;
  inProgress: boolean;
  batchDepth: number;
}

const propagation: PropagationState = {
  pendingSeeds: new Set(),
  batchSeeds: new Set(),
  inProgress: false,
  batchDepth: 0,
};

const pendingObserverNotifications = new Set<ObserverState>();
const afterPropagationQueue = new Set<() => void>();

const MAX_CONSECUTIVE_WRITES = 8;

function isReadable(value: unknown): value is Readable<unknown> {
  return isObject(value) && (value as { [readableBrand]?: unknown })[readableBrand] === true;
}

export function nodeFor<T>(readable: Readable<T>): Node<T> {
  if (!isReadable(readable)) throw new TypeError("The value is not an Aeolia readable");
  const node = nodeByReadable.get(readable);

  if (node === undefined) throw new TypeError("The value is not an Aeolia readable");
  return node as Node<T>;
}

function watcherReadFault(node: Node<unknown>): Fault {
  return new Fault("watcher-read", [node.name]);
}

function watcherWriteFault(node: Node<unknown>): Fault {
  return new Fault("watcher-write", [node.name]);
}

function writeForbiddenFault<T>(node: Node<T>): Fault {
  return new Fault("write-forbidden", [node.name]);
}

function ensureReadableOperationAllowed(node: Node<unknown>): void {
  if (
    helperNotificationDepth > 0 ||
    canonicalNotificationDepth > 0 ||
    observerNotificationDepth > 0
  ) {
    throw watcherReadFault(node);
  }

  if (predictionReadRefusalDepth > 0) throw new Fault("prediction", [node.name]);
}

function recordDependencyRead(
  frame: ComputationFrame | undefined,
  node: Node<unknown>,
  readIndex: number | undefined,
): void {
  if (frame === undefined) return;

  if (readIndex !== undefined) {
    const first = frame.firstReads.get(node);

    if (first === undefined) frame.dependencies.push(node);

    if (first === undefined || readIndex < first) {
      frame.firstReads.set(node, readIndex);
      if (readIndex + 1 < frame.nextReadIndex) frame.reorderDependencies = true;
    }
  }

  const earlierToken = frame.dependencyTokens.get(node);

  if (earlierToken !== undefined && earlierToken !== node.token) frame.changedDuringReads = true;
  frame.dependencyTokens.set(node, node.token);
}

function orderDependencies(frame: ComputationFrame): void {
  if (!frame.reorderDependencies) return;
  frame.dependencies.sort(
    (left, right) => frame.firstReads.get(left)! - frame.firstReads.get(right)!,
  );
}

function checkGraph(node: Node<unknown>, frame: ComputationFrame | undefined): void {
  if (frame === undefined || trackingSuppressed > 0 || node.graphId === undefined) return;

  if (frame.graphId === undefined) frame.graphId = node.graphId;
  else if (frame.graphId !== node.graphId) {
    throw new Fault("cross-graph", [frame.graphId, node.graphId]);
  }
}

function notifyRead(node: Node<unknown>, operation: "get" | "peek"): void {
  if (stalenessWalkDepth > 0 || terminalReadDepth > 0) return;
  if (node.readObservers.size === 0) return;
  for (const observer of node.readObservers) observer(operation);
}

function cycleFault(node: ComputedNode<unknown>): Fault {
  let index = -1;

  for (let i = 0; i < trackingStack.length; i++) {
    if (trackingStack[i]!.owner === node) {
      index = i;
      break;
    }
  }

  const cycleFrames = index < 0 ? trackingStack : trackingStack.slice(index);
  const involved = new Set<string>();

  for (let i = 0; i < cycleFrames.length; i++) {
    const owner = cycleFrames[i]!.owner;
    const name = "name" in owner ? owner.name : "observer";

    if (!involved.has(name)) involved.add(name);
  }

  if (involved.size === 0) involved.add(node.name);
  return new Fault("cycle", [...involved]);
}

function addLiveEdge(source: Node<unknown>, dependent: ComputedNode<unknown>): void {
  const count = source.dependents.get(dependent) ?? 0;

  source.dependents.set(dependent, count + 1);
  source.liveDependentRefs += 1;
  if (!source.live && source.watcherRefs + source.liveDependentRefs > 0) activate(source);
}

function attachObserver(state: ObserverState, node: Node<unknown>): void {
  if (node.observers.has(state)) return;
  node.observers.add(state);
  node.watcherRefs += 1;
  if (!node.live) activate(node);
}

function detachObserver(state: ObserverState, node: Node<unknown>): void {
  if (!node.observers.delete(state)) return;
  node.watcherRefs = Math.max(0, node.watcherRefs - 1);
  if (node.live && node.watcherRefs + node.liveDependentRefs === 0) deactivate(node);
}

function replaceObserverDependencies(
  state: ObserverState,
  next: Node<unknown>[],
  tokens: Map<Node<unknown>, number>,
): void {
  const previous = new Set(state.dependencies);
  const incoming = new Set(next);

  state.dependencies = next;
  state.dependencyTokens = new Map(tokens);

  for (const dependency of previous) {
    if (!incoming.has(dependency)) detachObserver(state, dependency);
  }

  for (const dependency of next) {
    if (!previous.has(dependency)) attachObserver(state, dependency);
  }
}

function removeLiveEdge(source: Node<unknown>, dependent: ComputedNode<unknown>): void {
  const count = source.dependents.get(dependent);

  if (count === undefined) return;

  if (count <= 1) source.dependents.delete(dependent);
  else source.dependents.set(dependent, count - 1);

  source.liveDependentRefs = Math.max(0, source.liveDependentRefs - 1);
  if (source.live && source.watcherRefs + source.liveDependentRefs === 0) deactivate(source);
}

let lifecycleErrors: unknown[] | undefined;

export function withLifecycleErrors<T>(run: () => T): T {
  const outer = lifecycleErrors === undefined;

  if (outer) lifecycleErrors = [];
  let result!: T;
  let primary: unknown;
  let failed = false;

  try {
    result = run();
  } catch (error) {
    failed = true;
    primary = error;
  }

  if (!outer) {
    if (failed) throw primary;
    return result;
  }

  const errors = lifecycleErrors ?? [];

  lifecycleErrors = undefined;

  if (failed) {
    if (errors.length > 0) throwOrAggregate([...errors, primary]);
    throw primary;
  }

  if (errors.length > 0) throwOrAggregate(errors);
  return result;
}

function invokeLifecycle<T>(node: Node<T>, callback?: LifecycleCallback<T>): void {
  if (callback === undefined) return;

  try {
    callback.call(node.api);
  } catch (error) {
    if (lifecycleErrors === undefined) throw error;
    lifecycleErrors.push(error);
  }
}

function notifyLiveness(node: Node<unknown>, live: boolean): void {
  for (const observer of node.livenessObservers) {
    try {
      observer(live);
    } catch {
      // Bookkeeping must not corrupt the reactive graph.
    }
  }
}

function activate(node: Node<unknown>): void {
  if (node.live) return;
  validatedTotals = undefined;
  node.live = true;
  livenessRevision += 1;
  activationDepth += 1;

  try {
    invokeLifecycle(node, node.watchedCallback);
    notifyLiveness(node, true);
    if (node.kind === "computed") attachDependencies(node);
  } finally {
    activationDepth -= 1;
  }
}

function attachDependencies(node: ComputedNode<unknown>): void {
  const dependencies = node.dependencies;

  for (const dependency of dependencies) {
    if (!node.live) return;
    if (dependency === node || dependency.dependents.has(node)) continue;
    if (node.dependencies !== dependencies && !node.dependencies.includes(dependency)) continue;
    addLiveEdge(dependency, node);
  }
}

function deactivate(node: Node<unknown>): void {
  if (!node.live) return;
  node.live = false;
  livenessRevision += 1;

  if (node.kind === "computed") {
    node.marked = false;
    node.validatedWhileLive = false;

    for (const dependency of node.dependencies) {
      if (dependency !== node) removeLiveEdge(dependency, node);
      if (node.live) return;
    }
  }

  invokeLifecycle(node, node.unwatchedCallback);
  notifyLiveness(node, false);
}

function replaceDependencies(node: ComputedNode<unknown>, next: Node<unknown>[]): void {
  const previous = new Set(node.dependencies);
  const incoming = new Set(next);

  checkNewEdges(node, next);
  validatedTotals = undefined;
  node.dependencies = next;
  node.dependencyTokens = new Map(next.map((dependency) => [dependency, dependency.token]));
  node.validatedSignals = undefined;
  if (!node.live) return;

  for (const dependency of previous) {
    if (!incoming.has(dependency) && dependency !== node) removeLiveEdge(dependency, node);
  }

  attachDependencies(node);
}

function throwOrAggregate(errors: readonly unknown[]): never | void {
  if (errors.length === 0) return;
  if (errors.length === 1) throw errors[0];
  throw new AggregateError(errors, "Aeolia propagation failed");
}

function ensureFreshNode(node: Node<unknown>): void {
  if (node.kind === "computed") ensureFreshComputed(node);
}

function withWalk<T>(run: () => T): T {
  const root = activeWalk === undefined;

  if (root) activeWalk = new Set();
  stalenessWalkDepth += 1;

  try {
    return run();
  } finally {
    stalenessWalkDepth -= 1;
    if (root) activeWalk = undefined;
  }
}

function dependenciesChanged(
  dependencies: readonly Node<unknown>[],
  dependencyTokens: ReadonlyMap<Node<unknown>, number>,
): boolean {
  return withWalk(() => {
    for (const dependency of dependencies) {
      if (activeWalk?.has(dependency)) {
        if (dependency.token !== dependencyTokens.get(dependency)) return true;
        continue;
      }

      activeWalk?.add(dependency);
      const recordedToken = dependencyTokens.get(dependency);
      const previousSuppressed = trackingSuppressed;

      trackingSuppressed += 1;

      try {
        ensureFreshNode(dependency);
      } catch {
        // A first failing child run changes its token; a cached failure does
        // not, so the owner does not recompute forever.
        if (dependency.token !== recordedToken) return true;
        continue;
      } finally {
        trackingSuppressed = previousSuppressed;
      }

      if (dependency.token !== recordedToken) return true;
    }

    // A later dependency can run authored code that changes an earlier one.
    return dependencies.some((dependency) => dependency.token !== dependencyTokens.get(dependency));
  });
}

function dependencyChanged(node: ComputedNode<unknown>): boolean {
  if (node.live) return dependenciesChanged(node.dependencies, node.dependencyTokens);
  if (unchangedSignals !== undefined && node.validatedSignals === unchangedSignals) return false;

  for (const dependency of node.dependencies) {
    if (dependency.kind === "computed")
      return dependenciesChanged(node.dependencies, node.dependencyTokens);

    if (dependency.token !== node.dependencyTokens.get(dependency)) return true;
  }

  node.validatedSignals = unchangedSignals ??= {};
  return false;
}

function adoptedBaselineCurrent(baseline: AdoptedBaseline): boolean {
  return (
    baseline.semanticCurrent?.() !== false &&
    (baseline.leading === undefined || baseline.leading.token === baseline.leadingToken) &&
    baseline.revisions.every(
      ({ node, token, sources }) =>
        node === baseline.leading ||
        (node.token === token &&
          (node.kind === "signal" ||
            (node.dependencies === sources &&
              node.adoptedBaseline?.semanticCurrent?.() !== false))),
    )
  );
}

// A pull guard is recorded independently of the graph's liveness edges.
type PullCheck = () => boolean;
const checksByFrame = new WeakMap<ComputationFrame, PullCheck[]>();
const checksByOwner = new WeakMap<ComputedNode<unknown>, PullCheck[]>();
let hasPullReaders = false;
let pathsWithoutChecks = new WeakSet<ComputedNode<unknown>>();

function forgetUncheckedPath(node: ComputedNode<unknown>): void {
  if (pathsWithoutChecks.has(node)) pathsWithoutChecks = new WeakSet();
}

function checkNewEdges(node: ComputedNode<unknown>, next: readonly Node<unknown>[]): void {
  if (!hasPullReaders || !pathsWithoutChecks.has(node)) return;

  for (let index = 0; index < next.length; index++) {
    const source = next[index]!;

    if (source.kind === "computed" && !pathsWithoutChecks.has(source)) {
      pathsWithoutChecks = new WeakSet();

      return;
    }
  }
}

bindPullRecorder((check) => {
  const frame = trackingStack[trackingStack.length - 1];

  if (!frame || !("kind" in frame.owner) || trackingSuppressed !== 0) return false;
  let checks = checksByFrame.get(frame);

  if (!checks) checksByFrame.set(frame, (checks = []));
  checks.push(check);
  return true;
});

function stalePull(node: ComputedNode<unknown>): boolean {
  return checksByOwner.get(node)?.some((current) => !current()) === true;
}

// Inspect existing edges only. Never establish an observer or a progress dependency.
function stalePullBelow(root: ComputedNode<unknown>): boolean {
  if (!hasPullReaders || pathsWithoutChecks.has(root)) return false;

  const todo = [root];
  const seen = new Set<ComputedNode<unknown>>();
  let found = false;

  while (todo.length > 0) {
    const node = todo.pop()!;

    if (seen.has(node) || pathsWithoutChecks.has(node)) continue;

    seen.add(node);

    if (checksByOwner.has(node)) {
      found = true;

      if (stalePull(node)) return true;
    }

    for (const dependency of node.dependencies)
      if (dependency.kind === "computed") todo.push(dependency);
  }

  if (!found) {
    for (const node of seen) pathsWithoutChecks.add(node);
  }

  return false;
}

function ensureFreshComputed<T>(node: ComputedNode<T>): void {
  // A nested hook can write before the rest of the dependency edges exist.
  const epoch = livenessRevision;

  if (node.computing) throw cycleFault(node as ComputedNode<unknown>);

  const sampled = node as ComputedNode<unknown>;
  const requiresPull = (node.live || node.adoptedBaseline !== undefined) && stalePullBelow(sampled);

  if (node.adoptedBaseline !== undefined) {
    if (!requiresPull && adoptedBaselineCurrent(node.adoptedBaseline)) {
      node.marked = false;
      if (node.hasError) throw node.error;
      return;
    }

    node.adoptedBaseline = undefined;
    recompute(node, epoch);
    if (node.hasError) throw node.error;
    return;
  }

  if (node.hasRun && !stalePull(sampled)) {
    if (node.live) {
      if (
        activationDepth === 0 &&
        !requiresPull &&
        node.validatedWhileLive &&
        !node.marked &&
        propagation.batchSeeds.size === 0 &&
        propagation.pendingSeeds.size === 0
      ) {
        if (node.hasError) throw node.error;
        return;
      }

      if (!dependencyChanged(node as ComputedNode<unknown>)) {
        node.marked = false;
        node.validatedWhileLive = node.live && activationDepth === 0 && epoch === livenessRevision;
        if (node.hasError) throw node.error;
        return;
      }
    } else if (!dependencyChanged(node as ComputedNode<unknown>)) {
      if (node.hasError) throw node.error;
      return;
    }
  }

  recompute(node, epoch);
  if (node.hasError) throw node.error;
}

function recompute<T>(node: ComputedNode<T>, epoch: number): void {
  const frame: ComputationFrame = {
    owner: node as ComputedNode<unknown>,
    dependencies: [],
    firstReads: new Map(),
    dependencyTokens: new Map(),
    nextReadIndex: 0,
    reorderDependencies: false,
    ...(node.explicitGraphId === undefined ? {} : { graphId: node.explicitGraphId }),
  };
  const hadValue = node.hasValue;
  const previous = node.value as T;

  node.computing = true;
  trackingStack.push(frame);

  let result: T | undefined;
  let thrown: unknown;
  let succeeded = false;
  let changed = true;
  const previousTrackingSuppressed = trackingSuppressed;

  trackingSuppressed = 0;

  try {
    result = node.compute.call(node.api);

    if (isPromiseLike(result)) {
      thrown = new Fault("async-compute", [node.name]);
    } else {
      succeeded = true;
      // Keep this frame active through equality. Reads in an equality
      // callback belong to this computed, not to an outer computation.
      if (hadValue) changed = !node.equals.call(node.api, previous, result as T);
    }
  } catch (error) {
    thrown = error;
  } finally {
    if (trackingStack[trackingStack.length - 1] === frame) trackingStack.pop();
    else {
      const frameIndex = trackingStack.indexOf(frame);

      if (frameIndex >= 0) trackingStack.splice(frameIndex, 1);
    }

    trackingSuppressed = previousTrackingSuppressed;
    node.computing = false;
  }

  orderDependencies(frame);
  replaceDependencies(node as ComputedNode<unknown>, frame.dependencies);
  const checks = checksByFrame.get(frame);

  if (checks) {
    hasPullReaders = true;
    forgetUncheckedPath(node as ComputedNode<unknown>);
    checksByOwner.set(node as ComputedNode<unknown>, checks);
  } else {
    checksByOwner.delete(node as ComputedNode<unknown>);
  }

  validatedTotals = undefined;
  node.capturedReadTokens = frame.dependencyTokens;
  node.changedDuringReads = frame.changedDuringReads;
  if (node.explicitGraphId === undefined) node.graphId = frame.graphId;
  node.hasRun = true;
  node.marked = false;
  node.validatedWhileLive = node.live && activationDepth === 0 && epoch === livenessRevision;

  node.sample += 1;

  if (!succeeded || thrown != null) {
    // A failed equality comparison is different from a failed computation:
    // the previous landing remains the cached value, and the comparison is
    // retried after the next dependency change.
    node.hasValue = succeeded && hadValue;
    node.hasError = true;
    node.error = thrown;
    node.token += 1;
    return;
  }

  node.hasValue = true;
  node.hasError = false;
  node.error = undefined;
  node.value = result as T;
  if (!hadValue || changed) node.token += 1;
}

// A quiescent pull can reuse a two-level cold graph until the next mutation.
function coldInputsCurrent(node: ComputedNode<unknown>): boolean {
  if (
    node.live ||
    !node.hasRun ||
    node.hasError ||
    node.adoptedBaseline !== undefined ||
    checksByOwner.has(node) ||
    node.dependencies[0]?.kind !== "computed" ||
    !transferQuiescent()
  )
    return false;

  if (validatedTotals?.has(node)) return true;

  for (const child of node.dependencies) {
    if (
      child.kind !== "computed" ||
      child.live ||
      !child.hasRun ||
      child.hasError ||
      child.computing ||
      checksByOwner.has(child) ||
      child.adoptedBaseline !== undefined ||
      child.token !== node.dependencyTokens.get(child)
    )
      return false;

    for (const input of child.dependencies) {
      if (input.kind !== "signal" || input.token !== child.dependencyTokens.get(input))
        return false;
    }
  }

  (validatedTotals ??= new WeakSet()).add(node);
  return true;
}

export function readNode<T>(node: Node<T>, shouldTrack: boolean): T {
  ensureReadableOperationAllowed(node as Node<unknown>);
  const frame = trackingStack[trackingStack.length - 1];
  const trackedFrame = shouldTrack && trackingSuppressed === 0 ? frame : undefined;
  const source = node as Node<unknown>;
  // A watched hook can finish another read before this one passes its guards.
  const readIndex =
    trackedFrame !== undefined && !trackedFrame.firstReads.has(source)
      ? trackedFrame.nextReadIndex++
      : undefined;

  notifyRead(source, shouldTrack ? "get" : "peek");

  if (node.kind === "signal") {
    checkGraph(source, frame);
    recordDependencyRead(trackedFrame, source, readIndex);
    return node.value;
  }

  if (node.computing) throw cycleFault(node as ComputedNode<unknown>);

  try {
    if (!coldInputsCurrent(node as ComputedNode<unknown>)) ensureFreshComputed(node);
  } finally {
    checkGraph(source, frame);
    // A permitted read of a failed child still observes its error.
    recordDependencyRead(trackedFrame, source, readIndex);
  }

  if (node.hasError) throw node.error;
  return node.value as T;
}

function markFrom(
  seeds: Iterable<Node<unknown>>,
  directlyAdopted?: ReadonlySet<ComputedNode<unknown>>,
): {
  readonly helperWatchers: WatchRecord[];
  readonly canonicalWatchers: Set<Watcher>;
  readonly subscriptions?: Set<SubscriptionRecord>;
} {
  const queue = [...seeds];
  const visited = new Set<Node<unknown>>();
  const reached = new Set<WatchRecord>();
  const canonical = new Set<Watcher>();
  let subscriptions: Set<SubscriptionRecord> | undefined;
  let queueIndex = 0;

  while (queueIndex < queue.length) {
    const current = queue[queueIndex++]!;

    if (visited.has(current)) continue;
    visited.add(current);

    if (
      directlyAdopted !== undefined &&
      current.kind === "computed" &&
      !directlyAdopted.has(current) &&
      current.adoptedBaseline !== undefined &&
      adoptedBaselineCurrent(current.adoptedBaseline)
    )
      continue;

    const becameMarked = current.kind === "computed" && !current.marked;

    if (becameMarked) current.marked = true;

    const currentWatchers = current.watchers;

    if (currentWatchers !== undefined) {
      for (const watcher of currentWatchers.slots) {
        if (watcher !== undefined && watcher.active) reached.add(watcher);
      }
    }

    const currentSubscriptions = current.subscriptions;

    if (currentSubscriptions !== undefined) {
      for (const subscription of currentSubscriptions.slots) {
        if (subscription !== undefined && subscription.active)
          (subscriptions ??= new Set()).add(subscription);
      }
    }

    for (const watcher of current.canonicalWatchers) {
      // A computed stays dirty until it is pulled. Repeated writes while it
      // remains dirty must not generate another proposal notification. State
      // signals have no dirty state of their own and notify per write.
      if (current.kind === "signal" || becameMarked) {
        if (becameMarked) markCanonicalPending(watcher, current);
        canonical.add(watcher);
      }
    }

    for (const observer of current.observers) {
      if (!observer.active || observer.pending) continue;
      observer.pending = true;
      pendingObserverNotifications.add(observer);
    }

    for (const dependent of current.dependents.keys()) queue.push(dependent);
  }

  // Sibling registration order is intentionally not a public contract.
  return {
    helperWatchers: [...reached],
    canonicalWatchers: canonical,
    ...(subscriptions === undefined ? {} : { subscriptions }),
  };
}

function sampleVersion(source: Node<unknown>): number {
  return source.kind === "computed" ? source.sample : source.token;
}

function needsDelivery(subscription: SubscriptionRecord, value: unknown): boolean {
  const { source, lastToken, lastSample, lastValue, comparison } = subscription;
  const sample = sampleVersion(source);

  if (sample === lastSample) return false;
  if (sample === lastSample + 1 && source.token === lastToken + 1) return true;
  if (sample === lastSample + 1 && source.token === lastToken) return false;
  if (comparison?.sample === sample) return !comparison.equal;

  const equal = invokeStateEquals(source, lastValue, value);

  if (subscription.active) subscription.comparison = { sample, equal };

  return !equal;
}

function deliverSubscription(subscription: SubscriptionRecord, value: unknown): void {
  subscription.lastToken = subscription.source.token;
  subscription.lastSample = sampleVersion(subscription.source);
  subscription.lastValue = value;
  subscription.comparison = undefined;
  subscriptionDeliveryDepth += 1;

  try {
    untrack(() => subscription.observer(value));
  } finally {
    subscriptionDeliveryDepth -= 1;
  }
}

function beginPropagation(
  seeds: Iterable<Node<unknown>>,
  directlyAdopted?: ReadonlySet<ComputedNode<unknown>>,
): void {
  if (propagation.inProgress) {
    for (const seed of seeds) propagation.pendingSeeds.add(seed);
    return;
  }

  propagation.inProgress = true;
  let consecutiveWrites = new Map<Node<unknown>, number>();
  const errors: unknown[] = [];
  let pendingSubscriptions: Set<SubscriptionRecord> | undefined;
  let subscriptionCursor: SetIterator<SubscriptionRecord> | undefined;

  try {
    for (const seed of seeds) propagation.pendingSeeds.add(seed);

    while (
      propagation.pendingSeeds.size > 0 ||
      (pendingSubscriptions?.size ?? 0) > 0 ||
      afterPropagationQueue.size > 0 ||
      pendingObserverNotifications.size > 0
    ) {
      if (propagation.pendingSeeds.size > 0) {
        const currentSeeds = new Set(propagation.pendingSeeds);

        propagation.pendingSeeds.clear();
        const { helperWatchers, canonicalWatchers, subscriptions } = markFrom(
          currentSeeds,
          directlyAdopted,
        );

        directlyAdopted = undefined;

        if (subscriptions !== undefined) {
          for (const subscription of subscriptions)
            (pendingSubscriptions ??= new Set()).add(subscription);
        }

        for (const watcher of helperWatchers) {
          if (!watcher.active) continue;
          const previousDepth = helperNotificationDepth;

          helperNotificationDepth = previousDepth + 1;

          try {
            watcher.observer();
          } catch (error) {
            errors.push(error);
          } finally {
            helperNotificationDepth = previousDepth;
          }
        }

        for (const watcher of canonicalWatchers) {
          try {
            notifyCanonicalWatcher(watcher);
          } catch (error) {
            errors.push(error);
          }
        }
      }

      if (pendingObserverNotifications.size > 0) {
        const observers = [...pendingObserverNotifications];

        for (const observer of observers) {
          if (!observer.active) {
            pendingObserverNotifications.delete(observer);
            continue;
          }

          const previousDepth = observerNotificationDepth;

          observerNotificationDepth = previousDepth + 1;

          try {
            observer.notifyCallback.call(observer.observer);
          } catch (error) {
            errors.push(error);
          } finally {
            observerNotificationDepth = previousDepth;
            pendingObserverNotifications.delete(observer);
          }
        }
      }

      if (propagation.pendingSeeds.size === 0 && pendingSubscriptions !== undefined) {
        const cursor = (subscriptionCursor ??= pendingSubscriptions.values());

        while (true) {
          const next = cursor.next();

          if (next.done) {
            subscriptionCursor = undefined;
            pendingSubscriptions = undefined;
            break;
          }

          const subscription = next.value;

          pendingSubscriptions.delete(subscription);
          if (!subscription.active || subscription.initializing) continue;

          try {
            const value = readNode(subscription.source, false);

            if (subscription.active && needsDelivery(subscription, value)) {
              if (propagation.pendingSeeds.size > 0) {
                // A deferred current entry must precede the unread tail.
                pendingSubscriptions = new Set([subscription, ...pendingSubscriptions]);
                subscriptionCursor = undefined;
              } else if (subscription.active) deliverSubscription(subscription, value);
            }
          } catch (error) {
            errors.push(error);
          }

          if (propagation.pendingSeeds.size > 0) break;
        }
      }

      if (
        propagation.pendingSeeds.size === 0 &&
        (pendingSubscriptions?.size ?? 0) === 0 &&
        afterPropagationQueue.size > 0
      ) {
        const callbacks = [...afterPropagationQueue];

        afterPropagationQueue.clear();

        for (const callback of callbacks) {
          try {
            callback();
          } catch (error) {
            errors.push(error);
          }
        }
      }

      const writesThisPass = new Set(propagation.pendingSeeds);
      const nextConsecutive = new Map<Node<unknown>, number>();
      let exceeded = false;

      for (const written of writesThisPass) {
        const count = (consecutiveWrites.get(written) ?? 0) + 1;

        nextConsecutive.set(written, count);
        if (count >= MAX_CONSECUTIVE_WRITES) exceeded = true;
      }

      consecutiveWrites = nextConsecutive;

      if (exceeded) {
        errors.push(
          new Fault(
            "propagation",
            [...writesThisPass].map((node) => node.name),
          ),
        );
        propagation.pendingSeeds.clear();
        break;
      }
    }
  } finally {
    propagation.inProgress = false;
    propagation.pendingSeeds.clear();
  }

  throwOrAggregate(errors);
}

function invokeStateEquals<T>(node: Node<T>, a: T, b: T): boolean {
  const previousSuppressed = trackingSuppressed;

  trackingSuppressed += 1;
  stateEqualityDepth += 1;

  try {
    return node.equals.call(node.api, a, b);
  } finally {
    stateEqualityDepth -= 1;
    trackingSuppressed = previousSuppressed;
  }
}

function installNodeValue<T>(node: SignalNode<T>, value: T): void {
  unchangedSignals = undefined;
  node.value = value;
  node.token += 1;
}

function publishNodeValue<T>(node: SignalNode<T>, value: T, equal: boolean): void {
  validatedTotals = undefined;
  node.writeEpoch += 1;
  if (equal) return;
  installNodeValue(node, value);
  const seed = node as Node<unknown>;

  if (helperNotificationDepth > 0) propagation.pendingSeeds.add(seed);
  else if (propagation.batchDepth > 0) propagation.batchSeeds.add(seed);
  else if (subscriptionDeliveryDepth > 0) propagation.pendingSeeds.add(seed);
  else if (
    node.live ||
    propagation.inProgress ||
    propagation.pendingSeeds.size !== 0 ||
    propagation.batchSeeds.size !== 0 ||
    pendingObserverNotifications.size !== 0 ||
    afterPropagationQueue.size !== 0 ||
    trackingStack.length !== 0 ||
    activationDepth !== 0 ||
    stateEqualityDepth !== 0
  )
    beginPropagation([seed]);
}

export function writeNode<T>(node: SignalNode<T>, value: T): void {
  ensureWritesAllowed(node as Node<unknown>);

  if (canonicalNotificationDepth > 0 || observerNotificationDepth > 0)
    throw watcherWriteFault(node as Node<unknown>);

  publishNodeValue(node, value, invokeStateEquals(node, node.value, value));
}

function prepareStateWrite<T>(source: WritableSignal<T>, value: T) {
  const node = nodeFor(source);

  if (node.kind !== "signal") throw new TypeError("Expected a Signal.State");
  ensureWritesAllowed(node);

  if (canonicalNotificationDepth > 0 || observerNotificationDepth > 0)
    throw watcherWriteFault(node as Node<unknown>);

  // Equal writes still count for ownership when equality reenters an adoption.
  const epoch = node.writeEpoch;
  const equal = invokeStateEquals(node, node.value, value);

  let publishedEpoch: number | undefined;
  const publishedCurrent = () => node.writeEpoch === publishedEpoch;

  return {
    current: () => node.writeEpoch === epoch,
    publish: () => {
      publishedEpoch = node.writeEpoch + 1;
      publishNodeValue(node, value, equal);
    },
    publishedCurrent,
    publishedValueCurrent: () => publishedCurrent() && Object.is(node.value, value),
  };
}

/** The native node identity recorded at a State or Computed construction. */
export interface ReactiveConstruction<T> {
  readonly source: Readable<T>;
  readonly kind: "state" | "computed";
  readonly [reactiveConstructionBrand]: true;
}

function transferNode<T>(source: Readable<T>): Node<T> {
  const node = nodeByReadable.get(source);

  if (node === undefined) throw new TypeError("Expected an authentic Aeolia readable");
  return node as Node<T>;
}

/** Captures the existing native construction without reading or evaluating it. */
export function captureReactiveConstruction<T>(
  source: WritableSignal<T> | Computed<T>,
): ReactiveConstruction<T> {
  return constructionFor(transferNode(source));
}

function constructionFor<T>(native: Node<T>): ReactiveConstruction<T> {
  const node = native as Node<unknown>;
  let construction = constructionByNode.get(node);

  if (construction === undefined) {
    construction = Object.freeze({
      source: node.api,
      kind: node.kind === "signal" ? "state" : "computed",
      [reactiveConstructionBrand]: true as const,
    });
    constructionByNode.set(node, construction);
  }

  return construction as ReactiveConstruction<T>;
}

interface ReactiveTransferNode {
  readonly source: Readable<unknown>;
  readonly kind: "state" | "computed";
  readonly construction: ReactiveConstruction<unknown>;
  readonly hasRun: boolean;
  readonly hasValue: boolean;
  readonly hasError: boolean;
  readonly value: unknown;
  readonly error: unknown;
  readonly sources: readonly Readable<unknown>[];
}

function captureTransferNode(node: Node<unknown>) {
  const computed = node.kind === "computed" ? node : undefined;
  const revision = node.kind === "signal" ? node.writeEpoch : node.token;
  const graphId = node.graphId;
  const sources = computed?.dependencies ?? [];
  const value = node.value;
  const error = computed?.error;
  const hasRun = computed?.hasRun ?? true;
  const hasValue = computed?.hasValue ?? true;
  const hasError = computed?.hasError ?? false;
  const construction = constructionFor(node);
  const row: ReactiveTransferNode = Object.freeze({
    source: node.api,
    kind: construction.kind,
    construction,
    hasRun,
    hasValue,
    hasError,
    value,
    error,
    sources: Object.freeze(sources.map((source) => source.api)),
  });
  const current = (): boolean => {
    if (node.graphId !== graphId) return false;
    if (node.kind === "signal") return node.writeEpoch === revision;
    return (
      !node.computing &&
      (!node.marked || !hasRun) &&
      !node.changedDuringReads &&
      node.token === revision &&
      node.dependencies === sources &&
      node.hasRun === hasRun &&
      node.hasValue === hasValue &&
      node.hasError === hasError &&
      Object.is(node.value, value) &&
      Object.is(node.error, error) &&
      (!hasRun ||
        (node.adoptedBaseline !== undefined
          ? adoptedBaselineCurrent(node.adoptedBaseline)
          : sources.every(
              (source) =>
                node.capturedReadTokens?.get(source) === source.token &&
                (source.kind === "signal" || source.hasRun),
            )))
    );
  };

  return { row, current, sources };
}

function captureReactiveTransfer(roots: readonly Readable<unknown>[]) {
  if (!transferQuiescent()) throw new TypeError("Reactive transfer requires a quiescent graph");
  const pending = roots.map(transferNode);
  const seen = new Set<Node<unknown>>();
  const nodes: ReactiveTransferNode[] = [];
  const guards: (() => boolean)[] = [];

  for (let index = 0; index < pending.length; index += 1) {
    const node = pending[index]!;

    if (seen.has(node)) continue;
    seen.add(node);
    const captured = captureTransferNode(node);

    nodes.push(captured.row);
    guards.push(captured.current);
    for (const source of captured.sources) pending.push(source);
  }

  return Object.freeze({
    nodes: Object.freeze(nodes),
    current: () => transferQuiescent() && guards.every((guard) => guard()),
  });
}

interface StatePublicationWrite {
  readonly target: WritableSignal<unknown>;
  readonly construction: ReactiveConstruction<unknown>;
  readonly value: unknown;
}

interface ComputedPublicationLink {
  readonly target: Computed<unknown>;
  readonly construction: ReactiveConstruction<unknown>;
  readonly sources: readonly Readable<unknown>[];
}

interface ComputedPublicationAdoption extends ComputedPublicationLink {
  readonly hasValue: boolean;
  readonly hasError: boolean;
  readonly value: unknown;
  readonly error: unknown;
  readonly semanticCurrent?: () => boolean;
}

type ComputedCacheLanding = Omit<ComputedPublicationAdoption, keyof ComputedPublicationLink>;

interface PreparedComputedPublication {
  readonly node: ComputedNode<unknown>;
  readonly sources: Node<unknown>[];
  readonly cache: ComputedCacheLanding | undefined;
  readonly tokens: Map<Node<unknown>, number>;
  edgesCurrent(): boolean;
  baseline?: AdoptedBaseline;
  graphId?: string;
  token: number;
}

interface PreparedLiveEdges {
  readonly node: Node<unknown>;
  readonly dependents: Map<ComputedNode<unknown>, number>;
  readonly refs: number;
  readonly live: boolean;
  readonly changedLive: boolean;
  current(): boolean;
}

function transferQuiescent(): boolean {
  return (
    trackingStack.length === 0 &&
    stalenessWalkDepth === 0 &&
    stateEqualityDepth === 0 &&
    writeRefusalDepth === 0 &&
    predictionReadRefusalDepth === 0 &&
    !propagation.inProgress &&
    propagation.batchDepth === 0 &&
    propagation.pendingSeeds.size === 0 &&
    propagation.batchSeeds.size === 0 &&
    helperNotificationDepth === 0 &&
    canonicalNotificationDepth === 0 &&
    observerNotificationDepth === 0 &&
    subscriptionDeliveryDepth === 0
  );
}

function requireConstruction(
  source: Readable<unknown>,
  construction: ReactiveConstruction<unknown>,
): Node<unknown> {
  const node = transferNode(source);

  if (construction === undefined || constructionByNode.get(node) !== construction)
    throw new TypeError("Reactive publication requires its native construction");

  return node;
}

function stageComputedPublication(
  adoptions: readonly ComputedPublicationAdoption[],
  links: readonly ComputedPublicationLink[],
): Map<ComputedNode<unknown>, PreparedComputedPublication> {
  const rows = new Map<ComputedNode<unknown>, PreparedComputedPublication>();
  const add = (input: ComputedPublicationLink, cache?: ComputedCacheLanding): void => {
    const node = requireConstruction(input.target, input.construction);

    if (node.kind !== "computed" || rows.has(node))
      throw new TypeError("Reactive publication requires distinct native Computeds");

    if (cache === undefined && node.hasRun)
      throw new TypeError("Reactive publication links require an unrun Computed");

    if (cache !== undefined && !cache.hasValue && !cache.hasError)
      throw new TypeError("Reactive publication requires a cached value or failure");

    const sources = input.sources.map(transferNode);

    if (new Set(sources).size !== sources.length)
      throw new TypeError("Reactive publication requires distinct cached sources");

    const { live, watcherRefs, liveDependentRefs } = node;

    rows.set(node, {
      node,
      sources,
      cache,
      tokens: new Map(),
      token: node.token,
      edgesCurrent: () =>
        node.live === live &&
        node.watcherRefs === watcherRefs &&
        node.liveDependentRefs === liveDependentRefs,
    });
  };

  for (const input of adoptions) {
    const { hasValue, hasError, value, error, semanticCurrent } = input;

    add(input, { hasValue, hasError, value, error, semanticCurrent });
  }

  for (const input of links) add(input);
  return rows;
}

function transferDependencyOrder(
  prepared: ReadonlyMap<ComputedNode<unknown>, PreparedComputedPublication>,
): Node<unknown>[] {
  const order: Node<unknown>[] = [];
  const state = new Map<Node<unknown>, "visiting" | "ready">();

  for (const root of prepared.keys()) {
    const pending: { node: Node<unknown>; sources?: readonly Node<unknown>[]; next: number }[] = [
      { node: root, next: 0 },
    ];

    while (pending.length > 0) {
      const entry = pending[pending.length - 1]!;
      const { node } = entry;

      if (entry.sources === undefined) {
        const status = state.get(node);

        if (status === "visiting")
          throw new TypeError("Reactive publication would create a dependency cycle");

        if (status === "ready") {
          pending.pop();
          continue;
        }

        state.set(node, "visiting");
        entry.sources =
          node.kind === "signal" ? [] : (prepared.get(node)?.sources ?? node.dependencies);
      }

      const next = entry.sources[entry.next++];

      if (next !== undefined) pending.push({ node: next, next: 0 });
      else {
        state.set(node, "ready");
        order.push(node);
        pending.pop();
      }
    }
  }

  return order;
}

function prepareTransferLiveEdges(
  staged: ReadonlyMap<ComputedNode<unknown>, PreparedComputedPublication>,
): readonly PreparedLiveEdges[] {
  const edges = new Map<Node<unknown>, Map<ComputedNode<unknown>, number>>();
  const refs = new Map<Node<unknown>, number>();
  const live = new Map<Node<unknown>, boolean>();
  const queue: Node<unknown>[] = [];
  const update = (source: Node<unknown>, dependent: ComputedNode<unknown>, delta: number): void => {
    let dependents = edges.get(source);

    if (dependents === undefined) {
      dependents = new Map(source.dependents);
      edges.set(source, dependents);
    }

    const count = (dependents.get(dependent) ?? 0) + delta;

    if (count < 0) throw new TypeError("Reactive publication has an inconsistent live edge");

    if (count === 0) dependents.delete(dependent);
    else dependents.set(dependent, count);

    refs.set(source, (refs.get(source) ?? source.liveDependentRefs) + delta);
    queue.push(source);
  };

  for (const { node, sources } of staged.values()) {
    if (!node.live) continue;
    const previous = new Set(node.dependencies);
    const incoming = new Set(sources);

    for (const source of previous) if (!incoming.has(source)) update(source, node, -1);
    for (const source of incoming) if (!previous.has(source)) update(source, node, 1);
  }

  for (let index = 0; index < queue.length; index += 1) {
    const node = queue[index]!;
    const needed = node.watcherRefs + (refs.get(node) ?? node.liveDependentRefs) > 0;

    if (needed === (live.get(node) ?? node.live)) continue;
    live.set(node, needed);

    if (node.kind === "computed") {
      for (const source of staged.get(node)?.sources ?? node.dependencies)
        update(source, node, needed ? 1 : -1);
    }
  }

  return [...edges].map(([node, dependents]) => {
    const previousEdges = [...node.dependents];
    const previousRefs = node.liveDependentRefs;
    const previousWatchers = node.watcherRefs;
    const previousLive = node.live;
    const nextLive = live.get(node) ?? previousLive;

    return {
      node,
      dependents,
      refs: refs.get(node)!,
      live: nextLive,
      changedLive: nextLive !== previousLive,
      current: () =>
        node.live === previousLive &&
        node.liveDependentRefs === previousRefs &&
        node.watcherRefs === previousWatchers &&
        node.dependents.size === previousEdges.length &&
        previousEdges.every(([dependent, count]) => node.dependents.get(dependent) === count),
    };
  });
}

function prepareComputedDependencies(
  staged: ReadonlyMap<ComputedNode<unknown>, PreparedComputedPublication>,
  order: readonly Node<unknown>[],
  stateTokens: ReadonlyMap<Node<unknown>, number>,
): void {
  let shared: Map<ComputedNode<unknown>, readonly DependencyRevision[]> | undefined;

  for (const node of order) {
    if (node.kind !== "computed") continue;
    const row = staged.get(node);

    if (row === undefined) continue;
    let graphId = node.explicitGraphId;

    for (const source of row.sources) {
      const sourceRow = source.kind === "computed" ? staged.get(source) : undefined;
      const sourceGraph = sourceRow === undefined ? source.graphId : sourceRow.graphId;

      if (sourceGraph !== undefined) {
        if (graphId === undefined) graphId = sourceGraph;
        else if (graphId !== sourceGraph) throw new Fault("cross-graph", [graphId, sourceGraph]);
      }

      row.tokens.set(source, sourceRow?.token ?? stateTokens.get(source) ?? source.token);
    }

    row.graphId = graphId;
    if (row.cache === undefined) continue;

    const [first, second] = row.sources;
    const leading =
      row.sources.length === 2 && first?.kind === "signal" && second?.kind === "computed"
        ? first
        : undefined;
    const tail = leading && second?.kind === "computed" ? second : undefined;
    const previous = tail && shared?.get(tail);

    if (leading && previous) {
      row.baseline = {
        leading,
        leadingToken: row.tokens.get(leading),
        revisions: previous,
        semanticCurrent: row.cache.semanticCurrent,
      };
      continue;
    }

    const revisions: DependencyRevision[] = [];
    const pending: Node<unknown>[] = tail ? [tail] : [...row.sources];
    const seen = new Set<Node<unknown>>();

    for (let index = 0; index < pending.length; index += 1) {
      const source = pending[index]!;

      if (seen.has(source)) continue;
      seen.add(source);
      const sourceRow = source.kind === "computed" ? staged.get(source) : undefined;
      const sources =
        source.kind === "computed" ? (sourceRow?.sources ?? source.dependencies) : undefined;

      revisions.push({
        node: source,
        sources,
        token: sourceRow?.token ?? stateTokens.get(source) ?? source.token,
      });
      if (sources !== undefined) for (const nested of sources) pending.push(nested);
    }

    if (leading && tail) {
      (shared ??= new Map()).set(tail, revisions);
      row.baseline = {
        leading,
        leadingToken: row.tokens.get(leading),
        revisions,
        semanticCurrent: row.cache.semanticCurrent,
      };
    } else row.baseline = { revisions, semanticCurrent: row.cache.semanticCurrent };
  }
}

function deliverReactivePublication(
  edges: readonly PreparedLiveEdges[],
  seeds: readonly Node<unknown>[],
  changed: ReadonlySet<ComputedNode<unknown>>,
): void {
  const errors: unknown[] = [];
  const deliver = ({ node, live }: PreparedLiveEdges): void => {
    try {
      invokeLifecycle(node, live ? node.watchedCallback : node.unwatchedCallback);
    } catch (error) {
      errors.push(error);
    }

    notifyLiveness(node, live);
  };

  propagation.batchDepth += 1;

  try {
    for (let index = edges.length - 1; index >= 0; index -= 1) {
      const edge = edges[index]!;

      if (edge.changedLive && !edge.live) deliver(edge);
    }

    for (const edge of edges) if (edge.changedLive && edge.live) deliver(edge);
  } finally {
    propagation.batchDepth -= 1;
  }

  const actualSeeds = [...seeds, ...propagation.batchSeeds];

  propagation.batchSeeds.clear();

  try {
    if (actualSeeds.length !== 0) beginPropagation(actualSeeds, changed);
  } catch (error) {
    errors.push(error);
  }

  throwOrAggregate(errors);
}

function prepareReactivePublication(
  writes: readonly StatePublicationWrite[],
  adoptions: readonly ComputedPublicationAdoption[] = [],
  links: readonly ComputedPublicationLink[] = [],
) {
  if (!transferQuiescent()) throw new TypeError("Reactive publication requires a quiescent graph");

  const seen = new Set<SignalNode<unknown>>();
  const rows = writes.map(({ target, construction, value }) => {
    const node = requireConstruction(target, construction);

    if (node.kind !== "signal") throw new TypeError("Reactive publication requires native State");
    if (seen.has(node)) throw new TypeError("State publication writes the same State twice");
    seen.add(node);
    return { node, value };
  });
  const computed = stageComputedPublication(adoptions, links);
  const order = transferDependencyOrder(computed);
  const witness = captureReactiveTransfer([
    ...rows.map(({ node }) => node.api),
    ...order.map((node) => node.api),
  ]);
  const prepared = rows.map(({ node, value }) => ({
    node,
    value,
    changed: !invokeStateEquals(node, node.value, value),
  }));
  const stateTokens = new Map<Node<unknown>, number>(
    prepared.map(({ node, changed }) => [node, node.token + (changed ? 1 : 0)]),
  );
  const changedComputed = new Set<ComputedNode<unknown>>();

  for (const row of computed.values()) {
    const { node, cache } = row;

    if (cache === undefined) continue;
    const same =
      node.hasRun &&
      node.hasValue === cache.hasValue &&
      node.hasError === cache.hasError &&
      (!cache.hasError || Object.is(node.error, cache.error)) &&
      (!cache.hasValue || invokeStateEquals(node, node.value, cache.value));

    if (!same) {
      row.token += 1;
      changedComputed.add(node);
    }
  }

  if (!witness.current()) throw new TypeError("Reactive publication changed during equality");
  prepareComputedDependencies(computed, order, stateTokens);
  const liveEdges = prepareTransferLiveEdges(computed);
  const preparedComputed = [...computed.values()];
  const seeds: Node<unknown>[] = [
    ...prepared.filter((row) => row.changed).map((row) => row.node),
    ...changedComputed,
  ];
  let published = false;
  let delivered = false;
  const current = (): boolean =>
    !published &&
    preparedComputed.every(
      (row) => row.edgesCurrent() && row.baseline?.semanticCurrent?.() !== false,
    ) &&
    liveEdges.every((edge) => edge.current()) &&
    witness.current();

  if (!current()) throw new TypeError("Reactive publication became stale during preparation");
  return Object.freeze({
    current,
    publish(): void {
      if (published) throw new TypeError("State publication was already applied");
      validatedTotals = undefined;
      published = true;
      unchangedSignals = undefined;

      for (let index = 0; index < prepared.length; index += 1) {
        const { node, value, changed } = prepared[index]!;

        node.writeEpoch += 1;
        if (changed) installNodeValue(node, value);
      }

      for (let index = 0; index < preparedComputed.length; index += 1) {
        const { node, sources, cache, tokens, baseline, graphId, token } = preparedComputed[index]!;

        checkNewEdges(node, sources);
        node.validatedSignals = undefined;
        node.dependencies = sources;
        node.dependencyTokens = tokens;
        node.capturedReadTokens = tokens;
        checksByOwner.delete(node);
        node.graphId = graphId;
        node.changedDuringReads = false;
        if (cache === undefined) continue;
        node.hasRun = true;
        node.hasValue = cache.hasValue;
        node.hasError = cache.hasError;
        node.value = cache.value;
        node.sample += 1;
        node.error = cache.error;
        node.marked = false;
        node.token = token;
        node.adoptedBaseline = baseline;
      }

      for (let index = 0; index < liveEdges.length; index += 1) {
        const { node, dependents, refs, live } = liveEdges[index]!;

        node.dependents = dependents;
        node.liveDependentRefs = refs;
        node.live = live;

        if (!live && node.kind === "computed") {
          node.marked = false;
          node.validatedWhileLive = false;
        }
      }
    },
    notify(): void {
      if (!published || delivered)
        throw new TypeError("State publication has no pending notification");

      delivered = true;
      deliverReactivePublication(liveEdges, seeds, changedComputed);
    },
  });
}

function removeListener<T extends { slot: number }>(list: ListenerList<T>, record: T): void {
  const { slots } = list;

  slots[record.slot] = undefined;
  record.slot = -1;
  list.size -= 1;

  if (list.size === 0) {
    slots.length = 0;
    return;
  }

  if (list.size * 2 <= slots.length) {
    let index = 0;

    for (const listener of slots) {
      if (listener === undefined) continue;
      listener.slot = index;
      slots[index++] = listener;
    }

    slots.length = index;
  }
}

function removeWatchRecord(node: Node<unknown>, record: WatchRecord): void {
  if (!record.active) return;
  record.active = false;
  const watchers = node.watchers;

  if (watchers !== undefined) {
    removeListener(watchers, record);
    if (watchers.size === 0) node.watchers = undefined;
  }

  node.watcherRefs = Math.max(0, node.watcherRefs - 1);
  if (node.live && node.watcherRefs + node.liveDependentRefs === 0) deactivate(node);
}

/** Register the eager no-argument watcher used by {@link watch}. */
export function watchReadable(source: Readable<unknown>, observer: () => void): Unsubscribe {
  return withLifecycleErrors(() => {
    const node = nodeFor(source);

    // The convenience watcher eagerly establishes a computed and permits
    // writes delivered on the next propagation pass.
    if (node.kind === "computed") readNode(node, false);

    const watchers = (node.watchers ??= { slots: [], size: 0 });
    const record: WatchRecord = {
      source: node,
      observer,
      slot: watchers.slots.length,
      active: true,
    };

    watchers.slots.push(record);
    watchers.size += 1;
    node.watcherRefs += 1;
    if (!node.live) activate(node);

    let unsubscribed = false;

    return () => {
      withLifecycleErrors(() => {
        if (unsubscribed) return;
        unsubscribed = true;
        removeWatchRecord(node, record);
      });
    };
  });
}

function removeSubscriptionRecord(node: Node<unknown>, record: SubscriptionRecord): void {
  if (!record.active) return;
  record.active = false;
  record.lastValue = undefined;
  record.comparison = undefined;
  const subscriptions = node.subscriptions;

  if (subscriptions !== undefined) {
    removeListener(subscriptions, record);

    if (subscriptions.size === 0) {
      node.subscriptions = undefined;
      node.subscriptionScope?.readables.delete(node.api);
    }
  }

  node.watcherRefs = Math.max(0, node.watcherRefs - 1);
  if (node.live && node.watcherRefs + node.liveDependentRefs === 0) deactivate(node);
}

function assertSubscriptionOpen(node: Node<unknown>, record?: SubscriptionRecord): void {
  if (node.subscriptionScope?.closed || record?.active === false)
    throw new Fault("disposed", [node.name]);
}

/** Register a value subscription with immediate initial delivery. */
export function subscribeReadable<T>(
  source: Readable<T>,
  observer: (value: T) => void,
): Unsubscribe {
  let completed = false;
  let node: Node<unknown> | undefined;
  let record: SubscriptionRecord | undefined;

  try {
    const result = withLifecycleErrors(() => {
      const sourceNode = nodeFor(source) as Node<unknown>;

      node = sourceNode;

      if (typeof observer !== "function")
        throw new TypeError("Subscription observer must be a function");

      // Initial evaluation and delivery are isolated from an enclosing
      // computed. Register before delivery so writes made by that callback
      // are observed, but defer those writes through subscriptionDeliveryDepth
      // to avoid recursive callback entry.
      assertSubscriptionOpen(sourceNode);
      untrack(() => readNode(sourceNode, false));
      assertSubscriptionOpen(sourceNode);

      const subscriptions = (sourceNode.subscriptions ??= { slots: [], size: 0 });
      const subscription: SubscriptionRecord = {
        source: sourceNode,
        observer: observer as (value: unknown) => void,
        lastToken: sourceNode.token,
        lastSample: sampleVersion(sourceNode),
        lastValue: undefined,
        slot: subscriptions.slots.length,
        active: true,
        initializing: true,
      };

      record = subscription;
      subscriptions.slots.push(subscription);
      subscriptions.size += 1;
      sourceNode.subscriptionScope?.readables.add(sourceNode.api);
      sourceNode.watcherRefs += 1;
      if (!sourceNode.live) activate(sourceNode);
      assertSubscriptionOpen(sourceNode, subscription);

      // A watched lifecycle callback can synchronously write this source. The
      // value delivered to the subscriber is the value after that activation
      // has settled, not the pre-activation seed.
      const initialValue = untrack(() => readNode(sourceNode, false));

      assertSubscriptionOpen(sourceNode, subscription);

      subscription.lastToken = sourceNode.token;
      subscription.lastSample = sampleVersion(sourceNode);
      subscription.lastValue = initialValue;
      subscriptionDeliveryDepth += 1;
      let initialFailure: unknown;
      let failed = false;

      try {
        untrack(() => observer(initialValue as T));
      } catch (error) {
        failed = true;
        initialFailure = error;
      } finally {
        subscriptionDeliveryDepth -= 1;
      }

      subscription.initializing = false;

      // An initial callback may have queued writes before failing. Remove the
      // failed subscriber first, then drain those writes so existing live
      // observers still see the committed state before the failure escapes.
      if (failed) removeSubscriptionRecord(sourceNode, subscription);
      let propagationFailure: unknown;
      let propagationFailed = false;

      if (subscriptionDeliveryDepth === 0 && propagation.batchDepth === 0) {
        try {
          beginPropagation([]);
        } catch (error) {
          propagationFailed = true;
          propagationFailure = error;
        }
      }

      if (failed || propagationFailed) {
        const failures = [
          ...(failed ? [initialFailure] : []),
          ...(propagationFailed ? [propagationFailure] : []),
        ];

        throwOrAggregate(failures);
      }

      let unsubscribed = false;

      return () => {
        withLifecycleErrors(() => {
          if (unsubscribed) return;
          unsubscribed = true;
          removeSubscriptionRecord(sourceNode, subscription);
        });
      };
    });

    completed = true;
    return result;
  } finally {
    if (!completed && node !== undefined && record !== undefined && record.active) {
      // The wrapper reports lifecycle errors after its callback returns. If
      // that makes setup fail, remove the record before the error escapes.
      removeSubscriptionRecord(node, record);
    }
  }
}

function initializeNodeBase<T, K extends Node<T>["kind"]>(
  api: Readable<T>,
  kind: K,
  options: SignalOptions<T>,
): NodeBase<T> & { readonly kind: K } {
  const invalid = "Signal options are invalid";

  if (!isObject(options) || typeof options === "function" || Array.isArray(options))
    throw new TypeError(invalid);

  const equals = options.equals;

  if (equals !== undefined && typeof equals !== "function") throw new TypeError(invalid);

  const label = options.label;

  if (label !== undefined && typeof label !== "string") throw new TypeError(invalid);

  const watchedCallback = options[watched];

  if (watchedCallback !== undefined && typeof watchedCallback !== "function")
    throw new TypeError(invalid);

  const unwatchedCallback = options[unwatched];

  if (unwatchedCallback !== undefined && typeof unwatchedCallback !== "function")
    throw new TypeError(invalid);

  return {
    kind,
    name: label ?? `#${anonymousReadableId++}`,
    api,
    equals: equals ?? Object.is,
    dependents: new Map(),
    canonicalWatchers: new Set(),
    observers: new Set(),
    watchedCallback,
    unwatchedCallback,
    livenessObservers: new Set(),
    readObservers: new Set(),
    token: 0,
    liveDependentRefs: 0,
    watcherRefs: 0,
    live: false,
  };
}

export function initializeSignalNode<T>(
  api: WritableSignal<T>,
  initial: T,
  options: SignalOptions<T>,
): SignalNode<T> {
  const node: SignalNode<T> = {
    ...initializeNodeBase(api, "signal", options),
    value: initial,
    writeEpoch: 0,
  };

  nodeByReadable.set(api, node as Node<unknown>);
  return node;
}

export function initializeComputedNode<T>(
  api: Computed<T>,
  compute: (this: Computed<T>) => T,
  options: ComputedOptions<T>,
): ComputedNode<T> {
  if (typeof compute !== "function") throw new TypeError("Computed callback must be a function");

  const node: ComputedNode<T> = {
    ...initializeNodeBase(api, "computed", options),
    sample: 0,
    compute,
    dependencies: [],
    dependencyTokens: new Map(),
    hasRun: false,
    hasValue: false,
    hasError: false,
    value: undefined,
    error: undefined,
    computing: false,
    marked: false,
    validatedWhileLive: false,
  };

  nodeByReadable.set(api, node as Node<unknown>);
  return node;
}

function watcherState(watcher: Watcher): WatcherState {
  const state = watcherStates.get(watcher);

  if (state === undefined) throw new TypeError("Invalid Signal.subtle.Watcher receiver");
  return state;
}

function observerState(observer: Observer): ObserverState {
  const state = observerStates.get(observer);

  if (state === undefined) throw new TypeError("Invalid Aeolia observer receiver");
  return state;
}

function markCanonicalPending(watcher: Watcher, source: Node<unknown>): void {
  const state = watcherState(watcher);

  state.pending.add(source);
  if (source.kind !== "computed" || state.singlePending === "scan") return;
  const previous = state.singlePending;

  state.singlePending = previous?.marked && previous !== source ? "scan" : source;
}

function notifyCanonicalWatcher(watcher: Watcher): void {
  const state = watcherState(watcher);

  if (!state.armed) return;
  state.armed = false;
  const previousDepth = canonicalNotificationDepth;

  canonicalNotificationDepth = previousDepth + 1;

  try {
    state.notifyCallback.call(watcher);
  } finally {
    canonicalNotificationDepth = previousDepth;
  }
}

function attachCanonicalSource(watcher: Watcher, node: Node<unknown>): void {
  if (node.canonicalWatchers.has(watcher)) return;
  node.canonicalWatchers.add(watcher);
  node.watcherRefs += 1;
  if (!node.live) activate(node);
}

function detachCanonicalSource(watcher: Watcher, node: Node<unknown>): void {
  if (!node.canonicalWatchers.delete(watcher)) return;
  node.watcherRefs = Math.max(0, node.watcherRefs - 1);
  if (node.live && node.watcherRefs + node.liveDependentRefs === 0) deactivate(node);
}

/** Register a canonical watcher with the engine's singleton watcher tables. */
export function initializeWatcher(watcher: Watcher, notify: (this: Watcher) => void): void {
  if (typeof notify !== "function") throw new TypeError("Watcher notify must be a function");
  const state: WatcherState = {
    notifyCallback: notify,
    sources: new Set(),
    pending: new Set(),
    singlePending: undefined,
    armed: true,
  };

  watcherNodes.add(watcher);
  watcherStates.set(watcher, state);
  sourceNodesByWatcher.set(watcher, state.sources);
}

/** Attach canonical watcher sources and arm the watcher. */
export function watcherWatch(watcher: Watcher, signals: Signal<unknown>[]): void {
  withLifecycleErrors(() => {
    const state = watcherState(watcher);

    if (canonicalNotificationDepth > 0 && signals.length > 0) {
      throw new Fault("watcher-write");
    }

    if (signals.length === 0) {
      state.armed = true;
      return;
    }

    const nodes = signals.map((readable) => nodeFor(readable));

    for (const node of nodes) {
      state.sources.add(node);
      attachCanonicalSource(watcher, node);
    }

    state.armed = true;
  });
}

/** Detach canonical watcher sources. */
export function watcherUnwatch(watcher: Watcher, signals: Signal<unknown>[]): void {
  withLifecycleErrors(() => {
    const state = watcherState(watcher);

    if (canonicalNotificationDepth > 0) {
      throw new Fault("watcher-write");
    }

    const nodes = signals.map((readable) => nodeFor(readable));

    for (const node of nodes) {
      if (!state.sources.delete(node)) continue;
      state.pending.delete(node);
      if (state.singlePending === node) state.singlePending = undefined;
      detachCanonicalSource(watcher, node);
    }
  });
}

/** Return a snapshot of canonical watcher computed sources that are dirty. */
export function watcherGetPending(watcher: Watcher): Signal<unknown>[] {
  const state = watcherState(watcher);

  if (state.singlePending !== "scan") {
    return state.singlePending?.marked ? [state.singlePending.api as Signal<unknown>] : [];
  }

  const pending = [...state.pending].filter(
    (node): node is ComputedNode<unknown> =>
      state.sources.has(node) && node.kind === "computed" && node.marked,
  );

  if (pending.length <= 1) state.singlePending = pending[0];
  return pending.map((node) => node.api as Signal<unknown>);
}

/** Register the state for a framework-controlled observer. */
export function initializeObserver(observer: Observer, notify: (this: Observer) => void): void {
  if (typeof notify !== "function") throw new TypeError("Observer notify must be a function");
  observerStates.set(observer, {
    observer,
    notifyCallback: notify,
    dependencies: [],
    dependencyTokens: new Map(),
    pending: false,
    active: true,
    tracking: false,
  });
}

/** Evaluate observer work and replace its dynamic dependencies. */
export function observerTrack<T>(observer: Observer, run: () => T): T {
  const state = observerState(observer);

  if (!state.active) throw new Fault("disposed");

  if (
    observerNotificationDepth > 0 ||
    helperNotificationDepth > 0 ||
    canonicalNotificationDepth > 0
  ) {
    throw new Fault("watcher-read");
  }

  if (typeof run !== "function") throw new TypeError("Observer track callback must be a function");
  if (state.tracking) throw new Fault("cycle", ["observer"]);

  const frame: ComputationFrame = {
    owner: state,
    dependencies: [],
    firstReads: new Map(),
    dependencyTokens: new Map(),
    nextReadIndex: 0,
    reorderDependencies: false,
  };
  const previousTrackingSuppressed = trackingSuppressed;

  state.tracking = true;
  trackingStack.push(frame);
  trackingSuppressed = 0;
  let result!: T;
  let thrown: unknown;
  let succeeded = false;

  try {
    result = run();

    if (isPromiseLike(result)) thrown = new Fault("async-compute", ["observer"]);
    else succeeded = true;
  } catch (error) {
    thrown = error;
  } finally {
    if (trackingStack[trackingStack.length - 1] === frame) trackingStack.pop();
    else {
      const frameIndex = trackingStack.indexOf(frame);

      if (frameIndex >= 0) trackingStack.splice(frameIndex, 1);
    }

    trackingSuppressed = previousTrackingSuppressed;
    state.tracking = false;
  }

  if (state.active) {
    state.pending = false;
    pendingObserverNotifications.delete(state);
    orderDependencies(frame);
    replaceObserverDependencies(state, frame.dependencies, frame.dependencyTokens);

    for (const dependency of frame.dependencies) {
      if (dependency.token !== frame.dependencyTokens.get(dependency)) {
        state.pending = true;
        pendingObserverNotifications.add(state);
        break;
      }
    }
  }

  if (pendingObserverNotifications.has(state) && !propagation.inProgress) beginPropagation([]);
  if (!succeeded) throw thrown;
  return result;
}

/** Check observer dependencies without evaluating the tracked callback. */
export function observerCheck(observer: Observer): boolean {
  const state = observerState(observer);

  if (!state.active) return false;

  if (
    observerNotificationDepth > 0 ||
    helperNotificationDepth > 0 ||
    canonicalNotificationDepth > 0
  ) {
    throw new Fault("watcher-read");
  }

  let changed = false;

  try {
    changed = dependenciesChanged(state.dependencies, state.dependencyTokens);
  } finally {
    state.pending = false;
    pendingObserverNotifications.delete(state);
  }

  return changed;
}

/** Dispose a framework-controlled observer and detach all its sources. */
export function observerDispose(observer: Observer): void {
  const state = observerState(observer);

  if (!state.active) return;
  state.active = false;
  state.pending = false;
  pendingObserverNotifications.delete(state);
  const dependencies = state.dependencies;

  state.dependencies = [];
  state.dependencyTokens = new Map();
  for (const dependency of dependencies) detachObserver(state, dependency);
}

/** Queue a callback for the post-propagation handoff. */
export function afterPropagation(callback: () => void): Unsubscribe {
  if (typeof callback !== "function")
    throw new TypeError("After-propagation callback must be a function");

  afterPropagationQueue.add(callback);

  if (!propagation.inProgress && propagation.batchDepth === 0) {
    beginPropagation([]);
  }

  let active = true;

  return () => {
    if (!active) return;
    active = false;
    afterPropagationQueue.delete(callback);
  };
}

/** Test canonical watcher identity without importing the watcher constructor. */
export function isWatcher(value: unknown): value is Watcher {
  return isObject(value) && watcherNodes.has(value);
}

/** Test whether a value is backed by a state node in the canonical registry. */
export function isState(value: unknown): boolean {
  return isObject(value) && nodeByReadable.get(value)?.kind === "signal";
}

/** Test whether a value is backed by a computed node in the canonical registry. */
export function isComputed(value: unknown): boolean {
  return isObject(value) && nodeByReadable.get(value)?.kind === "computed";
}

/** Return the current computed owner, if dependency collection is active. */
export function currentComputed(): Computed<unknown> | null {
  if (trackingSuppressed > 0) return null;
  const owner = trackingStack[trackingStack.length - 1]?.owner;

  return owner !== undefined && "kind" in owner ? (owner.api as Computed<unknown>) : null;
}

/** Run a callback while suppressing dependency collection. */
export function untrack<T>(run: () => T): T {
  const previous = trackingSuppressed;

  trackingSuppressed += 1;

  try {
    return run();
  } finally {
    trackingSuppressed = previous;
  }
}

/** Run synchronous teardown while rejecting every reactive state write. */
export function withoutWrites<T>(run: () => T): T {
  if (typeof run !== "function") throw new TypeError("Read-only callback must be a function");
  writeRefusalDepth += 1;

  try {
    return run();
  } finally {
    writeRefusalDepth -= 1;
  }
}

/** Reject a state write when a read-only scope is active. */
export function ensureWritesAllowed<T>(node: Node<T>): void {
  if (writeRefusalDepth > 0) throw writeForbiddenFault(node);
}

/** Return a canonical readable's immediate sources without evaluating it. */
export function introspectSources(source: Computed<unknown> | Watcher): Signal<unknown>[] {
  if (isWatcher(source)) {
    return introspectWatcherSources(source);
  }

  return introspectComputedSources(source);
}

/** Return a canonical computed's immediate sources without evaluating it. */
export function introspectComputedSources(source: Computed<unknown>): Signal<unknown>[] {
  const node = nodeFor(source);

  if (node.kind !== "computed") throw new TypeError("Expected a Signal.Computed or Watcher");
  return [...node.dependencies].map((item) => item.api as Signal<unknown>);
}

/** Return a canonical watcher's attached sources without evaluating them. */
export function introspectWatcherSources(source: Watcher): Signal<unknown>[] {
  return [...(sourceNodesByWatcher.get(source) ?? [])].map((item) => item.api as Signal<unknown>);
}

/** Return a canonical readable's immediate sinks. */
export function introspectSinks(
  source: WritableSignal<unknown> | Computed<unknown>,
): (Signal<unknown> | Watcher)[] {
  const node = nodeFor(source);

  return [
    ...[...node.dependents.keys()].map((item) => item.api as Signal<unknown>),
    ...([...node.canonicalWatchers] as Watcher[]),
  ];
}

/** Test whether a computed or canonical watcher has at least one source. */
export function hasSources(source: Computed<unknown> | Watcher): boolean {
  return introspectSources(source).length !== 0;
}

/** Test whether a state or computed signal has at least one sink. */
export function hasSinks(source: WritableSignal<unknown> | Computed<unknown>): boolean {
  return introspectSinks(source).length !== 0;
}

/** Batch writes and propagate their combined seeds when the outer batch ends. */
export function batch<T>(run: () => T): T {
  const parentDepth = propagation.batchDepth;

  propagation.batchDepth = parentDepth + 1;
  let result!: T;
  let failure: unknown;
  let failed = false;

  try {
    result = run();
  } catch (error) {
    failure = error;
    failed = true;
  } finally {
    propagation.batchDepth = parentDepth;

    if (parentDepth === 0 && (propagation.batchSeeds.size > 0 || afterPropagationQueue.size > 0)) {
      const seeds = [...propagation.batchSeeds];

      propagation.batchSeeds.clear();

      try {
        beginPropagation(seeds);
      } catch (error) {
        failure = failed ? new AggregateError([failure, error], "Aeolia batch failed") : error;
        failed = true;
      }
    }
  }

  if (failed) throw failure;
  return result;
}

/** Bind graph identity and optional fault reporting to a readable. */
export function bindReadable(readable: Readable<unknown>, binding: ReactiveGraphBinding): void {
  const node = nodeFor(readable);

  if (node.graphId != null && node.graphId !== binding.graphId) {
    throw new Fault("cross-graph", [node.graphId, binding.graphId]);
  }

  node.explicitGraphId = binding.graphId;
  node.graphId = binding.graphId;
  node.faultReporter = binding.reportFault;
}

/** Observe readable liveness transitions. */
export function onLivenessChange(
  readable: Readable<unknown>,
  observer: LivenessObserver,
): Unsubscribe {
  const node = nodeFor(readable);

  node.livenessObservers.add(observer);
  let active = true;

  return () => {
    if (!active) return;
    active = false;
    node.livenessObservers.delete(observer);
  };
}

/** Observe actual `get()` and `peek()` calls on a readable. */
export function onActualRead(readable: Readable<unknown>, observer: ReadObserver): Unsubscribe {
  const node = nodeFor(readable);

  node.readObservers.add(observer);
  let active = true;

  return () => {
    if (!active) return;
    active = false;
    node.readObservers.delete(observer);
  };
}

/** Read a writable state's committed value without invoking its public read path. */
export function signalValue<T>(source: WritableSignal<T>): T {
  const node = nodeFor(source);

  if (node.kind !== "signal") throw new TypeError("Expected a Signal.State");
  return node.value;
}

/** Run code while rejecting reactive reads made by an optimistic predictor. */
export function withPredictionReadRefusal<T>(run: () => T): T {
  const previousPredictionDepth = predictionReadRefusalDepth;
  const previousTrackingSuppressed = trackingSuppressed;

  predictionReadRefusalDepth += 1;
  trackingSuppressed += 1;

  try {
    return run();
  } finally {
    trackingSuppressed = previousTrackingSuppressed;
    predictionReadRefusalDepth = previousPredictionDepth;
  }
}

/**
 * Graph identity and fault reporting assigned to a readable by Aeolia's graph
 * integration.
 *
 * This interface is an internal module boundary. It is exported from this
 * module for the graph runtime, but is not part of the package root API.
 */
export interface ReactiveGraphBinding {
  /** Identifier used to reject reactive reads that cross graph boundaries. */
  readonly graphId: string;

  /** Optional graph callback used to route faults associated with this readable. */
  readonly reportFault?: FaultReporter;
}

/**
 * Internal hooks used by the graph runtime.
 *
 * These hooks are exported from the module for implementation composition and
 * are intentionally omitted from the package root. They are not a stable
 * application API.
 */
export const __internal = Object.freeze({
  /** Reject forbidden managed writes before their non-signal bookkeeping changes. */
  assertWritesAllowed: (readable: Readable<unknown>): void => {
    const node = nodeFor(readable);

    ensureWritesAllowed(node);

    if (canonicalNotificationDepth > 0 || observerNotificationDepth > 0)
      throw watcherWriteFault(node);
  },

  /** Batch writes and propagate their combined seeds when the outer batch ends. */
  batch,

  /** Bind a readable to a graph identity and optional asynchronous fault sink. */
  bindReadable,

  bindSubscriptionScope(
    readable: Readable<unknown>,
    scope: NonNullable<NodeBase<unknown>["subscriptionScope"]>,
  ): void {
    const node = nodeFor(readable);

    node.subscriptionScope = scope;
  },

  retireSubscriptions(readable: Readable<unknown>): void {
    const node = nodeFor(readable);

    withLifecycleErrors(() => {
      for (const record of node.subscriptions?.slots.slice() ?? []) {
        if (record !== undefined) removeSubscriptionRecord(node, record);
      }
    });
  },

  /** Report whether the active computation stack contains a live computation. */
  isCurrentComputationLive: (): boolean | undefined =>
    trackingStack.length === 0
      ? undefined
      : trackingStack.some((frame) => "kind" in frame.owner && frame.owner.live),

  /** Report whether a readable currently has a live descendant. */
  isLive: (readable: Readable<unknown>): boolean => nodeFor(readable).live,

  /** Report whether a watcher callback is currently being notified. */
  isNotifying: (): boolean =>
    helperNotificationDepth > 0 || canonicalNotificationDepth > 0 || observerNotificationDepth > 0,

  /** Report whether the graph is checking computed staleness rather than reading user state. */
  isStalenessWalk: (): boolean => stalenessWalkDepth > 0,

  /** Observe actual `get()` and `peek()` calls on a readable. */
  onActualRead,

  /** Observe transitions into and out of the live state. */
  onLivenessChange,

  /** Evaluate equality separately from publication in a managed batch. */
  prepareStateWrite,

  /** Guard native State revisions without reading the reactive graph. */
  captureStateRevisions(sources: readonly WritableSignal<unknown>[]): () => boolean {
    const rows = sources.map((source) => {
      const node = transferNode(source);

      if (node.kind !== "signal") throw new TypeError("Expected a native State");
      return { node, epoch: node.writeEpoch };
    });

    return () => rows.every(({ node, epoch }) => node.writeEpoch === epoch);
  },

  /** Recognize a browser State that has already received a local write. */
  stateWasWritten(source: WritableSignal<unknown>): boolean {
    const node = transferNode(source);

    if (node.kind !== "signal") throw new TypeError("Expected a native State");
    return node.writeEpoch !== 0;
  },

  /** Prepare native State writes for receiver-wide publication before notification. */
  prepareReactivePublication,

  /** Read a closing Store's visible value without activating its read observers. */
  readForTerminalCapture<T>(readable: Readable<T>, current: () => boolean): T {
    const node = nodeFor(readable);

    terminalReadDepth += 1;

    try {
      return untrack(() => readNode(node, false));
    } finally {
      terminalReadDepth -= 1;

      if (node.kind === "computed" && !current()) {
        validatedTotals = undefined;
        node.hasRun = false;
        node.marked = true;
        for (const watcher of node.canonicalWatchers) watcherState(watcher).singlePending = "scan";
        node.adoptedBaseline = undefined;
      }
    }
  },

  /** Capture the current native cached dependency closure without evaluating it. */
  captureReactiveTransfer,

  /** Read a writable signal's committed value without invoking its public read path. */
  signalValue,

  /** Run code while rejecting reactive reads made by an optimistic predictor. */
  withPredictionReadRefusal,
});
