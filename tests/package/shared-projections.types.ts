import {
  capturePositionedStore,
  project,
  type Projection,
  type Readable,
  type StreamStore,
  type Store,
} from "aeolia";
import {
  observePositionedStoreCaptureState,
  type PositionedStoreCaptureNotice,
} from "aeolia/contract";

// @ts-expect-error The checkpoint observer is available only through the contract entry.
export type RootObserver = typeof import("aeolia").observePositionedStoreCaptureState;
// @ts-expect-error The notice type belongs to the same entry as its observer.
export type RootNotice = import("aeolia").PositionedStoreCaptureNotice;

export function packedCaptureTypes(
  source: StreamStore<number>,
): Readable<PositionedStoreCaptureNotice> {
  const checkpoint = capturePositionedStore(source, []);

  return observePositionedStoreCaptureState(checkpoint);
}

export function sharedProjectionTypes(source: StreamStore<number>, plain: Store<number>): void {
  const history: Projection<readonly number[]> = project(source, { kind: "accumulate", max: 10 });
  const summary: Projection<string> = project(source, {
    kind: "reduce",
    initial: "",
    step: (previous, item) => previous + item.toFixed(0),
  });

  // @ts-expect-error Numeric source items cannot satisfy a string reducer.
  project(source, {
    kind: "reduce",
    initial: "",
    step: (previous: string, item: string) => previous + item,
  });
  // @ts-expect-error A generic store has no stream session to project.
  project(plain, { kind: "accumulate", max: 10 });
  history.close();
  summary.close();
}
