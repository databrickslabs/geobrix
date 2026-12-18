// Reset map: the answer of the Genie Agent leaves the map, the step's layers go back to the state it opens in (the legend's switches, the layer switch), and, from the dock,
// the camera eases back to the step's own view. The dock and the legend ask; the map stage, which owns those states, does it. The conversation and its history are not touched.
import { answerStore } from "./answerStore";

export interface MapResetRequest {
  /** A new request has a new number, so a second reset on the same step is still seen. */
  n: number;
  /** The camera goes back to the step's view (the dock's Reset map); the legend's Clear and × leave it where it is. */
  camera: boolean;
}

class MapResetStore {
  private value: MapResetRequest = { n: 0, camera: false };
  private listeners = new Set<() => void>();

  subscribe = (fn: () => void): (() => void) => {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  };

  get = (): MapResetRequest => this.value;

  request(camera: boolean): void {
    answerStore.hide();
    this.value = { n: this.value.n + 1, camera };
    this.listeners.forEach((l) => l());
  }
}

export const mapReset = new MapResetStore();

/** The words of the control, the same wherever it is: the dock's button, the chip on the pill and in the header. */
export const RESET_TIP = "Reset map\nClear the answer from the map and go back to this step's view";
/** What the legend's Clear and × say they do: the same but for the camera. */
export const LEGEND_CLEAR_TIP = "Clear\nTakes the answer off the map and puts the step's layers back as they open. Reset map in the dock also returns the camera to the step's view";
