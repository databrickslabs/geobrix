// Where the map is now, as the map says it: its zoom and centre follow the presenter's wheel, drag and the buttons, not the step's
// view (which is only where the camera starts). The map publishes at most once a frame; the readout and the level-of-detail legend read it.

export interface LiveCamera {
  zoom: number;
  center: [number, number];
}

class LiveCameraStore {
  private value: LiveCamera | null = null;
  private listeners = new Set<() => void>();
  /** Who published the value now: a map that is torn down clears only what it published, not what a newer map has since said. */
  private owner: object | null = null;

  subscribe = (fn: () => void): (() => void) => {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  };

  get = (): LiveCamera | null => this.value;

  /** Clears the camera if `owner` published it. */
  release(owner: object): void {
    if (this.owner === owner) {
      this.owner = null;
      this.set(null);
    }
  }

  set(next: LiveCamera | null, owner: object | null = null): void {
    if (next) this.owner = owner;
    const v = this.value;
    if (v === next || (v && next && v.zoom === next.zoom && v.center[0] === next.center[0] && v.center[1] === next.center[1])) return;
    this.value = next;
    this.listeners.forEach((l) => l());
  }
}

export const liveCamera = new LiveCameraStore();

/** A zoom as the readout writes it: one decimal. */
export const zoomText = (zoom: number): string => zoom.toFixed(1);
