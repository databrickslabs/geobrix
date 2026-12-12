// Where the map is now, as the map says it: its zoom and centre follow the presenter's wheel, drag and the buttons, not the step's
// view (which is only where the camera starts). The map publishes at most once a frame; the readout and the level-of-detail legend read it.

export interface LiveCamera {
  zoom: number;
  center: [number, number];
}

class LiveCameraStore {
  private value: LiveCamera | null = null;
  private listeners = new Set<() => void>();

  subscribe = (fn: () => void): (() => void) => {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  };

  get = (): LiveCamera | null => this.value;

  set(next: LiveCamera | null): void {
    const v = this.value;
    if (v === next || (v && next && v.zoom === next.zoom && v.center[0] === next.center[0] && v.center[1] === next.center[1])) return;
    this.value = next;
    this.listeners.forEach((l) => l());
  }
}

export const liveCamera = new LiveCameraStore();

/** A zoom as the readout writes it: one decimal. */
export const zoomText = (zoom: number): string => zoom.toFixed(1);
