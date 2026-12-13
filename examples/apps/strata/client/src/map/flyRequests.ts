// A panel over the map asks the map to frame a box (a click on a ranked cell flies to it). The map stage is the one that moves the camera.

export interface FlyRequest {
  /** [west, south, east, north] */
  bounds: [number, number, number, number];
  /** The cell the box is about: the map outlines it. */
  cell?: string;
  /** A new request has a new number, so asking for the same box twice moves the camera twice. */
  n: number;
}

class FlyStore {
  private value: FlyRequest | null = null;
  private listeners = new Set<() => void>();
  private n = 0;

  subscribe = (fn: () => void): (() => void) => {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  };

  get = (): FlyRequest | null => this.value;

  request(bounds: [number, number, number, number], cell?: string): void {
    this.value = { bounds, cell, n: ++this.n };
    this.listeners.forEach((l) => l());
  }

  clear(): void {
    this.value = null;
  }
}

export const flyRequests = new FlyStore();
