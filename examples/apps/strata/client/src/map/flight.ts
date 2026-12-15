// A flight of the camera (a step's view, the lease switch) goes through many cameras on the way, and MapLibre asks for the tiles of each, to cancel them at the next
// frame: the connections and the engine's statements are spent on tiles that never get drawn, and the tiles of the place the camera is going to wait behind them.
// So while the camera flies the tile sources are held (what is drawn is what they hold, stretched), the tiles of the destination are asked for at once, at the
// first moment, and the sources are let go shortly before the camera arrives, when the tiles are in and MapLibre's own request for them is answered from what was asked.
import { coveringTiles, tileZoom, type Bounds } from "./coverage";

/** The camera a flight ends at. */
export interface Destination {
  center: [number, number];
  zoom: number;
  pitch?: number;
  bearing?: number;
}

/** How a source draws its tiles (MapLibre's own fields of a tile source). */
export interface SourceShape {
  minzoom: number;
  maxzoom: number;
  tileSize: number;
}

const MAX_LAT = 85.0511287798;

/**
 * The longitude and latitude of the edges of the flat view a camera has over a canvas. A tilted or turned view shows more than this (the far ground, the corners), but
 * those tiles are of other zooms or are drawn at the edge: what is asked for ahead is the ground under the middle of the view, which every such view needs, and a
 * larger box would be a tile in three that is never used.
 */
export function viewBox(dest: Destination, size: { width: number; height: number }): Bounds {
  const world = 512 * 2 ** dest.zoom;
  const w = size.width;
  const h = size.height;
  const [lng, lat] = dest.center;
  const merc = (la: number) => (1 - Math.log(Math.tan((Math.max(-MAX_LAT, Math.min(MAX_LAT, la)) * Math.PI) / 180) + 1 / Math.cos((Math.max(-MAX_LAT, Math.min(MAX_LAT, la)) * Math.PI) / 180)) / Math.PI) / 2;
  const unmerc = (y: number) => (Math.atan(Math.sinh(Math.PI * (1 - 2 * y))) * 180) / Math.PI;
  const y = merc(lat);
  const dy = h / 2 / world;
  const dx = (w / 2 / world) * 360;
  return [lng - dx, unmerc(Math.min(1, y + dy)), lng + dx, unmerc(Math.max(0, y - dy))];
}

/** The tiles a source needs for the camera a flight ends at: the same rule the map covers a view by (coverage.ts), over the box of that camera. */
export function destinationTiles(dest: Destination, size: { width: number; height: number }, source: SourceShape): string[] {
  return coveringTiles(viewBox(dest, size), dest.zoom, source);
}

export interface FlightDeps {
  /** Hold the sources of the tiles: no new tile is asked for until they are let go. */
  hold(): void;
  release(): void;
  /** Ask for the tiles of the destination now. */
  prefetch(dest: Destination): void;
  /** Whether the camera is where its tiles are the destination's: it draws every held source at the zoom the destination does, and is within a view of it. */
  arrived(dest: Destination): boolean;
  setTimer(fn: () => void, ms: number): unknown;
  clearTimer(t: unknown): void;
}

/**
 * When, in a flight of `durationMs`, the sources are let go if the camera has not told us it is there: after the flight should have ended, so a flight that stops
 * without a word (a camera that is taken, an event that does not come) never leaves the map without tiles. The camera arriving is what lets them go: see `tick`.
 */
export function releaseAt(durationMs: number): number {
  return durationMs + 300;
}

/**
 * Whether a flight between two cameras is held and asked ahead for. A tilted camera covers ground of several zooms at once (the far tiles are of lower zooms, the
 * terrain asks for its ancestors), so there is no one list of tiles that is the destination's, and holding the sources only makes the map ask twice: measured on the
 * step that tilts the map over the terrain, it asked for 2x the tiles and arrived later. Flat to flat, the case the gate is for, it asked for 40% fewer.
 */
export function holdsFor(from: { pitch?: number }, to: { pitch?: number }): boolean {
  return (from.pitch ?? 0) === 0 && (to.pitch ?? 0) === 0;
}

/**
 * The state of one flight. `start` asks for the tiles of the destination and holds the sources; they are let go shortly before the camera arrives, when it arrives,
 * when another flight begins, or when the viewer takes the camera. `settle` is for a source that is added during the flight: it is held too.
 */
export class Flight {
  private timer: unknown = null;
  private active = false;
  private dest: Destination | null = null;

  constructor(private deps: FlightDeps) {}

  get flying(): boolean {
    return this.active;
  }

  start(dest: Destination, durationMs: number): void {
    this.end();
    this.active = true;
    this.dest = dest;
    this.deps.prefetch(dest);
    this.deps.hold();
    this.timer = this.deps.setTimer(() => this.end(), releaseAt(durationMs));
  }

  /** The camera moved: the sources are let go once it is where the destination's tiles are, which is before the end of an eased flight. */
  tick(): void {
    if (this.active && this.dest && this.deps.arrived(this.dest)) this.end();
  }

  /** Sources made during the flight are held like the rest, and ask for their tiles of the destination. */
  settle(dest: Destination | null): void {
    if (!this.active) return;
    if (dest) this.deps.prefetch(dest);
    this.deps.hold();
  }

  end(): void {
    if (this.timer !== null) this.deps.clearTimer(this.timer);
    this.timer = null;
    if (!this.active) return;
    this.active = false;
    this.deps.release();
  }
}

/**
 * Tiles asked for ahead of the map, each used once: the map's own request for a tile is answered from here when it comes. A tile that is not asked for within
 * `ttlMs` is dropped (the camera went elsewhere), and the oldest go first when there are more than `max`.
 */
export class TilePrefetch<T> {
  private held = new Map<string, { value: Promise<T>; at: number }>();

  constructor(
    private ttlMs = 20_000,
    private max = 600,
    private now: () => number = () => Date.now(),
  ) {}

  has(url: string): boolean {
    return this.fresh(url) !== undefined;
  }

  put(url: string, value: Promise<T>): void {
    // A prefetch that fails is no answer: the map asks for the tile itself.
    value.catch(() => this.held.delete(url));
    this.held.delete(url);
    this.held.set(url, { value, at: this.now() });
    while (this.held.size > this.max) this.held.delete(this.held.keys().next().value as string);
  }

  /** The answer asked for ahead, once; undefined when there is none. */
  take(url: string): Promise<T> | undefined {
    const h = this.fresh(url);
    this.held.delete(url);
    return h?.value;
  }

  clear(): number {
    const n = this.held.size;
    this.held.clear();
    return n;
  }

  private fresh(url: string): { value: Promise<T>; at: number } | undefined {
    const h = this.held.get(url);
    if (h && this.now() - h.at > this.ttlMs) {
      this.held.delete(url);
      return undefined;
    }
    return h;
  }
}

/** Whether a camera draws a source at the zoom a destination does, and is within a quarter of a view of it. */
export function atDestination(camera: { center: [number, number]; zoom: number }, dest: Destination, size: { width: number; height: number }, sources: readonly SourceShape[]): boolean {
  if (!sources.every((s) => tileZoom(camera.zoom, s) === tileZoom(dest.zoom, s))) return false;
  const [w, s, e, n] = viewBox(dest, size);
  // within a quarter of a view of it: the tiles the map then asks for are the destination's, give or take a row
  return Math.abs(camera.center[0] - dest.center[0]) <= (e - w) / 4 && Math.abs(camera.center[1] - dest.center[1]) <= (n - s) / 4;
}
