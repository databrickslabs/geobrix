// The two preset AOIs the talk can switch between, and which one is chosen. Each carries the `aoi_name` the data lane keys its
// precomputed tables with, the polygon, and the camera view that frames it with about 15% padding (MapLibre zoom: 512 px tiles).
import escarpment from "../../config/escarpment_aoi.json";
import hero from "../../config/hero_aoi.json";
import type { Corner, DrawnOutline } from "./draw/machine";
import type { Step, View } from "./shell/types";

export type AoiName = "hero" | "escarpment";

export interface PresetAoi {
  name: AoiName;
  /** The words on the switch. */
  label: string;
  wkt: string;
  view: View;
}

/** The centre of a polygon's own box: the AOIs are lease-sized rectangles. */
function centreOf(coordinates: number[][][]): [number, number] {
  const ring = coordinates[0];
  const xs = ring.map((p) => p[0]);
  const ys = ring.map((p) => p[1]);
  return [Math.round(((Math.min(...xs) + Math.max(...xs)) / 2) * 1e6) / 1e6, Math.round(((Math.min(...ys) + Math.max(...ys)) / 2) * 1e6) / 1e6];
}

const mercY = (lat: number): number => Math.log(Math.tan(Math.PI / 4 + (lat * Math.PI) / 360));

/**
 * The zoom at which a polygon's box fills 70% of the smaller side of a 1600 x 750 stage (15% padding all round), to two decimals.
 * MapLibre zoom counts 512 px tiles. The act script's views of the AOI carry the same numbers; a test keeps them equal.
 */
export function fitZoom(coordinates: number[][][]): number {
  const ring = coordinates[0];
  const xs = ring.map((p) => p[0]);
  const ys = ring.map((p) => p[1]);
  const w = ((Math.max(...xs) - Math.min(...xs)) / 360) * 512;
  const h = ((mercY(Math.max(...ys)) - mercY(Math.min(...ys))) / (2 * Math.PI)) * 512;
  return Math.round(Math.min(Math.log2((1600 * 0.7) / w), Math.log2((750 * 0.7) / h)) * 100) / 100;
}

export const AOIS: Record<AoiName, PresetAoi> = {
  hero: { name: "hero", label: "Lease A: basin floor", wkt: hero.wkt, view: { center: centreOf(hero.coordinates), zoom: fitZoom(hero.coordinates) } },
  escarpment: { name: "escarpment", label: "Lease B: Pecos breaks", wkt: escarpment.wkt, view: { center: centreOf(escarpment.coordinates), zoom: fitZoom(escarpment.coordinates) } },
};

export const AOI_NAMES: readonly AoiName[] = ["hero", "escarpment"];
export const DEFAULT_AOI: AoiName = "hero";

/** The chosen AOI, kept for the session: the stats step and the engine step share it, and the map flies to it. */
export class AoiChoice {
  private value: AoiName = DEFAULT_AOI;
  private listeners = new Set<() => void>();

  subscribe = (fn: () => void): (() => void) => {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  };

  get = (): AoiName => this.value;

  set(name: AoiName): void {
    if (name === this.value) return;
    this.value = name;
    this.listeners.forEach((l) => l());
  }

  reset(): void {
    this.set(DEFAULT_AOI);
  }
}

export const aoiChoice = new AoiChoice();

/** An area the presenter drew, with the camera that frames it. */
export interface DrawnAoi {
  corners: Corner[];
  wkt: string;
  areaKm2: number;
  view: View;
}

export interface DrawnState {
  drawn: DrawnAoi | null;
  /** The drawn area is the current AOI (a lease button was not pressed since). */
  active: boolean;
}

const NO_DRAWN: DrawnState = { drawn: null, active: false };

/**
 * The camera that frames a drawn area. `fit` has the map frame the box in the room the panels leave (see `View.fit`); `center`
 * and `zoom` are the estimate: the zoom at which the area fills about 70% of a 750 px tall stage (the same padding as the
 * preset leases), or of 560 px of width when it is wide, kept between 9 and 15.
 */
export function viewForCorners(corners: Corner[]): View {
  const xs = corners.map((c) => c[0]);
  const ys = corners.map((c) => c[1]);
  const [w, e, s, n] = [Math.min(...xs), Math.max(...xs), Math.min(...ys), Math.max(...ys)];
  const lat = (s + n) / 2;
  const cos = Math.cos((lat * Math.PI) / 180);
  const zoomFor = (px: number, spanDeg: number, scale: number) => Math.log2((360 * px * scale) / (512 * Math.max(spanDeg, 1e-6)));
  const zoom = Math.min(zoomFor(750 * 0.7, n - s, cos), zoomFor(560, e - w, 1));
  return { center: [Math.round(((w + e) / 2) * 1e6) / 1e6, Math.round(lat * 1e6) / 1e6], zoom: Math.round(Math.max(9, Math.min(15, zoom)) * 10) / 10, fit: { bounds: [w, s, e, n], maxZoom: 15 } };
}

/** The area drawn on the map, kept for the session. It is the current AOI while `active`; a lease button makes the lease current again and keeps the drawing. */
export class DrawnAoiStore {
  private value: DrawnState = NO_DRAWN;
  private listeners = new Set<() => void>();

  subscribe = (fn: () => void): (() => void) => {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  };

  get = (): DrawnState => this.value;

  private put(v: DrawnState): void {
    this.value = v;
    this.listeners.forEach((l) => l());
  }

  /** A new drawing replaces the one before and becomes current. */
  set(o: DrawnOutline): void {
    this.put({ drawn: { corners: o.corners, wkt: o.wkt, areaKm2: o.areaKm2, view: viewForCorners(o.corners) }, active: true });
  }

  use(): void {
    if (this.value.drawn && !this.value.active) this.put({ ...this.value, active: true });
  }

  leave(): void {
    if (this.value.active) this.put({ ...this.value, active: false });
  }

  clear(): void {
    if (this.value.drawn) this.put(NO_DRAWN);
  }
}

export const drawnAoi = new DrawnAoiStore();

/** A lease button: that lease is current, and the drawn area (if any) stays for later. */
export function chooseLease(name: AoiName): void {
  aoiChoice.set(name);
  drawnAoi.leave();
}

/** The drawn area when it is the current AOI, else null. */
export const currentDrawn = (s: DrawnState): DrawnAoi | null => (s.active ? s.drawn : null);

const viewCache = new Map<string, View>();

/** The view of a step that frames its own lease with a box, for the lease chosen: the box moves with the lease, so each lease sits in the frame the same way. */
function leaseFrame(step: Pick<Step, "id" | "view" | "lease">, aoi: AoiName): View {
  const view = step.view!;
  if (aoi === step.lease) return view;
  const key = `${step.id}|frame|${aoi}`;
  let v = viewCache.get(key);
  if (!v) {
    const [dx, dy] = [AOIS[aoi].view.center[0] - AOIS[step.lease!].view.center[0], AOIS[aoi].view.center[1] - AOIS[step.lease!].view.center[1]];
    const r = (x: number) => Math.round(x * 1e6) / 1e6;
    const move = ([w, s, e, n]: [number, number, number, number]): [number, number, number, number] => [r(w + dx), r(s + dy), r(e + dx), r(n + dy)];
    const fit = view.fit!;
    viewCache.set(key, (v = { ...view, center: [r(view.center[0] + dx), r(view.center[1] + dy)], fit: { ...fit, bounds: move(fit.bounds), ...(fit.wide ? { wide: { ...fit.wide, bounds: move(fit.wide.bounds) } } : {}) } }));
  }
  return v;
}

/**
 * The camera of a step. A step with the two-lease switch frames the lease chosen, or the drawn area when that is current:
 * its centre, at the step's own zoom when it has one (the engine map is wider than the lease flight). The same object comes
 * back for the same step and area, so the camera does not restart on every render.
 */
export function stepView(step: Pick<Step, "id" | "view" | "aoi_switch" | "lease">, aoi: AoiName, drawn: DrawnAoi | null = null): View | undefined {
  if (!step.aoi_switch) return step.view;
  // A step that frames its own lease with a box (`fit`) holds that frame for the lease it is about, and the same frame moved by the distance between the leases for the other one.
  // A drawn area is framed whole instead, at the zoom that fits it, as on the lease flight steps.
  const base = drawn ? drawn.view : AOIS[aoi].view;
  if (step.view?.fit && step.lease) return drawn ? base : leaseFrame(step, aoi);
  const zoom = step.view?.zoom ?? base.zoom;
  // The lease flight steps carry a lease's fitting zoom: they frame whatever is current at the zoom that frames it.
  if (zoom === AOIS.hero.view.zoom || zoom === AOIS.escarpment.view.zoom) return base;
  const key = `${step.id}|${drawn ? drawn.wkt : aoi}`;
  let v = viewCache.get(key);
  // A drawn area is framed whole at that zoom or further out: it can be longer than the step's zoom shows.
  if (!v) viewCache.set(key, (v = drawn?.view.fit ? { center: base.center, zoom, fit: { bounds: drawn.view.fit.bounds, maxZoom: zoom } } : { center: base.center, zoom }));
  return v;
}

/** The polygon the wells layer asks for: the drawn area or chosen lease on a step with the switch, the lease a step is about when it names one, the hero area everywhere else. */
export function wellsAoiWkt(step: Pick<Step, "aoi_switch"> & { lease?: AoiName }, aoi: AoiName, drawn: DrawnAoi | null = null): string {
  if (!step.aoi_switch) return AOIS[step.lease ?? DEFAULT_AOI].wkt;
  return drawn ? drawn.wkt : AOIS[aoi].wkt;
}
