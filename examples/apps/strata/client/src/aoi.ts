// The two preset AOIs the talk can switch between, and which one is chosen. Each carries the `aoi_name` the data lane keys its
// precomputed tables with, the polygon, and the camera view that frames it with about 15% padding (MapLibre zoom: 512 px tiles).
import escarpment from "../../config/escarpment_aoi.json";
import hero from "../../config/hero_aoi.json";
import type { Step, View } from "./shell/types";

export type AoiName = "hero" | "escarpment";

export interface PresetAoi {
  name: AoiName;
  /** The words on the switch. */
  label: string;
  wkt: string;
  view: View;
}

/** The centre of a polygon's own box: the AOIs are lease-sized rectangles, 0.04 by 0.035 degrees. */
function centreOf(coordinates: number[][][]): [number, number] {
  const ring = coordinates[0];
  const xs = ring.map((p) => p[0]);
  const ys = ring.map((p) => p[1]);
  return [Math.round(((Math.min(...xs) + Math.max(...xs)) / 2) * 1e6) / 1e6, Math.round(((Math.min(...ys) + Math.max(...ys)) / 2) * 1e6) / 1e6];
}

/** Both are 0.04 by 0.035 degrees, so one zoom frames either with the same padding on a 1600 x 750 stage. */
const AOI_ZOOM = 13.1;

export const AOIS: Record<AoiName, PresetAoi> = {
  hero: { name: "hero", label: "Lease A: basin floor", wkt: hero.wkt, view: { center: centreOf(hero.coordinates), zoom: AOI_ZOOM } },
  escarpment: { name: "escarpment", label: "Lease B: escarpment", wkt: escarpment.wkt, view: { center: centreOf(escarpment.coordinates), zoom: AOI_ZOOM } },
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

const viewCache = new Map<string, View>();

/**
 * The camera of a step. A step with the two-lease switch frames the lease chosen: the lease's centre, at the step's own zoom
 * when it has one (the engine map is wider than the lease flight). The same object comes back for the same step and lease,
 * so the camera does not restart on every render.
 */
export function stepView(step: Pick<Step, "id" | "view" | "aoi_switch">, aoi: AoiName): View | undefined {
  if (!step.aoi_switch) return step.view;
  const lease = AOIS[aoi].view;
  const zoom = step.view?.zoom ?? lease.zoom;
  if (zoom === lease.zoom) return lease;
  const key = `${step.id}|${aoi}`;
  let v = viewCache.get(key);
  if (!v) viewCache.set(key, (v = { center: lease.center, zoom }));
  return v;
}

/** The polygon the wells layer asks for: the chosen lease on a step with the switch, the hero area everywhere else. */
export function wellsAoiWkt(step: Pick<Step, "aoi_switch">, aoi: AoiName): string {
  return step.aoi_switch ? AOIS[aoi].wkt : AOIS[DEFAULT_AOI].wkt;
}
