// The focus of a Genie Agent answer on a layer the map draws: the rest of the layer dimmed, the features the answer names drawn at full strength, and the
// selection's highlight round them. Pure: what to change and what to add. The controller does it on the map and undoes it (controller.ts `syncFocus`).
import type { MapFocus } from "../agent/answerOnMap";
import type { PlaceFeature } from "./answerPlaces";
import { SELECT_SOURCE, selectionLayers, type Selection, type Shape } from "./highlight";
import { LAYER_DEFS, styleLayers, type MapTheme } from "./layers";

/** How strong the rest of a focused layer is drawn, as a share of its own opacity. */
export const FOCUS_DIM = 0.3;
/** Every style layer the focus adds starts with this, so the controller can take them all away. */
export const FOCUS_PREFIX = "strata-focus-";
/** The source of the rings where they are drawn from the answer's own places (a layer of dots, whose tiles hold no dot below their first zoom). */
export const FOCUS_SOURCE = "strata-focus";

const OPACITY: Record<string, string[]> = { circle: ["circle-opacity", "circle-stroke-opacity"], fill: ["fill-opacity"], line: ["line-opacity"] };

/** The features whose `key` is one of `ids`, compared as text. */
export function idFilter(key: string, ids: readonly string[]): unknown[] {
  return ["in", ["to-string", ["get", key]], ["literal", [...ids]]];
}

/** An opacity times `k`: a number, the outputs of a zoom ramp or step (a zoom expression must stay at the top), or any other expression multiplied. */
export function scaleOpacity(v: unknown, k: number): unknown {
  if (typeof v === "number") return v * k;
  if (Array.isArray(v) && typeof v[0] === "string" && v[0].startsWith("interpolate")) return [...v.slice(0, 3), ...v.slice(3).map((x, i) => (i % 2 === 1 ? scaleOpacity(x, k) : x))];
  if (Array.isArray(v) && v[0] === "step") return [v[0], v[1], scaleOpacity(v[2], k), ...v.slice(3).map((x, i) => (i % 2 === 1 ? scaleOpacity(x, k) : x))];
  return ["*", v, k];
}

/** The polygon of a `within` in a filter (the lease's cut of its wells), however deep the filter nests it; null when it has none. */
function withinOf(filter: unknown): number[][][][] | null {
  if (!Array.isArray(filter)) return null;
  if (filter[0] === "within") {
    const g = filter[1] as { type?: string; coordinates?: unknown } | undefined;
    const c = g?.coordinates as number[][][][] | number[][][] | undefined;
    if (!Array.isArray(c) || c.length === 0) return null;
    return g?.type === "Polygon" ? [c as number[][][]] : (c as number[][][][]);
  }
  for (const part of filter.slice(1)) {
    const found = withinOf(part);
    if (found) return found;
  }
  return null;
}

/** Whether a point lies in a ring (even-odd). */
function inRing(x: number, y: number, ring: number[][]): boolean {
  let inside = false;
  for (let i = 0, j = ring.length - 1; i < ring.length; j = i++) {
    const [xi, yi] = ring[i];
    const [xj, yj] = ring[j];
    if (yi > y !== yj > y && x < ((xj - xi) * (y - yi)) / (yj - yi) + xi) inside = !inside;
  }
  return inside;
}

/** The places that lie in the cut the layer is under: a point outside it is not on the layer, so it gets no ring. A place that is not a point, or a layer under no cut, stays. */
export function placesInCut(features: readonly PlaceFeature[], filter: unknown): PlaceFeature[] {
  const polygons = withinOf(filter);
  if (!polygons) return [...features];
  return features.filter((f) => {
    if (f.geometry.type !== "Point") return true;
    const [x, y] = f.geometry.coordinates as number[];
    return polygons.some((rings) => rings.some((ring) => inRing(x, y, ring)));
  });
}

export interface FocusPlan {
  /** Paint changes on the layer's own style layers: the rest of it dimmed. */
  dim: { id: string; prop: string; value: unknown }[];
  /** Style layers to add over the map: a full-strength copy of the named features, and the highlight. One may carry `before`. */
  add: Record<string, unknown>[];
  /** The places of the focused rows, where the rings are drawn from them; null where the highlight reads the tiles. */
  data: { type: "FeatureCollection"; features: PlaceFeature[] } | null;
}

/** The plan of a focus, in the theme's colours; null for a layer with no tiles of its own. `liveFilter` is the filter the map has set on a style layer now (the lease's `within`). */
export function focusPlan(focus: MapFocus, theme: MapTheme, liveFilter: (styleId: string) => unknown = () => undefined): FocusPlan | null {
  const def = LAYER_DEFS[focus.layer];
  if (!def?.tileset || !def.sourceLayer) return null;
  // The layer's own features only: the wells' hexagons (another source layer) are counts, not wells, and stay as they are.
  const own = styleLayers(def, theme).filter((l) => l["source-layer"] === def.sourceLayer && !!OPACITY[l.type as string]);
  if (own.length === 0) return null;
  const match = idFilter(focus.key, focus.ids);
  const dim = own.flatMap((l) => OPACITY[l.type as string].map((prop) => ({ id: l.id as string, prop, value: scaleOpacity((l.paint as Record<string, unknown> | undefined)?.[prop] ?? 1, FOCUS_DIM) })));
  const copies = own.map((l) => {
    const spec: Record<string, unknown> = { ...l };
    delete spec.before;
    const base = liveFilter(l.id as string) ?? l.filter;
    return { ...spec, id: `${FOCUS_PREFIX}copy-${l.id as string}`, filter: base ? ["all", base, match] : match };
  });
  const shape: Shape = own.some((l) => l.type === "fill") ? "polygon" : own.some((l) => l.type === "line") ? "line" : "point";
  // Dots are ringed where the answer put them (any zoom); areas and lines are outlined from their own tiles, whole across tile edges.
  // A layer under a cut (the lease's wells) rings only the places in it: the answer may name wells of the whole basin.
  const rung = shape === "point" ? placesInCut(focus.features, liveFilter(own[0].id as string)) : focus.features;
  const fromPlaces = shape === "point" && focus.features.length > 0;
  const sel: Selection = fromPlaces
    ? { hideKey: own[0].id as string, shape, label: `${focus.layer}:focus` }
    : { hideKey: own[0].id as string, shape, label: `${focus.layer}:focus`, by: { source: def.tileset, sourceLayer: def.sourceLayer, filter: match } };
  const marks = selectionLayers(sel, theme).map((l) => ({ ...l, id: String(l.id).replace("strata-select-", `${FOCUS_PREFIX}mark-`), ...(l.source === SELECT_SOURCE ? { source: FOCUS_SOURCE } : {}) }));
  return { dim, add: [...copies, ...marks], data: fromPlaces ? { type: "FeatureCollection", features: rung } : null };
}
