// What an answer of the Genie Agent is on the map. It is sorted once, when it comes: the layers whose features it names by id (a focus), its own places
// (a temporary layer), or nothing (a count, a ranking by name: the table only). Which of these it is follows the layers drawn now, and resolving that
// is cheap, so a focus whose layer leaves the map is drawn as the temporary layer and comes back with its layer, with no new question.
import { FOCUS_FROM_ZOOM } from "../map/layers";
import { boundsOf, LOOKUPS, MAX_FEATURES, OUTLINE_MAX_ROWS, placesOf, resultsOf, type Bounds, type Geometry, type PlaceFeature, type Places } from "../map/answerPlaces";
import type { GenieAnswer, GenieResult } from "../queries/genie";

/** A layer an answer can focus: the property that names one feature in its tiles (`HIGHLIGHT_KEYS` in layers.ts), and how a column of an answer is known to hold it. */
export interface FocusTarget {
  layer: string;
  key: string;
  holds(name: string, values: string[]): boolean;
}

const has = (table: object, v: string): boolean => Object.prototype.hasOwnProperty.call(table, v);
const named = (...names: string[]) => (name: string): boolean => names.includes(name.trim().toLowerCase());
/** Most of the column's values are ids the app knows (`places.json`): a column called `id` is a pad's only when its values are pads. */
const mostlyIn = (table: object) => (_name: string, values: string[]): boolean => values.filter((v) => has(table, v)).length * 2 > values.length;

/** The layers whose tiles name a feature by one id, best first. The pipelines have no id (their highlight is every line of an operator), and the leases and gauges are drawn by the deck, not by tiles: their answers are the temporary layer. */
export const FOCUS_TARGETS: readonly FocusTarget[] = [
  { layer: "wells", key: "well_id", holds: named("well_id") },
  { layer: "lease_wells", key: "well_id", holds: named("well_id") },
  { layer: "change", key: "id", holds: mostlyIn(LOOKUPS.pads) },
  { layer: "watersheds", key: "huc", holds: mostlyIn(LOOKUPS.huc12) },
];

/** A layer the answer can focus: the ids it names (at most `MAX_FEATURES`, as many as the map draws of one answer) and the rows that carry them. */
export interface FocusCandidate {
  layer: string;
  key: string;
  ids: string[];
  rows: number[];
}

export interface SortedAnswer {
  /** The layers the answer can focus, best first. */
  focus: FocusCandidate[];
  /** Where its rows are, for the temporary layer and for the rings of a focus on a layer of dots; null when they have no place. */
  places: Places | null;
  /** The rows of the statement the map reads: what Genie produced, more than it sent when the answer was cut. */
  rows: number;
}

function candidates(r: GenieResult): FocusCandidate[] {
  const out: FocusCandidate[] = [];
  for (const t of FOCUS_TARGETS) {
    for (let i = 0; i < r.columns.length; i++) {
      const values = r.rows.map((row) => (row[i] == null ? "" : String(row[i]).trim()));
      const given = values.filter((v) => v !== "");
      if (given.length === 0 || !t.holds(r.columns[i].name, given)) continue;
      const ids = [...new Set(given)].slice(0, MAX_FEATURES);
      const kept = new Set(ids);
      out.push({ layer: t.layer, key: t.key, ids, rows: values.flatMap((v, k) => (kept.has(v) ? [k] : [])) });
      break;
    }
  }
  return out;
}

/** The radius, in km, a question asks to be drawn around a place ("a 2 km circle", "a 500 m buffer", "a circle of 2 km"); null when it asks for none. */
export function circleKm(question: string | undefined): number | null {
  if (!question) return null;
  const m = /(\d+(?:\.\d+)?)\s*-?\s*(km|kilomet(?:er|re)s?|m|met(?:er|re)s?)\s+(?:circle|buffer|radius)\b/i.exec(question) ?? /\b(?:circle|buffer|radius)\s+(?:of|around)?\s*(\d+(?:\.\d+)?)\s*-?\s*(km|kilomet(?:er|re)s?|m|met(?:er|re)s?)\b/i.exec(question);
  if (!m) return null;
  const km = Number(m[1]) * (/^k/i.test(m[2]) ? 1 : 0.001);
  return km > 0 && km <= 50 ? km : null;
}

/** A circle of `km` around a point, as a polygon of 64 vertices (flat-earth offsets: exact enough at a few km, and it is only drawn). */
function circleAt([lon, lat]: [number, number], km: number): Geometry {
  const dLat = km / 111.32;
  const dLon = dLat / Math.max(0.01, Math.cos((lat * Math.PI) / 180));
  const ring: [number, number][] = Array.from({ length: 64 }, (_, i) => [lon + dLon * Math.cos((i * 2 * Math.PI) / 64), lat + dLat * Math.sin((i * 2 * Math.PI) / 64)]);
  return { type: "Polygon", coordinates: [[...ring, ring[0]]] };
}

/**
 * An answer whose rows are gauges (placed by the gauge's id) to a question that asks for a circle of some radius around one: Genie writes its own SQL and does not always
 * return the circle, so the app draws it from the gauge's place. An answer that carries its own geometry is never touched (that role is read first).
 */
function circled(p: Places | null, question: string | undefined): Places | null {
  const km = circleKm(question);
  if (!p || p.role !== "gauge" || km === null || p.features.length > OUTLINE_MAX_ROWS) return p;
  const features = p.features.map((f) => (f.geometry.type === "Point" ? { ...f, geometry: circleAt(f.geometry.coordinates, km) } : f));
  return { ...p, features, shapes: ["outline"], bounds: boundsOf(features.map((f) => f.geometry)) ?? p.bounds };
}

/** The answer, sorted for the map: null when it has neither a place nor an id of a layer (the table only). The statement read is the one its places are from, else the first that names a layer. With the `question`, a gauge the question asks a circle around is drawn as the circle. */
export function sortAnswer(a: Pick<GenieAnswer, "columns" | "rows" | "results" | "error">, question?: string): SortedAnswer | null {
  if (a.error) return null;
  const all = resultsOf(a);
  const places = circled(placesOf(a), question);
  const at = places ? places.result : all.findIndex((r) => candidates(r).length > 0);
  if (at < 0) return null;
  const r = all[at];
  const focus = candidates(r);
  if (!places && focus.length === 0) return null;
  return { focus, places, rows: Math.max(r.rows.length, r.totalRows ?? 0) };
}

/** A focus as the map draws it: the layer, the ids, how many rows the answer has (the M of "N of M"), and the places of the focused rows. */
export interface MapFocus {
  layer: string;
  key: string;
  ids: string[];
  of: number;
  features: PlaceFeature[];
}

export type OnMapKind = "focus" | "temporary" | "table";

export interface OnMap {
  kind: OnMapKind;
  focus: MapFocus | null;
  temporary: Places | null;
}

export const TABLE_ONLY: OnMap = { kind: "table", focus: null, temporary: null };

/**
 * What the answer is on the map with these layers drawn (the step's, less what the legend or the switch has off). With the map's `zoom`, a layer that tells its features
 * apart only from a closer zoom (FOCUS_FROM_ZOOM) is not a focus yet: the answer's own places are drawn, as for a layer that is not on the map.
 */
export function resolveOnMap(sorted: SortedAnswer | null, drawn: readonly string[], zoom?: number): OnMap {
  if (!sorted) return TABLE_ONLY;
  const c = sorted.focus.find((f) => drawn.includes(f.layer) && (zoom === undefined || zoom >= (FOCUS_FROM_ZOOM[f.layer] ?? 0)));
  if (c) {
    const rows = new Set(c.rows);
    const features = sorted.places ? sorted.places.features.filter((f) => rows.has(f.properties.row)) : [];
    return { kind: "focus", focus: { layer: c.layer, key: c.key, ids: c.ids, of: sorted.rows, features }, temporary: null };
  }
  return sorted.places ? { kind: "temporary", focus: null, temporary: sorted.places } : TABLE_ONLY;
}

/** How many of the places lie wholly outside the box the camera shows; none when the box is not known. */
export function placesOutside(features: readonly PlaceFeature[], view: Bounds | null): number {
  if (!view) return 0;
  const [w, s, e, n] = view;
  return features.filter((f) => {
    const b = boundsOf([f.geometry]);
    return !b || b[2] < w || b[0] > e || b[3] < s || b[1] > n;
  }).length;
}

/** Whether an answer that has just come is framed: it has places, and some lie outside the view (or the view is not known). */
export function fitWanted(features: readonly PlaceFeature[], view: Bounds | null): boolean {
  return features.length > 0 && (view === null || placesOutside(features, view) > 0);
}

/**
 * The layer of the catalog an answer needs on the map: the one its ids belong to (the wells for well ids, the new ground for pads, the watersheds for HUC-12s; the wells of a lease
 * are the wells), and the gauges for an answer whose rows are gauges, which are drawn on the deck and so are not a focus, only a layer for the answer's places to sit over.
 */
export function answerLayers(sorted: SortedAnswer | null): string[] {
  if (!sorted) return [];
  const best = sorted.focus[0]?.layer;
  const out = best ? [best === "lease_wells" ? "wells" : best] : [];
  if (sorted.places?.role === "gauge") out.push("gauges");
  return out;
}
