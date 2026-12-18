// The highlight of the thing a click pinned a popup for: an outline in the theme's selection ink with an accent glow, over the feature's own colour. Pure: what to filter on and
// which style layers draw it; the controller adds the layers (and takes them away) and the stage clears the selection with the popup.
import { HIGHLIGHT_KEYS, SELECT_COLORS, type MapTheme } from "./layers";
import { CELLS_SOURCE } from "./cells";

export type Shape = "polygon" | "line" | "point";

/** A GeoJSON geometry, as far as the highlight reads one. */
export interface Geom {
  type: string;
  coordinates?: unknown;
}

export interface Selection {
  /** What the legend switches to hide it: the style layer the feature was picked from, or `deck:<part>` for a thing the deck draws. */
  hideKey: string;
  shape: Shape;
  /** Says which feature it is, for a check in the browser: `<layer>:<property>=<value>` where it is found by property, `<layer>:geometry` where it is drawn from its geometry. */
  label: string;
  /** The feature in the map's own source, found by a filter on its id: the whole of it, whatever tiles it is cut into. */
  by?: { source: string; sourceLayer?: string; filter: unknown[] };
  /** Or the geometry it was picked with, drawn from a source of its own (a layer whose features have no id, a thing of the deck). */
  geometry?: Geom;
}

/** The source of the highlight where it is drawn from a geometry. */
export const SELECT_SOURCE = "strata-select";
/** The style layers of the highlight, bottom first: a lift of the fill, the glow, the casing, the line, and the ring of a point. */
export const SELECT_LAYERS = ["strata-select-fill", "strata-select-halo", "strata-select-casing", "strata-select-line", "strata-select-ring"] as const;

export function shapeOf(geometryType: string): Shape {
  if (geometryType.endsWith("Point")) return "point";
  if (geometryType.endsWith("LineString")) return "line";
  return "polygon";
}

/** The filter that picks out the feature whose properties are these, on the keys of its layer; null where none of the keys has a value (nothing names the feature). */
export function keyFilter(keys: readonly string[], props: Record<string, unknown> | null | undefined): unknown[] | null {
  const p = props ?? {};
  if (keys.length === 0 || keys.every((k) => p[k] === undefined || p[k] === null)) return null;
  // A property a tile leaves out (it has no value) is matched as left out, so a parcel with no manager is not another's.
  const terms = keys.map((k) => (p[k] === undefined || p[k] === null ? ["!", ["has", k]] : ["==", ["get", k], p[k]]));
  return terms.length === 1 ? terms[0] : ["all", ...terms];
}

/** A feature of a tile layer, as the map's `queryRenderedFeatures` returns it, less what the highlight does not read. */
export interface PickedTile {
  source: string;
  sourceLayer?: string;
  /** The id of the style layer it was picked from. */
  layerId: string;
  geometry: Geom;
  properties: Record<string, unknown> | null | undefined;
}

/** The highlight of a feature picked from a tile layer: found by its id where its layer has one (`HIGHLIGHT_KEYS`), else drawn from the geometry it was picked with. */
export function tileSelection(f: PickedTile): Selection {
  const layer = f.sourceLayer ?? "";
  const shape = shapeOf(f.geometry.type);
  const keys = HIGHLIGHT_KEYS[layer] ?? [];
  const filter = keyFilter(keys, f.properties);
  if (filter) {
    const named = keys.filter((k) => f.properties?.[k] != null).map((k) => `${k}=${String(f.properties?.[k])}`).join(",");
    return { hideKey: f.layerId, shape, label: `${layer}:${named}`, by: { source: f.source, sourceLayer: layer, filter } };
  }
  return { hideKey: f.layerId, shape, label: `${layer}:geometry`, geometry: f.geometry };
}

/** The highlight of a screened cell: the cell of that id in the cells' own source. */
export function cellSelection(cellId: string, layerId = "strata-screening-fill"): Selection {
  return { hideKey: layerId, shape: "polygon", label: `cell:cell_id=${cellId}`, by: { source: CELLS_SOURCE, filter: ["==", ["get", "cell_id"], cellId] } };
}

/** The highlight of a thing the deck draws (a well, the pad, a gauge, a place of the answer): the geometry it stands on, under the part the legend switches. */
export function deckSelection(part: string, label: string, geometry: Geom): Selection {
  return { hideKey: `deck:${part}`, shape: shapeOf(geometry.type), label: `${part}:${label}`, geometry };
}

/** The legend has the layer of the selection off: it is not drawn. */
export function selectionOff(sel: Selection | null, hidden: readonly string[]): boolean {
  return !!sel && hidden.includes(sel.hideKey);
}

/** What the stage keeps after the legend's switches changed: a selection of a layer that is off is gone for good (a switch back on does not bring it back). */
export function keepSelection(sel: Selection | null, hidden: readonly string[]): Selection | null {
  return selectionOff(sel, hidden) ? null : sel;
}

/**
 * The style layers that draw a selection (a layer may carry `before`, the ids of the layers it goes under: the controller adds it before the first of them on the map). The line has a casing of the stage's colour (so it reads on a photo and on the gray alike) and a glow of the accent;
 * a polygon has a light lift of its fill too, a point a ring round its dot. They are style layers of the map, so they lie on lifted ground as the layers under them do.
 */
export function selectionLayers(sel: Selection, theme: MapTheme): Record<string, unknown>[] {
  const c = SELECT_COLORS[theme];
  const source = sel.by ? sel.by.source : SELECT_SOURCE;
  const base = { source, ...(sel.by?.sourceLayer ? { "source-layer": sel.by.sourceLayer } : {}), ...(sel.by ? { filter: sel.by.filter } : {}) };
  if (sel.shape === "point") {
    const ring = 11;
    const none = "rgba(0,0,0,0)";
    return [
      { id: "strata-select-halo", type: "circle", ...base, paint: { "circle-color": c.glow, "circle-opacity": 0.6, "circle-radius": ring + 9, "circle-blur": 0.9 } },
      { id: "strata-select-casing", type: "circle", ...base, paint: { "circle-color": none, "circle-radius": ring, "circle-stroke-color": c.casing, "circle-stroke-width": 7, "circle-stroke-opacity": 0.9 } },
      { id: "strata-select-ring", type: "circle", ...base, paint: { "circle-color": none, "circle-radius": ring, "circle-stroke-color": c.line, "circle-stroke-width": 3.6 } },
    ];
  }
  const layout = { "line-cap": "round", "line-join": "round" };
  // The widths grow with the zoom: the outline of a parcel with thousands of notches, seen from far out, would otherwise be one thick blob.
  const width = (far: number, near: number) => ["interpolate", ["linear"], ["zoom"], 6, far, 13, near];
  const isLine = sel.shape === "line";
  // A line's band lies under the line itself, so the line keeps its own colour in the middle of it; an area's outline lies over its fill.
  const under = isLine ? { before: [sel.hideKey] } : {};
  const lines = [
    { id: "strata-select-halo", type: "line", ...base, ...under, layout, paint: { "line-color": c.glow, "line-opacity": 0.55, "line-width": width(5, 16), "line-blur": width(2, 6) } },
    { id: "strata-select-casing", type: "line", ...base, ...under, layout, paint: { "line-color": c.casing, "line-opacity": 0.9, "line-width": isLine ? width(4, 8.5) : width(2.6, 6.5) } },
    { id: "strata-select-line", type: "line", ...base, ...under, layout, paint: { "line-color": c.line, "line-opacity": 1, "line-width": isLine ? width(2.4, 5.2) : width(1.2, 3.2) } },
  ];
  // A light lift inside the outline: the feature's own colour stays under it.
  return sel.shape === "polygon" ? [{ id: "strata-select-fill", type: "fill", ...base, paint: { "fill-color": c.glow, "fill-opacity": theme === "light" ? 0.16 : 0.2 } }, ...lines] : lines;
}

/** The GeoJSON the highlight draws from where it has no filter to read a source by: the geometry, alone. */
export function selectionData(sel: Selection): { type: "Feature"; properties: Record<string, never>; geometry: Geom } | null {
  return sel.geometry ? { type: "Feature", properties: {}, geometry: sel.geometry } : null;
}
