// The map's legend, made from the layer definitions: the style layers of layers.ts (`styleLayers`) say the colours, widths and zooms, so the legend cannot
// say a thing the map does not draw. What a style cannot say, the layer table names: what each colour of a layer means, and the ramps of the tiles whose pixels
// are coloured by the pipeline (slope, the viewshed, the hillshade).
import { BAND_LABELS, bandOf } from "../panels/format";
import type { TilesetInfo } from "../shared";
import { ADDABLE } from "./addable";
import { COUNTY_STYLE, DATA_LEGEND, DRAWN_PARTS, GAUGE_CLASSES, LAYER_DEFS, LAYER_LABELS, PALETTE, LEGEND_CLASSES, LEGEND_NOTES, LEGEND_PARTS, LEGEND_SKIP, LOD_LAYERS, RASTER_LEGEND, ROADS_MINZOOM, screeningRamp, styleLayers, type LayerDef, type MapTheme } from "./layers";

export type Swatch =
  | { kind: "fill"; color: string; opacity: number; outline?: string; outlineWidth?: number; dash?: number[]; label?: string }
  | { kind: "line"; color: string; width: number; dash?: number[]; label?: string }
  | { kind: "point"; color: string; stroke: string; radius: number; label?: string }
  | { kind: "class"; color: string; label: string }
  | { kind: "ramp"; stops: { at: string; color: string }[]; unit?: string; label?: string }
  | { kind: "image"; label: string };

export interface LegendEntry {
  /** The layer's id in LAYER_DEFS. */
  id: string;
  label: string;
  /** The ids of the style layers this entry describes (all of them, whatever zoom the map is at). */
  styleIds: string[];
  swatches: Swatch[];
  /** Where the layer draws, in words, when it does not draw at every zoom: "from z9". */
  zooms?: string;
  /** The level-of-detail band of the tiles being drawn now, for the layers that are cut in bands. */
  lod?: string;
  /** A line of words under the symbols, where the layer needs one. */
  note?: string;
  /** The layer is not made yet (its archive is not there): it is not drawn, and says so. */
  building: boolean;
  /** The map is at a zoom where none of the layer's pieces draws. */
  outOfRange: boolean;
  /** The switch turns the layer off and on (a layer drawn by tiles, a style, or one of the map's own drawn parts). */
  toggle: boolean;
  hidden: boolean;
  /** The parts the map draws for the layer apart from its style layers (the deck's dots, the older flight, the lifted ground), by the name the controller reads. */
  drawn: string[];
  /** What the layer is to the step: its point, what supports it, or the ground it stands on. None where the step names no point. */
  role?: LayerRole;
  /** The Genie Agent's answer focuses this layer: how many ids it names, of how many rows. */
  focus?: { n: number; of: number };
  /** The layer was added with + Layers: its × takes it off the map. */
  removable?: boolean;
  /** The Genie Agent turned it on for its question. */
  by?: "genie";
  /** It was added a moment ago: the row pulses once. */
  fresh?: boolean;
  /** The entry can be closed (the Genie Agent's temporary layer): its × takes the answer off the map. */
  closable?: boolean;
}

export type LayerRole = "agent" | "story" | "support" | "context" | "added";

const COLOR = /^(#[0-9a-f]{3,8}|rgba?\([^)]*\))$/i;

/** The colours a paint value names, in the order it names them (a `case` or `match` over a property names one for each class). */
export function colorsOf(v: unknown): string[] {
  if (typeof v === "string") return COLOR.test(v) ? [v] : [];
  if (Array.isArray(v)) return v.flatMap((x) => colorsOf(x));
  return [];
}

/** A number paint value at a zoom: a number, an `interpolate` over the zoom, a product, or the fallback of a `case` or `match` (the last value). */
export function numberAt(v: unknown, zoom: number): number {
  if (typeof v === "number") return v;
  if (!Array.isArray(v)) return 0;
  const [op, ...rest] = v as [string, ...unknown[]];
  if (op === "*") return rest.reduce<number>((a, x) => a * numberAt(x, zoom), 1);
  if (op === "case" || op === "match") return numberAt(rest[rest.length - 1], zoom);
  if (op === "interpolate") {
    const stops = rest.slice(2) as unknown[];
    const pts: [number, number][] = [];
    for (let i = 0; i + 1 < stops.length; i += 2) pts.push([Number(stops[i]), numberAt(stops[i + 1], zoom)]);
    if (!pts.length) return 0;
    if (zoom <= pts[0][0]) return pts[0][1];
    for (let i = 1; i < pts.length; i++) {
      if (zoom <= pts[i][0]) {
        const [z0, a] = pts[i - 1];
        const [z1, b] = pts[i];
        return a + ((b - a) * (zoom - z0)) / (z1 - z0);
      }
    }
    return pts[pts.length - 1][1];
  }
  return 0;
}

interface StyleLayer {
  id: string;
  type: string;
  paint?: Record<string, unknown>;
  minzoom?: number;
  maxzoom?: number;
}

/** The lowest zoom of the basin tiles (the header of `vector_basin`): a layer that starts here is drawn wherever the map goes, so it has no first zoom to say. */
const MAP_FLOOR_ZOOM = 5;

/** The map zoom a tile-backed layer starts to draw at, from its tileset header; undefined when it starts at the floor, or the header is not known. */
function firstZoomOf(def: LayerDef, tilesets: Record<string, unknown>): number | undefined {
  const info = def.tileset ? (tilesets[def.tileset] as Partial<TilesetInfo> | undefined) : undefined;
  if (!info || typeof info.minzoom !== "number" || info.minzoom <= MAP_FLOOR_ZOOM) return undefined;
  return info.type === "mvt" ? info.minzoom : info.minzoom - 0.5;
}

const inRange = (l: StyleLayer, zoom: number): boolean => (l.minzoom === undefined || zoom >= l.minzoom) && (l.maxzoom === undefined || zoom < l.maxzoom);

/** The zoom range of a set of style layers in words ("from z9", "to z12", "z12 and closer"); undefined when they draw at every zoom. */
function zoomWords(ls: StyleLayer[]): string | undefined {
  if (ls.length === 0) return undefined; // a data layer drawn by a step has no zoom gate of its own
  const lo = Math.min(...ls.map((l) => l.minzoom ?? 0));
  const hi = Math.max(...ls.map((l) => l.maxzoom ?? Infinity));
  if (lo > 0 && hi === Infinity) return `from z${lo}`;
  if (lo === 0 && hi !== Infinity) return `to z${hi}`;
  if (lo > 0 && hi !== Infinity) return `z${lo} to z${hi}`;
  return undefined;
}

/** A swatch's words: the piece of the layer, then the class of the colour. */
const nameOf = (part?: string, cls?: string): string | undefined => [part, cls].filter(Boolean).join(": ") || undefined;

/** The symbols of a layer a step draws on the deck, with no style layer of its own: the two counties, each in its colour, and the dots of the change polygons. */
function dataSwatches(def: LayerDef, theme: MapTheme, answerShapes: readonly ("point" | "outline")[] = ["point"]): Swatch[] {
  const c = PALETTE[theme];
  // The Agent's answer: a dot for a place with one point, an outlined area for a shape, a box or a cell; one symbol for each kind the answer holds.
  if (def.id === "answer")
    return [
      ...(answerShapes.includes("point") ? [{ kind: "point", color: c.lava, stroke: theme === "light" ? "#ffffff" : "#f9f7f4", radius: 6, label: "A place the answer names" } as Swatch] : []),
      ...(answerShapes.includes("outline") ? [{ kind: "fill", color: c.lava, opacity: 0.22, outline: c.lava, outlineWidth: 2, label: "An area the answer names" } as Swatch] : []),
    ];
  if (def.id === "naip2012") return [{ kind: "image", label: "Aerial photo of the older flight, left of the handle" }];
  if (def.id === "viewshed_pad")
    return [
      { kind: "point", color: "#ffffff", stroke: c.blue, radius: 5, label: "The proposed pad" },
      { kind: "line", color: c.blue, width: 2, label: "Edge of the ground that was looked at; outside it is dimmed" },
    ];
  // The gauges are dots on the deck, coloured by the trend of their readings: the classes are the table the dots read.
  if (def.id === "gauges") return GAUGE_CLASSES.map((k): Swatch => ({ kind: "point", color: c[k.key], stroke: theme === "light" ? "#1d3a3d" : "#f9f7f4", radius: 6, label: k.label }));
  // The outlines of the two leases: the bright line of the lease the switch has chosen, and the quiet one of the other.
  if (def.id === "leases") return [{ kind: "line", color: c.gold, width: 2.5, label: "The lease the map is about" }, { kind: "line", color: theme === "light" ? "#586474" : "#96a5b6", width: 1, label: "The other lease" }];
  if (def.id !== "scale_change" && def.id !== "counties") return [];
  return [
    ...COUNTY_STYLE.map((k): Swatch => ({ kind: "fill", color: c[k.color], opacity: 0.18, outline: c[k.color], outlineWidth: 2, label: k.label })),
    ...(def.id === "scale_change" ? [{ kind: "point", color: c.lava, stroke: c.lava, radius: 3, label: "A change polygon, until its tiles take over at z10" } as Swatch] : []),
  ];
}

function swatchesOf(def: LayerDef, all: StyleLayer[], theme: MapTheme, zoom: number, answerShapes?: readonly ("point" | "outline")[]): Swatch[] {
  if (all.length === 0 && DATA_LEGEND.includes(def.id)) return dataSwatches(def, theme, answerShapes);
  const labels = LEGEND_CLASSES[def.id] ?? [];
  const labelsOf = (l: StyleLayer): string[] => LEGEND_CLASSES[l.id] ?? labels;
  const out: Swatch[] = [];
  let rasterDone = false;
  const raster = RASTER_LEGEND[def.id];
  const ls = all.filter((l) => !LEGEND_SKIP.includes(l.id));
  const fill = ls.filter((l) => l.type === "fill");
  const line = ls.filter((l) => l.type === "line");
  // A line of the same colours as a fill is its outline: one symbol for the two.
  const same = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);
  const edgeOf = (f: StyleLayer) => line.find((x) => same(x.paint?.["line-color"], f.paint?.["fill-color"]));
  const outlines = new Set(fill.flatMap((f) => (edgeOf(f) ? [edgeOf(f)!] : [])));
  for (const l of ls) {
    const part = LEGEND_PARTS[l.id];
    if (l.type === "fill") {
      // The screened cells are a ramp, drawn below.
      if (def.id === "screening") continue;
      const colors = colorsOf(l.paint?.["fill-color"]);
      const edge = edgeOf(l);
      const dash = edge?.paint?.["line-dasharray"] as number[] | undefined;
      colors.forEach((c, i) => out.push({ kind: "fill", color: c, opacity: Math.max(0.35, numberAt(l.paint?.["fill-opacity"], zoom)), outline: c, outlineWidth: edge ? numberAt(edge.paint?.["line-width"], zoom) : undefined, dash, label: nameOf(part, colors.length > 1 ? labelsOf(l)[i] : undefined) }));
    } else if (l.type === "line") {
      if (outlines.has(l)) continue;
      const colors = colorsOf(l.paint?.["line-color"]);
      colors.forEach((c, i) => out.push({ kind: "line", color: c, width: numberAt(l.paint?.["line-width"], zoom), dash: l.paint?.["line-dasharray"] as number[] | undefined, label: nameOf(part, colors.length > 1 ? labels[i] : undefined) }));
    } else if (l.type === "circle") {
      out.push({ kind: "point", color: colorsOf(l.paint?.["circle-color"])[0], stroke: colorsOf(l.paint?.["circle-stroke-color"])[0] ?? colorsOf(l.paint?.["circle-color"])[0], radius: numberAt(l.paint?.["circle-radius"], zoom), label: part });
    } else if (l.type === "hillshade") {
      out.push({ kind: "ramp", stops: [{ at: "shadow", color: colorsOf(l.paint?.["hillshade-shadow-color"])[0] }, { at: "light", color: colorsOf(l.paint?.["hillshade-highlight-color"])[0] }], unit: def.id === "relief_aoi_s" ? "1 m elevation" : "10 m elevation", label: part });
    } else if (l.type === "raster" && raster && !rasterDone) {
      rasterDone = true;
      if (raster.kind === "class") for (const c of raster.classes) out.push({ kind: "class", color: c.color, label: c.label });
      else if (raster.kind === "ramp") out.push({ kind: "ramp", stops: raster.stops, unit: raster.unit, label: raster.label });
      else out.push({ kind: "image", label: raster.label });
    }
  }
  if (def.id === "screening") {
    const r = screeningRamp(theme);
    out.push({ kind: "ramp", stops: [{ at: "0", color: r.low }, { at: "4", color: r.mid }, { at: "8", color: r.high }], unit: "classes of asset present" });
  }
  return out;
}

/** A layer that fills the picture and hides what is under it: the local relief (the photo is in its blend), the true-colour, infrared and NDVI pictures of the bands switch. */
export const isCover = (id: string): boolean => id === "lrm" || id === "lrm_naip" || /^(rgb|cir|ndvi)_\d+$/.test(id);

/** Whether one of the layers drawn covers the photo and the photo basemap: the legend then lists neither (it never lists what the mode hides). */
export function photoCovered(drawn: string[], tilesets: Record<string, unknown>): boolean {
  return drawn.some((id) => isCover(id) && !!LAYER_DEFS[id]?.tileset && !!tilesets[LAYER_DEFS[id].tileset as string]);
}

export interface LegendOptions {
  theme: MapTheme;
  zoom: number;
  /** The tilesets that are there (an optional layer with a tileset that is not is "building"). */
  tilesets: Record<string, unknown>;
  hidden?: string[];
  /** Whether a data layer that is not a tileset (the cells, the scale points) has its data. */
  hasData?: (def: LayerDef) => boolean;
  /** The layers the step draws as outlines only (the step's `outline_only`): their fill is not drawn, so the symbol shows no fill either. */
  outlineOnly?: string[];
  /** The layers that are the point of the step (acts.yaml `story`); with none named, the entries have no roles and no groups. */
  story?: string[];
  /** The layers that are the ground the step stands on (acts.yaml `context`); a layer in neither list supports the point. */
  context?: string[];
  /** The layers the + Layers panel put on the map (and the pad that comes with an added viewshed): their own group, last. */
  added?: readonly string[];
  /** Of those, the layers the Genie Agent added for its question. */
  addedByGenie?: readonly string[];
  /** The layers added a moment ago (the Genie Agent's, just now): their rows pulse. */
  fresh?: readonly string[];
  /** What the Agent's answer draws on the map (`answer` layer): its dots and its outlined areas each have a symbol. */
  answerShapes?: readonly ("point" | "outline")[];
  /** The layer the Genie Agent's answer focuses, with how many ids of how many rows. */
  focus?: { layer: string; n: number; of: number };
  /** A line under the temporary layer of the answer where it is not drawn (over lifted ground). */
  answerNote?: string;
}

/** The order of the groups: the answer, the point of the step, its supporting layers, what was added (new on the map, so above the ground), and the context. A step with no roles has no groups but the added one: its layers rank as `none`. */
const RANK: Record<LayerRole | "none", number> = { agent: -1, story: 0, support: 1, none: 1, added: 2, context: 3 };

/** The legend of the layers a step names: one entry for each, top of the stack first, with the symbology the style draws at this zoom. */
export function legendEntries(ids: string[], o: LegendOptions): LegendEntry[] {
  const seen = new Set<string>();
  const entries: LegendEntry[] = [];
  for (const id of ids) {
    const def = LAYER_DEFS[id];
    if (!def || seen.has(id) || (def.kind === "compare" && !DATA_LEGEND.includes(id)) || (def.kind === "none" && !DATA_LEGEND.includes(id))) continue;
    // The photo of the two counties lies under the per-window photo: one entry stands for both (a click on it turns both off), unless the photo of a window is not listed.
    if (id === "imagery_aoi_s" && ids.includes("imagery")) continue;
    seen.add(id);
    // A layer whose tiles are not there (its archive is not made yet, or not on this deployment) is listed as building: not drawn, and never given placeholder
    // pixels. A layer that is not from tiles (the cells, the scale points) is there when its data is.
    const present = def.tileset ? !!o.tilesets[def.tileset] : (o.hasData?.(def) ?? true);
    const all = styleLayers(def, o.theme) as unknown as StyleLayer[];
    const here = all.filter((l) => inRange(l, o.zoom));
    const piece = ["contours", "isobands", "wells", "wells_dim"].includes(def.id) && here.length > 0;
    // A layer the step draws as an outline only has its fill hidden on the map (MapStage), so its symbol is the line alone.
    const outlined = (o.outlineOnly ?? []).includes(id);
    const shown = (piece ? here : all).filter((l) => !(outlined && /-fill$/.test(l.id)));
    const zoomed = zoomWords(all);
    // A layer from tiles that start above the floor of the map says where: from the header of its tileset (half a zoom earlier for 256 px tiles, which MapLibre draws from half a zoom before their level).
    const first = present ? firstZoomOf(def, o.tilesets) : undefined;
    const outOfRange = (all.length > 0 && here.length === 0) || (all.length > 0 && !zoomed && first !== undefined && o.zoom < first);
    // A layer that has no style of its own (a data layer drawn by its own step) has no symbol to show: it is not listed, unless it is building.
    if (present && all.length === 0 && !DATA_LEGEND.includes(id)) continue;
    const sw = present ? swatchesOf(def, shown, o.theme, o.zoom, o.answerShapes) : [];
    const drawn = DRAWN_PARTS[id] ?? [];
    entries.push({
      id,
      label: LAYER_LABELS[id] ?? id,
      styleIds: [...all.map((l) => l.id), ...(id === "imagery" && ids.includes("imagery_aoi_s") ? ["strata-imagery_aoi_s"] : [])],
      swatches: sw,
      zooms: id === "roads" && !zoomed ? `from z${ROADS_MINZOOM}` : (zoomed ?? (first !== undefined ? `from z${first}` : undefined)),
      lod: present && LOD_LAYERS.includes(id) && !outOfRange ? BAND_LABELS[bandOf(o.zoom)] : undefined,
      note: id === "answer" && o.answerNote ? o.answerNote : LEGEND_NOTES[id],
      building: !present,
      outOfRange,
      toggle: present && (all.length > 0 || drawn.length > 0),
      hidden: (o.hidden ?? []).includes(id),
      drawn,
      // The Genie Agent's temporary layer is its own group, whatever the step makes its point.
      role: id === "answer" ? "agent" : (o.added ?? []).includes(id) ? "added" : o.story?.length ? (o.story.includes(id) ? "story" : (o.context ?? []).includes(id) ? "context" : "support") : undefined,
      ...(o.focus?.layer === id ? { focus: { n: o.focus.n, of: o.focus.of } } : {}),
      ...(id === "answer" ? { closable: true } : {}),
      ...((o.added ?? []).includes(id) && ADDABLE.some((l) => l.id === id) ? { removable: true } : {}),
      ...((o.addedByGenie ?? []).includes(id) ? { by: "genie" as const } : {}),
      ...((o.fresh ?? []).includes(id) ? { fresh: true } : {}),
    });
  }
  // By the rank of the role, and within a role (or with none) the top of the stack comes first.
  return entries.sort((a, b) => RANK[a.role ?? "none"] - RANK[b.role ?? "none"] || LAYER_DEFS[b.id].order - LAYER_DEFS[a.id].order);
}
