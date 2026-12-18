// What a tooltip says about a thing on the map: a title and up to three label/value rows, from the fields the tiles and the
// queries really carry. A field the data does not hold reads "—", never "null" and never a bare empty.
import type { ChangeRow, PlumeRow, ViewshedRow, WellPoint } from "../shared";
import { CELLS_SOURCE } from "./cells";
import { LAYER_TIPS, TEXAS_NOTE } from "./layers";
import type { GaugePoint } from "./liveGauges";
import { SCREENING_CLASSES, type ClassCounts } from "./screeningClasses";

export const DASH = "—";

export interface FeatureCard {
  /** The layer def the thing belongs to (`surface`, `wells`, ...): the pinned popup's under-the-hood marker is for it. */
  layer: string;
  title: string;
  /** At most three. */
  rows: { l: string; v: string }[];
  /** A list of things the feature has or lacks, each with a mark: a screened cell's eight classes. `on` null is "not known". */
  checklist?: { label: string; on: boolean | null; detail: string }[];
}

/** A value as the card writes it. */
export function show(v: unknown): string {
  if (v === null || v === undefined) return DASH;
  const s = String(v).trim();
  return s === "" || s.toLowerCase() === "null" || s.toLowerCase() === "undefined" || s === "NaN" ? DASH : s;
}

const num = (v: unknown, digits = 0): string => {
  const n = Number(v);
  return v === null || v === undefined || v === "" || !Number.isFinite(n) ? DASH : n.toLocaleString("en-US", { maximumFractionDigits: digits });
};

/** The operator of a well from a query row, where the column is always there: a well with none on record says so, in words, never a dash. */
export const NO_OPERATOR = "not on file";
const operatorOf = (v: unknown): string => {
  const s = show(v);
  return s === DASH ? NO_OPERATOR : s;
};

const words = (s: string): string => s.replace(/_/g, " ");

/** The style layer ids of a layer def are `strata-<id>[-part]`; the tiles' own layer names map to the defs. */
export const DEF_OF_SOURCE_LAYER: Record<string, string> = { emit_plumes: "emit_plumes", public_land: "surface", federal_land: "surface", watersheds: "watersheds", pipelines: "pipelines", roads: "roads", wells: "wells", wells_density: "wells", change: "change", contour_50m: "contours", contour_10m: "contours", isoband_200m: "isobands", isoband_50m: "isobands" };

type Props = Record<string, unknown> | null | undefined;

/** How far a pad is from the nearest well, in words: a distance to the metre, or that no well is within the search. */
export function wellDistance(m: number | null | undefined): string {
  if (m === null || m === undefined || !Number.isFinite(m)) return "none within 5 km";
  return m < 1 ? "on the pad" : `${num(m)} m`;
}

/** The years a change polygon lies between, as the two flights of its row. */
export function flights(r: Pick<ChangeRow, "first_year" | "last_year"> | undefined): string {
  return r && r.first_year != null && r.last_year != null ? `${r.first_year} to ${r.last_year}` : DASH;
}

/** The card of a vector-tile feature, by the tile layer it came from. Null for a layer the card does not know. `change` finds the table row of a change polygon by its id. */
export function tileCard(sourceLayer: string, props: Props, change?: (id: string) => ChangeRow | undefined, plume?: (id: string) => PlumeRow | undefined): FeatureCard | null {
  const p = props ?? {};
  switch (sourceLayer) {
    case "contour_50m":
    case "contour_10m":
      return {
        layer: "contours",
        title: p.elev == null ? "Contour" : `${num(p.elev)} m`,
        rows: [{ l: "Step", v: p.interval == null ? DASH : `${num(p.interval)} m` }, { l: "Heavy line", v: p.major === 1 || p.major === true ? "yes" : "no" }],
      };
    case "isoband_200m":
    case "isoband_50m":
      return {
        layer: "isobands",
        title: p.lower == null || p.upper == null ? "Elevation band" : `${num(p.lower)} to ${num(p.upper)} m`,
        rows: [{ l: "Band", v: num(p.band) }, { l: "Height", v: p.lower == null || p.upper == null ? DASH : `${num(Number(p.upper) - Number(p.lower))} m` }],
      };
    case "change": {
      // The tile carries id, acres, is_pad and has_well_100m; the flights and the distance to the nearest well are in the table row.
      const row = p.id == null ? undefined : change?.(String(p.id));
      const pad = p.is_pad === true || p.is_pad === 1 || p.is_pad === "true";
      return {
        layer: "change",
        title: pad ? "New pad" : "New ground",
        rows: [
          { l: "Acres", v: num(p.acres ?? row?.acres, 1) },
          { l: "Between", v: flights(row) },
          { l: "Nearest well", v: row ? wellDistance(row.nearest_well_m) : DASH },
        ],
      };
    }
    case "emit_plumes": {
      // A methane plume seen from space, and what is near it. A plume near a well is a lead, not an attribution: no operator is ever named.
      const row = plume && p.emit_id != null ? plume(String(p.emit_id)) : undefined;
      const rate = show(p.emission_rate_kg_hr);
      const near = row?.nearest_well_m;
      return {
        layer: "emit_plumes",
        title: p.observed ? `Methane plume, ${show(p.observed)}` : "Methane plume",
        rows: [
          { l: "Peak", v: p.max_conc_ppmm == null ? DASH : `${num(p.max_conc_ppmm)} ppm·m` },
          { l: "Rate", v: rate === DASH ? "no wind-matched rate" : `${num(p.emission_rate_kg_hr)} kg/h` },
          { l: "Near", v: `${num(p.wells_near) === DASH ? "0" : num(p.wells_near)} wells, ${num(p.pads_near) === DASH ? "0" : num(p.pads_near)} pads${near == null ? "" : `; nearest well ${near < 1 ? "inside the plume" : `${num(near)} m`}`}` },
        ],
      };
    }
    case "public_land": {
      // Federal land and the state and university trust land, by owner class. A Texas parcel says why there is so little federal land beside it.
      const texas = /^(TX|University)/.test(show(p.owner_class));
      return {
        layer: "surface",
        title: p.name ? show(p.name) : "Public and trust land",
        rows: [
          { l: "Class", v: show(p.owner_class) },
          { l: "Acres", v: num(p.acres) },
          texas ? { l: "Note", v: TEXAS_NOTE } : { l: "Managed by", v: show(p.owner_name) },
        ],
      };
    }
    case "federal_land":
      return {
        layer: "surface",
        title: p.name ? show(p.name) : "Federal land",
        // The parcels are surveyed on the public land grid (sections and half-miles), so their outlines step along it.
        rows: [
          { l: "Managed by", v: show(p.mang_name) },
          { l: "Acres", v: num(p.acres) },
          { l: "Edges", v: "follow the survey grid" },
        ],
      };
    case "watersheds":
      return { layer: "watersheds", title: p.name ? show(p.name) : "Watershed", rows: [{ l: "Level", v: p.huc_level == null ? DASH : `HUC-${show(p.huc_level)}` }, { l: "HUC", v: show(p.huc) }] };
    case "pipelines":
      return { layer: "pipelines", title: p.pipeline_type ? words(show(p.pipeline_type)) : "Pipeline", rows: [{ l: "Operator", v: show(p.operator) }] };
    case "roads":
      return { layer: "roads", title: p.road_class ? `${words(show(p.road_class))} road` : "Road", rows: [{ l: "Class", v: show(p.road_class) }] };
    case "wells_density":
      // A hexagon of the counts below z10: every well of an H3 cell, and the same as wells per square km.
      return { layer: "wells", title: p.n == null ? "Wells" : `${num(p.n)} ${Number(p.n) === 1 ? "well" : "wells"}`, rows: [{ l: "In this hexagon", v: p.n == null ? DASH : num(p.n) }, { l: "Per square km", v: p.d == null ? DASH : num(p.d, 2) }] };
    case "wells": {
      // The wells tile carries `status`, `state`, and `operator` and `spud_year` when the well has them (a property with no value is left out
      // of a tile), and `well_id` from z12 up. So a well with no operator property has none on file, and a missing spud year is not shown.
      const has = (k: string) => show(p[k]) !== DASH;
      const rows = [{ l: "Operator", v: operatorOf(p.operator) }, { l: "Status", v: show(p.status) }, ...(has("spud_year") ? [{ l: "Spud year", v: show(p.spud_year) }] : [])];
      return { layer: "wells", title: has("well_id") ? show(p.well_id) : "Well", rows };
    }
    default:
      return null;
  }
}

/** The viewshed layer under a visible pixel: what the colour means, and the numbers of the pad's `viewshed_summary` row. */
export function viewshedCard(v: ViewshedRow): FeatureCard {
  return {
    layer: "viewshed",
    title: "Seen from the pad",
    rows: [
      { l: "Can see the pad", v: `${num(v.visible_acres)} acres` },
      { l: "Structure", v: `${num(v.observer_height_m, 1)} m tall` },
      { l: "Reach", v: `${num(v.radius_km)} km` },
    ],
  };
}

/** Ground inside the ring that the pad cannot be seen from. */
export function notVisibleCard(v: ViewshedRow): FeatureCard {
  return {
    layer: "viewshed",
    title: "Not visible from the pad",
    rows: [
      { l: "Structure", v: `${num(v.observer_height_m, 1)} m tall` },
      { l: "Reach", v: `${num(v.radius_km)} km` },
    ],
  };
}

/** The pad the viewshed is of: its id, the ground it stands on, and the height of the structure on it. */
export function padCard(v: ViewshedRow): FeatureCard {
  return {
    layer: "viewshed",
    title: show(v.pad_id).replace(/_/g, " "),
    rows: [
      { l: "Ground", v: `${num(v.elevation_m)} m` },
      { l: "Structure", v: `${num(v.observer_height_m, 1)} m tall` },
      { l: "Seen from", v: `${num(v.visible_km2, 1)} km²` },
    ],
  };
}

/** A raster layer under the mouse: its name, and what it shows (the tiles are pictures, so there is no value to read). */
export function rasterCard(def: string): FeatureCard | null {
  const tip = LAYER_TIPS[def];
  if (!tip) return null;
  const [title, about] = tip.split("\n");
  return { layer: def, title, rows: about ? [{ l: "Shows", v: about }] : [] };
}

/** What the mouse is over: its card, and whether the card is the picture's own (a raster says what it shows, it is not a thing on the map). */
export interface CardFound {
  card: FeatureCard;
  raster?: boolean;
}

/** The card a hover shows: a raster covers the whole map, so its card waits for a click and a hover over a picture says nothing. */
export function hoverCardOf(f: CardFound | null): FeatureCard | null {
  return f && !f.raster ? f.card : null;
}

/** A screened cell of the basin: where it is, how many of the eight classes of asset it holds, and which. */
export function cellCard(props: Props): FeatureCard {
  const p = props ?? {};
  const where = p.county ? `${show(p.county)}${p.state ? `, ${show(p.state)}` : ""}` : "Screened cell";
  const counts = p as ClassCounts;
  return {
    layer: "screening",
    title: where,
    rows: [{ l: "Classes present", v: `${num(p.classes_hit)} of 8` }],
    checklist: SCREENING_CLASSES.map((c) => {
      const on = c.has(counts);
      return { label: c.label, on, detail: on ? c.detail(counts) : on === null ? "not read" : "none" };
    }),
  };
}

/** The source id the cell polygons come from: a feature of it gets a `cellCard`, not a tile layer's card. */
export const isCellSource = (source: string | undefined): boolean => source === CELLS_SOURCE;

/** A well drawn by deck.gl from the AOI query: its id, operator, status and the year it was spudded. */
export function wellCard(w: WellPoint): FeatureCard {
  return {
    layer: "wells",
    title: show(w.well_id),
    rows: [{ l: "Operator", v: operatorOf(w.operator) }, { l: "Status", v: show(w.status) }, { l: "Spud year", v: w.spud_year == null ? DASH : String(w.spud_year) }],
  };
}

/** How long ago, in the words a gauge's time is read in. */
export function ago(ms: number): string {
  const s = Math.max(0, Math.round(ms / 1000));
  if (s < 90) return `${s} s ago`;
  if (s < 5400) return `${Math.round(s / 60)} min ago`;
  if (s < 172800) return `${Math.round(s / 3600)} h ago`;
  return `${Math.round(s / 86400)} d ago`;
}

/** A gauge: the id, its latest value and trend, and the time of the reading. */
export function gaugeCard(g: GaugePoint, nowMs: number): FeatureCard {
  return {
    layer: "gauges",
    title: show(g.gauge_id),
    rows: [{ l: "Latest", v: g.value == null ? DASH : num(g.value, 2) }, { l: "Read", v: Number.isFinite(g.ts) ? ago(nowMs - g.ts) : DASH }, { l: "Trend", v: show(g.trend) }],
  };
}

/** The card of a place of the Agent's answer: what the row is called, and up to three of its values. */
export function answerCard(p: { title: string; facts: [string, string][] }): FeatureCard {
  return { layer: "answer", title: show(p.title), rows: p.facts.slice(0, 3).map(([l, v]) => ({ l, v: show(v) })) };
}

/** The def a style layer id belongs to: `strata-surface-fill` is `surface`. */
export function defOfStyleLayer(id: string): string {
  const m = /^strata-([a-z]+)/.exec(id);
  return m ? m[1] : id;
}
