// What a tooltip says about a thing on the map: a title and up to three label/value rows, from the fields the tiles and the
// queries really carry. A field the data does not hold reads "—", never "null" and never a bare empty.
import type { WellPoint } from "../shared";
import { LAYER_TIPS } from "./layers";
import type { GaugePoint } from "./liveGauges";

export const DASH = "—";

export interface FeatureCard {
  /** The layer def the thing belongs to (`surface`, `wells`, ...): the pinned popup's under-the-hood marker is for it. */
  layer: string;
  title: string;
  /** At most three. */
  rows: { l: string; v: string }[];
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

/** A well's operator as the card says it: a well with no operator on record says so, in words, never a dash. */
export const NO_OPERATOR = "not on file";
const operatorOf = (v: unknown): string => {
  const s = show(v);
  return s === DASH ? NO_OPERATOR : s;
};

const words = (s: string): string => s.replace(/_/g, " ");

/** The style layer ids of a layer def are `strata-<id>[-part]`; the tiles' own layer names map to the defs. */
export const DEF_OF_SOURCE_LAYER: Record<string, string> = { federal_land: "surface", watersheds: "watersheds", pipelines: "pipelines", roads: "roads", wells: "wells" };

type Props = Record<string, unknown> | null | undefined;

/** The card of a vector-tile feature, by the tile layer it came from. Null for a layer the card does not know. */
export function tileCard(sourceLayer: string, props: Props): FeatureCard | null {
  const p = props ?? {};
  switch (sourceLayer) {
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
    case "wells":
      return { layer: "wells", title: "Well", rows: [{ l: "Operator", v: operatorOf(p.operator) }, { l: "Status", v: show(p.status) }] };
    default:
      return null;
  }
}

/** A raster layer under the mouse: its name, and what it shows (the tiles are pictures, so there is no value to read). */
export function rasterCard(def: string): FeatureCard | null {
  const tip = LAYER_TIPS[def];
  if (!tip) return null;
  const [title, about] = tip.split("\n");
  return { layer: def, title, rows: about ? [{ l: "Shows", v: about }] : [] };
}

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

/** The def a style layer id belongs to: `strata-surface-fill` is `surface`. */
export function defOfStyleLayer(id: string): string {
  const m = /^strata-([a-z]+)/.exec(id);
  return m ? m[1] : id;
}
