// How much data the demo holds, and how big the thing under a number was. Read from `strata.scale_stats`, `scale_summary` and
// `bigger_runs` (see config/queries): a size in the app is never typed in, it is looked up here.
import type { Row } from "../queries/client";

export interface StatRow {
  /** The acts that show the object: a comma list of act ids. */
  acts: string[];
  assetClass: string;
  object: string;
  kind: string;
  bytes: number;
  rows: number | null;
  files: number | null;
}

export interface SummaryRow {
  act: string;
  assetClass: string;
  bytes: number;
  rows: number;
  files: number;
  objects: number;
}

export interface RunRow {
  step: string;
  inputBytes: number;
  rows: number | null;
  seconds: number;
  dbu: number | null;
  costUsd: number | null;
  costReason: string | null;
}

export interface ScaleModel {
  stats: StatRow[];
  summary: SummaryRow[];
  runs: RunRow[];
  ready: boolean;
}

export const EMPTY_SCALE: ScaleModel = { stats: [], summary: [], runs: [], ready: false };

const num = (v: unknown): number | null => (v === null || v === undefined || v === "" || !Number.isFinite(Number(v)) ? null : Number(v));

export function buildScale(stats: Row[], summary: Row[], runs: Row[]): ScaleModel {
  return {
    ready: stats.length > 0,
    stats: stats.map((r) => ({
      acts: String(r.act ?? "")
        .split(",")
        .map((a) => a.trim())
        .filter(Boolean),
      assetClass: String(r.asset_class),
      object: String(r.object),
      kind: String(r.kind),
      bytes: num(r.bytes) ?? 0,
      rows: num(r.rows),
      files: num(r.files),
    })),
    summary: summary.map((r) => ({ act: String(r.act), assetClass: String(r.asset_class), bytes: num(r.bytes) ?? 0, rows: num(r.rows) ?? 0, files: num(r.files) ?? 0, objects: num(r.objects) ?? 0 })),
    runs: runs.map((r) => ({
      step: String(r.step),
      inputBytes: num(r.input_bytes) ?? 0,
      rows: num(r.rows),
      seconds: num(r.seconds) ?? 0,
      dbu: num(r.dbu),
      costUsd: num(r.cost_usd),
      costReason: r.cost_reason == null ? null : String(r.cost_reason),
    })),
  };
}

/** Bytes as the screen says them: MB below a gigabyte, GB above, one decimal under 100. */
export function fmtBytes(b: number): string {
  if (b >= 1e12) return `${(b / 1e12).toFixed(1)} TB`;
  if (b >= 1e9) return `${(b / 1e9).toFixed(b >= 1e11 ? 0 : 1)} GB`;
  if (b >= 1e6) return `${(b / 1e6).toFixed(b >= 1e8 ? 0 : 1)} MB`;
  if (b >= 1e3) return `${Math.round(b / 1e3)} KB`;
  return `${Math.round(b)} B`;
}

/** A count as the screen says it: whole up to 9,999, then 12.3 K, 2.1 M, 4.2 B. */
export function fmtCount(n: number): string {
  if (n >= 1e9) return `${(n / 1e9).toFixed(1)} B`;
  if (n >= 1e6) return `${(n / 1e6).toFixed(1)} M`;
  if (n >= 1e4) return `${(n / 1e3).toFixed(1)} K`;
  return Math.round(n).toLocaleString("en-US");
}

/** Seconds as a duration: "95 s", "18 min", "1 h 12 min". */
export function fmtDuration(s: number): string {
  if (s < 120) return `${Math.round(s)} s`;
  if (s < 7200) return `${Math.round(s / 60)} min`;
  return `${Math.floor(s / 3600)} h ${Math.round((s % 3600) / 60)} min`;
}

/** What a cost reads as: a measured one with its dollars, otherwise "not measured" (never 0). */
export function fmtCost(usd: number | null): string {
  return usd === null ? "not measured" : `$${usd.toFixed(2)}`;
}

/** The totals of an act over its asset classes. */
export function actTotals(m: ScaleModel, act: string): { bytes: number; rows: number; files: number; classes: SummaryRow[] } {
  const classes = m.summary.filter((s) => s.act === act);
  return { bytes: classes.reduce((a, s) => a + s.bytes, 0), rows: classes.reduce((a, s) => a + s.rows, 0), files: classes.reduce((a, s) => a + s.files, 0), classes };
}

/** Per asset class over every act (an object counted once). */
export function overall(m: ScaleModel): { assetClass: string; bytes: number; rows: number; files: number; objects: number }[] {
  const by = new Map<string, { assetClass: string; bytes: number; rows: number; files: number; objects: number }>();
  for (const o of m.stats) {
    const c = by.get(o.assetClass) ?? { assetClass: o.assetClass, bytes: 0, rows: 0, files: 0, objects: 0 };
    c.bytes += o.bytes;
    c.rows += o.rows ?? 0;
    c.files += o.files ?? 0;
    c.objects += 1;
    by.set(o.assetClass, c);
  }
  return [...by.values()].sort((a, b) => b.bytes - a.bytes);
}

/** The pipeline's compute: the time of its biggest runs added up, and a cost only when every run has one. */
export function pipelineCompute(m: ScaleModel): { seconds: number; costUsd: number | null; reason: string | null } {
  const seconds = m.runs.reduce((a, r) => a + r.seconds, 0);
  const measured = m.runs.length > 0 && m.runs.every((r) => r.costUsd !== null);
  return { seconds, costUsd: measured ? m.runs.reduce((a, r) => a + (r.costUsd ?? 0), 0) : null, reason: m.runs.find((r) => r.costReason)?.costReason ?? null };
}

const find = (m: ScaleModel, object: string): StatRow | undefined => m.stats.find((s) => s.object === object);

/**
 * The size words beside a number, by what the number measured. Each looks the objects up in the model and says nothing it did not find:
 * a size that is not there reads "size not measured", so a time never stands alone.
 */
export const SIZE_KEYS: Record<string, (m: ScaleModel) => string | null> = {
  /** One tile of the map's tileset. */
  tile: (m) => {
    const t = find(m, "strata.tiles_mvt");
    return t?.rows ? `1 of ${t.rows.toLocaleString("en-US")} tiles` : null;
  },
  /** A lookup by key in the wells table. */
  wells: (m) => {
    const w = find(m, "strata.wells");
    return w?.rows ? `over ${fmtCount(w.rows)} wells` : null;
  },
  /** The screening report: the wells and the rasters it reads. */
  screening: (m) => {
    const w = find(m, "strata.wells");
    const r = find(m, "raster files");
    return w?.rows && r ? `over ${fmtCount(w.rows)} wells and ${fmtBytes(r.bytes)} of rasters` : null;
  },
  /** The replay of gauge readings. */
  readings: (m) => {
    const t = find(m, "strata.telemetry_raw");
    return t?.rows ? `over ${t.rows.toLocaleString("en-US")} readings` : null;
  },
  /** Building the tiles of the basin. */
  build: (m) => {
    const t = find(m, "strata.tiles_mvt");
    const v = find(m, "strata.silver_roads");
    return t?.rows && v ? `${t.rows.toLocaleString("en-US")} tiles from ${fmtBytes(v.bytes)} of vectors` : null;
  },
};

export const isSizeKey = (k: string): boolean => k in SIZE_KEYS;

/** The words for a size key, or "size not measured" where the model has no such object. */
export function sizeText(m: ScaleModel, key: string): string {
  return (isSizeKey(key) ? SIZE_KEYS[key](m) : null) ?? "size not measured";
}
