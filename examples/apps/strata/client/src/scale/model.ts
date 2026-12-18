// How much data the demo holds, and how big the thing under a number was. Read from `strata.scale_stats`, `scale_summary` and
// `bigger_runs` (see config/queries): a size in the app is never typed in, it is looked up here, and the app shows whatever the tables say.
import type { Row } from "../queries/client";

export interface StatRow {
  /** The acts that show the object: a comma list of act ids. */
  acts: string[];
  assetClass: string;
  object: string;
  kind: string;
  /** Null where the table cannot say (a materialized view). */
  bytes: number | null;
  rows: number | null;
  files: number | null;
  /** The pixels of a raster object, and the tiles of a tile archive: counted by what they are. Null where the table has no such column or value. */
  pixels: number | null;
  tiles: number | null;
}

export interface SummaryRow {
  act: string;
  assetClass: string;
  bytes: number;
  rows: number;
  files: number;
  pixels: number | null;
  tiles: number | null;
  objects: number;
  bytesUnknown: number;
  /** When the scale run measured it (a UTC timestamp, one value for the whole run); null when the table has none. */
  measuredAt: string | null;
  /** Where the bytes are held: Delta tables, Volume files, Lakebase tables (they add up to `bytes`); null where the table has no such column. */
  bytesDelta: number | null;
  bytesVolume: number | null;
  bytesLakebase: number | null;
  lakebaseObjects: number | null;
  /** What is held as a copy of something counted already: rows and tiles that are not in the totals. */
  uncountedRows: number | null;
  uncountedTiles: number | null;
}

export interface RunRow {
  step: string;
  inputBytes: number;
  rows: number | null;
  seconds: number;
  dbus: number | null;
  /** The step's own bill; null where billing has none for it (a run of several tasks has only a bill for the whole run: `runCostUsd`). */
  costUsd: number | null;
  runCostUsd: number | null;
  costScope: string | null;
  costNote: string | null;
}

/** One line of what the jobs and pipelines were billed (`scale_cost`): `kind` is job, pipeline, tag or total. */
export interface CostRow {
  kind: string;
  name: string;
  costUsd: number | null;
  note: string | null;
}

export interface ScaleModel {
  stats: StatRow[];
  summary: SummaryRow[];
  runs: RunRow[];
  costs: CostRow[];
  ready: boolean;
}

/** The scale tier is built where the scale screening has been measured: the questions that read its tables are offered only then. */
export const hasScaleTier = (m: Pick<ScaleModel, "stats">): boolean => m.stats.some((s) => s.object === "scale_screening");

export const EMPTY_SCALE: ScaleModel = { stats: [], summary: [], runs: [], costs: [], ready: false };

const num = (v: unknown): number | null => (v === null || v === undefined || v === "" || !Number.isFinite(Number(v)) ? null : Number(v));

/** A time as ISO text: text as it is, a number as epoch milliseconds (the query client already turns an Arrow timestamp into text), a Date as its ISO form; else null. */
function isoOf(v: unknown): string | null {
  if (typeof v === "string") return v || null;
  const d = v instanceof Date ? v : typeof v === "number" && Number.isFinite(v) ? new Date(v) : null;
  return d && !Number.isNaN(d.getTime()) ? d.toISOString() : null;
}

export function buildScale(stats: Row[], summary: Row[], runs: Row[], costs: Row[] = []): ScaleModel {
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
      bytes: num(r.bytes),
      rows: num(r.rows),
      files: num(r.files),
      pixels: num(r.pixels),
      tiles: num(r.tiles),
    })),
    summary: summary.map((r) => ({
      act: String(r.act),
      assetClass: String(r.asset_class),
      bytes: num(r.bytes) ?? 0,
      rows: num(r.rows) ?? 0,
      files: num(r.files) ?? 0,
      pixels: num(r.pixels),
      tiles: num(r.tiles),
      objects: num(r.objects) ?? 0,
      bytesUnknown: num(r.bytes_unknown) ?? 0,
      measuredAt: isoOf(r.measured_at),
      bytesDelta: num(r.bytes_delta),
      bytesVolume: num(r.bytes_volume),
      bytesLakebase: num(r.bytes_lakebase),
      lakebaseObjects: num(r.lakebase_objects),
      uncountedRows: num(r.uncounted_rows),
      uncountedTiles: num(r.uncounted_tiles),
    })),
    runs: runs.map((r) => ({
      step: String(r.step),
      inputBytes: num(r.input_bytes) ?? 0,
      rows: num(r.input_rows),
      seconds: num(r.seconds) ?? 0,
      dbus: num(r.dbus),
      costUsd: num(r.cost_usd),
      runCostUsd: num(r.run_cost_usd),
      costScope: r.cost_scope == null ? null : String(r.cost_scope),
      costNote: r.cost_note == null ? null : String(r.cost_note),
    })),
    costs: costs.map((r) => ({ kind: String(r.kind), name: String(r.name), costUsd: num(r.cost_usd), note: r.note == null ? null : String(r.note) })),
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

/** The totals of an act (or of everything: act "all"), as the summary says them: its own "all" row, and its asset classes. */
export interface Totals {
  bytes: number;
  rows: number;
  files: number;
  bytesUnknown: number;
  classes: SummaryRow[];
}

/** One reading for the chip and the panel both: the act's own "all" row of scale_summary, else the "all" act's, else nothing. */
export function totalsFor(m: ScaleModel, act: string): Totals {
  const mine = m.summary.filter((s) => s.act === act);
  const rows = mine.length ? mine : m.summary.filter((s) => s.act === "all");
  const all = rows.find((s) => s.assetClass === "all");
  return {
    bytes: all?.bytes ?? 0,
    rows: all?.rows ?? 0,
    files: all?.files ?? 0,
    bytesUnknown: all?.bytesUnknown ?? 0,
    classes: rows.filter((s) => s.assetClass !== "all").sort((a, b) => b.bytes - a.bytes),
  };
}

/** The day the scale run measured the numbers, as "14 Dec 2026" (UTC, the timestamp's own day); null when the summary carries none. One value for the run: the latest of the rows. */
export function measuredOn(m: Pick<ScaleModel, "summary">): string | null {
  const stamps = m.summary.map((s) => s.measuredAt).filter((v): v is string => !!v && Number.isFinite(Date.parse(v)));
  if (stamps.length === 0) return null;
  const latest = new Date(Math.max(...stamps.map((v) => Date.parse(v))));
  return latest.toLocaleDateString("en-GB", { day: "numeric", month: "short", year: "numeric", timeZone: "UTC" });
}

/** Where the bytes of an act are held, from its row of scale_summary: "Delta 15.5 GB · Volume 216.4 GB · Lakebase 3.8 GB (14 tables)", and the copies the totals leave out. */
export function holdingsFor(m: Pick<ScaleModel, "summary">, act: string): { line: string; copies: string | null } | null {
  const rows = m.summary.filter((s) => s.act === act);
  const r = (rows.length ? rows : m.summary.filter((s) => s.act === "all")).find((s) => s.assetClass === "all");
  if (!r || r.bytesDelta === null || r.bytesVolume === null || r.bytesLakebase === null) return null;
  const tables = r.lakebaseObjects !== null ? ` (${r.lakebaseObjects} table${r.lakebaseObjects === 1 ? "" : "s"})` : "";
  const copies = [r.uncountedRows ? `${fmtCount(r.uncountedRows)} rows` : "", r.uncountedTiles ? `${fmtCount(r.uncountedTiles)} tiles` : ""].filter(Boolean).join(", ");
  return { line: `Delta ${fmtBytes(r.bytesDelta)} · Volume ${fmtBytes(r.bytesVolume)} · Lakebase ${fmtBytes(r.bytesLakebase)}${tables}`, copies: copies ? `Also held as copies: ${copies}` : null };
}

/** The three numbers of a total, written one way wherever they are shown. */
export function fmtTotals(t: Pick<Totals, "bytes" | "rows" | "files">): { size: string; rows: string; files: string } {
  return { size: fmtBytes(t.bytes), rows: `${fmtCount(t.rows)} rows`, files: `${fmtCount(t.files)} files` };
}

/** Each count says what it counts: the pixels of a raster, the tiles of a tile set, the rows of a table. */
export function countOf(assetClass: string, r: { rows: number | null; pixels?: number | null; tiles?: number | null }): string {
  if (assetClass === "raster" && r.pixels) return `${fmtCount(r.pixels)} pixels`;
  if (assetClass === "tiles" && r.tiles) return `${fmtCount(r.tiles)} tiles`;
  return r.rows ? `${fmtCount(r.rows)} rows` : "–";
}

/** A step that was run in parts (`scale_naip_p1` to `scale_naip_p4`) is one step of the pipeline: its family name, else its own. */
export const familyOf = (step: string): string => step.replace(/_p\d+$/, "");

/**
 * The biggest single run of each step: a step run in parts shows its longest part once, and says how many parts there were, so a pipeline of
 * fifty parts is not fifty rows. A tie goes to the earlier part. Sorted by the name of the step.
 */
export function biggestRuns(m: ScaleModel): (RunRow & { family: string; parts: number })[] {
  const by = new Map<string, { best: RunRow; parts: number }>();
  for (const r of m.runs) {
    const f = familyOf(r.step);
    const held = by.get(f);
    if (!held) by.set(f, { best: r, parts: 1 });
    else {
      held.parts++;
      if (r.seconds > held.best.seconds) held.best = r;
    }
  }
  return [...by.entries()].sort(([a], [b]) => a.localeCompare(b)).map(([family, { best, parts }]) => ({ ...best, family, parts }));
}

/** How many steps the run table shows: the longest of them. Every step is in the totals, and the table has to fit the stage at 1280 x 720 whatever the pipeline grows to. */
export const RUNS_SHOWN = 12;

/** The longest runs, longest first, and how many steps are not shown (each shorter than the last one shown). */
export function longestRuns(m: ScaleModel, n = RUNS_SHOWN): { shown: (RunRow & { family: string; parts: number })[]; more: number } {
  const all = biggestRuns(m).sort((a, b) => b.seconds - a.seconds || a.family.localeCompare(b.family));
  return { shown: all.slice(0, n), more: Math.max(0, all.length - n) };
}

/** The pipeline's compute: the time of its biggest runs added up. A step with no bill adds time and nothing else. */
export function pipelineCompute(m: ScaleModel): { seconds: number } {
  return { seconds: m.runs.reduce((a, r) => a + r.seconds, 0) };
}

/** What the jobs and pipelines have been billed so far, from the total line of `scale_cost`; null where there is none. */
export function billedTotal(m: ScaleModel): number | null {
  return m.costs.find((c) => c.kind === "total")?.costUsd ?? null;
}

/** The cost cell of a run: its own bill, else the bill of the whole run it was part of, else nothing (no text for a run with no bill). */
export function runCost(r: RunRow): { text: string; whole: boolean } | null {
  if (r.costUsd !== null) return { text: fmtCost(r.costUsd), whole: false };
  if (r.runCostUsd !== null && r.costScope === "run") return { text: fmtCost(r.runCostUsd), whole: true };
  return null;
}

/** A measured cost as dollars. A run with none has no cost text at all: the caller leaves it out. */
export const fmtCost = (usd: number): string => `$${usd.toFixed(2)}`;

const find = (m: ScaleModel, object: string): StatRow | undefined => m.stats.find((s) => s.object === object);
const sum = (xs: (number | null)[]): number => xs.reduce<number>((a, b) => a + (b ?? 0), 0);

/**
 * The size words beside a number, by what the number measured. Each looks the objects up in the model and says nothing it did not find:
 * a size that is not there reads "size not measured", so a time never stands alone.
 */
export const SIZE_KEYS: Record<string, (m: ScaleModel) => string | null> = {
  /** One tile of the map's tileset. */
  tile: (m) => {
    const t = find(m, "tiles/vector_basin.pmtiles");
    return t?.tiles ? `1 of ${t.tiles.toLocaleString("en-US")} tiles` : null;
  },
  /** A lookup by key in the wells table. */
  wells: (m) => {
    const w = find(m, "wells");
    return w?.rows ? `over ${fmtCount(w.rows)} wells` : null;
  },
  /** A question over the patches of new ground (the change table). */
  patches: (m) => {
    const p = find(m, "change_polygons");
    return p?.rows ? `over ${fmtCount(p.rows)} patches` : null;
  },
  /** The screening report: the wells and the rasters it reads. */
  screening: (m) => {
    const w = find(m, "wells");
    const cogs = m.stats.filter((s) => s.assetClass === "raster" && s.kind === "volume" && s.object.startsWith("cogs/"));
    return w?.rows && cogs.length ? `over ${fmtCount(w.rows)} wells and ${fmtBytes(sum(cogs.map((c) => c.bytes)))} of rasters` : null;
  },
  /** The replay of gauge readings. */
  readings: (m) => {
    const t = find(m, "telemetry_raw");
    return t?.rows ? `over ${t.rows.toLocaleString("en-US")} readings` : null;
  },
  /** The screening table one cell was read from. */
  screened: (m) => {
    const t = find(m, "scale_screening");
    return t?.rows && t.bytes ? `${fmtCount(t.rows)} screened cells (${fmtBytes(t.bytes)})` : null;
  },
  /** What the viewshed was found in: the DEM clip it was computed over, and the regions it was cut into. */
  viewshed: (m) => {
    const clip = find(m, "cogs/viewshed_escarpment_pad_1.tif");
    const areas = find(m, "viewshed_area");
    return clip?.pixels && areas?.rows ? `found in ${fmtCount(clip.pixels)} pixels of the 10 m DEM (${fmtBytes(clip.bytes ?? 0)}): ${areas.rows.toLocaleString("en-US")} regions` : null;
  },
  /** The screening table, in the words of a row of the three reads. */
  screenedRow: (m) => {
    const t = find(m, "scale_screening");
    return t?.rows && t.bytes ? `${fmtCount(t.rows)} cells, ${fmtBytes(t.bytes)}` : null;
  },
  /** What the change is found in: the older flight's pixels, and what the comparison made of them. */
  change: (m) => {
    const old = find(m, "raw/naip_change");
    const pieces = find(m, "change_pieces");
    const polys = find(m, "change_polygons");
    return old?.pixels && old.bytes && pieces?.rows && polys?.rows
      ? `found in ${fmtCount(old.pixels)} pixels of the older flight (${fmtBytes(old.bytes)}): ${fmtCount(pieces.rows)} pieces, ${fmtCount(polys.rows)} polygons`
      : null;
  },
  /** Building the tiles of the basin. */
  build: (m) => {
    const t = find(m, "tiles/vector_basin.pmtiles");
    const v = sum(m.stats.filter((s) => s.assetClass === "vector" && s.kind === "table").map((s) => s.bytes));
    return t?.tiles && v ? `${t.tiles.toLocaleString("en-US")} tiles from ${fmtBytes(v)} of vectors` : null;
  },
};

export const isSizeKey = (k: string): boolean => k in SIZE_KEYS;

/** The words for a size key, or "size not measured" where the model has no such object. */
export function sizeText(m: ScaleModel, key: string): string {
  return (isSizeKey(key) ? SIZE_KEYS[key](m) : null) ?? "size not measured";
}
