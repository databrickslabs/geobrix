// Stand-ins for the live services, so Acts 3 to 5 can be built and shown without a workspace: a Zerobus whose records
// land in memory (and show up in the live queries), engines that answer after a set delay, a Lakebase in memory
// and a Genie that streams a canned answer. Nothing here is imported by the app server.
import { readFileSync } from "node:fs";
import path from "node:path";
import type express from "express";
import { containsPoint } from "../aoi.js";
import type { CellReader } from "../routes/screening.js";
import type { PgLike } from "../routes/lakebase.js";
import type { RtLookup, ScreenEngine } from "../routes/engines.js";
import type { ZerobusLike, ZerobusRecord } from "../replay/zerobus.js";
import type { Row, SqlRunner } from "../sql/runner.js";

const wait = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));
const readJson = <T>(file: string): T => JSON.parse(readFileSync(file, "utf8")) as T;

/** The delays of the fake engines, in ms; changed live by GET /dev/engine?rt=300. */
export interface FakeDelays {
  screen: number;
  rt: number;
  live: number;
  postgis: number;
}

export function defaultDelays(env: Record<string, string | undefined> = process.env): FakeDelays {
  const n = (v: string | undefined, d: number) => (Number.isFinite(Number(v)) && v !== undefined && v !== "" ? Number(v) : d);
  return { screen: n(env.STRATA_FAKE_SCREEN_MS, 900), rt: n(env.STRATA_FAKE_RT_LOOKUP_MS, 35), live: n(env.STRATA_FAKE_LIVE_MS, 60), postgis: n(env.STRATA_FAKE_POSTGIS_MS, 9) };
}

/** What the fake telemetry_raw holds: the records of the replay, as they arrived (`ingested_at` is the producer's, as in the table). */
export interface Landed {
  rec: ZerobusRecord;
}

export function fakeTelemetry(delays: FakeDelays, fixtures: string) {
  const landed: Landed[] = [];
  const zerobus: ZerobusLike & { opened: number } = {
    opened: 0,
    async open() {
      zerobus.opened++;
      return {
        async send(rec) {
          landed.push({ rec });
        },
        async close() {},
      };
    },
  };
  // The serving table the basin and agent dots read: the history, with its trend.
  const base = readJson<Row[]>(path.join(fixtures, "queries/gauges_latest_dots.json"));

  /** A SQL runner that answers the live queries from the serving table and from what has landed. */
  const runner: SqlRunner = {
    async run(sql) {
      await wait(delays.live);
      // The telemetry act: the newest record of each gauge that has landed (nothing before the replay starts).
      if (/max_by\(/.test(sql)) {
        const newest = new Map<string, Row>();
        for (const { rec } of landed) {
          const p = JSON.parse(rec.payload) as { value: number; lon: number; lat: number; site_name: string };
          newest.set(rec.gauge_id, { gauge_id: rec.gauge_id, ts: new Date(rec.ts / 1000).toISOString(), value: p.value, lon: p.lon, lat: p.lat, site_name: p.site_name });
        }
        const rows = [...newest.values()];
        return { rows, columns: ["gauge_id", "ts", "value", "lon", "lat", "site_name"] };
      }
      if (/gauges_latest/.test(sql)) {
        const rows = base.map((r) => ({ ...r }));
        return { rows, columns: Object.keys(rows[0] ?? {}) };
      }
      if (/telemetry_raw/.test(sql)) {
        const rows: Row[] = landed
          .slice(-5)
          .reverse()
          .map(({ rec }) => {
            const p = JSON.parse(rec.payload) as { value: number; site_name: string };
            return { gauge_id: rec.gauge_id, ingested_at: rec.ingested_at ?? null, payload: rec.payload, value: p.value, site: p.site_name };
          });
        return { rows, columns: ["gauge_id", "ingested_at", "payload", "value", "site"] };
      }
      throw new Error("the fake runner does not know this statement");
    },
  };
  return { zerobus, runner, landed };
}

export function fakeEngines(delays: FakeDelays, fixtures: string): { screen: ScreenEngine; rt: RtLookup } {
  const hero = readJson<Row[]>(path.join(fixtures, "engines/screen_aoi.json"));
  const escarpment = readJson<Row[]>(path.join(fixtures, "engines/screen_aoi_escarpment.json"));
  return {
    screen: {
      // The report of a preset AOI is the one recorded for it; a drawn AOI (no name) gets the hero's rows.
      async screen(_aoiWkt, _signal, aoiName) {
        await wait(delays.screen);
        return aoiName === "escarpment" ? escarpment : hero;
      },
    },
    rt: {
      async lookup() {
        // A little spread, so the percentiles are not a single number.
        const ms = delays.rt * (0.7 + Math.random() * 0.8);
        await wait(ms);
        return { ms: Math.round(ms * 10) / 10 };
      },
    },
  };
}

/** The three ways of reading one screened cell, from the recorded cells. They answer at once: the time shown is the one measured on the dev workspace (`fixtures/queries/screening_reads.json`), told by the route. */
export function fakeCellReaders(fixtures: string): Record<"dbsql" | "rt" | "lakebase", CellReader> {
  const cells = readJson<{ i: number; j: number; [k: string]: unknown }[]>(path.join(fixtures, "queries/scale_screening_cells.json"));
  const byId = new Map(cells.map((c) => [`c${c.i}_${c.j}`, { cell_id: `c${c.i}_${c.j}`, ...c }]));
  const reader: CellReader = async (cellId) => {
    const c = byId.get(cellId);
    if (!c) return null;
    const { i: _i, j: _j, ...row } = c;
    return row;
  };
  return { dbsql: reader, rt: reader, lakebase: reader };
}

/** A Postgres in memory that understands the three statements of the Lakebase routes. */
export function fakePg(delays: FakeDelays, fixtures: string): PgLike {
  // The wells of both leases: aoi_wells.json holds the pad's and the escarpment lease's.
  const wells = readJson<{ lon: number; lat: number }[]>(path.join(fixtures, "queries/aoi_wells.json"));
  const saved: { id: number; name: string; note: string; wkt: string; created_at: string }[] = [];
  let next = 1;
  return {
    async query(text, values = []) {
      if (/^INSERT INTO (\w+\.)?saved_aoi/.test(text)) {
        const [name, note, wkt] = values as string[];
        const id = next++;
        saved.push({ id, name, note, wkt, created_at: new Date().toISOString() });
        await wait(20);
        return { rows: [{ id }] };
      }
      if (/^SELECT id, name, note, created_at FROM (\w+\.)?saved_aoi/.test(text)) {
        return { rows: [...saved].reverse().map(({ id, name, note, created_at }) => ({ id, name, note, created_at })) };
      }
      if (/^SELECT 1 FROM (\w+\.)?saved_aoi/.test(text)) return { rows: saved.some((s) => s.id === values[0]) ? [{ one: 1 }] : [] };
      if (/ST_Intersects/.test(text)) {
        await wait(delays.postgis);
        const a = saved.find((s) => s.id === values[0]);
        return { rows: [{ count: a ? wells.filter((w) => containsPoint(a.wkt, w.lon, w.lat)).length : 0 }] };
      }
      throw new Error(`the fake Postgres does not know: ${text}`);
    },
  };
}

/** What the fake Genie answers to the two questions of the talk. The numbers are the ones the serving layer returned on the dev workspace. */
export interface FakeGenieAnswer {
  title: string;
  description: string;
  sql: string;
  text: string;
  columns: string[];
  rows: string[][];
  /** The type of a column where it is not a STRING (a geometry column is `GEOMETRY`), by column name. */
  types?: Record<string, string>;
  /** Further statements of the answer (the Agent API writes several): each with its own SQL, columns and rows. */
  more?: { sql: string; columns: string[]; rows: string[][] }[];
  /** Genie declined: text only, no query. */
  declined?: boolean;
  /** The questions Genie suggests (a recommendation ask): an attachment of suggested questions beside its text. */
  suggested?: string[];
}

/**
 * The follow-up question (a lease by name, or `this AOI`): the new pads of the change act on the lease that have no well within 100 m,
 * and the distance of each to the nearest pipeline. Each lease has nine. The SQL is the call the space wrote, with the lease polygon left
 * out, and the rows are its answer on the dev workspace.
 */
const PADS_COLUMNS = ["id", "acres", "first_year", "last_year", "nearest_well_m", "nearest_pipeline_m"];
const PADS_SQL = [
  "WITH pads AS (SELECT id, acres, first_year, last_year, nearest_well_m, st_transform(st_centroid(geometry), 5070) AS c",
  "  FROM strata.change_polygons WHERE is_pad AND NOT has_well_100m AND st_contains(<the lease polygon>, st_centroid(geometry)))",
  "SELECT p.id, ROUND(p.acres, 2) AS acres, p.first_year, p.last_year, ROUND(p.nearest_well_m) AS nearest_well_m,",
  "  ROUND(MIN(st_distance(p.c, st_transform(l.geom, 5070)))) AS nearest_pipeline_m",
  "FROM pads p CROSS JOIN strata.silver_pipelines l GROUP BY p.id, p.acres, p.first_year, p.last_year, p.nearest_well_m",
  "ORDER BY nearest_pipeline_m",
].join("\n");
const padsAnswer = (lease: string, rows: string[][]): FakeGenieAnswer => ({
  title: "New pads with no well within 100 m, and their distance to a pipeline",
  description: "Pads that appeared on the lease between the 2012 and 2024 flights with no well within 100 m, nearest pipeline first.",
  sql: PADS_SQL,
  text: `${lease} has nine new pads since 2012 with no well within 100 m. The nearest is ${rows[0][5]} m from a pipeline and the farthest ${rows[rows.length - 1][5]} m.`,
  columns: PADS_COLUMNS,
  rows,
});
const LEASE_A_PADS = padsAnswer("Lease A", [
    ["chg_pad_window_0173", "3.08", "2012", "2024", "303", "36"],
    ["chg_pad_window_0160", "4.59", "2012", "2024", "119", "83"],
    ["chg_pad_window_0177", "4.34", "2012", "2024", "207", "267"],
    ["chg_pad_window_0183", "4.86", "2012", "2024", "860", "336"],
    ["chg_pad_window_0174", "2.27", "2012", "2024", "826", "557"],
    ["chg_pad_window_0176", "1.86", "2012", "2024", "613", "772"],
    ["chg_pad_window_0142", "1.06", "2012", "2024", "365", "993"],
    ["chg_pad_window_0153", "2.11", "2012", "2024", "211", "1403"],
    ["chg_pad_window_0165", "2.71", "2012", "2024", "151", "1412"],
  ]);
const LEASE_B_PADS = padsAnswer("Lease B", [
    ["chg_escarpment_0179", "2.19", "2012", "2024", "149", "32"],
    ["chg_escarpment_0178", "1.81", "2012", "2024", "198", "82"],
    ["chg_escarpment_0207", "4.42", "2012", "2024", "168", "234"],
    ["chg_escarpment_0376", "1.14", "2012", "2024", "172", "326"],
    ["chg_escarpment_0196", "1.01", "2012", "2024", "118", "800"],
    ["chg_escarpment_0256", "3.68", "2012", "2024", "193", "1258"],
    ["chg_escarpment_0379", "2.35", "2012", "2024", "196", "1340"],
    ["chg_escarpment_0552", "2.07", "2012", "2024", "124", "1629"],
    ["chg_escarpment_0349", "1.86", "2012", "2024", "161", "1920"],
  ]);

/**
 * The basin-wide question: the watersheds that have a falling gauge, with their wells on slopes over 10%. The SQL is the
 * one the space wrote, and the rows are its answer after a replay of the recorded readings (which gauges fall follows the
 * replay). The space gave the table with no text, so the text here says what the table says.
 */
const BASIN_ANSWER: FakeGenieAnswer = {
  title: "Watersheds with steep wells and falling gauges",
  description: "Watersheds that have a gauge whose trend is falling, with their wells and the wells on slopes over 10%.",
  sql: "SELECT * FROM strata.steep_wells_by_watershed(min_slope_pct => 10)",
  text: "Five watersheds have a falling gauge. Four of them have wells on slopes over 10%: San Solomon Creek-Toyah Creek has 2, and Logan Draw, Outlet Black River and Pierce Canyon on the Pecos have 1 each.",
  columns: ["huc12", "watershed", "gauges_falling", "wells_total", "wells_steep", "max_slope_pct"],
  rows: [
    ["130700030201", "San Solomon Creek-Toyah Creek", "1", "44", "2", "87.05"],
    ["130600071403", "Logan Draw-Pecos River", "1", "659", "1", "11.59"],
    ["130600111109", "Outlet Black River", "1", "490", "1", "10.87"],
    ["130600111403", "Pierce Canyon-Pecos River", "1", "1019", "1", "10.69"],
    ["130600111407", "Coad Tank-Pecos River", "1", "339", "0", ""],
  ],
};


// ---------------------------------------------------------------------------------------------------------------------------------------------------------
// The twelve questions of the chips. Each answer has the columns and values of what the Strata space returned when the question was validated (the shapes differ:
// coordinates, a circle, a box, cell ids, ids with no place, counts), so the map of an answer is tried against every kind. A value is text, as the statement API sends it.

const STRATA = "geospatial_docs.strata";
const metricsMore = (wkt: string) => ({ sql: `SELECT metric, round(value, 2) AS value, unit FROM ${STRATA}.aoi_raster_stats('${wkt}')`, columns: ["metric", "value", "unit"], rows: [["slope_gt_10pct_acres", "56.22", "acre"], ["disturbed_acres", "111.42", "acre"], ["mean_slope_pct", "1.07", "pct"], ["min_elevation_m", "744.05", "m"], ["max_elevation_m", "761.75", "m"], ["mean_elevation_m", "751.23", "m"]] });
const answer = (a: Partial<FakeGenieAnswer> & Pick<FakeGenieAnswer, "title" | "text" | "columns" | "rows" | "sql">): FakeGenieAnswer => ({ description: a.title, ...a });

/** A circle of `km` round a point, as the space's own SQL writes one: `st_astext` of a buffer, 32 vertices. */
function circleWkt(lon: number, lat: number, km: number): string {
  const ring = Array.from({ length: 33 }, (_, i) => {
    const t = ((i % 32) / 32) * 2 * Math.PI;
    return `${(lon + (km / (111.32 * Math.cos((lat * Math.PI) / 180))) * Math.cos(t)).toFixed(6)} ${(lat + (km / 110.57) * Math.sin(t)).toFixed(6)}`;
  });
  return `POLYGON((${ring.join(",")}))`;
}
function boxWkt(lon: number, lat: number, km: number): string {
  const dx = km / 2 / (111.32 * Math.cos((lat * Math.PI) / 180));
  const dy = km / 2 / 110.57;
  const [w, s, e, n] = [lon - dx, lat - dy, lon + dx, lat + dy].map((v) => v.toFixed(6));
  return `POLYGON((${w} ${s},${e} ${s},${e} ${n},${w} ${n},${w} ${s}))`;
}

const GAUGE_CIRCLE = circleWkt(-103.00599, 31.36681, 2);
const FARTHEST_BOX = boxWkt(-103.7564, 31.85516, 1);

const WELLS_NEAR_PIPELINE: string[][] = [
  ["NM-0CA21ECA-C229-49A6-8534-1E12C1637C11", "NM", "-103.49206", "33.24767", "220.74", ""],
  ["NM-1B6F2C8B-745F-461A-93F1-AF15B3503F57", "NM", "-103.47875", "33.26935", "215.99", ""],
  ["NM-24B7D0D2-C223-414E-9710-0DE64350866B", "NM", "-103.47571", "33.28115", "132.66", ""],
  ["NM-3A040F3E-42BF-46C9-8DCF-9959C7B2BB68", "NM", "-103.62489", "33.15813", "216.32", ""],
  ["NM-47E0C5F5-4B28-4231-8929-5EA3FFA607DF", "NM", "-103.49317", "33.2515", "65.39", ""],
  ["NM-5C12E5C4-8332-4C15-BA2C-5CCF18FF19D2", "NM", "-103.57817", "33.30237", "60.38", ""],
  ["NM-5F923064-8507-492D-BD85-C34AFE896591", "NM", "-103.60877", "33.05882", "349.52", ""],
  ["NM-78DF5109-C2CC-4C9F-9082-637CF3128DAA", "NM", "-103.4835", "33.25878", "361.72", ""],
  ["NM-7C09BF0D-489C-49CE-A923-19B1F185927D", "NM", "-103.48779", "33.25473", "214.09", ""],
  ["NM-8489C2F3-6394-4AA0-B884-0774B34F654F", "NM", "-103.57384", "33.30964", "101.76", ""],
  ["NM-927B45AB-BD3C-47FD-87B2-F986FBFA92D4", "NM", "-103.60018", "33.04838", "479.51", ""],
  ["NM-A894A387-9A34-46C2-AD95-600A30E7CF94", "NM", "-104.1081", "32.96593", "332.81", "3809.57"],
  ["NM-AD75DD41-7C80-4CCA-9C80-2D378323D956", "NM", "-103.59117", "33.2479", "456.5", ""],
  ["NM-CB6E49EE-7056-44B3-9D54-7E7FA538C057", "NM", "-103.63465", "33.13181", "156.39", ""],
  ["TX-1330689", "TX", "-102.75093", "30.91828", "30.77", ""],
  ["TX-1409382", "TX", "-102.77016", "30.9322", "330.23", "3193.66"],
];

const RASTER_FILES: string[][] = [
  ["dem_10m", "dem", "", "10.0", "EPSG:26913", "-104.9025", "30.5814", "-102.7448", "32.9193"],
  ["slope_pct_10m", "slope", "", "10.0", "EPSG:26913", "-104.9025", "30.5814", "-102.7448", "32.9193"],
  ["nlcd_basin_5070", "nlcd", "", "30.0", "EPSG:5070", "-105.1567", "30.4513", "-102.6088", "33.0442"],
  ["image_nm_m_3210357_se_13_060_20220530", "naip", "2022", "0.6", "EPSG:26913", "-103.8956", "31.9967", "-103.8713", "32.046"],
  ["image_nm_m_3210358_se_13_060_20220519", "naip", "2022", "0.6", "EPSG:26913", "-103.816", "31.997", "-103.7838", "32.0453"],
  ["image_nm_m_3210358_sw_13_060_20220530", "naip", "2022", "0.6", "EPSG:26913", "-103.879", "31.9967", "-103.8082", "32.0459"],
  ["image_tx_m_3110301_ne_13_060_20220530", "naip", "2022", "0.6", "EPSG:26913", "-103.8961", "31.9548", "-103.871", "32.0029"],
  ["image_tx_m_3110302_ne_13_060_20220519", "naip", "2022", "0.6", "EPSG:26913", "-103.8158", "31.954", "-103.7844", "32.0033"],
  ["image_tx_m_3110302_nw_13_060_20220530", "naip", "2022", "0.6", "EPSG:26913", "-103.8787", "31.9542", "-103.808", "32.0033"],
  ["image_nm_m_3210357_se_13_030_20240502", "naip", "2024", "0.3", "EPSG:26913", "-103.8956", "31.9985", "-103.8733", "32.046"],
];

const TOP_CELLS: string[][] = [
  ["c-2591_798", "Loving", "8", "138", "1", "163", "101.44"],
  ["c-2585_786", "Ward", "8", "117", "344", "67", "119.02"],
  ["c-2584_785", "Ward", "8", "113", "1", "75", "104.16"],
  ["c-2592_799", "Loving", "8", "111", "15", "144", "252.66"],
  ["c-2591_799", "Loving", "8", "110", "5", "173", "176.22"],
  ["c-2590_793", "Loving", "8", "110", "34", "122", "107.01"],
  ["c-2592_798", "Loving", "8", "109", "12", "138", "164.39"],
  ["c-2585_789", "Ward", "8", "100", "2", "100", "80.01"],
  ["c-2589_795", "Loving", "8", "99", "1", "77", "75.52"],
  ["c-2586_786", "Ward", "8", "96", "75", "53", "82.69"],
];

/** The new pads with no well within 100 m: every `is_pad` patch of the change table that has none, as the question's answer lists them (392 of them), nearest well first. */
function padRows(fixtures: string): string[][] {
  const rows = readJson<{ id: string; acres: number; first_year: number; last_year: number; nearest_well_m: number; has_well_100m: boolean; is_pad: boolean }[]>(path.join(fixtures, "queries/change_polygons.json"));
  return rows
    .filter((r) => r.is_pad && !r.has_well_100m)
    .map((r) => [r.id, r.id.includes("escarpment") ? "escarpment" : "pad_window", String(r.acres), String(r.first_year), String(r.last_year), String(r.nearest_well_m)])
    .sort((a, b) => Number(a[5]) - Number(b[5]));
}

/** What the fake Genie answers to each of the twelve questions of the chips, by the words of the question. Null for a question that is none of them. */
export function questionAnswer(question: string, fixtures: string): FakeGenieAnswer | null {
  const q = question.toLowerCase();
  if (q.includes("2 km circle")) {
    return answer({
      title: "A 2 km circle round the lowest falling gauge",
      text: "The ground within 2 km of the gauge is flat, low and lightly disturbed. The gauge is the falling one with the lowest latest reading, 0.23.",
      sql: `WITH g AS (SELECT gauge_id, value, ts, geom FROM ${STRATA}.gauges_latest WHERE trend = 'falling' ORDER BY value LIMIT 1) SELECT gauge_id, value, st_x(geom) AS lon, st_y(geom) AS lat, st_astext(st_buffer(geom, 2000)) AS circle_wkt FROM g`,
      columns: ["gauge_id", "value", "lon", "lat", "circle_wkt"],
      rows: [["USGS-08437710", "0.23", "-103.00599", "31.36681", GAUGE_CIRCLE]],
      more: [metricsMore("POLYGON((...))")],
    });
  }
  if (q.includes("compare lease a and lease b")) {
    return answer({
      title: "Lease A vs Lease B raster stats",
      text: "Lease B (Pecos breaks) has more relief. Its mean slope is 4.24% against 1.42% for Lease A (basin floor).",
      sql: `SELECT CASE aoi_name WHEN 'hero' THEN 'Lease A: basin floor' WHEN 'escarpment' THEN 'Lease B: Pecos breaks' END AS lease, round(max(CASE WHEN metric='mean_slope_pct' THEN value END), 2) AS mean_slope_pct FROM ${STRATA}.aoi_raster_stats_preset GROUP BY aoi_name`,
      columns: ["lease", "min_elevation_m", "max_elevation_m", "elevation_range_m", "mean_slope_pct", "disturbed_acres"],
      rows: [["Lease A: basin floor", "896.95", "967.26", "70.31", "1.42", "283.78"], ["Lease B: Pecos breaks", "832.93", "891.87", "58.94", "4.24", "339.37"]],
    });
  }
  if (q.includes("new ground been cleared since 2012")) {
    const rows = padRows(fixtures);
    return answer({
      title: "New pads with no well within 100 m, ranked by distance to the nearest pipeline",
      text: `I found ${rows.length} new pads across the Lease A and Lease B change windows that have no well record within 100 m.`,
      sql: `SELECT id, window_name, acres, first_year, last_year, nearest_well_m FROM ${STRATA}.change_polygons WHERE is_pad AND NOT has_well_100m`,
      columns: ["id", "window_name", "acres", "first_year", "last_year", "nearest_well_m"],
      rows,
    });
  }
  if (q.includes("pad farthest from a pipeline")) {
    return answer({
      title: "Ground around the farthest pad",
      text: "The pad farthest from a pipeline is chg_escarpment_0775, 6,360.68 m away. A 1 km box centred on it covers about 247 acres.",
      sql: `SELECT id, st_astext(g) AS box_wkt, round(st_area(st_transform(g, 5070))) AS box_m2 FROM ${STRATA}.change_polygons`,
      columns: ["id", "box_wkt", "box_m2"],
      rows: [["chg_escarpment_0775", FARTHEST_BOX, "1000459"]],
      more: [metricsMore("POLYGON((...))")],
    });
  }
  if (q.includes("a stream gauge that is falling")) {
    return answer({
      title: "Watersheds with steep wells and falling gauges",
      text: "Three HUC-12 watersheds in the basin have at least one well on a slope of 10% or more and at least one falling stream gauge. Chalk Bluff Draw-Pecos River has the most steep wells (4).",
      sql: `SELECT huc12, watershed, gauges_falling, wells_total, wells_steep, round(max_slope_pct, 1) AS max_slope_pct FROM ${STRATA}.steep_wells_by_watershed(10) WHERE wells_steep > 0 ORDER BY wells_steep DESC`,
      columns: ["huc12", "watershed", "gauges_falling", "wells_total", "wells_steep", "max_slope_pct"],
      rows: [["130600111001", "Chalk Bluff Draw-Pecos River", "1", "1082", "4", "21.4"], ["130700070903", "Hackberry Lake-Pecos River", "1", "892", "2", "12.5"], ["130600111109", "Outlet Black River", "1", "490", "1", "10.9"]],
    });
  }
  if (q.includes("active wells sit on texas university lands")) {
    return answer({
      title: "Active wells on trust land and on federal land",
      text: "10,435 distinct active wells sit on University Lands or NM State Trust land, against 23,694 on federal land.",
      sql: `SELECT owner_class, state, count(DISTINCT well_id) AS active_wells FROM ${STRATA}.wells JOIN ${STRATA}.silver_public_land ON st_intersects(geom, geom) GROUP BY ALL`,
      columns: ["owner_class", "state", "active_wells"],
      rows: [["NM State Trust", "NM", "8477"], ["NM State Trust", "TX", "2"], ["University Lands", "TX", "1956"], ["BLM", "NM", "22826"], ["BLM", "TX", "2"], ["Other federal", "NM", "867"]],
    });
  }
  if (q.includes("within 500 m of a pipeline")) {
    return answer({
      title: "Active wells near a pipeline, far from roads",
      text: "42 active wells are within 500 m of a pipeline and more than 3 km from any road. I used the whole basin, since you didn't name a lease.",
      sql: `SELECT well_id, state, round(st_x(geom), 5) AS lon, round(st_y(geom), 5) AS lat, round(pipeline_m, 2) AS pipeline_m, round(road_m, 2) AS nearest_road_m FROM near_pipe`,
      columns: ["well_id", "state", "lon", "lat", "pipeline_m", "nearest_road_m"],
      rows: WELLS_NEAR_PIPELINE,
    });
  }
  if (q.includes("which stream gauges are falling")) {
    return answer({
      title: "Falling gauges with HUC-12 watershed",
      text: "Four stream gauges have a falling trend. The table gives each gauge's newest reading and the HUC-12 watershed it sits in.",
      sql: `SELECT g.gauge_id, g.ts, round(g.value, 2) AS value, w.huc, w.name AS watershed FROM ${STRATA}.gauges_latest g LEFT JOIN ${STRATA}.silver_watersheds w ON st_intersects(w.geom, g.geom) AND w.huc_level = 12 WHERE g.trend = 'falling'`,
      columns: ["gauge_id", "ts", "value", "huc", "watershed"],
      rows: [["USGS-08399500", "2026-12-15T07:01:06.314Z", "123.0", "130600111001", "Chalk Bluff Draw-Pecos River"], ["USGS-08405450", "2026-12-15T07:01:08.116Z", "9.31", "130600111108", "Jurnigan Draw-Black River"], ["USGS-08406000", "2026-12-15T07:01:08.416Z", "7.66", "130600111109", "Outlet Black River"], ["USGS-08437710", "2026-12-15T07:01:10.519Z", "0.23", "130700070903", "Hackberry Lake-Pecos River"]],
    });
  }
  if (q.includes("public landowner holds the most acres")) {
    return answer({
      title: "Acres within 1 km of pipeline by owner",
      text: "The Bureau of Land Management holds about 473,304 acres within 1 km of a pipeline, nearly double the next landowner.",
      sql: `SELECT owner_class, owner_name, round(st_area(st_union_agg(g)) / 4046.86, 2) AS acres_within_1km FROM parts GROUP BY owner_class, owner_name ORDER BY acres_within_1km DESC`,
      columns: ["owner_class", "owner_name", "acres_within_1km"],
      rows: [["BLM", "BLM", "473303.71"], ["NM State Trust", "Common Schools", "256156.88"], ["University Lands", "University of Texas System (Permanent University Fund)", "92783.61"], ["TX PSF (GLO)", "Permanent School Fund", "20714.91"], ["Other federal", "USBR", "5744.92"]],
    });
  }
  if (q.includes("ten highest active wells")) {
    return { title: "", description: "", sql: "", text: "I can't give you this list because the data has no way to read ground elevation for each well.", columns: [], rows: [], declined: true };
  }
  if (q.includes("which raster files do we have")) {
    return answer({
      title: "Rasters: coverage, pixel size, CRS",
      text: "There are 21 registered rasters: 18 NAIP aerial images, a 10 m elevation model, a 10 m slope grid and a 30 m land-cover grid.",
      sql: `SELECT name, kind, vintage, round(res_m, 2) AS pixel_size_m, crs, round(st_xmin(footprint), 4) AS west, round(st_ymin(footprint), 4) AS south, round(st_xmax(footprint), 4) AS east, round(st_ymax(footprint), 4) AS north FROM ${STRATA}.rasters`,
      columns: ["name", "kind", "vintage", "pixel_size_m", "crs", "west", "south", "east", "north"],
      rows: RASTER_FILES,
    });
  }
  if (q.includes("lease-sized cells hit the most asset classes")) {
    return answer({
      title: "Top lease-sized cells in Loving and Ward",
      text: "76 cells in Loving and Ward hit all 8 asset classes. The table below shows the top 10 of those 76.",
      sql: `SELECT cell_id, county, classes_hit, wells_active, buildings, storage_tanks, round(pipeline_km, 2) AS pipeline_km FROM ${STRATA}.scale_screened('aoi_s', 10)`,
      columns: ["cell_id", "county", "classes_hit", "wells_active", "buildings", "storage_tanks", "pipeline_km"],
      rows: TOP_CELLS,
    });
  }
  return null;
}

/** The words Genie is asked for recommendations with (the dock's "Fresh ideas"), and what it answers: a refusal in words and three suggested questions, none for a viewshed map. */
const RECOMMEND_ASK = /Suggest three specific questions/;
const REFUSAL = "I can only fetch data from the available tables, not suggest questions.";
const FRESH_IDEAS = ["Which public and trust land owners hold the most active wells?", "How many active wells are within 500 m of a pipeline on Lease A?", "Which HUC-12 watersheds have the most wells on slopes over 10%?"];
function recommendAnswer(prompt: string): FakeGenieAnswer {
  return { title: "", description: "", sql: "", text: REFUSAL, columns: [], rows: [], declined: true, suggested: /Viewshed/i.test(prompt) ? [] : FRESH_IDEAS };
}

/** The question of the story is basin-wide; the one that names a lease ("Lease A: basin floor", "Lease B: Pecos breaks") is the follow-up. */
export function fakeGenieAnswer(question: string, fixtures = path.resolve(path.dirname(new URL(import.meta.url).pathname), "../../fixtures")): FakeGenieAnswer {
  if (RECOMMEND_ASK.test(question)) return recommendAnswer(question);
  const chip = questionAnswer(question, fixtures);
  if (chip) return chip;
  if (/\bLease B\b/i.test(question)) return LEASE_B_PADS;
  return /\b(this (AOI|lease)|Lease A)\b/i.test(question) ? LEASE_A_PADS : BASIN_ANSWER;
}

/**
 * The events of the Genie plugin's stream for an answer, in the order it sends them: the start, two statuses, the message with its attachments, and a result for
 * each statement. `total` is what the manifest says the first statement produced when the answer is cut (`rows` then holds only the part Genie sent).
 */
export function genieEvents(a: FakeGenieAnswer, o: { conversationId?: string; total?: number } = {}): object[] {
  const statements = a.declined ? [] : [{ sql: a.sql, columns: a.columns, rows: a.rows }, ...(a.more ?? [])];
  const conversationId = o.conversationId ?? "c1";
  return [
    { type: "message_start", conversationId, messageId: "m1", spaceId: "s1" },
    { type: "status", status: "FILTERING_CONTEXT" },
    { type: "status", status: "EXECUTING_QUERY" },
    {
      type: "message_result",
      message: {
        messageId: "m1",
        conversationId,
        spaceId: "s1",
        status: "COMPLETED",
        content: "",
        attachments: [
          ...statements.map((st, i) => ({ attachmentId: `a${i + 1}`, query: { title: a.title, description: a.description, query: st.sql, statementId: `st${i + 1}` } })),
          { text: { content: a.text } },
          ...(a.suggested && a.suggested.length > 0 ? [{ attachmentId: "sq", suggestedQuestions: { questions: a.suggested } }] : []),
        ],
      },
    },
    ...statements.map((st, i) => ({
      type: "query_result",
      attachmentId: `a${i + 1}`,
      statementId: `st${i + 1}`,
      data: {
        manifest: {
          schema: { columns: st.columns.map((name) => ({ name, type_name: (i === 0 ? a.types?.[name] : undefined) ?? "STRING" })) },
          total_row_count: i === 0 && o.total !== undefined ? o.total : st.rows.length,
          truncated: i === 0 && o.total !== undefined && o.total > st.rows.length,
        },
        result: { data_array: st.rows },
      },
    })),
  ];
}

/** The Genie plugin's route, with a canned answer to each question, streamed as server-sent events. */
export function registerFakeGenie(app: express.Application, delayMs = 700): void {
  app.post("/api/genie/default/messages", async (req, res) => {
    // A question asked for a map area has its note after a blank line (the client joins them): the answer is for the question alone.
    const question = String((req.body as { content?: string } | undefined)?.content ?? "").split("\n\nAnswer for this map area only")[0];
    const a = fakeGenieAnswer(question);
    res.setHeader("Content-Type", "text/event-stream");
    res.setHeader("Cache-Control", "no-cache");
    const events = genieEvents(a);
    // The start comes at once, the two statuses and the message each after a wait, and the results with the message.
    for (const [i, e] of events.entries()) {
      if (i === 1 || i === 2 || i === 3) await wait(delayMs);
      res.write(`data: ${JSON.stringify(e)}\n\n`);
    }
    res.end();
  });
}
