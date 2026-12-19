// What the server reads from the environment, in one place so it can be tested.
//
// On Databricks Apps the values come from the bundle's app config (databricks.yml): the warehouses and the data volume are app resources
// (valueFrom), so no id is committed. The catalog, the schema and the tiles folder follow from the volume
// path /Volumes/<catalog>/<schema>/<volume>, unless they are set on their own.

import { modeOf } from "./mode.js";

export interface StrataConfig {
  /** STRATA_LOCAL_READONLY=1 on a local live run (see mode.ts): nothing is written to the workspace, so the rehearsal is off and the replay is unavailable. */
  readOnly: boolean;
  catalog?: string;
  schema: string;
  /** `catalog.schema` for the analytics queries; just the schema when the catalog is not known. */
  schemaFqn: string;
  /** The Volume folder of <tileset>.pmtiles archives. */
  tilesDir?: string;
  /** The DBSQL warehouse the tile route and the analytics queries use. */
  warehouseId?: string;
  rtWarehouseId?: string;
  /** STRATA_RT_RECORDING: a recording whose answers stand in for the Lakehouse//RT calls (a workspace without RT); the rest stays live. */
  rtRecording?: string;
  /** The data volume's path, `/Volumes/<catalog>/<schema>/<volume>`: the replay readings are in `<volume>/replay`. */
  volumeDir?: string;
  /** One replay file, named. Without it the newest `usgs_*.jsonl` of `<volume>/replay` is used. */
  replayFile?: string;
  /** The Zerobus endpoint, when it cannot be asked of the workspace. */
  zerobusEndpoint?: string;
  /** The service principal the Zerobus producer signs in as: the app's own, which Databricks Apps puts in the environment. */
  zerobusClientId?: string;
  zerobusClientSecret?: string;
  /** Set when the app has a Lakebase (postgres) resource. */
  lakebaseEndpoint?: string;
  /** The synced wells table of Lakebase, and its WKB column. */
  lakebaseWellsTable?: string;
  /** The synced HUC-12 watersheds of Lakebase (default `aoi_watersheds_sync`): the watersheds layer of the Lakebase tiles. */
  lakebaseWatershedsTable?: string;
  /** STRATA_LAKEBASE_SCHEMA: the Postgres schema of saved_aoi, annotation and the synced tables; public when unset. */
  lakebaseSchema: string;
  lakebaseWkbColumn?: string;
  /** The synced copy of `scale_screening` in Lakebase (default `scale_screening_sync`). */
  lakebaseScreeningTable?: string;
  /** STRATA_LAKEBASE_TILES: `bytes` (the default) reads the tile tables synced to Postgres; `postgis` makes the wells and the watersheds of the basin tile with ST_AsMVT. */
  lakebaseTiles: "bytes" | "postgis";
  /** STRATA_TILE_BATCH=0 (or off): each tile is its own statement on DBSQL and RT, as before the tile reads were batched. */
  tileBatch: boolean;
  /** The most one burst may ask for. */
  burstCaps: { users: number; seconds: number };
  /** The folder of the SQL files the live route runs. */
  queriesDir: string;
  /** Where recordings are kept: `<volume>/recordings` on the data volume, or STRATA_RECORDINGS_DIR (a Volume path or a local folder). */
  recordingsDir?: string;
  /** STRATA_REHEARSAL=1: the rehearsal (capture and the /api/rehearse routes) exists. Off by default; recorded playback needs no switch. */
  rehearsal: boolean;
  /** STRATA_RECORD=1: the rehearsal is recording from the start (only where the rehearsal is on). */
  record: boolean;
  /** The name STRATA_RECORD=1 records under; see `bootRecordingName`. */
  recordName: string;
  /** STRATA_RECORD_OVERWRITE=1: STRATA_RECORD=1 records under exactly `recordName`, replacing a recording of that name. */
  recordOverwrite: boolean;
  /** Set when STRATA_RECORDINGS_DIR was given and is not under /Volumes/: it is ignored, and this says why. */
  recordingsDirProblem?: string;
}

function positiveInt(v: string | undefined, fallback: number): number {
  const n = Number(v);
  return Number.isInteger(n) && n > 0 ? n : fallback;
}

/** `/Volumes/c/s/v[/sub]` or `c.s.v` to its parts; undefined for anything else. */
export function parseVolume(value: string | undefined): { catalog: string; schema: string; volume: string; path: string } | undefined {
  if (!value) return undefined;
  const v = value.trim();
  const m = /^\/Volumes\/([^/]+)\/([^/]+)\/([^/]+)/.exec(v) ?? /^([^./\s]+)\.([^./\s]+)\.([^./\s]+)$/.exec(v);
  if (!m) return undefined;
  const [, catalog, schema, volume] = m;
  return { catalog, schema, volume, path: `/Volumes/${catalog}/${schema}/${volume}` };
}

/** Recordings live on a Volume: a folder anywhere else would be the app's own disk, which is gone at the next start. */
export function recordingsDirOf(given: string | undefined, volumePath: string | undefined): { dir?: string; problem?: string } {
  const d = given?.trim();
  if (d) {
    return d.startsWith("/Volumes/") ? { dir: d.replace(/\/+$/, "") } : { problem: `STRATA_RECORDINGS_DIR must be a Volume path (/Volumes/<catalog>/<schema>/<volume>/...), not ${d}` };
  }
  return volumePath ? { dir: `${volumePath}/recordings` } : {};
}

/**
 * The name a boot-time rehearsal (STRATA_RECORD=1) records under. A recording that exists is never replaced by a restart:
 * the name gets the date and time, unless STRATA_RECORD_OVERWRITE=1 asks for the exact name.
 */
export function bootRecordingName(cfg: { recordName: string; recordOverwrite: boolean }, at: Date = new Date()): string {
  if (cfg.recordOverwrite) return cfg.recordName;
  const p = (n: number) => String(n).padStart(2, "0");
  return `${cfg.recordName}-${at.getFullYear()}${p(at.getMonth() + 1)}${p(at.getDate())}-${p(at.getHours())}${p(at.getMinutes())}${p(at.getSeconds())}`;
}

/**
 * The recording that stands in for the Lakehouse//RT calls, or undefined to run RT live. A Databricks App takes no env var with an empty
 * value, so the bundle writes `none` for "no recording": it, an empty value and a name that is not a safe file name all mean RT live.
 */
export function rtRecordingOf(value: string | undefined): string | undefined {
  return value && value !== "none" && /^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/.test(value) ? value : undefined;
}

export function readConfig(env: Record<string, string | undefined>): StrataConfig {
  const vol = parseVolume(env.STRATA_DATA_VOLUME);
  const catalog = env.STRATA_CATALOG || vol?.catalog;
  const schema = env.STRATA_SCHEMA || vol?.schema || "strata";
  const tilesDir = env.STRATA_TILES_DIR || (vol ? `${vol.path}/tiles` : catalog ? `/Volumes/${catalog}/${schema}/data/tiles` : undefined);
  const recordingsDir = recordingsDirOf(env.STRATA_RECORDINGS_DIR, vol?.path);
  const readOnly = modeOf(env).readOnly;
  return {
    readOnly,
    catalog,
    schema,
    schemaFqn: catalog ? `${catalog}.${schema}` : schema,
    tilesDir,
    warehouseId: env.STRATA_WAREHOUSE_ID || env.DATABRICKS_WAREHOUSE_ID,
    rtWarehouseId: env.STRATA_RT_WAREHOUSE_ID,
    rtRecording: rtRecordingOf(env.STRATA_RT_RECORDING),
    volumeDir: vol?.path,
    replayFile: env.STRATA_REPLAY_FILE || undefined,
    zerobusEndpoint: env.STRATA_ZEROBUS_ENDPOINT || undefined,
    zerobusClientId: env.STRATA_ZEROBUS_CLIENT_ID || env.DATABRICKS_CLIENT_ID || undefined,
    zerobusClientSecret: env.STRATA_ZEROBUS_CLIENT_SECRET || env.DATABRICKS_CLIENT_SECRET || undefined,
    lakebaseEndpoint: env.LAKEBASE_ENDPOINT || undefined,
    lakebaseWellsTable: env.STRATA_LAKEBASE_WELLS_TABLE || undefined,
    lakebaseSchema: /^[a-z_][a-z0-9_]*$/.test(env.STRATA_LAKEBASE_SCHEMA ?? "") ? (env.STRATA_LAKEBASE_SCHEMA as string) : "public",
    lakebaseTiles: /^postgis$/i.test(env.STRATA_LAKEBASE_TILES ?? "") ? "postgis" : "bytes",
    tileBatch: !/^(0|off|false|no)$/i.test(env.STRATA_TILE_BATCH ?? ""),
    lakebaseWkbColumn: env.STRATA_LAKEBASE_WKB_COLUMN || undefined,
    lakebaseWatershedsTable: env.STRATA_LAKEBASE_WATERSHEDS_TABLE || undefined,
    lakebaseScreeningTable: env.STRATA_LAKEBASE_SCREENING_TABLE || undefined,
    burstCaps: { users: positiveInt(env.STRATA_BURST_MAX_USERS, 100), seconds: positiveInt(env.STRATA_BURST_MAX_SECONDS, 30) },
    queriesDir: env.STRATA_QUERIES_DIR || "config/queries",
    recordingsDir: recordingsDir.dir,
    recordingsDirProblem: recordingsDir.problem,
    rehearsal: !readOnly && env.STRATA_REHEARSAL === "1",
    record: !readOnly && env.STRATA_RECORD === "1",
    recordName: env.STRATA_RECORD_NAME || "rehearsal-dev",
    recordOverwrite: env.STRATA_RECORD_OVERWRITE === "1",
  };
}

/** A workspace host with its scheme and no trailing slash: DATABRICKS_HOST can be a bare host name on Databricks Apps. */
export function normalizeHost(host: string | undefined): string | undefined {
  const h = host?.trim();
  if (!h) return undefined;
  return (/^https?:\/\//i.test(h) ? h : `https://${h}`).replace(/\/+$/, "");
}

/**
 * How long the Genie plugin waits for one answer, in ms. Its default is 120 s and a live answer takes up to about 130 s, so the plugin would
 * end the stream with TIMEOUT first. A streamed response on Databricks Apps is cut at 300 s (the platform's guide for apps; the Apps documentation gives no figure), so this stays well under it: a Genie that hangs
 * still ends with the plugin's own TIMEOUT message, not a cut stream. It is a little under the dock's hard stop (`GENIE_WAIT_MS`, 180 s), which is the backstop.
 */
export const GENIE_TIMEOUT_MS = 175_000;

/**
 * How each engine runs a tile. RT answers in one call, so its latency is one round trip and the server cancels what
 * it waited on. A SQL warehouse is polled, so a statement the route gave up on is cancelled by id at once.
 */
export const ENGINE_MODES = { rt: "sync", dbsql: "poll" } as const;
