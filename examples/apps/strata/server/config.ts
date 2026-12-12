// What the server reads from the environment, in one place so it can be tested.
//
// On Databricks Apps the values come from app.yaml: the warehouses and the data volume are app resources
// (valueFrom), so no id is committed. The catalog, the schema and the tiles folder follow from the volume
// path /Volumes/<catalog>/<schema>/<volume>, unless they are set on their own.

export interface StrataConfig {
  catalog?: string;
  schema: string;
  /** `catalog.schema` for the analytics queries; just the schema when the catalog is not known. */
  schemaFqn: string;
  /** The Volume folder of <tileset>.pmtiles archives. */
  tilesDir?: string;
  /** The DBSQL warehouse the tile route and the analytics queries use. */
  warehouseId?: string;
  rtWarehouseId?: string;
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
  lakebaseWkbColumn?: string;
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
  /** The recording that rehearsal writes; a name already in use is replaced. */
  recordName: string;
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

export function readConfig(env: Record<string, string | undefined>): StrataConfig {
  const vol = parseVolume(env.STRATA_DATA_VOLUME);
  const catalog = env.STRATA_CATALOG || vol?.catalog;
  const schema = env.STRATA_SCHEMA || vol?.schema || "strata";
  const tilesDir = env.STRATA_TILES_DIR || (vol ? `${vol.path}/tiles` : catalog ? `/Volumes/${catalog}/${schema}/data/tiles` : undefined);
  return {
    catalog,
    schema,
    schemaFqn: catalog ? `${catalog}.${schema}` : schema,
    tilesDir,
    warehouseId: env.STRATA_WAREHOUSE_ID || env.DATABRICKS_WAREHOUSE_ID,
    rtWarehouseId: env.STRATA_RT_WAREHOUSE_ID,
    volumeDir: vol?.path,
    replayFile: env.STRATA_REPLAY_FILE || undefined,
    zerobusEndpoint: env.STRATA_ZEROBUS_ENDPOINT || undefined,
    zerobusClientId: env.STRATA_ZEROBUS_CLIENT_ID || env.DATABRICKS_CLIENT_ID || undefined,
    zerobusClientSecret: env.STRATA_ZEROBUS_CLIENT_SECRET || env.DATABRICKS_CLIENT_SECRET || undefined,
    lakebaseEndpoint: env.LAKEBASE_ENDPOINT || undefined,
    lakebaseWellsTable: env.STRATA_LAKEBASE_WELLS_TABLE || undefined,
    lakebaseWkbColumn: env.STRATA_LAKEBASE_WKB_COLUMN || undefined,
    burstCaps: { users: positiveInt(env.STRATA_BURST_MAX_USERS, 100), seconds: positiveInt(env.STRATA_BURST_MAX_SECONDS, 30) },
    queriesDir: env.STRATA_QUERIES_DIR || "config/queries",
    recordingsDir: env.STRATA_RECORDINGS_DIR || (vol ? `${vol.path}/recordings` : undefined),
    rehearsal: env.STRATA_REHEARSAL === "1",
    record: env.STRATA_RECORD === "1",
    recordName: env.STRATA_RECORD_NAME || "rehearsal-dev",
  };
}

/** A workspace host with its scheme and no trailing slash: DATABRICKS_HOST can be a bare host name on Databricks Apps. */
export function normalizeHost(host: string | undefined): string | undefined {
  const h = host?.trim();
  if (!h) return undefined;
  return (/^https?:\/\//i.test(h) ? h : `https://${h}`).replace(/\/+$/, "");
}

/**
 * How each engine runs a tile. RT answers in one call, so its latency is one round trip and the server cancels what
 * it waited on. A SQL warehouse is polled, so a statement the route gave up on is cancelled by id at once.
 */
export const ENGINE_MODES = { rt: "sync", dbsql: "poll" } as const;
