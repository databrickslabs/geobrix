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
