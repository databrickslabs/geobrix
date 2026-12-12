import { createApp, getExecutionContext, server, analytics, genie } from '@databricks/appkit';
import { ENGINE_MODES, normalizeHost, readConfig } from './config';
import { registerStrataRoutes } from './routes/strata';
import { StatementEngine } from './tiles/engines';
import { PmtilesVolume } from './tiles/pmtilesVolume';
import type { EngineSource, TileEngine } from './tiles/types';

// DATABRICKS_APP_PORT is injected by the Databricks Apps runtime in production.
// Fall back to PORT for local development.
const PORT = Number(process.env.DATABRICKS_APP_PORT || process.env.PORT) || 3000;
const GENIE_SPACE_ID = process.env.DATABRICKS_GENIE_SPACE_ID;

if (!GENIE_SPACE_ID) {
  console.warn('[server] DATABRICKS_GENIE_SPACE_ID is not set; the genie plugin is disabled');
}

// Where the tiles are (see config.ts): the data volume and the warehouses are app resources in app.yaml.
//   STRATA_DATA_VOLUME             the Volume resource; the catalog, the schema and <volume>/tiles follow from it
//   STRATA_CATALOG, STRATA_SCHEMA, STRATA_TILES_DIR   set any of these to override
//   STRATA_WAREHOUSE_ID            the DBSQL warehouse; STRATA_RT_WAREHOUSE_ID the Lakehouse//RT warehouse
const CONFIG = readConfig(process.env);
const TILES_DIR = CONFIG.tilesDir;

/** The app's identity (the service principal on Databricks Apps), as request headers and the workspace host. */
function workspaceAuth() {
  const { client } = getExecutionContext();
  const host = normalizeHost(client.config.host);
  if (!host) throw new Error('the workspace host is not set');
  const authHeaders = async () => {
    const h = new Headers();
    await client.config.authenticate(h);
    return h;
  };
  return { host, authHeaders };
}

/** RT answers a tile in one call (its latency is the point); a SQL warehouse is polled so an abandoned statement is cancelled by id. */
function engineFor(warehouseId: string | undefined, mode: 'sync' | 'poll'): TileEngine | undefined {
  if (!warehouseId || !CONFIG.catalog) return undefined;
  return new StatementEngine({
    ...workspaceAuth(),
    warehouseId,
    mode,
    table: `${CONFIG.schemaFqn}.tiles`,
  });
}

// - /api/analytics/query/:query_key   SQL queries from config/queries/
// - /api/genie/default/messages        Databricks AI/BI Genie (SSE)
// - /api/tiles/:source/:tileset/:z/:x/:y   a tile from the Volume, DBSQL or RT (a slow engine falls back to the Volume)
// - /api/pmtiles/<tileset>.pmtiles     the Volume archive, with range requests
createApp({
  plugins: [
    // staticPath bypasses AppKit's built-in Vite in dev: the client runs on :5173
    // and proxies /api here. In production dist/client is served directly.
    server({ port: PORT, staticPath: 'dist/client' }),
    analytics({}),
    ...(GENIE_SPACE_ID ? [genie({ spaces: { default: GENIE_SPACE_ID } })] : []),
  ],
  onPluginsReady(appkit) {
    appkit.server.extend((app) => {
      if (!TILES_DIR) {
        console.warn('[server] no tiles folder (STRATA_DATA_VOLUME or STRATA_TILES_DIR); the tile routes are off');
        return;
      }
      const engines: Partial<Record<EngineSource, TileEngine>> = {};
      const dbsql = engineFor(CONFIG.warehouseId, ENGINE_MODES.dbsql);
      const rt = engineFor(CONFIG.rtWarehouseId, ENGINE_MODES.rt);
      if (dbsql) engines.dbsql = dbsql;
      if (rt) engines.rt = rt;
      registerStrataRoutes(app, {
        volume: PmtilesVolume.fromVolume(workspaceAuth(), TILES_DIR),
        engines,
        defaults: { strata_schema: CONFIG.schemaFqn },
      });
    });
  },
}).then(() => {
  console.log(`AppKit server listening on http://localhost:${PORT}`);
  console.log('   Analytics:  /api/analytics/query/:key');
  if (GENIE_SPACE_ID) {
    console.log('   Genie:      /api/genie/default/messages');
  }
  if (TILES_DIR) {
    console.log('   Tiles:      /api/tiles/:source/:tileset/:z/:x/:y');
  }
});
