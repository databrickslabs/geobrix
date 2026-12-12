import { createApp, getExecutionContext, server, analytics, genie } from '@databricks/appkit';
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

// Where the tiles are:
//   STRATA_CATALOG, STRATA_SCHEMA  the Unity Catalog schema with the tile table (strata.tiles) and the assets
//   STRATA_TILES_DIR               the Volume folder of <tileset>.pmtiles archives (the reference copy)
//   DATABRICKS_WAREHOUSE_ID        the DBSQL warehouse; STRATA_RT_WAREHOUSE_ID the Lakehouse//RT warehouse
const CATALOG = process.env.STRATA_CATALOG;
const SCHEMA = process.env.STRATA_SCHEMA || 'strata';
const TILES_DIR = process.env.STRATA_TILES_DIR;

/** The app's identity (the service principal on Databricks Apps), as request headers and the workspace host. */
function workspaceAuth() {
  const { client } = getExecutionContext();
  const host = client.config.host?.replace(/\/$/, '');
  if (!host) throw new Error('the workspace host is not set');
  const authHeaders = async () => {
    const h = new Headers();
    await client.config.authenticate(h);
    return h;
  };
  return { host, authHeaders };
}

function engineFor(warehouseId: string | undefined): TileEngine | undefined {
  if (!warehouseId || !CATALOG) return undefined;
  return new StatementEngine({
    ...workspaceAuth(),
    warehouseId,
    table: `${CATALOG}.${SCHEMA}.tiles`,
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
        console.warn('[server] STRATA_TILES_DIR is not set; the tile routes are off');
        return;
      }
      const engines: Partial<Record<EngineSource, TileEngine>> = {};
      const dbsql = engineFor(process.env.DATABRICKS_WAREHOUSE_ID);
      const rt = engineFor(process.env.STRATA_RT_WAREHOUSE_ID);
      if (dbsql) engines.dbsql = dbsql;
      if (rt) engines.rt = rt;
      registerStrataRoutes(app, {
        volume: PmtilesVolume.fromVolume(workspaceAuth(), TILES_DIR),
        engines,
        defaults: { strata_schema: CATALOG ? `${CATALOG}.${SCHEMA}` : SCHEMA },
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
