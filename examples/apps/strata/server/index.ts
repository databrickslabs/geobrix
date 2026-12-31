import { createApp, getExecutionContext, server, analytics, genie, lakebase } from '@databricks/appkit';
import { bootRecordingName, ENGINE_MODES, GENIE_TIMEOUT_MS, normalizeHost, readConfig } from './config.js';
import { registerStrataRoutes } from './routes/strata.js';
import { registerEngineConnect } from './routes/engineConnect.js';
import { batching } from './tiles/batcher.js';
import { readTileTargets } from './tiles/catalog.js';
import { StatementEngine } from './tiles/engines.js';
import { LakebaseTileEngine } from './tiles/lakebaseEngine.js';
import { LakebaseTileReader } from './tiles/lakebaseTiles.js';
import { PmtilesVolume, stepPath } from './tiles/pmtilesVolume.js';
import { stopBeforeExit } from './shutdown.js';
import { buildRehearsal, registerLiveRoutesFor, runnerFor } from './wiring.js';
import { aoiQueryGuard } from './routes/aoiQueryGuard.js';
import { optionalTableGuard } from './routes/optionalTableGuard.js';
import { registerAdminRoutes } from './routes/admin.js';
import { modeOf, readOnlyGuard, registerModeRoute } from './mode.js';
import { registerAppkitCache } from './cache/appkit.js';
import { installRehearsal, mountFirst } from './routes/rehearse.js';
import type { PgLike } from './routes/lakebase.js';
import type { EngineSource, TileEngine } from './tiles/types.js';

// DATABRICKS_APP_PORT is injected by the Databricks Apps runtime in production.
// Fall back to PORT for local development.
const PORT = Number(process.env.DATABRICKS_APP_PORT || process.env.PORT) || 3000;
const GENIE_SPACE_ID = process.env.DATABRICKS_GENIE_SPACE_ID;

if (!GENIE_SPACE_ID) {
  console.warn('[server] DATABRICKS_GENIE_SPACE_ID is not set; the genie plugin is disabled');
}

// Where the tiles are (see config.ts): the data volume and the warehouses are app resources (the env of the bundle's app config).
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
// Each tileset's own base table (config/tile_catalog.json): what the engines read a tile from. Without the file they read the view of every tile table.
const TILE_TARGETS = readTileTargets(process.env.STRATA_TILE_CATALOG || 'config/tile_catalog.json');
if (!TILE_TARGETS) console.warn('[server] config/tile_catalog.json is not readable; the engines read every tileset through the view tiles');

function engineFor(warehouseId: string | undefined, mode: 'sync' | 'poll'): TileEngine | undefined {
  if (!warehouseId || !CONFIG.catalog) return undefined;
  const engine = new StatementEngine({
    ...workspaceAuth(),
    warehouseId,
    mode,
    table: `${CONFIG.schemaFqn}.tiles`,
    target: TILE_TARGETS ? (tileset) => TILE_TARGETS.get(tileset) : undefined,
  });
  // The tiles of a map view arrive together: one statement for the tiles of a tileset that come within a few milliseconds, not a statement each.
  return CONFIG.tileBatch ? batching(engine) : engine;
}

// - /api/analytics/query/:query_key   SQL queries from config/queries/
// - /api/genie/default/messages        Databricks AI/BI Genie (SSE)
// - /api/replay/{start,stop,status}    recorded gauge readings pushed into Delta through Zerobus, as the app's service principal
// - /api/engines/{screen,burst}        the screening report on a SQL warehouse; click lookups on Lakehouse//RT under a burst
// - /api/lakebase/{aoi,postgis}        a saved AOI in Postgres and a PostGIS query on it (needs the postgres resource)
// - /api/recordings[/:name]            the recordings that can be played, and one recording's date, steps and calls (always on)
// - /api/rehearse/{status,start,stop}  capture every /api response of a rehearsal; only with STRATA_REHEARSAL=1 (else 404); STRATA_RECORD=1 starts one at boot
// - any /api route with the x-strata-recorded header   answered from that recording, after the recorded time; a request that changes something is never sent live
// - /api/live/query/:key               the queries asked again every 2 seconds (never cached)
// - /api/admin/cache/clear             POST: empties every cache the server keeps (cache/registry.ts) and says what it dropped
// - /api/engines/state?source=dbsql|rt|lakebase   what that engine is doing now (starting, running, waking ...), kept 5 s
// - /api/tiles/:source/:tileset/:z/:x/:y   a tile from the Volume, DBSQL, RT or Lakebase (a slow engine falls back to the Volume)
// - /api/pmtiles/<tileset>.pmtiles     the Volume archive, with range requests
createApp({
  plugins: [
    // staticPath bypasses AppKit's built-in Vite in dev: the client runs on :5173
    // and proxies /api here. In production dist/client is served directly.
    server({ port: PORT, staticPath: 'dist/client' }),
    analytics({}),
    ...(GENIE_SPACE_ID ? [genie({ spaces: { default: GENIE_SPACE_ID }, timeout: GENIE_TIMEOUT_MS })] : []),
    // The postgres app resource injects the connection; without it the Lakebase panel says so.
    ...(CONFIG.lakebaseEndpoint ? [lakebase()] : []),
  ],
  onPluginsReady(appkit) {
    const pg = (appkit as unknown as { lakebase?: { query: PgLike['query'] } }).lakebase ?? null;
    appkit.server.extend((app) => {
      // A query whose table may not be made here yet is answered with no rows and a reason, not a 500. It is mounted first so it ends up behind the
      // rehearsal's recording (which wraps it) and in front of AppKit's route.
      console.log(`[optional-table] mounted ${mountFirst(app, optionalTableGuard({ dir: CONFIG.queriesDir, schemaFqn: CONFIG.schemaFqn, runner: runnerFor(CONFIG.warehouseId, ENGINE_MODES.dbsql, workspaceAuth) }))}`);
      // Which level this is (the header chip reads it), and in a read-only local live run the 403 for every route that writes to the workspace.
      const mode = modeOf(process.env);
      registerModeRoute(app, mode);
      if (mode.readOnly) console.log(`[mode] local live is read-only: writes to the workspace answer 403 (${mountFirst(app, readOnlyGuard(mode))}); start with --allow-writes to allow them`);
      else console.log(`[mode] ${mode.mode}`);
      // Rehearsal recording and recorded playback sit in front of every /api route, AppKit's own included.
      const rehearsal = buildRehearsal(CONFIG, workspaceAuth);
      console.log(`[rehearse] mounted ${installRehearsal(app, rehearsal, { rtRecording: CONFIG.rtRecording, schema: CONFIG.schemaFqn })}; recordings in ${rehearsal.status().root ?? '(not set)'}`);
      if (CONFIG.rtRecording) console.log(`[rehearse] the Lakehouse//RT calls play from the recording ${CONFIG.rtRecording}`);
      // An analytics query that takes an AOI gets the same bounds as every other path that takes one, ahead of AppKit's analytics route and the recording.
      // It must sit after the JSON parser: before it, req.body is empty and every AOI query is refused.
      console.log(`[aoi-guard] mounted ${mountFirst(app, aoiQueryGuard(CONFIG.queriesDir))}`);
      if (CONFIG.record && !CONFIG.rehearsal) console.warn('[rehearse] STRATA_RECORD=1 is ignored: the rehearsal is off (set STRATA_REHEARSAL=1)');
      if (CONFIG.recordingsDirProblem) console.error(`[rehearse] ${CONFIG.recordingsDirProblem}`);
      if (CONFIG.record && CONFIG.rehearsal) {
        // A restart must not wipe a good recording: a new dated name, unless STRATA_RECORD_OVERWRITE=1 asks for the exact one.
        rehearsal.start(bootRecordingName(CONFIG), { replace: CONFIG.recordOverwrite }).catch((e: unknown) => console.error('[rehearse] cannot start:', e instanceof Error ? e.message : e));
      }
      const replay = registerLiveRoutesFor(app, { cfg: CONFIG, auth: workspaceAuth, pg });
      // Emptying the caches, AppKit's query cache included. Mounted here so it is there whether or not the tiles are.
      registerAppkitCache();
      registerAdminRoutes(app);
      // A stream left open would be an orphan: on SIGTERM the stop runs first, and the exit AppKit's handler asks for waits
      // for it (at most 5 s), so the last records are acknowledged.
      if (replay) stopBeforeExit(process, () => replay.stop(), 5000);
      if (!TILES_DIR) {
        console.warn('[server] no tiles folder (STRATA_DATA_VOLUME or STRATA_TILES_DIR); the tile routes are off');
        return;
      }
      const engines: Partial<Record<EngineSource, TileEngine>> = {};
      const dbsql = engineFor(CONFIG.warehouseId, ENGINE_MODES.dbsql);
      const rt = engineFor(CONFIG.rtWarehouseId, ENGINE_MODES.rt);
      if (dbsql) engines.dbsql = dbsql;
      if (rt) engines.rt = rt;
      // Lakebase serves the tile tables synced to Postgres, read by key like the SQL engines (the same bytes); STRATA_LAKEBASE_TILES=postgis makes the wells
      // and the watersheds of the basin tile with PostGIS instead. The app needs the postgres resource.
      if (pg) {
        const postgis = CONFIG.lakebaseTiles === 'postgis' || !TILE_TARGETS;
        engines.lakebase = postgis
          ? new LakebaseTileEngine({
              pg,
              schema: CONFIG.lakebaseSchema,
              wellsTable: CONFIG.lakebaseWellsTable ?? 'wells_sync',
              watershedsTable: CONFIG.lakebaseWatershedsTable ?? 'aoi_watersheds_sync',
              wkbColumn: CONFIG.lakebaseWkbColumn,
            })
          : batching(new LakebaseTileReader({ pg, schema: CONFIG.lakebaseSchema, target: (tileset) => TILE_TARGETS?.get(tileset) }));
      }
      const volume = PmtilesVolume.fromVolume(workspaceAuth(), TILES_DIR, (t) => stepPath(TILE_TARGETS?.get(t), t));
      volume.allowSeries([...(TILE_TARGETS?.values() ?? [])].filter((t) => t.timeCol).map((t) => t.tileset));
      registerStrataRoutes(app, { volume, engines, defaults: { strata_schema: CONFIG.schemaFqn } });
      registerEngineConnect(app, {
        cfg: CONFIG,
        auth: workspaceAuth,
        env: process.env,
        volumeFact: async () => {
          const i = await volume.info('vector_basin');
          return i ? `vector_basin.pmtiles header read: ${i.type}, z${i.minzoom}-${i.maxzoom}` : 'vector_basin.pmtiles not found';
        },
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
