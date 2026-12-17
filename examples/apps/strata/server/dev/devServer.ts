// A stand-in server for developing the map without a workspace: the same tile routes over the fixture archives,
// engines that answer from the fixtures after a delay, and recorded query results served as Arrow.
//
//   pnpm dev:fixtures                              (PORT, default 3101)
//   curl 'localhost:3101/dev/engine?rt=3000'       make the RT engine slow, to see the fallback
//
//   STRATA_STATIC=dist/client                      also serve the built client (the end-to-end tests run against it)
//   STRATA_PMTILES_DIR=<folder>                    serve the Volume's PMTiles archives from this folder instead of fixtures/
//   STRATA_RECORDINGS_DIR=<folder>                 where recordings are kept (played back whenever it is set)
//   STRATA_FAKE_BATCH=1                            the fake engines read as the app's do: the requests of one tileset that arrive together are one statement
//                                                  (a delay of the engine plus STRATA_FAKE_PER_TILE_MS, default 6, for each tile in it); GET /dev/statements lists them
//   STRATA_REHEARSAL=1                             switch the rehearsal on (capture, /api/rehearse); STRATA_RECORD=1 starts one
//                                                  at boot (STRATA_RECORD_NAME, default rehearsal-dev, plus the date and time
//                                                  unless STRATA_RECORD_OVERWRITE=1)
import { readFileSync, readdirSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import express from "express";
import { containsPoint, validateAoiWkt } from "../aoi.js";
import { parseReplayJsonl } from "../replay/source.js";
import { makeEngines, registerEngineRoutes } from "../routes/engines.js";
import { makeLakebase, registerLakebaseRoutes } from "../routes/lakebase.js";
import { makeScreening, registerScreeningRoutes } from "../routes/screening.js";
import { makeLive, registerLiveRoutes } from "../routes/live.js";
import { makeReplay, registerReplayRoutes } from "../routes/replay.js";
import { aoiQueryGuard } from "../routes/aoiQueryGuard.js";
import { installRehearsal, makeRehearsal, mountFirst } from "../routes/rehearse.js";
import { registerStrataRoutes } from "../routes/strata.js";
import { registerEngineConnect } from "../routes/engineConnect.js";
import { makeRecommends, readRecommends, registerRecommendsRoute } from "../routes/genieRecommends.js";
import { registerAdminRoutes } from "../routes/admin.js";
import { localRoot } from "../recordingFs.js";
import { bootRecordingName, readConfig } from "../config.js";
import { registerModeRoute } from "../mode.js";
import { batching, type BatchReader } from "../tiles/batcher.js";
import { delayedEngine } from "../tiles/engines.js";
import { PmtilesVolume } from "../tiles/pmtilesVolume.js";
import { layersAt } from "../tiles/lakebaseEngine.js";
import { keepLayers } from "../tiles/mvt.js";
import { tileZxy } from "../tiles/tileId.js";
import type { EngineSource, EngineTile, TileEngine } from "../tiles/types.js";
import { wireArrow } from "./wireTypes.js";
import { defaultDelays, fakeCellReaders, fakeEngines, fakePg, fakeTelemetry, registerFakeGenie } from "./fakes.js";

const here = path.dirname(fileURLToPath(import.meta.url));
const FIXTURES = path.resolve(here, "../../fixtures");
const PORT = Number(process.env.PORT) || 3101;

// STRATA_PMTILES_DIR points the Volume at another folder of archives (for example a copy of the real ones, downloaded read-only): never committed.
const volume = PmtilesVolume.fromDir(process.env.STRATA_PMTILES_DIR ? path.resolve(process.env.STRATA_PMTILES_DIR) : FIXTURES);
const delays: Record<EngineSource, number> = {
  dbsql: Number(process.env.STRATA_FAKE_DBSQL_MS ?? 120),
  rt: Number(process.env.STRATA_FAKE_RT_MS ?? 25),
  lakebase: Number(process.env.STRATA_FAKE_LAKEBASE_MS ?? 40),
};

/** Tilesets an engine is made to lack (for the fallback beat): /dev/engine?lack=dbsql:change,rt:naip clears with lack=none. */
const lacks = new Set<string>();
/** Engines made to fail every read (an engine that is down), for the message beat: /dev/engine?fail=rt,dbsql, cleared by fail=none. */
const fails = new Set<string>();

const BATCH = process.env.STRATA_FAKE_BATCH === "1";
const PER_TILE_MS = Number(process.env.STRATA_FAKE_PER_TILE_MS ?? 6);
/** The statements the fake engines ran (with STRATA_FAKE_BATCH=1): which tiles went together, the priority they were asked with, and when it started. */
const statements: { source: string; tileset: string; ids: string[]; priority: string; started: number }[] = [];

/** An engine that finds the tile in the fixture archive after the source's current delay, with the `tile_type` the strata.tiles view names. */
function fakeEngine(source: EngineSource): TileEngine {
  const engine: TileEngine = {
    async getTile(tileset, id, signal) {
      if (fails.has(source)) throw new Error(`${source} is down`);
      const [z, x, y] = tileZxy(id);
      if (lacks.has(`${source}:${tileset}`)) return delayedEngine(delays[source], () => null).getTile(tileset, id, signal);
      const [bytes, info] = await Promise.all([volume.getTile(tileset, z, x, y), volume.info(tileset)]);
      let tile = bytes && info ? { tile: bytes, type: info.type } : null;
      // Lakebase makes some layers of the basin tile: here, those layers cut from the fixture tile.
      const made = engine.makes?.(tileset, z);
      if (tile && made) tile = { ...tile, tile: keepLayers(tile.tile, made), layers: made } as typeof tile;
      return delayedEngine(delays[source], () => tile).getTile(tileset, id, signal);
    },
    async hasTileset(tileset) {
      return !lacks.has(`${source}:${tileset}`) && (await volume.info(tileset)) !== null;
    },
  };
  if (BATCH) {
    // One statement for the tiles that arrive together: the engine's delay once, and a little more for each tile it returns.
    (engine as BatchReader).getTiles = async (tileset, ids, signal) => {
      if (fails.has(source)) throw new Error(`${source} is down`);
      const found = new Map<bigint, EngineTile>();
      const info = await volume.info(tileset);
      for (const id of ids) {
        const [z, x, y] = tileZxy(id);
        const bytes = lacks.has(`${source}:${tileset}`) ? null : await volume.getTile(tileset, z, x, y);
        if (bytes && info) found.set(id, { tile: bytes, type: info.type });
      }
      await delayedEngine(delays[source] + PER_TILE_MS * ids.length, () => null).getTile(tileset, 0n, signal);
      return found;
    };
  }
  // Lakebase serves the synced tile tables, whole tiles like the other engines; STRATA_FAKE_LAKEBASE_TILES=postgis makes it the engine that makes the basin's wells and watersheds
  if (source === "lakebase" && process.env.STRATA_FAKE_LAKEBASE_TILES === "postgis") engine.makes = (tileset, z) => (layersAt(tileset, z).length ? layersAt(tileset, z) : null);
  return engine;
}

/** A fake engine as the route gets it: with the batching of the app's engines when STRATA_FAKE_BATCH=1. */
const served = (source: EngineSource): TileEngine =>
  BATCH ? batching(fakeEngine(source) as BatchReader, { onLaunch: (r) => statements.push({ source, tileset: r.tileset, ids: r.ids.map(String), priority: r.priority, started: Date.now() }) }) : fakeEngine(source);

const app = express();
app.use(express.json());

// Rehearsal capture and recorded playback, in front of every /api route (the same middleware the app server mounts).
const rehearsal = makeRehearsal({ rehearsal: process.env.STRATA_REHEARSAL === "1", root: process.env.STRATA_RECORDINGS_DIR ? localRoot(process.env.STRATA_RECORDINGS_DIR) : undefined });
installRehearsal(app, rehearsal);
mountFirst(app, aoiQueryGuard(path.resolve(here, "../../config/queries")));
if (process.env.STRATA_RECORD === "1" && process.env.STRATA_REHEARSAL === "1") {
  rehearsal.start(bootRecordingName({ recordName: process.env.STRATA_RECORD_NAME || "rehearsal-dev", recordOverwrite: process.env.STRATA_RECORD_OVERWRITE === "1" }), { replace: process.env.STRATA_RECORD_OVERWRITE === "1" }).catch((e: unknown) => console.error("[rehearse]", e instanceof Error ? e.message : e));
}

registerAdminRoutes(app);
// The header chip reads this: the fixture server is the first of the three levels.
registerModeRoute(app, { mode: "local-fixtures", readOnly: false });
registerStrataRoutes(app, {
  volume,
  engines: { dbsql: served("dbsql"), rt: served("rt"), lakebase: served("lakebase") },
  defaults: { strata_schema: "strata" },
});

/** What the fake workspace says the warehouses and the Lakebase compute are doing: /dev/warehouse?dbsql=STARTING&rt=STOPPED&lakebase=IDLE sets them, /dev/warehouse?reset=1 starts them again. */
const WORKSPACE_RUNNING = { dbsql: "RUNNING", rt: "RUNNING", lakebase: "ACTIVE" };
const workspace: Record<"dbsql" | "rt" | "lakebase", string> = { ...WORKSPACE_RUNNING };

// The engine cards: the configuration of a workspace that looks like the dev one, and warehouses and a Lakebase compute that answer from here.
registerEngineConnect(app, {
  cfg: readConfig({ STRATA_DATA_VOLUME: "/Volumes/main/strata/data", STRATA_WAREHOUSE_ID: "0123456789abcdef", STRATA_RT_WAREHOUSE_ID: "fedcba9876543210", LAKEBASE_ENDPOINT: "projects/strata/branches/production/endpoints/primary" }),
  env: { DATABRICKS_CLIENT_ID: "00000000-1111-4222-8333-444444444444", PGHOST: "ep-fixture.database.us-west-2.cloud.databricks.com", PGDATABASE: "databricks_postgres" },
  auth: () => ({ host: "https://fixture.cloud.databricks.com", authHeaders: async () => new Headers() }),
  fetch: (async (url: string) => {
    if (String(url).includes("/sql/warehouses/0123456789abcdef")) return Response.json({ name: "strata-sql", state: workspace.dbsql, warehouse_type: "PRO", cluster_size: "2X-Small", enable_serverless_compute: true });
    if (String(url).includes("/sql/warehouses/")) return Response.json({ name: "strata-rt", state: workspace.rt, warehouse_type: "REALTIME", cluster_size: "Small" });
    return Response.json({ status: { current_state: workspace.lakebase, suspend_timeout_duration: "300s", autoscaling_limit_min_cu: 0.5, autoscaling_limit_max_cu: 1 } });
  }) as unknown as typeof fetch,
  volumeFact: async () => {
    const i = await volume.info("vector_basin");
    return i ? `vector_basin.pmtiles header read: ${i.type}, z${i.minzoom}-${i.maxzoom}` : "vector_basin.pmtiles not found";
  },
});

// Acts 3 to 5 against fakes: the replay lands in memory and shows up in the live queries; the engines answer after a
// delay; Lakebase is in memory; Genie streams a canned answer. A fixed seed is not needed: the delays carry the story.
const fakeDelays = defaultDelays();
const telemetry = fakeTelemetry(fakeDelays, FIXTURES);
const engines = fakeEngines(fakeDelays, FIXTURES);
registerReplayRoutes(app, {
  replay: makeReplay({
    zerobus: telemetry.zerobus,
    describe: () => "fixtures/replay/usgs_sample.jsonl",
    lines: async () => parseReplayJsonl(readFileSync(path.join(FIXTURES, "replay/usgs_sample.jsonl"), "utf8")).lines,
  }),
});
registerEngineRoutes(app, makeEngines({ dbsql: engines.screen, rt: engines.rt, caps: { users: 100, seconds: 30 } }));
registerLakebaseRoutes(app, makeLakebase({ pg: fakePg(fakeDelays, FIXTURES) }));
// The times of the three reads are the ones measured live on the dev workspace (scripts/measure_screening.py), not times of these fakes.
const readRows = JSON.parse(readFileSync(path.join(FIXTURES, "queries/screening_reads.json"), "utf8")) as { engine: string; ms: number | null; note: string }[];
const reads = { ms: Object.fromEntries(readRows.map((r) => [r.engine, r.ms])), short: readRows[0]?.note ?? "" };
registerScreeningRoutes(app, makeScreening({ readers: fakeCellReaders(FIXTURES), measured: { ms: reads.ms, note: reads.short } }));
registerLiveRoutes(app, makeLive({ dir: path.resolve(here, "../../config/queries"), schema: "strata", rt: telemetry.runner, dbsql: telemetry.runner }));
registerFakeGenie(app);
// The vetted questions of the pre-show, from fixtures/genie/recommends.json.
registerRecommendsRoute(app, makeRecommends({ read: () => readRecommends(localRoot(FIXTURES)) }));

// The recorded query results, served the way the analytics route serves ARROW_STREAM.
const queryFiles = new Set(readdirSync(path.join(FIXTURES, "queries")).map((f) => f.replace(/\.json$/, "")));
app.post("/api/analytics/query/:key", (req, res) => {
  const key = req.params.key;
  if (!queryFiles.has(key)) {
    res.status(404).json({ error: `no query ${key}` });
    return;
  }
  let rows = JSON.parse(readFileSync(path.join(FIXTURES, "queries", `${key}.json`), "utf8")) as Record<string, unknown>[];
  // The wells are the ones inside the AOI asked for, as the real query returns them.
  const aoi = (req.body as { parameters?: { aoi_wkt?: { value?: string } } } | undefined)?.parameters?.aoi_wkt?.value;
  if (key === "aoi_wells" && aoi && validateAoiWkt(aoi).ok) rows = rows.filter((r) => containsPoint(aoi, Number(r.lon), Number(r.lat)));
  res.setHeader("Content-Type", "application/vnd.apache.arrow.stream");
  res.end(Buffer.from(wireArrow(rows)));
});

// The statements of the fake engines since the last call (STRATA_FAKE_BATCH=1): /dev/statements?clear=1 empties the list.
app.get("/dev/statements", (req, res) => {
  res.json(statements);
  if (req.query.clear) statements.length = 0;
});

// Set what the fake workspace says an engine is doing (the state route and the engine cards read it); the app's caches keep an answer for 5 s, so a test clears them after.
app.get("/dev/warehouse", (req, res) => {
  if (req.query.reset) Object.assign(workspace, WORKSPACE_RUNNING);
  for (const s of ["dbsql", "rt", "lakebase"] as const) if (typeof req.query[s] === "string" && req.query[s]) workspace[s] = String(req.query[s]).toUpperCase();
  res.json(workspace);
});

// Set an engine's delay in ms: /dev/engine?rt=3000&dbsql=50
app.get("/dev/engine", (req, res) => {
  for (const s of ["dbsql", "rt", "lakebase"] as const) {
    const v = Number(req.query[s]);
    if (Number.isFinite(v) && v >= 0) delays[s] = v;
  }
  if (typeof req.query.fail === "string") {
    fails.clear();
    for (const f of req.query.fail.split(",")) if (f.trim() && f.trim() !== "none") fails.add(f.trim());
  }
  if (typeof req.query.lack === "string") {
    lacks.clear();
    for (const l of req.query.lack.split(",")) if (l.includes(":")) lacks.add(l.trim());
  }
  // The delays of the Act 3 to 5 fakes: /dev/engine?screen=3000&lookup=300&live=500&postgis=40
  const map = { screen: "screen", lookup: "rt", live: "live", postgis: "postgis" } as const;
  for (const [q, k] of Object.entries(map)) {
    const v = Number(req.query[q]);
    if (req.query[q] !== undefined && Number.isFinite(v) && v >= 0) fakeDelays[k] = v;
  }
  res.json({ ...delays, ...fakeDelays });
});

if (process.env.STRATA_STATIC) app.use(express.static(path.resolve(process.env.STRATA_STATIC)));

app.listen(PORT, () => {
  console.log(`Strata fixture server on http://localhost:${PORT}`);
});
