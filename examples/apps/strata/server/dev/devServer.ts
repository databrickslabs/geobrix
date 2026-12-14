// A stand-in server for developing the map without a workspace: the same tile routes over the fixture archives,
// engines that answer from the fixtures after a delay, and recorded query results served as Arrow.
//
//   pnpm dev:fixtures                              (PORT, default 3101)
//   curl 'localhost:3101/dev/engine?rt=3000'       make the RT engine slow, to see the fallback
//
//   STRATA_STATIC=dist/client                      also serve the built client (the end-to-end tests run against it)
//   STRATA_PMTILES_DIR=<folder>                    serve the Volume's PMTiles archives from this folder instead of fixtures/
//   STRATA_RECORDINGS_DIR=<folder>                 where recordings are kept (played back whenever it is set)
//   STRATA_REHEARSAL=1                             switch the rehearsal on (capture, /api/rehearse); STRATA_RECORD=1 starts one
//                                                  at boot (STRATA_RECORD_NAME, default rehearsal-dev, plus the date and time
//                                                  unless STRATA_RECORD_OVERWRITE=1)
import { existsSync, readFileSync, readdirSync } from "node:fs";
import path from "node:path";
import { Readable } from "node:stream";
import { fileURLToPath } from "node:url";
import { tableFromJSON, tableToIPC } from "apache-arrow";
import express from "express";
import { containsPoint, validateAoiWkt } from "../aoi.js";
import { parseReplayJsonl } from "../replay/source.js";
import { makeEngines, registerEngineRoutes } from "../routes/engines.js";
import { makeLakebase, registerLakebaseRoutes } from "../routes/lakebase.js";
import { HttpError } from "../http.js";
import { makeProducts, registerProductRoutes, type ProductSource } from "../routes/products.js";
import { makeScreening, registerScreeningRoutes } from "../routes/screening.js";
import { makeLive, registerLiveRoutes } from "../routes/live.js";
import { makeReplay, registerReplayRoutes } from "../routes/replay.js";
import { aoiQueryGuard } from "../routes/aoiQueryGuard.js";
import { installRehearsal, makeRehearsal, mountFirst } from "../routes/rehearse.js";
import { registerStrataRoutes } from "../routes/strata.js";
import { registerAdminRoutes } from "../routes/admin.js";
import { localRoot } from "../recordingFs.js";
import { bootRecordingName } from "../config.js";
import { delayedEngine } from "../tiles/engines.js";
import { PmtilesVolume } from "../tiles/pmtilesVolume.js";
import { tileZxy } from "../tiles/tileId.js";
import type { EngineSource, TileEngine } from "../tiles/types.js";
import { defaultDelays, fakeCellReaders, fakeEngines, fakePg, fakeTelemetry, registerFakeGenie } from "./fakes.js";

const here = path.dirname(fileURLToPath(import.meta.url));
const FIXTURES = path.resolve(here, "../../fixtures");
const PORT = Number(process.env.PORT) || 3101;

// STRATA_PMTILES_DIR points the Volume at another folder of archives (for example a copy of the real ones, downloaded read-only): never committed.
const volume = PmtilesVolume.fromDir(process.env.STRATA_PMTILES_DIR ? path.resolve(process.env.STRATA_PMTILES_DIR) : FIXTURES);
const delays: Record<EngineSource, number> = {
  dbsql: Number(process.env.STRATA_FAKE_DBSQL_MS ?? 120),
  rt: Number(process.env.STRATA_FAKE_RT_MS ?? 25),
};

/** An engine that finds the tile in the fixture archive after the source's current delay, with the `tile_type` the strata.tiles view names. */
function fakeEngine(source: EngineSource): TileEngine {
  return {
    async getTile(tileset, id, signal) {
      const [z, x, y] = tileZxy(id);
      const [bytes, info] = await Promise.all([volume.getTile(tileset, z, x, y), volume.info(tileset)]);
      const tile = bytes && info ? { tile: bytes, type: info.type } : null;
      return delayedEngine(delays[source], () => tile).getTile(tileset, id, signal);
    },
  };
}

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
registerStrataRoutes(app, {
  volume,
  engines: { dbsql: fakeEngine("dbsql"), rt: fakeEngine("rt") },
  defaults: { strata_schema: "strata" },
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
// The products of a lease: the table is the recorded query result, the files are tiny stand-ins (fixtures/products). The route is the app's.
const productRows = JSON.parse(readFileSync(path.join(FIXTURES, "queries/aoi_products.json"), "utf8")) as { aoi_name: string; kind: string; bytes: number }[];
const standIn: ProductSource = {
  async open(volumePath) {
    const m = /\/products\/([a-z0-9_]+)\/([a-z0-9_]+)\.tif$/.exec(volumePath);
    const file = m ? path.join(FIXTURES, "products", `${m[1]}_${m[2]}.tif`) : "";
    if (!file || !existsSync(file)) throw new HttpError("the file is not made yet", 404);
    const data = readFileSync(file);
    return { body: Readable.from([data]), length: data.length };
  },
  async head(volumePath) {
    const m = /\/products\/([a-z0-9_]+)\/([a-z0-9_]+)\.tif$/.exec(volumePath);
    const file = m ? path.join(FIXTURES, "products", `${m[1]}_${m[2]}.tif`) : "";
    if (!file || !existsSync(file)) throw new HttpError("the file is not made yet", 404);
    return { length: readFileSync(file).length };
  },
};
registerProductRoutes(app, makeProducts({ table: async () => productRows.map((r) => ({ aoi: r.aoi_name, kind: r.kind, path: `/Volumes/strata/strata/products/${r.aoi_name}/${r.kind}.tif`, bytes: r.bytes })), source: standIn }));
// The times of the three reads are the ones measured live on the dev workspace (scripts/measure_screening.py), not times of these fakes.
const readRows = JSON.parse(readFileSync(path.join(FIXTURES, "queries/screening_reads.json"), "utf8")) as { engine: string; ms: number | null; note: string }[];
const reads = { ms: Object.fromEntries(readRows.map((r) => [r.engine, r.ms])), short: readRows[0]?.note ?? "" };
registerScreeningRoutes(app, makeScreening({ readers: fakeCellReaders(FIXTURES), measured: { ms: reads.ms, note: reads.short } }));
registerLiveRoutes(app, makeLive({ dir: path.resolve(here, "../../config/queries"), schema: "strata", rt: telemetry.runner, dbsql: telemetry.runner }));
registerFakeGenie(app);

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
  res.end(Buffer.from(tableToIPC(tableFromJSON(rows), "stream")));
});

// Set an engine's delay in ms: /dev/engine?rt=3000&dbsql=50
app.get("/dev/engine", (req, res) => {
  for (const s of ["dbsql", "rt"] as const) {
    const v = Number(req.query[s]);
    if (Number.isFinite(v) && v >= 0) delays[s] = v;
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
