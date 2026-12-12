// A stand-in server for developing the map without a workspace: the same tile routes over the fixture archives,
// engines that answer from the fixtures after a delay, and recorded query results served as Arrow.
//
//   pnpm dev:fixtures                              (PORT, default 3101)
//   curl 'localhost:3101/dev/engine?rt=3000'       make the RT engine slow, to see the fallback
import { readFileSync, readdirSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { tableFromJSON, tableToIPC } from "apache-arrow";
import express from "express";
import { registerStrataRoutes } from "../routes/strata";
import { delayedEngine } from "../tiles/engines";
import { PmtilesVolume } from "../tiles/pmtilesVolume";
import { tileZxy } from "../tiles/tileId";
import type { EngineSource, TileEngine } from "../tiles/types";

const here = path.dirname(fileURLToPath(import.meta.url));
const FIXTURES = path.resolve(here, "../../fixtures");
const PORT = Number(process.env.PORT) || 3101;

const volume = PmtilesVolume.fromDir(FIXTURES);
const delays: Record<EngineSource, number> = {
  dbsql: Number(process.env.STRATA_FAKE_DBSQL_MS ?? 120),
  rt: Number(process.env.STRATA_FAKE_RT_MS ?? 25),
};

/** An engine that finds the tile in the fixture archive after the source's current delay. */
function fakeEngine(source: EngineSource): TileEngine {
  return {
    async getTile(tileset, id, signal) {
      const [z, x, y] = tileZxy(id);
      const tile = await volume.getTile(tileset, z, x, y);
      return delayedEngine(delays[source], () => tile).getTile(tileset, id, signal);
    },
  };
}

const app = express();
app.use(express.json());

registerStrataRoutes(app, {
  volume,
  engines: { dbsql: fakeEngine("dbsql"), rt: fakeEngine("rt") },
  defaults: { strata_schema: "strata" },
});

// The recorded query results, served the way the analytics route serves ARROW_STREAM.
const queryFiles = new Set(readdirSync(path.join(FIXTURES, "queries")).map((f) => f.replace(/\.json$/, "")));
app.post("/api/analytics/query/:key", (req, res) => {
  const key = req.params.key;
  if (!queryFiles.has(key)) {
    res.status(404).json({ error: `no query ${key}` });
    return;
  }
  const rows = JSON.parse(readFileSync(path.join(FIXTURES, "queries", `${key}.json`), "utf8")) as Record<string, unknown>[];
  res.setHeader("Content-Type", "application/vnd.apache.arrow.stream");
  res.end(Buffer.from(tableToIPC(tableFromJSON(rows), "stream")));
});

// Set an engine's delay in ms: /dev/engine?rt=3000&dbsql=50
app.get("/dev/engine", (req, res) => {
  for (const s of ["dbsql", "rt"] as const) {
    const v = Number(req.query[s]);
    if (Number.isFinite(v) && v >= 0) delays[s] = v;
  }
  res.json(delays);
});

app.listen(PORT, () => {
  console.log(`Strata fixture server on http://localhost:${PORT}`);
});
