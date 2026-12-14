// Times what a map view costs on an engine of a workspace, with and without batching the tile reads, through the app's own tile route and engine code.
//
//   pnpm exec tsx scripts/measure_batching.ts --profile <cli profile> --warehouse <id> --catalog <c> --schema <s> [--engine dbsql|rt] [--table tiles] [--zoom 12] [--views 8] [--tiles 30]
//
// Each "view" asks, at once, for a block of adjacent tiles of vector_basin around the hero lease, as the map does; the next view is a block elsewhere, so no tile
// is cached. It prints, for each way (a statement for each tile, then batched): the tiles the engine served, the median and 95th percentile of their time,
// the tiles the Volume would have stood in for (with the reason), and the time to the last tile of a view. Read only: the engine runs SELECTs.
import { execFileSync } from "node:child_process";
import { batching } from "../server/tiles/batcher.js";
import { StatementEngine } from "../server/tiles/engines.js";
import { makeTilesRoute } from "../server/routes/tiles.js";
import { ENGINE_MODES } from "../server/config.js";
import type { TileVolume } from "../server/tiles/types.js";

const arg = (k: string, d?: string): string => {
  const i = process.argv.indexOf(`--${k}`);
  const v = i >= 0 ? process.argv[i + 1] : d;
  if (v === undefined) throw new Error(`--${k} is required`);
  return v;
};
const profile = arg("profile");
const warehouse = arg("warehouse");
const table = `${arg("catalog")}.${arg("schema")}.${arg("table", "tiles")}`;
const engine = arg("engine", "dbsql") as "dbsql" | "rt";
const zoom = Number(arg("zoom", "12"));
const views = Number(arg("views", "8"));
const count = Number(arg("tiles", "30"));
const host = (JSON.parse(execFileSync("databricks", ["auth", "env", "--profile", profile], { encoding: "utf8" })) as { env: { DATABRICKS_HOST: string } }).env.DATABRICKS_HOST;
const token = (JSON.parse(execFileSync("databricks", ["auth", "token", "--profile", profile, "-o", "json"], { encoding: "utf8" })) as { access_token: string }).access_token;

const authHeaders = async () => new Headers({ Authorization: `Bearer ${token}` });
const volume: TileVolume = {
  info: async () => ({ tileset: "vector_basin", type: "mvt", minzoom: 5, maxzoom: 15, bounds: [-109, 27, -97, 37], center: [-103.8, 32, 8] }),
  getTile: async () => null,
};

/** A block of `count` adjacent tiles, `cols` wide, from a corner that moves for each view. */
function block(view: number): [number, number, number][] {
  const n = 2 ** zoom;
  const x0 = Math.floor(((-103.84 + 180) / 360) * n) - 3 + view * 7;
  const y0 = Math.floor(((1 - Math.asinh(Math.tan((32 * Math.PI) / 180)) / Math.PI) / 2) * n) - 2 + (view % 3) * 5;
  const cols = 6;
  return Array.from({ length: count }, (_, i) => [zoom, x0 + (i % cols), y0 + Math.floor(i / cols)]);
}

const pct = (v: number[], q: number) => (v.length ? [...v].sort((a, b) => a - b)[Math.min(v.length - 1, Math.floor(q * v.length))] : NaN);

async function run(batched: boolean): Promise<void> {
  const raw = new StatementEngine({ host, authHeaders, warehouseId: warehouse, table, mode: ENGINE_MODES[engine] });
  const route = makeTilesRoute({ volume, engines: { [engine]: batched ? batching(raw) : raw } });
  // warm the engine, as a talk's first tile does, so the views measure the steady state
  await route.get(engine, "vector_basin", zoom, 1, 1);
  const ms: number[] = [];
  const walls: number[] = [];
  const fb: Record<string, number> = {};
  let served = 0;
  let empty = 0;
  for (let v = 0; v < views; v++) {
    const t0 = performance.now();
    const res = await Promise.all(block(v).map(([z, x, y]) => route.get(engine, "vector_basin", z, x, y)));
    walls.push(performance.now() - t0);
    for (const r of res) {
      const src = r.headers["x-strata-source"] ?? "";
      const why = /fallback=(\w+)/.exec(src)?.[1];
      if (why) fb[why] = (fb[why] ?? 0) + 1;
      else if (src.startsWith(engine)) {
        served++;
        if (r.status === 204) empty++;
        else ms.push(Number(r.headers["x-strata-ms"]));
      }
    }
    await new Promise((r) => setTimeout(r, 400));
  }
  const total = views * count;
  console.log(
    `${batched ? "batched  " : "per tile "} z${zoom} ${engine}: ${total} tiles in ${views} views; engine served ${served} (${empty} empty), fallbacks ${JSON.stringify(fb)}; ` +
      `tile ms p50 ${pct(ms, 0.5).toFixed(0)} p95 ${pct(ms, 0.95).toFixed(0)}; view to last tile p50 ${pct(walls, 0.5).toFixed(0)} ms p95 ${pct(walls, 0.95).toFixed(0)} ms`,
  );
}

await run(false);
await run(true);
