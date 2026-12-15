// Times the Volume's tiles through the DEPLOYED app's own tile route: what one tile costs when the app reads it from the PMTiles archive on the Unity Catalog Volume.
//
//   pnpm exec tsx scripts/probe_tiles.ts <app-url> <profile> [tileset=vector_basin] [zoom=12] [views=6] [--source=volume] [--warmups=0] [--runs=N] [--within=contours] [--write]
//
// `--runs=N` stops after N counted reads (the views asked for are the most it will try). `--source` is the tile source the footer switches to (volume, dbsql, rt, lakebase). An engine is read with the fallback off (`x-strata-fallback: off`), so the time is the
// engine's own and a tile the Volume stood in for is never counted; `--warmups=3` asks that many tiles first and throws their times away. `--write` replaces only the entry
// of the same source and tileset and keeps the others.
//
// It asks `views` map views (5 x 4 tiles each, at a random place inside the bounds of the `--within` tileset, the basin, so no browser has just read them) of `/api/tiles/volume/<tileset>/z/x/y`,
// tile by tile, and keeps the server's own time (`X-Strata-Ms`: the app reading the tile from the Volume, in the workspace's region, with no laptop round trip in it)
// of each tile that came back (200) and was not in the app's tile cache (`X-Strata-Cache: miss`). The first tile of a view may read a directory of the archive too, as
// a map's first tile there does. It signs in as the CLI profile (the token goes in an Authorization header and is never printed).
// `--write` saves the result in fixtures/queries/tile_timings.json, which the facts of the serving step are tied to (factsTied.test.ts).
import { execFileSync } from "node:child_process";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { percentile } from "./probe_live_queries.js";

/** The tile column and row of a longitude and latitude at zoom z (web mercator). */
export function tileOf(lon: number, lat: number, z: number): { x: number; y: number } {
  const n = 2 ** z;
  const r = (lat * Math.PI) / 180;
  return { x: Math.floor(((lon + 180) / 360) * n), y: Math.floor(((1 - Math.log(Math.tan(r) + 1 / Math.cos(r)) / Math.PI) / 2) * n) };
}

async function main() {
  const args = process.argv.slice(2).filter((a) => !a.startsWith("--"));
  const write = process.argv.includes("--write");
  const [url, profile, tileset = "vector_basin", zoomArg = "12", viewsArg = "6"] = args;
  const source = process.argv.find((a) => a.startsWith("--source="))?.slice(9) ?? "volume";
  const runs = Number(process.argv.find((a) => a.startsWith("--runs="))?.slice(7) ?? "Infinity");
  const warmups = Number(process.argv.find((a) => a.startsWith("--warmups="))?.slice(10) ?? "0");
  if (!["volume", "dbsql", "rt", "lakebase"].includes(source)) throw new Error(`--source is volume, dbsql, rt or lakebase, not ${source}`);
  if (!url || !profile) throw new Error("usage: tsx scripts/probe_tiles.ts <app-url> <profile> [tileset] [zoom] [views] [--write]");
  const base = new URL(url);
  if (write && /^(localhost|127\.|\[::1\])/.test(base.hostname)) throw new Error("--write needs the deployed app: a local server's time is not the in-region time");
  const root = base.origin;
  const token = JSON.parse(execFileSync("databricks", ["auth", "token", "--profile", profile, "-o", "json"], { encoding: "utf8" })).access_token as string;
  const headers: Record<string, string> = { Authorization: `Bearer ${token}` };
  const tileHeaders = source === "volume" ? headers : { ...headers, "x-strata-fallback": "off" };

  const infoRes = await fetch(`${root}/api/tiles/info`, { headers, redirect: "manual" });
  if (infoRes.status !== 200) throw new Error(`tiles info: HTTP ${infoRes.status}`);
  const infos = (await infoRes.json()) as Record<string, { bounds: [number, number, number, number]; minzoom: number; maxzoom: number }>;
  const info = infos[tileset];
  // The archive of the basin's vectors is bounded by the states it touches; the places are drawn inside the basin, where it has tiles.
  const within = process.argv.find((a) => a.startsWith("--within="))?.slice(9) ?? "contours";
  if (!info || !infos[within]) throw new Error(`${tileset} or ${within} is not a tileset of the app`);
  const z = Math.max(info.minzoom, Math.min(info.maxzoom, Number(zoomArg)));
  const [w, s, e, n] = infos[within].bounds;

  const ms: number[] = [];
  let asked = 0;
  // The warm-ups wake an engine that went cold; they are not counted.
  for (let i = 0; i < warmups; i++) {
    const at = tileOf(w + Math.random() * (e - w), s + Math.random() * (n - s), z);
    const res = await fetch(`${root}/api/tiles/${source}/${tileset}/${z}/${at.x}/${at.y}`, { headers: tileHeaders, redirect: "manual" });
    await res.arrayBuffer();
  }
  for (let v = 0; v < Number(viewsArg) && ms.length < runs; v++) {
    const at = tileOf(w + Math.random() * (e - w), s + Math.random() * (n - s), z);
    for (let dy = 0; dy < 4; dy++)
      for (let dx = 0; dx < 5 && ms.length < runs; dx++) {
        asked++;
        const res = await fetch(`${root}/api/tiles/${source}/${tileset}/${z}/${at.x + dx}/${at.y + dy}`, { headers: tileHeaders, redirect: "manual" });
        await res.arrayBuffer();
        const said = res.headers.get("x-strata-source") ?? "";
        // An engine's own read: no fallback (the Volume stood in) and no failure named in the source header.
        if (res.status !== 200 || res.headers.get("x-strata-cache") !== "miss" || !said.startsWith(source) || /fallback=|failed=/.test(said)) continue;
        const t = Number(res.headers.get("x-strata-ms"));
        if (Number.isFinite(t)) ms.push(t);
      }
  }
  if (ms.length < 30) throw new Error(`only ${ms.length} of ${asked} tiles came back from the Volume uncached: ask more views`);
  const result = { source, tileset, zoom: z, asked, tiles: ms.length, p50_ms: Math.round(percentile(ms, 50)), p95_ms: Math.round(percentile(ms, 95)), min_ms: Math.round(Math.min(...ms)) };
  console.log(JSON.stringify(result));
  if (write) {
    const file = new URL("../fixtures/queries/tile_timings.json", import.meta.url);
    const before = existsSync(file) ? (JSON.parse(readFileSync(file, "utf8")) as { timings: { source: string; tileset: string }[] }).timings : [];
    const kept = before.filter((x) => !(x.source === source && x.tileset === tileset));
    const order = ["volume", "dbsql", "rt", "lakebase"];
    const timings = [...kept, { ...result, measured_at: new Date().toISOString() }].sort((a, b) => order.indexOf(a.source) - order.indexOf(b.source));
    const out = { measured_at: new Date().toISOString(), where: "the deployed app, in the workspace's region: the app's own time to read a tile from the source, read from X-Strata-Ms; an engine is read with the fallback off", timings };
    writeFileSync(file, `${JSON.stringify(out, null, 2)}\n`);
    console.log("wrote fixtures/queries/tile_timings.json");
  }
}

if (import.meta.url === `file://${process.argv[1]}`) await main();
