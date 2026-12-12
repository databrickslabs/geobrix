import path from "node:path";
import { gzipSync } from "node:zlib";
import { Binary, Table, tableToIPC, vectorFromArray } from "apache-arrow";
import { describe, expect, test, vi } from "vitest";
import { makeTilesRoute, registerTilesRoutes } from "../routes/tiles";
import { delayedEngine, StatementEngine } from "../tiles/engines";
import { FilesApiSource, PmtilesVolume } from "../tiles/pmtilesVolume";
import type { TileEngine, TilesetInfo, TileVolume } from "../tiles/types";

const FIXTURES = path.resolve(__dirname, "../../fixtures");
const INFO: TilesetInfo = { tileset: "vector_basin", type: "mvt", minzoom: 5, maxzoom: 12, bounds: [-105, 30, -102, 33], center: [-103.6, 31.9, 7] };
const VOLUME_BYTES = new Uint8Array([9, 9, 9]);
const ENGINE_BYTES = new Uint8Array([1, 2, 3, 4]);

function okVolume(tile: Uint8Array | null = VOLUME_BYTES): TileVolume & { calls: number } {
  const v = {
    calls: 0,
    info: async (t: string) => (t === "vector_basin" ? INFO : null),
    getTile: async () => {
      v.calls += 1;
      return tile;
    },
  };
  return v;
}

function slowEngine(ms: number) {
  return delayedEngine(ms, () => ENGINE_BYTES);
}

function countingEngine(tile: Uint8Array | null = ENGINE_BYTES): TileEngine & { calls: number } {
  const e = {
    calls: 0,
    getTile: async () => {
      e.calls += 1;
      return tile;
    },
  };
  return e;
}

describe("the tile route", () => {
  test("engine tile slower than the timeout falls back to the volume", async () => {
    const route = makeTilesRoute({ engine: slowEngine(3000), volume: okVolume(), timeoutMs: 1500 });
    const t0 = performance.now();
    const res = await route.get("rt", "vector_basin", 10, 210, 410);
    expect(performance.now() - t0).toBeLessThan(2200);
    expect(res.headers["x-strata-source"]).toMatch(/^volume;fallback=timeout/);
    expect(res.body.length).toBeGreaterThan(0);
    expect(res.status).toBe(200);
  });

  test("a fast engine serves the tile and names itself", async () => {
    const engine = countingEngine();
    const route = makeTilesRoute({ engine, volume: okVolume() });
    const res = await route.get("dbsql", "vector_basin", 10, 210, 410);
    expect(res.headers["x-strata-source"]).toBe("dbsql");
    expect(res.headers["content-type"]).toBe("application/vnd.mapbox-vector-tile");
    expect([...res.body]).toEqual([...ENGINE_BYTES]);
  });

  test("the cache holds a tile per source, so a repeat does not reach the engine", async () => {
    const engine = countingEngine();
    const route = makeTilesRoute({ engine, volume: okVolume() });
    await route.get("rt", "vector_basin", 10, 210, 410);
    const again = await route.get("rt", "vector_basin", 10, 210, 410);
    expect(engine.calls).toBe(1);
    expect(again.headers["x-strata-cache"]).toBe("hit");
    await route.get("dbsql", "vector_basin", 10, 210, 410);
    expect(engine.calls).toBe(2);
  });

  test("the cache keeps the 2000 most recent tiles of a source", async () => {
    const volume = okVolume();
    const route = makeTilesRoute({ volume, cacheTiles: 2 });
    await route.get("volume", "vector_basin", 10, 1, 1);
    await route.get("volume", "vector_basin", 10, 2, 2);
    await route.get("volume", "vector_basin", 10, 1, 1); // touch: 2,2 is now the oldest
    await route.get("volume", "vector_basin", 10, 3, 3);
    expect(volume.calls).toBe(3);
    await route.get("volume", "vector_basin", 10, 1, 1);
    expect(volume.calls).toBe(3);
    await route.get("volume", "vector_basin", 10, 2, 2);
    expect(volume.calls).toBe(4);
  });

  test("an engine error falls back with its reason", async () => {
    const engine: TileEngine = { getTile: async () => Promise.reject(new Error("boom")) };
    const res = await makeTilesRoute({ engine, volume: okVolume() }).get("rt", "vector_basin", 10, 210, 410);
    expect(res.headers["x-strata-source"]).toBe("volume;fallback=error");
    expect(res.status).toBe(200);
  });

  test("a source with no engine falls back to the volume", async () => {
    const res = await makeTilesRoute({ volume: okVolume() }).get("rt", "vector_basin", 10, 210, 410);
    expect(res.headers["x-strata-source"]).toBe("volume;fallback=unconfigured");
  });

  test("after a timeout the engine is skipped until the cooldown ends", async () => {
    let t = 0;
    const engine = countingEngine();
    const slow = { calls: 0, getTile: (...a: Parameters<TileEngine["getTile"]>) => { slow.calls += 1; return slowEngine(5000).getTile(...a); } };
    const route = makeTilesRoute({ engines: { rt: slow, dbsql: engine }, volume: okVolume(), timeoutMs: 20, cooldownMs: 1000, now: () => t });
    const first = await route.get("rt", "vector_basin", 10, 1, 1);
    expect(first.headers["x-strata-source"]).toBe("volume;fallback=timeout");
    const second = await route.get("rt", "vector_basin", 10, 2, 2);
    expect(second.headers["x-strata-source"]).toBe("volume;fallback=timeout");
    expect(slow.calls).toBe(1);
    // The other engine is not penalised.
    expect((await route.get("dbsql", "vector_basin", 10, 2, 2)).headers["x-strata-source"]).toBe("dbsql");
    t = 1500;
    await route.get("rt", "vector_basin", 10, 3, 3);
    expect(slow.calls).toBe(2);
  });

  test("a gzip tile from an engine is served uncompressed", async () => {
    const raw = new Uint8Array([7, 7, 7, 7, 7, 7, 7, 7]);
    const engine = countingEngine(new Uint8Array(gzipSync(raw)));
    const res = await makeTilesRoute({ engine, volume: okVolume() }).get("rt", "vector_basin", 10, 1, 1);
    expect([...res.body]).toEqual([...raw]);
  });

  test("an empty tile is a 204 that still names its source", async () => {
    const res = await makeTilesRoute({ volume: okVolume(null) }).get("volume", "vector_basin", 10, 1, 1);
    expect(res.status).toBe(204);
    expect(res.headers["x-strata-source"]).toBe("volume");
  });

  test("bad requests are refused", async () => {
    const route = makeTilesRoute({ volume: okVolume() });
    expect((await route.get("nope", "vector_basin", 1, 0, 0)).status).toBe(404);
    expect((await route.get("volume", "unknown", 1, 0, 0)).status).toBe(404);
    expect((await route.get("volume", "../etc", 1, 0, 0)).status).toBe(400);
    expect((await route.get("volume", "vector_basin", 1, 2, 0)).status).toBe(400);
    expect((await route.get("volume", "vector_basin", -1, 0, 0)).status).toBe(400);
    expect((await route.get("volume", "vector_basin", 1, 0.5, 0)).status).toBe(400);
  });

  test("the stats report the p50 per source and count the fallbacks", async () => {
    const route = makeTilesRoute({ engine: slowEngine(500), volume: okVolume(), timeoutMs: 10 });
    await route.get("volume", "vector_basin", 10, 1, 1);
    await route.get("rt", "vector_basin", 10, 2, 2);
    const s = route.stats();
    expect(s.volume.n).toBe(2); // the direct read and the fallback read
    expect(s.rt.fallbacks).toBe(1);
    expect(s.rt.n).toBe(0);
    expect(s.dbsql.p50).toBeNull();
  });
});

describe("the Express adapter", () => {
  test("sets the status, the headers and the body", async () => {
    const handlers: Record<string, (req: unknown, res: unknown) => Promise<void> | void> = {};
    const app = { get: (p: string, h: (req: unknown, res: unknown) => void) => void (handlers[p] = h) };
    registerTilesRoutes(app as never, makeTilesRoute({ volume: okVolume() }), ["vector_basin"]);
    const headers: Record<string, string> = {};
    let status = 0;
    let body: unknown;
    const res = {
      status(s: number) { status = s; return res; },
      setHeader(k: string, v: string) { headers[k] = v; return res; },
      end(b: unknown) { body = b; },
    };
    await handlers["/api/tiles/:source/:tileset/:z/:x/:y"]({ params: { source: "volume", tileset: "vector_basin", z: "10", x: "210", y: "410" } }, res);
    expect(status).toBe(200);
    expect(headers["x-strata-source"]).toBe("volume");
    expect(Buffer.isBuffer(body)).toBe(true);
    await handlers["/api/tiles/:source/:tileset/:z/:x/:y"]({ params: { source: "volume", tileset: "vector_basin", z: "10", x: "-1", y: "410" } }, res);
    expect(status).toBe(400);
  });
});

describe("the statement engine", () => {
  const cfg = (fetchFn: typeof fetch) => ({
    host: "https://example.invalid/",
    warehouseId: "wh1",
    table: "cat.strata.tiles",
    authHeaders: async () => new Headers({ Authorization: "Bearer t" }),
    fetch: fetchFn,
  });
  const arrowCell = (bytes: Uint8Array): string => {
    const table = new Table({ tile: vectorFromArray([bytes], new Binary()) });
    return Buffer.from(tableToIPC(table, "stream")).toString("base64");
  };
  const ok = (result: unknown) => async () => new Response(JSON.stringify({ status: { state: "SUCCEEDED" }, result }), { status: 200 });

  test("binds the id and the tileset, and never splices them into the SQL", () => {
    const e = new StatementEngine(cfg(fetch));
    const req = e.request("vector_basin'; DROP TABLE x; --", 559159n) as { statement: string; parameters: { name: string; value: string; type: string }[] };
    expect(req.statement).toBe("SELECT tile FROM cat.strata.tiles WHERE tile_id = :tile_id AND tileset = :tileset");
    expect(req.parameters).toEqual([
      { name: "tile_id", value: "559159", type: "BIGINT" },
      { name: "tileset", value: "vector_basin'; DROP TABLE x; --", type: "STRING" },
    ]);
  });

  test("refuses a table name that is not a plain identifier", () => {
    expect(() => new StatementEngine({ ...cfg(fetch), table: "t; DROP TABLE x" })).toThrow();
  });

  test("decodes the inline Arrow attachment RT returns, with no data_array", async () => {
    const f = vi.fn(ok({ attachment: arrowCell(new Uint8Array([5, 6, 7])), data_array: [] }));
    const tile = await new StatementEngine(cfg(f as never)).getTile("vector_basin", 42n, new AbortController().signal);
    expect([...(tile as Uint8Array)]).toEqual([5, 6, 7]);
    const [url, init] = f.mock.calls[0] as unknown as [string, RequestInit];
    expect(url).toBe("https://example.invalid/api/2.0/sql/statements/");
    expect(JSON.parse(init.body as string).format).toBe("ARROW_STREAM");
    expect((init.headers as Headers).get("Authorization")).toBe("Bearer t");
  });

  test("reads a JSON_ARRAY reply with a base64 cell", async () => {
    const f = ok({ data_array: [[Buffer.from([8, 8]).toString("base64")]] });
    const tile = await new StatementEngine(cfg(f as never)).getTile("t", 1n, new AbortController().signal);
    expect([...(tile as Uint8Array)]).toEqual([8, 8]);
  });

  test("an empty result is an empty tile", async () => {
    const f = ok({ data_array: [] });
    expect(await new StatementEngine(cfg(f as never)).getTile("t", 1n, new AbortController().signal)).toBeNull();
  });

  test("a failed statement is an error, so the route can fall back", async () => {
    const f = async () => new Response(JSON.stringify({ status: { state: "FAILED", error: { error_code: "UNSUPPORTED_FEATURE" } } }), { status: 200 });
    await expect(new StatementEngine(cfg(f as never)).getTile("t", 1n, new AbortController().signal)).rejects.toThrow(/FAILED/);
    const g = async () => new Response("no", { status: 503 });
    await expect(new StatementEngine(cfg(g as never)).getTile("t", 1n, new AbortController().signal)).rejects.toThrow(/503/);
  });
});

describe("the Volume source", () => {
  test("reads a byte range with the Files API", async () => {
    const f = vi.fn(async () => new Response(new Uint8Array([1, 2, 3]), { status: 206 }));
    const src = new FilesApiSource({ host: "https://h.invalid", authHeaders: async () => new Headers({ Authorization: "Bearer t" }), fetch: f as never }, "/Volumes/c/strata/v/tiles/a.pmtiles");
    const { data } = await src.getBytes(10, 3);
    expect(new Uint8Array(data)).toEqual(new Uint8Array([1, 2, 3]));
    const [url, init] = f.mock.calls[0] as unknown as [string, RequestInit];
    expect(url).toBe("https://h.invalid/api/2.0/fs/files/Volumes/c/strata/v/tiles/a.pmtiles");
    expect((init.headers as Headers).get("Range")).toBe("bytes=10-12");
  });

  test("slices the body when the server ignores Range", async () => {
    const f = async () => new Response(new Uint8Array([0, 1, 2, 3, 4, 5]), { status: 200 });
    const src = new FilesApiSource({ host: "https://h.invalid", authHeaders: async () => new Headers(), fetch: f as never }, "/Volumes/c/s/v/a.pmtiles");
    expect(new Uint8Array((await src.getBytes(2, 3)).data)).toEqual(new Uint8Array([2, 3, 4]));
  });

  test("a failed read is an error", async () => {
    const f = async () => new Response("", { status: 403 });
    const src = new FilesApiSource({ host: "https://h.invalid", authHeaders: async () => new Headers(), fetch: f as never }, "/Volumes/c/s/v/a.pmtiles");
    await expect(src.getBytes(0, 10)).rejects.toThrow(/403/);
  });
});

describe("the fixture archives", () => {
  const volume = PmtilesVolume.fromDir(FIXTURES);
  const tileOf = (lon: number, lat: number, z: number): [number, number] => {
    const n = 2 ** z;
    const x = Math.floor(((lon + 180) / 360) * n);
    const y = Math.floor(((1 - Math.log(Math.tan((lat * Math.PI) / 180) + 1 / Math.cos((lat * Math.PI) / 180)) / Math.PI) / 2) * n);
    return [x, y];
  };

  test("the vector archive reports its type and zoom range", async () => {
    const info = await volume.info("vector_basin");
    expect(info).toMatchObject({ type: "mvt", minzoom: 5, maxzoom: 12 });
  });

  test("the raster archives report their types", async () => {
    expect((await volume.info("naip"))?.type).toBe("jpeg");
    expect((await volume.info("hillshade"))?.type).toBe("png");
    expect(await volume.info("missing")).toBeNull();
  });

  test("a tile over the basin reads back as bytes through the route", async () => {
    const [x, y] = tileOf(-103.6, 31.9, 7);
    const route = makeTilesRoute({ volume });
    const res = await route.get("volume", "vector_basin", 7, x, y);
    expect(res.status).toBe(200);
    expect(res.body.length).toBeGreaterThan(50);
    // Uncompressed MVT begins with a layer field (tag 0x1a), not the gzip magic.
    expect(res.body[0]).toBe(0x1a);
  });
});
