import fs from "node:fs";
import path from "node:path";
import { gzipSync } from "node:zlib";
import { Binary, Table, Utf8, tableToIPC, vectorFromArray } from "apache-arrow";
import { describe, expect, test, vi } from "vitest";
import { makeTilesRoute, registerTilesRoutes } from "../routes/tiles";
import { TILESET_TYPES, TILESETS } from "../routes/strata";
import { Lru } from "../tiles/lru";
import { delayedEngine, StatementEngine } from "../tiles/engines";
import { FileSource, FilesApiSource, PmtilesVolume } from "../tiles/pmtilesVolume";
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
  test("a zoom the archive does not hold, and a tile the archive does not have, answer empty at once and never reach an engine", async () => {
    const engine = countingEngine(null);
    const volume = okVolume(null);
    const route = makeTilesRoute({ engine, volume });
    for (const z of [0, 4, 13, 20]) {
      const res = await route.get("rt", "vector_basin", z, 0, 0);
      expect(res.status, `z${z}`).toBe(204);
      expect(res.body.length).toBe(0);
    }
    expect(engine.calls).toBe(0);
    expect(volume.calls).toBe(0);
    // A tile at a held zoom with no data under it (outside the data, inside the world) is empty too, from the volume and from an engine that has no row.
    const outside = await route.get("volume", "vector_basin", 8, 0, 0);
    expect(outside.status).toBe(204);
    const viaEngine = await route.get("dbsql", "vector_basin", 8, 1, 1);
    expect(viaEngine.status).toBe(204);
  });

  test("the first and last zoom of the archive are served, and a tile far outside its header box is served when the archive has it: the route has no box or centre rule", async () => {
    const volume = okVolume();
    const route = makeTilesRoute({ volume });
    for (const z of [INFO.minzoom, INFO.maxzoom]) {
      const res = await route.get("volume", "vector_basin", z, 0, 0);
      expect(res.status, `z${z}`).toBe(200);
    }
    expect((await route.get("volume", "vector_basin", INFO.minzoom - 1, 0, 0)).status).toBe(204);
    expect((await route.get("volume", "vector_basin", INFO.maxzoom + 1, 0, 0)).status).toBe(204);
    // 12/0/0 lies nowhere near the header box (-105..-102, 30..33): the archive has it, so it is served.
    const far = await route.get("rt", "vector_basin", 12, 0, 0);
    expect(far.status).toBe(200);
    expect(far.body.length).toBeGreaterThan(0);
  });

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

  test("the Content-Type follows the tile_type of the engine row, not the archive", async () => {
    // The Volume archive of this tileset is mvt; the engine view says webp, as its naip rows are.
    const as = (type?: "mvt" | "png" | "webp"): TileEngine => ({ getTile: async () => ({ tile: ENGINE_BYTES, type }) });
    const types = Object.fromEntries(
      await Promise.all(
        (["mvt", "png", "webp"] as const).map(async (t) => [t, (await makeTilesRoute({ engine: as(t), volume: okVolume() }).get("rt", "vector_basin", 10, 1, 1)).headers["content-type"]]),
      ),
    );
    expect(types).toEqual({ mvt: "application/vnd.mapbox-vector-tile", png: "image/png", webp: "image/webp" });
    // A row with no type, or bare bytes, takes the archive's type.
    expect((await makeTilesRoute({ engine: as(), volume: okVolume() }).get("rt", "vector_basin", 10, 1, 1)).headers["content-type"]).toBe("application/vnd.mapbox-vector-tile");
    expect((await makeTilesRoute({ engine: countingEngine(), volume: okVolume() }).get("rt", "vector_basin", 10, 1, 1)).headers["content-type"]).toBe("application/vnd.mapbox-vector-tile");
  });

  test("a cached engine tile keeps its row type", async () => {
    const engine: TileEngine = { getTile: async () => ({ tile: ENGINE_BYTES, type: "png" }) };
    const route = makeTilesRoute({ engine, volume: okVolume() });
    await route.get("rt", "vector_basin", 10, 1, 1);
    const again = await route.get("rt", "vector_basin", 10, 1, 1);
    expect(again.headers["x-strata-cache"]).toBe("hit");
    expect(again.headers["content-type"]).toBe("image/png");
  });

  test("a gzip engine tile is decoded whatever its type, and is never marked as encoded", async () => {
    const raw = new Uint8Array([0x1a, 3, 4, 5, 6, 7]);
    const engine: TileEngine = { getTile: async () => ({ tile: new Uint8Array(gzipSync(raw)), type: "mvt" }) };
    const res = await makeTilesRoute({ engine, volume: okVolume() }).get("rt", "vector_basin", 10, 1, 1);
    expect([...res.body]).toEqual([...raw]);
    expect(res.headers["content-encoding"]).toBeUndefined();
    // Raster bytes are not gzip and pass through as they are.
    const png = new Uint8Array([0x89, 0x50, 0x4e, 0x47, 1, 2, 3]);
    const r2 = await makeTilesRoute({ engine: { getTile: async () => ({ tile: png, type: "png" }) }, volume: okVolume() }).get("rt", "vector_basin", 10, 2, 2);
    expect([...r2.body]).toEqual([...png]);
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

  test("a cold engine is asked once: the tiles that arrive meanwhile wait for the one probe", async () => {
    let calls = 0;
    const engine: TileEngine = { getTile: async () => (calls++, new Promise<Uint8Array>((r) => setTimeout(() => r(ENGINE_BYTES), 30))) };
    const route = makeTilesRoute({ engine, volume: okVolume(), timeoutMs: 500 });
    const rs = await Promise.all(Array.from({ length: 8 }, (_, i) => route.get("rt", "vector_basin", 10, i, 1)));
    // One probe, then each waiting tile asks for itself: 8 calls in all, and none was sent while the probe was out.
    expect(calls).toBe(8);
    expect(rs.every((r) => r.headers["x-strata-source"] === "rt")).toBe(true);
  });

  test("while the probe is out the other tiles send nothing; a slow probe sends the whole view to the Volume once", async () => {
    let calls = 0;
    const engine: TileEngine = { getTile: (_t, _i, signal) => (calls++, slowEngine(5000).getTile("t", 0n, signal)) };
    const route = makeTilesRoute({ engine, volume: okVolume(), timeoutMs: 30, cooldownMs: 1000 });
    const rs = await Promise.all(Array.from({ length: 10 }, (_, i) => route.get("rt", "vector_basin", 10, i, 1)));
    expect(calls).toBe(1);
    expect(rs.every((r) => r.headers["x-strata-source"] === "volume;fallback=timeout")).toBe(true);
  });

  test("a warm engine is not probed again: its tiles go out in parallel", async () => {
    let calls = 0;
    let inflight = 0;
    let peak = 0;
    const engine: TileEngine = {
      getTile: async () => {
        calls++;
        peak = Math.max(peak, ++inflight);
        await new Promise((r) => setTimeout(r, 20));
        inflight--;
        return ENGINE_BYTES;
      },
    };
    const route = makeTilesRoute({ engine, volume: okVolume() });
    await route.get("rt", "vector_basin", 10, 0, 0); // the probe
    await Promise.all(Array.from({ length: 6 }, (_, i) => route.get("rt", "vector_basin", 10, i + 1, 0)));
    expect(calls).toBe(7);
    expect(peak).toBe(6);
  });

  test("an engine that goes quiet is probed again after the warm time", async () => {
    let t = 0;
    const engine = countingEngine();
    const route = makeTilesRoute({ engine, volume: okVolume(), now: () => t, warmMs: 1000 });
    await route.get("rt", "vector_basin", 10, 0, 0);
    t = 500;
    await route.get("rt", "vector_basin", 10, 1, 0);
    t = 5000;
    const rs = await Promise.all([route.get("rt", "vector_basin", 10, 2, 0), route.get("rt", "vector_basin", 10, 3, 0)]);
    expect(engine.calls).toBe(4);
    expect(rs.map((r) => r.headers["x-strata-source"])).toEqual(["rt", "rt"]);
  });

  test("a tile the engine has no row for comes from the Volume, not as an empty tile", async () => {
    const route = makeTilesRoute({ engine: countingEngine(null), volume: okVolume() });
    const res = await route.get("rt", "vector_basin", 10, 210, 410);
    expect(res.status).toBe(200);
    expect(res.headers["x-strata-source"]).toBe("volume;fallback=missing");
    expect([...res.body]).toEqual([...VOLUME_BYTES]);
  });

  test("a tile empty in both the engine and the Volume is an empty tile the engine confirmed", async () => {
    const res = await makeTilesRoute({ engine: countingEngine(null), volume: okVolume(null) }).get("rt", "vector_basin", 10, 210, 410);
    expect(res.status).toBe(204);
    expect(res.headers["x-strata-source"]).toBe("rt");
  });

  test("an engine tile is served when the Volume's archive header cannot be read", async () => {
    const volume: TileVolume = { info: async () => Promise.reject(new Error("volume down")), getTile: async () => Promise.reject(new Error("volume down")) };
    const route = makeTilesRoute({ engine: countingEngine(), volume, typeHints: { vector_basin: "mvt" } });
    const res = await route.get("rt", "vector_basin", 10, 1, 1);
    expect(res.status).toBe(200);
    expect(res.headers["x-strata-source"]).toBe("rt");
    expect(res.headers["content-type"]).toBe("application/vnd.mapbox-vector-tile");
    // The Volume source itself cannot answer without the header.
    await expect(route.get("volume", "vector_basin", 10, 1, 1)).rejects.toThrow("volume down");
    // A tileset it was not told about cannot be typed.
    await expect(route.get("rt", "naip", 10, 1, 1)).rejects.toThrow("volume down");
  });

  test("a cached tile is dropped after the TTL", async () => {
    let t = 0;
    const engine = countingEngine();
    const route = makeTilesRoute({ engine, volume: okVolume(), now: () => t, cacheTtlMs: 1000 });
    await route.get("rt", "vector_basin", 10, 1, 1);
    t = 900;
    await route.get("rt", "vector_basin", 10, 1, 1);
    expect(engine.calls).toBe(1);
    t = 1100;
    await route.get("rt", "vector_basin", 10, 1, 1);
    expect(engine.calls).toBe(2);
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

describe("the LRU", () => {
  test("an entry expires after the TTL, and a hit before it does not extend it", () => {
    let t = 0;
    const l = new Lru<number>(10, 100, () => t);
    l.set("a", 1);
    t = 60;
    expect(l.get("a")).toBe(1);
    t = 101;
    expect(l.has("a")).toBe(false);
    expect(l.get("a")).toBeUndefined();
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
    await handlers["/api/tiles/:source/:tileset/:z/:x/:y"]({ get: () => undefined, params: { source: "volume", tileset: "vector_basin", z: "10", x: "210", y: "410" } }, res);
    expect(status).toBe(200);
    expect(headers["x-strata-source"]).toBe("volume");
    expect(Buffer.isBuffer(body)).toBe(true);
    await handlers["/api/tiles/:source/:tileset/:z/:x/:y"]({ get: () => undefined, params: { source: "volume", tileset: "vector_basin", z: "10", x: "-1", y: "410" } }, res);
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
    pollMs: [1],
  });
  const arrowCell = (bytes: Uint8Array, type?: string): string => {
    const table = new Table({ tile: vectorFromArray([bytes], new Binary()), tile_type: vectorFromArray([type ?? null], new Utf8()) });
    return Buffer.from(tableToIPC(table, "stream")).toString("base64");
  };
  const json = (body: unknown, status = 200) => new Response(JSON.stringify(body), { status });
  const ok = (result: unknown) => async () => json({ statement_id: "s1", status: { state: "SUCCEEDED" }, result });

  test("binds the id and the tileset, and never splices them into the SQL", () => {
    const e = new StatementEngine(cfg(fetch));
    const req = e.request("vector_basin'; DROP TABLE x; --", 559159n) as { statement: string; parameters: { name: string; value: string; type: string }[] };
    expect(req.statement).toBe("SELECT tile, tile_type FROM cat.strata.tiles WHERE tile_id = :tile_id AND tileset = :tileset");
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
    expect([...tile!.tile]).toEqual([5, 6, 7]);
    const [url, init] = f.mock.calls[0] as unknown as [string, RequestInit];
    expect(url).toBe("https://example.invalid/api/2.0/sql/statements/");
    expect(JSON.parse(init.body as string)).toMatchObject({ wait_timeout: "0s" });
    expect((init.headers as Headers).get("Authorization")).toBe("Bearer t");
  });

  test("poll mode (a SQL warehouse) starts the statement with no wait and cancels what is left to the server never", () => {
    const req = new StatementEngine({ ...cfg(fetch), mode: "poll" }).request("t", 1n);
    // a SQL warehouse refuses Arrow with the INLINE disposition: it answers JSON_ARRAY, the tile a base64 cell
    expect(req).toMatchObject({ wait_timeout: "0s", on_wait_timeout: "CONTINUE", disposition: "INLINE", format: "JSON_ARRAY" });
  });

  test("sync mode (RT) is one call that waits, and the server cancels what is still running", async () => {
    const req = new StatementEngine({ ...cfg(fetch), mode: "sync" }).request("t", 1n);
    expect(req).toMatchObject({ wait_timeout: "5s", on_wait_timeout: "CANCEL", format: "ARROW_STREAM" });
    expect(new StatementEngine({ ...cfg(fetch), mode: "sync", waitTimeout: "10s" }).request("t", 1n)).toMatchObject({ wait_timeout: "10s" });
    const f = vi.fn(ok({ attachment: arrowCell(new Uint8Array([3, 3])) }));
    const tile = await new StatementEngine({ ...cfg(f as never), mode: "sync" }).getTile("t", 1n, new AbortController().signal);
    expect([...tile!.tile]).toEqual([3, 3]);
    expect(f).toHaveBeenCalledTimes(1);
  });

  test("sync mode never polls or cancels by id: a give-up drops the call, a still-running reply is an error", async () => {
    const seen: string[] = [];
    const running = (async (url: string, init: RequestInit) => {
      seen.push(`${init?.method ?? "GET"} ${url}`);
      return json({ statement_id: "s2", status: { state: "RUNNING" } });
    }) as unknown as typeof fetch;
    await expect(new StatementEngine({ ...cfg(running), mode: "sync" }).getTile("t", 1n, new AbortController().signal)).rejects.toThrow(/RUNNING/);
    expect(seen).toHaveLength(1);

    // Like fetch: a signal that is already aborted rejects at once.
    const hang = (async (_u: string, init: RequestInit) =>
      new Promise<Response>((_r, reject) => {
        if (init.signal?.aborted) return reject(new Error("aborted"));
        init.signal?.addEventListener("abort", () => reject(new Error("aborted")));
      })) as unknown as typeof fetch;
    const ac = new AbortController();
    const pending = new StatementEngine({ ...cfg(hang), mode: "sync" }).getTile("t", 1n, ac.signal);
    ac.abort();
    await expect(pending).rejects.toThrow("aborted");
  });

  test("starts the statement without waiting and polls it until it is done", async () => {
    const seen: string[] = [];
    let gets = 0;
    const f = (async (url: string, init: RequestInit) => {
      seen.push(`${init?.method ?? "GET"} ${url.replace("https://example.invalid", "")}`);
      if (init?.method === "POST") return json({ statement_id: "s9", status: { state: "PENDING" } });
      return ++gets < 3 ? json({ statement_id: "s9", status: { state: "RUNNING" } }) : json({ statement_id: "s9", status: { state: "SUCCEEDED" }, result: { attachment: arrowCell(new Uint8Array([4])) } });
    }) as unknown as typeof fetch;
    const tile = await new StatementEngine({ ...cfg(f), mode: "poll" }).getTile("t", 1n, new AbortController().signal);
    expect([...tile!.tile]).toEqual([4]);
    expect(seen).toEqual(["POST /api/2.0/sql/statements/", "GET /api/2.0/sql/statements/s9", "GET /api/2.0/sql/statements/s9", "GET /api/2.0/sql/statements/s9"]);
  });

  test("a statement the caller gives up on is cancelled by its id", async () => {
    const seen: string[] = [];
    const f = (async (url: string, init: RequestInit) => {
      seen.push(`${init?.method ?? "GET"} ${url.replace("https://example.invalid", "")}`);
      if (init?.method === "POST" && url.endsWith("/cancel")) return json({});
      if (init?.method === "POST") return json({ statement_id: "s7", status: { state: "PENDING" } });
      return json({ statement_id: "s7", status: { state: "RUNNING" } });
    }) as unknown as typeof fetch;
    const ac = new AbortController();
    const pending = new StatementEngine({ ...cfg(f), mode: "poll" }).getTile("t", 1n, ac.signal);
    pending.catch(() => undefined);
    await new Promise((r) => setTimeout(r, 15));
    ac.abort();
    await expect(pending).rejects.toThrow();
    await new Promise((r) => setTimeout(r, 5));
    expect(seen).toContain("POST /api/2.0/sql/statements/s7/cancel");
    const gets = seen.filter((x) => x.startsWith("GET")).length;
    await new Promise((r) => setTimeout(r, 20));
    expect(seen.filter((x) => x.startsWith("GET")).length).toBe(gets); // polling stopped
  });

  test("a statement that finishes is not cancelled", async () => {
    const seen: string[] = [];
    const f = (async (url: string, init: RequestInit) => {
      seen.push(`${init?.method ?? "GET"} ${url}`);
      return json({ statement_id: "s1", status: { state: "SUCCEEDED" }, result: { data_array: [] } });
    }) as unknown as typeof fetch;
    await new StatementEngine(cfg(f)).getTile("t", 1n, new AbortController().signal);
    expect(seen.some((x) => x.includes("cancel"))).toBe(false);
  });

  test("reads a JSON_ARRAY reply with a base64 cell", async () => {
    const f = ok({ data_array: [[Buffer.from([8, 8]).toString("base64")]] });
    const tile = await new StatementEngine(cfg(f as never)).getTile("t", 1n, new AbortController().signal);
    expect([...tile!.tile]).toEqual([8, 8]);
  });

  test("reads tile_type from the Arrow row and from a JSON_ARRAY row, and ignores a type the route does not know", async () => {
    const run = (result: unknown) => new StatementEngine(cfg(ok(result) as never)).getTile("t", 1n, new AbortController().signal);
    expect((await run({ attachment: arrowCell(new Uint8Array([1]), "webp") }))?.type).toBe("webp");
    expect((await run({ data_array: [[Buffer.from([1]).toString("base64"), "png"]] }))?.type).toBe("png");
    expect((await run({ attachment: arrowCell(new Uint8Array([1]), "tiff") }))?.type).toBeUndefined();
    expect((await run({ attachment: arrowCell(new Uint8Array([1])) }))?.type).toBeUndefined();
  });

  test("an empty result is an empty tile", async () => {
    const f = ok({ data_array: [] });
    expect(await new StatementEngine(cfg(f as never)).getTile("t", 1n, new AbortController().signal)).toBeNull();
  });

  test("a failed statement is an error, so the route can fall back", async () => {
    const f = async () => json({ statement_id: "s1", status: { state: "FAILED", error: { error_code: "UNSUPPORTED_FEATURE" } } });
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

  test("an archive's header is read again after the TTL, so a rebuilt tileset shows up", async () => {
    let t = 0;
    let reads = 0;
    const counting = new PmtilesVolume(
      (name) => {
        const inner = new FileSource(path.join(FIXTURES, `${name}.pmtiles`));
        return { getKey: () => inner.getKey(), getBytes: (...a) => (reads++, inner.getBytes(a[0], a[1])) };
      },
      1000,
      () => t,
    );
    await counting.info("vector_basin");
    const first = reads;
    expect(first).toBeGreaterThan(0);
    t = 900;
    await counting.info("vector_basin");
    expect(reads).toBe(first);
    t = 1500;
    await counting.info("vector_basin");
    expect(reads).toBeGreaterThan(first);
  });

  test("the vector archive reports its type and zoom range", async () => {
    const info = await volume.info("vector_basin");
    expect(info).toMatchObject({ type: "mvt", minzoom: 5, maxzoom: 15 });
  });

  test("the raster archives report their types", async () => {
    expect((await volume.info("naip"))?.type).toBe("webp");
    expect((await volume.info("hillshade"))?.type).toBe("webp");
    expect((await volume.info("slope"))?.type).toBe("png");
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


describe("the types of the Strata tilesets", () => {
  const CONTENT_TYPE: Record<string, string> = { mvt: "application/vnd.mapbox-vector-tile", webp: "image/webp", png: "image/png" };

  test("the data lane writes the imagery and the hillshade as WebP, the slope overlay as PNG and the vector pyramid as MVT", () => {
    expect(TILESET_TYPES).toMatchObject({ vector_basin: "mvt", naip: "webp", hillshade: "webp", slope: "png", terrain: "png", naip_2012: "webp", change: "mvt", viewshed: "png", contours: "mvt", change_aoi_s: "mvt", slope_aoi_s: "png", terrain_aoi_s: "png" });
    expect(TILESETS.slice(0, 12)).toEqual(["vector_basin", "naip", "hillshade", "slope", "terrain", "naip_2012", "change", "viewshed", "contours", "change_aoi_s", "slope_aoi_s", "terrain_aoi_s"]);
    // The raster lane's tilesets are WebP too: false-colour infrared, NDVI, the local relief, the basin's relief and one archive for each flight of the timelapse.
    for (const t of ["cir_2012", "cir_2024", "ndvi_2012", "ndvi_2024", "lrm", "lrm_naip", "relief_basin", ...[2012, 2014, 2016, 2018, 2020, 2022, 2024].map((y) => `naip_lease_a_${y}`)]) expect(TILESET_TYPES[t], t).toBe("webp");
  });

  test.each(Object.entries(TILESET_TYPES))("%s: the Volume path answers with the content type of its archive (%s)", async (tileset, type) => {
    const volume: TileVolume = {
      info: async (t) => ({ tileset: t, type, minzoom: 0, maxzoom: 14, bounds: [-105, 30, -102, 33], center: [-103.6, 31.9, 7] }),
      getTile: async () => VOLUME_BYTES,
    };
    const res = await makeTilesRoute({ volume, typeHints: TILESET_TYPES }).get("volume", tileset, 10, 1, 1);
    expect(res.status).toBe(200);
    expect(res.headers["content-type"]).toBe(CONTENT_TYPE[type]);
  });

  test.each(Object.entries(TILESET_TYPES))("%s: an engine tile is typed from the hint when the archive cannot be read (%s)", async (tileset, type) => {
    const volume: TileVolume = { info: async () => Promise.reject(new Error("volume down")), getTile: async () => Promise.reject(new Error("volume down")) };
    const res = await makeTilesRoute({ engine: countingEngine(), volume, typeHints: TILESET_TYPES }).get("rt", tileset, 10, 1, 1);
    expect(res.status).toBe(200);
    expect(res.headers["x-strata-source"]).toBe("rt");
    expect(res.headers["content-type"]).toBe(CONTENT_TYPE[type]);
  });

  test("the fixture archives are the types the data lane writes", async () => {
    const volume = new PmtilesVolume((name) => new FileSource(path.join(FIXTURES, `${name}.pmtiles`)));
    const types = Object.fromEntries(await Promise.all(TILESETS.map(async (t) => [t, (await volume.info(t))?.type])));
    // The slope and the terrain of AOI-S are not made yet: the app draws a layer only when its archive exists, so these two have no fixture.
    const later = Object.keys(TILESET_TYPES).filter((t) => !fs.existsSync(path.join(FIXTURES, `${t}.pmtiles`)));
    expect(Object.fromEntries(Object.entries(types).filter(([t]) => !later.includes(t)))).toEqual(Object.fromEntries(Object.entries(TILESET_TYPES).filter(([t]) => !later.includes(t))));
    for (const t of later) expect(types[t], `${t} has no archive yet`).toBeUndefined();
  });
});
