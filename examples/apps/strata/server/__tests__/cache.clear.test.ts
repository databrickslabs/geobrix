import { readdirSync, readFileSync, statSync } from "node:fs";
import type { Server } from "node:http";
import type { AddressInfo } from "node:net";
import path from "node:path";
import express from "express";
import { afterEach, beforeEach, describe, expect, test } from "vitest";
import { presetAoiWkt } from "../aoi";
import { readConfig } from "../config";
import { registerAppkitCache } from "../cache/appkit";
import { appCaches, CacheRegistry } from "../cache/registry";
import { memFs, type RecFs } from "../recorder";
import type { RecRoot } from "../recordingFs";
import { CACHE_CLEAR_PATH, registerAdminRoutes } from "../routes/admin";
import { makeEngineConnect } from "../routes/engineConnect";
import { makeRecommends } from "../routes/genieRecommends";
import { makeLive } from "../routes/live";
import { optionalTableGuard } from "../routes/optionalTableGuard";
import { ADMIN_POSTS, installRehearsal, makeRehearsal, mountFirst, mustNotSend, normalisePath } from "../routes/rehearse";
import { makeTilesRoute } from "../routes/tiles";
import type { SqlRunner } from "../sql/runner";
import { PmtilesVolume } from "../tiles/pmtilesVolume";
import type { TilesetInfo, TileVolume } from "../tiles/types";

const SERVER = path.resolve(__dirname, "..");
const FIXTURES = path.resolve(__dirname, "../../fixtures");
const QUERIES = path.resolve(__dirname, "../../config/queries");

let server: Server | undefined;
afterEach(async () => {
  await new Promise<void>((r) => (server ? server.close(() => r()) : r()));
  server = undefined;
});
beforeEach(() => appCaches.reset());

function listen(app: express.Application): string {
  server = app.listen(0);
  return `http://localhost:${(server.address() as AddressInfo).port}`;
}

function memRoot(): RecRoot {
  const fs = new Map<string, ReturnType<typeof memFs>>();
  return {
    describe: () => "mem://recordings",
    open(name): RecFs {
      if (!fs.has(name)) fs.set(name, memFs());
      return fs.get(name) as RecFs;
    },
    async names() {
      return [...fs].filter(([, f]) => f.files.size > 0).map(([n]) => n).sort();
    },
  };
}

const INFO: TilesetInfo = { tileset: "vector_basin", type: "mvt", minzoom: 5, maxzoom: 12, bounds: [-105, 30, -102, 33], center: [-103.6, 31.9, 7] };
const volume: TileVolume = { info: async (t) => (t === "vector_basin" ? INFO : null), getTile: async () => new Uint8Array([9, 9, 9]) };
const runner: SqlRunner = { run: async () => ({ rows: [], columns: [] }) };

/** Every cache the server makes, built the way index.ts builds them. Returns what a test needs to fill them. */
async function wireEverything() {
  const route = makeTilesRoute({ volume });
  const pm = PmtilesVolume.fromDir(FIXTURES);
  makeLive({ dir: QUERIES, schema: "c.s", dbsql: runner });
  makeRecommends({ read: async () => null });
  makeEngineConnect({ cfg: readConfig({}), env: {} });
  optionalTableGuard({ dir: QUERIES, schemaFqn: "c.s", runner });
  const rehearsal = makeRehearsal({ rehearsal: true, root: memRoot(), log: () => undefined });
  registerAppkitCache(() => ({ clear: async () => undefined }));
  return { route, pm, rehearsal };
}

/** The caches the server keeps, by name. A cache added to the code is added here, or the scan below fails. */
const EXPECTED = [
  "aoi.presets",
  "appkit.query-cache",
  "engines.connect-live",
  "engines.state",
  "genie.recommends",
  "live.sql-files",
  "optional-table.known",
  "pmtiles.archive-handles",
  "pmtiles.range-cache",
  "pmtiles.source-handles",
  "pmtiles.tileset-info",
  "rehearse.recorders",
  "tiles.dbsql",
  "tiles.engine-gaps",
  "tiles.engine-state",
  "tiles.lakebase",
  "tiles.rt",
  "tiles.volume",
];

describe("the registry", () => {
  test("it empties each cache, sums instances of one name, and reports a count or null", async () => {
    const r = new CacheRegistry();
    r.register("a", "first", () => 3);
    r.register("a", "first", () => 4);
    r.register("b", "second", () => null);
    r.register("c", "third", () => undefined);
    const report = await r.clearAll();
    expect(report.caches).toEqual([
      { name: "a", what: "first", cleared: 7 },
      { name: "b", what: "second", cleared: null },
      { name: "c", what: "third", cleared: null },
    ]);
    expect(report.total).toBe(7);
  });

  test("a cache that throws is reported and the others are still emptied", async () => {
    const r = new CacheRegistry();
    let ran = false;
    r.register("bad", "fails", () => {
      throw new Error("boom");
    });
    r.register("good", "works", () => {
      ran = true;
      return 1;
    });
    const report = await r.clearAll();
    expect(ran).toBe(true);
    expect(report.caches.find((c) => c.name === "bad")).toMatchObject({ error: "boom" });
    expect(report.caches.find((c) => c.name === "good")).toMatchObject({ cleared: 1 });
  });

  test("a registration can be taken back, and reset keeps only the fixed caches", () => {
    const r = new CacheRegistry();
    const off = r.register("x", "x", () => 0);
    r.register("y", "y", () => 0, { fixed: true });
    r.register("z", "z", () => 0);
    off();
    expect(r.names()).toEqual(["y", "z"]);
    r.reset();
    expect(r.names()).toEqual(["y"]);
  });
});

describe("every cache in the code is registered", () => {
  test("wiring the server registers exactly the caches this test knows", async () => {
    await wireEverything();
    expect(appCaches.names()).toEqual([...EXPECTED].sort());
  });

  /**
   * Every file of the server that holds state a request can leave behind (a Map, a WeakMap, an Lru, a CachedSource, AppKit's CacheManager) is listed with the
   * caches it registers, or the reason what it holds is not a cache. A new file with a Map fails here until someone says which it is.
   */
  const CLASSIFIED: Record<string, string[] | string> = {
    "aoi.ts": ["aoi.presets"],
    "cache/appkit.ts": ["appkit.query-cache"],
    "cache/registry.ts": "the registry itself",
    "recorder.ts": "a recording's index and playback positions: held by the recorder, emptied with rehearse.recorders",
    "routes/engineConnect.ts": ["engines.connect-live", "engines.state"],
    "routes/engines.ts": "reads in flight, dropped when they finish (not kept)",
    "routes/genieRecommends.ts": ["genie.recommends"],
    "routes/live.ts": ["live.sql-files"],
    "routes/optionalTableGuard.ts": ["optional-table.known"],
    "routes/rehearse.ts": ["rehearse.recorders"],
    "routes/tiles.ts": ["tiles.volume", "tiles.dbsql", "tiles.rt", "tiles.lakebase", "tiles.engine-gaps", "tiles.engine-state"],
    "tiles/batcher.ts": "the requests waiting for the next read, for a few milliseconds: dropped when it goes (not kept)",
    "tiles/catalog.ts": "the catalog of tilesets and their tables, read once at start: configuration, not a cache",
    "tiles/engines.ts": "the rows of one answer, built inside one call and dropped",
    "tiles/lakebaseTiles.ts": "the rows of one answer, built inside one call and dropped",
    "tiles/lru.ts": "the Lru class: each use registers itself (routes/tiles.ts)",
    "tiles/pmtilesVolume.ts": ["pmtiles.range-cache", "pmtiles.archive-handles", "pmtiles.tileset-info", "pmtiles.source-handles"],
    "tiles/rangeCache.ts": "the CachedSource class: each use registers itself (tiles/pmtilesVolume.ts)",
    "timing.ts": "a tally of a recording's step times for the timing report, made per call",
  };
  const STATE = /\bnew (Map|WeakMap|Lru|CachedSource)\b|\bCacheManager\b/;

  function sources(dir: string, out: string[] = []): string[] {
    for (const f of readdirSync(dir)) {
      const p = path.join(dir, f);
      if (statSync(p).isDirectory()) {
        if (f !== "__tests__" && f !== "dev") sources(p, out);
      } else if (f.endsWith(".ts")) out.push(p);
    }
    return out;
  }

  test("a server file that holds a Map, an Lru or a CachedSource is classified", () => {
    const holders = sources(SERVER)
      .filter((p) => STATE.test(readFileSync(p, "utf8")))
      .map((p) => path.relative(SERVER, p).split(path.sep).join("/"));
    const unknown = holders.filter((f) => !(f in CLASSIFIED));
    expect(unknown, "a file keeps state but is not in CLASSIFIED: register its cache (cache/registry.ts) and list it").toEqual([]);
  });

  test("every cache a file is classified as registering is one the wiring registers, and nothing registered goes unclassified", async () => {
    await wireEverything();
    const named = Object.values(CLASSIFIED).flatMap((v) => (Array.isArray(v) ? v : []));
    expect([...named].sort()).toEqual([...EXPECTED].sort());
    expect(appCaches.names()).toEqual([...named].sort());
  });

  test("every file that registers a cache says so in its source", () => {
    for (const [file, v] of Object.entries(CLASSIFIED)) {
      if (!Array.isArray(v)) continue;
      const text = readFileSync(path.join(SERVER, file), "utf8");
      for (const name of v) {
        expect(text.includes(`"${name}"`), `${file} registers ${name}`).toBe(true);
      }
    }
  });

  test("index.ts mounts the admin route and registers AppKit's cache", () => {
    const text = readFileSync(path.join(SERVER, "index.ts"), "utf8");
    expect(text).toContain("registerAdminRoutes(app)");
    expect(text).toContain("registerAppkitCache()");
  });
});

describe("POST /api/admin/cache/clear", () => {
  async function app(extra?: (a: express.Application) => void) {
    const everything = await wireEverything();
    const a = express();
    a.use(express.json());
    extra?.(a);
    registerAdminRoutes(a);
    return { ...everything, url: listen(a) };
  }
  const post = (url: string, headers: Record<string, string> = {}) => fetch(url + CACHE_CLEAR_PATH, { method: "POST", headers });

  test("it empties what the server kept, says what it dropped, and the next read is a miss", async () => {
    const { url, route, pm, rehearsal } = await app();
    // fill: a volume tile, an archive (header, directory, ranges), a recording opened for playback, a preset
    await route.get("volume", "vector_basin", 8, 1, 1);
    expect((await route.get("volume", "vector_basin", 8, 1, 1)).headers["x-strata-cache"]).toBe("hit");
    await pm.info("vector_basin");
    await pm.getTile("vector_basin", 8, 0, 0);
    await rehearsal.start("r");
    await rehearsal.keep({ route: "/api/x", params: {}, status: 200, headers: {}, body: Buffer.from("x"), ms: 1 });
    await rehearsal.stop();
    await rehearsal.playback("r");
    presetAoiWkt("hero");

    const res = await post(url);
    expect(res.status).toBe(200);
    expect(res.headers.get("content-type")).toMatch(/json/);
    const body = (await res.json()) as { ok: boolean; clearedAt: string; total: number; caches: { name: string; cleared: number | null; what: string; error?: string }[] };
    expect(body.ok).toBe(true);
    expect(new Date(body.clearedAt).getTime()).toBeGreaterThan(0);
    const by = Object.fromEntries(body.caches.map((c) => [c.name, c.cleared]));
    expect(Object.keys(by).sort()).toEqual([...EXPECTED].sort());
    expect(by["tiles.volume"]).toBe(1);
    expect(by["pmtiles.tileset-info"]).toBe(1);
    expect(by["pmtiles.archive-handles"]).toBe(1);
    expect(by["pmtiles.source-handles"]).toBe(1);
    expect(by["pmtiles.range-cache"]).toBeGreaterThan(0);
    expect(by["rehearse.recorders"]).toBe(1);
    expect(by["aoi.presets"]).toBeGreaterThanOrEqual(1);
    expect(by["appkit.query-cache"]).toBeNull();
    expect(body.total).toBeGreaterThan(5);
    expect(body.caches.every((c) => c.what.length > 0 && !c.error)).toBe(true);

    expect((await route.get("volume", "vector_basin", 8, 1, 1)).headers["x-strata-cache"]).toBe("miss");
  });

  test("it is idempotent: a second call finds nothing and reports zeros", async () => {
    const { url, route } = await app();
    await route.get("volume", "vector_basin", 8, 1, 1);
    await post(url);
    const second = (await (await post(url)).json()) as { ok: boolean; total: number; caches: { name: string; cleared: number | null }[] };
    expect(second.ok).toBe(true);
    expect(second.total).toBe(0);
    expect(second.caches.filter((c) => c.name.startsWith("tiles.volume")).map((c) => c.cleared)).toEqual([0]);
  });

  test("a cache that fails is named in the answer, and the others are still emptied", async () => {
    const { url, route } = await app();
    appCaches.register("broken", "always fails", () => {
      throw new Error("no luck");
    });
    await route.get("volume", "vector_basin", 8, 1, 1);
    const body = (await (await post(url)).json()) as { ok: boolean; caches: { name: string; cleared: number | null; error?: string }[] };
    expect(body.ok).toBe(false);
    expect(body.caches.find((c) => c.name === "broken")?.error).toBe("no luck");
    expect(body.caches.find((c) => c.name === "tiles.volume")?.cleared).toBe(1);
  });

  test("it answers only POST", async () => {
    const { url } = await app();
    expect((await fetch(url + CACHE_CLEAR_PATH)).status).toBe(404);
  });

  test("it is behind whatever guards every route: a request the guard refuses never empties a cache", async () => {
    const { url, route } = await app((a) =>
      a.use((req, res, next) => (req.headers.authorization === "Bearer ok" ? next() : void res.status(401).end())),
    );
    await route.get("volume", "vector_basin", 8, 1, 1);
    expect((await post(url)).status).toBe(401);
    expect((await route.get("volume", "vector_basin", 8, 1, 1)).headers["x-strata-cache"]).toBe("hit");
    expect((await post(url, { authorization: "Bearer ok" })).status).toBe(200);
    expect((await route.get("volume", "vector_basin", 8, 1, 1)).headers["x-strata-cache"]).toBe("miss");
  });
});

describe("recorded mode", () => {
  test("the clear route is let through, and every other POST that is not a read stays refused", () => {
    expect(ADMIN_POSTS.length).toBe(2);
    expect(mustNotSend("POST", CACHE_CLEAR_PATH)).toBe(false);
    // the page's call when the serving system changes: every tile source, nothing else under /serving
    for (const s of ["volume", "dbsql", "rt", "lakebase"]) expect(mustNotSend("POST", `/api/admin/serving/${s}/evict`), s).toBe(false);
    for (const p of ["/api/admin/serving/other/evict", "/api/admin/serving/rt", "/api/admin/serving/rt/evict/x"]) expect(mustNotSend("POST", p), p).toBe(true);
    expect(mustNotSend("GET", "/api/admin/serving/rt/evict")).toBe(false);
    expect(mustNotSend("POST", "/API/Admin/Cache/Clear/")).toBe(false);
    expect(normalisePath("/api/admin/cache/clear/")).toBe(CACHE_CLEAR_PATH);
    // only that route, only POST
    for (const p of ["/api/admin/cache", "/api/admin/other", "/api/admin/cache/clear/x", "/api/admin"]) expect(mustNotSend("POST", p), p).toBe(true);
    for (const m of ["PUT", "DELETE", "PATCH"]) expect(mustNotSend(m, CACHE_CLEAR_PATH), m).toBe(true);
  });

  test("a request with the recorded header reaches the route live, is not answered from a recording, and is not kept in a rehearsal", async () => {
    const root = memRoot();
    const rehearsal = makeRehearsal({ rehearsal: true, root, log: () => undefined });
    await wireEverything();
    const a = express();
    a.use(express.json());
    a.post("/api/engines/burst", (_req, res) => void res.json({ live: true }));
    registerAdminRoutes(a);
    installRehearsal(a, rehearsal);
    mountFirst(a, (_req, _res, next) => next());
    const url = listen(a);
    const recorded = { "x-strata-recorded": "1", "x-strata-recording": "r" };

    const res = await fetch(url + CACHE_CLEAR_PATH, { method: "POST", headers: recorded });
    expect(res.status).toBe(200);
    expect(res.headers.get("x-strata-recorded")).toBeNull();
    expect(((await res.json()) as { caches: unknown[] }).caches.length).toBeGreaterThan(0);
    // another change is still refused in recorded mode
    expect((await fetch(url + "/api/engines/burst", { method: "POST", headers: recorded })).status).toBe(409);

    // and during a rehearsal the call is not captured
    await rehearsal.start("take");
    await fetch(url + CACHE_CLEAR_PATH, { method: "POST" });
    await rehearsal.stop();
    expect(rehearsal.status().captured).toBe(0);
  });
});

describe("AppKit's cache", () => {
  test("it is emptied through the manager of the running app, and not counted", async () => {
    const r = new CacheRegistry();
    let cleared = 0;
    registerAppkitCache(() => ({ clear: async () => void cleared++ }), r);
    const report = await r.clearAll();
    expect(cleared).toBe(1);
    expect(report.caches).toEqual([{ name: "appkit.query-cache", what: expect.stringContaining("AppKit"), cleared: null }]);
  });

  test("before AppKit has started its manager is missing: that is reported, not thrown", async () => {
    const r = new CacheRegistry();
    registerAppkitCache(() => {
      throw new Error("not initialized");
    }, r);
    const report = await r.clearAll();
    expect(report.caches[0]).toMatchObject({ name: "appkit.query-cache", error: "not initialized" });
  });
});
