// @vitest-environment jsdom
import { readdirSync, readFileSync, statSync } from "node:fs";
import path from "node:path";
import { afterEach, beforeEach, describe, expect, test } from "vitest";
import type { ServerCacheReport } from "../api";
import { clearAppCache, outcomeFailed, outcomeText } from "../cache/clear";
import { EPOCH_KEY, makeCacheEpoch, withEpoch } from "../cache/epoch";
import { ClientCacheRegistry, clientCaches } from "../cache/registry";
import { clearableKeys, clearAppStorage, KEPT_KEYS } from "../cache/storage";
import { archiveUrl, makeEngineProtocol, tileUrls } from "../map/pmtilesSource";
import { makeLayerLoader } from "../map/loader";
import { TileTelemetry } from "../map/telemetry";
import type { QueryClient } from "../queries/client";
import type { TilesetInfo } from "../shared";
import { THEME_KEY } from "../shell/Theme";
import { BASEMAP_KEY, CUT_KEY, CUT_PRESETS_KEY, SKIM_KEY, STEP_BY_STEP_KEY } from "../shell/prefs";
import { RECORDING_KEY } from "../recording";
import { fallbackSetting } from "../map/engineState";

// The URL shapes below are those of a read with the fallback on; the shape with it off is in engines.client.test.tsx.
fallbackSetting.set(true);

function memory(init: Record<string, string> = {}) {
  const m = new Map(Object.entries(init));
  return {
    m,
    get length() {
      return m.size;
    },
    key: (i: number) => [...m.keys()][i] ?? null,
    getItem: (k: string) => m.get(k) ?? null,
    setItem: (k: string, v: string) => void m.set(k, v),
    removeItem: (k: string) => void m.delete(k),
  };
}

const REPORT: ServerCacheReport = { ok: true, clearedAt: "2026-12-14T10:00:00Z", total: 42, ms: 3, caches: [{ name: "tiles.volume", what: "tiles", cleared: 40 }, { name: "products.table", what: "table", cleared: 2 }] };

describe("the cache epoch", () => {
  test("it starts empty, so URLs carry nothing until the first clear", () => {
    const e = makeCacheEpoch(memory());
    expect(e.get()).toBe("");
    expect(withEpoch("/api/x", e.get())).toBe("/api/x");
    expect(tileUrls("volume", "naip", "")).toEqual(["pmtiles:///api/pmtiles/naip.pmtiles/{z}/{x}/{y}"]);
    expect(tileUrls("rt", "naip", "")).toEqual(["strata://rt/naip/{z}/{x}/{y}"]);
  });

  test("a bump gives a new epoch every time, tells subscribers, and is kept for the next load", () => {
    const store = memory();
    let t = 1_000_000;
    const e = makeCacheEpoch(store, () => t);
    const seen: string[] = [];
    e.subscribe(() => seen.push(e.get()));
    const a = e.bump();
    const b = e.bump(); // the same millisecond
    expect(a).not.toBe(b);
    expect(seen).toEqual([a, b]);
    expect(store.m.get(EPOCH_KEY)).toBe(b);
    expect(makeCacheEpoch(store).get()).toBe(b);
    t += 5;
    expect(e.bump()).not.toBe(b);
  });

  test("a stored value that is not a token is ignored, and blocked storage still gives a new epoch", () => {
    expect(makeCacheEpoch(memory({ [EPOCH_KEY]: "../x" })).get()).toBe("");
    const blocked = {
      getItem: () => {
        throw new Error("blocked");
      },
      setItem: () => {
        throw new Error("blocked");
      },
    };
    const e = makeCacheEpoch(blocked);
    expect(e.bump()).not.toBe("");
  });

  test("a new epoch changes every tile URL and every archive URL", () => {
    const before = [archiveUrl("naip", ""), ...tileUrls("volume", "naip", ""), ...tileUrls("dbsql", "naip", ""), ...tileUrls("rt", "naip", "")];
    const after = [archiveUrl("naip", "k3a"), ...tileUrls("volume", "naip", "k3a"), ...tileUrls("dbsql", "naip", "k3a"), ...tileUrls("rt", "naip", "k3a")];
    after.forEach((u, i) => {
      expect(u).not.toBe(before[i]);
      expect(u).toContain("ce=k3a");
    });
    expect(tileUrls("volume", "naip", "k3a")).toEqual(["pmtiles:///api/pmtiles/naip.pmtiles?ce=k3a/{z}/{x}/{y}"]);
    expect(tileUrls("rt", "naip", "k3a")).toEqual(["strata://rt/naip/{z}/{x}/{y}?ce=k3a"]);
  });

  test("the engine protocol asks the tile route with the epoch it was given, and without one asks as before", async () => {
    const calls: string[] = [];
    const fake = (async (url: string) => {
      calls.push(url);
      return new Response(new Uint8Array([1]), { status: 200, headers: { "x-strata-source": "rt" } });
    }) as unknown as typeof fetch;
    const p = makeEngineProtocol(new TileTelemetry(), () => "http://h", fake);
    await p({ url: "strata://rt/naip/10/210/410" });
    await p({ url: "strata://rt/naip/10/210/410?ce=k3a" });
    expect(calls).toEqual(["http://h/api/tiles/rt/naip/10/210/410", "http://h/api/tiles/rt/naip/10/210/410?ce=k3a"]);
  });
});

describe("what happens to localStorage", () => {
  test("the app's keys go, the theme and the presenter's settings stay, and a key that is not the app's is never touched", () => {
    const s = memory({
      [THEME_KEY]: "light",
      [BASEMAP_KEY]: "topo",
      [SKIM_KEY]: "1",
      [STEP_BY_STEP_KEY]: "1",
      [CUT_KEY]: '["ras-bands"]',
      [CUT_PRESETS_KEY]: "[]",
      [RECORDING_KEY]: "rehearsal-1",
      [EPOCH_KEY]: "abc",
      "strata-legend": "collapsed",
      "strata-something-old": "x",
      "other-app-key": "keep me",
    });
    expect(clearableKeys(s).sort()).toEqual(["strata-legend", "strata-something-old"]);
    expect(clearAppStorage(s).sort()).toEqual(["strata-legend", "strata-something-old"]);
    expect([...s.m.keys()].sort()).toEqual(["other-app-key", BASEMAP_KEY, CUT_KEY, CUT_PRESETS_KEY, EPOCH_KEY, RECORDING_KEY, SKIM_KEY, STEP_BY_STEP_KEY, THEME_KEY].sort());
    expect(clearAppStorage(s)).toEqual([]);
  });

  test("the kept keys are the ones the app writes for the theme and the presenter", () => {
    expect([...KEPT_KEYS].sort()).toEqual(["strata-basemap", "strata-cache-epoch", "strata-cut", "strata-cut-presets", "strata-fallback", "strata-recording", "strata-skim", "strata-step-by-step", "strata-theme"]);
  });

  test("blocked storage clears nothing and does not throw", () => {
    const blocked = {
      get length(): number {
        throw new Error("blocked");
      },
      key: () => null,
      removeItem: () => undefined,
    };
    expect(clearAppStorage(blocked)).toEqual([]);
  });
});

describe("Clear cache", () => {
  test("it calls the route, changes the epoch (so tile URLs change), then empties the page's caches", async () => {
    const order: string[] = [];
    const epoch = makeCacheEpoch(memory(), () => 1_700_000_000_000);
    const urlsBefore = tileUrls("volume", "naip", epoch.get());
    const out = await clearAppCache({
      api: { clear: async () => (order.push("server"), REPORT) },
      epoch: { bump: () => (order.push("epoch"), epoch.bump()) },
      caches: { clearAll: () => (order.push("client"), [{ name: "map.layer-data", what: "rows", cleared: 5 }, { name: "storage.local", what: "keys", cleared: 1 }]) },
    });
    expect(order).toEqual(["server", "epoch", "client"]);
    expect(out.server).toEqual(REPORT);
    expect(out.epoch).toBe(epoch.get());
    expect(tileUrls("volume", "naip", epoch.get())).not.toEqual(urlsBefore);
    expect(outcomeFailed(out)).toBe(false);
    expect(outcomeText(out)).toBe("Server: 42 entries in 2 caches. This browser: 6 entries in 2 caches, tiles and sources reloaded.");
  });

  test("a server that does not answer does not stop the page's caches, and the result says so", async () => {
    const e = makeCacheEpoch(memory());
    let cleared = 0;
    const out = await clearAppCache({
      api: { clear: async () => Promise.reject(new Error("the app server did not answer")) },
      epoch: e,
      caches: { clearAll: () => (cleared++, []) },
    });
    expect(cleared).toBe(1);
    expect(e.get()).not.toBe("");
    expect(out.server).toBeNull();
    expect(outcomeFailed(out)).toBe(true);
    expect(outcomeText(out)).toContain("Server: not cleared (the app server did not answer)");
  });

  test("a cache that failed, on either side, makes the outcome a failure", () => {
    const base = { server: REPORT, serverError: null, epoch: "a", client: [] };
    expect(outcomeFailed({ ...base, server: { ...REPORT, ok: false } })).toBe(true);
    expect(outcomeFailed({ ...base, client: [{ name: "x", what: "x", cleared: null, error: "boom" }] })).toBe(true);
  });
});

describe("the registry", () => {
  test("it empties each cache once, sums instances, and reports a failure without stopping", () => {
    const r = new ClientCacheRegistry();
    r.register("a", "first", () => 2);
    r.register("a", "first", () => 3);
    r.register("b", "second", () => {
      throw new Error("boom");
    });
    r.register("c", "third", () => undefined);
    expect(r.clearAll()).toEqual([
      { name: "a", what: "first", cleared: 5 },
      { name: "b", what: "second", cleared: null, error: "boom" },
      { name: "c", what: "third", cleared: null },
    ]);
  });
});

describe("the layer loader", () => {
  const INFO = { naip: { tileset: "naip", type: "webp", minzoom: 0, maxzoom: 10, bounds: [0, 0, 1, 1], center: [0, 0, 1] } } as unknown as Record<string, TilesetInfo>;
  beforeEach(() => clientCaches.reset());
  afterEach(() => clientCaches.reset());

  test("what it resolved is dropped by Clear cache, so the next load asks the server again", async () => {
    let infoCalls = 0;
    const queries: QueryClient = { run: async () => ({ rows: [], source: "live" }) };
    const loader = makeLayerLoader({ fetchInfo: async () => (infoCalls++, INFO), queries });
    await loader.load(["imagery"]);
    await loader.load(["imagery"]);
    expect(infoCalls).toBe(1);
    const report = clientCaches.clearAll();
    expect(report.find((c) => c.name === "map.layer-data")?.cleared).toBeGreaterThan(0);
    await loader.load(["imagery"]);
    expect(infoCalls).toBe(2);
  });
});

describe("every cache of the page is registered", () => {
  const SRC = path.resolve(__dirname, "..");
  /**
   * Every file that holds state a visit can leave behind (a Map, an LruMap, localStorage, a kept promise) is listed with the caches it registers, or the reason
   * what it holds is not one. A new file that keeps something fails here until it is listed.
   */
  const CLASSIFIED: Record<string, string[] | string> = {
    "agent/dockPlace.ts": ["agent.dock-place"],
    "agent/genieDockStore.ts": "the dock's conversation and the ideas Genie suggested for each map (step and layers), kept for the session: what the presenter asked, not fetched data",
    "agent/recommends.ts": ["genie.recommends"],
    "agent/questions.ts": "the count of layers for the header of the Suggestions, built inside one call and dropped",
    "aoi.ts": "viewCache is the identity of a step's camera, not data: clearing it would restart the camera of the step in view",
    "cache/clear.ts": "the clear itself",
    "cache/epoch.ts": "the epoch: kept on purpose, under a key Clear cache does not remove",
    "cache/registry.ts": "the registry itself",
    "cache/storage.ts": ["storage.local"],
    "map/controller.ts": ["map.tile-sources", "pmtiles.archives"],
    "map/engineState.ts": "the fallback switch: the presenter's choice (strata-fallback), kept on purpose",
    "map/liveGauges.ts": "lookups built inside one call and dropped",
    "map/loader.ts": ["map.layer-data"],
    "map/flight.ts": "the tiles asked for ahead of the map: used once, dropped after 20 s, and cleared with the archives (pmtiles.archives)",
    "map/lru.ts": "the LruMap class: each use registers itself (map/loader.ts)",
    "map/pmtilesSource.ts": "the priority of the tile a range read is for, by the signal of the request: it goes with the request",
    "map/promptWords.ts": "a grouping of the gaps by reason, built inside one call and dropped",
    "map/tilePriority.ts": "the tiles the camera covers, worked out again whenever the camera moves: derived from the map, never fetched",
    "map/telemetry.ts": ["map.tile-timings"],
    "map/tileCache.ts": ["map.tile-lru"],
    "map/MapStage.tsx": "the legend's collapsed flag: a preference under strata-legend, removed with the app's keys",
    "map/viewshedSample.ts": "the decoded viewshed tiles: held by the controller's viewshedTiles, dropped by map.tile-sources",
    "recording.ts": "the recording store: the presenter's choice (strata-recording), kept on purpose",
    "scale/model.ts": "a grouping built inside one call and dropped",
    "shell/content.ts": "a lookup of the questions by id, built inside one check and dropped",
    "shell/hood.tsx": "lookups built inside one call and dropped",
    "shell/liveNotes.ts": "the notes a step wrote while it ran (the SQL Genie wrote), not fetched data; they belong to the steps in view",
    "shell/prefs.ts": "the presenter's settings (basemap, Skim, the cut of the talk and its presets), kept on purpose",
    "shell/Theme.ts": "the theme, kept on purpose",
  };
  const STATE = /\bnew (Map|WeakMap|LruMap|Lru)\b|localStorage|sessionStorage|indexedDB|caches\.open|serviceWorker/;

  function sources(dir: string, out: string[] = []): string[] {
    for (const f of readdirSync(dir)) {
      const p = path.join(dir, f);
      if (statSync(p).isDirectory()) {
        if (f !== "__tests__" && f !== "generated") sources(p, out);
      } else if (/\.tsx?$/.test(f)) out.push(p);
    }
    return out;
  }
  const rel = (p: string) => path.relative(SRC, p).split(path.sep).join("/");

  test("a client file that keeps state is classified", () => {
    const holders = sources(SRC)
      .filter((p) => STATE.test(readFileSync(p, "utf8")))
      .map(rel);
    expect(holders.filter((f) => !(f in CLASSIFIED)), "a file keeps state but is not in CLASSIFIED: register its cache (cache/registry.ts) and list it").toEqual([]);
  });

  test("every cache a file is classified as registering says so in its source", () => {
    for (const [file, v] of Object.entries(CLASSIFIED)) {
      if (!Array.isArray(v)) continue;
      const text = readFileSync(path.join(SRC, file), "utf8");
      for (const name of v) expect(text.includes(`"${name}"`), `${file} registers ${name}`).toBe(true);
    }
  });

  test("every localStorage key the app writes is kept (theme, presenter, epoch) or one that Clear cache removes", () => {
    const keys = new Set<string>();
    for (const p of sources(SRC)) {
      const text = readFileSync(p, "utf8");
      for (const m of text.matchAll(/\b[A-Z_]+_KEY = "(strata-[a-z-]+)"/g)) keys.add(m[1]);
      for (const m of text.matchAll(/localStorage\.(?:get|set|remove)Item\(\s*"(strata-[a-z-]+)"/g)) keys.add(m[1]);
    }
    expect([...keys].sort()).toEqual([...KEPT_KEYS, "strata-legend"].sort());
    // and the ones that are not kept are exactly what the clear removes
    expect(clearableKeys(memory(Object.fromEntries([...keys].map((k) => [k, "x"])))).sort()).toEqual(["strata-legend"]);
  });
});
