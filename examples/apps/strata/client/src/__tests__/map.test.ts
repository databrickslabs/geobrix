import { describe, expect, test } from "vitest";
import { LAYER_DEFS, LEASE_CONTENTS, leaseLayers, PALETTE, ROADS_MINZOOM, resolveLayers, sourceSpec, styleLayers, tilesetsOf } from "../map/layers";
import { HERO_AOI_WKT, makeLayerLoader, toWells } from "../map/loader";
import { makeEngineProtocol, tileUrls, timedVolumeProtocol } from "../map/pmtilesSource";
import { parseSourceHeader, TileTelemetry } from "../map/telemetry";
import type { TilesetInfo } from "../shared";
import { arrowRows, analyticsClient, switchingClient, typed, withDefaults, type QueryClient } from "../queries/client";
import { Binary, Float64, Int64, Table, makeVector, tableToIPC, vectorFromArray } from "apache-arrow";
import acts from "../../../content/acts.yaml?raw";
import { fallbackSetting } from "../map/engineState";

// The URL shapes below are those of a read with the fallback on; the shape with it off is in engines.client.test.tsx.
fallbackSetting.set(true);

const INFO: Record<string, TilesetInfo> = {
  vector_basin: { tileset: "vector_basin", type: "mvt", minzoom: 5, maxzoom: 12, bounds: [-105, 30, -102, 33], center: [-103.6, 31.9, 7] },
  naip: { tileset: "naip", type: "jpeg", minzoom: 12, maxzoom: 14, bounds: [-103.7, 31.8, -103.5, 32], center: [-103.6, 31.9, 12] },
  hillshade: { tileset: "hillshade", type: "png", minzoom: 8, maxzoom: 14, bounds: [-103.7, 31.8, -103.5, 32], center: [-103.6, 31.9, 10] },
};

describe("what a lease holds", () => {
  test("a step about a lease draws its wells, pipelines and new pads as well as its own layers, once, ", () => {
    const own = ["imagery", "slope"];
    const out = leaseLayers(own, "escarpment");
    expect(out).toEqual(["imagery", "slope", ...LEASE_CONTENTS]);
    expect(leaseLayers(["imagery", "change"], "hero")).toEqual(["imagery", "change", "lease_wells", "pipelines"]);
    // from far out, or in 3D, the new pads are left off (too small to read, heavy tiles); the wells and pipelines stay
    expect(leaseLayers(["relief"], "escarpment", { zoom: 10.6 })).toEqual(["relief", "lease_wells", "pipelines"]);
    expect(leaseLayers(["imagery"], "escarpment", { zoom: 13.4, pitch: 72 })).toEqual(["imagery", "lease_wells", "pipelines"]);
    expect(leaseLayers(["imagery"], "escarpment", { zoom: 12.94 })).toEqual(["imagery", ...LEASE_CONTENTS]);
    // a step that is not about a lease is left as it is
    const plain = ["surface", "wells"];
    expect(leaseLayers(plain, undefined)).toBe(plain);
    for (const id of LEASE_CONTENTS) expect(LAYER_DEFS[id], id).toBeDefined();
  });
});

describe("layers", () => {
  test("every layer the act script names is known", () => {
    const named = new Set([...acts.matchAll(/layers:\s*\[([^\]]*)\]/g)].flatMap((m) => m[1].split(",").map((s) => s.trim())));
    expect(named.size).toBeGreaterThan(4);
    for (const id of named) expect(LAYER_DEFS[id], id).toBeDefined();
  });

  test("layers stack bottom to top, whatever the order a step names them", () => {
    expect(resolveLayers(["wells", "imagery", "surface", "hillshade"]).map((d) => d.id)).toEqual(["imagery", "hillshade", "surface", "wells"]);
    expect(resolveLayers(["nope", "wells", "wells"]).map((d) => d.id)).toEqual(["wells"]);
  });

  test("layers of one pyramid share one source", () => {
    expect(tilesetsOf(resolveLayers(["surface", "wells", "pipelines"]))).toEqual(["vector_basin"]);
  });

  test("a vector source and a raster source are specified from the archive header", () => {
    expect(sourceSpec("volume", INFO.vector_basin)).toMatchObject({ type: "vector", minzoom: 5, maxzoom: 12, tiles: ["pmtiles:///api/pmtiles/vector_basin.pmtiles/{z}/{x}/{y}"] });
    // No `bounds`: MapLibre never asks for a tile outside a source's bounds, so a header box short of the data would drop the edge tiles as the map pans.
    for (const t of Object.values(INFO)) for (const src of ["volume", "dbsql", "rt"] as const) expect(sourceSpec(src, t), `${t.tileset} on ${src}`).not.toHaveProperty("bounds");
    expect(sourceSpec("rt", INFO.naip)).toMatchObject({ type: "raster", tileSize: 256, tiles: ["strata://rt/naip/{z}/{x}/{y}"] });
  });

  test("each drawn layer has style layers on its own source", () => {
    for (const def of Object.values(LAYER_DEFS)) {
      // A compare layer is drawn by the second map of the swipe, not by a style layer of this one.
      if (def.kind === "none" || def.kind === "compare" || def.kind === "points") continue;
      const ls = styleLayers(def);
      expect(ls.length, def.id).toBeGreaterThan(0);
      for (const l of ls) expect([def.tileset ?? def.id, `${def.id}-pick`]).toContain(l.source);
    }
  });

  test("the tile urls differ by source", () => {
    expect(tileUrls("volume", "naip")[0].startsWith("pmtiles://")).toBe(true);
    expect(tileUrls("dbsql", "naip")).toEqual(["strata://dbsql/naip/{z}/{x}/{y}"]);
  });
});

describe("telemetry", () => {
  test("the header names the source and any fallback", () => {
    expect(parseSourceHeader("rt")).toEqual({ servedBy: "rt", fallback: null, failed: null, layers: null });
    expect(parseSourceHeader("volume;fallback=timeout")).toEqual({ servedBy: "volume", fallback: "timeout", failed: null, layers: null });
    expect(parseSourceHeader("lakebase;layers=wells+watersheds")).toEqual({ servedBy: "lakebase", fallback: null, failed: null, layers: ["wells", "watersheds"] });
    expect(parseSourceHeader("rt;failed=timeout")).toMatchObject({ servedBy: "rt", failed: "timeout" });
    expect(parseSourceHeader(null).servedBy).toBe("unknown");
  });

  test("p50 is the median per source", () => {
    const t = new TileTelemetry();
    expect(t.p50("rt")).toBeNull();
    for (const ms of [30, 10, 20]) t.record({ requested: "rt", servedBy: "rt", fallback: null, ms });
    t.record({ requested: "rt", servedBy: "rt", fallback: null, ms: 40 });
    expect(t.p50("rt")).toBe(25);
    expect(t.p50("volume")).toBeNull();
  });

  test("the fallback of the latest tile shows, and clears when an engine answers again", () => {
    const t = new TileTelemetry();
    t.record({ requested: "rt", servedBy: "volume", fallback: "timeout", ms: 1500 });
    expect(t.fallback("rt")).toBe("timeout");
    t.record({ requested: "rt", servedBy: "rt", fallback: null, ms: 20 });
    expect(t.fallback("rt")).toBeNull();
  });

  test("a subscriber hears each sample", () => {
    const t = new TileTelemetry();
    let n = 0;
    const off = t.subscribe(() => n++);
    t.record({ requested: "dbsql", servedBy: "dbsql", fallback: null, ms: 1 });
    off();
    t.record({ requested: "dbsql", servedBy: "dbsql", fallback: null, ms: 1 });
    expect(n).toBe(1);
  });
});

describe("the engine protocol", () => {
  test("reads the route, records the latency and the fallback", async () => {
    const t = new TileTelemetry();
    const calls: string[] = [];
    const fake = (async (url: string) => {
      calls.push(url);
      return new Response(new Uint8Array([1, 2]), { status: 200, headers: { "x-strata-source": "volume;fallback=timeout" } });
    }) as unknown as typeof fetch;
    const p = makeEngineProtocol(t, () => "http://h", fake);
    const out = await p({ url: "strata://rt/vector_basin/10/210/410" });
    expect(calls).toEqual(["http://h/api/tiles/rt/vector_basin/10/210/410"]);
    expect(new Uint8Array(out.data as ArrayBuffer)).toEqual(new Uint8Array([1, 2]));
    expect(t.fallback("rt")).toBe("timeout");
    expect(t.count("rt")).toBe(1);
  });

  test("an empty tile is empty bytes for vectors and a clear image for rasters", async () => {
    const t = new TileTelemetry();
    const fake = (async () => new Response(null, { status: 204, headers: { "x-strata-source": "rt" } })) as unknown as typeof fetch;
    const p = makeEngineProtocol(t, () => "", fake);
    expect(new Uint8Array((await p({ url: "strata://rt/vector_basin/1/0/0" })).data as Uint8Array).length).toBe(0);
    expect(new Uint8Array((await p({ url: "strata://rt/naip/1/0/0" })).data as Uint8Array).length).toBeGreaterThan(20);
  });

  test("a failing route is an error the map can show", async () => {
    const fake = (async () => new Response("", { status: 502 })) as unknown as typeof fetch;
    await expect(makeEngineProtocol(new TileTelemetry(), () => "", fake)({ url: "strata://rt/naip/1/0/0" })).rejects.toThrow(/502/);
  });

  test("the volume protocol times tiles but not the archive header", async () => {
    const t = new TileTelemetry();
    const inner = async () => ({ data: new Uint8Array(1) });
    const p = timedVolumeProtocol(inner, t);
    await p({ url: "pmtiles:///api/pmtiles/naip.pmtiles" }, new AbortController());
    expect(t.count("volume")).toBe(0);
    await p({ url: "pmtiles:///api/pmtiles/naip.pmtiles/12/840/1650" }, new AbortController());
    expect(t.count("volume")).toBe(1);
  });
});

describe("the layer loader", () => {
  const queries: QueryClient = {
    run: async (key) => ({ source: "live", rows: key === "aoi_wells" ? [{ well_id: "a", operator: "o", lon: -103.6, lat: 31.9 }, { well_id: "bad", lon: NaN, lat: 1 }] : [] }),
  };

  test("resolves the tilesets a layer set needs and the wells inside the AOI", async () => {
    const loader = makeLayerLoader({ fetchInfo: async () => INFO, queries });
    const s = await loader.load(["wells", "surface", "imagery"]);
    expect(s.ids).toEqual(["imagery", "surface", "wells"]);
    expect(Object.keys(s.tilesets).sort()).toEqual(["naip", "vector_basin"]);
    expect(s.wells).toHaveLength(1);
  });

  test("without the wells layer no well query runs", async () => {
    let asked = 0;
    const loader = makeLayerLoader({ fetchInfo: async () => INFO, queries: { run: async () => (asked++, { source: "live", rows: [] }) } });
    await loader.load(["imagery"]);
    expect(asked).toBe(0);
  });

  test("a well query that fails leaves the tiles to draw", async () => {
    const loader = makeLayerLoader({ fetchInfo: async () => INFO, queries: { run: async () => Promise.reject(new Error("x")) } });
    expect((await loader.load(["wells"])).wells).toEqual([]);
  });

  test("the methane assets with no rows (the plumes are not made in this workspace yet) leave no halos, so the layer says it is building", async () => {
    const loader = makeLayerLoader({ fetchInfo: async () => INFO, queries: { run: async () => ({ source: "live", rows: [], unavailable: "the table emit_plumes is not made in this workspace yet" }) } });
    const s = await loader.load(["emit_plumes", "emit_assets"]);
    expect(s.plumeAssets).toBeUndefined();
    expect(s.plumes).toEqual([]);
  });

  test("the tileset description is read once, and a failure is retried", async () => {
    let n = 0;
    const loader = makeLayerLoader({ fetchInfo: async () => (++n === 1 ? Promise.reject(new Error("down")) : INFO), queries });
    await expect(loader.load(["imagery"])).rejects.toThrow("down");
    await loader.load(["imagery"]);
    await loader.load(["hillshade"]);
    expect(n).toBe(2);
  });

  test("the wells query runs once for the AOI, whatever steps ask for the wells layer", async () => {
    let asked = 0;
    const counting: QueryClient = { run: async () => (asked++, { source: "live", rows: [{ well_id: "a", operator: "o", lon: -103.6, lat: 31.9 }] }) };
    const loader = makeLayerLoader({ fetchInfo: async () => INFO, queries: counting });
    await loader.load(["surface", "wells"]);
    await loader.load(["wells", "imagery"]);
    await loader.load(["wells", "surface"]);
    expect(asked).toBe(1);
  });

  test("the wells are asked for the area given, and kept per area", async () => {
    const asked: unknown[] = [];
    const perAoi: QueryClient = { run: async (_k, p) => (asked.push(p?.aoi_wkt), { source: "live", rows: [{ well_id: String(p?.aoi_wkt), operator: "o", lon: -103.6, lat: 31.9 }] }) };
    const loader = makeLayerLoader({ fetchInfo: async () => INFO, queries: perAoi });
    const hero = await loader.load(["wells"]);
    const LEASE = "POLYGON((-103.86 31.88, -103.82 31.88, -103.82 31.92, -103.86 31.92, -103.86 31.88))";
    const lease = await loader.load(["wells"], LEASE);
    expect(asked).toEqual([HERO_AOI_WKT, LEASE]);
    expect(lease).not.toBe(hero);
    expect(hero.wells[0].well_id).toBe(HERO_AOI_WKT);
    expect(lease.wells[0].well_id).toBe(LEASE);
    // Back to the hero area: held, not asked again.
    expect(await loader.load(["wells"], HERO_AOI_WKT)).toBe(hero);
    expect(asked).toHaveLength(2);
  });

  test("the wells of the last 16 areas are kept: a drawn area per try does not grow the cache, and the oldest is asked again", async () => {
    const asked: string[] = [];
    const perAoi: QueryClient = { run: async (_k, p) => (asked.push(String(p?.aoi_wkt)), { source: "live", rows: [] }) };
    const loader = makeLayerLoader({ fetchInfo: async () => INFO, queries: perAoi });
    const area = (i: number) => `POLYGON((${i} 0,${i + 1} 0,${i + 1} 1,${i} 0))`;
    for (let i = 0; i < 16; i++) await loader.load(["wells"], area(i));
    expect(asked).toHaveLength(16);
    // All 16 are held; asking again costs nothing, and makes area 0 the most recent.
    for (let i = 0; i < 16; i++) await loader.load(["wells"], area(i));
    expect(asked).toHaveLength(16);
    // A 17th pushes out the least recently used (area 0 was refreshed first, so area 0 is the oldest of the second pass).
    await loader.load(["wells"], area(16));
    expect(asked).toHaveLength(17);
    await loader.load(["wells"], area(15));
    expect(asked).toHaveLength(17);
    await loader.load(["wells"], area(0));
    expect(asked).toHaveLength(18);
    expect(asked[17]).toBe(area(0));
  });

  test("a layer set without the wells does not depend on the area", async () => {
    const loader = makeLayerLoader({ fetchInfo: async () => INFO, queries });
    const a = await loader.load(["imagery"], "POLYGON((0 0,1 0,1 1,0 0))");
    expect(await loader.load(["imagery"])).toBe(a);
  });

  test("a layer set is loaded once and reused until the TTL passes", async () => {
    let infoCalls = 0;
    let clock = 0;
    const loader = makeLayerLoader({ fetchInfo: async () => (infoCalls++, INFO), queries, ttlMs: 1000, now: () => clock });
    const a = await loader.load(["imagery"]);
    expect(await loader.load(["imagery"])).toBe(a);
    clock = 999;
    expect(await loader.load(["imagery"])).toBe(a);
    clock = 1500;
    expect(await loader.load(["imagery"])).not.toBe(a);
    expect(infoCalls).toBe(2);
  });

  test("a failed wells query is asked again on the next step", async () => {
    let n = 0;
    const flaky: QueryClient = { run: async () => (++n === 1 ? Promise.reject(new Error("x")) : { source: "live", rows: [{ well_id: "a", operator: "o", lon: -103.6, lat: 31.9 }] }) };
    const loader = makeLayerLoader({ fetchInfo: async () => INFO, queries: flaky });
    expect((await loader.load(["wells"])).wells).toEqual([]);
    await new Promise((r) => setTimeout(r, 0));
    expect((await loader.load(["wells"])).wells).toHaveLength(1);
  });

  test("wells with no position are dropped", () => {
    expect(toWells([{ lon: "x", lat: 1 }, { lon: -103, lat: 31, well_id: "k" }])).toHaveLength(1);
  });
});

describe("the query client", () => {
  test("parameters are typed the way the analytics route reads them", () => {
    expect(typed("abc")).toEqual({ __sql_type: "STRING", value: "abc" });
    expect(typed(3)).toEqual({ __sql_type: "INT", value: "3" });
    expect(typed(1.5)).toEqual({ __sql_type: "DOUBLE", value: "1.5" });
    expect(() => typed(Infinity)).toThrow();
  });

  test("an Arrow reply becomes rows, with BIGINT as a number", () => {
    const t = new Table({ n: vectorFromArray([5n, 7n], new Int64()), v: vectorFromArray([1.5, 2.5], new Float64()) });
    expect(arrowRows(tableToIPC(t, "stream"))).toEqual([{ n: 5, v: 1.5 }, { n: 7, v: 2.5 }]);
  });

  test("posts the query key, the typed parameters and ARROW_STREAM", async () => {
    let seen: { url: string; body: unknown } | null = null;
    const t = new Table({ n: vectorFromArray([1n], new Int64()) });
    const fake = (async (url: string, init: RequestInit) => {
      seen = { url, body: JSON.parse(init.body as string) };
      return new Response(tableToIPC(t, "stream") as BodyInit, { status: 200 });
    }) as unknown as typeof fetch;
    const r = await analyticsClient(fake).run("registry", { strata_schema: "c.s" });
    expect(r).toEqual({ source: "live", rows: [{ n: 1 }] });
    expect(seen).toEqual({ url: "/api/analytics/query/registry", body: { parameters: { strata_schema: { __sql_type: "STRING", value: "c.s" } }, format: "ARROW_STREAM" } });
    void Binary; void makeVector;
  });

  test("a result the server took from a recording is marked recorded", async () => {
    const t = new Table({ n: vectorFromArray([1n], new Int64()) });
    const fake = (async () => new Response(tableToIPC(t, "stream") as BodyInit, { status: 200, headers: { "x-strata-recorded": "hit" } })) as unknown as typeof fetch;
    expect((await analyticsClient(fake).run("registry")).source).toBe("recorded");
  });

  test("a failed live query is answered from the recording and marked recorded", async () => {
    const live: QueryClient = { run: async () => Promise.reject(new Error("down")) };
    const rec: QueryClient = { run: async () => ({ rows: [{ a: 1 }], source: "recorded" }) };
    expect(await switchingClient(() => true, live, rec).run("k")).toEqual({ rows: [{ a: 1 }], source: "recorded" });
    let liveCalls = 0;
    const counting: QueryClient = { run: async () => (liveCalls++, { rows: [], source: "live" }) };
    await switchingClient(() => false, counting, rec).run("k");
    expect(liveCalls).toBe(0);
  });

  test("an aborted live query is not answered from the recording", async () => {
    const ac = new AbortController();
    ac.abort();
    const live: QueryClient = { run: async () => Promise.reject(new Error("aborted")) };
    const rec: QueryClient = { run: async () => ({ rows: [], source: "recorded" }) };
    await expect(switchingClient(() => true, live, rec).run("k", {}, ac.signal)).rejects.toThrow("aborted");
  });

  test("defaults are added to every query and the caller's values win", async () => {
    let got: Record<string, unknown> = {};
    const inner: QueryClient = { run: async (_k, p) => ((got = p ?? {}), { rows: [], source: "live" }) };
    await withDefaults(inner, async () => ({ strata_schema: "c.s", x: 1 })).run("k", { x: 2 });
    expect(got).toEqual({ strata_schema: "c.s", x: 2 });
  });
});

describe("the roads layer", () => {
  const style = (t: "dark" | "light") => styleLayers(LAYER_DEFS.roads, t)[0] as { id: string; type: string; source: string; "source-layer": string; paint: Record<string, unknown> };

  test("is a thin line on the roads layer of the vector tiles, in the muted road colour", () => {
    expect(styleLayers(LAYER_DEFS.roads)).toHaveLength(1);
    expect(style("dark")).toMatchObject({ id: "strata-roads", type: "line", source: "vector_basin", "source-layer": "roads" });
    expect(style("dark").paint["line-color"]).toBe(PALETTE.dark.road);
    expect(style("light").paint["line-color"]).toBe(PALETTE.light.road);
    expect(tilesetsOf(resolveLayers(["surface", "roads", "wells"]))).toEqual(["vector_basin"]);
  });

  test("is drawn over the land and under the pipelines and wells", () => {
    expect(resolveLayers(["wells", "pipelines", "roads", "surface", "watersheds"]).map((d) => d.id)).toEqual(["watersheds", "surface", "roads", "pipelines", "wells"]);
  });

  test("the width grows with the road class and the zoom, and with the light boost", () => {
    const width = style("dark").paint["line-width"] as [string, [string], [string], number, unknown[], number, unknown[]];
    expect(width.slice(0, 3)).toEqual(["interpolate", ["linear"], ["zoom"]]);
    expect(width[3]).toBe(ROADS_MINZOOM);
    // ["*", factor, ["match", ["get", "road_class"], [motorway, trunk], 1.6, "primary", 1.2, [secondary, tertiary], 0.9, 0.5]]
    const [mul, factor, match] = width[4] as [string, number, unknown[]];
    expect(mul).toBe("*");
    expect(match).toEqual(["match", ["get", "road_class"], ["motorway", "trunk"], 1.6, "primary", 1.2, ["secondary", "tertiary"], 0.9, 0.5]);
    expect(factor).toBeCloseTo(0.6);
    expect((width[6] as [string, number])[1]).toBeGreaterThan(factor);
    const wide = style("light").paint["line-width"] as typeof width;
    expect((wide[4] as [string, number])[1]).toBeGreaterThan(factor);
    // Thin: the widest road at the highest zoom stays under 3 px on the dark stage.
    expect((width[6] as [string, number])[1] * 1.6).toBeLessThan(3);
  });

  test("the act script shows them on the Act 1 and Act 2 map steps", () => {
    for (const id of ["basin-map", "reg-monster", "reg-zoom"]) {
      const m = new RegExp(`id: ${id}\\b[\\s\\S]*?layers: \\[([^\\]]*)\\]`).exec(acts);
      expect(m?.[1].split(",").map((s) => s.trim()), id).toContain("roads");
    }
  });
});

describe("the BLM outline", () => {
  test("is a hairline over the whole basin and the full line only from the zoom where the survey notches can be read", () => {
    for (const theme of ["dark", "light"] as const) {
      const line = styleLayers(LAYER_DEFS.surface, theme).find((l) => l.id === "strata-surface-line") as { paint: { "line-width": [string, unknown, string, ...number[]] } };
      const [, , , ...stops] = line.paint["line-width"];
      const at = (z: number) => stops[stops.indexOf(z) + 1];
      expect(at(5)).toBeLessThan(0.5);
      expect(at(8)).toBeLessThan(1);
      expect(at(12)).toBeGreaterThan(1.2);
      expect(at(5)).toBeLessThan(at(8));
      expect(at(8)).toBeLessThan(at(12));
    }
  });
});

describe("the style by theme", () => {
  test("the light theme draws with its darker colours and wider lines", async () => {
    const { PALETTE } = await import("../map/layers");
    const wells = (t: "dark" | "light") => styleLayers(LAYER_DEFS.wells, t).find((l) => l.type === "circle") as { paint: Record<string, unknown> };
    expect(wells("light").paint["circle-color"]).toBe(PALETTE.light.lava);
    expect(wells("dark").paint["circle-color"]).toBe(PALETTE.dark.lava);
    const line = (t: "dark" | "light") => (styleLayers(LAYER_DEFS.pipelines, t)[0] as { paint: { "line-width": unknown[] } }).paint["line-width"];
    expect(line("light")[line("light").length - 1]).toBeGreaterThan(line("dark")[line("dark").length - 1] as number);
  });
});
