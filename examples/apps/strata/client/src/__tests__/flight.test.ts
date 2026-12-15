import { afterEach, describe, expect, test, vi } from "vitest";
import { coveringTiles } from "../map/coverage";
import { atDestination, destinationTiles, Flight, holdsFor, releaseAt, TilePrefetch, viewBox, type FlightDeps } from "../map/flight";
import { aheadOf, makeEngineProtocol, prefetchTiles, registerAskers, tilePrefetch } from "../map/pmtilesSource";
import { TileTelemetry } from "../map/telemetry";

afterEach(() => {
  tilePrefetch.clear();
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

describe("the tiles of where a flight is going", () => {
  const size = { width: 1280, height: 720 };
  const dest = { center: [-103.84, 32] as [number, number], zoom: 12 };

  test("are the tiles the map covers there: a flat view's box is the box of the canvas at that zoom", () => {
    const [w, s, e, n] = viewBox(dest, size);
    // 1280 px at z12 of 512 px tiles: 1280 / (512 * 4096) of the world, in degrees
    expect(e - w).toBeCloseTo((1280 / (512 * 4096)) * 360, 6);
    expect(w).toBeLessThan(-103.84);
    expect(e).toBeGreaterThan(-103.84);
    expect(n).toBeGreaterThan(32);
    expect(s).toBeLessThan(32);
    const vector = { minzoom: 5, maxzoom: 15, tileSize: 512 };
    const tiles = destinationTiles(dest, size, vector);
    expect(tiles).toEqual(coveringTiles(viewBox(dest, size), 12, vector));
    expect(tiles.length).toBeGreaterThanOrEqual(6);
    expect(new Set(tiles.map((t) => t.split("/")[0]))).toEqual(new Set(["12"]));
  });

  test("follow the source's own zoom rules: a 256 px raster is a zoom deeper, and nothing below the source's first zoom", () => {
    const raster = { minzoom: 12, maxzoom: 17, tileSize: 256 };
    expect(new Set(destinationTiles(dest, size, raster).map((t) => t.split("/")[0]))).toEqual(new Set(["13"]));
    expect(destinationTiles({ ...dest, zoom: 8 }, size, raster)).toEqual([]);
    expect(new Set(destinationTiles({ ...dest, zoom: 20 }, size, raster).map((t) => t.split("/")[0]))).toEqual(new Set(["17"]));
  });

  test("of a tilted or turned view are those of the ground under its middle: what every such view needs, and no tile in three that is never used", () => {
    const flat = destinationTiles(dest, size, { minzoom: 5, maxzoom: 15, tileSize: 512 });
    expect(destinationTiles({ ...dest, pitch: 60, bearing: 30 }, size, { minzoom: 5, maxzoom: 15, tileSize: 512 })).toEqual(flat);
  });
});

describe("which flights are held", () => {
  test("flat to flat are; one that starts or ends tilted is not (the terrain's ancestors and the far tiles are the map's own business)", () => {
    expect(holdsFor({}, {})).toBe(true);
    expect(holdsFor({ pitch: 0 }, { pitch: 0 })).toBe(true);
    expect(holdsFor({ pitch: 0 }, { pitch: 60 })).toBe(false);
    expect(holdsFor({ pitch: 60 }, { pitch: 0 })).toBe(false);
  });
});

describe("a flight", () => {
  function make() {
    const log: string[] = [];
    const arrived = { now: false };
    const timers: { fn: () => void; ms: number; live: boolean }[] = [];
    const deps: FlightDeps = {
      hold: () => void log.push("hold"),
      release: () => void log.push("release"),
      prefetch: (d) => void log.push(`prefetch z${d.zoom}`),
      arrived: () => arrived.now,
      setTimer: (fn, ms) => (timers.push({ fn, ms, live: true }), timers.length - 1),
      clearTimer: (t) => void (timers[t as number].live = false),
    };
    return { flight: new Flight(deps), log, timers, arrived };
  }
  const dest = { center: [0, 0] as [number, number], zoom: 10 };

  test("asks for the destination's tiles before it holds the sources, and lets them go as the camera arrives", () => {
    const { flight, log, timers } = make();
    flight.start(dest, 2500);
    expect(log).toEqual(["prefetch z10", "hold"]);
    expect(flight.flying).toBe(true);
    // the camera arriving lets them go; if it never says so they go 300 ms after the flight should have ended
    expect(timers[0].ms).toBe(2800);
    expect(releaseAt(700)).toBe(1000);
    timers[0].fn();
    expect(log).toEqual(["prefetch z10", "hold", "release"]);
    expect(flight.flying).toBe(false);
  });

  test("is let go once however it ends: the timer, the camera arriving, the viewer taking it", () => {
    const { flight, log, timers } = make();
    flight.start(dest, 1500);
    flight.end();
    flight.end();
    timers[0].fn();
    expect(log.filter((l) => l === "release")).toHaveLength(1);
    expect(timers[0].live).toBe(false);
  });

  test("is let go as soon as the camera is where the destination's tiles are, not at the end of the eased flight", () => {
    const { flight, log, arrived } = make();
    flight.start(dest, 2500);
    flight.tick();
    expect(log).toEqual(["prefetch z10", "hold"]);
    arrived.now = true;
    flight.tick();
    expect(log).toEqual(["prefetch z10", "hold", "release"]);
    // a camera that moves with no flight is nobody's business
    flight.tick();
    expect(log).toHaveLength(3);
  });

  test("a second flight lets the first go before it begins", () => {
    const { flight, log } = make();
    flight.start(dest, 1500);
    flight.start({ ...dest, zoom: 12 }, 1500);
    expect(log).toEqual(["prefetch z10", "hold", "release", "prefetch z12", "hold"]);
  });

  test("a source made during the flight is held and asks for its tiles; one made when it is not flying is left alone", () => {
    const { flight, log } = make();
    flight.settle(dest);
    expect(log).toEqual([]);
    flight.start(dest, 1500);
    log.length = 0;
    flight.settle(dest);
    expect(log).toEqual(["prefetch z10", "hold"]);
  });
});

describe("tiles asked for ahead of the map", () => {
  test("are answered once, to the map's own request for them, and not after their time", () => {
    let t = 0;
    const p = new TilePrefetch<string>(1000, 3, () => t);
    p.put("a", Promise.resolve("A"));
    expect(p.has("a")).toBe(true);
    expect(p.take("a")).toBeDefined();
    expect(p.take("a")).toBeUndefined();
    p.put("b", Promise.resolve("B"));
    t = 1500;
    expect(p.take("b")).toBeUndefined();
  });

  test("keep the newest when there are too many, and drop what failed (the map asks for that itself)", async () => {
    const p = new TilePrefetch<string>(1000, 2);
    for (const k of ["a", "b", "c"]) p.put(k, Promise.resolve(k));
    expect(p.has("a")).toBe(false);
    expect(p.has("c")).toBe(true);
    p.put("bad", Promise.reject(new Error("no")));
    await Promise.resolve();
    await Promise.resolve();
    expect(p.has("bad")).toBe(false);
  });

  test("a prefetch asks the protocol of the URL's scheme in view priority, once for a URL, and the map's request is answered from it", async () => {
    const asked: { url: string; hint?: string }[] = [];
    const handler = vi.fn(async (params: { url: string }, _abort: AbortController, hint?: string) => (asked.push({ url: params.url, hint }), { data: new Uint8Array([asked.length]) }));
    registerAskers({ strata: handler as never });
    const urls = ["strata://dbsql/vector_basin/10/1/1", "strata://dbsql/vector_basin/10/1/2", "other://x/1/2/3"];
    expect(prefetchTiles(urls)).toBe(2);
    expect(prefetchTiles(urls)).toBe(0);
    expect(asked).toEqual([{ url: urls[0], hint: "view" }, { url: urls[1], hint: "view" }]);
    const answered = aheadOf(handler as never);
    const got = await answered({ url: urls[0] }, new AbortController());
    expect([...(got.data as Uint8Array)]).toEqual([1]);
    expect(handler).toHaveBeenCalledTimes(2);
    // a second request for it goes to the handler
    await answered({ url: urls[0] }, new AbortController());
    expect(handler).toHaveBeenCalledTimes(3);
  });

  test("the engine protocol sends a tile asked for ahead as a tile of the view, whatever the camera is doing", async () => {
    const seen: RequestInit[] = [];
    const fake = (async (_u: string, init?: RequestInit) => (seen.push(init ?? {}), new Response(new Uint8Array([1]), { status: 200, headers: { "x-strata-source": "dbsql" } }))) as unknown as typeof fetch;
    const t = new TileTelemetry();
    const proto = makeEngineProtocol(t, () => "http://h", fake);
    await proto({ url: "strata://dbsql/vector_basin/10/1/1" }, undefined, "view");
    expect(seen[0].headers).toBeUndefined();
    expect(t.view("dbsql")).toMatchObject({ asked: 1, inView: 1, around: 0 });
  });
});

describe("where a camera is the destination's", () => {
  const size = { width: 1280, height: 720 };
  const dest = { center: [-103.7, 31.75] as [number, number], zoom: 6.7 };
  const vector = { minzoom: 5, maxzoom: 15, tileSize: 512 };
  const raster = { minzoom: 12, maxzoom: 17, tileSize: 256 };

  test("when every source is drawn at the zoom the destination draws it at and the middle is within a quarter of a view of it", () => {
    expect(atDestination({ center: dest.center, zoom: 6.95 }, dest, size, [vector])).toBe(true);
    expect(atDestination({ center: dest.center, zoom: 7.2 }, dest, size, [vector])).toBe(false);
    expect(atDestination({ center: [dest.center[0] + 30, dest.center[1]], zoom: 6.7 }, dest, size, [vector])).toBe(false);
    // a raster source rounds the zoom: 6.7 and 6.55 are one level for it, 6.4 is not (z12 is its first, both are held to it)
    expect(atDestination({ center: dest.center, zoom: 6.4 }, { ...dest, zoom: 13.2 }, size, [raster])).toBe(false);
    expect(atDestination({ center: dest.center, zoom: 13.4 }, { ...dest, zoom: 13.2 }, size, [raster])).toBe(true);
    // one source drawn at another level is enough to keep holding
    expect(atDestination({ center: dest.center, zoom: 6.4 }, dest, size, [vector, raster])).toBe(false);
    expect(atDestination({ center: dest.center, zoom: 6.7 }, dest, size, [vector, raster])).toBe(true);
  });
});
