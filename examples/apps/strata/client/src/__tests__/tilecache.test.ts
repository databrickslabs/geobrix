// @vitest-environment jsdom
// The page's tile cache: the byte budget and the order of eviction, the keys, what changes of serving system and "Clear cache" do to it, what the protocols answer from
// it, and that a held tile is never in the p50.
import { afterEach, describe, expect, test, vi } from "vitest";
import { clearAppCache } from "../cache/clear";
import { ClientCacheRegistry, clientCaches } from "../cache/registry";
import { makeEngineProtocol, STABLE_FALLBACKS, timedVolumeProtocol, tileDataOffsetOf, RetryingSource } from "../map/pmtilesSource";
import { makeServing } from "../map/serving";
import { copyData, tileCache, tileKey, TileLru, type HeldTile } from "../map/tileCache";
import { TileTelemetry } from "../map/telemetry";
import { countsText } from "../map/EngineBadge";

const meta = { servedBy: "rt", fallback: null, layers: null, recorded: false };
const tile = (n: number): HeldTile => ({ data: new Uint8Array(n).buffer as ArrayBuffer, meta });
const OVERHEAD = 256;

describe("the byte-bounded LRU", () => {
  test("holds tiles up to its budget, counted with each entry's overhead, and drops the least recently used first", () => {
    const lru = new TileLru(3 * (100 + OVERHEAD));
    lru.set("a", tile(100));
    lru.set("b", tile(100));
    lru.set("c", tile(100));
    expect(lru.size).toBe(3);
    expect(lru.bytes).toBe(3 * (100 + OVERHEAD));
    // a read keeps a tile: "a" is now the newest, so "b" is next to go
    expect(lru.get("a")).toBeDefined();
    expect(lru.set("d", tile(100))).toBe(1);
    expect([lru.has("a"), lru.has("b"), lru.has("c"), lru.has("d")]).toEqual([true, false, true, true]);
    expect(lru.bytes).toBe(3 * (100 + OVERHEAD));
  });

  test("a big tile pushes out as many old ones as it needs, in order", () => {
    const lru = new TileLru(1200);
    for (const k of ["a", "b", "c"]) lru.set(k, tile(100));
    expect(lru.set("big", tile(400))).toBe(2);
    expect([lru.has("a"), lru.has("b"), lru.has("c"), lru.has("big")]).toEqual([false, false, true, true]);
    expect(lru.bytes).toBeLessThanOrEqual(1200);
  });

  test("a tile asked for again replaces itself without double counting, and one bigger than the whole budget is not kept", () => {
    const lru = new TileLru(1000);
    lru.set("a", tile(100));
    lru.set("a", tile(200));
    expect(lru.size).toBe(1);
    expect(lru.bytes).toBe(200 + OVERHEAD);
    expect(lru.set("huge", tile(5000))).toBe(0);
    expect(lru.has("huge")).toBe(false);
    expect(lru.bytes).toBe(200 + OVERHEAD);
  });

  test("an empty answer (no tile) costs its overhead only", () => {
    const lru = new TileLru(10_000);
    lru.set("none", { data: null, meta });
    expect(lru.bytes).toBe(OVERHEAD);
  });

  test("clear says how many entries it dropped, and leaves nothing counted", () => {
    const lru = new TileLru(10_000);
    lru.set("a", tile(10));
    lru.set("b", tile(10));
    expect(lru.clear()).toBe(2);
    expect([lru.size, lru.bytes]).toEqual([0, 0]);
  });

  test("the default budget is 200 MB", () => {
    expect(tileCache.maxBytes).toBe(200 * 1024 * 1024);
  });

  test("the cache owns its bytes: a copy of a view is not the buffer the map is given", () => {
    const src = new Uint8Array([1, 2, 3, 4]);
    const view = src.subarray(1, 3);
    const c = copyData(view) as ArrayBuffer;
    expect(new Uint8Array(c)).toEqual(new Uint8Array([2, 3]));
    src[1] = 9;
    expect(new Uint8Array(c)).toEqual(new Uint8Array([2, 3]));
    expect(copyData(null)).toBeNull();
  });
});

describe("the key", () => {
  test("a tile read one way is not answered for another: source, fallback setting, tileset, position and epoch each make a different key", () => {
    const base = tileKey("rt", true, "naip", 10, 1, 2);
    expect(new Set([base, tileKey("dbsql", true, "naip", 10, 1, 2), tileKey("rt", false, "naip", 10, 1, 2), tileKey("rt", true, "relief", 10, 1, 2), tileKey("rt", true, "naip", 11, 1, 2), tileKey("rt", true, "naip", 10, 1, 2, "k3a")]).size).toBe(6);
    expect(tileKey("rt", true, "naip", "10", "1", "2")).toBe(base);
  });
});

/** An engine route that answers `n` tiles' worth of bytes and counts the calls. */
function route(headers: Record<string, string> = { "x-strata-source": "rt" }, status = 200) {
  const calls: string[] = [];
  const fetchFn = (async (url: string) => {
    calls.push(url);
    return new Response(status === 204 ? null : new Uint8Array([1, 2, 3]), { status, headers });
  }) as unknown as typeof fetch;
  return { calls, fetchFn };
}

describe("the engine protocol and the cache", () => {
  test("a tile read once is answered the second time from the cache: no request, a held sample with no time, and the p50 stays that of the one read", async () => {
    const t = new TileTelemetry();
    const cache = new TileLru();
    const { calls, fetchFn } = route();
    const p = makeEngineProtocol(t, () => "http://h", fetchFn, { cache, ready: async () => undefined });
    const a = await p({ url: "strata://rt/vector_basin/10/210/410" });
    const b = await p({ url: "strata://rt/vector_basin/10/210/410" });
    expect(calls).toEqual(["http://h/api/tiles/rt/vector_basin/10/210/410"]);
    expect(new Uint8Array(b.data as ArrayBuffer)).toEqual(new Uint8Array([1, 2, 3]));
    expect(t.count("rt")).toBe(1);
    expect(t.cached("rt")).toBe(1);
    expect(t.view("rt")).toMatchObject({ asked: 2, cached: 1 });
    // the buffer handed out is the caller's: using it up (a worker takes it) does not empty the cache
    structuredClone(a.data, { transfer: [a.data as ArrayBuffer] });
    expect(new Uint8Array((await p({ url: "strata://rt/vector_basin/10/210/410" })).data as ArrayBuffer)).toEqual(new Uint8Array([1, 2, 3]));
  });

  test("the p50 is of the reads only: a run of held tiles does not move it", async () => {
    const t = new TileTelemetry();
    const cache = new TileLru();
    const { fetchFn } = route();
    let now = 0;
    vi.spyOn(performance, "now").mockImplementation(() => (now += 40));
    const p = makeEngineProtocol(t, () => "http://h", fetchFn, { cache, ready: async () => undefined });
    await p({ url: "strata://rt/vector_basin/10/1/1" });
    const p50 = t.p50("rt");
    expect(p50).toBeGreaterThan(0);
    for (let i = 0; i < 20; i++) await p({ url: "strata://rt/vector_basin/10/1/1" });
    expect(t.p50("rt")).toBe(p50);
    expect(t.count("rt")).toBe(1);
    expect(t.cached("rt")).toBe(20);
    vi.restoreAllMocks();
  });

  test("another source, the fallback setting and another epoch each read again", async () => {
    const t = new TileTelemetry();
    const { calls, fetchFn } = route();
    const p = makeEngineProtocol(t, () => "http://h", fetchFn, { cache: new TileLru(), ready: async () => undefined });
    for (const url of ["strata://rt/naip/10/1/1", "strata://dbsql/naip/10/1/1", "strata://rt/naip/10/1/1?fb=0", "strata://rt/naip/10/1/1?ce=k3a"]) await p({ url });
    expect(calls).toHaveLength(4);
    for (const url of ["strata://rt/naip/10/1/1", "strata://dbsql/naip/10/1/1", "strata://rt/naip/10/1/1?fb=0", "strata://rt/naip/10/1/1?ce=k3a"]) await p({ url });
    expect(calls).toHaveLength(4);
  });

  test("a tile the server answered from its own cache is counted as held, and is not in the p50", async () => {
    const t = new TileTelemetry();
    const { fetchFn } = route({ "x-strata-source": "rt", "x-strata-cache": "hit" });
    await makeEngineProtocol(t, () => "http://h", fetchFn, { cache: new TileLru(), ready: async () => undefined })({ url: "strata://rt/naip/10/1/1" });
    expect(t.count("rt")).toBe(0);
    expect(t.p50("rt")).toBeNull();
    expect(t.cached("rt")).toBe(1);
    const miss = route({ "x-strata-source": "rt", "x-strata-cache": "miss" });
    await makeEngineProtocol(t, () => "http://h", miss.fetchFn, { cache: new TileLru(), ready: async () => undefined })({ url: "strata://rt/naip/10/2/2" });
    expect([t.count("rt"), t.cached("rt")]).toEqual([1, 1]);
  });

  test("a tile the Volume stood in for because the engine was slow is not held, so the engine is asked again; one the engine does not make is", async () => {
    const t = new TileTelemetry();
    const cache = new TileLru();
    const slow = route({ "x-strata-source": "volume;fallback=timeout" });
    const p = makeEngineProtocol(t, () => "http://h", slow.fetchFn, { cache, ready: async () => undefined });
    await p({ url: "strata://rt/naip/10/1/1" });
    await p({ url: "strata://rt/naip/10/1/1" });
    expect(slow.calls).toHaveLength(2);
    expect(cache.size).toBe(0);
    expect([...STABLE_FALLBACKS].sort()).toEqual(["missing", "not-recorded", "unsupported"]);
    const gap = route({ "x-strata-source": "volume;fallback=missing" });
    const q = makeEngineProtocol(t, () => "http://h", gap.fetchFn, { cache, ready: async () => undefined });
    await q({ url: "strata://rt/naip/10/1/1" });
    await q({ url: "strata://rt/naip/10/1/1" });
    expect(gap.calls).toHaveLength(1);
    // and a held stand-in is still said to be one
    expect(t.forTileset("rt", "naip")?.fallback).toBe("missing");
  });

  test("a tile the engine failed to give with the fallback off is never held", async () => {
    const cache = new TileLru();
    const failed = route({ "x-strata-source": "rt;failed=missing" }, 204);
    const p = makeEngineProtocol(new TileTelemetry(), () => "http://h", failed.fetchFn, { cache, ready: async () => undefined });
    await p({ url: "strata://rt/naip/10/1/1?fb=0" });
    await p({ url: "strata://rt/naip/10/1/1?fb=0" });
    expect(failed.calls).toHaveLength(2);
    expect(cache.size).toBe(0);
  });

  test("an empty tile is held as empty and answered as before: no tile for an image, empty bytes for a vector", async () => {
    const empty = route({ "x-strata-source": "rt" }, 204);
    const p = makeEngineProtocol(new TileTelemetry(), () => "http://h", empty.fetchFn, { cache: new TileLru(), ready: async () => undefined });
    for (let i = 0; i < 2; i++) {
      expect((await p({ url: "strata://rt/naip/10/1/1" })).data).toBeNull();
      expect((await p({ url: "strata://rt/vector_basin/10/1/1" })).data).toEqual(new Uint8Array(0));
    }
    expect(empty.calls).toHaveLength(2);
  });

  test("a recorded tile is held as recorded", async () => {
    const t = new TileTelemetry();
    const rec = route({ "x-strata-source": "rt", "x-strata-recorded": "hit" });
    const p = makeEngineProtocol(t, () => "http://h", rec.fetchFn, { cache: new TileLru(), ready: async () => undefined });
    await p({ url: "strata://rt/naip/10/1/1" });
    await p({ url: "strata://rt/naip/10/1/1" });
    expect(t.view("rt").recorded).toBe(2);
    expect(rec.calls).toHaveLength(1);
  });

  test("a read waits for the server to empty its tiles after a change, and the wait is not in its time", async () => {
    const t = new TileTelemetry();
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    const { calls, fetchFn } = route();
    let now = 0;
    vi.spyOn(performance, "now").mockImplementation(() => now);
    const p = makeEngineProtocol(t, () => "http://h", fetchFn, { cache: new TileLru(), ready: () => gate });
    const out = p({ url: "strata://rt/naip/10/1/1" });
    await Promise.resolve();
    expect(calls).toHaveLength(0);
    now = 5000;
    release();
    await out;
    expect(calls).toHaveLength(1);
    expect(t.p50("rt")).toBe(0);
    vi.restoreAllMocks();
  });
});

describe("the Volume protocol and the cache", () => {
  const tileUrl = "pmtiles:///api/pmtiles/naip.pmtiles/12/840/1650";
  test("a tile read once is not read again; the archive's header and directory reads pass through untouched", async () => {
    const t = new TileTelemetry();
    let reads = 0;
    const inner = async () => (reads++, { data: new Uint8Array([7, 8]) });
    const p = timedVolumeProtocol(inner, t, { cache: new TileLru(), ready: async () => undefined, fallbackOn: () => false });
    await p({ url: "pmtiles:///api/pmtiles/naip.pmtiles" }, new AbortController());
    await p({ url: "pmtiles:///api/pmtiles/naip.pmtiles" }, new AbortController());
    expect(reads).toBe(2);
    await p({ url: tileUrl }, new AbortController());
    const again = await p({ url: tileUrl }, new AbortController());
    expect(reads).toBe(3);
    expect(new Uint8Array(again.data as ArrayBuffer)).toEqual(new Uint8Array([7, 8]));
    expect([t.count("volume"), t.cached("volume")]).toEqual([1, 1]);
  });

  test("the fallback setting and the epoch of the archive's URL are part of the key", async () => {
    let on = false;
    let reads = 0;
    const p = timedVolumeProtocol(async () => (reads++, { data: new Uint8Array(1) }), new TileTelemetry(), { cache: new TileLru(), ready: async () => undefined, fallbackOn: () => on });
    await p({ url: tileUrl }, new AbortController());
    on = true;
    await p({ url: tileUrl }, new AbortController());
    await p({ url: "pmtiles:///api/pmtiles/naip.pmtiles?ce=k3a/12/840/1650" }, new AbortController());
    expect(reads).toBe(3);
  });

  test("a read that fails is not held", async () => {
    const cache = new TileLru();
    let n = 0;
    const p = timedVolumeProtocol(async () => (++n === 1 ? Promise.reject(new Error("Bad response code: 404")) : { data: new Uint8Array(1) }), new TileTelemetry(), { cache, ready: async () => undefined, fallbackOn: () => false });
    await expect(p({ url: tileUrl }, new AbortController())).rejects.toThrow(/404/);
    await p({ url: tileUrl }, new AbortController());
    expect(cache.size).toBe(1);
  });
});

describe("a change of serving system", () => {
  function setup(opts: { evict?: (s: string) => Promise<unknown>; fallback?: boolean; waitMs?: number } = {}) {
    const cache = new TileLru();
    cache.set("a", tile(10));
    const t = new TileTelemetry();
    t.record({ requested: "rt", servedBy: "rt", fallback: null, ms: 30 });
    t.record({ requested: "dbsql", servedBy: "dbsql", fallback: null, ms: 90 });
    const evicted: string[] = [];
    let fb = opts.fallback ?? false;
    const s = makeServing({
      cache,
      telemetry: t,
      api: { evict: async (src: string) => (evicted.push(src), opts.evict ? opts.evict(src) : { ok: true, source: src, evicted: 0 }) } as never,
      fallback: () => fb,
      waitMs: opts.waitMs,
    });
    return { s, cache, t, evicted, setFallback: (v: boolean) => (fb = v) };
  }

  test("a new Tiles source empties the held tiles, starts the selected source's times again, and has the server empty its tiles for it", () => {
    const { s, cache, t, evicted } = setup();
    expect(s.select("rt")).toBe(true);
    expect(cache.size).toBe(0);
    expect(t.p50("rt")).toBeNull();
    // the other sources keep what they measured: the comparison of the engines is the page's record
    expect(t.p50("dbsql")).toBe(90);
    expect(evicted).toEqual(["rt"]);
  });

  test("the same source again is nothing", () => {
    const { s, cache, evicted } = setup();
    expect(s.select("volume")).toBe(false);
    expect(cache.size).toBe(1);
    expect(evicted).toEqual([]);
  });

  test("the fallback switch is part of the serving system: a change empties the tiles too, no change does not", () => {
    const { s, cache, evicted } = setup();
    s.select("dbsql");
    cache.set("b", tile(10));
    expect(s.setFallback(false)).toBe(false);
    expect(cache.size).toBe(1);
    expect(s.setFallback(true)).toBe(true);
    expect(cache.size).toBe(0);
    expect(evicted).toEqual(["dbsql", "dbsql"]);
  });

  test("a read after the change waits for the server; one that does not answer is waited for only so long, and a failure does not stop the map", async () => {
    vi.useFakeTimers();
    let done!: () => void;
    const slow = setup({ evict: () => new Promise((r) => (done = () => r({}))) });
    slow.s.select("rt");
    let ready = false;
    void slow.s.ready().then(() => (ready = true));
    await vi.advanceTimersByTimeAsync(10);
    expect(ready).toBe(false);
    done();
    await vi.advanceTimersByTimeAsync(10);
    expect(ready).toBe(true);

    const hung = setup({ evict: () => new Promise(() => undefined), waitMs: 500 });
    hung.s.select("rt");
    let hungReady = false;
    void hung.s.ready().then(() => (hungReady = true));
    await vi.advanceTimersByTimeAsync(499);
    expect(hungReady).toBe(false);
    await vi.advanceTimersByTimeAsync(2);
    expect(hungReady).toBe(true);

    const broken = setup({ evict: () => Promise.reject(new Error("down")) });
    broken.s.select("rt");
    await expect(broken.s.ready()).resolves.toBeUndefined();
    vi.useRealTimers();
  });

  test("nothing is pending before a change: the first tile does not wait", async () => {
    await expect(setup().s.ready()).resolves.toBeUndefined();
  });

  test("when the page opens the server empties its tiles for the source it starts on, since another visit may have filled them", () => {
    const { s, evicted } = setup();
    s.boot("volume");
    expect(evicted).toEqual(["volume"]);
  });
});

describe("Clear cache", () => {
  afterEach(() => clientCaches.reset());

  test("empties the held tiles and starts the page's times again", async () => {
    tileCache.set("x", tile(10));
    const { telemetry } = await import("../map/telemetry");
    telemetry.record({ requested: "rt", servedBy: "rt", fallback: null, ms: 12 });
    telemetry.record({ requested: "rt", servedBy: "rt", fallback: null, ms: 1, cache: "client" });
    const out = await clearAppCache({ api: { clear: async () => { throw new Error("no server"); } } });
    const lru = out.client.find((c) => c.name === "map.tile-lru");
    expect(lru?.cleared).toBe(1);
    expect(tileCache.size).toBe(0);
    expect(out.client.find((c) => c.name === "map.tile-timings")).toBeDefined();
    expect(telemetry.p50("rt")).toBeNull();
    expect(telemetry.cached("rt")).toBe(0);
  });

  test("both caches are registered where they are made", () => {
    expect(clientCaches.names()).toEqual(expect.arrayContaining(["map.tile-lru", "map.tile-timings"]));
    expect(new ClientCacheRegistry().names()).toEqual([]);
  });
});

describe("what the footer and the badge say", () => {
  test("a held tile is counted and said apart: the tiles of the source, and how many of them came from a cache", () => {
    const t = new TileTelemetry();
    for (let i = 0; i < 3; i++) t.record({ requested: "rt", servedBy: "rt", fallback: null, ms: 10 });
    for (let i = 0; i < 2; i++) t.record({ requested: "rt", servedBy: "rt", fallback: null, ms: 0, cache: i ? "server" : "client" });
    expect(countsText("rt", t.view("rt"))).toBe("5 Lakehouse RT · 2 from cache");
    expect(t.p50("rt")).toBe(10);
  });

  test("without a held tile the words are as they were", () => {
    const t = new TileTelemetry();
    t.record({ requested: "volume", servedBy: "volume", fallback: null, ms: 5 });
    expect(countsText("volume", t.view("volume"))).toBe("1 tiles");
  });
});

describe("the Volume reads the tiles from the network, not from the browser's HTTP cache", () => {
  /** A PMTiles v3 header with the tile data at `tileData`. */
  function header(tileData: number): ArrayBuffer {
    const b = new Uint8Array(127);
    b.set(new TextEncoder().encode("PMTiles"));
    b[7] = 3;
    new DataView(b.buffer).setBigUint64(56, BigInt(tileData), true);
    return b.buffer;
  }

  test("the tile data offset is read from the header, and anything else is not taken for one", () => {
    expect(tileDataOffsetOf(header(16384))).toBe(16384);
    expect(tileDataOffsetOf(new ArrayBuffer(200))).toBe(Number.POSITIVE_INFINITY);
    expect(tileDataOffsetOf(new ArrayBuffer(10))).toBe(Number.POSITIVE_INFINITY);
  });

  test("a read at or past the tile data asks past the HTTP cache; the header and the directories before it do not", async () => {
    const seen: { range: string; cache?: RequestCache }[] = [];
    const first = new Uint8Array(20000);
    first.set(new Uint8Array(header(16384)));
    vi.stubGlobal(
      "fetch",
      vi.fn(async (_url: string, init: RequestInit) => {
        const range = (init.headers as Headers).get("range") as string;
        seen.push({ range, cache: init.cache });
        const [a, b] = range.replace("bytes=", "").split("-").map(Number);
        return new Response(a === 0 ? first.slice(0, b + 1) : new Uint8Array(b - a + 1), { status: 206, headers: { "content-length": String(b - a + 1) } });
      }),
    );
    const src = new RetryingSource("/api/pmtiles/a.pmtiles");
    await src.getBytes(0, 16384);
    await src.getBytes(17000, 100);
    await src.getBytes(20000, 100);
    await src.getBytes(16384, 100);
    expect(seen.map((s) => [s.range, s.cache])).toEqual([
      ["bytes=0-16383", undefined],
      ["bytes=17000-17099", "reload"],
      ["bytes=20000-20099", "reload"],
      ["bytes=16384-16483", "reload"],
    ]);
    vi.unstubAllGlobals();
  });
});
