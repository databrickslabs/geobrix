import { afterEach, describe, expect, test, vi } from "vitest";
import { countsText } from "../map/EngineBadge";
import { makeEngineProtocol, retryingPmtiles, RetryingSource, timedVolumeProtocol, warmArchives } from "../map/pmtilesSource";
import { TileTelemetry } from "../map/telemetry";
import { classifyTile, mapTileView, PRIORITY_HEADER, priorityInit, priorityOf, priorityOfUrl, releaseTileView, setTileView, type CoveringMap, type TileView } from "../map/tilePriority";

const set = (...tiles: string[]) => new Set(tiles);
/** A map that covers a 3 x 2 block at z12 and one tile of z11 (a stand-in the map keeps). */
const COVERED = set("12/100/200", "12/101/200", "12/102/200", "12/100/201", "12/101/201", "12/102/201");

afterEach(() => {
  setTileView(null);
  vi.unstubAllGlobals();
});

describe("the priority of a tile", () => {
  test("a tile the map covers is in view; its neighbours at that zoom are near; every other tile is later", () => {
    expect(classifyTile(12, 101, 200, COVERED)).toBe("view");
    // one column or row past the block, edges and corners included
    for (const [x, y] of [[99, 200], [103, 201], [101, 199], [101, 202], [99, 199], [103, 202]]) expect(classifyTile(12, x, y, COVERED), `${x}/${y}`).toBe("near");
    // two past it, another zoom (the parent the map keeps as a stand-in, a child it keeps while zooming)
    for (const [z, x, y] of [[12, 98, 200], [12, 101, 203], [11, 50, 100], [13, 202, 400], [10, 25, 50]]) expect(classifyTile(z, x, y, COVERED), `${z}/${x}/${y}`).toBe("later");
  });

  test("a source the map does not know, or covers with nothing, is wanted at once", () => {
    expect(classifyTile(12, 1, 1, null)).toBe("view");
    expect(classifyTile(12, 1, 1, new Set())).toBe("view");
    setTileView(null);
    expect(priorityOf("naip", 3, 1, 1)).toBe("view");
    expect(priorityOfUrl("strata://rt/naip/3/1/1")).toBe("view");
  });

  test("the tile of an engine URL and of an archive URL are told apart from the view the page has", () => {
    const view: TileView = { wanted: (t) => (t === "vector_basin" ? COVERED : null) };
    setTileView(view);
    expect(priorityOfUrl("strata://dbsql/vector_basin/12/101/200?ce=k3a&fb=0")).toBe("view");
    expect(priorityOfUrl("pmtiles:///api/pmtiles/vector_basin.pmtiles/12/103/200")).toBe("near");
    expect(priorityOfUrl("pmtiles:///api/pmtiles/vector_basin.pmtiles/11/50/100")).toBe("later");
    // another source: not the map's, so wanted at once
    expect(priorityOfUrl("pmtiles:///api/pmtiles/change.pmtiles/9/3/3")).toBe("view");
    // a URL that is not a tile (an archive's TileJSON)
    expect(priorityOfUrl("pmtiles:///api/pmtiles/vector_basin.pmtiles")).toBe("view");
    releaseTileView(view);
    expect(priorityOfUrl("pmtiles:///api/pmtiles/vector_basin.pmtiles/11/50/100")).toBe("view");
  });

  test("a map that has taken the place of another is not cleared by it going", () => {
    const old: TileView = { wanted: () => COVERED };
    const next: TileView = { wanted: () => set("5/1/1") };
    setTileView(old);
    setTileView(next);
    releaseTileView(old);
    expect(priorityOf("x", 5, 1, 1)).toBe("view");
    expect(priorityOf("x", 12, 100, 200)).toBe("later");
  });

  test("what a request adds: nothing for the view, the header and the browser's hint for the rest", () => {
    expect(priorityInit("view")).toEqual({ headers: {} });
    expect(priorityInit("near")).toEqual({ headers: { [PRIORITY_HEADER]: "near" }, priority: "auto" });
    expect(priorityInit("later")).toEqual({ headers: { [PRIORITY_HEADER]: "later" }, priority: "low" });
  });
});

describe("the tiles a map covers", () => {
  function fakeMap() {
    const calls: unknown[] = [];
    let zoom = 12;
    const map: CoveringMap = {
      getSource: (id) => (id === "naip" ? { tileSize: 256, minzoom: 12, maxzoom: 17, roundZoom: true } : id === "vector_basin" ? { minzoom: 5, maxzoom: 15 } : undefined),
      coveringTiles: (o) => (calls.push(o), [{ canonical: { z: Math.floor(zoom), x: 7, y: 9 } }, { canonical: { z: Math.floor(zoom), x: 8, y: 9 } }]),
      getCenter: () => ({ lng: -103, lat: 32 }),
      getZoom: () => zoom,
      getPitch: () => 0,
      getBearing: () => 0,
      getCanvas: () => ({ width: 800, height: 600 }),
    };
    return { map, calls, zoomTo: (z: number) => (zoom = z) };
  }

  test("are asked of the map with the source's own zoom rules, once for a camera, again when it moves", () => {
    const { map, calls, zoomTo } = fakeMap();
    const v = mapTileView(map);
    expect([...(v.wanted("naip") as Set<string>)]).toEqual(["12/7/9", "12/8/9"]);
    v.wanted("naip");
    v.wanted("naip");
    expect(calls).toEqual([{ tileSize: 256, minzoom: 12, maxzoom: 17, roundZoom: true }]);
    zoomTo(13);
    expect([...(v.wanted("naip") as Set<string>)]).toEqual(["13/7/9", "13/8/9"]);
    expect(calls).toHaveLength(2);
    // a vector source has the 512 px tile of MapLibre's default
    v.wanted("vector_basin");
    expect(calls[2]).toEqual({ tileSize: 512, minzoom: 5, maxzoom: 15, roundZoom: undefined });
  });

  test("a source the map does not have is null, and so is one it cannot say anything of", () => {
    expect(mapTileView(fakeMap().map).wanted("elsewhere")).toBeNull();
    const { map } = fakeMap();
    map.coveringTiles = () => {
      throw new Error("the map is being taken down");
    };
    expect(mapTileView(map).wanted("naip")).toBeNull();
    setTileView(mapTileView(map));
    expect(priorityOfUrl("strata://rt/naip/14/1/1")).toBe("view");
  });
});

describe("the request of an engine tile", () => {
  const ok = () => new Response(new Uint8Array([1]), { status: 200, headers: { "x-strata-source": "dbsql" } });
  const run = async (url: string) => {
    const seen: { url: string; init?: RequestInit }[] = [];
    const fake = (async (u: string, init?: RequestInit) => (seen.push({ url: u, init }), ok())) as unknown as typeof fetch;
    await makeEngineProtocol(new TileTelemetry(), () => "http://h", fake)({ url });
    return seen[0];
  };

  test("says nothing for a tile in view, so the request is the one it always was", async () => {
    setTileView({ wanted: () => COVERED });
    const seen = await run("strata://dbsql/vector_basin/12/101/200");
    expect(seen.init?.headers).toBeUndefined();
    expect(seen.init?.priority).toBeUndefined();
  });

  test("names the priority of a tile that is not, and keeps the fallback header beside it", async () => {
    setTileView({ wanted: () => COVERED });
    const near = await run("strata://dbsql/vector_basin/12/103/200");
    expect(near.init?.headers).toEqual({ [PRIORITY_HEADER]: "near" });
    expect((near.init as { priority?: string }).priority).toBe("auto");
    const later = await run("strata://dbsql/vector_basin/11/50/100?fb=0");
    expect(later.init?.headers).toEqual({ "x-strata-fallback": "off", [PRIORITY_HEADER]: "later" });
    expect((later.init as { priority?: string }).priority).toBe("low");
  });
});

describe("the range reads of an archive", () => {
  const range = () => new Response(new Uint8Array([1, 2, 3]), { status: 206, headers: { "Content-Range": "bytes 0-2/10", "Content-Length": "3" } });
  const headersOf = (f: ReturnType<typeof vi.fn>, call: number) => new Headers((f.mock.calls[call][1] as RequestInit).headers);

  test("carry the priority of the tile they are for, and only theirs", async () => {
    const f = vi.fn().mockImplementation(async () => range());
    vi.stubGlobal("fetch", f);
    setTileView({ wanted: () => COVERED });
    const handler = vi.fn(async (_p: { url: string }, abort: AbortController) => {
      // what the reader does for a tile: its range read, handed the tile's signal
      await src.getBytes(10, 3, abort.signal);
      return { data: new Uint8Array() };
    });
    const src = new RetryingSource("/api/pmtiles/vector_basin.pmtiles");
    const pm = { tiles: new Map([["/api/pmtiles/vector_basin.pmtiles", {}]]), add: () => undefined };
    const wrapped = retryingPmtiles(pm as never, handler);
    await wrapped({ url: "pmtiles:///api/pmtiles/vector_basin.pmtiles/11/50/100" }, new AbortController());
    await wrapped({ url: "pmtiles:///api/pmtiles/vector_basin.pmtiles/12/101/200" }, new AbortController());
    // a read with no tile (the header, a directory)
    await src.getBytes(0, 3);
    expect(headersOf(f, 0).get(PRIORITY_HEADER)).toBe("later");
    expect(headersOf(f, 1).get(PRIORITY_HEADER)).toBeNull();
    expect(headersOf(f, 2).get(PRIORITY_HEADER)).toBeNull();
    expect(headersOf(f, 0).get("range")).toBe("bytes=10-12");
  });
});

describe("what the badge says of the tiles", () => {
  const sample = { requested: "dbsql" as const, servedBy: "dbsql", fallback: null, ms: 40 };

  test("counts the tiles of the view apart from the ones around it, and says so once there are some", () => {
    const t = new TileTelemetry();
    t.record({ ...sample });
    t.record({ ...sample, priority: "view" });
    expect(countsText("dbsql", t.view("dbsql"))).toBe("2 DBSQL");
    t.record({ ...sample, priority: "near" });
    t.record({ ...sample, priority: "later" });
    t.record({ ...sample, priority: "later" });
    expect(t.view("dbsql")).toMatchObject({ asked: 5, inView: 2, around: 3 });
    expect(countsText("dbsql", t.view("dbsql"))).toBe("5 DBSQL · 2 in view, 3 around");
    t.resetCounts();
    expect(t.view("dbsql")).toMatchObject({ inView: 0, around: 0 });
  });

  test("the engine protocol and the Volume's both record the priority the tile was asked with", async () => {
    setTileView({ wanted: () => COVERED });
    const t = new TileTelemetry();
    const fake = (async () => new Response(new Uint8Array([1]), { status: 200, headers: { "x-strata-source": "dbsql" } })) as unknown as typeof fetch;
    const engine = makeEngineProtocol(t, () => "http://h", fake);
    await engine({ url: "strata://dbsql/vector_basin/12/101/200" });
    await engine({ url: "strata://dbsql/vector_basin/11/50/100" });
    expect(t.view("dbsql")).toMatchObject({ asked: 2, inView: 1, around: 1 });
    const volume = timedVolumeProtocol(async () => ({ data: new Uint8Array() }), t);
    await volume({ url: "pmtiles:///api/pmtiles/vector_basin.pmtiles/12/101/200" }, new AbortController());
    await volume({ url: "pmtiles:///api/pmtiles/vector_basin.pmtiles/9/1/1" }, new AbortController());
    // the archive's own description is not a tile
    await volume({ url: "pmtiles:///api/pmtiles/vector_basin.pmtiles" }, new AbortController());
    expect(t.view("volume")).toMatchObject({ asked: 2, inView: 1, around: 1 });
  });
});

describe("the first tile of an archive", () => {
  /** An archive of 40000 bytes whose byte at i is i % 251; every range read is counted. */
  function archiveFetch() {
    const calls: string[] = [];
    const f = vi.fn(async (_url: string, init?: RequestInit) => {
      const range = new Headers(init?.headers).get("range") ?? "";
      calls.push(range);
      const [a, b] = range.replace("bytes=", "").split("-").map(Number);
      const body = Uint8Array.from({ length: Math.min(b, 39999) - a + 1 }, (_, i) => (a + i) % 251);
      // the first bytes of a PMTiles archive: the magic number and the spec version 3 (the rest of the header is zeros: an archive with no tiles)
      if (a === 0) body.fill(0, 0, 128).set([0x50, 0x4d, 0, 0, 0, 0, 0, 3, 127, 0, 0, 0, 0, 0, 0, 0, 1]);
      return new Response(body, { status: 206, headers: { "Content-Range": `bytes ${a}-${a + body.length - 1}/40000`, "Content-Length": String(body.length), ETag: '"v1"' } });
    });
    return { f, calls };
  }

  test("a read inside the header read is answered from it, not by the Volume again", async () => {
    const { f, calls } = archiveFetch();
    vi.stubGlobal("fetch", f);
    const src = new RetryingSource("/api/pmtiles/vector_basin.pmtiles");
    const head = await src.getBytes(0, 16384);
    // the leaf directory the reader asks for next lies inside the first 16 KB
    const leaf = await src.getBytes(840, 8210);
    expect(calls).toEqual(["bytes=0-16383"]);
    expect([...new Uint8Array(leaf.data).slice(0, 3)]).toEqual([840 % 251, 841 % 251, 842 % 251]);
    expect(leaf.etag).toBe(head.etag);
    // one that reaches past it, and the tile data, are reads of the Volume
    await src.getBytes(10000, 9000);
    await src.getBytes(30000, 100);
    expect(calls).toEqual(["bytes=0-16383", "bytes=10000-18999", "bytes=30000-30099"]);
  });

  test("an archive that was republished (another ETag) is read again", async () => {
    const { f, calls } = archiveFetch();
    vi.stubGlobal("fetch", f);
    const src = new RetryingSource("/api/pmtiles/vector_basin.pmtiles");
    await src.getBytes(0, 16384);
    // the reader's own check of the validator is what refuses the old bytes: it is the Volume that was asked
    await expect(src.getBytes(840, 100, undefined, '"v2"')).rejects.toThrow(/non-matching ETag/);
    expect(calls).toHaveLength(2);
  });

  test("warming opens every archive of the catalog and reads its header, and a failure of one is not the others'", async () => {
    const { f, calls } = archiveFetch();
    vi.stubGlobal("fetch", f);
    const opened = new Map<string, unknown>();
    const pm = { tiles: opened, add: (p: { source: { getKey(): string } }) => opened.set(p.source.getKey(), p) };
    const n = await warmArchives(["vector_basin", "naip"], pm as never, "");
    expect(n).toBe(2);
    expect(calls).toEqual(["bytes=0-16383", "bytes=0-16383"]);
    expect([...opened.keys()]).toEqual(["/api/pmtiles/vector_basin.pmtiles", "/api/pmtiles/naip.pmtiles"]);
    // asked again, nothing is read
    await warmArchives(["vector_basin"], pm as never, "");
    expect(calls).toHaveLength(2);
    f.mockRejectedValue(new TypeError("network"));
    expect(await warmArchives(["slope"], pm as never, "")).toBe(0);
  });
});
