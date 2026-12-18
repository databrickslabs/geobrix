// A change of serving system (the footer's Tiles source or the fallback switch) has the server empty the tiles it holds for the source now selected, so the first tiles
// after the change are read from it. The headers and directories of the Volume's archives are kept: they are how PMTiles reads.
import type { Server } from "node:http";
import type { AddressInfo } from "node:net";
import express from "express";
import { afterEach, beforeEach, describe, expect, test } from "vitest";
import { appCaches } from "../cache/registry";
import { registerServingRoute, makeTilesRoute, SERVING_EVICT_PATH } from "../routes/tiles";
import { PmtilesVolume } from "../tiles/pmtilesVolume";
import { CachedSource, etagOf, type VersionedSource } from "../tiles/rangeCache";
import type { TileEngine, TilesetInfo, TileVolume } from "../tiles/types";

const INFO: TilesetInfo = { tileset: "vector_basin", type: "mvt", minzoom: 5, maxzoom: 12, bounds: [-105, 30, -102, 33], center: [-103.6, 31.9, 7] };
beforeEach(() => appCaches.reset());

function countingVolume(): TileVolume & { reads: number; drops: number } {
  const v = {
    reads: 0,
    drops: 0,
    info: async () => INFO,
    getTile: async () => {
      v.reads++;
      return new Uint8Array([9, 9, 9]);
    },
    dropTiles: () => {
      v.drops++;
      return 4;
    },
  };
  return v;
}
function countingEngine(): TileEngine & { calls: number } {
  const e = {
    calls: 0,
    getTile: async () => {
      e.calls++;
      return new Uint8Array([1, 2, 3]);
    },
  };
  return e;
}

describe("evicting what a source holds", () => {
  test("an engine's next tile is read from the engine, and says so: a miss, not a hit", async () => {
    const engine = countingEngine();
    const route = makeTilesRoute({ engines: { rt: engine, dbsql: engine }, volume: countingVolume() });
    await route.get("rt", "vector_basin", 10, 1, 1);
    expect((await route.get("rt", "vector_basin", 10, 1, 1)).headers["x-strata-cache"]).toBe("hit");
    expect(engine.calls).toBe(1);
    expect(route.evict("rt")).toBe(1);
    const after = await route.get("rt", "vector_basin", 10, 1, 1);
    expect(after.headers["x-strata-cache"]).toBe("miss");
    expect(engine.calls).toBe(2);
  });

  test("it empties the source selected and no other: the engines' tiles are kept apart", async () => {
    const engine = countingEngine();
    const route = makeTilesRoute({ engines: { rt: engine, dbsql: engine }, volume: countingVolume() });
    await route.get("rt", "vector_basin", 10, 1, 1);
    await route.get("dbsql", "vector_basin", 10, 1, 1);
    route.evict("rt");
    expect((await route.get("dbsql", "vector_basin", 10, 1, 1)).headers["x-strata-cache"]).toBe("hit");
  });

  test("the Volume's tile LRU goes and so do the tile bytes of its reader, which keeps its headers and directories", async () => {
    const volume = countingVolume();
    const route = makeTilesRoute({ volume });
    await route.get("volume", "vector_basin", 10, 1, 1);
    expect((await route.get("volume", "vector_basin", 10, 1, 1)).headers["x-strata-cache"]).toBe("hit");
    expect(route.evict("volume")).toBe(1 + 4);
    expect(volume.drops).toBe(1);
    expect((await route.get("volume", "vector_basin", 10, 1, 1)).headers["x-strata-cache"]).toBe("miss");
    expect(volume.reads).toBe(2);
  });

  test("an engine's eviction does not touch the Volume's reader", async () => {
    const volume = countingVolume();
    makeTilesRoute({ engines: { rt: countingEngine() }, volume }).evict("rt");
    expect(volume.drops).toBe(0);
  });

  test("a source that is not one is nothing, and a second eviction finds nothing to drop", async () => {
    const route = makeTilesRoute({ volume: countingVolume() });
    expect(route.evict("nope")).toBeNull();
    expect(route.evict("rt")).toBe(0);
  });

  test("what an eviction leaves for the stats: a hit is never counted as a read, and a read after the eviction is", async () => {
    const engine = countingEngine();
    const route = makeTilesRoute({ engines: { rt: engine }, volume: countingVolume() });
    await route.get("rt", "vector_basin", 10, 1, 1);
    await route.get("rt", "vector_basin", 10, 1, 1);
    expect(route.stats().rt.n).toBe(1);
    route.evict("rt");
    await route.get("rt", "vector_basin", 10, 1, 1);
    expect(route.stats().rt.n).toBe(2);
  });
});

/** An archive in memory: a PMTiles v3 header with the tile data at 100, a directory before it, and tiles after. */
function archive(): { reads: number[]; src: VersionedSource } {
  const bytes = new Uint8Array(400);
  bytes.set(new TextEncoder().encode("PMTiles"));
  bytes[7] = 3;
  new DataView(bytes.buffer).setBigUint64(56, 100n, true);
  const a: { reads: number[]; src: VersionedSource } = {
    reads: [],
    src: {
      getKey: () => "mem",
      version: async () => ({ etag: etagOf("v1", bytes.length), total: bytes.length }),
      getBytes: async (offset: number, length: number) => {
        a.reads.push(offset);
        return { data: bytes.slice(offset, offset + length).buffer };
      },
    },
  };
  return a;
}

describe("the Volume's range cache", () => {
  test("dropping tiles keeps the header and the directories (before the tile data) and drops the tiles (from it)", async () => {
    const a = archive();
    const c = new CachedSource(a.src, { ttlMs: 600_000 });
    await c.getBytes(0, 127); // the header, and the root directory inside the first read
    await c.getBytes(64, 30); // a directory
    await c.getBytes(100, 50); // a tile
    await c.getBytes(200, 50); // a tile
    expect(a.reads).toEqual([0, 64, 100, 200]);
    expect(c.dropTiles()).toBe(2);
    await c.getBytes(0, 127);
    await c.getBytes(64, 30);
    expect(a.reads).toEqual([0, 64, 100, 200]);
    await c.getBytes(100, 50);
    expect(a.reads).toEqual([0, 64, 100, 200, 100]);
  });

  test("before a header has been read nothing says where the tiles begin, so every range goes", async () => {
    const a = archive();
    const c = new CachedSource(a.src, { ttlMs: 600_000 });
    await c.getBytes(150, 10);
    expect(c.dropTiles()).toBe(1);
  });

  test("the volume drops the tiles of every archive it opened", async () => {
    const a = archive();
    const vol = new PmtilesVolume(() => a.src);
    const one = vol.source("naip")!;
    await one.getBytes(0, 127);
    await one.getBytes(120, 10);
    expect(vol.dropTiles()).toBe(1);
    expect(vol.dropTiles()).toBe(0);
  });
});

describe("the route", () => {
  let server: Server | undefined;
  afterEach(async () => {
    await new Promise<void>((r) => (server ? server.close(() => r()) : r()));
    server = undefined;
  });

  test("POST /api/admin/serving/<source>/evict empties the tiles of that source and says how many; a source that is not one is 404", async () => {
    const engine = countingEngine();
    const route = makeTilesRoute({ engines: { rt: engine }, volume: countingVolume() });
    const app = express();
    registerServingRoute(app, route);
    server = app.listen(0);
    const url = `http://localhost:${(server.address() as AddressInfo).port}`;
    expect(SERVING_EVICT_PATH).toBe("/api/admin/serving/:source/evict");
    await route.get("rt", "vector_basin", 10, 1, 1);
    const res = await fetch(`${url}/api/admin/serving/rt/evict`, { method: "POST" });
    expect(res.status).toBe(200);
    expect(res.headers.get("cache-control")).toBe("no-store");
    expect(await res.json()).toEqual({ ok: true, source: "rt", evicted: 1 });
    expect((await route.get("rt", "vector_basin", 10, 1, 1)).headers["x-strata-cache"]).toBe("miss");
    expect((await fetch(`${url}/api/admin/serving/nope/evict`, { method: "POST" })).status).toBe(404);
    expect((await fetch(`${url}/api/admin/serving/rt/evict`)).status).toBe(404);
  });
});
