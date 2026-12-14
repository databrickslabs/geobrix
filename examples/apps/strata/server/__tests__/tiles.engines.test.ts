import { describe, expect, test } from "vitest";
import { makeTilesRoute, registerTilesRoutes } from "../routes/tiles";
import { LakebaseTileEngine, LAKEBASE_LAYERS, layersAt } from "../tiles/lakebaseEngine";
import { dropLayers, keepLayers, layerNames, overlayLayers } from "../tiles/mvt";
import type { TileEngine, TilesetInfo, TileVolume } from "../tiles/types";

const INFO: TilesetInfo = { tileset: "vector_basin", type: "mvt", minzoom: 5, maxzoom: 15, bounds: [-105, 30, -102, 33], center: [-103.6, 31.9, 7] };

/** A vector tile with the named layers: each is the protobuf field 3 (a layer) holding the name (field 1) and one byte of payload (field 15). */
function tileOf(...names: string[]): Uint8Array {
  const out: number[] = [];
  for (const n of names) {
    const name = [...new TextEncoder().encode(n)];
    const layer = [0x0a, name.length, ...name, 0x78, 0x02];
    out.push(0x1a, layer.length, ...layer);
  }
  return new Uint8Array(out);
}

function volumeOf(tile: Uint8Array | null): TileVolume & { calls: number } {
  const v: TileVolume & { calls: number } = {
    calls: 0,
    info: async () => INFO,
    getTile: async () => {
      v.calls += 1;
      return tile;
    },
  };
  return v;
}

function engineOf(tile: Uint8Array | null, extra: Partial<TileEngine> = {}): TileEngine & { calls: number; has: number } {
  const e: TileEngine & { calls: number; has: number } = {
    calls: 0,
    has: 0,
    getTile: async () => {
      e.calls += 1;
      return tile;
    },
    hasTileset: async () => {
      e.has += 1;
      return true;
    },
    ...extra,
  };
  return e;
}

describe("an engine that lacks a tileset", () => {
  test("is asked once for the tileset, then every tile of it goes to the Volume without a call", async () => {
    const engine = engineOf(null, { hasTileset: async () => false });
    const route = makeTilesRoute({ engine, volume: volumeOf(new Uint8Array([9])) });
    const first = await route.get("dbsql", "vector_basin", 10, 1, 1);
    expect(first.headers["x-strata-source"]).toBe("volume;fallback=missing");
    await route.get("dbsql", "vector_basin", 10, 1, 2);
    await route.get("dbsql", "vector_basin", 11, 3, 3);
    expect(engine.calls).toBe(1);
    expect(route.stats().dbsql.reasons).toEqual({ missing: 3 });
  });

  test("a tile a present tileset lacks is asked of the engine once", async () => {
    const engine = engineOf(null);
    const route = makeTilesRoute({ engine, volume: volumeOf(new Uint8Array([9])) });
    for (let i = 0; i < 3; i++) expect((await route.get("rt", "vector_basin", 10, 1, 1)).headers["x-strata-source"]).toBe("volume;fallback=missing");
    expect(engine.calls).toBe(1);
    expect(engine.has).toBe(1);
  });

  test("an empty tile is not a fallback in the stats", async () => {
    const route = makeTilesRoute({ engine: engineOf(null), volume: volumeOf(null) });
    const r = await route.get("rt", "vector_basin", 10, 1, 1);
    expect(r.status).toBe(204);
    expect(r.headers["x-strata-source"]).toBe("rt");
    expect(route.stats().rt.fallbacks).toBe(0);
  });
});

describe("the fallback off", () => {
  test("a slow engine is an error and the Volume is never read", async () => {
    const volume = volumeOf(new Uint8Array([9]));
    const slow = engineOf(null, { getTile: () => new Promise(() => undefined) });
    const route = makeTilesRoute({ engine: slow, volume, timeoutMs: 20 });
    const r = await route.get("rt", "vector_basin", 10, 1, 1, { fallback: false });
    expect(r.status).toBe(408);
    expect(r.headers["x-strata-source"]).toBe("rt;failed=timeout");
    expect(volume.calls).toBe(0);
    expect(route.stats().rt.fallbacks).toBe(0);
  });

  test("a tileset the engine lacks is an empty tile that says why; a tile it just has no row for is an empty tile", async () => {
    const volume = volumeOf(new Uint8Array([9]));
    const lacking = makeTilesRoute({ engine: engineOf(null, { hasTileset: async () => false }), volume });
    const a = await lacking.get("dbsql", "vector_basin", 10, 1, 1, { fallback: false });
    expect([a.status, a.headers["x-strata-source"]]).toEqual([204, "dbsql;failed=missing"]);
    const holding = makeTilesRoute({ engine: engineOf(null), volume });
    const b = await holding.get("dbsql", "vector_basin", 10, 1, 1, { fallback: false });
    expect([b.status, b.headers["x-strata-source"]]).toEqual([204, "dbsql"]);
    expect(volume.calls).toBe(0);
  });

  test("an engine tile is served as it is, and what the fallback completed is not kept for it", async () => {
    const engine = engineOf(new Uint8Array([1, 2]));
    const route = makeTilesRoute({ engine, volume: volumeOf(null) });
    expect((await route.get("rt", "vector_basin", 10, 1, 1, { fallback: false })).status).toBe(200);
    expect((await route.get("rt", "vector_basin", 10, 1, 1, { fallback: false })).headers["x-strata-cache"]).toBe("hit");
    expect((await route.get("rt", "vector_basin", 10, 1, 1)).headers["x-strata-cache"]).toBe("miss");
  });

  test("the Express route reads the header", async () => {
    const handlers: Record<string, (req: unknown, res: unknown) => Promise<void>> = {};
    const app = { get: (p: string, h: (req: unknown, res: unknown) => Promise<void>) => void (handlers[p] = h) };
    const volume = volumeOf(new Uint8Array([9]));
    registerTilesRoutes(app as never, makeTilesRoute({ engine: engineOf(null, { hasTileset: async () => false }), volume }), ["vector_basin"]);
    const sent: Record<string, string> = {};
    let status = 0;
    const res = { status: (s: number) => ((status = s), res), setHeader: (k: string, v: string) => ((sent[k] = v), res), end: () => undefined };
    const ask = (h?: string) => handlers["/api/tiles/:source/:tileset/:z/:x/:y"]({ get: (k: string) => (k === "x-strata-fallback" ? h : undefined), params: { source: "dbsql", tileset: "vector_basin", z: "10", x: "1", y: "1" } }, res);
    await ask("off");
    expect([status, sent["x-strata-source"]]).toEqual([204, "dbsql;failed=missing"]);
    await ask(undefined);
    expect(sent["x-strata-source"]).toBe("volume;fallback=missing");
  });
});

describe("an engine that makes some layers of a tile", () => {
  const made = (z: number) => (z >= 10 ? ["wells"] : null);
  const partial = () => engineOf(null, { makes: (_t, z) => made(z), getTile: async () => ({ tile: tileOf("wells"), type: "mvt", layers: ["wells"] }) });

  test("the tile is the Volume's tile with the engine's layers in place of its own", async () => {
    const route = makeTilesRoute({ engine: partial(), volume: volumeOf(tileOf("wells", "roads", "watersheds")) });
    const r = await route.get("lakebase", "vector_basin", 10, 1, 1);
    expect(r.headers["x-strata-source"]).toBe("lakebase;layers=wells");
    expect(layerNames(r.body).sort()).toEqual(["roads", "watersheds", "wells"]);
    expect(r.body.length).toBe(tileOf("wells", "roads", "watersheds").length);
  });

  test("with the fallback off the tile holds only what the engine made", async () => {
    const volume = volumeOf(tileOf("roads"));
    const r = await makeTilesRoute({ engine: partial(), volume }).get("lakebase", "vector_basin", 10, 1, 1, { fallback: false });
    expect(layerNames(r.body)).toEqual(["wells"]);
    expect(volume.calls).toBe(0);
  });

  test("a zoom it makes nothing at is the Volume's tile, with the reason, and with the fallback off an empty tile", async () => {
    const route = makeTilesRoute({ engine: partial(), volume: volumeOf(tileOf("roads")) });
    const low = await route.get("lakebase", "vector_basin", 8, 1, 1);
    expect(low.headers["x-strata-source"]).toBe("volume;fallback=unsupported");
    expect(layerNames(low.body)).toEqual(["roads"]);
    const off = await route.get("lakebase", "vector_basin", 8, 1, 1, { fallback: false });
    expect([off.status, off.headers["x-strata-source"]]).toEqual([204, "lakebase;failed=unsupported"]);
    expect(route.stats().lakebase.reasons).toEqual({ unsupported: 1 });
  });
});

describe("vector tile layers", () => {
  test("names, drop, keep and overlay work on the bytes", () => {
    const t = tileOf("wells", "roads", "watersheds");
    expect(layerNames(t)).toEqual(["wells", "roads", "watersheds"]);
    expect(layerNames(dropLayers(t, ["roads"]))).toEqual(["wells", "watersheds"]);
    expect(layerNames(keepLayers(t, ["roads"]))).toEqual(["roads"]);
    expect(layerNames(overlayLayers(t, tileOf("wells")))).toEqual(["roads", "watersheds", "wells"]);
    expect(layerNames(overlayLayers(null, tileOf("wells")))).toEqual(["wells"]);
    expect(() => layerNames(new Uint8Array([0x1a, 0x7f, 0x0a]))).toThrow("cut short");
  });
});

describe("the Lakebase tile engine", () => {
  const cfg = { schema: "public", wellsTable: "wells_sync", watershedsTable: "aoi_watersheds_sync" };

  test("makes the wells from z10 and the watersheds from z11, and nothing below", () => {
    expect(layersAt("vector_basin", 9)).toEqual([]);
    expect(layersAt("vector_basin", 10)).toEqual(["wells"]);
    expect(layersAt("vector_basin", 11)).toEqual(["wells", "watersheds"]);
    expect(layersAt("naip", 12)).toEqual([]);
    const e = new LakebaseTileEngine({ ...cfg, pg: null });
    expect(e.makes("vector_basin", 9)).toBeNull();
    expect(e.makes("naip", 12)).toBeNull();
    expect(Object.keys(LAKEBASE_LAYERS)).toEqual(["vector_basin"]);
  });

  test("the statement binds the address, filters on the index expression and carries the well id from z12", () => {
    const e = new LakebaseTileEngine({ ...cfg, pg: null });
    const s11 = e.statement("vector_basin", 11);
    expect(s11).toContain("ST_TileEnvelope($1, $2, $3)");
    expect(s11).toContain("ST_SetSRID(ST_GeomFromWKB(t.wkb), 4326) && ST_Transform(ST_TileEnvelope($1, $2, $3), 4326)");
    expect(s11).toContain("public.wells_sync");
    expect(s11).toContain("public.aoi_watersheds_sync");
    expect(s11).not.toContain("t.well_id");
    expect(e.statement("vector_basin", 12)).toContain("t.well_id");
    expect(e.statement("vector_basin", 10)).not.toContain("watersheds");
  });

  test("answers the layers' bytes end to end and names them", async () => {
    const calls: unknown[][] = [];
    const pg = { query: async (_t: string, v?: unknown[]) => (calls.push(v ?? []), { rows: [{ l0: Buffer.from(tileOf("wells")), l1: Buffer.from(tileOf("watersheds")) }] }) };
    const e = new LakebaseTileEngine({ ...cfg, pg });
    const r = (await e.getTile("vector_basin", 0n, new AbortController().signal, { z: 11, x: 3, y: 4 })) as { tile: Uint8Array; layers: string[]; type: string };
    expect(calls).toEqual([[11, 3, 4]]);
    expect(layerNames(r.tile)).toEqual(["wells", "watersheds"]);
    expect([r.layers, r.type]).toEqual([["wells", "watersheds"], "mvt"]);
    await expect(new LakebaseTileEngine({ ...cfg, pg: null }).getTile("vector_basin", 0n, new AbortController().signal, { z: 11, x: 3, y: 4 })).rejects.toThrow("not connected");
  });

  test("refuses a table name that is not a plain name", () => {
    expect(() => new LakebaseTileEngine({ ...cfg, wellsTable: "wells; drop table x", pg: null })).toThrow("not a plain name");
  });
});

describe("the catalog of tilesets", () => {
  test("the server's tilesets are the catalog's that have an archive, with the catalog's types", async () => {
    const { readFileSync } = await import("node:fs");
    const path = await import("node:path");
    const { TILESET_TYPES } = await import("../routes/strata");
    const cat = JSON.parse(readFileSync(path.resolve(__dirname, "../../config/tile_catalog.json"), "utf8")).tilesets as Record<string, { type: string; table: string; archive?: boolean }>;
    const served = Object.keys(cat).filter((k) => cat[k].archive !== false);
    expect(Object.keys(TILESET_TYPES).sort()).toEqual(served.sort());
    for (const k of served) expect(TILESET_TYPES[k], k).toBe(cat[k].type);
  });
});
