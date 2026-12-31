import { readFileSync } from "node:fs";
import path from "node:path";
import { describe, expect, test } from "vitest";
import { batching } from "../tiles/batcher";
import { readTileTargets, tileTargets } from "../tiles/catalog";
import { LakebaseTileReader } from "../tiles/lakebaseTiles";
import { StatementEngine } from "../tiles/engines";
import { TILESET_TYPES } from "../routes/strata";
import type { EngineTile } from "../tiles/types";
import { Binary, Table, tableToIPC, vectorFromArray, makeVector } from "apache-arrow";

const APP = path.resolve(__dirname, "../..");
const CATALOG = path.join(APP, "config/tile_catalog.json");
const RASTER_PY = readFileSync(path.resolve(APP, "../../notebooks/strata/lakeflow/tiles/_raster.py"), "utf8");

/** The tile tables the lakeflow view `tiles` reads, and the tile type each gives, as the bundle's `_raster.py` says them. */
function viewTables(): Record<string, string> {
  const out: Record<string, string> = {};
  for (const m of /TABLE_OF_TYPE = \{([^}]*)\}/.exec(RASTER_PY)![1].matchAll(/"(\w+)": "(\w+)"/g)) out[m[2]] = m[1];
  out[/TERRAIN_TABLE = "(\w+)"/.exec(RASTER_PY)![1]] = "png";
  for (const m of /SCALE_TABLES = \{([\s\S]*?)\n\}/.exec(RASTER_PY)![1].matchAll(/"(\w+)": \("(\w+)"/g)) out[m[1]] = m[2];
  return out;
}

describe("the catalog the engines read from", () => {
  const targets = readTileTargets(CATALOG)!;
  const catalog = JSON.parse(readFileSync(CATALOG, "utf8")).tilesets as Record<string, { type: string; table: string }>;

  test("every tileset maps to a base table the view reads, with the type the view gives it", () => {
    const view = viewTables();
    expect(Object.keys(view).length).toBeGreaterThanOrEqual(9);
    expect(targets.size).toBe(Object.keys(catalog).length);
    for (const [name, t] of targets) {
      expect(view[t.table], `${name}: ${t.table} is not a table of the view`).toBeDefined();
      expect(t.type, `${name}: the view gives ${view[t.table]}`).toBe(view[t.table]);
    }
  });

  test("a time-keyed table is read by its DATE: the view's name for a slice is the tileset and the year, the series step is its token", () => {
    const years = [...targets].filter(([, t]) => t.timeCol);
    expect(years.map(([n]) => n)).toEqual([2012, 2014, 2016, 2018, 2020, 2022, 2024].map((y) => `naip_lease_a_${y}`));
    for (const [name, t] of years) {
      expect(`${t.tileset}_${t.token}`).toBe(name);
      expect(t.time).toBe(`${t.token}-01-01`);
    }
    expect(new Set(years.map(([, t]) => t.timeCol))).toEqual(new Set(["vintage"]));
    expect(RASTER_PY).toContain('"scale_tiles_timelapse": ("webp", None, "vintage")');
  });

  test("a slice's time is a whole number or an ISO date; a date that is none, or a token that is no token, leaves the tileset out", () => {
    const ok = { type: "webp", table: "t", tileset: "s", time_col: "vintage" };
    const t = tileTargets({ tilesets: { a: { ...ok, time: "2018-01-01", token: "2018" }, b: { ...ok, time: 2018 }, c: { ...ok, time: "2018-13-45x" }, d: { ...ok, time: "2018-01-01", token: "../x" } } });
    expect([...t.keys()]).toEqual(["a", "b"]);
    expect(t.get("a")).toMatchObject({ timeCol: "vintage", time: "2018-01-01", token: "2018" });
  });

  test("a tileset that is a path component in the series folder must be a plain lower-case name", () => {
    const ok = { type: "webp", table: "t", time_col: "vintage", time: "2018-01-01", token: "2018" };
    const t = tileTargets({ tilesets: { a: { ...ok, tileset: "naip_lease_a" }, b: { ...ok, tileset: "../etc" }, c: { ...ok, tileset: "A/b" }, d: { ...ok, tileset: "x.y" } } });
    expect([...t.keys()]).toEqual(["a"]);
  });

  test("the server's type of every tileset is the catalog's, so a row added to one is not forgotten in the other", () => {
    for (const [name, t] of targets) expect(TILESET_TYPES[name], name).toBe(t.type);
  });

  test("a row that is not usable is left out, so that tileset reads through the view; a missing file is null", () => {
    const t = tileTargets({ tilesets: { a: { type: "mvt", table: "tiles_mvt" }, b: { type: "nope", table: "x" }, c: { type: "png", table: "x; drop" }, d: { type: "webp", table: "t", tileset: "s", time_col: "year", time: "2024" } } });
    expect([...t.keys()]).toEqual(["a"]);
    expect(readTileTargets("/no/such/file.json")).toBeNull();
  });
});

describe("a tile read from its base table", () => {
  const targets = readTileTargets(CATALOG)!;
  const cfg = (answer?: unknown) => ({
    host: "https://example.invalid/",
    warehouseId: "wh1",
    table: "cat.strata.tiles",
    target: (t: string) => targets.get(t),
    authHeaders: async () => new Headers(),
    fetch: (async () => new Response(JSON.stringify({ statement_id: "s", status: { state: "SUCCEEDED" }, result: answer }))) as unknown as typeof fetch,
    pollMs: [1],
  });
  const signal = () => new AbortController().signal;
  type Req = { statement: string; parameters: { name: string; value: string; type: string }[] };

  test("selects the bytes only, from the table of the tileset, with every value bound", () => {
    const e = new StatementEngine(cfg());
    const one = e.request("vector_basin", 77n) as Req;
    expect(one.statement).toBe("SELECT tile FROM cat.strata.tiles_mvt WHERE tile_id = :tile_id AND tileset = :tileset");
    expect(one.parameters).toEqual([{ name: "tile_id", value: "77", type: "BIGINT" }, { name: "tileset", value: "vector_basin", type: "STRING" }]);
    const many = e.batchRequest("slope", [1n, 2n]) as Req;
    expect(many.statement).toBe("SELECT tile_id, tile FROM cat.strata.tiles_png WHERE tileset = :tileset AND tile_id IN (:t0, :t1)");
    expect((e.presenceRequest("terrain_aoi_s") as Req).statement).toBe("SELECT 1 AS present FROM cat.strata.scale_tiles_terrain WHERE tileset = :tileset LIMIT 1");
    for (const r of [one, many]) expect(r.statement).not.toContain("tile_type");
  });

  test("a year of the timelapse is the table's tileset with its DATE as a parameter", () => {
    const e = new StatementEngine(cfg());
    const r = e.batchRequest("naip_lease_a_2018", [5n]) as Req;
    expect(r.statement).toBe("SELECT tile_id, tile FROM cat.strata.scale_tiles_timelapse WHERE tileset = :tileset AND vintage = :time AND tile_id IN (:t0)");
    expect(r.parameters).toEqual([{ name: "tileset", value: "naip_lease_a", type: "STRING" }, { name: "time", value: "2018-01-01", type: "DATE" }, { name: "t0", value: "5", type: "BIGINT" }]);
    expect((e.presenceRequest("naip_lease_a_2018") as Req).statement).toContain("AND vintage = :time LIMIT 1");
  });

  test("a tileset the catalog does not name is read through the view, with its type column, as before", () => {
    const e = new StatementEngine(cfg());
    expect((e.request("unknown_set", 1n) as Req).statement).toBe("SELECT tile, tile_type FROM cat.strata.tiles WHERE tile_id = :tile_id AND tileset = :tileset");
    expect((e.batchRequest("unknown_set", [1n]) as Req).statement).toContain("SELECT tile_id, tile, tile_type FROM cat.strata.tiles WHERE");
  });

  test("the type of a tile is the catalog's, whatever the answer carries", async () => {
    const arrow = Buffer.from(tableToIPC(new Table({ tile: vectorFromArray([new Uint8Array([1, 2])], new Binary()) }), "stream")).toString("base64");
    const one = await new StatementEngine({ ...cfg({ attachment: arrow }), mode: "sync" }).getTile("slope", 1n, signal());
    expect(one?.type).toBe("png");
    const many = Buffer.from(tableToIPC(new Table({ tile_id: makeVector(BigInt64Array.from([3n])), tile: vectorFromArray([new Uint8Array([9])], new Binary()) }), "stream")).toString("base64");
    const rows = await new StatementEngine({ ...cfg({ attachment: many }), mode: "sync" }).getTiles("naip", [3n, 4n], signal());
    expect([...rows.keys()]).toEqual([3n]);
    expect((rows.get(3n) as EngineTile).type).toBe("webp");
    const json = await new StatementEngine(cfg({ data_array: [[Buffer.from([7]).toString("base64")]] })).getTile("contours", 1n, signal());
    expect(json?.type).toBe("mvt");
  });
});

describe("a table the app may not read yet", () => {
  test("is read through the view, once refused, and the tileset stays on the view", async () => {
    const targets = readTileTargets(CATALOG)!;
    const seen: string[] = [];
    const fetchFn = (async (_u: string, init?: RequestInit) => {
      const stmt = JSON.parse(String(init?.body)).statement as string;
      seen.push(stmt);
      if (stmt.includes("FROM cat.strata.scale_tiles_mvt")) return new Response(JSON.stringify({ statement_id: "s", status: { state: "FAILED", error: { error_code: "INSUFFICIENT_PERMISSIONS" } } }));
      return new Response(JSON.stringify({ statement_id: "s", status: { state: "SUCCEEDED" }, result: { data_array: [[Buffer.from([1]).toString("base64"), "mvt"]] } }));
    }) as unknown as typeof fetch;
    const e = new StatementEngine({ host: "https://x/", warehouseId: "w", table: "cat.strata.tiles", target: (t) => targets.get(t), authHeaders: async () => new Headers(), fetch: fetchFn, pollMs: [1] });
    const t = await e.getTile("change_aoi_s", 1n, new AbortController().signal);
    expect(t?.type).toBe("mvt");
    await e.getTile("change_aoi_s", 2n, new AbortController().signal);
    expect(seen.map((s) => (s.includes("scale_tiles_mvt") ? "table" : "view"))).toEqual(["table", "view", "view"]);
    // an error that is not a refusal is still an error
    const bad = new StatementEngine({ host: "https://x/", warehouseId: "w", table: "cat.strata.tiles", target: (t) => targets.get(t), authHeaders: async () => new Headers(), fetch: (async () => new Response(JSON.stringify({ statement_id: "s", status: { state: "FAILED", error: { error_code: "INTERNAL_ERROR" } } }))) as unknown as typeof fetch, pollMs: [1] });
    await expect(bad.getTile("change_aoi_s", 1n, new AbortController().signal)).rejects.toThrow("INTERNAL_ERROR");
  });
});

describe("tiles read from Lakebase", () => {
  const targets = readTileTargets(CATALOG)!;
  const reader = (rows: Record<string, unknown>[] = [], calls: { text: string; values: unknown[] }[] = [], fail?: { code: string }) =>
    new LakebaseTileReader({
      schema: "public",
      target: (t) => targets.get(t),
      pg: {
        query: async (text: string, values?: unknown[]) => {
          calls.push({ text, values: values ?? [] });
          if (fail) throw Object.assign(new Error("relation does not exist"), fail);
          return { rows };
        },
      },
    });

  test("one parameterised read for the ids of a tileset, from the synced copy of its table", () => {
    const st = reader().statement("slope", [3n, 2n ** 60n]);
    expect(st.text).toBe("SELECT tile_id, tile FROM public.tiles_png_sync WHERE tileset = $1 AND tile_id = ANY($2::bigint[])");
    expect(st.values).toEqual(["slope", ["3", (2n ** 60n).toString()]]);
    const year = reader().statement("naip_lease_a_2018", [5n]);
    expect(year.text).toBe("SELECT tile_id, tile FROM public.scale_tiles_timelapse_sync WHERE tileset = $1 AND vintage = $2 AND tile_id = ANY($3::bigint[])");
    expect(year.values).toEqual(["naip_lease_a", "2018-01-01", ["5"]]);
    expect(() => reader().statement("not_in_the_catalog", [1n])).toThrow("no table is known");
  });

  test("answers each id with its bytes and the catalog's type, and an id with no row is absent", async () => {
    const calls: { text: string; values: unknown[] }[] = [];
    const r = reader([{ tile_id: "5", tile: Buffer.from([1, 2]) }, { tile_id: 9n, tile: Buffer.from([3]) }], calls);
    const got = await r.getTiles("naip", [5n, 9n, 11n], new AbortController().signal);
    expect([...got.keys()]).toEqual([5n, 9n]);
    expect(got.get(5n)).toEqual({ tile: new Uint8Array([1, 2]), type: "webp" });
    expect(calls).toHaveLength(1);
    expect((await r.getTile("naip", 11n, new AbortController().signal)) ).toBeNull();
  });

  test("batched, the tiles of a view are one read, and a tileset that is not synced is not there", async () => {
    const calls: { text: string; values: unknown[] }[] = [];
    const e = batching(reader([{ tile_id: "1", tile: Buffer.from([1]) }, { tile_id: "2", tile: Buffer.from([2]) }], calls), { windowMs: 5 });
    const s = new AbortController().signal;
    const [a, b, c] = await Promise.all([e.getTile("slope", 1n, s), e.getTile("slope", 2n, s), e.getTile("slope", 3n, s)]);
    expect(calls).toHaveLength(1);
    expect(calls[0].values).toEqual(["slope", ["1", "2", "3"]]);
    expect([(a as EngineTile).tile[0], (b as EngineTile).tile[0], c]).toEqual([1, 2, null]);
    expect(await reader([], [], { code: "42P01" }).hasTileset("slope")).toBe(false);
    expect(await reader([{ present: 1 }]).hasTileset("slope")).toBe(true);
    expect(await reader().hasTileset("not_in_the_catalog")).toBe(false);
    await expect(reader([], [], { code: "XX000" }).hasTileset("slope")).rejects.toThrow();
  });
});
