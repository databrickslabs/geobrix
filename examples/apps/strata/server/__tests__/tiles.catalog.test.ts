import { readFileSync } from "node:fs";
import path from "node:path";
import { describe, expect, test } from "vitest";
import { readTileTargets, tileTargets } from "../tiles/catalog";
import { StatementEngine } from "../tiles/engines";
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

  test("a time-keyed table is read by its year: the view's name for a slice is the tileset and the year", () => {
    const years = [...targets].filter(([, t]) => t.timeCol);
    expect(years.map(([n]) => n)).toEqual([2012, 2014, 2016, 2018, 2020, 2022, 2024].map((y) => `naip_lease_a_${y}`));
    for (const [name, t] of years) expect(`${t.tileset}_${t.time}`).toBe(name);
    expect(new Set(years.map(([, t]) => t.timeCol))).toEqual(new Set(["year"]));
    expect(RASTER_PY).toContain('"scale_tiles_timelapse": ("webp", None, "year")');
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

  test("a year of the timelapse is the table's tileset with its year as a parameter", () => {
    const e = new StatementEngine(cfg());
    const r = e.batchRequest("naip_lease_a_2018", [5n]) as Req;
    expect(r.statement).toBe("SELECT tile_id, tile FROM cat.strata.scale_tiles_timelapse WHERE tileset = :tileset AND year = :time AND tile_id IN (:t0)");
    expect(r.parameters).toEqual([{ name: "tileset", value: "naip_lease_a", type: "STRING" }, { name: "time", value: "2018", type: "INT" }, { name: "t0", value: "5", type: "BIGINT" }]);
    expect((e.presenceRequest("naip_lease_a_2018") as Req).statement).toContain("AND year = :time LIMIT 1");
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
