import express from "express";
import type { AddressInfo } from "node:net";
import { describe, expect, test } from "vitest";
import type { SqlParam, SqlRunner } from "../sql/runner";
import type { PgLike } from "../routes/lakebase";
import { CELL_ID, lakebaseCellReader, makeScreening, numbersOf, registerScreeningRoutes, sqlCellReader, type CellReader } from "../routes/screening";

const ROW = { cell_id: "c-2591_798", county: "Loving", state: "TX", classes_hit: 8, wells: 230, wells_active: 138, buildings: 1, storage_tanks: 163, pipeline_km: 101.4, roads_km: 67.6 };
const clock = (...ticks: number[]) => {
  let i = 0;
  return () => ticks[Math.min(i++, ticks.length - 1)];
};
const reader = (row: Record<string, unknown> | null = ROW): CellReader => async () => row;

describe("the cell id", () => {
  test.each(["c-2591_798", "c0_0", "c12_-3", "c-100000_-100000"])("%s is a cell id", (id) => expect(CELL_ID.test(id)).toBe(true));
  test.each(["", "c1_2'; DROP TABLE x; --", "c1_2 OR 1=1", "../c1_2", "c1_", "1_2", "c1_2\n", "c1234567_1", "C1_2", "c1_2/../../x"])("%j is not", (id) => expect(CELL_ID.test(id)).toBe(false));
});

describe("reading a cell", () => {
  test("answers with the engine, the cell, the row and the time measured here", async () => {
    const s = makeScreening({ readers: { rt: reader() }, now: clock(100, 100.34) });
    expect(await s.read({ engine: "rt", cell_id: "c-2591_798" })).toEqual({ engine: "rt", cell_id: "c-2591_798", ms: 0.3, row: ROW });
  });

  test("a measured time is told, not timed here, and so is a missing one; the note goes with it", async () => {
    const s = makeScreening({ readers: { dbsql: reader(), rt: reader(), lakebase: reader() }, measured: { ms: { dbsql: 535.3, rt: null }, note: "Recorded: from a laptop" }, now: clock(1, 900) });
    expect(await s.read({ engine: "dbsql", cell_id: "c1_1" })).toMatchObject({ ms: 535.3, note: "Recorded: from a laptop" });
    expect(await s.read({ engine: "rt", cell_id: "c1_1" })).toMatchObject({ ms: null });
    // An engine the recording says nothing of is timed.
    expect((await s.read({ engine: "lakebase", cell_id: "c1_1" })).ms).toBe(0);
  });

  test("a cell the table does not have is a row of null, not an error", async () => {
    const s = makeScreening({ readers: { dbsql: reader(null) } });
    expect((await s.read({ engine: "dbsql", cell_id: "c1_1" })).row).toBeNull();
  });

  test.each([undefined, "", "postgres", "RT", 7, null])("an engine of %j is refused before anything runs", async (engine) => {
    let ran = false;
    const s = makeScreening({ readers: { rt: async () => ((ran = true), ROW) } });
    await expect(s.read({ engine, cell_id: "c1_1" })).rejects.toMatchObject({ status: 400 });
    expect(ran).toBe(false);
  });

  test.each(["c1_1'; DROP TABLE scale_screening; --", "c1_1 OR 1=1", "../../etc/passwd", "", undefined, 5, "c1_1\u0000"])("a cell id of %j is refused before anything runs", async (cell_id) => {
    let ran = false;
    const s = makeScreening({ readers: { rt: async () => ((ran = true), ROW), dbsql: async () => ((ran = true), ROW), lakebase: async () => ((ran = true), ROW) } });
    for (const engine of ["dbsql", "rt", "lakebase"]) await expect(s.read({ engine, cell_id }, undefined)).rejects.toMatchObject({ status: 400 });
    expect(ran).toBe(false);
  });

  test("an engine that is not configured says so (503)", async () => {
    await expect(makeScreening({ readers: {} }).read({ engine: "lakebase", cell_id: "c1_1" })).rejects.toMatchObject({ status: 503 });
  });

  test("a failing engine is a 502 that names the engine; a missing synced table is a 503", async () => {
    const boom = makeScreening({ readers: { rt: async () => { throw new Error("warehouse stopped"); } } });
    await expect(boom.read({ engine: "rt", cell_id: "c1_1" })).rejects.toMatchObject({ status: 502, message: "rt: warehouse stopped" });
    const missing = makeScreening({ readers: { lakebase: async () => { throw Object.assign(new Error('relation "x" does not exist'), { code: "42P01" }); } } });
    await expect(missing.read({ engine: "lakebase", cell_id: "c1_1" })).rejects.toMatchObject({ status: 503 });
  });
});

describe("the readers", () => {
  test("a SQL reader binds the cell id as a parameter and names the table, never the id, in the text", async () => {
    const calls: { sql: string; params: SqlParam[] }[] = [];
    const runner: SqlRunner = { async run(sql, params) { calls.push({ sql, params }); return { rows: [ROW], columns: [] }; } };
    expect(await sqlCellReader(runner, "cat.sch")("c-2591_798")).toEqual(ROW);
    expect(calls[0].sql).toMatch(/FROM cat\.sch\.scale_screening WHERE cell_id = :cell_id$/);
    expect(calls[0].sql).not.toContain("2591");
    expect(calls[0].params).toEqual([{ name: "cell_id", value: "c-2591_798", type: "STRING" }]);
  });

  test("a schema that is not a plain name is refused when the reader is made", () => {
    expect(() => sqlCellReader({ run: async () => ({ rows: [], columns: [] }) }, "cat.sch; DROP")).toThrow(/not a plain name/);
    expect(() => lakebaseCellReader(null, "t; DROP")).toThrow(/not a plain table name/);
  });

  test("the Lakebase reader binds the id ($1) on the synced table, and says when there is no connection", async () => {
    const calls: { text: string; values: unknown[] }[] = [];
    const pg: PgLike = { async query(text, values = []) { calls.push({ text, values }); return { rows: [ROW] }; } };
    expect(await lakebaseCellReader(pg)("c-2591_798")).toEqual(ROW);
    expect(calls[0].text).toMatch(/FROM public\.scale_screening_sync WHERE cell_id = \$1$/);
    expect(calls[0].values).toEqual(["c-2591_798"]);
    await expect(lakebaseCellReader(null)("c1_1")).rejects.toMatchObject({ status: 503 });
  });
});

describe("POST /api/screening/read", () => {
  async function serve(s: ReturnType<typeof makeScreening>) {
    const app = express();
    app.use(express.json());
    registerScreeningRoutes(app, s);
    const server = await new Promise<import("node:http").Server>((r) => { const x = app.listen(0, () => r(x)); });
    const base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
    return { base, close: () => server.close() };
  }

  test("answers a read, and a bad request with 400 and a sentence", async () => {
    const { base, close } = await serve(makeScreening({ readers: { rt: reader() } }));
    try {
      const ok = await fetch(`${base}/api/screening/read`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ engine: "rt", cell_id: "c-2591_798" }) });
      expect(ok.status).toBe(200);
      expect(((await ok.json()) as { row: unknown }).row).toEqual(ROW);
      const bad = await fetch(`${base}/api/screening/read`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ engine: "rt", cell_id: "x" }) });
      expect(bad.status).toBe(400);
      expect(((await bad.json()) as { error: string }).error).toMatch(/cell id/);
      expect((await fetch(`${base}/api/screening/read`)).status).toBe(404);
    } finally {
      close();
    }
  });
});

describe("the three engines answer the same row with the same JSON types", () => {
  // What each driver returns for one cell: the warehouse and RT give the counts as numbers; the Postgres driver gives bigint and numeric columns as text.
  const asPg = { ...ROW, classes_hit: 8, wells: "230", wells_active: "138", buildings: "1", storage_tanks: "163" };
  const sqlRunner: SqlRunner = { run: async () => ({ rows: [ROW], columns: Object.keys(ROW) }) };
  const pg: PgLike = { query: async () => ({ rows: [asPg] }) };

  test("each column has one type whichever engine read it, and the values are equal", async () => {
    const rows = await Promise.all([
      sqlCellReader(sqlRunner, "geo.strata")("c-2591_798"),
      sqlCellReader(sqlRunner, "geo.strata")("c-2591_798"),
      lakebaseCellReader(pg)("c-2591_798"),
    ]);
    const types = rows.map((r) => Object.fromEntries(Object.entries(r as Record<string, unknown>).map(([k, v]) => [k, typeof v])));
    expect(types[2]).toEqual(types[0]);
    expect(rows[2]).toEqual(rows[0]);
    expect(JSON.stringify(rows[2])).not.toMatch(/"(wells|wells_active|buildings|storage_tanks)":"/);
  });

  test("a count too large for a number to hold exactly stays text, so no digit is lost; text columns are never turned into numbers", () => {
    expect(numbersOf({ cell_id: "c1_2", county: "123", wells: "9007199254740993", buildings: "12", pipeline_km: "1.5", roads_km: null })).toEqual({
      cell_id: "c1_2",
      county: "123",
      wells: "9007199254740993",
      buildings: 12,
      pipeline_km: 1.5,
      roads_km: null,
    });
  });
});
