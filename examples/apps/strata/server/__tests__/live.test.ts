import { mkdtempSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { tableFromIPC } from "apache-arrow";
import { describe, expect, test } from "vitest";
import { inlineSchema, makeLive, namedParameters, toArrow } from "../routes/live";
import type { SqlParam, SqlRunner } from "../sql/runner";

function runnerOf(rows: Record<string, unknown>[], fail?: string): SqlRunner & { calls: { sql: string; params: SqlParam[] }[] } {
  const calls: { sql: string; params: SqlParam[] }[] = [];
  return {
    calls,
    async run(sql, params) {
      calls.push({ sql, params });
      if (fail) throw new Error(fail);
      return { rows, columns: Object.keys(rows[0] ?? {}) };
    },
  };
}

const dir = mkdtempSync(path.join(os.tmpdir(), "strata-live-"));
writeFileSync(path.join(dir, "latest_readings.sql"), "-- c\nSELECT gauge_id, ts FROM IDENTIFIER(:strata_schema || '.gauges_latest')\n");
writeFileSync(path.join(dir, "payload_sample.sql"), "SELECT payload FROM IDENTIFIER(:strata_schema || '.telemetry_raw') LIMIT 5\n");
writeFileSync(path.join(dir, "registry.sql"), "SELECT 1");

describe("the schema goes into the statement as a checked name", () => {
  test("IDENTIFIER(:strata_schema || '.t') becomes catalog.schema.t", () => {
    expect(inlineSchema("SELECT * FROM IDENTIFIER(:strata_schema || '.gauges_latest')", "geo.strata")).toBe("SELECT * FROM geo.strata.gauges_latest");
  });
  test("a schema that is not a plain name is refused", () => {
    expect(() => inlineSchema("SELECT 1", "x; drop table y")).toThrow(/plain/);
  });
});

describe("named parameters", () => {
  test("the VARIANT path operator and a cast are not parameter markers", () => {
    expect(namedParameters("SELECT payload:value::double AS v, payload:site_name::string FROM IDENTIFIER(:strata_schema || '.t') WHERE x = :aoi_wkt")).toEqual(["strata_schema", "aoi_wkt"]);
  });
  test("a marker in a comment is not one", () => {
    expect(namedParameters("-- uses :nothing\nSELECT :a, :a, :b")).toEqual(["a", "b"]);
  });
  test("the real payload query needs only the schema", async () => {
    const real = path.resolve(__dirname, "../../config/queries");
    const rt = runnerOf([{ payload: "{}" }]);
    await makeLive({ dir: real, dbsql: rt }).query("payload_sample", { strata_schema: "geo.strata" });
    expect(rt.calls[0].params.map((p) => p.name)).toEqual([]);
    expect(rt.calls[0].sql).toContain("payload:value::double");
    expect(rt.calls[0].sql).toContain("geo.strata.telemetry_raw");
  });
  test("the real latest-readings query needs only the schema", async () => {
    const real = path.resolve(__dirname, "../../config/queries");
    const rt = runnerOf([{ gauge_id: "g" }]);
    await makeLive({ dir: real, rt }).query("latest_readings", { strata_schema: "geo.strata" });
    expect(rt.calls[0].sql).toContain("FROM geo.strata.gauges_latest");
  });
});

describe("a live query", () => {
  const typed = { strata_schema: { __sql_type: "STRING", value: "geo.strata" } };

  test("runs on RT when there is one, and reads the SQL file of the query", async () => {
    const rt = runnerOf([{ gauge_id: "g1", ts: "2026-12-12T00:00:00Z" }]);
    const dbsql = runnerOf([]);
    const out = await makeLive({ dir, rt, dbsql }).query("latest_readings", typed);
    expect(out.engine).toBe("rt");
    expect(out.rows).toHaveLength(1);
    expect(rt.calls[0].sql).toContain("geo.strata.gauges_latest");
    expect(rt.calls[0].sql).not.toContain("IDENTIFIER");
    expect(dbsql.calls).toHaveLength(0);
  });

  test("falls back to the SQL warehouse when RT refuses the query", async () => {
    const rt = runnerOf([], "UNSUPPORTED_FEATURE");
    const dbsql = runnerOf([{ gauge_id: "g2" }]);
    const out = await makeLive({ dir, rt, dbsql }).query("latest_readings", typed);
    expect(out.engine).toBe("dbsql");
    expect(out.rows).toEqual([{ gauge_id: "g2" }]);
  });

  test("the VARIANT query goes to the SQL warehouse first", async () => {
    const rt = runnerOf([]);
    const dbsql = runnerOf([{ payload: "{}" }]);
    const out = await makeLive({ dir, rt, dbsql }).query("payload_sample", typed);
    expect(out.engine).toBe("dbsql");
    expect(rt.calls).toHaveLength(0);
  });

  test("the answer is never kept: two calls are two statements", async () => {
    const rt = runnerOf([{ a: 1 }]);
    const live = makeLive({ dir, rt });
    await live.query("latest_readings", typed);
    await live.query("latest_readings", typed);
    expect(rt.calls).toHaveLength(2);
  });

  test("only the live queries run here: a name that is not one is a 404, whatever it looks like", async () => {
    const live = makeLive({ dir, rt: runnerOf([]) });
    for (const key of ["registry", "../registry", "..%2Fregistry", "latest_readings.sql", ""]) {
      await expect(live.query(key, typed), key).rejects.toMatchObject({ status: 404 });
    }
  });

  test("no engine at all is a 503", async () => {
    await expect(makeLive({ dir }).query("latest_readings", typed)).rejects.toMatchObject({ status: 503 });
  });

  test("the error of the last engine is the one reported when all fail", async () => {
    const live = makeLive({ dir, rt: runnerOf([], "rt down"), dbsql: runnerOf([], "dbsql down") });
    await expect(live.query("latest_readings", typed)).rejects.toThrow(/dbsql down/);
  });

  test("a parameter the SQL needs and the request lacks is a 400; extra ones are ignored", async () => {
    const live = makeLive({ dir, rt: runnerOf([{ a: 1 }]) });
    await expect(live.query("latest_readings", {})).rejects.toMatchObject({ status: 400 });
    await expect(live.query("latest_readings", { ...typed, junk: { __sql_type: "STRING", value: "x" } })).resolves.toBeTruthy();
  });

  test("plain values are accepted as well as the typed ones", async () => {
    const rt = runnerOf([{ a: 1 }]);
    await makeLive({ dir, rt }).query("latest_readings", { strata_schema: "geo.strata" });
    expect(rt.calls[0].sql).toContain("geo.strata.gauges_latest");
  });
});

describe("the answer is Arrow, as the analytics route sends it", () => {
  test("rows round trip, with numbers, text and null", () => {
    const ipc = toArrow([{ gauge_id: "g1", value: 4.5, trend: null }, { gauge_id: "g2", value: 6, trend: "rising" }]);
    const t = tableFromIPC(ipc);
    expect(t.numRows).toBe(2);
    expect(t.schema.fields.map((f) => f.name)).toEqual(["gauge_id", "value", "trend"]);
    expect(t.getChildAt(1)?.get(0)).toBe(4.5);
  });
  test("no rows is an empty table", () => {
    expect(tableFromIPC(toArrow([])).numRows).toBe(0);
  });
});
