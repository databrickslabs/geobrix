import { mkdtempSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { tableFromIPC } from "apache-arrow";
import { describe, expect, test } from "vitest";
import express from "express";
import { inlineSchema, makeLive, namedParameters, parseEngine, registerLiveRoutes, toArrow } from "../routes/live";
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
writeFileSync(path.join(dir, "gauges_latest_dots.sql"), "SELECT gauge_id FROM IDENTIFIER(:strata_schema || '.gauges_latest')");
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
    await makeLive({ dir: real, schema: "geo.strata", dbsql: rt }).query("payload_sample", {});
    expect(rt.calls[0].params.map((p) => p.name)).toEqual([]);
    expect(rt.calls[0].sql).toContain("payload:value::double");
    expect(rt.calls[0].sql).toContain("geo.strata.telemetry_raw");
  });
  test("the real latest-readings query reads telemetry_raw alone (no gauges_latest, so the dots do not depend on it), and needs only the schema", async () => {
    const real = path.resolve(__dirname, "../../config/queries");
    const rt = runnerOf([{ gauge_id: "g" }]);
    await makeLive({ dir: real, schema: "geo.strata", dbsql: rt }).query("latest_readings", {});
    const sql = rt.calls[0].sql;
    expect(rt.calls[0].params).toEqual([]);
    expect(sql).toContain("FROM geo.strata.telemetry_raw");
    const code = sql.replace(/--.*$/gm, "");
    expect(code).not.toContain("gauges_latest");
    expect(code).not.toMatch(/\bJOIN\b/);
    expect(sql).toMatch(/max_by\(payload:lon::double, ts\)/);
    expect(code).not.toMatch(/\btrend\b/);
    expect(sql).toMatch(/WHERE ts >= current_timestamp\(\) - INTERVAL 1 HOUR/);
  });
  test("the real payload query orders by the producer's ingested_at, or ts where it is null", async () => {
    const real = path.resolve(__dirname, "../../config/queries");
    const rt = runnerOf([{ payload: "{}" }]);
    await makeLive({ dir: real, schema: "geo.strata", dbsql: rt }).query("payload_sample", {});
    expect(rt.calls[0].sql).toMatch(/ORDER BY coalesce\(ingested_at, ts\) DESC/);
  });
  test("the serving-table dots need only the schema", async () => {
    const real = path.resolve(__dirname, "../../config/queries");
    const rt = runnerOf([{ gauge_id: "g" }]);
    await makeLive({ dir: real, schema: "geo.strata", rt }).query("gauges_latest_dots", {});
    expect(rt.calls[0].sql).toContain("FROM geo.strata.gauges_latest");
  });
});

describe("a live query", () => {
  const SCHEMA = "geo.strata";
  const live = (deps: Partial<Parameters<typeof makeLive>[0]> = {}) => makeLive({ dir, schema: SCHEMA, ...deps });

  test("the telemetry act's readings run on the SQL warehouse first, and read the SQL file of the query", async () => {
    const rt = runnerOf([]);
    const dbsql = runnerOf([{ gauge_id: "g1", ts: "2026-12-12T00:00:00Z" }]);
    const out = await live({ rt, dbsql }).query("latest_readings", {});
    expect(out.engine).toBe("dbsql");
    expect(out.rows).toHaveLength(1);
    expect(dbsql.calls[0].sql).toContain("geo.strata.gauges_latest");
    expect(dbsql.calls[0].sql).not.toContain("IDENTIFIER");
    expect(rt.calls).toHaveLength(0);
  });

  test("the basin and agent dots read the serving table on RT", async () => {
    const rt = runnerOf([{ gauge_id: "g1" }]);
    const out = await live({ rt, dbsql: runnerOf([]) }).query("gauges_latest_dots", {});
    expect(out.engine).toBe("rt");
    expect(rt.calls[0].sql).toContain("geo.strata.gauges_latest");
  });

  test("falls back to the other engine when the first refuses the query", async () => {
    const dbsql = runnerOf([], "UNSUPPORTED_FEATURE");
    const rt = runnerOf([{ gauge_id: "g2" }]);
    const out = await live({ rt, dbsql }).query("latest_readings", {});
    expect(out.engine).toBe("rt");
    expect(out.rows).toEqual([{ gauge_id: "g2" }]);
  });

  test("the VARIANT query goes to the SQL warehouse first", async () => {
    const rt = runnerOf([]);
    const dbsql = runnerOf([{ payload: "{}" }]);
    const out = await live({ rt, dbsql }).query("payload_sample", {});
    expect(out.engine).toBe("dbsql");
    expect(rt.calls).toHaveLength(0);
  });

  test("the schema is the server's: a schema in the request is ignored", async () => {
    const dbsql = runnerOf([{ a: 1 }]);
    await live({ dbsql }).query("latest_readings", { strata_schema: { __sql_type: "STRING", value: "other_catalog.other_schema" } });
    await live({ dbsql }).query("latest_readings", { strata_schema: "x.y" });
    for (const c of dbsql.calls) {
      expect(c.sql).toContain("geo.strata.gauges_latest");
      expect(c.sql).not.toMatch(/other_catalog|x\.y/);
      expect(c.params).toEqual([]);
    }
  });

  test("a schema that is not a plain name is refused when the route is made", () => {
    expect(() => makeLive({ dir, schema: "x; drop table y" })).toThrow(/plain/);
  });

  test("the answer is never kept: two calls are two statements", async () => {
    const dbsql = runnerOf([{ a: 1 }]);
    const l = live({ dbsql });
    await l.query("latest_readings", {});
    await l.query("latest_readings", {});
    expect(dbsql.calls).toHaveLength(2);
  });

  test("only the live queries run here: a name that is not one is a 404, whatever it looks like", async () => {
    const l = live({ rt: runnerOf([]) });
    for (const key of ["registry", "../registry", "..%2Fregistry", "latest_readings.sql", "", "__proto__", "constructor"]) {
      await expect(l.query(key, {}), key).rejects.toMatchObject({ status: 404 });
    }
  });

  test("a request can name the engine: it runs there and only there, even where the other would run first", async () => {
    const rt = runnerOf([{ payload: "{}" }]);
    const dbsql = runnerOf([{ payload: "{}" }]);
    const out = await live({ rt, dbsql }).query("payload_sample", {}, undefined, "rt");
    expect(out.engine).toBe("rt");
    expect(dbsql.calls).toHaveLength(0);
    const out2 = await live({ rt, dbsql }).query("gauges_latest_dots", {}, undefined, "dbsql");
    expect(out2.engine).toBe("dbsql");
    expect(rt.calls).toHaveLength(1);
  });

  test("a named engine does not fall back: its failure is the answer", async () => {
    const dbsql = runnerOf([{ a: 1 }]);
    await expect(live({ rt: runnerOf([], "rt down"), dbsql }).query("payload_sample", {}, undefined, "rt")).rejects.toThrow(/rt down/);
    expect(dbsql.calls).toHaveLength(0);
  });

  test("a named engine that is not configured is a 503, not the other engine's answer", async () => {
    await expect(live({ dbsql: runnerOf([{ a: 1 }]) }).query("payload_sample", {}, undefined, "rt")).rejects.toMatchObject({ status: 503 });
  });

  test("the engine of a request is dbsql, rt or absent; anything else is a 400", () => {
    expect(parseEngine(undefined)).toBeUndefined();
    expect(parseEngine(null)).toBeUndefined();
    expect(parseEngine("rt")).toBe("rt");
    expect(parseEngine("dbsql")).toBe("dbsql");
    for (const bad of ["lakebase", "", "RT", 1, {}, ["rt"]]) expect(() => parseEngine(bad), String(bad)).toThrow(expect.objectContaining({ status: 400 }));
  });

  test("no engine at all is a 503", async () => {
    await expect(live().query("latest_readings", {})).rejects.toMatchObject({ status: 503 });
  });

  test("the error of the last engine is the one reported when all fail", async () => {
    const l = live({ rt: runnerOf([], "rt down"), dbsql: runnerOf([], "dbsql down") });
    await expect(l.query("latest_readings", {})).rejects.toThrow(/rt down/);
  });

  test("a parameter the SQL needs and the request lacks is a 400", async () => {
    writeFileSync(path.join(dir, "latest_readings.sql"), "SELECT :wanted FROM IDENTIFIER(:strata_schema || '.t')");
    const l = live({ dbsql: runnerOf([{ a: 1 }]) });
    await expect(l.query("latest_readings", {})).rejects.toMatchObject({ status: 400 });
    // The SQL file of the other tests, back.
    writeFileSync(path.join(dir, "latest_readings.sql"), "-- c\nSELECT gauge_id, ts FROM IDENTIFIER(:strata_schema || '.gauges_latest')\n");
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

describe("the route takes the engine in the body and says which one answered", () => {
  async function post(body: unknown, deps: Parameters<typeof makeLive>[0]) {
    const app = express();
    app.use(express.json());
    registerLiveRoutes(app, makeLive(deps));
    const server = app.listen(0);
    try {
      const { port } = server.address() as { port: number };
      const res = await fetch(`http://127.0.0.1:${port}/api/live/query/payload_sample`, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
      await res.arrayBuffer();
      return res;
    } finally {
      server.close();
    }
  }
  test("no engine in the body keeps the default order; rt in the body runs rt alone; a bad engine is a 400", async () => {
    const mk = () => ({ dir, schema: "geo.strata", rt: runnerOf([{ payload: "{}" }]), dbsql: runnerOf([{ payload: "{}" }]) });
    expect((await post({ parameters: {} }, mk())).headers.get("x-strata-engine")).toBe("dbsql");
    const rt = await post({ parameters: {}, engine: "rt" }, mk());
    expect(rt.headers.get("x-strata-engine")).toBe("rt");
    expect(rt.headers.get("x-strata-ms")).toMatch(/^\d+$/);
    expect((await post({ engine: "lakebase" }, mk())).status).toBe(400);
  });
});
