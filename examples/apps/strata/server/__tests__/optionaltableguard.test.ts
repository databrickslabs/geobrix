import { mkdtempSync, writeFileSync } from "node:fs";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import express from "express";
import { afterEach, describe, expect, test } from "vitest";
import { optionalTableGuard, optionalTables } from "../routes/optionalTableGuard";
import { mountFirst } from "../routes/rehearse";
import type { SqlRunner } from "../sql/runner";

const servers: { close(): void }[] = [];
afterEach(() => servers.splice(0).forEach((s) => s.close()));

const QUERIES = path.resolve(__dirname, "../../config/queries");
const NOT_FOUND = new Error("statement FAILED: BAD_REQUEST ([TABLE_OR_VIEW_NOT_FOUND] The table or view `c`.`s`.`emit_plumes` cannot be found.)");

/** A runner that knows which tables exist; `failWith` makes every check fail with another error. */
function runnerOf(tables: Set<string>, failWith?: Error): SqlRunner & { asked: string[] } {
  const asked: string[] = [];
  return {
    asked,
    async run(sql) {
      asked.push(sql);
      if (failWith) throw failWith;
      const t = /\.`(\w+)` LIMIT/.exec(sql)?.[1] ?? "";
      if (!tables.has(t)) throw NOT_FOUND;
      return { rows: [{ "1": 1 }], columns: ["1"] };
    },
  };
}

/** An app like AppKit's: the analytics route answers 200 `reached`, with the guard in front of it. */
async function start(runner: SqlRunner | undefined, o: { dir?: string; now?: () => number } = {}) {
  const app = express();
  app.use(express.json());
  app.post("/api/analytics/query/:key", (req, res) => void res.json({ reached: req.params.key }));
  mountFirst(app, optionalTableGuard({ dir: o.dir ?? QUERIES, schemaFqn: "c.s", runner, now: o.now }));
  const server = app.listen(0);
  servers.push(server);
  const base = `http://localhost:${(server.address() as AddressInfo).port}`;
  return async (urlPath: string, method = "POST") => {
    const res = await fetch(base + urlPath, { method, headers: { "Content-Type": "application/json" }, body: method === "POST" ? "{}" : undefined });
    return { status: res.status, unavailable: res.headers.get("x-strata-unavailable"), json: (await res.json().catch(() => ({}))) as { reached?: string; rows?: unknown[]; unavailable?: string } };
  };
}

describe("which queries need a table", () => {
  test("the three EMIT queries name the plume tables, in their SQL", () => {
    const need = optionalTables(QUERIES);
    expect(need.get("emit_plumes_meta")).toEqual(["emit_plumes"]);
    expect(need.get("emit_plume_ring")).toEqual(["emit_plumes"]);
    expect(need.get("emit_plume_assets")).toEqual(["emit_plumes", "emit_plume_assets"]);
    expect(need.has("aoi_wells")).toBe(false);
  });
  test("a query added later with the marker is covered with no change to the guard", () => {
    const dir = mkdtempSync(path.join(tmpdir(), "q-"));
    writeFileSync(path.join(dir, "Later.sql"), "-- optional-table: later_table\nSELECT 1");
    expect([...optionalTables(dir)]).toEqual([["later", ["later_table"]]]);
  });
});

describe("a query whose table is not made in this workspace", () => {
  test("answers 200 with no rows and the reason, never a 500, and never reaches the route", async () => {
    const run = await start(runnerOf(new Set()));
    for (const key of ["emit_plumes_meta", "emit_plume_ring", "emit_plume_assets"]) {
      const out = await run(`/api/analytics/query/${key}`);
      expect(out.status, key).toBe(200);
      expect(out.unavailable, key).toMatch(/emit_plumes is not made in this workspace yet/);
      expect(out.json.rows, key).toEqual([]);
      expect(out.json.reached, key).toBeUndefined();
    }
  });

  test("when every table is there the route answers as usual", async () => {
    const run = await start(runnerOf(new Set(["emit_plumes", "emit_plume_assets"])));
    expect(await run("/api/analytics/query/emit_plume_assets")).toMatchObject({ status: 200, unavailable: null, json: { reached: "emit_plume_assets" } });
  });

  test("one table of two missing is enough, and the reason names it", async () => {
    const run = await start(runnerOf(new Set(["emit_plumes"])));
    expect((await run("/api/analytics/query/emit_plume_assets")).unavailable).toMatch(/emit_plume_assets is not made/);
    expect((await run("/api/analytics/query/emit_plumes_meta")).json.reached).toBe("emit_plumes_meta");
  });

  test("spellings of the path, and other methods and queries, are handled as the route would", async () => {
    const run = await start(runnerOf(new Set()));
    expect((await run("/API/ANALYTICS/QUERY/Emit_Plume_Ring/")).unavailable).toBeTruthy();
    expect((await run("/api/analytics/query/aoi_wells")).json.reached).toBe("aoi_wells");
    expect((await run("/api/analytics/query/emit_plume_ring", "GET")).unavailable).toBeNull();
  });

  test("a check that fails for another reason (no grant, warehouse down) leaves the route to answer, so a real fault stays loud", async () => {
    const run = await start(runnerOf(new Set(), new Error("statement FAILED: PERMISSION_DENIED (no SELECT)")));
    expect(await run("/api/analytics/query/emit_plume_ring")).toMatchObject({ status: 200, unavailable: null, json: { reached: "emit_plume_ring" } });
  });

  test("with no workspace to ask, the guard steps aside", async () => {
    const run = await start(undefined);
    expect((await run("/api/analytics/query/emit_plume_ring")).json.reached).toBe("emit_plume_ring");
  });

  test("a table that is there is asked once for ten minutes, one that is not for fifteen seconds (so a run that makes it shows up soon)", async () => {
    let t = 0;
    const tables = new Set<string>();
    const runner = runnerOf(tables);
    const run = await start(runner, { now: () => t });
    await run("/api/analytics/query/emit_plume_ring");
    await run("/api/analytics/query/emit_plume_ring");
    expect(runner.asked).toHaveLength(1);
    tables.add("emit_plumes");
    t = 16_000;
    expect((await run("/api/analytics/query/emit_plume_ring")).json.reached).toBe("emit_plume_ring");
    expect(runner.asked).toHaveLength(2);
    t = 16_000 + 599_000;
    await run("/api/analytics/query/emit_plume_ring");
    expect(runner.asked).toHaveLength(2);
    t = 16_000 + 601_000;
    await run("/api/analytics/query/emit_plume_ring");
    expect(runner.asked).toHaveLength(3);
  });

  test("three queries asked at once check each table once", async () => {
    const runner = runnerOf(new Set());
    const run = await start(runner);
    await Promise.all(["emit_plumes_meta", "emit_plume_ring", "emit_plume_assets"].map((k) => run(`/api/analytics/query/${k}`)));
    expect(runner.asked.filter((s) => s.includes("`emit_plumes`"))).toHaveLength(1);
  });
});
