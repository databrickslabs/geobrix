import { mkdtempSync, writeFileSync } from "node:fs";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import express from "express";
import { afterEach, describe, expect, test } from "vitest";
import { presetAoiWkt } from "../aoi";
import { aoiQueryGuard, aoiQueryKeys } from "../routes/aoiQueryGuard";
import { mountFirst } from "../routes/rehearse";

const servers: { close(): void }[] = [];
afterEach(() => servers.splice(0).forEach((s) => s.close()));

const QUERIES = path.resolve(__dirname, "../../config/queries");

/** An app like AppKit's: the analytics route is mounted first, and the guard is put in front of it with mountFirst (or not, for the control). */
async function start(guard: boolean, dir = QUERIES) {
  const app = express();
  app.use(express.json());
  app.post("/api/analytics/query/:key", (req, res) => void res.json({ reached: req.params.key }));
  if (guard) mountFirst(app, aoiQueryGuard(dir));
  const server = app.listen(0);
  servers.push(server);
  const base = `http://localhost:${(server.address() as AddressInfo).port}`;
  return async (urlPath: string, body: unknown, method = "POST") => {
    const res = await fetch(base + urlPath, { method, headers: { "Content-Type": "application/json" }, body: method === "POST" ? JSON.stringify(body) : undefined });
    const text = await res.text();
    let json: { error?: string; reached?: string } = {};
    try {
      json = JSON.parse(text);
    } catch {
      // not JSON: Express's own page (a 404)
    }
    return { status: res.status, json };
  };
}

const typed = (value: unknown) => ({ aoi_wkt: { __sql_type: "STRING", value } });
const DRAWN = "POLYGON((-103.7 31.9,-103.66 31.9,-103.66 31.94,-103.7 31.94,-103.7 31.9))";
const GLOBE = "POLYGON((-179.9 32,179.9 32,179.9 32.00002,-179.9 32.00002,-179.9 32))";

/** Spellings of the one route that Express answers with the same handler. */
const SPELLINGS = [
  ["the literal path", "/api/analytics/query/aoi_wells"],
  ["a trailing slash", "/api/analytics/query/aoi_wells/"],
  ["upper case", "/API/ANALYTICS/QUERY/AOI_WELLS"],
  ["a percent-encoded letter", "/api/analytics/query/%61oi_wells"],
  ["a percent-encoded underscore", "/api/analytics/query/aoi%5Fwells"],
  ["a double slash", "/api//analytics/query/aoi_wells"],
  ["a double slash at the front", "//api/analytics/query/aoi_wells"],
  ["a double trailing slash", "/api/analytics/query/aoi_wells//"],
] as const;

describe("which queries take an AOI", () => {
  test("found from the SQL: aoi_wells does, the others do not, and a query added later does", () => {
    expect([...aoiQueryKeys(QUERIES)]).toEqual(["aoi_wells"]);
    const dir = mkdtempSync(path.join(tmpdir(), "q-"));
    writeFileSync(path.join(dir, "later_one.sql"), "SELECT * FROM t WHERE st_intersects(g, st_geomfromwkt(:aoi_wkt, 4326))");
    writeFileSync(path.join(dir, "plain.sql"), "SELECT 1");
    writeFileSync(path.join(dir, "Mixed_Case.sql"), "SELECT :aoi_wkt");
    expect([...aoiQueryKeys(dir)].sort()).toEqual(["later_one", "mixed_case"]);
  });
});

describe("the AOI query guard", () => {
  for (const [what, urlPath] of SPELLINGS) {
    test(`${what}: a bad WKT is refused and a preset passes exactly as the route would`, async () => {
      const guarded = await start(true);
      const control = await start(false);
      // Whatever the route does with this spelling (answer, or 404 for a path it does not match), the guard adds nothing for a preset.
      const open = await control(urlPath, { parameters: typed(presetAoiWkt("hero")) });
      expect(await guarded(urlPath, { parameters: typed(presetAoiWkt("hero")) })).toEqual(open);
      expect(await guarded(urlPath, { parameters: typed(DRAWN) })).toEqual(await control(urlPath, { parameters: typed(DRAWN) }));
      // Where the route answers, a bad WKT must not reach it.
      const bad = await guarded(urlPath, { parameters: typed(GLOBE) });
      expect(bad.json.reached, `${urlPath} reached the query with a bad area`).toBeUndefined();
      if (open.status === 200) expect(bad).toMatchObject({ status: 400, json: { error: expect.stringMatching(/too long/) } });
    });
  }

  test("the literal path, the trailing slash, upper case and the encoded letter all reach the route when open, so they are really guarded", async () => {
    const control = await start(false);
    for (const [, urlPath] of SPELLINGS.slice(0, 5)) expect((await control(urlPath, { parameters: typed(DRAWN) })).json.reached?.toLowerCase().replace(/%5f/g, "_")).toMatch(/aoi.?wells/);
  });

  test.each([
    ["no WKT", {}, /empty/],
    ["text that is not WKT", typed("DROP TABLE x"), /POLYGON/],
    ["a point", typed("POINT(1 2)"), /POLYGON/],
    ["an outline that crosses itself", typed("POLYGON((0 0,0.04 0.04,0.04 0,0 0.04,0 0))"), /crosses itself/],
    ["an area over 100 km2", typed("POLYGON((-104 31,-103.7 31,-103.7 31.3,-104 31.3,-104 31))"), /over the 100 km² limit/],
    ["a strip round the globe", typed(GLOBE), /too long/],
    ["an oversized WKT", typed(`POLYGON((0 0,${"0.00001 0.00001,".repeat(2000)}0.04 0,0.04 0.04,0 0))`), /KB/],
    ["a multipolygon of 21 parts", typed(`MULTIPOLYGON(${Array.from({ length: 21 }, (_v, i) => `((${i * 0.01} 0,${i * 0.01 + 0.002} 0,${i * 0.01 + 0.002} 0.002,${i * 0.01} 0))`).join(",")})`), /more than 20 parts/],
    ["a WKT that is a number", typed(42), /empty/],
  ])("%s is a 400 that never reaches the query", async (_what, parameters, message) => {
    const run = await start(true);
    for (const [, urlPath] of SPELLINGS.slice(0, 5)) {
      const out = await run(urlPath, { parameters });
      expect(out.status, urlPath).toBe(400);
      expect(out.json.error).toMatch(message);
      expect(out.json.reached).toBeUndefined();
    }
  });

  test("a query that does not take an AOI, an unknown key and other methods are left to the route", async () => {
    const run = await start(true);
    expect(await run("/api/analytics/query/complex", { parameters: typed("nonsense") })).toEqual({ status: 200, json: { reached: "complex" } });
    expect(await run("/api/analytics/query/no_such_query", { parameters: typed("nonsense") })).toEqual({ status: 200, json: { reached: "no_such_query" } });
    expect((await run("/api/analytics/query/aoi_wells", undefined, "GET")).json.error).toBeUndefined();
  });

  test("a query added later that takes :aoi_wkt is guarded with no change to the guard", async () => {
    const dir = mkdtempSync(path.join(tmpdir(), "q-"));
    writeFileSync(path.join(dir, "later_one.sql"), "SELECT :aoi_wkt");
    const run = await start(true, dir);
    expect((await run("/api/analytics/query/Later_One/", { parameters: typed(GLOBE) })).status).toBe(400);
    expect((await run("/api/analytics/query/later_one", { parameters: typed(DRAWN) })).status).toBe(200);
  });
});
