import type { AddressInfo } from "node:net";
import express from "express";
import { afterEach, describe, expect, test } from "vitest";
import { presetAoiWkt } from "../aoi";
import { mountFirst } from "../routes/rehearse";
import { aoiWellsGuard } from "../routes/aoiWells";

const servers: { close(): void }[] = [];
afterEach(() => servers.splice(0).forEach((s) => s.close()));

/** An app like AppKit's: the analytics route is mounted first, the guard is put in front of it with mountFirst. */
async function start(): Promise<{ post: (key: string, body: unknown) => Promise<{ status: number; json: { error?: string; reached?: boolean } }> }> {
  const app = express();
  app.use(express.json());
  app.post("/api/analytics/query/:key", (_req, res) => void res.json({ reached: true }));
  mountFirst(app, aoiWellsGuard());
  const server = app.listen(0);
  servers.push(server);
  const url = `http://localhost:${(server.address() as AddressInfo).port}`;
  return {
    async post(key, body) {
      const res = await fetch(`${url}/api/analytics/query/${key}`, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
      return { status: res.status, json: await res.json() };
    },
  };
}

const typed = (value: unknown) => ({ aoi_wkt: { __sql_type: "STRING", value } });
const DRAWN = "POLYGON((-103.7 31.9,-103.66 31.9,-103.66 31.94,-103.7 31.94,-103.7 31.9))";

describe("the aoi_wells guard", () => {
  test("a preset lease and a lease-sized drawn area reach the query", async () => {
    const s = await start();
    for (const wkt of [presetAoiWkt("hero"), presetAoiWkt("escarpment"), DRAWN]) expect(await s.post("aoi_wells", { parameters: typed(wkt) })).toEqual({ status: 200, json: { reached: true } });
    // Plain text as a parameter works too.
    expect((await s.post("aoi_wells", { parameters: { aoi_wkt: DRAWN } })).status).toBe(200);
  });

  test.each([
    ["no WKT", {}, /empty/],
    ["text that is not WKT", typed("DROP TABLE x"), /POLYGON/],
    ["a point", typed("POINT(1 2)"), /POLYGON/],
    ["an outline that crosses itself", typed("POLYGON((0 0,0.04 0.04,0.04 0,0 0.04,0 0))"), /crosses itself/],
    ["an area over 100 km2", typed("POLYGON((-104 31,-103.7 31,-103.7 31.3,-104 31.3,-104 31))"), /over the 100 km² limit/],
    ["a strip round the globe", typed("POLYGON((-179.9 32,179.9 32,179.9 32.00002,-179.9 32.00002,-179.9 32))"), /too long/],
    ["an oversized WKT", typed(`POLYGON((0 0,${"0.00001 0.00001,".repeat(2000)}0.04 0,0.04 0.04,0 0))`), /KB/],
    ["a multipolygon of 21 parts", typed(`MULTIPOLYGON(${Array.from({ length: 21 }, (_v, i) => `((${i * 0.01} 0,${i * 0.01 + 0.002} 0,${i * 0.01 + 0.002} 0.002,${i * 0.01} 0))`).join(",")})`), /more than 20 parts/],
  ])("%s is a 400 that never reaches the query", async (_what, parameters, message) => {
    const s = await start();
    const out = await s.post("aoi_wells", { parameters });
    expect(out.status).toBe(400);
    expect(out.json.error).toMatch(message);
    expect(out.json.reached).toBeUndefined();
  });

  test("other queries are not touched", async () => {
    const s = await start();
    expect(await s.post("monster", { parameters: typed("nonsense") })).toEqual({ status: 200, json: { reached: true } });
  });
});
