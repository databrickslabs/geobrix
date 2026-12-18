// The level the server runs at (/api/mode) and the read-only guard of a local live run.
import type { Server } from "node:http";
import type { AddressInfo } from "node:net";
import express from "express";
import { afterEach, describe, expect, test } from "vitest";
import { readConfig } from "../config";
import { BLOCKED_WRITES, modeOf, readOnlyGuard, registerModeRoute } from "../mode";
import { makeLakebase, registerLakebaseRoutes } from "../routes/lakebase";
import { registerReplayRoutes } from "../routes/replay";
import { buildRehearsal, buildReplay, type WorkspaceAuth } from "../wiring";
import { fakeZerobus } from "./helpers";

const SQUARE = "POLYGON((-103.7 31.9,-103.69 31.9,-103.69 31.91,-103.7 31.91,-103.7 31.9))";
const auth = (): WorkspaceAuth => ({ host: "https://w.example", authHeaders: async () => new Headers() });
const LOCAL = { STRATA_MODE: "local-live", STRATA_LOCAL_READONLY: "1", STRATA_DATA_VOLUME: "/Volumes/c/s/v", STRATA_REHEARSAL: "1", STRATA_RECORD: "1" };

let server: Server | undefined;
afterEach(async () => {
  await new Promise<void>((r) => (server ? server.close(() => r()) : r()));
  server = undefined;
});
function listen(app: express.Application): string {
  server = app.listen(0);
  return `http://localhost:${(server.address() as AddressInfo).port}`;
}

describe("modeOf", () => {
  test("the platform's DATABRICKS_APP_PORT means deployed, and nothing is blocked", () => {
    expect(modeOf({ DATABRICKS_APP_PORT: "8000" })).toEqual({ mode: "deployed", readOnly: false });
    // The read-only switch is for a local run: a deployed app ignores it.
    expect(modeOf({ DATABRICKS_APP_PORT: "8000", STRATA_LOCAL_READONLY: "1" })).toEqual({ mode: "deployed", readOnly: false });
  });
  test("a server the platform did not start is local live, even when STRATA_MODE is not set", () => {
    expect(modeOf({})).toEqual({ mode: "local-live", readOnly: false });
  });
  test("local live is read-only only when STRATA_LOCAL_READONLY=1", () => {
    expect(modeOf({ STRATA_MODE: "local-live", STRATA_LOCAL_READONLY: "1" })).toEqual({ mode: "local-live", readOnly: true });
    expect(modeOf({ STRATA_MODE: "local-live", STRATA_LOCAL_READONLY: "0" }).readOnly).toBe(false);
  });
  test("the fixture server is its own level and is never read-only", () => {
    expect(modeOf({ STRATA_MODE: "local-fixtures", STRATA_LOCAL_READONLY: "1" })).toEqual({ mode: "local-fixtures", readOnly: false });
  });
});

describe("GET /api/mode", () => {
  test("answers the mode the server reports", async () => {
    const app = express();
    registerModeRoute(app, modeOf(LOCAL));
    const res = await fetch(`${listen(app)}/api/mode`);
    expect(res.headers.get("cache-control")).toBe("no-store");
    expect(await res.json()).toEqual({ mode: "local-live", readOnly: true });
  });
});

describe("the read-only guard", () => {
  function guarded(env: Record<string, string | undefined>) {
    const app = express();
    app.use(express.json());
    app.use(readOnlyGuard(modeOf(env)));
    const hits: string[] = [];
    app.use((req, res) => {
      hits.push(`${req.method} ${req.path}`);
      res.json({ reached: true });
    });
    return { url: listen(app), hits };
  }

  test.each(BLOCKED_WRITES.map((b) => [b.path, b.what]))("%s is a 403 that says why, and the route is not reached", async (path, what) => {
    const { url, hits } = guarded(LOCAL);
    const res = await fetch(url + path, { method: "POST", headers: { "Content-Type": "application/json" }, body: "{}" });
    expect(res.status).toBe(403);
    const body = (await res.json()) as { error: string; readOnly: boolean; blocked: string };
    expect(body).toMatchObject({ readOnly: true, blocked: path });
    expect(body.error).toContain(what);
    expect(body.error).toMatch(/read-only/);
    expect(body.error).toMatch(/--allow-writes/);
    expect(hits).toEqual([]);
  });

  test("a trailing slash does not get past it", async () => {
    const { url, hits } = guarded(LOCAL);
    expect((await fetch(`${url}/api/lakebase/aoi/`, { method: "POST" })).status).toBe(403);
    expect(hits).toEqual([]);
  });

  test("reads and the local-only writes pass: tiles, queries, the saved list, the cache clear, the rehearsal's step", async () => {
    const { url, hits } = guarded(LOCAL);
    for (const [method, path] of [["GET", "/api/lakebase/aoi"], ["POST", "/api/lakebase/postgis"], ["POST", "/api/engines/screen"], ["POST", "/api/analytics/query/aoi_wells"], ["POST", "/api/admin/cache/clear"], ["GET", "/api/tiles/volume/naip/1/0/0"], ["POST", "/api/rehearse/step"]] as const) {
      expect((await fetch(url + path, { method })).status, `${method} ${path}`).toBe(200);
    }
    expect(hits).toHaveLength(7);
  });

  test("with --allow-writes (no STRATA_LOCAL_READONLY) and on a deployed app nothing is blocked", async () => {
    for (const env of [{ STRATA_MODE: "local-live" }, { DATABRICKS_APP_PORT: "8000" }, { STRATA_MODE: "local-fixtures" }] as Record<string, string>[]) {
      const { url, hits } = guarded(env);
      expect((await fetch(`${url}/api/lakebase/aoi`, { method: "POST" })).status).toBe(200);
      expect(hits).toEqual(["POST /api/lakebase/aoi"]);
      await new Promise<void>((r) => (server ? server.close(() => r()) : r()));
      server = undefined;
    }
  });
});

describe("where the writes are made, behind the guard", () => {
  test("the Lakebase save refuses with a 403 that is marked read-only, and never reaches the database", async () => {
    const calls: string[] = [];
    const pg = { query: async (t: string) => (calls.push(t), { rows: [{ id: 1 }] }) };
    const app = express();
    app.use(express.json());
    registerLakebaseRoutes(app, makeLakebase({ pg, readOnly: true }));
    const res = await fetch(`${listen(app)}/api/lakebase/aoi`, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ name: "a", note: "", wkt: SQUARE }) });
    expect(res.status).toBe(403);
    expect(await res.json()).toMatchObject({ readOnly: true, error: expect.stringMatching(/Saving an AOI to Lakebase is off/) });
    expect(calls).toEqual([]);
  });

  test("the Lakebase reads still run read-only", async () => {
    const pg = { query: async () => ({ rows: [{ id: 1, name: "a", note: "", created_at: "now" }] }) };
    await expect(makeLakebase({ pg, readOnly: true }).listAois()).resolves.toHaveLength(1);
  });

  test("the replay is unavailable, and says it is the read-only run, even with credentials and a file", async () => {
    const cfg = readConfig({ ...LOCAL, DATABRICKS_CLIENT_ID: "x", DATABRICKS_CLIENT_SECRET: "y" });
    expect(cfg.readOnly).toBe(true);
    const { replay, unavailable } = buildReplay({ cfg, auth, zerobus: fakeZerobus() });
    expect(replay).toBeNull();
    expect(unavailable).toMatch(/read-only/);
    const app = express();
    registerReplayRoutes(app, { replay, unavailable });
    const res = await fetch(`${listen(app)}/api/replay/start`, { method: "POST" });
    expect(res.status).toBe(503);
  });

  test("the rehearsal is off and has nowhere to write: no recording at boot, no root on the volume", () => {
    const cfg = readConfig(LOCAL);
    expect(cfg).toMatchObject({ readOnly: true, rehearsal: false, record: false });
    expect(buildRehearsal(cfg, auth).status().root).toBeNull();
  });

  test("without the switch the rehearsal config is what it was", () => {
    const cfg = readConfig({ ...LOCAL, STRATA_LOCAL_READONLY: "0" });
    expect(cfg).toMatchObject({ readOnly: false, rehearsal: true, record: true });
  });
});
