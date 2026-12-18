import type { Server } from "node:http";
import type { AddressInfo } from "node:net";
import express from "express";
import { afterEach, beforeEach, describe, expect, test } from "vitest";
import { appCaches } from "../cache/registry";
import { readConfig } from "../config";
import { registerEngineConnect, type ConnectDeps } from "../routes/engineConnect";

const ENV = {
  STRATA_DATA_VOLUME: "/Volumes/geospatial_docs/strata/data",
  STRATA_WAREHOUSE_ID: "1111111111111111",
  STRATA_RT_WAREHOUSE_ID: "2222222222222222",
  LAKEBASE_ENDPOINT: "projects/strata/branches/production/endpoints/primary",
};

let server: Server | undefined;
afterEach(async () => {
  await new Promise<void>((r) => (server ? server.close(() => r()) : r()));
  server = undefined;
});
beforeEach(() => appCaches.reset());

/** What the fake workspace says now: the state of each warehouse and of the Lakebase compute. */
interface World {
  dbsql: string;
  rt: string;
  lakebase: string;
  calls: string[];
  down?: boolean;
  status?: number;
}

function start(world: World, over: Partial<ConnectDeps> = {}, clock = { t: 0 }): string {
  const fetchImpl = (async (url: string) => {
    world.calls.push(String(url));
    if (world.down) throw new Error("offline");
    if (world.status) return new Response("no", { status: world.status });
    if (String(url).includes("/sql/warehouses/1111111111111111")) return Response.json({ name: "strata-sql", state: world.dbsql });
    if (String(url).includes("/sql/warehouses/2222222222222222")) return Response.json({ name: "strata-rt", state: world.rt });
    return Response.json({ status: { current_state: world.lakebase } });
  }) as unknown as typeof fetch;
  const app = express();
  registerEngineConnect(app, {
    cfg: readConfig(ENV),
    env: ENV,
    auth: () => ({ host: "https://ws.example.com", authHeaders: async () => new Headers() }),
    fetch: fetchImpl,
    now: () => clock.t,
    ...over,
  });
  server = app.listen(0);
  return `http://localhost:${(server.address() as AddressInfo).port}`;
}

const world = (o: Partial<World> = {}): World => ({ dbsql: "RUNNING", rt: "RUNNING", lakebase: "ACTIVE", calls: [], ...o });
const ask = async (url: string, source: string, headers: Record<string, string> = {}) => {
  const res = await fetch(`${url}/api/engines/state?source=${source}`, { headers });
  return { status: res.status, body: (await res.json()) as Record<string, unknown> };
};

describe("GET /api/engines/state", () => {
  test("a warehouse that is starting is starting, and not ready; a running one is ready", async () => {
    const w = world({ dbsql: "STARTING" });
    const url = start(w);
    expect(await ask(url, "dbsql")).toEqual({ status: 200, body: { source: "dbsql", state: "starting", ready: false } });
    expect((await ask(url, "rt")).body).toEqual({ source: "rt", state: "running", ready: true });
  });

  test("each state the workspace has is one of the words the badge reads", async () => {
    const seen: Record<string, string> = {};
    for (const [raw, word] of [["RUNNING", "running"], ["STARTING", "starting"], ["STOPPED", "stopped"], ["STOPPING", "stopped"], ["DELETED", "stopped"], ["SOMETHING_NEW", "unknown"]] as const) {
      appCaches.reset();
      const url = start(world({ rt: raw }));
      seen[raw] = ((await ask(url, "rt")).body as { state: string }).state;
      await new Promise<void>((r) => server?.close(() => r()));
      server = undefined;
      expect(seen[raw], raw).toBe(word);
    }
  });

  test("a Lakebase compute is running when active, idle when suspended, and waking while it comes up", async () => {
    for (const [raw, state, ready] of [["ACTIVE", "running", true], ["IDLE", "idle", false], ["STARTING", "waking", false], ["INIT", "waking", false], ["UNHEARD_OF", "unknown", false]] as const) {
      const url = start(world({ lakebase: raw }));
      expect((await ask(url, "lakebase")).body, raw).toEqual({ source: "lakebase", state, ready });
      await new Promise<void>((r) => server?.close(() => r()));
      server = undefined;
    }
  });

  test("it reads the same warehouse and endpoint the engine cards do: one call each", async () => {
    const w = world();
    const url = start(w);
    await ask(url, "dbsql");
    await ask(url, "rt");
    await ask(url, "lakebase");
    expect(w.calls).toEqual([
      "https://ws.example.com/api/2.0/sql/warehouses/1111111111111111",
      "https://ws.example.com/api/2.0/sql/warehouses/2222222222222222",
      "https://ws.example.com/api/2.0/postgres/projects/strata/branches/production/endpoints/primary",
    ]);
  });

  test("an answer is kept 5 s for each source, then asked again", async () => {
    const w = world({ dbsql: "STARTING" });
    const clock = { t: 1_000 };
    const url = start(w, {}, clock);
    expect((await ask(url, "dbsql")).body).toMatchObject({ state: "starting" });
    w.dbsql = "RUNNING";
    clock.t += 4_900;
    expect((await ask(url, "dbsql")).body).toMatchObject({ state: "starting" });
    expect(w.calls).toHaveLength(1);
    // another source has its own answer
    expect((await ask(url, "rt")).body).toMatchObject({ state: "running" });
    expect(w.calls).toHaveLength(2);
    clock.t += 200;
    expect((await ask(url, "dbsql")).body).toMatchObject({ state: "running", ready: true });
    expect(w.calls).toHaveLength(3);
  });

  test("clearing the app's caches forgets the answer", async () => {
    const w = world({ dbsql: "STARTING" });
    const url = start(w);
    await ask(url, "dbsql");
    w.dbsql = "RUNNING";
    await appCaches.clearAll();
    expect((await ask(url, "dbsql")).body).toMatchObject({ state: "running" });
  });

  test("an engine the app has no id for is unconfigured, and the workspace is not asked", async () => {
    const w = world();
    const url = start(w, { cfg: readConfig({ STRATA_DATA_VOLUME: ENV.STRATA_DATA_VOLUME, STRATA_WAREHOUSE_ID: ENV.STRATA_WAREHOUSE_ID }) });
    expect((await ask(url, "rt")).body).toEqual({ source: "rt", state: "unconfigured", ready: false });
    expect((await ask(url, "lakebase")).body).toEqual({ source: "lakebase", state: "unconfigured", ready: false });
    expect(w.calls).toEqual([]);
  });

  test("a workspace that is down, refuses, or is not there is an unknown state, not an error", async () => {
    const down = world({ down: true });
    expect((await ask(start(down), "dbsql")).body).toEqual({ source: "dbsql", state: "unknown", ready: false });
    await new Promise<void>((r) => server?.close(() => r()));
    server = undefined;
    appCaches.reset();
    const refused = world({ status: 403 });
    expect((await ask(start(refused), "lakebase")).body).toEqual({ source: "lakebase", state: "unknown", ready: false });
    await new Promise<void>((r) => server?.close(() => r()));
    server = undefined;
    const local = world();
    expect((await ask(start(local, { auth: undefined }), "rt")).body).toEqual({ source: "rt", state: "unknown", ready: false });
    expect(local.calls).toEqual([]);
  });

  test("in recorded mode the workspace is never asked", async () => {
    const w = world({ dbsql: "STARTING" });
    const url = start(w);
    expect((await ask(url, "dbsql", { "x-strata-recorded": "1" })).body).toEqual({ source: "dbsql", state: "unknown", ready: false });
    expect((await ask(url, "lakebase", { "x-strata-recorded": "rehearsal-dev" })).body).toEqual({ source: "lakebase", state: "unknown", ready: false });
    expect(w.calls).toEqual([]);
    // and what it did not ask is not kept for the live page
    expect((await ask(url, "dbsql")).body).toMatchObject({ state: "starting" });
  });

  test("a source that is not an engine with a state is refused", async () => {
    const url = start(world());
    expect((await ask(url, "volume")).status).toBe(400);
    expect((await ask(url, "nope")).status).toBe(400);
    const none = await fetch(`${url}/api/engines/state`);
    expect(none.status).toBe(400);
  });

  test("a call that hangs gives up at 4 s", async () => {
    const clock = { t: 0 };
    const hang = (() => new Promise<Response>(() => undefined)) as unknown as typeof fetch;
    const url = start(world(), { fetch: hang }, clock);
    const t0 = Date.now();
    expect((await ask(url, "dbsql")).body).toEqual({ source: "dbsql", state: "unknown", ready: false });
    expect(Date.now() - t0).toBeGreaterThanOrEqual(3900);
    expect(Date.now() - t0).toBeLessThan(6000);
  }, 10_000);
});
