import { describe, expect, test } from "vitest";
import { makeEngineConnect, redactId } from "../routes/engineConnect";
import { readConfig } from "../config";

const ENV = {
  STRATA_DATA_VOLUME: "/Volumes/geospatial_docs/strata/data",
  STRATA_WAREHOUSE_ID: "1111111111111111",
  STRATA_RT_WAREHOUSE_ID: "2222222222222222",
  LAKEBASE_ENDPOINT: "projects/strata/branches/production/endpoints/primary",
  STRATA_LAKEBASE_SCHEMA: "public",
};
const SECRETS = { DATABRICKS_CLIENT_ID: "11111111-2222-3333-4444-555555555555", DATABRICKS_CLIENT_SECRET: "dose-very-secret-value", DATABRICKS_TOKEN: "dapi-token-value", PGPASSWORD: "pg-password-value", PGHOST: "ep-x.database.us-west-2.cloud.databricks.com" };

function deps(fetchImpl?: typeof fetch) {
  const env = { ...ENV, ...SECRETS };
  return { cfg: readConfig(env), env, auth: () => ({ host: "https://ws.example.com", authHeaders: async () => new Headers({ authorization: "Bearer dapi-token-value" }) }), fetch: fetchImpl };
}

const fakeFetch = (async (url: string) => {
  if (String(url).includes("/sql/warehouses/1111111111111111")) return Response.json({ name: "strata-sql", state: "RUNNING", warehouse_type: "PRO", cluster_size: "2X-Small", enable_serverless_compute: true });
  if (String(url).includes("/sql/warehouses/")) return Response.json({ name: "strata-rt", state: "STOPPED", warehouse_type: "REALTIME", cluster_size: "Small" });
  if (String(url).includes("/api/2.0/postgres/")) return Response.json({ status: { current_state: "IDLE", suspend_timeout_duration: "300s", autoscaling_limit_min_cu: 0.5, autoscaling_limit_max_cu: 1 } });
  return new Response("no", { status: 404 });
}) as unknown as typeof fetch;

describe("the engine connection details", () => {
  test("each engine says its endpoint, identity, grants, protocol, query and a snippet, from the app's configuration", async () => {
    const all = await makeEngineConnect(deps(fakeFetch)).all();
    expect(all.map((e) => e.id)).toEqual(["volume", "dbsql", "rt", "lakebase"]);
    const by = Object.fromEntries(all.map((e) => [e.id, e]));
    expect(by.volume.endpoint[0].value).toBe("/Volumes/geospatial_docs/strata/data/tiles");
    expect(by.dbsql.endpoint.find((r) => r.label === "Warehouse id")?.value).toBe("1111111111111111");
    expect(by.rt.endpoint.find((r) => r.label === "Warehouse id")?.value).toBe("2222222222222222");
    expect(by.dbsql.query).toBe("SELECT tile, tile_type FROM geospatial_docs.strata.tiles WHERE tile_id = :tile_id AND tileset = :tileset");
    expect(by.lakebase.endpoint.map((r) => r.value)).toContain("projects/strata/branches/production/endpoints/primary");
    expect(by.lakebase.query).toBe("SELECT tile_id, tile FROM public.tiles_mvt_sync WHERE tileset = $1 AND tile_id = ANY($2::bigint[])");
    expect(by.lakebase.endpoint.find((r) => r.label === "Tables")?.value).toContain("scale_tiles_naip_sync");
    const postgis = (await makeEngineConnect({ ...deps(fakeFetch), cfg: { ...readConfig({ ...ENV, STRATA_LAKEBASE_TILES: "postgis" }) } }).all()).find((e) => e.id === "lakebase");
    expect(postgis?.query).toContain("ST_AsMVT");
    for (const e of all) {
      expect(e.grants.length, e.id).toBeGreaterThan(0);
      expect(e.protocol.length, e.id).toBeGreaterThan(0);
      expect(e.identity.length, e.id).toBeGreaterThan(0);
      expect(e.snippet.code.length, e.id).toBeGreaterThan(10);
    }
  });

  test("the live state is read from the workspace, and a stopped warehouse is not fine", async () => {
    const by = Object.fromEntries((await makeEngineConnect(deps(fakeFetch)).all()).map((e) => [e.id, e]));
    expect(by.dbsql.live[0]).toMatchObject({ ok: true });
    expect(by.dbsql.live[0].value).toContain("strata-sql");
    expect(by.rt.live[0]).toMatchObject({ ok: false });
    expect(by.rt.live[0].value).toContain("STOPPED");
    expect(by.lakebase.live[0].value).toContain("IDLE");
    expect(by.lakebase.live[0].value).toContain("suspends after 300s");
  });

  test("no secret, token or password is ever in the answer, and the service principal is shown by its start", async () => {
    const text = JSON.stringify(await makeEngineConnect(deps(fakeFetch)).all());
    for (const secret of ["dose-very-secret-value", "dapi-token-value", "pg-password-value", "11111111-2222-3333-4444-555555555555"]) expect(text).not.toContain(secret);
    expect(text).toContain("11111111...");
    expect(redactId(undefined)).toBe("(set by Databricks Apps)");
  });

  test("a failing workspace call says the state is unknown, and does not fail the card", async () => {
    const down = (async () => Promise.reject(new Error("offline"))) as unknown as typeof fetch;
    const all = await makeEngineConnect(deps(down)).all();
    expect(all.find((e) => e.id === "dbsql")?.live[0].value).toContain("state unknown");
    expect(all).toHaveLength(4);
  });

  test("an app with no RT warehouse and no Lakebase says so", async () => {
    const d = deps(fakeFetch);
    const cfg = readConfig({ STRATA_DATA_VOLUME: ENV.STRATA_DATA_VOLUME, STRATA_WAREHOUSE_ID: ENV.STRATA_WAREHOUSE_ID });
    const all = await makeEngineConnect({ ...d, cfg }).all();
    expect(all.find((e) => e.id === "rt")?.live[0]).toMatchObject({ ok: false, value: "not set in this app" });
    expect(all.find((e) => e.id === "lakebase")?.live[0].ok).toBe(false);
  });

  test("with an RT recording the card says the answers are recorded", async () => {
    const d = deps(fakeFetch);
    const cfg = { ...d.cfg, rtRecording: "rehearsal-dev" };
    const rt = (await makeEngineConnect({ ...d, cfg }).all()).find((e) => e.id === "rt");
    expect(rt?.live.at(-1)?.value).toContain("recording rehearsal-dev");
  });
});
