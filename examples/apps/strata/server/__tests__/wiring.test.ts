import { describe, expect, test } from "vitest";
import { readConfig } from "../config";
import { buildReplay, type WorkspaceAuth } from "../wiring";
import { fakeZerobus } from "./helpers";

const auth = (): WorkspaceAuth => ({ host: "https://ws.example.test", authHeaders: async () => new Headers() });
const env = { STRATA_DATA_VOLUME: "/Volumes/c/s/v", DATABRICKS_CLIENT_ID: "id", DATABRICKS_CLIENT_SECRET: "secret" };

describe("the replay is set up only with what it needs", () => {
  test("a workspace, a catalog, the app's service principal and a replay folder", () => {
    expect(buildReplay({ cfg: readConfig(env), auth }).replay).not.toBeNull();
  });

  test.each([
    ["no workspace", { cfg: readConfig(env) }, /workspace/],
    ["no catalog", { cfg: readConfig({ DATABRICKS_CLIENT_ID: "a", DATABRICKS_CLIENT_SECRET: "b" }), auth }, /catalog/],
    ["no service principal", { cfg: readConfig({ STRATA_DATA_VOLUME: "/Volumes/c/s/v" }), auth }, /service principal/],
    ["no replay folder", { cfg: readConfig({ STRATA_CATALOG: "c", DATABRICKS_CLIENT_ID: "a", DATABRICKS_CLIENT_SECRET: "b" }), auth }, /replay file/],
  ])("%s: off, and says why", (_n, deps, why) => {
    const r = buildReplay(deps as never);
    expect(r.replay).toBeNull();
    expect(r.unavailable).toMatch(why);
  });

  test("a replay file that is named stands in for the folder", () => {
    const cfg = readConfig({ STRATA_CATALOG: "c", STRATA_REPLAY_FILE: "/Volumes/c/s/v/replay/usgs_1.jsonl", DATABRICKS_CLIENT_ID: "a", DATABRICKS_CLIENT_SECRET: "b" });
    expect(buildReplay({ cfg, auth }).replay).not.toBeNull();
  });

  test("a fake Zerobus needs no credentials", () => {
    expect(buildReplay({ cfg: readConfig({ STRATA_DATA_VOLUME: "/Volumes/c/s/v" }), auth, zerobus: fakeZerobus() }).replay).not.toBeNull();
  });
});
