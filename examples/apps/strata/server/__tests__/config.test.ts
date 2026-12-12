import { execFileSync } from "node:child_process";
import { existsSync, readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { describe, expect, test } from "vitest";
import { parse } from "yaml";
import { startPath } from "../../scripts/check_start_path.mjs";
import { ENGINE_MODES, normalizeHost, parseVolume, readConfig } from "../config";

const APP = path.resolve(__dirname, "../..");
const read = (f: string) => readFileSync(path.join(APP, f), "utf8");

describe("the server configuration", () => {
  test("a volume path gives the catalog, the schema and the tiles folder", () => {
    const c = readConfig({ STRATA_DATA_VOLUME: "/Volumes/geospatial_catalog/strata/data" });
    expect(c).toMatchObject({ catalog: "geospatial_catalog", schema: "strata", schemaFqn: "geospatial_catalog.strata", tilesDir: "/Volumes/geospatial_catalog/strata/data/tiles" });
  });

  test("a three-part volume name works the same", () => {
    expect(parseVolume("c.s.v")).toEqual({ catalog: "c", schema: "s", volume: "v", path: "/Volumes/c/s/v" });
    expect(readConfig({ STRATA_DATA_VOLUME: "c.s.v" }).tilesDir).toBe("/Volumes/c/s/v/tiles");
  });

  test("a value that is not a volume is ignored", () => {
    expect(parseVolume("nonsense")).toBeUndefined();
    expect(parseVolume(undefined)).toBeUndefined();
    expect(readConfig({}).tilesDir).toBeUndefined();
    expect(readConfig({}).schemaFqn).toBe("strata");
  });

  test("a value set on its own wins over the volume", () => {
    const c = readConfig({ STRATA_DATA_VOLUME: "/Volumes/a/b/c", STRATA_CATALOG: "x", STRATA_SCHEMA: "y", STRATA_TILES_DIR: "/Volumes/x/y/z/t" });
    expect(c).toMatchObject({ catalog: "x", schema: "y", schemaFqn: "x.y", tilesDir: "/Volumes/x/y/z/t" });
  });

  test("with a catalog and no volume the tiles folder is <catalog>/<schema>/data/tiles", () => {
    expect(readConfig({ STRATA_CATALOG: "c" }).tilesDir).toBe("/Volumes/c/strata/data/tiles");
  });

  test("the warehouses: STRATA_WAREHOUSE_ID wins over the AppKit one, RT is its own", () => {
    expect(readConfig({ DATABRICKS_WAREHOUSE_ID: "a" }).warehouseId).toBe("a");
    expect(readConfig({ DATABRICKS_WAREHOUSE_ID: "a", STRATA_WAREHOUSE_ID: "b", STRATA_RT_WAREHOUSE_ID: "r" })).toMatchObject({ warehouseId: "b", rtWarehouseId: "r" });
  });
});

describe("the live settings", () => {
  test("the replay reads <volume>/replay, or the file that is named", () => {
    expect(readConfig({ STRATA_DATA_VOLUME: "/Volumes/c/s/v" })).toMatchObject({ volumeDir: "/Volumes/c/s/v", replayFile: undefined });
    expect(readConfig({ STRATA_REPLAY_FILE: "/Volumes/c/s/v/replay/usgs_x.jsonl" }).replayFile).toBe("/Volumes/c/s/v/replay/usgs_x.jsonl");
  });

  test("the Zerobus producer is the app's own service principal; a setting of its own wins", () => {
    expect(readConfig({ DATABRICKS_CLIENT_ID: "app-id", DATABRICKS_CLIENT_SECRET: "app-secret" })).toMatchObject({ zerobusClientId: "app-id", zerobusClientSecret: "app-secret" });
    expect(readConfig({ DATABRICKS_CLIENT_ID: "a", STRATA_ZEROBUS_CLIENT_ID: "b", STRATA_ZEROBUS_CLIENT_SECRET: "s" })).toMatchObject({ zerobusClientId: "b", zerobusClientSecret: "s" });
    expect(readConfig({}).zerobusClientId).toBeUndefined();
  });

  test("a burst is capped at 100 users and 30 seconds unless the caps are set", () => {
    expect(readConfig({}).burstCaps).toEqual({ users: 100, seconds: 30 });
    expect(readConfig({ STRATA_BURST_MAX_USERS: "20", STRATA_BURST_MAX_SECONDS: "5" }).burstCaps).toEqual({ users: 20, seconds: 5 });
    expect(readConfig({ STRATA_BURST_MAX_USERS: "-1", STRATA_BURST_MAX_SECONDS: "x" }).burstCaps).toEqual({ users: 100, seconds: 30 });
  });

  test("Lakebase is on only when the app has its endpoint", () => {
    expect(readConfig({}).lakebaseEndpoint).toBeUndefined();
    expect(readConfig({ LAKEBASE_ENDPOINT: "projects/p/branches/b/endpoints/e" }).lakebaseEndpoint).toBe("projects/p/branches/b/endpoints/e");
  });
});

describe("the engine modes", () => {
  test("RT runs a tile as one synchronous call and DBSQL is polled and cancelled by id", () => {
    expect(ENGINE_MODES).toEqual({ rt: "sync", dbsql: "poll" });
  });
});

describe("the workspace host", () => {
  test("a bare host name gets https://", () => {
    expect(normalizeHost("dbc-1234.cloud.databricks.com")).toBe("https://dbc-1234.cloud.databricks.com");
  });

  test("a host with its scheme is kept, without the trailing slash", () => {
    expect(normalizeHost("https://adb-1.azuredatabricks.net/")).toBe("https://adb-1.azuredatabricks.net");
    expect(normalizeHost("http://localhost:8080")).toBe("http://localhost:8080");
    expect(normalizeHost("  https://h.example.com//  ")).toBe("https://h.example.com");
  });

  test("an empty host is undefined", () => {
    expect(normalizeHost(undefined)).toBeUndefined();
    expect(normalizeHost("  ")).toBeUndefined();
  });

  test("a bare host builds a URL that fetch accepts", () => {
    expect(() => new URL(`${normalizeHost("h.example.com")}/api/2.0/sql/statements/`)).not.toThrow();
    expect(() => new URL("h.example.com/api/2.0/sql/statements/")).toThrow();
  });
});

describe("app.yaml and the bundle", () => {
  const app = parse(read("app.yaml")) as { command: string[]; env: { name: string; valueFrom?: string; value?: string }[] };
  const bundle = parse(read("databricks.yml")) as {
    variables: Record<string, unknown>;
    resources: { apps: { strata: { resources: { name: string; sql_warehouse?: { permission: string }; uc_securable?: { securable_type: string; permission: string }; postgres?: { branch: string; database: string; permission: string } }[] } } };
  };
  const resources = bundle.resources.apps.strata.resources;

  test("every valueFrom names an app resource of the bundle", () => {
    const names = new Set(resources.map((r) => r.name));
    for (const e of app.env.filter((x) => x.valueFrom)) expect(names.has(e.valueFrom!), `${e.name} <- ${e.valueFrom}`).toBe(true);
  });

  test("the server reads the variables app.yaml sets", () => {
    const set = new Set(app.env.map((e) => e.name));
    for (const n of ["STRATA_WAREHOUSE_ID", "STRATA_RT_WAREHOUSE_ID", "STRATA_DATA_VOLUME"]) expect(set.has(n), n).toBe(true);
  });

  test("the app can use both warehouses and read the volume", () => {
    const by = Object.fromEntries(resources.map((r) => [r.name, r]));
    expect(by["sql-warehouse-id"].sql_warehouse?.permission).toBe("CAN_USE");
    expect(by["rt-warehouse-id"].sql_warehouse?.permission).toBe("CAN_USE");
    expect(by["data-volume"].uc_securable).toMatchObject({ securable_type: "VOLUME", permission: "READ_VOLUME" });
  });

  test("the app has a Lakebase database it can connect to, and its endpoint reaches the server", () => {
    const by = Object.fromEntries(resources.map((r) => [r.name, r]));
    expect(by.postgres.postgres).toMatchObject({ branch: "${var.lakebase_branch}", database: "${var.lakebase_database}", permission: "CAN_CONNECT_AND_CREATE" });
    expect(app.env.find((e) => e.name === "LAKEBASE_ENDPOINT")?.valueFrom).toBe("postgres");
    for (const v of ["lakebase_branch", "lakebase_database"]) expect(bundle.variables, v).toHaveProperty(v);
  });

  test("the producer's credentials are not in app.yaml: Databricks Apps sets the app's own", () => {
    expect(app.env.map((e) => e.name)).not.toContain("DATABRICKS_CLIENT_SECRET");
    expect(read("app.yaml")).not.toMatch(/secret.*:\s*\S{16,}/i);
  });

  test("no workspace id or host is committed: the values are bundle variables", () => {
    const text = read("databricks.yml") + read("app.yaml");
    expect(text).not.toMatch(/[0-9a-f]{16}/);
    expect(text).not.toMatch(/https:\/\/[a-z0-9-]+\.cloud\.databricks\.com/);
    for (const v of ["catalog", "schema", "volume", "warehouse_id", "rt_warehouse_id"]) expect(bundle.variables, v).toHaveProperty(v);
  });
});

describe("the start path", () => {
  const appYaml = read("app.yaml");

  test("the file app.yaml starts is the file tsc writes for server/index.ts", () => {
    const tsconfig = JSON.parse(read("tsconfig.server.json")) as { compilerOptions: { outDir: string; rootDir?: string } };
    const { outDir, rootDir = "." } = tsconfig.compilerOptions;
    const written = path.posix.join(outDir.replace(/^\.\//, ""), path.posix.relative(rootDir, "server/index.ts")).replace(/\.ts$/, ".js");
    expect(startPath(appYaml)).toBe(written);
  });

  test("startPath reads the script from the command", () => {
    expect(startPath("command:\n  - node\n  - dist/server/index.js\n")).toBe("dist/server/index.js");
    expect(() => startPath("command: node x")).toThrow();
    expect(() => startPath("command:\n  - pnpm\n  - start\n")).toThrow();
  });

  // The compiled server is an ES module run by Node: a JSON import without an import attribute fails at start.
  test("no server module imports a JSON file", () => {
    const files = (dir: string): string[] =>
      readdirSync(dir, { withFileTypes: true }).flatMap((d) => (d.isDirectory() ? (["__tests__", "dev"].includes(d.name) ? [] : files(path.join(dir, d.name))) : d.name.endsWith(".ts") ? [path.join(dir, d.name)] : []));
    for (const f of files(path.join(APP, "server"))) expect(readFileSync(f, "utf8"), f).not.toMatch(/from\s+["'][^"']+\.json["']/);
  });

  test.runIf(existsSync(path.join(APP, "dist/server")))("every built server module loads in Node as an ES module", () => {
    const mods = ["routes/engines", "routes/lakebase", "routes/replay", "routes/live", "routes/strata", "wiring", "replay/zerobus", "replay/source", "aoi", "config"];
    for (const m of mods) {
      const url = pathToFileURL(path.join(APP, "dist/server", `${m}.js`)).href;
      expect(() => execFileSync(process.execPath, ["--input-type=module", "-e", `await import(${JSON.stringify(url)})`], { stdio: "pipe" }), m).not.toThrow();
    }
  });

  // After `pnpm build` the file exists; `pnpm build` itself ends with scripts/check_start_path.mjs.
  test.runIf(existsSync(path.join(APP, "dist")))("a built dist holds the start file", () => {
    expect(existsSync(path.join(APP, startPath(appYaml)))).toBe(true);
  });
});
