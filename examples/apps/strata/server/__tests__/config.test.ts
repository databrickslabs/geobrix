import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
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
    resources: { apps: { strata: { resources: { name: string; sql_warehouse?: { permission: string }; uc_securable?: { securable_type: string; permission: string } }[] } } };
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

  // After `pnpm build` the file exists; `pnpm build` itself ends with scripts/check_start_path.mjs.
  test.runIf(existsSync(path.join(APP, "dist")))("a built dist holds the start file", () => {
    expect(existsSync(path.join(APP, startPath(appYaml)))).toBe(true);
  });
});
