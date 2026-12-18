import { execFileSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { describe, expect, test } from "vitest";
import { parse } from "yaml";
import { builtModules, startPath } from "../../scripts/check_start_path.mjs";
import { bootRecordingName, ENGINE_MODES, normalizeHost, parseVolume, readConfig, recordingsDirOf, rtRecordingOf } from "../config";

const APP = path.resolve(__dirname, "../..");
const read = (f: string) => readFileSync(path.join(APP, f), "utf8");

describe("the built client", () => {
  // A light build of the client into a temporary folder, so this never depends on a `dist` that may not be there.
  test("ships the MapLibre worker as a file, so the map can parse tiles", () => {
    const out = mkdtempSync(path.join(os.tmpdir(), "strata-client-"));
    execFileSync("node", ["scripts/extract_sources.mjs"], { cwd: APP, stdio: "pipe" });
    execFileSync("pnpm", ["exec", "vite", "build", "--outDir", out, "--emptyOutDir"], { cwd: APP, stdio: "pipe" });
    const assets = readdirSync(path.join(out, "assets"));
    expect(assets.filter((f) => /^maplibre-gl-worker.*\.mjs$/.test(f))).not.toEqual([]);
  }, 180_000);
});

describe("the server configuration", () => {
  test("no RT recording is none, empty, unset or a name that is not a safe file name; a recording is its name", () => {
    for (const none of [undefined, "", "none", "-", "../x", "a b"]) expect(rtRecordingOf(none), String(none)).toBeUndefined();
    expect(rtRecordingOf("rehearsal-dev-20261213")).toBe("rehearsal-dev-20261213");
    expect(readConfig({ STRATA_RT_RECORDING: "none" }).rtRecording).toBeUndefined();
    expect(readConfig({ STRATA_RT_RECORDING: "rt-rec" }).rtRecording).toBe("rt-rec");
  });

  test("the bundle never gives the app an empty STRATA_RT_RECORDING: a Databricks App refuses an env var with no value", () => {
    const bundle = parse(readFileSync(path.resolve(__dirname, "../../databricks.yml"), "utf8"));
    expect(bundle.variables.rt_recording.default).toBe("none");
  });

  test("a volume path gives the catalog, the schema and the tiles folder", () => {
    const c = readConfig({ STRATA_DATA_VOLUME: "/Volumes/geospatial_catalog/strata/data" });
    expect(c).toMatchObject({ catalog: "geospatial_catalog", schema: "strata", schemaFqn: "geospatial_catalog.strata", tilesDir: "/Volumes/geospatial_catalog/strata/data/tiles" });
  });

  test("the rehearsal is off unless STRATA_REHEARSAL=1", () => {
    expect(readConfig({}).rehearsal).toBe(false);
    expect(readConfig({ STRATA_REHEARSAL: "0" }).rehearsal).toBe(false);
    expect(readConfig({ STRATA_REHEARSAL: "1" }).rehearsal).toBe(true);
  });

  test("STRATA_RECORD=1 records under a dated name, and replaces a recording only when STRATA_RECORD_OVERWRITE=1", () => {
    const at = new Date(2026, 11, 12, 9, 5, 7);
    expect(bootRecordingName({ recordName: "rehearsal-dev", recordOverwrite: false }, at)).toBe("rehearsal-dev-20261212-090507");
    expect(bootRecordingName({ recordName: "rehearsal-dev", recordOverwrite: true }, at)).toBe("rehearsal-dev");
    expect(readConfig({ STRATA_RECORD_OVERWRITE: "1" }).recordOverwrite).toBe(true);
    expect(readConfig({}).recordOverwrite).toBe(false);
  });

  test("STRATA_RECORDINGS_DIR must be a Volume path; any other folder is ignored and the reason is kept", () => {
    expect(recordingsDirOf("/Volumes/c/s/v/rec/", undefined)).toEqual({ dir: "/Volumes/c/s/v/rec" });
    expect(recordingsDirOf("/tmp/rec", "/Volumes/c/s/v")).toEqual({ problem: expect.stringContaining("must be a Volume path") });
    expect(recordingsDirOf(undefined, "/Volumes/c/s/v")).toEqual({ dir: "/Volumes/c/s/v/recordings" });
    expect(recordingsDirOf("", undefined)).toEqual({});
    const c = readConfig({ STRATA_DATA_VOLUME: "/Volumes/c/s/v", STRATA_RECORDINGS_DIR: "/tmp/x" });
    expect(c.recordingsDir).toBeUndefined();
    expect(c.recordingsDirProblem).toContain("/tmp/x");
  });

  test("recordings go to <volume>/recordings, or where STRATA_RECORDINGS_DIR says; STRATA_RECORD=1 starts a rehearsal", () => {
    expect(readConfig({ STRATA_DATA_VOLUME: "/Volumes/c/strata/data" })).toMatchObject({ recordingsDir: "/Volumes/c/strata/data/recordings", record: false, recordName: "rehearsal-dev" });
    expect(readConfig({ STRATA_DATA_VOLUME: "/Volumes/c/strata/data", STRATA_RECORDINGS_DIR: "/Volumes/c/strata/other/rec", STRATA_RECORD: "1", STRATA_RECORD_NAME: "run" })).toMatchObject({ recordingsDir: "/Volumes/c/strata/other/rec", record: true, recordName: "run" });
    expect(readConfig({}).recordingsDir).toBeUndefined();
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

describe("the bundle's app config", () => {
  const bundle = parse(read("databricks.yml")) as {
    variables: Record<string, unknown>;
    resources: {
      apps: {
        strata: {
          config: { command: string[]; env: { name: string; value_from?: string; value?: string }[] };
          resources: { name: string; sql_warehouse?: { permission: string }; uc_securable?: { securable_type: string; permission: string }; postgres?: { branch: string; database: string; permission: string } }[];
        };
      };
    };
  };
  const app = bundle.resources.apps.strata.config;
  const resources = bundle.resources.apps.strata.resources;

  // A bundle config replaces the whole env of an app.yaml: a target that adds one variable leaves the app with that
  // variable alone, and it stops at start for want of a warehouse. So there is one env list, in the bundle.
  test("there is no app.yaml: the command and the env are the bundle's", () => {
    expect(existsSync(path.join(APP, "app.yaml"))).toBe(false);
    expect(app.command).toEqual(["node", "dist/server/index.js"]);
  });

  test("every value_from names an app resource of the bundle", () => {
    const names = new Set(resources.map((r) => r.name));
    for (const e of app.env.filter((x) => x.value_from)) expect(names.has(e.value_from!), `${e.name} <- ${e.value_from}`).toBe(true);
  });

  test("the server reads the variables the config sets", () => {
    const set = new Set(app.env.map((e) => e.name));
    for (const n of ["STRATA_WAREHOUSE_ID", "STRATA_RT_WAREHOUSE_ID", "STRATA_DATA_VOLUME"]) expect(set.has(n), n).toBe(true);
  });

  test("the app can use both warehouses and read the volume", () => {
    const by = Object.fromEntries(resources.map((r) => [r.name, r]));
    expect(by["sql-warehouse-id"].sql_warehouse?.permission).toBe("CAN_USE");
    expect(by["rt-warehouse-id"].sql_warehouse?.permission).toBe("CAN_USE");
    expect(by["data-volume"].uc_securable).toMatchObject({ securable_type: "VOLUME", permission: "${var.volume_permission}" });
  });

  test("dev rehearses and writes recordings; run reads the volume and does not rehearse", () => {
    type Target = { variables?: Record<string, string>; resources?: unknown };
    const targets = (bundle as unknown as { targets: Record<string, Target> }).targets;
    const vars = bundle.variables as Record<string, { default?: string }>;
    expect(vars.volume_permission.default).toBe("READ_VOLUME");
    expect(vars.rehearsal.default).toBe("0");
    expect(targets.dev.variables).toMatchObject({ volume_permission: "WRITE_VOLUME", rehearsal: "1" });
    expect(targets.run.variables).toMatchObject({ volume_permission: "READ_VOLUME", rehearsal: "0" });
    // a target that sets its own config would replace the shared env again
    expect(targets.dev.resources).toBeUndefined();
    expect(targets.run.resources).toBeUndefined();
    expect(app.env.find((e) => e.name === "STRATA_REHEARSAL")).toEqual({ name: "STRATA_REHEARSAL", value: "${var.rehearsal}" });
  });

  test("the app has a Lakebase database it can connect to, and its endpoint reaches the server", () => {
    const by = Object.fromEntries(resources.map((r) => [r.name, r]));
    expect(by.postgres.postgres).toMatchObject({ branch: "${var.lakebase_branch}", database: "${var.lakebase_database}", permission: "CAN_CONNECT_AND_CREATE" });
    expect(app.env.find((e) => e.name === "LAKEBASE_ENDPOINT")?.value_from).toBe("postgres");
    for (const v of ["lakebase_branch", "lakebase_database"]) expect(bundle.variables, v).toHaveProperty(v);
  });

  test("the producer's credentials are not in the config: Databricks Apps sets the app's own", () => {
    expect(app.env.map((e) => e.name)).not.toContain("DATABRICKS_CLIENT_SECRET");
    expect(read("databricks.yml")).not.toMatch(/secret.*:\s*\S{16,}/i);
  });

  test("no workspace id or host is committed: the values are bundle variables", () => {
    const text = read("databricks.yml");
    expect(text).not.toMatch(/[0-9a-f]{16}/);
    expect(text).not.toMatch(/https:\/\/[a-z0-9-]+\.cloud\.databricks\.com/);
    for (const v of ["catalog", "schema", "volume", "warehouse_id", "rt_warehouse_id"]) expect(bundle.variables, v).toHaveProperty(v);
  });
});

describe("the start path", () => {
  const bundleYaml = read("databricks.yml");

  test("the file the app's command starts is the file tsc writes for server/index.ts", () => {
    const tsconfig = JSON.parse(read("tsconfig.server.json")) as { compilerOptions: { outDir: string; rootDir?: string } };
    const { outDir, rootDir = "." } = tsconfig.compilerOptions;
    const written = path.posix.join(outDir.replace(/^\.\//, ""), path.posix.relative(rootDir, "server/index.ts")).replace(/\.ts$/, ".js");
    expect(startPath(bundleYaml)).toBe(written);
  });

  test("startPath reads the script from the command", () => {
    expect(startPath("command:\n  - node\n  - dist/server/index.js\n")).toBe("dist/server/index.js");
    expect(startPath("resources:\n  apps:\n    a:\n      config:\n        command: [node, out/main.mjs]\n")).toBe("out/main.mjs");
    expect(() => startPath("resources:\n  apps:\n    a:\n      name: a\n")).toThrow();
    expect(() => startPath("command: node x")).toThrow();
    expect(() => startPath("command:\n  - pnpm\n  - start\n")).toThrow();
  });

  // The compiled server is an ES module run by Node: a relative import without its extension, or a JSON import
  // without an import attribute, fails at start. These are checked from the source, with no build needed.
  const serverSources = (dir: string): string[] =>
    readdirSync(dir, { withFileTypes: true }).flatMap((d) => (d.isDirectory() ? (d.name === "__tests__" ? [] : serverSources(path.join(dir, d.name))) : d.name.endsWith(".ts") ? [path.join(dir, d.name)] : []));
  const specifiers = (text: string): string[] => [...text.matchAll(/(?:\bfrom\s+|\bimport\s*\(\s*|\bimport\s+)["']([^"']+)["']/g)].map((m) => m[1]);

  test("every relative import under server/ ends in .js", () => {
    const files = serverSources(path.join(APP, "server"));
    expect(files.length).toBeGreaterThan(15);
    for (const f of files) {
      for (const spec of specifiers(readFileSync(f, "utf8")).filter((x) => x.startsWith("."))) expect(spec, `${path.relative(APP, f)}`).toMatch(/\.js$/);
    }
  });

  test("the check sees a relative import without its extension", () => {
    expect(specifiers("import { a } from './x';\nimport b from '../y.js';\nconst m = await import('./z');")).toEqual(["./x", "../y.js", "./z"]);
  });

  test("no server module imports a JSON file", () => {
    for (const f of serverSources(path.join(APP, "server"))) expect(specifiers(readFileSync(f, "utf8")).filter((x) => x.endsWith(".json")), f).toEqual([]);
  });

  test("the build check lists every built module but the entry point, and reports one Node cannot load", () => {
    const dir = mkdtempSync(path.join(os.tmpdir(), "strata-dist-"));
    mkdirSync(path.join(dir, "routes"));
    mkdirSync(path.join(dir, "dev"));
    writeFileSync(path.join(dir, "index.js"), "throw new Error('would start the app');");
    writeFileSync(path.join(dir, "dev", "fake.js"), "throw new Error('dev only');");
    writeFileSync(path.join(dir, "good.js"), "export const a = 1;");
    writeFileSync(path.join(dir, "routes", "bad.js"), "import { a } from '../good';\nexport const b = a;");
    expect(builtModules(dir).map((p) => path.relative(dir, p)).sort()).toEqual(["good.js", path.join("routes", "bad.js")]);
    // In a plain Node process, not in vitest (whose loader would resolve the missing extension for us).
    const script = pathToFileURL(path.join(APP, "scripts/check_start_path.mjs")).href;
    const out = execFileSync(process.execPath, ["--input-type=module", "-e", `const m = await import(${JSON.stringify(script)}); console.log(JSON.stringify(await m.loadBuiltModules(${JSON.stringify(dir)})));`], { encoding: "utf8" });
    const failures = JSON.parse(out) as string[];
    expect(failures).toHaveLength(1);
    expect(failures[0]).toMatch(/^routes\/bad\.js: .*Cannot find module/);
  });

  // `pnpm build` ends with this script: when a build exists, the script passes on it.
  test.runIf(existsSync(path.join(APP, "dist/server")))("the built server passes the build check", () => {
    expect(() => execFileSync(process.execPath, [path.join(APP, "scripts/check_start_path.mjs")], { stdio: "pipe" })).not.toThrow();
  });

  // After `pnpm build` the file exists; `pnpm build` itself ends with scripts/check_start_path.mjs.
  test.runIf(existsSync(path.join(APP, "dist")))("a built dist holds the start file", () => {
    expect(existsSync(path.join(APP, startPath(bundleYaml)))).toBe(true);
  });
});
