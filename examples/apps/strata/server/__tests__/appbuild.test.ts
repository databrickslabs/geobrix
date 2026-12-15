// The build the Databricks Apps compute runs: the app folder and nothing above it, so no repo files to look at. The drawer's code
// travels as client/src/generated/sources.json, copied out of the repo before the upload. These tests copy the app to a folder
// with no repo above it and run the real build there.
import { execFileSync } from "node:child_process";
import { cpSync, existsSync, mkdtempSync, readdirSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { actsProblems, MISSING_SOURCES } from "../../scripts/checkActs";

const APP = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");
const SKIP = new Set(["node_modules", "dist", "e2e", "test-results", "slides", ".git"]);

let root: string;
beforeAll(() => {
  root = mkdtempSync(path.join(tmpdir(), "strata-apps-"));
});
afterAll(() => rmSync(root, { recursive: true, force: true }));

/** A copy of the app as the Apps build sees it: no repo above it, the generated sources shipped or not. */
function copyApp(name: string, o: { sources: boolean }): string {
  const dir = path.join(root, name, "app");
  cpSync(APP, dir, { recursive: true, filter: (src) => !SKIP.has(path.basename(src)) && !(path.basename(src) === "sources.json" && !o.sources) });
  symlinkSync(path.join(APP, "node_modules"), path.join(dir, "node_modules"), "dir");
  return dir;
}

const vite = (dir: string) => {
  try {
    const out = execFileSync(path.join(dir, "node_modules/.bin/vite"), ["build"], { cwd: dir, encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] });
    return { code: 0, out };
  } catch (e) {
    const x = e as { stdout?: string; stderr?: string; status?: number };
    return { code: x.status ?? 1, out: `${x.stdout ?? ""}${x.stderr ?? ""}` };
  }
};

describe("a build with no repo above the app", () => {
  test("the copy really has no repo above it", () => {
    const dir = copyApp("none", { sources: true });
    expect(existsSync(path.resolve(dir, "../../../examples/notebooks"))).toBe(false);
    expect(existsSync(path.resolve(dir, "../../../python"))).toBe(false);
  });

  test("succeeds when the generated sources are shipped, without looking for a single repo file", () => {
    const dir = copyApp("ok", { sources: true });
    expect(existsSync(path.join(dir, "client/src/generated/sources.json"))).toBe(true);
    const built = vite(dir);
    expect(built.out).not.toMatch(/does not exist/);
    expect(built.code, built.out).toBe(0);
    expect(existsSync(path.join(dir, "dist/client/index.html"))).toBe(true);
  }, 120_000);

  test("fails with a plain message that names the extract step when the generated sources are not shipped", () => {
    const dir = copyApp("missing", { sources: false });
    expect(existsSync(path.join(dir, "client/src/generated/sources.json"))).toBe(false);
    const built = vite(dir);
    expect(built.code).not.toBe(0);
    expect(built.out).toContain("sources.json is missing");
    expect(built.out).toContain('run "pnpm extract"');
    expect(built.out).toContain("gbx:app:deploy");
    expect(existsSync(path.join(dir, "dist/client/index.html"))).toBe(false);
  }, 120_000);

  test("the build script names the same step when the sources are not shipped (the extract step of pnpm build)", () => {
    const dir = copyApp("missing2", { sources: false });
    try {
      execFileSync("node", ["scripts/extract_sources.mjs"], { cwd: dir, encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] });
      throw new Error("the extract step should have failed");
    } catch (e) {
      const x = e as { stderr?: string; status?: number };
      expect(x.status).toBe(1);
      expect(x.stderr).toContain('run "pnpm extract"');
    }
  });

  test("still fails a bad script there: a step with no seconds, an act with minutes that disagree, a target with no headline", () => {
    const dir = copyApp("broken", { sources: true });
    const file = path.join(dir, "content/acts.yaml");
    let yaml = readFileSync(file, "utf8");
    yaml = yaml.replace("        seconds: 75\n", "").replace("    title: Registration\n", "    title: Registration\n    minutes: 9\n").replace(/^ {12}headline: "Aerial tiles from NAIP"\n/m, "");
    writeFileSync(file, yaml);
    const built = vite(dir);
    expect(built.code).not.toBe(0);
    expect(built.out).toMatch(/step ras-tiles: needs seconds/);
    expect(built.out).toMatch(/target imagery: needs a headline/);
    expect(built.out).not.toMatch(/does not exist/);
  }, 120_000);

  test("fails an entry that the shipped sources do not hold (an act script changed after the extract)", () => {
    const dir = copyApp("stale", { sources: true });
    const file = path.join(dir, "content/acts.yaml");
    writeFileSync(file, readFileSync(file, "utf8").replace('start: "def pyramid_frame"', 'start: "def pyramid_frame_v2"'));
    const built = vite(dir);
    expect(built.code).not.toBe(0);
    expect(built.out).toMatch(/step ras-tiles: no code was extracted for the drawer entry .*def pyramid_frame_v2/);
    expect(built.out).toContain('Run "pnpm extract"');
  }, 120_000);
});

describe("the check itself", () => {
  test("the app in the repo is clean", () => {
    expect(actsProblems(APP)).toEqual([]);
  });
  test("a folder with no sources file says so, and names the step", () => {
    const dir = path.join(root, "bare");
    cpSync(path.join(APP, "content"), path.join(dir, "content"), { recursive: true });
    expect(actsProblems(dir)).toEqual([MISSING_SOURCES]);
  });
});

test("every file the client imports from generated/ is in the bundle's sync include, so the build on compute has it", () => {
  const bundle = readFileSync(path.join(APP, "databricks.yml"), "utf8");
  const imports = new Set<string>();
  const walk = (dir: string) => {
    for (const f of readdirSync(dir, { withFileTypes: true })) {
      if (f.isDirectory()) walk(path.join(dir, f.name));
      else if (/\.(ts|tsx)$/.test(f.name)) for (const m of readFileSync(path.join(dir, f.name), "utf8").matchAll(/from\s+"(?:\.\.?\/)+generated\/([\w-]+\.json)"/g)) imports.add(m[1]);
    }
  };
  walk(path.join(APP, "client/src"));
  expect([...imports].length).toBeGreaterThan(0);
  for (const f of imports) expect(bundle, `generated/${f} is not in databricks.yml sync.include`).toContain(`- client/src/generated/${f}`);
});
