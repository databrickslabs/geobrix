import { execFileSync } from "node:child_process";
import { existsSync, readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, test } from "vitest";
import { acts as realActs, explainers as realExplainers } from "../data";
import { applyRoadmap, loadRoadmap, type RoadmapFile } from "../private/roadmap";
import type { Act, Explainer } from "../shell/types";

const here = dirname(fileURLToPath(import.meta.url));
const app = resolve(here, "../../..");

// A stand-in file with made-up content, for the mechanism only.
const FILE: RoadmapFile = {
  step: { id: "example-step", kind: "architecture", title: "Example", seconds: 30, explainer: "example-step" } as RoadmapFile["step"],
  explainer: { headline: "h", lead: "l" } as Explainer,
  items: [{ quarter: "Q1", title: "An item" }],
};
const arch = (): Act[] => [{ id: "architecture", title: "A", steps: [{ id: "architecture-overview" }, { id: "architecture-new" }, { id: "architecture-next" }] } as unknown as Act];

describe("the optional private roadmap step", () => {
  test("with no file the committed script has no such step", () => {
    const acts = arch();
    expect(applyRoadmap(acts, {}, null)).toBe(false);
    expect(acts[0].steps.map((s) => s.id)).toEqual(["architecture-overview", "architecture-new", "architecture-next"]);
    // The committed script and copy carry no roadmap step at all.
    expect(realActs.flatMap((a) => a.steps).map((s) => s.diagram)).not.toContain("whats-next");
    expect(JSON.stringify([realActs, realExplainers]).toLowerCase()).not.toContain("roadmap");
  });

  test("with the file the step comes in after what is new, as a skim step on the roadmap drawing", () => {
    const acts = arch();
    const ex: Record<string, Explainer> = {};
    expect(applyRoadmap(acts, ex, FILE)).toBe(true);
    expect(acts[0].steps.map((s) => s.id)).toEqual(["architecture-overview", "architecture-new", "example-step", "architecture-next"]);
    expect(acts[0].steps[2]).toMatchObject({ kind: "architecture", diagram: "whats-next", skim: true });
    expect(ex["example-step"]).toBeDefined();
    // Twice is once.
    expect(applyRoadmap(acts, ex, FILE)).toBe(false);
  });

  test("a server that says no, or answers badly, adds nothing", async () => {
    expect(await loadRoadmap((async () => new Response(null, { status: 204 })) as typeof fetch)).toBeNull();
    expect(await loadRoadmap((async () => new Response("{}", { status: 200 })) as typeof fetch)).toBeNull();
    expect(await loadRoadmap((async () => { throw new Error("offline"); }) as typeof fetch)).toBeNull();
    expect(await loadRoadmap((async () => new Response(JSON.stringify(FILE), { status: 200 })) as typeof fetch)).toMatchObject({ items: [{ quarter: "Q1" }] });
  });

  test("the private folder is ignored by git, and nothing in it is tracked or staged", () => {
    const ignore = readFileSync(resolve(app, ".gitignore"), "utf8");
    expect(ignore).toMatch(/^content\/private\/$/m);
    const run = (args: string[]) => execFileSync("git", args, { cwd: app, encoding: "utf8" }).trim();
    expect(run(["ls-files", "content/private"])).toBe("");
    expect(run(["diff", "--cached", "--name-only", "--", "content/private"])).toBe("");
    // A file there would be ignored.
    expect(() => run(["check-ignore", "-q", "content/private/roadmap.yaml"])).not.toThrow();
    expect(existsSync(resolve(app, "content/private/.gitkeep"))).toBe(false);
  });

  test("the bundle turns private content on from a variable that is off unless a target sets it", () => {
    const yml = readFileSync(resolve(app, "databricks.yml"), "utf8");
    expect(yml).toMatch(/name: STRATA_PRIVATE_CONTENT\s+value: \$\{var\.private_content\}/);
    expect(yml).toMatch(/private_content:\s+description:[^\n]*\n\s+default: "0"/);
    // It is not on in either target of the committed file.
    expect(yml).not.toMatch(/private_content: "1"/);
  });
});
