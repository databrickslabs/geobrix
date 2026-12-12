import { readFileSync, existsSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, test } from "vitest";
import { parse } from "yaml";
import { validateActs, validateExplainers } from "../shell/content";

const APP = resolve(dirname(fileURLToPath(import.meta.url)), "../../..");
const REPO = resolve(APP, "../../..");
const acts = parse(readFileSync(resolve(APP, "content/acts.yaml"), "utf8"));
const explainers = parse(readFileSync(resolve(APP, "content/explainers.yaml"), "utf8"));
const fileExists = (f: string) => existsSync(resolve(REPO, f));

describe("content/acts.yaml", () => {
  test("matches the schema, every explainer key exists and every drawer file exists", () => {
    expect(validateActs(acts, { explainers, fileExists })).toEqual([]);
  });

  test("has the running order: basin, five acts, architecture", () => {
    expect(acts.acts.map((a: { id: string }) => a.id)).toEqual(
      ["basin", "registration", "raster", "telemetry", "engines", "agent", "architecture"]);
  });

  test("the acts add up to the spec's 28 minutes, act by act", () => {
    expect(acts.acts.map((a: { id: string; minutes: number }) => [a.id, a.minutes])).toEqual(
      [["basin", 2], ["registration", 7], ["raster", 4], ["telemetry", 4], ["engines", 6], ["agent", 2], ["architecture", 3]]);
    expect(acts.acts.reduce((n: number, a: { minutes: number }) => n + a.minutes, 0)).toBe(28);
  });

  test("the tabs are plain subject names, with no Hook and no Close", () => {
    expect(acts.acts.map((a: { title: string }) => a.title)).toEqual(["Basin", "Registration", "Raster", "Telemetry", "Three engines", "Agent", "Architecture"]);
    for (const a of acts.acts) {
      expect(a.id).not.toMatch(/hook|close/);
      for (const s of a.steps) expect(`${s.id} ${s.explainer ?? ""}`).not.toMatch(/hook|close/);
    }
  });

  test("each step id starts with its act's own prefix", () => {
    const first = (a: { steps: { id: string }[] }) => a.steps[0].id;
    expect(first(acts.acts[0])).toBe("basin-map");
    expect(acts.acts[6].steps.map((s: { id: string }) => s.id)).toEqual(["architecture-overview", "architecture-line", "architecture-next"]);
  });

  test("the two-lease switch is on the raster stats step, the engine step and the engine map, and nowhere else", () => {
    const withSwitch = acts.acts.flatMap((a: { steps: { id: string; aoi_switch?: boolean }[] }) => a.steps.filter((s) => s.aoi_switch).map((s) => s.id));
    expect(withSwitch).toEqual(["ras-stats", "eng-compare", "eng-tiles"]);
  });

  test("the hero acts open on an architecture step, then run live", () => {
    for (const id of ["registration", "engines"]) {
      const a = acts.acts.find((x: { id: string }) => x.id === id);
      expect(a.steps[0].kind).toBe("architecture");
      expect(a.steps.some((s: { kind: string }) => s.kind !== "architecture")).toBe(true);
    }
  });
});

describe("validateActs", () => {
  const ok = { acts: [{ id: "a", title: "A", minutes: 1, steps: [{ id: "s", kind: "map", title: "S", view: { center: [-103.6, 31.9], zoom: 7 } }] }] };

  test("accepts a minimal valid file", () => {
    expect(validateActs(ok, { explainers: {}, fileExists: () => true })).toEqual([]);
  });

  const patches: [string, Record<string, unknown>, RegExp][] = [
    ["an unknown kind", { kind: "video" }, /kind/],
    ["a map step with no view", { view: undefined }, /view/],
    ["an unknown explainer key", { explainer: "missing" }, /explainer/],
    ["a drawer file that does not exist", { drawer: [{ file: "gone.py", start: "x", lang: "python" }] }, /gone\.py/],
    ["an architecture step with no diagram", { kind: "architecture" }, /diagram/],
    ["a panel step with no panel", { kind: "panel" }, /panel/],
    ["a zoom out of range", { view: { center: [0, 0], zoom: 40 }, }, /zoom/],
    ["an AOI switch that is not a flag", { aoi_switch: "yes" }, /aoi_switch/],
  ];

  test.each(patches)("rejects %s", (_name, patch, re) => {
    const bad = { acts: [{ ...ok.acts[0], steps: [{ ...ok.acts[0].steps[0], ...patch }] }] };
    const problems = validateActs(bad, { explainers: {}, fileExists: (f: string) => f !== "gone.py" });
    expect(problems.join("\n")).toMatch(re);
  });

  test("rejects a duplicate step id", () => {
    const step = ok.acts[0].steps[0];
    const bad = { acts: [{ ...ok.acts[0], steps: [step, { ...step }] }] };
    expect(validateActs(bad, { explainers: {}, fileExists: () => true }).join("\n")).toMatch(/duplicate/);
  });
});

describe("content/explainers.yaml", () => {
  test("every claim has a public Databricks source and a reviewed field", () => {
    expect(validateExplainers(explainers)).toEqual([]);
  });

  test("a claim from another host is rejected", () => {
    const bad = { k: { headline: "h", lead: "l", claims: [{ text: "t", source: "https://example.com/x", reviewed: null }] } };
    expect(validateExplainers(bad).join("\n")).toMatch(/source/);
  });

  test("a claim with no reviewed field is rejected", () => {
    const bad = { k: { headline: "h", lead: "l", claims: [{ text: "t", source: "https://docs.databricks.com/x" }] } };
    expect(validateExplainers(bad).join("\n")).toMatch(/reviewed/);
  });
});

describe("the wide panels", () => {
  const steps = Object.fromEntries((acts as { acts: { steps: { id: string; layout?: string; over_map?: boolean }[] }[] }).acts.flatMap((a) => a.steps).map((s) => [s.id, s]));
  const fe = () => true;
  const base = (step: object) => ({ acts: [{ id: "a", title: "A", minutes: 1, steps: [{ id: "s", kind: "panel", title: "S", panel: "p", ...step }] }] });

  test("the engines and the agent use the whole stage, not the left column over the map", () => {
    for (const id of ["eng-compare", "agent-genie"]) expect(steps[id], id).toMatchObject({ layout: "wide" });
    for (const id of ["eng-compare", "agent-genie"]) expect(steps[id].over_map, id).toBeFalsy();
  });

  test("a layout that is not wide, or a wide panel over the map, is a problem", () => {
    expect(validateActs(base({ layout: "narrow" }), { explainers: {}, fileExists: fe }).join()).toMatch(/layout must be "wide"/);
    expect(validateActs(base({ layout: "wide", over_map: true }), { explainers: {}, fileExists: fe }).join()).toMatch(/not over the map/);
    expect(validateActs(base({ layout: "wide" }), { explainers: {}, fileExists: fe })).toEqual([]);
  });
});
