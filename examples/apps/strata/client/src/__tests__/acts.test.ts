import { readFileSync, existsSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, test } from "vitest";
import { parse } from "yaml";
import { actSeconds, checkTiming, criticalLeft, derivedMinutes, totalSeconds, type TimedAct } from "../../../server/timing";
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

  test("has the running order: architecture opens the talk, then five acts", () => {
    expect(acts.acts.map((a: { id: string }) => a.id)).toEqual(
      ["architecture", "registration", "raster", "telemetry", "engines", "agent"]);
  });

  test("each act's minutes are derived from its steps' seconds: nothing is written by hand", () => {
    for (const a of acts.acts) expect(a.minutes, a.id).toBeUndefined();
    const derived = acts.acts.map((a: TimedAct) => [a.id, actSeconds(a).critical, actSeconds(a).full, derivedMinutes(a)]);
    expect(derived).toEqual([
      ["architecture", 325, 450, 8],
      ["registration", 220, 445, 7],
      ["raster", 555, 595, 10],
      ["telemetry", 210, 210, 4],
      ["engines", 480, 480, 8],
      ["agent", 175, 175, 3],
    ]);
  });

  test("every step has its short label: the footer, the caption and the link name the step by it", () => {
    const labels = Object.fromEntries(acts.acts.flatMap((a: { steps: { id: string; label: string }[] }) => a.steps.map((s) => [s.id, s.label])));
    expect(labels).toEqual({
      "architecture-scenario": "Scenario", "architecture-overview": "Overview", "architecture-serving": "What's served", "architecture-scale": "Scale",
      "architecture-line": "Where GeoBrix helps", "architecture-new": "What is new", "architecture-next": "Your data", "architecture-pipeline": "Pipeline",
      "reg-sources": "Sources", "reg-formats": "Formats", "reg-registry": "Registry", "reg-types": "Spatial type", "reg-complex": "Complex polygon", "reg-zoom": "Basin to pad", "reg-lods": "Levels of detail",
      "ras-file": "File references", "ras-tiles": "Imagery & slope", "ras-terrain": "3D terrain", "ras-change": "Change", "ras-bands": "Bands", "ras-micro": "Micro-relief",
      "ras-methane": "Methane", "ras-scale-change": "Change at scale", "ras-viewshed": "Viewshed", "ras-pipeline": "Raster pipeline",
      "tel-zerobus": "Zerobus", "tel-replay": "Replay", "tel-variant": "VARIANT payload",
      "eng-one-copy": "One copy", "eng-serving": "Serving schema", "eng-app": "App serving", "eng-compare": "Engine compare", "eng-tiles": "Engine tiles", "eng-screening": "Screening",
      "agent-genie": "Genie", "agent-wiring": "Agents and tools",
    });
  });

  test("the tabs are plain subject names, with no Hook and no Close", () => {
    expect(acts.acts.map((a: { title: string }) => a.title)).toEqual(["Architecture", "Registration", "Raster", "Telemetry", "Engines", "Agent"]);
    for (const a of acts.acts) {
      expect(a.id).not.toMatch(/hook|close/);
      for (const s of a.steps) expect(`${s.id} ${s.explainer ?? ""}`).not.toMatch(/hook|close/);
    }
  });

  test("each step id starts with its act's own prefix", () => {
    const first = (a: { steps: { id: string }[] }) => a.steps[0].id;
    expect(first(acts.acts[0])).toBe("architecture-scenario");
    expect(first(acts.acts[1])).toBe("reg-sources");
    expect(acts.acts[0].steps.map((s: { id: string }) => s.id)).toEqual(["architecture-scenario", "architecture-overview", "architecture-serving", "architecture-scale", "architecture-line", "architecture-new", "architecture-next", "architecture-pipeline"]);
    expect(acts.acts[5].steps.map((s: { id: string }) => s.id)).toEqual(["agent-genie", "agent-wiring"]);
  });

  test("the two-lease switch is on the raster tiles and stats step, the engine step and the engine map, and nowhere else", () => {
    const withSwitch = acts.acts.flatMap((a: { steps: { id: string; aoi_switch?: boolean }[] }) => a.steps.filter((s) => s.aoi_switch).map((s) => s.id));
    expect(withSwitch).toEqual(["ras-tiles", "eng-compare", "eng-tiles"]);
  });

  test("the hero acts open on an architecture step, then run live; Registration opens on its Sources panel, then the same", () => {
    for (const id of ["registration", "engines"]) {
      const a = acts.acts.find((x: { id: string }) => x.id === id);
      const open = id === "registration" ? a.steps[1] : a.steps[0];
      expect(open.kind).toBe("architecture");
      expect(a.steps.some((s: { kind: string }) => s.kind !== "architecture")).toBe(true);
    }
    const reg = acts.acts.find((x: { id: string }) => x.id === "registration");
    expect(reg.steps[0]).toMatchObject({ id: "reg-sources", kind: "panel", skim: true });
  });
});

describe("validateActs", () => {
  const ok = { acts: [{ id: "a", title: "A", steps: [{ id: "s", kind: "map", title: "S", label: "S", seconds: 60, view: { center: [-103.6, 31.9], zoom: 7 } }] }] };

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
    ["a skim that is not a flag", { skim: "yes" }, /skim must be true or false/],
    ["a skim that is a number", { skim: 1 }, /skim/],
    ["a callout with no words", { callout: { text: " ", box: [-104, 32, -103, 33] } }, /callout\.text/],
    ["a story that is not a list", { story: "wells" }, /story must be a list/],
    ["a story that names a layer the map does not know", { story: ["nothing"] }, /story must be a list of layer ids/],
    ["a context that is empty", { context: [] }, /context must be a list/],
    ["a layer in both the story and the context", { story: ["wells"], context: ["wells"] }, /wells is in both/],
    ["an off that is not a list", { off: "change" }, /off must be a list/],
    ["an off that is empty", { off: [] }, /off must be a list/],
    ["an off layer the step does not draw", { layers: ["surface"], off: ["wells"] }, /off names wells, which the step does not draw/],
    ["an off layer that is the story", { layers: ["surface", "wells"], story: ["wells"], off: ["wells"] }, /wells is the story of the step/],
    ["a callout box that is not west, south, east, north", { callout: { text: "x", box: [-103, 32, -104, 33] } }, /callout\.box/],
    ["a step with no label", { label: undefined }, /needs a label/],
    ["a label that is only spaces", { label: "   " }, /needs a label/],
    ["a label over 24 characters", { label: "A label that runs far too long" }, /is over 24 characters/],
    ["a label with no letter or digit", { label: "!!" }, /has no letter or digit/],
    ["a label that reads as a topic", { label: "A" }, /the name of a topic/],
  ];

  test.each(patches)("rejects %s", (_name, patch, re) => {
    const bad = { acts: [{ ...ok.acts[0], steps: [{ ...ok.acts[0].steps[0], ...patch }] }] };
    const problems = validateActs(bad, { explainers: {}, fileExists: (f: string) => f !== "gone.py" });
    expect(problems.join("\n")).toMatch(re);
  });

  test("the survey-grid callout is on the Registration zoom step, once, and its box sits inside the step's view of the Lease A land", () => {
    const withCallout = acts.acts.flatMap((x: { steps: { id: string; callout?: { text: string; box: number[] } }[] }) => x.steps).filter((x: { callout?: unknown }) => x.callout);
    expect(withCallout.map((x: { id: string }) => x.id)).toEqual(["reg-zoom"]);
    const c = withCallout[0].callout;
    expect(c.text).toBe("BLM land follows the survey grid: each notch is a real half-mile section");
    // Half a mile is about 0.0072 degrees of latitude: the box is some sections wide, not a county.
    expect(c.box[3] - c.box[1]).toBeLessThan(0.02);
    expect(c.box[2] - c.box[0]).toBeLessThan(0.03);
  });

  test("every map step that draws layers names the point of the step, and its story and context are layers the step draws", async () => {
    const { stepLayers } = await import("../map/layers");
    const { switchLayers } = await import("../map/MapControls");
    type S = { id: string; kind: string; layers?: string[]; lease?: string; aoi_switch?: boolean; story?: string[]; context?: string[]; switch?: Parameters<typeof switchLayers>[0] };
    const steps = acts.acts.flatMap((x: { steps: S[] }) => x.steps).filter((x: S) => x.layers?.length);
    expect(steps.length).toBeGreaterThan(10);
    for (const st of steps as S[]) {
      expect(st.story?.length, `${st.id} names the point of the step`).toBeGreaterThan(0);
      // What the step draws: its layers, the lease's, the switch's, and the pad that goes with the viewshed.
      const draws = new Set([...stepLayers(st.layers!, st.lease || st.aoi_switch ? "lease" : undefined), ...(st.switch ? switchLayers(st.switch) : []), ...(st.layers!.includes("viewshed") ? ["viewshed_pad"] : [])]);
      for (const l of [...(st.story ?? []), ...(st.context ?? [])]) expect(draws.has(l), `${st.id}: ${l} is a layer of the step`).toBe(true);
    }
  });

  test("quiet names raster layers the step draws, and nothing else", () => {
    const good = (step: Record<string, unknown>) => ({ acts: [{ ...ok.acts[0], steps: [{ ...ok.acts[0].steps[0], ...step }] }] });
    const opts = { explainers: {}, fileExists: () => true };
    expect(validateActs(good({ layers: ["surface", "relief_basin"], story: ["surface"], quiet: ["relief_basin"] }), opts)).toEqual([]);
    expect(validateActs(good({ layers: ["surface", "relief_basin"], story: ["surface"], quiet: ["surface"] }), opts).join("\n")).toContain("quiet must be a list of raster layers the step draws");
    expect(validateActs(good({ layers: ["surface"], story: ["surface"], quiet: ["relief_basin"] }), opts).join("\n")).toContain("quiet must be a list of raster layers the step draws");
  });

  test("an off layer the step draws and that is not its story is accepted, the lease's contents included", () => {
    const good = (step: Record<string, unknown>) => ({ acts: [{ ...ok.acts[0], steps: [{ ...ok.acts[0].steps[0], ...step }] }] });
    const opts = { explainers: {}, fileExists: () => true };
    expect(validateActs(good({ layers: ["surface", "wells"], story: ["surface"], off: ["wells"] }), opts)).toEqual([]);
    expect(validateActs(good({ layers: ["surface"], lease: "escarpment", story: ["surface"], off: ["change"], view: { center: [-103.84, 31.9], zoom: 13 } }), opts)).toEqual([]);
    // from far off (below z12, or tilted) the lease's new ground is not drawn, so there is nothing to switch off
    expect(validateActs(good({ layers: ["surface"], lease: "escarpment", story: ["surface"], off: ["change"], view: { center: [-103.6, 31.9], zoom: 9 } }), opts).join("\n")).toMatch(/does not draw/);
  });

  test("ras-tiles opens with the new ground and the NAIP photo off, and every off layer in the act script is drawn by its step and is not its story", async () => {
    const { stepLayers } = await import("../map/layers");
    type S = { id: string; layers?: string[]; lease?: string; aoi_switch?: boolean; story?: string[]; off?: string[]; view?: { zoom: number; pitch?: number } };
    const steps = acts.acts.flatMap((x: { steps: S[] }) => x.steps) as S[];
    expect(steps.find((x) => x.id === "ras-tiles")!.off).toEqual(["change", "imagery"]);
    for (const st of steps.filter((x) => x.off)) {
      const draws = stepLayers(st.layers ?? [], st.lease || st.aoi_switch ? "lease" : undefined, st.view);
      for (const l of st.off!) {
        expect(draws, `${st.id} draws ${l}`).toContain(l);
        expect(st.story ?? [], `${st.id}: ${l} is not its story`).not.toContain(l);
      }
    }
  });

  test("accepts a skim flag, true or false", () => {
    for (const skim of [true, false]) {
      const good = { acts: [{ ...ok.acts[0], steps: [{ ...ok.acts[0].steps[0], skim }] }] };
      expect(validateActs(good, { explainers: {}, fileExists: () => true })).toEqual([]);
    }
  });

  const timing = (patch: object, actPatch: object = {}) => ({ acts: [{ ...ok.acts[0], ...actPatch, steps: [{ ...ok.acts[0].steps[0], ...patch }] }] });
  test("a step with no seconds is a problem, and so is a time that is not a whole number of seconds", () => {
    expect(validateActs(timing({ seconds: undefined }), { explainers: {}, fileExists: () => true }).join()).toMatch(/step s: needs seconds/);
    for (const seconds of [0, -5, 12.5, "60", 901]) {
      expect(validateActs(timing({ seconds }), { explainers: {}, fileExists: () => true }).join(), String(seconds)).toMatch(/seconds must be a whole number from 1 to 900/);
    }
  });

  test("an act that still writes minutes must write what its steps add up to", () => {
    const fe = () => true;
    expect(validateActs(timing({}, { minutes: 1 }), { explainers: {}, fileExists: fe })).toEqual([]);
    const bad = validateActs(timing({}, { minutes: 5 }), { explainers: {}, fileExists: fe }).join();
    expect(bad).toMatch(/act a: minutes is 5, but its steps add up to 1:00 \(1 min\)\. Remove minutes/);
  });

  test("the timing check is the one the loader uses", () => {
    expect(checkTiming([{ id: "a", minutes: 9, steps: [{ id: "s", seconds: 30 }] }])).toHaveLength(1);
    expect(checkTiming([{ id: "a", steps: [{ id: "s", seconds: 30 }] }])).toEqual([]);
  });

  test("rejects a duplicate step id", () => {
    const step = ok.acts[0].steps[0];
    const bad = { acts: [{ ...ok.acts[0], steps: [step, { ...step }] }] };
    expect(validateActs(bad, { explainers: {}, fileExists: () => true }).join("\n")).toMatch(/duplicate/);
  });

  test("a label is unique in its topic as a link reads it; the same label in another topic is fine", () => {
    const s = (id: string, label: string) => ({ ...ok.acts[0].steps[0], id, label });
    const twice = { acts: [{ ...ok.acts[0], steps: [s("s", "Imagery & slope"), s("t", "Imagery and slope")] }] };
    expect(validateActs(twice, { explainers: {}, fileExists: () => true }).join("\n")).toMatch(/reads as "imagery-and-slope" in a link, as another step's label in A does/);
    const apart = { acts: [{ ...ok.acts[0], steps: [s("s", "Bands")] }, { id: "b", title: "B", steps: [s("t", "Bands")] }] };
    expect(validateActs(apart, { explainers: {}, fileExists: () => true })).toEqual([]);
  });

  test("a topic's id is the link form of its title", () => {
    const bad = { acts: [{ ...ok.acts[0], id: "eng", title: "Engines" }] };
    expect(validateActs(bad, { explainers: {}, fileExists: () => true }).join("\n")).toMatch(/act eng: its id must be "engines"/);
  });
});

describe("skim steps in the act script", () => {
  const list = acts.acts as { id: string; minutes: number; steps: { id: string; kind: string; skim?: boolean; seconds?: number }[] }[];
  const all = list.flatMap((a) => a.steps);
  test("the deep-dive architecture builds and the raster extras are marked, and no step the story needs is", () => {
    expect(all.filter((s) => s.skim).map((s) => s.id)).toEqual(["architecture-serving", "architecture-new", "architecture-pipeline", "reg-sources", "reg-types", "reg-lods", "ras-bands"]);
    // The raster extra (the bands switch) and the Sources cards are map or panel steps that can be passed over; every other skim step is an architecture build.
    expect(all.filter((s) => s.skim && !s.id.startsWith("ras-") && s.id !== "reg-sources").every((s) => s.kind === "architecture")).toBe(true);
  });
  test("every act keeps a step that is not skim, so the arrows always have somewhere to stop", () => {
    for (const a of list) expect(a.steps.some((s) => !s.skim), a.id).toBe(true);
  });
  test("the critical path is every step that is not skim; the full run adds the skim steps", () => {
    const t = totalSeconds(list as unknown as TimedAct[]);
    const skim = (list as unknown as TimedAct[]).flatMap((a) => a.steps).filter((s) => s.skim).reduce((n, s) => n + (s.seconds ?? 0), 0);
    expect(t.full - t.critical).toBe(skim);
    expect(skim).toBeGreaterThan(0);
    expect(t.critical).toBe(1965);
    expect(t.full).toBe(2355);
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
  const steps = Object.fromEntries((acts as { acts: { steps: { id: string; kind?: string; layout?: string; over_map?: boolean }[] }[] }).acts.flatMap((a) => a.steps).map((s) => [s.id, s]));
  const fe = () => true;
  const base = (step: object) => ({ acts: [{ id: "a", title: "A", steps: [{ id: "s", kind: "panel", title: "S", label: "S", seconds: 60, panel: "p", ...step }] }] });

  test("the engines use the whole stage, not the left column over the map", () => {
    expect(steps["eng-compare"]).toMatchObject({ layout: "wide" });
    expect(steps["eng-compare"].over_map).toBeFalsy();
  });

  test("the Agent's Genie step is a map step: the Genie Agent is the map's, open there", () => {
    expect(steps["agent-genie"]).toMatchObject({ kind: "map" });
    expect((steps["agent-genie"] as { panel?: string }).panel).toBeUndefined();
    expect(steps["agent-genie"].layout).toBeUndefined();
  });

  test("a layout that is not wide, or a wide panel over the map, is a problem", () => {
    expect(validateActs(base({ layout: "narrow" }), { explainers: {}, fileExists: fe }).join()).toMatch(/layout must be "wide"/);
    expect(validateActs(base({ layout: "wide", over_map: true }), { explainers: {}, fileExists: fe }).join()).toMatch(/not over the map/);
    expect(validateActs(base({ layout: "wide" }), { explainers: {}, fileExists: fe })).toEqual([]);
  });
});

describe("the critical path from a step", () => {
  const acts2: TimedAct[] = [
    { id: "a", steps: [{ id: "a0", seconds: 60 }, { id: "a1", seconds: 100, skim: true }, { id: "a2", seconds: 30 }] },
    { id: "b", steps: [{ id: "b0", seconds: 50, skim: true }, { id: "b1", seconds: 40 }] },
  ];
  test("counts the step in view and every step on the path after it, across acts, and never a skim step", () => {
    expect(criticalLeft(acts2, "a", 0)).toBe(130);
    expect(criticalLeft(acts2, "a", 1)).toBe(70);
    expect(criticalLeft(acts2, "a", 2)).toBe(70);
    expect(criticalLeft(acts2, "b", 0)).toBe(40);
    expect(criticalLeft(acts2, "b", 1)).toBe(40);
  });
  test("a skim step in view adds nothing of its own, and the left time never goes up as the talk goes on", () => {
    const left = [[ "a", 0 ], [ "a", 1 ], [ "a", 2 ], [ "b", 0 ], [ "b", 1 ]].map(([a, i]) => criticalLeft(acts2, a as string, i as number));
    expect(left).toEqual([...left].sort((x, y) => y - x));
  });
  test("the real script starts with the whole critical path left", () => {
    expect(criticalLeft(list2(), "architecture", 0)).toBe(totalSeconds(list2()).critical);
  });
  function list2(): TimedAct[] {
    return acts.acts as TimedAct[];
  }
});

describe("reveal_start", () => {
  test("an architecture step may open at a later stage, within its stages; no other step has one", () => {
    const step = (patch: object) => ({ acts: [{ id: "a", title: "A", steps: [{ id: "s", kind: "architecture", title: "S", label: "S", seconds: 60, diagram: "d", reveals: 3, ...patch }] }] });
    const check = (patch: object) => validateActs(step(patch), { explainers: {}, fileExists: () => true }).join("\n");
    expect(check({ reveal_start: 1 })).toBe("");
    expect(check({ reveal_start: 3 })).toMatch(/reveal_start must be a whole number from 0 to reveals - 1/);
    expect(check({ reveal_start: -1 })).toMatch(/reveal_start/);
    expect(check({ reveal_start: 0.5 })).toMatch(/reveal_start/);
    const map = { acts: [{ id: "a", title: "A", steps: [{ id: "s", kind: "map", title: "S", label: "S", seconds: 60, view: { center: [-103.6, 31.9], zoom: 7 }, reveal_start: 1 }] }] };
    expect(validateActs(map, { explainers: {}, fileExists: () => true }).join("\n")).toMatch(/only an architecture step has reveal_start/);
  });

  test("the overview of the whole architecture opens at the stage that shows the engines", () => {
    const first = (acts.acts as { steps: { id: string; reveals?: number; reveal_start?: number }[] }[])[0].steps[1];
    expect(first.id).toBe("architecture-overview");
    expect(first.reveal_start).toBe(1);
  });
});
