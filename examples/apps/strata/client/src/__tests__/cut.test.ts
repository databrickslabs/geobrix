import { describe, expect, test } from "vitest";
import { acts } from "../data";
import { applyCut, cutLink, cutTotals, decodeCut, encodeCut, hidesAll, NO_CUT, nearestShown, normalizeCut, onlyTopic, positionOf, setStep, setTopic, stepIds, topicState, totalsLine, type Cut } from "../shell/cut";

const cut = (...ids: string[]): Cut => ({ hidden: new Set(ids) });
const ids = (list: { steps: { id: string }[] }[]) => list.flatMap((a) => a.steps.map((s) => s.id));
const TEL = ["tel-zerobus", "tel-replay", "tel-variant"];
const raster = acts.find((a) => a.id === "raster")!;

describe("applyCut", () => {
  test("with nothing hidden it is the talk itself", () => {
    expect(applyCut(acts, NO_CUT)).toBe(acts);
  });
  test("a hidden step goes, its topic stays, every other step keeps its order, and a topic that lost nothing is the same object", () => {
    const shown = applyCut(acts, cut("ras-bands"));
    expect(ids(shown)).toEqual(ids(acts).filter((id) => id !== "ras-bands"));
    expect(shown.find((a) => a.id === "raster")!.steps).toHaveLength(9);
    expect(shown[0]).toBe(acts[0]);
  });
  test("a topic with every step hidden goes", () => {
    expect(applyCut(acts, cut(...TEL)).map((a) => a.id)).toEqual(["architecture", "registration", "raster", "engines", "agent"]);
  });
  test("a cut that would hide every step hides none: something always stays on the stage", () => {
    expect(hidesAll(acts, cut(...stepIds(acts)))).toBe(true);
    expect(hidesAll(acts, cut(...stepIds(acts).slice(1)))).toBe(false);
    expect(applyCut(acts, cut(...stepIds(acts)))).toBe(acts);
    expect(ids(applyCut(acts, cut(...stepIds(acts).slice(1))))).toEqual(["architecture-scenario"]);
  });
});

describe("changing the cut", () => {
  test("a topic reads on, off or mixed", () => {
    expect(topicState(raster, NO_CUT)).toBe("on");
    expect(topicState(raster, cut("ras-bands"))).toBe("mixed");
    expect(topicState(raster, setTopic(raster, NO_CUT, false))).toBe("off");
    expect(topicState(raster, setTopic(raster, cut("ras-bands"), true))).toBe("on");
  });
  test("a step is hidden and shown again, and the cut it came from does not change", () => {
    const b = setStep(NO_CUT, "ras-bands", false);
    expect([...b.hidden]).toEqual(["ras-bands"]);
    expect(NO_CUT.hidden.size).toBe(0);
    expect(setStep(b, "ras-bands", true).hidden.size).toBe(0);
  });
  test("Only hides every other topic", () => {
    expect(applyCut(acts, onlyTopic(acts, "telemetry")).map((a) => a.id)).toEqual(["telemetry"]);
  });
  test("normalizeCut drops ids the talk does not have, and a cut of everything is no cut", () => {
    expect([...normalizeCut(acts, ["ras-bands", "a-removed-step"]).hidden]).toEqual(["ras-bands"]);
    expect(normalizeCut(acts, stepIds(acts))).toBe(NO_CUT);
    expect(normalizeCut(acts, [])).toBe(NO_CUT);
  });
});

describe("where the talk goes when a step is hidden", () => {
  test("the next shown step in the running order, across topics; at the end, the one before", () => {
    const shown = applyCut(acts, cut(...TEL));
    expect(nearestShown(acts, shown, "tel-replay")).toEqual({ act: "engines", step: 0 });
    expect(nearestShown(acts, applyCut(acts, cut("agent-genie", "agent-wiring")), "agent-wiring")).toEqual({ act: "engines", step: 5 });
    expect(nearestShown(acts, applyCut(acts, cut("agent-genie")), "agent-genie")).toEqual({ act: "agent", step: 0 });
    expect(nearestShown(acts, shown, "ras-file", true)).toEqual({ act: "raster", step: 0 });
    expect(nearestShown(acts, shown, "no-such-step")).toEqual({ act: "architecture", step: 0 });
    expect(positionOf(shown, "eng-app")).toEqual({ act: "engines", step: 2 });
    expect(positionOf(shown, "tel-replay")).toBeNull();
  });
});

describe("the ?cut= of a link", () => {
  test("a whole topic is its name, a step is topic/label, in the running order", () => {
    expect(encodeCut(acts, cut(...TEL, "ras-micro", "ras-bands"))).toBe("raster/bands,raster/micro-relief,telemetry");
    expect(encodeCut(acts, NO_CUT)).toBe("");
  });
  test("it reads back to the same cut, in any order and any case", () => {
    const c = cut(...TEL, "ras-micro", "ras-bands", "eng-app");
    const d = decodeCut(acts, encodeCut(acts, c));
    expect([...d.cut.hidden].sort()).toEqual([...c.hidden].sort());
    expect(d.unknown).toEqual([]);
    expect([...decodeCut(acts, " Telemetry , RASTER/Micro-Relief,,raster/bands ").cut.hidden].sort()).toEqual([...TEL, "ras-bands", "ras-micro"].sort());
  });
  test("an item the talk does not have is left out and named", () => {
    const d = decodeCut(acts, "raster/no-such-step,weather,raster/bands,raster/bands/extra,raster/");
    expect([...d.cut.hidden]).toEqual(["ras-bands"]);
    expect(d.unknown).toEqual(["raster/no-such-step", "weather", "raster/bands/extra", "raster/"]);
    expect(d.everything).toBe(false);
  });
  test("a link that hides everything hides nothing, and says so", () => {
    const d = decodeCut(acts, acts.map((a) => a.id).join(","));
    expect(d.cut).toBe(NO_CUT);
    expect(d.everything).toBe(true);
  });
  test("Copy link is the address without its hash, its other params kept, the cut in place of any old one", () => {
    expect(cutLink(acts, cut(...TEL), "http://localhost:5173/?recorded=e2e&cut=agent#raster/3d-terrain")).toBe("http://localhost:5173/?recorded=e2e&cut=telemetry");
    expect(cutLink(acts, NO_CUT, "http://localhost:5173/#raster/3d-terrain")).toBe("http://localhost:5173/");
  });
});

describe("the time of a cut", () => {
  test("the critical path and the full run of what is shown, against the whole talk's", () => {
    expect(cutTotals(acts, cut(...TEL))).toEqual({ shown: { critical: 1755, full: 2145 }, all: { critical: 1965, full: 2355 } });
    expect(totalsLine(acts, cut(...TEL))).toBe("29:15 critical · 35:45 full of 32:45 · 39:15");
    expect(totalsLine(acts, NO_CUT)).toBe("32:45 critical · 39:15 full of 32:45 · 39:15");
  });
});

describe("a link names every step of the talk apart", () => {
  test("each step id survives its own link: no two labels share a slug in a topic", () => {
    for (const id of stepIds(acts)) expect(decodeCut(acts, encodeCut(acts, { hidden: new Set([id]) })).cut.hidden, id).toEqual(new Set([id]));
  });
});
