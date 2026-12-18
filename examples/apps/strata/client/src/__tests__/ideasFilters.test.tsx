// @vitest-environment jsdom
// What the dock does not suggest, and what it says when it has nothing: a question for a figure the step's card already shows; Genie's own fresh ideas, step by step, from the
// answers it gave on dev; and the empty path (Genie had no new questions for this map).
import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { act, type ReactNode } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { GenieDock } from "../agent/GenieDock";
import { genieDock, resetAgent } from "../agent/genieDockStore";
import { alreadyShown, applyShown, figuresIn, shownVerdict } from "../agent/shown";
import { chipQuestions, suggestQuestions } from "../agent/questions";
import { forgetRecommends, freshPrompts, noRecommends, recommendAltPrompt, recommendPrompt, type Recommends } from "../agent/recommends";
import { StrataCtx, type StrataContext } from "../context";
import { acts, explainers, figureTable } from "../data";
import { EMPTY_FRAME } from "../map/liveGauges";
import { stepLayers } from "../map/layers";
import type { QueryClient } from "../queries/client";
import type { GenieAnswer } from "../queries/genie";
import { ScaleCtx } from "../scale/context";
import { EMPTY_SCALE } from "../scale/model";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const HERE = dirname(fileURLToPath(import.meta.url));
const ALL = explainers["agent-genie"].questions!;
const steps = acts.flatMap((a) => a.steps);
const stepOf = (id: string) => steps.find((s) => s.id === id)!;
const drawnBy = (id: string): string[] => stepLayers(stepOf(id).layers ?? [], stepOf(id).lease || stepOf(id).aoi_switch ? "lease" : undefined, stepOf(id).view);
const shown = (q: string, step: string) => shownVerdict(q, stepOf(step).answers, figureTable);

describe("the figures a step shows", () => {
  test("every step that names figures names keys of the table, and every curated question names figures", () => {
    for (const s of steps) for (const k of s.answers ?? []) expect(Object.keys(figureTable), `${s.id}: ${k}`).toContain(k);
    expect(ALL.filter((q) => !q.figures || q.figures.length === 0).map((q) => q.id)).toEqual([]);
  });

  test("the cards the steps show are named: Change and Counties' change (acres, new pads, no well), Imagery & slope (slope statistics), the viewshed, the replay, the screening, the polygon", () => {
    expect(stepOf("ras-change").answers).toEqual(["new_disturbance_acres", "new_pads", "pads_without_well"]);
    expect(stepOf("ras-scale-change").answers).toEqual(["new_disturbance_acres", "new_pads", "pads_without_well"]);
    expect(stepOf("ras-tiles").answers).toEqual(["slope_gt_10pct_acres", "disturbed_acres", "mean_slope"]);
    expect(stepOf("ras-viewshed").answers).toEqual(["visible_acres"]);
    expect(stepOf("tel-replay").answers).toEqual(["gauge_freshness"]);
    expect(stepOf("eng-screening").answers).toEqual(["best_cells", "cells_screened"]);
    expect(stepOf("reg-complex").answers).toEqual(["largest_polygon_vertices"]);
    expect(stepOf("agent-genie").answers).toBeUndefined();
  });

  test("the phrase table on the questions Genie suggested in the spike and on dev", () => {
    const drop = [
      "What is the total acreage of new ground disturbed on Lease A since 2012?",
      "How many new pads have been created on Lease A since 2012, and how many of these have no well within 100 meters?",
      "What is the total disturbed acreage and number of new pads without wells within 100 meters on Lease A: basin floor since 2012?",
      "How many new pads on Lease A have no well within 100 m?",
    ];
    for (const q of drop) expect(shown(q, "ras-change"), q).toBe("drop");
    // goes beyond the figure: ranks, compares, breaks it down: kept, and last
    const beyond = ["How many new pads without wells within 100m are there on Lease A: basin floor, and what are their distances to the nearest pipeline?", "How many new pads on Lease A are farthest from a pipeline?"];
    for (const q of beyond) expect(shown(q, "ras-change"), q).toBe("demote");
    const keep = ["How many active wells are there in Loving County within Lease A?", "Which watersheds have wells on slopes over 10% and falling stream gauges?", "What is the length of pipelines within Ward County?"];
    for (const q of keep) expect(shown(q, "ras-change"), q).toBe("keep");
    // a step that names nothing keeps everything
    for (const q of drop) expect(shownVerdict(q, undefined, figureTable)).toBe("keep");
    expect(figuresIn("How many acres have a slope over 10%?", figureTable)).toEqual(["slope_gt_10pct_acres"]);
    expect(shown("What is the mean slope of Lease A?", "ras-tiles")).toBe("drop");
    expect(shown("How many acres of Lease B have a slope over 10%?", "ras-tiles")).toBe("drop");
    expect(shown("How many active wells sit on a slope over 10%?", "ras-tiles")).toBe("keep");
  });

  test("the kept questions keep their order, those that go beyond a figure come last", () => {
    const qs = ["How many new pads are farthest from a pipeline?", "How many wells are on BLM land?", "How many new pads on Lease A?", "Which operators drilled the most wells?"];
    const { kept, dropped } = applyShown(qs, (q) => q, stepOf("ras-change").answers, figureTable);
    expect(dropped).toEqual(["How many new pads on Lease A?"]);
    expect(kept).toEqual(["How many wells are on BLM land?", "Which operators drilled the most wells?", "How many new pads are farthest from a pipeline?"]);
  });
});

describe("the curated questions", () => {
  const offered = (id: string) => suggestQuestions(ALL, { layers: drawnBy(id), restrict: true, answers: stepOf(id).answers, scale: true, gauges: true, opener: "q3", conversation: true, recorded: null, general: [] }).items.map((i) => i.question);

  test("Change offers no question for the acres of new disturbance, the new pads or the pads with no well: none of them asks only for those", () => {
    const got = offered("ras-change");
    expect(got.length).toBeGreaterThan(0);
    for (const q of got) expect(alreadyShown(q, stepOf("ras-change").answers), q.id).toBe(false);
    // and a question that would ask only for them is not offered, in the Suggestions and in the chips
    const only = { id: "qx", label: "New pads", text: "How many new pads?", shows: "s", typical: "1 s", layers: ["change"], requires: ["change"], figures: ["new_pads", "pads_without_well"] };
    expect(alreadyShown(only, stepOf("ras-change").answers)).toBe(true);
    expect(chipQuestions([only], true, drawnBy("ras-change"), stepOf("ras-change").answers)).toEqual([]);
    expect(chipQuestions([only], true, drawnBy("ras-change"), undefined)).toHaveLength(1);
    expect(chipQuestions([only], true, drawnBy("ras-change"), stepOf("ras-tiles").answers)).toHaveLength(1);
  });

  test("Imagery & slope offers none for the acres over 10% slope or the mean slope", () => {
    for (const q of offered("ras-tiles")) expect(alreadyShown(q, stepOf("ras-tiles").answers), q.id).toBe(false);
    const slope = { id: "qs", label: "Slope", text: "t", shows: "s", typical: "1 s", layers: ["slope"], requires: ["slope"], figures: ["slope_gt_10pct_acres", "mean_slope"] };
    expect(chipQuestions([slope], true, drawnBy("ras-tiles"), stepOf("ras-tiles").answers)).toEqual([]);
  });

  test("the Screening step does not offer the best-cells question, whose card it is", () => {
    expect(offered("eng-screening").map((q) => q.id)).not.toContain("q12");
    expect(chipQuestions(ALL, true, drawnBy("eng-screening"), stepOf("eng-screening").answers).map((q) => q.id)).not.toContain("q12");
  });
});

interface Raw {
  steps: Record<string, { layers: string[]; prompt: string; attempts: { seconds: number; suggested: string[]; text: string }[] }>;
}
/** The asks were recorded before the app's names were added to the prompt of a map about the leases: the recorded prompt is the prompt without that sentence (aliases.ts). */
const asRecorded = (p: string): string => p.replace(/ Use these names where they apply:.*$/, "");
const RAW = JSON.parse(readFileSync(resolve(HERE, "../../../fixtures/genie/fresh_raw.json"), "utf8")) as Raw;

describe("fresh ideas, step by step, from the answers Genie gave on dev", () => {
  /** What the dock does with a step: the asks in turn, each answered as Genie answered on dev (a later ask than recorded gets the last), then the shown-figure filter. */
  async function freshOn(step: string) {
    const rec = RAW.steps[step];
    const prompts = freshPrompts(rec.layers, null);
    let n = 0;
    const asked: string[] = [];
    const ask = vi.fn(async (q: string) => {
      asked.push(q);
      const a = rec.attempts[Math.min(n++, rec.attempts.length - 1)];
      return { text: a.text, columns: [], rows: [], suggestedQuestions: a.suggested } as GenieAnswer;
    });
    resetAgent();
    await genieDock.askFresh(step, prompts, ask as never);
    const raw = genieDock.get().fresh.questions;
    const { kept, dropped } = applyShown(raw, (q) => q, stepOf(step).answers, figureTable);
    return { prompts, asked, raw, kept, dropped, recorded: rec.attempts.slice(0, 2).some((a) => a.suggested.length > 0) };
  }

  test("the prompt of every map step is the one that was asked of Genie, so the answers recorded are those of the step", () => {
    for (const [step, rec] of Object.entries(RAW.steps)) {
      expect(rec.layers, step).toEqual(drawnBy(step));
      expect(asRecorded(freshPrompts(rec.layers, null)[0]), `${step}: record the asks again (Genie's answers are in fixtures/genie/fresh_raw.json)`).toBe(rec.prompt);
    }
    const mapSteps = steps.filter((s) => s.kind === "map" || s.over_map).map((s) => s.id);
    expect(Object.keys(RAW.steps).sort()).toEqual(mapSteps.filter((id) => RAW.steps[id]).sort());
  });

  test("every step ends with fresh ideas unless Genie itself returned none, and what the filters took out is only what the step's card shows", async () => {
    const lines: string[] = [];
    for (const step of Object.keys(RAW.steps)) {
      const r = await freshOn(step);
      lines.push(`${step.padEnd(18)} asks ${r.asked.length}  raw ${r.raw.length}  kept ${r.kept.length}  dropped ${r.dropped.length}${r.dropped.length ? ` (${r.dropped.map((d) => figuresIn(d, figureTable).join("+")).join(", ")})` : ""}`);
      if (r.recorded) {
        // Genie suggested: a step ends with none only when the filters took every one, and then each was a figure the card shows
        for (const d of r.dropped) expect(figuresIn(d, figureTable).some((k) => (stepOf(step).answers ?? []).includes(k)), `${step}: ${d}`).toBe(true);
        expect(r.raw.length, `${step}: Genie suggested`).toBeGreaterThan(0);
        expect(r.kept.length + r.dropped.length).toBe(r.raw.length);
      } else {
        // Genie itself returned none to either ask
        expect(r.raw, `${step}: Genie returned none`).toEqual([]);
        expect(r.asked.length).toBe(2);
      }
    }
    if (process.env.STRATA_TABLE) console.log(`\n${lines.join("\n")}`);
  });

  test("Genie is asked again in other words when it suggests nothing, up to two asks, and stops at the first that suggests", async () => {
    const r = await freshOn("ras-bands");
    expect(r.asked).toHaveLength(2);
    expect(asRecorded(r.asked[0])).toBe(RAW.steps["ras-bands"].prompt);
    expect(r.asked[1]).toBe(recommendAltPrompt(["Imagery", "Wells of the lease", "Pipelines", "New ground"]));
    const one = await freshOn("reg-zoom");
    expect(one.asked).toHaveLength(1);
    expect(recommendPrompt(["Wells"], "Lease A")).not.toBe(recommendAltPrompt(["Wells"], "Lease A"));
  });
});

// ---------------------------------------------------------------------------------------------------------------------------------------------------------
// The dock on a step

let root: Root;
let container: HTMLElement;
let served: Record<string, Recommends>;
beforeEach(() => {
  container = document.createElement("div");
  document.body.appendChild(container);
  root = createRoot(container);
  resetAgent();
  forgetRecommends();
  served = {};
  vi.stubGlobal(
    "fetch",
    vi.fn(async (url: string) => {
      const step = new URL(url, "http://x").searchParams.get("step") ?? "";
      return new Response(JSON.stringify(served[step] ?? noRecommends(step)));
    }),
  );
});
afterEach(() => {
  act(() => root.unmount());
  container.remove();
  resetAgent();
  vi.unstubAllGlobals();
});
const flush = async () => act(async () => void (await new Promise((r) => setTimeout(r, 0))));
const click = async (el: Element | null | undefined) => {
  await act(async () => (el as HTMLElement).click());
  await flush();
};
const ctx = (): StrataContext => ({ queries: { run: async (key: string) => ({ rows: key === "gauges_latest_dots" ? [{ gauge_id: "g1" }] : [], source: "live" }) } as QueryClient, guard: { requestId: 1 }, tileSource: "volume", gauges: { frame: EMPTY_FRAME, error: null, source: null } });
const mount = async (node: ReactNode) => {
  await act(async () => root.render(<ScaleCtx.Provider value={EMPTY_SCALE}><StrataCtx.Provider value={ctx()}>{node}</StrataCtx.Provider></ScaleCtx.Provider>));
  await flush();
};
const dockOn = (step: string, ask?: (q: string) => Promise<GenieAnswer>) => (
  <GenieDock stepId={step} request={1} title="T" visible layers={drawnBy(step)} answers={stepOf(step).answers} ask={ask as never} />
);
const open = async () => {
  await click(container.querySelector("button.genie-pill"));
  await click(container.querySelector('button[data-ideas-btn="genie"]'));
};
const questions = (sel: string) => [...container.querySelectorAll(sel)].map((b) => b.querySelector(".agent-idea-question")!.textContent);

describe("the dock", () => {
  test("a vetted question for a figure the card shows is not listed, and one that goes beyond it comes last", async () => {
    served["ras-change"] = {
      ...noRecommends("ras-change"),
      vetted: [
        { question: "How many new pads on Lease A are farthest from a pipeline?", seconds: 17, rows: 5, draws: true, role: "pad" },
        { question: "What is the total acreage of new ground disturbed on Lease A since 2012?", seconds: 18, rows: 1, draws: false, role: null },
        { question: "How many active wells are there in Lease A?", seconds: 16, rows: 1, draws: true, role: "lease" },
      ],
    };
    await mount(dockOn("ras-change"));
    await open();
    expect(questions("button[data-recommended]")).toEqual(["How many active wells are there in Lease A?", "How many new pads on Lease A are farthest from a pipeline?"]);
  });

  test("the chips on Change are the questions about its layers and none of those about the gauges", async () => {
    await mount(dockOn("ras-change"));
    await click(container.querySelector("button.genie-pill"));
    const ids = [...container.querySelectorAll("button[data-question]")].map((b) => b.getAttribute("data-question")!);
    expect(ids.length).toBeGreaterThan(0);
    for (const g of ["q1", "q5", "q8"]) expect(ids).not.toContain(g);
    expect(ids).not.toContain("q12");
  });

  test("Genie suggesting nothing says so, keeps the vetted set, and offers no chip to ask about the map while something is offered", async () => {
    served["ras-micro"] = { ...noRecommends("ras-micro"), vetted: [{ question: "How many active wells are there in Lease A?", seconds: 16, rows: 1, draws: true, role: "lease" }] };
    const ask = vi.fn(async () => ({ text: "I can only fetch data", columns: [], rows: [], suggestedQuestions: undefined }) as GenieAnswer);
    await mount(dockOn("ras-micro", ask));
    await open();
    await click(container.querySelector("button[data-fresh]"));
    expect(ask).toHaveBeenCalledTimes(2);
    expect(container.querySelector("[data-fresh-none]")!.textContent).toBe("Genie had no new questions for this map.");
    expect(container.textContent).not.toMatch(/0 fresh ideas/);
    expect(questions("button[data-recommended]")).toEqual(["How many active wells are there in Lease A?"]);
    expect(container.querySelector("[data-ask-about]")).toBeNull();
  });

  test("with nothing vetted and no curated question that fits, the one chip left asks Genie about the map as a plain question, and its words show", async () => {
    let calls = 0;
    // The two asks for ideas get no suggestion; the plain question gets Genie's own words.
    const ask = vi.fn(async () => ({ text: ++calls <= 2 ? "x" : "I can only fetch data from the available tables.", columns: [], rows: [] }) as GenieAnswer);
    await mount(<GenieDock stepId="odd" request={1} title="T" visible layers={["viewshed"]} answers={[]} ask={ask as never} />);
    await open();
    await click(container.querySelector("button[data-fresh]"));
    expect(container.querySelector("[data-fresh-none]")!.textContent).toBe("Genie had no new questions for this map.");
    const chip = container.querySelector<HTMLButtonElement>("button[data-ask-about]")!;
    expect(chip.textContent).toBe("Ask Genie about this map");
    ask.mockClear();
    await click(chip);
    expect(ask).toHaveBeenCalledTimes(1);
    expect((ask.mock.calls[0] as unknown[])[0]).toMatch(/^This map shows .+ Suggest three specific questions/);
    expect(genieDock.get().answer?.text).toBe("I can only fetch data from the available tables.");
    expect(container.querySelector(".agent-text")?.textContent).toContain("I can only fetch data");
  });

  test("a fresh idea that repeats a vetted question, a near-duplicate of one, or the follow-up is not listed; a new one is", async () => {
    served["ras-change"] = {
      ...noRecommends("ras-change"),
      vetted: [
        { question: "What is the distribution of wells by status on Lease A?", seconds: 16, rows: 4, draws: false, role: null },
        { question: "Which NAIP imagery vintages are available for Lease A, and what are their resolutions and extents?", seconds: 21, rows: 3, draws: false, role: null },
      ],
    };
    const ideas = [
      "What is the distribution of wells by status on Lease A?",
      "Which NAIP imagery vintages cover Lease A, and what are their resolutions and coverage extents?",
      "What are the top five new ground patches on Lease A, and their distances to the nearest pipeline?",
      "How many pipelines cross Lease A, and how long is each one?",
    ];
    const ask = vi.fn(async () => ({ text: "x", columns: [], rows: [], suggestedQuestions: ideas }) as GenieAnswer);
    await mount(dockOn("ras-change", ask));
    await open();
    await click(container.querySelector("button[data-fresh]"));
    expect(ask).toHaveBeenCalledTimes(1);
    expect(questions("button[data-fresh-idea]")).toEqual([ideas[3]]);
  });

  test("fresh ideas that all repeat what the dock offers are asked for again, and say nothing new came", async () => {
    served["ras-change"] = { ...noRecommends("ras-change"), vetted: [{ question: "What is the distribution of wells by status on Lease A?", seconds: 16, rows: 4, draws: false, role: null }] };
    const ask = vi.fn(async () => ({ text: "x", columns: [], rows: [], suggestedQuestions: ["What is the distribution of wells by status on Lease A?"] }) as GenieAnswer);
    await mount(dockOn("ras-change", ask));
    await open();
    await click(container.querySelector("button[data-fresh]"));
    expect(ask).toHaveBeenCalledTimes(2);
    expect(container.querySelectorAll("button[data-fresh-idea]")).toHaveLength(0);
    expect(container.querySelector("[data-fresh-none]")!.textContent).toBe("Genie had no new questions for this map.");
  });

  test("fresh ideas that all ask for what the card shows say so, and are not listed", async () => {
    const ask = vi.fn(async () => ({ text: "x", columns: [], rows: [], suggestedQuestions: ["How many acres of new disturbance are on Lease A?", "How many acres of disturbed ground are on Lease A?"] }) as GenieAnswer);
    await mount(dockOn("ras-change", ask));
    await open();
    await click(container.querySelector("button[data-fresh]"));
    expect(ask).toHaveBeenCalledTimes(1);
    expect(container.querySelectorAll("button[data-fresh-idea]")).toHaveLength(0);
    expect(container.querySelector("[data-fresh-none]")!.textContent).toBe("Genie's new questions ask for what this map already shows.");
  });
});
