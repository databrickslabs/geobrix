// @vitest-environment jsdom
// The Genie Agent's dock follows the layers on the map (the step's, less those switched off in the legend, plus those added with + Layers): the Suggestions, the chips and
// the start question re-rank from them; the vetted recommends that no longer fit are dropped; a cue says the map has changed; fresh ideas are asked about the layers on the map,
// kept for each (step, set of layers), and marked as for the earlier map when the set changes.
import { act, type ReactNode } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { GenieDock } from "../agent/GenieDock";
import { genieDock, resetAgent } from "../agent/genieDockStore";
import { forgetRecommends, freshPrompts, noRecommends, recommendPrompt, type Recommends } from "../agent/recommends";
import { layerSetKey } from "../agent/questions";
import { StrataCtx, type StrataContext } from "../context";
import { LAYER_DEFS } from "../map/layers";
import type { MapController } from "../map/controller";
import { EMPTY_FRAME } from "../map/liveGauges";
import { mapReset } from "../map/mapReset";
import { MapStage } from "../map/MapStage";
import type { QueryClient } from "../queries/client";
import type { GenieAnswer } from "../queries/genie";
import { ScaleCtx } from "../scale/context";
import { EMPTY_SCALE } from "../scale/model";
import type { LayerState, TilesetInfo } from "../shared";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const SET: Recommends = {
  step: "reg-zoom",
  generatedAt: "2026-12-16T10:00:00Z",
  prompt: "This map shows Wells and Gauges over a pad. Suggest three specific questions.",
  titles: ["Wells", "Gauges"],
  area: "a pad",
  vetted: [
    { question: "Which gauges are falling?", seconds: 18.5, rows: 4, draws: true, role: null },
    { question: "Which owners hold the most wells?", seconds: 22.4, rows: 21, draws: false, role: null },
  ],
};

let root: Root;
let container: HTMLElement;
beforeEach(() => {
  container = document.createElement("div");
  container.className = "stage-host";
  document.body.appendChild(container);
  root = createRoot(container);
  resetAgent();
  forgetRecommends();
  vi.stubGlobal(
    "fetch",
    vi.fn(async (url: string) => {
      const step = new URL(url, "http://x").searchParams.get("step") ?? "";
      return new Response(JSON.stringify(step === "reg-zoom" ? SET : noRecommends(step)));
    }),
  );
});
afterEach(() => {
  act(() => root.unmount());
  container.remove();
  document.body.innerHTML = "";
  resetAgent();
  vi.unstubAllGlobals();
});
const flush = async () => act(async () => void (await new Promise((r) => setTimeout(r, 0))));
const click = async (el: Element | null | undefined) => {
  expect(el).toBeTruthy();
  await act(async () => (el as HTMLElement).click());
  await flush();
};
const ctx = (): StrataContext => ({ queries: { run: async (key: string) => ({ rows: key === "gauges_latest_dots" ? [{ gauge_id: "g1" }] : [], source: "live" }) } as QueryClient, guard: { requestId: 1 }, tileSource: "volume", gauges: { frame: EMPTY_FRAME, error: null, source: null } });
const mount = async (node: ReactNode) => {
  await act(async () => root.render(<ScaleCtx.Provider value={EMPTY_SCALE}><StrataCtx.Provider value={ctx()}>{node}</StrataCtx.Provider></ScaleCtx.Provider>));
  await flush();
};

describe("the layers on the map as one value", () => {
  test("a set is named by its sorted layers, the Genie answer left out", () => {
    expect(layerSetKey(["wells", "roads", "answer", "wells"])).toBe("roads,wells");
    expect(layerSetKey(["roads", "wells"])).toBe(layerSetKey(["wells", "roads"]));
  });
});

// ---------------------------------------------------------------------------------------------------------------------------------------------------------
// The map stage hands the dock the layers on the map: the step's, less the legend's off, plus those added.

const tilesets = Object.fromEntries(Object.values(LAYER_DEFS).flatMap((d) => (d.tileset ? [[d.tileset, { tileset: d.tileset }]] : []))) as Record<string, TilesetInfo>;
const loader = { load: async (ids: string[]) => ({ ids, tilesets, wells: [] }) as LayerState };
const controller: MapController = { apply: () => undefined, setGauges: () => undefined, moveTo: () => undefined, resize: () => undefined, destroy: () => undefined, setHiddenLayers: () => undefined };
const stage = (layers: string[], requestId = 1, stepId = "ras-micro") =>
  mount(<MapStage view={{ center: [0, 0], zoom: 12 }} layers={layers} tileSource="volume" requestId={requestId} loader={loader} visible dimmed={false} createController={async () => controller} reducedMotion={() => true} dock={{ stepId, request: requestId, title: "The step" }} />);
const chips = () => [...document.querySelectorAll<HTMLElement>("button[data-question]")].map((b) => b.dataset.question);
const box = () => document.querySelector<HTMLTextAreaElement>(".genie-dock textarea")!;
const addLayer = async (id: string) => {
  if (!document.querySelector(".lg-panel")) await click(container.querySelector(".lg-add"));
  await click(document.querySelector(`.lg-panel input[data-layer="${id}"]`));
};

describe("the dock follows the map", () => {
  beforeEach(() => genieDock.setOpen(1, true));

  test("adding wells brings the wells' questions into the chips, and switching them off in the legend takes them out", async () => {
    await stage(["imagery"]);
    expect(chips()).toEqual(["q11"]);
    await addLayer("wells");
    expect(chips()).toContain("q10");
    await click(container.querySelector('.legend-chip[data-layer="wells"] button.lg-toggle'));
    expect(chips()).toEqual(["q11"]);
    await click(container.querySelector('.legend-chip[data-layer="wells"] button.lg-toggle'));
    expect(chips()).toContain("q10");
  });

  test("a step's own layer switched off in the legend drops its questions, and a step change puts the added ones away", async () => {
    await stage(["imagery", "wells"], 1);
    expect(chips()).toEqual(expect.arrayContaining(["q10", "q11"]));
    await click(container.querySelector('.legend-chip[data-layer="wells"] button.lg-toggle'));
    expect(chips()).toEqual(["q11"]);
    await addLayer("pipelines");
    await addLayer("roads");
    act(() => genieDock.setOpen(2, true));
    await stage(["imagery"], 2);
    expect(chips()).toEqual(["q11"]);
  });

  test("Reset map takes the added layers' questions out too", async () => {
    await stage(["imagery"]);
    await addLayer("wells");
    expect(chips()).toContain("q10");
    await act(async () => mapReset.request(true));
    await flush();
    expect(chips()).toEqual(["q11"]);
  });

  test("the start question follows the layers while the box is untouched, and never overwrites a typed or held one", async () => {
    await stage(["imagery"]);
    const before = box().value;
    expect(before).not.toBe("");
    await addLayer("wells");
    expect(box().value).not.toBe(before);
    // typed: the box is the presenter's
    const typed = "How many wells are in the lease?";
    await act(async () => genieDock.setDraft(typed));
    await addLayer("pipelines");
    await addLayer("roads");
    expect(box().value).toBe(typed);
  });

  test("a held question stays through a change of layers", async () => {
    const ask = vi.fn(async () => ({ conversationId: "c", sql: "SELECT 1", text: "ok", columns: ["a"], rows: [["1"]] }) as GenieAnswer);
    await stage(["imagery"]);
    await act(async () => void genieDock.ask(box().value, { all: [], stepId: "ras-micro", ask: ask as never }));
    await flush();
    const held = box().value;
    await addLayer("wells");
    expect(box().value).toBe(held);
  });
});

// ---------------------------------------------------------------------------------------------------------------------------------------------------------
// Genie recommends and fresh ideas.

const genieBtn = () => container.querySelector<HTMLButtonElement>('button[data-ideas-btn="genie"]')!;
const recommended = () => [...container.querySelectorAll("button[data-recommended] .agent-idea-question")].map((e) => e.textContent);
const freshBtn = () => container.querySelector<HTMLButtonElement>("button[data-fresh]")!;
const freshIdeas = () => [...container.querySelectorAll("button[data-fresh-idea] .agent-idea-question")].map((e) => e.textContent);
const cue = () => container.querySelector<HTMLElement>("[data-map-changed]");
const stale = () => container.querySelector<HTMLElement>("[data-fresh-stale]");
const DEFAULTS = ["surface", "roads", "wells", "gauges"];
const dock = (layers: string[], ask?: ReturnType<typeof vi.fn>, step = "reg-zoom") => <GenieDock stepId={step} request={1} title="T" visible layers={layers} defaultLayers={DEFAULTS} ask={ask as never} />;
const openGenie = async () => {
  await click(container.querySelector("button.genie-pill"));
  await click(genieBtn());
};
const suggestedBy = (...questions: string[]) => vi.fn(async (_q: string) => ({ text: "no", columns: [], rows: [], suggestedQuestions: questions }) as GenieAnswer);

describe("the vetted recommends", () => {
  test("on the step's own layers all show; once the layers differ, those that no longer fit are dropped", async () => {
    await mount(dock(DEFAULTS));
    await openGenie();
    expect(recommended()).toEqual(["Which gauges are falling?", "Which owners hold the most wells?"]);
    await mount(dock(["surface", "roads", "wells"]));
    expect(recommended()).toEqual(["Which owners hold the most wells?"]);
    await mount(dock(["roads"]));
    expect(recommended()).toEqual([]);
  });
});

describe("the cue", () => {
  test("is there while the layers differ from the step's, once, and not while they are the step's", async () => {
    await mount(dock(DEFAULTS));
    await openGenie();
    expect(cue()).toBeNull();
    await mount(dock([...DEFAULTS, "watersheds"]));
    expect(cue()!.textContent).toBe("The map has changed — ✦ Fresh ideas for this map");
    expect(container.querySelectorAll("[data-map-changed]")).toHaveLength(1);
    await mount(dock(["surface", "roads", "wells"]));
    expect(cue()).not.toBeNull();
    await mount(dock([...DEFAULTS].reverse()));
    expect(cue()).toBeNull();
  });

  test("its button asks for fresh ideas on the map as it is", async () => {
    const ask = suggestedBy("Which operator has the most wells?");
    await mount(dock(["surface", "wells"], ask));
    await openGenie();
    await click(cue()!.querySelector("button"));
    expect(ask).toHaveBeenCalledTimes(1);
    expect(freshIdeas()).toEqual(["Which operator has the most wells?"]);
  });
});

describe("fresh ideas are asked about the layers on the map", () => {
  test("the prompt names the layers on the map and not the step's titles, and the subjects follow them", async () => {
    const ask = suggestedBy("Which operator has the most wells?");
    await mount(dock(["surface", "wells", "watersheds"], ask));
    await openGenie();
    await click(freshBtn());
    const prompt = (ask.mock.calls[0] as unknown as string[])[0];
    expect(prompt).toContain("This map shows Public and trust land, Wells and Watersheds over a pad.");
    expect(prompt).not.toContain("Gauges");
    expect(prompt).toContain("Every question must be about");
    expect(prompt).toContain("watersheds");
  });

  test("on the step's own layers the pre-show's words are used, as before", async () => {
    const ask = suggestedBy("Which operator has the most wells?");
    await mount(dock(DEFAULTS, ask));
    await openGenie();
    await click(freshBtn());
    expect((ask.mock.calls[0] as unknown as string[])[0]).toBe(SET.prompt);
  });

  test("the pieces: with the map changed the pre-show's prompt and titles are set aside, its area kept", () => {
    const steer = undefined;
    expect(freshPrompts(["wells", "roads"], SET, steer)[0]).toBe(SET.prompt);
    expect(freshPrompts(["wells", "roads"], SET, steer, true)[0]).toBe(recommendPrompt(["Wells", "roads"], "a pad"));
  });

  test("asking again for the same layers reuses what came back; other layers ask Genie", async () => {
    const ask = suggestedBy("Which operator has the most wells?");
    await mount(dock(["surface", "wells"], ask));
    await openGenie();
    await click(freshBtn());
    await click(freshBtn());
    expect(ask).toHaveBeenCalledTimes(1);
    expect(freshIdeas()).toEqual(["Which operator has the most wells?"]);
    // the same set in another order is the same set
    await mount(dock(["wells", "surface"], ask));
    await click(freshBtn());
    expect(ask).toHaveBeenCalledTimes(1);
    await mount(dock(["surface", "wells", "roads"], ask));
    await click(freshBtn());
    expect(ask).toHaveBeenCalledTimes(2);
  });

  test("nothing is asked as the layers change", async () => {
    const ask = suggestedBy("Which operator has the most wells?");
    await mount(dock(["surface", "wells"], ask));
    await openGenie();
    await mount(dock(["surface", "wells", "roads"], ask));
    await mount(dock(["surface"], ask));
    expect(ask).not.toHaveBeenCalled();
  });

  test("the ideas of an earlier map are marked, with a Refresh that asks about the map now; the mark goes when they are for the map", async () => {
    const ask = suggestedBy("Which operator has the most wells?");
    await mount(dock(["surface", "wells"], ask));
    await openGenie();
    await click(freshBtn());
    expect(stale()).toBeNull();
    await mount(dock(["surface", "wells", "roads"], ask));
    expect(stale()!.textContent).toContain("for the earlier map");
    expect(freshIdeas()).toEqual(["Which operator has the most wells?"]);
    await click(stale()!.querySelector("button"));
    expect(ask).toHaveBeenCalledTimes(2);
    expect((ask.mock.calls[1] as unknown as string[])[0]).toContain("Roads".toLowerCase());
    expect(stale()).toBeNull();
    // back to the first set: its ideas are there from the cache, and the mark is for the set that is shown now
    await mount(dock(["surface", "wells"], ask));
    expect(stale()).not.toBeNull();
    await click(stale()!.querySelector("button"));
    expect(ask).toHaveBeenCalledTimes(2);
    expect(stale()).toBeNull();
  });
});
