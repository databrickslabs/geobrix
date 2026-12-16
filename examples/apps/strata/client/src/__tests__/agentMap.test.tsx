// @vitest-environment jsdom
// The Agent's answer on the map: the toggle in the panel, what it publishes, how the map stage draws and frames it, and its entry in the legend.
import { act, type ReactNode } from "react";
import { createRoot, type Root } from "react-dom/client";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { afterEach, beforeEach, describe, expect, test } from "vitest";
import { StrataCtx, type StrataContext } from "../context";
import { LAYER_DEFS, DATA_LEGEND, DRAWN_PARTS } from "../map/layers";
import { legendEntries } from "../map/legend";
import { ANSWER_STEP, answerStore, mapLayersFor } from "../map/answerStore";
import { sortAnswer } from "../agent/answerOnMap";
import type { MapController } from "../map/controller";
import { EMPTY_FRAME } from "../map/liveGauges";
import { MapStage } from "../map/MapStage";
import { PanelStep } from "../shell/Stage";
import { Agent, resetAgent } from "../panels/Agent";
import type { QueryClient } from "../queries/client";
import type { GenieAnswer } from "../queries/genie";
import { ScaleCtx } from "../scale/context";
import { EMPTY_SCALE } from "../scale/model";
import { acts } from "../data";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

let root: Root;
let container: HTMLElement;
beforeEach(() => {
  container = document.createElement("div");
  document.body.appendChild(container);
  root = createRoot(container);
  resetAgent();
});
afterEach(() => {
  act(() => root.unmount());
  container.remove();
  answerStore.hide();
});
const flush = async () => act(async () => void (await new Promise((r) => setTimeout(r, 0))));
const click = async (el: Element | null | undefined) => {
  await act(async () => (el as HTMLElement).click());
  await flush();
};
const ctx = (): StrataContext => ({ queries: { run: async () => ({ rows: [], source: "live" }) } as QueryClient, guard: { requestId: 1 }, tileSource: "volume", gauges: { frame: EMPTY_FRAME, error: null, source: null } });
const mount = (node: ReactNode) => act(() => root.render(<ScaleCtx.Provider value={EMPTY_SCALE}><StrataCtx.Provider value={ctx()}>{node}</StrataCtx.Provider></ScaleCtx.Provider>));
const chip = (id: string) => container.querySelector<HTMLButtonElement>(`button[data-question="${id}"]`);
const toggle = () => container.querySelector<HTMLButtonElement>("button.agent-view");

const WELLS: GenieAnswer = { sql: "SELECT 1", text: "ok", columns: ["well_id", "lon", "lat"], rows: [["w1", "-103.5", "32.1"], ["w2", "-103.4", "32.2"]] };
const COUNTS: GenieAnswer = { sql: "SELECT 1", text: "ok", columns: ["owner", "wells"], rows: [["BLM", "22828"]] };

describe("the cue to click Show on map", () => {
  const cued = () => toggle()!.classList.contains("is-cue");

  test("pulses the button when an answer has places, and stops at the click", async () => {
    mount(<Agent overMap={false} ask={async () => WELLS} />);
    expect(toggle()).toBeNull();
    await click(chip("q7"));
    expect(cued()).toBe(true);
    expect(toggle()!.getAttribute("data-cue")).toBe("1");
    // the button keeps its name and its state; the hint is the line under the table that says how many places there are
    expect(toggle()!.textContent).toBe("Show on map");
    const hint = toggle()!.getAttribute("aria-describedby")!;
    expect(container.querySelector(`#${hint}`)!.textContent).toBe("All 2 rows are on the map.");
    await click(toggle());
    expect(cued()).toBe(false);
    expect(toggle()!.hasAttribute("aria-describedby")).toBe(false);
    // back to the table: the cue does not come again for the same answer
    await click(toggle());
    expect(toggle()!.textContent).toBe("Show on map");
    expect(cued()).toBe(false);
  });

  test("is not given to an answer with no places, and ends when a new question goes out", async () => {
    let n = 0;
    mount(<Agent overMap={false} ask={async () => (n++ === 0 ? COUNTS : WELLS)} />);
    await click(chip("q6"));
    expect(toggle()!.disabled).toBe(true);
    expect(cued()).toBe(false);
    expect(toggle()!.hasAttribute("aria-describedby")).toBe(false);
    await click(chip("q7"));
    expect(cued()).toBe(true);
    n = 1;
    await click(chip("q3"));
    expect(cued()).toBe(true);
    n = 0;
    await click(chip("q6"));
    expect(cued()).toBe(false);
  });

  test("is still there when the presenter steps away and back without a click", async () => {
    mount(<Agent overMap={false} ask={async () => WELLS} />);
    await click(chip("q7"));
    mount(<div />);
    mount(<Agent overMap={false} ask={async () => WELLS} />);
    expect(cued()).toBe(true);
  });

  const CSS = readFileSync(join(dirname(fileURLToPath(import.meta.url)), "../styles/live.css"), "utf8");

  test("moves only when motion is welcome, with a steady ring that takes no room, in both themes", () => {
    const rule = (sel: string) => CSS.split("\n").find((l) => l.startsWith(sel))!;
    const steady = rule(".agent-view.is-cue {");
    expect(steady).toMatch(/box-shadow/);
    expect(steady).toMatch(/var\(--accent-text\)/);
    expect(steady).not.toMatch(/margin|padding|width|height|transform/);
    // The pulse (a finite run of three) lives only inside the no-preference query, so reduced motion sees the steady ring alone.
    expect(CSS).toMatch(/@media \(prefers-reduced-motion: no-preference\) \{\s*\.agent-view\.is-cue \{ animation: agent-cue-pulse 1\.5s ease-in-out 3; \}\s*\}/);
    expect(CSS.replace(/@media \(prefers-reduced-motion: no-preference\) \{[^}]*\}\s*\}/, "")).not.toMatch(/animation: agent-cue-pulse/);
    const tokens = readFileSync(join(dirname(fileURLToPath(import.meta.url)), "../styles/tokens.css"), "utf8");
    expect(tokens.match(/--accent-text:/g)).toHaveLength(2);
  });
});

describe("the toggle in the Agent panel", () => {
  test("is absent before an answer, and with places it reads Show on map, then Show table", async () => {
    mount(<Agent overMap={false} ask={async () => WELLS} />);
    expect(toggle()).toBeNull();
    await click(chip("q7"));
    expect(toggle()!.textContent).toBe("Show on map");
    expect(toggle()!.disabled).toBe(false);
    expect(toggle()!.getAttribute("aria-pressed")).toBe("false");
    expect(answerStore.get()).toBeNull();
    // an answer never flips the view itself: the presenter chooses
    expect(container.querySelector(".agent")!.classList.contains("is-on-map")).toBe(false);

    await click(toggle());
    expect(toggle()!.textContent).toBe("Show table");
    expect(toggle()!.getAttribute("aria-pressed")).toBe("true");
    expect(container.querySelector(".agent")!.classList.contains("is-on-map")).toBe(true);
    expect(answerStore.get()!.sorted.places!.placed).toBe(2);
    expect(answerStore.get()!.sorted.places!.role).toBe("lonlat");

    await click(toggle());
    expect(toggle()!.textContent).toBe("Show on map");
    expect(answerStore.get()).toBeNull();
    // the rows are the table's all the while
    expect(container.querySelectorAll(".agent-table tbody tr")).toHaveLength(2);
  });

  test("with no places in the answer it is disabled and says why, and the line under the table says so", async () => {
    mount(<Agent overMap={false} ask={async () => COUNTS} />);
    await click(chip("q6"));
    expect(toggle()!.disabled).toBe(true);
    expect(toggle()!.getAttribute("data-tip")).toContain("No places in this answer");
    expect(container.querySelector(".agent-places")!.textContent).toContain("No places in this answer");
    expect(answerStore.get()).toBeNull();
  });

  test("says how much of the answer is on the map under the table", async () => {
    mount(<Agent overMap={false} ask={async () => WELLS} />);
    await click(chip("q7"));
    expect(container.querySelector(".agent-places")!.textContent).toBe("All 2 rows are on the map.");
    expect(container.querySelector(".agent-places")!.getAttribute("data-places")).toBe("2");
  });

  test("a new question puts the panel back to the table; leaving the step takes the answer off the map; coming back puts it on again", async () => {
    let n = 0;
    mount(<Agent overMap={false} ask={async () => (n++ === 0 ? WELLS : COUNTS)} />);
    await click(chip("q7"));
    await click(toggle());
    expect(answerStore.get()).not.toBeNull();
    // stepping away: the panel is unmounted, and no other step draws the answer
    mount(<div />);
    expect(answerStore.get()).toBeNull();
    // stepping back: the same answer, still chosen for the map
    mount(<Agent overMap ask={async () => COUNTS} />);
    expect(container.querySelector(".agent")!.classList.contains("is-on-map")).toBe(true);
    expect(answerStore.get()!.sorted.places!.placed).toBe(2);
    // a question of the presenter's: the table again
    await click(chip("q6"));
    expect(answerStore.get()).toBeNull();
    expect(container.querySelector(".agent")!.classList.contains("is-on-map")).toBe(false);
  });
});

describe("the step's layout", () => {
  const step = acts.flatMap((a) => a.steps).find((s) => s.id === ANSWER_STEP)!;
  const topic = acts.find((a) => a.steps.includes(step))!;

  test("the Agent step is wide, with no view, and no step of the talk is over the map for it", () => {
    expect(step.layout).toBe("wide");
    expect(step.over_map).toBeFalsy();
    expect(step.view).toBeUndefined();
  });

  test("the Agent step names the ground its answer stands on: the answer is the point, the relief, the counties and the leases are context", () => {
    expect(step.layers).toEqual(["relief_basin", "counties", "leases", "answer"]);
    expect(step.story).toEqual(["answer"]);
    expect(step.context).toEqual(["relief_basin", "counties", "leases"]);
  });

  test("the context loads only while the answer is on the map", () => {
    const own = step.layers!;
    const held = ["slope"];
    // until the answer is shown the map holds what the steps before drew; the ground is the map's while the answer is on it
    expect(mapLayersFor(step.id, own, held, false)).toBe(held);
    expect(mapLayersFor(step.id, own, held, true)).toBe(own);
    // any other step holds the layers it is given (its own, or the last ones), answer or not
    expect(mapLayersFor("agent-wiring", undefined, held, false)).toBe(held);
    expect(mapLayersFor("ras-scale-change", ["scale_change"], ["scale_change"], false)).toEqual(["scale_change"]);
  });

  test("the panel takes the over-map layout, not the wide one, while the answer is on the map", () => {
    const html = (overMap: boolean) => {
      act(() => root.render(<ScaleCtx.Provider value={EMPTY_SCALE}><StrataCtx.Provider value={ctx()}><PanelStep act={topic} step={step} reveal={0} overMap={overMap} /></StrataCtx.Provider></ScaleCtx.Provider>));
      return container.querySelector("section.stage-panel")!.className;
    };
    expect(html(false)).toContain("is-wide");
    expect(html(false)).not.toContain("over-map");
    expect(html(true)).toContain("over-map");
    expect(html(true)).not.toContain("is-wide");
  });
});

describe("the legend entry", () => {
  test("is a layer of its own, drawn on the deck, that the legend can switch", () => {
    expect(LAYER_DEFS.answer).toBeDefined();
    expect(DATA_LEGEND).toContain("answer");
    expect(DRAWN_PARTS.answer).toEqual(["deck:answer"]);
    const [e] = legendEntries(["answer"], { theme: "dark", zoom: 8, tilesets: {}, answerShapes: ["point", "outline"] });
    expect(e.label).toBe("Genie Agent answer");
    expect(e.toggle).toBe(true);
    expect(e.drawn).toEqual(["deck:answer"]);
    expect(e.swatches.map((s) => s.kind)).toEqual(["point", "fill"]);
    expect(legendEntries(["answer"], { theme: "light", zoom: 8, tilesets: {}, answerShapes: ["outline"] })[0].swatches.map((s) => s.kind)).toEqual(["fill"]);
  });
});

describe("the context in the legend", () => {
  const step = acts.flatMap((a) => a.steps).find((s) => s.id === ANSWER_STEP)!;
  const entries = (theme: "dark" | "light") =>
    legendEntries(["answer", ...step.layers!], { theme, zoom: 9, tilesets: { relief_basin: { minzoom: 0, maxzoom: 12 } as never }, answerShapes: ["outline"], story: step.story, context: step.context, hasData: () => true });

  test("lists the answer first, in the Genie Agent's own group, and the ground after it under Context", () => {
    for (const theme of ["dark", "light"] as const) {
      const e = entries(theme);
      expect(e.map((x) => [x.id, x.role])).toEqual([
        ["answer", "agent"],
        ["counties", "context"],
        ["leases", "context"],
        ["relief_basin", "context"],
      ]);
    }
  });

  test("each context layer can be switched; the counties are outlines with no change dot, the leases two lines", () => {
    const e = entries("dark");
    const by = (id: string) => e.find((x) => x.id === id)!;
    expect(by("counties").toggle).toBe(true);
    expect(by("counties").drawn).toEqual(["deck:counties"]);
    expect(by("counties").swatches.map((s) => s.label)).toEqual(["Loving County, TX", "Ward County, TX"]);
    expect(by("leases").toggle).toBe(true);
    expect(by("leases").drawn).toEqual(["deck:leases"]);
    expect(by("leases").swatches.map((s) => s.kind)).toEqual(["line", "line"]);
    expect(by("relief_basin").toggle).toBe(true);
  });

  test("the change layer keeps its dot, the counties layer has none", () => {
    const o = { theme: "dark" as const, zoom: 9, tilesets: {}, hasData: () => true };
    expect(legendEntries(["scale_change"], o)[0].swatches.some((s) => s.kind === "point")).toBe(true);
    expect(legendEntries(["counties"], o)[0].swatches.some((s) => s.kind === "point")).toBe(false);
  });
});

describe("the map stage", () => {
  const sorted = sortAnswer({ columns: WELLS.columns, rows: WELLS.rows })!;
  const places = sorted.places!;
  function fake() {
    const calls = { answer: [] as unknown[], moves: [] as { view: { fit?: { bounds: number[]; maxZoom?: number } }; padding: unknown }[], hidden: [] as string[][] };
    const controller: MapController = {
      apply: () => undefined,
      setGauges: () => undefined,
      setAnswer: (p) => void calls.answer.push(p),
      moveTo: (view, _jump, padding) => void calls.moves.push({ view, padding }),
      setHiddenLayers: (ids) => void calls.hidden.push(ids),
      resize: () => undefined,
      destroy: () => undefined,
    };
    return { calls, factory: async () => controller };
  }
  const loader = { load: async (ids: string[]) => ({ ids, tilesets: {}, wells: [] }) };
  const draw = (f: ReturnType<typeof fake>, answer: { sorted: typeof sorted; n: number } | null) =>
    act(async () => root.render(<MapStage view={{ center: [0, 0], zoom: 5 }} layers={[]} tileSource="volume" requestId={1} loader={loader} visible dimmed={false} answer={answer} createController={f.factory} reducedMotion={() => true} />));

  test("draws the places while the answer is shown, frames them once for each show, and clears them when it is taken off", async () => {
    const f = fake();
    await draw(f, null);
    expect(f.calls.answer).toEqual([null]);
    await draw(f, { sorted, n: 1 });
    expect(f.calls.answer.at(-1)).toBe(places);
    const fits = f.calls.moves.filter((m) => m.view.fit);
    expect(fits).toHaveLength(1);
    const [w, s, e, n] = fits[0].view.fit!.bounds;
    // the box holds the places, with some air round them
    expect(w).toBeLessThanOrEqual(-103.5);
    expect(e).toBeGreaterThanOrEqual(-103.4);
    expect(s).toBeLessThanOrEqual(32.1);
    expect(n).toBeGreaterThanOrEqual(32.2);
    // a re-render of the same show does not fly again; a new show does
    await draw(f, { sorted, n: 1 });
    expect(f.calls.moves.filter((m) => m.view.fit)).toHaveLength(1);
    await draw(f, { sorted, n: 2 });
    expect(f.calls.moves.filter((m) => m.view.fit)).toHaveLength(2);
    await draw(f, null);
    expect(f.calls.answer.at(-1)).toBeNull();
  });

  test("a single place is framed with room round it, not as a point", async () => {
    const f = fake();
    const one = sortAnswer({ columns: ["lon", "lat"], rows: [["-103.5", "32"]] })!;
    await draw(f, { sorted: one, n: 1 });
    const [w, s, e, n] = f.calls.moves.find((m) => m.view.fit)!.view.fit!.bounds;
    expect(e - w).toBeGreaterThan(0.0199);
    expect(n - s).toBeGreaterThan(0.0199);
  });

  test("lists the answer in the legend, and a click on its entry turns the deck part off", async () => {
    const f = fake();
    await draw(f, { sorted, n: 1 });
    const entry = container.querySelector<HTMLElement>('.map-legend li[data-layer="answer"]')!;
    expect(entry.textContent).toContain("Genie Agent answer");
    expect(entry.textContent).toContain("A place the answer names");
    expect(container.querySelector(".map-legend")!.getAttribute("data-hidden-count")).toBeNull();
    await click(entry.querySelector("button.lg-toggle"));
    expect(container.querySelector('.map-legend li[data-layer="answer"]')!.getAttribute("data-hidden")).toBe("1");
    // the part is named for the controller: the map hides it
    expect(f.calls.hidden.at(-1)).toContain("deck:answer");
  });
});
