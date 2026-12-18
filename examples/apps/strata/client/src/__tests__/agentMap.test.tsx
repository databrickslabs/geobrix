// @vitest-environment jsdom
// The Agent's answer on the map: what it publishes, how the map stage draws and frames it, and its entry in the legend.
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, test } from "vitest";
import { LAYER_DEFS, LAYER_LABELS, LAYER_TIPS, DATA_LEGEND, DRAWN_PARTS, styleLayers } from "../map/layers";
import { SUBJECTS } from "../agent/fit";
import { legendEntries } from "../map/legend";
import { answerStore } from "../map/answerStore";
import { sortAnswer } from "../agent/answerOnMap";
import type { MapController } from "../map/controller";
import { MapStage } from "../map/MapStage";
import { resetAgent } from "../agent/genieDockStore";
import type { GenieAnswer } from "../queries/genie";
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

const WELLS: GenieAnswer = { sql: "SELECT 1", text: "ok", columns: ["well_id", "lon", "lat"], rows: [["w1", "-103.5", "32.1"], ["w2", "-103.4", "32.2"]] };

describe("the Genie step", () => {
  const all = acts.flatMap((a) => a.steps);
  const step = all.find((s) => s.id === "agent-genie")!;

  test("is a map step over the basin, framed as the change at scale is, with no panel and no wide layout", () => {
    expect(step.kind).toBe("map");
    expect(step.panel).toBeUndefined();
    expect(step.layout).toBeUndefined();
    expect(step.view).toEqual(all.find((s) => s.id === "ras-scale-change")!.view);
  });

  test("opens on a neutral picture of the basin: the relief (quiet), the two leases, the wells and the pipelines (both dimmed); no layer is chosen for a question, and the counties are not drawn", () => {
    expect(step.layers).toEqual(["relief_basin", "leases", "wells_dim", "pipelines_dim", "answer"]);
    expect(step.layers).not.toContain("counties");
    expect(step.story).toEqual(["answer"]);
    expect(step.context).toEqual(["relief_basin", "leases", "wells_dim", "pipelines_dim"]);
    expect(step.quiet).toEqual(["relief_basin"]);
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
  const step = acts.flatMap((a) => a.steps).find((s) => s.id === "agent-genie")!;
  const entries = (theme: "dark" | "light") =>
    legendEntries(["answer", ...step.layers!], { theme, zoom: 9, tilesets: { relief_basin: { minzoom: 0, maxzoom: 12 } as never }, answerShapes: ["outline"], story: step.story, context: step.context, hasData: () => true });

  test("lists the answer first, in the Genie Agent's own group, and the ground after it under Context", () => {
    for (const theme of ["dark", "light"] as const) {
      const e = entries(theme);
      expect(e.map((x) => [x.id, x.role])).toEqual([
        ["answer", "agent"],
        ["wells_dim", "context"],
        ["leases", "context"],
        ["pipelines_dim", "context"],
        ["relief_basin", "context"],
      ]);
    }
  });

  test("each context layer can be switched; the counties (turned on by a question) are outlines with no change dot, the leases two lines", () => {
    const e = legendEntries(["counties", ...step.layers!], { theme: "dark", zoom: 9, tilesets: { relief_basin: { minzoom: 0, maxzoom: 12 } as never }, answerShapes: ["outline"], story: step.story, context: step.context, hasData: () => true });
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

  /** Past the pause before an answer is framed. */
  const settle = () => act(async () => void (await new Promise((r) => setTimeout(r, 200))));
  test("draws the places while the answer is shown, frames them once for each show, and clears them when it is taken off", async () => {
    const f = fake();
    await draw(f, null);
    expect(f.calls.answer).toEqual([null]);
    await draw(f, { sorted, n: 1 });
    await settle();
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
    await settle();
    expect(f.calls.moves.filter((m) => m.view.fit)).toHaveLength(1);
    await draw(f, { sorted, n: 2 });
    await settle();
    expect(f.calls.moves.filter((m) => m.view.fit)).toHaveLength(2);
    await draw(f, null);
    expect(f.calls.answer.at(-1)).toBeNull();
  });

  test("a single place is framed with room round it, not as a point", async () => {
    const f = fake();
    const one = sortAnswer({ columns: ["lon", "lat"], rows: [["-103.5", "32"]] })!;
    await draw(f, { sorted: one, n: 1 });
    await settle();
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

describe("the quiet pipelines", () => {
  const dim = styleLayers(LAYER_DEFS.pipelines_dim, "dark")[0] as { id: string; type: string; paint: Record<string, unknown> };
  const full = styleLayers(LAYER_DEFS.pipelines, "dark")[0] as { id: string; paint: Record<string, unknown> };

  test("are the pipelines' tiles drawn thinner, fainter and in the roads' grey, as the dimmed wells are", () => {
    expect(LAYER_DEFS.pipelines_dim).toMatchObject({ tileset: LAYER_DEFS.pipelines.tileset, sourceLayer: LAYER_DEFS.pipelines.sourceLayer, kind: "vector", order: LAYER_DEFS.pipelines.order });
    expect(dim).toMatchObject({ id: "strata-pipelines_dim", type: "line" });
    expect(dim.paint["line-color"]).not.toEqual(full.paint["line-color"]);
    expect(dim.paint["line-opacity"] as number).toBeLessThan(full.paint["line-opacity"] as number);
    expect(JSON.stringify(dim.paint["line-width"])).not.toEqual(JSON.stringify(full.paint["line-width"]));
  });

  test("have a title, a note and a tip of their own in the legend, and share the pipelines' feature card", () => {
    expect(LAYER_LABELS.pipelines_dim).toBe("Pipelines of the basin");
    expect(LAYER_TIPS.pipelines_dim).toMatch(/^Pipelines of the basin\n.+/);
  });

  test("count as pipelines for the questions' tags, as the dimmed wells count as wells", () => {
    expect(SUBJECTS.families.pipelines_dim).toBe("pipelines");
    expect(SUBJECTS.families.wells_dim).toBe("wells");
  });
});
