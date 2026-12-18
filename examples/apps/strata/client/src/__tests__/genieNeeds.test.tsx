// @vitest-environment jsdom
// The Genie Agent turns on the layers a question needs: the layers its subjects name when Ask is pressed, and the layer its answer's ids belong to when it comes. A layer on the
// map that is switched off is switched back on; others are added, under Added, for Genie's question; a step change and Reset map take them off; what cannot be drawn is said.
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { answerLayers, sortAnswer } from "../agent/answerOnMap";
import { genieDock, resetAgent } from "../agent/genieDockStore";
import { LAYER_DEFS } from "../map/layers";
import type { MapController } from "../map/controller";
import { layerNeeds, mapLayers } from "../map/layerChoices";
import { mapReset } from "../map/mapReset";
import { FRESH_MS, MapStage } from "../map/MapStage";
import type { GenieAnswer } from "../queries/genie";
import type { LayerState, TilesetInfo } from "../shared";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const tilesets = Object.fromEntries(Object.values(LAYER_DEFS).flatMap((d) => (d.tileset ? [[d.tileset, { tileset: d.tileset }]] : []))) as Record<string, TilesetInfo>;
const loader = { load: async (ids: string[]) => ({ ids, tilesets, wells: [] }) as LayerState };
function fakeController() {
  const calls = { focus: [] as unknown[] };
  const controller: MapController = { apply: () => undefined, moveTo: () => undefined, setGauges: () => undefined, resize: () => undefined, destroy: () => undefined, setHiddenLayers: () => undefined, setFocus: (f) => void calls.focus.push(f) };
  return { controller, calls };
}

let root: Root;
let container: HTMLElement;
beforeEach(() => {
  container = document.createElement("div");
  container.className = "stage-host";
  document.body.appendChild(container);
  root = createRoot(container);
  resetAgent();
});
afterEach(() => {
  act(() => root.unmount());
  container.remove();
  document.body.innerHTML = "";
  resetAgent();
});

const flush = () => act(async () => void (await new Promise((r) => setTimeout(r, 0))));
const stage = (c: MapController, layers: string[], o: { requestId?: number; stepLease?: string; unavailable?: string[]; off?: string[] } = {}) =>
  act(async () => root.render(<MapStage view={{ center: [0, 0], zoom: 12 }} layers={layers} tileSource="volume" requestId={o.requestId ?? 1} loader={loader} visible dimmed={false} off={o.off} stepLease={o.stepLease} unavailable={o.unavailable} answer={null} createController={async () => c} reducedMotion={() => true} />));
const need = async (n: { tags?: string[]; layers?: string[] }) => {
  await act(async () => layerNeeds.request(n));
  await flush();
};
const chip = (id: string) => container.querySelector<HTMLElement>(`.legend-chip[data-layer="${id}"]`);
const head = () => container.querySelector(".lg-head")?.textContent ?? "";

describe("the pieces", () => {
  test("an answer's ids name the layer: the wells for well ids, the gauges for gauges, and the wells of a lease are the wells", () => {
    const wells: GenieAnswer = { columns: ["well_id"], rows: [["w1"]] };
    expect(answerLayers(sortAnswer(wells))).toEqual(["wells"]);
    expect(answerLayers(null)).toEqual([]);
    expect(answerLayers(sortAnswer({ columns: ["n"], rows: [["3"]] }))).toEqual([]);
  });
});

describe("what is turned on", () => {
  test("a layer that is not on the map is added, under Added, for Genie's question, with an x", async () => {
    const { controller } = fakeController();
    await stage(controller, ["imagery"]);
    await need({ tags: ["wells"] });
    expect(chip("wells")!.dataset.role).toBe("added");
    expect(chip("wells")!.querySelector(".lg-genie")!.textContent).toBe("for Genie's question");
    expect(chip("wells")!.querySelector(".lg-remove")).not.toBeNull();
    expect(head()).toContain("1 added");
    await act(async () => (chip("wells")!.querySelector(".lg-remove") as HTMLElement).click());
    expect(chip("wells")).toBeNull();
  });

  test("the row of a layer the Genie Agent has just added pulses for a moment, then rests", async () => {
    const { controller } = fakeController();
    await stage(controller, ["imagery"]);
    await need({ tags: ["roads"] });
    expect(chip("roads")!.dataset.new).toBe("1");
    expect(chip("roads")!.className).toContain("is-new");
    await act(async () => void (await new Promise((r) => setTimeout(r, FRESH_MS + 100))));
    expect(chip("roads")!.dataset.new).toBeUndefined();
  });

  test("a layer the step owns that is switched off is switched on again, not added", async () => {
    const { controller } = fakeController();
    await stage(controller, ["imagery", "pipelines"]);
    await act(async () => (chip("pipelines")!.querySelector("button.lg-toggle") as HTMLElement).click());
    expect(chip("pipelines")!.dataset.hidden).toBe("1");
    await need({ tags: ["pipelines"] });
    expect(chip("pipelines")!.dataset.hidden).toBeUndefined();
    expect(head()).not.toContain("added");
    expect(chip("pipelines")!.querySelector(".lg-genie")).toBeNull();
  });

  test("a layer that is already shown is left alone, and a second ask for one added does not add it twice", async () => {
    const { controller } = fakeController();
    await stage(controller, ["imagery"]);
    await need({ tags: ["imagery"] });
    expect(head()).not.toContain("added");
    await need({ tags: ["wells", "roads"] });
    await need({ tags: ["wells"] });
    expect(head()).toContain("2 added");
  });

  test("an asked gauges layer is read by the page: the stage says what is added", async () => {
    const { controller } = fakeController();
    await stage(controller, ["imagery"]);
    await need({ tags: ["gauges"] });
    expect(mapLayers.get()).toEqual(["gauges"]);
  });

  test("a layer that covers the other lease only is not added; one that covers this lease is", async () => {
    const { controller } = fakeController();
    await stage(controller, ["imagery"], { stepLease: "hero" });
    await need({ tags: ["viewshed"] });
    expect(chip("viewshed")).toBeNull();
    await stage(controller, ["imagery"], { stepLease: "escarpment", requestId: 2 });
    await need({ tags: ["viewshed"] });
    expect(chip("viewshed")!.dataset.role).toBe("added");
  });

  test("a layer the step cannot read is not added", async () => {
    const { controller } = fakeController();
    await stage(controller, ["imagery"], { unavailable: ["gauges"] });
    await need({ tags: ["gauges"] });
    expect(chip("gauges")).toBeNull();
  });

  test("over the 3D terrain a deck layer is not added, and the legend says why", async () => {
    const { controller } = fakeController();
    await stage(controller, ["imagery", "terrain"]);
    await need({ tags: ["wells", "gauges"] });
    expect(chip("gauges")).toBeNull();
    expect(chip("wells")!.dataset.role).toBe("added");
    expect(container.querySelector(".lg-skip")!.textContent).toBe("The question needs gauges: not drawn over the 3D terrain.");
  });
});

describe("what takes them off", () => {
  test("a step change and Reset map remove what the Genie Agent added", async () => {
    const { controller } = fakeController();
    await stage(controller, ["imagery"]);
    await need({ tags: ["wells"] });
    expect(head()).toContain("1 added");
    await stage(controller, ["imagery", "slope"], { requestId: 2 });
    await flush();
    expect(head()).not.toContain("added");
    expect(mapLayers.get()).toEqual([]);
    await need({ tags: ["roads"] });
    expect(head()).toContain("1 added");
    await act(async () => mapReset.request(true));
    await flush();
    expect(head()).not.toContain("added");
    expect(chip("roads")).toBeNull();
  });
});

describe("asking turns the layers on", () => {
  test("Ask turns on the layers the question names while Genie is still thinking", async () => {
    const { controller } = fakeController();
    await stage(controller, ["imagery"]);
    let finish: (a: GenieAnswer) => void = () => undefined;
    const ask = vi.fn(() => new Promise<GenieAnswer>((r) => (finish = r)));
    await act(async () => void genieDock.ask("Which wells are within 1 km of a pipeline?", { all: [], stepId: "ras-micro", ask: ask as never }));
    await flush();
    expect(genieDock.get().phase).toBe("asking");
    expect(chip("wells")!.dataset.role).toBe("added");
    expect(chip("pipelines")!.dataset.role).toBe("added");
    expect(head()).toContain("2 added");
    await act(async () => finish({ columns: ["n"], rows: [["3"]] }));
  });

  test("an answer of well ids on a map with no wells adds them and focuses them", async () => {
    const { controller, calls } = fakeController();
    await stage(controller, ["imagery"]);
    // a question with no subject of its own: the layer comes from the ids
    const ask = vi.fn(async () => ({ conversationId: "c", sql: "SELECT 1", text: "ok", columns: ["well_id", "lon", "lat"], rows: [["w1", "-103.5", "32.1"], ["w2", "-103.4", "32.2"]] }) as GenieAnswer);
    expect(chip("wells")).toBeNull();
    const withAnswer = (answer: ReturnType<typeof genieDock.get>["sorted"]) =>
      act(async () => root.render(<MapStage view={{ center: [0, 0], zoom: 12 }} layers={["imagery"]} tileSource="volume" requestId={1} loader={loader} visible dimmed={false} answer={answer ? { sorted: answer, n: 1 } : null} createController={async () => controller} reducedMotion={() => true} />));
    await act(async () => void genieDock.ask("List them", { all: [], stepId: "ras-micro", ask: ask as never }));
    await flush();
    const sorted = genieDock.get().sorted!;
    await withAnswer(sorted);
    await flush();
    expect(chip("wells")!.dataset.role).toBe("added");
    expect(calls.focus.at(-1)).toMatchObject({ layer: "wells", ids: ["w1", "w2"], of: 2 });
  });

  test("an answer of well ids with the wells switched off in the legend switches them on and focuses them", async () => {
    const { controller, calls } = fakeController();
    await stage(controller, ["imagery", "wells"]);
    await act(async () => (chip("wells")!.querySelector("button.lg-toggle") as HTMLElement).click());
    expect(chip("wells")!.dataset.hidden).toBe("1");
    const ask = vi.fn(async () => ({ conversationId: "c", sql: "SELECT 1", text: "ok", columns: ["well_id", "lon", "lat"], rows: [["w1", "-103.5", "32.1"]] }) as GenieAnswer);
    await act(async () => void genieDock.ask("List them", { all: [], stepId: "ras-micro", ask: ask as never }));
    await flush();
    await act(async () => root.render(<MapStage view={{ center: [0, 0], zoom: 12 }} layers={["imagery", "wells"]} tileSource="volume" requestId={1} loader={loader} visible dimmed={false} answer={{ sorted: genieDock.get().sorted!, n: 1 }} createController={async () => controller} reducedMotion={() => true} />));
    await flush();
    expect(chip("wells")!.dataset.hidden).toBeUndefined();
    expect(head()).not.toContain("added");
    expect(calls.focus.at(-1)).toMatchObject({ layer: "wells", ids: ["w1"] });
  });
});
