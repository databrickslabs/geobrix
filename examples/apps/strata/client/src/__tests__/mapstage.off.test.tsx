// @vitest-environment jsdom
// A step's `off` layers: drawn, but switched off when the step opens, and again each time it is opened.
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, test } from "vitest";
import { LAYER_DEFS } from "../map/layers";
import type { MapController } from "../map/controller";
import type { LayerLoader } from "../map/loader";
import { MapStage } from "../map/MapStage";
import type { LayerState } from "../shared";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const tilesets = Object.fromEntries(Object.values(LAYER_DEFS).flatMap((d) => (d.tileset ? [[d.tileset, { tileset: d.tileset }]] : []))) as never;
const IDS = ["imagery", "slope", "change"];
const loader: LayerLoader = { load: async (ids) => ({ ids, tilesets, wells: [] }) as LayerState };

function fakeController() {
  const hiddenCalls: string[][] = [];
  /** What the map had been told was off at the moment each apply (the drawing of the step's layers) was called. */
  const hiddenAtApply: string[][] = [];
  const controller: MapController = { apply: () => void hiddenAtApply.push(hiddenCalls.at(-1) ?? []), moveTo: () => undefined, setGauges: () => undefined, resize: () => undefined, destroy: () => undefined, setHiddenLayers: (ids) => void hiddenCalls.push(ids) };
  return { controller, hiddenCalls, hiddenAtApply };
}

let root: Root;
let container: HTMLElement;
beforeEach(() => {
  container = document.createElement("div");
  document.body.appendChild(container);
  root = createRoot(container);
});
afterEach(() => {
  act(() => root.unmount());
  container.remove();
});

const view = { center: [-103.84, 31.9] as [number, number], zoom: 13 };
const stage = (c: MapController, requestId: number, off?: string[]) => (
  <MapStage view={view} layers={IDS} tileSource="volume" requestId={requestId} loader={loader} visible dimmed={false} story={["slope", "imagery"]} off={off} createController={async () => c} reducedMotion={() => true} />
);
const flush = () => act(async () => { await new Promise((r) => setTimeout(r, 0)); });
const chip = (id: string) => container.querySelector<HTMLElement>(`.legend-chip[data-layer="${id}"]`)!;
const head = () => container.querySelector(".lg-head")?.textContent ?? "";
const lastHidden = (h: string[][]) => h.at(-1) ?? [];

describe("a step's off layers", () => {
  test("open hidden: dimmed, tagged, counted, and handed to the map as hidden; the others are on", async () => {
    const { controller, hiddenCalls } = fakeController();
    await act(async () => root.render(stage(controller, 1, ["change"])));
    await flush();
    expect(chip("change").dataset.hidden).toBe("1");
    expect(chip("change").querySelector(".lg-hidden")?.textContent).toBe("hidden");
    expect(chip("slope").dataset.hidden).toBeUndefined();
    expect(head()).toContain("1 hidden");
    expect(lastHidden(hiddenCalls).some((id) => id.includes("change"))).toBe(true);
    expect(lastHidden(hiddenCalls).some((id) => id.includes("slope"))).toBe(false);
  });

  test("with no off the step opens with everything on", async () => {
    const { controller } = fakeController();
    await act(async () => root.render(stage(controller, 1)));
    await flush();
    expect(container.querySelectorAll(".legend-chip[data-hidden]")).toHaveLength(0);
    expect(head()).not.toContain("hidden");
  });

  test("the user can switch an off layer on, Show all layers turns every one on, and a new request opens in the step's own default again", async () => {
    const { controller, hiddenCalls } = fakeController();
    await act(async () => root.render(stage(controller, 1, ["change"])));
    await flush();
    const toggle = (id: string) => act(async () => chip(id).querySelector<HTMLButtonElement>("button.lg-toggle")!.click());
    await toggle("change");
    expect(chip("change").dataset.hidden).toBeUndefined();
    expect(lastHidden(hiddenCalls).some((id) => id.includes("change"))).toBe(false);
    // hide the slope too, then Show all layers (shown only while something is hidden)
    await toggle("slope");
    expect(head()).toContain("1 hidden");
    await act(async () => [...container.querySelectorAll<HTMLButtonElement>("button")].find((b) => b.textContent === "Show all layers")!.click());
    expect(container.querySelectorAll(".legend-chip[data-hidden]")).toHaveLength(0);
    // another step, then this one again (a new request id): the off layer is off, the rest on
    await act(async () => root.render(stage(controller, 2, ["change"])));
    await flush();
    expect(chip("change").dataset.hidden).toBe("1");
    expect(chip("slope").dataset.hidden).toBeUndefined();
  });

  test("Show all layers turns an off layer on", async () => {
    const { controller } = fakeController();
    await act(async () => root.render(stage(controller, 1, ["change"])));
    await flush();
    const reset = [...container.querySelectorAll<HTMLButtonElement>("button")].find((b) => b.textContent === "Show all layers")!;
    expect(reset).toBeTruthy();
    await act(async () => reset.click());
    expect(chip("change").dataset.hidden).toBeUndefined();
    expect([...container.querySelectorAll("button")].some((b) => b.textContent === "Show all layers")).toBe(false);
  });
  test("the map is told what is off before it is told to draw, so an off layer is never added visible, on arrival and on each return", async () => {
    const { controller, hiddenAtApply } = fakeController();
    await act(async () => root.render(stage(controller, 1, ["change"])));
    await flush();
    expect(hiddenAtApply.length).toBeGreaterThan(0);
    for (const h of hiddenAtApply) expect(h.some((id) => id.includes("change")), "change is off at every apply").toBe(true);
    const n = hiddenAtApply.length;
    // the user switches it on; a new request (away and back) draws it again, and it is off at that apply too
    await act(async () => chip("change").querySelector<HTMLButtonElement>("button.lg-toggle")!.click());
    await act(async () => root.render(stage(controller, 2, ["change"])));
    await flush();
    expect(hiddenAtApply.length).toBeGreaterThan(n);
    expect(hiddenAtApply.at(-1)!.some((id) => id.includes("change"))).toBe(true);
  });
});
