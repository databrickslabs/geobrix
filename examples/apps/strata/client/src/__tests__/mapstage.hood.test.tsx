// @vitest-environment jsdom
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import type { MapController } from "../map/controller";
import type { LayerLoader } from "../map/loader";
import { MapStage } from "../map/MapStage";
import type { LayerState } from "../shared";
import { HoodCtx, makeHood } from "../shell/hood";
import type { Step } from "../shell/types";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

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

const controller: MapController = { apply: () => undefined, moveTo: () => undefined, setGauges: () => undefined, resize: () => undefined, destroy: () => undefined };
const factory = async () => controller;
const step = (targets: string[]): Step => ({
  id: "s",
  kind: "map",
  title: "S",
  drawer: targets.map((t) => ({ target: t, tab: t, headline: `The ${t} layer`, sentence: "One sentence.", side: "geobrix" as const, facts: [{ v: "1", l: "a" }, { v: "2", l: "b" }], file: "f.py", start: "x", lang: "python" })),
});

async function show(ids: string[], targets: string[], open = vi.fn()) {
  const state: LayerState = { ids, tilesets: {}, wells: [] };
  const loader: LayerLoader = { load: async () => state };
  await act(async () =>
    root.render(
      <HoodCtx.Provider value={makeHood(step(targets), open)}>
        <MapStage view={{ center: [0, 0], zoom: 13 }} layers={ids} tileSource="volume" requestId={1} loader={loader} visible dimmed={false} createController={factory} reducedMotion={() => true} />
      </HoodCtx.Provider>,
    ),
  );
  await act(async () => {
    await Promise.resolve();
  });
  return open;
}
const chips = () => [...container.querySelectorAll<HTMLElement>(".legend-chip")].map((c) => [c.dataset.layer, c.querySelector("button")?.getAttribute("aria-label") ?? null]);

test("a layer with an entry has a chip with a marker; the slope legend chip stays; a layer with neither has no chip", async () => {
  await show(["imagery", "hillshade", "slope"], ["imagery"]);
  expect(chips()).toEqual([
    ["imagery", "Under the hood: The imagery layer"],
    ["slope", null],
  ]);
});

test("the slope chip carries the marker when the step has an entry for it", async () => {
  await show(["imagery", "hillshade", "slope"], ["slope", "hillshade"]);
  expect(chips()).toEqual([
    ["slope", "Under the hood: The slope layer"],
    ["hillshade", "Under the hood: The hillshade layer"],
  ]);
});

test("with no entries, the legend is what it was: only the layers that need one", async () => {
  await show(["imagery", "hillshade", "slope"], []);
  expect(chips()).toEqual([["slope", null]]);
  await show(["imagery"], []);
  expect(container.querySelector(".map-legend")).toBeNull();
});

test("a click on a layer's marker opens the drawer at that layer", async () => {
  const open = await show(["imagery", "hillshade", "slope"], ["hillshade"]);
  act(() => container.querySelector<HTMLButtonElement>(".legend-chip[data-layer=hillshade] button")!.click());
  expect(open).toHaveBeenCalledWith("hillshade");
});
