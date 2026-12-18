// @vitest-environment jsdom
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, expect, test } from "vitest";
import type { BasemapChoice, BasemapId } from "../map/basemap";
import type { MapController } from "../map/controller";
import type { LayerLoader } from "../map/loader";
import { MapStage } from "../map/MapStage";
import type { MapTheme } from "../map/layers";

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

const loader: LayerLoader = { load: () => new Promise(() => undefined) };

function setup() {
  const basemaps: BasemapId[] = [];
  const controller: MapController = {
    apply: () => undefined,
    moveTo: () => undefined,
    setGauges: () => undefined,
    setBasemap: (id) => void basemaps.push(id),
    resize: () => undefined,
    destroy: () => undefined,
  };
  const factory = async () => controller;
  const render = async (theme: MapTheme, basemap?: BasemapChoice) =>
    act(async () =>
      root.render(
        <MapStage view={{ center: [0, 0], zoom: 5 }} layers={[]} tileSource="volume" theme={theme} basemap={basemap} requestId={1} loader={loader} visible dimmed={false} createController={factory} reducedMotion={() => true} />,
      ),
    );
  return { basemaps, render };
}

const stage = () => container.querySelector(".map-layer") as HTMLElement;

test("the map is given the canvas of its theme, and a theme switch swaps it", async () => {
  const { basemaps, render } = setup();
  await render("dark");
  expect(basemaps).toEqual(["dark"]);
  expect(stage().dataset.basemap).toBe("dark");
  await render("light");
  expect(basemaps).toEqual(["dark", "light"]);
  expect(stage().dataset.basemap).toBe("light");
});

test("imagery and topo are the presenter's choice and stay through a theme switch", async () => {
  const { basemaps, render } = setup();
  await render("dark", "imagery");
  await render("light", "imagery");
  expect(basemaps).toEqual(["imagery"]);
  await render("light", "topo");
  await render("dark", "topo");
  expect(basemaps).toEqual(["imagery", "topo"]);
  await render("dark", "gray");
  expect(basemaps).toEqual(["imagery", "topo", "dark"]);
  expect(stage().dataset.basemap).toBe("dark");
});

test("a controller with no basemap (a test's fake) is left alone", async () => {
  const controller: MapController = { apply: () => undefined, moveTo: () => undefined, setGauges: () => undefined, resize: () => undefined, destroy: () => undefined };
  const factory = async () => controller;
  await act(async () =>
    root.render(<MapStage view={{ center: [0, 0], zoom: 5 }} layers={[]} tileSource="volume" requestId={1} loader={loader} visible dimmed={false} createController={factory} reducedMotion={() => true} />),
  );
  expect(stage().dataset.basemap).toBe("dark");
});
