// @vitest-environment jsdom
// + Layers on the map stage: the panel lists every layer, the step's own checked and the rest not; a check adds a layer for this step, an uncheck takes it off;
// the legend groups what was added; a step change and Reset map clear it; a Genie focus works on an added layer.
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, test } from "vitest";
import { sortAnswer } from "../agent/answerOnMap";
import { LAYER_DEFS } from "../map/layers";
import type { MapController } from "../map/controller";
import type { LayerLoader } from "../map/loader";
import { mapReset } from "../map/mapReset";
import { MapStage } from "../map/MapStage";
import type { LayerState, TilesetInfo } from "../shared";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const tilesets = Object.fromEntries(Object.values(LAYER_DEFS).flatMap((d) => (d.tileset ? [[d.tileset, { tileset: d.tileset }]] : []))) as Record<string, TilesetInfo>;
const asked: string[][] = [];
const loader: LayerLoader = {
  load: async (ids) => {
    asked.push(ids);
    return { ids, tilesets, wells: [] } as LayerState;
  },
};

function fakeController() {
  const calls = { focus: [] as unknown[], hidden: [] as string[][] };
  const controller: MapController = { apply: () => undefined, moveTo: () => undefined, setGauges: () => undefined, resize: () => undefined, destroy: () => undefined, setHiddenLayers: (ids) => void calls.hidden.push(ids), setFocus: (f) => void calls.focus.push(f) };
  return { controller, calls };
}

let root: Root;
let container: HTMLElement;
beforeEach(() => {
  asked.length = 0;
  container = document.createElement("div");
  container.className = "stage-host";
  document.body.appendChild(container);
  root = createRoot(container);
});
afterEach(() => {
  act(() => root.unmount());
  container.remove();
});

const view = { center: [-103.84, 31.9] as [number, number], zoom: 13 };
const IDS = ["imagery", "slope"];
const stage = (c: MapController, requestId: number, layers = IDS, answer: Parameters<typeof MapStage>[0]["answer"] = null) => (
  <MapStage view={view} layers={layers} tileSource="volume" requestId={requestId} loader={loader} visible dimmed={false} answer={answer} createController={async () => c} reducedMotion={() => true} />
);
const flush = () => act(async () => void (await new Promise((r) => setTimeout(r, 0))));
const click = async (el: Element | null | undefined) => {
  expect(el).toBeTruthy();
  await act(async () => (el as HTMLElement).click());
  await flush();
};
const panel = () => document.querySelector<HTMLElement>(".lg-panel");
const sw = (id: string) => document.querySelector<HTMLInputElement>(`.lg-panel input[data-layer="${id}"]`)!;
const chip = (id: string) => container.querySelector<HTMLElement>(`.legend-chip[data-layer="${id}"]`);
const head = () => container.querySelector(".lg-head")?.textContent ?? "";
const open = async () => click(container.querySelector(".lg-add"));
const lastIds = () => asked.at(-1) ?? [];

describe("the + Layers button and its panel", () => {
  test("the button sits in the legend beside Show all layers, and opens a dialog of every layer", async () => {
    const { controller } = fakeController();
    await act(async () => root.render(stage(controller, 1)));
    await flush();
    const add = container.querySelector<HTMLButtonElement>(".lg-add")!;
    expect(add.textContent).toContain("Layers");
    expect(add.getAttribute("aria-expanded")).toBe("false");
    await open();
    expect(add.getAttribute("aria-expanded")).toBe("true");
    expect(panel()!.getAttribute("role")).toBe("dialog");
    expect(document.activeElement && panel()!.contains(document.activeElement)).toBe(true);
    const groups = [...panel()!.querySelectorAll("legend")].map((l) => l.textContent);
    expect(groups).toContain("Infrastructure");
    expect(groups).toContain("Terrain and relief");
  });

  test("the step's own layers are checked and the others are not", async () => {
    const { controller } = fakeController();
    await act(async () => root.render(stage(controller, 1)));
    await flush();
    await open();
    expect(sw("imagery").checked).toBe(true);
    expect(sw("slope").checked).toBe(true);
    expect(sw("wells").checked).toBe(false);
    expect(sw("roads").checked).toBe(false);
  });

  test("Escape closes it and gives the focus back to the button", async () => {
    const { controller } = fakeController();
    await act(async () => root.render(stage(controller, 1)));
    await flush();
    await open();
    await act(async () => void document.activeElement!.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true })));
    expect(panel()).toBeNull();
    expect(document.activeElement).toBe(container.querySelector(".lg-add"));
  });

  test("Tab at the last control goes to the first: the focus stays in the panel", async () => {
    const { controller } = fakeController();
    await act(async () => root.render(stage(controller, 1)));
    await flush();
    await open();
    const items = [...panel()!.querySelectorAll<HTMLElement>("input:not(:disabled), button:not(:disabled)")];
    items.at(-1)!.focus();
    await act(async () => void items.at(-1)!.dispatchEvent(new KeyboardEvent("keydown", { key: "Tab", bubbles: true, cancelable: true })));
    expect(document.activeElement).toBe(items[0]);
  });
});

describe("adding and removing", () => {
  test("a check puts the layer on the map and in the legend's Added group, and the header says how many", async () => {
    const { controller } = fakeController();
    await act(async () => root.render(stage(controller, 1)));
    await flush();
    expect(chip("wells")).toBeNull();
    await open();
    await click(sw("wells"));
    await click(sw("roads"));
    expect(lastIds()).toEqual(expect.arrayContaining(["imagery", "slope", "wells", "roads"]));
    expect(chip("wells")!.dataset.role).toBe("added");
    expect(chip("roads")!.dataset.role).toBe("added");
    expect(container.querySelector('.lg-group[data-role="added"]')!.textContent).toBe("Added");
    expect(head()).toContain("2 added");
    expect(sw("wells").checked).toBe(true);
  });

  test("an uncheck takes it off the map and out of the legend", async () => {
    const { controller } = fakeController();
    await act(async () => root.render(stage(controller, 1)));
    await flush();
    await open();
    await click(sw("wells"));
    await click(sw("wells"));
    expect(lastIds()).not.toContain("wells");
    expect(chip("wells")).toBeNull();
    expect(head()).not.toContain("added");
  });

  test("the legend's x on an added layer takes it off", async () => {
    const { controller } = fakeController();
    await act(async () => root.render(stage(controller, 1)));
    await flush();
    await open();
    await click(sw("wells"));
    await click(chip("wells")!.querySelector("button.lg-remove"));
    expect(chip("wells")).toBeNull();
    expect(head()).not.toContain("added");
  });

  test("the step's own layers have no x, and unchecking one is the legend's switch: hidden, not removed", async () => {
    const { controller } = fakeController();
    await act(async () => root.render(stage(controller, 1)));
    await flush();
    expect(chip("slope")!.querySelector(".lg-remove")).toBeNull();
    await open();
    await click(sw("slope"));
    expect(sw("slope").checked).toBe(false);
    expect(chip("slope")!.dataset.hidden).toBe("1");
    expect(head()).toContain("1 hidden");
    expect(head()).not.toContain("added");
    // And the legend's switch is seen by the panel: switching it back on there checks the row.
    await click(chip("slope")!.querySelector("button.lg-toggle"));
    expect(sw("slope").checked).toBe(true);
  });

  test("an added layer switched off in the legend is unchecked in the panel, and a check switches it on again", async () => {
    const { controller } = fakeController();
    await act(async () => root.render(stage(controller, 1)));
    await flush();
    await open();
    await click(sw("wells"));
    await click(chip("wells")!.querySelector("button.lg-toggle"));
    expect(sw("wells").checked).toBe(false);
    expect(chip("wells")!.dataset.hidden).toBe("1");
    await click(sw("wells"));
    expect(sw("wells").checked).toBe(true);
    expect(chip("wells")!.dataset.hidden).toBeUndefined();
  });

  test("a removed layer is not left switched off: added again, it is on", async () => {
    const { controller } = fakeController();
    await act(async () => root.render(stage(controller, 1)));
    await flush();
    await open();
    await click(sw("wells"));
    await click(chip("wells")!.querySelector("button.lg-toggle"));
    await click(chip("wells")!.querySelector("button.lg-remove"));
    await click(sw("wells"));
    expect(chip("wells")!.dataset.hidden).toBeUndefined();
  });

  test("the photo of the two lease windows brings the photo of the two counties, as a step's does", async () => {
    const { controller } = fakeController();
    await act(async () => root.render(stage(controller, 1, ["slope"])));
    await flush();
    await open();
    await click(sw("imagery"));
    expect(lastIds()).toEqual(expect.arrayContaining(["imagery", "imagery_aoi_s"]));
  });
});

describe("what clears them", () => {
  test("a step change: the next step opens with its own layers", async () => {
    const { controller } = fakeController();
    await act(async () => root.render(stage(controller, 1)));
    await flush();
    await open();
    await click(sw("wells"));
    expect(head()).toContain("1 added");
    await act(async () => root.render(stage(controller, 2, ["slope", "hillshade"])));
    await flush();
    expect(head()).not.toContain("added");
    expect(chip("wells")).toBeNull();
    expect(lastIds()).not.toContain("wells");
    expect(panel()).toBeNull();
  });

  test("Reset map (the dock's) clears them and keeps the step's layers; Clear leaves them", async () => {
    const { controller } = fakeController();
    await act(async () => root.render(stage(controller, 1)));
    await flush();
    await open();
    await click(sw("wells"));
    await act(async () => mapReset.request(false));
    await flush();
    expect(head()).toContain("1 added");
    await act(async () => mapReset.request(true));
    await flush();
    expect(head()).not.toContain("added");
    expect(chip("wells")).toBeNull();
    expect(chip("slope")).not.toBeNull();
  });
});

describe("a Genie focus", () => {
  const WELLS = { columns: ["well_id", "lon", "lat"], rows: [["w1", "-103.5", "32.1"], ["w2", "-103.4", "32.2"]] };

  test("works on an added layer: the answer is focused on the wells, and is the temporary layer where they are not on the map", async () => {
    const { controller, calls } = fakeController();
    const sorted = sortAnswer(WELLS)!;
    await act(async () => root.render(stage(controller, 1, IDS, { sorted, n: 1 })));
    await flush();
    expect(calls.focus.at(-1)).toBeNull();
    await open();
    await click(sw("wells"));
    expect(calls.focus.at(-1)).toMatchObject({ layer: "wells", key: "well_id", ids: ["w1", "w2"], of: 2 });
    expect(chip("wells")!.querySelector(".lg-focus")!.textContent).toContain("focused by Genie Agent (2 of 2)");
    await click(sw("wells"));
    expect(calls.focus.at(-1)).toBeNull();
  });
});

describe("over the 3D terrain", () => {
  test("the layers drawn on the deck are disabled with a note, the others can be added", async () => {
    const { controller } = fakeController();
    await act(async () => root.render(stage(controller, 1, ["imagery", "terrain"])));
    await flush();
    await open();
    expect(sw("counties").disabled).toBe(true);
    expect(sw("screening").disabled).toBe(true);
    expect(document.getElementById(sw("counties").getAttribute("aria-describedby")!)!.textContent).toBe("Not drawn over the 3D terrain");
    expect(sw("wells").disabled).toBe(false);
  });
});

describe("what the loader holds", () => {
  test("a layer whose archive is not there is not offered once the loader says what it holds", async () => {
    const { controller } = fakeController();
    const holding: LayerLoader = { ...loader, tilesets: async () => ({ vector_basin: tilesets.vector_basin }) };
    await act(async () =>
      root.render(<MapStage view={view} layers={IDS} tileSource="volume" requestId={1} loader={holding} visible dimmed={false} createController={async () => controller} reducedMotion={() => true} />),
    );
    await flush();
    await open();
    await flush();
    expect(sw("wells")).not.toBeNull();
    expect(sw("hillshade")).toBeNull();
    // The step's own layers stay, whatever the archives hold.
    expect(sw("slope")).not.toBeNull();
  });
});
