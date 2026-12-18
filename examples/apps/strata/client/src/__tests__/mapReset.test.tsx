// @vitest-environment jsdom
// Reset map: the answer leaves the map, the step's layers go back to how it opens, the dock's reset eases the camera home, the legend's Clear leaves the camera, and the conversation stays.
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { sortAnswer } from "../agent/answerOnMap";
import { genieDock, resetAgent } from "../agent/genieDockStore";
import { answerStore } from "../map/answerStore";
import { LAYER_DEFS } from "../map/layers";
import type { MapController } from "../map/controller";
import type { LayerLoader } from "../map/loader";
import { mapReset } from "../map/mapReset";
import { MapStage } from "../map/MapStage";
import type { LayerState } from "../shared";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const tilesets = Object.fromEntries(Object.values(LAYER_DEFS).flatMap((d) => (d.tileset ? [[d.tileset, { tileset: d.tileset }]] : []))) as never;
const IDS = ["imagery", "slope", "change"];
const loader: LayerLoader = { load: async (ids) => ({ ids, tilesets, wells: [] }) as LayerState };
const view = { center: [-103.84, 31.9] as [number, number], zoom: 13 };

let root: Root;
let container: HTMLElement;
let moves: unknown[];
beforeEach(() => {
  container = document.createElement("div");
  document.body.appendChild(container);
  root = createRoot(container);
  moves = [];
  resetAgent();
});
afterEach(() => {
  act(() => root.unmount());
  container.remove();
  resetAgent();
});
const controller = (): MapController => ({ apply: () => undefined, moveTo: (v: unknown) => void moves.push(v), setGauges: () => undefined, resize: () => undefined, destroy: () => undefined, setHiddenLayers: () => undefined });
const flush = () => act(async () => void (await new Promise((r) => setTimeout(r, 0))));
const mount = async (c: MapController) => {
  await act(async () =>
    root.render(<MapStage view={view} layers={IDS} tileSource="volume" requestId={1} loader={loader} visible dimmed={false} story={["slope"]} off={["change"]} onClearAnswer={() => mapReset.request(false)} createController={async () => c} reducedMotion={() => true} />),
  );
  await flush();
};
const chip = (id: string) => container.querySelector<HTMLElement>(`.legend-chip[data-layer="${id}"]`)!;
const toggle = (id: string) => act(async () => chip(id).querySelector<HTMLButtonElement>("button.lg-toggle")!.click());
const answer = () => sortAnswer({ columns: ["lon", "lat"], rows: [["-103.8", "31.9"]] })!;

describe("Reset map", () => {
  test("puts the step's layers back as it opens (what the legend turned on or off), and eases the camera to the step's view", async () => {
    await mount(controller());
    moves.length = 0;
    await toggle("change"); // on, against the step's default (off)
    await toggle("slope"); // off
    expect(chip("change").dataset.hidden).toBeUndefined();
    expect(chip("slope").dataset.hidden).toBe("1");
    answerStore.show(answer());
    await act(async () => genieDock.resetMap());
    await flush();
    expect(answerStore.get()).toBeNull();
    expect(chip("change").dataset.hidden).toBe("1");
    expect(chip("slope").dataset.hidden).toBeUndefined();
    expect(moves).toHaveLength(1);
    expect((moves[0] as { center: number[] }).center).toEqual(view.center);
  });

  test("the legend's Clear does the same but for the camera", async () => {
    await mount(controller());
    moves.length = 0;
    await toggle("slope");
    answerStore.show(answer());
    await act(async () => mapReset.request(false));
    await flush();
    expect(answerStore.get()).toBeNull();
    expect(chip("slope").dataset.hidden).toBeUndefined();
    expect(moves).toEqual([]);
  });

  test("leaves the conversation: the answer in the dock and the history are as they were, so it can be shown again", async () => {
    const ask = vi.fn(async () => ({ conversationId: "c1", sql: "SELECT 1", text: "ok", columns: ["lon", "lat"], rows: [["-103.8", "31.9"]] }));
    await genieDock.ask("Where?", { all: [], stepId: "ras-change", ask });
    expect(answerStore.get()).not.toBeNull();
    const before = genieDock.get();
    genieDock.resetMap();
    const after = genieDock.get();
    expect(answerStore.get()).toBeNull();
    expect(after.history).toEqual(before.history);
    expect(after.answer).toBe(before.answer);
    expect(after.conversationId).toBe("c1");
    genieDock.recall(0);
    expect(answerStore.get()).not.toBeNull();
  });

  test("a second reset on the same step is seen too", async () => {
    await mount(controller());
    moves.length = 0;
    await act(async () => genieDock.resetMap());
    await act(async () => genieDock.resetMap());
    await flush();
    expect(moves).toHaveLength(2);
  });
});
