// @vitest-environment jsdom
// The dock in the map stage: on every step with the map in view, gone when the map is not, the conversation kept; the frame keeps clear of the open dock.
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { GenieDock } from "../agent/GenieDock";
import { genieDock, resetAgent } from "../agent/genieDockStore";
import { StrataCtx, type StrataContext } from "../context";
import type { ControllerFactory } from "../map/controller";
import { EMPTY_FRAME } from "../map/liveGauges";
import { framePadding, MapStage } from "../map/MapStage";
import type { QueryClient } from "../queries/client";
import { ScaleCtx } from "../scale/context";
import { EMPTY_SCALE } from "../scale/model";
import { keyAction } from "../shell/useKeys";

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
  document.body.innerHTML = "";
});
const ctx = (): StrataContext => ({ queries: { run: async () => ({ rows: [], source: "live" }) } as QueryClient, guard: { requestId: 1 }, tileSource: "volume", gauges: { frame: EMPTY_FRAME, error: null, source: null } });
const factory: ControllerFactory = async () => ({ apply: () => undefined, setGauges: () => undefined, moveTo: () => undefined, resize: () => undefined, destroy: () => undefined });
const loader = { load: async (ids: string[]) => ({ ids, tilesets: {}, wells: [] }) };
const stage = (visible: boolean, stepId: string, request: number) =>
  act(async () =>
    root.render(
      <ScaleCtx.Provider value={EMPTY_SCALE}>
        <StrataCtx.Provider value={ctx()}>
          <MapStage view={{ center: [0, 0], zoom: 5 }} layers={[]} tileSource="volume" requestId={request} loader={loader} visible={visible} dimmed={false} createController={factory} reducedMotion={() => true} dock={{ stepId, request, title: "The step" }} />
        </StrataCtx.Provider>
      </ScaleCtx.Provider>,
    ),
  );
const dock = () => document.querySelector<HTMLElement>(".genie-dock");

describe("the dock in the map stage", () => {
  test("minimized on a map step, open on the Genie step, gone with the map, and the conversation kept through it", async () => {
    await stage(true, "reg-zoom", 1);
    expect(dock()!.getAttribute("data-state")).toBe("min");
    act(() => genieDock.setDraft("kept"));
    await stage(false, "reg-lods", 2);
    expect(dock()).toBeNull();
    await stage(true, "agent-genie", 3);
    expect(dock()!.getAttribute("data-state")).toBe("open");
    expect((dock()!.querySelector("textarea") as HTMLTextAreaElement).value).toBe("kept");
  });
});

describe("the / key", () => {
  test("asks the Genie Agent, and is left alone while typing or with a modifier", () => {
    expect(keyAction({ key: "/" })).toBe("ask");
    expect(keyAction({ key: "/", target: { tagName: "TEXTAREA" } })).toBeNull();
    expect(keyAction({ key: "/", metaKey: true })).toBeNull();
  });
});

describe("the room the open dock takes", () => {
  const rect = (left: number, top: number, right: number, bottom: number) => ({ left, right, top, bottom, width: right - left, height: bottom - top, x: left, y: top, toJSON: () => ({}) }) as DOMRect;
  test("an answer's frame keeps clear of the open dock; the minimized one and the step's own view take no room", () => {
    document.body.innerHTML = `<main class="stage-host"><div class="map-canvas"></div><section class="genie-dock" data-state="open"></section></main>`;
    (document.querySelector(".stage-host") as HTMLElement).getBoundingClientRect = () => rect(0, 0, 1280, 620);
    (document.querySelector(".genie-dock") as HTMLElement).getBoundingClientRect = () => rect(480, 300, 1120, 574);
    const el = document.querySelector(".map-canvas");
    expect(framePadding(el, { dock: true }).bottom).toBe(620 - 300 + 28);
    expect(framePadding(el).bottom).toBe(28);
    (document.querySelector(".genie-dock") as HTMLElement).dataset.state = "min";
    expect(framePadding(el, { dock: true }).bottom).toBe(28);
  });
});

describe("the dock's room as the map's boxes come and change", () => {
  const rect = (left: number, top: number, right: number, bottom: number) => ({ left, right, top, bottom, width: right - left, height: bottom - top, x: left, y: top, toJSON: () => ({}) }) as DOMRect;
  const watched = new Set<Element>();
  let fire: () => void = () => undefined;
  beforeEach(() => {
    watched.clear();
    vi.stubGlobal(
      "ResizeObserver",
      class {
        constructor(cb: () => void) {
          fire = cb;
        }
        observe = (el: Element) => void watched.add(el);
        disconnect = () => watched.clear();
        unobserve = (el: Element) => void watched.delete(el);
      },
    );
  });
  afterEach(() => vi.unstubAllGlobals());

  test("a legend that mounts after the dock is watched, and moves the dock when it changes size", () => {
    container.className = "stage-host";
    container.getBoundingClientRect = () => rect(0, 0, 1280, 620);
    act(() => root.render(<GenieDock stepId="reg-zoom" request={1} title="T" visible />));
    const left = () => parseFloat(dock()!.style.left);
    expect(left()).toBe(450);
    // the legend appears (layers loaded) while the dock is up: the next render sees it
    const legend = document.createElement("div");
    legend.className = "map-legend";
    const entry = document.createElement("div");
    entry.getBoundingClientRect = () => rect(400, 540, 900, 600);
    legend.appendChild(entry);
    container.appendChild(legend);
    act(() => genieDock.setDraft("x"));
    expect(watched.has(entry)).toBe(true);
    expect(left()).toBe(24);
    // it shrinks with no render of the dock: the observer says so
    entry.getBoundingClientRect = () => rect(400, 540, 700, 600);
    act(() => fire());
    expect(left()).toBe(716);
  });

  test("the open dock tells the stage how high it reaches (so the swipe's grip sits above it), and takes it back when it is minimized", () => {
    container.className = "stage-host";
    container.getBoundingClientRect = () => rect(0, 0, 1280, 620);
    act(() => root.render(<ScaleCtx.Provider value={EMPTY_SCALE}><StrataCtx.Provider value={ctx()}><GenieDock stepId="ras-change" request={1} title="T" visible /></StrataCtx.Provider></ScaleCtx.Provider>));
    expect(container.style.getPropertyValue("--dock-top")).toBe("");
    act(() => genieDock.setOpen(1, true));
    const open = parseFloat(dock()!.style.bottom) + parseFloat(dock()!.style.maxHeight);
    expect(container.style.getPropertyValue("--dock-top")).toBe(`${620 - open}px`);
    act(() => genieDock.setOpen(1, false));
    expect(container.style.getPropertyValue("--dock-top")).toBe("");
  });

  test("a map switch that mounts after the dock, with no render of the dock and no resize of the stage, still moves it", async () => {
    container.className = "stage-host";
    container.getBoundingClientRect = () => rect(0, 0, 1920, 1080);
    act(() => root.render(<GenieDock stepId="ras-terrain" request={1} title="T" visible />));
    const left = () => parseFloat(dock()!.style.left);
    expect(left()).toBe(770);
    // The map mounts its switch (a separate component, so the dock is not rendered): only the stage's own tree changes.
    const controls = document.createElement("div");
    controls.className = "map-controls";
    const sw = document.createElement("div");
    sw.getBoundingClientRect = () => rect(480, 1000, 796, 1038);
    controls.appendChild(sw);
    await act(async () => {
      container.appendChild(controls);
      await new Promise((r) => requestAnimationFrame(() => r(null)));
      await new Promise((r) => requestAnimationFrame(() => r(null)));
    });
    expect(watched.has(sw)).toBe(true);
    expect(left()).toBe(812);
  });
});
