// @vitest-environment jsdom
// Moving the open Genie dock: the header is the handle (drag, arrow keys, Home, double-click), the place is kept across steps and clamped to the stage, the
// pill stays in its slot, and the frame of an answer keeps clear of the dock wherever it is.
import { act, type ReactNode } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { GenieDock } from "../agent/GenieDock";
import { dockPlace } from "../agent/dockPlace";
import { genieDock, resetAgent } from "../agent/genieDockStore";
import { forgetRecommends, noRecommends } from "../agent/recommends";
import { StrataCtx, type StrataContext } from "../context";
import { EMPTY_FRAME } from "../map/liveGauges";
import { framePadding } from "../map/MapStage";
import type { QueryClient } from "../queries/client";
import { ScaleCtx } from "../scale/context";
import { EMPTY_SCALE } from "../scale/model";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const STAGE = { width: 1280, height: 720 };
const DOCK_H = 300;
const domRect = (left: number, top: number, width: number, height: number) => ({ left, top, width, height, right: left + width, bottom: top + height, x: left, y: top, toJSON: () => ({}) }) as DOMRect;

let root: Root;
let container: HTMLElement;
let realRect: typeof Element.prototype.getBoundingClientRect;
beforeEach(() => {
  container = document.createElement("div");
  container.className = "stage-host";
  document.body.appendChild(container);
  root = createRoot(container);
  resetAgent();
  forgetRecommends();
  dockPlace.reset();
  vi.stubGlobal("fetch", vi.fn(async (url: string) => new Response(JSON.stringify(noRecommends(new URL(url, "http://x").searchParams.get("step") ?? "")))));
  // The stage is 1280 x 720; the dock is 640 wide (its width in the style) and 300 high, wherever its style puts it.
  realRect = Element.prototype.getBoundingClientRect;
  Element.prototype.getBoundingClientRect = function (this: Element) {
    if (this.classList.contains("stage-host")) return domRect(0, 0, STAGE.width, STAGE.height);
    if (this.classList.contains("genie-dock")) {
      const s = (this as HTMLElement).style;
      const width = parseFloat(s.width) || 640;
      const left = parseFloat(s.left) || 0;
      const top = s.top && s.top !== "auto" ? parseFloat(s.top) : STAGE.height - (parseFloat(s.bottom) || 46) - DOCK_H;
      return domRect(left, top, width, DOCK_H);
    }
    return domRect(0, 0, 0, 0);
  };
});
afterEach(() => {
  act(() => root.unmount());
  container.remove();
  document.body.innerHTML = "";
  Element.prototype.getBoundingClientRect = realRect;
  resetAgent();
  dockPlace.reset();
  vi.unstubAllGlobals();
});
const flush = async () => act(async () => void (await new Promise((r) => setTimeout(r, 0))));
const ctx = (): StrataContext => ({ queries: { run: async () => ({ rows: [], source: "live" }) } as QueryClient, guard: { requestId: 1 }, tileSource: "volume", gauges: { frame: EMPTY_FRAME, error: null, source: null } });
const mount = async (node: ReactNode) => {
  await act(async () => root.render(<ScaleCtx.Provider value={EMPTY_SCALE}><StrataCtx.Provider value={ctx()}>{node}</StrataCtx.Provider></ScaleCtx.Provider>));
  await flush();
};
const open = (stepId = "agent-genie") => <GenieDock stepId={stepId} request={1} title="T" visible />;
const dock = () => container.querySelector<HTMLElement>(".genie-dock")!;
const grip = () => container.querySelector<HTMLElement>(".genie-grip")!;
const head = () => container.querySelector<HTMLElement>(".genie-head")!;
const at = () => ({ left: parseFloat(dock().style.left), top: dock().style.top ? parseFloat(dock().style.top) : null });
const key = async (k: string, o: KeyboardEventInit = {}) => {
  await act(async () => void grip().dispatchEvent(new KeyboardEvent("keydown", { key: k, bubbles: true, cancelable: true, ...o })));
  await flush();
};
const pointer = (type: string, x: number, y: number, target: Element = head()) =>
  act(async () => void target.dispatchEvent(Object.assign(new MouseEvent(type, { clientX: x, clientY: y, button: 0, bubbles: true, cancelable: true }), { pointerId: 1 })));

describe("the handle", () => {
  test("is the header: focusable, labelled, with a grab cursor class, and the buttons stay buttons", async () => {
    await mount(open());
    expect(grip().getAttribute("aria-label")).toBe("Move the Genie dock");
    expect(grip().tabIndex).toBe(0);
    expect(head().getAttribute("data-draggable")).toBe("1");
    expect(grip().getAttribute("data-tip")).toMatch(/^Move the dock\n.+Home/);
    expect(grip().getAttribute("aria-keyshortcuts")).toBe("ArrowUp ArrowDown ArrowLeft ArrowRight Home");
    expect(container.querySelectorAll(".genie-head button").length).toBeGreaterThanOrEqual(2);
  });

  test("the default slot has no top: the dock sits on its bottom, as before", async () => {
    await mount(open());
    expect(dock().style.top).toBe("");
    expect(dock().style.bottom).not.toBe("");
  });
});

describe("the keys", () => {
  test("an arrow moves the dock 16 px from where it is, and Shift+arrow 64 px", async () => {
    await mount(open());
    const start = { left: parseFloat(dock().style.left), top: STAGE.height - parseFloat(dock().style.bottom) - DOCK_H };
    await key("ArrowLeft");
    expect(at()).toEqual({ left: start.left - 16, top: start.top });
    await key("ArrowUp", { shiftKey: true });
    expect(at()).toEqual({ left: start.left - 16, top: start.top - 64 });
    expect(dock().style.bottom).toBe("auto");
  });

  test("the arrows are the dock's: they do not step the talk", async () => {
    const outer = vi.fn();
    window.addEventListener("keydown", outer);
    await mount(open());
    await key("ArrowRight");
    window.removeEventListener("keydown", outer);
    expect(outer).not.toHaveBeenCalled();
  });

  test("a move stops at the stage's edge", async () => {
    await mount(open());
    for (let i = 0; i < 12; i++) await key("ArrowUp", { shiftKey: true });
    expect(at().top).toBe(0);
    for (let i = 0; i < 30; i++) await key("ArrowLeft", { shiftKey: true });
    expect(at().left).toBe(0);
  });

  test("Home puts it back in the default slot", async () => {
    await mount(open());
    await key("ArrowLeft", { shiftKey: true });
    expect(dockPlace.get()).not.toBeNull();
    await key("Home");
    expect(dockPlace.get()).toBeNull();
    expect(dock().style.top).toBe("");
  });

  test("Escape still minimizes the dock", async () => {
    await mount(open());
    await key("Escape");
    expect(dock().getAttribute("data-state")).toBe("min");
  });
});

describe("the pointer", () => {
  test("a drag of the header moves the dock by the pointer's travel, and the map under it hears nothing", async () => {
    await mount(open());
    const start = at();
    const startTop = STAGE.height - parseFloat(dock().style.bottom) - DOCK_H;
    const seen = vi.fn();
    document.body.addEventListener("pointerdown", seen);
    document.body.addEventListener("mousedown", seen);
    await pointer("pointerdown", 700, 400);
    await pointer("pointermove", 600, 300);
    await pointer("pointerup", 600, 300);
    document.body.removeEventListener("pointerdown", seen);
    document.body.removeEventListener("mousedown", seen);
    expect(at()).toEqual({ left: start.left - 100, top: startTop - 100 });
    expect(seen).not.toHaveBeenCalled();
  });

  test("a drag is held inside the stage", async () => {
    await mount(open());
    await pointer("pointerdown", 700, 400);
    await pointer("pointermove", -5000, -5000);
    await pointer("pointerup", -5000, -5000);
    expect(at()).toEqual({ left: 0, top: 0 });
  });

  test("a press on a button of the header does not start a drag", async () => {
    await mount(open());
    const min = container.querySelector<HTMLElement>(".genie-min")!;
    await pointer("pointerdown", 700, 400, min);
    await pointer("pointermove", 600, 300, min);
    expect(dockPlace.get()).toBeNull();
  });

  test("a double-click on the header puts the dock back", async () => {
    await mount(open());
    await key("ArrowLeft", { shiftKey: true });
    expect(dockPlace.get()).not.toBeNull();
    await act(async () => void head().dispatchEvent(new MouseEvent("dblclick", { bubbles: true, cancelable: true })));
    expect(dockPlace.get()).toBeNull();
  });
});

describe("the place is kept", () => {
  test("across a step change, as a fraction of the stage, and the pill sits in its default slot", async () => {
    await mount(open());
    await key("ArrowLeft", { shiftKey: true });
    const moved = at();
    const place = dockPlace.get()!;
    expect(place.fx).toBeCloseTo(moved.left / STAGE.width, 3);
    await mount(open("reg-zoom"));
    await act(async () => genieDock.setOpen(1, true));
    expect(at()).toEqual(moved);
    await act(async () => genieDock.setOpen(1, false));
    expect(dock().getAttribute("data-state")).toBe("min");
    expect(dock().style.top).toBe("");
    // and open again where it was
    await act(async () => genieDock.setOpen(1, true));
    expect(at()).toEqual(moved);
  });

  test("on a stage of another size it is the same fraction, clamped again", async () => {
    dockPlace.set({ fx: 0.5, fy: 0.9 });
    await mount(open());
    // 0.5 x 1280 = 640 would put a 640 px dock past the edge: it is held at 640 (1280 - 640); 0.9 x 720 = 648 is held to 720 - 300 = 420
    expect(at()).toEqual({ left: 640, top: 420 });
    STAGE.width = 1920;
    STAGE.height = 1080;
    try {
      await act(async () => void window.dispatchEvent(new Event("resize")));
      await mount(open());
      await act(async () => root.render(<ScaleCtx.Provider value={EMPTY_SCALE}><StrataCtx.Provider value={ctx()}><GenieDock stepId="agent-genie" request={1} title="T2" visible /></StrataCtx.Provider></ScaleCtx.Provider>));
      expect(at()).toEqual({ left: 960, top: 780 });
    } finally {
      STAGE.width = 1280;
      STAGE.height = 720;
    }
  });
});

describe("the frame of an answer keeps clear of the dock wherever it is", () => {
  const setup = (left: number, top: number, w: number, h: number) => {
    document.body.innerHTML = `<main class="stage-host"><div class="map-canvas"></div><section class="genie-dock" data-state="open"></section></main>`;
    (document.querySelector(".stage-host") as HTMLElement).getBoundingClientRect = () => domRect(0, 0, 1600, 800);
    (document.querySelector(".genie-dock") as HTMLElement).getBoundingClientRect = () => domRect(left, top, w, h);
    return document.querySelector(".map-canvas");
  };
  test("at the bottom, the frame is above it (as before)", () => {
    expect(framePadding(setup(480, 450, 640, 300), { dock: true })).toEqual({ top: 28, right: 28, bottom: 800 - 450 + 28, left: 28 });
  });
  test("at the top, the frame is below it", () => {
    expect(framePadding(setup(480, 40, 640, 300), { dock: true })).toEqual({ top: 340 + 28, right: 28, bottom: 28, left: 28 });
  });
  test("at the left, the frame is to its right", () => {
    expect(framePadding(setup(20, 60, 380, 700), { dock: true })).toEqual({ top: 28, right: 28, bottom: 28, left: 400 + 28 });
  });
  test("at the right, the frame is to its left", () => {
    expect(framePadding(setup(1200, 60, 380, 700), { dock: true })).toEqual({ top: 28, right: 1600 - 1200 + 28, bottom: 28, left: 28 });
  });
  test("a dock that is not asked for, or a minimized one, leaves the margin", () => {
    expect(framePadding(setup(480, 450, 640, 300))).toEqual({ top: 28, right: 28, bottom: 28, left: 28 });
  });
});
