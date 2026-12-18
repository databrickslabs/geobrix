// @vitest-environment jsdom
// Where the open Genie dock is when the presenter has moved it: a place as a fraction of the stage, clamped inside it, moved by the arrow keys, kept for the session,
// and the room the things that avoid the dock leave around its real rectangle.
import { afterEach, beforeEach, describe, expect, test } from "vitest";
import { avoidDock, BIG_STEP, clampRect, dockPlace, fromPlace, nudge, PLACE_STORAGE, STEP, toPlace } from "../agent/dockPlace";
import { clientCaches } from "../cache/registry";

const STAGE = { width: 1280, height: 600 };
const rect = (left: number, top: number, width = 640, height = 300) => ({ left, top, width, height });

describe("the clamp", () => {
  test("keeps the whole dock inside the stage, so its header is always reachable", () => {
    expect(clampRect(rect(-50, -20), STAGE)).toEqual({ left: 0, top: 0 });
    expect(clampRect(rect(900, 500), STAGE)).toEqual({ left: 640, top: 300 });
    expect(clampRect(rect(100, 120), STAGE)).toEqual({ left: 100, top: 120 });
  });
  test("a dock taller or wider than the stage sits at its top-left corner", () => {
    expect(clampRect(rect(40, 40, 2000, 900), STAGE)).toEqual({ left: 0, top: 0 });
  });
});

describe("the place as a fraction of the stage", () => {
  test("a place is the dock's top-left over the stage's size, and gives the same spot on a stage of another size", () => {
    const p = toPlace({ left: 320, top: 150 }, STAGE);
    expect(p).toEqual({ fx: 0.25, fy: 0.25 });
    expect(fromPlace(p, STAGE)).toEqual({ left: 320, top: 150 });
    expect(fromPlace(p, { width: 1920, height: 900 })).toEqual({ left: 480, top: 225 });
  });
});

describe("the keys", () => {
  const at = rect(300, 200);
  test("an arrow moves 16 px and Shift+arrow 64 px", () => {
    expect(STEP).toBe(16);
    expect(BIG_STEP).toBe(64);
    expect(nudge(at, "ArrowLeft", false, STAGE)).toEqual({ left: 284, top: 200 });
    expect(nudge(at, "ArrowRight", false, STAGE)).toEqual({ left: 316, top: 200 });
    expect(nudge(at, "ArrowUp", true, STAGE)).toEqual({ left: 300, top: 136 });
    expect(nudge(at, "ArrowDown", true, STAGE)).toEqual({ left: 300, top: 264 });
  });
  test("a move stops at the stage's edge", () => {
    expect(nudge(rect(10, 5), "ArrowLeft", true, STAGE)).toEqual({ left: 0, top: 5 });
    expect(nudge(rect(630, 295), "ArrowDown", true, STAGE)).toEqual({ left: 630, top: 300 });
  });
  test("Home is the way back (null) and another key is no move", () => {
    expect(nudge(at, "Home", false, STAGE)).toBeNull();
    expect(nudge(at, "a", false, STAGE)).toBeUndefined();
  });
});

describe("the store", () => {
  beforeEach(() => dockPlace.reset());
  afterEach(() => dockPlace.reset());
  test("starts in the default slot, keeps a place, and goes back on reset", () => {
    expect(dockPlace.get()).toBeNull();
    dockPlace.set({ fx: 0.1, fy: 0.2 });
    expect(dockPlace.get()).toEqual({ fx: 0.1, fy: 0.2 });
    dockPlace.reset();
    expect(dockPlace.get()).toBeNull();
  });
  test("is kept for the session: written to the session's storage, read back, and removed on reset", () => {
    dockPlace.set({ fx: 0.4, fy: 0.5 });
    expect(JSON.parse(window.sessionStorage.getItem(PLACE_STORAGE)!)).toEqual({ fx: 0.4, fy: 0.5 });
    dockPlace.load();
    expect(dockPlace.get()).toEqual({ fx: 0.4, fy: 0.5 });
    dockPlace.reset();
    expect(window.sessionStorage.getItem(PLACE_STORAGE)).toBeNull();
  });
  test("a stored place that is not two fractions is ignored", () => {
    window.sessionStorage.setItem(PLACE_STORAGE, JSON.stringify({ fx: "x", fy: 2 }));
    dockPlace.load();
    expect(dockPlace.get()).toBeNull();
  });
  test("Clear cache puts it back", () => {
    dockPlace.set({ fx: 0.4, fy: 0.5 });
    clientCaches.clearAll();
    expect(dockPlace.get()).toBeNull();
  });
  test("tells its subscribers", () => {
    let n = 0;
    const off = dockPlace.subscribe(() => n++);
    dockPlace.set({ fx: 0.1, fy: 0.1 });
    dockPlace.reset();
    off();
    dockPlace.set({ fx: 0.2, fy: 0.2 });
    expect(n).toBe(2);
  });
});

describe("the room around the dock", () => {
  const base = { top: 28, right: 28, bottom: 28, left: 28 };
  const wide = { width: 1600, height: 800 };
  test("a dock at the bottom takes the bottom of the room: the frame is above it", () => {
    expect(avoidDock(wide, base, { left: 480, top: 450, width: 640, height: 300 }, 28)).toEqual({ ...base, bottom: 800 - 450 + 28 });
  });
  test("a dock at the top takes the top of the room", () => {
    expect(avoidDock(wide, base, { left: 480, top: 40, width: 640, height: 300 }, 28)).toEqual({ ...base, top: 340 + 28 });
  });
  test("a dock at the left takes the left of the room, and one at the right the right", () => {
    expect(avoidDock(wide, base, { left: 20, top: 100, width: 380, height: 600 }, 28)).toEqual({ ...base, left: 400 + 28 });
    expect(avoidDock(wide, base, { left: 1200, top: 100, width: 380, height: 600 }, 28)).toEqual({ ...base, right: 1600 - 1200 + 28 });
  });
  test("a tall dock in a corner leaves the larger room: beside it, not under it", () => {
    // 640 x 700 at the top-left: above leaves 72 px, beside it leaves 960 x 744.
    expect(avoidDock(wide, base, { left: 20, top: 20, width: 640, height: 700 }, 28)).toEqual({ ...base, left: 660 + 28 });
  });
  test("the default slot keeps the bottom even when it is not centred: beside the legend on a short stage the frame is still above it", () => {
    // 1280 x 618 stage, the dock 640 x 340 at left 480 (clear of the legend), 46 px up: the right side would leave about as much room, and the bottom keeps it.
    expect(avoidDock({ width: 1280, height: 618 }, base, { left: 480, top: 232, width: 640, height: 340 }, 28)).toEqual({ ...base, bottom: 618 - 232 + 28 });
  });
  test("no dock leaves the room as it was, and the margin is what the caller gives", () => {
    expect(avoidDock(wide, base, null, 28)).toEqual(base);
    expect(avoidDock(wide, { top: 0, right: 0, bottom: 0, left: 0 }, { left: 0, top: 500, width: 640, height: 300 }, 0)).toEqual({ top: 0, right: 0, bottom: 300, left: 0 });
  });
});
