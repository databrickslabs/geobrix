import { describe, expect, test, vi } from "vitest";
import { CLOSE_RADIUS_PX, IDLE, isNearFirst, step } from "../draw/machine";
import { attachDrawKeys, drawKeyEvent, DrawSession } from "../draw/session";

const key = (k: string, extra: Record<string, unknown> = {}) => ({ key: k, preventDefault: vi.fn(), ...extra });

describe("drawKeyEvent", () => {
  test("Escape cancels, Backspace takes back a corner, Enter finishes", () => {
    expect(drawKeyEvent(key("Escape"))).toEqual({ type: "cancel" });
    expect(drawKeyEvent(key("Backspace"))).toEqual({ type: "undo" });
    expect(drawKeyEvent(key("Enter"))).toEqual({ type: "finish" });
  });

  test("other keys are not the tool's, including the presenter keys and the arrows", () => {
    for (const k of ["ArrowLeft", "ArrowRight", "PageUp", "PageDown", "e", "u", "t", "r", "P", " ", "Delete", "x"]) expect(drawKeyEvent(key(k)), k).toBeNull();
  });

  test.each([["ctrlKey"], ["metaKey"], ["altKey"]])("%s held: the key is the browser's", (mod) => {
    for (const k of ["Escape", "Backspace", "Enter"]) expect(drawKeyEvent(key(k, { [mod]: true })), `${mod} ${k}`).toBeNull();
  });

  test("a held key fires once: the repeat does nothing", () => {
    for (const k of ["Escape", "Backspace", "Enter"]) expect(drawKeyEvent(key(k, { repeat: true }))).toBeNull();
  });

  test("Enter is left to a focused button, link or field; Backspace to a field; Escape is not", () => {
    for (const tagName of ["BUTTON", "INPUT", "TEXTAREA", "SELECT", "A"]) expect(drawKeyEvent(key("Enter", { target: { tagName } })), tagName).toBeNull();
    expect(drawKeyEvent(key("Enter", { target: { tagName: "DIV", isContentEditable: true } }))).toBeNull();
    for (const tagName of ["INPUT", "TEXTAREA", "SELECT"]) expect(drawKeyEvent(key("Backspace", { target: { tagName } })), tagName).toBeNull();
    // A focused button does not use Backspace; the map's canvas and the page do not use Enter.
    expect(drawKeyEvent(key("Backspace", { target: { tagName: "BUTTON" } }))).toEqual({ type: "undo" });
    expect(drawKeyEvent(key("Enter", { target: { tagName: "CANVAS" } }))).toEqual({ type: "finish" });
    expect(drawKeyEvent(key("Enter", { target: { tagName: "BODY" } }))).toEqual({ type: "finish" });
    expect(drawKeyEvent(key("Escape", { target: { tagName: "BUTTON" } }))).toEqual({ type: "cancel" });
    expect(drawKeyEvent(key("Escape", { target: { tagName: "INPUT" } }))).toEqual({ type: "cancel" });
  });

  test("with the drawer or the presenter menu open, none of the keys is the tool's: they handle their own Escape", () => {
    for (const k of ["Escape", "Backspace", "Enter"]) expect(drawKeyEvent(key(k), true), k).toBeNull();
  });
});

describe("attachDrawKeys", () => {
  function fakeTarget() {
    let fn: ((e: ReturnType<typeof key>) => void) | undefined;
    return {
      target: { addEventListener: (_t: "keydown", f: never) => void (fn = f), removeEventListener: () => void (fn = undefined) },
      press: (e: ReturnType<typeof key>) => fn?.(e),
      attached: () => fn !== undefined,
    };
  }

  test("does nothing while no drawing is on, and a key it uses is kept from the page", () => {
    const t = fakeTarget();
    const session = new DrawSession(() => undefined);
    const off = attachDrawKeys(t.target, session);
    const e = key("Escape");
    t.press(e);
    expect(e.preventDefault).not.toHaveBeenCalled();
    session.dispatch({ type: "start" });
    t.press(key("Backspace"));
    const esc = key("Escape");
    t.press(esc);
    expect(esc.preventDefault).toHaveBeenCalled();
    expect(session.isDrawing()).toBe(false);
    off();
    expect(t.attached()).toBe(false);
  });

  test("Backspace takes back a corner and Enter finishes with the corners so far", () => {
    const t = fakeTarget();
    const done = vi.fn();
    const session = new DrawSession(done);
    attachDrawKeys(t.target, session);
    session.dispatch({ type: "start" });
    for (const point of [[-103.7, 31.9], [-103.66, 31.9], [-103.66, 31.94], [-103.7, 31.94]] as [number, number][]) session.dispatch({ type: "click", point });
    t.press(key("Backspace"));
    expect(session.get().corners).toHaveLength(3);
    t.press(key("Enter"));
    expect(done).toHaveBeenCalledTimes(1);
    expect(done.mock.calls[0][0].corners).toHaveLength(3);
  });

  test("a key is left alone, and not kept from the page, when an overlay is open or the target is a button", () => {
    const t = fakeTarget();
    const session = new DrawSession(() => undefined);
    let open = true;
    attachDrawKeys(t.target, session, () => open);
    session.dispatch({ type: "start" });
    const esc = key("Escape");
    t.press(esc);
    expect(esc.preventDefault).not.toHaveBeenCalled();
    expect(session.isDrawing()).toBe(true);
    open = false;
    const enter = key("Enter", { target: { tagName: "BUTTON" } });
    t.press(enter);
    expect(enter.preventDefault).not.toHaveBeenCalled();
    expect(session.isDrawing()).toBe(true);
    t.press(key("Escape"));
    expect(session.isDrawing()).toBe(false);
  });
});

describe("the first-corner close radius", () => {
  test("a click within 12 px of the first corner is on it, 13 is not, and with no first corner nothing is", () => {
    expect(CLOSE_RADIUS_PX).toBe(12);
    const first = { x: 100, y: 100 };
    expect(isNearFirst(first, { x: 100, y: 100 })).toBe(true);
    expect(isNearFirst(first, { x: 112, y: 100 })).toBe(true);
    expect(isNearFirst(first, { x: 100, y: 88 })).toBe(true);
    expect(isNearFirst(first, { x: 113, y: 100 })).toBe(false);
    expect(isNearFirst(first, { x: 109, y: 109 })).toBe(false);
    expect(isNearFirst(first, { x: 108, y: 108 })).toBe(true);
    expect(isNearFirst(undefined, first)).toBe(false);
    expect(isNearFirst(null, first)).toBe(false);
  });
});

describe("a message from a refused outline", () => {
  test("is forgotten on dismiss, and a drawing in progress keeps its hint", () => {
    const failed = step(step(step(IDLE, { type: "start" }).state, { type: "click", point: [0, 0] }).state, { type: "finish" }).state;
    expect(failed.message).toMatch(/at least three corners/);
    const drawing = step(failed, { type: "dismiss" }).state;
    expect(drawing).toBe(failed);
    const refused = { ...IDLE, message: "The outline crosses itself. Draw it again without crossing." };
    expect(step(refused, { type: "dismiss" }).state).toBe(IDLE);
    expect(step(IDLE, { type: "dismiss" }).state).toBe(IDLE);
  });
});
