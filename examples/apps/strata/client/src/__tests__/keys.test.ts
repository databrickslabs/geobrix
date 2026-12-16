import { describe, expect, test, vi } from "vitest";
import { attachKeys, keyAction } from "../shell/useKeys";

const key = (k: string, extra: Record<string, unknown> = {}) => ({ key: k, preventDefault: vi.fn(), ...extra });

describe("keyAction", () => {
  test.each([
    ["ArrowLeft", "prev"], ["ArrowRight", "next"],
    ["PageUp", "prev"], ["PageDown", "next"],
    ["e", "explain"], ["E", "explain"],
    ["u", "under"], ["U", "under"],
    ["t", "timer"], ["T", "timer"],
    ["r", "live"], ["R", "live"],
    ["/", "ask"],
  ])("%s maps to %s", (k, action) => {
    expect(keyAction(key(k))).toBe(action);
  });

  test("the presenter menu opens on Shift+P only", () => {
    expect(keyAction(key("P", { shiftKey: true }))).toBe("presenter");
    expect(keyAction(key("p"))).toBeNull();
    expect(keyAction(key("P", { shiftKey: true, target: { tagName: "INPUT" } }))).toBeNull();
  });

  test("the keys of the draw tool are not presenter keys", () => {
    for (const k of ["Escape", "Backspace", "Enter", "Delete"]) expect(keyAction(key(k)), k).toBeNull();
  });

  test("other keys map to nothing", () => {
    expect(keyAction(key("x"))).toBeNull();
    expect(keyAction(key("Enter"))).toBeNull();
  });

  test("a modifier makes the key the browser's", () => {
    expect(keyAction(key("r", { metaKey: true }))).toBeNull();
    expect(keyAction(key("ArrowLeft", { altKey: true }))).toBeNull();
    expect(keyAction(key("t", { ctrlKey: true }))).toBeNull();
  });

  test("typing in a field is left alone", () => {
    expect(keyAction(key("e", { target: { tagName: "INPUT" } }))).toBeNull();
    expect(keyAction(key("e", { target: { tagName: "TEXTAREA" } }))).toBeNull();
    expect(keyAction(key("ArrowRight", { target: { tagName: "SELECT" } }))).toBeNull();
    expect(keyAction(key("e", { target: { tagName: "DIV", isContentEditable: true } }))).toBeNull();
  });

  test("the swipe handle takes the arrow keys while it has the focus, and the steps keep them otherwise", () => {
    const slider = { tagName: "DIV", getAttribute: (n: string) => (n === "role" ? "slider" : null) };
    expect(keyAction(key("ArrowRight", { target: slider }))).toBeNull();
    expect(keyAction(key("ArrowLeft", { target: slider }))).toBeNull();
    expect(keyAction(key("ArrowRight", { target: { tagName: "DIV", getAttribute: () => null } }))).toBe("next");
  });
});

describe("attachKeys", () => {
  function fakeTarget() {
    let fn: ((e: any) => void) | undefined;
    return {
      addEventListener: (_t: string, f: (e: any) => void) => { fn = f; },
      removeEventListener: () => { fn = undefined; },
      fire: (e: unknown) => fn?.(e),
      attached: () => fn !== undefined,
    };
  }

  test("calls the handler, prevents the default, and detaches", () => {
    const t = fakeTarget(); const next = vi.fn(); const prev = vi.fn();
    const off = attachKeys(t, { next, prev });
    const e = key("PageDown");
    t.fire(e);
    expect(next).toHaveBeenCalledTimes(1);
    expect(e.preventDefault).toHaveBeenCalled();
    t.fire(key("ArrowLeft"));
    expect(prev).toHaveBeenCalledTimes(1);
    off();
    expect(t.attached()).toBe(false);
  });

  test("a key with no handler is not intercepted", () => {
    const t = fakeTarget(); attachKeys(t, { next: vi.fn() });
    const e = key("u");
    t.fire(e);
    expect(e.preventDefault).not.toHaveBeenCalled();
  });

  test.each(["u", "e", "t", "r", "ArrowRight", "ArrowLeft", "PageDown", "PageUp"])("a held %s fires once", (k) => {
    const t = fakeTarget(); const h = vi.fn();
    attachKeys(t, { next: h, prev: h, under: h, explain: h, timer: h, live: h });
    t.fire(key(k));
    t.fire(key(k, { repeat: true })); t.fire(key(k, { repeat: true }));
    expect(h).toHaveBeenCalledTimes(1);
  });

  test("a held key is still kept from the browser", () => {
    const t = fakeTarget(); attachKeys(t, { next: vi.fn() });
    const e = key("ArrowRight", { repeat: true });
    t.fire(e);
    expect(e.preventDefault).toHaveBeenCalled();
  });
});
