// @vitest-environment jsdom
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import type { ClearOutcome } from "../cache/clear";
import { CacheMenu } from "../shell/CacheMenu";
import { toasts } from "../shell/toast";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const OK: ClearOutcome = {
  server: { ok: true, clearedAt: "2026-12-14T10:00:00Z", total: 42, ms: 2, caches: [{ name: "tiles.volume", what: "tiles", cleared: 42 }] },
  serverError: null,
  client: [{ name: "map.layer-data", what: "rows", cleared: 3 }],
  epoch: "abc",
};

let host: HTMLElement;
let root: Root;
beforeEach(() => {
  host = document.createElement("div");
  document.body.appendChild(host);
});
afterEach(() => {
  toasts.clear();
  act(() => root.unmount());
  host.remove();
  vi.useRealTimers();
});

function mount(clear: () => Promise<ClearOutcome>, toastMs = 8000, extra: { stepByStep?: boolean; onStepByStep?: (on: boolean) => void } = {}) {
  root = createRoot(host);
  act(() => root.render(<CacheMenu clear={clear} toastMs={toastMs} {...extra} />));
}
const q = (sel: string) => document.querySelector<HTMLElement>(sel);
const click = (el: Element | null) => act(() => void (el as HTMLElement).click());
const key = (el: Element | null, k: string, init: KeyboardEventInit = {}) => act(() => void el?.dispatchEvent(new KeyboardEvent("keydown", { key: k, bubbles: true, cancelable: true, ...init })));
const trigger = () => q(".cache-more")!;

function openConfirm() {
  click(trigger());
  click(q(".cache-item"));
}

test("the menu is a button that says what it is, closed at first", () => {
  mount(async () => OK);
  expect(trigger().getAttribute("aria-label")).toBe("More actions");
  expect(trigger().getAttribute("aria-expanded")).toBe("false");
  expect(q(".cache-panel")).toBeNull();
  expect(q('[role="alertdialog"]')).toBeNull();
});

test("the button opens a panel with Clear cache, and Escape closes it", () => {
  mount(async () => OK);
  click(trigger());
  expect(trigger().getAttribute("aria-expanded")).toBe("true");
  expect(trigger().getAttribute("aria-controls")).toBe(q(".cache-panel")!.id);
  expect(q(".cache-item")!.textContent).toBe("Clear cache…");
  key(q(".cache-item"), "Escape");
  expect(q(".cache-panel")).toBeNull();
  expect(document.activeElement).toBe(trigger());
});

test("Clear cache asks first: a dialog with the safe choice focused, and nothing is cleared until it is confirmed", () => {
  const clear = vi.fn(async () => OK);
  mount(clear);
  openConfirm();
  const dialog = q('[role="alertdialog"]')!;
  expect(dialog.getAttribute("aria-modal")).toBe("true");
  expect(document.getElementById(dialog.getAttribute("aria-labelledby")!)!.textContent).toBe("Clear the app cache?");
  expect(document.getElementById(dialog.getAttribute("aria-describedby")!)!.textContent).toMatch(/theme and the presenter settings stay/);
  expect(document.activeElement?.textContent).toBe("Cancel");
  key(dialog, "Escape");
  expect(q('[role="alertdialog"]')).toBeNull();
  expect(clear).not.toHaveBeenCalled();
  expect(document.activeElement).toBe(trigger());
});

test("Tab stays inside the dialog, and no key in it reaches the page (the arrows are the presenter's steps)", () => {
  mount(async () => OK);
  openConfirm();
  const seen: string[] = [];
  const onWindow = (e: KeyboardEvent) => seen.push(e.key);
  window.addEventListener("keydown", onWindow);
  const [cancel, confirm] = [...document.querySelectorAll<HTMLElement>('[role="alertdialog"] button')];
  expect(document.activeElement).toBe(cancel);
  key(cancel, "Tab");
  expect(document.activeElement).toBe(confirm);
  key(confirm, "Tab");
  expect(document.activeElement).toBe(cancel);
  key(cancel, "Tab", { shiftKey: true });
  expect(document.activeElement).toBe(confirm);
  key(confirm, "ArrowRight");
  key(confirm, "ArrowLeft");
  window.removeEventListener("keydown", onWindow);
  expect(seen).toEqual([]);
});

test("confirming clears once, closes the dialog and shows a toast with what was cleared", async () => {
  const clear = vi.fn(async () => OK);
  mount(clear);
  openConfirm();
  await act(async () => void q(".btn-primary")!.click());
  expect(clear).toHaveBeenCalledTimes(1);
  expect(q('[role="alertdialog"]')).toBeNull();
  const toast = q(".cache-toast")!;
  expect(toast.getAttribute("data-kind")).toBe("ok");
  expect(toast.textContent).toContain("Cache cleared. Server: 42 entries in 1 cache. This browser: 3 entries in 1 cache, tiles and sources reloaded.");
  expect(toast.parentElement!.getAttribute("role")).toBe("status");
  expect(document.activeElement).toBe(trigger());
});

test("the toast goes by itself, and can be dismissed", async () => {
  vi.useFakeTimers();
  mount(async () => OK, 5000);
  openConfirm();
  await act(async () => void q(".btn-primary")!.click());
  expect(q(".cache-toast")).not.toBeNull();
  act(() => void vi.advanceTimersByTime(5001));
  expect(q(".cache-toast")).toBeNull();
  openConfirm();
  await act(async () => void q(".btn-primary")!.click());
  click(q(".cache-toast .hl-close"));
  expect(q(".cache-toast")).toBeNull();
});

test("a server that did not answer is a failed toast that says so; a clear that throws says it was not cleared", async () => {
  mount(async () => ({ ...OK, server: null, serverError: "the app server did not answer" }));
  openConfirm();
  await act(async () => void q(".btn-primary")!.click());
  expect(q(".cache-toast")!.getAttribute("data-kind")).toBe("failed");
  expect(q(".cache-toast")!.textContent).toContain("Cache partly cleared. Server: not cleared (the app server did not answer)");
  act(() => root.unmount());
  mount(async () => Promise.reject(new Error("boom")));
  openConfirm();
  await act(async () => void q(".btn-primary")!.click());
  expect(q(".cache-toast")!.textContent).toBe("Cache not cleared: boom×");
});

test("the panel has the switch Build diagrams step by step, off by default, beside Clear cache", () => {
  mount(async () => OK);
  click(trigger());
  const sw = q('[role="switch"]')!;
  expect(sw.textContent).toContain("Build diagrams step by step");
  expect(sw.getAttribute("aria-checked")).toBe("false");
  expect(sw.tagName).toBe("BUTTON");
  expect(q(".cache-panel")!.contains(q(".cache-item"))).toBe(true);
});

test("the switch reports the new choice, shows the state in words, and keeps the panel open", () => {
  const seen: boolean[] = [];
  mount(async () => OK, 8000, { stepByStep: false, onStepByStep: (on) => seen.push(on) });
  click(trigger());
  click(q('[role="switch"]'));
  expect(seen).toEqual([true]);
  expect(q(".cache-panel")).not.toBeNull();
  act(() => root.render(<CacheMenu stepByStep onStepByStep={(on) => seen.push(on)} />));
  expect(q('[role="switch"]')!.getAttribute("aria-checked")).toBe("true");
  expect(q(".cache-switch-state")!.textContent).toBe("On");
  click(q('[role="switch"]'));
  expect(seen).toEqual([true, false]);
});

test("a toast may offer one action; it runs once and the toast goes", () => {
  mount(async () => OK);
  const run = vi.fn();
  act(() => toasts.show({ text: "3D terrain is hidden in this cut.", action: { label: "Show it", run } }));
  expect(q(".cache-toast-text")!.textContent).toBe("3D terrain is hidden in this cut.");
  click(q(".cache-toast-action"));
  expect(run).toHaveBeenCalledTimes(1);
  expect(q(".cache-toast")).toBeNull();
});
