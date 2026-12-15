// @vitest-environment jsdom
// The Tailor dialog in the ⋯ menu: switches for topics and steps, Only, Show all, presets, Copy link, the last-on guard, and the badge.
import { act, useState } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { CacheMenu } from "../shell/CacheMenu";
import { NO_CUT, type Cut, type Preset } from "../shell/cut";
import { toasts } from "../shell/toast";
import type { Act } from "../shell/types";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const ACTS = [
  { id: "maps", title: "Maps", steps: [{ id: "m1", kind: "map", title: "The first map", label: "First map", seconds: 60 }, { id: "m2", kind: "map", title: "The second map", label: "Second map", seconds: 30, skim: true }] },
  { id: "agent", title: "Agent", steps: [{ id: "g1", kind: "panel", title: "Ask across it all", label: "Genie", seconds: 90 }] },
] as Act[];
const HREF = "http://localhost:3000/?recorded=e2e#maps/first-map";

let host: HTMLElement;
let root: Root;
const seen: { cuts: Cut[]; presets: Preset[][] } = { cuts: [], presets: [] };
beforeEach(() => {
  host = document.createElement("div");
  document.body.appendChild(host);
  seen.cuts = [];
  seen.presets = [];
});
afterEach(() => {
  toasts.clear();
  act(() => root.unmount());
  host.remove();
});

function Harness({ start = NO_CUT, presets: first = [], copy }: { start?: Cut; presets?: Preset[]; copy?: (t: string) => Promise<void> }) {
  const [cut, setCut] = useState(start);
  const [presets, setPresets] = useState(first);
  return (
    <CacheMenu
      tailor={{
        acts: ACTS,
        cut,
        onCut: (c) => {
          seen.cuts.push(c);
          setCut(c);
        },
        presets,
        onPresets: (p) => {
          seen.presets.push(p);
          setPresets(p);
        },
        copy,
        href: () => HREF,
      }}
    />
  );
}
function mount(props: Parameters<typeof Harness>[0] = {}) {
  root = createRoot(host);
  act(() => root.render(<Harness {...props} />));
}
const q = (sel: string) => document.querySelector<HTMLElement>(sel);
const click = (el: Element | null | undefined) => act(() => void (el as HTMLElement).click());
const key = (el: Element | null, k: string, init: KeyboardEventInit = {}) => act(() => void el?.dispatchEvent(new KeyboardEvent("keydown", { key: k, bubbles: true, cancelable: true, ...init })));
const trigger = () => q(".cache-more")!;
const dialog = () => q('[role="dialog"][aria-modal="true"]');
const topic = (id: string) => q(`[data-topic="${id}"] [role="checkbox"]`)!;
const sw = (id: string) => q(`[role="switch"][data-step="${id}"]`)!;
const btn = (text: string) => [...dialog()!.querySelectorAll("button")].find((b) => b.textContent === text) as HTMLButtonElement;
const lastHidden = () => [...seen.cuts[seen.cuts.length - 1].hidden].sort();
function openTailor() {
  if (trigger().getAttribute("aria-expanded") !== "true") click(trigger());
  click([...document.querySelectorAll(".cache-panel .cache-item")].find((b) => b.textContent === "Tailor the talk…"));
}
function type(input: HTMLInputElement, value: string) {
  act(() => {
    Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(input, value);
    input.dispatchEvent(new Event("input", { bubbles: true }));
  });
}

test("the menu offers Tailor the talk under Clear cache; it opens a modal dialog of every topic and step, the first switch focused", () => {
  mount();
  click(trigger());
  expect([...document.querySelectorAll(".cache-panel > button")].map((b) => b.textContent)).toEqual(["Build diagrams step by stepOff", "Clear cache…", "Tailor the talk…"]);
  openTailor();
  const d = dialog()!;
  expect(document.getElementById(d.getAttribute("aria-labelledby")!)!.textContent).toBe("Tailor the talk");
  expect([...d.querySelectorAll('[data-topic] [role="checkbox"]')].map((b) => b.firstElementChild!.textContent)).toEqual(["Maps", "Agent"]);
  expect([...d.querySelectorAll('[role="switch"]')].map((b) => b.firstElementChild!.textContent)).toEqual(["First map", "Second map", "Genie"]);
  expect(sw("m1").getAttribute("data-tip")).toBe("First map\nThe first map");
  expect(document.activeElement).toBe(topic("maps"));
  expect(q(".tailor-totals")!.textContent).toBe("2:30 critical · 3:00 full of 2:30 · 3:00");
});

test("a step switch hides one step at once; its topic reads mixed, and the totals follow", () => {
  mount();
  openTailor();
  click(sw("m2"));
  expect(lastHidden()).toEqual(["m2"]);
  expect(sw("m2").getAttribute("aria-checked")).toBe("false");
  expect(topic("maps").getAttribute("aria-checked")).toBe("mixed");
  expect(topic("maps").querySelector(".cache-switch-state")!.textContent).toBe("Some");
  expect(q(".tailor-totals")!.textContent).toBe("2:30 critical · 2:30 full of 2:30 · 3:00");
  click(topic("maps"));
  expect(lastHidden()).toEqual([]);
  expect(topic("maps").getAttribute("aria-checked")).toBe("true");
  click(topic("maps"));
  expect(lastHidden()).toEqual(["m1", "m2"]);
  expect(topic("maps").getAttribute("aria-checked")).toBe("false");
});

test("Only shows one topic alone; Show all brings the rest back and is off while nothing is hidden", () => {
  mount();
  openTailor();
  expect(btn("Show all").disabled).toBe(true);
  click(q('[aria-label="Only Agent"]'));
  expect(lastHidden()).toEqual(["m1", "m2"]);
  click(btn("Show all"));
  expect(lastHidden()).toEqual([]);
  expect(btn("Show all").disabled).toBe(true);
});

test("the last step on cannot be switched off, and its tooltip says why", () => {
  mount({ start: { hidden: new Set(["m1", "m2"]) } });
  openTailor();
  expect(sw("g1").getAttribute("aria-disabled")).toBe("true");
  expect(sw("g1").getAttribute("data-tip")).toBe("Genie\nAt least one stays shown: this is the last one on");
  expect(topic("agent").getAttribute("aria-disabled")).toBe("true");
  click(sw("g1"));
  click(topic("agent"));
  expect(seen.cuts).toEqual([]);
  expect(topic("maps").getAttribute("aria-disabled")).toBeNull();
  click(topic("maps"));
  expect(lastHidden()).toEqual([]);
});

test("a preset keeps the cut by name; a blank name cannot be saved; a name in use, in any case, asks before it is replaced; apply and delete", () => {
  mount({ start: { hidden: new Set(["m2"]) } });
  openTailor();
  click(btn("Save as preset…"));
  const input = () => dialog()!.querySelector("input") as HTMLInputElement;
  expect(btn("Save").disabled).toBe(true);
  type(input(), "   ");
  expect(btn("Save").disabled).toBe(true);
  type(input(), "Short");
  click(btn("Save"));
  expect(seen.presets[seen.presets.length - 1]).toEqual([{ name: "Short", hidden: ["m2"] }]);
  click(sw("m1"));
  click(btn("Save as preset…"));
  type(input(), " short ");
  click(btn("Save"));
  expect(dialog()!.textContent).toContain("Replace the preset “Short”?");
  click(btn("Replace"));
  expect(seen.presets[seen.presets.length - 1]).toEqual([{ name: "Short", hidden: ["m1", "m2"] }]);
  click(btn("Show all"));
  expect(lastHidden()).toEqual([]);
  click(btn("Short"));
  expect(lastHidden()).toEqual(["m1", "m2"]);
  click(q('[aria-label="Delete preset Short"]'));
  expect(seen.presets[seen.presets.length - 1]).toEqual([]);
});

test("Copy link writes the address with the cut and says so; a copy that fails shows the link to copy by hand", async () => {
  const copy = vi.fn(async () => undefined);
  mount({ start: { hidden: new Set(["m1", "m2"]) }, copy });
  openTailor();
  await act(async () => btn("Copy link").click());
  expect(copy).toHaveBeenCalledWith("http://localhost:3000/?recorded=e2e&cut=maps");
  expect(q(".cache-toast-text")!.textContent).toBe("Link copied: opening it shows this cut.");
  act(() => root.unmount());
  mount({ start: { hidden: new Set(["m1", "m2"]) }, copy: async () => Promise.reject(new Error("denied")) });
  openTailor();
  await act(async () => btn("Copy link").click());
  expect(q(".cache-toast")!.getAttribute("data-kind")).toBe("failed");
  expect(q(".cache-toast-text")!.textContent).toContain("http://localhost:3000/?recorded=e2e&cut=maps");
});

test("Escape closes it and gives the focus back to the menu button; Tab stays inside; no key reaches the page", () => {
  mount();
  openTailor();
  const pressed: string[] = [];
  const onWindow = (e: KeyboardEvent) => pressed.push(e.key);
  window.addEventListener("keydown", onWindow);
  const items = [...dialog()!.querySelectorAll<HTMLElement>("button:not(:disabled), input:not(:disabled)")];
  act(() => items[items.length - 1].focus());
  key(items[items.length - 1], "Tab");
  expect(document.activeElement).toBe(items[0]);
  key(items[0], "Tab", { shiftKey: true });
  expect(document.activeElement).toBe(items[items.length - 1]);
  key(dialog(), "ArrowRight");
  key(dialog(), "Escape");
  window.removeEventListener("keydown", onWindow);
  expect(pressed).toEqual([]);
  expect(dialog()).toBeNull();
  expect(document.activeElement).toBe(trigger());
});

test("the menu button says how many steps are hidden, and says nothing without a cut", () => {
  mount({ start: { hidden: new Set(["m2"]) } });
  expect(trigger().getAttribute("aria-label")).toBe("More actions, 1 hidden");
  expect(q(".cut-badge")!.textContent).toBe("1 hidden");
  act(() => root.unmount());
  mount();
  expect(trigger().getAttribute("aria-label")).toBe("More actions");
  expect(q(".cut-badge")).toBeNull();
});

test("a preset that would hide every step shows the whole talk and says so", () => {
  mount({ presets: [{ name: "Nothing", hidden: ["m1", "m2", "g1"] }] });
  openTailor();
  click(btn("Nothing"));
  expect(seen.cuts).toEqual([NO_CUT]);
  expect(q(".cache-toast-text")!.textContent).toBe("This preset hid every step, so the whole talk is shown.");
});

test("the focus stays in the dialog through Save, Replace, Delete and Show all, so Escape and Tab still work", () => {
  mount({ start: { hidden: new Set(["m2"]) }, presets: [{ name: "Short", hidden: ["m2"] }] });
  openTailor();
  const input = () => dialog()!.querySelector("input") as HTMLInputElement;
  click(btn("Save as preset…"));
  type(input(), "short");
  click(btn("Save"));
  expect(document.activeElement).toBe(btn("Replace"));
  click(btn("Replace"));
  expect(document.activeElement).toBe(btn("Save as preset…"));
  click(q('[aria-label="Delete preset Short"]'));
  expect(document.activeElement).toBe(btn("Save as preset…"));
  key(document.activeElement, "Escape");
  expect(dialog()).toBeNull();
  expect(document.activeElement).toBe(trigger());
});

test("Show all hands the focus to the dialog, and Escape closes it", () => {
  mount({ start: { hidden: new Set(["m2"]) } });
  openTailor();
  click(btn("Show all"));
  expect(btn("Show all").disabled).toBe(true);
  expect(document.activeElement).toBe(dialog());
  key(document.activeElement, "Escape");
  expect(dialog()).toBeNull();
});

test("with the focus on the page body, Escape and Tab still reach the dialog and an arrow key does not reach the page", () => {
  mount();
  openTailor();
  const pressed: string[] = [];
  const onWindow = (e: KeyboardEvent) => pressed.push(e.key);
  window.addEventListener("keydown", onWindow);
  act(() => (document.activeElement as HTMLElement).blur());
  expect(document.activeElement).toBe(document.body);
  key(document.body, "ArrowRight");
  key(document.body, "e");
  key(document.body, "Tab");
  expect(dialog()!.contains(document.activeElement)).toBe(true);
  act(() => (document.activeElement as HTMLElement).blur());
  key(document.body, "Escape");
  window.removeEventListener("keydown", onWindow);
  expect(pressed).toEqual([]);
  expect(dialog()).toBeNull();
});
