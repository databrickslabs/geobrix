// @vitest-environment jsdom
// The count-up figure of the scenario step: it ends on exactly the text it was given, it shows that text at once under reduced motion, and while it counts the width of the finished text is held.
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { Figure } from "../panels/Scenario";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

let host: HTMLElement;
let root: Root;
function motion(reduce: boolean) {
  window.matchMedia = ((q: string) => ({ matches: reduce && q.includes("reduce"), media: q, addEventListener() {}, removeEventListener() {} })) as unknown as typeof window.matchMedia;
}
function mount(text: string, delay = 0) {
  root = createRoot(host);
  act(() => root.render(<Figure text={text} tag="span" total="rows" delay={delay} />));
  return host.querySelector<HTMLElement>(".scn-fig")!;
}
const advance = (ms: number) => act(() => void vi.advanceTimersByTime(ms));

beforeEach(() => {
  host = document.createElement("div");
  document.body.appendChild(host);
  vi.useFakeTimers({ toFake: ["requestAnimationFrame", "cancelAnimationFrame", "performance", "setTimeout"] });
});
afterEach(() => {
  act(() => root.unmount());
  host.remove();
  vi.useRealTimers();
});

test("under reduced motion the figure is its final text at once, and stays it", () => {
  motion(true);
  const el = mount("76.1 M rows");
  expect(el.textContent).toBe("76.1 M rows");
  advance(2000);
  expect(el.textContent).toBe("76.1 M rows");
  expect(el.style.minWidth).toBe("");
});

test("with motion it starts at zero, passes through lower values, and ends on exactly the text it was given", () => {
  motion(false);
  const el = mount("719.0 K tiles");
  expect(el.textContent).toBe("0.0 K tiles");
  advance(300);
  const mid = parseFloat(el.textContent!);
  expect(mid).toBeGreaterThan(0);
  expect(mid).toBeLessThan(719);
  expect(el.textContent).toMatch(/^\d+\.\d K tiles$/);
  advance(2000);
  expect(el.textContent).toBe("719.0 K tiles");
});

test("whole numbers keep their grouping and their unit, and the delay holds the count back", () => {
  motion(false);
  const el = mount("12,345 files", 500);
  expect(el.textContent).toBe("0 files");
  advance(300);
  expect(el.textContent).toBe("0 files");
  advance(2000);
  expect(el.textContent).toBe("12,345 files");
});

test("the finished width is held while it counts and let go at the end", () => {
  motion(false);
  const el = mount("236 GB");
  expect(el.style.minWidth).not.toBe("");
  advance(2000);
  expect(el.textContent).toBe("236 GB");
  expect(el.style.minWidth).toBe("");
});

test("a text without a number is shown as it is", () => {
  motion(false);
  const el = mount("size not measured");
  expect(el.textContent).toBe("size not measured");
  advance(2000);
  expect(el.textContent).toBe("size not measured");
});

test("it counts once: the same text again does not start another count", () => {
  motion(false);
  root = createRoot(host);
  const render = (t: string) => act(() => root.render(<Figure text={t} tag="b" total="size" delay={0} />));
  render("236 GB");
  advance(2000);
  const el = host.querySelector<HTMLElement>(".scn-fig")!;
  expect(el.textContent).toBe("236 GB");
  render("236 GB");
  advance(50);
  expect(el.textContent).toBe("236 GB");
  render("240 GB");
  expect(el.textContent).toBe("240 GB");
});
