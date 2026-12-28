// @vitest-environment jsdom
// A scroll that arrives while a tooltip waits for its delay must not cancel it (the list that moved the control under the pointer reports its scroll after the pointer
// has arrived, and nothing re-arms the tooltip while the pointer rests); a scroll while the tooltip is up still takes it away.
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { TipLayer } from "../shell/TipLayer";

let container: HTMLDivElement;
let root: Root;
let target: HTMLButtonElement;

beforeEach(() => {
  (globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;
  vi.useFakeTimers();
  container = document.createElement("div");
  document.body.appendChild(container);
  target = document.createElement("button");
  target.setAttribute("data-tip", "A layer\nwhat it draws");
  document.body.appendChild(target);
  root = createRoot(container);
  act(() => root.render(<TipLayer />));
});
afterEach(() => {
  act(() => root.unmount());
  container.remove();
  target.remove();
  vi.useRealTimers();
});

const open = () => document.getElementById("strata-tip")?.getAttribute("data-open");
const over = () => act(() => void target.dispatchEvent(new Event("pointerover", { bubbles: true })));
const scroll = () => act(() => void document.body.dispatchEvent(new Event("scroll")));

test("a scroll during the delay leaves the tooltip to open", () => {
  over();
  scroll();
  act(() => void vi.advanceTimersByTime(400));
  expect(open()).toBe("1");
});

test("a scroll while the tooltip is up closes it", () => {
  over();
  act(() => void vi.advanceTimersByTime(400));
  expect(open()).toBe("1");
  scroll();
  expect(open()).toBeNull();
});
