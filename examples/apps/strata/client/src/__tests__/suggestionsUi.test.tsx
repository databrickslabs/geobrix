// @vitest-environment jsdom
// The Suggestions of the dock: the ✦ beside the chips and on the pill, the list for the map in view, and an ask from it.
import { act, type ReactNode } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { GenieDock } from "../agent/GenieDock";
import { genieDock, resetAgent } from "../agent/genieDockStore";
import { StrataCtx, type StrataContext } from "../context";
import { explainers } from "../data";
import { EMPTY_FRAME } from "../map/liveGauges";
import type { QueryClient } from "../queries/client";
import type { GenieAnswer } from "../queries/genie";
import { ScaleCtx } from "../scale/context";
import { EMPTY_SCALE } from "../scale/model";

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
  resetAgent();
});
const flush = async () => act(async () => void (await new Promise((r) => setTimeout(r, 0))));
const click = async (el: Element | null | undefined) => {
  await act(async () => (el as HTMLElement).click());
  await flush();
};
const ctx = (): StrataContext => ({ queries: { run: async (key: string) => ({ rows: key === "gauges_latest_dots" ? [{ gauge_id: "g1" }] : [], source: "live" }) } as QueryClient, guard: { requestId: 1 }, tileSource: "volume", gauges: { frame: EMPTY_FRAME, error: null, source: null } });
const mount = (node: ReactNode) => act(() => root.render(<ScaleCtx.Provider value={EMPTY_SCALE}><StrataCtx.Provider value={ctx()}>{node}</StrataCtx.Provider></ScaleCtx.Provider>));
const OK: GenieAnswer = { conversationId: "c1", sql: "SELECT 1", text: "ok", columns: ["a"], rows: [["1"]] };
const WELLS_STEP = ["surface", "roads", "wells"];
const panel = () => container.querySelector<HTMLElement>('[data-ideas="suggest"]');
const items = () => [...container.querySelectorAll<HTMLButtonElement>("button[data-suggest]")];
const btn = () => container.querySelector<HTMLButtonElement>('button[data-ideas-btn="suggest"]')!;

describe("the control", () => {
  test("the open dock has a ✦ Suggestions button beside the chips, and it opens and closes the list", async () => {
    mount(<GenieDock stepId="agent-genie" request={1} title="T" visible layers={WELLS_STEP} />);
    expect(btn().textContent).toContain("Suggestions");
    expect(btn().textContent).toContain("✦");
    expect(btn().closest(".agent-questions")).not.toBeNull();
    expect(panel()).toBeNull();
    await click(btn());
    expect(panel()).not.toBeNull();
    expect(btn().getAttribute("aria-pressed")).toBe("true");
    await click(btn());
    expect(panel()).toBeNull();
  });

  test("the pill offers it too: its ✦ opens the dock with the list", async () => {
    mount(<GenieDock stepId="reg-zoom" request={3} title="T" visible layers={WELLS_STEP} />);
    const star = container.querySelector<HTMLButtonElement>("button.genie-pill-ideas")!;
    expect(star.getAttribute("aria-label")).toBe("Suggestions for this map");
    expect(star.getAttribute("data-tip")).toBe("Suggestions\nQuestions this map is about");
    await click(star);
    expect(container.querySelector(".genie-dock")!.getAttribute("data-state")).toBe("open");
    expect(panel()).not.toBeNull();
  });
});

describe("the list", () => {
  test("names the layers of the map and offers three to five of the questions, those about wells first", async () => {
    mount(<GenieDock stepId="agent-genie" request={1} title="T" visible layers={WELLS_STEP} />);
    await click(btn());
    expect(panel()!.querySelector(".agent-ideas-head")!.textContent).toMatch(/^For .*wells.* on this map$/);
    expect(items().length).toBeGreaterThanOrEqual(3);
    expect(items().length).toBeLessThanOrEqual(5);
    const wellQs = explainers["agent-genie"].questions!.filter((q) => q.layers!.includes("wells")).map((q) => q.id);
    expect(wellQs).toContain(items()[0].getAttribute("data-suggest"));
  });

  test("a step none of them is about gets the general questions under a plain header", async () => {
    mount(<GenieDock stepId="agent-genie" request={1} title="T" visible layers={["viewshed"]} />);
    await click(btn());
    expect(panel()!.querySelector(".agent-ideas-head")!.textContent).toBe("General questions about the data");
    expect(items().map((b) => b.getAttribute("data-suggest"))).toEqual(["q3", "q6", "q2"]);
  });

  test("a follow-up is offered once its parent has been asked in the conversation that is open", async () => {
    const ask = vi.fn(async () => OK);
    mount(<GenieDock stepId="agent-genie" request={1} title="T" visible layers={["change", "pipelines"]} ask={ask} />);
    await click(btn());
    expect(items().map((b) => b.getAttribute("data-suggest"))).not.toContain("q4");
    await click(items().find((b) => b.getAttribute("data-suggest") === "q3"));
    await click(btn());
    expect(items().map((b) => b.getAttribute("data-suggest"))).toContain("q4");
  });
});

describe("asking from the list", () => {
  test("sends the question's words, closes the list, and keeps the conversation of a follow-up", async () => {
    const ask = vi.fn(async () => OK);
    mount(<GenieDock stepId="agent-genie" request={1} title="T" visible layers={WELLS_STEP} ask={ask} />);
    await click(btn());
    const first = items()[0];
    const q = explainers["agent-genie"].questions!.find((x) => x.id === first.getAttribute("data-suggest"))!;
    await click(first);
    expect(ask).toHaveBeenCalledTimes(1);
    expect((ask.mock.calls[0] as unknown[])[0]).toBe(q.text);
    expect(panel()).toBeNull();
    expect(genieDock.get().ideas).toBeNull();
    expect(genieDock.get().opener).toBe(q.id);
  });

  test("the list is off while a question is out", async () => {
    let done: (a: GenieAnswer) => void = () => undefined;
    const ask = vi.fn(() => new Promise<GenieAnswer>((r) => (done = r)));
    mount(<GenieDock stepId="agent-genie" request={1} title="T" visible layers={WELLS_STEP} ask={ask} />);
    await click(btn());
    await click(items()[0]);
    await click(btn());
    expect(items().every((b) => b.disabled)).toBe(true);
    await act(async () => done(OK));
  });
});
