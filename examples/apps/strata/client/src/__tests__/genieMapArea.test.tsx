// @vitest-environment jsdom
// "This map area": the switch beside Ask (on by default), the note a typed question carries, the checked chips that do not, the "all data" tag on them,
// recorded mode, and the cue on an answer asked for an earlier map area.
import { act, type ReactNode } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { GenieDock } from "../agent/GenieDock";
import { ALL_DATA_TIP, RECORDED_SCOPE_TIP } from "../agent/ScopeSwitch";
import { genieDock, resetAgent } from "../agent/genieDockStore";
import { forgetRecommends, noRecommends } from "../agent/recommends";
import { StrataCtx, type StrataContext } from "../context";
import { EMPTY_FRAME } from "../map/liveGauges";
import type { Bounds } from "../map/answerPlaces";
import type { QueryClient } from "../queries/client";
import type { GenieAnswer } from "../queries/genie";
import { recording } from "../recording";
import { ScaleCtx } from "../scale/context";
import { EMPTY_SCALE } from "../scale/model";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const WELLS: GenieAnswer = { sql: "SELECT 1", conversationId: "c-1", text: "ok", columns: ["well_id", "lon", "lat"], rows: [["w1", "-103.5", "32.1"]] };
const LEASE: Bounds = [-103.9010123, 31.9914456, -103.7789876, 32.0285544];
const FAR: Bounds = [-103.2, 31.4, -103.0, 31.5];
const LAYERS = ["relief_basin", "leases", "wells_dim", "pipelines"];

let root: Root;
let container: HTMLElement;
let view: Bounds;
beforeEach(() => {
  container = document.createElement("div");
  container.className = "stage-host";
  document.body.appendChild(container);
  root = createRoot(container);
  view = LEASE;
  resetAgent();
  forgetRecommends();
  recording.setLive();
  vi.stubGlobal("fetch", vi.fn(async (url: string) => new Response(JSON.stringify(noRecommends(new URL(url, "http://x").searchParams.get("step") ?? "")))));
});
afterEach(() => {
  act(() => root.unmount());
  container.remove();
  document.body.innerHTML = "";
  resetAgent();
  recording.setLive();
  vi.unstubAllGlobals();
});
const flush = async () => act(async () => void (await new Promise((r) => setTimeout(r, 0))));
const click = async (el: Element | null | undefined) => {
  expect(el).toBeTruthy();
  await act(async () => (el as HTMLElement).click());
  await flush();
};
const ctx = (): StrataContext => ({ queries: { run: async (key: string) => ({ rows: key === "gauges_latest_dots" ? [{ gauge_id: "g1" }] : [], source: "live" }) } as QueryClient, guard: { requestId: 1 }, tileSource: "volume", gauges: { frame: EMPTY_FRAME, error: null, source: null } });
const ask = vi.fn(async (_q: string, _o?: { note?: string }) => WELLS);
const dock = (stepId = "agent-genie") => (
  <GenieDock stepId={stepId} request={1} title="T" visible layers={LAYERS} viewBounds={() => view} ask={ask as never} />
);
const mount = async (node: ReactNode = dock()) => {
  await act(async () => root.render(<ScaleCtx.Provider value={EMPTY_SCALE}><StrataCtx.Provider value={ctx()}>{node}</StrataCtx.Provider></ScaleCtx.Provider>));
  await flush();
};
const type = async (text: string) => {
  const box = container.querySelector<HTMLTextAreaElement>(".genie-dock textarea")!;
  await act(async () => {
    Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value")!.set!.call(box, text);
    box.dispatchEvent(new Event("input", { bubbles: true }));
  });
};
const askButton = () => [...container.querySelectorAll<HTMLButtonElement>("button.btn-primary")].find((b) => /^Ask/.test(b.textContent ?? ""))!;
const scope = (name: string) => [...container.querySelectorAll<HTMLButtonElement>(".agent-scope button")].find((b) => b.textContent === name)!;

beforeEach(() => ask.mockClear());

describe("the switch", () => {
  test("is a labelled pair of buttons beside Ask, with This map area on", async () => {
    await mount();
    const group = container.querySelector(".agent-scope")!;
    expect(group.getAttribute("role")).toBe("group");
    expect(group.getAttribute("aria-label")).toBe("What the question is asked about");
    expect(group.closest(".btn-row")).toBe(askButton().closest(".btn-row"));
    expect(scope("This map area").getAttribute("aria-pressed")).toBe("true");
    expect(scope("All data").getAttribute("aria-pressed")).toBe("false");
    expect(scope("All data").disabled).toBe(false);
  });

  test("a click on All data turns it off, and This map area turns it on again; both are plain buttons the keyboard reaches", async () => {
    await mount();
    await click(scope("All data"));
    expect(genieDock.get().scope).toBe("all");
    expect(scope("All data").getAttribute("aria-pressed")).toBe("true");
    expect(scope("This map area").getAttribute("aria-pressed")).toBe("false");
    await click(scope("This map area"));
    expect(genieDock.get().scope).toBe("here");
    for (const b of container.querySelectorAll<HTMLButtonElement>(".agent-scope button")) {
      expect(b.type).toBe("button");
      expect(b.tabIndex).toBeGreaterThanOrEqual(0);
    }
  });
});

describe("a typed question", () => {
  test("goes with the note: the view's polygon less the dock, and the layers on the map; the question shown stays as typed", async () => {
    await mount();
    await type("How many wells are there?");
    await click(askButton());
    expect(ask).toHaveBeenCalledTimes(1);
    const [q, o] = ask.mock.calls[0];
    expect(q).toBe("How many wells are there?");
    expect(o!.note).toContain("Answer for this map area only: POLYGON((-103.9010 31.9914, -103.7790 31.9914, -103.7790 32.0286, -103.9010 32.0286, -103.9010 31.9914))");
    expect(o!.note).toContain("The map shows: Shaded relief of the basin, The two leases, Wells of the basin, Pipelines.");
    expect(genieDock.get().question).toBe("How many wells are there?");
    expect((container.querySelector(".genie-dock textarea") as HTMLTextAreaElement).value).toBe("How many wells are there?");
    expect(o!.note!.trim().split(/\s+/).length).toBeLessThanOrEqual(60);
  });

  test("with All data on, goes with no note", async () => {
    await mount();
    await click(scope("All data"));
    await type("How many wells are there?");
    await click(askButton());
    expect(ask.mock.calls[0][1]?.note).toBeUndefined();
  });

  test("with no view known (no map), goes with no note", async () => {
    await mount(<GenieDock stepId="agent-genie" request={1} title="T" visible layers={LAYERS} ask={ask as never} />);
    await type("How many wells are there?");
    await click(askButton());
    expect(ask.mock.calls[0][1]?.note).toBeUndefined();
  });

  test("the untouched start question is a checked one, and goes as it was checked", async () => {
    await mount();
    await click(askButton());
    expect(ask).toHaveBeenCalledTimes(1);
    expect(ask.mock.calls[0][1]?.note).toBeUndefined();
  });
});

describe("the checked chips", () => {
  test("go as checked, with no note, and carry an all-data tag with its tooltip while the switch is on", async () => {
    await mount();
    const chip = container.querySelector<HTMLButtonElement>('button[data-question="q7"]')!;
    expect(chip.querySelector(".agent-q-scope")!.textContent).toBe("all data");
    // The name holds the words the chip shows, the tag too (axe label-content-name-mismatch).
    expect(chip.getAttribute("aria-label")).toMatch(/ all data: /);
    expect(chip.getAttribute("data-tip")).toContain(ALL_DATA_TIP);
    expect(ALL_DATA_TIP.toLowerCase()).toBe("checked across all data; asks the same way.");
    await click(chip);
    expect(ask).toHaveBeenCalledTimes(1);
    expect(ask.mock.calls[0][1]?.note).toBeUndefined();
  });

  test("have no tag with All data on, and none in recorded mode", async () => {
    await mount();
    await click(scope("All data"));
    expect(container.querySelector('button[data-question="q7"] .agent-q-scope')).toBeNull();
    expect(container.querySelector('button[data-question="q7"]')!.getAttribute("aria-label")).not.toContain("all data");
    expect(container.querySelector('button[data-question="q7"]')!.getAttribute("data-tip")).not.toContain(ALL_DATA_TIP);
  });

  test("the Suggestions carry the tag too", async () => {
    await mount();
    await click(container.querySelector('[data-ideas-btn="suggest"]'));
    const items = container.querySelectorAll('[data-ideas="suggest"] .agent-idea');
    expect(items.length).toBeGreaterThan(0);
    for (const it of items) expect(it.querySelector(".agent-q-scope")).not.toBeNull();
  });
});

describe("recorded mode", () => {
  test("asks across all data: the switch is disabled with its tooltip, nothing is tagged, and no note goes", async () => {
    recording.setRecorded("e2e");
    await mount();
    const group = container.querySelector<HTMLElement>(".agent-scope")!;
    expect(group.getAttribute("data-tip")).toContain(RECORDED_SCOPE_TIP);
    expect(RECORDED_SCOPE_TIP).toBe("Recorded answers are matched on the question; asks across all data");
    expect(scope("This map area").disabled).toBe(true);
    expect(scope("All data").disabled).toBe(true);
    expect(scope("All data").getAttribute("aria-pressed")).toBe("true");
    expect(container.querySelector(".agent-q-scope")).toBeNull();
    await type("How many wells are there?");
    await click(askButton());
    expect(ask.mock.calls[0][1]?.note).toBeUndefined();
  });
});

describe("an answer for an earlier map area", () => {
  const cue = () => container.querySelector<HTMLElement>("[data-earlier-area]");

  test("has no cue while the view stays over the box it was asked on", async () => {
    await mount();
    await type("How many wells are there?");
    await click(askButton());
    expect(cue()).toBeNull();
    view = [-103.88, 31.99, -103.76, 32.03];
    await mount();
    expect(cue()).toBeNull();
  });

  test("says so after a far pan, and Ask again here asks it again for the view now; the cue goes", async () => {
    await mount();
    await type("How many wells are there?");
    await click(askButton());
    view = FAR;
    await mount();
    expect(cue()!.textContent).toContain("Asked for an earlier map area");
    const again = cue()!.querySelector<HTMLButtonElement>("button")!;
    expect(again.textContent).toBe("Ask again here");
    expect(ask).toHaveBeenCalledTimes(1);
    await click(again);
    expect(ask).toHaveBeenCalledTimes(2);
    expect(ask.mock.calls[1][0]).toBe("How many wells are there?");
    expect(ask.mock.calls[1][1]!.note).toContain("POLYGON((-103.2000 31.4000, -103.0000 31.4000, -103.0000 31.5000, -103.2000 31.5000, -103.2000 31.4000))");
    expect(cue()).toBeNull();
  });

  test("says so on another step, and not for an answer asked across all data", async () => {
    await mount();
    await type("How many wells are there?");
    await click(askButton());
    await mount(dock("reg-zoom"));
    await act(async () => genieDock.setOpen(1, true));
    expect(cue()).not.toBeNull();
    resetAgent();
    await mount(dock("agent-genie"));
    await click(scope("All data"));
    await type("How many wells are there?");
    await click(askButton());
    view = FAR;
    await mount();
    expect(cue()).toBeNull();
  });

  test("nothing is sent until the click: the cue only offers", async () => {
    await mount();
    await type("How many wells are there?");
    await click(askButton());
    view = FAR;
    await mount();
    await flush();
    expect(ask).toHaveBeenCalledTimes(1);
  });
});
