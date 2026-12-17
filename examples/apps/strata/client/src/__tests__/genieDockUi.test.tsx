// @vitest-environment jsdom
// The Genie Agent's dock: the pill, the open panel with its header, the moved conversation with no Show on map, and what it says of the map.
import { act, type ReactNode } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { resolveOnMap, sortAnswer, TABLE_ONLY } from "../agent/answerOnMap";
import { GenieDock } from "../agent/GenieDock";
import { genieDock, resetAgent } from "../agent/genieDockStore";
import { answerStore } from "../map/answerStore";
import { StrataCtx, type StrataContext } from "../context";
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
const ctx = (): StrataContext => ({ queries: { run: async () => ({ rows: [], source: "live" }) } as QueryClient, guard: { requestId: 1 }, tileSource: "volume", gauges: { frame: EMPTY_FRAME, error: null, source: null } });
const mount = (node: ReactNode) => act(() => root.render(<ScaleCtx.Provider value={EMPTY_SCALE}><StrataCtx.Provider value={ctx()}>{node}</StrataCtx.Provider></ScaleCtx.Provider>));
const WELLS: GenieAnswer = { sql: "SELECT 1", text: "Two wells.", columns: ["well_id", "lon", "lat"], rows: [["w1", "-103.5", "32.1"], ["w2", "-103.4", "32.2"]] };
const dock = () => container.querySelector<HTMLElement>(".genie-dock");
const byName = (name: string) => container.querySelector<HTMLButtonElement>(`button[aria-label="${name}"]`);

describe("minimized", () => {
  test("a pill with the icon that asks about this map, keyed to /; a click opens the dock with the box in focus", async () => {
    mount(<GenieDock stepId="reg-zoom" request={3} title="Basin to pad" visible />);
    expect(dock()!.getAttribute("data-state")).toBe("min");
    const pill = container.querySelector<HTMLButtonElement>("button.genie-pill")!;
    expect(pill.textContent).toContain("Ask Genie Agent about this map…");
    expect(pill.querySelector("strong")!.textContent).toBe("Genie Agent");
    expect(pill.getAttribute("aria-keyshortcuts")).toBe("/");
    expect(pill.querySelector(".genie-icon")).not.toBeNull();
    await click(pill);
    expect(dock()!.getAttribute("data-state")).toBe("open");
    expect(document.activeElement).toBe(container.querySelector(".genie-dock textarea"));
  });

  test("with the map out of sight there is no dock, and the conversation is kept", () => {
    genieDock.setDraft("kept");
    mount(<GenieDock stepId="reg-lods" request={4} title="Levels" visible={false} />);
    expect(dock()).toBeNull();
    expect(genieDock.get().draft).toBe("kept");
  });
});

describe("open", () => {
  test("Escape in the box minimizes the dock and puts the focus on the pill", async () => {
    mount(<GenieDock stepId="reg-zoom" request={3} title="T" visible />);
    await click(container.querySelector("button.genie-pill"));
    const box = container.querySelector<HTMLTextAreaElement>(".genie-dock textarea")!;
    expect(document.activeElement).toBe(box);
    await act(async () => void box.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true })));
    await flush();
    expect(dock()!.getAttribute("data-state")).toBe("min");
    expect(document.activeElement).toBe(container.querySelector(".genie-pill"));
  });

  test("the tooltips of the pill, minimize and close are a title line and a body line", async () => {
    const tips = () => [...container.querySelectorAll<HTMLElement>("[data-tip]")].map((el) => el.getAttribute("data-tip")!);
    mount(<GenieDock stepId="reg-zoom" request={3} title="T" visible />);
    const pillTip = container.querySelector("button.genie-pill")!.getAttribute("data-tip")!;
    expect(pillTip).toBe("Ask the Genie Agent\nPress / to type a question");
    await click(container.querySelector("button.genie-pill"));
    expect(byName("Minimize the Genie Agent")!.getAttribute("data-tip")).toBe("Minimize\nThe question and the answer stay");
    expect(byName("Close the Genie Agent")!.getAttribute("data-tip")).toBe("Close\nThe question and the answer stay");
    for (const t of [pillTip, ...tips()]) {
      expect(t).toContain("\n");
      expect(t).not.toContain("\\n");
    }
  });

  test("on the Genie step, with the icon, its name, the step's title, and minimize and close that both keep the state", async () => {
    mount(<GenieDock stepId="agent-genie" request={7} title="Ask across every asset class" visible />);
    expect(dock()!.getAttribute("data-state")).toBe("open");
    expect(container.querySelector(".genie-name")!.textContent).toBe("Genie Agent");
    expect(container.querySelector(".genie-sub")!.textContent).toBe("Ask across every asset class");
    act(() => genieDock.setDraft("my own question"));
    await click(byName("Close the Genie Agent"));
    expect(dock()!.getAttribute("data-state")).toBe("min");
    expect(document.activeElement).toBe(container.querySelector("button.genie-pill"));
    await click(container.querySelector("button.genie-pill"));
    expect((container.querySelector(".genie-dock textarea") as HTMLTextAreaElement).value).toBe("my own question");
    await click(byName("Minimize the Genie Agent"));
    expect(dock()!.getAttribute("data-state")).toBe("min");
  });

  test("has the chips, the box, Ask, Show table and the drawer's SQL, and no Show on map", async () => {
    const ask = vi.fn(async () => WELLS);
    mount(<GenieDock stepId="agent-genie" request={7} title="T" visible ask={ask} />);
    expect(container.querySelectorAll("button[data-question]").length).toBeGreaterThan(0);
    await click(container.querySelector('button[data-question="q7"]'));
    expect(ask).toHaveBeenCalledTimes(1);
    expect(container.querySelector("button.agent-view")).toBeNull();
    expect(container.querySelector(".is-cue")).toBeNull();
    expect(container.textContent).toContain("SQL in the drawer (U)");
    expect(container.querySelectorAll(".agent-table tbody tr")).toHaveLength(2);
    const toggle = container.querySelector<HTMLButtonElement>("button.agent-table-toggle")!;
    expect(toggle.textContent).toBe("Hide table");
    await click(toggle);
    expect(container.querySelector(".agent-table")).toBeNull();
    expect(toggle.textContent).toBe("Show table");
  });
});

describe("what the dock says of the map", () => {
  test("a focus names the layer and how many; the temporary layer counts its places and offers to fly to those out of view", async () => {
    const onFly = vi.fn();
    mount(<GenieDock stepId="agent-genie" request={7} title="T" visible ask={async () => WELLS} />);
    await click(container.querySelector('button[data-question="q7"]'));
    const sorted = genieDock.get().sorted!;
    mount(<GenieDock stepId="reg-zoom" request={8} title="T" visible onMap={resolveOnMap(sorted, ["wells"])} />);
    await click(container.querySelector("button.genie-pill"));
    expect(container.querySelector(".agent-places")!.textContent).toBe("Focused on the map: Wells, 2 of 2 rows.");
    mount(<GenieDock stepId="reg-zoom" request={8} title="T" visible onMap={resolveOnMap(sorted, [])} outside={2} onFly={onFly} />);
    expect(container.querySelector(".agent-places")!.textContent).toBe("All 2 rows are on the map.");
    expect(container.querySelector(".agent-outside")!.textContent).toBe("2 places outside this view · Fly to them");
    await click(container.querySelector(".agent-outside button"));
    expect(onFly).toHaveBeenCalledTimes(1);
  });

  test("an answer with no places says so, and a refused question from another step shows its line", async () => {
    mount(<GenieDock stepId="reg-zoom" request={3} title="T" visible ask={async () => ({ sql: "S", columns: ["owner", "n"], rows: [["BLM", "1"]] })} />);
    await click(container.querySelector("button.genie-pill"));
    await click(container.querySelector(".genie-dock button.btn-primary"));
    expect(container.querySelector(".agent-places")!.textContent).toContain("No places in this answer");
    mount(<GenieDock stepId="reg-zoom" request={3} title="T" visible ask={async () => Promise.reject(new Error("Recorded mode: this question was not sent. Press R to go live."))} />);
    await click(container.querySelector(".genie-dock button.btn-primary"));
    expect(container.querySelector(".genie-dock [role=alert]")!.textContent).toContain("Recorded mode: this question was not sent");
  });

  test("a sorted answer of no drawn layer and no place says which layer it names", () => {
    expect(sortAnswer({ columns: ["well_id"], rows: [["w1"]] })).not.toBeNull();
  });

  test("an answer whose rows name a layer the map does not draw says which layer it names", async () => {
    const ids: GenieAnswer = { sql: "SELECT 1", text: "Two wells.", columns: ["well_id", "status"], rows: [["w1", "Active"], ["w2", "Active"]] };
    mount(<GenieDock stepId="agent-genie" request={7} title="T" visible ask={async () => ids} />);
    await click(container.querySelector('button[data-question="q7"]'));
    const sorted = genieDock.get().sorted!;
    expect(sorted.places).toBeNull();
    mount(<GenieDock stepId="agent-genie" request={7} title="T" visible onMap={resolveOnMap(sorted, [])} />);
    expect(resolveOnMap(sorted, [])).toBe(TABLE_ONLY);
    expect(container.querySelector(".agent-places")!.textContent).toBe("Its rows name Wells, which this map does not draw.");
  });

  test("an answer the map does not hold says it is not on the map now", async () => {
    mount(<GenieDock stepId="agent-genie" request={7} title="T" visible ask={async () => WELLS} />);
    await click(container.querySelector('button[data-question="q7"]'));
    expect(genieDock.get().sorted).not.toBeNull();
    act(() => answerStore.hide());
    mount(<GenieDock stepId="agent-genie" request={7} title="T" visible onMap={resolveOnMap(genieDock.get().sorted, ["wells"])} />);
    expect(container.querySelector(".agent-places")!.textContent).toBe("Not on the map now.");
  });
});

describe("the chip that clears the map's answer", () => {
  const on = { kind: "temporary" } as never;
  // The accessible name starts with the visible words (an accessible name must hold the label that is seen).
  const said = "clear the answer from the map and go back to this step's view";

  test("is an action in the pill and the header: a ↺ and Clear answer on the pill, Clear map answer in the header, one aria-label, the Reset map tooltip", async () => {
    mount(<GenieDock stepId="reg-zoom" request={3} title="T" visible onMap={on} />);
    const pillChip = container.querySelector<HTMLButtonElement>(".genie-pill-chip")!;
    expect(pillChip.textContent).toBe("↺ Clear answer");
    expect(pillChip.getAttribute("aria-label")).toBe(`Clear answer: ${said}`);
    expect(pillChip.getAttribute("data-tip")).toBe("Reset map\nClear the answer from the map and go back to this step's view");
    await click(container.querySelector("button.genie-pill"));
    const head = container.querySelector<HTMLButtonElement>(".genie-head-chip")!;
    expect(head.textContent).toBe("↺ Clear map answer");
    expect(head.getAttribute("aria-label")).toBe(`Clear map answer: ${said}`);
    expect(head.getAttribute("data-tip")).toBe(pillChip.getAttribute("data-tip"));
    expect(container.textContent).not.toContain("answer on map");
  });
});
