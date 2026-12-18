// @vitest-environment jsdom
// A question outlives a step change: the store keeps the phase and the answer, only Clear empties them, and the pill on a map that does not draw the answer says
// what Genie is doing (counting the wait, then an answer ready) and takes the presenter back to the Agent step.
import { act, type ReactNode } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { GenieDock, pillState } from "../agent/GenieDock";
import { drawsOn, genieDock, resetAgent } from "../agent/genieDockStore";
import { StrataCtx, type StrataContext } from "../context";
import { explainers } from "../data";
import { layerNeeds } from "../map/layerChoices";
import { EMPTY_FRAME } from "../map/liveGauges";
import { mapReset } from "../map/mapReset";
import { answerStore } from "../map/answerStore";
import type { QueryClient } from "../queries/client";
import type { GenieAnswer } from "../queries/genie";
import { ScaleCtx } from "../scale/context";
import { EMPTY_SCALE } from "../scale/model";
import { GENIE_NOTES, notesFor } from "../shell/liveNotes";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const all = explainers["agent-genie"].questions!;
const WELLS: GenieAnswer = { sql: "SELECT 1", conversationId: "c-1", text: "Two wells.", columns: ["well_id", "lon", "lat"], rows: [["w1", "-103.5", "32.1"], ["w2", "-103.4", "32.2"]] };
const OTHER = "ras-change";

/** A question the test answers when it says so. */
function later(): { ask: ReturnType<typeof vi.fn>; answer: (a?: GenieAnswer) => void } {
  let answer: (a: GenieAnswer) => void = () => undefined;
  const ask = vi.fn(() => new Promise<GenieAnswer>((r) => (answer = r)));
  return { ask, answer: (a = WELLS) => answer(a) };
}

beforeEach(() => resetAgent());
afterEach(() => resetAgent());

describe("a step change clears nothing", () => {
  test("the question out, then the answer, are the store's across steps; the map's answer is held, and drawn where the step draws it", async () => {
    genieDock.stepChanged("agent-genie");
    const l = later();
    const done = genieDock.ask(all[6].text, { all, stepId: "agent-genie", ask: l.ask as never });
    genieDock.stepChanged(OTHER);
    expect(genieDock.get().phase).toBe("asking");
    expect(genieDock.get().question).toBe(all[6].text);
    l.answer();
    await done;
    const s = genieDock.get();
    expect(s.phase).toBe("done");
    expect(s.answer).toBe(WELLS);
    // held for the map, not drawn on the other one
    expect(answerStore.get()?.sorted).toBe(s.sorted);
    expect(drawsOn(s, OTHER)).toBe(false);
    expect(drawsOn(s, "agent-genie")).toBe(true);
  });

  test("the layers the answer names are asked for on the Agent step, not on the map the presenter has moved to", async () => {
    genieDock.stepChanged("agent-genie");
    const l = later();
    const done = genieDock.ask(all[6].text, { all, stepId: "agent-genie", ask: l.ask as never });
    genieDock.stepChanged(OTHER);
    const before = layerNeeds.get().n;
    l.answer();
    await done;
    expect(layerNeeds.get().n).toBe(before);
  });

  test("coming back to the Agent step puts the answer on the map again: its layers and a new show, which the map frames and pulses", async () => {
    genieDock.stepChanged("agent-genie");
    await genieDock.ask(all[6].text, { all, stepId: "agent-genie", ask: (async () => WELLS) as never });
    genieDock.stepChanged(OTHER);
    const shown = answerStore.get()!;
    const needs = layerNeeds.get().n;
    genieDock.stepChanged("agent-genie");
    expect(answerStore.get()!.sorted).toBe(shown.sorted);
    expect(answerStore.get()!.n).toBeGreaterThan(shown.n);
    expect(layerNeeds.get().n).toBeGreaterThan(needs);
    expect(layerNeeds.get().tags.length + layerNeeds.get().layers.length).toBeGreaterThan(0);
  });

  test("a Reset map before leaving stays: the answer is not put back on the map by coming back", async () => {
    genieDock.stepChanged("agent-genie");
    await genieDock.ask(all[6].text, { all, stepId: "agent-genie", ask: (async () => WELLS) as never });
    genieDock.resetMap();
    genieDock.stepChanged(OTHER);
    genieDock.stepChanged("agent-genie");
    expect(answerStore.get()).toBeNull();
    expect(genieDock.get().answer).toBe(WELLS);
  });

  test("a question asked on another map is drawn there while the presenter stays, and on the Agent step; leaving ends it on that map", async () => {
    genieDock.stepChanged(OTHER);
    await genieDock.ask(all[6].text, { all, stepId: OTHER, ask: (async () => WELLS) as never });
    const s = genieDock.get();
    expect(drawsOn(s, OTHER)).toBe(true);
    expect(drawsOn(s, "agent-genie")).toBe(true);
    expect(drawsOn(s, "ras-bands")).toBe(false);
    genieDock.stepChanged("ras-bands");
    genieDock.stepChanged(OTHER);
    expect(drawsOn(genieDock.get(), OTHER)).toBe(false);
    expect(genieDock.get().answer).toBe(WELLS);
    genieDock.stepChanged("agent-genie");
    expect(drawsOn(genieDock.get(), "agent-genie")).toBe(true);
    expect(answerStore.get()).not.toBeNull();
  });
});

describe("Clear", () => {
  test("empties the question, the answer, its SQL and the thread, and keeps the earlier answers", async () => {
    genieDock.stepChanged("agent-genie");
    await genieDock.ask(all[6].text, { all, stepId: "agent-genie", ask: (async () => WELLS) as never });
    genieDock.setScope("all");
    expect(notesFor(GENIE_NOTES).length).toBeGreaterThan(0);
    genieDock.clear();
    const s = genieDock.get();
    expect(s).toMatchObject({ phase: "idle", question: null, answer: null, sorted: null, draft: null, conversationId: null, opener: null, error: null, askedOn: null, shownOn: null });
    expect(s.history).toHaveLength(1);
    expect(s.scope).toBe("all");
    expect(answerStore.get()).toBeNull();
    expect(notesFor(GENIE_NOTES)).toEqual([]);
  });

  test("on the Agent step it resets the map to how the step opens; on another map it leaves that map alone", async () => {
    genieDock.stepChanged("agent-genie");
    await genieDock.ask(all[6].text, { all, stepId: "agent-genie", ask: (async () => WELLS) as never });
    const n = mapReset.get().n;
    genieDock.clear();
    expect(mapReset.get().n).toBe(n + 1);
    expect(mapReset.get().camera).toBe(true);

    await genieDock.ask(all[6].text, { all, stepId: "agent-genie", ask: (async () => WELLS) as never });
    genieDock.stepChanged(OTHER);
    const m = mapReset.get().n;
    genieDock.clear();
    expect(mapReset.get().n).toBe(m);
    expect(answerStore.get()).toBeNull();
  });

  test("a question still out is dropped: its answer, when it comes, is kept nowhere", async () => {
    genieDock.stepChanged("agent-genie");
    const l = later();
    const done = genieDock.ask(all[6].text, { all, stepId: "agent-genie", ask: l.ask as never });
    genieDock.clear();
    expect(genieDock.get().phase).toBe("idle");
    l.answer();
    await done;
    expect(genieDock.get()).toMatchObject({ phase: "idle", answer: null });
    expect(genieDock.get().history).toEqual([]);
    expect(answerStore.get()).toBeNull();
    // and the next question can be asked
    await genieDock.ask(all[0].text, { all, stepId: "agent-genie", ask: (async () => WELLS) as never });
    expect(genieDock.get().phase).toBe("done");
  });

  test("an earlier answer recalled after Clear is shown again, on the step it is recalled on", async () => {
    genieDock.stepChanged("agent-genie");
    await genieDock.ask(all[6].text, { all, stepId: "agent-genie", ask: (async () => WELLS) as never });
    genieDock.clear();
    genieDock.stepChanged(OTHER);
    genieDock.recall(0);
    expect(genieDock.get().phase).toBe("done");
    expect(drawsOn(genieDock.get(), OTHER)).toBe(true);
    expect(answerStore.get()).not.toBeNull();
  });
});

describe("pillState", () => {
  const s = (phase: "idle" | "asking" | "done" | "error", shownOn: string | null = "agent-genie") => ({ phase, shownOn });
  test("a question out counts the seconds, on any map", () => {
    expect(pillState(s("asking"), OTHER, 42_000)).toMatchObject({ kind: "asking", text: "Genie is answering · 42 s", away: true });
    expect(pillState(s("asking"), "agent-genie", 5_000)).toMatchObject({ kind: "asking", text: "Genie is answering · 5 s", away: false });
    expect(pillState(s("asking"), OTHER, 65_000)!.text).toBe("Genie is answering · 1 min 5 s");
  });
  test("an answer ready is said on a map that does not draw it, and goes back to the Agent step", () => {
    expect(pillState(s("done"), OTHER, 0)).toMatchObject({ kind: "ready", text: "Answer ready · back to Agent", away: true });
    expect(pillState(s("error"), OTHER, 0)).toMatchObject({ kind: "failed", text: "Genie could not answer · back to Agent" });
  });
  test("the map that draws the answer, and a conversation with none, ask as usual", () => {
    expect(pillState(s("done"), "agent-genie", 0)).toBeNull();
    expect(pillState(s("done", OTHER), OTHER, 0)).toBeNull();
    expect(pillState(s("idle"), OTHER, 0)).toBeNull();
  });
});

describe("the pill", () => {
  let root: Root;
  let container: HTMLElement;
  beforeEach(() => {
    container = document.createElement("div");
    document.body.appendChild(container);
    root = createRoot(container);
    vi.useFakeTimers({ toFake: ["Date", "setInterval", "clearInterval", "setTimeout", "clearTimeout"] });
  });
  afterEach(() => {
    vi.useRealTimers();
    act(() => root.unmount());
    container.remove();
  });
  const ctx = (): StrataContext => ({ queries: { run: async () => ({ rows: [], source: "live" }) } as QueryClient, guard: { requestId: 1 }, tileSource: "volume", gauges: { frame: EMPTY_FRAME, error: null, source: null } });
  const mount = (node: ReactNode) => act(() => root.render(<ScaleCtx.Provider value={EMPTY_SCALE}><StrataCtx.Provider value={ctx()}>{node}</StrataCtx.Provider></ScaleCtx.Provider>));
  const pill = () => container.querySelector<HTMLButtonElement>("button.genie-pill")!;

  test("counts the wait on another map, says the answer is ready, and a click goes to the Agent step", async () => {
    genieDock.stepChanged("agent-genie");
    const l = later();
    const done = genieDock.ask(all[6].text, { all, stepId: "agent-genie", ask: l.ask as never });
    genieDock.stepChanged(OTHER);
    const go = vi.fn();
    mount(<GenieDock stepId={OTHER} request={5} title="T" visible onGoAgent={go} />);
    expect(pill().textContent).toBe("Genie is answering · 0 s");
    expect(pill().getAttribute("data-pill")).toBe("asking");
    await act(async () => void vi.advanceTimersByTime(42_000));
    expect(pill().textContent).toBe("Genie is answering · 42 s");
    l.answer();
    await act(async () => void (await done));
    expect(pill().textContent).toBe("Answer ready · back to Agent");
    expect(pill().getAttribute("data-pill")).toBe("ready");
    await act(async () => pill().click());
    expect(go).toHaveBeenCalledTimes(1);
    // the dock did not open on the other map
    expect(container.querySelector(".genie-dock")!.getAttribute("data-state")).toBe("min");
  });

  test("has the Clear button once there is something to clear, and Clear puts the pill back to asking", async () => {
    mount(<GenieDock stepId={OTHER} request={5} title="T" visible />);
    expect(container.querySelector(".genie-pill-clear")).toBeNull();
    await act(async () => void genieDock.ask(all[6].text, { all, stepId: "agent-genie", ask: (async () => WELLS) as never }));
    const clear = container.querySelector<HTMLButtonElement>(".genie-pill-clear")!;
    expect(clear.textContent).toBe("Clear");
    expect(clear.getAttribute("data-tip")).toMatch(/^Clear\n/);
    await act(async () => clear.click());
    expect(container.querySelector(".genie-pill-clear")).toBeNull();
    expect(pill().textContent).toContain("Ask Genie Agent about this map…");
  });

  test("the open dock has Clear in its header, and it empties the conversation", async () => {
    genieDock.stepChanged("agent-genie");
    await genieDock.ask(all[6].text, { all, stepId: "agent-genie", ask: (async () => WELLS) as never });
    mount(<GenieDock stepId="agent-genie" request={7} title="T" visible />);
    expect(container.querySelector(".genie-dock")!.getAttribute("data-state")).toBe("open");
    const clear = container.querySelector<HTMLButtonElement>(".genie-head .genie-clear")!;
    expect(clear.getAttribute("aria-label")).toMatch(/^Clear/);
    await act(async () => clear.click());
    expect(genieDock.get().phase).toBe("idle");
    expect(container.querySelector(".genie-head .genie-clear")).toBeNull();
    expect(container.querySelector(".agent")!.getAttribute("data-state")).toBe("idle");
  });
});
