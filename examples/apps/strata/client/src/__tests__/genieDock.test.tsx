// @vitest-environment jsdom
// The Genie Agent's store: open or minimized by step, one conversation across the steps, the last five answers, and the map's one answer.
import { act } from "react";
import { createRoot } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { explainers } from "../data";
import { genieDock, HISTORY_MAX, isOpen, resetAgent } from "../agent/genieDockStore";
import { answerStore } from "../map/answerStore";
import { askGenie, type ConnectSse, type GenieAnswer } from "../queries/genie";
import { Drawer } from "../shell/Drawer";
import { GENIE_NOTES, notesFor } from "../shell/liveNotes";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const all = explainers["agent-genie"].questions!;
const WELLS: GenieAnswer = { sql: "SELECT 1", conversationId: "c-1", text: "ok", columns: ["well_id", "lon", "lat"], rows: [["w1", "-103.5", "32.1"]] };
const COUNTS: GenieAnswer = { sql: "SELECT 2", text: "ok", columns: ["owner", "wells"], rows: [["BLM", "1"]] };
const REFUSED = "Recorded mode: this question was not sent. Press R to go live.";
beforeEach(() => resetAgent());
afterEach(() => resetAgent());

describe("open or minimized", () => {
  test("minimized on every step but the Genie step, which opens it", () => {
    expect(isOpen(genieDock.get(), "reg-zoom", 3)).toBe(false);
    expect(isOpen(genieDock.get(), "agent-genie", 4)).toBe(true);
  });
  test("a presenter's open or minimize lasts until the next step change; the Genie step opens it again", () => {
    genieDock.setOpen(3, true);
    expect(isOpen(genieDock.get(), "reg-zoom", 3)).toBe(true);
    expect(isOpen(genieDock.get(), "ras-change", 4)).toBe(false);
    genieDock.setOpen(5, false);
    expect(isOpen(genieDock.get(), "agent-genie", 5)).toBe(false);
    expect(isOpen(genieDock.get(), "agent-genie", 6)).toBe(true);
  });
  test("/ opens it and asks for the box's focus once", () => {
    genieDock.focusAsk(9);
    expect(isOpen(genieDock.get(), "reg-zoom", 9)).toBe(true);
    expect(genieDock.get().wantFocus).toBe(true);
    genieDock.focusTaken();
    expect(genieDock.get().wantFocus).toBe(false);
  });
});

describe("the one conversation", () => {
  test("a question asked on one step is there on the next, with its answer on the map and its SQL for the drawer", async () => {
    const ask = vi.fn(async () => WELLS);
    await genieDock.ask(all[6].text, { all, stepId: "reg-zoom", ask });
    const s = genieDock.get();
    expect(s.phase).toBe("done");
    expect(s.draft).toBe(all[6].text);
    expect(s.conversationId).toBe("c-1");
    expect(s.opener).toBe(all[6].id);
    expect(s.history[0]).toMatchObject({ question: all[6].text, askedOn: { stepId: "reg-zoom" } });
    expect(answerStore.get()!.sorted).toBe(s.sorted);
    expect(notesFor(GENIE_NOTES).map((n) => n.code)).toEqual(["SELECT 1"]);
  });

  test("a question still out when the step changes lands on the map, and the step's default holds", async () => {
    let finish: (a: GenieAnswer) => void = () => undefined;
    const ask = vi.fn(() => new Promise<GenieAnswer>((r) => (finish = r)));
    genieDock.setOpen(3, true);
    const out = genieDock.ask("Which wells are near a pipeline?", { all, stepId: "reg-zoom", ask });
    expect(genieDock.get().phase).toBe("asking");
    // the presenter moves on: a new request, the dock back to its default there, and a second question is not sent while one is out
    expect(isOpen(genieDock.get(), "ras-change", 4)).toBe(false);
    await genieDock.ask("another", { all, stepId: "ras-change", ask });
    finish(WELLS);
    await out;
    expect(ask).toHaveBeenCalledTimes(1);
    expect(genieDock.get().phase).toBe("done");
    expect(answerStore.get()!.sorted.places!.placed).toBe(1);
  });

  test("a question the recording lacks is refused: the line says so, the map keeps its answer, the history is unchanged", async () => {
    await genieDock.ask(all[6].text, { all, stepId: "agent-genie", ask: async () => WELLS });
    const before = answerStore.get();
    await genieDock.ask("How many wells did each operator drill in 1987?", { all, stepId: "reg-zoom", ask: async () => Promise.reject(new Error(REFUSED)) });
    expect(genieDock.get()).toMatchObject({ phase: "error", error: REFUSED });
    expect(answerStore.get()).toBe(before);
    expect(genieDock.get().history).toHaveLength(1);
    expect(notesFor(GENIE_NOTES).map((n) => n.code)).toEqual(["SELECT 1"]);
  });

  test("an answer with no places takes the last one off the map: there is one answer on the map, and it is the dock's", async () => {
    await genieDock.ask(all[6].text, { all, stepId: "reg-zoom", ask: async () => WELLS });
    await genieDock.ask(all[5].text, { all, stepId: "reg-zoom", ask: async () => COUNTS });
    expect(answerStore.get()).toBeNull();
    expect(genieDock.get().sorted).toBeNull();
  });

  test("keeps the last five answers, newest first", async () => {
    for (let i = 0; i < HISTORY_MAX + 1; i++) await genieDock.ask(`q ${i}`, { all, stepId: "reg-zoom", ask: async () => WELLS });
    expect(genieDock.get().history.map((h) => h.question)).toEqual(["q 5", "q 4", "q 3", "q 2", "q 1"]);
  });

  test("the bounds of the view are kept with the answer, for asking again here later", async () => {
    await genieDock.ask("x", { all, stepId: "reg-zoom", bounds: [-104, 31, -103, 33], ask: async () => WELLS });
    expect(genieDock.get().history[0].askedOn).toEqual({ stepId: "reg-zoom", bounds: [-104, 31, -103, 33] });
  });
});

describe("the question as sent", () => {
  test("carries only its words unless a note on the map area is given; the note follows the question in the same message", async () => {
    const payloads: unknown[] = [];
    const connect: ConnectSse = async (o) => {
      payloads.push(o.payload);
      await o.onMessage({ id: "", data: JSON.stringify({ type: "message_result", message: { status: "COMPLETED", content: "ok" } }) });
    };
    await genieDock.ask("x", { all, stepId: "reg-zoom", ask: (q, o) => askGenie(q, { ...o, connect }) });
    expect(payloads).toEqual([{ content: "x" }]);
    await askGenie("y", { connect, note: "Answer for this map area only: POLYGON((0 0))." });
    expect(payloads[1]).toEqual({ content: "y\n\nAnswer for this map area only: POLYGON((0 0))." });
    await askGenie("z", { connect, conversationId: "c9", note: "n" });
    expect(payloads[2]).toEqual({ content: "z\n\nn", conversationId: "c9" });
  });

  test("the store hands the note to the ask, keeps the question as typed, and holds the answer for that area", async () => {
    const seen: unknown[] = [];
    await genieDock.ask("How many wells are there?", { all, stepId: "agent-genie", bounds: [-104, 31, -103, 32], note: "NOTE", ask: async (q, o) => (seen.push([q, o?.note]), WELLS) });
    expect(seen).toEqual([["How many wells are there?", "NOTE"]]);
    expect(genieDock.get().question).toBe("How many wells are there?");
    expect(genieDock.get().askedOn).toEqual({ stepId: "agent-genie", bounds: [-104, 31, -103, 32], here: true });
    expect(genieDock.get().history[0].askedOn).toEqual({ stepId: "agent-genie", bounds: [-104, 31, -103, 32], here: true });
    await genieDock.ask("again", { all, stepId: "agent-genie", bounds: [-104, 31, -103, 32], ask: async (q, o) => (seen.push([q, o?.note]), WELLS) });
    expect(seen[1]).toEqual(["again", undefined]);
    expect(genieDock.get().askedOn).toEqual({ stepId: "agent-genie", bounds: [-104, 31, -103, 32] });
  });

  test("the switch is on by default and the store keeps it across a recall", () => {
    expect(genieDock.get().scope).toBe("here");
    genieDock.setScope("all");
    expect(genieDock.get().scope).toBe("all");
    resetAgent();
    expect(genieDock.get().scope).toBe("here");
  });

  test("a fresh ask for ideas carries the note too", async () => {
    const seen: unknown[] = [];
    await genieDock.askFresh("agent-genie", "What should I ask?", async (q, o) => (seen.push([q, o?.note]), { columns: [], rows: [], suggestedQuestions: ["a?"] }), undefined, null, "NOTE");
    expect(seen).toEqual([["What should I ask?", "NOTE"]]);
  });
});

describe("the drawer", () => {
  test("shows the Genie SQL on a step with the map in view, and not on a diagram", async () => {
    await genieDock.ask("x", { all, stepId: "reg-zoom", ask: async () => WELLS });
    const el = document.createElement("div");
    document.body.appendChild(el);
    const root = createRoot(el);
    act(() => root.render(<Drawer open={false} onClose={() => undefined} step={{ id: "reg-zoom", kind: "map", title: "Zoom" }} sources={{}} />));
    expect(el.textContent).toContain("The SQL Genie wrote");
    act(() => root.render(<Drawer open={false} onClose={() => undefined} step={{ id: "reg-lods", kind: "architecture", title: "Levels" }} sources={{}} />));
    expect(el.textContent).not.toContain("The SQL Genie wrote");
    act(() => root.unmount());
    el.remove();
  });
});
