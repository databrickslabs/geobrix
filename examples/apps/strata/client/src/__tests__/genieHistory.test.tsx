// @vitest-environment jsdom
// The earlier questions: the dock keeps the last five, and a click shows that answer again, on the map, with no new question.
import { act, type ReactNode } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { GenieConversation } from "../agent/GenieConversation";
import { genieDock, resetAgent } from "../agent/genieDockStore";
import { StrataCtx, type StrataContext } from "../context";
import { explainers } from "../data";
import { answerStore } from "../map/answerStore";
import { EMPTY_FRAME } from "../map/liveGauges";
import type { QueryClient } from "../queries/client";
import type { GenieAnswer } from "../queries/genie";
import { ScaleCtx } from "../scale/context";
import { EMPTY_SCALE } from "../scale/model";
import { GENIE_NOTES, notesFor } from "../shell/liveNotes";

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
const ctx = (): StrataContext => ({ queries: { run: async () => ({ rows: [], source: "live" }) } as QueryClient, guard: { requestId: 1 }, tileSource: "volume", gauges: { frame: EMPTY_FRAME, error: null, source: null } });
const mount = (node: ReactNode) => act(() => root.render(<ScaleCtx.Provider value={EMPTY_SCALE}><StrataCtx.Provider value={ctx()}>{node}</StrataCtx.Provider></ScaleCtx.Provider>));
const all = explainers["agent-genie"].questions!;
const answerOf = (i: number): GenieAnswer => ({ sql: `SELECT ${i}`, text: `answer ${i}`, columns: ["well_id", "lon", "lat"], rows: [[`w${i}`, "-103.5", "32.1"]] });

test("a click on an earlier question shows its answer and its place again, with no Genie call", async () => {
  const ask = vi.fn(async (q: string) => answerOf(Number(q.slice(-1))));
  mount(<GenieConversation stepId="reg-zoom" ask={ask} />);
  for (const i of [1, 2]) await act(async () => genieDock.ask(`question ${i}`, { all, stepId: "reg-zoom", ask }));
  await flush();
  const earlier = [...container.querySelectorAll<HTMLButtonElement>("button.agent-earlier")];
  // the answer in view is not offered again; the one before it is
  expect(earlier.map((b) => b.textContent)).toEqual(["question 1"]);
  const before = answerStore.get()!.n;
  await act(async () => earlier[0].click());
  await flush();
  expect(ask).toHaveBeenCalledTimes(2);
  expect(container.querySelector(".agent-text")!.textContent).toBe("answer 1");
  expect(answerStore.get()!.n).toBe(before + 1);
  expect(answerStore.get()!.sorted).toBe(genieDock.get().history[1].sorted);
  expect(notesFor(GENIE_NOTES).map((n) => n.code)).toEqual(["SELECT 1"]);
  expect([...container.querySelectorAll("button.agent-earlier")].map((b) => b.textContent)).toEqual(["question 2"]);
});

test("after a Clear the answer in view is offered too, and a click puts it back on the map with no Genie call", async () => {
  const ask = vi.fn(async (q: string) => answerOf(Number(q.slice(-1))));
  mount(<GenieConversation stepId="reg-zoom" ask={ask} />);
  await act(async () => genieDock.ask("question 1", { all, stepId: "reg-zoom", ask }));
  await flush();
  expect(container.querySelectorAll("button.agent-earlier")).toHaveLength(0);
  const sorted = genieDock.get().sorted;
  await act(async () => answerStore.hide());
  await flush();
  const offered = [...container.querySelectorAll<HTMLButtonElement>("button.agent-earlier")];
  expect(offered.map((b) => b.textContent)).toEqual(["question 1"]);
  await act(async () => offered[0].click());
  await flush();
  expect(ask).toHaveBeenCalledTimes(1);
  expect(answerStore.get()!.sorted).toBe(sorted);
  expect(container.querySelectorAll("button.agent-earlier")).toHaveLength(0);
});

test("a chip's question is listed by its chip's label; nothing is offered while a question is out", async () => {
  let finish: (a: GenieAnswer) => void = () => undefined;
  const ask = vi.fn(() => new Promise<GenieAnswer>((r) => (finish = r)));
  mount(<GenieConversation stepId="reg-zoom" ask={async () => answerOf(7)} />);
  await act(async () => genieDock.ask(all[6].text, { all, stepId: "reg-zoom", ask: async () => answerOf(7) }));
  await act(async () => genieDock.ask("question 3", { all, stepId: "reg-zoom", ask: async () => answerOf(3) }));
  await flush();
  expect(container.querySelector("button.agent-earlier")!.textContent).toBe(all[6].label);
  // not awaited inside act: act would wait for the answer, and the dock would not render while the question is out
  let out: Promise<void> = Promise.resolve();
  await act(async () => void (out = genieDock.ask("question 4", { all, stepId: "reg-zoom", ask })));
  expect((container.querySelector("button.agent-earlier") as HTMLButtonElement).disabled).toBe(true);
  await act(async () => {
    finish(answerOf(4));
    await out;
  });
});

test("recall restores the question, hides the map's answer when the recalled one has no places, and leaves the history alone", async () => {
  const noPlaces: GenieAnswer = { sql: "SELECT 0", text: "answer 0", columns: ["n"], rows: [["3"]], conversationId: "c0" };
  await act(async () => genieDock.ask("question 0", { all, stepId: "reg-zoom", ask: async () => noPlaces }));
  await act(async () => genieDock.ask("question 2", { all, stepId: "reg-zoom", ask: async () => answerOf(2) }));
  const { history } = genieDock.get();
  expect(answerStore.get()).not.toBeNull();
  genieDock.recall(1);
  const s = genieDock.get();
  expect(s.phase).toBe("done");
  expect(s.draft).toBe("question 0");
  expect(s.answer).toBe(noPlaces);
  expect(s.sorted).toBeNull();
  expect(answerStore.get()).toBeNull();
  expect(notesFor(GENIE_NOTES).map((n) => n.code)).toEqual(["SELECT 0"]);
  expect(s.history).toBe(history);
  // the conversation is the recalled answer's own (question 0 has no chip, and its thread is c0)
  expect(s.conversationId).toBe("c0");
  expect(s.opener).toBeNull();
  genieDock.recall(9);
  expect(genieDock.get()).toBe(s);
});

test("a follow-up after recalling an older opener's answer continues that opener's conversation, not the latest one's", async () => {
  const q3 = all.find((q) => q.id === "q3")!;
  const q4 = all.find((q) => q.follows === "q3")!;
  const other = all.find((q) => q.id !== "q3" && !q.follows)!;
  const ask = vi.fn(async (_t: string, o?: { conversationId?: string }) => ({ ...answerOf(1), conversationId: o?.conversationId ?? (_t === q3.text ? "c-q3" : "c-other") }));
  await genieDock.ask(q3.text, { all, stepId: "reg-zoom", ask });
  await genieDock.ask(other.text, { all, stepId: "reg-zoom", ask });
  expect(genieDock.get().conversationId).toBe("c-other");
  genieDock.recall(1);
  expect(genieDock.get()).toMatchObject({ conversationId: "c-q3", opener: "q3" });
  await genieDock.ask(q4.text, { all, stepId: "reg-zoom", follows: "q3", ask });
  expect(ask.mock.calls.at(-1)![1]).toMatchObject({ conversationId: "c-q3" });
  // the follow-up is held in the same thread, so recalling it later keeps that thread
  expect(genieDock.get().history[0]).toMatchObject({ conversationId: "c-q3", opener: "q3" });
});
