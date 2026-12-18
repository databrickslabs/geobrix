// @vitest-environment jsdom
// The questions the presenter can click to ask the agent: one list in content/explainers.yaml feeds the chips, the presenter's list and the checks.
import { readdirSync, readFileSync, statSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { act, type ReactNode } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { StrataCtx, type StrataContext } from "../context";
import { acts, explainers } from "../data";
import { stepLayers } from "../map/layers";
import { genieDock, resetAgent } from "../agent/genieDockStore";
import { chipQuestions, haveGauges, lacksGauges, NEEDS_GAUGES_TIP, questionOf, startQuestion, suggestQuestions } from "../agent/questions";
import { GenieConversation } from "../agent/GenieConversation";
import type { GenieAnswer } from "../queries/genie";
import { askGenie, type ConnectSse } from "../queries/genie";
import type { QueryClient } from "../queries/client";
import { EMPTY_FRAME } from "../map/liveGauges";
import { ScaleCtx } from "../scale/context";
import { buildScale, EMPTY_SCALE, hasScaleTier } from "../scale/model";
import { questionProblems } from "../shell/content";
import type { AgentQuestion } from "../shell/types";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const HERE = dirname(fileURLToPath(import.meta.url));
const QUESTIONS = explainers["agent-genie"].questions!;
const byId = (id: string) => QUESTIONS.find((q) => q.id === id)!;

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
});
const flush = async () => act(async () => void (await new Promise((r) => setTimeout(r, 0))));
const click = async (el: Element | null | undefined) => {
  await act(async () => (el as HTMLElement).click());
  await flush();
};
const chip = (id: string) => container.querySelector<HTMLButtonElement>(`button[data-question="${id}"]`);
const ctx = (): StrataContext => ({ queries: { run: async (key: string) => ({ rows: key === "gauges_latest_dots" ? [{ gauge_id: "g1" }] : [], source: "live" }) } as QueryClient, guard: { requestId: 1 }, tileSource: "volume", gauges: { frame: EMPTY_FRAME, error: null, source: null } });
/** A workspace with gauge readings (rows from the serving table of the gauges) or without. */
const withGauges = (rows: object[]): StrataContext => ({ ...ctx(), queries: { run: async (key: string) => ({ rows: key === "gauges_latest_dots" ? rows : [], source: "live" }) } as QueryClient });
function mount(node: ReactNode, scale = false, c: StrataContext = ctx()) {
  const model = scale ? buildScale([{ act: "engines,agent", asset_class: "scale", object: "scale_screening", kind: "table" }], [], []) : EMPTY_SCALE;
  act(() => root.render(<ScaleCtx.Provider value={model}><StrataCtx.Provider value={c}>{node}</StrataCtx.Provider></ScaleCtx.Provider>));
}
const answer = (conversationId?: string): GenieAnswer => ({ conversationId, sql: "SELECT 1", text: "ok", columns: ["a"], rows: [["1"]] });

describe("the list of questions", () => {
  test("is the twelve of the validation, in order, with the sixth as reworded", () => {
    expect(QUESTIONS.map((q) => q.id)).toEqual(["q1", "q2", "q3", "q4", "q5", "q6", "q7", "q8", "q9", "q10", "q11", "q12"]);
    expect(byId("q6").text).toBe("How many active wells sit on Texas University Lands or New Mexico State Trust land, and how does that compare with federal land?");
    expect(byId("q4").follows).toBe("q3");
    expect(byId("q12").tier).toBe("scale");
    expect(QUESTIONS.filter((q) => q.slow).map((q) => q.id)).toEqual(["q9", "q10"]);
  });

  test("passes the checks of the content loader, and a bad list is refused with the reason", () => {
    expect(questionProblems(QUESTIONS, "agent-genie")).toEqual([]);
    const q = (over: Partial<AgentQuestion>): AgentQuestion => ({ id: "a", label: "A", text: "t", shows: "s", typical: "1 s", ...over });
    expect(questionProblems([q({}), q({})], "k").join("|")).toMatch(/duplicate id/);
    expect(questionProblems([q({ follows: "zz" })], "k").join("|")).toMatch(/follows zz, which is not an earlier question/);
    expect(questionProblems([q({ label: "x".repeat(33) })], "k").join("|")).toMatch(/over 32 characters/);
    expect(questionProblems([q({ tier: "huge" as never })], "k").join("|")).toMatch(/tier is scale/);
    expect(questionProblems([q({}), q({ id: "b" })], "k").join("|")).toMatch(/same text/);
  });

  test("is typed in one place: no source file of the app carries a question's words", () => {
    const files: string[] = [];
    const walk = (dir: string) => {
      for (const n of readdirSync(dir)) {
        const p = join(dir, n);
        if (n === "__tests__" || n === "generated" || n === "node_modules") continue;
        if (statSync(p).isDirectory()) walk(p);
        else if (/\.(ts|tsx)$/.test(n)) files.push(p);
      }
    };
    walk(resolve(HERE, ".."));
    for (const f of files) {
      const text = readFileSync(f, "utf8");
      for (const q of QUESTIONS) expect(text.includes(q.text), `${f} has the words of ${q.id}`).toBe(false);
    }
  });

  test("the presenter's runbook lists each question's words, what it shows and its time", () => {
    const md = readFileSync(resolve(HERE, "../../../../../notebooks/strata/PRESENTER.md"), "utf8");
    const at = md.indexOf("## Questions for the Agent topic");
    expect(at, "the runbook has the list").toBeGreaterThan(0);
    const section = md.slice(at, md.indexOf("\n## ", at + 5) < 0 ? undefined : md.indexOf("\n## ", at + 5));
    for (const q of QUESTIONS) {
      expect(section, `${q.id} text`).toContain(q.text);
      expect(section, `${q.id} shows`).toContain(q.shows);
      expect(section, `${q.id} time`).toContain(q.typical);
    }
  });
});

describe("the starting question", () => {
  const NONE = withGauges([]);
  test("is Q1 where the workspace has gauge readings, the scale tier's chip where it has none but the tier is built, and q3's, a question of the static tables, otherwise", () => {
    const start = explainers["agent-genie"].start;
    expect(start).toEqual(["q1", "q12", "q3"]);
    // One source of truth: the box holds the text of the chip, whichever one the start picks.
    expect(startQuestion(QUESTIONS, start, true, true)).toBe(byId("q1").text);
    expect(startQuestion(QUESTIONS, start, false, true)).toBe(byId("q1").text);
    expect(startQuestion(QUESTIONS, start, true, false)).toBe(byId("q12").text);
    expect(startQuestion(QUESTIONS, start, true)).toBe(byId("q12").text);
    expect(startQuestion(QUESTIONS, start, false, false)).toBe(byId("q3").text);
    expect(startQuestion(QUESTIONS, start)).toBe(byId("q3").text);
    // Readings not known yet (null) count as there: the start is Q1 from the first paint, and only readings known to be absent fall back.
    expect(startQuestion(QUESTIONS, start, true, null)).toBe(byId("q1").text);
    expect(startQuestion(QUESTIONS, start, false, null)).toBe(byId("q1").text);
    expect(byId("q1").text).toBe("Draw a 2 km circle around the falling stream gauge with the lowest latest reading, and tell me how steep, how high and how disturbed the ground around it is.");
    expect(byId("q12").text).toBe("Across Loving and Ward counties, which lease-sized cells hit the most asset classes?");
    expect(startQuestion(QUESTIONS, "q3", true)).toBe(byId("q3").text);
    expect(startQuestion(QUESTIONS, ["q12"], false)).toBe("");
    expect(startQuestion(QUESTIONS, ["q1"], true, false)).toBe("");
    expect(startQuestion(QUESTIONS, undefined)).toBe("");
  });

  test("opens the panel with Q1 in the box where there are gauge readings", async () => {
    mount(<GenieConversation stepId="agent-genie" ask={async () => answer()} />, true);
    await flush();
    expect((container.querySelector("textarea") as HTMLTextAreaElement).value).toBe(byId("q1").text);
  });

  test("opens the panel with Q1 in the box while the readings are not known yet, on the first paint, and Ask asks it", async () => {
    const pending: StrataContext = { ...ctx(), queries: { run: () => new Promise(() => undefined) } as unknown as QueryClient };
    const ask = vi.fn(async (_q: string, _o?: unknown) => answer("c-9"));
    mount(<GenieConversation stepId="agent-genie" ask={ask as never} />, true, pending);
    // no flush: the first render, before any query has answered
    expect((container.querySelector("textarea") as HTMLTextAreaElement).value).toBe(byId("q1").text);
    await flush();
    expect((container.querySelector("textarea") as HTMLTextAreaElement).value).toBe(byId("q1").text);
    // the chip of a gauge question is not held off for readings not known yet, so Ask on Q1 goes out
    expect(chip("q1")!.disabled).toBe(false);
    await click([...container.querySelectorAll<HTMLButtonElement>(".agent-ask .btn-primary")].find((b) => b.textContent === "Ask"));
    expect(ask).toHaveBeenCalledTimes(1);
    expect(ask.mock.calls[0][0]).toBe(byId("q1").text);
  });

  test("opens the panel with q12 in the box with the scale tier and no readings, and with q3 without either", async () => {
    mount(<GenieConversation stepId="agent-genie" ask={async () => answer()} />, true, NONE);
    await flush();
    expect((container.querySelector("textarea") as HTMLTextAreaElement).value).toBe(byId("q12").text);
    act(() => root.unmount());
    root = createRoot(container);
    resetAgent();
    mount(<GenieConversation stepId="agent-genie" ask={async () => answer()} />, false, NONE);
    await flush();
    expect((container.querySelector("textarea") as HTMLTextAreaElement).value).toBe(byId("q3").text);
    expect(chip("q12")).toBeNull();
  });

  test("moves an untouched box to the better start when the readings and the scale tier are known a moment after the panel opens, and leaves a question the presenter chose", async () => {
    mount(<GenieConversation stepId="agent-genie" ask={async () => answer()} />, false, NONE);
    await flush();
    const box = () => container.querySelector("textarea") as HTMLTextAreaElement;
    expect(box().value).toBe(byId("q3").text);
    mount(<GenieConversation stepId="agent-genie" ask={async () => answer()} />, true, NONE);
    await flush();
    expect(box().value).toBe(byId("q12").text);
    mount(<GenieConversation stepId="agent-genie" ask={async () => answer()} />, true);
    await flush();
    expect(box().value).toBe(byId("q1").text);
    // asked: the box is the presenter's from now on
    await click(chip("q2"));
    mount(<GenieConversation stepId="agent-genie" ask={async () => answer()} />, false, NONE);
    mount(<GenieConversation stepId="agent-genie" ask={async () => answer()} />, true);
    await flush();
    expect(box().value).toBe(byId("q2").text);
  });

  test("never overwrites typed words when the readings arrive", async () => {
    mount(<GenieConversation stepId="agent-genie" ask={async () => answer()} />, true, NONE);
    await flush();
    act(() => genieDock.setDraft("my own words"));
    mount(<GenieConversation stepId="agent-genie" ask={async () => answer()} />, true);
    await flush();
    expect((container.querySelector("textarea") as HTMLTextAreaElement).value).toBe("my own words");
  });
});

describe("the starting question off the Genie step", () => {
  const steps = acts.flatMap((a) => a.steps);
  const stepOf = (id: string) => steps.find((s) => s.id === id)!;
  const layersOf = (id: string) => stepLayers(stepOf(id).layers ?? [], stepOf(id).lease || stepOf(id).aoi_switch ? "lease" : undefined, stepOf(id).view);
  const box = () => container.querySelector("textarea") as HTMLTextAreaElement;
  const mountStep = (id: string, scale = false) => mount(<GenieConversation stepId={id} layers={layersOf(id)} answers={stepOf(id).answers} ask={async () => answer()} />, scale);
  /** The first question of the list the Suggestions show for the step, as the dock builds it. */
  const topOf = (id: string, scale = false) => suggestQuestions(QUESTIONS, { layers: layersOf(id), restrict: true, answers: stepOf(id).answers, scale, gauges: true, opener: null, conversation: false, recorded: null, general: explainers["agent-genie"].general }).items[0]?.question;

  test("is the step's top Suggestion: q6 on Complex polygon, not the scale question", () => {
    mountStep("reg-complex", true);
    expect(topOf("reg-complex", true)!.id).toBe("q6");
    expect(box().value).toBe(byId("q6").text);
    expect(box().value).not.toBe(byId("q12").text);
  });

  test("is the first of the ranking on the telemetry replay too", () => {
    mountStep("tel-replay");
    expect(topOf("tel-replay")).toBeDefined();
    expect(box().value).toBe(topOf("tel-replay")!.text);
  });

  test("is empty, with its placeholder, where no question fits the map", () => {
    mount(<GenieConversation stepId="reg-nothing" layers={[]} answers={undefined} ask={async () => answer()} />, true);
    expect(box().value).toBe("");
    expect(box().placeholder).toBe("Ask about this map…");
  });

  test("on the Genie step stays Q1 with readings, q12 with the scale tier and none, and q3 without either", async () => {
    mount(<GenieConversation stepId="agent-genie" layers={layersOf("agent-genie")} ask={async () => answer()} />, true);
    await flush();
    expect(box().value).toBe(byId("q1").text);
    mount(<GenieConversation stepId="agent-genie" layers={layersOf("agent-genie")} ask={async () => answer()} />, true, withGauges([]));
    await flush();
    expect(box().value).toBe(byId("q12").text);
    mount(<GenieConversation stepId="agent-genie" layers={layersOf("agent-genie")} ask={async () => answer()} />, false, withGauges([]));
    await flush();
    expect(box().value).toBe(byId("q3").text);
  });

  test("follows the map while nobody has touched the box, and keeps what the presenter typed or asked through a step change", async () => {
    mountStep("reg-complex", true);
    expect(box().value).toBe(byId("q6").text);
    mountStep("tel-replay", true);
    expect(box().value).toBe(topOf("tel-replay", true)!.text);
    act(() => genieDock.setDraft("my own words"));
    mountStep("reg-complex", true);
    expect(box().value).toBe("my own words");
    // a question held in the conversation stays too
    await act(async () => genieDock.ask(byId("q2").text, { all: QUESTIONS, stepId: "reg-complex", ask: async () => answer() }));
    mountStep("tel-replay", true);
    expect(box().value).toBe(byId("q2").text);
  });
});

describe("the live gauges chips", () => {
  const GAUGE_IDS = ["q1", "q5", "q8"];

  test("the three questions that name a gauge are marked, and no other", () => {
    expect(QUESTIONS.filter((q) => q.needs === "gauges").map((q) => q.id)).toEqual(GAUGE_IDS);
    for (const q of QUESTIONS.filter((q) => q.needs !== "gauges")) expect(q.text, q.id).not.toMatch(/gauge/i);
    for (const id of GAUGE_IDS) expect(byId(id).text, id).toMatch(/gauge/i);
  });

  test("the rule: off only where the workspace is known to have no readings", () => {
    expect(lacksGauges(byId("q1"), false)).toBe(true);
    expect(lacksGauges(byId("q1"), true)).toBe(false);
    expect(lacksGauges(byId("q1"), null)).toBe(false);
    expect(lacksGauges(byId("q3"), false)).toBe(false);
    expect(haveGauges({ status: "ready", rows: [{}] })).toBe(true);
    expect(haveGauges({ status: "ready", rows: [] })).toBe(false);
    expect(haveGauges({ status: "loading", rows: [] })).toBeNull();
    expect(haveGauges({ status: "error", rows: [] })).toBeNull();
  });

  test("with no gauge readings the three chips are tagged, off, and say what to run; the others are on", async () => {
    mount(<GenieConversation stepId="agent-genie" ask={async () => answer()} />, false, withGauges([]));
    await flush();
    for (const id of GAUGE_IDS) {
      expect(chip(id)!.disabled, id).toBe(true);
      expect(chip(id)!.getAttribute("data-tip"), id).toContain(NEEDS_GAUGES_TIP);
      expect(chip(id)!.querySelector(".agent-q-live")?.textContent, id).toBe("live gauges");
      expect(chip(id)!.getAttribute("aria-label"), id).toContain("live gauges");
    }
    expect(NEEDS_GAUGES_TIP).toBe("Needs gauge readings: run the telemetry replay first");
    for (const id of ["q2", "q3", "q6", "q7", "q9", "q10", "q11"]) {
      expect(chip(id)!.disabled, id).toBe(false);
      expect(chip(id)!.querySelector(".agent-q-live"), id).toBeNull();
    }
  });

  test("with gauge readings the tagged chips are on, with the tag and no warning in the tip", async () => {
    mount(<GenieConversation stepId="agent-genie" ask={async () => answer()} />, false, withGauges([{ gauge_id: "g1" }]));
    await flush();
    for (const id of GAUGE_IDS) {
      expect(chip(id)!.disabled, id).toBe(false);
      expect(chip(id)!.querySelector(".agent-q-live")?.textContent, id).toBe("live gauges");
      expect(chip(id)!.getAttribute("data-tip"), id).not.toContain(NEEDS_GAUGES_TIP);
    }
  });

  test("a table the workspace has not built is no readings, and a failed read does not hold a chip off", async () => {
    const unavailable = { ...ctx(), queries: { run: async () => ({ rows: [], source: "live", unavailable: "gauges_latest is not built" }) } as QueryClient };
    mount(<GenieConversation stepId="agent-genie" ask={async () => answer()} />, false, unavailable);
    await flush();
    expect(chip("q8")!.disabled).toBe(true);
    const failing = { ...ctx(), queries: { run: async () => Promise.reject(new Error("boom")) } as QueryClient };
    mount(<GenieConversation stepId="agent-genie" ask={async () => answer()} />, false, failing);
    await flush();
    expect(chip("q8")!.disabled).toBe(false);
  });
});

describe("the chips", () => {
  test("one chip for each question the workspace can answer: the scale tier's waits for the scale tables", () => {
    expect(hasScaleTier(EMPTY_SCALE)).toBe(false);
    expect(chipQuestions(QUESTIONS, false).map((q) => q.id)).not.toContain("q12");
    expect(chipQuestions(QUESTIONS, true)).toHaveLength(12);
    mount(<GenieConversation stepId="agent-genie" ask={async () => answer()} />);
    expect(container.querySelectorAll("button[data-question]")).toHaveLength(11);
    expect(chip("q12")).toBeNull();
    mount(<GenieConversation stepId="agent-genie" ask={async () => answer()} />, true);
    expect(container.querySelectorAll("button[data-question]")).toHaveLength(12);
    expect(chip("q12")!.disabled).toBe(false);
  });

  test("the scale question is offered where the screening is built, with or without the statewide silver_scale_* tables, as the Genie space attaches it", () => {
    // Genie reads the screening (scale_screening, scale_screening_aoi, scale_screened) for this question and the silver_scale_* tables only as an extra
    const stat = (object: string) => ({ act: "engines,agent", asset_class: "scale", object, kind: "table" });
    expect(hasScaleTier(buildScale([stat("scale_screening")], [], []))).toBe(true);
    expect(hasScaleTier(buildScale([stat("scale_screening"), stat("scale_screening_aoi")], [], []))).toBe(true);
    expect(hasScaleTier(buildScale([stat("silver_scale_wells"), stat("silver_scale_pipelines"), stat("silver_scale_leases")], [], []))).toBe(false);
  });

  test("a chip is a button named by its label and its question, and the slow ones carry their time", () => {
    mount(<GenieConversation stepId="agent-genie" ask={async () => answer()} />, true);
    const q10 = chip("q10")!;
    expect(q10.tagName).toBe("BUTTON");
    // The name starts with the words on the chip, the time included, so a voice command that says what it reads works.
    // The tag the chip wears while This map area is on ("all data") is on the chip, so it is in the name too (WCAG 2.5.3, axe label-content-name-mismatch).
    expect(q10.getAttribute("aria-label")).toBe(`${byId("q10").label} · ~1.5 min all data: ${byId("q10").text}`);
    expect(chip("q1")!.getAttribute("aria-label")).toBe(`${byId("q1").label} live gauges all data: ${byId("q1").text}`);
    expect(chip("q2")!.getAttribute("aria-label")).toBe(`${byId("q2").label} all data: ${byId("q2").text}`);
    expect(q10.textContent).toContain("~1.5 min");
    expect(chip("q9")!.textContent).toContain("~55 s");
    // While the map-area switch is on (its default) a checked chip wears its "all data" tag.
    expect(chip("q1")!.textContent).toBe(`${byId("q1").label} live gauges all data`);
    expect(chip("q2")!.textContent).toBe(`${byId("q2").label} all data`);
    expect(container.querySelector('[role="group"]')?.getAttribute("aria-label")).toBe("Questions to ask the Genie Agent");
  });

  test("a click puts the question in the box and asks it, as a new conversation", async () => {
    const ask = vi.fn(async (_q: string, _o?: unknown) => answer("c-1"));
    mount(<GenieConversation stepId="agent-genie" ask={ask as never} />);
    await click(chip("q5"));
    expect((container.querySelector("textarea") as HTMLTextAreaElement).value).toBe(byId("q5").text);
    expect(ask).toHaveBeenCalledTimes(1);
    expect(ask.mock.calls[0][0]).toBe(byId("q5").text);
    expect(JSON.stringify(ask.mock.calls[0][1])).not.toContain("conversationId");
    expect(container.querySelectorAll("tbody tr")).toHaveLength(1);
  });

  test("the box stays editable, and the chips are off while a question is out", async () => {
    mount(<GenieConversation stepId="agent-genie" ask={(() => new Promise(() => undefined)) as never} />);
    await click(chip("q1"));
    expect([...container.querySelectorAll<HTMLButtonElement>("button[data-question]")].every((b) => b.disabled)).toBe(true);
    expect((container.querySelector("textarea") as HTMLTextAreaElement).disabled).toBe(false);
  });

  test("the follow-up is off until its question has been asked, then continues that conversation", async () => {
    const ask = vi.fn(async (_q: string, _o?: { conversationId?: string }) => answer("c-3"));
    mount(<GenieConversation stepId="agent-genie" ask={ask as never} />);
    expect(chip("q4")!.disabled).toBe(true);
    expect(chip("q4")!.getAttribute("data-tip")).toContain(`Ask "${byId("q3").label}" first`);
    await click(chip("q4"));
    expect(ask).not.toHaveBeenCalled();
    await click(chip("q3"));
    expect(chip("q4")!.disabled).toBe(false);
    await click(chip("q4"));
    expect(ask.mock.calls[1][0]).toBe(byId("q4").text);
    expect(ask.mock.calls[1][1]!.conversationId).toBe("c-3");
    // Another question opens a conversation of its own: the follow-up has nothing to continue.
    await click(chip("q8"));
    expect(ask.mock.calls[2][1]?.conversationId).toBeUndefined();
    expect(chip("q4")!.disabled).toBe(true);
  });

  test("the first question typed as the chip's words counts as that question", async () => {
    const ask = vi.fn(async (_q: string, _o?: unknown) => answer("c-9"));
    mount(<GenieConversation stepId="agent-genie" ask={ask as never} />);
    // The readings arrive and the box settles on its start (Q1) before the words are typed.
    await flush();
    const box = container.querySelector("textarea") as HTMLTextAreaElement;
    await act(async () => {
      const set = Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value")!.set!;
      set.call(box, byId("q3").text);
      box.dispatchEvent(new Event("input", { bubbles: true }));
    });
    expect(questionOf(QUESTIONS, byId("q3").text)!.id).toBe("q3");
    await click([...container.querySelectorAll("button")].find((b) => b.textContent === "Ask"));
    expect(chip("q4")!.disabled).toBe(false);
  });

  test("a question that fails leaves the follow-up off, and says why as any other does", async () => {
    mount(<GenieConversation stepId="agent-genie" ask={async () => Promise.reject(new Error("Recorded mode: this question was not sent. Press R to go live."))} />);
    await click(chip("q3"));
    expect(container.querySelector(".engine-error")?.textContent).toContain("Recorded mode: this question was not sent");
    expect(chip("q4")!.disabled).toBe(true);
  });
});

describe("the conversation of a follow-up", () => {
  const events = (id: string) => [
    { type: "message_start", conversationId: id, messageId: "m", spaceId: "s" },
    { type: "message_result", message: { status: "COMPLETED", content: "ok", attachments: [{ query: { query: "SELECT 1" } }] } },
  ];
  const connectOf = (id: string) => {
    const calls: Parameters<ConnectSse>[0][] = [];
    const connect: ConnectSse = async (o) => {
      calls.push(o);
      for (const e of events(id)) await o.onMessage({ id: "", data: JSON.stringify(e) });
    };
    return { connect, calls };
  };

  test("the answer names its conversation", async () => {
    expect((await askGenie("q", { connect: connectOf("c-7").connect })).conversationId).toBe("c-7");
  });

  test("a new question sends only its words, so its recording still matches; a follow-up adds the conversation", async () => {
    const a = connectOf("c-7");
    await askGenie("q", { connect: a.connect });
    expect(a.calls[0].payload).toEqual({ content: "q" });
    const b = connectOf("c-7");
    await askGenie("q2", { connect: b.connect, conversationId: "c-7" });
    expect(b.calls[0].payload).toEqual({ content: "q2", conversationId: "c-7" });
  });
});

describe("an answer that is not a table", () => {
  /** The stream of the plugin for a message, as `toMessageResponse` shapes it (suggested questions already a list; the error its text). */
  const streamOf = (message: Record<string, unknown>, extra: object[] = []): ConnectSse => async (o) => {
    const events = [
      { type: "message_start", conversationId: "c-1", messageId: "m-1", spaceId: "s-1" },
      { type: "status", status: "ASKING_AI" },
      { type: "message_result", message: { messageId: "m-1", conversationId: "c-1", spaceId: "s-1", content: "", ...message } },
      ...extra,
    ];
    for (const e of events) await o.onMessage({ id: "", data: JSON.stringify(e) });
  };
  const askWith = (connect: ConnectSse) => (q: string, o?: { onStatus?: (s: string) => void; conversationId?: string }) => askGenie(q, { ...o, connect });
  const result = () => container.querySelector(".agent-result")!.textContent;
  const toggleBtn = () => container.querySelector<HTMLButtonElement>("button.agent-view");
  const ask = () => click([...container.querySelectorAll("button")].find((b) => b.textContent === "Ask"));
  const SUGGESTED = ["Which wells were drilled after 2020?", "How many pads have no well within 100 m?"];

  test("only suggested questions: no table, the line says Genie wrote no query, the suggestions are chips that ask, and nothing goes on the map", async () => {
    const connect = streamOf({ status: "COMPLETED", attachments: [{ attachmentId: "a-1", suggestedQuestions: SUGGESTED }] });
    const asked: string[] = [];
    const ask_ = askWith(connect);
    mount(<GenieConversation stepId="agent-genie" ask={(q, o) => (asked.push(q), ask_(q, o))} />);
    await ask();
    expect(container.querySelector("table")).toBeNull();
    expect(result()).toContain("Genie did not write a query for this question.");
    expect(result()).not.toContain("No rows");
    expect(toggleBtn()).toBeNull();
    const chips = [...container.querySelectorAll<HTMLButtonElement>("button[data-suggested]")];
    expect(chips.map((c) => c.textContent)).toEqual(SUGGESTED);
    expect(chips.every((c) => c.classList.contains("chip") && c.classList.contains("agent-q"))).toBe(true);
    await click(chips[1]);
    expect(asked).toHaveLength(2);
    expect(asked[1]).toBe(SUGGESTED[1]);
    expect(container.querySelector<HTMLTextAreaElement>(".agent textarea")!.value).toBe(SUGGESTED[1]);
  });

  test("the API's own shape for suggested questions, { questions }, gives the same chips", async () => {
    const connect = streamOf({ status: "COMPLETED", attachments: [{ suggestedQuestions: { questions: SUGGESTED } }] });
    mount(<GenieConversation stepId="agent-genie" ask={askWith(connect)} />);
    await ask();
    expect([...container.querySelectorAll("button[data-suggested]")].map((c) => c.textContent)).toEqual(SUGGESTED);
  });

  test("text and no query: Genie's words are shown, in place of the table's line", async () => {
    const connect = streamOf({ status: "COMPLETED", attachments: [{ text: { content: "I can only answer questions about **wells**." } }] });
    mount(<GenieConversation stepId="agent-genie" ask={askWith(connect)} />);
    await ask();
    expect(result()).toContain("I can only answer questions about wells.");
    expect(result()).not.toContain("did not write a query");
    expect(container.querySelectorAll(".agent-text")).toHaveLength(1);
    expect(container.querySelector("button[data-suggested]")).toBeNull();
    expect(toggleBtn()).toBeNull();
  });

  test("no attachments at all says Genie wrote no query", async () => {
    mount(<GenieConversation stepId="agent-genie" ask={askWith(streamOf({ status: "COMPLETED", attachments: [] }))} />);
    await ask();
    expect(result()).toContain("Genie did not write a query for this question.");
    expect(toggleBtn()).toBeNull();
  });

  test("a message that FAILED names its code and tells the presenter what to do, with nothing of the error's text", async () => {
    const stack = "UNEXPECTED_REPLY_PROCESS_EXCEPTION: java.lang.NullPointerException at com.databricks.genie.Reply.process(Reply.scala:88) on https://adb-123.4.azuredatabricks.net";
    mount(<GenieConversation stepId="agent-genie" ask={askWith(streamOf({ status: "FAILED", error: stack }))} />);
    await ask();
    const alert = container.querySelector("[role=alert]")!.textContent!;
    expect(alert).toBe("Genie could not answer (UNEXPECTED_REPLY_PROCESS_EXCEPTION). Ask again, or try another question.");
    expect(container.textContent).not.toMatch(/azuredatabricks|NullPointer|Reply\.scala/);
    expect(result()).not.toContain("No rows");
    expect(toggleBtn()).toBeNull();
    expect(container.querySelector("table")).toBeNull();
  });

  test("a message that FAILED with the code alone shows that code; stepping away and back shows the same line", async () => {
    mount(<GenieConversation stepId="agent-genie" ask={askWith(streamOf({ status: "FAILED", error: "INTERNAL_ERROR" }))} />);
    await ask();
    const line = "Genie could not answer (INTERNAL_ERROR). Ask again, or try another question.";
    expect(container.querySelector("[role=alert]")!.textContent).toBe(line);
    act(() => root.render(<div />));
    mount(<GenieConversation stepId="agent-genie" ask={askWith(streamOf({ status: "FAILED", error: "INTERNAL_ERROR" }))} />);
    expect(container.querySelector("[role=alert]")!.textContent).toBe(line);
  });

  test("a query that returned no rows is still an empty answer: it has its table and says so", async () => {
    const connect = streamOf(
      { status: "COMPLETED", attachments: [{ attachmentId: "a-1", query: { query: "SELECT id FROM wells WHERE false", statementId: "st-1" } }, { text: { content: "No wells match." } }] },
      [{ type: "query_result", attachmentId: "a-1", statementId: "st-1", data: { manifest: { schema: { columns: [{ name: "id", type_name: "STRING" }] }, total_row_count: 0 }, result: {} } }],
    );
    mount(<GenieConversation stepId="agent-genie" ask={askWith(connect)} />);
    await ask();
    expect(container.querySelector("table")).not.toBeNull();
    expect(result()).toContain("No rows: nothing matches.");
    expect(result()).not.toContain("did not write a query");
    expect(container.querySelector("button[data-suggested]")).toBeNull();
  });
});
