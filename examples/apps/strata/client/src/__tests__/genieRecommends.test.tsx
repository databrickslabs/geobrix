// @vitest-environment jsdom
// Genie recommends in the dock: the questions the pre-show checked, shown at once with the time each took; fresh ideas asked now; and the curated Suggestions as the stand-in.
import { act, type ReactNode } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { GenieDock } from "../agent/GenieDock";
import { genieDock, resetAgent } from "../agent/genieDockStore";
import { vettedMeta } from "../agent/Ideas";
import { fetchRecommends, forgetRecommends, noRecommends, prefetchRecommends, recommendPrompt, type Recommends } from "../agent/recommends";
import { StrataCtx, type StrataContext } from "../context";
import { EMPTY_FRAME } from "../map/liveGauges";
import type { QueryClient } from "../queries/client";
import type { GenieAnswer } from "../queries/genie";
import { ScaleCtx } from "../scale/context";
import { EMPTY_SCALE } from "../scale/model";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const SET: Recommends = {
  step: "reg-zoom",
  generatedAt: "2026-12-16T10:00:00Z",
  prompt: "This map shows Wells over a pad. Suggest three specific questions, naming places or numbers, each answerable with one query.",
  titles: ["Wells"],
  area: "a pad",
  vetted: [
    { question: "Which watersheds have a falling gauge?", seconds: 18.5, rows: 4, draws: true, role: "huc12" },
    { question: "Which owners hold the most wells?", seconds: 22.4, rows: 21, draws: false, role: null },
  ],
};

let root: Root;
let container: HTMLElement;
let served: Record<string, Recommends>;
beforeEach(() => {
  container = document.createElement("div");
  document.body.appendChild(container);
  root = createRoot(container);
  resetAgent();
  forgetRecommends();
  served = { "reg-zoom": SET };
  vi.stubGlobal(
    "fetch",
    vi.fn(async (url: string) => {
      const step = new URL(url, "http://x").searchParams.get("step") ?? "";
      return new Response(JSON.stringify(served[step] ?? noRecommends(step)));
    }),
  );
});
afterEach(() => {
  act(() => root.unmount());
  container.remove();
  resetAgent();
  vi.unstubAllGlobals();
  vi.useRealTimers();
});
const flush = async () => act(async () => void (await new Promise((r) => setTimeout(r, 0))));
const click = async (el: Element | null | undefined) => {
  await act(async () => (el as HTMLElement).click());
  await flush();
};
const ctx = (): StrataContext => ({ queries: { run: async (key: string) => ({ rows: key === "gauges_latest_dots" ? [{ gauge_id: "g1" }] : [], source: "live" }) } as QueryClient, guard: { requestId: 1 }, tileSource: "volume", gauges: { frame: EMPTY_FRAME, error: null, source: null } });
const mount = async (node: ReactNode) => {
  await act(async () => root.render(<ScaleCtx.Provider value={EMPTY_SCALE}><StrataCtx.Provider value={ctx()}>{node}</StrataCtx.Provider></ScaleCtx.Provider>));
  await flush();
};
const OK: GenieAnswer = { conversationId: "c1", sql: "SELECT 1", text: "ok", columns: ["a"], rows: [["1"]] };
const btn = () => container.querySelector<HTMLButtonElement>('button[data-ideas-btn="genie"]')!;
const panel = () => container.querySelector<HTMLElement>('[data-ideas="genie"]');
const recommended = () => [...container.querySelectorAll<HTMLButtonElement>("button[data-recommended]")];
const freshBtn = () => container.querySelector<HTMLButtonElement>("button[data-fresh]")!;
const freshIdeas = () => [...container.querySelectorAll<HTMLButtonElement>("button[data-fresh-idea]")];

describe("the pieces", () => {
  test("the prompt is the pre-show's: the layers of the map, the area and the ask, and never the word near", () => {
    expect(recommendPrompt(["Wells", "Pipelines", "New ground"], "a well pad")).toBe("This map shows Wells, Pipelines and New ground over a well pad. Suggest three specific questions, naming places or numbers, each answerable with one query.");
    // a map about a lease asks Genie to use the app's names for the leases and the screening area
    expect(recommendPrompt(["Wells"], "Lease A")).toBe("This map shows Wells over Lease A. Suggest three specific questions, naming places or numbers, each answerable with one query. Use these names where they apply: Lease A, Lease B and the Loving and Ward screening area.");
    expect(recommendPrompt(["Wells"])).toContain("over the Permian Basin.");
    expect(recommendPrompt(["Wells"])).not.toMatch(/\bnear\b/i);
  });

  test("a vetted question says how long Genie took, its rows, and whether they draw", () => {
    expect(vettedMeta({ seconds: 18.5, rows: 4, draws: true })).toBe("18 s · 4 rows · draws on the map");
    expect(vettedMeta({ seconds: 22.4, rows: 1, draws: false })).toBe("22 s · 1 row");
    expect(vettedMeta({ seconds: 70, rows: 1044, draws: false })).toBe("1 min 10 s · 1,044 rows");
  });

  test("the set of a step is read once, whole entries only, at most three", async () => {
    const f = vi.fn(async () => new Response(JSON.stringify({ ...SET, vetted: [...SET.vetted, { question: "c", seconds: 1, rows: 1, draws: false }, { question: "d", seconds: 1, rows: 1, draws: false }, { question: "bad" }] })));
    const got = await fetchRecommends("reg-zoom", f as unknown as typeof fetch);
    expect(got.vetted.map((v) => v.question)).toEqual(["Which watersheds have a falling gauge?", "Which owners hold the most wells?", "c"]);
    expect((f.mock.calls[0] as unknown[])[0]).toBe("/api/genie/recommends?step=reg-zoom");
    expect((await fetchRecommends("x", (async () => new Response("{}", { status: 500 })) as typeof fetch)).vetted).toEqual([]);
    expect((await fetchRecommends("x", (async () => Promise.reject(new Error("down"))) as typeof fetch)).vetted).toEqual([]);
    await prefetchRecommends("reg-zoom");
    await prefetchRecommends("reg-zoom");
    expect((fetch as unknown as ReturnType<typeof vi.fn>).mock.calls.length).toBe(1);
  });
});

describe("the vetted questions", () => {
  test("the control opens a list labelled for the map, with each question and the time it took, at once", async () => {
    await mount(<GenieDock stepId="reg-zoom" request={1} title="T" visible layers={["surface", "roads", "wells"]} />);
    await click(container.querySelector("button.genie-pill"));
    expect(btn().textContent).toContain("Genie recommends");
    await click(btn());
    expect(panel()!.querySelector(".agent-ideas-head")!.textContent).toBe("Recommended by Genie Agent for this map");
    expect(recommended().map((b) => b.querySelector(".agent-idea-question")!.textContent)).toEqual(["Which watersheds have a falling gauge?", "Which owners hold the most wells?"]);
    expect(recommended().map((b) => b.querySelector(".agent-idea-meta")!.textContent)).toEqual(["18 s · 4 rows · draws on the map", "22 s · 21 rows"]);
    expect(panel()!.querySelector("[data-fallback]")).toBeNull();
  });

  test("asking one runs the normal ask flow with its words, and closes the list", async () => {
    const ask = vi.fn(async () => OK);
    await mount(<GenieDock stepId="reg-zoom" request={1} title="T" visible layers={["wells"]} ask={ask} />);
    await click(container.querySelector("button.genie-pill"));
    await click(btn());
    await click(recommended()[0]);
    expect((ask.mock.calls[0] as unknown[])[0]).toBe("Which watersheds have a falling gauge?");
    expect(panel()).toBeNull();
    expect(genieDock.get().answer).not.toBeNull();
  });
});

describe("fresh ideas", () => {
  test("ask Genie live with the pre-show's words, count the wait, and show the questions it suggests marked not checked yet", async () => {
    vi.useFakeTimers({ toFake: ["setInterval", "clearInterval", "Date"] });
    let finish: (a: GenieAnswer) => void = () => undefined;
    const ask = vi.fn((_q: string) => new Promise<GenieAnswer>((r) => (finish = r)));
    await mount(<GenieDock stepId="reg-zoom" request={1} title="T" visible layers={["wells"]} ask={ask as never} />);
    await click(container.querySelector("button.genie-pill"));
    await click(btn());
    await click(freshBtn());
    expect(ask).toHaveBeenCalledTimes(1);
    expect(ask.mock.calls[0][0]).toBe(SET.prompt);
    const wait = () => container.querySelector("[data-fresh-wait]")?.textContent;
    expect(wait()).toBe("Genie is thinking… 0 s");
    await act(async () => void vi.advanceTimersByTime(3000));
    expect(wait()).toBe("Genie is thinking… 3 s");
    await act(async () => void vi.advanceTimersByTime(4000));
    expect(wait()).toBe("Genie is thinking… 7 s");
    expect(freshBtn().disabled).toBe(true);
    await act(async () => finish({ text: "I can only fetch data", columns: [], rows: [], suggestedQuestions: ["How many wells are on BLM land?", "Which operator has the most wells?", "How many wells are there?"] }));
    expect(wait()).toBeUndefined();
    expect(freshIdeas().map((b) => b.querySelector(".agent-idea-question")!.textContent)).toEqual(["How many wells are on BLM land?", "Which operator has the most wells?", "How many wells are there?"]);
    expect(freshIdeas().every((b) => b.querySelector(".agent-idea-unchecked")!.textContent === "not checked yet")).toBe(true);
    expect(recommended()).toHaveLength(2);
    // A fresh ask is not a question of the conversation: the answer, the draft and the history are as they were.
    expect(genieDock.get().answer).toBeNull();
    expect(genieDock.get().history).toEqual([]);
  });

  test("a fresh idea is asked like any question", async () => {
    const ask = vi.fn(async (q: string) => (q.startsWith("This map shows") ? ({ text: "no", columns: [], rows: [], suggestedQuestions: ["How many wells are on BLM land?"] } as GenieAnswer) : OK));
    await mount(<GenieDock stepId="reg-zoom" request={1} title="T" visible layers={["wells"]} ask={ask as never} />);
    await click(container.querySelector("button.genie-pill"));
    await click(btn());
    await click(freshBtn());
    await click(freshIdeas()[0]);
    expect(ask.mock.calls.map((c) => (c as unknown[])[0])).toEqual([SET.prompt, "How many wells are on BLM land?"]);
    expect(genieDock.get().question).toBe("How many wells are on BLM land?");
  });

  test("a step with no vetted set asks with the legend's titles of the map", async () => {
    const ask = vi.fn(async () => ({ text: "no", columns: [], rows: [], suggestedQuestions: [] }) as GenieAnswer);
    await mount(<GenieDock stepId="other" request={1} title="T" visible layers={["surface", "wells", "answer"]} ask={ask as never} />);
    await click(container.querySelector("button.genie-pill"));
    await click(btn());
    await click(freshBtn());
    expect((ask.mock.calls[0] as unknown[])[0]).toBe(
      "This map shows Public and trust land and Wells over the Permian Basin. Suggest three specific questions, naming places or numbers, each answerable with one query. Every question must be about wells and public land. Don't suggest these, the app already asks them: Trust land against federal; Ten highest wells. Prefer answers listing mappable places, like \"list the wells with their locations\".",
    );
  });

  test("a failed ask for ideas says so and leaves the list as it was", async () => {
    const ask = vi.fn(async () => Promise.reject(new Error("down")));
    await mount(<GenieDock stepId="reg-zoom" request={1} title="T" visible layers={["wells"]} ask={ask as never} />);
    await click(container.querySelector("button.genie-pill"));
    await click(btn());
    await click(freshBtn());
    expect(panel()!.textContent).toContain("Genie could not suggest questions now.");
    expect(recommended()).toHaveLength(2);
    expect(freshBtn().disabled).toBe(false);
  });
});

describe("with nothing to recommend", () => {
  test("a step nobody vetted falls back to the curated Suggestions, under a line that says why", async () => {
    await mount(<GenieDock stepId="other" request={1} title="T" visible layers={["wells", "pipelines"]} />);
    await click(container.querySelector("button.genie-pill"));
    await click(btn());
    const fb = panel()!.querySelector("[data-fallback]")!;
    expect(fb.textContent).toContain("Genie has no checked questions for this map yet");
    expect(fb.querySelector(".agent-ideas-head")!.textContent).toMatch(/^For .*wells.* on this map$/);
    expect(fb.querySelectorAll("button[data-suggest]").length).toBeGreaterThanOrEqual(1);
    expect(recommended()).toHaveLength(0);
  });

  test("where no checked question fits the map, the line says so and the list offers Genie recommends and Fresh ideas", async () => {
    await mount(<GenieDock stepId="other" request={1} title="T" visible layers={["viewshed"]} />);
    await click(container.querySelector("button.genie-pill"));
    await click(container.querySelector('button[data-ideas-btn="suggest"]'));
    const p = container.querySelector('[data-ideas="suggest"]')!;
    expect(p.querySelector("[data-none-fit]")!.textContent).toBe("No checked question fits this map yet.");
    expect(p.querySelectorAll("button[data-suggest]")).toHaveLength(0);
    await click(p.querySelector("button[data-to-recommends]"));
    expect(panel()).not.toBeNull();
    expect(panel()!.textContent).toContain("No checked question fits this map yet.");
  });

  test("fresh ideas that come back empty leave the fallback; ones that come back with questions replace it", async () => {
    let suggested: string[] = [];
    const ask = vi.fn(async () => ({ text: "no", columns: [], rows: [], suggestedQuestions: suggested }) as GenieAnswer);
    await mount(<GenieDock stepId="other" request={1} title="T" visible layers={["wells"]} ask={ask as never} />);
    await click(container.querySelector("button.genie-pill"));
    await click(btn());
    await click(freshBtn());
    expect(panel()!.querySelector("[data-fallback]")).not.toBeNull();
    suggested = ["How many wells are on BLM land?"];
    await click(freshBtn());
    expect(panel()!.querySelector("[data-fallback]")).toBeNull();
    expect(freshIdeas()).toHaveLength(1);
  });

  test("while the set is still being read the list says so, and the fallback waits for the answer", async () => {
    vi.stubGlobal("fetch", vi.fn(() => new Promise<Response>(() => undefined)));
    forgetRecommends();
    await mount(<GenieDock stepId="slow" request={1} title="T" visible layers={["wells"]} />);
    await click(container.querySelector("button.genie-pill"));
    await click(btn());
    expect(panel()!.textContent).toContain("Reading the recommendations…");
    expect(panel()!.querySelector("[data-fallback]")).toBeNull();
  });
});
