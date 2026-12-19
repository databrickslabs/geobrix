// @vitest-environment jsdom
// While a question waits for Genie the Agent dock counts the seconds and says what Genie reports, so the presenter can narrate a slow answer;
// the clock is faked, so a 140 s answer takes no time.
import { act, type ReactNode } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { StrataCtx, type StrataContext } from "../context";
import { GenieConversation } from "../agent/GenieConversation";
import { resetAgent } from "../agent/genieDockStore";
import type { GenieAnswer } from "../queries/genie";
import type { QueryClient } from "../queries/client";
import { EMPTY_FRAME } from "../map/liveGauges";
import { ScaleCtx } from "../scale/context";
import { EMPTY_SCALE } from "../scale/model";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

let root: Root;
let container: HTMLElement;
beforeEach(() => {
  vi.useFakeTimers();
  container = document.createElement("div");
  document.body.appendChild(container);
  root = createRoot(container);
  resetAgent();
});
afterEach(() => {
  act(() => root.unmount());
  container.remove();
  vi.useRealTimers();
});
const ctx = (): StrataContext => ({ queries: { run: async (key: string) => ({ rows: key === "gauges_latest_dots" ? [{ gauge_id: "g1" }] : [], source: "live" }) } as QueryClient, guard: { requestId: 1 }, tileSource: "volume", gauges: { frame: EMPTY_FRAME, error: null, source: null } });
const mount = (node: ReactNode) => act(() => root.render(<ScaleCtx.Provider value={EMPTY_SCALE}><StrataCtx.Provider value={ctx()}>{node}</StrataCtx.Provider></ScaleCtx.Provider>));
const note = () => container.querySelector('p[role="status"]')?.textContent ?? null;
const tick = (ms: number) => act(async () => void (await vi.advanceTimersByTimeAsync(ms)));

test("the note counts the seconds from the question, says Genie's status when the stream gives one, and goes when the answer comes", async () => {
  let report: (s: string) => void = () => undefined;
  let finish: (a: GenieAnswer) => void = () => undefined;
  const ask = (_q: string, o?: { onStatus?: (s: string) => void }) =>
    new Promise<GenieAnswer>((resolve) => {
      report = (s) => o?.onStatus?.(s);
      finish = resolve;
    });
  mount(<GenieConversation stepId="agent-genie" ask={ask as never} />);
  expect(note()).toBeNull();
  await act(async () => (container.querySelector('button[data-question="q1"]') as HTMLElement).click());
  expect(note()).toBe("Sending the question… 0 s");
  await tick(3_000);
  expect(note()).toBe("Sending the question… 3 s");
  await act(async () => report("ASKING_AI"));
  await tick(39_000);
  expect(note()).toBe("Writing the SQL… 42 s");
  await act(async () => report("EXECUTING_QUERY"));
  await tick(98_000);
  // Well past the 120 s of the plugin's default: it keeps counting, and the answer that comes at 140 s is shown.
  expect(note()).toBe("Running the query… 140 s");
  await act(async () => finish({ sql: "SELECT 1", text: "ok", columns: ["a"], rows: [["1"]] }));
  expect(note()).toBeNull();
  expect(container.querySelectorAll("tbody tr")).toHaveLength(1);
  expect(container.querySelector(".engine-error")).toBeNull();
});

test("a question that ends in TIMEOUT says so, and the count stops", async () => {
  const ask = () => new Promise<GenieAnswer>((resolve) => setTimeout(() => resolve({ columns: [], rows: [], error: "TIMEOUT", errorCode: "TIMEOUT" }), 180_000));
  mount(<GenieConversation stepId="agent-genie" ask={ask as never} />);
  await act(async () => (container.querySelector('button[data-question="q1"]') as HTMLElement).click());
  await tick(179_000);
  expect(note()).toBe("Sending the question… 179 s");
  await tick(1_000);
  expect(note()).toBeNull();
  expect(container.querySelector(".engine-error")?.textContent).toBe("Genie did not answer in 3 min. Ask again, or press R for the recorded answer.");
});
