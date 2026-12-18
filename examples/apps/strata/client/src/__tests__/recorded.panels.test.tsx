// @vitest-environment jsdom
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import type { Api, ReplayStatus } from "../api";
import { StrataCtx } from "../context";
import { EMPTY_FRAME } from "../map/liveGauges";
import { Engines } from "../panels/Engines";
import { NOT_SENT_TITLE } from "../panels/recordedGuard";
import { ReplayCard } from "../panels/Replay";
import { engineResults } from "../panels/results";
import { recording } from "../recording";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

let root: Root;
let container: HTMLElement;
beforeEach(() => {
  container = document.createElement("div");
  document.body.appendChild(container);
  root = createRoot(container);
  engineResults.reset();
});
afterEach(() => {
  act(() => root.unmount());
  container.remove();
  recording.setLive();
});
const flush = () => act(async () => void (await new Promise((r) => setTimeout(r, 0))));
const stopped: ReplayStatus = { running: false, starting: false, finished: false, sent: 0, total: 0, intervalMs: 300, startedAt: null, lastSentAt: null, error: null, file: null, available: true };

function api(over: Partial<Api["replay"] & Api["engines"] & Api["lakebase"]> = {}): Api {
  return {
    replay: { status: async () => stopped, start: vi.fn(async () => stopped), stop: async () => stopped },
    engines: { screen: async () => ({ rows: [], ms: 1 }), burst: vi.fn(async () => ({ p50: 1, p95: 2, qps: 3, errors: 0, requests: 3, users: 1, seconds: 1, elapsedMs: 1000 })) },
    lakebase: { save: vi.fn(async () => ({ id: 1 })), list: async () => [], postgis: async () => ({ count: 1, ms: 1 }) },
    ...over,
  } as unknown as Api;
}
const mount = (node: React.ReactNode) =>
  act(() =>
    root.render(
      <StrataCtx.Provider value={{ queries: { run: async () => ({ rows: [], source: "live" }) }, guard: { requestId: 1 }, tileSource: "volume", gauges: { frame: EMPTY_FRAME, error: null, source: null } }}>{node}</StrataCtx.Provider>,
    ),
  );
const buttonOf = (re: RegExp) => [...container.querySelectorAll("button")].find((b) => re.test(b.textContent ?? "")) as HTMLButtonElement;

test("in recorded mode with no recording to play, the buttons that change something are off, with the reason", async () => {
  recording.setRecorded(null);
  const a = api();
  mount(<ReplayCard api={a} />);
  await flush();
  expect(buttonOf(/Start the replay/).disabled).toBe(true);
  expect(buttonOf(/Start the replay/).title).toBe(NOT_SENT_TITLE);
  act(() => root.unmount());
  root = createRoot(container);
  mount(<Engines api={a} overMap={false} />);
  await flush();
  expect(buttonOf(/Start the burst/).disabled).toBe(true);
  expect(buttonOf(/Start the burst/).title).toBe(NOT_SENT_TITLE);
  expect(buttonOf(/Save the AOI/).title).toBe(NOT_SENT_TITLE);
  expect(buttonOf(/Save the AOI/).disabled).toBe(true);
  // the read-only report is not held back
  expect(buttonOf(/Run the report/).disabled).toBe(false);
});

test("with a recording to play, or live, they are on: the server answers from the recording or says it was not sent", async () => {
  for (const setup of [() => recording.setRecorded("e2e"), () => recording.setLive()]) {
    setup();
    mount(<ReplayCard api={api()} />);
    await flush();
    expect(buttonOf(/Start the replay/).disabled).toBe(false);
    expect(buttonOf(/Start the replay/).title).toBe("");
    act(() => root.unmount());
    root = createRoot(container);
  }
});
