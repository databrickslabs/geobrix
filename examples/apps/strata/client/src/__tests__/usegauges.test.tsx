// @vitest-environment jsdom
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, expect, test } from "vitest";
import { gaugePolling, useGauges, type GaugeState } from "../map/useGauges";
import type { QueryClient, QueryResult } from "../queries/client";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

let root: Root;
let container: HTMLElement;
beforeEach(() => {
  container = document.createElement("div");
  document.body.appendChild(container);
  root = createRoot(container);
});
afterEach(() => {
  act(() => root.unmount());
  container.remove();
});

const row = (id: string, ts: number) => ({ gauge_id: id, ts: new Date(ts).toISOString(), value: 1, trend: "flat", lon: -103.6, lat: 31.9 });

test("the telemetry act reads the Zerobus table every 2 s over the history; another act that has the gauges added reads the history; the engine act reads nothing", () => {
  expect(gaugePolling("telemetry", ["gauges"])).toEqual({ live: { key: "latest_readings", ms: 2000 }, history: { key: "gauges_latest_dots", ms: 15_000 } });
  expect(gaugePolling("registration", ["surface", "gauges"])).toEqual({ history: { key: "gauges_latest_dots", ms: 15_000 } });
  expect(gaugePolling("raster", ["imagery", "gauges"])).toEqual({ history: { key: "gauges_latest_dots", ms: 15_000 } });
  // The engine act measures latency: nothing else may share a warehouse with it.
  expect(gaugePolling("engines", ["gauges"])).toBeNull();
  expect(gaugePolling("telemetry", ["surface"])).toBeNull();
  expect(gaugePolling("raster", [])).toBeNull();
});

test("a poll draws the dots, and the next poll pulses the gauge whose reading moved", async () => {
  const answers: QueryResult[] = [
    { rows: [row("a", 1000), row("b", 1000)], source: "live" },
    { rows: [row("a", 5000), row("b", 1000)], source: "live" },
  ];
  let n = 0;
  const client: QueryClient = { run: async () => answers[Math.min(n++, answers.length - 1)] };
  let state!: GaugeState;
  function Probe({ ms }: { ms: number | null }) {
    state = useGauges(client, ms === null ? null : { live: { key: "latest_readings", ms } });
    return null;
  }
  await act(async () => root.render(<Probe ms={20} />));
  await act(async () => new Promise((r) => setTimeout(r, 80)));
  expect(n).toBeGreaterThanOrEqual(2);
  expect(state.frame.points.map((p) => p.gauge_id)).toEqual(["a", "b"]);
  expect(state.frame.points.find((p) => p.gauge_id === "a")?.pulseAt).not.toBeNull();
  expect(state.frame.points.find((p) => p.gauge_id === "b")?.pulseAt).toBeNull();
  expect(state.source).toBe("live");
});

test("polling stops when the step does not want the dots, and the frame is kept", async () => {
  let n = 0;
  const client: QueryClient = { run: async () => ({ rows: [row("a", ++n * 1000)], source: "live" }) };
  let state!: GaugeState;
  function Probe({ ms }: { ms: number | null }) {
    state = useGauges(client, ms === null ? null : { live: { key: "latest_readings", ms } });
    return null;
  }
  await act(async () => root.render(<Probe ms={10} />));
  await act(async () => new Promise((r) => setTimeout(r, 50)));
  await act(async () => root.render(<Probe ms={null} />));
  const calls = n;
  await act(async () => new Promise((r) => setTimeout(r, 60)));
  expect(n).toBe(calls);
  expect(state.frame.points).toHaveLength(1);
});

test("a failed poll keeps the dots and says what went wrong", async () => {
  let n = 0;
  const client: QueryClient = {
    run: async () => {
      if (n++ === 0) return { rows: [row("a", 1000)], source: "live" };
      throw new Error("the warehouse is starting");
    },
  };
  let state!: GaugeState;
  function Probe() {
    state = useGauges(client, { live: { key: "latest_readings", ms: 10 } });
    return null;
  }
  await act(async () => root.render(<Probe />));
  await act(async () => new Promise((r) => setTimeout(r, 60)));
  expect(state.frame.points).toHaveLength(1);
  expect(state.error).toBe("the warehouse is starting");
});

test("the live readings lie over the history: a gauge with a reading shows it and keeps the trend, the others show their history", async () => {
  const history = [{ gauge_id: "a", ts: new Date(1000).toISOString(), value: 1, trend: "falling", lon: -103, lat: 31 }, { gauge_id: "b", ts: new Date(1000).toISOString(), value: 2, trend: "rising", lon: -104, lat: 32 }];
  const liveRows = [{ gauge_id: "a", ts: new Date(9000).toISOString(), value: 7, trend: null, lon: -103, lat: 31 }];
  const client: QueryClient = { run: async (key) => ({ rows: key === "gauges_latest_dots" ? history : liveRows, source: "live" }) };
  let state!: GaugeState;
  function Probe() {
    state = useGauges(client, { live: { key: "latest_readings", ms: 10 }, history: { key: "gauges_latest_dots", ms: 10 } });
    return null;
  }
  await act(async () => root.render(<Probe />));
  await act(async () => new Promise((r) => setTimeout(r, 80)));
  const by = Object.fromEntries(state.frame.points.map((p) => [p.gauge_id, p]));
  expect(Object.keys(by).sort()).toEqual(["a", "b"]);
  expect(by.a.value).toBe(7);
  expect(by.a.trend).toBe("falling");
  expect(by.b.value).toBe(2);
});

test("a failed trend query (gauges_latest missing or unreadable) leaves the dots visible and the trend empty", async () => {
  // The dots are telemetry_raw alone and carry no trend; the trend comes from the serving table, which is not there.
  const liveRows = [{ gauge_id: "a", ts: new Date(9000).toISOString(), value: 7, lon: -103, lat: 31 }, { gauge_id: "b", ts: new Date(9000).toISOString(), value: 2, lon: -104, lat: 32 }];
  const client: QueryClient = {
    run: async (key) => {
      if (key === "gauges_latest_dots") throw new Error("TABLE_OR_VIEW_NOT_FOUND: gauges_latest");
      return { rows: liveRows, source: "live" };
    },
  };
  let state!: GaugeState;
  function Probe() {
    state = useGauges(client, { live: { key: "latest_readings", ms: 10 }, history: { key: "gauges_latest_dots", ms: 10 } });
    return null;
  }
  await act(async () => root.render(<Probe />));
  await act(async () => new Promise((r) => setTimeout(r, 80)));
  expect(state.frame.points.map((p) => p.gauge_id).sort()).toEqual(["a", "b"]);
  expect(state.frame.points.map((p) => p.trend)).toEqual([null, null]);
  expect(state.frame.points.find((p) => p.gauge_id === "a")?.value).toBe(7);
});

test("the dots of the live query take their trend from the serving table when it answers", async () => {
  const liveRows = [{ gauge_id: "a", ts: new Date(9000).toISOString(), value: 7, lon: -103, lat: 31 }];
  const history = [{ gauge_id: "a", ts: new Date(1000).toISOString(), value: 1, trend: "rising", lon: -103, lat: 31 }];
  const client: QueryClient = { run: async (key) => ({ rows: key === "gauges_latest_dots" ? history : liveRows, source: "live" }) };
  let state!: GaugeState;
  function Probe() {
    state = useGauges(client, { live: { key: "latest_readings", ms: 10 }, history: { key: "gauges_latest_dots", ms: 10 } });
    return null;
  }
  await act(async () => root.render(<Probe />));
  await act(async () => new Promise((r) => setTimeout(r, 80)));
  expect(state.frame.points).toHaveLength(1);
  expect(state.frame.points[0]).toMatchObject({ value: 7, trend: "rising" });
});

test("with no live source the history is the dots, and a new source does not pulse its first answer", async () => {
  let n = 0;
  const client: QueryClient = { run: async () => ({ rows: [row("a", 1000 * ++n)], source: "live" }) };
  let state!: GaugeState;
  function Probe({ source }: { source: "hist" | "live" }) {
    state = useGauges(client, source === "hist" ? { history: { key: "gauges_latest_dots", ms: 1000 } } : { live: { key: "latest_readings", ms: 1000 } });
    return null;
  }
  await act(async () => root.render(<Probe source="hist" />));
  await act(async () => new Promise((r) => setTimeout(r, 30)));
  expect(state.frame.points).toHaveLength(1);
  await act(async () => root.render(<Probe source="live" />));
  await act(async () => new Promise((r) => setTimeout(r, 30)));
  // The reading changed, but the answer came from a new source: the dot is not lit.
  expect(state.frame.points[0].pulseAt).toBeNull();
});
