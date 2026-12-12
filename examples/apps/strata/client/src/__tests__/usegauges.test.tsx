// @vitest-environment jsdom
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, expect, test } from "vitest";
import { gaugePollMs, useGauges, type GaugeState } from "../map/useGauges";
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

test("the dots are polled in the telemetry act every 2 s, slowly on the basin and agent steps, and not elsewhere", () => {
  expect(gaugePollMs("telemetry", ["gauges"])).toBe(2000);
  expect(gaugePollMs("hook", ["surface", "gauges"])).toBe(15_000);
  expect(gaugePollMs("agent", ["gauges"])).toBe(15_000);
  // The engine act measures latency: nothing else may share the warehouse with it.
  expect(gaugePollMs("engines", ["gauges"])).toBeNull();
  expect(gaugePollMs("telemetry", ["surface"])).toBeNull();
  expect(gaugePollMs("raster", [])).toBeNull();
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
    state = useGauges(client, ms);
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
    state = useGauges(client, ms);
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
    state = useGauges(client, 10);
    return null;
  }
  await act(async () => root.render(<Probe />));
  await act(async () => new Promise((r) => setTimeout(r, 60)));
  expect(state.frame.points).toHaveLength(1);
  expect(state.error).toBe("the warehouse is starting");
});
