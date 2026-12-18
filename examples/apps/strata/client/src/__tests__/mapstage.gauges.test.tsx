// @vitest-environment jsdom
import { act } from "react";
import { createRoot } from "react-dom/client";
import { expect, test } from "vitest";
import type { MapController } from "../map/controller";
import { EMPTY_FRAME, nextFrame, type GaugeFrame } from "../map/liveGauges";
import { MapStage } from "../map/MapStage";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

test("the map is handed each new frame of gauge dots, and told to clear them when there are none", async () => {
  const frames: (GaugeFrame | null)[] = [];
  const controller: MapController = { apply: () => undefined, setGauges: (f) => void frames.push(f), moveTo: () => undefined, resize: () => undefined, destroy: () => undefined };
  const factory = async () => controller;
  const loader = { load: async () => ({ ids: ["gauges"], tilesets: {}, wells: [] }) };
  const el = document.createElement("div");
  const root = createRoot(el);
  const f1 = nextFrame(EMPTY_FRAME, [{ gauge_id: "a", ts: 1, value: 1, trend: null, lon: 1, lat: 1 }], 0);
  const f2 = nextFrame(f1, [{ gauge_id: "a", ts: 2, value: 1, trend: null, lon: 1, lat: 1 }], 100);
  const draw = (gauges: GaugeFrame | null) =>
    root.render(<MapStage view={{ center: [0, 0], zoom: 5 }} layers={["gauges"]} tileSource="volume" requestId={1} loader={loader} gauges={gauges} visible dimmed={false} createController={factory} reducedMotion={() => true} />);
  await act(async () => draw(f1));
  await act(async () => draw(f2));
  await act(async () => draw(null));
  // The map arrives after the first frame and is given it at once.
  expect(frames).toEqual([f1, f2, null]);
  act(() => root.unmount());
});
