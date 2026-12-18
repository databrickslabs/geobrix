// @vitest-environment jsdom
import { act, useMemo, useSyncExternalStore } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, test } from "vitest";
import type { MapController } from "../map/controller";
import type { LayerLoader } from "../map/loader";
import { MapStage } from "../map/MapStage";
import type { LayerState } from "../shared";
import { StepRunner } from "../shell/StepRunner";
import type { Act } from "../shell/types";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

import { LAYER_DEFS as LD_ALL } from "../map/layers";
const ALL_TILESETS = Object.fromEntries(Object.values(LD_ALL).flatMap((d) => (d.tileset ? [[d.tileset, { tileset: d.tileset }]] : []))) as never;
const acts: Act[] = [
  {
    id: "a1",
    title: "A",
    minutes: 1,
    steps: [
      { id: "s1", kind: "map", title: "one", view: { center: [-103.6, 31.9], zoom: 7 }, layers: ["surface"] },
      { id: "s2", kind: "map", title: "two", view: { center: [-103.55, 31.85], zoom: 15 }, layers: ["imagery", "hillshade"] },
      { id: "s3", kind: "architecture", title: "three", reveals: 2 },
    ],
  },
];

const state = (ids: string[]): LayerState => ({ ids, tilesets: ALL_TILESETS, wells: [] });

/** A loader whose every call waits for the test to settle it. */
function deferredLoader() {
  const calls: { ids: string[]; resolve: (s: LayerState) => void }[] = [];
  const loader: LayerLoader = {
    load: (ids) =>
      new Promise<LayerState>((resolve) => {
        calls.push({ ids, resolve });
      }),
  };
  return { loader, calls };
}

function fakeController() {
  const applied: LayerState[] = [];
  const moves: { zoom: number; jump: boolean }[] = [];
  const controller: MapController = {
    apply: (s) => void applied.push(s),
    moveTo: (v, jump) => void moves.push({ zoom: v.zoom, jump }),
    setGauges: () => undefined,
    resize: () => undefined,
    destroy: () => undefined,
  };
  return { controller, applied, moves };
}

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

/** The map stage wired to a real StepRunner the way App wires it. */
function Host({ runner, loader, controller, reduced = false }: { runner: StepRunner; loader: LayerLoader; controller: MapController; reduced?: boolean }) {
  const s = useSyncExternalStore(runner.onChange, () => runner.state);
  const factory = useMemo(() => async () => controller, [controller]);
  const { step } = runner.current();
  // The camera and the layers keep their last value across steps that have none.
  const held = useMemo(() => ({ view: acts[0].steps[0].view!, layers: [] as string[] }), []);
  if (step.view) held.view = step.view;
  if (step.layers) held.layers = step.layers;
  return (
    <MapStage
      view={held.view}
      layers={held.layers}
      tileSource="volume"
      requestId={s.requestId}
      loader={loader}
      visible
      dimmed={false}
      createController={factory}
      reducedMotion={() => reduced}
    />
  );
}

const flush = () => act(async () => { await Promise.resolve(); });
const stage = () => container.querySelector(".map-layer") as HTMLElement;

// The one mechanism: the load effect depends on the request id, so a new id runs its cleanup and the load before it
// can no longer apply. Removing `live = false` from that cleanup makes the first, second and third test fail.
describe("MapStage and a stale request", () => {
  test("a stale request's layers are not applied, whatever order the loads finish in", async () => {
    const runner = new StepRunner(acts);
    const { loader, calls } = deferredLoader();
    const { controller, applied } = fakeController();
    await act(async () => root.render(<Host runner={runner} loader={loader} controller={controller} />));
    await flush();
    expect(calls.map((c) => c.ids)).toEqual([["surface"]]);

    // The presenter steps on while step one's layers are still loading.
    await act(async () => runner.next());
    expect(calls.map((c) => c.ids)).toEqual([["surface"], ["imagery", "hillshade"]]);

    // The newer load finishes first, then the stale one.
    await act(async () => calls[1].resolve(state(["imagery", "hillshade"])));
    expect(stage().dataset.applied).toBe("imagery,hillshade");
    await act(async () => calls[0].resolve(state(["surface"])));
    expect(stage().dataset.applied).toBe("imagery,hillshade");
    expect(applied.map((s) => s.ids.join(","))).toEqual(["imagery,hillshade"]);
  });

  test("a stale load that finishes before the newer one is dropped, and the newer one lands", async () => {
    const runner = new StepRunner(acts);
    const { loader, calls } = deferredLoader();
    const { controller, applied } = fakeController();
    await act(async () => root.render(<Host runner={runner} loader={loader} controller={controller} />));
    await flush();
    await act(async () => runner.next());

    await act(async () => calls[0].resolve(state(["surface"])));
    expect(stage().dataset.applied).toBe("");
    expect(applied).toHaveLength(0);
    await act(async () => calls[1].resolve(state(["imagery", "hillshade"])));
    expect(stage().dataset.applied).toBe("imagery,hillshade");
    expect(applied.map((s) => s.ids.join(","))).toEqual(["imagery,hillshade"]);
  });

  test("a new request for the same layers: the older load is dropped, the newer one applies", async () => {
    const runner = new StepRunner(acts);
    const { loader, calls } = deferredLoader();
    const { controller } = fakeController();
    runner.goto("a1", 2); // the architecture step holds the map's last layers (none yet), so go via step 1 first
    runner.goto("a1", 1);
    await act(async () => root.render(<Host runner={runner} loader={loader} controller={controller} />));
    await flush();
    await act(async () => runner.goto("a1", 2)); // a reveal-only step: same layers, a new request id
    await act(async () => runner.next()); // the reveal
    const same = calls.filter((c) => c.ids.join(",") === "imagery,hillshade");
    expect(same.length).toBeGreaterThanOrEqual(2);
    await act(async () => same[0].resolve(state(["imagery", "hillshade"])));
    expect(stage().dataset.applied).toBe("");
    await act(async () => same[same.length - 1].resolve(state(["imagery", "hillshade"])));
    expect(stage().dataset.applied).toBe("imagery,hillshade");
  });

  test("the camera flies to the step's view, and jumps with reduced motion", async () => {
    const runner = new StepRunner(acts);
    const { loader } = deferredLoader();
    const fly = fakeController();
    await act(async () => root.render(<Host runner={runner} loader={loader} controller={fly.controller} />));
    await flush();
    await act(async () => runner.next());
    expect(fly.moves.at(-1)).toEqual({ zoom: 15, jump: false });

    const still = fakeController();
    act(() => root.render(<div />));
    const r2 = new StepRunner(acts);
    await act(async () => root.render(<Host runner={r2} loader={loader} controller={still.controller} reduced />));
    await flush();
    await act(async () => r2.next());
    expect(still.moves.at(-1)).toEqual({ zoom: 15, jump: true });
  });
});

describe("the roads legend", () => {
  const stepAt = (zoom: number): Act[] => [{ id: "a", title: "A", minutes: 1, steps: [{ id: "s", kind: "map", title: "s", view: { center: [-103.6, 31.9], zoom }, layers: ["surface", "roads"] }] }];
  const loader: LayerLoader = { load: async (ids) => ({ ids, tilesets: ALL_TILESETS, wells: [] }) };

  const labels = () => [...container.querySelectorAll(".legend-chip")].map((c) => c.querySelector(".legend-label")?.textContent);

  test("the roads entry is drawn where the roads can be seen (z9 and up), in the road colour, with the layer under it", async () => {
    const { controller } = fakeController();
    await act(async () => root.render(<Host runner={new StepRunner(stepAt(13.1))} loader={loader} controller={controller} />));
    await flush();
    expect(labels()).toEqual(["roads", "Public and trust land"]);
    const roads = container.querySelector(".legend-chip[data-layer=roads]")!;
    expect(roads.classList.contains("is-dim")).toBe(false);
    expect((roads.querySelector(".lg-line") as HTMLElement).style.borderTopColor).not.toBe("");
    expect(roads.querySelector(".lg-zoom")?.textContent).toBe("from z9");
  });

  test("and dimmed at the basin zoom, where none are drawn, saying where they start", async () => {
    const { controller } = fakeController();
    await act(async () => root.render(<Host runner={new StepRunner(stepAt(7))} loader={loader} controller={controller} />));
    await flush();
    const roads = container.querySelector(".legend-chip[data-layer=roads]")!;
    expect(roads.classList.contains("is-dim")).toBe(true);
    expect(roads.querySelector(".lg-zoom")?.textContent).toBe("from z9");
  });

  test("with the slope entry, both are shown", async () => {
    const both: Act[] = [{ id: "a", title: "A", minutes: 1, steps: [{ id: "s", kind: "map", title: "s", view: { center: [-103.6, 31.9], zoom: 13 }, layers: ["roads", "slope"] }] }];
    const { controller } = fakeController();
    await act(async () => root.render(<Host runner={new StepRunner(both)} loader={loader} controller={controller} />));
    await flush();
    expect(labels()).toEqual(["roads", "slope > 10%"]);
  });
});

describe("the slope legend", () => {
  test("the chip says slope > 10% when the slope layer is on, and not otherwise", async () => {
    const withSlope: Act[] = [{ id: "a", title: "A", minutes: 1, steps: [{ id: "s", kind: "map", title: "s", view: { center: [-103.6, 31.9], zoom: 7 }, layers: ["imagery", "slope"] }] }];
    const runner = new StepRunner(withSlope);
    const loader: LayerLoader = { load: async (ids) => ({ ids: ids.filter((i) => ["imagery", "slope"].includes(i)), tilesets: ALL_TILESETS, wells: [] }) };
    const { controller } = fakeController();
    await act(async () => root.render(<Host runner={runner} loader={loader} controller={controller} />));
    await flush();
    expect([...container.querySelectorAll(".legend-chip .legend-label")].map((c) => c.textContent)).toEqual(["slope > 10%", "Imagery"]);

    const without = new StepRunner([{ id: "a", title: "A", minutes: 1, steps: [{ id: "s", kind: "map", title: "s", view: { center: [-103.6, 31.9], zoom: 7 }, layers: ["imagery"] }] }]);
    act(() => root.render(<div />));
    await act(async () => root.render(<Host runner={without} loader={loader} controller={controller} />));
    await flush();
    expect([...container.querySelectorAll(".legend-chip .legend-label")].map((c) => c.textContent)).toEqual(["Imagery"]);
  });
});
