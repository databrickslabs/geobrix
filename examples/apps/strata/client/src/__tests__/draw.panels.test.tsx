// @vitest-environment jsdom
import { readFileSync } from "node:fs";
import path from "node:path";
import { act, type ReactNode } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import type { Api } from "../api";
import { AOIS, aoiChoice, drawnAoi } from "../aoi";
import type { DrawingView, MapController } from "../map/controller";
import type { LayerLoader } from "../map/loader";
import { MapStage, SCRIM_FADE, framePadding } from "../map/MapStage";
import { AoiStats } from "../panels/AoiStats";
import { AoiSwitch } from "../panels/AoiSwitch";
import { Engines } from "../panels/Engines";
import { engineResults } from "../panels/results";
import { StrataCtx } from "../context";
import { EMPTY_FRAME } from "../map/liveGauges";
import { recording } from "../recording";
import { drawSession } from "../draw/session";
import type { Corner } from "../draw/machine";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

let root: Root;
let container: HTMLElement;
beforeEach(() => {
  container = document.createElement("div");
  document.body.appendChild(container);
  root = createRoot(container);
  engineResults.reset();
  aoiChoice.reset();
  drawnAoi.clear();
  drawSession.reset();
  recording.setLive();
});
afterEach(() => {
  act(() => root.unmount());
  container.remove();
});

const flush = async () => {
  await act(async () => {
    await new Promise((r) => setTimeout(r, 0));
  });
};
const click = async (el: Element | null | undefined) => {
  await act(async () => {
    (el as HTMLElement).click();
  });
  await flush();
};
const byText = (sel: string, text: RegExp) => [...container.querySelectorAll(sel)].find((e) => text.test(e.textContent ?? ""));
const mount = (node: ReactNode) => act(() => root.render(node));
const draw = (...points: Corner[]) => act(() => points.forEach((point) => drawSession.dispatch({ type: "click", point })));

// About 4 by 4 km.
const SQUARE: Corner[] = [[-103.7, 31.9], [-103.66, 31.9], [-103.66, 31.94], [-103.7, 31.94]];

function fakeApi(over: Partial<Api["engines"]> = {}): Api {
  return {
    replay: {} as Api["replay"],
    screening: {} as Api["screening"],
    engines: {
      screen: vi.fn(async () => ({ rows: [{ metric: "wells_total", value: 7, unit: "count", detail: "" }], ms: 900 })),
      burst: vi.fn(async () => ({ p50: 31, p95: 74, qps: 49.6, errors: 0, requests: 500, users: 50, seconds: 10, elapsedMs: 10050 })),
      ...over,
    } as Api["engines"],
    lakebase: { save: vi.fn(async () => ({ id: 3 })), list: async () => [], postgis: async () => ({ count: 4, ms: 5 }) },
  };
}

describe("the draw tool beside the lease switch", () => {
  test("Draw an area starts the tool, the hint says how to finish, and corners then a double-click keep a drawn area", async () => {
    mount(<AoiSwitch />);
    expect(container.querySelector('.aoi-opt[data-aoi="drawn"]')).toBeNull();
    await click(container.querySelector("[data-draw]"));
    expect(drawSession.isDrawing()).toBe(true);
    expect(container.querySelector("[data-draw]")?.textContent).toBe("Cancel drawing");
    expect(container.querySelector(".aoi-note")?.textContent).toContain("Click corners. Double-click to finish. Esc cancels.");

    await draw(...SQUARE);
    act(() => drawSession.dispatch({ type: "finish" }));
    expect(drawSession.isDrawing()).toBe(false);
    const drawn = container.querySelector('.aoi-opt[data-aoi="drawn"]')!;
    expect(drawn.getAttribute("aria-pressed")).toBe("true");
    expect(container.querySelector('.aoi-opt[data-aoi="hero"]')?.getAttribute("aria-pressed")).toBe("false");
    expect(container.querySelector(".aoi-note")?.textContent).toMatch(/^Drawn area: 1\d\.\d km²\.$/);
    expect(drawnAoi.get().drawn?.wkt).toMatch(/^POLYGON\(\(-103\.7 31\.9, /);
  });

  test("a lease button makes the lease current again, the drawn button brings the drawing back, Clear drops it", async () => {
    mount(<AoiSwitch />);
    await click(container.querySelector("[data-draw]"));
    await draw(...SQUARE);
    act(() => drawSession.dispatch({ type: "finish" }));
    await click(container.querySelector('.aoi-opt[data-aoi="escarpment"]'));
    expect(container.querySelector('.aoi-opt[data-aoi="escarpment"]')?.getAttribute("aria-pressed")).toBe("true");
    expect(container.querySelector('.aoi-opt[data-aoi="drawn"]')?.getAttribute("aria-pressed")).toBe("false");
    await click(container.querySelector('.aoi-opt[data-aoi="drawn"]'));
    expect(drawnAoi.get().active).toBe(true);
    await click(container.querySelector("[data-clear]"));
    expect(container.querySelector('.aoi-opt[data-aoi="drawn"]')).toBeNull();
    expect(drawnAoi.get().drawn).toBeNull();
  });

  test("too big an outline says so in plain words and keeps nothing; Cancel drawing stops the tool", async () => {
    mount(<AoiSwitch />);
    await click(container.querySelector("[data-draw]"));
    await draw([-104, 31], [-103, 31], [-103, 32], [-104, 32]);
    act(() => drawSession.dispatch({ type: "finish" }));
    expect(drawnAoi.get().drawn).toBeNull();
    expect(drawSession.isDrawing()).toBe(false);
    const note = container.querySelector(".aoi-note")!;
    expect(note.textContent).toMatch(/over the 100 km² limit for a lease\. Draw a smaller one\./);
    expect(note.className).toContain("is-error");
    await click(container.querySelector("[data-draw]"));
    expect(drawSession.isDrawing()).toBe(true);
    await click(container.querySelector("[data-draw]"));
    expect(drawSession.isDrawing()).toBe(false);
  });

  test("leaving the step cancels a drawing that is not finished", async () => {
    mount(<AoiSwitch />);
    await click(container.querySelector("[data-draw]"));
    expect(drawSession.isDrawing()).toBe(true);
    mount(<div />);
    expect(drawSession.isDrawing()).toBe(false);
  });

  test("where the map is not in view the switch has no tool, only a pointer to the map step", () => {
    mount(<AoiSwitch canDraw={false} />);
    expect(container.querySelector("[data-draw]")).toBeNull();
    expect(container.querySelector(".aoi-note")?.textContent).toContain("use the next step: the map");
  });
});

describe("the engine panel with a drawn area", () => {
  const drawOne = () =>
    act(() => {
      drawSession.dispatch({ type: "start" });
      SQUARE.forEach((point) => drawSession.dispatch({ type: "click", point }));
      drawSession.dispatch({ type: "finish" });
    });

  test("the report runs with the WKT and no name, and the live-read state shows", async () => {
    let finish: (v: { rows: []; ms: number }) => void = () => undefined;
    const screen = vi.fn(() => new Promise<{ rows: []; ms: number }>((r) => (finish = r)));
    mount(<Engines overMap={false} api={fakeApi({ screen: screen as never })} />);
    drawOne();
    await click(byText("button", /Run the report/));
    expect(screen).toHaveBeenCalledWith(drawnAoi.get().drawn!.wkt);
    expect(container.querySelector(".engine-dbsql")?.textContent).toContain("Reading the rasters live for a drawn area: about 15 s");
    await act(async () => finish({ rows: [], ms: 15_000 }));
    await flush();
    expect(container.querySelector(".engine-dbsql .engine-big")?.textContent).toContain("Drawn area");
  });

  test("the burst clicks inside the drawn area, and the card says so", async () => {
    const api = fakeApi();
    mount(<Engines overMap={false} api={api} />);
    drawOne();
    expect(container.querySelector(".engine-rt")?.textContent).toContain("inside the drawn area");
    await click(byText("button", /Start the burst/));
    expect(api.engines.burst).toHaveBeenCalledWith(50, 10, { wkt: drawnAoi.get().drawn!.wkt });
    expect(engineResults.get().rt?.drawn).toBe(true);
  });

  test("the drawn area is saved to Lakebase as for a lease", async () => {
    const api = fakeApi();
    mount(<Engines overMap={false} api={api} />);
    drawOne();
    await click(byText("button", /Save the AOI/));
    const [name, , wkt] = (api.lakebase.save as ReturnType<typeof vi.fn>).mock.calls[0] as string[];
    expect(name).toMatch(/^Drawn AOI, 1\d\.\d km²$/);
    expect(wkt).toBe(drawnAoi.get().drawn!.wkt);
  });

  test("the lease buttons still run the report by name", async () => {
    const api = fakeApi();
    mount(<Engines overMap={false} api={api} />);
    drawOne();
    await click(container.querySelector('.aoi-opt[data-aoi="escarpment"]'));
    await click(byText("button", /Run the report/));
    expect(api.engines.screen).toHaveBeenCalledWith(AOIS.escarpment.wkt, "escarpment");
  });

  test("in recorded mode the drawn area has no recording: a plain note, the run, burst and save are off, the leases keep working", async () => {
    const api = fakeApi();
    recording.setRecorded("e2e");
    mount(<Engines overMap={false} api={api} />);
    drawOne();
    for (const t of [/Run the report/, /Start the burst/, /Save the AOI/]) expect((byText("button", t) as HTMLButtonElement).disabled, String(t)).toBe(true);
    expect(container.textContent).toContain("A drawn area needs live mode. Press R to go live, or pick a lease.");
    expect(container.querySelector(".engine-dbsql")?.textContent).toContain("A drawn area needs live mode.");
    await click(container.querySelector('.aoi-opt[data-aoi="hero"]'));
    expect(container.textContent).not.toContain("A drawn area needs live mode");
    expect((byText("button", /Run the report/) as HTMLButtonElement).disabled).toBe(false);
    await click(byText("button", /Run the report/));
    expect(api.engines.screen).toHaveBeenCalledWith(AOIS.hero.wkt, "hero");
  });
});

describe("the raster numbers step with a drawn area", () => {
  test("says the saved numbers cover the two leases and the report reads a drawn area live", async () => {
    const run = vi.fn(async () => ({ rows: [], source: "live" as const }));
    mount(
      <StrataCtx.Provider value={{ queries: { run }, guard: { requestId: 1 }, tileSource: "volume", gauges: { frame: EMPTY_FRAME, error: null, source: null } }}>
        <AoiStats />
      </StrataCtx.Provider>,
    );
    act(() => {
      drawSession.dispatch({ type: "start" });
      SQUARE.forEach((point) => drawSession.dispatch({ type: "click", point }));
      drawSession.dispatch({ type: "finish" });
    });
    await flush();
    expect(container.querySelector(".aoi-stats")?.getAttribute("data-aoi")).toBe("drawn");
    expect(container.textContent).toContain("A drawn area is read live: run the screening report in Engines.");
    expect(container.querySelector(".stat-grid")).toBeNull();
    // The draw tool is on this step.
    expect(container.querySelector("[data-draw]")).not.toBeNull();
  });
});

describe("the map stage and the draw tool", () => {
  test("hands the outline to the map, and the map's events go to the tool", async () => {
    const seen: DrawingView[] = [];
    const controller: MapController = {
      apply: () => undefined,
      moveTo: () => undefined,
      setGauges: () => undefined,
      setDrawing: (v) => void seen.push(v),
      resize: () => undefined,
      destroy: () => undefined,
    };
    const loader: LayerLoader = { load: async () => ({ ids: [], tilesets: {}, wells: [] }) };
    mount(<MapStage view={{ center: [-103.6, 31.9], zoom: 7 }} layers={[]} tileSource="volume" requestId={1} loader={loader} visible dimmed={false} createController={async () => controller} />);
    await flush();
    expect(seen.at(-1)).toMatchObject({ active: false, corners: [], drawn: null });

    act(() => drawSession.dispatch({ type: "start" }));
    expect(seen.at(-1)?.active).toBe(true);
    // A click from the map arrives as an event of the tool.
    act(() => seen.at(-1)!.send({ type: "click", point: SQUARE[0] }));
    act(() => seen.at(-1)!.send({ type: "move", point: SQUARE[1] }));
    expect(seen.at(-1)).toMatchObject({ active: true, corners: [SQUARE[0]], hover: SQUARE[1] });

    act(() => {
      SQUARE.slice(1).forEach((point) => seen.at(-1)!.send({ type: "click", point }));
      seen.at(-1)!.send({ type: "finish" });
    });
    expect(seen.at(-1)).toMatchObject({ active: false, corners: [] });
    expect(seen.at(-1)?.drawn).toEqual(SQUARE);
  });
});

describe("the room the explainer panel leaves", () => {
  test("the scrim stop it frames from is the one in the stylesheet", () => {
    const css = readFileSync(path.resolve(__dirname, "../styles/shell.css"), "utf8");
    expect(css).toMatch(new RegExp(`25%, transparent\\) ${SCRIM_FADE * 100}%`));
  });

  const rect = (left: number, right: number) => ({ left, right, width: right - left, top: 0, bottom: 100, height: 100, x: left, y: 0, toJSON: () => ({}) }) as DOMRect;

  test("a margin all round, and on the left the right edge of the panel over the map plus the margin", () => {
    document.body.innerHTML = `<main class="stage-host"><div class="map-canvas"></div><section class="stage-panel over-map"><div class="panel-head"></div><div class="panel-body"></div></section></main>`;
    const host = document.querySelector(".stage-host") as HTMLElement;
    host.getBoundingClientRect = () => rect(0, 1280);
    (document.querySelector(".panel-head") as HTMLElement).getBoundingClientRect = () => rect(51, 422);
    (document.querySelector(".panel-body") as HTMLElement).getBoundingClientRect = () => rect(51, 380);
    expect(framePadding(document.querySelector(".map-canvas"))).toEqual({ top: 28, right: 28, bottom: 28, left: 450 });
    // The scrim fades out beside the card: the frame starts where it is a quarter strong (36% of the panel's width), when that is further right than the card.
    (document.querySelector(".stage-panel") as HTMLElement).getBoundingClientRect = () => rect(0, 1280);
    expect(framePadding(document.querySelector(".map-canvas")).left).toBeCloseTo(0.36 * 1280, 5);
    (document.querySelector(".stage-panel") as HTMLElement).getBoundingClientRect = () => rect(0, 1000);
    expect(framePadding(document.querySelector(".map-canvas")).left).toBe(450);
    // A step with no panel over the map keeps the margin only; so does no element at all.
    document.body.innerHTML = `<main class="stage-host"><div class="map-canvas"></div></main>`;
    expect(framePadding(document.querySelector(".map-canvas"))).toEqual({ top: 28, right: 28, bottom: 28, left: 28 });
    expect(framePadding(null)).toEqual({ top: 28, right: 28, bottom: 28, left: 28 });
    document.body.innerHTML = "";
  });

  test("the map is asked to frame a view in that room", async () => {
    const moves: (unknown | undefined)[] = [];
    const controller: MapController = { apply: () => undefined, moveTo: (_v, _j, padding) => void moves.push(padding), setGauges: () => undefined, resize: () => undefined, destroy: () => undefined };
    const loader: LayerLoader = { load: async () => ({ ids: [], tilesets: {}, wells: [] }) };
    container.innerHTML = "";
    mount(<MapStage view={{ center: [-103.6, 31.9], zoom: 7 }} layers={[]} tileSource="volume" requestId={1} loader={loader} visible dimmed={false} createController={async () => controller} />);
    await flush();
    expect(moves.at(-1)).toEqual({ top: 28, right: 28, bottom: 28, left: 28 });
  });
});
