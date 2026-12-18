// @vitest-environment jsdom
// The answer on the map stage: a focus on a layer the step draws, or the temporary layer; its legend rows; when the camera frames it.
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, test } from "vitest";
import { sortAnswer } from "../agent/answerOnMap";
import type { MapController, Padding } from "../map/controller";
import { ANSWER_EASE_MS, ANSWER_FRAME_DELAY_MS, ANSWER_MAX_ZOOM, MapStage, TERRAIN_ANSWER_NOTE } from "../map/MapStage";
import type { AnswerOnMap } from "../map/answerStore";
import type { GenieAnswer } from "../queries/genie";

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
const flush = async () => act(async () => void (await new Promise((r) => setTimeout(r, 0))));
/** Past the pause before an answer is framed (the dock has taken its height by then). */
const framed = async () => act(async () => void (await new Promise((r) => setTimeout(r, ANSWER_FRAME_DELAY_MS + 60))));
const click = async (el: Element | null | undefined) => {
  await act(async () => (el as HTMLElement).click());
  await flush();
};

const WELLS: GenieAnswer = { columns: ["well_id", "lon", "lat"], rows: [["w1", "-103.5", "32.1"], ["w2", "-103.4", "32.2"]] };
const TILESETS = { vector_basin: { minzoom: 0, maxzoom: 14 }, terrain: { minzoom: 0, maxzoom: 12 } } as never;

function fake(view: [number, number, number, number] | null = null, seen?: (p?: Padding) => [number, number, number, number] | null) {
  const calls = { focus: [] as unknown[], answer: [] as unknown[], fits: 0, paddings: [] as (Padding | undefined)[], moves: [] as { view: import("../shell/types").View }[] };
  const controller: MapController = {
    apply: () => undefined,
    setGauges: () => undefined,
    setAnswer: (p) => void calls.answer.push(p),
    setFocus: (f) => void calls.focus.push(f),
    viewBounds: (p) => (seen ? seen(p) : view),
    moveTo: (v, _jump, p) => {
      if (v.fit) calls.fits++;
      calls.paddings.push(p);
      calls.moves.push({ view: v });
    },
    setHiddenLayers: () => undefined,
    resize: () => undefined,
    destroy: () => undefined,
  };
  return { calls, factory: async () => controller };
}
let cleared = 0;
const draw = (f: ReturnType<typeof fake>, answer: AnswerOnMap | null, layers: string[]) =>
  act(async () =>
    root.render(
      <MapStage view={{ center: [-103.5, 32], zoom: 9 }} layers={layers} tileSource="volume" requestId={1} loader={{ load: async (ids: string[]) => ({ ids, tilesets: TILESETS, wells: [] }) }} visible dimmed={false} answer={answer} onClearAnswer={() => void cleared++} createController={f.factory} reducedMotion={() => true} />,
    ),
  );
const row = (id: string) => container.querySelector<HTMLElement>(`.map-legend li[data-layer="${id}"]`);

describe("an answer on a step that draws its layer", () => {
  test("is a focus: no new layer, the legend row says how many of how many, and Clear takes it off", async () => {
    const f = fake();
    cleared = 0;
    await draw(f, { sorted: sortAnswer(WELLS)!, n: 1 }, ["wells"]);
    await flush();
    expect(f.calls.focus.at(-1)).toMatchObject({ layer: "wells", key: "well_id", ids: ["w1", "w2"], of: 2 });
    expect(f.calls.answer.at(-1)).toBeNull();
    expect(row("answer")).toBeNull();
    expect(row("wells")!.querySelector(".lg-focus")!.textContent).toBe("focused by Genie Agent (2 of 2) · Clear");
    await click(row("wells")!.querySelector("button.lg-clear"));
    expect(cleared).toBe(1);
  });

  test("a focus whose layer the legend switches off is drawn as the temporary layer, and comes back", async () => {
    const f = fake();
    const sorted = sortAnswer(WELLS)!;
    await draw(f, { sorted, n: 1 }, ["wells"]);
    await flush();
    await click(row("wells")!.querySelector("button.lg-toggle"));
    expect(f.calls.focus.at(-1)).toBeNull();
    expect(f.calls.answer.at(-1)).toBe(sorted.places);
    await click(row("wells")!.querySelector("button.lg-toggle"));
    expect(f.calls.focus.at(-1)).toMatchObject({ layer: "wells" });
    expect(f.calls.answer.at(-1)).toBeNull();
  });

  test("the legend says how many of how many when the answer names more ids than the map draws", async () => {
    const rows = Array.from({ length: 6000 }, (_, i) => [`w${i}`, String(-104 + i / 10000), "32"]);
    await draw(fake(), { sorted: sortAnswer({ columns: ["well_id", "lon", "lat"], rows })!, n: 1 }, ["wells"]);
    await flush();
    expect(row("wells")!.querySelector(".lg-focus")!.textContent).toContain("(5000 of 6000)");
  });
});

describe("an answer on a step that does not draw its layer", () => {
  test("is the temporary layer, in a legend group of its own, with a switch and a close", async () => {
    const f = fake();
    cleared = 0;
    const sorted = sortAnswer(WELLS)!;
    await draw(f, { sorted, n: 1 }, ["surface"]);
    await flush();
    expect(f.calls.focus.at(-1)).toBeNull();
    expect(f.calls.answer.at(-1)).toBe(sorted.places);
    expect(container.querySelector('.lg-group[data-role="agent"]')!.textContent).toBe("Genie Agent");
    expect(row("answer")!.querySelector(".legend-label")!.textContent).toBe("Genie Agent answer");
    expect(row("answer")!.querySelector("button.lg-toggle")!.getAttribute("role")).toBe("switch");
    await click(row("answer")!.querySelector("button.lg-close"));
    expect(cleared).toBe(1);
  });

  test("over lifted ground the legend says the temporary layer is not drawn there", async () => {
    await draw(fake(), { sorted: sortAnswer(WELLS)!, n: 1 }, ["terrain"]);
    await flush();
    expect(row("answer")!.textContent).toContain(TERRAIN_ANSWER_NOTE);
  });
});

describe("framing an answer as it comes", () => {
  test("always, as it comes, once for each new answer, whether or not its places are in view", async () => {
    const inside = fake([-104, 31, -103, 33]);
    await draw(inside, { sorted: sortAnswer(WELLS)!, n: 1 }, ["wells"]);
    await framed();
    expect(inside.calls.fits).toBe(1);
    const outside = fake([-103.45, 32.15, -103, 33]);
    act(() => root.unmount());
    root = createRoot(container);
    const sorted = sortAnswer(WELLS)!;
    await draw(outside, { sorted, n: 2 }, ["surface"]);
    await framed();
    expect(outside.calls.fits).toBe(1);
    // a layer change (the step's layers) re-resolves, and does not frame again
    await draw(outside, { sorted, n: 2 }, ["wells"]);
    await framed();
    expect(outside.calls.fits).toBe(1);
    // the same answer shown again (a recall of an earlier one) is a new show: the camera fits it again
    await draw(outside, { sorted, n: 3 }, ["wells"]);
    await framed();
    expect(outside.calls.fits).toBe(2);
  });

  test("an ease in place: the answer's box, the cap of z14 for a single place, the angle kept, 0.8 s", async () => {
    const f = fake();
    await draw(f, { sorted: sortAnswer({ columns: ["well_id", "lon", "lat"], rows: [["w1", "-103.5", "32.1"]] })!, n: 1 }, ["wells"]);
    await framed();
    const m = f.calls.moves.at(-1)!;
    expect(m.view.ease).toEqual({ ms: ANSWER_EASE_MS });
    expect(ANSWER_EASE_MS).toBe(800);
    expect(m.view.fit!.maxZoom).toBe(ANSWER_MAX_ZOOM);
    expect(ANSWER_MAX_ZOOM).toBe(14);
    // a single place has no extent: a box of about a kilometre round it
    const [w, s, e, n] = m.view.fit!.bounds;
    expect(e - w).toBeGreaterThanOrEqual(0.02 - 1e-9);
    expect(n - s).toBeGreaterThanOrEqual(0.02 - 1e-9);
  });

  test("an answer with no place has nothing to fit", async () => {
    const f = fake();
    await draw(f, { sorted: sortAnswer({ columns: ["well_id"], rows: [["w1"]] })!, n: 1 }, ["wells"]);
    await framed();
    expect(f.calls.fits).toBe(0);
  });

  test("what the open dock covers is outside the view: places under it are framed, clear of the dock, with no extra room added", async () => {
    // The stage is 620 tall; the open dock covers y 300-574, so the room it asks for is 620 - 300 + 28 = 348 below.
    container.className = "stage-host";
    container.getBoundingClientRect = () => ({ x: 0, y: 0, left: 0, top: 0, right: 1280, bottom: 620, width: 1280, height: 620, toJSON: () => ({}) });
    const dock = document.createElement("section");
    dock.className = "genie-dock";
    dock.setAttribute("data-state", "open");
    dock.getBoundingClientRect = () => ({ x: 320, y: 300, left: 320, top: 300, right: 960, bottom: 574, width: 640, height: 274, toJSON: () => ({}) });
    // The first render clears the root's children, so the dock goes in once the stage is up.
    // The whole canvas holds the wells (lat 32.1 and 32.2); the part the dock leaves clear ends at lat 32.05.
    const f = fake(null, (p) => [-104, 31, -103, p && p.bottom > 28 ? 32.05 : 33]);
    await draw(f, null, ["surface"]);
    await flush();
    container.appendChild(dock);
    await draw(f, { sorted: sortAnswer(WELLS)!, n: 1 }, ["surface"]);
    await framed();
    expect(f.calls.fits).toBe(1);
    expect(f.calls.paddings.at(-1)!.bottom).toBe(348);
    dock.remove();
  });
});
