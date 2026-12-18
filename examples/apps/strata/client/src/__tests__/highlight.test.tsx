// @vitest-environment jsdom
// The highlight of a picked feature: which property names a feature in each tile layer, the style layers that draw it, and the rules that take it away.
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, test } from "vitest";
import { tileCard } from "../map/featureCards";
import type { FeatureEvents, MapController } from "../map/controller";
import { cellSelection, deckSelection, keepSelection, keyFilter, SELECT_LAYERS, SELECT_SOURCE, selectionData, selectionLayers, selectionOff, shapeOf, tileSelection, type Selection } from "../map/highlight";
import { HIGHLIGHT_KEYS, LAYER_DEFS, LEGACY_SURFACE, SELECT_COLORS, styleLayers } from "../map/layers";
import type { LayerLoader } from "../map/loader";
import { MapStage } from "../map/MapStage";
import type { LayerState } from "../shared";
import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const here = dirname(fileURLToPath(import.meta.url));
const app = resolve(here, "../../..");
const poly = { type: "Polygon", coordinates: [[[0, 0], [1, 0], [1, 1], [0, 0]]] };
const line = { type: "LineString", coordinates: [[0, 0], [1, 1]] };
const dot = { type: "Point", coordinates: [0, 0] };
const pick = (sourceLayer: string, properties: Record<string, unknown>, geometry: { type: string; coordinates?: unknown } = poly, layerId = `strata-${sourceLayer}`) => tileSelection({ source: "vector_basin", sourceLayer, layerId, geometry, properties });

describe("what names a feature in each tile layer", () => {
  test("every key is a property the layer's tiles carry (the tile builder's own lists)", () => {
    const fields = JSON.parse(readFileSync(resolve(app, "fixtures/vector_fields.json"), "utf8")) as Record<string, string[]>;
    const src = (f: string) => readFileSync(resolve(app, "../../notebooks/strata/lakeflow/tiles", f), "utf8");
    const attrs = (text: string, from: string, to: string) => [...text.slice(text.indexOf(from), text.indexOf(to, text.indexOf(from))).matchAll(/\("(\w+)",\s*"\w+",\s*"\w+"\)/g)].map((m) => m[1]);
    const carried: Record<string, string[]> = { ...fields, federal_land: ["name", "mang_name", "acres", "hero"], change: attrs(src("_change.py"), "CHANGE_ATTRS = (", "\n\n"), emit_plumes: attrs(src("_emit.py"), "ATTRS = (", "\n)\n") };
    for (const [layer, keys] of Object.entries(HIGHLIGHT_KEYS)) {
      expect(carried[layer], `${layer} is a tile layer`).toBeDefined();
      for (const k of keys) expect(carried[layer], `${layer}.${k}`).toContain(k);
    }
    // A layer with no id is named by every property its tiles carry (less `hero`, derived from the id): the same record is the same line.
    for (const layer of ["public_land", "federal_land", "pipelines"]) expect(HIGHLIGHT_KEYS[layer], layer).toEqual(carried[layer].filter((k) => k !== "hero"));
  });

  test("each key belongs to a source layer a layer def draws, so the mapping sits beside the layer definitions", () => {
    const drawn = new Set([LEGACY_SURFACE, ...Object.values(LAYER_DEFS).flatMap((d) => (d.sourceLayer ? [d.sourceLayer] : []))]);
    for (const layer of Object.keys(HIGHLIGHT_KEYS)) expect(drawn.has(layer), layer).toBe(true);
  });

  test("a watershed, a plume, a change polygon and a well with an id are found by that id, whatever tiles they are cut into", () => {
    expect(pick("watersheds", { huc: "130700010105", huc_level: 12, name: "Park Tank" }).by).toEqual({ source: "vector_basin", sourceLayer: "watersheds", filter: ["==", ["get", "huc"], "130700010105"] });
    expect(pick("emit_plumes", { emit_id: "EMIT_L2B_1", observed: "2024-05-01" }).by?.filter).toEqual(["==", ["get", "emit_id"], "EMIT_L2B_1"]);
    expect(pick("change", { id: "cp-17", acres: 1.2, is_pad: true }).by?.filter).toEqual(["==", ["get", "id"], "cp-17"]);
    const well = pick("wells", { well_id: "TX-123", status: "Active" }, dot);
    expect(well.by?.filter).toEqual(["==", ["get", "well_id"], "TX-123"]);
    expect(well.shape).toBe("point");
    expect(well.label).toBe("wells:well_id=TX-123");
  });

  test("a parcel of public land has no id: its name, class, manager and acres together name it, and a key the tile leaves out is matched as left out", () => {
    const s = pick("public_land", { name: "BLM surface", owner_class: "BLM", acres: 13421.4, hero: 1 });
    expect(s.by?.filter).toEqual(["all", ["==", ["get", "name"], "BLM surface"], ["==", ["get", "owner_class"], "BLM"], ["!", ["has", "owner_name"]], ["==", ["get", "acres"], 13421.4]]);
  });

  test("pipelines have no id: every property their tiles carry names them, so every tile piece of the line is marked", () => {
    const p = pick("pipelines", { pipeline_type: "gas_transmission", operator: "El Paso Natural Gas Co" }, line);
    expect(p.by?.filter).toEqual(["all", ["==", ["get", "pipeline_type"], "gas_transmission"], ["==", ["get", "operator"], "El Paso Natural Gas Co"]]);
    expect(p.geometry).toBeUndefined();
    expect(p.label).toBe("pipelines:pipeline_type=gas_transmission,operator=El Paso Natural Gas Co");
    // A property the tile leaves out is matched as left out.
    expect(pick("pipelines", { pipeline_type: "gas_transmission" }, line).by?.filter).toEqual(["all", ["==", ["get", "pipeline_type"], "gas_transmission"], ["!", ["has", "operator"]]]);
    // The old name of the land layer is named by its own properties.
    expect(pick("federal_land", { name: "BLM surface", mang_name: "BLM", acres: 100, hero: 1 }).by?.filter).toEqual(["all", ["==", ["get", "name"], "BLM surface"], ["==", ["get", "mang_name"], "BLM"], ["==", ["get", "acres"], 100]]);
  });

  test("the aggregates (hexagon counts, contour lines, elevation bands) and the roads (a class is not one road) are drawn from the geometry that was picked, and so is a feature none of whose keys has a value", () => {
    for (const [layer, geometry] of [["roads", line], ["wells_density", poly], ["contour_50m", line], ["contour_10m", line], ["isoband_200m", poly], ["isoband_50m", poly]] as const) {
      const s = pick(layer, { n: 3, d: 2, elev: 900, band: 4, road_class: "service" }, geometry);
      expect(s.by, layer).toBeUndefined();
      expect(s.geometry, layer).toBe(geometry);
      expect(s.label).toBe(`${layer}:geometry`);
      expect(HIGHLIGHT_KEYS[layer], layer).toBeUndefined();
    }
    // A well below the zoom that carries `well_id`, and a pipeline with no type and no operator, are the geometry they were picked with.
    expect(pick("wells", { status: "Active" }, dot).geometry).toBe(dot);
    expect(pick("pipelines", {}, line).geometry).toBe(line);
    expect(keyFilter(["well_id"], { status: "Active" })).toBeNull();
    expect(keyFilter([], { a: 1 })).toBeNull();
  });

  test("the shape follows the geometry: a ring round a dot, a halo under a line, an outline round an area", () => {
    expect(["Point", "MultiPoint"].map(shapeOf)).toEqual(["point", "point"]);
    expect(["LineString", "MultiLineString"].map(shapeOf)).toEqual(["line", "line"]);
    expect(["Polygon", "MultiPolygon", "GeometryCollection"].map(shapeOf)).toEqual(["polygon", "polygon", "polygon"]);
  });

  test("a screened cell is found by its id in the cells' own source; a thing of the deck is drawn from where it stands", () => {
    expect(cellSelection("c-2591_798")).toMatchObject({ shape: "polygon", by: { source: "screening", filter: ["==", ["get", "cell_id"], "c-2591_798"] } });
    const g = deckSelection("gauges", "USGS-1", dot);
    expect(g).toMatchObject({ hideKey: "deck:gauges", shape: "point", label: "gauges:USGS-1" });
    expect(selectionData(g)).toEqual({ type: "Feature", properties: {}, geometry: dot });
    expect(selectionData(cellSelection("c1_1"))).toBeNull();
  });
});

describe("the style layers of a highlight", () => {
  const ids = (s: Selection, theme: "dark" | "light" = "dark") => selectionLayers(s, theme).map((l) => l.id);
  test("an area is a lift of its fill, a glow, a casing and the outline; a line has no fill; a point is a glow and a ring", () => {
    expect(ids(pick("watersheds", { huc: "1" }))).toEqual(["strata-select-fill", "strata-select-halo", "strata-select-casing", "strata-select-line"]);
    expect(ids(pick("pipelines", { operator: "x" }, line))).toEqual(["strata-select-halo", "strata-select-casing", "strata-select-line"]);
    expect(ids(deckSelection("wells", "w", dot))).toEqual(["strata-select-halo", "strata-select-casing", "strata-select-ring"]);
    for (const s of [pick("watersheds", { huc: "1" }), pick("pipelines", {}, line), deckSelection("wells", "w", dot)]) for (const id of ids(s)) expect(SELECT_LAYERS).toContain(id);
  });

  test("a highlight found by id filters the layer's own source and source layer; one drawn from a geometry reads a source of its own", () => {
    const byId = selectionLayers(pick("change", { id: "cp-1" }), "dark");
    for (const l of byId) expect(l).toMatchObject({ source: "vector_basin", "source-layer": "change", filter: ["==", ["get", "id"], "cp-1"] });
    const drawn = selectionLayers(pick("contour_50m", { elev: 900 }, line), "dark");
    for (const l of drawn) {
      expect(l.source).toBe(SELECT_SOURCE);
      expect(l).not.toHaveProperty("filter");
      expect(l).not.toHaveProperty("source-layer");
    }
    for (const l of selectionLayers(cellSelection("c1_1"), "dark")) expect(l).toMatchObject({ source: "screening", filter: ["==", ["get", "cell_id"], "c1_1"] });
  });

  test("it is the stage's selection ink (the picked ranked cell's own colour) with a glow of the theme's accent, and none of its layers is a legend entry", () => {
    const tokens = readFileSync(resolve(app, "client/src/styles/tokens.css"), "utf8");
    for (const theme of ["dark", "light"] as const) {
      const block = tokens.slice(tokens.indexOf(`[data-theme="${theme}"]`));
      expect(block.slice(0, block.indexOf("}"))).toContain(`--accent-text: ${SELECT_COLORS[theme].glow};`);
      const pick = styleLayers(LAYER_DEFS.screening, theme).find((l) => l.id === "strata-screening-pick") as { paint: Record<string, unknown> };
      expect(pick.paint["line-color"], `${theme}: a cell picked from the list and one picked on the map read as one selection`).toBe(SELECT_COLORS[theme].line);
    }
    // No layer def draws it, so the legend (which lists the defs) has no entry for it.
    for (const d of Object.values(LAYER_DEFS)) for (const l of styleLayers(d, "dark")) expect(String(l.id)).not.toMatch(/^strata-select/);
    expect(Object.keys(LAYER_DEFS).some((k) => k.includes("select"))).toBe(false);
  });
});

describe("the legend's switch", () => {
  test("a selection is off when the layer it was picked from is switched off, and a stage lets one go for good", () => {
    const s = pick("change", { id: "cp-1" }, poly, "strata-change-fill");
    expect(selectionOff(s, ["strata-change-fill", "strata-change-line"])).toBe(true);
    expect(selectionOff(s, ["strata-wells"])).toBe(false);
    expect(selectionOff(null, ["strata-change-fill"])).toBe(false);
    expect(keepSelection(s, ["strata-change-fill"])).toBeNull();
    expect(keepSelection(s, [])).toBe(s);
    expect(selectionOff(deckSelection("wells", "w", dot), ["deck:wells"])).toBe(true);
    expect(selectionOff(deckSelection("wells", "w", dot), ["deck:gauges"])).toBe(false);
  });
});

describe("when the highlight is cleared", () => {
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

  const tilesets = Object.fromEntries(Object.values(LAYER_DEFS).flatMap((d) => (d.tileset ? [[d.tileset, { tileset: d.tileset }]] : []))) as never;
  const loader: LayerLoader = { load: async (ids) => ({ ids, tilesets, wells: [] }) as LayerState };
  function fake() {
    let events: FeatureEvents | null = null;
    const set: (Selection | null)[] = [];
    const controller: MapController = {
      apply: () => undefined,
      moveTo: () => undefined,
      setGauges: () => undefined,
      resize: () => undefined,
      destroy: () => undefined,
      setHiddenLayers: () => undefined,
      setFeatureEvents: (e) => void (events = e),
      setSelection: (s) => void set.push(s),
    };
    return { controller, set, last: () => set.at(-1) ?? null, events: () => events! };
  }
  const view = { center: [-103.84, 31.9] as [number, number], zoom: 13 };
  const stage = (c: MapController, o: { requestId?: number; visible?: boolean } = {}) => (
    <MapStage view={view} layers={["imagery", "change"]} tileSource="volume" requestId={o.requestId ?? 1} loader={loader} visible={o.visible ?? true} dimmed={false} createController={async () => c} reducedMotion={() => true} />
  );
  const flush = () => act(async () => void (await new Promise((r) => setTimeout(r, 0))));
  const card = tileCard("change", { id: "cp-1", acres: 2, is_pad: true })!;
  const sel = pick("change", { id: "cp-1" }, poly, "strata-change-fill");
  async function pinned(o: ReturnType<typeof fake>) {
    await act(async () => root.render(stage(o.controller)));
    await flush();
    act(() => o.events().pick(card, { x: 100, y: 80 }, sel));
    expect(o.last()).toBe(sel);
    expect(container.querySelector(".map-popup")).not.toBeNull();
  }

  test("a click sets it with the popup; the close button, Escape and a click on nothing clear it", async () => {
    const f = fake();
    await pinned(f);
    act(() => container.querySelector<HTMLButtonElement>(".map-popup-close")!.click());
    expect(f.last()).toBeNull();
    act(() => f.events().pick(card, { x: 100, y: 80 }, sel));
    expect(f.last()).toBe(sel);
    act(() => void window.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape" })));
    expect(f.last()).toBeNull();
    act(() => f.events().pick(card, { x: 100, y: 80 }, sel));
    act(() => f.events().pick(null, { x: 5, y: 5 }, null));
    expect(f.last()).toBeNull();
    expect(container.querySelector(".map-popup")).toBeNull();
  });

  test("a click on another thing moves it; a click on a picture (no selection) takes it away", async () => {
    const f = fake();
    await pinned(f);
    const other = pick("change", { id: "cp-2" }, poly, "strata-change-fill");
    act(() => f.events().pick(card, { x: 1, y: 1 }, other));
    expect(f.last()).toBe(other);
    act(() => f.events().pick(card, { x: 1, y: 1 }));
    expect(f.last()).toBeNull();
  });

  test("a new step, and a step whose map goes out of sight (a Tailor cut that leaves the step), clear it", async () => {
    const f = fake();
    await pinned(f);
    await act(async () => root.render(stage(f.controller, { requestId: 2 })));
    expect(f.last()).toBeNull();
    expect(container.querySelector(".map-popup")).toBeNull();
    act(() => f.events().pick(card, { x: 100, y: 80 }, sel));
    expect(f.last()).toBe(sel);
    await act(async () => root.render(stage(f.controller, { requestId: 2, visible: false })));
    expect(f.last()).toBeNull();
  });

  test("switching the layer off in the legend clears it for good, the popup stays, and switching it back on does not bring it back", async () => {
    const f = fake();
    await pinned(f);
    const toggle = () => act(async () => container.querySelector<HTMLButtonElement>('.legend-chip[data-layer="change"] button.lg-toggle')!.click());
    await toggle();
    expect(f.last()).toBeNull();
    expect(container.querySelector(".map-popup")).not.toBeNull();
    await toggle();
    expect(f.last()).toBeNull();
  });

  test("a layer other than the picked one switched off leaves it alone", async () => {
    const f = fake();
    await pinned(f);
    await act(async () => container.querySelector<HTMLButtonElement>('.legend-chip[data-layer="imagery"] button.lg-toggle')!.click());
    expect(f.last()).toBe(sel);
  });
});
