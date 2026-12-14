// @vitest-environment jsdom
// The raster lane's layers in the app: their colour tables are the lane's own, they are hidden (building) until their tiles are there, and the switch and
// the timelapse over the map say what they show.
import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, test } from "vitest";
import { parse } from "yaml";
import { BandSwitch, changePairFor, layerOf, switchLayers, Timelapse } from "../map/MapControls";
import { isCover, legendEntries } from "../map/legend";
import { CHANGE_PAIRS, frameLayer, HYPSO_STOPS, LAYER_DEFS, LRM_STOPS, NDVI_STOPS, styleLayers, TIMELAPSE_YEARS, timelapseTileset } from "../map/layers";
import { validateActs } from "../shell/content";
import type { LayerSwitch } from "../shell/types";
import { TILESET_TYPES } from "../../../server/routes/strata";

const HERE = dirname(fileURLToPath(import.meta.url));
const relief = readFileSync(resolve(HERE, "../../../../../notebooks/strata/lakeflow/tiles/_relief.py"), "utf8");

/** A colour table of the lane's Python, `NAME = ((value, (r, g, b)), ...)`, as [value, [r, g, b]]. */
function table(name: string): [number, number[]][] {
  const m = new RegExp(`^${name} = \\(([\\s\\S]*?)\\n\\)`, "m").exec(relief);
  expect(m, `${name} in _relief.py`).toBeTruthy();
  return [...m![1].matchAll(/\((-?[\d.]+),\s*\((\d+),\s*(\d+),\s*(\d+)\)\)/g)].map((x) => [Number(x[1]), [Number(x[2]), Number(x[3]), Number(x[4])]]);
}

const SW: LayerSwitch = {
  label: "Bands",
  options: [
    { id: "rgb", label: "True colour", layer: "rgb_{year}" },
    { id: "cir", label: "False-colour infrared", layer: "cir_{year}" },
    { id: "ndvi", label: "NDVI", layer: "ndvi_{year}" },
  ],
  years: [2012, 2024],
  start: { option: "ndvi", year: 2024 },
};

describe("the raster lane's layers", () => {
  test("the colour tables are the lane's: hypsometric, NDVI and local relief", () => {
    expect(HYPSO_STOPS).toEqual(table("HYPSO_STOPS"));
    expect(NDVI_STOPS).toEqual(table("NDVI_STOPS"));
    expect(LRM_STOPS).toEqual(table("LRM_STOPS"));
  });

  test("each layer names the tileset the lane writes, is optional (building until its tiles are there) and has a type for the tile route", () => {
    const lane = [...relief.matchAll(/Layer\("(\w+)", WEBP/g)].map((m) => m[1]);
    for (const id of ["cir_2012", "cir_2024", "ndvi_2012", "ndvi_2024", "lrm", "lrm_naip", "relief_basin"]) {
      expect(lane, id).toContain(id);
      expect(LAYER_DEFS[id]).toMatchObject({ tileset: id, kind: "raster", optional: true });
      expect(TILESET_TYPES[id], id).toBe("webp");
    }
    for (const y of TIMELAPSE_YEARS) {
      expect(LAYER_DEFS[frameLayer(y)]).toMatchObject({ tileset: timelapseTileset(y), optional: true });
      expect(TILESET_TYPES[timelapseTileset(y)]).toBe("webp");
    }
    expect(TIMELAPSE_YEARS).toEqual([2012, 2014, 2016, 2018, 2020, 2022, 2024]);
  });

  test("the local relief draws from z13.5, the zoom its first tile level (14) is asked for; a frame of the timelapse is clear until it is shown", () => {
    expect((styleLayers(LAYER_DEFS.lrm, "dark")[0] as { minzoom?: number }).minzoom).toBe(13.5);
    expect(((styleLayers(LAYER_DEFS.tl_2024, "dark")[0] as { paint: Record<string, number> }).paint)["raster-opacity"]).toBe(0);
  });

  test("with no tiles each is listed as building with no symbols; with tiles it has its ramp, its units and its zoom", () => {
    const ids = ["ndvi_2024", "lrm", "relief_basin", "cir_2024"];
    for (const e of legendEntries(ids, { theme: "dark", zoom: 15, tilesets: {} })) expect(e, e.id).toMatchObject({ building: true, swatches: [], toggle: false });
    const tilesets = Object.fromEntries(ids.map((i) => [i, {}]));
    const es = legendEntries(ids, { theme: "dark", zoom: 15, tilesets });
    const ndvi = es.find((e) => e.id === "ndvi_2024")!;
    expect(ndvi.swatches[0]).toMatchObject({ kind: "ramp", unit: "NDVI" });
    expect((ndvi.swatches[0] as { stops: { at: string }[] }).stops.map((s) => s.at)).toEqual(["-0.075", "0", "0.12", "0.36"]);
    const lrm = es.find((e) => e.id === "lrm")!;
    expect(lrm.zooms).toBe("from z13.5");
    expect(lrm.swatches[0]).toMatchObject({ kind: "ramp", unit: "m above or below the 30 m average" });
    expect(legendEntries(["lrm"], { theme: "dark", zoom: 12, tilesets: { lrm: {} } })[0].outOfRange).toBe(true);
    expect(es.find((e) => e.id === "relief_basin")!.swatches[0]).toMatchObject({ kind: "ramp", unit: "m above sea level" });
  });
});

describe("the switch", () => {
  test("it expands over the flights: every layer it can show, and the one a choice shows", () => {
    expect(switchLayers(SW).sort()).toEqual(["cir_2012", "cir_2024", "ndvi_2012", "ndvi_2024", "rgb_2012", "rgb_2024"]);
    expect(layerOf(SW, "ndvi", 2012)).toBe("ndvi_2012");
    expect(layerOf(SW, "rgb", 2012)).toBe("rgb_2012");
  });

  test("true colour follows the year: 2012 and 2024 are two layers over two archives, each drawn in full", () => {
    const [a, b] = [layerOf(SW, "rgb", 2012), layerOf(SW, "rgb", 2024)];
    expect(a).not.toBe(b);
    expect(LAYER_DEFS[a].tileset).toBe(timelapseTileset(2012));
    expect(LAYER_DEFS[b].tileset).toBe(timelapseTileset(2024));
    expect(LAYER_DEFS[a].tileset).not.toBe(LAYER_DEFS[b].tileset);
    expect(((styleLayers(LAYER_DEFS[b], "dark")[0] as { paint: Record<string, number> }).paint)["raster-opacity"]).toBe(1);
    expect(isCover(a)).toBe(true);
  });

  test("the acts' own bands switch names {year} on every option", () => {
    const acts = parse(readFileSync(resolve(HERE, "../../../content/acts.yaml"), "utf8")) as { acts: { steps: { id: string; switch?: LayerSwitch }[] }[] };
    const bands = acts.acts.flatMap((a) => a.steps).find((s) => s.id === "ras-bands")!.switch!;
    for (const o of bands.options) expect(o.layer, o.id).toContain("{year}");
    expect(layerOf(bands, "rgb", 2012)).not.toBe(layerOf(bands, "rgb", 2024));
  });

  test("a choice whose tiles are not there is marked building, and the one pressed is the choice", () => {
    const html = renderToStaticMarkup(<BandSwitch sw={SW} choice={{ option: "ndvi", year: 2024 }} present={(l) => l === "rgb_2024"} onChoice={() => undefined} />);
    const dom = document.createElement("div");
    dom.innerHTML = html;
    expect(dom.querySelector('[data-option="rgb"]')?.hasAttribute("data-building")).toBe(false);
    expect(dom.querySelector('[data-option="cir"]')?.getAttribute("data-building")).toBe("1");
    expect(dom.querySelector('[data-option="ndvi"]')?.getAttribute("aria-pressed")).toBe("true");
    expect(dom.querySelector('button[data-year="2024"]')?.getAttribute("aria-pressed")).toBe("true");
    expect(dom.querySelector('button[data-year="2012"]')?.getAttribute("aria-pressed")).toBe("false");
  });

  test("the act script validates a switch and a timelapse", () => {
    const step = (patch: object) => ({ acts: [{ id: "a", title: "A", steps: [{ id: "s", kind: "map", title: "S", seconds: 60, view: { center: [-103.6, 31.9], zoom: 7 }, ...patch }] }] });
    const check = (patch: object) => validateActs(step(patch), { explainers: {}, fileExists: () => true }).join("\n");
    expect(check({ switch: SW, timelapse: true })).toBe("");
    expect(check({ switch: { ...SW, options: [SW.options[0]] } })).toMatch(/at least two/);
    expect(check({ switch: { ...SW, years: undefined } })).toMatch(/no years/);
    // An option with no {year} would hide the year row while it is selected.
    expect(check({ switch: { ...SW, options: [{ id: "rgb", label: "True colour", layer: "imagery" }, SW.options[1]] } })).toMatch(/switch option rgb does not name \{year\}/);
    expect(check({ switch: { ...SW, start: { option: "nope" } } })).toMatch(/start.option/);
    expect(check({ switch: { ...SW, start: { option: "rgb", year: 1999 } } })).toMatch(/start.year/);
    expect(check({ timelapse: "yes" })).toMatch(/timelapse/);
  });
});

describe("the timelapse", () => {
  const dom = (p: Partial<Parameters<typeof Timelapse>[0]> = {}) => {
    const el = document.createElement("div");
    el.innerHTML = renderToStaticMarkup(<Timelapse years={[2012, 2018, 2024]} year={2024} playing={false} onYear={() => undefined} onPlaying={() => undefined} changeOn={false} onChange={() => undefined} changeYears={changePairFor([2012, 2018, 2024])} {...p} />);
    return el;
  };

  test("with no vintage it says building; with some it has a slider over them, the year and a play button", () => {
    expect(dom({ years: [], year: null }).querySelector("[data-building]")?.textContent).toContain("building");
    const el = dom();
    const slider = el.querySelector<HTMLInputElement>("input[type=range]")!;
    expect(slider.max).toBe("2");
    expect(slider.value).toBe("2");
    expect(el.querySelector("output")?.textContent).toBe("2024");
    expect(el.querySelector(".tl-play")?.getAttribute("aria-label")).toBe("Play the timelapse");
    expect(dom({ playing: true }).querySelector(".tl-play")?.getAttribute("aria-label")).toBe("Pause the timelapse");
  });

  test("the change polygons are offered only for a pair that has them, and only on that pair's newer frame", () => {
    expect(CHANGE_PAIRS).toEqual([[2012, 2024]]);
    expect(changePairFor([2014, 2016])).toBeNull();
    const on = dom().querySelector<HTMLInputElement>(".tl-change input")!;
    expect(on.disabled).toBe(false);
    expect(dom({ year: 2018 }).querySelector<HTMLInputElement>(".tl-change input")!.disabled).toBe(true);
    expect(dom({ years: [2014, 2024], year: 2024, changeYears: changePairFor([2014, 2024]) }).querySelector(".tl-change")).toBeNull();
  });
});

describe("the methane layers (NASA EMIT)", () => {
  const emit = readFileSync(resolve(HERE, "../../../../../notebooks/strata/lakeflow/tiles/_emit.py"), "utf8");

  test("the ramp is the emit task's own, in ppm m, and the legend names its stops", async () => {
    const { EMIT_RAMP } = await import("../map/layers");
    const m = /^RAMP = \(([\s\S]*?)\n\)/m.exec(emit)!;
    const py = [...m[1].matchAll(/\((\d+), \((\d+), (\d+), (\d+)\), (\d+)\)/g)].map((x) => [Number(x[1]), [Number(x[2]), Number(x[3]), Number(x[4])], Number(x[5])]);
    expect(EMIT_RAMP).toEqual(py);
    const e = legendEntries(["emit_ch4"], { theme: "dark", zoom: 12, tilesets: { emit_ch4: {} } })[0];
    expect(e.swatches[0]).toMatchObject({ kind: "ramp", unit: "ppm·m" });
    expect((e.swatches[0] as { stops: { at: string }[] }).stops.map((s) => s.at)).toEqual(["100", "300", "900", "2,400", "5,000+"]);
    expect(legendEntries(["emit_ch4", "emit_plumes"], { theme: "dark", zoom: 12, tilesets: {} }).every((x) => x.building)).toBe(true);
  });

  test("a plume's tooltip says its peak, its rate (or that no wind matched), what is near, and never an operator", async () => {
    const { tileCard } = await import("../map/featureCards");
    const props = { emit_id: "1438381489_CH4_PlumeComplex-4715", observed: "2025-08-12", max_conc_ppmm: 14384, wells_near: 38, pads_near: 0 };
    const c = tileCard("emit_plumes", props, undefined, () => ({ emit_id: "x", nearest_well_m: 0, active_wells_near: 18, max_conc_ppmm: 1, wells_near: 38, pads_near: 0 }))!;
    expect(c.layer).toBe("emit_plumes");
    expect(c.title).toBe("Methane plume, 2025-08-12");
    expect(c.rows).toEqual([{ l: "Peak", v: "14,384 ppm·m" }, { l: "Rate", v: "no wind-matched rate" }, { l: "Near", v: "38 wells, 0 pads; nearest well inside the plume" }]);
    const rated = tileCard("emit_plumes", { ...props, emission_rate_kg_hr: 1250.4 }, undefined, () => ({ emit_id: "x", nearest_well_m: 212.6, active_wells_near: 3, max_conc_ppmm: 1, wells_near: 3, pads_near: 0 }))!;
    expect(rated.rows[1]).toEqual({ l: "Rate", v: "1,250 kg/h" });
    expect(rated.rows[2].v).toContain("nearest well 213 m");
    expect(JSON.stringify([c, rated])).not.toMatch(/operator/i);
    expect(c.rows.length).toBeLessThanOrEqual(3);
  });

  test("no operator anywhere in what the app ships for the plumes: the tile fields, the meta query, its fixture, the step text", () => {
    const app = resolve(HERE, "../../..");
    expect(readFileSync(resolve(app, "config/queries/emit_plumes_meta.sql"), "utf8").replace(/^--.*$/gm, "")).not.toMatch(/operator|asset_name/i);
    expect(readFileSync(resolve(app, "fixtures/queries/emit_plumes_meta.json"), "utf8")).not.toMatch(/operator|asset_name/i);
    const step = readFileSync(resolve(app, "content/explainers.yaml"), "utf8").split("\nras-methane:")[1].split("\n\n")[0];
    expect(step).not.toMatch(/operator/i);
    expect(step).toMatch(/lead to check on the ground, not an attribution/);
  });
});

describe("what is within 1 km of the plume", () => {
  test("the rows become a halo on each well, an outline on each pad and one dashed line; a plume with none draws nothing", async () => {
    const { assetsGeoJson, toPlumeAssets, padSquare } = await import("../map/plumeAssets");
    const a = toPlumeAssets(
      [
        { asset_kind: "well", asset_id: "w1", asset_status: "Active", distance_m: 0, lon: -103.84, lat: 31.8 },
        { asset_kind: "well", asset_id: "w2", asset_status: "Plugged", distance_m: 410, lon: -103.83, lat: 31.81 },
        { asset_kind: "pad", asset_id: "p1", asset_status: null, distance_m: 120, lon: -103.82, lat: 31.8 },
        { asset_kind: "well", asset_id: "bad", lon: null, lat: 31.8 },
      ],
      [{ emit_id: "x", ring: JSON.stringify({ type: "Polygon", coordinates: [[[-103.9, 31.8], [-103.8, 31.8], [-103.8, 31.9], [-103.9, 31.8]]] }) }],
    );
    expect(a.wells).toHaveLength(2);
    expect(a.pads).toHaveLength(1);
    expect(a.ring?.coordinates).toHaveLength(4);
    const fc = assetsGeoJson(a);
    const parts = (fc.features as { properties: { part: string } }[]).map((f) => f.properties.part).sort();
    expect(parts).toEqual(["pad", "ring", "well", "well"]);
    expect(assetsGeoJson(null).features).toEqual([]);
    const sq = padSquare(-103.82, 31.8);
    expect(sq).toHaveLength(5);
    expect(sq[0]).toEqual(sq[4]);
    expect(toPlumeAssets([], [{ ring: "not json" }]).ring).toBeNull();
  });

  test("the legend lists the dimmed wells, the halo, the pad outline and the 1 km line, and each is building until its data is there", () => {
    const es = legendEntries(["emit_ch4", "emit_plumes", "wells_dim", "emit_assets"], { theme: "dark", zoom: 12.5, tilesets: { vector_basin: {}, emit_ch4: {}, emit_plumes: {} }, hasData: (d) => d.kind !== "assets" });
    expect(es.find((e) => e.id === "emit_assets")).toMatchObject({ building: true });
    const on = legendEntries(["emit_assets", "wells_dim"], { theme: "dark", zoom: 12.5, tilesets: { vector_basin: {} } });
    const labels = on.find((e) => e.id === "emit_assets")!.swatches.map((s) => (s as { label?: string }).label);
    expect(on.map((e) => e.id)).toEqual(["emit_assets", "wells_dim"]);
    expect(labels).toEqual(["1 km from the plume", "Wells within 1 km", "Pads within 1 km"]);
    expect(on.find((e) => e.id === "wells_dim")!.swatches[0]).toMatchObject({ kind: "point" });
  });
});
