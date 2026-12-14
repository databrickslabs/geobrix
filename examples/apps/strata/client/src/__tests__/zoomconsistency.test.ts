// A layer draws the same features at every zoom where it is drawn, or it switches what it draws at a zoom the legend states. The tile builders
// (`lakeflow/tiles/_vector.py`: `SWITCHES`, `FIRST_ZOOM`, `WELL_DOT_ZOOM`, `WELL_DENSITY`; `_terrain.py`: `MVT_LAYERS`) hold the zooms; these tests hold the
// style and the legend to them.
import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, test } from "vitest";
import { tileCard } from "../map/featureCards";
import { legendEntries } from "../map/legend";
import { LAYER_DEFS, LAYER_SWITCHES, LAYER_TIPS, LEGEND_NOTES, ROADS_MINZOOM, WELL_DOT_ZOOM, WELL_HEX_END, WELL_HEX_FADE, WELL_HEX_OPACITY, WELL_HEX_STEPS, styleLayers, wellHexLabels } from "../map/layers";

const here = dirname(fileURLToPath(import.meta.url));
const lakeflow = resolve(here, "../../../../../notebooks/strata/lakeflow/tiles");
const builder = readFileSync(resolve(lakeflow, "_vector.py"), "utf8");
const terrain = readFileSync(resolve(lakeflow, "_terrain.py"), "utf8");
const py = (name: string): number => Number(new RegExp(`^${name} = (\\d+)`, "m").exec(builder)?.[1]);
const tilesets = { vector_basin: {}, contours: {} };
type Style = { id: string; type: string; minzoom?: number; maxzoom?: number; paint: Record<string, unknown>; "source-layer"?: string; before?: string[] };
const style = (id: string) => styleLayers(LAYER_DEFS[id], "dark") as unknown as Style[];
const entry = (id: string, zoom: number) => legendEntries([id], { theme: "dark", zoom, tilesets })[0];

/** The `SWITCHES` of the vector builder: layer to the zooms it changes at. */
function switches(): Record<string, number[]> {
  const block = /SWITCHES = \{([^}]*)\}/.exec(builder)![1];
  return Object.fromEntries([...block.matchAll(/"(\w+)": \(([^)]*)\)/g)].map((m) => [m[1], m[2].split(",").map((v) => v.trim()).filter(Boolean).map((v) => (v === "WELL_DOT_ZOOM" ? py("WELL_DOT_ZOOM") : Number(v)))]));
}

/** The H3 steps of the wells hexagons in the builder: `[first zoom, last zoom]` of each, the last of them to the dots' zoom. */
function densityZooms(): [number, number][] {
  const table = /^WELL_DENSITY = (\(.*\))$/m.exec(builder)![1].replaceAll("WELL_DOT_ZOOM", String(py("WELL_DOT_ZOOM")));
  return [...table.matchAll(/\((\d+), (\d+), \d+, [\d.]+\)/g)].map((m) => [Number(m[1]), Number(m[2])]);
}

describe("the zooms a layer changes at are the ones the legend says", () => {
  test("the dots' zoom and the roads' first zoom are the tile builder's", () => {
    expect(WELL_DOT_ZOOM).toBe(py("WELL_DOT_ZOOM"));
    expect(ROADS_MINZOOM).toBe(Number(/FIRST_ZOOM = \{"roads": (\d+)\}/.exec(builder)![1]));
  });

  test("every zoom of SWITCHES is named in the legend text of its layer (the note, and the chip's tip)", () => {
    const s = switches();
    expect(Object.keys(s).sort()).toEqual(["watersheds", "wells"]);
    for (const [layer, zooms] of Object.entries(s)) {
      for (const id of layer === "wells" ? ["wells", "wells_dim"] : [layer]) {
        for (const text of [LAYER_SWITCHES[id], LEGEND_NOTES[id], LAYER_TIPS[id]]) {
          expect(text, `${id} says its switches`).toBeTruthy();
          for (const z of zooms) expect(text, `${id}: zoom ${z} in "${text}"`).toMatch(new RegExp(`zoom ${z}\\b`));
        }
      }
    }
  });

  test("the watershed note names the levels the builder draws in each run of zooms", () => {
    const levels = [...(/WATERSHED_LEVEL_ZOOMS = \{([^}]*)\}/.exec(builder)![1]).matchAll(/(\d+): \((\d+), (\d+)\)/g)].map((m) => ({ level: Number(m[1]), lo: Number(m[2]), hi: Number(m[3]) }));
    expect(levels.map((l) => l.level)).toEqual([4, 8, 12]);
    expect(LAYER_SWITCHES.watersheds).toBe(`HUC-4 basins to zoom ${levels[0].hi}, HUC-8 sub-basins at zoom ${levels[1].lo} to ${levels[1].hi}, HUC-12 from zoom ${levels[2].lo}.`);
  });

  test("the fine contour lines and bands start at the zoom the terrain builder cuts its lease-scope layers from, and the legend names it", () => {
    const lease = [...terrain.matchAll(/MvtLayer\("(\w+)", "(\w+)", "lease", [^,]+, \(\((\d+),/g)].map((m) => ({ layer: m[1], kind: m[2], first: Number(m[3]) }));
    expect(lease.map((l) => l.layer)).toEqual(["contour_10m", "isoband_50m"]);
    for (const l of lease) {
      expect(new Set(lease.map((x) => x.first)).size, "one first zoom for the lease layers").toBe(1);
      const text = LAYER_SWITCHES[l.kind];
      expect(text, `${l.kind} says its switch`).toMatch(new RegExp(`from zoom ${l.first}\\b`));
      expect(LAYER_TIPS[l.kind]).toMatch(new RegExp(`from zoom ${l.first}\\b`));
      const fine = style(l.kind).find((x) => x["source-layer"] === l.layer)!;
      expect(fine.minzoom, `${l.layer} draws from its first zoom`).toBe(l.first);
    }
    // The bands are replaced by the fine ones around the leases (a declared switch); the lines are not: the 50 m lines stay under the 10 m ones to the last zoom.
    expect(style("isobands").find((x) => x["source-layer"] === "isoband_200m")!.maxzoom).toBe(lease[0].first);
    expect(style("contours").find((x) => x["source-layer"] === "contour_50m")!.maxzoom).toBeUndefined();
    expect(LAYER_SWITCHES.isobands).toBe(`200 m bands to zoom ${lease[0].first}; 50 m bands around the leases from zoom ${lease[0].first}.`);
  });
});

describe("the wells below z10 are counted, not sampled", () => {
  test("the hexagon steps are the builder's H3 steps, each with breaks that rise", () => {
    const zooms = densityZooms();
    expect(zooms.length).toBe(WELL_HEX_STEPS.length);
    zooms.forEach(([from], i) => expect(WELL_HEX_STEPS[i].from, `step ${i} starts where the builder's does`).toBe(from));
    WELL_HEX_STEPS.forEach((st, i) => {
      expect(st.breaks).toEqual([...st.breaks].sort((a, b) => a - b));
      if (i > 0) expect(st.from).toBe(WELL_HEX_STEPS[i - 1].to);
    });
    expect(WELL_HEX_STEPS[WELL_HEX_STEPS.length - 1].to).toBe(WELL_HEX_END);
  });

  test("the dots are all in at the dots' zoom; the hexagons are gone a quarter zoom later, under the roads and pipelines", () => {
    for (const id of ["wells", "wells_dim"]) {
      const layers = style(id);
      const dot = layers[layers.length - 1];
      const hexes = layers.slice(0, -1);
      expect(hexes).toHaveLength(WELL_HEX_STEPS.length);
      expect([dot.type, dot["source-layer"], dot.minzoom]).toEqual(["circle", "wells", WELL_DOT_ZOOM]);
      expect(dot.paint["circle-opacity"], "no fade-in: the dots are in at once").toEqual(expect.any(Number));
      hexes.forEach((h, i) => {
        expect([h.type, h["source-layer"]]).toEqual(["fill", "wells_density"]);
        expect(h.minzoom).toBe(i === 0 ? undefined : WELL_HEX_STEPS[i].from);
        expect(h.maxzoom).toBe(WELL_HEX_STEPS[i].to);
        expect(h.before).toEqual(["strata-roads", "strata-pipelines"]);
        // The fill covers at most half of what is under it, with a thin outline of its own hue.
        const opacity = h.paint["fill-opacity"];
        expect(Array.isArray(opacity) ? (opacity as number[])[4] : opacity).toBeLessThanOrEqual(0.5);
        expect(h.paint["fill-outline-color"]).toMatch(/^rgba\(/);
      });
      // The last step fades out across the dots' zoom: half covered at the dots' zoom, none a quarter zoom after it.
      expect(hexes[hexes.length - 1].paint["fill-opacity"]).toEqual(["interpolate", ["linear"], ["zoom"], WELL_HEX_FADE, WELL_HEX_OPACITY, WELL_HEX_END, 0]);
      expect(WELL_HEX_FADE).toBeLessThan(WELL_DOT_ZOOM);
      expect(WELL_HEX_END - WELL_DOT_ZOOM).toBeLessThanOrEqual(0.25);
      // Every zoom of the map draws wells: the hexagons run into the dots' zoom.
      expect(hexes[hexes.length - 1].maxzoom!).toBeGreaterThan(dot.minzoom!);
    }
  });

  test("the first class of each step is nearly clear and the classes darken", () => {
    for (const h of style("wells").slice(0, -1)) {
      const fill = h.paint["fill-color"] as unknown[];
      expect(fill.slice(0, 2)).toEqual(["step", ["get", "d"]]);
      const alphas = fill.filter((v) => typeof v === "string" && v.startsWith("rgba")).map((v) => Number(/,([\d.]+)\)$/.exec(v as string)![1]));
      expect(alphas).toHaveLength(5);
      expect(alphas[0]).toBeLessThanOrEqual(0.05);
      expect(alphas).toEqual([...alphas].sort((a, b) => a - b));
      expect(fill.filter((v) => typeof v === "number")).toHaveLength(4);
    }
  });

  test.each([5.5, 6.9, 7.5, 8.5, 9.5])("at z%s the legend names the five classes of the step in view, with its own breaks", (zoom) => {
    const step = WELL_HEX_STEPS.find((s) => zoom >= s.from && zoom < s.to)!;
    const e = entry("wells", zoom);
    expect(e.swatches.map((s) => s.kind)).toEqual(["fill", "fill", "fill", "fill", "fill"]);
    expect(e.swatches.map((s) => (s as { label?: string }).label)).toEqual(wellHexLabels(step.breaks));
    expect(e.note).toBe(LAYER_SWITCHES.wells);
    expect(e.outOfRange).toBe(false);
  });

  test("the legend has the dot from z10, with the hexagons still named until they are gone", () => {
    expect(entry("wells", 10.1).swatches.map((s) => s.kind)).toEqual(["fill", "fill", "fill", "fill", "fill", "point"]);
    for (const zoom of [10.25, 12, 15]) expect(entry("wells", zoom).swatches.map((s) => s.kind)).toEqual(["point"]);
  });

  test("the card of a hexagon says how many wells it counts", () => {
    expect(tileCard("wells_density", { n: 1204, d: 5.01 })).toEqual({ layer: "wells", title: "1,204 wells", rows: [{ l: "In this hexagon", v: "1,204" }, { l: "Per square km", v: "5.01" }] });
    expect(tileCard("wells_density", { n: 1, d: 1.16 })?.title).toBe("1 well");
  });
});
