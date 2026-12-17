// The legend is made from the layer definitions: every style layer is named by an entry, every colour of a swatch is a colour of its paint (and every colour
// of a paint is in a swatch), and the symbols follow the zoom the way the style does.
import { describe, expect, test } from "vitest";
import { colorsOf, isCover, legendEntries, numberAt, photoCovered, type LegendEntry, type Swatch } from "../map/legend";
import acts from "../../../content/acts.yaml?raw";
import { COUNTY_STYLE, DATA_LEGEND, DRAWN_PARTS, LAYER_DEFS, LEASE_CONTENTS, LAYER_LABELS, LEGEND_SKIP, PALETTE, RASTER_LEGEND, screeningRamp, styleLayers, type MapTheme } from "../map/layers";

const ALL = Object.keys(LAYER_DEFS);
const tilesets = Object.fromEntries(Object.values(LAYER_DEFS).flatMap((d) => (d.tileset ? [[d.tileset, {}]] : [])));
const entries = (theme: MapTheme, zoom: number, ids = ALL, more: Partial<Parameters<typeof legendEntries>[1]> = {}) => legendEntries(ids, { theme, zoom, tilesets, ...more });
type Paint = Record<string, unknown>;
const styleOf = (id: string, theme: MapTheme) => styleLayers(LAYER_DEFS[id], theme) as unknown as { id: string; type: string; paint: Paint }[];

function swatchColors(e: LegendEntry): string[] {
  return e.swatches.flatMap((s: Swatch) => (s.kind === "fill" ? [s.color, ...(s.outline ? [s.outline] : [])] : s.kind === "line" ? [s.color] : s.kind === "point" ? [s.color, s.stroke] : s.kind === "class" ? [s.color] : s.kind === "ramp" ? s.stops.map((x) => x.color) : []));
}

describe("the legend", () => {
  test.each(["dark", "light"] as const)("every style layer of every layer is named by an entry, in the %s theme", (theme) => {
    const es = entries(theme, 10);
    for (const id of ALL) {
      const styled = styleOf(id, theme).map((l) => l.id);
      if (!styled.length) continue;
      // The photo of the two counties lies under the photo of a window and is listed with it: one entry, which turns both off.
      const e = es.find((x) => x.id === id) ?? (id === "imagery_aoi_s" ? es.find((x) => x.id === "imagery") : undefined);
      expect(e, `${id} has an entry`).toBeTruthy();
      if (id === "imagery_aoi_s") expect(e!.styleIds).toContain(styled[0]);
      else expect(e!.styleIds, id).toEqual(id === "imagery" ? [...styled, "strata-imagery_aoi_s"] : styled);
      expect(e!.label, id).toBe(id === "imagery_aoi_s" ? LAYER_LABELS.imagery : (LAYER_LABELS[id] ?? id));
    }
  });

  test.each(["dark", "light"] as const)("every swatch colour is a colour of its layer's paint, and every colour of the paint is in a swatch (%s)", (theme) => {
    // Both zooms of the pieces that change at z12.
    for (const zoom of [10, 13]) {
      for (const e of entries(theme, zoom)) {
        if (DATA_LEGEND.includes(e.id)) continue; // drawn on the deck with no style layer: its colours are the county colours, held by the last test
        const here = styleOf(e.id, theme).filter((l) => !LEGEND_SKIP.includes(l.id));
        const paint = here.flatMap((l) => ["fill-color", "line-color", "circle-color", "circle-stroke-color", "hillshade-shadow-color", "hillshade-highlight-color"].flatMap((k) => colorsOf(l.paint[k])));
        const swatch = swatchColors(e);
        const raster = RASTER_LEGEND[e.id];
        const allowed = new Set([...paint, ...(raster && raster.kind === "class" ? raster.classes.map((c) => c.color) : raster && raster.kind === "ramp" ? raster.stops.map((s) => s.color) : [])]);
        if (e.id === "screening") for (const c of Object.values(screeningRamp(theme))) allowed.add(c);
        for (const c of swatch) expect(allowed.has(c), `${e.id} at z${zoom}: the swatch colour ${c} is in the paint`).toBe(true);
        if (e.id === "screening") continue;
        // Contours and bands draw one piece at a time: the colours of the pieces in range.
        const zooms = (x: unknown) => x as { minzoom?: number; maxzoom?: number };
        for (const l of here.filter((x) => (zooms(x).minzoom === undefined || zoom >= zooms(x).minzoom!) && (zooms(x).maxzoom === undefined || zoom < zooms(x).maxzoom!))) {
          for (const k of ["fill-color", "line-color", "circle-color"]) for (const c of colorsOf(l.paint[k])) expect(swatch, `${e.id}/${l.id}: ${c} is in a swatch`).toContain(c);
        }
      }
    }
  });

  test("a point is drawn at its radius, a line at its width, as the style gives them at the zoom", () => {
    // From z10 the wells are dots (below it, hexagons: the test of the wells legend); the legend shows the pieces the map draws at the zoom.
    const wells = (z: number) => entries("dark", z, ["wells"])[0].swatches.find((s) => s.kind === "point") as Extract<Swatch, { kind: "point" }>;
    const paint = styleOf("wells", "dark").find((l) => l.type === "circle")!.paint;
    expect(wells(10).radius).toBeCloseTo(numberAt(paint["circle-radius"], 10));
    expect(wells(15).radius).toBeCloseTo(numberAt(paint["circle-radius"], 15));
    expect(wells(15).radius).toBeGreaterThan(wells(10).radius);
    expect(wells(10).color).toBe(PALETTE.dark.lava);
    const pipes = (z: number) => (entries("dark", z, ["pipelines"])[0].swatches[0] as Extract<Swatch, { kind: "line" }>).width;
    expect(pipes(12)).toBeGreaterThan(pipes(5));
    expect((entries("dark", 8, ["watersheds"])[0].swatches[0] as Extract<Swatch, { kind: "fill" }>).dash).toEqual([3, 2]);
  });

  test("the classes of a layer are named in the order the style names their colours", () => {
    const surface = entries("dark", 9, ["surface"])[0];
    const L = PALETTE.dark.land;
    expect(surface.label).toBe("Public and trust land");
    expect(surface.swatches.map((s) => [(s as { color: string }).color, (s as { label?: string }).label])).toEqual([
      [PALETTE.dark.gold, "BLM New Mexico, the largest polygon"],
      [L.blm, "BLM"],
      [L.federal, "Other federal"],
      [L.nmTrust, "NM State Trust"],
      [L.psf, "TX PSF (GLO)"],
      [L.university, "University Lands"],
      [PALETTE.dark.mint, "Other"],
      [L.psf, "TX PSF minerals (surface sold)"],
    ]);
    // The minerals are an outline only, dashed; the Texas note is under the symbols.
    expect(surface.swatches[surface.swatches.length - 1]).toMatchObject({ kind: "line", dash: [4, 3] });
    expect(surface.note).toBe("Texas has little federal land; state and university trust land is shown instead");
    const change = entries("dark", 13, ["change"])[0];
    expect(change.swatches.map((s) => (s as { label?: string }).label)).toEqual(["pad, no well on record", "New pad", "Other new ground"]);
    expect(change.swatches.map((s) => (s as { color: string }).color)).toEqual([PALETTE.dark.gold, PALETTE.dark.lava, PALETTE.dark.coral]);
    expect(entries("dark", 13, ["viewshed"])[0].swatches.map((s) => (s as { label: string }).label)).toEqual(["Visible from the pad", "Not visible"]);
    expect(entries("dark", 13, ["slope"])[0].swatches[0]).toMatchObject({ kind: "class", label: "Grade of 10% or more" });
  });

  test("the relief of the two counties says 1 m, and the basin's note names no gap", () => {
    const aoi = entries("dark", 13, ["relief_aoi_s"])[0];
    expect(aoi.swatches[0]).toMatchObject({ kind: "ramp", unit: "1 m elevation" });
    expect(entries("dark", 13, ["relief_basin"])[0].note).not.toMatch(/far south|enlarged/);
  });

  test("a layer the step draws as an outline only has outline symbols, no fill", () => {
    const fills = (o: Partial<Parameters<typeof legendEntries>[1]>) => entries("dark", 15, ["change"], o)[0];
    expect(fills({}).swatches.every((s) => s.kind === "fill")).toBe(true);
    const e = fills({ outlineOnly: ["change"] });
    // The same three classes, in the same colours, each as a line; the style layers the legend turns off with the entry are still all of them.
    expect(e.swatches.every((s) => s.kind === "line")).toBe(true);
    expect(e.swatches.map((s) => (s as { color: string }).color)).toEqual([PALETTE.dark.gold, PALETTE.dark.lava, PALETTE.dark.coral]);
    expect(e.swatches.map((s) => (s as { label?: string }).label)).toEqual(fills({}).swatches.map((s) => (s as { label?: string }).label));
    expect(e.styleIds).toEqual(fills({}).styleIds);
    // Another layer of the step keeps its fill.
    expect(entries("dark", 15, ["change_aoi_s"], { outlineOnly: ["change"] })[0].swatches.every((s) => s.kind === "fill")).toBe(true);
  });

  test("a layer that has a zoom range says it, and is dimmed where the map is outside it", () => {
    const roads = (z: number) => entries("dark", z, ["roads"])[0];
    expect(roads(7).zooms).toBe("from z9");
    expect(roads(7).outOfRange).toBe(true);
    expect(roads(10).outOfRange).toBe(false);
    // The contours: the 50 m lines over the basin to the last zoom, the 10 m lines over them around the leases from z12; the legend shows the pieces the map draws.
    const c = (z: number) => entries("dark", z, ["contours"])[0].swatches.map((s) => (s as { label?: string }).label);
    expect(c(10)).toEqual(["50 m lines"]);
    expect(c(13)).toEqual(["50 m lines", "10 m lines, around the leases"]);
    expect(entries("dark", 10, ["isobands"])[0].swatches.every((s) => (s as { label?: string }).label?.startsWith("200 m") ?? false)).toBe(true);
  });

  test("no layer says its level-of-detail band: a band only simplifies the geometry, so it is not a switch", () => {
    for (const [z, id] of [[6.5, "surface"], [9, "surface"], [12.4, "watersheds"], [14, "pipelines"], [10, "roads"], [12, "wells"]] as const) expect(entries("dark", z, [id])[0].lod, `${id} at z${z}`).toBeUndefined();
  });

  test("a layer from tiles that start above the floor says its first zoom, from the header of its tileset", () => {
    const at = (id: string, zoom: number, info: Record<string, unknown>) => legendEntries([id], { theme: "dark", zoom, tilesets: { [LAYER_DEFS[id].tileset as string]: info } })[0];
    // 256 px picture tiles draw a level from half a zoom before it; the vector tiles from their own zoom.
    expect(at("imagery", 13, { type: "webp", minzoom: 12 })).toMatchObject({ zooms: "from z11.5", outOfRange: false });
    expect(at("imagery", 10, { type: "webp", minzoom: 12 })).toMatchObject({ zooms: "from z11.5", outOfRange: true });
    expect(at("slope", 9, { type: "png", minzoom: 8 }).zooms).toBe("from z7.5");
    expect(at("change", 11, { type: "mvt", minzoom: 10 }).zooms).toBe("from z10");
    // Tiles that start at the floor of the map, or a header that does not say, give no hint; a style's own range is kept.
    expect(at("surface", 7, { type: "mvt", minzoom: 5 }).zooms).toBeUndefined();
    expect(at("imagery", 13, {}).zooms).toBeUndefined();
    expect(at("lrm", 15, { type: "webp", minzoom: 14 }).zooms).toBe("from z13.5");
    expect(at("roads", 7, { type: "mvt", minzoom: 5 }).zooms).toBe("from z9");
  });

  test("a layer whose tiles are not there yet is listed as building, with no symbols, and nothing is drawn for it", () => {
    const es = legendEntries(["slope_aoi_s", "slope"], { theme: "dark", zoom: 10, tilesets: { slope: {} } });
    const aoi = es.find((e) => e.id === "slope_aoi_s")!;
    expect(aoi).toMatchObject({ building: true, swatches: [], toggle: false });
    expect(es.find((e) => e.id === "slope")!.building).toBe(false);
    // Any layer from tiles is building while its archive is missing, optional or not: the app never draws a layer it has no real archive for.
    expect(legendEntries(["hillshade"], { theme: "dark", zoom: 10, tilesets: {} })[0]).toMatchObject({ building: true, swatches: [], toggle: false });
  });

  test("a click is a toggle: a hidden layer keeps its entry, marked off", () => {
    const e = legendEntries(["wells", "roads"], { theme: "dark", zoom: 10, tilesets, hidden: ["wells"] });
    expect(e.find((x) => x.id === "wells")).toMatchObject({ hidden: true, toggle: true });
    expect(e.find((x) => x.id === "roads")!.hidden).toBe(false);
  });

  test("the surface is drawn from public_land, and from federal_land too while a tileset still has that name", () => {
    const layers = styleLayers(LAYER_DEFS.surface, "dark") as unknown as { id: string; "source-layer"?: string }[];
    const bySource = (name: string) => layers.filter((l) => l["source-layer"] === name).map((l) => l.id);
    expect(bySource("public_land")).toEqual(["strata-surface-fill", "strata-surface-line", "strata-surface-minerals"]);
    expect(bySource("federal_land")).toEqual(["strata-surface-fill-legacy", "strata-surface-line-legacy"]);
    // The class colours are distinct from each other and from the hero gold, in both themes.
    for (const theme of ["dark", "light"] as const) {
      const c = Object.values(PALETTE[theme].land);
      expect(new Set([...c, PALETTE[theme].gold]).size).toBe(6);
    }
  });

  test("the top of the stack is listed first", () => {
    const orders = entries("dark", 10).map((e) => LAYER_DEFS[e.id].order);
    expect(orders).toEqual([...orders].sort((a, b) => b - a));
  });
});

describe("the legend never lists what the mode hides", () => {
  test("a relief, infrared or NDVI picture that has its tiles covers the photo; a layer without them, or any other layer, does not", () => {
    for (const id of ["lrm", "lrm_naip", "cir_2012", "cir_2024", "ndvi_2012", "ndvi_2024"]) expect(isCover(id), id).toBe(true);
    for (const id of ["imagery", "hillshade", "slope", "wells", "tl_2024", "change", "terrain"]) expect(isCover(id), id).toBe(false);
    expect(photoCovered(["imagery", "lrm"], { naip: {}, lrm: {} })).toBe(true);
    expect(photoCovered(["imagery", "ndvi_2024"], { naip: {}, ndvi_2024: {} })).toBe(true);
    expect(photoCovered(["imagery", "lrm"], { naip: {} })).toBe(false);
    expect(photoCovered(["imagery", "hillshade"], { naip: {}, hillshade: {} })).toBe(false);
  });
});

describe("every layer a step draws has a legend entry", () => {
  const drawn = [...new Set([...acts.matchAll(/layers:\s*\[([^\]]*)\]/g)].flatMap((m) => m[1].split(",").map((x) => x.trim())).filter(Boolean).concat(LEASE_CONTENTS))];
  // Every layer has an entry: a layer drawn on the deck (the gauges, the pad, the scale points) or by the second map of the swipe has its own symbols.
  const nameless = (_id: string) => false;

  test.each(drawn.filter((id) => LAYER_DEFS[id] && !nameless(id)))("%s, named by a step, is listed with the data present", (id) => {
    const es = legendEntries([id], { theme: "dark", zoom: 10, tilesets, hasData: () => true });
    expect(es.map((e) => e.id), `${id} has no entry: a layer that draws nothing a style names must be in DATA_LEGEND`).toEqual([id]);
    expect(es[0].building).toBe(false);
  });

  test("a layer that has no style layer of its own is in DATA_LEGEND, with symbols for what it draws; none is left out by having no style", () => {
    const styleless = Object.values(LAYER_DEFS).filter((d) => !nameless(d.id) && styleLayers(d, "dark").length === 0).map((d) => d.id);
    expect(styleless.sort()).toEqual([...DATA_LEGEND].sort());
  });

  test.each(["dark", "light"] as const)("the gauges are listed with the colour of each trend, from the table the dots read (%s)", async (theme) => {
    const { trendColor } = await import("../map/liveGauges");
    const [e] = legendEntries(["gauges"], { theme, zoom: 8, tilesets, hasData: () => true });
    expect(e.building).toBe(false);
    expect(e.note).toMatch(/ring marks a new reading/);
    const rgbOf = (c: string) => [1, 3, 5].map((i) => parseInt(c.slice(i, i + 2), 16));
    const dots = e.swatches.filter((s) => s.kind === "point") as Extract<Swatch, { kind: "point" }>[];
    expect(dots.map((d) => d.label)).toEqual(["Falling", "Rising", "Steady, or no trend yet"]);
    expect(dots.map((d) => rgbOf(d.color))).toEqual([trendColor("falling", theme), trendColor("rising", theme), trendColor(null, theme)].map((c) => [...c]));
    // it is on the entry of a step that draws it, and counted in the legend's badge with the rest
    expect(legendEntries(["roads", "gauges"], { theme, zoom: 8, tilesets, hasData: () => true }).map((x) => x.id)).toContain("gauges");
  });

  test("the two counties each have their own symbol and name, and the colours differ in both themes", () => {
    for (const theme of ["dark", "light"] as const) {
      const [e] = legendEntries(["scale_change"], { theme, zoom: 8, tilesets, hasData: () => true });
      const lines = e.swatches.filter((s) => s.kind === "fill") as Extract<Swatch, { kind: "fill" }>[];
      expect(lines.map((l) => l.label)).toEqual(COUNTY_STYLE.map((k) => k.label));
      expect(new Set(lines.map((l) => l.color)).size).toBe(COUNTY_STYLE.length);
      expect(e.zooms, "a data layer has no zoom range of its own").toBeUndefined();
      expect(e.swatches.some((s) => s.kind === "point")).toBe(true);
    }
  });
});

describe("the legend as a list of layers a presenter can switch", () => {
  const ids = ["roads", "surface", "wells"];
  const roles = (story?: string[], context?: string[]) => legendEntries(ids, { theme: "dark", zoom: 12, tilesets, story, context });

  test("with a story named, each entry has a role and the entries are grouped: the point, then what supports it, then the ground", () => {
    const es = roles(["wells"], ["roads", "surface"]);
    expect(es.map((e) => [e.id, e.role])).toEqual([["wells", "story"], ["roads", "context"], ["surface", "context"]]);
    expect(roles(["surface"], ["roads"]).map((e) => [e.id, e.role])).toEqual([["surface", "story"], ["wells", "support"], ["roads", "context"]]);
  });

  test("a layer named in neither list supports the point, and with no story there are no roles and the stack order stands", () => {
    expect(roles(["wells"]).find((e) => e.id === "roads")!.role).toBe("support");
    const plain = roles();
    expect(plain.every((e) => e.role === undefined)).toBe(true);
    const orders = plain.map((e) => LAYER_DEFS[e.id].order);
    expect(orders).toEqual([...orders].sort((a, b) => b - a));
  });

  test("a layer the map draws apart from its style layers can be switched: the deck's wells, the gauges, the pad, the counties, the older flight, the lifted ground", () => {
    for (const [id, part] of Object.entries(DRAWN_PARTS)) {
      const e = legendEntries([id], { theme: "dark", zoom: 10, tilesets, hasData: () => true }).find((x) => x.id === id);
      expect(e, id).toBeTruthy();
      expect(e!.drawn, id).toEqual(part);
      expect(e!.toggle, `${id} has a switch`).toBe(true);
    }
  });

  test("a layer with no archive yet is building and has no switch, even where it has drawn parts", () => {
    expect(legendEntries(["naip2012"], { theme: "dark", zoom: 10, tilesets: {} })[0]).toMatchObject({ building: true, toggle: false });
  });

  test("the pad of the viewshed has the symbols it is drawn with: the dot, and the edge of the ground that was looked at", () => {
    const [e] = legendEntries(["viewshed_pad"], { theme: "dark", zoom: 10, tilesets, hasData: () => true });
    expect(e.swatches.map((s) => s.kind)).toEqual(["point", "line"]);
  });
});

describe("the order of the legend's groups", () => {
  const opts = { theme: "dark" as const, zoom: 12, tilesets: { vector_basin: {} } as never, hasData: () => true };
  const roles = (ids: string[], o: Record<string, unknown>) => legendEntries(ids, { ...opts, ...o }).map((e) => `${e.role}:${e.id}`);

  test("the answer, the point of the step, the supporting layers, then what was added, then the context", () => {
    expect(roles(["answer", "roads", "surface", "wells", "pipelines", "watersheds"], { story: ["wells"], context: ["roads"], added: ["watersheds"], answerShapes: ["outline"] })).toEqual([
      "agent:answer",
      "story:wells",
      "support:pipelines",
      "support:surface",
      "added:watersheds",
      "context:roads",
    ]);
  });

  test("the layers the Genie Agent turned on are in the added group, above the context", () => {
    const e = legendEntries(["roads", "wells", "gauges"], { ...opts, story: ["wells"], context: ["roads"], added: ["gauges"], addedByGenie: ["gauges"] });
    expect(e.map((x) => x.role)).toEqual(["story", "added", "context"]);
    expect(e[1].by).toBe("genie");
  });

  test("a step with no roles has no groups but the added one, last", () => {
    expect(roles(["roads", "surface", "wells"], { added: ["surface"] })).toEqual(["undefined:wells", "undefined:roads", "added:surface"]);
  });
});
