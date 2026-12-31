import type { TileSource } from "../shell/Footer";
import { tileUrls } from "./pmtilesSource";
import type { TilesetInfo } from "../shared";
import { CLASSES_IN_WORDS } from "./screeningClasses";

/** How much taller the lifted ground is drawn than it is: Lease B's breaks climb 57 m over a 20 km view, so the form needs 5 times to read. The terrain step says the number (a test keeps them equal). */
export const TERRAIN_EXAGGERATION = 5;

/** The colour of the slope tiles (coral) and its legend chip. */
export const SLOPE_COLOR = "#ff8a73";
export const SLOPE_LEGEND = "slope > 10%";

/** The ramp of the screened cells: from few classes to all eight. */
export function screeningRamp(theme: MapTheme): { low: string; mid: string; high: string } {
  const c = PALETTE[theme];
  return { low: c.blue, mid: c.gold, high: c.lava };
}

/** The colour of a change polygon that is a pad with no well record within 100 m, and its legend chip. */
export const NO_WELL_LEGEND = "pad, no well on record";

/** The roads layer of the vector tileset starts at z9, so a legend chip for it has nothing to name below that. */
export const ROADS_MINZOOM = 9;
export const ROADS_LEGEND = "roads";

/**
 * The wells are counted in hexagons below this zoom (`wells_density`: every well of an H3 cell, `n`, and wells per square km, `d`) and drawn as a dot each from it
 * (`wells`). The tile builder's `WELL_DOT_ZOOM`: a test keeps the two equal. The dots are in the tiles of this zoom and not before, so this is the first zoom
 * they can be drawn. The hexagons hold their full strength to it, so a well is never on the map as neither; from it the two cross-fade: the dots come in over
 * the quarter zoom to `WELL_DOT_FULL`, the hexagons go out over the half zoom to `WELL_HEX_END`, and the dots are all in before the hexagons are gone.
 */
export const WELL_DOT_ZOOM = 10;
export const WELL_DOT_FULL = 10.25;
export const WELL_HEX_FADE = WELL_DOT_ZOOM;
export const WELL_HEX_END = 10.5;
/**
 * The hexagons by H3 step: the zooms of the tile builder's `WELL_DENSITY` (the map zoom the step starts at, and where it ends), the area of one cell in square km
 * (`km2`, the builder's too: a test keeps them equal), and where each of the five classes starts in wells per square km. The breaks are the 20th, 40th, 60th and
 * 80th percentile of the real cells of the basin at that step, rounded to plain numbers, so every class is used at every zoom (the share of the cells in each is
 * 12 to 29 %): a cell's density depends on the cell size, so one set of breaks would turn the map into a blanket at one step and an empty one at another.
 * The first class holds every cell below the first break, down to the cell of one well (`1 / km2`), and it is drawn: a hexagon that holds a well is on the map.
 */
export const WELL_HEX_STEPS: { from: number; to: number; km2: number; breaks: [number, number, number, number] }[] = [
  { from: 5, to: 7, km2: 294.94, breaks: [0.1, 0.5, 2.5, 5] },
  { from: 7, to: 8, km2: 42.16, breaks: [0.2, 1, 3, 6] },
  { from: 8, to: 9, km2: 6.02, breaks: [0.5, 1.5, 3.5, 7] },
  { from: 9, to: WELL_HEX_END, km2: 0.86, breaks: [1.2, 2.5, 5, 10] },
];
/** The opacity of each class of the hexagons, in the one colour: the first class, the cells of the fewest wells, is drawn too, only the lightest. */
export const WELL_HEX_ALPHA = [0.38, 0.5, 0.65, 0.82, 1];
/** How much of the map the hexagons cover at most; the basemap and the land show through. */
export const WELL_HEX_OPACITY = 0.45;

const rgba = (hex: string, alpha: number): string => {
  const n = parseInt(hex.slice(1), 16);
  return `rgba(${(n >> 16) & 255},${(n >> 8) & 255},${n & 255},${alpha})`;
};

/** The words for each class of a step of the hexagons (the legend). */
export const wellHexLabels = (breaks: readonly number[]): string[] => [`under ${breaks[0]} per km²`, ...breaks.slice(0, -1).map((b, i) => `${b} to ${breaks[i + 1]}`), `${breaks[breaks.length - 1]} or more`];

/** The `fill-color` of the hexagons of a step: a step over `d` through its breaks, in one colour at five opacities. */
export function wellDensityColor(color: string, breaks: readonly number[]): unknown[] {
  return ["step", ["get", "d"], rgba(color, WELL_HEX_ALPHA[0]), ...breaks.flatMap((at, i) => [at, rgba(color, WELL_HEX_ALPHA[i + 1])])];
}

/** The style layers of the wells of a tileset: the hexagons (a layer for each H3 step, below the roads and pipelines) and the dots (from the dots' zoom). `dot` is the opacity of the dots. */
function wellPieces(id: string, source: string, color: string, edge: string, dot: number, radius: unknown[], strokeWidth: number): Record<string, unknown>[] {
  const hexes = WELL_HEX_STEPS.map((st, i) => {
    const last = i === WELL_HEX_STEPS.length - 1;
    return {
      id: `${id}-density-${st.from}`,
      type: "fill",
      source,
      "source-layer": "wells_density",
      ...(i > 0 ? { minzoom: st.from } : {}),
      maxzoom: st.to,
      // Drawn under the roads and the pipelines wherever the step has them (the controller adds it before the first of these that is there).
      before: ["strata-roads", "strata-pipelines", "strata-pipelines_dim"],
      paint: {
        "fill-color": wellDensityColor(color, st.breaks),
        "fill-outline-color": rgba(color, 0.45),
        "fill-opacity": last ? ["interpolate", ["linear"], ["zoom"], WELL_HEX_FADE, WELL_HEX_OPACITY, WELL_HEX_END, 0] : WELL_HEX_OPACITY,
      },
    };
  });
  return [
    ...hexes,
    {
      id,
      type: "circle",
      source,
      "source-layer": "wells",
      minzoom: WELL_DOT_ZOOM,
      paint: {
        "circle-color": color,
        "circle-radius": radius,
        "circle-stroke-color": edge,
        "circle-stroke-width": strokeWidth,
        // In over the quarter zoom after the tiles that hold them are loaded, while the hexagons go out (they are all in before the hexagons are gone).
        "circle-opacity": ["interpolate", ["linear"], ["zoom"], WELL_DOT_ZOOM, 0, WELL_DOT_FULL, dot],
        "circle-stroke-opacity": ["interpolate", ["linear"], ["zoom"], WELL_DOT_ZOOM, 0, WELL_DOT_FULL, 1],
      },
    },
  ];
}

export type MapTheme = "dark" | "light";

/** The opacity of a raster layer a step names in `quiet` (acts.yaml): ground the point of the step stands on, so it shows the basemap through it. */
export const QUIET_OPACITY = 0.4;

/**
 * The colours are the Hub tokens (tokens.css) written out: a map paint cannot read a CSS variable.
 * The light set is the darker tint of each token, so a stroke keeps 3:1 against the light stage.
 */
export interface Palette {
  lava: string;
  gold: string;
  mint: string;
  lilac: string;
  blue: string;
  coral: string;
  /** A muted grey-blue, for the roads: they are context, so they stay quieter than the layers the story is about. */
  road: string;
  /** The owner classes of the public and trust land: BLM, other federal land, New Mexico State Trust, Texas PSF (GLO) and University Lands. The hero polygon keeps the gold. */
  land: { blm: string; federal: string; nmTrust: string; psf: string; university: string };
  /** The widths grow on the light stage, where a thin line of a mid colour fades. */
  lineBoost: number;
  aoi: [number, number, number];
  well: [number, number, number];
  wellEdge: [number, number, number];
}

export const PALETTE: Record<MapTheme, Palette> = {
  dark: {
    lava: "#ff3621",
    gold: "#e8c46a",
    mint: "#98c9b8",
    lilac: "#c8b6e2",
    blue: "#4aaeea",
    coral: "#ff8a73",
    road: "#8fa4a9",
    land: { blm: "#c8a96a", federal: "#8c6bb1", nmTrust: "#4c9f70", psf: "#d1495b", university: "#2e86c1" },
    lineBoost: 1,
    aoi: [0xe8, 0xc4, 0x6a],
    well: [0xff, 0xf1, 0xc2],
    wellEdge: [0xff, 0x36, 0x21],
  },
  light: {
    lava: "#b42a14",
    gold: "#7a5a0e",
    mint: "#2f7d68",
    lilac: "#6f56a8",
    blue: "#1f6488",
    coral: "#8f2210",
    road: "#5f6f73",
    land: { blm: "#8f7230", federal: "#6f4a96", nmTrust: "#2f7d4f", psf: "#b02a3d", university: "#1f6ca3" },
    lineBoost: 1.6,
    aoi: [0x7a, 0x5a, 0x0e],
    well: [0xff, 0xff, 0xff],
    wellEdge: [0xb4, 0x2a, 0x14],
  },
};

/**
 * What names one feature of a tile layer across the tile boundaries, by the layer's own name: the properties the highlight filters on, so every piece of the feature
 * is marked and not just the piece in the tile that was clicked. A layer with an id has that one property; a layer without one has every property its tiles carry
 * (less `hero`, which the tile builder derives from the feature's id): a parcel's name, class, manager and acres, a pipeline's type and operator, a road's class.
 * Where those are not unique the mark takes every piece with the same record, which for a pipeline is that operator's line system. The layers with no entry have nothing
 * that names one feature: the aggregates, whose properties are counts shared by many (`wells_density` hexagons, `contour_*` lines, `isoband_*` bands), and the roads, whose one
 * property is their class (a key on it would light every road of the class, not the one picked). The highlight is then the geometry of the piece that was picked, as it is for a well below the zoom that carries `well_id`. The keys are the tile builder's properties (`lakeflow/tiles`: `_vector.py`, `_change.py`, `_emit.py`).
 */
export const HIGHLIGHT_KEYS: Record<string, string[]> = {
  watersheds: ["huc"],
  public_land: ["name", "owner_class", "owner_name", "acres"],
  federal_land: ["name", "mang_name", "acres"],
  pipelines: ["pipeline_type", "operator"],
  change: ["id"],
  emit_plumes: ["emit_id"],
  wells: ["well_id"],
};

/**
 * The colours of the highlight of a picked feature, by theme. The theme's accent (the lava and coral of `--accent-text` in tokens.css) is the colour of the data the
 * map draws (wells, new pads, plumes), so a line in it vanishes into them: the line is the stage's high-contrast ink instead, the same cream on the dark stage and
 * ink on the light one as the outline of a ranked cell (`strata-screening-pick`), with a casing of the stage's own colour round it so it reads on a photo and on the gray alike.
 * The glow and the lift of the fill are the accent.
 */
export const SELECT_COLORS: Record<MapTheme, { line: string; casing: string; glow: string }> = {
  dark: { line: "#fff6c9", casing: "#0f1e24", glow: "#ff8a73" },
  light: { line: "#111418", casing: "#ffffff", glow: "#b42a14" },
};

/** A layer the act script names: where its tiles are, and how they are drawn. */
export interface LayerDef {
  id: string;
  /** The tileset that holds it; none for layers that draw from live data. */
  tileset?: string;
  /** `compare`: the picture the second map shows on the left of the swipe, not a layer of the main map. */
  /** `relief`: the shading of terrain-RGB tiles alone, with the ground left flat. */
  kind: "vector" | "raster" | "dem" | "relief" | "compare" | "cells" | "points" | "assets" | "none";
  sourceLayer?: string;
  /** Stacking order, bottom first. */
  order: number;
  /** Not made yet in every deployment: with no tiles for it, it is not drawn and has no legend chip, and nothing is wrong. */
  optional?: boolean;
}

/** The tile layer name the surface had before it held the trust land. */
export const LEGACY_SURFACE = "federal_land";

/** The owner classes of the surface tiles, in the order the legend lists them, with the class that is only outlined (the surface is sold, the minerals are not). */
export const OWNER_CLASSES = ["BLM", "Other federal", "NM State Trust", "TX PSF (GLO)", "University Lands"] as const;
export const MINERALS_CLASS = "TX PSF minerals (surface sold)";
export const TEXAS_NOTE = "Texas has little federal land; state and university trust land is shown instead";

/** The methane ramp of the EMIT tiles (`lakeflow/tiles/_emit.py` RAMP): ppm·m, with the alpha of each stop; a test keeps it equal. */
export const EMIT_RAMP: [number, [number, number, number], number][] = [[0, [254, 224, 139], 0], [100, [254, 224, 139], 150], [300, [253, 141, 60], 200], [900, [215, 48, 39], 225], [2400, [165, 0, 38], 240], [5000, [103, 0, 13], 255]];
export const EMIT_UNIT = "ppm·m";

/** The tile series of the NAIP flights over Lease A: a folder of one archive for each flight and a `series.json` root (`tiles/naip_lease_a/`). */
export const FLIGHT_SERIES = "naip_lease_a";
/**
 * The flights of the series, every two years; the bands step draws the first and the last. The page starts with these seven and replaces them with the steps of
 * the series root once it has read it (`loadFlightYears`, which calls `applyFlightYears`); the array is changed in place, so every reader sees the same years.
 */
export const FLIGHT_YEARS: number[] = [2012, 2014, 2016, 2018, 2020, 2022, 2024];
/**
 * The flights the bands step tells its story with (`story: [rgb_2012, rgb_2024, ...]` in `content/acts.yaml`, next to the false-colour and NDVI tiles that exist only for
 * these two years). They stay as layers whatever the series root lists: with no tiles for one the layer is optional, so it is not drawn and the legend says it is building.
 */
export const STORY_FLIGHT_YEARS: readonly number[] = [2012, 2024];
/** The tileset of one flight: the series and its token (the year), the name the tile routes, the engines and the catalog know (`naip_lease_a_2018` is the step `naip_lease_a/2018`). */
export const flightTileset = (year: number): string => `${FLIGHT_SERIES}_${year}`;
/** The layer id of the true-colour picture of a flight in the bands switch. */
export const rgbLayer = (year: number): string => `rgb_${year}`;
/** The map zoom the local relief starts at: its archive starts at level 14 (`lrm`, `lrm_naip`), and a 256 px raster source draws a level from half a zoom before it (MapLibre rounds the zoom of a raster source). */
export const LRM_FIRST_ZOOM = 13.5;

/**
 * The two counties of the scale tier, each its own colour, with the name the map and the legend say. The names are the `name` of `scale_aoi` (county rows, in AOI-S);
 * a county the table adds later gets the next colour and its own name.
 */
export const COUNTY_STYLE: { name: string; label: string; color: "blue" | "lilac" | "mint" | "gold" }[] = [
  { name: "Loving", label: "Loving County, TX", color: "blue" },
  { name: "Ward", label: "Ward County, TX", color: "lilac" },
];
export const countyStyle = (name: string, index = 0) => COUNTY_STYLE.find((c) => c.name === name) ?? { name, label: `${name} County`, color: (["mint", "gold", "blue", "lilac"] as const)[index % 4] };

/** Layers that a step draws with no style layer of their own (a data layer on the deck): they still have a legend entry, from `dataSwatches` in legend.ts. */
export const DATA_LEGEND: readonly string[] = ["scale_change", "counties", "leases", "gauges", "viewshed_pad", "naip2012", "answer"];

/**
 * What the map draws for a layer apart from its style layers, each part under a name the controller reads (`setHiddenLayers`): the wells on the deck, the gauge dots,
 * the two counties, the pad of the viewshed and the ring round it, the older flight under the swipe, the lifted ground. A layer with a part here can be switched
 * from the legend even where it has no style layer of its own.
 */
export const DRAWN_PARTS: Record<string, string[]> = {
  wells: ["deck:wells"],
  gauges: ["deck:gauges"],
  scale_change: ["deck:scale_change"],
  counties: ["deck:counties"],
  leases: ["deck:leases"],
  viewshed_pad: ["deck:viewshed_pad"],
  naip2012: ["deck:naip2012"],
  terrain: ["deck:terrain"],
  answer: ["deck:answer"],
};

/** What a gauge dot's colour says: the trend of its readings, and the palette colour of each. The dots (liveGauges.ts) and the legend both read this table. */
export const GAUGE_CLASSES = [
  { trend: "falling", key: "coral", label: "Falling" },
  { trend: "rising", key: "blue", label: "Rising" },
  { trend: null, key: "mint", label: "Steady, or no trend yet" },
] as const;
/** The palette colour of a gauge with this trend. */
export const gaugeKey = (trend: string | null): (typeof GAUGE_CLASSES)[number]["key"] => GAUGE_CLASSES.find((c) => c.trend === trend)?.key ?? "mint";

/**
 * What a lease holds, drawn whenever that lease is the one a step is about: its wells (the dots of the lease's own query and the tiles' wells), its pipelines and its
 * new pads (the change tiles). A step names the layers it makes much of; these are added to every step that is about a lease, so a lease never shows its wells on one
 * step and not on the next. The step decides the emphasis, never whether the contents are there.
 */
export const LEASE_CONTENTS: readonly string[] = ["lease_wells", "pipelines", "change"];
/**
 * The first map zoom at which a layer's features can be told apart by their ids, for the layers a Genie answer is focused on: the new ground starts with its tiles (z10) and the HUC-12
 * watersheds at z11 (below, the watershed tiles hold coarser basins with other ids). Below it a focus draws nothing, so the answer's own places are drawn instead.
 */
export const FOCUS_FROM_ZOOM: Record<string, number> = { change: 10, watersheds: 11 };

/**
 * The layers a step draws: its own, the NAIP of the two counties under its photo (so the photo does not end at the edge of a window), and, for a step about a lease, what
 * the lease holds. The per-window photo draws over the county one where both have a tile.
 */
export function stepLayers(layers: string[], lease: string | undefined, view?: { zoom: number; pitch?: number }): string[] {
  const own = layers.includes("imagery") && !layers.includes("imagery_aoi_s") ? [...layers, "imagery_aoi_s"] : layers;
  return leaseLayers(own, lease, view);
}

/** The new pads are drawn where a step looks at the lease from close by (from zoom 12, square on): a 10 km ring or a 3D view has pads too small to be read, and heavy tiles. */
export const PADS_FROM_ZOOM = 12;

/** The layers of a step about a lease: its own, then the lease's contents it does not name. A new array each call: the caller keeps one for a step (a memo of its own). */
export function leaseLayers(layers: string[], lease: string | undefined, view?: { zoom: number; pitch?: number }): string[] {
  const far = !!view && (view.zoom < PADS_FROM_ZOOM || !!view.pitch);
  return lease ? [...layers, ...LEASE_CONTENTS.filter((id) => !layers.includes(id) && !(id === "change" && far))] : layers;
}

/** The colour tables of the raster lane's tiles (`lakeflow/tiles/_relief.py`: HYPSO_STOPS, NDVI_STOPS, LRM_STOPS), as [value, rgb]; a test keeps them equal. */
export const HYPSO_STOPS: [number, [number, number, number]][] = [[600, [98, 132, 92]], [780, [122, 148, 100]], [820, [142, 160, 112]], [840, [164, 172, 118]], [860, [190, 184, 126]], [880, [212, 196, 140]], [900, [226, 204, 150]], [925, [230, 200, 138]], [950, [224, 188, 124]], [990, [212, 172, 112]], [1100, [200, 154, 102]], [1300, [182, 134, 92]], [1500, [164, 118, 84]], [1800, [146, 102, 76]], [2000, [138, 110, 96]], [2300, [178, 166, 158]], [2700, [240, 236, 232]]];
export const NDVI_STOPS: [number, [number, number, number]][] = [[-1.0, [40, 44, 64]], [-0.075, [96, 84, 80]], [-0.055, [138, 112, 92]], [-0.035, [172, 142, 108]], [0.0, [204, 176, 130]], [0.015, [226, 204, 148]], [0.12, [214, 222, 138]], [0.235, [160, 198, 96]], [0.36, [88, 164, 72]], [0.6, [30, 120, 52]], [1.0, [0, 60, 30]]];
export const LRM_STOPS: [number, [number, number, number]][] = [[-1.5, [24, 58, 120]], [-0.8, [44, 104, 168]], [-0.3, [120, 165, 205]], [-0.1, [222, 230, 234]], [0.0, [242, 242, 242]], [0.1, [240, 230, 214]], [0.3, [226, 166, 108]], [0.8, [196, 104, 56]], [1.5, [128, 44, 30]]];
const rgb = (c: [number, number, number]): string => `rgb(${c[0]},${c[1]},${c[2]})`;
/** A legend ramp from a colour table: the stops named, in order, each with its colour. */
const rampOf = (table: [number, [number, number, number]][], at: number[], unit: string, label?: string): RasterLegend => ({
  kind: "ramp",
  stops: at.map((v) => ({ at: String(v), color: rgb(table.find((t) => t[0] === v)![1]) })),
  unit,
  label,
});

const flightDef = (y: number): LayerDef => ({ id: rgbLayer(y), tileset: flightTileset(y), kind: "raster", order: 0.2, optional: true });
const flightLabel = (y: number): string => `True colour, ${y}`;
const flightLegend = (y: number): RasterLegend => ({ kind: "image", label: `Red, green and blue bands of the ${y} NAIP flight` });
const flightTip = (y: number): string => `True colour, ${y}\nThe red, green and blue bands of the ${y} NAIP flight over Lease A`;

export const LAYER_DEFS: Record<string, LayerDef> = {
  // The elevation as terrain-RGB tiles: the map lifts the ground with them (setTerrain), and the layers drape over it.
  terrain: { id: "terrain", tileset: "terrain", kind: "dem", order: -1 },
  // The relief shaded from the elevation tiles (which cover the whole basin), where the hillshade tiles stop at the edge of their own window.
  relief: { id: "relief", tileset: "terrain", kind: "relief", order: 1.2 },
  imagery: { id: "imagery", tileset: "naip", kind: "raster", order: 0 },
  // The NAIP of the two counties of the scale tier (z8-18): drawn under the per-window `naip`, so the photo does not stop at the edge of a window and has no dark band between the two.
  imagery_aoi_s: { id: "imagery_aoi_s", tileset: "naip_aoi_s", kind: "raster", order: -0.1, optional: true },
  // The older flight, drawn by a second map over this one and cut at the swipe handle.
  // Methane seen from space (NASA EMIT plume complexes, coloured by GeoBrix): the enhancement as a picture, and the outline of each plume with what is near it.
  emit_ch4: { id: "emit_ch4", tileset: "emit_ch4", kind: "raster", order: 5.9, optional: true },
  emit_plumes: { id: "emit_plumes", tileset: "emit_plumes", kind: "vector", sourceLayer: "emit_plumes", order: 5.95, optional: true },
  // The wells of the basin, dimmed (the same tiles as `wells`), and what is within 1 km of the strongest plume: a halo on each well, an outline on each pad, and the 1 km line.
  wells_dim: { id: "wells_dim", tileset: "vector_basin", kind: "vector", sourceLayer: "wells", order: 6.9 },
  emit_assets: { id: "emit_assets", kind: "assets", order: 7.5 },
  // The raster lane's layers: tiles that may not be made yet. Until a tileset is there the layer is not drawn and the legend says it is building.
  cir_2012: { id: "cir_2012", tileset: "cir_2012", kind: "raster", order: 0.2, optional: true },
  cir_2024: { id: "cir_2024", tileset: "cir_2024", kind: "raster", order: 0.2, optional: true },
  ndvi_2012: { id: "ndvi_2012", tileset: "ndvi_2012", kind: "raster", order: 0.2, optional: true },
  ndvi_2024: { id: "ndvi_2024", tileset: "ndvi_2024", kind: "raster", order: 0.2, optional: true },
  // Lease A's local relief: the 1 m DEM less its 30 m average through a colour ramp times the hillshade, alone and over the NAIP picture; z14 to z17.
  lrm: { id: "lrm", tileset: "lrm", kind: "raster", order: 0.3, optional: true },
  lrm_naip: { id: "lrm_naip", tileset: "lrm_naip", kind: "raster", order: 0.3, optional: true },
  relief_basin: { id: "relief_basin", tileset: "relief_basin", kind: "raster", order: 1.15, optional: true },
  // The bands switch's true colour: the photo of each flight, so the choice follows the year buttons.
  ...Object.fromEntries(FLIGHT_YEARS.map((y) => [rgbLayer(y), flightDef(y)])),
  naip2012: { id: "naip2012", tileset: "naip_2012", kind: "compare", order: 0.5 },
  slope: { id: "slope", tileset: "slope", kind: "raster", order: 1 },
  // The change over the two counties of AOI-S (Loving and Ward): the same polygons as the lease's, z10 to z16. Below z10 there are no tiles, so a data layer
  // draws the counties' outlines and a dot for each polygon until the tiles take over. The slope and the terrain of the counties come later: a layer whose
  // tiles are not there yet is not drawn, and is not an error.
  change_aoi_s: { id: "change_aoi_s", tileset: "change_aoi_s", kind: "vector", sourceLayer: "change", order: 6.55 },
  scale_change: { id: "scale_change", kind: "points", order: 6.4 },
  // The same two counties without the change dots (the Agent's map): the outlines, the wash and the names, from the same query as `scale_change`.
  counties: { id: "counties", kind: "points", order: 6.35 },
  // The outlines of the two leases (and their names), which the deck draws on every map: listed on its own where a step wants them switchable.
  leases: { id: "leases", kind: "none", order: 6.3 },
  slope_aoi_s: { id: "slope_aoi_s", tileset: "slope_aoi_s", kind: "raster", order: 1.1, optional: true },
  relief_aoi_s: { id: "relief_aoi_s", tileset: "terrain_aoi_s", kind: "relief", order: 1.25, optional: true },
  // The elevation bands and contour lines of the DEM: every 50 m and 10 m on a lease, every 200 m and 50 m over the basin. One tileset, four tile layers.
  isobands: { id: "isobands", tileset: "contours", kind: "vector", order: 2.2 },
  contours: { id: "contours", tileset: "contours", kind: "vector", order: 5.8 },
  // The ground a structure on the proposed pad can be seen from: one colour, clear elsewhere.
  viewshed: { id: "viewshed", tileset: "viewshed", kind: "raster", order: 2.5 },
  hillshade: { id: "hillshade", tileset: "hillshade", kind: "raster", order: 2 },
  watersheds: { id: "watersheds", tileset: "vector_basin", kind: "vector", sourceLayer: "watersheds", order: 3 },
  // Public and trust land: federal land (BLM and others) and the state and university trust land, by owner class. The tile layer was `federal_land` before the
  // trust classes were added; a tileset still carrying that name is drawn too (`LEGACY_SURFACE`), so the layer never goes missing between two deploys.
  surface: { id: "surface", tileset: "vector_basin", kind: "vector", sourceLayer: "public_land", order: 4 },
  roads: { id: "roads", tileset: "vector_basin", kind: "vector", sourceLayer: "roads", order: 5 },
  pipelines: { id: "pipelines", tileset: "vector_basin", kind: "vector", sourceLayer: "pipelines", order: 6 },
  // The same lines, quiet: the Genie step draws them in the roads' grey under its answer, as it draws the wells dimmed. A question about pipelines brings the full-strength layer over them.
  pipelines_dim: { id: "pipelines_dim", tileset: "vector_basin", kind: "vector", sourceLayer: "pipelines", order: 6 },
  // The ground newly disturbed between the two flights: polygons from the change task, id, acres, is_pad and has_well_100m on each.
  change: { id: "change", tileset: "change", kind: "vector", sourceLayer: "change", order: 6.5 },
  wells: { id: "wells", tileset: "vector_basin", kind: "vector", sourceLayer: "wells", order: 7 },
  // The wells inside the lease a step is about (the same tiles, cut to the lease by a `within` filter that the controller sets from the step's area): not the basin's.
  lease_wells: { id: "lease_wells", tileset: "vector_basin", kind: "vector", sourceLayer: "wells", order: 7.1 },
  // The screened cells of the basin: a square for each, coloured by how many of the eight classes of asset it holds. Drawn from a query, not tiles.
  screening: { id: "screening", kind: "cells", order: 5.5 },
  // Gauges are live dots from the telemetry replay, drawn by their own step.
  gauges: { id: "gauges", kind: "none", order: 8 },
  // The proposed pad of the viewshed, with the ring round the ground that was looked at: drawn on the deck with the viewshed, and listed on its own so it can be switched.
  viewshed_pad: { id: "viewshed_pad", kind: "none", order: 2.6 },
  // The places of the Agent's answer: drawn on the deck while the presenter has the answer on the map, over everything else.
  answer: { id: "answer", kind: "none", order: 9 },
};

/**
 * The width of a road in pixels by its `road_class` (the Overture class the tiles carry). The big roads are the widest;
 * a class the tiles name that is not here (a track, a path, a rail or a stream segment) gets the thinnest line.
 */
export function roadWidth(scale: number, zoomFactor: number): unknown[] {
  return ["*", scale * zoomFactor, ["match", ["get", "road_class"], ["motorway", "trunk"], 1.6, "primary", 1.2, ["secondary", "tertiary"], 0.9, 0.5]];
}

/** What a layer is called in the layer list, where it has a marker. */
export const LAYER_LABELS: Record<string, string> = {
  answer: "Genie Agent answer",
  scale_change: "The two counties",
  counties: "Loving and Ward counties",
  leases: "The two leases",
  emit_ch4: "Methane (EMIT)",
  emit_plumes: "Methane plumes",
  wells_dim: "Wells of the basin",
  emit_assets: "Within 1 km of the plume",
  cir_2012: "False-colour infrared, 2012",
  cir_2024: "False-colour infrared, 2024",
  ndvi_2012: "NDVI, 2012",
  ndvi_2024: "NDVI, 2024",
  lrm: "Local relief",
  lrm_naip: "Local relief over imagery",
  relief_basin: "Shaded relief of the basin",
  ...Object.fromEntries(FLIGHT_YEARS.map((y) => [rgbLayer(y), flightLabel(y)])),
  terrain: "3D terrain",
  relief: "Shaded relief",
  imagery: "Imagery",
  imagery_aoi_s: "Imagery of the two counties",
  naip2012: "Older flight",
  viewshed: "Viewshed",
  isobands: "Elevation bands",
  contours: "Contours",
  screening: "Classes of asset present",
  change: "New ground",
  change_aoi_s: "New ground",
  slope_aoi_s: SLOPE_LEGEND,
  relief_aoi_s: "Shaded relief",
  hillshade: "Hillshade",
  slope: SLOPE_LEGEND,
  watersheds: "Watersheds",
  surface: "Public and trust land",
  roads: ROADS_LEGEND,
  pipelines: "Pipelines",
  pipelines_dim: "Pipelines of the basin",
  wells: "Wells",
  lease_wells: "Wells of the lease",
  gauges: "Gauges",
  viewshed_pad: "Proposed pad",
};

/** What each colour of a layer means, in the order its style names them (a `case` over a property gives a colour for each class). */
export const LEGEND_CLASSES: Record<string, string[]> = {
  surface: ["BLM New Mexico, the largest polygon", "BLM", "Other federal", "NM State Trust", "TX PSF (GLO)", "University Lands", "Other"],
  change: [NO_WELL_LEGEND, "New pad", "Other new ground"],
  change_aoi_s: [NO_WELL_LEGEND, "New pad", "Other new ground"],
  isobands: ["Even bands", "Odd bands"],
  // The hexagons of each step have their own breaks (`WELL_HEX_STEPS`): the classes are named by style layer.
  ...Object.fromEntries(["strata-wells-density-", "strata-wells_dim-density-"].flatMap((p) => WELL_HEX_STEPS.map((st) => [`${p}${st.from}`, wellHexLabels(st.breaks)]))),
};

/** What a piece of a layer is called where a layer has more than one (by style layer id): the 50 m and 10 m lines of the contours, and so on. */
export const LEGEND_PARTS: Record<string, string> = {
  "strata-surface-minerals": "TX PSF minerals (surface sold)",
  "strata-emit_assets-ring": "1 km from the plume",
  "strata-emit_assets-wells": "Wells within 1 km",
  "strata-emit_assets-pads": "Pads within 1 km",
  "strata-contours-50m": "50 m lines",
  "strata-contours-10m": "10 m lines, around the leases",
  "strata-isobands-200m": "200 m bands",
  "strata-isobands-50m": "50 m bands",
};

/**
 * The layers whose legend chip says the level-of-detail band being drawn: none. A band only simplifies the geometry (the same features at every zoom), so it is not a
 * switch and gets no chip; the chips are for what really changes (the first zoom of a layer, the wells, the watersheds).
 */
export const LOD_LAYERS: string[] = [];

/** The colour of the viewshed tiles (the pipeline's VIEWSHED_RGB): one colour where the pad can be seen, clear elsewhere. */
export const VIEWSHED_COLOR = "#5e81ff";
export const CLEAR = "rgba(255,255,255,0)";

/** What the pixels of a raster layer mean: the pipeline colours them, so the style cannot say. */
export type RasterLegend =
  | { kind: "class"; classes: { color: string; label: string }[]; label?: string }
  | { kind: "ramp"; stops: { at: string; color: string }[]; unit?: string; label?: string }
  | { kind: "image"; label: string };
export const RASTER_LEGEND: Record<string, RasterLegend> = {
  emit_ch4: { kind: "ramp", stops: EMIT_RAMP.filter((r) => r[0] > 0).map((r) => ({ at: r[0] === 5000 ? "5,000+" : r[0].toLocaleString("en-US"), color: `rgba(${r[1][0]},${r[1][1]},${r[1][2]},${(r[2] / 255).toFixed(2)})` })), unit: EMIT_UNIT, label: "NASA EMIT, JPL" },
  cir_2012: { kind: "image", label: "Near-infrared as red: vegetation is red" },
  cir_2024: { kind: "image", label: "Near-infrared as red: vegetation is red" },
  ndvi_2012: rampOf(NDVI_STOPS, [-0.075, 0, 0.12, 0.36], "NDVI"),
  ndvi_2024: rampOf(NDVI_STOPS, [-0.075, 0, 0.12, 0.36], "NDVI"),
  lrm: rampOf(LRM_STOPS, [-1.5, -0.3, 0, 0.3, 1.5], "m above or below the 30 m average"),
  lrm_naip: rampOf(LRM_STOPS, [-1.5, -0.3, 0, 0.3, 1.5], "m above or below the 30 m average"),
  relief_basin: rampOf(HYPSO_STOPS, [600, 900, 1500, 2000, 2700], "m above sea level"),
  ...Object.fromEntries(FLIGHT_YEARS.map((y) => [rgbLayer(y), flightLegend(y)])),
  slope: { kind: "class", classes: [{ color: SLOPE_COLOR, label: "Grade of 10% or more" }, { color: CLEAR, label: "Under 10%" }] },
  slope_aoi_s: { kind: "class", classes: [{ color: SLOPE_COLOR, label: "Grade of 10% or more" }, { color: CLEAR, label: "Under 10%" }] },
  viewshed: { kind: "class", classes: [{ color: VIEWSHED_COLOR, label: "Visible from the pad" }, { color: CLEAR, label: "Not visible" }] },
  hillshade: { kind: "ramp", stops: [{ at: "shadow", color: "#000000" }, { at: "light", color: "#ffffff" }], unit: "shaded 10 m elevation" },
  imagery: { kind: "image", label: "Aerial photo, NAIP" },
  imagery_aoi_s: { kind: "image", label: "Aerial photo, NAIP" },
};

/** The style layers the legend leaves out of its symbols (the outlines that only separate or mark squares). They are still listed in their entry. */
export const LEGEND_SKIP = ["strata-screening-line", "strata-screening-pick", "strata-surface-fill-legacy", "strata-surface-line-legacy"];

/**
 * What the legend says where a layer changes what it draws as the map zooms, by layer: the tile builder's `SWITCHES` (and `FIRST_ZOOM`), each zoom named in words.
 * A test keeps the zooms here equal to the builder's, so a layer cannot change at a zoom the legend does not say.
 */
export const LAYER_SWITCHES: Record<string, string> = {
  wells: "Below zoom 10, a hexagon counts every well in it (wells per km²). From zoom 10, a dot for each well.",
  wells_dim: "Below zoom 10, a hexagon counts every well in it (wells per km²). From zoom 10, a dot for each well.",
  watersheds: "HUC-4 basins to zoom 7, HUC-8 sub-basins at zoom 8 to 10, HUC-12 from zoom 11.",
  isobands: "200 m bands to zoom 12; 50 m bands around the leases from zoom 12.",
  contours: "50 m lines everywhere; 10 m lines around the leases from zoom 12.",
};

/** A line under a layer's symbols, where the layer needs one. */
export const LEGEND_NOTES: Record<string, string> = {
  surface: TEXAS_NOTE,
  screening: `One point for each class a square holds: ${CLASSES_IN_WORDS}.`,
  relief_basin: "The 10 m elevation, drawn at every zoom. Over the two counties the 1 m relief lies on top of it.",
  gauges: "A ring marks a new reading.",
  ...LAYER_SWITCHES,
};

/** What a layer is, for its chip's tooltip: a label and a line. */
export const LAYER_TIPS: Record<string, string> = {
  answer: "Genie Agent answer\nThe places in the rows of the answer, found from its own columns: coordinates, shapes, cell ids, or ids the app knows",
  scale_change: "The two counties\nLoving and Ward, each in its own colour, and a dot for each change polygon until its tiles take over",
  counties: "Loving and Ward counties\nThe outline of each county, in its own colour, for the ground the places stand on",
  leases: "The two leases\nThe outline of Lease A and of Lease B",
  wells_dim: "Wells of the basin\nDimmed: below zoom 10 a hexagon counts every well in it, from zoom 10 a dot for each well. The ones near the plume have a halo",
  emit_assets: "Within 1 km of the plume\nA halo on each well, an outline on each pad, and a dashed line 1 km from the plume",
  emit_ch4: "Methane (EMIT)\nNASA EMIT methane enhancement from the space station, in ppm·m: a lead to check on the ground",
  emit_plumes: "Methane plumes\nThe outline of each plume, with the wells and pads within 1 km",
  cir_2012: "False-colour infrared, 2012\nNAIP near-infrared as red: healthy vegetation is red",
  cir_2024: "False-colour infrared, 2024\nNAIP near-infrared as red: healthy vegetation is red",
  ndvi_2012: "NDVI, 2012\nThe greenness of the ground from the red and near-infrared bands of NAIP",
  ndvi_2024: "NDVI, 2024\nThe greenness of the ground from the red and near-infrared bands of NAIP",
  ...Object.fromEntries(FLIGHT_YEARS.map((y) => [rgbLayer(y), flightTip(y)])),
  lrm: "Local relief\nThe 1 m elevation less its 30 m average: pads, roads and berms, shaded",
  lrm_naip: "Local relief over imagery\nThe local relief colour over the 2024 NAIP picture, shaded",
  relief_basin: "Shaded relief of the basin\nThe 10 m elevation, shaded and coloured by height",
  terrain: "3D terrain\nThe 10 m elevation, lifted: tilt and turn the map",
  relief: "Shaded relief\nThe 10 m elevation, shaded",
  imagery: "Imagery\nNAIP aerial photos, the latest flight",
  viewshed: "Viewshed\nThe ground a structure on the pad can be seen from",
  isobands: "Elevation bands\nThe ground between two heights: 200 m bands over the basin to zoom 12, 50 m bands around the leases from zoom 12",
  contours: "Contours\nA line at each height step: 50 m lines over the basin, and 10 m lines around the leases from zoom 12",
  naip2012: "Older flight\nThe NAIP flight before, on the left of the handle",
  screening: `Screened cells\nEach square scores one point for each of eight classes of asset it holds: ${CLASSES_IN_WORDS}`,
  change: "New ground\nWhere the newer flight shows ground the older one did not",
  change_aoi_s: "New ground\nWhere the newer flight shows ground the older one did not, over the two counties",
  slope_aoi_s: "Slope over 10%\nCoral where the grade is 10% or more",
  relief_aoi_s: "Shaded relief\nThe 1 m elevation, shaded (10 m where no 1 m survey exists)",
  hillshade: "Hillshade\nShaded relief of the 10 m elevation",
  slope: "Slope over 10%\nCoral where the grade is 10% or more",
  watersheds: "Watersheds\nHUC-4 basins to zoom 7, HUC-8 sub-basins at zoom 8 to 10, HUC-12 from zoom 11",
  surface: "Public and trust land\nFederal land and state and university trust land, by owner. Edges follow the survey grid",
  roads: "Roads\nShown from zoom 9",
  pipelines: "Pipelines\nLines in the pipeline layer",
  pipelines_dim: "Pipelines of the basin\nDimmed: the lines in the pipeline layer. A question about pipelines draws them at full strength",
  wells: "Wells\nBelow zoom 10 a hexagon counts every well in it, shaded by wells per square km; from zoom 10 a dot for each well",
  lease_wells: "Wells of the lease\nThe wells inside the lease the step is about, one dot for each",
  gauges: "Gauges\nLatest stream and reservoir readings",
  viewshed_pad: "Proposed pad\nThe pad the viewshed is of, and the ring round the ground that was looked at: outside it the map is dimmed",
};

/** The layers a step asks for, known ones only, in stacking order. */
export function resolveLayers(ids: string[]): LayerDef[] {
  const seen = new Set<string>();
  const out: LayerDef[] = [];
  for (const id of ids) {
    const def = LAYER_DEFS[id];
    if (def && !seen.has(id)) {
      seen.add(id);
      out.push(def);
    }
  }
  return out.sort((a, b) => a.order - b.order);
}

export const tilesetsOf = (defs: LayerDef[]): string[] => [...new Set(defs.flatMap((d) => (d.tileset ? [d.tileset] : [])))];

/**
 * A MapLibre source spec for a tileset, reading from the chosen tile source.
 * No `bounds`: MapLibre never asks for a tile outside a source's bounds, so a header box that is tighter than the data at some zoom (an archive built by an
 * older writer, a tile table read for its extent) would drop the edge tiles as the map pans. The header box stays in the tileset's info (the window note and
 * the camera use it); a tile outside the data is asked for and answered empty, which costs a directory lookup.
 */
export function sourceSpec(source: TileSource, info: TilesetInfo) {
  const common = { tiles: tileUrls(source, info.tileset), minzoom: info.minzoom, maxzoom: info.maxzoom };
  if (info.encoding) return { type: "raster-dem" as const, encoding: info.encoding, tileSize: 256, ...common };
  return info.type === "mvt" ? { type: "vector" as const, ...common } : { type: "raster" as const, tileSize: 256, ...common };
}

/** The MapLibre style layers for a layer def. Ids are `strata-<id>[-part]`. */
export function styleLayers(def: LayerDef, theme: MapTheme = "dark"): Record<string, unknown>[] {
  const c = PALETTE[theme];
  const b = c.lineBoost;
  const source = def.tileset as string;
  const base = { source, ...(def.sourceLayer ? { "source-layer": def.sourceLayer } : {}) };
  const hero = ["==", ["get", "hero"], 1];
  switch (def.id) {
    case "terrain":
      // The relief shaded from the heights, over the picture: it gives the lifted ground its form.
      return [{ id: "strata-terrain-shade", type: "hillshade", source, paint: { "hillshade-exaggeration": 0.25, "hillshade-shadow-color": theme === "light" ? "#3a3a44" : "#05080a", "hillshade-highlight-color": "#ffffff", "hillshade-accent-color": "#222831" } }];
    case "relief":
      return [{ id: "strata-relief", type: "hillshade", source, paint: { "hillshade-exaggeration": 0.55, "hillshade-shadow-color": theme === "light" ? "#3a3a44" : "#05080a", "hillshade-highlight-color": "#ffffff", "hillshade-accent-color": "#222831" } }];
    case "wells_dim":
      return wellPieces("strata-wells_dim", source, c.road, c.road, 0.55, ["interpolate", ["linear"], ["zoom"], 5, 1.2, 10, 2, 15, 4], 0);
    case "emit_assets": {
      const src = "emit_assets";
      return [
        // The line 1 km from the plume, thin and dashed.
        { id: "strata-emit_assets-ring", type: "line", source: src, filter: ["==", ["get", "part"], "ring"], paint: { "line-color": c.gold, "line-width": 1.2, "line-dasharray": [3, 3], "line-opacity": 0.9 } },
        // A well within 1 km: a halo round the dot.
        { id: "strata-emit_assets-wells", type: "circle", source: src, filter: ["==", ["get", "part"], "well"], paint: { "circle-color": c.gold, "circle-opacity": 0.18, "circle-radius": ["interpolate", ["linear"], ["zoom"], 9, 5, 13, 9], "circle-stroke-color": c.gold, "circle-stroke-width": 1.6 } },
        // A pad within 1 km: its outline.
        { id: "strata-emit_assets-pads", type: "line", source: src, filter: ["==", ["get", "part"], "pad"], paint: { "line-color": c.lava, "line-width": 2, "line-opacity": 0.95 } },
      ];
    }
    case "emit_ch4":
      return [{ id: "strata-emit_ch4", type: "raster", source, paint: { "raster-opacity": 1, "raster-fade-duration": 150 } }];
    case "emit_plumes":
      // The outline of each plume: a line in the orange of the ramp, a faint fill so a plume is easy to point at.
      return [
        { id: "strata-emit_plumes-fill", type: "fill", ...base, paint: { "fill-color": c.coral, "fill-opacity": 0.06 } },
        { id: "strata-emit_plumes-line", type: "line", ...base, paint: { "line-color": c.coral, "line-opacity": 0.95, "line-width": ["interpolate", ["linear"], ["zoom"], 6, 0.6 * b, 12, 1.6 * b] } },
      ];
    case "cir_2012":
    case "cir_2024":
    case "ndvi_2012":
    case "ndvi_2024":
    case "relief_basin":
      return [{ id: `strata-${def.id}`, type: "raster", source, paint: { "raster-opacity": 1, "raster-fade-duration": 150 } }];
    case "lrm":
    case "lrm_naip":
      // From the zoom its first tile level is asked for: a 256 px raster source draws level z from the map zoom z - 0.5, so a gate at z would hide a tile that is loaded.
      return [{ id: `strata-${def.id}`, type: "raster", source, minzoom: LRM_FIRST_ZOOM, paint: { "raster-opacity": 1, "raster-fade-duration": 150 } }];
    case "imagery":
      return [{ id: "strata-imagery", type: "raster", source, paint: { "raster-opacity": 1, "raster-fade-duration": 150 } }];
    case "imagery_aoi_s":
      return [{ id: "strata-imagery_aoi_s", type: "raster", source, paint: { "raster-opacity": 1, "raster-fade-duration": 150 } }];
    case "change":
    case "change_aoi_s": {
      // A new pad with no well record within 100 m is gold; any other new pad is the lava of the story; larger disturbance is coral.
      const pad = ["==", ["get", "is_pad"], true];
      const well = ["==", ["get", "has_well_100m"], true];
      const color = ["case", ["all", pad, ["!", well]], c.gold, pad, c.lava, c.coral];
      const id = def.id === "change" ? "strata-change" : "strata-changeaois";
      return [
        { id: `${id}-fill`, type: "fill", ...base, paint: { "fill-color": color, "fill-opacity": theme === "light" ? 0.55 : 0.5 } },
        { id: `${id}-line`, type: "line", ...base, paint: { "line-color": color, "line-opacity": 0.95, "line-width": ["interpolate", ["linear"], ["zoom"], 10, 0.6 * b, 15, 1.8 * b] } },
      ];
    }
    case "slope_aoi_s":
      return [{ id: "strata-slopeaois", type: "raster", source, paint: { "raster-opacity": 0.85, "raster-fade-duration": 150 } }];
    case "relief_aoi_s":
      return [{ id: "strata-reliefaois", type: "hillshade", source, paint: { "hillshade-exaggeration": 0.55, "hillshade-shadow-color": theme === "light" ? "#3a3a44" : "#05080a", "hillshade-highlight-color": "#ffffff", "hillshade-accent-color": "#222831" } }];
    case "screening": {
      const r = screeningRamp(theme);
      const hits = ["get", "classes_hit"];
      // Semi-transparent, so the basemap and the layers under show through; the outlines keep the squares apart. The picked cell has its own bright outline.
      return [
        { id: "strata-screening-fill", type: "fill", source: "screening", paint: { "fill-color": ["interpolate", ["linear"], hits, 0, r.low, 4, r.mid, 8, r.high], "fill-opacity": ["interpolate", ["linear"], hits, 0, 0.06, 8, 0.35] } },
        { id: "strata-screening-line", type: "line", source: "screening", paint: { "line-color": theme === "light" ? "#3a3a44" : "#ffffff", "line-opacity": ["interpolate", ["linear"], ["zoom"], 7, 0, 8, theme === "light" ? 0.15 : 0.1, 10, theme === "light" ? 0.4 : 0.3], "line-width": ["interpolate", ["linear"], ["zoom"], 7, 0.3, 10, 1] } },
        { id: "strata-screening-pick", type: "line", source: "screening-pick", layout: { "line-join": "round" }, paint: { "line-color": theme === "light" ? "#111418" : "#fff6c9", "line-width": 3.5, "line-opacity": 1 } },
      ];
    }
    case "isobands": {
      // Bands alternate between two tints, so each reads as a step; the finer bands take over from the basin's at zoom 12.
      const tint = ["case", ["==", ["%", ["get", "band"], 2], 0], c.mint, c.gold];
      const fill = (id: string, layer: string, extra: Record<string, unknown>) => ({ id, type: "fill", source, "source-layer": layer, ...extra, paint: { "fill-color": tint, "fill-opacity": theme === "light" ? 0.32 : 0.26 } });
      return [fill("strata-isobands-200m", "isoband_200m", { maxzoom: 12 }), fill("strata-isobands-50m", "isoband_50m", { minzoom: 12 })];
    }
    case "contours": {
      // A line at each step; the major lines (every fifth) are heavier. The 50 m lines run over the basin to the last zoom; the 10 m lines are drawn over them from zoom 12, around the leases only.
      const ink = theme === "light" ? "#3a3a44" : "#e8eef0";
      const line = (id: string, layer: string, extra: Record<string, unknown>) => ({
        id,
        type: "line",
        source,
        "source-layer": layer,
        ...extra,
        paint: { "line-color": ink, "line-opacity": theme === "light" ? 0.75 : 0.6, "line-width": ["interpolate", ["linear"], ["zoom"], 8, ["case", ["==", ["get", "major"], 1], 0.9, 0.4], 14, ["case", ["==", ["get", "major"], 1], 1.8, 0.8]] },
      });
      return [line("strata-contours-50m", "contour_50m", {}), line("strata-contours-10m", "contour_10m", { minzoom: 12 })];
    }
    case "viewshed":
      // The tiles carry the one colour and are clear where the pad cannot be seen.
      return [{ id: "strata-viewshed", type: "raster", source, paint: { "raster-opacity": 0.9, "raster-fade-duration": 150 } }];
    case "slope":
      // The slope tiles are drawn in coral where the grade is over 10% and are clear below it.
      return [{ id: "strata-slope", type: "raster", source, paint: { "raster-opacity": 0.85, "raster-fade-duration": 150 } }];
    case "hillshade":
      return [{ id: "strata-hillshade", type: "raster", source, paint: { "raster-opacity": 0.55, "raster-fade-duration": 150 } }];
    case "watersheds":
      return [
        { id: "strata-watersheds-fill", type: "fill", ...base, paint: { "fill-color": c.lilac, "fill-opacity": theme === "light" ? 0.1 : 0.07 } },
        { id: "strata-watersheds-line", type: "line", ...base, paint: { "line-color": c.lilac, "line-opacity": theme === "light" ? 0.95 : 0.6, "line-width": 1 * b, "line-dasharray": [3, 2] } },
      ];
    case "surface": {
      const L = c.land;
      // The colour of a parcel: the hero polygon keeps the gold, the others take the colour of their owner class.
      const owner = ["match", ["get", "owner_class"], "BLM", L.blm, "Other federal", L.federal, "NM State Trust", L.nmTrust, "TX PSF (GLO)", L.psf, "University Lands", L.university, c.mint];
      const color = ["case", hero, c.gold, owner];
      const sold = ["==", ["get", "owner_class"], MINERALS_CLASS];
      const lineWidth = ["interpolate", ["linear"], ["zoom"], 5, 0.3 * b, 8, 0.5 * b, 12, 1.6 * b];
      // A hairline while the notches of the survey grid are under a pixel (the whole basin), and the full line from the zoom where they can be read.
      const line = { "line-opacity": theme === "light" ? 1 : 0.85, "line-width": lineWidth };
      return [
        { id: "strata-surface-fill", type: "fill", ...base, filter: ["!", sold], paint: { "fill-color": color, "fill-opacity": ["case", hero, 0.2, 0.16] } },
        { id: "strata-surface-line", type: "line", ...base, filter: ["!", sold], paint: { "line-color": color, ...line } },
        // The Texas minerals under sold surface: the outline only, dashed, in the colour of the state's land.
        { id: "strata-surface-minerals", type: "line", ...base, filter: sold, paint: { "line-color": L.psf, "line-opacity": theme === "light" ? 1 : 0.85, "line-width": ["interpolate", ["linear"], ["zoom"], 5, 0.3 * b, 12, 1.2 * b], "line-dasharray": [4, 3] } },
        // The same land under the tile layer's old name, drawn as it was: a tileset that has not been rebuilt shows it.
        { id: "strata-surface-fill-legacy", type: "fill", source, "source-layer": LEGACY_SURFACE, paint: { "fill-color": ["case", hero, c.gold, c.mint], "fill-opacity": ["case", hero, 0.2, 0.14] } },
        { id: "strata-surface-line-legacy", type: "line", source, "source-layer": LEGACY_SURFACE, paint: { "line-color": ["case", hero, c.gold, c.mint], ...line } },
      ];
    }
    case "roads":
      return [
        {
          id: "strata-roads",
          type: "line",
          ...base,
          minzoom: ROADS_MINZOOM,
          layout: { "line-cap": "round", "line-join": "round" },
          paint: { "line-color": c.road, "line-opacity": theme === "light" ? 0.9 : 0.8, "line-width": ["interpolate", ["linear"], ["zoom"], ROADS_MINZOOM, roadWidth(b, 0.6), 14, roadWidth(b, 1.6)] },
        },
      ];
    case "pipelines":
      return [{ id: "strata-pipelines", type: "line", ...base, paint: { "line-color": c.blue, "line-opacity": 0.95, "line-width": ["interpolate", ["linear"], ["zoom"], 5, 0.8 * b, 12, 2.2 * b] } }];
    case "pipelines_dim":
      return [{ id: "strata-pipelines_dim", type: "line", ...base, paint: { "line-color": c.road, "line-opacity": theme === "light" ? 0.8 : 0.75, "line-width": ["interpolate", ["linear"], ["zoom"], 5, 0.6 * b, 12, 1.6 * b] } }];
    case "wells":
      return wellPieces("strata-wells", source, c.lava, c.coral, 0.95, ["interpolate", ["linear"], ["zoom"], 5, 1.4 * (theme === "light" ? 1.3 : 1), 10, 2.6 * (theme === "light" ? 1.3 : 1), 15, 5], theme === "light" ? 0.8 : 0.6);
    case "lease_wells":
      return [
        {
          id: "strata-lease_wells",
          type: "circle",
          ...base,
          filter: ["==", ["geometry-type"], "Point"],
          paint: {
            "circle-color": c.lava,
            "circle-radius": ["interpolate", ["linear"], ["zoom"], 8, 2.2, 12, 3.4, 16, 6],
            "circle-stroke-color": theme === "light" ? "#ffffff" : c.gold,
            "circle-stroke-width": 1,
            "circle-opacity": 1,
          },
        },
      ];
    default:
      // The true colour of the bands switch: the photo of one flight, in full.
      if (def.id.startsWith("rgb_")) return [{ id: `strata-${def.id}`, type: "raster", source, paint: { "raster-opacity": 1, "raster-fade-duration": 150 } }];
      return [];
  }
}

/**
 * Makes the layers of the true-colour flights those of `years` (the steps of the series root) and of the story's years (`STORY_FLIGHT_YEARS`): the layer, its label, its legend
 * entry and its tip of any other year go, and one of each is made for every year in it. The tables are changed in place.
 */
export function applyFlightYears(years: readonly number[]): void {
  const keep = [...new Set([...years, ...STORY_FLIGHT_YEARS])].sort((a, b) => a - b);
  const all = new Set([...FLIGHT_YEARS, ...keep]);
  for (const y of all) {
    delete LAYER_DEFS[rgbLayer(y)];
    delete LAYER_LABELS[rgbLayer(y)];
    delete RASTER_LEGEND[rgbLayer(y)];
    delete LAYER_TIPS[rgbLayer(y)];
  }
  for (const y of keep) {
    LAYER_DEFS[rgbLayer(y)] = flightDef(y);
    LAYER_LABELS[rgbLayer(y)] = flightLabel(y);
    RASTER_LEGEND[rgbLayer(y)] = flightLegend(y);
    LAYER_TIPS[rgbLayer(y)] = flightTip(y);
  }
  FLIGHT_YEARS.splice(0, FLIGHT_YEARS.length, ...keep);
}
