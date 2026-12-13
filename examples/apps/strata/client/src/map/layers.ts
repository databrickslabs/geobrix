import type { TileSource } from "../shell/Footer";
import { tileUrls } from "./pmtilesSource";
import type { TilesetInfo } from "../shared";

/** How much taller the lifted ground is drawn than it is: the 10 m DEM is a gentle grade, so the form needs it. The terrain step says the number (a test keeps them equal). */
export const TERRAIN_EXAGGERATION = 1.6;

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

export type MapTheme = "dark" | "light";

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
    lineBoost: 1.6,
    aoi: [0x7a, 0x5a, 0x0e],
    well: [0xff, 0xff, 0xff],
    wellEdge: [0xb4, 0x2a, 0x14],
  },
};

/** A layer the act script names: where its tiles are, and how they are drawn. */
export interface LayerDef {
  id: string;
  /** The tileset that holds it; none for layers that draw from live data. */
  tileset?: string;
  /** `compare`: the picture the second map shows on the left of the swipe, not a layer of the main map. */
  /** `relief`: the shading of terrain-RGB tiles alone, with the ground left flat. */
  kind: "vector" | "raster" | "dem" | "relief" | "compare" | "cells" | "points" | "none";
  sourceLayer?: string;
  /** Stacking order, bottom first. */
  order: number;
  /** Not made yet in every deployment: with no tiles for it, it is not drawn and has no legend chip, and nothing is wrong. */
  optional?: boolean;
}

export const LAYER_DEFS: Record<string, LayerDef> = {
  // The elevation as terrain-RGB tiles: the map lifts the ground with them (setTerrain), and the layers drape over it.
  terrain: { id: "terrain", tileset: "terrain", kind: "dem", order: -1 },
  // The relief shaded from the elevation tiles (which cover the whole basin), where the hillshade tiles stop at the edge of their own window.
  relief: { id: "relief", tileset: "terrain", kind: "relief", order: 1.2 },
  imagery: { id: "imagery", tileset: "naip", kind: "raster", order: 0 },
  // The older flight, drawn by a second map over this one and cut at the swipe handle.
  naip2012: { id: "naip2012", tileset: "naip_2012", kind: "compare", order: 0.5 },
  slope: { id: "slope", tileset: "slope", kind: "raster", order: 1 },
  // The change over the two counties of AOI-S (Loving and Ward): the same polygons as the lease's, z10 to z16. Below z10 there are no tiles, so a data layer
  // draws the counties' outlines and a dot for each polygon until the tiles take over. The slope and the terrain of the counties come later: a layer whose
  // tiles are not there yet is not drawn, and is not an error.
  change_aoi_s: { id: "change_aoi_s", tileset: "change_aoi_s", kind: "vector", sourceLayer: "change", order: 6.55 },
  scale_change: { id: "scale_change", kind: "points", order: 6.4 },
  slope_aoi_s: { id: "slope_aoi_s", tileset: "slope_aoi_s", kind: "raster", order: 1.1, optional: true },
  relief_aoi_s: { id: "relief_aoi_s", tileset: "terrain_aoi_s", kind: "relief", order: 1.25, optional: true },
  // The elevation bands and contour lines of the DEM: every 50 m and 10 m on a lease, every 200 m and 50 m over the basin. One tileset, four tile layers.
  isobands: { id: "isobands", tileset: "contours", kind: "vector", order: 2.2 },
  contours: { id: "contours", tileset: "contours", kind: "vector", order: 5.8 },
  // The ground a structure on the proposed pad can be seen from: one colour, clear elsewhere.
  viewshed: { id: "viewshed", tileset: "viewshed", kind: "raster", order: 2.5 },
  hillshade: { id: "hillshade", tileset: "hillshade", kind: "raster", order: 2 },
  watersheds: { id: "watersheds", tileset: "vector_basin", kind: "vector", sourceLayer: "watersheds", order: 3 },
  surface: { id: "surface", tileset: "vector_basin", kind: "vector", sourceLayer: "federal_land", order: 4 },
  roads: { id: "roads", tileset: "vector_basin", kind: "vector", sourceLayer: "roads", order: 5 },
  pipelines: { id: "pipelines", tileset: "vector_basin", kind: "vector", sourceLayer: "pipelines", order: 6 },
  // The ground newly disturbed between the two flights: polygons from the change task, id, acres, is_pad and has_well_100m on each.
  change: { id: "change", tileset: "change", kind: "vector", sourceLayer: "change", order: 6.5 },
  wells: { id: "wells", tileset: "vector_basin", kind: "vector", sourceLayer: "wells", order: 7 },
  // The screened cells of the basin: a square for each, coloured by how many of the eight classes of asset it holds. Drawn from a query, not tiles.
  screening: { id: "screening", kind: "cells", order: 5.5 },
  // Gauges are live dots from the telemetry replay, drawn by their own step.
  gauges: { id: "gauges", kind: "none", order: 8 },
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
  terrain: "3D terrain",
  relief: "Shaded relief",
  imagery: "Imagery",
  naip2012: "Older flight",
  viewshed: "Viewshed",
  isobands: "Elevation bands",
  contours: "Contours",
  screening: "Classes hit, of 8",
  change: "New ground",
  change_aoi_s: "New ground",
  slope_aoi_s: SLOPE_LEGEND,
  relief_aoi_s: "Shaded relief",
  hillshade: "Hillshade",
  slope: SLOPE_LEGEND,
  watersheds: "Watersheds",
  surface: "Federal land",
  roads: ROADS_LEGEND,
  pipelines: "Pipelines",
  wells: "Wells",
  gauges: "Gauges",
};

/** What a layer is, for its chip's tooltip: a label and a line. */
export const LAYER_TIPS: Record<string, string> = {
  terrain: "3D terrain\nThe 10 m elevation, lifted: tilt and turn the map",
  relief: "Shaded relief\nThe 10 m elevation, shaded",
  imagery: "Imagery\nNAIP aerial photos, the latest flight",
  viewshed: "Viewshed\nThe ground a structure on the pad can be seen from",
  isobands: "Elevation bands\nThe ground between two heights: 50 m bands on a lease, 200 m over the basin",
  contours: "Contours\nA line at each height step: 10 m on a lease, 50 m over the basin",
  naip2012: "Older flight\nThe NAIP flight before, on the left of the handle",
  screening: "Screened cells\nEach square holds how many of eight classes of asset: active wells, permitted wells, pipelines, tanks, power lines, buildings, roads, leases",
  change: "New ground\nWhere the newer flight shows ground the older one did not",
  change_aoi_s: "New ground\nWhere the newer flight shows ground the older one did not, over the two counties",
  slope_aoi_s: "Slope over 10%\nCoral where the grade is 10% or more",
  relief_aoi_s: "Shaded relief\nThe 10 m elevation, shaded",
  hillshade: "Hillshade\nShaded relief of the 10 m elevation",
  slope: "Slope over 10%\nCoral where the grade is 10% or more",
  watersheds: "Watersheds\nHUC-12 boundaries",
  surface: "Federal land\nEdges follow the survey grid",
  roads: "Roads\nShown from zoom 9",
  pipelines: "Pipelines\nLines in the pipeline layer",
  wells: "Wells\nOne dot for each well",
  gauges: "Gauges\nLatest stream and reservoir readings",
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
      return [{ id: "strata-terrain-shade", type: "hillshade", source, paint: { "hillshade-exaggeration": 0.35, "hillshade-shadow-color": theme === "light" ? "#3a3a44" : "#05080a", "hillshade-highlight-color": "#ffffff", "hillshade-accent-color": "#222831" } }];
    case "relief":
      return [{ id: "strata-relief", type: "hillshade", source, paint: { "hillshade-exaggeration": 0.55, "hillshade-shadow-color": theme === "light" ? "#3a3a44" : "#05080a", "hillshade-highlight-color": "#ffffff", "hillshade-accent-color": "#222831" } }];
    case "imagery":
      return [{ id: "strata-imagery", type: "raster", source, paint: { "raster-opacity": 1, "raster-fade-duration": 150 } }];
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
      // A line at each step; the major lines (every fifth) are heavier. The 10 m lines take over from the basin's 50 m lines at zoom 12.
      const ink = theme === "light" ? "#3a3a44" : "#e8eef0";
      const line = (id: string, layer: string, extra: Record<string, unknown>) => ({
        id,
        type: "line",
        source,
        "source-layer": layer,
        ...extra,
        paint: { "line-color": ink, "line-opacity": theme === "light" ? 0.75 : 0.6, "line-width": ["interpolate", ["linear"], ["zoom"], 8, ["case", ["==", ["get", "major"], 1], 0.9, 0.4], 14, ["case", ["==", ["get", "major"], 1], 1.8, 0.8]] },
      });
      return [line("strata-contours-50m", "contour_50m", { maxzoom: 12 }), line("strata-contours-10m", "contour_10m", { minzoom: 12 })];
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
    case "surface":
      return [
        { id: "strata-surface-fill", type: "fill", ...base, paint: { "fill-color": ["case", hero, c.gold, c.mint], "fill-opacity": ["case", hero, 0.2, 0.14] } },
        {
          id: "strata-surface-line",
          type: "line",
          ...base,
          // A hairline while the notches of the survey grid are under a pixel (the whole basin), and the full line from the zoom where they can be read.
          paint: { "line-color": ["case", hero, c.gold, c.mint], "line-opacity": theme === "light" ? 1 : 0.85, "line-width": ["interpolate", ["linear"], ["zoom"], 5, 0.3 * b, 8, 0.5 * b, 12, 1.6 * b] },
        },
      ];
    case "roads":
      return [
        {
          id: "strata-roads",
          type: "line",
          ...base,
          layout: { "line-cap": "round", "line-join": "round" },
          paint: { "line-color": c.road, "line-opacity": theme === "light" ? 0.9 : 0.8, "line-width": ["interpolate", ["linear"], ["zoom"], ROADS_MINZOOM, roadWidth(b, 0.6), 14, roadWidth(b, 1.6)] },
        },
      ];
    case "pipelines":
      return [{ id: "strata-pipelines", type: "line", ...base, paint: { "line-color": c.blue, "line-opacity": 0.95, "line-width": ["interpolate", ["linear"], ["zoom"], 5, 0.8 * b, 12, 2.2 * b] } }];
    case "wells":
      return [
        {
          id: "strata-wells",
          type: "circle",
          ...base,
          paint: {
            "circle-color": c.lava,
            "circle-radius": ["interpolate", ["linear"], ["zoom"], 5, 1.4 * (theme === "light" ? 1.3 : 1), 10, 2.6 * (theme === "light" ? 1.3 : 1), 15, 5],
            "circle-stroke-color": c.coral,
            "circle-stroke-width": theme === "light" ? 0.8 : 0.6,
            "circle-opacity": 0.95,
          },
        },
      ];
    default:
      return [];
  }
}

