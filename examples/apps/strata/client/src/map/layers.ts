import type { TileSource } from "../shell/Footer";
import { tileUrls } from "./pmtilesSource";
import type { TilesetInfo } from "../shared";

// The colours are the Hub tokens (tokens.css) written out: a map paint cannot read a CSS variable.
const LAVA = "#ff3621";
const GOLD = "#e8c46a";
const MINT = "#98c9b8";
const LILAC = "#c8b6e2";
const BLUE = "#4aaeea";
const CORAL = "#ff8a73";

/** A layer the act script names: where its tiles are, and how they are drawn. */
export interface LayerDef {
  id: string;
  /** The tileset that holds it; none for layers that draw from live data. */
  tileset?: string;
  kind: "vector" | "raster" | "none";
  sourceLayer?: string;
  /** Stacking order, bottom first. */
  order: number;
}

export const LAYER_DEFS: Record<string, LayerDef> = {
  imagery: { id: "imagery", tileset: "naip", kind: "raster", order: 0 },
  slope: { id: "slope", tileset: "slope", kind: "raster", order: 1 },
  hillshade: { id: "hillshade", tileset: "hillshade", kind: "raster", order: 2 },
  watersheds: { id: "watersheds", tileset: "vector_basin", kind: "vector", sourceLayer: "watersheds", order: 3 },
  surface: { id: "surface", tileset: "vector_basin", kind: "vector", sourceLayer: "federal_land", order: 4 },
  pipelines: { id: "pipelines", tileset: "vector_basin", kind: "vector", sourceLayer: "pipelines", order: 5 },
  wells: { id: "wells", tileset: "vector_basin", kind: "vector", sourceLayer: "wells", order: 6 },
  // Gauges are live dots from the telemetry replay, drawn by their own step.
  gauges: { id: "gauges", kind: "none", order: 7 },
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

/** A MapLibre source spec for a tileset, reading from the chosen tile source. */
export function sourceSpec(source: TileSource, info: TilesetInfo) {
  const common = { tiles: tileUrls(source, info.tileset), minzoom: info.minzoom, maxzoom: info.maxzoom, bounds: info.bounds };
  return info.type === "mvt" ? { type: "vector" as const, ...common } : { type: "raster" as const, tileSize: 256, ...common };
}

/** The MapLibre style layers for a layer def. Ids are `strata-<id>[-part]`. */
export function styleLayers(def: LayerDef): Record<string, unknown>[] {
  const source = def.tileset as string;
  const base = { source, ...(def.sourceLayer ? { "source-layer": def.sourceLayer } : {}) };
  switch (def.id) {
    case "imagery":
      return [{ id: "strata-imagery", type: "raster", source, paint: { "raster-opacity": 1, "raster-fade-duration": 150 } }];
    case "slope":
      return [{ id: "strata-slope", type: "raster", source, paint: { "raster-opacity": 0.55, "raster-fade-duration": 150 } }];
    case "hillshade":
      return [{ id: "strata-hillshade", type: "raster", source, paint: { "raster-opacity": 0.55, "raster-fade-duration": 150 } }];
    case "watersheds":
      return [
        { id: "strata-watersheds-fill", type: "fill", ...base, paint: { "fill-color": LILAC, "fill-opacity": 0.07 } },
        { id: "strata-watersheds-line", type: "line", ...base, paint: { "line-color": LILAC, "line-opacity": 0.6, "line-width": 1, "line-dasharray": [3, 2] } },
      ];
    case "surface":
      return [
        { id: "strata-surface-fill", type: "fill", ...base, paint: { "fill-color": ["case", ["==", ["get", "hero"], 1], GOLD, MINT], "fill-opacity": ["case", ["==", ["get", "hero"], 1], 0.2, 0.14] } },
        { id: "strata-surface-line", type: "line", ...base, paint: { "line-color": ["case", ["==", ["get", "hero"], 1], GOLD, MINT], "line-opacity": 0.85, "line-width": ["interpolate", ["linear"], ["zoom"], 5, 0.6, 12, 1.6] } },
      ];
    case "pipelines":
      return [{ id: "strata-pipelines", type: "line", ...base, paint: { "line-color": BLUE, "line-opacity": 0.9, "line-width": ["interpolate", ["linear"], ["zoom"], 5, 0.8, 12, 2.2] } }];
    case "wells":
      return [
        {
          id: "strata-wells",
          type: "circle",
          ...base,
          paint: {
            "circle-color": LAVA,
            "circle-radius": ["interpolate", ["linear"], ["zoom"], 5, 1.4, 10, 2.6, 15, 5],
            "circle-stroke-color": CORAL,
            "circle-stroke-width": 0.6,
            "circle-opacity": 0.9,
          },
        },
      ];
    default:
      return [];
  }
}

export const AOI_COLOR: [number, number, number] = [0xe8, 0xc4, 0x6a];
export const WELL_COLOR: [number, number, number] = [0xff, 0xf1, 0xc2];
