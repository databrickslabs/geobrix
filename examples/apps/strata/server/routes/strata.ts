import type express from "express";
import type { PmtilesVolume } from "../tiles/pmtilesVolume.js";
import type { EngineSource, TileEngine, TileType } from "../tiles/types.js";
import { makeTilesRoute, registerServingRoute, registerTilesRoutes, type TilesRoute } from "./tiles.js";
import { registerPmtilesRange } from "./pmtilesRange.js";
import { registerPrivateRoutes } from "./private.js";

/**
 * The tilesets the app serves, with the tile type the data lane writes each as: the vector pyramid is gzip MVT, the imagery and
 * the hillshade are lossy WebP, and the slope overlay is PNG (its alpha must be exact). The Volume archive's header is the
 * authority; these are what an engine tile is typed with when the header cannot be read.
 */
export const TILESET_TYPES: Record<string, TileType> = { vector_basin: "mvt", naip: "webp", hillshade: "webp", slope: "png", terrain: "png", naip_2012: "webp", change: "mvt", viewshed: "png", contours: "mvt", change_aoi_s: "mvt", slope_aoi_s: "png", terrain_aoi_s: "png",
  // The raster lane's tilesets: NAIP in false colour and NDVI for two vintages, Lease A's local relief, the basin's shaded relief, and one archive for each NAIP vintage of the timelapse.
  naip_aoi_s: "webp", emit_ch4: "png", emit_plumes: "mvt", cir_2012: "webp", cir_2024: "webp", ndvi_2012: "webp", ndvi_2024: "webp", lrm: "webp", lrm_naip: "webp", relief_basin: "webp",
  ...Object.fromEntries([2012, 2014, 2016, 2018, 2020, 2022, 2024].map((y) => [`naip_lease_a_${y}`, "webp" as TileType])) };
export const TILESETS = Object.keys(TILESET_TYPES);

export interface StrataDeps {
  volume: PmtilesVolume;
  engines: Partial<Record<EngineSource, TileEngine>>;
  /** Values every analytics query takes, such as `strata_schema`. */
  defaults: Record<string, string>;
  timeoutMs?: number;
}

/** Mounts the tile routes, the archive range route and the app config. Returns the tile route for tests and tools. */
export function registerStrataRoutes(app: express.Application, deps: StrataDeps): TilesRoute {
  const route = makeTilesRoute({ volume: deps.volume, engines: deps.engines, timeoutMs: deps.timeoutMs, typeHints: TILESET_TYPES });
  registerTilesRoutes(app, route, TILESETS);
  registerServingRoute(app, route);
  registerPmtilesRange(app, deps.volume);
  // The headers of the catalog are read as the app starts and kept read, so the first tile of a step is not the one that reads them.
  deps.volume.warm?.(TILESETS);
  registerPrivateRoutes(app);
  app.get("/api/strata/config", (_req, res) => {
    res.json(deps.defaults);
  });
  return route;
}
