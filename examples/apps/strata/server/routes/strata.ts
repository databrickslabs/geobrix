import type express from "express";
import type { PmtilesVolume } from "../tiles/pmtilesVolume.js";
import type { EngineSource, TileEngine, TileType } from "../tiles/types.js";
import { makeTilesRoute, registerTilesRoutes, type TilesRoute } from "./tiles.js";
import { registerPmtilesRange } from "./pmtilesRange.js";

/** The tilesets the app serves: the vector pyramid and the three raster pyramids. */
export const TILESET_TYPES: Record<string, TileType> = { vector_basin: "mvt", naip: "jpeg", hillshade: "png", slope: "png" };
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
  registerPmtilesRange(app, deps.volume);
  app.get("/api/strata/config", (_req, res) => {
    res.json(deps.defaults);
  });
  return route;
}
