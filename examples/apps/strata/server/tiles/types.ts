export type EngineSource = "dbsql" | "rt";
export type TileSourceName = "volume" | EngineSource;
export const TILE_SOURCES: readonly TileSourceName[] = ["volume", "dbsql", "rt"];

export type TileType = "mvt" | "png" | "jpeg" | "webp" | "avif";

/** What a tileset is, read from the archive header on the Volume. */
export interface TilesetInfo {
  tileset: string;
  type: TileType;
  minzoom: number;
  maxzoom: number;
  /** [west, south, east, north] in degrees. */
  bounds: [number, number, number, number];
  center: [number, number, number];
}

/** The reference copy of every tileset: PMTiles archives on a Volume, read with range requests. */
export interface TileVolume {
  info(tileset: string): Promise<TilesetInfo | null>;
  /** The tile bytes, uncompressed; null when the tile is empty or the tileset is unknown. */
  getTile(tileset: string, z: number, x: number, y: number): Promise<Uint8Array | null>;
}

/** An engine that looks a tile up by its id in strata.tiles. */
export interface TileEngine {
  getTile(tileset: string, id: bigint, signal: AbortSignal): Promise<Uint8Array | null>;
}

export const CONTENT_TYPES: Record<TileType, string> = {
  mvt: "application/vnd.mapbox-vector-tile",
  png: "image/png",
  jpeg: "image/jpeg",
  webp: "image/webp",
  avif: "image/avif",
};
