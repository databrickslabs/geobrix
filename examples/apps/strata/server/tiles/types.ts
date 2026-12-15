import type { TilePriority } from "./priority.js";

export type EngineSource = "dbsql" | "rt" | "lakebase";
export type TileSourceName = "volume" | EngineSource;
export const TILE_SOURCES: readonly TileSourceName[] = ["volume", "dbsql", "rt", "lakebase"];
export const ENGINE_SOURCES: readonly EngineSource[] = ["dbsql", "rt", "lakebase"];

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
  /** Terrain-RGB tiles: how the heights are packed, from the archive's metadata. */
  encoding?: "mapbox" | "terrarium";
  /** The archive is a sample window of a bigger one (a fixture): its box is where it has tiles, not where the data ends. Said by the archive's own metadata (`strata_window`). */
  window?: boolean;
  /** For a sample window: the tiles it holds, by level then row, as runs of columns (`{"10": {"415": [[216, 217]]}}`). The app outlines them in a fixture run (`strata_window_tiles`). */
  windowTiles?: Record<string, Record<string, [number, number][]>>;
}

/** The reference copy of every tileset: PMTiles archives on a Volume, read with range requests. */
export interface TileVolume {
  info(tileset: string): Promise<TilesetInfo | null>;
  /** The tile bytes, uncompressed; null when the tile is empty or the tileset is unknown. */
  getTile(tileset: string, z: number, x: number, y: number): Promise<Uint8Array | null>;
  /** Drops the tile bytes the Volume's reader keeps (not the headers and directories); the number of ranges dropped. Absent: the reader keeps none. */
  dropTiles?(): number;
}

/** A tile row of strata.tiles: the bytes and the `tile_type` column (mvt, png or webp) that says what they are. */
export interface EngineTile {
  tile: Uint8Array;
  /** The row's own type, when the table says it; it decides the Content-Type, not the Volume's archive. */
  type?: TileType;
  /** The tile holds only these layers (an engine that makes some layers of a tileset): the route fills the others from the Volume's tile. */
  layers?: string[];
}

/** Where a tile is: an engine that does not look it up by id (a database that makes it) needs the address. */
export interface TileAddress {
  z: number;
  x: number;
  y: number;
}

/** An engine that looks a tile up by its id in strata.tiles. Bare bytes are a tile whose type the engine cannot say. */
export interface TileEngine {
  getTile(tileset: string, id: bigint, signal: AbortSignal, at?: TileAddress, priority?: TilePriority): Promise<Uint8Array | EngineTile | null>;
  /**
   * The engine puts the requests that arrive together into one read, so a cold engine is not asked tile by tile: the route sends them all at once instead of one
   * probe first (which would be a second round trip for the rest of the view).
   */
  batches?: boolean;
  /** Whether the engine holds the tileset at all. With it, a tileset the engine lacks is learned once, not tile by tile. */
  hasTileset?(tileset: string, signal: AbortSignal): Promise<boolean>;
  /**
   * An engine that makes only some layers of a tileset, and only at some zooms: the layers it makes at `z`, or null when it makes none
   * (the tile is the Volume's, and says so). Absent: the engine makes the whole tile.
   */
  makes?(tileset: string, z: number): string[] | null;
}

export const isTileType = (v: unknown): v is TileType => typeof v === "string" && Object.prototype.hasOwnProperty.call(CONTENT_TYPES, v);

export const CONTENT_TYPES: Record<TileType, string> = {
  mvt: "application/vnd.mapbox-vector-tile",
  png: "image/png",
  jpeg: "image/jpeg",
  webp: "image/webp",
  avif: "image/avif",
};
