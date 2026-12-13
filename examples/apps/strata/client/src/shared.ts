// Types shared by the map, the loader and the panels. They mirror what the server sends.

/** What a tileset is: read from the archive header on the Volume (GET /api/tiles/info). */
export interface TilesetInfo {
  tileset: string;
  type: "mvt" | "png" | "jpeg" | "webp" | "avif";
  minzoom: number;
  maxzoom: number;
  bounds: [number, number, number, number];
  center: [number, number, number];
  /** Terrain-RGB tiles say how their heights are packed (the archive's own metadata): `mapbox` or `terrarium`. */
  encoding?: "mapbox" | "terrarium";
}

export interface WellPoint {
  well_id: string;
  /** The operator as the data holds it; empty when it holds none. */
  operator: string;
  /** TX or NM; empty when unknown. */
  state: string;
  status: string;
  /** The year the well was spudded; null when the data has none. */
  spud_year: number | null;
  lon: number;
  lat: number;
}

/** What the loader resolves for a set of layers: the tilesets they need and the live points to draw. */
export interface LayerState {
  /** The layer ids in force, in stacking order. */
  ids: string[];
  tilesets: Record<string, TilesetInfo>;
  wells: WellPoint[];
}
