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
  /** A sample window of a bigger archive (a fixture run): the map can look past its box. */
  window?: boolean;
  /** The tiles a sample window holds, by level then row, as runs of columns: the app outlines them in a fixture run. */
  windowTiles?: Record<string, Record<string, [number, number][]>>;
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

/** One change polygon as the `change_polygons` table holds it: what the tile does not carry (the flights it lies between, the nearest well). */
export interface ChangeRow {
  id: string;
  acres: number | null;
  first_year: number | null;
  last_year: number | null;
  /** Metres to the nearest well; null where none is within 5 km. */
  nearest_well_m: number | null;
  has_well_100m: boolean;
  is_pad: boolean;
}

/** The proposed pad's viewshed as `viewshed_summary` holds it: where the pad is, what looks from it, and the area it can be seen from. */
export interface ViewshedRow {
  pad_id: string;
  pad_lon: number;
  pad_lat: number;
  elevation_m: number;
  observer_height_m: number;
  target_height_m: number;
  radius_km: number;
  visible_acres: number;
  visible_km2: number;
}

/** One screened cell of the basin (a `scale_screening` row): a square of the grid with the counts of what is in it. */
export interface ScreeningCell {
  cell_id: string;
  county: string;
  state: string;
  /** How many of the eight classes of asset the cell holds (0 to 8). */
  classes_hit: number;
  wells_active: number;
  buildings: number;
  storage_tanks: number;
  pipeline_km: number;
  roads_km: number;
  /** The counts that say which of the eight classes the cell holds. Absent when the query that made the cell did not read them (an older recording). */
  wells_permitted?: number;
  powerline_km?: number;
  /** BLM and GLO leases together. */
  leases?: number;
  west: number;
  south: number;
  east: number;
  north: number;
}

/** What the loader resolves for a set of layers: the tilesets they need and the live points to draw. */
/** What an EMIT plume's tile does not carry, from the `emit_plumes` table (no operator: a plume is a lead, not an attribution). */
export interface PlumeRow {
  emit_id: string;
  /** Metres to the nearest well; 0 when a well is inside the outline. */
  nearest_well_m: number | null;
  active_wells_near: number | null;
  max_conc_ppmm: number | null;
  wells_near: number | null;
  pads_near: number | null;
}

/** The wells and pads within 1 km of the strongest methane plume, and the line 1 km from its outline (lon/lat). */
export interface PlumeAssets {
  wells: { lon: number; lat: number; status: string; distance_m: number }[];
  pads: { lon: number; lat: number; status: string; distance_m: number }[];
  ring: { type: "LineString"; coordinates: [number, number][] } | null;
}

export interface LayerState {
  /** The layer ids in force, in stacking order. */
  ids: string[];
  tilesets: Record<string, TilesetInfo>;
  wells: WellPoint[];
  /** The outer rings of the area the step is about (the lease, or the drawn area), while the lease's wells layer is on: the layer is cut to it. */
  aoi?: [number, number][][];
  /** The change polygons' table rows, while the change layer is on: the tooltip reads what the tiles do not carry. */
  changes?: ChangeRow[];
  /** The EMIT plumes' table rows, while the plume layer is on: the tooltip reads the distance to the nearest well. */
  plumes?: PlumeRow[];
  /** What is within 1 km of the strongest plume, while the methane step's assets layer is on. */
  plumeAssets?: PlumeAssets;
  /** The two flights the change is between (`change_summary`: the older year and the newer), for the swipe handle. */
  changeYears?: { older: string; newer: string };
  /** The screened cells of the basin, while the screening layer is on. */
  cells?: ScreeningCell[];
  /** Loving and Ward as they look below the first zoom of the change tiles: the two counties' rings and a dot for each polygon (lon, lat, acres). */
  scaleChange?: { rings: [number, number][][]; /** Each county's outer ring and its name (Loving, Ward), for its own colour and its label. */ counties: { name: string; ring: [number, number][] }[]; dots: { lon: number; lat: number; acres: number }[] };
  /** The pad's viewshed row, while the viewshed layer is on: the tooltip and the marker of the pad read it. */
  viewshed?: ViewshedRow;
}
