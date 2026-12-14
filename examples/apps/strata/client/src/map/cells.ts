// The screened cells of the basin as a GeoJSON source: a square for each row of `scale_screening`, with the counts the tooltip says.
import type { ScreeningCell } from "../shared";

/** The id of the GeoJSON source and the prefix of its style layers. */
export const CELLS_SOURCE = "screening";
/** The source of the one cell the presenter picked: drawn over the rest with a bright outline. */
export const PICK_SOURCE = "screening-pick";

/** The cell id of a grid column and row: `c<i>_<j>`, as the screening table writes it. */
export const cellId = (i: number, j: number): string => `c${i}_${j}`;

/** A cell from its row (`i`, `j` and the counts) and the size of a cell in degrees: its box is `i` and `j` times that size. */
export function toCell(r: Record<string, unknown>, deg: number): ScreeningCell | null {
  const i = Number(r.i);
  const j = Number(r.j);
  if (!Number.isInteger(i) || !Number.isInteger(j) || !(deg > 0)) return null;
  const n = (v: unknown): number => (v === null || v === undefined || v === "" || !Number.isFinite(Number(v)) ? 0 : Number(v));
  const round = (v: number) => Math.round(v * 1e6) / 1e6;
  // A count the query did not read stays absent: the class is then unknown, never "none".
  const opt = (k: string): { [x: string]: number } => (r[k] === undefined ? {} : { [k]: n(r[k]) });
  return {
    cell_id: cellId(i, j),
    county: r.county == null ? "" : String(r.county),
    state: r.state == null ? "" : String(r.state),
    classes_hit: n(r.classes_hit),
    wells_active: n(r.wells_active),
    buildings: n(r.buildings),
    storage_tanks: n(r.storage_tanks),
    pipeline_km: n(r.pipeline_km),
    roads_km: n(r.roads_km),
    ...opt("wells_permitted"),
    ...opt("powerline_km"),
    ...opt("leases"),
    west: round(i * deg),
    south: round(j * deg),
    east: round((i + 1) * deg),
    north: round((j + 1) * deg),
  };
}

export interface CellCollection {
  type: "FeatureCollection";
  features: { type: "Feature"; id: number; geometry: { type: "Polygon"; coordinates: [number, number][][] }; properties: Record<string, string | number> }[];
}

/** The cells as polygons; the feature properties are the counts, the county and the id. */
export function cellsGeoJson(cells: ScreeningCell[]): CellCollection {
  return {
    type: "FeatureCollection",
    features: cells.map((c, k) => ({
      type: "Feature",
      id: k,
      geometry: { type: "Polygon", coordinates: [[[c.west, c.south], [c.east, c.south], [c.east, c.north], [c.west, c.north], [c.west, c.south]]] },
      properties: { cell_id: c.cell_id, county: c.county, state: c.state, classes_hit: c.classes_hit, wells_active: c.wells_active, buildings: c.buildings, storage_tanks: c.storage_tanks, pipeline_km: c.pipeline_km, roads_km: c.roads_km, ...optionalCounts(c) },
    })),
  };
}

/** The counts of the classes the cell may not carry, for the feature properties: only those that are there. */
function optionalCounts(c: ScreeningCell): Record<string, number> {
  const out: Record<string, number> = {};
  for (const k of ["wells_permitted", "powerline_km", "leases"] as const) if (c[k] !== undefined) out[k] = c[k] as number;
  return out;
}
