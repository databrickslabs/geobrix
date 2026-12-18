// What is within 1 km of the strongest methane plume, as a map source: a halo on each well, an outline on each pad, and the dashed line 1 km from the plume.
import type { PlumeAssets } from "../shared";

export const ASSETS_SOURCE = "emit_assets";
/** The side of the square drawn round a pad, in metres: a pad is a point in the table, and a pad's pad is about this big. */
export const PAD_SIDE_M = 70;

/** A square of `side` metres round a point, as a closed ring of lon/lat. */
export function padSquare(lon: number, lat: number, side = PAD_SIDE_M): [number, number][] {
  const dlat = side / 2 / 110574;
  const dlon = side / 2 / (111320 * Math.cos((lat * Math.PI) / 180));
  return [[lon - dlon, lat - dlat], [lon + dlon, lat - dlat], [lon + dlon, lat + dlat], [lon - dlon, lat + dlat], [lon - dlon, lat - dlat]];
}

export function assetsGeoJson(a: PlumeAssets | null): { type: "FeatureCollection"; features: unknown[] } {
  if (!a) return { type: "FeatureCollection", features: [] };
  const features: unknown[] = [];
  for (const w of a.wells) features.push({ type: "Feature", properties: { part: "well", status: w.status, distance_m: w.distance_m }, geometry: { type: "Point", coordinates: [w.lon, w.lat] } });
  for (const p of a.pads) features.push({ type: "Feature", properties: { part: "pad", status: p.status, distance_m: p.distance_m }, geometry: { type: "LineString", coordinates: padSquare(p.lon, p.lat) } });
  if (a.ring) features.push({ type: "Feature", properties: { part: "ring" }, geometry: a.ring });
  return { type: "FeatureCollection", features };
}

/** The rows of the assets query and the ring query as the map reads them. */
export function toPlumeAssets(assets: Record<string, unknown>[], ring: Record<string, unknown>[]): PlumeAssets {
  const num = (v: unknown): number | null => (v == null || v === "" || !Number.isFinite(Number(v)) ? null : Number(v));
  const at = (r: Record<string, unknown>) => {
    const lon = num(r.lon);
    const lat = num(r.lat);
    return lon === null || lat === null ? [] : [{ kind: String(r.asset_kind), lon, lat, status: r.asset_status == null ? "" : String(r.asset_status), distance_m: num(r.distance_m) ?? 0 }];
  };
  const rows = assets.flatMap(at);
  const part = (kind: string) => rows.filter((r) => r.kind === kind).map(({ lon, lat, status, distance_m }) => ({ lon, lat, status, distance_m }));
  let geometry: PlumeAssets["ring"] = null;
  try {
    const g = ring[0]?.ring ? JSON.parse(String(ring[0].ring)) : null;
    if (g?.type === "Polygon") geometry = { type: "LineString", coordinates: g.coordinates[0] };
    else if (g?.type === "MultiPolygon") geometry = { type: "LineString", coordinates: g.coordinates[0][0] };
  } catch {
    geometry = null;
  }
  return { wells: part("well"), pads: part("pad"), ring: geometry };
}
