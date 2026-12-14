// A local fixture run holds real tiles inside windows, not the whole archive. Where a tileset is a sample window (`window` in /api/tiles/info, from the archive's own
// metadata) the map outlines the tiles it holds, and the footer says what the outlines are, so a drop-out outside them reads as expected. An archive that is whole (every
// tileset of a deployed app, read from the Volume) has no window: nothing is drawn and nothing is said.
import type { TilesetInfo } from "../shared";

export const FIXTURE_CHIP = "Local fixtures: real tiles inside the outlines";

/** Whether any tileset is a sample window with its tiles named: a fixture run. */
export function fixtureMode(infos: Record<string, TilesetInfo> | null | undefined): boolean {
  return !!infos && Object.values(infos).some((i) => i.window && i.windowTiles);
}

/** The tile level a tileset is drawn at for a map zoom: a 512 px vector tile is the level below the zoom, a 256 px raster tile the one at zoom + 1 (as coverage.ts). */
export function levelAt(info: Pick<TilesetInfo, "type" | "minzoom" | "maxzoom">, zoom: number): number | null {
  const z = info.type === "mvt" ? Math.floor(zoom) : Math.round(zoom + 1);
  if (zoom < info.minzoom) return null;
  return Math.min(info.maxzoom, z);
}

const lng = (x: number, z: number): number => (x / 2 ** z) * 360 - 180;
const lat = (y: number, z: number): number => (Math.atan(Math.sinh(Math.PI * (1 - (2 * y) / 2 ** z))) * 180) / Math.PI;

/** The edges of the tiles of one level that have no tile of the window beside them: the outline of the block, drawn once, with no line between two tiles. */
export function outlineOf(rows: Record<string, [number, number][]>, z: number): [number, number][][] {
  const has = new Set<string>();
  for (const [y, runs] of Object.entries(rows)) for (const [a, b] of runs) for (let x = a; x <= b; x++) has.add(`${x}/${y}`);
  const out: [number, number][][] = [];
  const seg = (x0: number, y0: number, x1: number, y1: number) => out.push([[lng(x0, z), lat(y0, z)], [lng(x1, z), lat(y1, z)]]);
  for (const k of has) {
    const [x, y] = k.split("/").map(Number);
    if (!has.has(`${x - 1}/${y}`)) seg(x, y, x, y + 1);
    if (!has.has(`${x + 1}/${y}`)) seg(x + 1, y, x + 1, y + 1);
    if (!has.has(`${x}/${y - 1}`)) seg(x, y, x + 1, y);
    if (!has.has(`${x}/${y + 1}`)) seg(x, y + 1, x + 1, y + 1);
  }
  return out;
}

/** The outlines of the windows at a zoom, one line feature for each windowed tileset, as a GeoJSON collection. */
export function windowOutlines(infos: TilesetInfo[], zoom: number): { type: "FeatureCollection"; features: unknown[] } {
  const features: unknown[] = [];
  for (const info of infos) {
    if (!info.window || !info.windowTiles) continue;
    const z = levelAt(info, zoom);
    if (z === null) continue;
    // A level the window does not hold is drawn from the nearest one it does (a source past its last level overzooms it).
    const have = Object.keys(info.windowTiles).map(Number);
    const at = have.includes(z) ? z : have.filter((h) => h <= z).sort((a, b) => b - a)[0];
    if (at === undefined) continue;
    const lines = outlineOf(info.windowTiles[String(at)], at);
    if (lines.length) features.push({ type: "Feature", properties: { tileset: info.tileset, z: at }, geometry: { type: "MultiLineString", coordinates: lines } });
  }
  return { type: "FeatureCollection", features };
}
