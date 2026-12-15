// Which tiles a view needs. A tile is needed when it intersects the viewport, not only when it lies wholly inside it: the range is the floor of the west and
// north edges to the floor of the east and south edges (a tile that only a sliver of the view reaches counts), and a buffer of whole tiles may be added all round.
// MapLibre's own coverage and a source's `bounds` work the same way (floor and ceil); this is the arithmetic the tests hold the map to.

export type Bounds = [west: number, south: number, east: number, north: number];

export interface TileRange {
  z: number;
  x0: number;
  x1: number;
  y0: number;
  y1: number;
}

const MAX_LAT = 85.0511287798;

/** The tile column and row of a point at a zoom, as fractions: the whole part is the tile, the rest is where in it. */
export function tileFraction(lng: number, lat: number, z: number): { x: number; y: number } {
  const n = 2 ** z;
  const la = Math.max(-MAX_LAT, Math.min(MAX_LAT, lat));
  const rad = (la * Math.PI) / 180;
  return { x: ((lng + 180) / 360) * n, y: ((1 - Math.log(Math.tan(rad) + 1 / Math.cos(rad)) / Math.PI) / 2) * n };
}

/**
 * The tiles of a zoom that the bounds touch or intersect, plus `buffer` whole tiles on every side, held to the world. The edges are inclusive: a tile that only shares
 * an edge with the bounds (the bounds' west edge lies exactly on the line between tile x - 1 and x) is in the range, so no tile is dropped for being only on the edge.
 */
export function tileRange(bounds: Bounds, z: number, buffer = 0): TileRange {
  const n = 2 ** z;
  const nw = tileFraction(bounds[0], bounds[3], z);
  const se = tileFraction(bounds[2], bounds[1], z);
  const clamp = (v: number) => Math.max(0, Math.min(n - 1, v));
  return { z, x0: clamp(Math.ceil(nw.x) - 1 - buffer), x1: clamp(Math.floor(se.x) + buffer), y0: clamp(Math.ceil(nw.y) - 1 - buffer), y1: clamp(Math.floor(se.y) + buffer) };
}

/** Whether tile `z/x/y` touches or intersects the bounds, edges included. */
export function touches(tile: string, bounds: Bounds): boolean {
  const [z, x, y] = tile.split("/").map(Number);
  const nw = tileFraction(bounds[0], bounds[3], z);
  const se = tileFraction(bounds[2], bounds[1], z);
  return x <= se.x && x + 1 >= nw.x && y <= se.y && y + 1 >= nw.y;
}

/** Every `z/x/y` of a range. */
export function tilesOf(r: TileRange): string[] {
  const out: string[] = [];
  for (let x = r.x0; x <= r.x1; x++) for (let y = r.y0; y <= r.y1; y++) out.push(`${r.z}/${x}/${y}`);
  return out;
}

/**
 * The zoom of the tiles a source draws at a map zoom: a raster source rounds the zoom to the nearest level (MapLibre's `roundZoom`; a 256 px tile is drawn one zoom
 * deeper than a 512 px one), a vector source takes the whole level below. Held to the source's last zoom.
 */
export function tileZoom(mapZoom: number, source: { maxzoom: number; tileSize: number }): number {
  return Math.min(source.maxzoom, source.tileSize === 256 ? Math.round(mapZoom + 1) : Math.floor(mapZoom));
}

/**
 * The tiles a source asks for in a view: at the zoom the map draws it (a 256 px raster tile is drawn one zoom deeper than a 512 px one), held between the
 * source's own first and last zoom. Past the last zoom the tiles are the last zoom's, each stretched, so the tiles of the parent that cover the view.
 */
export function coveringTiles(bounds: Bounds, mapZoom: number, source: { minzoom: number; maxzoom: number; tileSize: number }, buffer = 0): string[] {
  // A source is asked for from the level its first zoom names, not from the map zoom of the same number: a 256 px raster source is drawn a zoom deeper, so its first tiles are asked for a whole zoom earlier.
  const level = source.tileSize === 256 ? Math.round(mapZoom + 1) : Math.floor(mapZoom);
  if (level < source.minzoom) return [];
  return tilesOf(tileRange(bounds, tileZoom(mapZoom, source), buffer));
}

/** Whether a tile only partly lies inside the bounds: it runs over an edge of the view. */
export function straddles(tile: string, bounds: Bounds): boolean {
  const [z, x, y] = tile.split("/").map(Number);
  const nw = tileFraction(bounds[0], bounds[3], z);
  const se = tileFraction(bounds[2], bounds[1], z);
  return x < nw.x || x + 1 > se.x || y < nw.y || y + 1 > se.y;
}
