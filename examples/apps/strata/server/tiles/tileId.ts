// The PMTiles v3 tile id: one BIGINT per XYZ tile, zooms in order, a Hilbert curve inside each zoom.
// It is the key of strata.tiles and must equal gbx_tile_id; fixtures/tile_ids.json holds values from the GeoBrix kernel.

export const MAX_ZOOM = 31;

/** The tile id of an XYZ tile. Throws on a zoom outside 0..31 or a column or row outside the zoom. */
export function tileId(z: number, x: number, y: number): bigint {
  if (!Number.isInteger(z) || z < 0 || z > MAX_ZOOM) throw new RangeError(`zoom ${z} is outside 0..${MAX_ZOOM}`);
  const n = 1n << BigInt(z);
  if (!Number.isInteger(x) || !Number.isInteger(y) || x < 0 || y < 0 || BigInt(x) >= n || BigInt(y) >= n) {
    throw new RangeError(`tile ${z}/${x}/${y} is outside the zoom`);
  }
  // Tiles in all the zooms below z: (4^z - 1) / 3.
  let acc = ((1n << BigInt(2 * z)) - 1n) / 3n;
  let tx = BigInt(x);
  let ty = BigInt(y);
  for (let s = n >> 1n; s > 0n; s >>= 1n) {
    const rx = (tx & s) > 0n ? 1n : 0n;
    const ry = (ty & s) > 0n ? 1n : 0n;
    acc += s * s * ((3n * rx) ^ ry);
    if (ry === 0n) {
      if (rx === 1n) {
        tx = s - 1n - tx;
        ty = s - 1n - ty;
      }
      [tx, ty] = [ty, tx];
    }
  }
  return acc;
}

/** The XYZ tile of a tile id: the inverse of {@link tileId}. */
export function tileZxy(id: bigint): [number, number, number] {
  if (id < 0n) throw new RangeError("a tile id is not negative");
  let z = 0;
  let start = 0n; // ids below this are in zooms under z
  for (; z <= MAX_ZOOM; z++) {
    const count = 1n << BigInt(2 * z);
    if (id < start + count) break;
    start += count;
  }
  if (z > MAX_ZOOM) throw new RangeError("the tile id is past zoom 31");
  let t = id - start;
  const n = 1n << BigInt(z);
  let x = 0n;
  let y = 0n;
  for (let s = 1n; s < n; s <<= 1n) {
    const rx = 1n & (t >> 1n);
    const ry = 1n & (t ^ rx);
    if (ry === 0n) {
      if (rx === 1n) {
        x = s - 1n - x;
        y = s - 1n - y;
      }
      [x, y] = [y, x];
    }
    x += s * rx;
    y += s * ry;
    t >>= 2n;
  }
  return [z, Number(x), Number(y)];
}
