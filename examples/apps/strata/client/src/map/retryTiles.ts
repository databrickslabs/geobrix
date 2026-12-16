// Asking the map again for the tiles an engine did not serve (the badge's retry while the presenter waits).
export interface TileId {
  z: number;
  x: number;
  y: number;
}

/** The part of the map the retry uses. */
export interface RetryMap {
  getSource(id: string): unknown;
  refreshTiles(sourceId: string, tileIds?: TileId[]): void;
}

/** `z/x/y` as a tile id; null for a key that is not one. */
export function tileIdOf(key: string): TileId | null {
  const m = /^(\d+)\/(\d+)\/(\d+)$/.exec(key);
  return m ? { z: Number(m[1]), x: Number(m[2]), y: Number(m[3]) } : null;
}

/**
 * Asks again for the tiles of `tilesets` that were not served. Each tile is named to the map: a whole-source reload puts an errored vector tile back to
 * "loading" while its source still waits on the load that failed (maplibre-gl `TileManager.reload` and `VectorTileSource.loadTile`), so the tile is never asked
 * for; a named tile is reloaded as an expired one, which asks. A tileset with no tile named is reloaded whole, and one the map has no source for is left alone.
 */
export function retryTiles(map: RetryMap, tilesets: string[], tiles: { tileset: string; key: string }[] = []): void {
  for (const id of tilesets) {
    if (!map.getSource(id)) continue;
    const ids = tiles.flatMap((t) => (t.tileset === id ? [tileIdOf(t.key)] : [])).filter((t): t is TileId => t !== null);
    if (ids.length) map.refreshTiles(id, ids);
    else map.refreshTiles(id);
  }
}
