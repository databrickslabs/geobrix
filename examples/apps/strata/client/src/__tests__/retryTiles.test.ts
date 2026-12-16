import { describe, expect, test } from "vitest";
import { retryTiles, tileIdOf } from "../map/retryTiles";

/** A map that has some sources and says what it was asked to refresh. */
function fakeMap(have: string[]) {
  const calls: { id: string; tiles?: { z: number; x: number; y: number }[] }[] = [];
  return {
    calls,
    getSource: (id: string) => (have.includes(id) ? {} : undefined),
    refreshTiles: (id: string, tiles?: { z: number; x: number; y: number }[]) => void calls.push({ id, tiles }),
  };
}

describe("asking again for the tiles an engine did not serve", () => {
  test("a tile key is a z/x/y", () => {
    expect(tileIdOf("11/432/832")).toEqual({ z: 11, x: 432, y: 832 });
    expect(tileIdOf("11/432")).toBeNull();
    expect(tileIdOf("a/b/c")).toBeNull();
    expect(tileIdOf("11/-1/2")).toBeNull();
  });

  // A vector tile that errored is reloaded by the map only when it is named: the map's reload of a whole source puts it back to loading, and a vector source
  // then waits on a load that is no longer running (maplibre-gl TileManager.reload, VectorTileSource.loadTile), so no request goes out.
  test("each tile that was not served is named to the map, for the source it belongs to", () => {
    const m = fakeMap(["vector_basin", "naip"]);
    retryTiles(m, ["naip", "vector_basin"], [
      { tileset: "vector_basin", key: "11/432/832" },
      { tileset: "vector_basin", key: "11/433/831" },
      { tileset: "naip", key: "13/1731/3329" },
    ]);
    expect(m.calls).toEqual([
      { id: "naip", tiles: [{ z: 13, x: 1731, y: 3329 }] },
      { id: "vector_basin", tiles: [{ z: 11, x: 432, y: 832 }, { z: 11, x: 433, y: 831 }] },
    ]);
  });

  test("a tileset with no tile named is reloaded whole, and one the map does not have is left alone", () => {
    const m = fakeMap(["naip"]);
    retryTiles(m, ["naip", "slope"], []);
    expect(m.calls).toEqual([{ id: "naip", tiles: undefined }]);
  });

  test("a key that is not a tile is not named, and a tileset left with none is reloaded whole", () => {
    const m = fakeMap(["naip"]);
    retryTiles(m, ["naip"], [{ tileset: "naip", key: "?" }]);
    expect(m.calls).toEqual([{ id: "naip", tiles: undefined }]);
  });
});
