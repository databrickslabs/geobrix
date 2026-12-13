import { describe, expect, test } from "vitest";
import { coveringTiles, straddles, tileFraction, tileRange, tilesOf, type Bounds } from "../map/coverage";

// z2 is a 4 by 4 world of 90-degree columns. The columns' edges are at -180, -90, 0, 90, 180.
describe("the tiles a view needs are the ones it intersects, not only the ones inside it", () => {
  test("a view that reaches a sliver into a tile needs that tile, on every side", () => {
    const view: Bounds = [-89.9, -10, 0.1, 10]; // the last 0.1 degree of column 1, all of column 1 and 0.1 degree of column 2
    const r = tileRange(view, 2);
    expect([r.x0, r.x1]).toEqual([1, 2]);
    // a view inside one column needs that column alone
    expect(tileRange([-80, -10, -10, 10], 2)).toMatchObject({ x0: 1, x1: 1 });
    // a view that crosses a row edge by a sliver needs both rows
    const rows = tileRange([-80, -0.01, -10, 0.01], 2);
    expect([rows.y0, rows.y1]).toEqual([1, 2]);
  });

  test("every tile that any part of the view touches is in the range (a scan of views, against a brute-force test of each tile)", () => {
    const z = 6;
    const n = 2 ** z;
    for (const [w, s] of [[-104.65, 31.57], [-103.9, 32.01], [10.3, -45.2], [-179.9, 80], [179, -80]] as const) {
      for (const [dw, dh] of [[0.05, 0.03], [0.4, 0.2], [3, 2]] as const) {
        const view: Bounds = [w, Math.max(-85, s), Math.min(179.99, w + dw), Math.min(85, s + dh)];
        const range = new Set(tilesOf(tileRange(view, z)));
        const nw = tileFraction(view[0], view[3], z);
        const se = tileFraction(view[2], view[1], z);
        for (let x = 0; x < n; x++) {
          for (let y = 0; y < n; y++) {
            // a tile intersects when its box overlaps the view's box
            const hit = x < se.x && x + 1 > nw.x && y < se.y && y + 1 > nw.y;
            if (hit) expect(range.has(`${z}/${x}/${y}`), `${z}/${x}/${y} for ${view}`).toBe(true);
          }
        }
      }
    }
  });

  test("a buffer of one tile adds a ring all round, and the world's edge holds it", () => {
    const view: Bounds = [-80, -10, -10, 10];
    const plain = tileRange(view, 2);
    const ringed = tileRange(view, 2, 1);
    expect([ringed.x0, ringed.x1, ringed.y0, ringed.y1]).toEqual([plain.x0 - 1, plain.x1 + 1, plain.y0 - 1, plain.y1 + 1]);
    const corner = tileRange([-179.9, 80, -170, 84], 2, 1);
    expect([corner.x0, corner.y0]).toEqual([0, 0]);
    expect(tilesOf(tileRange([-180, -85, 180, 85], 1))).toHaveLength(4);
  });

  test("a 256 px raster source is drawn a zoom deeper than a 512 px one, held to its own zooms, and past its last zoom its last tiles stretch", () => {
    const view: Bounds = [-104.65, 31.57, -104.55, 31.62];
    const raster = { minzoom: 12, maxzoom: 14, tileSize: 256 };
    const vector = { minzoom: 10, maxzoom: 16, tileSize: 512 };
    expect(coveringTiles(view, 13.13, raster)[0].startsWith("14/")).toBe(true);
    expect(coveringTiles(view, 13.13, vector)[0].startsWith("13/")).toBe(true);
    expect(coveringTiles(view, 15.5, raster).every((t) => t.startsWith("14/"))).toBe(true);
    // A raster source rounds to the nearest level: 12.94 draws the z14 tiles, 12.4 the z13 ones.
    expect(coveringTiles(view, 12.94, { ...raster, maxzoom: 16 })[0].startsWith("14/")).toBe(true);
    expect(coveringTiles(view, 12.4, { ...raster, maxzoom: 16 })[0].startsWith("13/")).toBe(true);
    expect(coveringTiles(view, 11, raster)).toEqual([]);
    expect(coveringTiles(view, 13.13, raster, 1).length).toBeGreaterThan(coveringTiles(view, 13.13, raster).length);
  });

  test("a tile that runs over an edge of the view is one that straddles it", () => {
    const view: Bounds = [-89.9, -10, -10, 10];
    expect(straddles("2/1/1", view)).toBe(true);
    expect(straddles("2/1/2", view)).toBe(true);
    expect(straddles("4/8/8", [-100, -50, 100, 50])).toBe(false);
  });
});
