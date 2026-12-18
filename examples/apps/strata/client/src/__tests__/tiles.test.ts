import { readFileSync } from "node:fs";
import path from "node:path";
import { describe, expect, test } from "vitest";
import { tileId, tileZxy } from "../../../server/tiles/tileId";

describe("tile id", () => {
  test("tile id matches the PMTiles spec for known values", () => {
    expect(tileId(0, 0, 0)).toBe(0n);
    expect(tileId(1, 0, 0)).toBe(1n);
    expect(tileId(1, 1, 0)).toBe(4n);
  });

  test("a zoom starts after all the tiles of the zooms below it", () => {
    expect(tileId(1, 0, 0)).toBe(1n);
    expect(tileId(2, 0, 0)).toBe(5n);
    expect(tileId(3, 0, 0)).toBe(21n);
  });

  test("the ids equal the GeoBrix kernel, including past 2^53", () => {
    const rows = JSON.parse(readFileSync(path.resolve(__dirname, "../../../fixtures/tile_ids.json"), "utf8")) as {
      z: number;
      x: number;
      y: number;
      id: string;
    }[];
    expect(rows.length).toBeGreaterThan(8);
    for (const r of rows) expect(tileId(r.z, r.x, r.y).toString(), `${r.z}/${r.x}/${r.y}`).toBe(r.id);
    expect(rows.some((r) => BigInt(r.id) > 2n ** 53n)).toBe(true);
  });

  test("a tile outside its zoom is refused", () => {
    expect(() => tileId(1, 2, 0)).toThrow(RangeError);
    expect(() => tileId(32, 0, 0)).toThrow(RangeError);
    expect(() => tileId(1, -1, 0)).toThrow(RangeError);
  });
});

describe("tile id inverse", () => {
  test("tileZxy undoes tileId", () => {
    const cases: [number, number, number][] = [[0, 0, 0], [1, 1, 0], [3, 5, 2], [7, 34, 51], [12, 840, 1650], [15, 6700, 13300], [31, 2147483647, 1]];
    for (const [z, x, y] of cases) expect(tileZxy(tileId(z, x, y))).toEqual([z, x, y]);
  });
  test("every tile of zoom 4 round-trips", () => {
    for (let x = 0; x < 16; x++) for (let y = 0; y < 16; y++) expect(tileZxy(tileId(4, x, y))).toEqual([4, x, y]);
  });
});
