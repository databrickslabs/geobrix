// No made-up pixels in the committed fixtures: every raster fixture carries the record of the real archive or file it was cut from.
//
// A raster archive (PNG, JPEG, WebP or AVIF tiles) is a window of a real tileset only when its metadata has `strata_fixture`, which
// scripts/fixtures_from_tiles.py writes. make_fixtures.py --synthetic still makes stand-ins for an offline machine; this test fails if one is committed.
import fs from "node:fs";
import path from "node:path";
import { PMTiles, TileType } from "pmtiles";
import { describe, expect, test } from "vitest";
import { FileSource } from "../tiles/pmtilesVolume";

const FIXTURES = path.resolve(__dirname, "../../fixtures");
const RASTER = new Set([TileType.Png, TileType.Jpeg, TileType.Webp, TileType.Avif]);

describe("committed raster fixtures are real", () => {
  const archives = fs.readdirSync(FIXTURES).filter((f) => f.endsWith(".pmtiles"));

  test("there are raster archives to check", () => {
    expect(archives.length).toBeGreaterThan(0);
  });

  for (const file of archives) {
    test(`${file}: a raster archive says which real archive it was cut from`, async () => {
      const archive = new PMTiles(new FileSource(path.join(FIXTURES, file)));
      const header = await archive.getHeader();
      if (!RASTER.has(header.tileType)) return; // vector tiles are not pixels
      const meta = (await archive.getMetadata()) as Record<string, unknown>;
      expect(meta.strata_fixture, `${file} has no strata_fixture: a synthetic raster (make_fixtures.py --synthetic) or an uncut copy`).toBeTruthy();
    });
  }
});
