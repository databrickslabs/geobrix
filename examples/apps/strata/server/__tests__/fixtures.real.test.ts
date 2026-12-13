// No made-up pixels in the committed fixtures: every raster fixture carries the record of the real archive or file it was cut from.
//
// A raster archive (PNG, JPEG, WebP or AVIF tiles) is a window of a real tileset only when its metadata has `strata_fixture`, which
// scripts/fixtures_from_tiles.py writes. A product GeoTIFF is real only when products/PROVENANCE.json names its Volume source and its
// bytes. make_fixtures.py --synthetic still makes stand-ins for an offline machine; this test fails if one is committed.
import fs from "node:fs";
import path from "node:path";
import { createHash } from "node:crypto";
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

  test("every product GeoTIFF is named in products/PROVENANCE.json with its Volume source, size and sha256", () => {
    const dir = path.join(FIXTURES, "products");
    const tifs = fs.existsSync(dir) ? fs.readdirSync(dir).filter((f) => f.endsWith(".tif")) : [];
    const record = JSON.parse(fs.readFileSync(path.join(dir, "PROVENANCE.json"), "utf8")) as Record<string, { source: string; bytes: number; sha256: string }>;
    for (const f of tifs) {
      const r = record[f];
      expect(r, `${f} is not in PROVENANCE.json: a stand-in`).toBeTruthy();
      expect(r.source).toMatch(/^\/Volumes\/[^/]+\/[^/]+\/products\//);
      const bytes = fs.readFileSync(path.join(dir, f));
      expect(bytes.length).toBe(r.bytes);
      expect(createHash("sha256").update(bytes).digest("hex")).toBe(r.sha256);
    }
  });
});
