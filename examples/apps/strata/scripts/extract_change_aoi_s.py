"""Cuts a small real window out of the AOI-S change archive, for the fixtures: the z10 to z12 tiles under the densest z10 tiles of the cluster.

    databricks fs cp dbfs:/Volumes/<catalog>/<schema>/data/tiles/change_aoi_s.pmtiles /tmp/change_aoi_s.pmtiles --profile <cli profile>   (a read)
    .venv-spatial/bin/python examples/apps/strata/scripts/extract_change_aoi_s.py /tmp/change_aoi_s.pmtiles

It writes fixtures/change_aoi_s.pmtiles (the tiles of the window, as the archive holds them: real polygons) and fixtures/change_aoi_s_window.json (its box,
which `fixtures_from_dev.py --only scale-change` uses to read the table rows of that window). The live app serves the whole archive (20 MB) from the Volume.
"""

from __future__ import annotations

import gzip
import json
import sys
from pathlib import Path

import mapbox_vector_tile
import mercantile
from pmtiles.reader import MmapSource, Reader, all_tiles
from pmtiles.tile import Compression, TileType, zxy_to_tileid
from pmtiles.writer import Writer

ROOT = Path(__file__).resolve().parents[1]
DENSEST = 1  # how many z10 tiles of the cluster
ZOOMS = (10, 11, 12)


def main(src: str) -> None:
    tiles = {}
    with open(src, "rb") as f:
        meta = Reader(MmapSource(f)).metadata()
        for (z, x, y), data in all_tiles(MmapSource(f)):
            if z in ZOOMS:
                tiles[(z, x, y)] = data
    count = {k: len(mapbox_vector_tile.decode(gzip.decompress(v))["change"]["features"]) for k, v in tiles.items() if k[0] == 10}
    keep10 = [k for k, _ in sorted(count.items(), key=lambda kv: -kv[1])[:DENSEST]]
    window = {}
    for (z, x, y), data in tiles.items():
        for _, x10, y10 in keep10:
            if x >> (z - 10) == x10 and y >> (z - 10) == y10:
                window[(z, x, y)] = data
    boxes = [mercantile.bounds(mercantile.Tile(x, y, 10)) for _, x, y in keep10]
    west, south = min(b.west for b in boxes), min(b.south for b in boxes)
    east, north = max(b.east for b in boxes), max(b.north for b in boxes)
    out = ROOT / "fixtures" / "change_aoi_s.pmtiles"
    with out.open("wb") as f:
        w = Writer(f)
        for (z, x, y), data in sorted(window.items(), key=lambda kv: zxy_to_tileid(*kv[0])):
            w.write_tile(zxy_to_tileid(z, x, y), data)
        header = {
            "version": 3,
            "tile_type": TileType.MVT,
            "tile_compression": Compression.GZIP,
            "min_lon_e7": int(west * 1e7),
            "min_lat_e7": int(south * 1e7),
            "max_lon_e7": int(east * 1e7),
            "max_lat_e7": int(north * 1e7),
            "center_zoom": 10,
            "center_lon_e7": int((west + east) / 2 * 1e7),
            "center_lat_e7": int((south + north) / 2 * 1e7),
        }
        w.finalize(header, {**{k: v for k, v in meta.items()}, "minzoom": "10", "maxzoom": "12"})
    (ROOT / "fixtures" / "change_aoi_s_window.json").write_text(json.dumps({"bbox": [west, south, east, north], "z10_tiles": [list(k) for k in keep10]}, indent=1) + "\n")
    print(f"{out.name}: {out.stat().st_size} bytes, {len(window)} tiles of z10-12 under {keep10}")


if __name__ == "__main__":
    main(sys.argv[1])
