"""Cuts the federal land of the real basin tiles out for the fixtures: the `federal_land` layer of every z5-12 tile of the basin window, as the pipeline built it.

    databricks fs cp dbfs:/Volumes/<catalog>/<schema>/data/tiles/vector_basin.pmtiles /tmp/vector_basin_dev.pmtiles --profile <cli profile>   (a read)
    .venv-spatial/bin/python examples/apps/strata/scripts/extract_federal_land.py /tmp/vector_basin_dev.pmtiles

It writes fixtures/federal_land.pmtiles, a small archive of tiles that hold that one layer, and `make_fixtures.py` puts those features into the fixture basin tiles in
place of its synthetic parcels. The synthetic polygon this replaces was simplified at a fixed 0.01 degrees, the zig-zags of the old level-of-detail bands; the real tiles
are built with a tolerance of half a pixel at the top zoom of each band (the pipeline's `monster.py`), and keep the survey grid's notches.
"""

from __future__ import annotations

import gzip
import sys
from pathlib import Path

import mapbox_vector_tile
import mercantile
from pmtiles.reader import MmapSource, Reader, all_tiles
from pmtiles.tile import Compression, TileType, zxy_to_tileid
from pmtiles.writer import Writer

ROOT = Path(__file__).resolve().parents[1]
BASIN = (-104.9, 30.6, -102.8, 32.9)
ZOOMS = range(5, 13)
# The surface layer of the basin tiles: `public_land` once the pipeline builds the trust land in, `federal_land` before; the first of them the tiles hold is cut.
LAYERS = ("public_land", "federal_land")


def _span(geometry: dict) -> float:
    """The larger side of a geometry's box, in tile units."""
    xs: list[float] = []
    ys: list[float] = []

    def walk(c) -> None:
        if not c:
            return
        if isinstance(c[0], (int, float)):
            xs.append(c[0])
            ys.append(c[1])
        else:
            for k in c:
                walk(k)

    walk(geometry["coordinates"])
    return max(max(xs) - min(xs), max(ys) - min(ys)) if xs else 0.0


def _visible(features: list[dict], extent: int = 4096) -> list[dict]:
    """The features that cover a pixel: the pipeline's low zooms carry every survey parcel, and a parcel under a pixel across draws nothing."""
    return [f for f in features if _span(f["geometry"]) >= extent / 256]


def main(src: str) -> None:
    kept = {}
    found: set[str] = set()
    with open(src, "rb") as f:
        meta = Reader(MmapSource(f)).metadata()
        for (z, x, y), data in all_tiles(MmapSource(f)):
            if z not in ZOOMS:
                continue
            b = mercantile.bounds(x, y, z)
            if b.east < BASIN[0] or b.west > BASIN[2] or b.north < BASIN[1] or b.south > BASIN[3]:
                continue
            decoded = mapbox_vector_tile.decode(gzip.decompress(data), default_options={"y_coord_down": True})
            name = next((n for n in LAYERS if n in decoded), None)
            layer = decoded.get(name) if name else None
            feats = _visible(layer["features"]) if layer else []
            if feats:
                found.add(name)
                kept[(z, x, y)] = gzip.compress(mapbox_vector_tile.encode([{"name": name, "features": feats}], default_options={"extents": 4096, "y_coord_down": True}), 9)
    out = ROOT / "fixtures" / "federal_land.pmtiles"
    with out.open("wb") as f:
        w = Writer(f)
        for (z, x, y), data in sorted(kept.items(), key=lambda kv: zxy_to_tileid(*kv[0])):
            w.write_tile(zxy_to_tileid(z, x, y), data)
        header = {
            "version": 3,
            "tile_type": TileType.MVT,
            "tile_compression": Compression.GZIP,
            "min_lon_e7": int(BASIN[0] * 1e7),
            "min_lat_e7": int(BASIN[1] * 1e7),
            "max_lon_e7": int(BASIN[2] * 1e7),
            "max_lat_e7": int(BASIN[3] * 1e7),
            "center_zoom": 5,
            "center_lon_e7": int((BASIN[0] + BASIN[2]) / 2 * 1e7),
            "center_lat_e7": int((BASIN[1] + BASIN[3]) / 2 * 1e7),
        }
        w.finalize(header, {"name": "federal_land", "description": f"The {'/'.join(sorted(found))} layer of the real basin tiles, z5-12 over the basin window", "layer": ",".join(sorted(found)), "source_vector_layers": str(meta.get("vector_layers", ""))[:200]})
    print(f"{out.name}: {out.stat().st_size} bytes, {len(kept)} tiles")


if __name__ == "__main__":
    main(sys.argv[1])
