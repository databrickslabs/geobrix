"""Cuts one layer of the real basin tiles over a window, for the fixtures: the wells round the strongest methane plume, say.

    .venv-spatial/bin/python examples/apps/strata/scripts/extract_layer_window.py <vector_basin.pmtiles> --layer wells --out wells_plume \
        --bounds -104.0 31.65 -103.65 31.97 --zooms 8-12

It writes fixtures/<out>.pmtiles, a small archive of the tiles that hold that one layer, every feature as the pipeline wrote it (the archive is the
real one; copy it from the Volume with `databricks fs cp`, read-only). `make_fixtures.py` puts the layer in place of the synthetic one in the same tiles,
so a step that shows real wells over a real plume never draws a made-up well.
"""

from __future__ import annotations

import argparse
import gzip
from pathlib import Path

import mapbox_vector_tile
import mercantile
from pmtiles.reader import MmapSource, Reader, all_tiles
from pmtiles.tile import Compression, TileType, zxy_to_tileid
from pmtiles.writer import Writer

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("archive")
    ap.add_argument("--layer", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--bounds", nargs=4, type=float, required=True, metavar=("W", "S", "E", "N"))
    ap.add_argument("--zooms", default="8-12")
    a = ap.parse_args()
    zlo, zhi = (int(v) for v in a.zooms.split("-"))
    w, s, e, n = a.bounds
    kept = {}
    with open(a.archive, "rb") as f:
        meta = Reader(MmapSource(f)).metadata()
        for (z, x, y), data in all_tiles(MmapSource(f)):
            if not zlo <= z <= zhi:
                continue
            b = mercantile.bounds(x, y, z)
            if b.east < w or b.west > e or b.north < s or b.south > n:
                continue
            layer = mapbox_vector_tile.decode(gzip.decompress(data)).get(a.layer)
            if layer and layer["features"]:
                kept[(z, x, y)] = gzip.compress(mapbox_vector_tile.encode([{"name": a.layer, "features": layer["features"]}], default_options={"extents": 4096}), 9)
    out = ROOT / "fixtures" / f"{a.out}.pmtiles"
    with out.open("wb") as f:
        wr = Writer(f)
        for (z, x, y), data in sorted(kept.items(), key=lambda kv: zxy_to_tileid(*kv[0])):
            wr.write_tile(zxy_to_tileid(z, x, y), data)
        wr.finalize(
            {
                "version": 3,
                "tile_type": TileType.MVT,
                "tile_compression": Compression.GZIP,
                "min_lon_e7": int(w * 1e7),
                "min_lat_e7": int(s * 1e7),
                "max_lon_e7": int(e * 1e7),
                "max_lat_e7": int(n * 1e7),
                "center_zoom": zlo,
                "center_lon_e7": int((w + e) / 2 * 1e7),
                "center_lat_e7": int((s + n) / 2 * 1e7),
            },
            {"name": a.out, "description": f"The {a.layer} layer of the real basin tiles over a window, z{zlo}-{zhi}", "layer": a.layer, "source_vector_layers": str(meta.get("vector_layers", ""))[:200]},
        )
    print(f"{out.name}: {out.stat().st_size} bytes, {len(kept)} tiles")


if __name__ == "__main__":
    main()
