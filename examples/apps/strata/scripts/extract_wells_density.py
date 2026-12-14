"""Cuts the hexagons of the wells (the `wells_density` layer) from the real wells of the basin tiles, for the fixtures.

    .venv-spatial/bin/python examples/apps/strata/scripts/extract_wells_density.py <vector_basin.pmtiles> \
        --bounds -104.9 30.6 -102.8 32.9 --source-zoom 13

The pipeline makes the layer from the wells table (`density_frame` of lakeflow/tiles/_vector.py: an H3 cell for each cell that holds a well, `n` wells
in it and `d` wells per square km, the resolution stepping with the zoom). A tile archive from before that layer has the wells themselves, so this reads every
well of the real `wells` layer at `--source-zoom` (the first zoom that has them all, a dot each), counts them into the same cells with the same resolutions
and areas (read from `_vector.py`: `WELL_DENSITY`), and writes the tiles of the zooms below the dots' that meet `--bounds` to fixtures/wells_density.pmtiles.
`make_fixtures.py` puts the layer in the fixture basin tiles. Copy the archive from the Volume with `databricks fs cp` (read-only). Once the pipeline has
made the layer, cut it with extract_layer_window.py instead (`--layer wells_density`) and drop this script.
"""

from __future__ import annotations

import argparse
import ast
import gzip
import math
import re
from collections import Counter
from pathlib import Path

import h3
import mapbox_vector_tile
import mercantile
from pmtiles.reader import MmapSource, Reader, all_tiles
from pmtiles.tile import Compression, TileType, zxy_to_tileid
from pmtiles.writer import Writer
from shapely.geometry import Polygon, box
from shapely.ops import transform

ROOT = Path(__file__).resolve().parents[1]
BUILDER = ROOT.parents[1] / "notebooks/strata/lakeflow/tiles/_vector.py"
EXTENT = 4096
BUFFER = 64


def builder_constants() -> tuple[int, list[tuple[int, int, int, float]]]:
    """`(WELL_DOT_ZOOM, WELL_DENSITY)` as the tile builder has them."""
    src = BUILDER.read_text()
    dot = int(re.search(r"^WELL_DOT_ZOOM = (\d+)", src, re.M).group(1))
    table = re.search(r"^WELL_DENSITY = (\(.*\))$", src, re.M).group(1).replace("WELL_DOT_ZOOM", str(dot))
    return dot, list(ast.literal_eval(table))


def merc(lng, lat):
    x = lng * 20037508.342789244 / 180.0
    y = math.log(math.tan((90.0 + lat) * math.pi / 360.0)) * 20037508.342789244 / math.pi
    return x, y


def real_wells(archive: str, zoom: int) -> list[tuple[float, float]]:
    """(lng, lat) of every well in the real `wells` layer at `zoom`; a well counts in the tile that holds it, not in the buffer."""
    out = []
    n = 2**zoom
    with open(archive, "rb") as f:
        for (z, x, y), data in all_tiles(MmapSource(f)):
            if z != zoom:
                continue
            raw = gzip.decompress(data) if data[:2] == b"\x1f\x8b" else data
            layer = mapbox_vector_tile.decode(raw, default_options={"y_coord_down": True}).get("wells")
            for ft in (layer or {"features": []})["features"]:
                px, py = ft["geometry"]["coordinates"]
                if 0 <= px < EXTENT and 0 <= py < EXTENT:
                    fx, fy = (x + px / EXTENT) / n, (y + py / EXTENT) / n
                    out.append((fx * 360 - 180, math.degrees(math.atan(math.sinh(math.pi * (1 - 2 * fy))))))
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("archive")
    ap.add_argument("--bounds", nargs=4, type=float, required=True, metavar=("W", "S", "E", "N"))
    ap.add_argument("--source-zoom", type=int, default=13)
    a = ap.parse_args()
    dot, table = builder_constants()
    w, s, e, n = a.bounds
    wells = real_wells(a.archive, a.source_zoom)
    print(f"{len(wells)} real wells at z{a.source_zoom}")
    kept: dict[tuple[int, int, int], bytes] = {}
    for lo, hi, res, area in table:
        cells = Counter(h3.latlng_to_cell(lat, lng, res) for lng, lat in wells)
        assert sum(cells.values()) == len(wells)
        feats = []
        for cell, count in cells.items():
            ring = [merc(lng, lat) for lat, lng in h3.cell_to_boundary(cell)]
            cx, cy = h3.cell_to_latlng(cell)[1], h3.cell_to_latlng(cell)[0]
            if w <= cx <= e and s <= cy <= n:
                feats.append((Polygon(ring), {"n": count, "d": round(count / area, 2)}))
        for z in range(max(lo, 5), min(hi, dot) + 1):
            for t in mercantile.tiles(w, s, e, n, [z]):
                b = mercantile.xy_bounds(t)
                pad = (b.right - b.left) * BUFFER / EXTENT
                clip = box(b.left - pad, b.bottom - pad, b.right + pad, b.top + pad)
                items = [{"geometry": g.intersection(clip), "properties": p} for g, p in feats if g.intersects(clip)]
                items = [i for i in items if not i["geometry"].is_empty and i["geometry"].area > 0]
                if items:
                    raw = mapbox_vector_tile.encode(
                        [{"name": "wells_density", "features": items}],
                        quantize_bounds=(b.left, b.bottom, b.right, b.top),
                        default_options={"extents": EXTENT, "y_coord_down": False},
                    )
                    kept[(z, t.x, t.y)] = gzip.compress(raw, 9)
        print(f"res {res} (z{lo}-{hi}): {len(feats)} hexagons in bounds")
    out = ROOT / "fixtures" / "wells_density.pmtiles"
    zooms = sorted({z for z, _, _ in kept})
    with out.open("wb") as f:
        wr = Writer(f)
        for (z, x, y), data in sorted(kept.items(), key=lambda kv: zxy_to_tileid(*kv[0])):
            wr.write_tile(zxy_to_tileid(z, x, y), data)
        wr.finalize(
            {
                "version": 3,
                "tile_type": TileType.MVT,
                "tile_compression": Compression.GZIP,
                "min_zoom": zooms[0],
                "max_zoom": zooms[-1],
                "min_lon_e7": int(w * 1e7),
                "min_lat_e7": int(s * 1e7),
                "max_lon_e7": int(e * 1e7),
                "max_lat_e7": int(n * 1e7),
                "center_zoom": zooms[0],
                "center_lon_e7": int((w + e) / 2 * 1e7),
                "center_lat_e7": int((s + n) / 2 * 1e7),
            },
            {"name": "wells_density", "description": f"The hexagons of the real wells, z{zooms[0]}-{zooms[-1]}, as the tile builder's density_frame makes them", "layer": "wells_density"},
        )
    print(f"{out.name}: {out.stat().st_size} bytes, {len(kept)} tiles")


if __name__ == "__main__":
    main()
