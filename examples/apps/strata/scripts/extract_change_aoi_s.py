"""Cuts a real window out of the AOI-S change archive, for the fixtures: every z10 to z12 tile of the archive inside the frames the talk shows.

    databricks fs cp dbfs:/Volumes/<catalog>/<schema>/data/tiles/change_aoi_s.pmtiles /tmp/change_aoi_s.pmtiles --profile <cli profile>   (a read)
    .venv-spatial/bin/python examples/apps/strata/scripts/extract_change_aoi_s.py /tmp/change_aoi_s.pmtiles

The window is derived from the step's planned camera in content/acts.yaml (`ras-scale-change`: `zoom_in`), not from the densest tile: the frame of that view at the two
stage sizes the app is checked at (1280 x 720 and 1920 x 1080), grown by a margin. The archive's header says the window's own box, so a map that looks past it knows it has.
It writes fixtures/change_aoi_s.pmtiles and fixtures/change_aoi_s_window.json (the box, which `fixtures_from_dev.py --only scale-change` uses to read the table rows of the
window). The live app serves the whole archive (20 MB) from the Volume.
"""

from __future__ import annotations

import json
import math
import sys
from pathlib import Path

import mercantile
import yaml
from pmtiles.reader import MmapSource, Reader, all_tiles
from pmtiles.tile import Compression, TileType, zxy_to_tileid
from pmtiles.writer import Writer

ROOT = Path(__file__).resolve().parents[1]
STEP = "ras-scale-change"
ZOOMS = (10, 11, 12)
MARGIN = 0.2
# The map's room at each stage size: the width and the height of the map under the header and over the footer.
STAGES = ((1280, 620), (1920, 960))


def frame(center, zoom, width, height, margin):
    """The box [west, south, east, north] a map of this size shows at this view, grown by the margin (a 512 px tile world, Web Mercator)."""
    ppd = 512 * 2**zoom / 360
    dlon = width / ppd / 2 * (1 + margin)
    dlat = height / ppd / 2 * (1 + margin) * math.cos(math.radians(center[1]))
    return [center[0] - dlon, center[1] - dlat, center[0] + dlon, center[1] + dlat]


def window_from_acts():
    acts = yaml.safe_load((ROOT / "content" / "acts.yaml").read_text())["acts"]
    step = next(s for a in acts for s in a["steps"] if s["id"] == STEP)
    view = step["zoom_in"]
    boxes = [frame(view["center"], view["zoom"], w, h, MARGIN) for w, h in STAGES]
    return [min(b[0] for b in boxes), min(b[1] for b in boxes), max(b[2] for b in boxes), max(b[3] for b in boxes)], view


def main(src: str) -> None:
    (west, south, east, north), view = window_from_acts()
    window = {}
    with open(src, "rb") as f:
        meta = Reader(MmapSource(f)).metadata()
        for (z, x, y), data in all_tiles(MmapSource(f)):
            if z in ZOOMS:
                b = mercantile.bounds(x, y, z)
                if b.east >= west and b.west <= east and b.north >= south and b.south <= north:
                    window[(z, x, y)] = data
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
        w.finalize(header, {**{k: v for k, v in meta.items()}, "minzoom": "10", "maxzoom": "12", "strata_window": "1"})
    (ROOT / "fixtures" / "change_aoi_s_window.json").write_text(json.dumps({"bbox": [west, south, east, north], "zoom_in": view, "margin": MARGIN, "stages": [list(s) for s in STAGES]}, indent=1) + "\n")
    print(f"{out.name}: {out.stat().st_size} bytes, {len(window)} tiles of z{ZOOMS[0]}-{ZOOMS[-1]} in {[round(v, 3) for v in (west, south, east, north)]}")


if __name__ == "__main__":
    main(sys.argv[1])
