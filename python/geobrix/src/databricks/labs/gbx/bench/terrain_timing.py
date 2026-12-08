"""Local kernel share of one terrain tile: where the time of ``gbx_rst_terrainxyz`` goes.

For each 256-pixel tile of a DEM the module times four steps on their own and the whole call:

* ``warp``   -- ``terrain.render_heights``: the DEM warped into the tile, as float heights (the C library, GDAL);
* ``encode`` -- ``terrain.encode``: the heights packed into three colour bytes (numpy arithmetic, the loop a compiled
  kernel could replace);
* ``image``  -- ``terrain.write_image``: the colour bytes written as PNG or WebP (Pillow, a C library);
* ``floor``  -- a function that returns at once, called once per tile: the cost of the timing loop itself;
* ``full``   -- ``terrain.render_terrain_tile``: warp, fill, encode and write in one call.

It is the run behind the kernel share in the Rust register (section 7, "terrain encode") and the performance
page. It runs in one process with no Spark and no cluster: a single-task local timing.

Usage::

    python -m databricks.labs.gbx.bench.terrain_timing [--dem PATH] [--tiles 200] [--zoom 9] [--repeats 3]
        [--format PNG|WEBP] [--encoding terrain-rgb|terrarium]

Without ``--dem`` it builds a 2048 x 2048 Float32 DEM of smooth hills and noise over two degrees (EPSG:4326). Prints
a table and one line, ``RESULT <json>``.
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import tempfile
import time
import warnings
from typing import Callable, Dict, List, Tuple

import numpy as np

SIZE = 256
BOUNDS = (-74.0, 40.0, -72.0, 42.0)  # the synthetic DEM: two degrees square


def make_dem(path: str, width: int = 2048, height: int = 2048) -> str:
    """Write a smooth Float32 DEM with a little noise (heights 0 to ~1500 m) and return its path."""
    import rasterio
    from rasterio.transform import from_bounds

    from databricks.labs.gbx.pyrx.core.compression import creation_opts

    xs, ys = np.meshgrid(np.linspace(0, 1, width), np.linspace(0, 1, height))
    rng = np.random.default_rng(7)
    heights = (
        700
        + 450 * np.sin(9 * xs) * np.cos(7 * ys)
        + 250 * np.sin(31 * xs + 3 * ys)
        + rng.normal(0, 4, xs.shape)
    ).astype("float32")
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=width,
        height=height,
        count=1,
        dtype="float32",
        crs="EPSG:4326",
        transform=from_bounds(*BOUNDS, width, height),
        tiled=True,
        blockxsize=256,
        blockysize=256,
        **creation_opts("float32"),
    ) as dst:
        dst.write(heights, 1)
    return path


def pick_tiles(ds, zoom: int, n: int) -> List[Tuple[int, int, int]]:
    """``n`` (z, x, y) tiles that hold a height, from ``zoom`` upwards (a zoom with too few tiles adds the next)."""
    from databricks.labs.gbx.pyrx.core import terrain, xyz

    west, south, east, north = xyz._wgs84_bounds(ds)
    out: List[Tuple[int, int, int]] = []
    z = zoom
    while len(out) < n and z <= xyz.MAX_ZOOM:
        for t in xyz._TMS.tiles(west, south, east, north, [z]):
            if terrain.render_heights(ds, t.z, t.x, t.y, SIZE, "bilinear") is not None:
                out.append((t.z, t.x, t.y))
                if len(out) == n:
                    break
        z += 1
    return out


def _time(fn: Callable[[], object], repeats: int) -> float:
    """Median seconds of ``repeats`` calls of ``fn``."""
    runs = []
    for _ in range(repeats):
        t = time.perf_counter()
        fn()
        runs.append(time.perf_counter() - t)
    return statistics.median(runs)


def measure(
    dem: str = "",
    tiles: int = 200,
    zoom: int = 9,
    repeats: int = 3,
    fmt: str = "PNG",
    encoding: str = "terrain-rgb",
) -> Dict[str, object]:
    import rasterio

    from databricks.labs.gbx.pyrx.core import terrain

    with tempfile.TemporaryDirectory(prefix="gbx_terrain_timing_") as tmp:
        path = dem or make_dem(os.path.join(tmp, "dem.tif"))
        with rasterio.open(path) as ds:
            picked = pick_tiles(ds, zoom, tiles)
            n = len(picked)
            if n == 0:
                raise SystemExit("no tile of the DEM holds a height")
            rendered = [
                terrain.render_heights(ds, z, x, y, SIZE, "bilinear")
                for z, x, y in picked
            ]
            encoded = []
            for heights, valid in rendered:
                h = np.where(valid, heights, 0.0)
                encoded.append(terrain.encode(h, encoding)[0])
            noop = lambda *a: None  # noqa: E731

            def warp():
                for z, x, y in picked:
                    terrain.render_heights(ds, z, x, y, SIZE, "bilinear")

            def encode_only():
                for h, v in rendered:
                    terrain.encode(np.where(v, h, 0.0), encoding)

            def image_only():
                for rgb in encoded:
                    terrain.write_image(rgb, fmt)

            def floor():
                for z, x, y in picked:
                    noop(z, x, y)

            def full():
                for z, x, y in picked:
                    terrain.render_terrain_tile(
                        ds, z, x, y, encoding, fmt, SIZE, "bilinear", 0.0, 1.0
                    )

            warp()  # one pass first: GDAL's block cache and the imports are warm for every step
            full()
            steps = {
                "warp": warp,
                "encode": encode_only,
                "image": image_only,
                "floor": floor,
                "full": full,
            }
            ms = {k: round(1000 * _time(f, repeats) / n, 6) for k, f in steps.items()}
    parts = ms["warp"] + ms["encode"] + ms["image"]
    share = {k: round(100 * ms[k] / parts, 1) for k in ("warp", "encode", "image")}
    return {
        "tiles": n,
        "size": SIZE,
        "format": fmt,
        "encoding": encoding,
        "repeats": repeats,
        "ms_per_tile": ms,
        "share_of_parts_pct": share,
        "parts_over_full": round(parts / ms["full"], 3),
    }


def main(argv: List[str] = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument(
        "--dem",
        default="",
        help="a DEM GeoTIFF (default: a built 2048 x 2048 Float32 one)",
    )
    p.add_argument("--tiles", type=int, default=200)
    p.add_argument(
        "--zoom", type=int, default=9, help="the first zoom to take tiles from"
    )
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument("--format", default="PNG", choices=["PNG", "WEBP"])
    p.add_argument(
        "--encoding", default="terrain-rgb", choices=["terrain-rgb", "terrarium"]
    )
    a = p.parse_args(argv)
    warnings.filterwarnings("ignore", message="The dataset has no Overviews")
    r = measure(a.dem, a.tiles, a.zoom, a.repeats, a.format, a.encoding)
    ms, share = r["ms_per_tile"], r["share_of_parts_pct"]
    print(
        f"{r['tiles']} tiles of {r['size']} px, {r['format']}, {r['encoding']}, median of {r['repeats']} passes"
    )
    print(f"{'step':<8}{'ms/tile':>10}{'share of parts':>16}")
    for k in ("warp", "encode", "image"):
        print(f"{k:<8}{ms[k]:>10.3f}{share[k]:>15.1f}%")
    print(f"{'floor':<8}{ms['floor']:>10.6f}")
    print(f"{'full':<8}{ms['full']:>10.3f}   (parts / full = {r['parts_over_full']})")
    print("RESULT " + json.dumps(r))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
