"""Local kernel share of one terrain tile: where the time of ``gbx_rst_terrainxyz`` goes.

For each 256-pixel tile of a DEM the module times four steps on their own and the whole call:

* ``warp``   -- ``terrain.render_heights``: the DEM warped into the tile, as float heights (the C library, GDAL);
* ``encode`` -- ``terrain.encode``: the heights packed into three colour bytes (numpy arithmetic, the loop a compiled
  kernel could replace);
* ``image``  -- ``terrain.write_image``: the colour bytes written as PNG or WebP (Pillow, a C library);
* ``floor``  -- a function that returns at once, called once per tile: the cost of the timing loop itself;
* ``full``   -- ``terrain.render_terrain_tile``: warp, fill, encode and write in one call.

It also times the imagery tile of the same DEM and tiles (``xyz.render_tile``, what ``gbx_rst_xyzpyramid`` renders):
its warp (rio-tiler, with the 8-bit rescale), its image write (rio-tiler's GDAL writer) and the whole call. And it
writes the same terrain tiles as PNG and as lossless WebP and reports the byte sizes.

# RUST-REVISIT: per-pixel encode arithmetic (``terrain.encode``); this module measures its share of a tile.

It runs in one process with no Spark and no cluster: a single-task local timing on a developer machine, so the figures
are approximate.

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
    from rasterio.transform import from_bounds

    from databricks.labs.gbx._gdal_policy import open_data
    from databricks.labs.gbx.pyrx.core.compression import creation_opts

    xs, ys = np.meshgrid(np.linspace(0, 1, width), np.linspace(0, 1, height))
    rng = np.random.default_rng(7)
    heights = (
        700
        + 450 * np.sin(9 * xs) * np.cos(7 * ys)
        + 250 * np.sin(31 * xs + 3 * ys)
        + rng.normal(0, 4, xs.shape)
    ).astype("float32")
    with open_data(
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


def _imagery_steps(ds, picked, fmt) -> Dict[str, Callable[[], object]]:
    """The imagery tile of the same tiles, as ``xyz.render_tile`` renders it: warp, image write, and the whole call."""
    from rio_tiler.io import Reader

    from databricks.labs.gbx.pyrx.core import xyz

    in_range = xyz._resolve_in_range(ds, "auto")
    if in_range is xyz._NO_RESCALE:
        in_range = None

    def imagery_tile(z, x, y):
        with Reader(None, dataset=ds) as cog:
            img = cog.tile(
                x,
                y,
                z,
                tilesize=SIZE,
                resampling_method="bilinear",
                reproject_method="bilinear",
            )
            return img.post_process(in_range=in_range) if in_range is not None else img

    images = [imagery_tile(z, x, y) for z, x, y in picked]

    def imagery_warp():
        for z, x, y in picked:
            imagery_tile(z, x, y)

    def imagery_image():
        for img in images:
            xyz._grey_as_rgb(img).render(img_format=fmt)

    def imagery_full():
        for z, x, y in picked:
            xyz.render_tile(ds, z, x, y, fmt, SIZE, "bilinear")

    return {
        "imagery_warp": imagery_warp,
        "imagery_image": imagery_image,
        "imagery_full": imagery_full,
    }


def _sizes(encoded) -> Dict[str, object]:
    """Bytes of the same terrain tiles written as PNG and as lossless WebP."""
    from databricks.labs.gbx.pyrx.core import terrain

    png = [len(terrain.write_image(rgb, "PNG")) for rgb in encoded]
    webp = [len(terrain.write_image(rgb, "WEBP")) for rgb in encoded]
    return {
        "png_bytes_per_tile": round(sum(png) / len(png)),
        "webp_bytes_per_tile": round(sum(webp) / len(webp)),
        "webp_over_png": round(sum(webp) / sum(png), 3),
    }


def measure(
    dem: str = "",
    tiles: int = 200,
    zoom: int = 9,
    repeats: int = 3,
    fmt: str = "PNG",
    encoding: str = "terrain-rgb",
) -> Dict[str, object]:
    from databricks.labs.gbx._gdal_policy import open_data
    from databricks.labs.gbx.pyrx.core import terrain

    with tempfile.TemporaryDirectory(prefix="gbx_terrain_timing_") as tmp:
        path = dem or make_dem(os.path.join(tmp, "dem.tif"))
        with open_data(path) as ds:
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

            imagery = _imagery_steps(ds, picked, fmt)

            warp()  # one pass first: GDAL's block cache and the imports are warm for every step
            full()
            imagery["imagery_full"]()
            steps = {
                "warp": warp,
                "encode": encode_only,
                "image": image_only,
                "floor": floor,
                "full": full,
                **imagery,
            }
            ms = {k: round(1000 * _time(f, repeats) / n, 6) for k, f in steps.items()}
            sizes = _sizes(encoded)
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
        "terrain_over_imagery": round(ms["full"] / ms["imagery_full"], 3),
        "sizes": sizes,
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
    print(
        f"imagery  warp {ms['imagery_warp']:.3f} ms, image {ms['imagery_image']:.3f} ms, whole {ms['imagery_full']:.3f} ms"
        f"  (terrain whole / imagery whole = {r['terrain_over_imagery']})"
    )
    sz = r["sizes"]
    print(
        f"terrain tile bytes: PNG {sz['png_bytes_per_tile']}, lossless WebP {sz['webp_bytes_per_tile']} "
        f"(WebP / PNG = {sz['webp_over_png']})"
    )
    print("RESULT " + json.dumps(r))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
