"""Local split of one tile-parent build: where the time of ``gbx_rst_tileparent`` goes.

``tileparent.build_parent`` makes one parent tile from its four child tiles in three steps. For each parent the module
times them on their own, on real rendered children, and the whole call:

* ``validate`` -- the header checks (``_check``): format, squareness and size from the headers, no pixel decoded;
* ``decode``   -- the four children to arrays (Pillow, a C library; terrain adds the height unpack, numpy);
* ``compose``  -- the 2 x 2 canvas and the average of each 2 x 2 block (numpy: the share a compiled kernel could take);
* ``encode``   -- the parent array to image bytes (imagery: a GDAL ``CreateCopy``; terrain: the height pack, numpy,
  then a Pillow write);
* ``floor``    -- a function that returns at once, called once per parent: the cost of the timing loop itself;
* ``full``     -- ``build_parent`` itself.

Every parent's bytes from the split are checked equal to ``build_parent``'s before any time is taken, so the steps are
the function's own steps.

# RUST-REVISIT: the compose + average step (``tileparent._place`` and ``_imagery`` / ``_blocks``); this module measures
# its share of a parent. Decode and encode run in Pillow, libpng, libwebp and GDAL (C libraries).

Usage::

    python -m databricks.labs.gbx.bench.tileparent_timing --source COG [--dem DEM] [--parents 24] [--repeats 5]
        [--sizes 256,512] [--formats PNG,WEBP] [--zoom 15] [--dem-zoom 13]

``--source`` is an imagery raster, ``--dem`` a DEM (default: none, terrain is skipped). One process, no Spark, so the
figures are approximate. Prints a table and one line, ``RESULT <json>``.
"""

from __future__ import annotations

import argparse
import json
import statistics
import time
import warnings
from typing import Callable, Dict, List, Optional, Tuple

import numpy as np

ENCODING = "terrain-rgb"


def make_aoi(src: str, out: str, pixels: int, overviews: bool = True) -> str:
    """Copy the centre ``pixels`` x ``pixels`` window of ``src`` to ``out`` as a tiled GeoTIFF with overviews."""
    from rasterio.enums import Resampling
    from rasterio.windows import Window

    from databricks.labs.gbx._gdal_policy import open_data
    from databricks.labs.gbx.pyrx.core.compression import creation_opts, source_profile

    with open_data(src) as ds:
        w = min(pixels, ds.width)
        h = min(pixels, ds.height)
        win = Window((ds.width - w) // 2, (ds.height - h) // 2, w, h)
        profile = source_profile(ds.profile)
        profile.update(
            driver="GTiff",
            width=w,
            height=h,
            transform=ds.window_transform(win),
            tiled=True,
            blockxsize=512,
            blockysize=512,
            **creation_opts(str(ds.dtypes[0])),
        )
        profile.pop("photometric", None)
        with open_data(out, "w", **profile) as dst:
            dst.write(ds.read(window=win))
            if overviews:
                dst.build_overviews([2, 4, 8, 16], Resampling.average)
    return out


def _parents_with_children(ds, zoom: int, n: int) -> List[Tuple[int, int]]:
    """``n`` parent keys ``(x, y)`` at ``zoom - 1`` whose four children at ``zoom`` all meet the raster, spread across
    the raster so the parents are not all neighbours."""
    from databricks.labs.gbx.pyrx.core import xyz

    west, south, east, north = xyz._wgs84_bounds(ds)
    have = {(t.x, t.y) for t in xyz._TMS.tiles(west, south, east, north, [zoom])}
    full = sorted(
        {
            (x >> 1, y >> 1)
            for x, y in have
            if all(
                (((x >> 1) << 1) + dx, ((y >> 1) << 1) + dy) in have
                for dx in (0, 1)
                for dy in (0, 1)
            )
        }
    )
    if len(full) < n:
        raise SystemExit(f"only {len(full)} full parents at zoom {zoom - 1}; need {n}")
    step = len(full) / n
    return [full[int(i * step)] for i in range(n)]


def children_imagery(ds, zoom, parents, size, fmt):
    """``{parent: [(x, y, bytes) x4]}`` rendered as ``gbx_rst_xyzpyramid`` renders them."""
    from databricks.labs.gbx.pyrx.core import xyz

    in_range = xyz._resolve_or_outcome(ds, "auto")
    if in_range is None:
        in_range = xyz._NO_RESCALE
    out = {}
    for px, py in parents:
        kids = []
        for dx in (0, 1):
            for dy in (0, 1):
                x, y = 2 * px + dx, 2 * py + dy
                kids.append(
                    (
                        x,
                        y,
                        xyz.render_tile(
                            ds, zoom, x, y, fmt, size, "bilinear", in_range=in_range
                        ),
                    )
                )
        out[(px, py)] = kids
    return out


def children_terrain(ds, zoom, parents, size, fmt):
    from databricks.labs.gbx.pyrx.core import terrain

    out = {}
    for px, py in parents:
        kids = []
        for dx in (0, 1):
            for dy in (0, 1):
                x, y = 2 * px + dx, 2 * py + dy
                b, _ = terrain.render_terrain_tile(
                    ds, zoom, x, y, ENCODING, fmt, size, "bilinear", 0.0, 1.0
                )
                kids.append((x, y, b))
        out[(px, py)] = kids
    return out


def _split_imagery(fn, kids):
    """The steps of ``build_parent`` for imagery, each returned as a callable over the parent's children."""
    from databricks.labs.gbx.pyrx.core import tileparent as tp
    from databricks.labs.gbx.pyrx.core import xyz

    def validate():
        return tp._check(fn, kids, None)

    checked, fmt = tp._check(fn, kids, None)

    def decode():
        return [(x, y, tp._decode(fn, b, fmt)) for x, y, b in checked]

    arrays = decode()

    def compose():
        nb, s = arrays[0][2].shape[0], arrays[0][2].shape[1]
        canvas = np.zeros((nb, 2 * s, 2 * s), dtype=np.uint8)
        for x, y, a in arrays:
            tp._place(canvas, x, y, a, s)
        return tp._imagery(canvas, s, "average")

    out = compose()

    def encode():
        from rasterio.errors import NotGeoreferencedWarning

        with warnings.catch_warnings():
            warnings.simplefilter("ignore", NotGeoreferencedWarning)
            return xyz._encode(out, fmt)

    return {
        "validate": validate,
        "decode": decode,
        "compose": compose,
        "encode": encode,
    }, encode()


def _split_terrain(fn, kids):
    from databricks.labs.gbx.pyrx.core import terrain
    from databricks.labs.gbx.pyrx.core import tileparent as tp

    def validate():
        return tp._check(fn, kids, ENCODING)

    checked, fmt = tp._check(fn, kids, ENCODING)

    def decode():
        out = []
        for x, y, b in checked:
            rgb = terrain.read_image(b)
            out.append((x, y, terrain.decode(rgb, ENCODING)))
        return out

    heights = decode()

    def compose():
        s = heights[0][2].shape[0]
        canvas = np.full((2 * s, 2 * s), 0.0, dtype=np.float64)
        for x, y, h in heights:
            tp._place(canvas, x, y, h, s)
        return tp._blocks(canvas, s).mean(axis=-1)

    out = compose()

    def encode():
        rgb, _ = terrain.encode(out, ENCODING)
        return terrain.write_image(rgb, fmt)

    return {
        "validate": validate,
        "decode": decode,
        "compose": compose,
        "encode": encode,
    }, encode()


def _median_ms(fn: Callable[[], object], repeats: int) -> float:
    runs = []
    for _ in range(repeats):
        t = time.perf_counter()
        fn()
        runs.append(time.perf_counter() - t)
    return 1000 * statistics.median(runs)


def split(kind: str, groups: Dict, repeats: int) -> Dict[str, float]:
    """Median ms per parent of each step over ``groups`` (the children of each parent), after checking the split."""
    from databricks.labs.gbx.pyrx.core import tileparent as tp

    fn = "gbx_rst_tileparent"
    enc = ENCODING if kind == "terrain" else None
    steps_by_parent = []
    for key, kids in groups.items():
        steps, rebuilt = (_split_terrain if kind == "terrain" else _split_imagery)(
            fn, kids
        )
        whole = tp.build_parent(kids, encoding=enc)
        if rebuilt != whole:
            raise SystemExit(
                f"the split of parent {key} differs from build_parent: the harness drifted"
            )
        steps_by_parent.append((kids, steps))
    # warm each step once (imports, allocator, GDAL), then time each step across all parents per repeat
    for _, steps in steps_by_parent:
        for f in steps.values():
            f()
    noop = lambda *a: None  # noqa: E731
    n = len(steps_by_parent)
    out = {}
    for name in ("validate", "decode", "compose", "encode"):
        out[name] = (
            _median_ms(
                lambda name=name: [s[name]() for _, s in steps_by_parent], repeats
            )
            / n
        )
    out["floor"] = (
        _median_ms(lambda: [noop(k) for k, _ in steps_by_parent], repeats) / n
    )
    out["full"] = (
        _median_ms(
            lambda: [tp.build_parent(k, encoding=enc) for k, _ in steps_by_parent],
            repeats,
        )
        / n
    )
    parts = sum(out[k] for k in ("validate", "decode", "compose", "encode"))
    out["parts"] = parts
    out["share_pct"] = {
        k: round(100 * out[k] / parts, 1)
        for k in ("validate", "decode", "compose", "encode")
    }
    out["child_bytes"] = round(
        statistics.mean(len(b) for kids in groups.values() for _, _, b in kids)
    )
    out["parents"] = n
    return {k: (round(v, 4) if isinstance(v, float) else v) for k, v in out.items()}


def measure(
    source: str,
    dem: Optional[str],
    parents: int = 24,
    repeats: int = 5,
    sizes=(256, 512),
    formats=("PNG", "WEBP"),
    zoom: int = 15,
    dem_zoom: int = 13,
) -> Dict[str, object]:
    from databricks.labs.gbx._gdal_policy import open_data

    result: Dict[str, object] = {"imagery": {}, "terrain": {}}
    with open_data(source) as ds:
        keys = _parents_with_children(ds, zoom, parents)
        for size in sizes:
            for fmt in formats:
                groups = children_imagery(ds, zoom, keys, size, fmt)
                result["imagery"][f"{size}-{fmt}"] = split("imagery", groups, repeats)
    if dem:
        with open_data(dem) as ds:
            keys = _parents_with_children(ds, dem_zoom, parents)
            for size in sizes:
                for fmt in formats:
                    groups = children_terrain(ds, dem_zoom, keys, size, fmt)
                    result["terrain"][f"{size}-{fmt}"] = split(
                        "terrain", groups, repeats
                    )
    return result


def show(result: Dict[str, object]) -> None:
    head = f"{'kind':8} {'size-fmt':10} {'validate':>9} {'decode':>9} {'compose':>9} {'encode':>9} {'parts':>9} {'full':>9} {'floor':>8}   share v/d/c/e %   child KB"
    print(head)
    for kind in ("imagery", "terrain"):
        for key, r in result[kind].items():
            sh = r["share_pct"]
            print(
                f"{kind:8} {key:10} {r['validate']:9.3f} {r['decode']:9.3f} {r['compose']:9.3f} {r['encode']:9.3f} "
                f"{r['parts']:9.3f} {r['full']:9.3f} {r['floor']:8.5f}   "
                f"{sh['validate']}/{sh['decode']}/{sh['compose']}/{sh['encode']}   {r['child_bytes'] / 1024:.1f}"
            )


def main(argv: Optional[List[str]] = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--source", required=True, help="an imagery raster")
    p.add_argument("--dem", default="", help="a DEM (default: terrain skipped)")
    p.add_argument("--parents", type=int, default=24)
    p.add_argument("--repeats", type=int, default=5)
    p.add_argument("--sizes", default="256,512")
    p.add_argument("--formats", default="PNG,WEBP")
    p.add_argument(
        "--zoom", type=int, default=15, help="the children's zoom for imagery"
    )
    p.add_argument(
        "--dem-zoom", type=int, default=13, help="the children's zoom for terrain"
    )
    a = p.parse_args(argv)
    t = time.perf_counter()
    res = measure(
        a.source,
        a.dem or None,
        a.parents,
        a.repeats,
        [int(s) for s in a.sizes.split(",")],
        [f.upper() for f in a.formats.split(",")],
        a.zoom,
        a.dem_zoom,
    )
    show(res)
    print(
        f"wall {time.perf_counter() - t:.1f} s; ms per parent (4 children), median of {a.repeats} repeats"
    )
    print("RESULT " + json.dumps(res))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
