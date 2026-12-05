"""Compute the ground truth of the raster-genie evidence check and write `genie/truths.json`.

    python truths.py --out truths.json [--catalog <c>] [--schema <s>] [--only q1,q2,q3,q4,q5n]
    python truths.py --extract RUN_LOG --out truths.json

`run_questions.py` judges the Genie Agents' answers against `truths.json` and refuses to run without a current one.
Every number here is computed WITHOUT the agents' SQL and without a GeoBrix SQL function: rasterio and numpy read
the master COGs on the Volume (the same overview the agents read: the coarsest one at least as fine as the
resolution the examples ask for), shapely masks the areas, and Spark only reads the small tables (`rasters`, `aois`,
`wells`, `coverage`). The result of each question carries a `method` string, the asset ids it read and the run date.

- q3 (the fire): the five dNBR classes in acres inside the Smokehouse Creek perimeter, with each MGRS tile's dNBR
  taken relative to its own unburned ring (1 to 5 km outside the perimeter) and the mean of the tiles where they
  overlap; the people inside the perimeter (the sum of the WorldPop pixels).
- q5n (Hutchinson County): the same chain clipped to the county: the mean dNBR and the acres at moderate-low or worse.
- q1 (Hutchinson County): the `coverage` rows of the county.
- q2 (cropland of Lubbock County): the mean NDVI of the WorldCover class 40 pixels of each May to September scene
  of 2023 and 2024, averaged over the scenes of each year. The land cover is read at the overview the agent's example
  reads (the master COGs' overviews are AVERAGE-resampled, so only pure class-40 blocks count); the full-resolution
  result is recorded beside it as a cross-check.
- q4 (Permian wells): of the 200 most recently spudded wells of the Permian focus area (one row for each API
  number), the mean new-bare-ground share (NDVI of 2023 at or above 0.15 and of 2024 below it, the least cloudy
  June to August scene of each MGRS tile and year, 80 m) and the mean slope of the 100 m buffer of each well. It
  records how many wells had no pixel in a buffer (dropped) and the share flagged.

truths.py runs as ONE spark_python_task on a classic job cluster, through the notebook runner's --python-task with
--new-cluster (Serverless does not run it; the cluster must mount the Volumes). The exact command:

    bash scripts/commands/gbx-test-notebooks-serverless.sh --python-task examples/notebooks/raster-genie/genie/truths.py \\
        --python-args "--out,/Volumes/<catalog>/<schema>/<volume>/truths.json" \\
        --new-cluster <runtime> --wheel <env wheel on a Volume> --profile <name>

(add `--catalog,<c>,--schema,<s>` to --python-args when config_nb sets other names). It needs `rasterio`, `shapely`,
`pyproj` and `numpy`, which the GeoBrix env wheel brings. It prints `WARNING:` lines for a thin truth (fewer than 10
flagged wells in q4; a q3 total more than 1% from notebook 01's printed totals) and It prints the JSON between two marker lines, so the
output of the run (its `logs`) is enough: `python truths.py --extract RUN_LOG --out genie/truths.json` writes the
file from a saved log. Commit the file with the evidence it judged.

The kernels (numpy and shapely only) take arrays and a `Grid`; the functions that open rasters are thin.
"""

from __future__ import annotations

import argparse
import datetime
import json
import math
import re
import sys
import time
from typing import NamedTuple

import numpy as np

#: The version of the judging rules; `run_questions.GATE_VERSION` must equal it.
GATE_VERSION = 3
DEFAULT_CATALOG = "geospatial_catalog"
DEFAULT_SCHEMA = "raster_genie"
BEGIN, END = "=== TRUTHS_JSON BEGIN ===", "=== TRUTHS_JSON END ==="

ACRE_M2 = 4046.8564224
CLASS_NAMES = ["Unburned", "Low", "Moderate-low", "Moderate-high", "High"]
CLASS_LIMITS = (0.1, 0.27, 0.44, 0.66)  # USGS dNBR classes (Key and Benson 2006)

# The fire: the windows of the notebook's pre and post scenes, the unburned ring and the read resolution.
FIRE_ID = "smokehouse_creek"
PRE_WINDOW = ("2024-01-15", "2024-02-25")
POST_WINDOW = ("2024-03-05", "2024-03-31")
RING_INNER_M, RING_OUTER_M = 1000, 5000
MIN_RING_PX = 1000
BURN_RES_M = 80.0
COUNTY_Q5N = "Hutchinson"

#: What notebook 01 prints in its "Overlap rule comparison" cell (the mean rule), for a cross-check of q3.
NOTEBOOK_01_MEAN_ACRES = {
    "Unburned": 420417,
    "Low": 583553,
    "Moderate-low": 46792,
    "Moderate-high": 2380,
    "High": 46,
    "low_or_worse": 632771,
    "moderate_low_or_worse": 49218,
    "data_acres": 1053188,
}

CROPLAND_COUNTY = "Lubbock"
CROPLAND_CLASS = 40
SEASON_MONTHS = (5, 9)  # May to September
NDVI_RES_M = 80.0
LC_RES_DEG = 0.0008

PERMIAN_ID = "permian"
WELL_CANDIDATES = 200
WELL_BUFFER_M = 100
BARE_NDVI = 0.15
STEEP_DEG = 10.0
SUMMER_MONTHS = (6, 8)
DEM_RES_DEG = 0.0007
M_PER_DEG = 111320.0


# -- grids ----------------------------------------------------------------------------------------------------------


class Grid(NamedTuple):
    """A north-up raster grid: the upper-left corner (x0, y0), the pixel size (rx, ry both positive), rows and columns."""

    x0: float
    y0: float
    rx: float
    ry: float
    h: int
    w: int

    @property
    def bounds(self) -> tuple[float, float, float, float]:
        return (
            self.x0,
            self.y0 - self.h * self.ry,
            self.x0 + self.w * self.rx,
            self.y0,
        )

    def xs(self) -> np.ndarray:
        return self.x0 + (np.arange(self.w) + 0.5) * self.rx

    def ys(self) -> np.ndarray:
        return self.y0 - (np.arange(self.h) + 0.5) * self.ry


def pixel_centers(grid: Grid) -> tuple[np.ndarray, np.ndarray]:
    """The x and y of every pixel centre, as two (h, w) arrays."""
    return np.meshgrid(grid.xs(), grid.ys())


def polygon_mask(poly, grid: Grid) -> np.ndarray:
    """True where the pixel centre lies inside `poly` (shapely, same CRS as the grid)."""
    import shapely

    x, y = pixel_centers(grid)
    return np.asarray(shapely.contains_xy(poly, x, y))


def sample_nearest(
    src: np.ndarray, grid: Grid, xs: np.ndarray, ys: np.ndarray
) -> np.ndarray:
    """The value of the pixel of `src` under each point (xs, ys); NaN outside the grid."""
    j = np.floor((xs - grid.x0) / grid.rx).astype(np.int64)
    i = np.floor((grid.y0 - ys) / grid.ry).astype(np.int64)
    inside = (i >= 0) & (i < grid.h) & (j >= 0) & (j < grid.w)
    out = np.full(xs.shape, np.nan, dtype=np.float64)
    out[inside] = src[i[inside], j[inside]]
    return out


def resample_nearest(src: np.ndarray, src_grid: Grid, dst_grid: Grid) -> np.ndarray:
    """`src` put on `dst_grid` by nearest neighbour (same CRS), NaN where the source has no pixel."""
    if src_grid == dst_grid:
        return src.astype(np.float64)
    x, y = pixel_centers(dst_grid)
    return sample_nearest(src, src_grid, x, y)


def union_grid(grids: list[Grid]) -> Grid:
    """The grid of the first one (origin and pixel size) widened by whole pixels to hold every grid."""
    g0 = grids[0]
    left = min(g.bounds[0] for g in grids)
    bottom = min(g.bounds[1] for g in grids)
    right = max(g.bounds[2] for g in grids)
    top = max(g.bounds[3] for g in grids)
    nl = math.ceil((g0.x0 - left) / g0.rx - 1e-9) if left < g0.x0 else 0
    nt = math.ceil((top - g0.y0) / g0.ry - 1e-9) if top > g0.y0 else 0
    x0, y0 = g0.x0 - nl * g0.rx, g0.y0 + nt * g0.ry
    w = math.ceil((right - x0) / g0.rx - 1e-9)
    h = math.ceil((y0 - bottom) / g0.ry - 1e-9)
    return Grid(x0, y0, g0.rx, g0.ry, h, w)


def overlap_mean(arrays: list[np.ndarray]) -> np.ndarray:
    """Per pixel, the mean of the arrays that hold a value there (NaN is no value); NaN where none does."""
    stack = np.stack([np.asarray(a, dtype=np.float64) for a in arrays])
    ok = np.isfinite(stack)
    n = ok.sum(axis=0)
    total = np.where(ok, stack, 0.0).sum(axis=0)
    return np.where(n > 0, total / np.maximum(n, 1), np.nan)


def mosaic_mean(tiles: list[tuple[np.ndarray, Grid]]) -> tuple[np.ndarray, Grid]:
    """The tiles on the grid that holds them all (the first tile's pixel size), the mean where they overlap."""
    u = union_grid([g for _, g in tiles])
    return overlap_mean([resample_nearest(a, g, u) for a, g in tiles]), u


def pick_level(native_res: float, factors: list[int], want_res: float | None) -> int:
    """Which level to read: 0 is the full resolution, k the k-th overview (`factors[k-1]` times coarser). The coarsest
    level at least as fine as `want_res` (the rule of `gbx_rst_fromfile`); `None` or a finer request reads level 0.
    """
    if want_res is None:
        return 0
    best = 0
    for k, f in enumerate(factors, start=1):
        if native_res * f <= want_res * (1 + 1e-9):
            best = k
    return best


# -- pixel kernels --------------------------------------------------------------------------------------------------


def normalized_difference(
    a: np.ndarray, b: np.ndarray, nodata: float = 0.0
) -> np.ndarray:
    """(a - b) / (a + b); NaN where either input is nodata (0) or NaN, or the sum is 0. NBR is (NIR - SWIR) / (NIR + SWIR),
    NDVI (NIR - red) / (NIR + red)."""
    a = np.asarray(a, dtype=np.float64)
    b = np.asarray(b, dtype=np.float64)
    ok = (
        np.isfinite(a) & np.isfinite(b) & (a != nodata) & (b != nodata) & ((a + b) != 0)
    )
    with np.errstate(divide="ignore", invalid="ignore"):
        return np.where(ok, (a - b) / (a + b), np.nan)


def classify_dnbr(dnbr: np.ndarray) -> np.ndarray:
    """1 Unburned below 0.1, 2 Low, 3 Moderate-low from 0.27, 4 Moderate-high from 0.44, 5 High from 0.66; 0 where NaN."""
    d = np.asarray(dnbr, dtype=np.float64)
    cls = 1 + sum((d >= lim).astype(np.int8) for lim in CLASS_LIMITS)
    return np.where(np.isfinite(d), cls, 0).astype(np.int8)


def burn_summary(mosaic: np.ndarray, pixel_m2: float) -> dict:
    """Acres per class, the low-or-worse and moderate-low-or-worse acres, the data acres and the mean dNBR."""
    cls = classify_dnbr(mosaic)
    px = [int((cls == k).sum()) for k in range(1, 6)]
    acres = [n * pixel_m2 / ACRE_M2 for n in px]
    valid = np.isfinite(mosaic)
    return {
        "acres": dict(zip(CLASS_NAMES, acres)),
        "pixels": dict(zip(CLASS_NAMES, px)),
        "low_or_worse": sum(acres[1:]),
        "moderate_low_or_worse": sum(acres[2:]),
        "data_acres": sum(acres),
        "mean_dnbr": float(np.mean(mosaic[valid])) if valid.any() else None,
        "pixel_m2": pixel_m2,
    }


def cropland_scene_mean(
    ndvi: np.ndarray, cropland: np.ndarray
) -> tuple[float | None, int]:
    """The mean NDVI over the cropland pixels that hold a value, and how many there are (None for none)."""
    sel = cropland & np.isfinite(ndvi)
    n = int(sel.sum())
    return (float(ndvi[sel].mean()) if n else None), n


def season_means(scenes: list[tuple[int, float | None]]) -> dict[int, dict]:
    """Per year, the number of scenes and the mean of the scene means (a scene with no cropland pixel adds no mean)."""
    out: dict[int, dict] = {}
    for yr in sorted({y for y, _ in scenes}):
        means = [m for y, m in scenes if y == yr and m is not None]
        out[yr] = {
            "scenes": sum(1 for y, _ in scenes if y == yr),
            "scenes_with_cropland": len(means),
            "mean": float(np.mean(means)) if means else None,
        }
    return out


def horn_slope(z: np.ndarray, dx: float, dy: float) -> np.ndarray:
    """Slope in degrees by Horn's method on a grid of pixel size (dx, dy) in the unit of z; NaN on the border and
    where any of the nine cells is NaN."""
    z = np.asarray(z, dtype=np.float64)
    out = np.full(z.shape, np.nan)
    if z.shape[0] < 3 or z.shape[1] < 3:
        return out
    a, b, c = z[:-2, :-2], z[:-2, 1:-1], z[:-2, 2:]
    d, f = z[1:-1, :-2], z[1:-1, 2:]
    g, h, i = z[2:, :-2], z[2:, 1:-1], z[2:, 2:]
    dzdx = ((c + 2 * f + i) - (a + 2 * d + g)) / (8 * dx)
    dzdy = ((a + 2 * b + c) - (g + 2 * h + i)) / (8 * dy)
    out[1:-1, 1:-1] = np.degrees(np.arctan(np.hypot(dzdx, dzdy)))
    return out


def well_stats(
    flag: np.ndarray, flag_mask: np.ndarray, slope: np.ndarray, slope_mask: np.ndarray
) -> tuple[float | None, float | None]:
    """(new bare ground percent, mean slope in degrees) of one buffer, each over the pixels its mask keeps that hold a
    value; None for a part with no pixel (the well is dropped)."""
    fm = flag_mask & np.isfinite(flag)
    sm = slope_mask & np.isfinite(slope)
    pct = round(100.0 * float(flag[fm].mean()), 1) if fm.any() else None
    deg = round(float(slope[sm].mean()), 1) if sm.any() else None
    return pct, deg


def rank_wells(rows: list[dict]) -> list[dict]:
    """The wells with new bare ground (percent above 0), most first, then the steepest, then by API."""
    flagged = [r for r in rows if r["new_bare_pct"] > 0]
    return sorted(
        flagged, key=lambda r: (-r["new_bare_pct"], -r["mean_slope_deg"], r["api"])
    )


# -- geometry -------------------------------------------------------------------------------------------------------


def transformer(src, dst):
    from pyproj import Transformer

    return Transformer.from_crs(src, dst, always_xy=True)


def to_crs(geom, tr):
    from shapely.ops import transform

    return transform(tr.transform, geom)


def buffer_m(geom4326, meters: float):
    """`geom` buffered by `meters` in EPSG:5070 and back to EPSG:4326 (as the agents' SQL does)."""
    fwd, back = transformer("EPSG:4326", "EPSG:5070"), transformer(
        "EPSG:5070", "EPSG:4326"
    )
    return to_crs(to_crs(geom4326, fwd).buffer(meters), back)


def ring_of(geom4326, inner_m: float | None = None, outer_m: float | None = None):
    """The band `inner_m` to `outer_m` outside the geometry (default: 1 km to 5 km)."""
    inner_m = RING_INNER_M if inner_m is None else inner_m
    outer_m = RING_OUTER_M if outer_m is None else outer_m
    fwd, back = transformer("EPSG:4326", "EPSG:5070"), transformer(
        "EPSG:5070", "EPSG:4326"
    )
    g = to_crs(geom4326, fwd)
    return to_crs(g.buffer(outer_m).difference(g.buffer(inner_m)), back)


def area_acres(geom4326) -> float:
    return to_crs(geom4326, transformer("EPSG:4326", "EPSG:5070")).area / ACRE_M2


# -- raster I/O -----------------------------------------------------------------------------------------------------


def retry(fn, tries: int = 10, wait: float = 3.0):
    """Call `fn()`, retrying an OSError (a Volume read can fail transiently on a cluster)."""
    for k in range(tries):
        try:
            return fn()
        except OSError:
            if k == tries - 1:
                raise
            time.sleep(wait)


class Rasters:
    """Open datasets, one per (file, requested resolution), each at the overview `pick_level` chooses."""

    def __init__(self):
        self._open: dict = {}

    def get(self, path: str, want_res: float | None = None):
        import rasterio

        key = (path, want_res)
        if key not in self._open:

            def _open():
                with rasterio.open(path) as base:
                    level = pick_level(base.res[0], list(base.overviews(1)), want_res)
                return (
                    rasterio.open(path, overview_level=level - 1)
                    if level
                    else rasterio.open(path)
                )

            self._open[key] = retry(_open)
        return self._open[key]

    def close(self):
        for ds in self._open.values():
            ds.close()
        self._open.clear()


def read_bounds(ds, bounds, indexes: list[int]):
    """The pixels of `ds` under `bounds` (its CRS): (array (bands, h, w), Grid, nodata), or None when they miss it."""
    from rasterio.windows import Window, from_bounds

    t = ds.transform
    if t.b or t.d or t.e >= 0:
        raise ValueError("a north-up raster is expected")
    win = from_bounds(*bounds, transform=t)
    c0 = max(0, math.floor(win.col_off + 1e-9))
    r0 = max(0, math.floor(win.row_off + 1e-9))
    c1 = min(ds.width, math.ceil(win.col_off + win.width - 1e-9))
    r1 = min(ds.height, math.ceil(win.row_off + win.height - 1e-9))
    if c1 <= c0 or r1 <= r0:
        return None
    window = Window(c0, r0, c1 - c0, r1 - r0)
    arr = retry(lambda: ds.read(indexes, window=window))
    grid = Grid(t.c + c0 * t.a, t.f + r0 * t.e, t.a, -t.e, r1 - r0, c1 - c0)
    return arr, grid, ds.nodata


def band_numbers(bands: list[str], *names: str) -> list[int]:
    """The 1-based position of each band name in the `bands` list of a rasters row."""
    return [bands.index(n) + 1 for n in names]


def tile_of(asset_id: str) -> str | None:
    """The MGRS tile of a Sentinel-2 asset id such as `s2_14SKE_20240127`."""
    m = re.search(r"_(\d{2}[A-Z]{3})_", asset_id)
    return m.group(1) if m else None


def read_index(
    rs: Rasters,
    row: dict,
    poly4326,
    want_res: float,
    names: tuple[str, str],
    pad_px: float = 0.0,
):
    """A normalized difference of two bands of a scene over the bounds of `poly4326` (padded by `pad_px` pixels):
    (values, Grid, the polygon in the scene CRS, the dataset) or None. `names` is (a, b) for (a - b) / (a + b).
    """
    ds = rs.get(row["path"], want_res)
    poly = to_crs(poly4326, transformer("EPSG:4326", ds.crs))
    pad = pad_px * ds.transform.a
    l, b, r, t = poly.bounds
    got = read_bounds(
        ds, (l - pad, b - pad, r + pad, t + pad), band_numbers(row["bands"], *names)
    )
    if got is None:
        return None
    arr, grid, _ = got
    return normalized_difference(arr[0], arr[1]), grid, poly, ds


def index_on_grid(
    rs: Rasters, row: dict, grid: Grid, want_res: float, names: tuple[str, str]
):
    """The same index of another scene of the tile, on `grid` (nearest neighbour), or None."""
    ds = rs.get(row["path"], want_res)
    l, b, r, t = grid.bounds
    got = read_bounds(ds, (l, b, r, t), band_numbers(row["bands"], *names))
    if got is None:
        return None
    arr, g2, _ = got
    return normalized_difference(
        resample_nearest(arr[0], g2, grid), resample_nearest(arr[1], g2, grid)
    )


# -- the burn: Q3 and Q5n -------------------------------------------------------------------------------------------


def burn_pairs(rasters: list[dict], perimeter) -> list[dict]:
    """The pre and post scene of each MGRS tile whose footprints both meet the perimeter."""
    s2 = [
        r
        for r in rasters
        if r["product"] == "s2_l2a"
        and r["aoi_id"] == FIRE_ID
        and tile_of(r["asset_id"])
    ]
    pairs = []
    for tile in sorted({tile_of(r["asset_id"]) for r in s2}):
        mine = [
            r
            for r in s2
            if tile_of(r["asset_id"]) == tile and r["fp"].intersects(perimeter)
        ]
        pre = [
            r for r in mine if PRE_WINDOW[0] <= str(r["acquired_date"]) <= PRE_WINDOW[1]
        ]
        post = [
            r
            for r in mine
            if POST_WINDOW[0] <= str(r["acquired_date"]) <= POST_WINDOW[1]
        ]
        if not pre or not post:
            continue
        if len(pre) != 1 or len(post) != 1:
            raise ValueError(
                f"tile {tile} has {len(pre)} pre and {len(post)} post scenes in the windows; one of each is expected. "
                "Fix: pin the scenes in truths.py or drop the extra assets."
            )
        pairs.append({"tile": tile, "pre": pre[0], "post": post[0]})
    return pairs


def tile_dnbr(rs: Rasters, pair: dict, poly4326, want_res: float = BURN_RES_M):
    """dNBR (pre minus post) of one tile inside `poly4326` at the read resolution: (array, Grid) or None."""
    names = ("B08", "B12")
    a = read_index(rs, pair["pre"], poly4326, want_res, names)
    if a is None:
        return None
    pre, grid, poly, ds = a
    post = index_on_grid(rs, pair["post"], grid, want_res, names)
    if post is None:
        return None
    d = pre - post
    return np.where(polygon_mask(poly, grid), d, np.nan), grid


def ring_offsets(rs: Rasters, pairs: list[dict], perimeter) -> dict[str, dict]:
    """Per tile, the mean dNBR of its unburned ring (0 when the ring holds fewer than `MIN_RING_PX` valid pixels)."""
    ring = ring_of(perimeter)
    out = {}
    for p in pairs:
        rtg = ring.intersection(p["pre"]["fp"]).intersection(p["post"]["fp"])
        px, mean = 0, None
        if not rtg.is_empty:
            got = tile_dnbr(rs, p, rtg)
            if got is not None:
                valid = np.isfinite(got[0])
                px = int(valid.sum())
                mean = float(got[0][valid].mean()) if px else None
        out[p["tile"]] = {
            "ring_px": px,
            "ring_mean": mean,
            "offset": mean if (mean is not None and px >= MIN_RING_PX) else 0.0,
        }
    return out


def area_mosaic(rs: Rasters, pairs: list[dict], offsets: dict, poly4326):
    """The mosaic of the tiles' offset dNBR inside `poly4326`, the mean where tiles overlap: (array, Grid, tiles)."""
    tiles, used = [], []
    for p in pairs:
        if not (
            p["pre"]["fp"].intersects(poly4326) and p["post"]["fp"].intersects(poly4326)
        ):
            continue
        got = tile_dnbr(rs, p, poly4326)
        if got is None:
            continue
        tiles.append((got[0] - offsets[p["tile"]]["offset"], got[1]))
        used.append(p["tile"])
    if not tiles:
        raise ValueError("no tile of the pairs meets the area")
    m, grid = mosaic_mean(tiles)
    return m, grid, used


def people_in(rs: Rasters, row: dict, poly4326) -> tuple[float, int]:
    """The sum of the WorldPop pixels whose centre is inside the polygon, and how many pixels hold a value."""
    ds = rs.get(row["path"], None)
    poly = to_crs(poly4326, transformer("EPSG:4326", ds.crs))
    got = read_bounds(ds, poly.bounds, [1])
    if got is None:
        return 0.0, 0
    arr, grid, nodata = got
    v = arr[0].astype(np.float64)
    ok = np.isfinite(v) & (v >= 0)
    if nodata is not None:
        ok &= v != nodata
    ok &= polygon_mask(poly, grid)
    return float(v[ok].sum()), int(ok.sum())


#: The totals checked against notebook 01 (the High class is a few dozen acres: its percentage is noise).
NOTEBOOK_CHECKED = ("low_or_worse", "moderate_low_or_worse")
NOTEBOOK_TOLERANCE_PCT = 1.0
THIN_Q4_WELLS = 10


def notebook_warnings(got: dict, ref: dict) -> list[str]:
    """A warning for each checked total of q3 that is more than 1% from the totals notebook 01 prints."""
    out = []
    for k in NOTEBOOK_CHECKED:
        pct = 100.0 * (got[k] - ref[k]) / ref[k]
        if abs(pct) > NOTEBOOK_TOLERANCE_PCT:
            out.append(
                f"q3 {k} is {got[k]:,.0f} acres, {pct:+.1f}% from notebook 01's {ref[k]:,.0f}: the numpy chain and the "
                "notebook's SQL chain differ (or the data changed since the notebook ran)"
            )
    return out


def q4_warnings(flagged: int) -> list[str]:
    """A warning when few wells are flagged: a Jaccard index of 0.9 then means an exact match."""
    if flagged < THIN_Q4_WELLS:
        return [
            f"q4 flags only {flagged} wells (under {THIN_Q4_WELLS}): the 0.9 Jaccard gate then means an exact match "
            "and the truth is thin"
        ]
    return []


def print_warnings(truths: dict) -> list[str]:
    """Print each `warnings` entry of the truths as a `WARNING:` line; return them."""
    found = [
        f"{q}: {w}"
        for q, t in truths.items()
        if isinstance(t, dict)
        for w in t.get("warnings", [])
    ]
    for w in found:
        print(f"WARNING: {w}")
    return found


def _round(x, nd=4):
    return None if x is None else round(float(x), nd)


def truth_burn(
    rs: Rasters, rasters: list[dict], aois: dict, run_date: str
) -> tuple[dict, dict]:
    """(q3, q5n): the fire's classes and people, and Hutchinson County's mean dNBR and acres."""
    fire = aois[FIRE_ID]["poly"]
    county = next(
        a["poly"]
        for a in aois.values()
        if a["kind"] == "county" and a["name"] == COUNTY_Q5N
    )
    pairs = burn_pairs(rasters, fire)
    if not pairs:
        raise ValueError(
            "no pre and post scene of any tile meets the perimeter. Fix: run notebook 01."
        )
    offsets = ring_offsets(rs, pairs, fire)
    m, grid, tiles = area_mosaic(rs, pairs, offsets, fire)
    s = burn_summary(m, grid.rx * grid.ry)
    pop = [
        r for r in rasters if r["product"] == "population" and r["fp"].intersects(fire)
    ]
    if not pop:
        raise ValueError("no population raster meets the perimeter")
    people, people_px = people_in(rs, pop[0], fire)
    perim = area_acres(fire)
    ref = NOTEBOOK_01_MEAN_ACRES
    got = {
        **s["acres"],
        "low_or_worse": s["low_or_worse"],
        "moderate_low_or_worse": s["moderate_low_or_worse"],
        "data_acres": s["data_acres"],
    }
    q3 = {
        "method": (
            f"rasterio and numpy on the {BURN_RES_M:g} m overview of the master COGs: per tile, dNBR = NBR(pre) - NBR(post) "
            f"(NBR = (B08 - B12) / (B08 + B12), nodata 0), minus the tile's mean ring dNBR (ring {RING_INNER_M} to "
            f"{RING_OUTER_M} m outside the perimeter, offset 0 under {MIN_RING_PX} pixels), the mean of the tiles where "
            "they overlap on the first tile's grid (nearest neighbour), pixels whose centre is inside the perimeter, "
            "classes at 0.1 / 0.27 / 0.44 / 0.66; people = the sum of the WorldPop pixels inside the perimeter"
        ),
        "run_date": run_date,
        "assets": sorted(
            [p["pre"]["asset_id"] for p in pairs]
            + [p["post"]["asset_id"] for p in pairs]
            + [pop[0]["asset_id"]]
        ),
        "acres": {k: round(v) for k, v in s["acres"].items()},
        "low_or_worse": round(s["low_or_worse"]),
        "moderate_low_or_worse": round(s["moderate_low_or_worse"]),
        "data_acres": round(s["data_acres"]),
        "perimeter": round(perim),
        "people": round(people),
        "people_pixels": people_px,
        "tiles": {
            t: {
                "ring_px": offsets[t]["ring_px"],
                "offset": _round(offsets[t]["offset"], 4),
            }
            for t in tiles
        },
        "notebook_01_mean_rule": ref,
        "difference_from_notebook_01_pct": {
            k: (round(100.0 * (got[k] - ref[k]) / ref[k], 2) if ref[k] else None)
            for k in ref
        },
    }
    q3["warnings"] = notebook_warnings(got, ref)
    c_poly = county
    cm, cgrid, ctiles = area_mosaic(rs, pairs, offsets, c_poly)
    cs = burn_summary(cm, cgrid.rx * cgrid.ry)
    q5n = {
        "method": (
            f"the same chain as q3 (offsets from the fire's ring, mean where tiles overlap, {BURN_RES_M:g} m), pixels whose "
            f"centre is inside {COUNTY_Q5N} County; mean_dnbr is the mean of the offset dNBR over those pixels, acres count "
            "classes 3 to 5 (moderate-low or worse) and 2 to 5 (low or worse)"
        ),
        "run_date": run_date,
        "assets": sorted(
            {
                p[k]["asset_id"]
                for p in pairs
                if p["tile"] in ctiles
                for k in ("pre", "post")
            }
        ),
        "mean_dnbr": _round(cs["mean_dnbr"], 4),
        "acres_moderate_low_or_worse": round(cs["moderate_low_or_worse"]),
        "acres_low_or_worse": round(cs["low_or_worse"]),
        "county_acres": round(area_acres(c_poly)),
        "data_acres": round(cs["data_acres"]),
        "tiles": sorted(ctiles),
    }
    return q3, q5n


# -- Q2: cropland NDVI ------------------------------------------------------------------------------------------------


def cropland_mask(
    rs: Rasters, lcs: list[dict], grid: Grid, crs, want_res: float | None
) -> np.ndarray:
    """Where the WorldCover class is cropland, on the pixels of `grid` (CRS `crs`): the class under each pixel centre,
    from `want_res` (None reads the full 10 m; a number reads the overview an agent's read of that size takes).
    """
    x, y = pixel_centers(grid)
    cls = np.full(x.shape, np.nan)
    for lc in lcs:
        ds = rs.get(lc["path"], want_res)
        tr = transformer(crs, ds.crs)
        lx, ly = tr.transform(x.ravel(), y.ravel())
        lx, ly = np.asarray(lx), np.asarray(ly)
        got = read_bounds(ds, (lx.min(), ly.min(), lx.max(), ly.max()), [1])
        if got is None:
            continue
        arr, g, _ = got
        v = sample_nearest(arr[0], g, lx, ly).reshape(x.shape)
        cls = np.where(np.isnan(cls), v, cls)
    return cls == CROPLAND_CLASS


def truth_q2(rs: Rasters, rasters: list[dict], aois: dict, run_date: str) -> dict:
    county = next(
        a["poly"]
        for a in aois.values()
        if a["kind"] == "county" and a["name"] == CROPLAND_COUNTY
    )
    scenes = sorted(
        (
            r
            for r in rasters
            if r["product"] == "s2_l2a"
            and r["tier"] == "enhanced"
            and r["acquired_date"].year in (2023, 2024)
            and SEASON_MONTHS[0] <= r["acquired_date"].month <= SEASON_MONTHS[1]
            and r["fp"].intersects(county)
        ),
        key=lambda r: r["asset_id"],
    )
    lcs = sorted(
        (
            r
            for r in rasters
            if r["product"] == "land_cover" and r["fp"].intersects(county)
        ),
        key=lambda r: r["asset_id"],
    )
    if not scenes or not lcs:
        raise ValueError(
            f"{len(scenes)} scenes and {len(lcs)} land cover assets meet {CROPLAND_COUNTY} County. Fix: run notebook 03."
        )
    out = {}
    per_scene: dict = {}
    for variant, want in (("native", None), ("overview", LC_RES_DEG)):
        cache: dict = {}
        per = []
        for sc in scenes:
            got = read_index(rs, sc, county, NDVI_RES_M, ("B08", "B04"))
            if got is None:
                per.append((sc["acquired_date"].year, None))
                continue
            nd, grid, poly, ds = got
            nd = np.where(polygon_mask(poly, grid), nd, np.nan)
            key = (grid, str(ds.crs))
            if key not in cache:
                cache[key] = cropland_mask(rs, lcs, grid, ds.crs, want)
            mean, n = cropland_scene_mean(nd, cache[key])
            per.append((sc["acquired_date"].year, mean))
            per_scene.setdefault(sc["asset_id"], {})[variant] = (_round(mean, 4), n)
        out[variant] = season_means(per)
    # The gate follows the agents' read: the land cover at the overview an `LC_RES_DEG` request picks (the master
    # COGs' overviews are built with AVERAGE by prepare_cogs, so a class code blurs where a block mixes classes and
    # only pure class-40 blocks count as cropland). The full-resolution result is the recorded cross-check.
    ov, nat = out["overview"], out["native"]
    m23, m24 = ov[2023]["mean"], ov[2024]["mean"]
    if m23 is None or m24 is None:
        raise ValueError(
            "a season has no cropland pixel with a value at the land cover's "
            f"{LC_RES_DEG:g} degree overview (the native result: 2023 {nat[2023]['mean']}, 2024 {nat[2024]['mean']})"
        )
    return {
        "method": (
            f"rasterio and numpy: for each Enhanced Sentinel-2 scene of May to September 2023 and 2024 that meets "
            f"{CROPLAND_COUNTY} County, NDVI = (B08 - B04) / (B08 + B04) on the {NDVI_RES_M:g} m overview inside the county; the "
            f"scene's mean is over the pixels whose ESA WorldCover class is {CROPLAND_CLASS} (cropland) under the pixel centre, "
            f"the land cover read at the overview an {LC_RES_DEG:g} degree request picks (as the agent's example reads it; "
            "overviews are average-resampled, so only blocks of pure cropland count) and sampled by nearest neighbour; "
            "a season is the mean of its scene means"
        ),
        "run_date": run_date,
        "assets": sorted(
            [s["asset_id"] for s in scenes] + [r["asset_id"] for r in lcs]
        ),
        "ndvi_2023": _round(m23, 4),
        "ndvi_2024": _round(m24, 4),
        "change": _round(m24 - m23, 4),
        "scenes_2023": ov[2023]["scenes"],
        "scenes_2024": ov[2024]["scenes"],
        "scene_means": [
            {
                "asset_id": a,
                "mean": v["overview"][0],
                "cropland_pixels": v["overview"][1],
                "native_mean": v["native"][0],
                "native_cropland_pixels": v["native"][1],
            }
            for a, v in sorted(per_scene.items())
            if "overview" in v and "native" in v
        ],
        "native_land_cover": {
            "ndvi_2023": _round(nat[2023]["mean"], 4),
            "ndvi_2024": _round(nat[2024]["mean"], 4),
            "change": _round(
                (
                    None
                    if None in (nat[2023]["mean"], nat[2024]["mean"])
                    else nat[2024]["mean"] - nat[2023]["mean"]
                ),
                4,
            ),
            "note": "cross-check: the same with the land cover at its full 10 m resolution (not gated)",
        },
    }


# -- Q4: wells near new bare ground on steep terrain -----------------------------------------------------------------


def pick_tiles(rasters: list[dict], area) -> dict[str, dict]:
    """Per MGRS tile of the area, the least cloudy June to August Enhanced scene of 2023 and of 2024 (both needed)."""
    by: dict = {}
    for r in rasters:
        if (
            r["product"] == "s2_l2a"
            and r["tier"] == "enhanced"
            and r["aoi_id"] == PERMIAN_ID
            and r["acquired_date"].year in (2023, 2024)
            and SUMMER_MONTHS[0] <= r["acquired_date"].month <= SUMMER_MONTHS[1]
            and r["fp"].intersects(area)
            and tile_of(r["asset_id"])
        ):
            by.setdefault((tile_of(r["asset_id"]), r["acquired_date"].year), []).append(
                r
            )
    best = {
        k: min(
            v,
            key=lambda r: (
                r["cloud_pct"] if r["cloud_pct"] is not None else 1e9,
                r["acquired_date"],
            ),
        )
        for k, v in by.items()
    }
    return {
        t: {2023: best[(t, 2023)], 2024: best[(t, 2024)]}
        for t in sorted({t for t, _ in best})
        if (t, 2023) in best and (t, 2024) in best
    }


def well_flag(rs: Rasters, tiles: dict, buf, pt):
    """(flag array, mask array) of a well's buffer: the pixels of the first tile that holds the well where NDVI of 2023
    was at least 0.15 and of 2024 below it, or None."""
    for t, scenes in tiles.items():
        if not scenes[2023]["fp"].intersects(pt):
            continue
        got = read_index(rs, scenes[2023], buf, NDVI_RES_M, ("B08", "B04"), pad_px=1)
        if got is None:
            return None
        n23, grid, poly, ds = got
        n24 = index_on_grid(rs, scenes[2024], grid, NDVI_RES_M, ("B08", "B04"))
        if n24 is None:
            return None
        flag = np.where(
            np.isfinite(n23) & np.isfinite(n24),
            ((n23 >= BARE_NDVI) & (n24 < BARE_NDVI)).astype(float),
            np.nan,
        )
        return flag, polygon_mask(poly, grid), t
    return None


def well_slope(rs: Rasters, dems: list[dict], buf, pt):
    """(slope array, mask array) of a well's buffer from the first elevation file that holds the well, or None."""
    for d in dems:
        if not d["fp"].intersects(pt):
            continue
        ds = rs.get(d["path"], DEM_RES_DEG)
        poly = to_crs(buf, transformer("EPSG:4326", ds.crs))
        pad = 2 * ds.transform.a
        l, b, r, t = poly.bounds
        got = read_bounds(ds, (l - pad, b - pad, r + pad, t + pad), [1])
        if got is None:
            return None
        arr, grid, nodata = got
        z = arr[0].astype(np.float64)
        if nodata is not None:
            z = np.where(z == nodata, np.nan, z)
        if ds.crs.is_geographic:
            lat = (grid.bounds[1] + grid.bounds[3]) / 2
            dx, dy = (
                grid.rx * M_PER_DEG * math.cos(math.radians(lat)),
                grid.ry * M_PER_DEG,
            )
        else:
            dx, dy = grid.rx, grid.ry
        return horn_slope(z, dx, dy), polygon_mask(poly, grid), d["asset_id"]
    return None


def truth_q4(
    rs: Rasters,
    rasters: list[dict],
    aois: dict,
    wells: list[dict],
    boundary: dict,
    run_date: str,
) -> dict:
    from shapely.geometry import Point

    area = aois[PERMIAN_ID]["poly"]
    tiles = pick_tiles(rasters, area)
    dems = sorted(
        (
            r
            for r in rasters
            if r["product"] == "dem"
            and r["tier"] == "enhanced"
            and r["aoi_id"] == PERMIAN_ID
            and r["fp"].intersects(area)
        ),
        key=lambda r: r["asset_id"],
    )
    if not tiles or not dems:
        raise ValueError(
            f"{len(tiles)} tiles with both summers and {len(dems)} elevation files meet the Permian area. Fix: run notebook 03."
        )
    rows, dropped = [], {}
    for w in wells:
        pt = Point(w["lon"], w["lat"])
        buf = buffer_m(pt, WELL_BUFFER_M)
        fl = well_flag(rs, tiles, buf, pt)
        sl = well_slope(rs, dems, buf, pt)
        if fl is None or sl is None:
            dropped[w["api"]] = (
                "no scene or elevation file under the well"
                if fl is None and sl is None
                else (
                    "no scene under the well"
                    if fl is None
                    else "no elevation file under the well"
                )
            )
            continue
        pct, deg = well_stats(fl[0], fl[1], sl[0], sl[1])
        if pct is None or deg is None:
            dropped[w["api"]] = (
                "no pixel in the buffer"
                + ("" if pct is None else " for the slope")
                + ("" if deg is None else " for the flag")
            )
            continue
        rows.append(
            {
                "api": w["api"],
                "new_bare_pct": pct,
                "mean_slope_deg": deg,
                "steep": deg > STEEP_DEG,
            }
        )
    ranked = rank_wells(rows)
    reasons: dict = {}
    for why in dropped.values():
        reasons[why] = reasons.get(why, 0) + 1
    return {
        "method": (
            f"rasterio and numpy over the {len(wells)} most recently spudded wells of the Permian focus area (one row per API number, "
            f"ties broken by API): the 100 m buffer of each well (EPSG:5070); flag = NDVI of the least cloudy June to August "
            f"scene of 2023 at or above {BARE_NDVI} and of 2024 below it, at {NDVI_RES_M:g} m on the first tile that holds "
            f"the well; slope = Horn's slope of the 10 m elevation file read at about 80 m; each mean is over the pixels whose centre "
            f"is in the buffer; steep is a mean slope over {STEEP_DEG:g} degrees; a well with no pixel in a buffer is dropped"
        ),
        "run_date": run_date,
        "assets": sorted(
            [s["asset_id"] for t in tiles.values() for s in t.values()]
            + [d["asset_id"] for d in dems]
        ),
        "candidates": [w["api"] for w in wells],
        "evaluated_wells": len(rows),
        "dropped_wells": len(dropped),
        "dropped_reasons": reasons,
        "warnings": q4_warnings(len(ranked)),
        "flagged_wells": len(ranked),
        "flag_rate": _round(len(ranked) / len(rows), 4) if rows else None,
        "steep_flagged_wells": sum(1 for r in ranked if r["steep"]),
        "wells": ranked,
        "boundary": boundary,
    }


# -- tables -----------------------------------------------------------------------------------------------------------

_NAME = re.compile(r"[A-Za-z0-9_]+")


def load_rasters(spark, t: str) -> list[dict]:
    from shapely import wkt

    rows = spark.sql(
        f"SELECT asset_id, product, tier, aoi_id, acquired_date, bands, cloud_pct, path, st_astext(footprint) AS fp FROM {t}rasters"
    ).collect()
    return [
        {**r.asDict(), "bands": list(r["bands"] or []), "fp": wkt.loads(r["fp"])}
        for r in rows
    ]


def load_aois(spark, t: str) -> dict:
    from shapely import wkt

    rows = spark.sql(
        f"SELECT aoi_id, name, kind, st_astext(geom) AS g FROM {t}aois"
    ).collect()
    return {
        r["aoi_id"]: {"name": r["name"], "kind": r["kind"], "poly": wkt.loads(r["g"])}
        for r in rows
    }


def truth_q1(spark, t: str, run_date: str) -> dict:
    rows = spark.sql(
        f"SELECT product, tier, best_resolution_m, CAST(first_date AS STRING) AS first_date, CAST(last_date AS STRING) AS last_date, assets "
        f"FROM {t}coverage WHERE aoi_kind = 'county' AND aoi_name = '{COUNTY_Q5N}' ORDER BY product, tier"
    ).collect()
    if not rows:
        raise ValueError(
            f"the coverage view has no row for {COUNTY_Q5N} County. Fix: run notebooks 01 to 03."
        )
    return {
        "method": f"direct SQL over the coverage view: the rows of {COUNTY_Q5N} County",
        "run_date": run_date,
        "rows": [
            {
                "product": r["product"],
                "tier": r["tier"],
                "best_resolution_m": round(float(r["best_resolution_m"]), 2),
                "first_date": r["first_date"],
                "last_date": r["last_date"],
                "assets": int(r["assets"]),
            }
            for r in rows
        ],
    }


def wells_candidates(spark, t: str) -> tuple[list[dict], dict]:
    """The 200 most recently spudded wells inside the Permian focus area (one row per API number), and how the cut at
    the 200th is tied: the Genie agent's `LIMIT 200` picks among wells spudded on the same day.
    """
    dedup = (
        f"SELECT api, spud_date, geom FROM (SELECT w.api, w.spud_date, w.geom, row_number() OVER "
        f"(PARTITION BY w.api ORDER BY w.spud_date DESC NULLS LAST) AS dup FROM {t}wells w "
        f"JOIN (SELECT geom FROM {t}aois WHERE aoi_id = '{PERMIAN_ID}') a ON st_contains(a.geom, w.geom)) WHERE dup = 1"
    )
    rows = spark.sql(
        f"SELECT api, CAST(spud_date AS STRING) AS spud_date, st_x(geom) AS lon, st_y(geom) AS lat FROM ({dedup}) "
        f"ORDER BY spud_date DESC NULLS LAST, api LIMIT {WELL_CANDIDATES}"
    ).collect()
    wells = [r.asDict() for r in rows]
    boundary: dict = {"spud_date_of_last": wells[-1]["spud_date"] if wells else None}
    if wells and boundary["spud_date_of_last"]:
        d = boundary["spud_date_of_last"]
        newer = spark.sql(
            f"SELECT count(*) AS n FROM ({dedup}) WHERE spud_date > DATE'{d}'"
        ).first()["n"]
        same = spark.sql(
            f"SELECT count(*) AS n FROM ({dedup}) WHERE spud_date = DATE'{d}'"
        ).first()["n"]
        boundary.update(
            wells_spudded_after=int(newer), wells_spudded_that_day=int(same)
        )
    return wells, boundary


# -- the run ----------------------------------------------------------------------------------------------------------

ALL = ("q1", "q2", "q3", "q4", "q5n")


def build(
    spark,
    catalog: str = DEFAULT_CATALOG,
    schema: str = DEFAULT_SCHEMA,
    only=ALL,
    today: str | None = None,
) -> dict:
    for label, name in (("catalog", catalog), ("schema", schema)):
        if not _NAME.fullmatch(name or ""):
            raise ValueError(
                f"{label} {name!r} is not a plain name. Fix: pass letters, digits and underscores only."
            )
    t = f"{catalog}.{schema}."
    run_date = today or datetime.date.today().isoformat()
    want = set(only)
    rasters, aois = load_rasters(spark, t), load_aois(spark, t)
    out: dict = {
        "gate_version": GATE_VERSION,
        "generated": run_date,
        "catalog": catalog,
        "schema": schema,
    }
    rs = Rasters()
    try:
        if "q1" in want:
            out["q1"] = truth_q1(spark, t, run_date)
        if want & {"q3", "q5n"}:
            q3, q5n = truth_burn(rs, rasters, aois, run_date)
            if "q3" in want:
                out["q3"] = q3
            if "q5n" in want:
                out["q5n"] = q5n
        if "q2" in want:
            out["q2"] = truth_q2(rs, rasters, aois, run_date)
        if "q4" in want:
            wells, boundary = wells_candidates(spark, t)
            out["q4"] = truth_q4(rs, rasters, aois, wells, boundary, run_date)
    finally:
        rs.close()
    return out


def _json_default(o):
    if isinstance(o, np.generic):
        return o.item()
    raise TypeError(f"{type(o).__name__} is not JSON serializable")


def dumps(truths: dict) -> str:
    return json.dumps(truths, indent=2, sort_keys=True, default=_json_default) + "\n"


def extract(log: str) -> dict:
    """The truths between the marker lines of a run's log."""
    m = re.search(re.escape(BEGIN) + r"\s*(.*?)\s*" + re.escape(END), log, re.S)
    if not m:
        raise ValueError(
            f"no {BEGIN} block in the log. Fix: pass the logs of a run of truths.py that succeeded."
        )
    return json.loads(m.group(1))


def main(argv=None, spark=None) -> dict:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--catalog", default=DEFAULT_CATALOG)
    ap.add_argument("--schema", default=DEFAULT_SCHEMA)
    ap.add_argument(
        "--only",
        default=",".join(ALL),
        help="comma list of q1,q2,q3,q4,q5n (default all)",
    )
    ap.add_argument("--out", help="write the JSON here (a local path or a Volume path)")
    ap.add_argument(
        "--extract",
        metavar="RUN_LOG",
        help="write --out from the JSON block of a saved run log; computes nothing",
    )
    args = ap.parse_args(argv)
    if args.extract:
        if not args.out:
            ap.error("--extract needs --out")
        truths = extract(open(args.extract, encoding="utf-8").read())
    else:
        only = [q.strip().lower() for q in args.only.split(",") if q.strip()]
        bad = sorted(set(only) - set(ALL))
        if bad:
            ap.error(f"unknown question(s) {bad}; choose from {','.join(ALL)}")
        if spark is None:
            from pyspark.sql import SparkSession

            spark = SparkSession.builder.getOrCreate()
        truths = build(spark, args.catalog, args.schema, only)
    if not args.extract:
        print_warnings(truths)
    text = dumps(truths)
    if args.out:
        with open(args.out, "w", encoding="utf-8") as fh:
            fh.write(text)
        print(f"... wrote {args.out}")
    if not args.extract:
        print(BEGIN)
        print(text)
        print(END)
    return truths


if __name__ == "__main__":
    main(sys.argv[1:])
