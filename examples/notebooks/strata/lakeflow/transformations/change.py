"""New ground disturbance between two NAIP vintages: GeoBrix finds it in the pixels, the product cleans it and joins the wells.

Not a pipeline source: the `change` task of the job imports it (`tiles/change_task.py`).

The pixel work, all GeoBrix:

- **One grid.** The older vintage is warped onto the newer's grid (`gbx_rst_align_to`, nearest neighbour: upsampling from 1 m,
  nearest keeps the older pixel values as they were), tile by tile (`gbx_rst_tooverlappingtiles`, 1024 pixels). The newer grid
  is the finest pixel size among the files that cover the lease (`lease_grid_files`). Black (0) is NoData in both flights
  (`gbx_rst_initnodata`), so where one flight has no pixel nothing is decided.
- **NDVI and brightness of each vintage**, per pixel: `gbx_rst_ndvi(tile, 1, 4)`, and the mean of red, green and blue
  (`gbx_rst_mapalgebra`).
- **4 by 4 blocks (2.4 m).** A pad is a bare, bright surface; the desert around it is soil with dark shrubs. A pixel cannot tell
  them apart, a block can: `gbx_rst_resample_to_res(.., 2.4, 2.4, 'average')` for the brightness and NDVI, `'max'` for the NDVI
  of the greenest pixel (a shrub). 1024 is a multiple of 4, so the blocks of adjacent tiles meet.
- **The rule** (`changed_expr`): a block is new disturbance where it is a pad now and was not a pad then. A pad is a block with
  no pixel greener than `NDVI_BARE` (bare: no shrub) and a mean brightness of at least the flight's bar. The older flight's
  NDVI is first brought onto the newer's by the scene's NDVI shift.
- **Mask and polygons**: `gbx_rst_threshold(.., '>', 0)` keeps the changed blocks, `gbx_rst_polygonize(.., 1, 4)` makes them
  polygons in EPSG:26913.
- **The NDVI drop** of a block is its mean NDVI then minus now, less the shift; its COG gives each polygon its mean (`gbx_rst_clip`
  + `gbx_rst_avg`). It is reported, not used by the rule (see below).

**The thresholds come from the pixels of each lease** (`calibrate`, the `change_calibration` table), on the ground that did not
change:

- The **NDVI shift** of a lease is the median, over the blocks valid in both flights, of the block's mean NDVI then minus now:
  the flights differ in sensor and season, and new disturbance is a few percent of the window, so the median is the scene's.
- The **stable bare ground** of a lease is the blocks that are bare in both flights (no pixel greener than `NDVI_BARE`, after the
  shift): roads, pads already there, bare rock and soil. Its brightness in each flight is the same ground seen twice.
- The **brightness bar** of the older flight: the `BRIGHT_QUANTILE` quantile of the reference lease's stable bare ground (the
  hero), the brighter quarter of the ground that stayed bare (caliche roads and pads). It is shared with another lease only when
  its older flight is the same day and its own stable bare ground puts the bar within `SHARED_RANK_TOL` of that quantile (one day
  is one flight, not the same ground); otherwise that lease takes its own quantile (`bar_source` in `change_calibration` says
  which). `BRIGHT_QUANTILE` is checked against the pixels each run: Otsu's split of the reference lease's stable bare ground
  (`otsu_rank`) is kept in `change_calibration`, and a calibration run (`change_sensitivity=true`) keeps the numbers at the values of `SENSITIVITY_ON` there too. For each lease, the newer flight's bar is the brightness of the lease's stable bare ground in
  the newer flight at the same rank as the older bar (quantile matching): the bar follows each newer flight's own radiometry. All
  of it is GeoBrix histograms (`gbx_rst_histogram`), worked out at run time for whatever lease the presets name.

**The NDVI difference is not an exclusion in the rule**, on the evidence of the hero: where the rule marks a new pad (and the
pads are visible in both flights), a third of the blocks have a mean NDVI that rose after the shift, because the pads were cut
into scrub whose NDVI was already near zero. Excluding blocks whose NDVI rose cut the hero's new pads from 61 to 17 and its acres
from 237 to 52, all of them real pads. Ground that greened cannot be a pad now (it fails the bare test), and ground that was
already bare and bright is the "pad then" test; NDVI enters the rule as that bare test of each flight.

Then the product: the pieces of all tiles are dissolved (`st_union_agg`, `st_dump`), made valid, opened by `OPEN_M` (a negative
then a positive `st_buffer`, which cuts off the roads: they are under 12 m wide, a pad is about 100 m), and kept from
`MIN_ACRES`; a pad is `PAD_ACRES`. Distances to the wells are `st_distance` in UTM zone 13N (EPSG:26913) metres: over the
basin the grid scale is within 0.05% of the ground (945.0 m against 945.1 m by `st_distancespheroid` over a 945 m line).
"""

import json
import math
import os
import re
from collections import namedtuple

ACRE_M2 = 4046.8564224
UTM = "EPSG:26913"
UTM_SRID = 26913
TILE = 1024  # pixels of the newer grid; a multiple of BLOCK
BLOCK = 4  # pixels of the newer grid in one side of a block
OLD_MARGIN_M = 3.0  # the older window reaches this far past the tile, so the warp has a pixel on every side

# A pixel greener than this is a shrub: a block is bare when none of its 16 pixels is (on the newer flight's NDVI scale).
NDVI_BARE = 0.03
BRIGHT_QUANTILE = 0.75  # the older flight's bar: this quantile of the reference lease's stable bare ground
# The values a calibration run also tries, so the effect of each threshold is in change_calibration. Off by default (a scale run
# must not pay for them): the change task's `--sensitivity true` (bundle variable `change_sensitivity`) turns them on.
SENSITIVITY_ON = {
    "SENSITIVITY": (0.70, 0.80),  # BRIGHT_QUANTILE
    "NDVI_BARE_SENSITIVITY": (0.02, 0.04),  # NDVI_BARE (the stable ground and the rule are both made again at each)
    "RANK_TOL_SENSITIVITY": (0.05, 0.15),  # SHARED_RANK_TOL (only a lease whose decision changes is run again)
}
SENSITIVITY = ()
NDVI_BARE_SENSITIVITY = ()
RANK_TOL_SENSITIVITY = ()
REFERENCE_WINDOW = "pad_window"  # the lease whose stable bare ground sets the bar on the older flight
# the histograms of the calibration: (buckets, low, high)
BRIGHT_HIST = (1024, 0.0, 256.0)
NDVI_HIST = (4000, -1.0, 1.0)

OPEN_M = 6.0  # the opening radius in metres: a road under 2 * OPEN_M wide is cut off
MIN_ACRES = 0.5  # smaller pieces are slivers
PAD_ACRES = (1.0, 5.0)  # a well pad is roughly 1 to 5 acres; larger polygons are joined pads or facilities
WELL_M = 100.0  # a pad with no well within this many metres has no well record
WELL_SEARCH_M = 5000.0  # the nearest well is looked for this far; beyond it nearest_well_m is NULL
PIPELINE_SRID = 5070  # nearest_pipeline_m is ground distance in this equal-area CRS, as the instructions of the Genie space state

# The thresholds of one lease, as `calibrate` derives them.
Calibration = namedtuple(
    "Calibration",
    "window_name ndvi_shift bright_old_min bright_new_min quantile stable_blocks valid_blocks old_flight new_flights ndvi_bare",
    defaults=(NDVI_BARE,),
)


SHARED_RANK_TOL = 0.10  # a shared older bar must sit within this of BRIGHT_QUANTILE in a lease's own stable bare ground


def older_bars(hists, flights, reference=None, q=None, tol=None):
    """`({window: older bar}, {window: source})`. When every lease's older flight is one day, the reference lease's bar (quantile
    `q` of its stable bare ground) is shared, but only with a lease whose own stable bare ground puts it within
    `SHARED_RANK_TOL` of `q`: one day is one flight, not the same ground, so the rank is checked. Any other lease, or every lease
    when the flights differ, takes its own quantile `q`. `hists` is `{window: (old hist, new hist)}`, `flights`
    `{window: [older flight days]}`."""
    n, lo, hi = BRIGHT_HIST
    q = BRIGHT_QUANTILE if q is None else q
    tol = SHARED_RANK_TOL if tol is None else tol
    reference = reference if reference in hists else REFERENCE_WINDOW if REFERENCE_WINDOW in hists else next(iter(hists))
    days = {tuple(v) for v in flights.values()}
    own = {w: hist_quantile(h[0], lo, hi, q) for w, h in hists.items()}
    one_day = len(days) == 1 and "unknown" not in next(iter(days)) and len(next(iter(days))) == 1
    if not one_day:
        return own, {w: f"older flights differ: the lease's own stable bare ground at quantile {_num(q)}" for w in hists}
    shared = own[reference]
    bars, sources = {}, {}
    for w, h in hists.items():
        rank = hist_rank(h[0], lo, hi, shared)
        if w == reference:
            bars[w], sources[w] = shared, f"the lease's own stable bare ground at quantile {_num(q)} (the reference, flight {next(iter(days))[0]})"
        elif abs(rank - q) <= tol:
            bars[w], sources[w] = shared, f"shared from {reference} (one flight, {next(iter(days))[0]}): its rank here {rank:.3f} is within {tol:g} of {_num(q)}"
        else:
            bars[w], sources[w] = own[w], f"the lease's own stable bare ground at quantile {_num(q)}: the {reference} bar would sit at rank {rank:.3f} here, over {tol:g} from {_num(q)}"
    return bars, sources


def otsu_rank(counts, lo, hi):
    """`(value, rank)` of Otsu's threshold of a histogram: the brightness that best splits it into two classes (bare soil, and
    the bright caliche of roads and pads), and its rank. A data-driven check on `BRIGHT_QUANTILE`."""
    import numpy as np

    c = np.asarray(counts, dtype="float64")
    centers = lo + (np.arange(len(c)) + 0.5) * (hi - lo) / len(c)
    w0 = np.cumsum(c)
    w1 = c.sum() - w0
    m0 = np.cumsum(c * centers)
    mean0 = np.divide(m0, w0, out=np.zeros_like(m0), where=w0 > 0)
    mean1 = np.divide(m0[-1] - m0, w1, out=np.zeros_like(m0), where=w1 > 0)
    between = w0 * w1 * (mean0 - mean1) ** 2
    i = int(np.argmax(between))
    value = float(lo + (i + 1) * (hi - lo) / len(c))
    return value, hist_rank(c, lo, hi, value)


def newer_bar(old_bar, old_hist, new_hist):
    """`(bar, rank)`: the newer flight's bar at the older bar's rank in the lease's stable bare ground (quantile matching)."""
    n, lo, hi = BRIGHT_HIST
    rank = hist_rank(old_hist, lo, hi, old_bar)
    return hist_quantile(new_hist, lo, hi, min(max(rank, 1e-6), 1 - 1e-6)), rank

# --- the histograms (GeoBrix counts, numpy reads them) ---------------------------------------------------------------------


def hist_quantile(counts, lo, hi, q):
    """The value at quantile `q` of a histogram of equal buckets over `[lo, hi)`, interpolated inside its bucket."""
    import numpy as np

    c = np.asarray(counts, dtype="float64")
    total = c.sum()
    if total <= 0:
        raise ValueError("an empty histogram has no quantile")
    width = (hi - lo) / len(c)
    cum = np.cumsum(c)
    target = q * total
    i = int(np.searchsorted(cum, target, side="left"))
    i = min(i, len(c) - 1)
    before = cum[i - 1] if i > 0 else 0.0
    frac = (target - before) / c[i] if c[i] > 0 else 0.0
    return float(lo + (i + frac) * width)


def hist_rank(counts, lo, hi, x):
    """The share of a histogram's values under `x` (the inverse of `hist_quantile`)."""
    import numpy as np

    c = np.asarray(counts, dtype="float64")
    width = (hi - lo) / len(c)
    pos = (x - lo) / width
    i = int(math.floor(pos))
    if i < 0:
        return 0.0
    if i >= len(c):
        return 1.0
    return float((c[:i].sum() + (pos - i) * c[i]) / c.sum())


def bars(ref_old_hist, old_hist, new_hist, q=None):
    """`(bright_old_min, bright_new_min, rank)` of one lease: the older bar (quantile `q` of `ref_old_hist`, the stable bare ground of
    the lease that sets it) and the newer bar at its rank in this lease's stable bare ground (`newer_bar`)."""
    n, lo, hi = BRIGHT_HIST
    old_bar = hist_quantile(ref_old_hist, lo, hi, BRIGHT_QUANTILE if q is None else q)
    new_bar, rank = newer_bar(old_bar, old_hist, new_hist)
    return old_bar, new_bar, rank


_FLIGHT_DATE = re.compile(r"_(\d{8})\.tiff?$")


def flight_dates(files):
    """The flight days in NAIP file names (`..._20120811.tif`), sorted; a name without one is `unknown`."""
    out = set()
    for f in files:
        m = _FLIGHT_DATE.search(os.path.basename(f))
        out.add(m.group(1) if m else "unknown")
    return sorted(out)


# --- the expressions of gbx_rst_mapalgebra ---------------------------------------------------------------------------------


def _envelope(calc, bind):
    """The JSON envelope of `gbx_rst_mapalgebra`: `bind` maps a variable to `(index, band)`."""
    env = {"calc": calc}
    for var, (idx, band) in bind.items():
        env[f"{var}_index"] = idx
        env[f"{var}_band"] = band
    return json.dumps(env)


def brightness_expr():
    """Mean of bands 1-3 (red, green, blue) of one tile."""
    return _envelope("(A + B + C) / 3", {"A": (0, 1), "B": (0, 2), "C": (0, 3)})


def _num(x):
    return f"{x:.4f}".rstrip("0").rstrip(".") if isinstance(x, float) else str(x)


def changed_expr(cal):
    """1 where the newer block is a pad and the older was not, else 0. Inputs, in order: the newer block brightness, the newer
    block's greenest NDVI, the older block brightness, the older block's greenest NDVI."""
    now = f"(A >= {_num(cal.bright_new_min)}) * (B < {_num(cal.ndvi_bare)})"
    then = f"(C >= {_num(cal.bright_old_min)}) * ((D - ({_num(cal.ndvi_shift)})) < {_num(cal.ndvi_bare)})"
    return _envelope(f"{now} * (1 - {then})", {})


def drop_expr(cal):
    """The NDVI drop of a block: the older block NDVI minus the newer one, less the scene shift. Inputs: older, newer."""
    return _envelope(f"(A - B) - ({_num(cal.ndvi_shift)})", {})


DIFF_EXPR = _envelope("A - B", {})  # the older block NDVI minus the newer one


def bare_expr(shift, bare=NDVI_BARE):
    """1 where a block is bare in both flights (stable bare ground), else 0. Inputs: the newer and the older greenest NDVI."""
    return _envelope(f"(A < {_num(bare)}) * ((B - ({_num(shift)})) < {_num(bare)})", {})


# A where the mask B (1, NoData elsewhere) is valid: the expression names the mask, so the result does not depend on how a
# GeoBrix release treats an input the expression leaves out.
KEEP_A = _envelope("A * B", {})


def changed_oracle(bright_new, ndvi_new_max, bright_old, ndvi_old_max, cal):
    """numpy form of `changed_expr`, for the tests and the check (never the pipeline). A NaN block is not changed."""
    import numpy as np

    with np.errstate(invalid="ignore"):
        now = (bright_new >= cal.bright_new_min) & (ndvi_new_max < cal.ndvi_bare)
        then = (bright_old >= cal.bright_old_min) & ((ndvi_old_max - cal.ndvi_shift) < cal.ndvi_bare)
    valid = np.isfinite(bright_new) & np.isfinite(ndvi_new_max) & np.isfinite(bright_old) & np.isfinite(ndvi_old_max)
    return now & ~then & valid


# --- the GeoBrix calls, as executed (the app's drawer and the table comments show them) ----------------------------------------


POLYGONIZE = ("mask", 1, 4)  # the tile column, the band and the connectedness of gbx_rst_polygonize


def made_by(cal, new_vrt, old_vrt, res, drop_cog, bar_source, lease_wkt, mosaic=None):
    """The GeoBrix calls that made the change of one lease, as the task runs them (Python, `rx` = `databricks.labs.gbx.rasterx.
    functions`), with the lease's values in place: `{step: text}`. `res` is the block size in metres, `bar_source` where the older
    bar came from (`older_bars`), `mosaic` the call that made the newer mosaic when the lease needed one (`raster.picture_call`)."""
    r = _num(float(res))
    steps = {}
    if mosaic:
        steps["mosaic"] = f"{mosaic} -> mint_vrt -> '{new_vrt}'"
    steps.update({
        "tiles": f"rx.rst_tooverlappingtiles(rst_fromfile('{new_vrt}'), {TILE}, {TILE}, 0) -> new = rx.rst_initnodata(tile)",
        "align": f"old = rx.rst_align_to(rx.rst_initnodata(rx.rst_fromfile('{old_vrt}', None, <tile box + {_num(OLD_MARGIN_M)} m>, '{UTM}')), new)",
        "blocks": (
            f"rx.rst_resample_to_res(rx.rst_mapalgebra(array(<flight>), '{brightness_expr()}'), {r}, {r}, 'average'); "
            f"rx.rst_resample_to_res(rx.rst_ndvi(<flight>, 1, 4), {r}, {r}, 'max'); rx.rst_resample_to_res(rx.rst_ndvi(<flight>, 1, 4), {r}, {r}, 'average')"
        ),
        "calibrate": (
            f"median of rx.rst_histogram(rx.rst_mapalgebra(array(ndvi_old, ndvi_new), '{DIFF_EXPR}'), {NDVI_HIST[0]}, {_num(NDVI_HIST[1])}, {_num(NDVI_HIST[2])}, False) = {_num(cal.ndvi_shift)}; "
            f"stable bare = rx.rst_threshold(rx.rst_mapalgebra(array(ndvi_new_max, ndvi_old_max), '{bare_expr(cal.ndvi_shift, cal.ndvi_bare)}'), '>', 0.0); "
            f"rx.rst_histogram(rx.rst_mapalgebra(array(bright_<flight>, stable bare), '{KEEP_A}'), {BRIGHT_HIST[0]}, {_num(BRIGHT_HIST[1])}, {_num(BRIGHT_HIST[2])}, False) "
            f"-> older bar {_num(cal.bright_old_min)} ({bar_source}), newer bar {_num(cal.bright_new_min)} (rank {_num(cal.quantile)} of the lease's newer stable bare ground)"
        ),
        "coverage": (
            f"rx.rst_histogram(rx.rst_clip(rx.rst_mapalgebra(array(ndvi_old, ndvi_new), '{DIFF_EXPR}'), '<lease {lease_wkt} in {UTM}>', False, '{UTM}'), "
            f"{NDVI_HIST[0]}, {_num(NDVI_HIST[1])}, {_num(NDVI_HIST[2])}, False): the blocks valid in both over the lease's area in blocks"
        ),
        "mask": f"rx.rst_threshold(rx.rst_mapalgebra(array(bright_new, ndvi_new_max, bright_old, ndvi_old_max), '{changed_expr(cal)}'), '>', 0.0)",
        "polygons": f"rx.rst_polygonize(blocks.select({', '.join(repr(e) for e in EDGES)}, 'mask'), {POLYGONIZE[0]!r}, {POLYGONIZE[1]}, {POLYGONIZE[2]})",
        "drop": f"rx.rst_mapalgebra(array(ndvi_old, ndvi_new), '{drop_expr(cal)}') -> gtiff_gbx -> mint_vrt -> prepare_cog '{drop_cog}'",
        "ndvi_drop": f"rx.rst_avg(rx.rst_clip(rx.rst_fromfile('{drop_cog}', None, wkt_utm, '{UTM}'), wkt_utm, False, '{UTM}'))[0]",
    })
    return steps


# The outputs of a lease and the steps of `made_by` that make each, in order: `calls_by_output` joins them into one call text.
OUTPUT_STEPS = (
    ("change_calibration", ("mosaic", "tiles", "align", "blocks", "calibrate", "coverage")),
    ("change_pieces", ("mask", "polygons")),
    ("ndvi_drop_<window>.cog", ("drop",)),
    ("change_polygons.ndvi_drop", ("ndvi_drop",)),
)
CALLS_TYPE = "array<struct<output:string,call:string>>"


def calls_by_output(steps, window):
    """`[(output, call)]`: one entry per output of the lease, its call text the steps that make it joined by ` | `. The shape
    of `change_calibration.gbx_calls` (`CALLS_TYPE`), which the app's drawer reads."""
    out = []
    for output, names in OUTPUT_STEPS:
        text = " | ".join(f"{n}: {steps[n]}" for n in names if n in steps)
        if text:
            out.append((output.replace("<window>", window), text))
    return out


def made_by_text(calls):
    """The calls of `made_by` as one line for a comment: `step: call; ...`."""
    return " | ".join(f"{k}: {v}" for k, v in calls.items())


# --- the grids -------------------------------------------------------------------------------------------------------------

Grid = namedtuple("Grid", "x0 y0 res width height")


def grid_of(path):
    """The grid of a raster (its origin, pixel size and size), from its header."""
    import rasterio

    with rasterio.open(path) as s:
        t = s.transform
        return Grid(t.c, t.f, abs(t.a), s.width, s.height)


def bounds_of(path, crs=UTM):
    """The extent of a raster in `crs`."""
    import rasterio
    from rasterio.warp import transform_bounds

    with rasterio.open(path) as s:
        return transform_bounds(s.crs, crs, *s.bounds)


def window_utm(bbox_4326):
    """A lon/lat box in EPSG:26913 (the box of its outline)."""
    from rasterio.warp import transform_bounds

    return transform_bounds("EPSG:4326", UTM, *bbox_4326, densify_pts=21)


def intersect(*boxes):
    """The intersection of boxes `(minx, miny, maxx, maxy)`, or None."""
    x0, y0 = max(b[0] for b in boxes), max(b[1] for b in boxes)
    x1, y1 = min(b[2] for b in boxes), min(b[3] for b in boxes)
    return (x0, y0, x1, y1) if x0 < x1 and y0 < y1 else None


def tile_range(grid, box, tile=TILE):
    """`(c0, c1, r0, r1)`: the pixel offsets of the tiles of `grid` (cut from its origin every `tile` pixels) that meet `box`,
    as half-open ranges of the column and row offsets."""
    c0 = max(0, math.floor((box[0] - grid.x0) / grid.res / tile) * tile)
    c1 = min(grid.width, math.ceil((box[2] - grid.x0) / grid.res / tile) * tile)
    r0 = max(0, math.floor((grid.y0 - box[3]) / grid.res / tile) * tile)
    r1 = min(grid.height, math.ceil((grid.y0 - box[1]) / grid.res / tile) * tile)
    return c0, c1, r0, r1


def lease_grid_files(files, lease_box, keep_box, crs=UTM):
    """`(files, res)` of the newer grid: of the pixel sizes whose files together cover the lease's box (EPSG:26913), the finest, and
    of those the files that meet `keep_box`; a VRT mosaic takes one pixel size. When no one pixel size covers the lease (a lease
    across the state line: Texas 0.6 m, New Mexico 0.3 m), `(all files that meet keep_box, the coarsest size among them)`: the task
    then mosaics them to that size with GeoBrix (`raster.naip_picture` with the four bands). No file over the lease is refused."""
    import rasterio
    from rasterio.warp import transform_bounds
    from shapely.geometry import box
    from shapely.ops import unary_union

    by_res = {}
    for f in files:
        with rasterio.open(f) as s:
            by_res.setdefault(round(abs(s.res[0]), 3), []).append((f, box(*transform_bounds(s.crs, crs, *s.bounds))))
    lease, keep = box(*lease_box), box(*keep_box)
    covering = sorted(r for r, fs in by_res.items() if unary_union([b for _, b in fs]).covers(lease))
    if covering:
        return sorted(f for f, b in by_res[covering[0]] if b.intersects(keep)), covering[0]
    meets = {r: [f for f, b in fs if b.intersects(keep)] for r, fs in by_res.items()}
    meets = {r: fs for r, fs in meets.items() if fs}
    if not meets or not unary_union([b for fs in by_res.values() for _, b in fs]).intersects(lease):
        raise RuntimeError(f"no newer NAIP file meets the lease ({sorted(by_res)} m). Fix: run the land task for naip and naip_change.")
    return sorted(f for fs in meets.values() for f in fs), max(meets)


# --- the GeoBrix pixel work -------------------------------------------------------------------------------------------------

TILE_FIELDS = ("cellid", "raster", "path", "path_mode", "window", "clip_polygon", "clip_crs", "crs", "metadata")
EDGES = ["r", "c", "x0", "x1", "y0", "y1"]
BLOCK_COLS = ["bright_new", "bright_old", "ndvi_new_max", "ndvi_old_max", "ndvi_new", "ndvi_old"]


def _fused_blocks(d, old_vrt, res):
    """The blocks of `block_frame` with the whole chain of each tile in one Python call (`rasterx.helpers.tile_chain`): the
    same GeoBrix functions, so the same pixels, but each tile crosses to Python once instead of once a call. The newer
    window is read once, and each flight's NDVI is made once for its two block rasters."""
    from databricks.labs.gbx.rasterx.helpers import tile_chain

    # RUST-REVISIT: the per-tile work left is GDAL (window reads, warp, band math, resampling) and the GTiff encodes between the
    # calls; see the register's NAIP change-chain row before writing a kernel for it.
    bright, utm = brightness_expr(), UTM  # plain values: the function below runs on the workers

    def blocks(row, gbx):
        new = gbx.materialize(gbx.rst_initnodata(row["new"]))
        old = gbx.rst_align_to(gbx.rst_initnodata(gbx.rst_fromfile(old_vrt, None, row["old_wkt"], utm)), new)
        out = {}
        for who, t in (("new", new), ("old", old)):
            out[f"bright_{who}"] = gbx.rst_resample_to_res(gbx.rst_mapalgebra([t], bright), res, res, "average")
            ndvi = gbx.rst_ndvi(t, 1, 4)
            out[f"ndvi_{who}_max"] = gbx.rst_resample_to_res(ndvi, res, res, "max")
            out[f"ndvi_{who}"] = gbx.rst_resample_to_res(ndvi, res, res, "average")
        return out

    return tile_chain(d, blocks, {c: "tile" for c in BLOCK_COLS}, keep=EDGES)


def block_frame(spark, new_vrt, old_vrt, box, partitions=64, windows=None, fused=False):
    """One row per tile of the newer mosaic that meets `box` (EPSG:26913): `r`, `c` (pixel offsets), the tile's edges `x0`, `x1`,
    `y0`, `y1` (metres), and the 2.4 m block rasters of `BLOCK_COLS` (brightness, greenest NDVI and mean NDVI of each flight),
    all by GeoBrix. Black (0) is NoData in both flights.

    `windows`, a list of `(c, r)` tile offsets on the same 1024-pixel grid, names the tiles instead of `box`. They are read as virtual
    tiles by the `raster_gbx` reader (`windows`), so no task cuts the whole mosaic: `gbx_rst_tooverlappingtiles` reads every window
    of its input on the one task that holds it (each piece holds its pixels), which over a county-sized mosaic is the whole of it.

    `fused` runs each tile's chain in one Python call (`_fused_blocks`, `rasterx.helpers.tile_chain`): the same blocks, pixel
    for pixel, with one crossing to Python a batch instead of one a call (2.2 to 3.1 against 7.6 to 16.6 executor core-seconds
    a tile on Serverless over 16 NAIP tiles, in 4 of 5 queries after the first of a job; one was 12.4)."""
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as F

    g = grid_of(new_vrt)
    if windows is not None:
        from databricks.labs.gbx import manager

        manager.register_sources(spark, only=["raster_gbx"])
        wins = [[int(c), int(r), int(min(TILE, g.width - c)), int(min(TILE, g.height - r))] for c, r in windows]
        src = spark.read.format("raster_gbx").option("windows", json.dumps(wins)).option("virtualTiles", "true").load(new_vrt)
        d = src.select(
            F.col("tile").alias("new"),
            F.col("tile.window.col_off").alias("c"),
            F.col("tile.window.row_off").alias("r"),
            F.col("tile.window.width").alias("w"),
            F.col("tile.window.height").alias("h"),
        )
    else:
        c0, c1, r0, r1 = tile_range(g, box)
        df = spark.createDataFrame([(new_vrt,)], "src string").withColumn("new", rx.rst_fromfile(F.col("src")))
        pieces = rx.rst_tooverlappingtiles(df, "new", TILE, TILE, 0)
        d = pieces.select(
            F.struct(*[F.col(f) for f in TILE_FIELDS]).alias("new"),
            F.col("window.col_off").alias("c"),
            F.col("window.row_off").alias("r"),
            F.col("window.width").alias("w"),
            F.col("window.height").alias("h"),
        ).where((F.col("c") >= c0) & (F.col("c") < c1) & (F.col("r") >= r0) & (F.col("r") < r1))
    d = d.repartition(partitions, "r", "c")
    d = d.withColumn("x0", F.lit(g.x0) + F.col("c") * g.res).withColumn("x1", F.lit(g.x0) + (F.col("c") + F.col("w")) * g.res)
    d = d.withColumn("y1", F.lit(g.y0) - F.col("r") * g.res).withColumn("y0", F.lit(g.y0) - (F.col("r") + F.col("h")) * g.res)
    m = OLD_MARGIN_M
    x0, x1, y0, y1 = F.col("x0") - m, F.col("x1") + m, F.col("y0") - m, F.col("y1") + m
    old_wkt = F.format_string("POLYGON((%.3f %.3f, %.3f %.3f, %.3f %.3f, %.3f %.3f, %.3f %.3f))", x0, y0, x1, y0, x1, y1, x0, y1, x0, y0)
    if fused:
        return _fused_blocks(d.withColumn("old_wkt", old_wkt), old_vrt, float(g.res * BLOCK))
    d = d.withColumn("new", rx.rst_initnodata(F.col("new")))
    d = d.withColumn("old", rx.rst_align_to(rx.rst_initnodata(rx.rst_fromfile(F.lit(old_vrt), None, old_wkt, UTM)), F.col("new")))
    res = float(g.res * BLOCK)

    def block(col, how):
        return rx.rst_resample_to_res(col, res, res, how)

    bright = F.lit(brightness_expr())
    return d.select(
        *EDGES,
        block(rx.rst_mapalgebra(F.array("new"), bright), "average").alias("bright_new"),
        block(rx.rst_mapalgebra(F.array("old"), bright), "average").alias("bright_old"),
        block(rx.rst_ndvi(F.col("new"), 1, 4), "max").alias("ndvi_new_max"),
        block(rx.rst_ndvi(F.col("old"), 1, 4), "max").alias("ndvi_old_max"),
        block(rx.rst_ndvi(F.col("new"), 1, 4), "average").alias("ndvi_new"),
        block(rx.rst_ndvi(F.col("old"), 1, 4), "average").alias("ndvi_old"),
    )


def _summed(rows, key="h"):
    import numpy as np

    total = None
    for r in rows:
        h = r[key]
        if h is None:
            continue
        a = np.asarray(h.get("band_1") or [], dtype="int64")
        if a.size:
            total = a if total is None else total + a
    return total


def calibrate_lease(blocks, window_name, old_flight, new_flights, bare_max=NDVI_BARE, shift=None):
    """The shift and the stable bare ground of one lease's blocks, by GeoBrix: `(shift, hist_old, hist_new, stable, valid)` where
    the histograms are of the stable bare ground's brightness in each flight (`BRIGHT_HIST`) and `stable`/`valid` are block counts."""
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as F

    nb, nlo, nhi = NDVI_HIST
    valid = None
    if shift is None:  # given, it is the lease's (a sensitivity run reuses it); the shift does not depend on the bare test
        diff = rx.rst_mapalgebra(F.array("ndvi_old", "ndvi_new"), F.lit(DIFF_EXPR))
        rows = blocks.select(rx.rst_histogram(diff, nb, nlo, nhi, False).alias("h")).collect()
        h = _summed(rows)
        if h is None or h.sum() == 0:
            raise RuntimeError(f"the {window_name} lease has no block valid in both flights. Fix: the two NAIP vintages must overlap.")
        shift = hist_quantile(h, nlo, nhi, 0.5)
        valid = int(h.sum())
    bare = rx.rst_threshold(rx.rst_mapalgebra(F.array("ndvi_new_max", "ndvi_old_max"), F.lit(bare_expr(shift, bare_max))), ">", 0.0)
    bb, blo, bhi = BRIGHT_HIST
    keep = F.lit(KEEP_A)
    rows = blocks.select(
        rx.rst_histogram(rx.rst_mapalgebra(F.array("bright_old", bare), keep), bb, blo, bhi, False).alias("o"),
        rx.rst_histogram(rx.rst_mapalgebra(F.array("bright_new", bare), keep), bb, blo, bhi, False).alias("n"),
    ).collect()
    ho, hn = _summed(rows, "o"), _summed(rows, "n")
    if ho is None or hn is None or ho.sum() == 0:
        raise RuntimeError(f"the {window_name} lease has no ground bare in both flights. Fix: read the NDVI of the two vintages.")
    return shift, ho, hn, int(ho.sum()), valid


def lease_valid_share(blocks, lease_wkt, res):
    """The share of the lease (WKT, EPSG:4326) where both flights have a pixel: the blocks valid in both inside it (a GeoBrix clip of
    the NDVI difference and its histogram) over the lease's area in blocks."""
    import pyproj
    import shapely
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as F
    from shapely.ops import transform as shp_transform

    lease = shp_transform(pyproj.Transformer.from_crs("EPSG:4326", UTM, always_xy=True).transform, shapely.from_wkt(lease_wkt))
    x0, y0, x1, y1 = lease.bounds
    meets = blocks.where((F.col("x1") > x0) & (F.col("x0") < x1) & (F.col("y1") > y0) & (F.col("y0") < y1))
    diff = rx.rst_mapalgebra(F.array("ndvi_old", "ndvi_new"), F.lit(DIFF_EXPR))
    clipped = rx.rst_clip(diff, F.lit(lease.wkt), F.lit(False), UTM)
    nb, lo, hi = NDVI_HIST
    h = _summed(meets.select(rx.rst_histogram(clipped, nb, lo, hi, False).alias("h")).collect())
    return 0.0 if h is None else min(1.0, float(h.sum()) / (lease.area / (res * res)))


def rule_frame(blocks, cal):
    """`blocks` with `mask` (the changed blocks, NoData elsewhere) and `drop` (the NDVI drop per block) under the lease's thresholds."""
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as F

    changed = rx.rst_mapalgebra(F.array("bright_new", "ndvi_new_max", "bright_old", "ndvi_old_max"), F.lit(changed_expr(cal)))
    return blocks.select(
        *EDGES,
        rx.rst_threshold(changed, ">", 0.0).alias("mask"),
        rx.rst_mapalgebra(F.array("ndvi_old", "ndvi_new"), F.lit(drop_expr(cal))).alias("drop"),
    )


def pieces_frame(blocks):
    """`(r, c, x0, x1, y0, y1, geom_wkb)`: the polygons of the changed blocks of each tile (`gbx_rst_polygonize`), WKB in
    EPSG:26913, with the edges of their tile."""
    from databricks.labs.gbx.rasterx import functions as rx

    return rx.rst_polygonize(blocks.select(*EDGES, "mask"), *POLYGONIZE).select(*EDGES, "geom_wkb")


def write_block_tiles(blocks, col, out_dir, name):
    """Write the `col` tile of each row as `<name>_r<row>_c<col>.tif` (the `gtiff_gbx` writer); return the sorted paths."""
    from databricks.labs.gbx import manager
    from databricks.labs.gbx.ds._listing import list_files
    from pyspark.sql import functions as F

    os.makedirs(out_dir, exist_ok=True)
    manager.register_sources(blocks.sparkSession, only=["gtiff_gbx"])
    out = blocks.select(F.format_string(f"{name}_r%06d_c%06d", F.col("r"), F.col("c")).alias("source"), F.col(col).alias("tile"))
    out.write.format("gtiff_gbx").mode("overwrite").save(out_dir)
    return list_files(out_dir, r".*\.tiff?$")


def zonal_drop(spark, polygons, drop_cog):
    """`(id, ndvi_drop)`: the mean NDVI drop of each polygon (`id`, `wkt_utm`) from the drop COG, by GeoBrix (window, clip, mean)."""
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as F

    t = rx.rst_fromfile(F.lit(drop_cog), None, F.col("wkt_utm"), UTM)
    clipped = rx.rst_clip(t, F.col("wkt_utm"), F.lit(False), UTM)
    return polygons.repartition(16, "id").select("id", rx.rst_avg(clipped)[0].alias("ndvi_drop"))


# --- the product SQL -----------------------------------------------------------------------------------------------------------


def polygons_sql(pieces, wells, out, windows):
    """`CREATE OR REPLACE TABLE <out>`: the cleaned change polygons of `pieces` (`window_name`, `geom_wkb` in EPSG:26913) with
    their nearest well in `wells` (GEOMETRY(4326)). `windows` maps a window name to `(first_year, last_year)`."""
    years = ", ".join(f"('{n}', {a}, {b})" for n, (a, b) in windows.items())
    lo, hi = PAD_ACRES
    return f"""CREATE OR REPLACE TABLE {out} AS
WITH pc AS (
  SELECT window_name, x0, x1, y0, y1, st_geomfromwkb(geom_wkb, {UTM_SRID}) AS g FROM {pieces}
), u AS (
  -- a piece that cannot hold a disc of radius OPEN_M ({math.pi * OPEN_M ** 2:.0f} m2) and does not reach its tile's edge (where it may join a
  -- piece of the next tile) is gone after the opening anyway: leave it out of the dissolve
  SELECT window_name, st_union_agg(g) AS g FROM pc
  WHERE st_area(g) >= {math.pi * OPEN_M ** 2:.1f} OR st_xmin(g) <= x0 + 0.01 OR st_xmax(g) >= x1 - 0.01 OR st_ymin(g) <= y0 + 0.01 OR st_ymax(g) >= y1 - 0.01
  GROUP BY window_name
), parts AS (
  SELECT window_name, st_makevalid(p) AS g FROM u LATERAL VIEW explode(st_dump(g)) e AS p
), opened AS (
  SELECT window_name, st_buffer(st_buffer(g, -{OPEN_M:g}), {OPEN_M:g}) AS g FROM parts
), kept AS (
  SELECT window_name, q AS g FROM opened LATERAL VIEW explode(st_dump(g)) e AS q
  WHERE st_area(q) >= {MIN_ACRES * ACRE_M2:.1f}
), numbered AS (
  SELECT window_name, g, concat('chg_', window_name, '_', lpad(CAST(row_number() OVER (
    PARTITION BY window_name ORDER BY st_y(st_centroid(g)) DESC, st_x(st_centroid(g))) AS STRING), 4, '0')) AS id
  FROM kept
), w AS (
  SELECT well_id, st_transform(geom, {UTM_SRID}) AS g FROM {wells}
  WHERE st_intersects(geom, (SELECT st_buffer(st_transform(st_envelope_agg(g), 4326), 0.06) FROM kept))
), near AS (
  SELECT n.id, min(st_distance(n.g, w.g)) AS d FROM numbered n JOIN w ON st_dwithin(n.g, w.g, {WELL_SEARCH_M:g}) GROUP BY n.id
), y AS (
  SELECT * FROM VALUES {years} AS v(window_name, first_year, last_year)
)
SELECT n.id, st_transform(n.g, 4326) AS geometry, round(st_area(n.g) / {ACRE_M2}, 3) AS acres,
       y.first_year, y.last_year, round(near.d, 1) AS nearest_well_m, coalesce(near.d <= {WELL_M:g}, false) AS has_well_100m,
       st_area(n.g) / {ACRE_M2} BETWEEN {lo:g} AND {hi:g} AS is_pad, n.window_name,
       st_astext(n.g) AS wkt_utm
FROM numbered n JOIN y ON y.window_name = n.window_name
LEFT JOIN near ON near.id = n.id"""


def pipeline_distance_sql(polygons, pipelines):
    """`SELECT id, nearest_pipeline_m`: for each polygon of `polygons` (a table with `id` and `geometry`, GEOMETRY(4326)) the exact metres
    from its centroid (taken in lon/lat) to the nearest line of `pipelines` (a table with a `geom` column, GEOMETRY(4326)), measured
    in EPSG:5070 against every line. It reads the polygons as a table, so the dissolve that made them is not made again, and it is
    made once here: a question that ranks or filters the patches by distance to a pipeline reads a column and measures nothing."""
    return f"""SELECT p.id, round(min(st_distance(p.c, l.g)), 1) AS nearest_pipeline_m
FROM (SELECT id, st_transform(st_centroid(geometry), {PIPELINE_SRID}) AS c FROM {polygons}) p
CROSS JOIN (SELECT st_transform(geom, {PIPELINE_SRID}) AS g FROM {pipelines} WHERE geom IS NOT NULL) l
GROUP BY p.id"""


PRODUCT_CALL = (
    f"st_union_agg(st_geomfromwkb(geom_wkb, {UTM_SRID})) -> st_dump -> st_makevalid -> st_buffer(st_buffer(g, -{OPEN_M:g}), {OPEN_M:g}) -> st_dump "
    f"-> st_area >= {MIN_ACRES:g} acre; nearest well: min(st_distance(g, st_transform(wells.geom, {UTM_SRID}))) where st_dwithin(.., {WELL_SEARCH_M:g}); "
    f"nearest pipeline: min(st_distance(st_transform(st_centroid(geometry), {PIPELINE_SRID}), st_transform(silver_pipelines.geom, {PIPELINE_SRID}))); "
    f"is_pad: st_area between {PAD_ACRES[0]:g} and {PAD_ACRES[1]:g} acres; geometry: st_transform(g, 4326)"
)
SUMMARY_CALL = (
    f"per lease: sum(st_area(st_intersection(st_transform(geometry, {UTM_SRID}), st_transform(lease, {UTM_SRID})))) / acre, "
    f"count_if(is_pad AND st_contains(lease, st_centroid(polygon))), and of those count_if(NOT has_well_100m)"
)

Lease = namedtuple("Lease", "aoi_name wkt window")


def summary_sql(polygons, out, leases, windows, covered=None):
    """`CREATE OR REPLACE TABLE <out>`: per lease, the new disturbed acres inside it, the new pads (centroid inside, `is_pad`)
    and those of them with no well within `WELL_M`. A lease whose window has no imagery has a row of zeros and a note; a lease that
    both flights cover only in part (`covered`: `{window: share}`) says how much, since change is found only there."""
    rows = []
    covered = covered or {}
    for lease in leases:
        years = windows.get(lease.window)
        since, to = years if years else ("NULL", "NULL")
        share = covered.get(lease.window)
        note = "" if years else "no NAIP of two vintages covers this lease"
        if years and share is not None and share < 0.99:
            note = f"both flights cover {share:.0%} of this lease; change is found only there"
        rows.append(f"('{lease.aoi_name}', '{lease.wkt}', '{lease.window}', {since}, {to}, '{note}')")
    return f"""CREATE OR REPLACE TABLE {out} AS
WITH a AS (
  SELECT aoi_name, window_name, since_year, to_year, note, st_transform(st_geomfromtext(wkt, 4326), {UTM_SRID}) AS g
  FROM VALUES {", ".join(rows)} AS v(aoi_name, wkt, window_name, since_year, to_year, note)
), p AS (
  SELECT st_transform(geometry, {UTM_SRID}) AS g, is_pad, has_well_100m, window_name FROM {polygons}
)
SELECT a.aoi_name, CAST(a.since_year AS INT) AS since_year, CAST(a.to_year AS INT) AS to_year,
       round(coalesce(sum(st_area(st_intersection(p.g, a.g))), 0) / {ACRE_M2}, 2) AS disturbed_acres_new,
       count_if(p.is_pad AND st_contains(a.g, st_centroid(p.g))) AS new_pads,
       count_if(p.is_pad AND st_contains(a.g, st_centroid(p.g)) AND NOT p.has_well_100m) AS pads_without_well_100m,
       nullif(a.note, '') AS note
FROM a LEFT JOIN p ON p.window_name = a.window_name AND st_intersects(p.g, a.g)
GROUP BY a.aoi_name, a.since_year, a.to_year, a.note"""


def pipeline_recount_sql(polygons, pipelines):
    """One row that says whether `nearest_pipeline_m` of `polygons` is the exact nearest, by another form than the column's own (a minimum
    over every pair): `st_dwithin` of the centroid against every line, once at the distance plus a metre (some line must be within it)
    and once at the distance less a metre (none may be). `missing` counts the patches with no value, `unreached` those with no line
    within their distance, `closer` those with a line nearer than their distance, all of `patches`."""
    return f"""WITH p AS (
  SELECT id, nearest_pipeline_m AS d, st_transform(st_centroid(geometry), {PIPELINE_SRID}) AS c FROM {polygons}
), l AS (
  SELECT st_transform(geom, {PIPELINE_SRID}) AS g FROM {pipelines} WHERE geom IS NOT NULL
), hit AS (
  SELECT p.id, p.d, count_if(st_dwithin(p.c, l.g, p.d + 1)) AS within, count_if(p.d > 1 AND st_dwithin(p.c, l.g, p.d - 1)) AS closer
  FROM p CROSS JOIN l GROUP BY p.id, p.d
)
SELECT count(*) AS patches, count_if(d IS NULL) AS missing, count_if(d IS NOT NULL AND within = 0) AS unreached, count_if(closer > 0) AS closer FROM hit"""


def pipeline_recount_verdict(row):
    """The failures of `pipeline_recount_sql`'s row (a dict): every patch has a distance, some line is within it, no line is nearer."""
    out = []
    if int(row["patches"]) == 0:
        out.append("no change polygons to check the distance to a pipeline of")
    for k, what in (("missing", "has no nearest_pipeline_m"), ("unreached", "has no pipeline within its nearest_pipeline_m"), ("closer", "has a pipeline nearer than its nearest_pipeline_m")):
        if int(row[k]):
            out.append(f"{int(row[k])} of {int(row['patches'])} patches {what}")
    return out


RECOUNT_SRID = 32613  # UTM zone 13N on WGS 84: another CRS than the summary's NAD 83 one, for the well test


def recount_sql(polygons, wells, leases):
    """The summary again, from the geometry alone: the acres in an equal-area CRS (EPSG:5070) of the lon/lat intersection, a pad by
    its area in EPSG:5070 (not the `acres` or `is_pad` column), the centroid test in lon/lat, and "no well within 100 m" by
    `st_dwithin` in EPSG:32613 (WGS 84, not the summary's NAD 83 grid) against the wells (not `nearest_well_m`). `borderline` counts the polygons that the two forms may decide
    differently honestly: a pad of 1 or 5 acres within 1%, a well at 100 m within 2 m. The check allows that many differences."""
    lo, hi = PAD_ACRES
    vals = ", ".join(f"('{x.aoi_name}', '{x.wkt}')" for x in leases)
    return f"""WITH a AS (SELECT aoi_name, st_geomfromtext(wkt, 4326) AS g FROM VALUES {vals} AS v(aoi_name, wkt)),
p0 AS (
  SELECT p.id, p.geometry, st_area(st_transform(p.geometry, 5070)) / {ACRE_M2} AS acres_5070, p.nearest_well_m,
         st_transform(p.geometry, {RECOUNT_SRID}) AS g2
  FROM {polygons} p
),
p AS (SELECT *, st_xmin(g2) AS x0, st_xmax(g2) AS x1, st_ymin(g2) AS y0, st_ymax(g2) AS y1 FROM p0),
w AS (
  SELECT g2, st_x(g2) AS x, st_y(g2) AS y FROM (SELECT st_transform(geom, {RECOUNT_SRID}) AS g2 FROM {wells}
  WHERE st_intersects(geom, (SELECT st_buffer(st_envelope_agg(geometry), 0.01) FROM {polygons})))
),
-- the box test first (numbers, a range join), then st_dwithin on the few wells it leaves
near AS (
  SELECT p.id, count(w.g2) > 0 AS has_well FROM p LEFT JOIN w
    ON w.x BETWEEN p.x0 - {WELL_M:g} AND p.x1 + {WELL_M:g} AND w.y BETWEEN p.y0 - {WELL_M:g} AND p.y1 + {WELL_M:g} AND st_dwithin(w.g2, p.g2, {WELL_M:g})
  GROUP BY p.id
)
SELECT a.aoi_name,
       coalesce(sum(st_area(st_transform(st_intersection(p.geometry, a.g), 5070))), 0) / {ACRE_M2} AS acres,
       count_if(p.acres_5070 BETWEEN {lo:g} AND {hi:g} AND st_contains(a.g, st_centroid(p.geometry))) AS pads,
       count_if(p.acres_5070 BETWEEN {lo:g} AND {hi:g} AND st_contains(a.g, st_centroid(p.geometry)) AND NOT near.has_well) AS no_well,
       count_if(st_contains(a.g, st_centroid(p.geometry)) AND (abs(p.acres_5070 - {lo:g}) < {lo * 0.01:g} OR abs(p.acres_5070 - {hi:g}) < {hi * 0.01:g}
                OR abs(coalesce(p.nearest_well_m, 0) - {WELL_M:g}) < 2)) AS borderline
FROM a LEFT JOIN p ON st_intersects(p.geometry, a.g) LEFT JOIN near ON near.id = p.id
GROUP BY a.aoi_name"""


def recount_verdict(summary, again):
    """The failures of the recount against the summary of one lease: `summary` and `again` are dicts of its two rows. Acres agree
    to 1% (or 0.05 acre); pads and pads without a well differ by no more than the borderline polygons."""
    out = []
    s_acres, a_acres = float(summary["disturbed_acres_new"]), float(again["acres"])
    if abs(a_acres - s_acres) > max(0.01 * s_acres, 0.05):
        out.append(f"acres {s_acres} against {a_acres:.2f}")
    slack = int(again["borderline"])
    for k_s, k_a in (("new_pads", "pads"), ("pads_without_well_100m", "no_well")):
        if abs(int(summary[k_s]) - int(again[k_a])) > slack:
            out.append(f"{k_s} {summary[k_s]} against {again[k_a]} (borderline {slack})")
    return out


# --- the spot check ------------------------------------------------------------------------------------------------------------


def block_mean(a, f=BLOCK, how="mean"):
    """`a` (2-D) in `f` by `f` blocks: the mean (NaN ignored) or the max of each."""
    import numpy as np

    h, w = (a.shape[0] // f) * f, (a.shape[1] // f) * f
    b = a[:h, :w].reshape(h // f, f, w // f, f)
    return np.nanmax(b, axis=(1, 3)) if how == "max" else np.nanmean(b, axis=(1, 3))


def read_vintage(files, wkt_utm, res, pad_m=10.0):
    """The bands of `files` (one vintage, any number of files) over the box of a polygon plus `pad_m`, on a `res` grid in
    EPSG:26913 anchored at the box: `(array of 4 bands as float, transform)`. rasterio, independent of the pipeline."""
    import numpy as np
    import rasterio
    from rasterio.transform import from_origin
    from rasterio.warp import Resampling, reproject
    from shapely import wkt as shp_wkt

    x0, y0, x1, y1 = shp_wkt.loads(wkt_utm).bounds
    x0, y1 = math.floor((x0 - pad_m) / res) * res, math.ceil((y1 + pad_m) / res) * res
    w, h = int(math.ceil((x1 + pad_m - x0) / res)), int(math.ceil((y1 - (y0 - pad_m)) / res))
    tf = from_origin(x0, y1, res, res)
    out = np.zeros((4, h, w), "float32")
    for f in files:
        with rasterio.open(f) as s:
            tmp = np.zeros((4, h, w), "float32")
            reproject(rasterio.band(s, [1, 2, 3, 4]), tmp, dst_transform=tf, dst_crs=UTM, src_nodata=0, dst_nodata=0, resampling=Resampling.nearest)
            fresh = (tmp.max(axis=0) > 0) & (out.max(axis=0) == 0)
            out[:, fresh] = tmp[:, fresh]
    return out, tf


def spot_check(polygon_wkt_utm, new_files, old_files, new_res, cal):
    """What the two vintages hold under one polygon, read with rasterio and numpy: the share of its blocks that the rule
    (`changed_oracle`) flags, the mean brightness of each vintage, and the mean NDVI drop (older less newer, less the shift), over
    the pixels valid in both flights. A polygon with no such pixel has `blocks` 0 and NaN values: `spot_verdict` fails it."""
    import numpy as np
    from rasterio.features import geometry_mask
    from shapely import wkt as shp_wkt

    new, tf = read_vintage(new_files, polygon_wkt_utm, new_res)
    old, _ = read_vintage(old_files, polygon_wkt_utm, new_res)

    def ndvi(a):
        r, n = a[0], a[3]
        s = r + n
        return np.where(s > 0, (n - r) / np.where(s > 0, s, 1), np.nan)

    valid = (new.max(axis=0) > 0) & (old.max(axis=0) > 0)
    nn, no = np.where(valid, ndvi(new), np.nan), np.where(valid, ndvi(old), np.nan)
    bn, bo = np.where(valid, new[:3].mean(axis=0), np.nan), np.where(valid, old[:3].mean(axis=0), np.nan)
    with np.errstate(invalid="ignore"), __import__("warnings").catch_warnings():
        __import__("warnings").simplefilter("ignore")
        flags = changed_oracle(block_mean(bn), block_mean(nn, how="max"), block_mean(bo), block_mean(no, how="max"), cal)
        inside_px = geometry_mask([shp_wkt.loads(polygon_wkt_utm)], out_shape=bn.shape, transform=tf, invert=True) & valid
        inside_blocks = block_mean(inside_px.astype("float32")) >= 0.5
        drop = (no - nn) - cal.ndvi_shift
        n = int(inside_blocks.sum())
        return {
            "flagged_share": float(flags[inside_blocks].mean()) if n else float("nan"),
            "bright_new": float(np.nanmean(bn[inside_px])) if inside_px.any() else float("nan"),
            "bright_old": float(np.nanmean(bo[inside_px])) if inside_px.any() else float("nan"),
            "ndvi_drop": float(np.nanmean(drop[inside_px])) if inside_px.any() else float("nan"),
            "blocks": n,
        }


def spot_verdict(s, ndvi_drop, cal):
    """The failures of one polygon's spot check (empty when it passes). Every value must be finite and the polygon must have blocks
    valid in both flights, so missing data fails the check. Then: at least 75% of its blocks meet the rule, the newer flight is at
    least its bar less 10, it is brighter now than then (each flight against its own bar), and the NDVI drop agrees with
    GeoBrix's to 0.01."""
    out = []
    vals = [s["flagged_share"], s["bright_new"], s["bright_old"], s["ndvi_drop"], ndvi_drop if ndvi_drop is not None else float("nan")]
    if s["blocks"] <= 0:
        out.append("no block valid in both flights")
    if not all(math.isfinite(v) for v in vals):
        out.append("a value is not finite (no pixel valid in both flights, or no ndvi_drop)")
        return out
    if s["flagged_share"] < 0.75:
        out.append(f"{s['flagged_share']:.0%} of its blocks meet the rule")
    if s["bright_new"] < cal.bright_new_min - 10:
        out.append(f"brightness {s['bright_new']:.0f} now, under the bar {cal.bright_new_min:.0f} less 10")
    # brighter now than then, each flight against its own bar (the flights differ in scale: the escarpment's newer one is darker)
    if s["bright_new"] - cal.bright_new_min <= s["bright_old"] - cal.bright_old_min:
        out.append(f"not brighter now than then: {s['bright_new']:.0f} against the bar {cal.bright_new_min:.0f} now, {s['bright_old']:.0f} against {cal.bright_old_min:.0f} then")
    if abs(s["ndvi_drop"] - ndvi_drop) > 0.01:
        out.append(f"NDVI drop {s['ndvi_drop']:.4f} against {ndvi_drop:.4f}")
    return out
