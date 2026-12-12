"""New ground disturbance between two NAIP vintages: GeoBrix finds it in the pixels, the product cleans it and joins the wells.

Not a pipeline source: the `change` task of the job imports it (`tiles/change_task.py`).

The rule was chosen on the pixels of the hero lease (2012 at 1 m against 2024 at 0.6 m), and is stated here so a rerun gives the
same numbers:

- **One grid.** The older vintage is warped onto the newer's 0.6 m grid (`gbx_rst_align_to`, nearest neighbour: upsampling
  from 1 m, nearest keeps the older pixel values as they were), tile by tile (`gbx_rst_tooverlappingtiles`, 1024 pixels).
- **NDVI and brightness of each vintage**, per pixel: `gbx_rst_ndvi(tile, 1, 4)`, and the mean of red, green and blue
  (`gbx_rst_mapalgebra`).
- **4 by 4 blocks (2.4 m).** A pad is a bare, bright surface; the desert around it is bright soil with dark shrubs. A pixel
  cannot tell them apart, a block can: `gbx_rst_resample_to_res(.., 2.4, 2.4, 'average')` for the brightness and NDVI,
  `'max'` for the NDVI of the greenest pixel (a shrub). 1024 is a multiple of 4, so the blocks of adjacent tiles meet.
- **Changed** where the newer block is a pad and the older block was not (`gbx_rst_mapalgebra`):
  a pad now is a mean brightness of at least `BRIGHT_NEW_MIN` with no pixel greener than `NDVI_NEW_MAX` (no shrub); a pad
  then is a mean brightness of at least `BRIGHT_OLD_MIN` with no pixel greener than `NDVI_OLD_MAX` once the scene offset
  between the vintages (`NDVI_SHIFT`) is taken out. So the NDVI difference (a shrub then, none now) rejects bright ground that
  was bare already, and seasonal greening never counts (it raises NDVI). The older vintage is darker overall (median brightness
  151 against 180), hence its lower bar.
- **Mask and polygons**: `gbx_rst_threshold(.., '>', 0)` keeps the changed blocks, `gbx_rst_polygonize(.., 1, 4)` makes them
  polygons in EPSG:26913.
- **The NDVI drop** of a block is its mean NDVI then minus now, less `NDVI_SHIFT`; its COG gives each polygon its mean
  (`gbx_rst_clip` + `gbx_rst_avg`).

Then the product: the pieces of all tiles are dissolved (`st_union_agg`, `st_dump`), made valid, opened by `OPEN_M` (a negative
then a positive `st_buffer`, which cuts off the roads: they are under 12 m wide, a pad is about 100 m), and kept from
`MIN_ACRES`; a pad is `PAD_ACRES`. Distances to the wells are `st_distance` in UTM zone 13N (EPSG:26913) metres: over the
basin the grid scale is within 0.05% of the ground (945.0 m against 945.1 m by `st_distancespheroid` over a 945 m line).

What the NDVI does here, measured on the hero lease: the pads were built on scrub whose NDVI was already near zero, so the mean
NDVI over a new pad falls only a little (median +0.01 after the offset). The brightness and the shrub test (the greenest pixel of
a block) carry the separation; the NDVI difference is what keeps out ground that greened or was bare before.
"""

import json
import math
import os
from collections import namedtuple

ACRE_M2 = 4046.8564224
UTM = "EPSG:26913"
UTM_SRID = 26913
TILE = 1024  # pixels of the newer grid; a multiple of BLOCK
BLOCK = 4  # pixels of the newer grid in one side of a block
OLD_MARGIN_M = 3.0  # the older window reaches this far past the tile, so the warp has a pixel on every side

# The rule (see the module docstring). Brightness is the mean of red, green and blue (0-255); NDVI is (nir - red) / (nir + red).
BRIGHT_NEW_MIN = 200.0
NDVI_NEW_MAX = 0.03
BRIGHT_OLD_MIN = 185.0
NDVI_OLD_MAX = 0.03
# The median NDVI over the hero lease: 2012 -0.0532, 2024 -0.0086. Older minus newer: the offset of the older sensor and season.
NDVI_SHIFT = -0.0446

OPEN_M = 6.0  # the opening radius in metres: a road under 2 * OPEN_M wide is cut off
MIN_ACRES = 0.5  # smaller pieces are slivers
PAD_ACRES = (1.0, 5.0)  # a well pad is roughly 1 to 5 acres; larger polygons are joined pads or facilities
WELL_M = 100.0  # a pad with no well within this many metres has no well record
WELL_SEARCH_M = 5000.0  # the nearest well is looked for this far; beyond it nearest_well_m is NULL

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


def changed_expr():
    """1 where the newer block is a pad and the older was not, else 0. Inputs, in order: the newer block brightness, the newer
    block's greenest NDVI, the older block brightness, the older block's greenest NDVI."""
    now = f"(A >= {BRIGHT_NEW_MIN:g}) * (B < {NDVI_NEW_MAX:g})"
    then = f"(C >= {BRIGHT_OLD_MIN:g}) * ((D - ({NDVI_SHIFT:g})) < {NDVI_OLD_MAX:g})"
    return _envelope(f"{now} * (1 - {then})", {})


def drop_expr():
    """The NDVI drop of a block: the older block NDVI minus the newer one, less the scene offset. Inputs: older, newer."""
    return _envelope(f"(A - B) - ({NDVI_SHIFT:g})", {})


def changed_oracle(bright_new, ndvi_new_max, bright_old, ndvi_old_max):
    """numpy form of `changed_expr`, for the tests and the check (never the pipeline)."""
    now = (bright_new >= BRIGHT_NEW_MIN) & (ndvi_new_max < NDVI_NEW_MAX)
    then = (bright_old >= BRIGHT_OLD_MIN) & ((ndvi_old_max - NDVI_SHIFT) < NDVI_OLD_MAX)
    return now & ~then


# The GeoBrix calls, as the app's drawer shows them (the Python of the task is these, column for column).
GEOBRIX_CALLS = {
    "align": "gbx_rst_align_to(old_window, new_tile)",
    "ndvi": "gbx_rst_ndvi(tile, 1, 4)",
    "brightness": f"gbx_rst_mapalgebra(array(tile), '{brightness_expr()}')",
    "blocks": "gbx_rst_resample_to_res(x, 2.4, 2.4, 'average') / gbx_rst_resample_to_res(ndvi, 2.4, 2.4, 'max')",
    "changed": f"gbx_rst_mapalgebra(array(bright_new, ndvi_new_max, bright_old, ndvi_old_max), '{changed_expr()}')",
    "mask": "gbx_rst_threshold(changed, '>', 0)",
    "polygons": "SELECT p.geom_wkb FROM blocks, LATERAL gbx_rst_polygonize(mask, 1, 4) p",
    "ndvi_drop": "gbx_rst_avg(gbx_rst_clip(gbx_rst_fromfile(drop_cog, NULL, polygon_wkt, 'EPSG:26913'), polygon_wkt, false, 'EPSG:26913'))[0]",
}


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


def same_grid_files(files, keep_box, crs=UTM):
    """The files that meet `keep_box`, of the pixel size most of them share (a VRT mosaic needs one pixel size)."""
    import rasterio
    from rasterio.warp import transform_bounds

    meets = {}
    for f in files:
        with rasterio.open(f) as s:
            b = transform_bounds(s.crs, crs, *s.bounds)
            if intersect(b, keep_box):
                meets.setdefault(round(abs(s.res[0]), 3), []).append(f)
    if not meets:
        raise RuntimeError("no newer NAIP file meets the window. Fix: run the land task for naip and naip_change.")
    return sorted(max(meets.values(), key=len))


# --- the GeoBrix pixel work -------------------------------------------------------------------------------------------------

TILE_FIELDS = ("cellid", "raster", "path", "path_mode", "window", "clip_polygon", "clip_crs", "crs", "metadata")


def block_frame(spark, new_vrt, old_vrt, box, partitions=64):
    """One row per tile of the newer mosaic that meets `box` (EPSG:26913): `r`, `c` (pixel offsets), the tile's edges `x0`, `x1`,
    `y0`, `y1` (metres), `changed` (1/0 per block),
    `mask` (the changed blocks, NoData elsewhere) and `drop` (the NDVI drop per block), all at 2.4 m, all by GeoBrix."""
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as F

    g = grid_of(new_vrt)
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
    d = d.withColumn("old", rx.rst_align_to(rx.rst_fromfile(F.lit(old_vrt), None, old_wkt, UTM), F.col("new")))
    res = float(g.res * BLOCK)

    def block(col, how):
        return rx.rst_resample_to_res(col, res, res, how)

    bright = F.lit(brightness_expr())
    edges = ["r", "c", "x0", "x1", "y0", "y1"]
    d = d.select(
        *edges,
        block(rx.rst_mapalgebra(F.array("new"), bright), "average").alias("bright_new"),
        block(rx.rst_mapalgebra(F.array("old"), bright), "average").alias("bright_old"),
        block(rx.rst_ndvi(F.col("new"), 1, 4), "max").alias("ndvi_new_max"),
        block(rx.rst_ndvi(F.col("old"), 1, 4), "max").alias("ndvi_old_max"),
        block(rx.rst_ndvi(F.col("new"), 1, 4), "average").alias("ndvi_new"),
        block(rx.rst_ndvi(F.col("old"), 1, 4), "average").alias("ndvi_old"),
    )
    d = d.select(
        *edges,
        rx.rst_mapalgebra(F.array("bright_new", "ndvi_new_max", "bright_old", "ndvi_old_max"), F.lit(changed_expr())).alias("changed"),
        rx.rst_mapalgebra(F.array("ndvi_old", "ndvi_new"), F.lit(drop_expr())).alias("drop"),
    )
    return d.withColumn("mask", rx.rst_threshold(F.col("changed"), ">", 0.0))


def pieces_frame(blocks):
    """`(r, c, x0, x1, y0, y1, geom_wkb)`: the polygons of the changed blocks of each tile (`gbx_rst_polygonize`), WKB in
    EPSG:26913, with the edges of their tile."""
    from databricks.labs.gbx.rasterx import functions as rx

    cols = ["r", "c", "x0", "x1", "y0", "y1"]
    return rx.rst_polygonize(blocks.select(*cols, "mask"), "mask", 1, 4).select(*cols, "geom_wkb")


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


Lease = namedtuple("Lease", "aoi_name wkt window")


def summary_sql(polygons, out, leases, windows):
    """`CREATE OR REPLACE TABLE <out>`: per lease, the new disturbed acres inside it, the new pads (centroid inside, `is_pad`)
    and those of them with no well within `WELL_M`. A lease whose window has no imagery has a row of zeros and a note."""
    rows = []
    for lease in leases:
        years = windows.get(lease.window)
        since, to = years if years else ("NULL", "NULL")
        note = "" if years else "no NAIP of two vintages covers this lease"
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


def recount_sql(polygons, leases):
    """The summary again, another way: the acres in an equal-area CRS (EPSG:5070), a pad by its `acres` column, the centroid
    test in lon/lat. A check of `summary_sql`: it agrees to 1% in acres and exactly in counts, or the summary is wrong."""
    lo, hi = PAD_ACRES
    vals = ", ".join(f"('{x.aoi_name}', '{x.wkt}')" for x in leases)
    return f"""WITH a AS (SELECT aoi_name, st_geomfromtext(wkt, 4326) AS g FROM VALUES {vals} AS v(aoi_name, wkt))
SELECT a.aoi_name,
       coalesce(sum(st_area(st_transform(st_intersection(p.geometry, a.g), 5070))), 0) / {ACRE_M2} AS acres,
       count_if(p.acres BETWEEN {lo:g} AND {hi:g} AND st_contains(a.g, st_centroid(p.geometry))) AS pads,
       count_if(p.acres BETWEEN {lo:g} AND {hi:g} AND st_contains(a.g, st_centroid(p.geometry)) AND (p.nearest_well_m IS NULL OR p.nearest_well_m > {WELL_M:g})) AS no_well
FROM a LEFT JOIN {polygons} p ON st_intersects(p.geometry, a.g)
GROUP BY a.aoi_name"""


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


def spot_check(polygon_wkt_utm, new_files, old_files, new_res):
    """What the two vintages hold under one polygon, read with rasterio and numpy: the share of its blocks that the rule
    (`changed_oracle`) flags, the mean brightness of each vintage, and the mean NDVI drop (older less newer, less the shift)."""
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
    flags = changed_oracle(block_mean(bn), block_mean(nn, how="max"), block_mean(bo), block_mean(no, how="max"))
    inside_px = geometry_mask([shp_wkt.loads(polygon_wkt_utm)], out_shape=bn.shape, transform=tf, invert=True)
    inside_blocks = block_mean(inside_px.astype("float32")) >= 0.5
    drop = (no - nn) - NDVI_SHIFT
    return {
        "flagged_share": float(flags[inside_blocks].mean()),
        "bright_new": float(np.nanmean(bn[inside_px])),
        "bright_old": float(np.nanmean(bo[inside_px])),
        "ndvi_drop": float(np.nanmean(drop[inside_px])),
        "blocks": int(inside_blocks.sum()),
    }
