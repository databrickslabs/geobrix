"""New ground disturbance over AOI-S (Loving and Ward), 2012 to 2024: the `scale_change_p<k>` and `scale_change_polygons` tasks of
the strata_lf_scale job. The same GeoBrix chain as the `change` task (`transformations/change.py`), sharded so it runs over the counties.

The grid: the 2024 mosaic of the scale tier (`cogs/scale/naip_2024.vrt`, `mint_vrt` of every 2024 file over AOI-S) cut every 1024
pixels, as `change.block_frame` cuts it. A **shard** is 16 by 16 of those tiles (9.8 km at 0.6 m: the size of the change task's pad
window); the shards that meet the AOI-S counties are kept. A **part** is a run of consecutive shards (row by row), so each part is
one task of about the same size.

Steps (`--step`):

1. `derive`    part k of n: the 2.4 m blocks of the part's tiles (`change.block_frame`, 2012 warped onto the 2024 grid); then for each
               shard its own thresholds (`change.calibrate_lease`: the NDVI shift and the stable bare ground's brightness at
               `BRIGHT_QUANTILE`, on the older flight, and the same rank on the newer one: the flights differ over the counties, so each
               shard takes its own, as the change task does when the flights differ), the rule and the polygons of the changed blocks,
               in `scale_change_pieces` (the rows of part k are replaced) and `scale_change_calibration`.
2. `polygons`  the product, over every part: the pieces dissolved within each shard, the parts that reach a shard's edge dissolved
               again across shards (the seam), made valid, opened by `OPEN_M`, kept from `MIN_ACRES`, the nearest well of
               `silver_scale_wells` (the pipeline); `scale_change_polygons`, and `scale_change_summary` (acres and new pads inside AOI-S, the bytes read, the
               minutes the parts took); then the polygons as the MVT tileset `change_aoi_s` (z10-16) and its PMTiles archive.

    python tiles/scale_change.py --step derive --part 2 --parts 12 --scale core --catalog <c> --schema <s> --volume <v>
"""

import argparse
import math
import os
import sys
import time
from pathlib import Path


def _add_bundle_dirs():
    here = globals().get("__file__")
    spots = [Path(here).resolve().parent.parent] if here else []
    for p in [*sys.path, os.getcwd()]:
        if p:
            spots += [Path(p), Path(p).parent]
    for spot in spots:
        if (spot / "tiles" / "_change.py").is_file():
            for d in (spot, spot / "transformations"):
                if str(d) not in sys.path:
                    sys.path.insert(0, str(d))
            return
    raise ImportError("tiles/_change.py not found. Fix: deploy the bundle with its sync paths.")


_add_bundle_dirs()
import _config  # noqa: E402
import change as C  # noqa: E402

STEPS = ("derive", "polygons")
SCALES = ("hero", "core", "core_all")
SHARD_TILES = 16  # tiles of the newer grid on a side of a shard
OLD_YEAR, NEW_YEAR = 2012, 2024
PIECES, CALIBRATION, POLYGONS, SUMMARY = "scale_change_pieces", "scale_change_calibration", "scale_change_polygons", "scale_change_summary"
CALIBRATION_DDL = (
    "part INT, shard STRING, ndvi_shift DOUBLE, bright_old_min DOUBLE, bright_new_min DOUBLE, rank DOUBLE, stable_blocks BIGINT, "
    "valid_blocks BIGINT, tiles BIGINT, seconds DOUBLE, part_seconds DOUBLE, note STRING"
)
GBX_FUNCTIONS = [
    "gbx_rst_fromfile", "gbx_rst_tooverlappingtiles", "gbx_rst_align_to", "gbx_rst_initnodata", "gbx_rst_ndvi", "gbx_rst_mapalgebra",
    "gbx_rst_resample_to_res", "gbx_rst_histogram", "gbx_rst_threshold", "gbx_rst_polygonize", "gbx_st_asmvt_pyramid",
]  # fmt: skip


def say(msg):
    print(msg, flush=True)


# --- the shards ---------------------------------------------------------------------------------------------------------------


def shards(grid, aoi_utm, tile=C.TILE, n=SHARD_TILES):
    """`[(shard, (c0, c1, r0, r1), box)]` of the grid's shards that meet `aoi_utm` (a shapely geometry in EPSG:26913), row by row.

    A shard holds the tiles whose column offset is in `[c0, c1)` and row offset in `[r0, r1)` (pixels, multiples of `tile`); its
    `box` is `(x0, y0, x1, y1)` in metres, cut to the grid's own extent."""
    from shapely.geometry import box as shp_box

    span = tile * n
    out = []
    for sr in range(math.ceil(grid.height / span)):
        for sc in range(math.ceil(grid.width / span)):
            c0, r0 = sc * span, sr * span
            c1, r1 = min(grid.width, c0 + span), min(grid.height, r0 + span)
            b = (grid.x0 + c0 * grid.res, grid.y0 - r1 * grid.res, grid.x0 + c1 * grid.res, grid.y0 - r0 * grid.res)
            if aoi_utm.intersects(shp_box(*b)):
                out.append((f"s{sr:03d}_{sc:03d}", (c0, c1, r0, r1), b))
    return out


def part_shards(all_shards, part, parts):
    """The shards of part `part` (from 1) of `parts`: consecutive runs of `all_shards`, as equal in count as can be."""
    if not 1 <= part <= parts:
        raise SystemExit(f"part {part} of {parts} does not exist. Fix: use --part 1 to {parts}.")
    k, rem = divmod(len(all_shards), parts)
    start = (part - 1) * k + min(part - 1, rem)
    return all_shards[start : start + k + (1 if part <= rem else 0)]


def part_box(mine):
    """The box of a run of shards: the extent of their boxes (block_frame cuts the tiles that meet it; the task keeps the shards' own)."""
    return (min(b[0] for _, _, b in mine), min(b[1] for _, _, b in mine), max(b[2] for _, _, b in mine), max(b[3] for _, _, b in mine))


def shard_of(c, r, tile=C.TILE, n=SHARD_TILES):
    """The shard of a tile at pixel offsets (c, r)."""
    span = tile * n
    return f"s{r // span:03d}_{c // span:03d}"


def tiles_meeting(grid, mine, aoi_utm, tile=C.TILE, margin_m=100.0):
    """The keys `r * KEY + c` of the tiles of the shards `mine` that meet `aoi_utm` (with a margin): a shard on the counties' edge is
    partly outside them, and its tiles there are not read."""
    from shapely.geometry import box as shp_box
    from shapely.prepared import prep

    near = prep(aoi_utm.buffer(margin_m))
    keys = []
    for _, (c0, c1, r0, r1), _ in mine:
        for r in range(r0, r1, tile):
            for c in range(c0, c1, tile):
                b = shp_box(grid.x0 + c * grid.res, grid.y0 - min(r + tile, grid.height) * grid.res, grid.x0 + min(c + tile, grid.width) * grid.res, grid.y0 - r * grid.res)
                if near.intersects(b):
                    keys.append(r * KEY + c)
    return keys


KEY = 10_000_000  # r * KEY + c is a tile's key: a mosaic is under 10 million pixels wide


def own_bars(ho, hn, q=None):
    """`(older bar, newer bar, rank)` of a shard from its stable bare ground: quantile `q` of the older flight, and the newer flight at the same rank."""
    n, lo, hi = C.BRIGHT_HIST
    old = C.hist_quantile(ho, lo, hi, C.BRIGHT_QUANTILE if q is None else q)
    new, rank = C.newer_bar(old, ho, hn)
    return old, new, rank


# --- the paths and the AOI ---------------------------------------------------------------------------------------------------


def vrts(c):
    root = f"/Volumes/{c['catalog']}/{c['schema']}/{c['volume']}/cogs/scale"
    return f"{root}/naip_{OLD_YEAR}.vrt", f"{root}/naip_{NEW_YEAR}.vrt"


def aoi_s_utm(spark, c):
    """AOI-S (the counties of `scale_aoi` with `in_aoi_s`) as one shapely geometry in EPSG:26913."""
    import pyproj
    import shapely
    from shapely.ops import transform, unary_union

    rows = spark.table(f"{c['catalog']}.{c['schema']}.scale_aoi").where("in_aoi_s").select("wkt").collect()
    if not rows:
        raise SystemExit("scale_aoi has no AOI-S county. Fix: run the scale_aoi task first.")
    to_utm = pyproj.Transformer.from_crs("EPSG:4326", C.UTM, always_xy=True).transform
    return transform(to_utm, unary_union([shapely.from_wkt(r["wkt"]) for r in rows]))


# --- 1. derive ----------------------------------------------------------------------------------------------------------------


def derive(spark, c, part, parts):
    from pyspark.sql import functions as F

    old_vrt, new_vrt = vrts(c)
    for v in (old_vrt, new_vrt):
        if not os.path.exists(v):
            raise SystemExit(f"{v} is not there. Fix: run the scale_rasters task first.")
    g = C.grid_of(new_vrt)
    every = shards(g, aoi_s_utm(spark, c))
    mine = part_shards(every, part, parts)
    say(f"DERIVE part {part} of {parts}: {len(mine)} of {len(every)} shards ({SHARD_TILES}x{SHARD_TILES} tiles of {C.TILE} px at {g.res:g} m); "
        f"{OLD_YEAR} {old_vrt} onto {NEW_YEAR} {new_vrt}")  # fmt: skip
    if not mine:
        return []
    fq = f"{c['catalog']}.{c['schema']}"
    blocks_table = f"{fq}.scale_change_blocks_p{part}"
    t0 = time.time()
    aoi = aoi_s_utm(spark, c)
    keys = tiles_meeting(g, mine, aoi)
    say(f"DERIVE part {part}: {len(keys)} tiles meet AOI-S")
    shard_col = F.format_string("s%03d_%03d", (F.col("r") / (C.TILE * SHARD_TILES)).cast("int"), (F.col("c") / (C.TILE * SHARD_TILES)).cast("int"))
    # the tiles by their offsets, read as virtual tiles (one row each): cutting the whole mosaic on one task is what timed out
    wins = [(k % KEY, k // KEY) for k in keys]
    # each tile's chain of GeoBrix calls in one Python call (`fused`): the same blocks, one crossing to Python a batch, not one a call
    blocks = C.block_frame(spark, new_vrt, old_vrt, None, partitions=max(64, len(keys) // 4), windows=wins, fused=True).withColumn("shard", shard_col)
    blocks.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(blocks_table)
    n_tiles = spark.table(blocks_table).count()
    say(f"BLOCKS part {part}: {n_tiles} tiles in {time.time() - t0:.0f}s ({(time.time() - t0) / max(n_tiles, 1):.2f} s per tile)")
    if n_tiles == 0 and keys:
        raise RuntimeError(f"part {part}: {len(keys)} tiles meet AOI-S but the mosaic gave none of them. Fix: check the tile keys against the mosaic's offsets.")
    rows, ruled = [], []
    for shard, _, _ in mine:
        t1 = time.time()
        b = spark.table(blocks_table).where(F.col("shard") == shard)
        n = b.count()
        try:
            shift, ho, hn, stable, valid = C.calibrate_lease(b, shard, ["unknown"], ["unknown"])
        except RuntimeError as exc:  # a shard where the flights do not overlap, or with no stable bare ground: nothing to decide
            rows.append((part, shard, None, None, None, None, None, None, n, time.time() - t1, str(exc)[:200]))
            say(f"SHARD {shard}: {n} tiles, skipped: {exc}")
            continue
        old_bar, new_bar, rank = own_bars(ho, hn)
        cal = C.Calibration(shard, shift, old_bar, new_bar, rank, stable, valid, "", "")
        ruled.append(C.pieces_frame(C.rule_frame(b, cal)).withColumn("shard", F.lit(shard)))
        rows.append((part, shard, float(shift), float(old_bar), float(new_bar), float(rank), int(stable), int(valid), n, time.time() - t1, None))
        say(f"SHARD {shard}: {n} tiles, shift {shift:.4f}, a pad is brightness >= {old_bar:.1f} in {OLD_YEAR} and >= {new_bar:.1f} in {NEW_YEAR} (rank {rank:.3f}), "
            f"{stable} of {valid} blocks stable bare ({time.time() - t1:.0f}s)")  # fmt: skip
    if ruled:
        pieces = ruled[0]
        for r in ruled[1:]:
            pieces = pieces.unionByName(r)
        span = C.TILE * SHARD_TILES * g.res
        pieces = pieces.withColumn("part", F.lit(part).cast("int"))
        # the shard's own box, so the polygons step can tell a piece that reaches a shard's edge (it may join the next shard's)
        sr = F.substring("shard", 2, 3).cast("int")
        sc = F.substring("shard", 6, 3).cast("int")
        pieces = (
            pieces.withColumn("sx0", F.lit(g.x0) + sc * span).withColumn("sx1", F.least(F.lit(g.x0) + (sc + 1) * span, F.lit(g.x0 + g.width * g.res)))
            .withColumn("sy1", F.lit(g.y0) - sr * span).withColumn("sy0", F.greatest(F.lit(g.y0) - (sr + 1) * span, F.lit(g.y0 - g.height * g.res)))
        )  # fmt: skip
        t2 = time.time()
        _replace_part(spark, f"{fq}.{PIECES}", part, pieces)
        n = spark.table(f"{fq}.{PIECES}").where(F.col("part") == part).count()
        say(f"PIECES part {part}: {n} polygons of changed blocks ({time.time() - t2:.0f}s)")
    spark.sql(f"DROP TABLE IF EXISTS {blocks_table}")
    took = time.time() - t0
    # each row carries the part's own seconds (blocks, calibration, rule and pieces), so the summary can say how long the parts took
    rows = [(*r[:10], took, r[10]) for r in rows]
    _replace_part(spark, f"{fq}.{CALIBRATION}", part, spark.createDataFrame(rows, CALIBRATION_DDL))
    say(f"DERIVE part {part} of {parts}: done in {took / 60:.1f} min")
    return rows


def _replace_part(spark, table, part, df):
    """Write `df` as the rows of `part` in `table`: the part's old rows go first, so a part run again replaces its own rows only."""
    try:
        spark.sql(f"DELETE FROM {table} WHERE part = {int(part)}")
        df.write.mode("append").saveAsTable(table)
    except Exception as exc:  # noqa: BLE001 - the first part makes the table
        if "TABLE_OR_VIEW_NOT_FOUND" not in str(exc) and "cannot be found" not in str(exc):
            raise
        df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)


# --- 2. polygons ----------------------------------------------------------------------------------------------------------------


def polygons_sql(pieces, wells, out):
    """`CREATE OR REPLACE TABLE <out>`: the change polygons of every shard of `pieces`, with the seams between shards dissolved and the
    nearest well of `wells` (GEOMETRY(4326) with `x`, `y`). The cleaning is the change task's (`change.polygons_sql`)."""
    lo, hi = C.PAD_ACRES
    edge = "(st_xmin(g) <= sx0 + 0.01 OR st_xmax(g) >= sx1 - 0.01 OR st_ymin(g) <= sy0 + 0.01 OR st_ymax(g) >= sy1 - 0.01)"
    return f"""CREATE OR REPLACE TABLE {out} AS
WITH pc AS (
  SELECT shard, sx0, sx1, sy0, sy1, x0, x1, y0, y1, st_geomfromwkb(geom_wkb, {C.UTM_SRID}) AS g FROM {pieces}
), u AS (
  -- within each shard, as the change task does per window: a piece too small to survive the opening that does not reach its tile's edge is left out
  SELECT shard, first(sx0) AS sx0, first(sx1) AS sx1, first(sy0) AS sy0, first(sy1) AS sy1, st_union_agg(g) AS g FROM pc
  WHERE st_area(g) >= {math.pi * C.OPEN_M ** 2:.1f} OR st_xmin(g) <= x0 + 0.01 OR st_xmax(g) >= x1 - 0.01 OR st_ymin(g) <= y0 + 0.01 OR st_ymax(g) >= y1 - 0.01
  GROUP BY shard
), parts AS (
  SELECT shard, sx0, sx1, sy0, sy1, st_makevalid(p) AS g FROM u LATERAL VIEW explode(st_dump(g)) e AS p
), seam AS (
  -- the parts that reach a shard's edge may continue in the next shard: they are dissolved together, across shards
  SELECT st_makevalid(p) AS g FROM (SELECT st_union_agg(g) AS g FROM parts WHERE {edge}) LATERAL VIEW explode(st_dump(g)) e AS p
), whole AS (
  SELECT g FROM parts WHERE NOT {edge}
  UNION ALL SELECT g FROM seam
), opened AS (
  SELECT st_buffer(st_buffer(g, -{C.OPEN_M:g}), {C.OPEN_M:g}) AS g FROM whole
), kept AS (
  SELECT q AS g FROM opened LATERAL VIEW explode(st_dump(g)) e AS q WHERE st_area(q) >= {C.MIN_ACRES * C.ACRE_M2:.1f}
), numbered AS (
  SELECT g, concat('chg_aoi_s_', lpad(CAST(row_number() OVER (ORDER BY st_y(st_centroid(g)) DESC, st_x(st_centroid(g))) AS STRING), 6, '0')) AS id
  FROM kept
), box AS (
  SELECT st_xmin(e) - 0.06 AS x0, st_ymin(e) - 0.06 AS y0, st_xmax(e) + 0.06 AS x1, st_ymax(e) + 0.06 AS y1
  FROM (SELECT st_transform(st_envelope_agg(g), 4326) AS e FROM kept)
), w AS (
  -- the wells near the polygons, keyed by the {C.WELL_SEARCH_M:g} m square they fall in
  SELECT well_id, g, CAST(floor(st_x(g) / {C.WELL_SEARCH_M:g}) AS BIGINT) AS ki, CAST(floor(st_y(g) / {C.WELL_SEARCH_M:g}) AS BIGINT) AS kj
  FROM (SELECT well_id, st_transform(geom, {C.UTM_SRID}) AS g FROM {wells} CROSS JOIN box WHERE x BETWEEN box.x0 AND box.x1 AND y BETWEEN box.y0 AND box.y1)
), nk AS (
  -- each polygon in the square of its centre and the eight around it: a well within the search distance of the centre is in one of them
  SELECT n.id, n.g, CAST(floor(st_x(st_centroid(n.g)) / {C.WELL_SEARCH_M:g}) AS BIGINT) + di AS ki,
         CAST(floor(st_y(st_centroid(n.g)) / {C.WELL_SEARCH_M:g}) AS BIGINT) + dj AS kj
  FROM numbered n LATERAL VIEW explode(array(-1, 0, 1)) a AS di LATERAL VIEW explode(array(-1, 0, 1)) b AS dj
), near AS (
  SELECT nk.id, min(st_distance(nk.g, w.g)) AS d FROM nk JOIN w ON nk.ki = w.ki AND nk.kj = w.kj
  WHERE st_dwithin(nk.g, w.g, {C.WELL_SEARCH_M:g}) GROUP BY nk.id
)
SELECT n.id, st_transform(n.g, 4326) AS geometry, round(st_area(n.g) / {C.ACRE_M2}, 3) AS acres, {OLD_YEAR} AS first_year, {NEW_YEAR} AS last_year,
       round(near.d, 1) AS nearest_well_m, coalesce(near.d <= {C.WELL_M:g}, false) AS has_well_100m,
       st_area(n.g) / {C.ACRE_M2} BETWEEN {lo:g} AND {hi:g} AS is_pad, st_astext(n.g) AS wkt_utm
FROM numbered n LEFT JOIN near ON near.id = n.id"""


def summary_sql(polygons, aoi, out, input_bytes, part_minutes, wall_minutes):
    """`CREATE OR REPLACE TABLE <out>`: one row for AOI-S: acres of new disturbance inside it, new pads (centre inside), those without a
    well within 100 m, and what it was computed from (the bytes of the two vintages' files, the minutes of the parts)."""
    return f"""CREATE OR REPLACE TABLE {out} AS
WITH a AS (
  SELECT st_transform(st_union_agg(geom), {C.UTM_SRID}) AS g FROM {aoi} WHERE in_aoi_s
), p AS (
  SELECT st_transform(geometry, {C.UTM_SRID}) AS g, is_pad, has_well_100m FROM {polygons}
)
SELECT 'aoi_s' AS aoi_name, 'Loving and Ward counties' AS label, {OLD_YEAR} AS since_year, {NEW_YEAR} AS to_year,
       round(coalesce(sum(st_area(st_intersection(p.g, a.g))), 0.0) / {C.ACRE_M2}, 1) AS disturbed_acres_new,
       count(*) AS polygons,
       count_if(p.is_pad AND st_contains(a.g, st_centroid(p.g))) AS new_pads,
       count_if(p.is_pad AND st_contains(a.g, st_centroid(p.g)) AND NOT p.has_well_100m) AS pads_without_well_100m,
       CAST({int(input_bytes)} AS BIGINT) AS input_bytes, CAST({float(part_minutes):.2f} AS DOUBLE) AS machine_minutes,
       CAST({float(wall_minutes):.2f} AS DOUBLE) AS wall_minutes, current_timestamp() AS computed_at
FROM p CROSS JOIN a
WHERE st_intersects(p.g, a.g)"""


def input_bytes(spark, c):
    """The bytes of the 2012 and 2024 NAIP files of the manifest (the files the two mosaics are made of)."""
    row = spark.sql(f"SELECT sum(bytes) AS b FROM {c['catalog']}.{c['schema']}.scale_manifest WHERE source = 'naip' AND year IN ({OLD_YEAR}, {NEW_YEAR})").collect()[0]
    return int(row["b"] or 0)


def part_minutes(spark, c):
    """The minutes the derive parts took, summed (machine) and the longest (wall, when the parts run at once), from the calibration rows."""
    rows = spark.sql(f"SELECT part, max(part_seconds) AS s FROM {c['catalog']}.{c['schema']}.{CALIBRATION} GROUP BY part").collect()
    secs = [float(r["s"] or 0) for r in rows]
    return sum(secs) / 60.0, (max(secs) / 60.0 if secs else 0.0)


def polygons(spark, c, wall_minutes=None):
    fq = f"{c['catalog']}.{c['schema']}"
    t0 = time.time()
    spark.sql(polygons_sql(f"{fq}.{PIECES}", f"{fq}.silver_scale_wells", f"{fq}.{POLYGONS}"))
    n = spark.table(f"{fq}.{POLYGONS}").count()
    say(f"POLYGONS {fq}.{POLYGONS}: {n:,} polygons ({time.time() - t0:.0f}s)")
    machine, longest = part_minutes(spark, c)
    spark.sql(summary_sql(f"{fq}.{POLYGONS}", f"{fq}.scale_aoi", f"{fq}.{SUMMARY}", input_bytes(spark, c), machine, wall_minutes or longest))
    r = spark.table(f"{fq}.{SUMMARY}").collect()[0]
    say(f"SUMMARY {r['disturbed_acres_new']:,.0f} acres newly disturbed across Loving+Ward since {OLD_YEAR}, {r['new_pads']:,} new pads "
        f"({r['pads_without_well_100m']:,} with no well within 100 m), computed from {r['input_bytes'] / 1e9:.1f} GB in {r['wall_minutes']:.0f} min "
        f"({r['machine_minutes']:.0f} task-minutes)")  # fmt: skip
    tiles(spark, c)
    return r


TILESET, TILE_TABLE = "change_aoi_s", "scale_tiles_mvt"


def tiles(spark, c, partitions=32):
    """The change polygons as the MVT tileset `change_aoi_s` (the change task's layer and properties, z10-16, gzip) in `scale_tiles_mvt`,
    and the archive `<volume>/tiles/change_aoi_s.pmtiles`."""
    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_pmtiles
    from tiles import _change as TC
    from tiles import _vector as V

    fq = f"{c['catalog']}.{c['schema']}"
    t0 = time.time()
    rows = V.gzip_tiles(TC.change_tile_rows(spark.table(f"{fq}.{POLYGONS}"), partitions=partitions))
    meta = {"name": TILESET, "description": f"Ground newly disturbed across Loving and Ward counties, {OLD_YEAR} to {NEW_YEAR}",
            "attribution": "USDA Farm Production and Conservation Business Center, NAIP", "vector_layers": TC.change_vector_layers(), "made_by": TC.CHANGE_TILES_CALL}  # fmt: skip
    V.write_tileset(spark, rows, f"{fq}.{TILE_TABLE}", TILESET, metadata=meta, tile_compression=V.TILE_COMPRESSION)
    n = spark.table(f"{fq}.{TILE_TABLE}").where(f"tileset = '{TILESET}'").count()
    folder = f"/Volumes/{c['catalog']}/{c['schema']}/{c['volume']}/tiles"
    os.makedirs(folder, exist_ok=True)
    path = f"{folder}/{TILESET}.pmtiles"
    gbx_tiles_to_pmtiles(spark, f"{fq}.{TILE_TABLE}", path, tileset=TILESET, metadata=meta)
    say(f"TILES {TILESET}: {n:,} MVT tiles z{TC.CHANGE_ZOOMS[0]}-{TC.CHANGE_ZOOMS[1]}, {path} {os.path.getsize(path) / 1e6:.1f} MB ({time.time() - t0:.0f}s)")
    from tiles import _raster as TR

    TR.publish_tiles_view(spark, c["catalog"], c["schema"])  # the view `tiles` reads this table too
    return n


# --- the task -------------------------------------------------------------------------------------------------------------------


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    _config.add_cfg_args(ap)
    ap.add_argument("--step", required=True, choices=STEPS)
    ap.add_argument("--scale", default="hero", help=f"the tier: {', '.join(SCALES)}; hero does nothing")
    ap.add_argument("--part", type=int, default=1)
    ap.add_argument("--parts", type=int, default=1)
    ap.add_argument("--wall-minutes", type=float, default=0.0, help="polygons step: the wall minutes of the derive parts, for the summary")
    return ap.parse_args(argv)


def main(argv=None):
    ns = parse_args(argv)
    if ns.scale not in SCALES:
        raise SystemExit(f"unknown scale {ns.scale!r}. Fix: use one of {', '.join(SCALES)}.")
    if ns.scale == "hero":
        say(f"scale=hero: the scale change adds nothing ({ns.step} part {ns.part} skipped). Fix: set the bundle variable scale to core to run it.")
        return 0
    from databricks.labs.gbx import register
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    register(spark, only=GBX_FUNCTIONS)
    c = _config.cfg_from_args(ns)
    if ns.step == "derive":
        derive(spark, c, ns.part, ns.parts)
    else:
        polygons(spark, c, ns.wall_minutes or None)
    return 0


if __name__ == "__main__":
    _rc = main()
    if _rc:
        sys.exit(_rc)
