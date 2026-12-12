"""Strata's terrain for the 3D map: the `terrain_tiles` task of the strata_lf job. It runs after `raster_tiles` (it reads the DEM COG).

Steps (`--steps`, default all):

1. `terrain`   (`terrain_check` runs its checks alone) terrain-RGB tiles of the 10 m DEM (`gbx_rst_terrainpyramid`): z8-11 over the basin and z12-14 over each preset lease and
               10 km around it, in the tile table `tiles_terrain` (tileset `terrain`, `encoding="terrain-rgb"`) and the PMTiles archive
               `<volume>/tiles/terrain.pmtiles`. The step fails unless the tile counts match the DEM's outline and a sample of tiles,
               decoded with `gbx_rst_terraindecode`, gives the DEM's heights.

    python tiles/terrain_task.py --catalog <catalog> --schema <schema> --volume <volume> --steps <one or more of the steps, comma separated>
"""

import argparse
import os
import random
import sys
import time
from pathlib import Path


def _add_bundle_dirs():
    """Put the bundle folder and its `transformations` folder on sys.path (a job task may have no `__file__`)."""
    here = globals().get("__file__")
    spots = [Path(here).resolve().parent.parent] if here else []
    for p in [*sys.path, os.getcwd()]:
        if p:
            spots += [Path(p), Path(p).parent]
    for spot in spots:
        if (spot / "tiles" / "_terrain.py").is_file():
            for d in (spot, spot / "transformations"):
                if str(d) not in sys.path:
                    sys.path.insert(0, str(d))
            return
    raise ImportError("tiles/_terrain.py not found. Fix: deploy the bundle with its sync paths.")


_add_bundle_dirs()
import _config  # noqa: E402
import raster as R  # noqa: E402
from _bronze import fq  # noqa: E402
from land.sources import ESCARPMENT_AOI_WKT, HERO_AOI_WKT  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from tiles import _raster as T  # noqa: E402
from tiles import _terrain as X  # noqa: E402

STEPS = ("terrain", "terrain_check")
AOI_WKTS = {"hero": HERO_AOI_WKT, "escarpment": ESCARPMENT_AOI_WKT}
REGISTER = [
    "gbx_rst_fromfile", "gbx_rst_terrainpyramid", "gbx_rst_terraindecode", "gbx_rst_sample", "gbx_rst_stats_partial", "gbx_rst_viewshed",
    "gbx_rst_color_relief", "gbx_rst_xyzpyramid", "gbx_rst_polygonize", "gbx_rst_pixelwidth", "gbx_rst_pixelheight",
    "gbx_rst_contour", "gbx_rst_isoband", "gbx_rst_clip", "gbx_rst_cog_convert", "gbx_st_asmvt_pyramid",
]

# the GeoBrix call that makes each output, as text (the app's under-the-hood drawer shows it, and the table comment carries it)
TERRAIN_CALL = (
    "gbx_rst_terrainpyramid(gbx_rst_fromfile(dem_10m, NULL, window, 'EPSG:4326', res), min_z, max_z, 'terrain-rgb', 'PNG', 256, 'bilinear') "
    "-> gbx_tiles_write(..., tile_type='png', encoding='terrain-rgb')"
)


def say(msg):
    print(msg, flush=True)


def comment(spark, table, text):
    spark.sql(f"COMMENT ON TABLE {table} IS '{text.replace(chr(39), chr(39) * 2)}'")


def dirs(c):
    p = _config.paths_from(c)
    root = os.path.dirname(p["raw_dir"])
    return {"raw": p["raw_dir"], "cogs": f"{root}/cogs", "tiles": p["tiles_dir"]}


# --- A. terrain-RGB tiles ---------------------------------------------------------------------------------------------------


def terrain_inputs(c):
    """`(dem path, table, bounds, outline, zone boxes, zone tile keys)` of the terrain tileset."""
    d = dirs(c)
    dem = f"{d['cogs']}/dem_10m.cog"
    if not os.path.exists(dem):
        raise RuntimeError(f"{dem} is not there. Fix: run the raster_tiles task (step derive) first.")
    zone = X.lease_zone(list(AOI_WKTS.values()))
    return dem, fq(c, X.TERRAIN_TABLE), T.raster_bounds(dem), T.raster_footprint(dem), zone, X.tile_keys(zone, X.LEASE_ZOOMS[0], X.LEASE_ZOOMS[1])


def build_terrain(spark, c):
    """Render, write and publish the terrain tileset, one zoom at a time (each zoom is its own Spark job, so each has its own time)."""
    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_pmtiles

    d = dirs(c)
    dem, table, bounds, _outline, zone, keys = terrain_inputs(c)
    meta = {"name": X.TERRAIN_TILESET, "description": "Terrain-RGB (Mapbox encoding, 0.1 m steps) tiles of the 3DEP 10 m DEM: the basin at z8-11, each lease and 10 km around it at z12-14", "attribution": X.ATTRIBUTION}
    say(f"TERRAIN dem {dem} bounds {tuple(round(b, 4) for b in bounds)}; zone tiles z12-14: {len(keys)} in {len(zone)} boxes")
    timing = []
    for z in range(X.BASIN_ZOOMS[0], X.LEASE_ZOOMS[1] + 1):
        jobs = X.zoom_jobs(dem, z, bounds, zone)
        t0 = time.time()
        frame = X.terrain_frame(spark, jobs, keys)
        X.write_terrain(spark, frame, table, first=(z == X.BASIN_ZOOMS[0]), metadata=meta)
        secs = time.time() - t0
        r = spark.table(table).where((F.col("tileset") == X.TERRAIN_TILESET) & (F.col("z") == z)).agg(F.count("*").alias("n"), F.sum(F.length("tile")).alias("bytes"), F.max(F.length("tile")).alias("largest")).collect()[0]
        say(f"ZOOM terrain z{z}: {r.n} tiles, {r.bytes} bytes, largest {r.largest}, {len(jobs)} jobs, {secs:.1f}s")
        timing.append((z, r.n, r.bytes, len(jobs), secs))
    comment(spark, table, f"Terrain-RGB web tiles (PNG, encoding terrain-rgb, 0.1 m steps; the MapLibre raster-dem encoding mapbox) of the 3DEP 10 m DEM, keyed by the PMTiles tile id: z8-11 over the basin, z12-14 over each preset lease and 10 km around it. Made by {TERRAIN_CALL}")
    say(f"TERRAIN {table}: {sum(t[1] for t in timing)} tiles in {sum(t[4] for t in timing):.0f}s")
    path = f"{d['tiles']}/terrain.pmtiles"
    os.makedirs(d["tiles"], exist_ok=True)
    t0 = time.time()
    gbx_tiles_to_pmtiles(spark, table, path, tileset=X.TERRAIN_TILESET, metadata=meta)
    say(f"PMTILES {path}: {os.path.getsize(path)} bytes in {time.time() - t0:.1f}s")
    check_terrain(spark, c)
    return timing


def check_terrain(spark, c):
    """Every check of the terrain tileset, on what is in the table and on the Volume: the tile counts, the decoded heights, the archive."""
    from databricks.labs.gbx.pmtiles import pmtiles_info

    dem, table, bounds, outline, zone, _keys = terrain_inputs(c)
    check_counts(spark, table, bounds, outline, zone, dem)
    check_decode(spark, table, dem, outline)
    path = f"{dirs(c)['tiles']}/terrain.pmtiles"
    info = pmtiles_info(path)
    say(f"PMTILES {path}: header { {k: info[k] for k in ('tile_type', 'tile_compression', 'min_zoom', 'max_zoom', 'bounds', 'tile_count')} } metadata encoding {info['metadata'].get('encoding')}")
    check_published(spark, table, path, info, spark.table(table).where(F.col("tileset") == X.TERRAIN_TILESET).count())


def check_counts(spark, table, bounds, outline, zone, dem):
    """Fail unless every tile that meets the DEM (and, from z12, a lease zone) is in the table, zoom by zoom, and no tile lies outside that set.

    A tile of the DEM's outline that has no valid height anywhere in it (the rim of the DEM is NoData) is empty, and an empty tile has
    no row: it is listed, and a tile with a height that is missing fails the task (limit 0.1% of the zoom).
    """
    want = X.expected_terrain_keys(bounds, outline, zone)
    present = {(r.z, r.x, r.y) for r in spark.table(table).where(F.col("tileset") == X.TERRAIN_TILESET).select("z", "x", "y").collect()}
    for z, keys in sorted(want.items()):
        have = {k for k in present if k[0] == z}
        absent = sorted(keys - have)
        empty = [k for k in absent if not X.dem_tile_has_height(dem, k[0], k[1], k[2])]
        missing, extra = [k for k in absent if k not in empty], have - keys
        say(f"TILE-COUNT terrain z{z}: {len(have)} written, {len(keys)} meet the DEM, {len(empty)} of them empty (no height), {len(missing)} missing, {len(extra)} outside the expected set")
        if empty:
            say(f"EMPTY terrain z{z}: {empty[:20]}")
        if missing:
            say(f"MISSING terrain z{z}: {missing[:20]}")
        if len(missing) > 0.001 * len(keys) or extra:
            raise RuntimeError(f"terrain z{z}: {len(missing)} of {len(keys)} tiles missing (limit 0.1%), {len(extra)} tiles outside the expected set. Fix: read the job log for a window that gave no tiles.")


def sample_rows(spark, table, per_zoom_tiles=24, per_tile=4, seed=7, zoom=14, size=X.TILE_SIZE):
    """`[(z, x, y, png, mx, my)]`: pixels of the tiles of one zoom, chosen by a hash of the tile address and a seeded draw (the same every run)."""
    rng = random.Random(seed)
    tiles = (
        spark.table(table).where((F.col("tileset") == X.TERRAIN_TILESET) & (F.col("z") == zoom)).select("z", "x", "y", "tile").orderBy(F.xxhash64("x", "y")).limit(per_zoom_tiles).collect()
    )
    rows = []
    for r in tiles:
        picks = [(rng.randrange(4, size - 4), rng.randrange(4, size - 4)) for _ in range(per_tile)]
        for (mx, my) in X.tile_pixel_centres(r.z, r.x, r.y, size, picks):
            rows.append((r.z, r.x, r.y, bytes(r.tile), mx, my))
    return rows


def decoded_heights(spark, rows, encoding=X.ENCODING):
    """The height at each sampled pixel, by `gbx_rst_terraindecode` then `gbx_rst_sample` (the decoded tile is in EPSG:3857)."""
    from databricks.labs.gbx.rasterx import functions as rx

    df = spark.createDataFrame(rows, "z int, x int, y int, png binary, mx double, my double").repartition(8, "x")
    pt = F.concat(F.lit("POINT("), F.col("mx").cast("string"), F.lit(" "), F.col("my").cast("string"), F.lit(")"))
    df = df.withColumn("h", rx.rst_sample(rx.rst_terraindecode(F.col("png"), F.col("z"), F.col("x"), F.col("y"), F.lit(encoding)), pt, F.lit("EPSG:3857"))[0])
    got = {(r.z, r.x, r.y, r.mx, r.my): r.h for r in df.select("z", "x", "y", "mx", "my", "h").collect()}
    return [got[(z, x, y, mx, my)] for z, x, y, _, mx, my in rows]


def check_decode(spark, table, dem, outline):
    """Decode a sample of tiles with `gbx_rst_terraindecode` and compare their heights with the DEM's at the same points.

    1. z14: 96 pixel centres in 24 tiles, against the DEM read with rasterio and numpy at the same point (bilinear). At least 99%
       must agree within `HEIGHT_TOLERANCE_M` (0.05 m of rounding to a 0.1 m step, a few cm of warp).
    2. The same tiles decoded with the wrong encoding (`terrarium`) must FAIL that comparison: the check can fail.
    3. z8 to z13: three interior tiles of each zoom, the mean of the decoded tile against the DEM's mean over the same ground,
       within `COARSE_MEAN_TOLERANCE_M`.
    """
    rows = sample_rows(spark, table)
    pts = [(r[4], r[5]) for r in rows]
    truth = X.dem_bilinear(dem, pts)
    ok, rep = X.compare_heights(decoded_heights(spark, rows), truth)
    say(f"CHECK terrain decode z14: {rep['n']} pixels, {rep['share']:.1%} within {X.HEIGHT_TOLERANCE_M} m, median {rep['median']:.3f} m, max {rep['max']:.3f} m")
    if not ok:
        raise RuntimeError(f"check failed: only {rep['share']:.1%} of {rep['n']} decoded heights are within {X.HEIGHT_TOLERANCE_M} m of the DEM (need {X.DECODE_MIN_SHARE:.0%}); max difference {rep['max']:.2f} m. Fix: read the tile step.")
    bad_ok, bad = X.compare_heights(decoded_heights(spark, rows, "terrarium"), truth)
    say(f"CHECK terrain decode control: decoded as terrarium, {bad['share']:.1%} within tolerance, max {bad['max']:.1f} m (must fail)")
    if bad_ok:
        raise RuntimeError("check failed: the comparison passed for a wrong encoding, so it cannot fail. Fix: read check_decode.")
    check_coarse(spark, table, dem, outline)


def check_coarse(spark, table, dem, outline, per_zoom=3):
    """The mean of a decoded tile of z8 to z13 against the DEM's mean over the tile's ground, for interior tiles."""
    from databricks.labs.gbx.rasterx import functions as rx
    from shapely.geometry import box

    import morecantile

    tms = morecantile.tms.get("WebMercatorQuad")
    for z in range(X.BASIN_ZOOMS[0], X.LEASE_ZOOMS[1]):
        rows = spark.table(table).where((F.col("tileset") == X.TERRAIN_TILESET) & (F.col("z") == z)).select("z", "x", "y", "tile").orderBy(F.xxhash64("x", "y")).collect()
        interior = [r for r in rows if box(*tms.bounds(morecantile.Tile(r.x, r.y, r.z))).within(outline.buffer(-0.01))][:per_zoom]
        if not interior:
            say(f"CHECK terrain mean z{z}: no tile lies wholly inside the DEM, skipped")
            continue
        df = spark.createDataFrame([(r.z, r.x, r.y, bytes(r.tile)) for r in interior], "z int, x int, y int, png binary")
        dec = rx.rst_terraindecode(F.col("png"), F.col("z"), F.col("x"), F.col("y"))
        sp = rx.rst_stats_partial(dec)[0]
        out = df.select("z", "x", "y", sp.alias("s")).collect()
        for r in out:
            got = r.s["sum"] / r.s["count"]
            want = X.dem_tile_mean(dem, r.z, r.x, r.y)
            say(f"CHECK terrain mean z{z} ({r.x},{r.y}): decoded {got:.2f} m, DEM {want:.2f} m, difference {got - want:+.2f} m")
            if abs(got - want) > X.COARSE_MEAN_TOLERANCE_M:
                raise RuntimeError(f"check failed: the mean of terrain tile z{z}/{r.x}/{r.y} is {got:.2f} m, the DEM's {want:.2f} m (limit {X.COARSE_MEAN_TOLERANCE_M} m). Fix: read the tile step.")


def check_published(spark, table, path, info, n_tiles):
    """The archive and the TileJSON carry the `mapbox` encoding; the archive holds every tile of the table, as PNG."""
    from databricks.labs.gbx.tiles.functions import gbx_tiles_tilejson

    tj = gbx_tiles_tilejson(spark, table)
    say(f"CHECK terrain tilejson encoding {tj.get('encoding')!r}, archive metadata encoding {info['metadata'].get('encoding')!r}, archive {info['tile_count']} tiles of {n_tiles}")
    props = {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
    if props.get("gbx.tiles.encoding") != X.ENCODING:
        raise RuntimeError(f"check failed: gbx.tiles.encoding is {props.get('gbx.tiles.encoding')!r}, not {X.ENCODING!r}. Fix: write the tiles with encoding=.")
    if tj.get("encoding") != "mapbox" or info["metadata"].get("encoding") != "mapbox":
        raise RuntimeError("check failed: the TileJSON and the PMTiles metadata must say encoding mapbox. Fix: read gbx_tiles_write's encoding.")
    if info["tile_type"] != "png" or info["tile_count"] != n_tiles:
        raise RuntimeError(f"check failed: {path} is {info['tile_type']} with {info['tile_count']} tiles, expected png with {n_tiles}.")


# --- main ----------------------------------------------------------------------------------------------------------------------


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    _config.add_cfg_args(ap)
    ap.add_argument("--steps", default="", help=f"comma list of {', '.join(STEPS)}; empty runs all but terrain_check (the checks of terrain alone)")
    return ap.parse_args(argv)


def main(argv=None):
    from pyspark.sql import SparkSession

    ns = parse_args(argv)
    c = _config.cfg_from_args(ns)
    steps = [s for s in ns.steps.split(",") if s] or [s for s in STEPS if s != "terrain_check"]
    bad = [s for s in steps if s not in STEPS]
    if bad:
        raise SystemExit(f"unknown step {bad}. Fix: --steps takes {', '.join(STEPS)}")
    spark = SparkSession.builder.getOrCreate()
    spark.sql(f"USE CATALOG {c['catalog']}")
    spark.sql(f"USE SCHEMA {c['schema']}")
    from databricks.labs.gbx import register

    register(spark, only=REGISTER)
    t_all = time.time()
    if "terrain" in steps:
        build_terrain(spark, c)
    if "terrain_check" in steps:
        check_terrain(spark, c)
    say(f"DONE in {time.time() - t_all:.0f}s")


if __name__ == "__main__":
    main()
