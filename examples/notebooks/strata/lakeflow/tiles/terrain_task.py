"""Strata's terrain for the 3D map: the `terrain_tiles` task of the strata_lf job. It runs after `raster_tiles` (it reads the DEM COG).

Steps (`--steps`, default all):

1. `terrain`   (`terrain_check` runs its checks alone) terrain-RGB tiles of the 10 m DEM (`gbx_rst_terrainpyramid`): z8-11 over the basin and z12-14 over each preset lease and
               10 km around it, in the tile table `tiles_terrain` (tileset `terrain`, `encoding="terrain-rgb"`) and the PMTiles archive
               `<volume>/tiles/terrain.pmtiles`. The step fails unless the tile counts match the DEM's outline and a sample of tiles,
               decoded with `gbx_rst_terraindecode`, gives the DEM's heights.

2. `viewshed`  what the proposed pad can be seen from (`gbx_rst_viewshed` on the DEM, 10 m structure, 10 km): a PNG tileset `viewshed` in `tiles_png`
               and `viewshed.pmtiles`, the table `viewshed_area` (the visible regions, polygonized with GeoBrix, cleaned with the product `st_*`
               functions) and `viewshed_summary` (one row for the pad). The step fails unless the observer and a clear point are visible, a
               point behind the ridge is not (and numpy's line of sight agrees), and the polygons' area equals the raster's.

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

STEPS = ("terrain", "terrain_check", "viewshed", "contours", "products", "view")
AOI_WKTS = {"hero": HERO_AOI_WKT, "escarpment": ESCARPMENT_AOI_WKT}
REGISTER = [
    "gbx_rst_fromfile", "gbx_rst_terrainpyramid", "gbx_rst_terraindecode", "gbx_rst_sample", "gbx_rst_stats_partial", "gbx_rst_viewshed",
    "gbx_rst_color_relief", "gbx_rst_xyzpyramid", "gbx_rst_polygonize", "gbx_rst_pixelwidth", "gbx_rst_pixelheight",
    "gbx_rst_contour", "gbx_rst_isoband", "gbx_rst_clip", "gbx_rst_cog_convert", "gbx_st_asmvt_pyramid",
]

def say(msg):
    print(msg, flush=True)


def comment(spark, table, text):
    spark.sql(f"COMMENT ON TABLE {table} IS '{text.replace(chr(39), chr(39) * 2)}'")


def column_comment(spark, table, col, text):
    spark.sql(f"ALTER TABLE {table} ALTER COLUMN {col} COMMENT '{text.replace(chr(39), chr(39) * 2)}'")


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
    dem, table, bounds, _outline, zone, keys = terrain_inputs(c)
    meta = terrain_metadata(dem)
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
    comment(spark, table, f"Terrain-RGB web tiles (PNG, encoding terrain-rgb, 0.1 m steps; the MapLibre raster-dem encoding mapbox) of the 3DEP 10 m DEM, keyed by the PMTiles tile id: z8-11 over the basin, z12-14 over each preset lease and 10 km around it. Made by {X.terrain_call(dem)}")
    say(f"TERRAIN {table}: {sum(t[1] for t in timing)} tiles in {sum(t[4] for t in timing):.0f}s")
    publish_terrain(spark, c, meta)
    check_terrain(spark, c)
    return timing


def terrain_metadata(dem):
    return {
        "name": X.TERRAIN_TILESET, "description": "Terrain-RGB (Mapbox encoding, 0.1 m steps) tiles of the 3DEP 10 m DEM: the basin at z8-11, each lease and 10 km around it at z12-14",
        "attribution": X.ATTRIBUTION, "gbx_call": X.terrain_call(dem),
    }


def publish_terrain(spark, c, meta=None):
    """Export `terrain.pmtiles` from the table (once: `gbx_tiles_to_pmtiles` frames the header with the finest coverage, the basin included)."""
    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_pmtiles

    dem, table = terrain_inputs(c)[:2]
    path = f"{dirs(c)['tiles']}/terrain.pmtiles"
    os.makedirs(os.path.dirname(path), exist_ok=True)
    t0 = time.time()
    gbx_tiles_to_pmtiles(spark, table, path, tileset=X.TERRAIN_TILESET, metadata=meta or terrain_metadata(dem))
    say(f"PMTILES {path}: {os.path.getsize(path)} bytes in {time.time() - t0:.1f}s")


def check_terrain(spark, c):
    """Every check of the terrain tileset, on what is in the table and on the Volume: the tile counts, the decoded heights, the archive."""
    from databricks.labs.gbx.pmtiles import pmtiles_info

    dem, table, bounds, outline, zone, _keys = terrain_inputs(c)
    check_counts(spark, table, bounds, outline, zone, dem)
    check_decode(spark, table, dem, outline)
    path = f"{dirs(c)['tiles']}/terrain.pmtiles"
    info = pmtiles_info(path)
    say(f"PMTILES {path}: header { {k: info[k] for k in ('tile_type', 'tile_compression', 'min_zoom', 'max_zoom', 'bounds', 'tile_count')} } metadata encoding {info['metadata'].get('encoding')}")
    check_published(spark, table, path, info, spark.table(table).where(F.col("tileset") == X.TERRAIN_TILESET).count(), bounds)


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


def check_published(spark, table, path, info, n_tiles, bounds=None):
    """The archive and the TileJSON carry the `mapbox` encoding; the archive holds every tile of the table, as PNG; the bounds of the
    table and of the archive are the DEM's (the basin tiles of z8-11 lie inside them)."""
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
    if bounds is not None:
        import json

        table_bounds = json.loads(props["gbx.tiles.bounds"])
        tj_bounds = tj["bounds"]
        say(f"CHECK terrain bounds: DEM {[round(v, 4) for v in bounds]}, table {[round(v, 4) for v in table_bounds]}, TileJSON {[round(v, 4) for v in tj_bounds]}, archive header {[round(v, 4) for v in info['bounds']]}")
        for name, got in (("TileJSON", tj_bounds), ("archive header", info["bounds"])):
            if any(abs(a - b) > 1e-6 for a, b in zip(got, table_bounds)):
                raise RuntimeError(f"check failed: the {name} bounds {list(got)} differ from the table's {table_bounds}. Fix: read gbx_tiles_to_pmtiles.")
        west, south, east, north = table_bounds
        if west > bounds[0] or south > bounds[1] or east < bounds[2] or north < bounds[3]:
            raise RuntimeError(f"check failed: the bounds {table_bounds} do not hold the DEM {list(bounds)}, so a client would not ask for the basin tiles. Fix: the writer frames every tile that no finer tile covers.")


# --- C. the viewshed ---------------------------------------------------------------------------------------------------------

def write_tif(raster_bytes, path):
    """Write GeoTIFF bytes to `path` through a local temp file (a Volume is FUSE: sequential writes, copied in whole)."""
    import shutil
    import tempfile

    os.makedirs(os.path.dirname(path), exist_ok=True)
    with tempfile.NamedTemporaryFile(suffix=".tif", delete=False) as f:
        f.write(raster_bytes)
        local = f.name
    try:
        shutil.copyfile(local, path)
    finally:
        os.remove(local)
    return path


def viewshed_column(dem, pad=X.PAD, observer_height=X.OBSERVER_HEIGHT_M):
    """The column of the viewshed of the pad (a Byte tile, 255 visible, 0 not): `gbx_rst_viewshed` on a 10 km window of the DEM.
    `X.viewshed_call` is the text of this call."""
    from databricks.labs.gbx.rasterx import functions as rx

    window = rx.rst_fromfile(F.lit(dem), None, F.lit(X.pad_window_wkt(pad)), F.lit("EPSG:4326"), F.lit(10.0))
    return rx.rst_viewshed(window, F.lit(X.pad_wkt(pad)), F.lit(observer_height), F.lit(X.TARGET_HEIGHT_M), F.lit(X.RADIUS_KM * 1000.0), F.lit("EPSG:4326"))


def viewshed_tile(spark, dem, pad=X.PAD):
    """The viewshed of the pad as a tile, collected to the driver (the Byte raster is 4 MB)."""
    return spark.range(1).select(viewshed_column(dem, pad).alias("vs")).collect()[0].vs


def visible_pixels_at(spark, dem, observer_height, pad=X.PAD):
    """The number of visible pixels of the viewshed with a structure of `observer_height` metres on the pad, counted by GeoBrix."""
    from databricks.labs.gbx.rasterx import functions as rx

    s = spark.range(1).select(rx.rst_stats_partial(viewshed_column(dem, pad, observer_height))[0].alias("s")).collect()[0].s
    return int(round(s["sum"] / 255.0))


def build_viewshed(spark, c):
    from databricks.labs.gbx.pmtiles import pmtiles_info
    from databricks.labs.gbx.rasterx import functions as rx
    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_pmtiles

    d = dirs(c)
    dem = f"{d['cogs']}/dem_10m.cog"
    pad = X.PAD
    t0 = time.time()
    tile = viewshed_tile(spark, dem, pad)
    vs_path = write_tif(bytes(tile["raster"]), f"{d['cogs']}/viewshed_{pad['pad_id']}.tif")
    say(f"VIEWSHED {pad['pad_id']} at ({pad['lon']}, {pad['lat']}): observer {X.OBSERVER_HEIGHT_M} m, target {X.TARGET_HEIGHT_M} m, radius {X.RADIUS_KM} km -> {vs_path} ({os.path.getsize(vs_path)} bytes, {time.time() - t0:.1f}s)")
    vs = rx.rst_fromfile(F.lit(vs_path))
    # the numbers: visible pixels and the area of a pixel, by GeoBrix
    st = spark.range(1).select(rx.rst_stats_partial(vs)[0].alias("s"), rx.rst_pixelwidth(vs).alias("w"), rx.rst_pixelheight(vs).alias("h")).collect()[0]
    visible_px = int(round(st.s["sum"] / 255.0))
    pixel_m2 = float(st.w) * float(st.h)
    acres = visible_px * pixel_m2 / R_ACRE_M2  # projected (UTM): the check compares it with the polygons measured the same way
    say(f"VIEWSHED visible {visible_px} of {int(st.s['count'])} pixels: {acres:.1f} acres in UTM 13N pixels (pixel {pixel_m2:g} m2)")
    # the tiles
    table_png = fq(c, "tiles_png")
    meta = {
        "name": X.VIEWSHED_TILESET, "description": f"Where the proposed pad {pad['pad_id']} can be seen from: ground within {X.RADIUS_KM:g} km that sees a {X.OBSERVER_HEIGHT_M:g} m structure, in one colour, clear elsewhere",
        "attribution": X.ATTRIBUTION, "gbx_call": f"{X.viewshed_call(dem, pad)} -> {X.viewshed_tiles_call(vs_path)}",
    }
    t1 = time.time()
    overlay = rx.rst_color_relief(vs, X.viewshed_color_table())
    df = spark.range(1).select(overlay.alias("tile"), F.lit(X.VIEWSHED_ZOOMS[0]).alias("zmin"), F.lit(X.VIEWSHED_ZOOMS[1]).alias("zmax"))
    frame = rx.rst_xyzpyramid(df, "tile", "zmin", "zmax", "PNG", 256, "bilinear", "auto").select("z", "x", "y", "bytes")
    T.write_raster_tileset(spark, frame, table_png, X.VIEWSHED_TILESET, "png", metadata=meta)
    rows = spark.table(table_png).where(F.col("tileset") == X.VIEWSHED_TILESET).groupBy("z").agg(F.count("*").alias("tiles"), F.sum(F.length("tile")).alias("bytes")).orderBy("z").collect()
    for r in rows:
        say(f"ZOOM viewshed z{r.z}: {r.tiles} tiles, {r.bytes} bytes")
    say(f"TILESET viewshed: {sum(r.tiles for r in rows)} tiles in {table_png} ({time.time() - t1:.1f}s)")
    check_viewshed_tiles(spark, table_png, vs_path)
    path = f"{d['tiles']}/{X.VIEWSHED_TILESET}.pmtiles"
    gbx_tiles_to_pmtiles(spark, table_png, path, tileset=X.VIEWSHED_TILESET, metadata=meta)
    info = pmtiles_info(path)
    say(f"PMTILES {path}: {os.path.getsize(path)} bytes; header { {k: info[k] for k in ('tile_type', 'tile_compression', 'min_zoom', 'max_zoom', 'bounds', 'tile_count')} }")
    # the area polygons and the summary row
    t2 = time.time()
    polygons = write_viewshed_area(spark, c, vs_path, pad)
    equal_area_acres = float(spark.table(polygons).agg(F.sum("area_acres")).collect()[0][0])
    summary = write_viewshed_summary(spark, c, dem, pad, equal_area_acres, visible_px, pixel_m2)
    say(f"VIEWSHED tables {polygons} and {summary} ({time.time() - t2:.1f}s)")
    check_viewshed(spark, c, dem, vs_path, polygons, summary, visible_px, pixel_m2)
    return vs_path


R_ACRE_M2 = 4046.8564224
AREA_CRS = 5070  # the equal-area CRS the acres of the viewshed and the isobands are measured on (NAD83 / Conus Albers)


def write_viewshed_area(spark, c, vs_path, pad):
    """`viewshed_area`: one row for each region the pad can be seen from. `gbx_rst_polygonize` traces the visible pixels (in the DEM's
    UTM CRS), then the product `st_*` functions repair each polygon, move it to EPSG:4326 and measure its area on the equal-area
    EPSG:5070 (a UTM pixel count is projected: about 0.08% short of the ground here)."""
    from _geo import PRODUCT
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import Window

    df = spark.range(1).select(rx.rst_fromfile(F.lit(vs_path)).alias("vs"))
    polys = rx.rst_polygonize(df, "vs", 1, 4).where(F.col("value") == 255)
    g = PRODUCT.makevalid(PRODUCT.from_wkb(F.col("geom_wkb"), F.lit(26913)))
    parts = polys.select(g.alias("g")).withColumn("area_m2", F.call_function("st_area", F.call_function("st_transform", F.col("g"), F.lit(AREA_CRS))))
    parts = parts.withColumn("part_id", F.row_number().over(Window.orderBy(F.desc("area_m2"), F.call_function("st_astext", F.col("g")))))
    out = parts.select(
        F.lit(pad["pad_id"]).alias("pad_id"), F.col("part_id").cast("int"), (F.col("area_m2") / R_ACRE_M2).alias("area_acres"),
        F.call_function("st_transform", F.col("g"), F.lit(4326)).alias("geom"),
    ).orderBy("part_id")
    table = fq(c, "viewshed_area")
    out.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
    comment(spark, table, f"The ground from which a {X.OBSERVER_HEIGHT_M:g} m structure on the pad can be seen, within {X.RADIUS_KM:g} km, one row for each connected region: GeoBrix gbx_rst_polygonize of gbx_rst_viewshed, repaired and moved to EPSG:4326 with st_makevalid and st_transform, acres on EPSG:5070 (equal-area). A plain table; Lakehouse//RT reads it. Made by {X.viewshed_area_call(vs_path)}")
    for col, text in (("pad_id", "The pad (viewshed_summary.pad_id)"), ("part_id", "Rank of the region by area, largest first"), ("area_acres", "Area of the region in acres, measured on the equal-area CRS EPSG:5070"), ("geom", "The region as a GEOMETRY(4326) polygon")):
        column_comment(spark, table, col, text)
    return table


def write_viewshed_summary(spark, c, dem, pad, acres, visible_px, pixel_m2):
    """`viewshed_summary`: one row for the pad, with its parameters and the area it can be seen from. `acres` is the area on the
    equal-area EPSG:5070; `visible_pixels` and `pixel_m2` are the pixels of the UTM raster."""
    from _geo import PRODUCT
    from databricks.labs.gbx.rasterx import functions as rx

    elev = spark.range(1).select(rx.rst_sample(rx.rst_fromfile(F.lit(dem), None, F.lit(X.pad_window_wkt(pad, 0.1)), F.lit("EPSG:4326"), F.lit(10.0)), F.lit(X.pad_wkt(pad)), F.lit("EPSG:4326"))[0].alias("e")).collect()[0].e
    row = spark.range(1).select(
        F.lit(pad["pad_id"]).alias("pad_id"), F.lit(pad["aoi_name"]).alias("aoi_name"), PRODUCT.point(F.lit(pad["lon"]), F.lit(pad["lat"]), 4326).alias("pad_geom"),
        F.lit(float(elev)).alias("elevation_m"), F.lit(X.OBSERVER_HEIGHT_M).alias("observer_height_m"), F.lit(X.TARGET_HEIGHT_M).alias("target_height_m"),
        F.lit(X.RADIUS_KM).alias("radius_km"), F.lit(float(acres)).alias("visible_acres"), F.lit(float(acres * R_ACRE_M2 / 1e6)).alias("visible_km2"),
        F.lit(int(visible_px)).alias("visible_pixels"), F.lit(float(pixel_m2)).alias("pixel_m2"), F.lit(str(X.viewshed_call(dem, pad))).alias("gbx_call"), F.current_timestamp().alias("created_at"),
    )
    table = fq(c, "viewshed_summary")
    row.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
    comment(spark, table, "What each proposed pad can be seen from: the pad, the structure and viewer heights and the radius, and the area that sees it, from GeoBrix gbx_rst_viewshed on the 10 m DEM. One row for each pad. A plain table; Lakehouse//RT reads it.")
    cols = {
        "pad_id": "The pad", "aoi_name": "The preset area the pad is on: hero or escarpment", "pad_geom": "The pad as a GEOMETRY(4326) point",
        "elevation_m": "Ground height at the pad in metres", "observer_height_m": "Height of the structure on the pad above the ground, in metres",
        "target_height_m": "Height of the viewer above the ground, in metres", "radius_km": "How far from the pad the viewshed was worked out, in km",
        "visible_acres": "Area from which the structure can be seen, in acres, on the equal-area CRS EPSG:5070", "visible_km2": "The same area in square kilometres",
        "visible_pixels": "Visible 10 m pixels of the viewshed in UTM zone 13N", "pixel_m2": "Area of one UTM pixel in square metres", "gbx_call": "The GeoBrix call that made the viewshed",
        "created_at": "When the row was written",
    }
    for col, text in cols.items():
        column_comment(spark, table, col, text)
    return table


def check_viewshed_tiles(spark, table, vs_path):
    """Every tile that meets the viewshed raster is in the table, zoom by zoom; none lies outside its box."""
    bounds, outline = T.raster_bounds(vs_path), T.raster_footprint(vs_path)
    present = {(r.z, r.x, r.y) for r in spark.table(table).where(F.col("tileset") == X.VIEWSHED_TILESET).select("z", "x", "y").collect()}
    for z in range(X.VIEWSHED_ZOOMS[0], X.VIEWSHED_ZOOMS[1] + 1):
        want = T.expected_tile_set(bounds, z, outline)
        have = {t for t in present if t[0] == z}
        missing, box = sorted(want - have), T.expected_tiles(bounds, z)
        say(f"TILE-COUNT viewshed z{z}: {len(have)} written, {len(want)} meet the raster, {len(missing)} missing, {box} in its box")
        if missing or len(have) > box:
            raise RuntimeError(f"viewshed z{z}: {len(missing)} of {len(want)} tiles missing, {len(have)} written against {box} in the raster's box. Fix: read the step that made the tiles.")


def check_viewshed(spark, c, dem, vs_path, polygons, summary, visible_px, pixel_m2):
    """Fail the task unless the viewshed is right in five ways.

    1. The ridge point is NOT visible, and a line of sight cut with numpy straight from the DEM passes at least `RIDGE_MARGIN_M` below the
       terrain there; the clear point IS visible and its line of sight is clear. So the raster agrees with a second method on both sides.
       (The observer's own pixel is visible too, though GDAL gives that by construction.)
    2. The height of the structure matters: a 2 m structure is seen from fewer pixels than the 10 m one.
    3. The pixels counted by rasterio are the pixels GeoBrix counted.
    4. The polygons, measured on the UTM raster's own CRS, equal the raster's visible area to within `AREA_TOLERANCE`, and every polygon is valid.
    5. `viewshed_summary` holds the equal-area acres of the polygons, within 0.5% of the UTM pixels' (a UTM pixel is about 0.08% small here).
    """
    import rasterio
    from databricks.labs.gbx.rasterx import functions as rx

    pad = X.PAD
    vs = rx.rst_fromfile(F.lit(vs_path))
    at = lambda lon, lat: int(spark.range(1).select(rx.rst_sample(vs, F.lit(f"POINT({lon} {lat})"), F.lit("EPSG:4326"))[0].alias("v")).collect()[0].v)  # noqa: E731
    here, ridge, clear = at(pad["lon"], pad["lat"]), at(*X.RIDGE_POINT), at(*X.CLEAR_POINT)
    m_ridge = X.line_of_sight_margin(dem, (pad["lon"], pad["lat"]), X.RIDGE_POINT, X.OBSERVER_HEIGHT_M, X.TARGET_HEIGHT_M)
    m_clear = X.line_of_sight_margin(dem, (pad["lon"], pad["lat"]), X.CLEAR_POINT, X.OBSERVER_HEIGHT_M, X.TARGET_HEIGHT_M)
    say(f"CHECK viewshed observer pixel {here}, ridge point {ridge} (terrain {m_ridge:+.1f} m above the line of sight), clear point {clear} ({m_clear:+.1f} m)")
    if here != 255:
        raise RuntimeError(f"check failed: the observer's pixel is {here}, not visible (255). Fix: read the viewshed call.")
    if ridge != 0 or m_ridge < X.RIDGE_MARGIN_M:
        raise RuntimeError(f"check failed: the point behind the ridge is {ridge} in the viewshed (want 0) and numpy puts the terrain {m_ridge:+.1f} m above the line of sight (want at least {X.RIDGE_MARGIN_M} m).")
    if clear != 255 or m_clear >= 0:
        raise RuntimeError(f"check failed: the clear point is {clear} in the viewshed (want 255) and numpy puts the terrain {m_clear:+.1f} m above the line of sight (want below 0).")
    low = visible_pixels_at(spark, dem, X.OBSERVER_CONTROL_HEIGHT_M)
    say(f"CHECK viewshed observer height: {low} visible pixels with a {X.OBSERVER_CONTROL_HEIGHT_M:g} m structure, {visible_px} with {X.OBSERVER_HEIGHT_M:g} m")
    if not low < visible_px:
        raise RuntimeError(f"check failed: a {X.OBSERVER_CONTROL_HEIGHT_M:g} m structure is seen from {low} pixels and a {X.OBSERVER_HEIGHT_M:g} m one from {visible_px}: the height does not change the viewshed. Fix: read the viewshed call.")
    with rasterio.open(vs_path) as d:
        n255 = int((d.read(1) == 255).sum())
    if n255 != visible_px:
        raise RuntimeError(f"check failed: rasterio counts {n255} visible pixels, GeoBrix {visible_px}.")
    utm = F.call_function("st_area", F.call_function("st_transform", F.col("geom"), F.lit(26913))) / R_ACRE_M2
    row = spark.table(polygons).agg(F.sum(utm).alias("a"), F.sum("area_acres").alias("ea"), F.count("*").alias("n"), F.sum(F.when(F.call_function("st_isvalid", F.col("geom")), 0).otherwise(1)).alias("bad")).collect()[0]
    raster_acres = visible_px * pixel_m2 / R_ACRE_M2
    ok, diff = X.areas_agree(raster_acres, float(row.a))
    say(f"CHECK viewshed area: raster {raster_acres:.2f} acres ({visible_px} UTM pixels), {row.n} polygons {float(row.a):.2f} acres in UTM ({float(row.ea):.2f} equal-area), difference {diff:.4%} (limit {X.AREA_TOLERANCE:.2%}), {row.bad} invalid")
    if not ok or row.bad:
        raise RuntimeError(f"check failed: the polygons hold {float(row.a):.2f} acres against {raster_acres:.2f} in the raster (difference {diff:.4%}, limit {X.AREA_TOLERANCE:.2%}), {row.bad} invalid. Fix: read write_viewshed_area.")
    s = spark.table(summary).collect()[0]
    if abs(s.visible_acres - float(row.ea)) > 1e-6 * float(row.ea) or abs(float(row.ea) - raster_acres) > 0.005 * raster_acres:
        raise RuntimeError(f"check failed: viewshed_summary says {s.visible_acres} acres, the polygons hold {float(row.ea)} on the equal-area CRS and the UTM raster {raster_acres}.")


# --- E. contours and isobands ------------------------------------------------------------------------------------------------

def geometry_columns(frame, geom_col="geom_wkb"):
    """`frame` with the UTM WKB turned into a GEOMETRY(4326) column `geom` (made valid first) and the UTM length or area, by the product `st_*` functions."""
    from _geo import PRODUCT

    g = PRODUCT.makevalid(PRODUCT.from_wkb(F.col(geom_col), F.lit(26913)))
    return frame.withColumn("g_utm", g).drop(geom_col)


def write_contours(spark, c, cells, dem):
    """`contours`: one row for each contour line, GEOMETRY(4326), with its height, the interval of its set and whether it is a major line."""
    table = fq(c, "contours")
    t0 = time.time()
    scratch = fq(c, "contours_cells_scratch")
    try:
        rows = X.settle_cells(spark, X.contour_rows(spark, cells), scratch)  # fails on a cell that gave no result
        _save_contours(spark, rows, table)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {scratch}")
    return _describe_contours(spark, table, dem, t0)


def _save_contours(spark, rows, table):
    df = geometry_columns(rows)
    major = F.when(F.abs(F.col("elev_m") / (F.col("interval_m") * X.INDEX_EVERY) - F.round(F.col("elev_m") / (F.col("interval_m") * X.INDEX_EVERY))) < 1e-9, True).otherwise(False)
    out = df.select(
        F.monotonically_increasing_id().alias("contour_id"), "area", "scope", F.col("interval_m").cast("int").alias("interval_m"), F.col("elev_m").cast("int").alias("elev_m"),
        major.alias("major"), F.call_function("st_length", F.col("g_utm")).alias("length_m"), F.call_function("st_transform", F.col("g_utm"), F.lit(4326)).alias("geom"),
    )
    out.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)


def _describe_contours(spark, table, dem, t0):
    comment(spark, table, f"Elevation contour lines of the 3DEP 10 m DEM, from GeoBrix gbx_rst_contour: the set lease has a line every 10 m over each preset lease and 10 km around it, the set basin a line every 50 m over the whole DEM (traced in 40 km cells from the 40 m overview, so a line is cut at a cell edge: each cell is traced with one pixel of overlap and its lines are cut to its own box, so no stretch is in two cells). GEOMETRY(4326) lines; a plain table, Lakehouse//RT reads it. Made by {X.contours_call(dem)}")
    cols = {
        "contour_id": "Row id", "area": "hero or escarpment for the lease set; basin_<column>_<row> for the 40 km cell of the basin set", "scope": "lease or basin",
        "interval_m": "Spacing of the lines of the set in metres", "elev_m": "Height of the line in metres", "major": "True for every 5th line of the set (an index contour)",
        "length_m": "Length of the line in metres, in UTM zone 13N", "geom": "The line as a GEOMETRY(4326)",
    }
    for col, text in cols.items():
        column_comment(spark, table, col, text)
    n = spark.table(table).count()
    say(f"CONTOURS {table}: {n} lines ({time.time() - t0:.0f}s)")
    return table


def write_isobands(spark, c, cells, dem):
    """`isobands`: one row for each contiguous patch of an elevation band, GEOMETRY(4326)."""
    table = fq(c, "isobands")
    t0 = time.time()
    scratch = fq(c, "isobands_cells_scratch")
    try:
        rows = X.settle_cells(spark, X.isoband_rows(spark, cells), scratch)  # fails on a cell that gave no result
        _save_isobands(spark, rows, table)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {scratch}")
    return _describe_isobands(spark, table, dem, t0)


def _save_isobands(spark, rows, table):
    df = geometry_columns(rows)
    out = df.select(
        F.monotonically_increasing_id().alias("band_id"), "area", "scope", F.col("band").cast("int").alias("band"), F.col("lower_m").cast("int").alias("lower_m"), F.col("upper_m").cast("int").alias("upper_m"),
        (F.call_function("st_area", F.call_function("st_transform", F.col("g_utm"), F.lit(AREA_CRS))) / R_ACRE_M2).alias("area_acres"), F.call_function("st_transform", F.col("g_utm"), F.lit(4326)).alias("geom"),
    )
    out.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)


def _describe_isobands(spark, table, dem, t0):
    comment(spark, table, f"Elevation bands of the 3DEP 10 m DEM, from GeoBrix gbx_rst_isoband, one polygon for each contiguous patch of a band, for a hypsometric tint: the set lease has 50 m bands (800 to 2000 m) over each preset lease and 10 km around it, the set basin 200 m bands (600 to 2800 m) over the whole DEM (in 40 km cells from the 80 m overview, so a patch is cut at a cell edge). GEOMETRY(4326) polygons, acres on the equal-area EPSG:5070; a plain table, Lakehouse//RT reads it. Made by {X.isobands_call(dem)}")
    cols = {
        "band_id": "Row id", "area": "hero or escarpment for the lease set; basin_<column>_<row> for the 40 km cell of the basin set", "scope": "lease or basin",
        "band": "Index of the band among the breaks of its scope, from 0", "lower_m": "Lowest height of the band in metres (included)", "upper_m": "Height the band stops below, in metres (excluded)",
        "area_acres": "Area of the patch in acres, measured on the equal-area CRS EPSG:5070", "geom": "The patch as a GEOMETRY(4326) polygon",
    }
    for col, text in cols.items():
        column_comment(spark, table, col, text)
    n = spark.table(table).count()
    say(f"ISOBANDS {table}: {n} patches ({time.time() - t0:.0f}s)")
    return table


def mvt_frame(spark, c, layer):
    """`(z, x, y, mvt_bytes)` of one layer: its rows simplified for each zoom band, then the MVT pyramid of the band."""
    from databricks.labs.gbx.vectorx import functions as vx

    width = F.col("interval_m") if layer.kind == "line" else (F.col("upper_m") - F.col("lower_m"))
    src = spark.table(fq(c, layer.table)).where((F.col("scope") == layer.scope) & (width == int(layer.interval)))
    out = None
    for zmin, zmax, tol in layer.bands:
        simple = F.call_function("st_simplify", F.col("geom"), F.lit(tol))
        g = F.call_function("st_makevalid", simple) if layer.kind == "polygon" else simple
        need = 4 if layer.kind == "polygon" else 2
        frame = src.select("*", F.call_function("st_asbinary", g).alias("geom_wkb"), F.call_function("st_npoints", g).alias("npts")).where(F.col("npts") >= need)
        frame = X.mvt_features(frame, layer).repartition(32, F.xxhash64("geom_wkb"))
        part = vx.st_asmvt_pyramid(frame, "geom_wkb", "attrs", zmin, zmax, layer.name, 4096).select("z", "x", "y", "mvt_bytes")
        out = part if out is None else out.unionByName(part)
    return out


def build_contours(spark, c):
    from tiles._vector import TILE_COMPRESSION, TILE_TABLE, gzip_tiles, write_tileset
    from databricks.labs.gbx.pmtiles import pmtiles_info
    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_pmtiles

    d = dirs(c)
    dem = f"{d['cogs']}/dem_10m.cog"
    zones = dict(zip(AOI_WKTS, X.lease_zone(list(AOI_WKTS.values()))))
    cells_c, cells_i = X.contour_cells(dem, zones), X.isoband_cells(dem, zones)
    say(f"CONTOURS windows: {len(cells_c)} for the lines ({sum(1 for k in cells_c if k.scope == 'lease')} lease, {sum(1 for k in cells_c if k.scope == 'basin')} basin cells), {len(cells_i)} for the bands")
    contours = write_contours(spark, c, cells_c, dem)
    isobands = write_isobands(spark, c, cells_i, dem)
    check_contours(spark, c, dem, zones, contours, isobands, cells_c)
    table = fq(c, TILE_TABLE)
    meta = {"name": X.CONTOURS_TILESET, "description": "Contour lines and elevation bands of the 3DEP 10 m DEM: lines every 50 m over the basin and every 10 m over each lease and 10 km around it; 200 m bands over the basin and 50 m bands over the leases", "attribution": X.ATTRIBUTION, "vector_layers": X.vector_layers_metadata(), "gbx_call": f"{X.contours_call(dem)}; {X.isobands_call(dem)} -> {X.contours_tiles_call()}"}
    t0 = time.time()
    frames = []
    for layer in X.MVT_LAYERS:
        t1 = time.time()
        frames.append(mvt_frame(spark, c, layer))
        say(f"MVT layer {layer.name}: planned ({time.time() - t1:.1f}s)")
    out = frames[0]
    for f in frames[1:]:
        out = out.unionByName(f)
    scratch = fq(c, "contours_tiles_scratch")
    spark.sql(f"DROP TABLE IF EXISTS {scratch}")
    try:
        out.write.mode("overwrite").saveAsTable(scratch)
        say(f"MVT pyramid rows: {spark.table(scratch).count()} ({time.time() - t0:.0f}s)")
        write_tileset(spark, gzip_tiles(spark.table(scratch).select("z", "x", "y", "mvt_bytes")), table, X.CONTOURS_TILESET, metadata=meta, tile_compression=TILE_COMPRESSION)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {scratch}")
    rows = spark.table(table).where(F.col("tileset") == X.CONTOURS_TILESET).groupBy("z").agg(F.count("*").alias("tiles"), F.sum(F.length("tile")).alias("bytes"), F.max(F.length("tile")).alias("largest")).orderBy("z").collect()
    for r in rows:
        say(f"ZOOM contours z{r.z}: {r.tiles} tiles, {r.bytes} bytes, largest {r.largest}")
    say(f"TILESET contours: {sum(r.tiles for r in rows)} tiles in {table} ({time.time() - t0:.0f}s)")
    path = f"{d['tiles']}/{X.CONTOURS_TILESET}.pmtiles"
    gbx_tiles_to_pmtiles(spark, table, path, tileset=X.CONTOURS_TILESET, metadata=meta)
    info = pmtiles_info(path)
    say(f"PMTILES {path}: {os.path.getsize(path)} bytes; header { {k: info[k] for k in ('tile_type', 'tile_compression', 'min_zoom', 'max_zoom', 'bounds', 'tile_count')} } layers {[m['id'] for m in info['metadata'].get('vector_layers', [])]}")
    check_contour_tiles(spark, table, info, sum(r.tiles for r in rows))
    return table


def line_sample(spark, table, set_name, n=X.VERTEX_SAMPLE):
    """`[(elev, wkb)]` of `n` lines of a set of `contours`, chosen by a hash of the id (the same every run)."""
    rows = spark.table(table).where(F.col("scope") == set_name).orderBy(F.xxhash64("contour_id")).limit(n).select("elev_m", F.call_function("st_asbinary", F.col("geom")).alias("wkb")).collect()
    return [(float(r.elev_m), bytes(r.wkb)) for r in rows]


def check_contours(spark, c, dem, zones, contours, isobands, cells=()):
    """Fail the task unless the contours and bands agree with the DEM, read independently with rasterio.

    1. Levels: for each set and area the heights are multiples of the interval with none missing, filling the DEM's range over the
       window (within one level at each end, for the pixel at a window's edge).
    2. Vertices: a sample of vertices of the lines, read against the DEM (the 10 m set) or the overview it was traced from (the 50 m
       set). An interior vertex lies on a cell edge, so its DEM height is the line's to within `VERTEX_TOLERANCE_M` (99% of them, and
       every one within half an interval); a line's two ends run half a pixel past the window's outermost centres, so they are
       held to half an interval. The interior vertices against a height shifted by a whole interval must FAIL, so the comparison can fail.
    3. Cells: each sampled basin line lies inside the box of its own cell (the cells overlap for the trace and are cut to their own
       boxes, so no stretch is drawn twice).
    4. Isobands: a point inside each sampled patch has a DEM height inside the patch's band; and, for each lease, the area of the
       patches is the area of the DEM pixels that fall in the breaks, within 1%.
    """
    import shapely

    for area, zone in zones.items():
        for set_name, interval, res in (("lease", X.LEASE_CONTOUR_INTERVAL_M, X.LEASE_RES_M),):
            lv = [r.elev_m for r in spark.table(contours).where((F.col("scope") == set_name) & (F.col("area") == area)).select("elev_m").distinct().collect()]
            lo, hi = X.dem_min_max(dem, zone.wkt, "EPSG:4326", res)
            ok, why = X.levels_check(lv, interval, lo, hi)
            say(f"CHECK contours {area} {interval:g} m: {why}")
            if not ok:
                raise RuntimeError(f"check failed: contour levels of {area}: {why}. Fix: read write_contours.")
    lv = [r.elev_m for r in spark.table(contours).where(F.col("scope") == "basin").select("elev_m").distinct().collect()]
    lo, hi = X.dem_min_max(dem, None, None, X.BASIN_CONTOUR_RES_M)
    ok, why = X.levels_check(lv, X.BASIN_CONTOUR_INTERVAL_M, lo, hi)
    say(f"CHECK contours basin {X.BASIN_CONTOUR_INTERVAL_M:g} m: {why}")
    if not ok:
        raise RuntimeError(f"check failed: contour levels of the basin: {why}. Fix: read write_contours.")
    for set_name, interval, level in (("lease", X.LEASE_CONTOUR_INTERVAL_M, None), ("basin", X.BASIN_CONTOUR_INTERVAL_M, 1)):
        sample = line_sample(spark, contours, set_name)
        for part, p99_max in (("interior", X.VERTEX_TOLERANCE_M), ("ends", None)):
            elev, pts = [], []
            for e, wkb in sample:
                vs = X.sample_vertices([wkb], per_line=2, part=part)
                elev += [e] * len(vs)
                pts += vs
            heights = X.dem_bilinear(dem, pts, crs="EPSG:4326", overview_level=level)
            ok, rep = X.vertex_check(elev, heights, interval, p99_max=p99_max)
            say(f"CHECK contours {set_name} {part} vertices: {rep['n']} of {len(sample)} lines, {rep['share']:.2%} within {interval / 2:g} m of their level, median {rep['median']:.4f} m, p99 {rep['p99']:.3f} m, max {rep['max']:.2f} m")
            if not ok:
                raise RuntimeError(f"check failed: {set_name} contour {part} vertices: {rep['share']:.2%} of {rep['n']} within {interval / 2:g} m of their level, p99 {rep['p99']:.3f} m (limit {p99_max}), max {rep['max']:.1f} m. Fix: read the contour step.")
            if part == "interior":
                bad_ok, bad = X.vertex_check([e + interval for e in elev], heights, interval, p99_max=p99_max)
                say(f"CHECK contours {set_name} control: levels shifted by one interval, {bad['share']:.2%} within tolerance (must fail)")
                if bad_ok:
                    raise RuntimeError("check failed: the vertex comparison passed for levels shifted by a whole interval, so it cannot fail.")
    check_cells(spark, contours, cells)
    check_cells_filled(spark, dem, contours, cells)
    # isobands: a point inside each sampled patch lies in its band
    for set_name, level in (("lease", None), ("basin", 2)):
        rows = spark.table(isobands).where(F.col("scope") == set_name).orderBy(F.xxhash64("band_id")).limit(X.VERTEX_SAMPLE).select("lower_m", "upper_m", F.call_function("st_asbinary", F.col("geom")).alias("wkb")).collect()
        pts = [(shapely.from_wkb(bytes(r.wkb)).representative_point().x, shapely.from_wkb(bytes(r.wkb)).representative_point().y) for r in rows]
        heights = X.dem_nearest(dem, pts, crs="EPSG:4326", overview_level=level)
        ok, rep = X.band_check([r.lower_m for r in rows], [r.upper_m for r in rows], heights)
        say(f"CHECK isobands {set_name}: {rep['n']} patches, {rep['share']:.2%} have their DEM height inside their band")
        if not ok:
            raise RuntimeError(f"check failed: only {rep['share']:.2%} of {rep['n']} {set_name} isoband patches hold DEM heights inside their band. Fix: read write_isobands.")
        shifted = X.band_check([r.lower_m + 400 for r in rows], [r.upper_m + 400 for r in rows], heights)
        if shifted[0]:
            raise RuntimeError("check failed: the band comparison passed for shifted bands, so it cannot fail.")
    for area, zone in zones.items():
        want = X.band_area_acres(dem, zone.wkt, X.LEASE_BREAKS)
        got = float(spark.table(isobands).where((F.col("scope") == "lease") & (F.col("area") == area)).agg(F.sum("area_acres")).collect()[0][0])
        say(f"CHECK isobands {area}: patches cover {got:.1f} acres, DEM pixels in the breaks {want:.1f} acres, difference {abs(got - want) / want:.3%}")
        if abs(got - want) > 0.01 * want:
            raise RuntimeError(f"check failed: the {area} isoband patches cover {got:.1f} acres, the DEM pixels in the breaks {want:.1f} (limit 1%). Fix: read write_isobands.")


def check_cells_filled(spark, dem, contours, cells):
    """Fail when a basin cell has no line though its DEM crosses a level of 50 m: a window the contour call could not trace gives NULL,
    and its lines would be missing without a word. A cell that is flat to within one interval has none, and is right to."""
    counts = {r.area: r["count"] for r in spark.table(contours).where(F.col("scope") == "basin").groupBy("area").count().collect()}
    ranges = {c.area: X.dem_min_max(dem, c.geom, c.crs, c.res) for c in cells if c.scope == "basin"}
    empty = X.empty_cells(cells, counts, ranges)
    blank = sum(1 for r in ranges.values() if r is None)
    flat = sum(1 for c in cells if c.scope == "basin" and not counts.get(c.area)) - len(empty) - blank
    say(f"CHECK contours cells filled: {len(ranges)} basin cells, {len(counts)} with lines, {blank} with no height, {flat} flat to within {X.BASIN_CONTOUR_INTERVAL_M:g} m, {len(empty)} empty though the DEM crosses a level")
    if empty:
        raise RuntimeError(f"check failed: {len(empty)} basin cells have no contour line though their DEM crosses a level, for example {empty[0][0]} ({empty[0][1]:.0f} to {empty[0][2]:.0f} m). Fix: read the job log for a window the contour call could not trace.")


def check_cells(spark, contours, cells, max_lines=20000):
    """Every basin line that meets a join between two cells (the strip of two overview pixels on each side) lies inside its own cell's box,
    and no two cells draw the same stretch: the length in which stretches of different cells lie on one another is nil."""
    import functools
    import operator

    import pyproj
    import shapely
    from shapely.geometry import box as shp_box
    from shapely.ops import transform as shp_transform

    boxes = {k.area: tuple(float(v) for v in k.clip.split(",")) for k in cells if k.clip}
    strips = X.join_strips(boxes, 2 * X.BASIN_CONTOUR_RES_M)
    if not strips:
        return
    to_ll = pyproj.Transformer.from_crs(X.DEM_CRS, "EPSG:4326", always_xy=True).transform
    to_utm = pyproj.Transformer.from_crs("EPSG:4326", X.DEM_CRS, always_xy=True).transform
    hit = functools.reduce(
        operator.or_,
        [F.call_function("st_intersects", F.col("geom"), F.call_function("st_geomfromwkt", F.lit(shp_transform(to_ll, shp_box(*sb)).wkt), F.lit(4326))) for sb in strips],
    )
    rows = spark.table(contours).where((F.col("scope") == "basin") & hit).select("area", "elev_m", F.call_function("st_asbinary", F.col("geom")).alias("wkb")).limit(max_lines + 1).collect()
    if len(rows) > max_lines:
        raise RuntimeError(f"check failed: more than {max_lines} basin lines meet a join. Fix: raise max_lines of check_cells.")
    pieces = [(r.area, r.elev_m, shp_transform(to_utm, shapely.from_wkb(bytes(r.wkb)))) for r in rows]
    outside = [a for a, _, g in pieces if not X.inside_box(g.bounds, boxes[a])]
    overlap = X.stretch_overlap_m(pieces)
    say(f"CHECK contours cells: {len(pieces)} lines meet a join ({len(strips)} strips), {len(outside)} outside their own cell's box, {overlap:.2f} m of stretch drawn by two cells")
    if not pieces:
        raise RuntimeError("check failed: no basin line meets a join, so the check looked at nothing. Fix: read contour_cells.")
    if outside or overlap > 1.0:
        raise RuntimeError(f"check failed: {len(outside)} basin contour lines reach outside their cell's own box and {overlap:.1f} m of stretch is drawn by two cells. Fix: read contour_rows.")


def check_contour_tiles(spark, table, info, n_tiles):
    """The archive is MVT with gzip and holds the tiles of the table; a tile of each layer decodes, with the properties the layer names."""
    import gzip

    import mapbox_vector_tile

    if info["tile_type"] != "mvt" or info["tile_compression"] != "gzip" or info["tile_count"] != n_tiles:
        raise RuntimeError(f"check failed: the contours archive is {info['tile_type']} {info['tile_compression']} with {info['tile_count']} tiles, expected mvt gzip with {n_tiles}.")
    want = {m["id"] for m in X.vector_layers_metadata()}
    seen = {}
    rows = spark.table(table).where(F.col("tileset") == X.CONTOURS_TILESET).orderBy(F.xxhash64("tile_id")).select("z", "x", "y", "tile").limit(400).collect()
    for r in rows:
        dec = mapbox_vector_tile.decode(gzip.decompress(bytes(r.tile)))
        for name, layer in dec.items():
            seen.setdefault(name, 0)
            seen[name] += len(layer["features"])
            for f in layer["features"][:3]:
                if name.startswith("contour") and (f["properties"]["elev"] % f["properties"]["interval"] != 0):
                    raise RuntimeError(f"check failed: a {name} feature has elev {f['properties']['elev']}, not a multiple of {f['properties']['interval']}.")
    say(f"CHECK contour tiles: decoded {len(rows)} tiles, features by layer {seen}")
    if set(seen) != want:
        raise RuntimeError(f"check failed: the sampled tiles hold layers {sorted(seen)}, expected {sorted(want)}.")


# --- F. area products ----------------------------------------------------------------------------------------------------------

def products_root(c):
    return f"/Volumes/{c['catalog']}/{c['schema']}/{X.PRODUCTS_VOLUME}"


def ensure_products_volume(spark, c):
    """The managed Volume `products` of the schema, made when it is not there."""
    spark.sql(f"CREATE VOLUME IF NOT EXISTS `{c['catalog']}`.`{c['schema']}`.`{X.PRODUCTS_VOLUME}` COMMENT 'Raster products clipped to an area of interest, one COG for each file: <aoi_name>/naip.tif and <aoi_name>/dem.tif'")
    if not os.path.isdir(products_root(c)):
        raise RuntimeError(f"{products_root(c)} is not there after CREATE VOLUME. Fix: check the privileges on the schema.")


def naip_for(spark, c, name, wkt):
    """`(year, files, note)`: the newest NAIP flight over the lease and its files. From the landed `raw/naip/<year>/` and the change act's
    `raw/naip_change/<window>/<year>/`, else from `raw/naip_aoi/<name>/<year>/`, else fetched there (`naip` was landed over the hero area only)."""
    from databricks.labs.gbx.ds._listing import list_files

    d = dirs(c)
    files = []
    window = "pad_window" if name == "hero" else name  # the change act's folder of the lease
    for folder in (f"{d['raw']}/naip", f"{d['raw']}/naip_change/{window}", f"{d['raw']}/naip_aoi/{name}"):
        if os.path.isdir(folder):
            files += list_files(folder, r".*\.tiff?$", recursive=True, raise_on_empty=False)
    year, kept, note = X.naip_choice(files, wkt)
    if kept:
        return year, kept, note
    from databricks.labs.gbx.sample import NaipDownloader
    from shapely import wkt as shp_wkt

    x0, y0, x1, y1 = shp_wkt.loads(wkt).buffer(0.002).bounds
    dl = NaipDownloader()
    years = sorted({r["year"] for r in dl.discover((x0, y0, x1, y1), spark=spark).select("year").distinct().collect() if r["year"]})
    if not years:
        raise RuntimeError(f"no NAIP item over the {name} lease. Fix: NAIP has no flight there; leave the product out.")
    out = f"{d['raw']}/naip_aoi/{name}/{years[-1]}"
    say(f"NAIP {name}: none landed over the lease; fetching the {years[-1]} flight (flights: {years}) to {out}")
    rows = dl.download((x0, y0, x1, y1), out, year=years[-1], max_mpp=None, spark=spark).collect()
    bad = [r for r in rows if not r.is_out_file_valid]
    if bad or not rows:
        raise RuntimeError(f"{len(bad)} of {len(rows)} NAIP files did not download as valid files. Fix: run the step again.")
    files = list_files(f"{d['raw']}/naip_aoi/{name}", r".*\.tiff?$", recursive=True)
    year, kept, note = X.naip_choice(files, wkt)
    if not kept:
        raise RuntimeError(f"the NAIP files fetched for the {name} lease do not cover it. Fix: read the fetch.")
    return year, kept, note + " (fetched for this lease)"


def dem_product(spark, c, name, wkt):
    """The DEM clipped to the lease as a COG: `gbx_rst_clip` of a window, `gbx_rst_cog_convert`. A lease of 10 m pixels is far under the tile cap."""
    from databricks.labs.gbx.rasterx import functions as rx

    dem = f"{dirs(c)['cogs']}/dem_10m.cog"
    tile = rx.rst_fromfile(F.lit(dem), None, F.lit(wkt), F.lit("EPSG:4326"), F.lit(10.0))
    cog = rx.rst_cog_convert(rx.rst_clip(tile, F.lit(wkt), F.lit(True), F.lit("EPSG:4326")))
    row = spark.range(1).select(cog.alias("t")).collect()[0].t
    if row is None:
        raise RuntimeError(f"the DEM clip of the {name} lease came back empty. Fix: the lease must lie inside the DEM.")
    return write_tif(bytes(row["raster"]), f"{products_root(c)}/{name}/dem.tif")


def naip_product(spark, c, name, wkt, files):
    """The NAIP of the lease as a COG. The lease is 6,000+ pixels square with 4 bands, over the 64 MiB a task decodes, so it is cut into
    2,048-pixel chunks: each is read from a VRT of the files, clipped by the lease and written as a GeoTIFF; a VRT joins the chunks and
    the preparer makes the COG."""
    import shutil

    from databricks.labs.gbx import manager
    from databricks.labs.gbx.ds._mosaic import mint_vrt
    from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir
    from databricks.labs.gbx.rasterx import functions as rx
    from databricks.labs.gbx.ds._listing import list_files

    work = f"{products_root(c)}/.work_{name}"
    shutil.rmtree(work, ignore_errors=True)
    os.makedirs(work, exist_ok=True)
    scratch = new_local_temp_dir("strata_products_")
    try:
        vrt = mint_vrt(files, out=f"{work}/naip.vrt")
        chunks = X.chunk_windows(vrt, wkt, "EPSG:4326")
        say(f"NAIP {name}: {len(files)} files -> {vrt}; {len(chunks)} chunk(s) of up to {X.PRODUCT_CHUNK_PX} pixels")
        manager.register_sources(spark, only=["gtiff_gbx"])
        rows = [(f"naip_r{r:03d}_c{cc:03d}", g) for r, cc, g in chunks]
        df = spark.createDataFrame(rows, "source string, geom string").repartition(len(rows), "source")
        tile = rx.rst_fromfile(F.lit(vrt), None, F.col("geom"), F.lit(X.DEM_CRS), None)
        clipped = rx.rst_clip(tile, F.lit(wkt), F.lit(True), F.lit("EPSG:4326"))
        df.select("source", clipped.alias("tile")).where(F.col("tile").isNotNull()).write.format("gtiff_gbx").mode("overwrite").save(f"{work}/chunks")
        pieces = list_files(f"{work}/chunks", r".*\.tiff?$")
        say(f"NAIP {name}: {len(pieces)} chunk(s) written")
        out_dir = f"{products_root(c)}/{name}"
        os.makedirs(out_dir, exist_ok=True)
        cog = R.mosaic_to_cog(pieces, out_dir, "naip", scratch, resampling="AVERAGE")
        target = f"{out_dir}/naip.tif"
        os.replace(cog, target)
        return target
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
        shutil.rmtree(work, ignore_errors=True)


def build_products(spark, c):
    ensure_products_volume(spark, c)
    dem_src = f"{dirs(c)['cogs']}/dem_10m.cog"
    dem_facts = X.raster_facts(dem_src)
    rows, expected = [], {}
    for name, wkt in AOI_WKTS.items():
        t0 = time.time()
        dem = dem_product(spark, c, name, wkt)
        say(f"PRODUCT {name} dem: {dem} {os.path.getsize(dem)} bytes ({time.time() - t0:.1f}s)")
        rows.append((name, "dem", dem, None, None, str(X.dem_product_call(dem_src, wkt))))
        expected[(name, "dem")] = (dem_facts["crs"], X.LEASE_RES_M)  # the DEM's own CRS, at the pixel size asked of the window
        t0 = time.time()
        year, files, note = naip_for(spark, c, name, wkt)
        say(f"PRODUCT {name} naip: {note}")
        naip = naip_product(spark, c, name, wkt, files)
        say(f"PRODUCT {name} naip: {naip} {os.path.getsize(naip)} bytes ({time.time() - t0:.1f}s)")
        rows.append((name, "naip", naip, year, note, str(X.naip_product_call(files, wkt))))
        expected[(name, "naip")] = X.naip_source_facts(files)  # the CRS and pixel size of the NAIP files it was cut from
    table = write_products_table(spark, c, rows)
    check_products(spark, c, table, expected)
    return table


def write_products_table(spark, c, rows):
    """`aoi_products`: one row for each product file."""
    from _geo import PRODUCT

    data = []
    for name, kind, path, vintage, note, call in rows:
        f = X.raster_facts(path)
        data.append((name, kind, path, int(os.path.getsize(path)), f["crs"], float(f["res"][0]), int(f["width"]), int(f["height"]), f["bbox_wkb"], int(vintage) if vintage else None, note, call))
    df = spark.createDataFrame(data, "aoi_name string, kind string, path string, bytes long, crs string, pixel_size_m double, width int, height int, bbox_wkb binary, vintage int, note string, gbx_call string")
    df = df.select("aoi_name", "kind", "path", "bytes", "crs", "pixel_size_m", "width", "height", PRODUCT.from_wkb(F.col("bbox_wkb"), F.lit(4326)).alias("bbox"), "vintage", "note", "gbx_call", F.current_timestamp().alias("created_at"))
    table = fq(c, "aoi_products")
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
    comment(spark, table, "Raster products clipped to the preset areas of interest, each one a Cloud Optimized GeoTIFF in the Volume products: the newest NAIP flight (naip) and the 10 m DEM (dem) of each lease. One row for each file; the Files API serves path. A plain table, Lakehouse//RT reads it.")
    cols = {
        "aoi_name": "hero or escarpment", "kind": "naip (aerial imagery, 4 bands) or dem (elevation in metres)", "path": "Volume path of the COG", "bytes": "Size of the file in bytes",
        "crs": "Coordinate reference system of the file", "pixel_size_m": "Pixel size in metres", "width": "Width in pixels", "height": "Height in pixels",
        "bbox": "Bounding box of the file as a GEOMETRY(4326)", "vintage": "Year of the NAIP flight; NULL for the DEM", "note": "Which files the product was made from",
        "gbx_call": "The GeoBrix calls that made the file", "created_at": "When the row was written",
    }
    for col, text in cols.items():
        column_comment(spark, table, col, text)
    say(f"PRODUCTS {table}: {len(data)} rows")
    return table


def check_products(spark, c, table, expected):
    """Fail the task unless every product file is a valid COG that covers its lease, has the CRS and pixel size of its sources, and holds data.

    `expected` is `{(aoi_name, kind): (crs, pixel size)}` from the source rasters, not from the products or the table, so a product made
    at the wrong pixel size or in the wrong CRS fails here. The table's own `crs`, `pixel_size_m` and `bytes` are checked against the file.
    """
    rows = [r.asDict() for r in spark.table(table).select("aoi_name", "kind", "path", "bytes", "crs", "pixel_size_m").collect()]
    if len(rows) != 2 * len(AOI_WKTS):
        raise RuntimeError(f"check failed: {len(rows)} product rows, expected {2 * len(AOI_WKTS)}.")
    for r, (aoi, kind, problems, facts) in zip(rows, X.products_problems(rows, AOI_WKTS, expected)):
        if facts and (r["crs"] != facts["crs"] or abs(r["pixel_size_m"] - facts["res"][0]) > 1e-9):
            problems.append(f"the table says {r['crs']} at {r['pixel_size_m']} m, the file {facts['crs']} at {facts['res'][0]} m")
        want = expected.get((aoi, kind))
        say(f"CHECK product {aoi} {kind}: {r['bytes']} bytes, {facts.get('width')}x{facts.get('height')} px, {facts.get('count')} band(s), {facts.get('crs')} at {facts.get('res', (0,))[0]:g} m (sources: {want}), {facts.get('filled', 0):.1%} filled, problems: {problems or 'none'}")
        if problems:
            raise RuntimeError(f"check failed: product {r['path']}: {problems}. Fix: read the product step.")


# --- the view of the tile tables ------------------------------------------------------------------------------------------------


def publish_view(spark, c, expect=()):
    """`CREATE OR REPLACE VIEW tiles` over every tile table that exists (the raster task's view, with the terrain table added), so the
    view lists the terrain, viewshed and contour tilesets as soon as they are written. It fails when a tileset in `expect` is missing."""
    tables = [t for t in (*T.TABLE_OF_TYPE.values(), T.TERRAIN_TABLE) if spark.catalog.tableExists(fq(c, t))]
    spark.sql(T.tiles_view_sql(c["catalog"], c["schema"], tables))
    rows = spark.table(f"{c['catalog']}.{c['schema']}.tiles").groupBy("tileset", "tile_type", "encoding").count().orderBy("tileset").collect()
    for r in rows:
        say(f"VIEW tiles: {r.tileset} {r.tile_type} {r.encoding or '-'} {r['count']} tiles")
    missing = sorted(set(expect) - {r.tileset for r in rows})
    if missing:
        raise RuntimeError(f"check failed: the view tiles lists {[r.tileset for r in rows]}, without {missing}. Fix: run the step that writes them.")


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
    if "viewshed" in steps:
        build_viewshed(spark, c)
    if "contours" in steps:
        build_contours(spark, c)
    if "products" in steps:
        build_products(spark, c)
    tilesets = [t for t in ("terrain", "viewshed", "contours") if t in steps]
    if "view" in steps or tilesets:
        publish_view(spark, c, expect=tilesets)
    say(f"DONE in {time.time() - t_all:.0f}s")


if __name__ == "__main__":
    main()
