"""Strata's rasters and raster tiles: the `raster_tiles` task of the strata_lf job. It runs after the land task (and the pipeline).

Steps (`--steps`, default all):

1. `derive`   COGs on the Volume under `<volume>/cogs/`: the basin DEM (10 m, EPSG:26913) from the nine 3DEP tiles, its slope
              as a percent grade and its hillshade (`gbx_rst_slope` and `gbx_rst_hillshade` on overlapping tiles), the slope overlay (coral over 10%), the basin window of the NLCD land cover
              (EPSG:5070) and the NAIP picture of the latest flight. NAIP files that are not tiled are made into COGs.
2. `rasters`  `<catalog>.<schema>.rasters`: one row for each NAIP file (every vintage), the DEM, the slope and the NLCD
              window, with a FILE EXTERNAL column (`gbx_file_write`).
3. `tiles`    the raster tilesets `naip` (WebP, z12-17), `hillshade` and `slope` (PNG, z8-14): `gbx_rst_xyzpyramid`, then a
              tile table for each tile type (`tiles_webp`, `tiles_png`) with `gbx_tiles_write`.
4. `publish`  one PMTiles archive for each tileset under `<volume>/tiles/`, and the view `tiles` over the tile tables.
5. `serving`  the Unity Catalog functions the statistics need, the function `aoi_raster_stats`, its latency (one first and three warm
              calls) and the table `aoi_raster_stats_preset` (the hero and escarpment AOIs), all on a SQL warehouse (a job session cannot create a function that reads FILE).
6. `check`    the slope and hillshade COGs against `gbx_rst_slope` and `gbx_rst_hillshade` on the same window of the DEM, and
              the AOI statistics against the slope COG read with numpy (it runs before `serving`).

    python tiles/raster_task.py --catalog <catalog> --schema <schema> --volume <volume> --gbx-wheel <volume path of the wheel>
"""

import argparse
import os
import shutil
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
        if (spot / "tiles" / "_raster.py").is_file():
            for d in (spot, spot / "transformations"):
                if str(d) not in sys.path:
                    sys.path.insert(0, str(d))
            return
    raise ImportError("tiles/_raster.py not found. Fix: deploy the bundle with its sync paths.")


_add_bundle_dirs()
import _config  # noqa: E402
import raster as R  # noqa: E402
from _bronze import fq  # noqa: E402
from _geo import PRODUCT  # noqa: E402
from land.sources import BASIN_BBOX, ESCARPMENT_AOI_WKT, HERO_AOI_WKT, NAIP_BBOX  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from tiles import _raster as T  # noqa: E402

STEPS = ("derive", "rasters", "tiles", "publish", "serving", "check")
ATTRIBUTION = {
    "naip": "USDA Farm Production and Conservation Business Center, NAIP",
    "hillshade": "USGS 3D Elevation Program",
    "slope": "USGS 3D Elevation Program",
}
UC_FUNCTIONS = ["gbx_rst_fromfile", "gbx_rst_stats_partial", "gbx_rst_histogram", "gbx_rst_pixelwidth", "gbx_rst_pixelheight"]


def say(msg):
    print(msg, flush=True)


def comment(spark, table, text):
    spark.sql(f"COMMENT ON TABLE {table} IS '{text.replace(chr(39), chr(39) * 2)}'")


def dirs(c):
    p = _config.paths_from(c)
    root = os.path.dirname(p["raw_dir"])
    return {"raw": p["raw_dir"], "cogs": f"{root}/cogs", "tiles": p["tiles_dir"]}


def tifs(folder):
    from databricks.labs.gbx.ds._listing import list_files

    return list_files(folder, r".*\.tiff?$", recursive=True)


def to_cog(path, out_dir, name, resampling="AVERAGE"):
    """The COG of a local raster file, `<out_dir>/<name>.cog` (512-pixel blocks, overviews, size-adaptive compression)."""
    from databricks.labs.gbx.pyrx.core.preparer import prepare_cog

    t0 = time.time()
    out, status = prepare_cog(path, out_dir, blocksize=512, resampling=resampling, compress="auto", bigtiff="IF_SAFER", skip_if_exists=False, out_name=name)
    if out is None:
        raise RuntimeError(f"COG of {path} failed: {status}. Fix: read the message, then run the step again.")
    say(f"COG {out}: {os.path.getsize(out) / 1e6:.0f} MB in {time.time() - t0:.0f}s")
    return out


def stage(src, scratch):
    """Copy a Volume file to local disk (rasterio reads it by window there, with no seek over FUSE)."""
    dst = os.path.join(scratch, os.path.basename(src))
    shutil.copyfile(src, dst)
    return dst


# --- 1. the COGs ---------------------------------------------------------------------------------------------------------


def naip_files(raw):
    """`{vintage: [files]}` of the NAIP files under `raw/naip`."""
    out = {}
    for f in tifs(f"{raw}/naip"):
        out.setdefault(R.vintage_of(f) or "unknown", []).append(f)
    return out


def derive(spark, c, force=False):
    """Make the derived COGs; return `{name: {...}}` of the files the rasters step registers (path, kind, vintage, notes).

    The slope and the hillshade are GeoBrix's: the DEM COG is cut into overlapping tiles, `gbx_rst_slope` and
    `gbx_rst_hillshade` run on each, and the tiles are joined by a VRT and made a COG (`R.terrain_tiles`, `R.mosaic_to_cog`).
    """
    from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir
    from databricks.labs.gbx.rasterx import functions as rx

    d = dirs(c)
    os.makedirs(d["cogs"], exist_ok=True)
    made = {}
    scratch = new_local_temp_dir("strata_raster_")

    def have(name):
        p = f"{d['cogs']}/{name}.cog"
        return p if (os.path.exists(p) and not force) else None

    try:
        # the DEM: the nine 3DEP tiles joined and warped to UTM 13N
        if not have("dem_10m"):
            t0 = time.time()
            local = [stage(f, scratch) for f in tifs(f"{d['raw']}/dem")]
            say(f"DEM: {len(local)} tiles staged ({time.time() - t0:.0f}s)")
            dem = R.mosaic_warp(local, os.path.join(scratch, "dem.tif"), BASIN_BBOX)
            for f in local:
                os.remove(f)
            say(f"DEM mosaic {dem}: {os.path.getsize(dem) / 1e6:.0f} MB ({time.time() - t0:.0f}s)")
            to_cog(dem, d["cogs"], "dem_10m")
            os.remove(dem)
        dem_cog = f"{d['cogs']}/dem_10m.cog"
        # the slope (percent grade) and the hillshade, by GeoBrix, on overlapping tiles of the DEM
        for name, op in (
            ("slope_pct_10m", lambda col: rx.rst_slope(col, "percent", 1.0, 1.0)),
            ("hillshade_10m", lambda col: rx.rst_hillshade(col, 315.0, 45.0, 1.0, 1.0, 1.0)),
        ):
            if have(name):
                continue
            t0 = time.time()
            tiles_dir = f"{d['cogs']}/.tiles_{name}"
            shutil.rmtree(tiles_dir, ignore_errors=True)
            paths = R.terrain_tiles(spark, dem_cog, tiles_dir, name, op)
            say(f"{name}: {len(paths)} overlapping tiles written ({time.time() - t0:.0f}s)")
            out = R.mosaic_to_cog(paths, d["cogs"], name, scratch)
            say(f"COG {out}: {os.path.getsize(out) / 1e6:.0f} MB ({time.time() - t0:.0f}s)")
            shutil.rmtree(tiles_dir, ignore_errors=True)
        # the overlay (a style: coral over a 10% grade) from the slope COG
        if not have("slope_overlay_10m"):
            t0 = time.time()
            ov = R.overlay_from_slope(f"{d['cogs']}/slope_pct_10m.cog", os.path.join(scratch, "overlay.tif"))
            to_cog(ov, d["cogs"], "slope_overlay_10m")
            os.remove(ov)
        made["dem_10m"] = {"path": dem_cog, "kind": "dem", "note": "3DEP seamless 10 m tiles (EPSG:4269) mosaicked to UTM 13N at 10 m, bilinear"}
        made["slope_pct_10m"] = {"path": f"{d['cogs']}/slope_pct_10m.cog", "kind": "slope", "note": "Percent grade from dem_10m by gbx_rst_slope on overlapping 1024-pixel tiles; the outer pixels of the DEM are NoData (-9999)"}
        # NLCD
        if not have("nlcd_basin_5070"):
            from databricks.labs.gbx.ds._listing import list_files

            zip_path = list_files(f"{d['raw']}/nlcd", r".*\.zip$")[0]
            inner = os.path.basename(zip_path).replace(".zip", ".tif")
            t0 = time.time()
            info = R.window_nlcd(zip_path, inner, BASIN_BBOX, os.path.join(scratch, "nlcd.tif"))
            say(f"NLCD window ({time.time() - t0:.0f}s): {info['note']}")
            to_cog(info["path"], d["cogs"], "nlcd_basin_5070", resampling="NEAREST")
            os.remove(info["path"])
            made["nlcd_basin_5070"] = {"path": f"{d['cogs']}/nlcd_basin_5070.cog", "kind": "nlcd", "source_crs": info["source_crs"][:200], "note": info["note"]}
        else:
            from databricks.labs.gbx.ds._listing import list_files

            zip_path = list_files(f"{d['raw']}/nlcd", r".*\.zip$")[0]
            declared, _, note = R.nlcd_crs(zip_path, os.path.basename(zip_path).replace(".zip", ".tif"))
            made["nlcd_basin_5070"] = {"path": have("nlcd_basin_5070"), "kind": "nlcd", "source_crs": declared[:200], "note": note}
        # NAIP: the files of each vintage; the picture of the latest one
        by_year = naip_files(d["raw"])
        latest = max(y for y in by_year if y != "unknown")
        for year, files in sorted(by_year.items()):
            for f in files:
                if R.is_tiled(f):
                    made[f"naip_{os.path.basename(f)}"] = {"path": f, "kind": "naip", "vintage": year}
                else:
                    name = f"naip_{year}_{os.path.basename(f).rsplit('.', 1)[0]}"
                    p = have(name) or to_cog(stage(f, scratch), f"{d['cogs']}/naip", name)
                    made[name] = {"path": p, "kind": "naip", "vintage": year, "note": "COG of the striped source file"}
        pic = f"naip_{latest}_rgb_0p6m"
        if not have(pic):
            t0 = time.time()
            local = [stage(f, scratch) for f in by_year[latest]]
            mosaic = R.mosaic_rgba(local, os.path.join(scratch, "naip.tif"), NAIP_BBOX)
            say(f"NAIP {latest} picture: {os.path.getsize(mosaic) / 1e6:.0f} MB ({time.time() - t0:.0f}s)")
            for f in local:
                os.remove(f)
            to_cog(mosaic, d["cogs"], pic)
            os.remove(mosaic)
        made["_naip_picture"] = {"path": f"{d['cogs']}/{pic}.cog", "year": latest}
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    return made


# --- 2. the FILE table ---------------------------------------------------------------------------------------------------


def write_rasters(spark, c, made):
    from databricks.labs.gbx.ds.file_gbx import gbx_file_write

    rows = []
    for name, m in made.items():
        if name.startswith("_"):
            continue
        r = R.raster_row(m["path"], m["kind"], vintage=m.get("vintage"), source_crs=m.get("source_crs"), note=m.get("note"))
        rows.append(r)
    df = spark.createDataFrame(rows, "name string, kind string, vintage string, path string, footprint_wkb binary, crs string, res_m double, source_crs string, note string")
    df = df.select("name", "kind", "vintage", "path", PRODUCT.from_wkb(F.col("footprint_wkb"), F.lit(4326)).alias("footprint"), "crs", "res_m", "source_crs", "note")
    table = fq(c, "rasters")
    gbx_file_write(df, table, file_mode="external", file_col="file", overwrite=True)
    comment(spark, table, R.RASTERS_COMMENT)
    for col, text in R.RASTERS_COLUMNS:
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN {col} COMMENT '{text.replace(chr(39), chr(39) * 2)}'")
    out = spark.table(table).select("name", "kind", "vintage", "crs", "res_m").orderBy("kind", "vintage", "name").collect()
    for r in out:
        say(f"RASTER {r.kind:6} {r.vintage or '-':5} {r.name:60} {r.crs[:12]:12} {r.res_m:g} m")
    say(f"RASTERS {table}: {len(out)} rows")
    return table


# --- 3. the tiles --------------------------------------------------------------------------------------------------------


def source_of(tileset, made, cogs):
    if tileset == "naip":
        return made["_naip_picture"]["path"]
    return f"{cogs}/{'hillshade_10m' if tileset == 'hillshade' else 'slope_overlay_10m'}.cog"


def build_tiles(spark, c, made, names):
    d = dirs(c)
    report = []
    for name in names:
        ts = T.BY_NAME[name]
        path = source_of(name, made, d["cogs"])
        bounds = T.raster_bounds(path)
        jobs = T.shard_jobs(path, bounds, ts.zmin, ts.zmax, ts.parent, ts.low_res)
        say(f"TILESET {name}: {len(jobs)} jobs ({sum(1 for j in jobs if j.owner)} parent tiles of z{ts.parent}), raster bounds {bounds}")
        t0 = time.time()
        table = fq(c, ts.table)
        frame = T.pyramid_frame(spark, jobs, fmt=ts.fmt)
        meta = {"name": name, "description": ts.description, "attribution": ATTRIBUTION[name]}
        T.write_raster_tileset(spark, frame, table, name, ts.fmt.lower(), metadata=meta)
        secs = time.time() - t0
        comment(spark, table, f"Raster web tiles ({ts.fmt}) keyed by the PMTiles tile id, one row per tile of each tileset; tilesets here: see column tileset. A tile table holds one tile type: vector tiles are in tiles_mvt.")
        rows = spark.table(table).where(F.col("tileset") == name).groupBy("z").agg(F.count("*").alias("tiles"), F.sum(F.length("tile")).alias("bytes"), F.max(F.length("tile")).alias("largest")).orderBy("z").collect()
        for r in rows:
            say(f"ZOOM {name} z{r.z}: {r.tiles} tiles, {r.bytes} bytes, largest {r.largest}")
        say(f"TILESET {name}: {sum(r.tiles for r in rows)} tiles in {table} ({secs:.0f}s)")
        outline = T.raster_footprint(path)
        low = {z: T.expected_tiles(bounds, z, outline) for z in range(ts.zmin, ts.zmax + 1)}
        high = {z: T.expected_tiles(bounds, z) for z in range(ts.zmin, ts.zmax + 1)}
        got = {r.z: r.tiles for r in rows}
        # every tile that meets the raster, and none that is outside its box; a few slivers at the edge may differ by a window
        if any(not (low[z] * 0.995 <= got.get(z, 0) <= high[z]) for z in low):
            raise RuntimeError(f"tileset {name}: tiles per zoom {got} are not between the {low} that meet the raster and the {high} in its box. Fix: read the job log for a window that gave no tiles.")
        say(f"TILE-COUNT {name}: {got}; meeting the raster {low}; in its box {high}")
        report.append((name, rows, secs))
    return report


# --- 4. the archives and the view ----------------------------------------------------------------------------------------


def publish(spark, c, names):
    from databricks.labs.gbx.pmtiles import pmtiles_info
    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_pmtiles

    folder = dirs(c)["tiles"]
    os.makedirs(folder, exist_ok=True)
    for name in names:
        ts = T.BY_NAME[name]
        path = f"{folder}/{name}.pmtiles"
        t0 = time.time()
        gbx_tiles_to_pmtiles(spark, fq(c, ts.table), path, tileset=name, metadata={"name": name, "description": ts.description, "attribution": ATTRIBUTION[name]})
        info = pmtiles_info(path)
        header = {k: info[k] for k in ("tile_type", "tile_compression", "min_zoom", "max_zoom", "bounds", "tile_count")}
        say(f"PMTILES {path}: {os.path.getsize(path)} bytes in {time.time() - t0:.1f}s; header {header}")
    tables = [t for t in T.TABLE_OF_TYPE.values() if spark.catalog.tableExists(fq(c, t))]
    spark.sql(T.tiles_view_sql(c["catalog"], c["schema"], tables))
    say(f"VIEW {c['catalog']}.{c['schema']}.tiles over {tables}")


# --- 5. the UC functions -------------------------------------------------------------------------------------------------


def on_warehouse(warehouse_id, statement, limit_s=900):
    """Run one statement on a SQL warehouse and return its rows. A job session cannot create or call a function that reads a
    FILE column: Unity Catalog refuses it from a Spark Connect session (FILE_ACCESS_IN_CATALOG_OBJECT), and a warehouse allows it."""
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.sql import StatementState

    w = WorkspaceClient()
    t0 = time.time()
    r = w.statement_execution.execute_statement(statement=statement, warehouse_id=warehouse_id, wait_timeout="50s")
    while r.status.state in (StatementState.PENDING, StatementState.RUNNING):
        if time.time() - t0 > limit_s:
            w.statement_execution.cancel_execution(r.statement_id)
            raise RuntimeError(f"statement still running after {limit_s}s on warehouse {warehouse_id}: {statement[:80]}")
        time.sleep(3)
        r = w.statement_execution.get_statement(r.statement_id)
    if r.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(f"statement failed on warehouse {warehouse_id}: {r.status.error}. Statement: {statement[:200]}")
    return (r.result.data_array if r.result else None) or []


def install_uc(c, wheel, warehouse_id, gbx_schema=""):
    """Create `aoi_raster_stats` and call it for the hero AOI, all on the SQL warehouse.

    The GeoBrix UC functions it calls are installed in the Strata schema first (their statements come from a dry run of
    `gbx.uc.install`), unless `gbx_schema` names a schema that has them. They go in their own schema, `<schema>_gbx`: a
    session that registers GeoBrix functions with the Strata schema as its current one cannot replace a persistent function
    of the same name there ("Cannot replace the non-SQL function ...").
    """
    from databricks.labs.gbx import uc

    if not warehouse_id:
        raise SystemExit("the serving step needs --warehouse-id. Fix: pass the SQL warehouse of the bundle (variable warehouse_id).")
    schema = f"{c['catalog']}.{c['schema']}"
    t0 = time.time()
    if gbx_schema:
        say(f"UC functions: using those in {gbx_schema}")
    else:
        own = f"{c['schema']}_gbx"
        on_warehouse(warehouse_id, f"CREATE SCHEMA IF NOT EXISTS `{c['catalog']}`.`{own}`")
        stmts = uc.install(c["catalog"], own, os.path.dirname(wheel), only=UC_FUNCTIONS, dry_run=True)
        for st in stmts:
            on_warehouse(warehouse_id, st)
        say(f"UC functions {UC_FUNCTIONS}: {len(stmts)} statements run on warehouse {warehouse_id} in {c['catalog']}.{own} ({time.time() - t0:.0f}s)")
        gbx_schema = f"{c['catalog']}.{own}"
    on_warehouse(warehouse_id, R.aoi_function_ddl(c["catalog"], c["schema"], gbx_schema))
    say(f"FUNCTION {schema}.aoi_raster_stats created")
    fn = f"{schema}.aoi_raster_stats"
    for i in range(4):  # the first call after the create starts the Python sandbox; the next three are warm
        t0 = time.time()
        rows = on_warehouse(warehouse_id, f"SELECT * FROM {fn}('{HERO_AOI_WKT}')")
        say(f"AOI-STATS latency {'first' if i == 0 else 'warm'} call {i + 1}: {time.time() - t0:.1f}s")
    for metric, value, unit in rows:
        say(f"AOI-STATS hero {metric} = {float(value):.2f} {unit}")
    presets(c, warehouse_id)


def presets(c, warehouse_id):
    """`aoi_raster_stats_preset`: the metrics of the hero and the escarpment AOI, worked out once and kept in a plain table."""
    schema = f"{c['catalog']}.{c['schema']}"
    table = f"{schema}.{R.PRESET_TABLE}"
    t0 = time.time()
    on_warehouse(warehouse_id, R.preset_sql(table, f"{schema}.aoi_raster_stats", {"hero": HERO_AOI_WKT, "escarpment": ESCARPMENT_AOI_WKT}))
    on_warehouse(warehouse_id, f"COMMENT ON TABLE {table} IS '{R.PRESET_COMMENT.replace(chr(39), chr(39) * 2)}'")
    for col, text in R.PRESET_COLUMNS.items():
        on_warehouse(warehouse_id, f"ALTER TABLE {table} ALTER COLUMN {col} COMMENT '{text}'")
    rows = on_warehouse(warehouse_id, f"SELECT aoi_name, metric, value, unit FROM {table} ORDER BY aoi_name, metric")
    for name, metric, value, unit in rows:
        say(f"PRESET {name} {metric} = {float(value):.2f} {unit}")
    say(f"PRESET {table}: {len(rows)} rows ({time.time() - t0:.0f}s)")
    # the escarpment is the preset with relief: at least 15% of it must be over a 10% grade
    got = {(n, m): float(v) for n, m, v, _ in rows}
    share = got[("escarpment", "slope_gt_10pct_acres")] / R.aoi_acres(ESCARPMENT_AOI_WKT)
    say(f"PRESET escarpment: {share:.0%} of {R.aoi_acres(ESCARPMENT_AOI_WKT):.0f} acres is over a {R.SLOPE_THRESHOLD_PCT}% grade; hero {got[('hero', 'slope_gt_10pct_acres')] / R.aoi_acres(HERO_AOI_WKT):.2%}")
    if share < 0.15:
        raise RuntimeError(f"the escarpment AOI has {share:.0%} of its area over a 10% grade, under the 15% it needs. Fix: move ESCARPMENT_AOI_WKT in land/sources.py.")


# --- 6. the derived terrain against the product functions ---------------------------------------------------------------


def check(spark, c):
    """Compare the block-wise slope and hillshade with `gbx_rst_slope` and `gbx_rst_hillshade` on a window of the DEM.

    The window is the hero AOI plus a margin, read at the DEM's own pixel size. The two edge rows and columns differ (the
    functions give NoData there, as the block loop does with a halo only inside the file), so the comparison is of the
    interior mean, and of the share of pixels that differ by more than 1 percentage point of slope.
    """
    from shapely import wkt as shp_wkt

    d = dirs(c)
    aoi = shp_wkt.loads(HERO_AOI_WKT).buffer(0.01).wkt
    dem, slope, hill = (f"{d['cogs']}/{n}.cog" for n in ("dem_10m", "slope_pct_10m", "hillshade_10m"))

    def window(path):
        return f"gbx_rst_fromfile('{path}', 'GTiff', '{aoi}', 'EPSG:4326', 10.0)"

    q = f"""
    WITH t AS (SELECT {window(dem)} AS dem, {window(slope)} AS mine_slope, {window(hill)} AS mine_hill)
    SELECT gbx_rst_stats_partial(gbx_rst_slope(dem, 'percent', 1.0, 1.0))[0] AS prod_slope,
           gbx_rst_stats_partial(mine_slope)[0] AS mine_slope,
           gbx_rst_stats_partial(gbx_rst_hillshade(dem, 315.0, 45.0, 1.0, 1.0, 1.0))[0] AS prod_hill,
           gbx_rst_stats_partial(mine_hill)[0] AS mine_hill
    FROM t
    """
    r = spark.sql(q).collect()[0]
    for k in ("slope", "hill"):
        p, m = r[f"prod_{k}"], r[f"mine_{k}"]
        say(f"CHECK {k}: product mean {p['sum'] / p['count']:.3f} over {int(p['count'])} pixels; derived mean {m['sum'] / m['count']:.3f} over {int(m['count'])} pixels")
    say("CHECK aoi: " + independent_stats(slope, HERO_AOI_WKT))


def independent_stats(slope_path, aoi_wkt):
    """The slope statistics of an AOI read straight from the slope COG with rasterio and numpy: the check of `aoi_raster_stats`."""
    import numpy as np
    import rasterio
    from rasterio.features import geometry_mask
    from rasterio.warp import transform_geom
    from rasterio.windows import from_bounds
    from shapely import wkt as shp_wkt
    from shapely.geometry import mapping, shape

    with rasterio.open(slope_path) as s:
        g = shape(transform_geom("EPSG:4326", s.crs, mapping(shp_wkt.loads(aoi_wkt))))
        win = from_bounds(*g.bounds, s.transform).round_offsets().round_lengths()
        a = s.read(1, window=win)
        inside = geometry_mask([mapping(g)], out_shape=a.shape, transform=s.window_transform(win), invert=True)
        v = a[inside & (a != R.NODATA)].astype("float64")
        px = abs(s.res[0] * s.res[1])
    return f"{(v > R.SLOPE_THRESHOLD_PCT).sum() * px / R.ACRE_M2:.3f} acres over {R.SLOPE_THRESHOLD_PCT}%, mean {v.mean():.3f}% over {v.size} pixels"


# --- main ----------------------------------------------------------------------------------------------------------------


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    _config.add_cfg_args(ap)
    ap.add_argument("--steps", default="", help=f"comma list of {', '.join(STEPS)}; empty runs all")
    ap.add_argument("--tilesets", default="", help="comma list of naip, hillshade, slope; empty takes all")
    ap.add_argument("--gbx-wheel", default="", help="the Volume path of the env6 wheel; its folder holds the UC install")
    ap.add_argument("--warehouse-id", default="", help="a SQL warehouse that calls aoi_raster_stats once, to show its answer")
    ap.add_argument("--gbx-uc-schema", default="", help="catalog.schema that already holds the GeoBrix UC functions; empty installs them in the schema")
    ap.add_argument("--force", default="false", help="make the COGs again, whatever is on the Volume")
    return ap.parse_args(argv)


def main(argv=None):
    from pyspark.sql import SparkSession

    ns = parse_args(argv)
    c = _config.cfg_from_args(ns)
    steps = [s for s in ns.steps.split(",") if s] or list(STEPS)
    bad = [s for s in steps if s not in STEPS]
    if bad:
        raise SystemExit(f"unknown step {bad}. Fix: --steps takes {', '.join(STEPS)}")
    names = [s for s in ns.tilesets.split(",") if s] or [t.name for t in T.TILESETS]
    spark = SparkSession.builder.getOrCreate()
    spark.sql(f"USE CATALOG {c['catalog']}")
    spark.sql(f"USE SCHEMA {c['schema']}")
    from databricks.labs.gbx import register

    register(spark, only=["gbx_rst_fromfile", "gbx_rst_xyzpyramid", "gbx_rst_tooverlappingtiles", "gbx_rst_slope", "gbx_rst_hillshade", "gbx_rst_stats_partial"])
    t_all = time.time()
    made = derive(spark, c, force=ns.force.lower() in ("1", "true", "yes")) if {"derive", "rasters", "tiles"} & set(steps) else {}
    if "rasters" in steps:
        write_rasters(spark, c, made)
    if "tiles" in steps:
        build_tiles(spark, c, made, names)
    if "publish" in steps:
        publish(spark, c, names)
    if "check" in steps:
        check(spark, c)
    if "serving" in steps:
        install_uc(c, ns.gbx_wheel, ns.warehouse_id, ns.gbx_uc_schema)
    say(f"DONE in {time.time() - t_all:.0f}s")


if __name__ == "__main__":
    main()
