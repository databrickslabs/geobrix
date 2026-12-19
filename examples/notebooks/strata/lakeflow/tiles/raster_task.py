"""Strata's rasters and raster tiles: the `raster_tiles` task of the strata_lf job. It runs after the land task (and the pipeline).

Steps (`--steps`, default all):

1. `derive`   COGs on the Volume under `<volume>/cogs/`: the basin DEM (10 m, EPSG:26913) from the nine 3DEP tiles, its slope
              as a percent grade and its hillshade (`gbx_rst_slope` and `gbx_rst_hillshade` on overlapping tiles), the slope
              overlay (`gbx_rst_color_relief`: coral from a 10% grade), the basin window of the NLCD land cover (EPSG:5070)
              and the NAIP picture of the latest flight, over the pad window and over the escarpment lease (from the newest
              flight the change act lands there). NAIP files that are not tiled are made into COGs.
2. `rasters`  `<catalog>.<schema>.rasters`: one row for each NAIP file (every vintage), the DEM, the slope and the NLCD
              window, with a FILE EXTERNAL column (`gbx_file_write`).
3. `tiles`    the raster tilesets `naip` (lossy WebP, z12-17, over the pad window and the escarpment lease), `hillshade` (lossy grey
              WebP, z8-14) and `slope` (RGBA PNG, z8-14):
              `gbx_rst_xyzpyramid`, then a tile table for each tile type (`tiles_webp`, `tiles_png`) with `gbx_tiles_write`.
4. `publish`  one PMTiles archive for each tileset under `<volume>/tiles/`, and the view `tiles` over the tile tables.
5. `serving`  the Unity Catalog functions the statistics need, the function `aoi_raster_stats`, its latency (one first and three warm
              calls) and the table `aoi_raster_stats_preset` (the hero and escarpment AOIs), all on a SQL warehouse (a job session cannot create a function that reads FILE).
6. `check`    fails the task unless the slope and hillshade COGs agree with `gbx_rst_slope` and `gbx_rst_hillshade` run whole on a
              window of the DEM, and the preset statistics agree with the slope COG read with numpy (both within 1%; it runs
              after `serving`, which makes the preset table).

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
from land.sources import BASIN_BBOX, ESCARPMENT_AOI_WKT, ESCARPMENT_NAIP_BBOX, HERO_AOI_WKT, NAIP_BBOX  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from tiles import _raster as T  # noqa: E402

STEPS = ("derive", "rasters", "tiles", "publish", "serving", "check")
ATTRIBUTION = {
    "naip": "USDA Farm Production and Conservation Business Center, NAIP",
    "hillshade": "USGS 3D Elevation Program",
    "slope": "USGS 3D Elevation Program",
}
# the GeoBrix UC functions the two functions of this task call: aoi_raster_stats (stats_partial, histogram, pixelwidth, pixelheight) and
# raster_values_at_points (fromfile, samplepoints); a SQL function is checked when it is made, so each must be in the schema first. A warehouse on
# Databricks SQL 2026.49 or later refuses the create of gbx_rst_fromfile: `R.run_install` skips it with one line, and what needs it is skipped below
UC_FUNCTIONS = ["gbx_rst_fromfile", "gbx_rst_stats_partial", "gbx_rst_histogram", "gbx_rst_pixelwidth", "gbx_rst_pixelheight", "gbx_rst_samplepoints"]


# two points of the hero AOI, which the DEM covers: the call that proves `raster_values_at_points` reads a raster after it is made
VALUES_SMOKE_POINTS = '[{"id":"a","lon":-103.84,"lat":32.0},{"id":"b","lon":-103.85,"lat":31.99}]'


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
    """`{vintage: [files]}` of the NAIP files under `raw/naip/<year>/`; a file outside a year folder is refused."""
    out = {}
    for f in tifs(f"{raw}/naip"):
        year = R.vintage_of(f)
        if year is None:
            raise RuntimeError(f"the NAIP file {f} is not in a year folder. Fix: land NAIP files under {raw}/naip/<year>/ (the land task does).")
        out.setdefault(year, []).append(f)
    if not out:
        raise RuntimeError(f"no NAIP file under {raw}/naip. Fix: run the land task for the naip source.")
    return out


def escarpment_naip(raw):
    """`(year, files)` of the newest NAIP flight over the escarpment lease: the change act lands it in `raw/naip_change/escarpment/<year>/`."""
    found = {}
    for f in tifs(f"{raw}/naip_change/escarpment") if os.path.isdir(f"{raw}/naip_change/escarpment") else []:
        year = R.vintage_of(f)
        if year is not None:
            found.setdefault(year, []).append(f)
    if not found:
        raise RuntimeError(f"no NAIP file under {raw}/naip_change/escarpment/<year>/. Fix: run the land task for the naip_change source.")
    year = max(found)
    return year, sorted(found[year])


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
        # the DEM: the nine 3DEP tiles in one VRT, warped onto the 10 m UTM 13N grid of the basin by GeoBrix (bilinear)
        if not have("dem_10m"):
            from databricks.labs.gbx.ds._mosaic import mint_vrt

            t0 = time.time()
            work = f"{d['cogs']}/.work_dem"
            vrt = mint_vrt(tifs(f"{d['raw']}/dem"), out=f"{work}/dem_4269.vrt")
            out = R.grid_warp(spark, vrt, BASIN_BBOX, d["cogs"], "dem_10m", scratch, work, R.DEM_RES_M, resampling="bilinear", as_float=True)
            shutil.rmtree(work, ignore_errors=True)
            say(f"DEM {out}: {os.path.getsize(out) / 1e6:.0f} MB ({time.time() - t0:.0f}s), {R.warp_call(R.UTM, R.DEM_RES_M, 'bilinear', True)}")
        dem_cog = f"{d['cogs']}/dem_10m.cog"
        # the slope (percent grade) and the hillshade, by GeoBrix, on overlapping tiles of the DEM, and the overlay (coral from a
        # 10% grade) by gbx_rst_color_relief on the tiles of the slope COG, which needs no overlap
        table = R.slope_color_table()
        for name, source, overlap, op in (
            ("slope_pct_10m", dem_cog, R.TERRAIN_OVERLAP_PCT, lambda col: rx.rst_slope(col, "percent", 1.0, 1.0)),
            ("hillshade_10m", dem_cog, R.TERRAIN_OVERLAP_PCT, lambda col: rx.rst_hillshade(col, 315.0, 45.0, 1.0, 1.0, 1.0)),
            ("slope_overlay_10m", f"{d['cogs']}/slope_pct_10m.cog", 0, lambda col: rx.rst_color_relief(col, table)),
        ):
            if have(name):
                continue
            t0 = time.time()
            tiles_dir = f"{d['cogs']}/.tiles_{name}"
            shutil.rmtree(tiles_dir, ignore_errors=True)
            paths = R.terrain_tiles(spark, source, tiles_dir, name, op, overlap=overlap)
            say(f"{name}: {len(paths)} tiles written ({time.time() - t0:.0f}s)")
            out = R.mosaic_to_cog(paths, d["cogs"], name, scratch)
            say(f"COG {out}: {os.path.getsize(out) / 1e6:.0f} MB ({time.time() - t0:.0f}s)")
            shutil.rmtree(tiles_dir, ignore_errors=True)
        made["dem_10m"] = {"path": dem_cog, "kind": "dem", "note": "3DEP seamless 10 m tiles (EPSG:4269) warped onto UTM 13N at 10 m, bilinear, by GeoBrix: " + R.warp_call(R.UTM, R.DEM_RES_M, "bilinear", True)}
        made["slope_pct_10m"] = {"path": f"{d['cogs']}/slope_pct_10m.cog", "kind": "slope", "note": "Percent grade from dem_10m by gbx_rst_slope on overlapping 1024-pixel tiles; the outer pixels of the DEM are NoData (-9999)"}
        # NLCD
        if not have("nlcd_basin_5070"):
            from databricks.labs.gbx.ds._listing import list_files

            zip_path = list_files(f"{d['raw']}/nlcd", r".*\.zip$")[0]
            inner = os.path.basename(zip_path).replace(".zip", ".tif")
            t0 = time.time()
            work = f"{d['cogs']}/.work_nlcd"
            info = R.window_nlcd(spark, zip_path, inner, BASIN_BBOX, d["cogs"], "nlcd_basin_5070", scratch, work)
            shutil.rmtree(work, ignore_errors=True)
            say(f"NLCD {info['path']} ({time.time() - t0:.0f}s): {info['note']} {R.warp_call(R.ALBERS, R.NLCD_RES_M, 'nearest', False)}")
            made["nlcd_basin_5070"] = {"path": f"{d['cogs']}/nlcd_basin_5070.cog", "kind": "nlcd", "source_crs": info["source_crs"][:200], "note": info["note"]}
        else:
            from databricks.labs.gbx.ds._listing import list_files

            zip_path = list_files(f"{d['raw']}/nlcd", r".*\.zip$")[0]
            declared, _, note = R.nlcd_crs(zip_path, os.path.basename(zip_path).replace(".zip", ".tif"))
            made["nlcd_basin_5070"] = {"path": have("nlcd_basin_5070"), "kind": "nlcd", "source_crs": declared[:200], "note": note}
        # NAIP: the files of each vintage; the picture of the latest one
        by_year = naip_files(d["raw"])
        latest = max(by_year)
        for year, files in sorted(by_year.items()):
            for f in files:
                if R.is_tiled(f):
                    made[f"naip_{os.path.basename(f)}"] = {"path": f, "kind": "naip", "vintage": year}
                else:
                    name = f"naip_{year}_{os.path.basename(f).rsplit('.', 1)[0]}"
                    p = have(name) or to_cog(stage(f, scratch), f"{d['cogs']}/naip", name)
                    made[name] = {"path": p, "kind": "naip", "vintage": year, "note": "COG of the striped source file"}
        # the RGB picture of the latest flight, by GeoBrix (R.naip_picture), made again when NAIP_BBOX moves
        pic = f"naip_{latest}_rgb"
        if force or not R.picture_is_current(f"{d['cogs']}/{pic}.cog", NAIP_BBOX):  # a picture of an earlier window is made again
            t0 = time.time()
            out = R.naip_picture(spark, by_year[latest], NAIP_BBOX, d["cogs"], pic, scratch, f"{d['cogs']}/.work_{pic}")
            shutil.rmtree(f"{d['cogs']}/.work_{pic}", ignore_errors=True)
            say(f"NAIP {latest} picture {out}: {os.path.getsize(out) / 1e6:.0f} MB ({time.time() - t0:.0f}s), {R.picture_call(R.NAIP_RES_M)}")
        made["_naip_picture"] = {"path": f"{d['cogs']}/{pic}.cog", "year": latest}
        # the same picture over the escarpment lease, so the 3D terrain of Lease B drapes NAIP too (one tileset, two windows)
        year_e, files_e = escarpment_naip(d["raw"])
        pic_e = f"naip_{year_e}_rgb_escarpment"
        if force or not R.picture_is_current(f"{d['cogs']}/{pic_e}.cog", ESCARPMENT_NAIP_BBOX):
            t0 = time.time()
            out = R.naip_picture(spark, files_e, ESCARPMENT_NAIP_BBOX, d["cogs"], pic_e, scratch, f"{d['cogs']}/.work_{pic_e}")
            shutil.rmtree(f"{d['cogs']}/.work_{pic_e}", ignore_errors=True)
            say(f"NAIP {year_e} escarpment picture {out}: {os.path.getsize(out) / 1e6:.0f} MB ({time.time() - t0:.0f}s), {R.picture_call(R.NAIP_RES_M)}")
        made["_naip_picture_escarpment"] = {"path": f"{d['cogs']}/{pic_e}.cog", "year": year_e}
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


def sources_of(tileset, made, cogs):
    """The raster files a tileset is drawn from: the NAIP pictures of the pad window and of the escarpment lease, or one COG."""
    if tileset == "naip":
        return [made[k]["path"] for k in ("_naip_picture", "_naip_picture_escarpment")]
    return [f"{cogs}/{'hillshade_10m' if tileset == 'hillshade' else 'slope_overlay_10m'}.cog"]


def tileset_meta(name, ts):
    """The metadata of a raster tileset and its archive; the NAIP one names the GeoBrix calls of its picture."""
    meta = {"name": name, "description": ts.description, "attribution": ATTRIBUTION[name]}
    if name == "naip":
        meta["made_by"] = f"{R.picture_call(R.NAIP_RES_M)} -> sharded rx.rst_xyzpyramid(.., {ts.zmin}..{ts.zmax}, '{ts.fmt}', 256, 'bilinear', 'auto') -> gbx_tiles_write"
    return meta


def check_counts(spark, table, name, paths, ts):
    """Compare the tiles written with the tiles that meet the rasters of the tileset, zoom by zoom, naming what differs.

    A pyramid of the whole raster would render every tile that meets its bounding box, and that box has no-data corners (a
    raster in a projected CRS is a slanted shape in lon/lat); the shards render the tiles that meet the raster itself. So the
    expected set is the tiles that meet the raster's outline. A tile of it that is missing is listed, and more than 0.1% of a
    zoom missing fails the task. A tile written that is not in the set is a sliver at an edge, which a window cut a pixel
    too far (counted, never more than the bounding box allows).
    """
    sources = [(T.raster_bounds(p), T.raster_footprint(p)) for p in paths]
    present = {(r.z, r.x, r.y) for r in spark.table(table).where(F.col("tileset") == name).select("z", "x", "y").collect()}
    for z in range(ts.zmin, ts.zmax + 1):
        want, box = T.coverage(sources, z)
        have = {t for t in present if t[0] == z}
        missing, extra = sorted(want - have), have - want
        say(f"TILE-COUNT {name} z{z}: {len(have)} written, {len(want)} meet the raster, {len(extra)} extra at an edge, {len(missing)} missing, {box} in its box")
        if missing:
            say(f"MISSING {name} z{z}: {missing[:20]}")
        if len(missing) > 0.001 * len(want) or len(have) > box:
            raise RuntimeError(f"tileset {name} z{z}: {len(missing)} of {len(want)} tiles missing (limit 0.1%), {len(have)} written against {box} in the raster's box. Fix: read the job log for a window that gave no tiles.")


def drop_stale(spark, c, name, keep_table):
    """Delete the tileset from the other raster tile tables: a tileset that changed tile type (the hillshade went from PNG to
    WebP) must not stay in the table of its old type, where the view `tiles` would find it twice."""
    for t in T.TABLE_OF_TYPE.values():
        full = fq(c, t)
        if t not in (keep_table, "tiles_mvt") and spark.catalog.tableExists(full):
            T.retried(lambda: spark.sql(f"DELETE FROM {full} WHERE tileset = '{name}'"), f"the delete of {name}")


def build_tiles(spark, c, made, names):
    d = dirs(c)
    report = []
    for name in names:
        ts = T.BY_NAME[name]
        paths = sources_of(name, made, d["cogs"])
        jobs = []
        for path in paths:
            bounds = T.raster_bounds(path)
            jobs += T.shard_jobs(path, bounds, ts.zmin, ts.zmax, ts.parent, ts.low_res)
            say(f"TILESET {name}: {os.path.basename(path)} raster bounds {bounds}")
        srcs = [(T.raster_bounds(p), T.raster_footprint(p)) for p in paths]
        for z in range(ts.zmin, ts.zmax + 1):  # refuses two windows that would render one tile, before any render
            T.coverage(srcs, z)
        say(f"TILESET {name}: {len(jobs)} jobs ({sum(1 for j in jobs if j.owner)} parent tiles of z{ts.parent}) from {len(paths)} raster(s)")
        t0 = time.time()
        table = fq(c, ts.table)
        frame = T.pyramid_frame(spark, jobs, fmt=ts.fmt)
        meta = tileset_meta(name, ts)
        T.write_raster_tileset(spark, frame, table, name, ts.fmt.lower(), metadata=meta)
        drop_stale(spark, c, name, ts.table)
        secs = time.time() - t0
        comment(spark, table, f"Raster web tiles ({ts.fmt}) keyed by the PMTiles tile id, one row per tile of each tileset; tilesets here: see column tileset. A tile table holds one tile type: vector tiles are in tiles_mvt.")
        rows = spark.table(table).where(F.col("tileset") == name).groupBy("z").agg(F.count("*").alias("tiles"), F.sum(F.length("tile")).alias("bytes"), F.max(F.length("tile")).alias("largest")).orderBy("z").collect()
        for r in rows:
            say(f"ZOOM {name} z{r.z}: {r.tiles} tiles, {r.bytes} bytes, largest {r.largest}")
        say(f"TILESET {name}: {sum(r.tiles for r in rows)} tiles in {table} ({secs:.0f}s)")
        check_counts(spark, table, name, paths, ts)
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
        gbx_tiles_to_pmtiles(spark, fq(c, ts.table), path, tileset=name, metadata=tileset_meta(name, ts))
        info = pmtiles_info(path)
        header = {k: info[k] for k in ("tile_type", "tile_compression", "min_zoom", "max_zoom", "bounds", "tile_count")}
        say(f"PMTILES {path}: {os.path.getsize(path)} bytes in {time.time() - t0:.1f}s; header {header}")
    tables = T.publish_tiles_view(spark, c["catalog"], c["schema"])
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
        # a wheel folder with staged wheels (setup/uc_deps.py) installs without PyPI: the sandbox may not reach it
        deps = "volume" if os.path.isfile(os.path.join(os.path.dirname(wheel), "wheels.txt")) else "shared"
        stmts = uc.install(c["catalog"], own, os.path.dirname(wheel), only=UC_FUNCTIONS, dry_run=True, deps=deps)
        R.run_install(stmts, lambda st: on_warehouse(warehouse_id, st), say)
        say(f"UC functions {UC_FUNCTIONS}: {len(stmts)} statements run on warehouse {warehouse_id} in {c['catalog']}.{own}, deps {deps} ({time.time() - t0:.0f}s)")
        gbx_schema = f"{c['catalog']}.{own}"
    # Databricks SQL 2026.49 and later refuse a catalog object that reads a FILE: where gbx_rst_fromfile is not there or cannot be called on this
    # warehouse, a function that calls it is skipped, with one line, and what needs it (the call, the wrapper's call, the presets) is skipped with it
    usable = R.fromfile_usable(lambda q: on_warehouse(warehouse_id, q), gbx_schema)
    made = {}
    for name, ddl in (("aoi_raster_stats", R.aoi_function_ddl), ("raster_values_at_points", R.values_function_ddl)):
        if not usable:
            made[name] = False
            say(R.fromfile_skip_line(f"{schema}.{name}"))
            continue
        try:
            on_warehouse(warehouse_id, ddl(c["catalog"], c["schema"], gbx_schema))
        except RuntimeError as exc:
            if not R.fromfile_missing(exc):
                raise
            made[name] = False
            say(R.fromfile_skip_line(f"{schema}.{name}"))
        else:
            made[name] = True
            say(f"FUNCTION {schema}.{name} created")
    if made["aoi_raster_stats"]:
        fn = f"{schema}.aoi_raster_stats"
        for i in range(4):  # the first call after the create starts the Python sandbox; the next three are warm
            t0 = time.time()
            rows = on_warehouse(warehouse_id, f"SELECT * FROM {fn}('{HERO_AOI_WKT}')")
            say(f"AOI-STATS latency {'first' if i == 0 else 'warm'} call {i + 1}: {time.time() - t0:.1f}s")
        for metric, value, unit in rows:
            say(f"AOI-STATS hero {metric} = {float(value):.2f} {unit}")
    if made["raster_values_at_points"]:
        # the function the Genie space reads a raster value at points with: two points of the hero AOI, read once at the raster's own pixel size
        # (the points are one JSON string, the way the function takes them: Genie's chat mode cannot plan with an array of structs)
        vals = on_warehouse(warehouse_id, f"SELECT id, value, read_pixel_m FROM {schema}.raster_values_at_points('dem', '{VALUES_SMOKE_POINTS}', true) ORDER BY id")
        if len(vals) != 2 or any(v is None for _, v, _ in vals):
            raise RuntimeError(f"raster_values_at_points gave {vals} for two points of the hero AOI, which the DEM covers. Fix: read the function's statement in serving/sql/raster_values_at_points.sql.")
        say(f"VALUES-AT-POINTS hero dem: {[(i, round(float(v), 1), float(px)) for i, v, px in vals]}")
    if made["aoi_raster_stats"]:
        presets(c, warehouse_id)
    else:
        say(f"SKIPPED {schema}.{R.PRESET_TABLE}: it is computed with aoi_raster_stats, which was not created. A table made on an earlier run is kept.")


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
    # the escarpment is the preset with relief: at least `LEASE_B_MIN_STEEP_ACRES` of it must be over a 10% grade (the 10 m slope)
    got = {(n, m): float(v) for n, m, v, _ in rows}
    steep, acres = got[("escarpment", "slope_gt_10pct_acres")], R.aoi_acres(ESCARPMENT_AOI_WKT)
    say(f"PRESET escarpment: {steep:.0f} of {acres:.0f} acres ({steep / acres:.0%}) is over a {R.SLOPE_THRESHOLD_PCT}% grade; hero {got[('hero', 'slope_gt_10pct_acres')] / R.aoi_acres(HERO_AOI_WKT):.2%}")
    if steep < R.LEASE_B_MIN_STEEP_ACRES:
        raise RuntimeError(f"the escarpment AOI has {steep:.0f} acres over a 10% grade, under the {R.LEASE_B_MIN_STEEP_ACRES:.0f} it needs. Fix: move ESCARPMENT_AOI_WKT in land/sources.py.")


# --- 6. the checks ---------------------------------------------------------------------------------------------------------

CHECK_TOLERANCE = 0.01  # 1%


def close(what, got, want, floor=0.0):
    """Fail unless `got` is within 1% of `want` (or within `floor`, for a value of a few pixels): the one tolerance of the checks."""
    if abs(got - want) > max(CHECK_TOLERANCE * abs(want), floor):
        raise RuntimeError(f"check failed: {what} is {got:.4f}, not within {CHECK_TOLERANCE:.0%} of {want:.4f}. Fix: read the step that made it.")
    say(f"CHECK ok: {what} {got:.4f} against {want:.4f}")


def check(spark, c, warehouse_id):
    """Fail the task when the derived rasters and the AOI statistics disagree with an independent reading.

    1. The slope and hillshade COGs (GeoBrix functions on overlapping tiles joined by a VRT) against `gbx_rst_slope` and
       `gbx_rst_hillshade` run whole on one window of the DEM (the hero AOI and a margin): the means are within 1%.
    2. For each preset AOI, the slope read straight from the slope COG with rasterio and numpy against the metrics of
       `aoi_raster_stats_preset`: the area of a grade of 10 or more (within 1%, or one pixel) and the mean grade (within 1%).
       The comparison is `>=` here as in the SQL, the colour table and the oracle: a grade of 10 itself counts.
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
        say(f"CHECK {k}: product {int(p['count'])} pixels, derived {int(m['count'])} pixels (the product has NoData on the window's edge)")
        close(f"{k} mean, derived against the product function", m["sum"] / m["count"], p["sum"] / p["count"])
    if not warehouse_id:
        raise SystemExit("the check step needs --warehouse-id for the preset table. Fix: pass the SQL warehouse of the bundle (variable warehouse_id).")
    table = f"{c['catalog']}.{c['schema']}.{R.PRESET_TABLE}"
    try:
        rows = on_warehouse(warehouse_id, f"SELECT aoi_name, metric, value FROM {table}")
    except RuntimeError as exc:
        # the preset table is filled by aoi_raster_stats, which is skipped where gbx_rst_fromfile cannot run (it needs a warehouse pinned to Databricks SQL 2026.48): its comparison is left out
        if "TABLE_OR_VIEW_NOT_FOUND" not in str(exc).split(". Statement:", 1)[0]:
            raise
        say(R.fromfile_skip_line(table, "Its check against the numpy read is left out."))
        return
    got = {(n, m): float(v) for n, m, v in rows}
    for name, wkt in (("hero", HERO_AOI_WKT), ("escarpment", ESCARPMENT_AOI_WKT)):
        mine = independent_stats(slope, wkt)
        say(f"CHECK {name}: {mine['acres']:.3f} acres of a grade of {R.SLOPE_THRESHOLD_PCT} or more, mean {mine['mean']:.3f}% over {mine['pixels']} pixels")
        close(f"{name} acres of a grade of 10 or more, numpy against the SQL", mine["acres"], got[(name, "slope_gt_10pct_acres")], floor=mine["pixel_acres"])
        close(f"{name} mean slope, numpy against the SQL", mine["mean"], got[(name, "mean_slope_pct")], floor=0.005)


def independent_stats(slope_path, aoi_wkt):
    """The slope statistics of an AOI read straight from the slope COG with rasterio and numpy: the check of `aoi_raster_stats`.

    Returns the acres of a grade of `SLOPE_THRESHOLD_PCT` or more (`>=`), the mean grade, the pixel count and the area of a pixel.
    """
    import numpy as np  # noqa: F401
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
    return {"acres": float((v >= R.SLOPE_THRESHOLD_PCT).sum() * px / R.ACRE_M2), "mean": float(v.mean()), "pixels": int(v.size), "pixel_acres": px / R.ACRE_M2}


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

    register(spark, only=["gbx_rst_fromfile", "gbx_rst_xyzpyramid", "gbx_rst_gdal", "gbx_rst_mapalgebra", "gbx_rst_initnodata", "gbx_rst_band", "gbx_rst_frombands", "gbx_rst_resample_to_res", "gbx_rst_tooverlappingtiles", "gbx_rst_slope", "gbx_rst_hillshade", "gbx_rst_color_relief", "gbx_rst_stats_partial"])
    t_all = time.time()
    made = derive(spark, c, force=ns.force.lower() in ("1", "true", "yes")) if {"derive", "rasters", "tiles"} & set(steps) else {}
    if "rasters" in steps:
        write_rasters(spark, c, made)
    if "tiles" in steps:
        build_tiles(spark, c, made, names)
    if "publish" in steps:
        publish(spark, c, names)
    if "serving" in steps:
        install_uc(c, ns.gbx_wheel, ns.warehouse_id, ns.gbx_uc_schema)
    if "check" in steps:
        check(spark, c, ns.warehouse_id)
    say(f"DONE in {time.time() - t_all:.0f}s")


if __name__ == "__main__":
    main()
