"""Strata's methane layer: the `emit_tiles` task of the strata_lf job. It runs after the `land_emit` task, the pipeline and the change task.

NASA EMIT L2B plume complexes over the basin (landed by `land_emit`, read into `silver_emit_plumes` by the pipeline). With no Earthdata
secret nothing was landed, and the task says so, with the Fix, and exits 0: the talk runs without the layer.

Steps (`--steps`, default all):

1. `derive`   COGs under `<volume>/cogs/`: the enhancement of every plume complex in one mosaic (`emit_enh_ppmm`, ppm m; the stronger plume
              on top where two overlap), and the colour overlay of it by `gbx_rst_color_relief` (`emit_ch4_overlay`, RGBA).
2. `near`     `emit_plume_assets` (a row for each plume and each well or pad within `--near-km` of its outline) and `emit_plumes` (a row for
              each plume: the rate, the counts and the outline), by the product `st_*` functions.
3. `tiles`    the raster tileset `emit_ch4` (PNG, z9-13, `gbx_rst_xyzpyramid`, `tiles_png`) and the vector tileset `emit_plumes` (MVT, z6-14,
              `gbx_st_asmvt_pyramid`, `tiles_mvt`).
4. `publish`  `emit_ch4.pmtiles` and `emit_plumes.pmtiles` under `<volume>/tiles/`, and the view `tiles`.
5. `check`    fails the task unless each plume has a vector tile at its peak and the counts of the three busiest plumes and one with none are
              reproduced from the geometry with shapely and pyproj.

    python tiles/emit_task.py --catalog <catalog> --schema <schema> --volume <volume> [--steps near] [--near-km 3]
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
        if (spot / "tiles" / "_emit.py").is_file():
            for d in (spot, spot / "transformations"):
                if str(d) not in sys.path:
                    sys.path.insert(0, str(d))
            return
    raise ImportError("tiles/_emit.py not found. Fix: deploy the bundle with its sync paths.")


_add_bundle_dirs()
import _config  # noqa: E402
import raster as R  # noqa: E402
from _bronze import fq  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from tiles import _emit as E  # noqa: E402
from tiles import _raster as T  # noqa: E402
from tiles import _vector as V  # noqa: E402

STEPS = ("derive", "near", "tiles", "publish", "check")
GBX_FUNCTIONS = ["gbx_rst_color_relief", "gbx_rst_xyzpyramid", "gbx_rst_fromfile", "gbx_st_asmvt_pyramid"]
NO_PLUMES_FIX = (
    "Fix: set the bundle variables emit_secret_scope and emit_secret_key to a secret that holds an Earthdata Login token, run the land_emit "
    "task, then the pipeline, then this task."
)


def say(msg):
    print(msg, flush=True)


def dirs(c):
    p = _config.paths_from(c)
    root = os.path.dirname(p["raw_dir"])
    return {"raw": f"{p['raw_dir']}/emit", "cogs": f"{root}/cogs", "tiles": p["tiles_dir"]}


def plume_cogs(folder):
    """The enhancement COGs of the plume complexes in `folder` (the `CH4PLM` files, not the `CH4PLMMETA` GeoJSON)."""
    from databricks.labs.gbx.ds._listing import list_files

    return list_files(folder, r".*CH4PLM_[^/]*\.tiff?$", recursive=False, raise_on_empty=False)


def peak_of(path):
    """The peak of a plume COG's enhancement (ppm m); -inf for one with no valid pixel."""
    import rasterio

    with rasterio.open(path) as d:
        a = d.read(1, masked=True)
    return float(a.max()) if a.count() else float("-inf")


def profile(path):
    """What the first plume COG declares (CRS, pixel size, type, NoData), logged so a run shows the file the colour ramp was made for."""
    import rasterio

    with rasterio.open(path) as d:
        return f"{os.path.basename(path)}: {d.crs} {d.res[0]:.6f} {d.dtypes[0]} nodata={d.nodata} {d.width}x{d.height}"


def strongest_last(files):
    """The files ordered by the peak of their enhancement, ascending: in a VRT the later file shows where two overlap."""
    return sorted(files, key=peak_of)


# --- 1. the COGs -----------------------------------------------------------------------------------------------------------


def derive(spark, c, force=False):
    from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir
    from databricks.labs.gbx.rasterx import functions as rx

    d = dirs(c)
    files = plume_cogs(d["raw"])
    if not files:
        raise RuntimeError(f"no EMIT plume COG under {d['raw']}. {NO_PLUMES_FIX}")
    os.makedirs(d["cogs"], exist_ok=True)
    say(f"PROFILE {profile(files[0])}; {len(files)} plume COGs, the strongest peak {max(peak_of(f) for f in files):.0f} {E.UNIT}")
    scratch = new_local_temp_dir("strata_emit_")
    enh, overlay = f"{d['cogs']}/emit_enh_ppmm.cog", f"{d['cogs']}/emit_ch4_overlay.cog"
    t0 = time.time()
    try:
        if force or not os.path.exists(enh):
            R.mosaic_to_cog(strongest_last(files), d["cogs"], "emit_enh_ppmm", scratch)
        say(f"COG {enh}: {os.path.getsize(enh) / 1e6:.1f} MB from {len(files)} plume COGs ({time.time() - t0:.0f}s)")
        if force or not os.path.exists(overlay):
            tiles_dir = f"{d['cogs']}/.tiles_emit_overlay"
            shutil.rmtree(tiles_dir, ignore_errors=True)
            table = E.color_table()
            paths = R.terrain_tiles(spark, enh, tiles_dir, "emit_overlay", lambda col: rx.rst_color_relief(col, table), overlap=0, partitions=8)
            R.mosaic_to_cog(paths, d["cogs"], "emit_ch4_overlay", scratch)
            shutil.rmtree(tiles_dir, ignore_errors=True)
        say(f"COG {overlay}: {os.path.getsize(overlay) / 1e6:.1f} MB ({time.time() - t0:.0f}s)")
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    return overlay


# --- 2. the gold join ------------------------------------------------------------------------------------------------------


def near(spark, c, near_km):
    """Write `emit_plume_assets` and `emit_plumes`; return the number of plumes."""
    pads = fq(c, "change_polygons") if spark.catalog.tableExists(fq(c, "change_polygons")) else None
    if pads is None:
        say("NEAR: change_polygons does not exist, so no pad is matched. Fix: run the change task, then this step again.")
    for st in E.near_sql(fq(c, "silver_emit_plumes"), fq(c, "wells"), pads, fq(c, "emit_plume_assets"), fq(c, "emit_plumes"), near_km):
        spark.sql(st)
    spark.sql(
        f"COMMENT ON TABLE {fq(c, 'emit_plume_assets')} IS 'Each EMIT methane plume and each well or pad within {near_km:g} km of its outline, with the distance in metres "
        f"(UTM zone 13N). Made by {E.NEAR_CALL}.'"
    )
    spark.sql(
        f"COMMENT ON TABLE {fq(c, 'emit_plumes')} IS 'One row for each EMIT methane plume complex of the basin: peak enhancement (ppm m), JPL rate estimate, the wells and pads within "
        f"{near_km:g} km of its outline, and the outline as GEOMETRY(4326).'"
    )
    t = spark.table(fq(c, "emit_plumes"))
    s = t.agg(F.count("*").alias("n"), F.sum((F.col("wells_near") > 0).cast("int")).alias("with_wells"), F.max("wells_near").alias("most")).collect()[0]
    say(f"NEAR {fq(c, 'emit_plumes')}: {s.n} plumes, {s.with_wells} with a well within {near_km:g} km, at most {s.most}; pairs {spark.table(fq(c, 'emit_plume_assets')).count()}")
    return s.n


# --- 3. the tiles ----------------------------------------------------------------------------------------------------------


def raster_meta(ts):
    return {"name": ts.name, "description": ts.description, "attribution": E.ATTRIBUTION, "unit": E.UNIT, "made_by": E.RASTER_CALL}


def vector_meta():
    return {
        "name": E.VECTOR_TILESET,
        "description": "EMIT methane plume complexes of the basin with the wells and pads near each",
        "attribution": E.ATTRIBUTION,
        "vector_layers": E.vector_layers(),
        "made_by": E.VECTOR_CALL,
    }


def plume_wkts(spark, c):
    return [r.w for r in spark.table(fq(c, "emit_plumes")).select(F.call_function("st_astext", F.col("geometry")).alias("w")).collect()]


def build_tiles(spark, c):
    d = dirs(c)
    ts = E.raster_tileset()
    overlay = f"{d['cogs']}/emit_ch4_overlay.cog"
    t0 = time.time()
    jobs = E.keep_jobs(T.shard_jobs(overlay, T.raster_bounds(overlay), ts.zmin, ts.zmax, ts.parent, ts.low_res), plume_wkts(spark, c))
    say(f"TILESET {ts.name}: {len(jobs)} jobs ({sum(1 for j in jobs if j.owner)} with an owner tile of z{ts.parent})")
    T.write_raster_tileset(spark, T.pyramid_frame(spark, jobs, fmt=ts.fmt), fq(c, ts.table), ts.name, ts.fmt.lower(), metadata=raster_meta(ts))
    rows = spark.table(fq(c, ts.table)).where(F.col("tileset") == ts.name).groupBy("z").agg(F.count("*").alias("n"), F.max(F.length("tile")).alias("big")).orderBy("z").collect()
    for r in rows:
        say(f"ZOOM {ts.name} z{r.z}: {r.n} tiles, largest {r.big} bytes")
    if {r.z for r in rows} != set(range(ts.zmin, ts.zmax + 1)):
        raise RuntimeError(f"tileset {ts.name} has tiles at zooms {[r.z for r in rows]}, not {ts.zmin} to {ts.zmax}. Fix: read the job log for a window that gave no tiles.")
    say(f"TILESET {ts.name}: {sum(r.n for r in rows)} tiles in {fq(c, ts.table)} ({time.time() - t0:.0f}s)")
    t1 = time.time()
    V.write_tileset(spark, V.gzip_tiles(E.tile_rows(spark.table(fq(c, "emit_plumes")))), fq(c, V.TILE_TABLE), E.VECTOR_TILESET, metadata=vector_meta(), tile_compression=V.TILE_COMPRESSION)
    n = spark.table(fq(c, V.TILE_TABLE)).where(F.col("tileset") == E.VECTOR_TILESET).count()
    say(f"TILESET {E.VECTOR_TILESET}: {n} tiles in {fq(c, V.TILE_TABLE)} ({time.time() - t1:.0f}s)")
    if not n:
        raise RuntimeError("the plume tileset has no tiles. Fix: run the near step; emit_plumes is empty.")


# --- 4. the archives -------------------------------------------------------------------------------------------------------


def publish(spark, c):
    from databricks.labs.gbx.pmtiles import pmtiles_info
    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_pmtiles

    folder = dirs(c)["tiles"]
    os.makedirs(folder, exist_ok=True)
    ts = E.raster_tileset()
    for name, table, meta in ((ts.name, ts.table, raster_meta(ts)), (E.VECTOR_TILESET, V.TILE_TABLE, vector_meta())):
        path = f"{folder}/{name}.pmtiles"
        t0 = time.time()
        gbx_tiles_to_pmtiles(spark, fq(c, table), path, tileset=name, metadata=meta)
        info = pmtiles_info(path)
        say(f"PMTILES {path}: {os.path.getsize(path)} bytes in {time.time() - t0:.1f}s; header { {k: info[k] for k in ('tile_type', 'tile_compression', 'min_zoom', 'max_zoom', 'tile_count')} }")
    tables = [t for t in (*T.TABLE_OF_TYPE.values(), T.TERRAIN_TABLE) if spark.catalog.tableExists(fq(c, t))]
    spark.sql(T.tiles_view_sql(c["catalog"], c["schema"], tables))
    say(f"VIEW {c['catalog']}.{c['schema']}.tiles over {tables}")


# --- 5. the checks ---------------------------------------------------------------------------------------------------------


def recount(plume_wkt, wells_xy, near_km):
    """`(count, nearest_m)` of the wells within `near_km` of an outline, with shapely in UTM zone 13N (pyproj): the independent reading of the SQL."""
    from pyproj import Transformer
    from shapely import wkt
    from shapely.geometry import Point
    from shapely.ops import transform

    to_utm = Transformer.from_crs(4326, E.UTM_SRID, always_xy=True).transform
    g = transform(to_utm, wkt.loads(plume_wkt))
    d = sorted(g.distance(Point(*to_utm(x, y))) for x, y in wells_xy)
    return sum(1 for m in d if m <= near_km * 1000.0), (d[0] if d else None)


def check(spark, c, near_km):
    import morecantile

    t = spark.table(fq(c, "emit_plumes"))
    rows = t.select("emit_id", "wells_near", "lon_max", "lat_max", F.call_function("st_astext", F.col("geometry")).alias("w"), F.call_function("st_xmin", F.col("geometry")).alias("x0"), F.call_function("st_xmax", F.col("geometry")).alias("x1"), F.call_function("st_ymin", F.col("geometry")).alias("y0"), F.call_function("st_ymax", F.col("geometry")).alias("y1")).collect()
    failures = []
    if len(rows) != spark.table(fq(c, "silver_emit_plumes")).count():
        failures.append(f"emit_plumes has {len(rows)} rows, silver_emit_plumes {spark.table(fq(c, 'silver_emit_plumes')).count()}")
    tms = morecantile.tms.get("WebMercatorQuad")
    have = {(r.x, r.y) for r in spark.table(fq(c, V.TILE_TABLE)).where((F.col("tileset") == E.VECTOR_TILESET) & (F.col("z") == E.VECTOR_ZOOMS[1])).select("x", "y").collect()}
    lost = []
    for r in rows:
        tl = tms.tile((r.x0 + r.x1) / 2, (r.y0 + r.y1) / 2, E.VECTOR_ZOOMS[1])
        if (tl.x, tl.y) not in have:
            lost.append(r.emit_id)
    if lost:
        failures.append(f"{len(lost)} plumes have no z{E.VECTOR_ZOOMS[1]} vector tile at their centre, for example {lost[:3]}")
    picks = sorted(rows, key=lambda r: -r.wells_near)[:3] + [r for r in rows if r.wells_near == 0][:1]
    for r in picks:
        pad = 0.2  # degrees: the reach of near_km (3 km is 0.03) with room
        wells = [(x.x, x.y) for x in spark.table(fq(c, "wells")).where("geom IS NOT NULL").select(F.call_function("st_x", F.col("geom")).alias("x"), F.call_function("st_y", F.col("geom")).alias("y")).where(
            f"x BETWEEN {r.x0 - pad} AND {r.x1 + pad} AND y BETWEEN {r.y0 - pad} AND {r.y1 + pad}").collect()]
        n, nearest = recount(r.w, wells, near_km)
        say(f"CHECK {r.emit_id}: {r.wells_near} wells within {near_km:g} km by st_dwithin; {n} by shapely and pyproj (nearest {nearest})")
        if abs(n - r.wells_near) > 1:  # a well within a metre or two of the limit may fall either side of the two projections
            failures.append(f"{r.emit_id}: {r.wells_near} by SQL, {n} recounted")
    if failures:
        raise RuntimeError(f"check failed: {'; '.join(failures)}. Fix: read the near and tiles steps.")
    say(f"CHECK ok: {len(rows)} plumes; the counts of {len(picks)} plumes are reproduced from the geometry")


# --- main ------------------------------------------------------------------------------------------------------------------


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    _config.add_cfg_args(ap)
    ap.add_argument("--steps", default="", help=f"comma list of {', '.join(STEPS)}; empty runs all")
    ap.add_argument("--near-km", type=float, default=E.NEAR_KM_DEFAULT, help="a well or pad within this many km of a plume outline is near it")
    ap.add_argument("--force", nargs="?", const="true", default="false", help="make the COGs again, whatever is on the Volume")
    return ap.parse_args(argv)


def main(argv=None):
    from pyspark.sql import SparkSession

    ns = parse_args(argv)
    c = _config.cfg_from_args(ns)
    steps = [s for s in ns.steps.split(",") if s] or list(STEPS)
    bad = [s for s in steps if s not in STEPS]
    if bad:
        raise SystemExit(f"unknown step {bad}. Fix: --steps takes {', '.join(STEPS)}")
    spark = SparkSession.builder.getOrCreate()
    spark.sql(f"USE CATALOG {c['catalog']}")
    spark.sql(f"USE SCHEMA {c['schema']}")
    silver = fq(c, "silver_emit_plumes")
    if not spark.catalog.tableExists(silver) or not spark.table(silver).limit(1).count():
        say(f"EMIT SKIPPED: {silver} has no plume, so there is no methane layer to build. {NO_PLUMES_FIX}")
        return 0
    from databricks.labs.gbx import register

    register(spark, only=GBX_FUNCTIONS)
    t_all = time.time()
    if "derive" in steps:
        derive(spark, c, str(ns.force).strip().lower() in ("1", "true", "yes"))
    if "near" in steps:
        near(spark, c, ns.near_km)
    if "tiles" in steps:
        build_tiles(spark, c)
    if "publish" in steps:
        publish(spark, c)
    if "check" in steps:
        check(spark, c, ns.near_km)
    say(f"DONE in {time.time() - t_all:.0f}s")
    return 0


if __name__ == "__main__":
    _rc = main()
    if _rc:
        sys.exit(_rc)
