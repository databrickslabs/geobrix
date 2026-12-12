"""New ground disturbance between the oldest 4-band NAIP and the newest: the `change` task of the strata_lf job (after `land`
and `pipeline`: it reads the staged NAIP and the `wells` table).

Steps (`--steps`, default all):

1. `derive`    for each window (the pad window around the hero lease, the escarpment lease): a VRT of each vintage on the Volume
               (`mint_vrt`), then per 1024-pixel tile of the newer one, GeoBrix: the older warped onto the newer grid, NDVI and
               brightness, 2.4 m blocks, the change rule and the mask (`transformations/change.py`), kept for the step in
               `change_blocks`; the mask's polygons go to `change_pieces`, and the NDVI drop of the blocks becomes a COG,
               `<volume>/cogs/change/ndvi_drop_<window>.cog`.
2. `polygons`  the product: `change_polygons` (dissolved, made valid, opened, area-filtered, the nearest well) with the NDVI
               drop of each polygon (GeoBrix, from the COG), and `change_summary` for both preset leases.
3. `tiles`     the older vintage as the tileset `naip_<year>` (WebP, z12-17, `tiles_webp`) and the polygons as `change` (MVT,
               gzip, z10-16, `tiles_mvt`).
4. `publish`   `naip_<year>.pmtiles` and `change.pmtiles` under `<volume>/tiles/`.
5. `check`     fails the task unless the summary is reproduced by another count over `change_polygons`, the three largest
               polygons are change in the two vintages read with rasterio and numpy, and every tile that meets the older
               picture is written.

    python tiles/change_task.py --catalog <catalog> --schema <schema> --volume <volume>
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
        if (spot / "tiles" / "_change.py").is_file():
            for d in (spot, spot / "transformations"):
                if str(d) not in sys.path:
                    sys.path.insert(0, str(d))
            return
    raise ImportError("tiles/_change.py not found. Fix: deploy the bundle with its sync paths.")


_add_bundle_dirs()
import _config  # noqa: E402
import change as C  # noqa: E402
import raster as R  # noqa: E402
from _bronze import fq  # noqa: E402
from land.sources import ESCARPMENT_AOI_WKT, HERO_AOI_WKT, NAIP_CHANGE_WINDOWS  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from tiles import _change as TC  # noqa: E402
from tiles import _raster as T  # noqa: E402
from tiles import _vector as V  # noqa: E402

STEPS = ("derive", "polygons", "tiles", "publish", "check")
LEASES = (C.Lease("hero", HERO_AOI_WKT, "pad_window"), C.Lease("escarpment", ESCARPMENT_AOI_WKT, "escarpment"))
ATTRIBUTION = "USDA Farm Production and Conservation Business Center, NAIP"
POLYGONS_COMMENT = (
    "Ground newly disturbed between two NAIP flights (well pads, roads cut off): GeoBrix finds the changed 2.4 m blocks in the "
    "pixels (bright and bare now, not before), the product dissolves, opens and filters them, and finds the nearest well. "
    "One row per polygon; geometry is GEOMETRY(4326)."
)
POLYGONS_COLUMNS = {
    "id": "chg_<window>_<n>, numbered north to south",
    "geometry": "The polygon, GEOMETRY(4326)",
    "acres": "Area in acres (computed in UTM zone 13N, EPSG:26913)",
    "ndvi_drop": "Mean NDVI of the older flight less the newer one over the polygon, less the scene offset of -0.0446",
    "first_year": "The older NAIP flight",
    "last_year": "The newer NAIP flight",
    "nearest_well_m": "Metres to the nearest well of the wells table (EPSG:26913), NULL when none is within 5 km",
    "has_well_100m": "A well record lies within 100 m of the polygon",
    "is_pad": "The polygon is 1 to 5 acres, the size of a well pad; larger ones are joined pads or facilities",
    "window_name": "pad_window (around the hero lease) or escarpment",
}
SUMMARY_COMMENT = (
    "New disturbance in each preset lease since the older NAIP flight: acres inside the lease, new pads (1 to 5 acres, centre "
    "inside the lease) and those with no well record within 100 m. One row per lease."
)
SUMMARY_COLUMNS = {
    "aoi_name": "hero or escarpment",
    "since_year": "The older NAIP flight",
    "to_year": "The newer NAIP flight",
    "disturbed_acres_new": "Acres of new disturbance inside the lease",
    "new_pads": "New pads (1 to 5 acres) whose centre is inside the lease",
    "pads_without_well_100m": "New pads with no well record within 100 m",
    "note": "Why a lease has no numbers, when it has none",
}


def say(msg):
    print(msg, flush=True)


def _quote(text):
    return text.replace("'", "''")


def comment(spark, table, text, columns):
    spark.sql(f"COMMENT ON TABLE {table} IS '{_quote(text)}'")
    for col, t in columns.items():
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN {col} COMMENT '{_quote(t)}'")


def dirs(c):
    p = _config.paths_from(c)
    root = os.path.dirname(p["raw_dir"])
    return {"raw": p["raw_dir"], "cogs": f"{root}/cogs/change", "tiles": p["tiles_dir"]}


def _tifs(folder):
    from databricks.labs.gbx.ds._listing import list_files

    return list_files(folder, r".*\.tiff?$", recursive=False, raise_on_empty=False) if os.path.isdir(folder) else []


def _years(folder):
    return sorted(int(n) for n in os.listdir(folder) if n.isdigit()) if os.path.isdir(folder) else []


def vintages(c):
    """`{window: (old_year, old_files, new_year, new_files)}` of the staged NAIP; a window with one vintage is left out."""
    d = dirs(c)
    out = {}
    for win in NAIP_CHANGE_WINDOWS:
        root = f"{d['raw']}/naip_change/{win.name}"
        years = _years(root)
        if not years:
            say(f"WINDOW {win.name}: no older NAIP under {root}")
            continue
        old_year = years[0]
        if win.newest:
            if len(years) < 2:
                say(f"WINDOW {win.name}: one vintage only ({years})")
                continue
            new_year, new_root = years[-1], root
        else:
            new_root = f"{d['raw']}/naip"
            new_year = _years(new_root)[-1]
        out[win.name] = (old_year, _tifs(f"{root}/{old_year}"), new_year, _tifs(f"{new_root}/{new_year}"))
    if not out:
        raise RuntimeError("no window has two NAIP vintages. Fix: run the land task for naip and naip_change.")
    return out


# --- 1. the pixels -------------------------------------------------------------------------------------------------------------


def derive(spark, c, vint):
    """The change pieces of each window (`change_pieces`) and the NDVI drop COG of each; returns `{window: {...}}`."""
    from databricks.labs.gbx.ds._mosaic import mint_vrt
    from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir

    d = dirs(c)
    os.makedirs(d["cogs"], exist_ok=True)
    pieces_table = fq(c, "change_pieces")
    scratch = new_local_temp_dir("strata_change_")
    made, first = {}, True
    try:
        for win in NAIP_CHANGE_WINDOWS:
            if win.name not in vint:
                continue
            old_year, old_files, new_year, new_files = vint[win.name]
            t0 = time.time()
            old_vrt = mint_vrt(old_files, out=f"{d['cogs']}/{win.name}_{old_year}.vrt")
            keep = C.intersect(C.window_utm(win.bbox), C.bounds_of(old_vrt))
            new_files = C.same_grid_files(new_files, keep)
            new_vrt = mint_vrt(new_files, out=f"{d['cogs']}/{win.name}_{new_year}.vrt")
            box = C.intersect(keep, C.bounds_of(new_vrt))
            g = C.grid_of(new_vrt)
            c0, c1, r0, r1 = C.tile_range(g, box)
            say(f"WINDOW {win.name}: {old_year} ({len(old_files)} files, {C.grid_of(old_vrt).res:g} m) against {new_year} ({len(new_files)} files, {g.res:g} m); box {[round(v) for v in box]}; {((c1 - c0) // C.TILE + 1) * ((r1 - r0) // C.TILE + 1)} tiles at most")
            # the blocks are written once, so the polygons and the drop COG do not run the chain twice
            blocks_table = fq(c, "change_blocks")
            C.block_frame(spark, new_vrt, old_vrt, box).select("r", "c", "x0", "x1", "y0", "y1", "mask", "drop").write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(blocks_table)
            blocks = spark.table(blocks_table)
            say(f"BLOCKS {win.name}: {blocks.count()} tiles at 2.4 m ({time.time() - t0:.0f}s)")
            pieces = C.pieces_frame(blocks).withColumn("window_name", F.lit(win.name))
            pieces.write.mode("overwrite" if first else "append").option("overwriteSchema", "true").saveAsTable(pieces_table)
            first = False
            n = spark.table(pieces_table).where(F.col("window_name") == win.name).count()
            say(f"PIECES {win.name}: {n} polygons of changed blocks ({time.time() - t0:.0f}s)")
            t1 = time.time()
            tiles_dir = f"{d['cogs']}/.tiles_drop_{win.name}"
            shutil.rmtree(tiles_dir, ignore_errors=True)
            paths = C.write_block_tiles(blocks, "drop", tiles_dir, f"drop_{win.name}")
            cog = R.mosaic_to_cog(paths, d["cogs"], f"ndvi_drop_{win.name}", scratch)
            shutil.rmtree(tiles_dir, ignore_errors=True)
            say(f"COG {cog}: {len(paths)} tiles, {os.path.getsize(cog) / 1e6:.1f} MB ({time.time() - t1:.0f}s)")
            spark.sql(f"DROP TABLE IF EXISTS {blocks_table}")
            made[win.name] = {"old_year": old_year, "new_year": new_year, "drop_cog": cog, "old_vrt": old_vrt, "new_vrt": new_vrt}
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    return made


# --- 2. the product --------------------------------------------------------------------------------------------------------------


def polygons(spark, c, vint):
    d = dirs(c)
    windows = {w: (v[0], v[2]) for w, v in vint.items()}
    stage, out, summary = fq(c, "change_polygons_stage"), fq(c, "change_polygons"), fq(c, "change_summary")
    t0 = time.time()
    spark.sql(C.polygons_sql(fq(c, "change_pieces"), fq(c, "wells"), stage, windows))
    n = spark.table(stage).count()
    say(f"POLYGONS {stage}: {n} ({time.time() - t0:.0f}s)")
    parts = []
    for w in windows:
        cog = f"{d['cogs']}/ndvi_drop_{w}.cog"
        parts.append(C.zonal_drop(spark, spark.table(stage).where(F.col("window_name") == w).select("id", "wkt_utm"), cog))
    drops = parts[0]
    for p in parts[1:]:
        drops = drops.unionByName(p)
    cols = ["id", "geometry", "acres", F.round("ndvi_drop", 4).alias("ndvi_drop"), "first_year", "last_year", "nearest_well_m", "has_well_100m", "is_pad", "window_name"]
    final = spark.table(stage).join(drops, "id", "left").select(*cols)
    final.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(out)
    spark.sql(f"DROP TABLE IF EXISTS {stage}")
    comment(spark, out, POLYGONS_COMMENT, POLYGONS_COLUMNS)
    agg = spark.table(out).groupBy("window_name").agg(F.count("*").alias("n"), F.round(F.sum("acres"), 1).alias("acres"), F.sum(F.col("is_pad").cast("int")).alias("pads"), F.round(F.avg("ndvi_drop"), 4).alias("drop")).collect()
    for r in agg:
        say(f"CHANGE {r.window_name}: {r.n} polygons, {r.acres} acres, {r.pads} pad-sized, mean NDVI drop {r.drop}")
    spark.sql(C.summary_sql(out, summary, LEASES, windows))
    comment(spark, summary, SUMMARY_COMMENT, SUMMARY_COLUMNS)
    for r in spark.table(summary).orderBy("aoi_name").collect():
        say(f"SUMMARY {r.aoi_name}: {r.disturbed_acres_new} acres newly disturbed since {r.since_year} (to {r.to_year}), {r.new_pads} new pads, {r.pads_without_well_100m} without a well within 100 m {r.note or ''}")
    return out


# --- 3. the tiles ----------------------------------------------------------------------------------------------------------------


def old_picture(c, vint):
    """The RGB picture COG of the older vintage over the pad window (`R.mosaic_rgba`, as the newest's), made once."""
    from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir
    from land.sources import NAIP_BBOX

    old_year, old_files, _, _ = vint["pad_window"]
    d = dirs(c)
    name = f"naip_{old_year}_rgb"
    path = f"{d['cogs']}/{name}.cog"
    if os.path.exists(path):
        return old_year, path
    scratch = new_local_temp_dir("strata_change_pic_")
    try:
        t0 = time.time()
        local = []
        for f in old_files:
            dst = os.path.join(scratch, os.path.basename(f))
            shutil.copyfile(f, dst)
            local.append(dst)
        res = C.grid_of(local[0]).res
        mosaic = R.mosaic_rgba(local, os.path.join(scratch, "pic.tif"), NAIP_BBOX, res=res)
        from databricks.labs.gbx.pyrx.core.preparer import prepare_cog

        out, status = prepare_cog(mosaic, d["cogs"], blocksize=512, resampling="AVERAGE", compress="auto", bigtiff="IF_SAFER", skip_if_exists=False, out_name=name)
        if out is None:
            raise RuntimeError(f"COG of the {old_year} picture failed: {status}. Fix: read the message, then run the step again.")
        say(f"PICTURE {out}: {os.path.getsize(out) / 1e6:.0f} MB at {res:g} m ({time.time() - t0:.0f}s)")
        return old_year, out
    finally:
        shutil.rmtree(scratch, ignore_errors=True)


def count_tiles(spark, table, name, path, ts):
    """Fail unless every tile that meets the picture's outline is written (0.1% may be missing), zoom by zoom."""
    bounds = T.raster_bounds(path)
    outline = T.raster_footprint(path)
    present = {(r.z, r.x, r.y) for r in spark.table(table).where(F.col("tileset") == name).select("z", "x", "y").collect()}
    for z in range(ts.zmin, ts.zmax + 1):
        want = T.expected_tile_set(bounds, z, outline)
        have = {t for t in present if t[0] == z}
        missing = sorted(want - have)
        say(f"TILE-COUNT {name} z{z}: {len(have)} written, {len(want)} meet the picture, {len(missing)} missing")
        if len(missing) > 0.001 * len(want):
            raise RuntimeError(f"tileset {name} z{z}: {len(missing)} of {len(want)} tiles missing, e.g. {missing[:5]}. Fix: read the job log for a window that gave no tiles.")


def build_tiles(spark, c, vint):
    year, pic = old_picture(c, vint)
    ts = TC.old_tileset(year)
    t0 = time.time()
    jobs = T.shard_jobs(pic, T.raster_bounds(pic), ts.zmin, ts.zmax, ts.parent, ts.low_res)
    frame = T.pyramid_frame(spark, jobs, fmt=ts.fmt)
    meta = {"name": ts.name, "description": ts.description, "attribution": ATTRIBUTION}
    T.write_raster_tileset(spark, frame, fq(c, ts.table), ts.name, "webp", metadata=meta)
    say(f"TILESET {ts.name}: {spark.table(fq(c, ts.table)).where(F.col('tileset') == ts.name).count()} tiles in {fq(c, ts.table)} ({time.time() - t0:.0f}s)")
    count_tiles(spark, fq(c, ts.table), ts.name, pic, ts)
    t1 = time.time()
    rows = V.gzip_tiles(TC.change_tile_rows(spark.table(fq(c, "change_polygons"))))
    meta = {"name": TC.CHANGE_TILESET, "description": "Ground newly disturbed between two NAIP flights", "attribution": ATTRIBUTION, "vector_layers": TC.change_vector_layers()}
    V.write_tileset(spark, rows, fq(c, V.TILE_TABLE), TC.CHANGE_TILESET, metadata=meta, tile_compression=V.TILE_COMPRESSION)
    stats = spark.table(fq(c, V.TILE_TABLE)).where(F.col("tileset") == TC.CHANGE_TILESET).agg(F.count("*").alias("n"), F.max(F.length("tile")).alias("big")).collect()[0]
    say(f"TILESET {TC.CHANGE_TILESET}: {stats.n} tiles in {fq(c, V.TILE_TABLE)}, largest {stats.big} bytes ({time.time() - t1:.0f}s)")
    if not stats.n:
        raise RuntimeError("the change tileset has no tiles. Fix: run the polygons step; change_polygons is empty.")
    return ts


# --- 4. the archives ---------------------------------------------------------------------------------------------------------------


def publish(spark, c, vint):
    from databricks.labs.gbx.pmtiles import pmtiles_info
    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_pmtiles

    folder = dirs(c)["tiles"]
    os.makedirs(folder, exist_ok=True)
    ts = TC.old_tileset(vint["pad_window"][0])
    for name, table, meta in (
        (ts.name, ts.table, {"name": ts.name, "description": ts.description, "attribution": ATTRIBUTION}),
        (TC.CHANGE_TILESET, V.TILE_TABLE, {"name": TC.CHANGE_TILESET, "description": "Ground newly disturbed between two NAIP flights", "attribution": ATTRIBUTION, "vector_layers": TC.change_vector_layers()}),
    ):
        path = f"{folder}/{name}.pmtiles"
        t0 = time.time()
        gbx_tiles_to_pmtiles(spark, fq(c, table), path, tileset=name, metadata=meta)
        info = pmtiles_info(path)
        header = {k: info[k] for k in ("tile_type", "tile_compression", "min_zoom", "max_zoom", "bounds", "tile_count")}
        say(f"PMTILES {path}: {os.path.getsize(path)} bytes in {time.time() - t0:.1f}s; header {header}")


# --- 5. the checks ---------------------------------------------------------------------------------------------------------------


def check(spark, c, vint):
    """Fail the task when the summary or the three largest polygons disagree with an independent reading."""
    summary = {r.aoi_name: r for r in spark.table(fq(c, "change_summary")).collect()}
    again = {r.aoi_name: r for r in spark.sql(C.recount_sql(fq(c, "change_polygons"), LEASES)).collect()}
    for name in summary:
        s, a = summary[name], again[name]
        say(f"CHECK {name}: summary {s.disturbed_acres_new} acres, {s.new_pads} pads, {s.pads_without_well_100m} without a well; recount {a.acres:.2f} acres (EPSG:5070), {a.pads} pads, {a.no_well} without a well")
        if abs(a.acres - s.disturbed_acres_new) > max(0.01 * s.disturbed_acres_new, 0.05) or a.pads != s.new_pads or a.no_well != s.pads_without_well_100m:
            raise RuntimeError(f"check failed: the summary of {name} is not what change_polygons gives. Fix: read the polygons step.")
    largest = spark.table(fq(c, "change_polygons")).orderBy(F.desc("acres")).limit(3).select("id", "acres", "ndvi_drop", "window_name", F.call_function("st_astext", F.call_function("st_transform", F.col("geometry"), F.lit(C.UTM_SRID))).alias("wkt")).collect()
    if len(largest) < 3:
        raise RuntimeError(f"check failed: {len(largest)} change polygons, fewer than 3. Fix: read the derive step.")
    for p in largest:
        old_year, old_files, new_year, new_files = vint[p.window_name]
        keep = C.intersect(C.bounds_of(f"{dirs(c)['cogs']}/{p.window_name}_{old_year}.vrt"), C.bounds_of(f"{dirs(c)['cogs']}/{p.window_name}_{new_year}.vrt"))
        files = C.same_grid_files(new_files, keep)
        s = C.spot_check(p.wkt, files, old_files, C.grid_of(files[0]).res)
        say(f"CHECK {p.id} ({p.acres} acres): {s['flagged_share']:.0%} of its {s['blocks']} blocks meet the rule in numpy; brightness {s['bright_old']:.0f} in {old_year}, {s['bright_new']:.0f} in {new_year}; NDVI drop {s['ndvi_drop']:.4f} (numpy) against {p.ndvi_drop} (GeoBrix)")
        if s["flagged_share"] < 0.75 or s["bright_new"] < C.BRIGHT_NEW_MIN - 10 or s["bright_new"] - s["bright_old"] < 10 or abs(s["ndvi_drop"] - p.ndvi_drop) > 0.01:
            raise RuntimeError(f"check failed: {p.id} is not change in the two vintages read with numpy. Fix: read the derive step.")
    say("CHECK ok: the summary is reproduced and the three largest polygons are change in both vintages")


# --- main --------------------------------------------------------------------------------------------------------------------------


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    _config.add_cfg_args(ap)
    ap.add_argument("--steps", default="", help=f"comma list of {', '.join(STEPS)}; empty runs all")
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
    from databricks.labs.gbx import register

    register(spark, only=["gbx_rst_fromfile", "gbx_rst_tooverlappingtiles", "gbx_rst_align_to", "gbx_rst_ndvi", "gbx_rst_mapalgebra", "gbx_rst_resample_to_res", "gbx_rst_threshold", "gbx_rst_polygonize", "gbx_rst_clip", "gbx_rst_avg", "gbx_rst_xyzpyramid", "gbx_st_asmvt_pyramid"])
    t_all = time.time()
    vint = vintages(c)
    for w, (oy, of, ny, nf) in vint.items():
        say(f"VINTAGES {w}: {oy} ({len(of)} files) and {ny} ({len(nf)} files)")
    if "derive" in steps:
        derive(spark, c, vint)
    if "polygons" in steps:
        polygons(spark, c, vint)
    if "tiles" in steps:
        build_tiles(spark, c, vint)
    if "publish" in steps:
        publish(spark, c, vint)
    if "check" in steps:
        check(spark, c, vint)
    say(f"DONE in {time.time() - t_all:.0f}s")


if __name__ == "__main__":
    main()
