"""Stage the inputs of the raster-genie series and land them: the first task of the raster_genie_lf job.

It runs the staging of notebooks 01 to 03 through the modules of `land/`: the Texas counties, the state outline, the fire
perimeter, the wells and the census block groups (the files the pipeline reads); the Standard tier (the clearest scene of each
MGRS tile in each quarter, the elevation and the land cover for the state); the Smokehouse Creek scenes and population; and
the Enhanced tier of the focus areas (monthly scenes and 10 m elevation). Every master COG is a row of the `rasters` table,
with its FILE column, written with `gbx_file_write` and merged by `asset_id`. The `downloads` table is the ledger.

A file counts as held when the ledger lists it and it is still on the Volume at the recorded size. A master COG that is on the
Volume and passes the checks, but is not in the ledger yet (a raw dir that the notebook series staged), is adopted: it is
recorded and landed, never fetched again. So a first run over the notebook series' Volume downloads nothing, and a run for
a new quarter or year fetches only what is missing.

    python land/land_task.py --catalog geospatial_docs --schema raster_genie_lf --volume data --raw-dir "" \\
        --standard-year 2024 --quarters Q1,Q2,Q3,Q4 --standard-res-m 20 --enhanced-years 2023,2024 --enhanced-cadence monthly
"""

from __future__ import annotations

import argparse
import datetime
import functools
import json
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


def lakeflow_dir(here=None):
    """The bundle folder: the one that holds `land/scenes.py` and `transformations/_config.py`. A job task runs this file with
    its own folder on sys.path and maybe no `__file__`, so the sys.path entries and the working directory are tried too.
    """
    spots = [Path(here).parent.parent] if here else []
    for p in [*sys.path, os.getcwd()]:
        if p:
            spots += [Path(p), Path(p).parent]
    for spot in spots:
        if (spot / "land" / "scenes.py").is_file() and (spot / "transformations" / "_config.py").is_file():
            return str(spot.resolve())
    raise ImportError("land/scenes.py not found next to the land folder. Fix: deploy the whole bundle folder.")


_here = globals().get("__file__")
_root = lakeflow_dir(os.path.dirname(os.path.abspath(_here)) if _here else None)
# A task runs this file as a script, so its own folder (land/) leads sys.path. The entry script is not named `land`, so `import land`
# finds the package in the bundle folder, which goes first. The bundle folder and transformations/ lead, whatever sys.path held.
for _p in (_root, os.path.join(_root, "transformations")):
    while _p in sys.path:
        sys.path.remove(_p)
sys.path[:0] = [_root, os.path.join(_root, "transformations")]

import _config as C  # noqa: E402

import land.scenes as scenes_module  # noqa: E402
from land import cogs, ledger, sources  # noqa: E402
from land.fanout import one_task_per_row  # noqa: E402
from land.scenes import (  # noqa: E402
    S2_BANDS,
    check_master,
    check_stack_threads,
    choose_scene_pairs,
    clear_items,
    enhanced_asset_id,
    enhanced_selection,
    grid_boxes,
    is_current,
    items_from_rows,
    least_cloud_per_tile,
    quarter_periods,
    stack_on_driver,
    stage_scene,
    standard_asset_id,
)

STACK_THREADS = scenes_module.DEFAULT_STACK_THREADS  # scenes the Enhanced tier stacks at once on the driver
BATCH = 25  # scenes staged between two ledger checkpoints: a stop loses at most one batch
LAND_BATCH = 100  # rows landed between two merges
CHECK_THREADS = 8
S2_SOURCE = "Sentinel-2 L2A, Microsoft Planetary Computer"
S2_LICENSE = "Copernicus Sentinel data: free, full and open"
DEM30_SOURCE = "USGS 3DEP seamless 30 m elevation, Microsoft Planetary Computer"
DEM10_SOURCE = "USGS 3DEP seamless 10 m elevation, Microsoft Planetary Computer"
DEM_LICENSE = "Public domain (USGS)"
POP_SOURCE = "WorldPop 2020 constrained population, USA (people per pixel)"
DEM30_PREVIEW_DEG = 8 / 3600
WC_PREVIEW_DEG = 16 * 10 / 111320
FAILS = (
    []
)  # (asset_id, why) of the scenes that failed; the run raises at the end, after every stage has landed what it could

RASTERS_COMMENT = (
    "One row per master COG: Sentinel-2 L2A scenes, WorldPop population, elevation and WorldCover land cover, "
    "each registered through a FILE column."
)
RASTERS_COLUMNS = {
    "asset_id": "Unique id of the master COG",
    "product": "s2_l2a (Sentinel-2 L2A imagery), population (WorldPop people per pixel), dem (elevation in metres: 30 m for the state, 10 m for the focus areas) or land_cover (ESA WorldCover classes)",
    "tier": "standard (all of Texas: the clearest scene of each tile in each quarter, raw bands, no cloud mask; elevation and land cover) or enhanced (focus areas and events: cloud-masked Sentinel-2 scenes, 10 m elevation)",
    "aoi_id": "The area (aois.aoi_id) the asset was landed for",
    "acquired_date": "Acquisition date of the scene; the reference year for population",
    "bands": "Band names in band order; the position in this array is the 1-based band index. Sentinel-2: B02, B03, B04, B08, B11, B12, SCL; elevation: elevation; land cover: map",
    "crs": "Coordinate reference system of the COG",
    "resolution_m": "Native pixel size in metres",
    "footprint": "Extent of the COG as a GEOMETRY(4326)",
    "valid_pct": "Percent of pixels that hold data (not nodata)",
    "cloud_pct": "Scene-level cloud cover in percent (Sentinel-2 only)",
    "source": "Where the data comes from",
    "license": "Licence of the data",
    "path": "Volume path of the COG",
    "file": "FILE EXTERNAL reference to the COG; pass it to gbx_rst_fromfile",
}
SCENE_ASSETS_COMMENT = (
    "One row per Sentinel-2 band file downloaded for the Smokehouse Creek fire: the STAC item, the band, the scene date, "
    "the tile, the relative orbit, cloud cover and processing baseline."
)

# One landing row per asset: asset_id, product, tier, aoi_id, acquired_date, bands, source, license, cloud_pct, path, preview_res.
LANDING_SCHEMA = (
    "asset_id string, product string, tier string, aoi_id string, acquired_date date, bands array<string>, "
    "source string, license string, cloud_pct double, path string, preview_res double"
)
# t: a header-only tile (CRS, pixel size, bounds). preview: a coarse overview read (valid pixels).
RASTERS_SELECT = """
    SELECT asset_id, product, tier, aoi_id, acquired_date, bands,
           concat('EPSG:', CAST(gbx_rst_srid(t) AS STRING)) AS crs,
           CASE WHEN gbx_rst_srid(t) IN (4326, 4269)
                THEN abs(gbx_rst_pixelheight(t)) * 111320.0
                ELSE abs(gbx_rst_pixelwidth(t)) END AS resolution_m,
           st_transform(st_setsrid(st_geomfromwkb(gbx_rst_boundingbox(t)), gbx_rst_srid(t)), 4326) AS footprint,
           round(100.0 * gbx_rst_pixelcount(preview)[0] / (gbx_rst_width(preview) * gbx_rst_height(preview)), 1) AS valid_pct,
           cloud_pct, source, license, path
    FROM landing_tiles
"""
STAGE_SCHEMA = "path string, size long, error string, scratch string"


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    C.add_cfg_args(ap)
    return ap.parse_args(argv)


class Ctx:
    """What every stage shares: the session, the settings, the folders and the table names."""

    def __init__(self, spark, c):
        from databricks.labs.gbx.stac import StacClient

        self.spark, self.c, self.raw = spark, c, C.raw_dir(c)
        self.d = C.dirs(self.raw)
        self.stac = StacClient()
        schema = f"{c['catalog']}.{c['schema']}"
        self.rasters, self.downloads, self.scene_assets = (
            f"{schema}.{t}" for t in ("rasters", "downloads", "s2_scene_assets")
        )
        self.rasters_new = f"{schema}.rasters_new"  # scratch: the new rows, before the merge


# ---- reference files (pure helpers over shapely and pyarrow) ---------------------------------------------------------------


def geometries(path):
    """The shapely geometries of the WKB column `geom_wkb` of a Parquet file."""
    import pyarrow.parquet as pq
    from shapely import wkb

    return [wkb.loads(bytes(b)) for b in pq.read_table(path, columns=["geom_wkb"]).column("geom_wkb").to_pylist()]


def write_state_outline(counties_parquet, dest):
    """The outline of the state as one geometry: the union of its counties, written as GeoParquet `dest` (column `geom_wkb`)."""
    import pyarrow as pa
    import shapely
    from shapely.ops import unary_union

    if os.path.isfile(dest):
        return dest
    outline = unary_union(geometries(counties_parquet))
    return sources._write_geoparquet(pa.table({"geom_wkb": pa.array([shapely.to_wkb(outline)], pa.binary())}), dest)


def counties_meeting(counties_parquet, bboxes):
    """The sorted county FIPS (three digits) of the counties whose outline touches a box of `bboxes`."""
    import pyarrow.parquet as pq
    from shapely import wkb
    from shapely.geometry import box

    table = pq.read_table(counties_parquet, columns=["geoid", "geom_wkb"]).to_pylist()
    boxes = [box(*b) for b in bboxes]
    return sorted({r["geoid"][2:5] for r in table if any(b.intersects(wkb.loads(bytes(r["geom_wkb"]))) for b in boxes)})


def write_wells_parquet(geojson, dest):
    """The wells of the University Lands GeoJSON as a plain Parquet file `dest`: one row per well with a point (`sources.read_wells`)."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    if os.path.isfile(dest):
        return dest
    wells = sources.read_wells(geojson)
    schema = pa.schema(
        [
            ("api", pa.string()),
            ("operator", pa.string()),
            ("status", pa.string()),
            ("type", pa.string()),
            ("spud_date", pa.date32()),
            ("county", pa.string()),
            ("lon", pa.float64()),
            ("lat", pa.float64()),
        ]
    )
    table = pa.Table.from_pylist(wells, schema=schema)
    part = dest + ".part"
    pq.write_table(table, part)
    os.replace(part, dest)
    return dest


def wc_tile(item_id):
    """The 3-degree tile code of a WorldCover item, such as N30W099; the whole id when it holds none."""
    m = re.search(r"[NS]\d{2}[EW]\d{3}", item_id)
    return m.group(0) if m else cogs.safe_name(item_id)


# ---- the ledger and the landing --------------------------------------------------------------------------------------------


def _lit(text):
    """A SQL string literal: escape the backslash and the single quote."""
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def comment_table(spark, tbl, table_comment, columns):
    """Genie reads comments: describe a table and its columns."""
    spark.sql(f"COMMENT ON TABLE {tbl} IS {_lit(table_comment)}")
    for col, text in columns.items():
        spark.sql(f"ALTER TABLE {tbl} ALTER COLUMN {col} COMMENT {_lit(text)}")


def pixel_size(path):
    """The pixel size (x) of the master COG at `path`, in the units of its CRS (metres for a Sentinel-2 scene)."""
    import rasterio

    with rasterio.open(path) as ds:
        return abs(ds.res[0])


def valid_master(path, current=True, res_m=None):
    """True when `path` is a whole master COG (`check_master`) that this version of the stacker wrote (`current`: its
    `GBX_STACK_VERSION` tag is not older) and, when `res_m` is given, whose pixel size is `res_m` to 1 percent. A stale file (an
    old stack version, a scene from before the 20 m Standard grid) is not valid: it is stacked again, never adopted."""
    try:
        check_master(path)
        if current and not is_current(path):
            return False
        return res_m is None or abs(pixel_size(path) - res_m) <= 0.01 * res_m
    except (
        Exception
    ):  # noqa: BLE001 - check_master says ValueError; rasterio raises its own errors for a file it cannot open
        return False


def held_or_adopt(X, product, pairs, res_m=None, current=True):
    """The asset ids the run holds among `pairs` (asset_id, path): the ledger's, plus every file that is on the Volume, passes
    `valid_master` (the current stack version, and the pixel size `res_m`) and is not in the ledger yet. Those are recorded
    now, so they count as held from here on. Returns (held ids, number adopted)."""
    held = ledger.held(X.spark, X.downloads, product, [a for a, _ in pairs])
    rest = [(a, p) for a, p in pairs if a not in held and os.path.isfile(p)]
    adopted = []
    if rest:
        with ThreadPoolExecutor(CHECK_THREADS) as ex:
            oks = list(ex.map(lambda ap: valid_master(ap[1], current, res_m), rest))
        adopted = [
            dict(asset_id=a, product=product, path=p, size=os.path.getsize(p), valid=True)
            for (a, p), ok in zip(rest, oks)
            if ok
        ]
        stale = len(rest) - len(adopted)
        if stale:
            print(f"... {stale} file(s) on the Volume are not current or not at {res_m} m: they are stacked again")
        ledger.record(X.spark, X.downloads, adopted)
    return held | {r["asset_id"] for r in adopted}, len(adopted)


def write_rasters(X, batch):
    """Land one batch of rows: the first batch of a run over no `rasters` table creates it, the others merge by `asset_id`."""
    from databricks.labs.gbx.ds.file_gbx import gbx_file_write
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as F

    spark = X.spark
    (
        spark.createDataFrame(batch, LANDING_SCHEMA)
        .withColumn("t", rx.rst_fromfile(F.col("path")))
        .withColumn("preview", F.expr("gbx_rst_fromfile(path, 'GTiff', NULL, NULL, preview_res)"))
        .createOrReplaceTempView("landing_tiles")
    )
    rasters_df = spark.sql(RASTERS_SELECT)
    if not spark.catalog.tableExists(X.rasters):
        gbx_file_write(rasters_df, X.rasters, file_mode="external", file_col="file", overwrite=True)
        return
    try:
        gbx_file_write(rasters_df, X.rasters_new, file_mode="external", file_col="file", overwrite=True)
        ledger.merge_rasters(spark, X.rasters, spark.table(X.rasters_new))
    finally:  # a failed merge must not leave the scratch table behind
        spark.sql(f"DROP TABLE IF EXISTS {X.rasters_new}")


def land_assets(X, rows, written, held, label, step_of):
    """Land the rows of `rows` (asset_id -> landing tuple) that `ledger.to_land` picks: a file written in this run, or a held
    file whose row is missing. Returns the number landed."""
    from databricks.labs.gbx import progress

    existing = set()
    if X.spark.catalog.tableExists(X.rasters):
        existing = {r["asset_id"] for r in X.spark.table(X.rasters).select("asset_id").collect()}
    todo = [rows[i] for i in ledger.to_land(rows, existing, written=written, held=held)]
    with progress.step(f"Landing the {label} COGs as FILE rows", expected="2-6 min per 100 rows", of=step_of) as st:
        for b in range(0, len(todo), LAND_BATCH):
            write_rasters(X, todo[b : b + LAND_BATCH])
            print(f"... landed {min(b + LAND_BATCH, len(todo))} of {len(todo)} {label} rows")
        if not todo:
            print(f"... every {label} COG is already in {X.rasters} (skip)")
        st.rows(len(todo))
    return len(todo)


# ---- searching and staging scenes ------------------------------------------------------------------------------------------


def search_items(X, bbox, step, start, end, area):
    """Sentinel-2 L2A scenes over `bbox` between two dates whose footprint meets `area` (a shapely geometry): one dict per scene,
    with the href of each band file."""
    from pyspark.sql import functions as F
    from shapely.geometry import box

    names = list(S2_BANDS)
    cells = X.spark.createDataFrame(
        [
            (json.dumps({"type": "Polygon", "coordinates": [[[w, s], [e, s], [e, n], [w, n], [w, s]]]}),)
            for (w, s, e, n) in grid_boxes(bbox, step=step)
        ],
        ["geojson"],
    )
    found = X.stac.search(cells, geojson_col="geojson", collections=["sentinel-2-l2a"], datetime=f"{start}/{end}")
    rows = (
        found.filter(F.col("asset_name").isin(*names))
        .select(
            "item_id",
            "item_bbox",
            "asset_name",
            "href",
            F.col("item_properties")["s2:mgrs_tile"].alias("tile"),
            F.col("item_properties")["eo:cloud_cover"].alias("cloud"),
            F.col("item_properties")["s2:nodata_pixel_percentage"].alias("nodata"),
            F.col("item_properties")["datetime"].alias("datetime"),
            F.col("item_properties")["s2:processing_baseline"].alias("baseline"),
        )
        .groupBy("item_id")
        .agg(
            F.first("item_bbox").alias("bbox"),
            F.first("tile").alias("tile"),
            F.first("cloud").alias("cloud"),
            F.first("nodata").alias("nodata"),
            F.first("datetime").alias("datetime"),
            F.first("baseline").alias("baseline"),
            F.map_from_entries(F.collect_list(F.struct("asset_name", "href"))).alias("hrefs"),
        )
        .collect()
    )
    return items_from_rows(rows, len(names), lambda b: area.intersects(box(*b)))


def stage_batches(X, groups, stage_udf, step_of, label, driver_threads=None):
    """Download and stack the scenes of `groups` ((band folder, download bbox or None, scenes)) in batches of `BATCH`. The
    workers download. With `driver_threads` None each scene then stacks on its own worker (`stage_udf`: the 20 m Standard
    tier and the fire); with a number the driver stacks that many scenes at once (`stack_on_driver`: the 10 m Enhanced
    tier, whose full tiles are too big for a worker task). The ledger records a batch when it is done. Returns the ids of
    the scenes written; a scene that failed goes to `FAILS`."""
    from databricks.labs.gbx import progress

    spark = X.spark
    n_all = sum(len(s) for _, _, s in groups)
    staged, done_n, t0 = set(), 0, time.time()
    announced = False
    with progress.step(f"Staging the {label} scenes", expected="about 1-4 min per 25 scenes", of=step_of) as st:
        for band_dir, bbox, scenes in groups:
            for b in range(0, len(scenes), BATCH):
                batch = scenes[b : b + BATCH]
                hrefs = spark.createDataFrame(
                    [(s["item_id"], name, s["hrefs"][name]) for s in batch for name in S2_BANDS],
                    "item_id string, asset_name string, href string",
                )
                kw = {} if bbox is None else {"bbox": list(bbox), "bbox_crs": "EPSG:4326"}
                dl = X.stac.download(hrefs, band_dir, partitions=len(batch) * len(S2_BANDS), **kw).collect()
                files = {}  # item_id -> {band: path}
                for r in dl:
                    if r["is_out_file_valid"]:
                        files.setdefault(r["item_id"], {})[r["asset_name"]] = r["out_file_path"]
                ready = []
                for s in batch:
                    if len(files.get(s["item_id"], {})) == len(S2_BANDS):
                        ready.append(
                            (len(ready), s["asset_id"], json.dumps(files[s["item_id"]]), s["out"], s["baseline"])
                        )
                    else:
                        FAILS.append((s["asset_id"], "a band download failed"))
                if ready and driver_threads is not None:
                    jobs = [
                        dict(asset_id=a, files=json.loads(fj), out=out, baseline=bl) for _i, a, fj, out, bl in ready
                    ]
                    done, failed, where = stack_on_driver(jobs, driver_threads)
                    if not announced:
                        print(
                            f"... stacking on the driver, {driver_threads} at a time, scratch {', '.join(sorted(where)) or 'unknown'}"
                        )
                        announced = True
                    FAILS.extend(failed)
                    ledger.record(spark, X.downloads, done)
                    staged.update(d["asset_id"] for d in done)
                elif ready:
                    ready_df = spark.createDataFrame(
                        ready, "idx int, asset_id string, band_files string, out string, baseline string"
                    )
                    stacked = (
                        one_task_per_row(ready_df, len(ready))
                        .select("asset_id", stage_udf("band_files", "out", "baseline").alias("r"))
                        .collect()
                    )
                    print(
                        f"... working storage: {', '.join(sorted({r['r']['scratch'] or 'unknown' for r in stacked}))}"
                    )
                    done = []
                    for r in stacked:
                        if r["r"]["error"] is None:
                            done.append(
                                dict(
                                    asset_id=r["asset_id"],
                                    product="s2_l2a",
                                    path=r["r"]["path"],
                                    size=r["r"]["size"],
                                    valid=True,
                                )
                            )
                        else:
                            FAILS.append((r["asset_id"], r["r"]["error"]))
                    ledger.record(spark, X.downloads, done)
                    staged.update(d["asset_id"] for d in done)
                done_n += len(batch)
                left = (n_all - done_n) * (time.time() - t0) / done_n
                print(
                    f"... staged {done_n} of {n_all} {label} scenes, {len(FAILS)} failed, about {left / 60:.0f} min left"
                )
        st.note(f"{len(staged)} scenes written, {len(FAILS)} failed")
    if not n_all:
        print(f"... nothing to stage: every chosen {label} scene is held")
    return staged


def dem_assets(X, bbox, raw_dir, out_dir, prefix, label, resolution):
    """Download the 3DEP elevation tiles over `bbox` and rewrite them as master COGs (`cogs.master_cogs`); returns the assets."""
    from databricks.labs.gbx.sample.dem import DemDownloader

    dem = DemDownloader().download(bbox, raw_dir, resolution=resolution, spark=X.spark).collect()
    bad = [r for r in dem if not r["is_out_file_valid"]]
    if not dem or bad:
        raise RuntimeError(
            f"{len(bad) or 'no'} elevation download(s) failed of {len(dem)} for {label}. Fix: run the task again; finished files are skipped."
        )
    return cogs.master_cogs(
        {r["out_file_path"]: cogs.safe_name(r["item_id"]) for r in dem},
        out_dir,
        prefix,
        f"{label} elevation",
        verbose=False,
    )


# ---- the stages ------------------------------------------------------------------------------------------------------------


def stage_context(X):
    """The reference files the pipeline reads: counties, state outline, wells and block groups of the counties that meet a focus
    area. Each is written once; a file that exists is kept (the block groups only when it was built for the
    same counties)."""
    from databricks.labs.gbx import progress

    with progress.step(
        "Counties, state outline, wells and block groups", expected="1-15 min on a first run", of=(1, 6)
    ) as st:
        for d in (X.d["context"], X.d["wells"]):
            os.makedirs(d, exist_ok=True)
        counties = sources.tiger_counties(C.STATE_FIPS, X.d["context"])
        write_state_outline(counties, C.state_path(X.raw))
        write_wells_parquet(sources.texas_wells(X.d["wells"], spark=X.spark), C.wells_path(X.raw))
        fips = counties_meeting(counties, [a["bbox"] for a in C.FOCUS_AREAS.values()])
        got = sources.block_groups(C.STATE_FIPS, fips, X.d["context"])
        if got != C.block_groups_path(X.raw):
            raise RuntimeError(f"block groups were written to {got}, not {C.block_groups_path(X.raw)}")
        st.note(f"{len(fips)} counties meet a focus area")


def stage_standard(X):
    """Notebook 02: the Standard tier."""
    from databricks.labs.gbx import progress
    from pyspark import cloudpickle
    from pyspark.sql import functions as F
    from shapely.prepared import prep

    c, d = X.c, X.d
    cloudpickle.register_pickle_by_value(
        scenes_module
    )  # a worker cannot import `land`: the pickle carries the module by value
    periods = quarter_periods(c["standard_year"])
    quarters = c["quarters"]
    ref = {10: "B04", 20: "B11"}[c["standard_res_m"]]
    n_steps = len(quarters) + 5
    outline = geometries(C.state_path(X.raw))[0]
    area = prep(outline)

    with progress.step("Planning: the MGRS tiles that meet Texas", expected="1-3 min", of=(1, n_steps)) as st:
        plan = search_items(X, sources.TX_BBOX, 2.0, f"{c['standard_year']}-01-01", f"{c['standard_year']}-01-12", area)
        tiles = sorted({i["properties"]["s2:mgrs_tile"] for i in plan})
        st.note(f"{len(tiles)} tiles")
    print(
        f"... {c['standard_year']} quarters: {', '.join(quarters)}; {len(tiles)} tiles; scenes stacked at {c['standard_res_m']} m on {ref}"
    )

    chosen = {}  # (mgrs_tile, quarter) -> the scene
    for i, q in enumerate(quarters, 1):
        start, end = periods[q]
        with progress.step(f"Searching {c['standard_year']} {q}", expected="1-5 min", of=(1 + i, n_steps)) as st:
            items = search_items(X, sources.TX_BBOX, 2.0, start, end, area)
            picked = least_cloud_per_tile(clear_items(items, C.STANDARD_MAX_CLOUD, C.MAX_NODATA), {q: (start, end)})
            by_id = {it["id"]: it for it in items}
            for (tile, quarter), item in picked.items():
                chosen[(tile, quarter)] = by_id[item["id"]]
            st.note(f"{len(items)} scenes searched, {len(picked)} chosen")
    scenes = []
    for (tile, quarter), item in sorted(chosen.items()):
        asset_id = standard_asset_id(tile, item["properties"]["datetime"])
        scenes.append(
            dict(
                asset_id=asset_id,
                tile=tile,
                quarter=quarter,
                item_id=item["id"],
                baseline=item["baseline"],
                cloud=float(item["properties"]["eo:cloud_cover"]),
                acquired=item["properties"]["datetime"][:10],
                hrefs=item["hrefs"],
                out=f"{d['std_s2']}/{quarter}/{asset_id}.tif",
            )
        )
    for q in quarters:
        os.makedirs(f"{d['std_s2']}/{q}", exist_ok=True)
    held, adopted = held_or_adopt(X, "s2_l2a", [(s["asset_id"], s["out"]) for s in scenes], res_m=c["standard_res_m"])
    to_fetch = [s for s in scenes if s["asset_id"] not in held]
    print(
        f"... {len(scenes)} scenes chosen: {len(held)} held ({adopted} adopted from the Volume), {len(to_fetch)} to fetch"
    )
    udf = F.udf(
        functools.partial(stage_scene, mask_scl=False, ref=ref), STAGE_SCHEMA
    )  # the Standard tier keeps the raw bands
    staged = stage_batches(X, [(d["std_s2_raw"], None, to_fetch)], udf, (len(quarters) + 2, n_steps), "Standard")

    with progress.step("30 m elevation (3DEP)", expected="3-8 min", of=(n_steps - 2, n_steps)) as st:
        dem = dem_assets(X, sources.TX_BBOX, d["dem_raw"], d["dem"], "dem30", "the state", 30)
        st.note(f"{len(dem)} elevation COGs")
    with progress.step("WorldCover land cover", expected="5-20 min", of=(n_steps - 1, n_steps)) as st:
        cells = X.spark.createDataFrame(
            [
                (json.dumps({"type": "Polygon", "coordinates": [[[w, s], [e, s], [e, n], [w, n], [w, s]]]}),)
                for (w, s, e, n) in grid_boxes(sources.TX_BBOX, step=2.0)
            ],
            ["geojson"],
        )
        from shapely.geometry import box

        wc = sources.WORLDCOVER
        found = X.stac.search(
            cells,
            geojson_col="geojson",
            collections=[wc["collection"]],
            datetime=f"{wc['year']}-01-01/{wc['year']}-12-31",
        )
        wc_rows = [
            r
            for r in found.filter(F.col("asset_name") == wc["asset"])
            .select("item_id", "item_bbox", "asset_name", "href")
            .collect()
            if r["item_bbox"] and area.intersects(box(*r["item_bbox"]))
        ]
        if not wc_rows:
            raise RuntimeError(
                "The WorldCover search found no tile over Texas. Fix: run the task again; check the collection in sources.WORLDCOVER."
            )
        wc_dl = X.stac.download(
            X.spark.createDataFrame(
                [(r["item_id"], r["asset_name"], r["href"]) for r in wc_rows],
                "item_id string, asset_name string, href string",
            ),
            d["wc_raw"],
            partitions=len(wc_rows),
        ).collect()
        bad = [r for r in wc_dl if not r["is_out_file_valid"]]
        if bad:
            raise RuntimeError(
                f"{len(bad)} WorldCover download(s) failed of {len(wc_dl)}. Fix: run the task again; finished files are skipped."
            )
        wc_assets = cogs.master_cogs(
            {r["out_file_path"]: wc_tile(r["item_id"]) for r in wc_dl},
            d["wc"],
            "worldcover",
            "land cover",
            verbose=True,
        )
        st.note(f"{len(wc_assets)} land-cover COGs")
    ledger.record(
        X.spark,
        X.downloads,
        [
            dict(asset_id=a["asset_id"], product=p, path=a["path"], size=os.path.getsize(a["path"]), valid=True)
            for p, assets in (("dem", dem), ("land_cover", wc_assets))
            for a in assets
        ],
    )

    rows = {
        s["asset_id"]: (
            s["asset_id"],
            "s2_l2a",
            "standard",
            C.STATE_AOI_ID,
            datetime.date.fromisoformat(s["acquired"]),
            list(S2_BANDS),
            S2_SOURCE,
            S2_LICENSE,
            s["cloud"],
            s["out"],
            160.0,
        )
        for s in scenes
    }
    rows.update(
        {
            a["asset_id"]: (
                a["asset_id"],
                "dem",
                "standard",
                C.STATE_AOI_ID,
                None,
                ["elevation"],
                DEM30_SOURCE,
                DEM_LICENSE,
                None,
                a["path"],
                DEM30_PREVIEW_DEG,
            )
            for a in dem
        }
    )
    rows.update(
        {
            a["asset_id"]: (
                a["asset_id"],
                "land_cover",
                "standard",
                C.STATE_AOI_ID,
                datetime.date(wc["year"], 1, 1),
                ["map"],
                f"ESA WorldCover {wc['year']} 10 m land cover, Microsoft Planetary Computer",
                "CC BY 4.0",
                None,
                a["path"],
                WC_PREVIEW_DEG,
            )
            for a in wc_assets
        }
    )
    written = staged | {a["asset_id"] for a in dem + wc_assets if a["written"]}
    return land_assets(
        X, rows, written, held | {a["asset_id"] for a in dem + wc_assets}, "Standard", (n_steps, n_steps)
    )


def stage_fire(X):
    """Notebook 01: the fire perimeter, the pre and post scenes of the tiles it meets, and the WorldPop window."""
    import pyarrow as pa
    import shapely
    from databricks.labs.gbx import progress
    from databricks.labs.gbx.rasterx.helpers import prepare_cogs
    from databricks.labs.gbx.sample import FirePerimeterDownloader, WorldPopDownloader
    from pyspark import cloudpickle
    from pyspark.sql import functions as F
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType
    from shapely import wkb
    from shapely.ops import unary_union

    d = X.d
    for p in (d["fire"], d["s2_raw"], d["s2_master"], d["pop_raw"], d["pop_cache"], d["pop"]):
        os.makedirs(p, exist_ok=True)
    cloudpickle.register_pickle_by_value(scenes_module)  # a worker cannot import `land`
    with progress.step("Fire perimeter", expected="1 min", of=(1, 4)) as st:
        dest = C.fire_path(X.raw)
        if not os.path.isfile(dest):
            fire_perimeters = FirePerimeterDownloader()
            dl = fire_perimeters.download(C.FIRE_NAME, d["fire"], year=C.FIRE_YEAR, state=C.FIRE_STATE, spark=X.spark)
            if not dl.first()["is_out_file_valid"]:
                raise RuntimeError(f"No perimeter found for {C.FIRE_NAME} ({C.FIRE_STATE}, {C.FIRE_YEAR})")
            geoms = fire_perimeters.read(d["fire"], C.FIRE_NAME, C.FIRE_YEAR, state=C.FIRE_STATE, spark=X.spark)
            parts = [wkb.loads(bytes(r["geom_0"])) for r in geoms.select("geom_0").collect()]
            sources._write_geoparquet(
                pa.table({"geom_wkb": pa.array([shapely.to_wkb(unary_union(parts))], pa.binary())}), dest
            )
        fire_poly = geometries(dest)[0]
        fire_bbox = fire_poly.bounds
        s2_bbox = (
            fire_bbox[0] - C.BBOX_PAD,
            fire_bbox[1] - C.BBOX_PAD,
            fire_bbox[2] + C.BBOX_PAD,
            fire_bbox[3] + C.BBOX_PAD,
        )
        st.note("perimeter " + ", ".join(f"{v:.3f}" for v in fire_bbox))

    with progress.step("Sentinel-2 scenes of the fire", expected="1-3 min", of=(2, 4)) as st:
        if not X.spark.catalog.tableExists(X.scene_assets):

            def window(win):
                start, end = win.split("/")
                return search_items(X, s2_bbox, 360.0, start, end, fire_poly)  # one search box: the padded bbox

            pre_items, post_items = window(C.PRE_WINDOW), window(C.POST_WINDOW)

            def rows_of(items):
                return [
                    dict(
                        item_id=i["id"],
                        date=i["properties"]["datetime"],
                        mgrs_tile=_group(r"_T(\d{2}[A-Z]{3})_", i["id"]),
                        orbit=_group(r"_R(\d{3})_", i["id"]),
                        cloud_pct=_num(i["properties"]["eo:cloud_cover"]),
                        nodata_pct=_num(i["properties"]["s2:nodata_pixel_percentage"]),
                        baseline=i["baseline"],
                        hrefs=i["hrefs"],
                    )
                    for i in items
                ]

            pre_rows, post_rows = rows_of(pre_items), rows_of(post_items)
            picked = choose_scene_pairs(pre_rows, post_rows, C.MAX_CLOUD, C.MAX_NODATA)
            if not picked["pre"]:
                raise RuntimeError(
                    f"No tile has a clean pre and post scene. Fix: widen the windows or raise the cloud limit ({C.MAX_CLOUD})."
                )
            if picked["dropped"]:
                print(f"... no clean pre and post scene for tile(s) {', '.join(picked['dropped'])}: left out")
            meta = [
                (
                    r["item_id"],
                    phase,
                    r["mgrs_tile"],
                    r["date"],
                    r["orbit"],
                    r["cloud_pct"],
                    r["nodata_pct"],
                    r["baseline"],
                    name,
                    r["hrefs"][name],
                )
                for phase in ("pre", "post")
                for r in picked[phase].values()
                for name in S2_BANDS
            ]
            schema = StructType(
                [
                    StructField("item_id", StringType()),
                    StructField("phase", StringType()),
                    StructField("mgrs_tile", StringType()),
                    StructField("date", StringType()),
                    StructField("orbit", StringType()),
                    StructField("cloud_pct", DoubleType()),
                    StructField("nodata_pct", DoubleType()),
                    StructField("baseline", StringType()),
                    StructField("asset_name", StringType()),
                    StructField("href", StringType()),
                ]
            )
            X.spark.createDataFrame(meta, schema).write.mode("overwrite").saveAsTable(X.scene_assets)
            comment_table(
                X.spark,
                X.scene_assets,
                SCENE_ASSETS_COMMENT,
                {
                    "item_id": "Planetary Computer STAC item id of the Sentinel-2 scene; the relative orbit is the digits after _R, as in _R012_",
                    "asset_name": "Band or asset name of the file, for example B08, B12 or SCL",
                    "href": "Source URL of the band file",
                    "phase": "pre (scene before the fire) or post (scene after the fire)",
                    "mgrs_tile": "Military Grid Reference System tile of the scene, for example 14SLE",
                    "date": "Acquisition date and time of the scene as text; the first 10 characters are the date",
                    "orbit": "Relative orbit number of the satellite pass, as text",
                    "cloud_pct": "Scene-level cloud cover in percent",
                    "nodata_pct": "Share of the tile with no data, in percent",
                    "baseline": "Sentinel-2 processing baseline, for example 05.10",
                },
            )
        else:
            print(f"... {X.scene_assets} exists; skipping the STAC search")
        table_rows = X.spark.table(X.scene_assets).collect()
        scenes = {}
        for r in table_rows:
            s = scenes.setdefault(
                r["item_id"],
                dict(
                    item_id=r["item_id"],
                    phase=r["phase"],
                    tile=r["mgrs_tile"],
                    day=r["date"][:10],
                    cloud=float(r["cloud_pct"]),
                    baseline=r["baseline"],
                    hrefs={},
                ),
            )
            s["hrefs"][r["asset_name"]] = r["href"]
        scenes = sorted(scenes.values(), key=lambda s: (s["phase"], s["tile"]))
        for s in scenes:
            s["asset_id"] = f"s2_{s['tile']}_{s['day'].replace('-', '')}"
            s["out"] = f"{d['s2_master']}/{s['asset_id']}.tif"
        st.note(f"{len(scenes)} scenes")
    held, adopted = held_or_adopt(X, "s2_l2a", [(s["asset_id"], s["out"]) for s in scenes], res_m=10)
    to_fetch = [s for s in scenes if s["asset_id"] not in held]
    print(
        f"... {len(scenes)} fire scenes: {len(held)} held ({adopted} adopted from the Volume), {len(to_fetch)} to fetch"
    )
    udf = F.udf(functools.partial(stage_scene, mask_scl=True, ref="B04"), STAGE_SCHEMA)
    staged = stage_batches(X, [(d["s2_raw"], s2_bbox, to_fetch)], udf, (3, 4), "fire")

    with progress.step("WorldPop population", expected="1-5 min", of=(4, 4)) as st:
        existing = sorted(p for p in os.listdir(d["pop"]) if p.endswith((".tif", ".tiff")))
        if existing:
            pop_cog = f"{d['pop']}/{existing[0]}"
        else:
            pop_dl = (
                WorldPopDownloader().download(s2_bbox, d["pop_raw"], spark=X.spark, cache_dir=d["pop_cache"]).first()
            )
            if not pop_dl["is_out_file_valid"]:
                raise RuntimeError("WorldPop window does not overlap the download bbox")
            summary = prepare_cogs(
                pop_dl["out_file_path"],
                d["pop"],
                blocksize=512,
                compress="auto",
                bigtiff="IF_SAFER",
                skip_if_exists=True,
            )
            pop_cog = summary["results"][0]["output_path"]
            if pop_cog is None:
                raise RuntimeError(f"population COG failed: {summary['results'][0]['status']}")
        print(f"... population master COG: {pop_cog}")
    pop_id = "pop_worldpop_2020_" + C.FIRE_AOI_ID
    rows = {
        s["asset_id"]: (
            s["asset_id"],
            "s2_l2a",
            "enhanced",
            C.FIRE_AOI_ID,
            datetime.date.fromisoformat(s["day"]),
            list(S2_BANDS),
            S2_SOURCE,
            S2_LICENSE,
            s["cloud"],
            s["out"],
            160.0,
        )
        for s in scenes
    }
    rows[pop_id] = (
        pop_id,
        "population",
        "enhanced",
        C.FIRE_AOI_ID,
        datetime.date(2020, 1, 1),
        ["population"],
        POP_SOURCE,
        "CC BY 4.0",
        None,
        pop_cog,
        None,
    )
    ledger.record(
        X.spark,
        X.downloads,
        [dict(asset_id=pop_id, product="population", path=pop_cog, size=os.path.getsize(pop_cog), valid=True)],
    )
    return land_assets(X, rows, staged, held | {pop_id}, "fire", (4, 4))


def _group(pattern, text):
    """The first group of `pattern` in `text`, or None."""
    m = re.search(pattern, text)
    return m.group(1) if m else None


def _num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def stage_enhanced(X):
    """Notebook 03: the Enhanced tier of the focus areas."""
    from databricks.labs.gbx import progress
    from shapely.geometry import box

    c, d = X.c, X.d
    focus = C.FOCUS_AREAS
    n_focus = len(focus)
    n_steps = 3 + n_focus
    pad = C.BBOX_PAD
    dl_bbox = {
        k: (a["bbox"][0] - pad, a["bbox"][1] - pad, a["bbox"][2] + pad, a["bbox"][3] + pad) for k, a in focus.items()
    }
    for base in (d["enh_s2_raw"], d["enh_s2"], d["enh_dem_raw"], d["enh_dem"]):
        for k in focus:
            os.makedirs(f"{base}/{k}", exist_ok=True)

    chosen = {}
    for i, (key, area) in enumerate(focus.items()):
        with progress.step(f"Searching {area['name']}", expected="1-5 min", of=(1 + i, n_steps)) as st:
            found = []
            for year in c["enhanced_years"]:
                found += search_items(X, area["bbox"], 1.0, f"{year}-01-01", f"{year}-12-31", box(*area["bbox"]))
            chosen[key] = enhanced_selection(
                found, c["enhanced_cadence"], c["enhanced_years"], C.MAX_CLOUD, C.MAX_NODATA
            )
            tiles = sorted({it["properties"]["s2:mgrs_tile"] for it in found})
            st.note(f"{len(found)} scenes searched, {len(chosen[key])} chosen over {len(tiles)} tiles")
    scenes = []
    for key, items in chosen.items():
        for item in items:
            tile = item["properties"]["s2:mgrs_tile"]
            asset_id = enhanced_asset_id(key, tile, item["properties"]["datetime"])
            scenes.append(
                dict(
                    asset_id=asset_id,
                    focus=key,
                    tile=tile,
                    item_id=item["id"],
                    baseline=item["baseline"],
                    cloud=float(item["properties"]["eo:cloud_cover"]),
                    acquired=item["properties"]["datetime"][:10],
                    hrefs=item["hrefs"],
                    out=f"{d['enh_s2']}/{key}/{asset_id}.tif",
                )
            )
    held, adopted = held_or_adopt(X, "s2_l2a", [(s["asset_id"], s["out"]) for s in scenes], res_m=10)
    to_fetch = [s for s in scenes if s["asset_id"] not in held]
    print(
        f"... {len(scenes)} Enhanced scenes chosen: {len(held)} held ({adopted} adopted from the Volume), {len(to_fetch)} to fetch"
    )
    groups = [(f"{d['enh_s2_raw']}/{k}", dl_bbox[k], [s for s in to_fetch if s["focus"] == k]) for k in focus]
    staged = stage_batches(
        X, groups, None, (n_focus + 1, n_steps), "Enhanced", driver_threads=check_stack_threads(STACK_THREADS)
    )

    dem = []
    with progress.step("10 m elevation (3DEP)", expected="3-10 min per focus area", of=(n_focus + 2, n_steps)) as st:
        for key, area in focus.items():
            for a in dem_assets(
                X, dl_bbox[key], f"{d['enh_dem_raw']}/{key}", f"{d['enh_dem']}/{key}", f"dem10_{key}", area["name"], 10
            ):
                dem.append(dict(a, focus=key))
        st.note(f"{len(dem)} elevation COGs")
    ledger.record(
        X.spark,
        X.downloads,
        [
            dict(asset_id=a["asset_id"], product="dem", path=a["path"], size=os.path.getsize(a["path"]), valid=True)
            for a in dem
        ],
    )
    rows = {
        s["asset_id"]: (
            s["asset_id"],
            "s2_l2a",
            "enhanced",
            s["focus"],
            datetime.date.fromisoformat(s["acquired"]),
            list(S2_BANDS),
            S2_SOURCE,
            S2_LICENSE,
            s["cloud"],
            s["out"],
            160.0,
        )
        for s in scenes
    }
    rows.update(
        {
            a["asset_id"]: (
                a["asset_id"],
                "dem",
                "enhanced",
                a["focus"],
                None,
                ["elevation"],
                DEM10_SOURCE,
                DEM_LICENSE,
                None,
                a["path"],
                DEM30_PREVIEW_DEG,
            )
            for a in dem
        }
    )
    written = staged | {a["asset_id"] for a in dem if a["written"]}
    return land_assets(X, rows, written, held | {a["asset_id"] for a in dem}, "Enhanced", (n_steps, n_steps))


def main(argv=None):
    from databricks.labs.gbx import progress
    from databricks.labs.gbx.uc import ddl
    from pyspark.sql import SparkSession

    ns = parse_args(argv)
    c = C.cfg_from_args(ns)
    spark = SparkSession.builder.getOrCreate()
    t0 = time.time()
    C.register_gbx(spark, full=True)
    cat, sch = (ddl.quote_ident("catalog", c["catalog"]), ddl.quote_ident("schema", c["schema"]))
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {cat}.{sch}")
    if not c["raw_dir"]:
        spark.sql(f"CREATE VOLUME IF NOT EXISTS {cat}.{sch}.{ddl.quote_ident('volume', c['volume'])}")
    X = Ctx(spark, c)
    os.makedirs(X.raw, exist_ok=True)
    spark.sql(ledger.create_table_sql(X.downloads))
    print(f"... raw dir {X.raw}; tables in {c['catalog']}.{c['schema']}")
    stage_context(X)
    landed = {"Standard": stage_standard(X), "fire": stage_fire(X), "Enhanced": stage_enhanced(X)}
    with progress.step("Table comments", of=(1, 1)):
        comment_table(spark, X.rasters, RASTERS_COMMENT, RASTERS_COLUMNS)
        spark.sql(
            f"COMMENT ON TABLE {X.downloads} IS {_lit('Ledger of the master COGs the land task has written or adopted. A re-run skips each file listed here that still exists at the recorded size.')}"
        )
    print("... rows landed: " + ", ".join(f"{k} {v}" for k, v in landed.items()))
    print(f"... land done in {progress.format_elapsed(time.time() - t0)}")
    if FAILS:
        raise RuntimeError(
            f"{len(FAILS)} scene(s) failed (first: {FAILS[0][0]}: {FAILS[0][1]}). "
            "Fix: run the job again. Held scenes are skipped, so only the failed ones are fetched."
        )


if __name__ == "__main__":
    main()
