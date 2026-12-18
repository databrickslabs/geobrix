"""The H3 dataset layer: the gridding builders of `03_datasets_to_h3` and `config_nb` (cells 9 and 10) as pure functions.

Each builder keeps the name and the arguments of the notebook function it ports; what the notebook reads from a global
(`SEASONS`, `FANOUT`, `RES`, `spark`) is an argument here. `tests/test_layer_parity.py` runs the notebook's own cells and
compares. What differs by design is where the tiles come from: the notebook lists a folder; the pipeline reads the rows of the
bronze inventories (`file_tiles`, `hls_tiles`); Stage IV is read from its folder as the notebook does (`stage4_tiles`).

`LAYER_COLUMNS` is the column order of `h3_dataset_measures`, as the notebook's `_persist_parts` writes it (`attr_h3` is
the string twin of `attr_h3_cellid`).
"""
import functools
import math
import os
import re

from databricks.labs.gbx.sample import stage4 as _stage4_source
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# ---- settings of config_nb that the gridding reads ---------------------------------------------------------------------

RETILE_PX = 256  # sub-tile size before gridding (per-task memory)
FANOUT = 512  # Serverless parallelism: repartition(FANOUT, column)
CALL_ROWS = 4  # HLS sub-tiles a gridding call takes on average
HLS_SCENE_PX = 3660  # an HLS scene is 3660 x 3660 pixels
STAGE4_VARIABLE = "observation"  # the Stage IV file's daily-total subdataset
NORMALS_TO_MM = 1.0  # the normals file is in millimetres
WIND_SCALE = 1.0  # gridMET wind_speed: the reader returns m/s
GRIDMET_HEAT_VARS = ("tmmx", "vpd")
# Raster-to-H3 coverage per dataset: HLS keeps only cells with a valid (cloud-free) pixel; the rest keep every covered cell.
GRID_COVERAGE = {"hls_l30": "sparse", "hls_s30": "sparse"}  # default 'complete'
# Months scored per dataset (May-September; groundwater May-August; gridMET heat July-August; NDVI August).
MONTHS = {"stage4": (5, 6, 7, 8, 9), "normals": (5, 6, 7, 8, 9), "nclimgrid": (5, 6, 7, 8, 9),
          "gws_inst": (5, 6, 7, 8), "sfsm_inst": (5, 6, 7, 8, 9), "gridmet": (5, 6, 7, 8, 9),
          "gridmet_heat": (7, 8), "hls": (8,)}

STAGE4_TO_MM = _stage4_source.TO_MM  # mm per unit of the Stage IV daily total (the file's units attribute)

LAYER_COLUMNS = ["dataset", "collect_date", "attr_name", "attr_h3_res", "attr_h3_cellid", "attr_h3", "attr_measure", "pixel_weight"]

# Dataset -> scored attribute, in one place (config_nb cell 10):
# (dataset_tiles key, dataset label, attr_name, monthly reduction, months, scale to the attribute's units).
ATTRIBUTES = [
    ("stage4", "stage4", "precip_mm", "sum", MONTHS["stage4"], STAGE4_TO_MM),
    ("normals", "normals", "precip_normal_mm", "avg", MONTHS["normals"], NORMALS_TO_MM),
    ("gridmet", "gridmet", "wind_speed_ms", "avg", MONTHS["gridmet"], WIND_SCALE),
    ("gridmet_tmmx", "gridmet_heat", "tmax_k", "avg", MONTHS["gridmet_heat"], 1.0),
    ("gridmet_vpd", "gridmet_heat", "vpd_kpa", "avg", MONTHS["gridmet_heat"], 1.0),
    ("gws_inst", "grace", "gws_inst", "avg", MONTHS["gws_inst"], 1.0),
    ("sfsm_inst", "grace", "sfsm_inst", "avg", MONTHS["sfsm_inst"], 1.0),
]
DATASETS = list(dict.fromkeys(dataset for _, dataset, *_ in ATTRIBUTES))  # NB03 cell 5
HLS_DATASETS = ("hls_l30", "hls_s30")
FILE_READ_KEYS = ("normals", "gridmet", "gridmet_tmmx", "gridmet_vpd", "gws_inst", "sfsm_inst")  # read by `read_paths`: need a schema file


def part_names():
    """The datasets of one season in write order: the anomaly comes after the Stage IV and normals it is computed from."""
    return DATASETS + ["precip_anomaly"] + list(HLS_DATASETS)


# ---- NDVI (config_nb cell 9) ------------------------------------------------------------------------------------------

# NDVI with Fmask bit 1 (cloud) masked, in GDAL's muparser (no bitwise operators and no floor: bit 1 of C is
# rint(C / 2 - 0.5) - 2 * rint(C / 4 - 0.5)). Fmask 255 (fill) has bit 1 set, so it is masked too. A zero red + NIR
# sum and a red or NIR NoData (-9999) give NoData too: no division by zero, no NDVI of a fill value.
# A negative red or NIR is masked as well. Under cloud shadow the atmospheric correction can over-correct a band below
# zero, and the NDVI of a negative band lies far outside [-1, 1]. Masking leaves only pixels that are measurements.
NDVI_EXPR = ("((rint(C / 2 - 0.5) - 2 * rint(C / 4 - 0.5)) == 1 || A < 0 || B < 0 || (A + B) == 0"
             " || A == -9999 || B == -9999) ? -9999 : (B - A) / (B + A)")


def ndvi_engine(mask_bits):
    """'mapalgebra' masks Fmask bit 1 only; any other bit set needs the 'derivedband' engine (a session function)."""
    return "mapalgebra" if tuple(mask_bits) == (1,) else "derivedband"


def ndvi_pyfunc(mask_bits):
    return f'''
def ndvi_masked(in_ar, out_ar, xoff, yoff, xsize, ysize, raster_xsize, raster_ysize, buf_radius, gt, **kwargs):
    import numpy as np
    red, nir, fm = (a.astype("float64") for a in in_ar)
    bad = (fm == 255) | (red == -9999) | (nir == -9999) | (red < 0) | (nir < 0) | ((nir + red) == 0)
    for b in {tuple(mask_bits)}:
        bad |= ((fm.astype("int64") >> b) & 1) == 1
    out_ar[:] = np.where(bad, np.nan, (nir - red) / np.where((nir + red) == 0, 1.0, nir + red))
'''


def ndvi_sql(red, nir, fmask, mask_bits=(1,), engine=None):
    """SQL for the NDVI tile of three tile expressions (red, NIR, Fmask), the Fmask bits in `mask_bits` masked."""
    engine = engine or ndvi_engine(mask_bits)
    if engine == "mapalgebra":
        return f"gbx_rst_mapalgebra(array({red}, {nir}, {fmask}), '{NDVI_EXPR}')"
    src = ndvi_pyfunc(mask_bits).replace("'", "''")
    return f"gbx_rst_derivedband(gbx_rst_frombands(array({red}, {nir}, {fmask})), '{src}', 'ndvi_masked')"


# ---- tiles (config_nb cell 10) ----------------------------------------------------------------------------------------

def clip_tiles(df, wkt):
    """Port of config_nb `_clip`: the tiles of `df` clipped to the AOI polygon `wkt` (EPSG:4326)."""
    return df.withColumn("tile", F.expr(f"gbx_rst_clip(tile, '{wkt}', true, 'EPSG:4326')"))


def spread_keys(spark, n=FANOUT):
    """The smallest `fan_key` that hashes to each of `n` partitions (one row a bucket)."""
    return (spark.range(64 * n).select(F.col("id").alias("fan_key"), F.expr(f"pmod(hash(id), {n})").alias("bucket"))
            .groupBy("bucket").agg(F.min("fan_key").alias("fan_key")))


def spread_key(spark, df, order_col, n=FANOUT):
    """`df` with a `fan_key` column: df.repartition(n, "fan_key") holds one or two scenes a partition
    (two past n rows).
    A hash of the scene id leaves some partitions with several full scenes, and a scene is decoded in full.
    The row's rank in `order_col`, modulo n, names its partition; its key is the smallest number that hashes there.
    The caller must pass the same n to repartition. The notebook asserts that every partition gets a key; here that check
    is `_fit.check_spread_key`, which land runs (it counts, and a flow body does not)."""
    return (df.withColumn("bucket", F.expr(f"(row_number() OVER (ORDER BY {order_col}) - 1) % {n}"))
            .join(F.broadcast(spread_keys(spark, n)), "bucket").drop("bucket"))


def call_partitions(n_scenes, px, fanout=FANOUT, call_rows=CALL_ROWS, scene_px=HLS_SCENE_PX):
    """Partitions for the sub-tiles of `n_scenes` HLS scenes cut to `px` pixels: about `call_rows` sub-tiles a gridding call,
    and never fewer than `fanout`. It assumes full `scene_px` scenes, so a scene clipped to a small AOI gets more
    partitions than sub-tiles; the extra ones are empty."""
    return max(fanout, n_scenes * math.ceil(scene_px / px) ** 2 // call_rows)


class FailedTilesError(RuntimeError):
    """Tiles of a dataset with no raster and a `last_error` (see check_tiles)."""


def stop_on_failed_tiles(df, dataset):
    """`df` with a failed tile (no raster and a `last_error`) turned into an error when the tile is read, so the write that
    reads it stops with the dataset, the date, the error and a Fix. It costs no extra pass over the tiles; `check_tiles`
    counts them afterwards."""
    err = F.col("tile.metadata").getItem("last_error")
    msg = F.concat(F.lit(f"{dataset}: a tile has no raster (tile date "), F.col("collect_date").cast("string"),
                   F.lit("). Error: "), err, F.lit(". Fix: resolve that error (over a memory cap, retile the inputs with "
                   "gbx_rst_retile or use a compute with more memory), then re-run."))
    return df.withColumn("tile", F.when(F.col("tile.raster").isNull() & err.isNotNull(), F.raise_error(msg))
                         .otherwise(F.col("tile")))


def band_to_date_sql(rule, band_col="band"):
    """SQL for the date of band `band_col` of a tile dated `collect_date`, by its rule."""
    return {"tile_date": "collect_date",
            "day_of_year": f"date_add(collect_date, {band_col} - 1)",
            "month_offset": f"add_months(collect_date, {band_col} - 1)"}[rule]


def monthly_reduce(df, value_col, how, months, scale, keys, extra=(), seasons=None):
    """Daily or weekly values (a `day` column) to months: `how` ('sum' or 'avg') of `value_col` times `scale`, per
    `keys` and month, for `months` of `seasons`. Returns keys, collect_date (first of the month), measure, n_days
    (the distinct days or weeks with a value in the month) and extra."""
    if seasons is None:
        raise ValueError("monthly_reduce: seasons is required. Fix: pass the seasons to reduce, for example [2023]")
    seasons = list(seasons)
    agg = {"sum": F.sum, "avg": F.avg}[how]
    days = F.countDistinct(F.when(F.col(value_col).isNotNull(), F.col("day"))).alias("n_days")
    return (df.where(F.month("day").isin(list(months)) & F.year("day").isin(seasons))
            .groupBy(*keys, F.trunc("day", "month").alias("collect_date"))
            .agg((agg(value_col) * F.lit(scale)).alias("measure"), days, *extra))


# ---- gridding (03_datasets_to_h3 cells 3, 5, 9, 11) ---------------------------------------------------------------------

def daily_states(spark, tiles, dataset, res, coverage="complete", *, rule, px, is_hls=False, n_part=FANOUT, view=None):
    """Per (date, cell): the merged covering state of one dataset's `tiles` at its fitted resolution `res`.
    The notebook reads `px` (the sub-tile side, `_fit.retile_px`) and `rule` (how a band becomes a date) from the first tile; here
    they are arguments, which land measured once. `view` names the temp views of this call (one per flow: a DataFrame from
    spark.sql resolves its views when it runs)."""
    view = view or dataset
    if is_hls:  # the NDVI tile of each scene is a call that can fail: stop before a scene drops out
        tiles = stop_on_failed_tiles(tiles, dataset)
    tiles.createOrReplaceTempView(f"_tiles_{view}")
    sub = spark.sql(f"""SELECT s.collect_date, s.{'scene_id' if is_hls else 'collect_date'} AS part_id, struct(t.*) AS tile
                        FROM _tiles_{view} s, LATERAL gbx_rst_retile(s.tile, {px}, {px}) t""")
    parts = (sub.repartition(n_part, "part_id", "tile.window")
             .selectExpr("collect_date", f"gbx_rst_h3_rastertogrid_partial(tile, {res}, '{coverage}', 'covering') AS cells"))
    parts.createOrReplaceTempView(f"_parts_{view}")
    # OUTER inline + a NULL filter: a plain inline lets Spark push an inferred size(cells) > 0 filter below the
    # repartition, which runs the gridding twice.
    return spark.sql(f"""
      SELECT {band_to_date_sql(rule, 'c.band')} AS day, c.cellid AS attr_h3_cellid,
             sum(c.count) AS pixel_weight, try_divide(sum(c.sum), sum(c.count)) AS attr_measure
      FROM _parts_{view} p LATERAL VIEW OUTER inline(p.cells) c
      WHERE c.cellid IS NOT NULL
      GROUP BY 1, 2""").withColumn("attr_h3_res", F.lit(res))


def monthly(states, dataset, attr_name, how, months, scale=1.0, seasons=None):
    """Daily or weekly cell states to monthly rows of h3_dataset_measures (config_nb monthly_reduce)."""
    m = monthly_reduce(states, "attr_measure", how, months, scale, ["attr_h3_res", "attr_h3_cellid"],
                       extra=[F.avg("pixel_weight").alias("pixel_weight")], seasons=seasons)
    return m.select(F.lit(dataset).alias("dataset"), "collect_date", F.lit(attr_name).alias("attr_name"),
                    "attr_h3_res", "attr_h3_cellid", F.col("measure").alias("attr_measure"), "pixel_weight")


def precip_anomaly(rows):
    """The anomaly rows of one season, from its monthly Stage IV and normals rows (`rows`: the season's monthly rows of both)."""
    st4 = rows.where("dataset = 'stage4' AND attr_name = 'precip_mm'").alias("s")
    nrm = rows.where("dataset = 'normals' AND attr_name = 'precip_normal_mm'").alias("n")
    return (st4.join(nrm, ["collect_date", "attr_h3_res", "attr_h3_cellid"])
            .select(F.lit("precip_anomaly").alias("dataset"), "collect_date", F.lit("precip_anom_mm").alias("attr_name"),
                    "attr_h3_res", "attr_h3_cellid", (F.col("s.attr_measure") - F.col("n.attr_measure")).alias("attr_measure"),
                    F.col("s.pixel_weight").alias("pixel_weight")))


def hls_measures(states, ds_name):
    """The NDVI rows of one HLS dataset, from its daily states."""
    return states.select(F.lit(ds_name).alias("dataset"), F.col("day").alias("collect_date"), F.lit("ndvi").alias("attr_name"),
                         "attr_h3_res", "attr_h3_cellid", "attr_measure", "pixel_weight")


def with_h3_string(df):
    """Port of the notebook's `_with_twins` (config_nb cell 8), for `attr_h3` only: `df` with `attr_h3`, the string twin of
    `attr_h3_cellid`, right after it (the columns of `LAYER_COLUMNS`)."""
    cols = []
    for c in df.columns:
        cols.append(F.col(c))
        if c == "attr_h3_cellid":
            cols.append(F.expr("h3_h3tostring(attr_h3_cellid)").alias("attr_h3"))
    return df.select(cols)


# ---- tiles from the bronze inventories ---------------------------------------------------------------------------------

_SCHEME = r"^(?:dbfs|file):(?=/)"


def local_path(col):
    """An inventory `path` as a FUSE path: a `dbfs:` or `file:` scheme in front of an absolute path is stripped."""
    return F.regexp_replace(col, _SCHEME, "")


def first_file(folder, pattern):
    """The first file of `folder` whose name matches `pattern`, as a path (None where there is none)."""
    if not os.path.isdir(folder):
        return None
    rx = re.compile(pattern)
    for name in sorted(os.listdir(folder)):
        if rx.search(name):
            return os.path.join(folder, name)
    return None


def spread(spark, df, order_col, n=FANOUT):
    """`df` spread over `n` partitions, one or two rows a partition (spread_key + repartition(n, 'fan_key')), key dropped."""
    return spread_key(spark, df, order_col, n).repartition(n, "fan_key").drop("fan_key")


# A Stage IV 24 h total ends 12Z on its file date and counts for the day before (config_nb cell 9).
STAGE4_DATE_SQL = "date_sub(to_date(regexp_extract(source, 'nws_precip_1day_(\\\\d{8})', 1), 'yyyyMMdd'), 1)"


def stage4_tiles(spark, inv, wkt, stage4_dir, season, n=FANOUT):
    """The Stage IV daily tiles of `season`, read as the notebook reads them: `StageIvDownloader().read` (binaryFile, then
    `gbx_rst_fromcontent(content, 'netCDF')` and the daily total's subdataset: columns `source`, `tile`), dated by
    `STAGE4_DATE_SQL`, clipped to the AOI (NB03 `dataset_tiles("stage4")`). A path-opened tile (`gbx_rst_fromfile`) came back NULL on
    Serverless, so the bytes are read. `inv` (path, collect_date) names the files of the season; its small rows are spread over `n`
    partitions with `spread_key` and joined (broadcast) to the files, which are then `repartition(n, 'fan_key')`. The read is a lazy
    read of the Volume files: no action on a table."""
    from databricks.labs.gbx.sample.stage4 import StageIvDownloader

    df = (StageIvDownloader().read(spark, stage4_dir)
          .where(F.col("source").contains(f"nws_precip_1day_{season}"))  # this season's files: a file dated Jan 1 of the next season holds Dec 31
          .withColumn("collect_date", F.expr(STAGE4_DATE_SQL)).where(F.year("collect_date") == season)
          .withColumn("_p", local_path(F.col("source"))))
    keys = spread_key(spark, inv.select(local_path(F.col("path")).alias("_p")), "_p", n).select("_p", "fan_key")
    df = df.join(F.broadcast(keys), "_p").repartition(n, "fan_key").drop("_p", "fan_key", "source")
    df = df.withColumn("band_date_rule", F.lit("tile_date"))
    return clip_tiles(df, wkt).select(F.lit("stage4").alias("dataset"), "collect_date", "band_date_rule", "tile")


def file_tiles(inv, options, schema_file, dataset, rule, date_col):
    """The tiles of the NetCDF files of the inventory rows `inv` (path, collect_date), read by the same `netcdf_gbx` reader the
    notebook's downloaders use (`options`: variable, bbox, bandDim). Replaces the `.read(...)` of `GridmetDownloader`,
    `NclimgridDownloader.read_normals` and `GraceDaDownloader` in `dataset_tiles` (a folder read with `filterRegex`).
    `date_col` is a Column for the date of the rows, over the inventory's date as `inv_date` (`F.col("inv_date")`, or
    `F.make_date(...)` for a season's file); `rule` says how a band becomes a date. `schema_file` is a file of that dataset,
    which the output schema is read from (it is required: without it `read_paths` would open a file of the table to find it)."""
    from databricks.labs.gbx.ds.paths import read_paths

    # A bad file fails the read, as the notebook's batch read does.
    rows = read_paths(inv.select("path"), "netcdf_gbx", options, schema_path=schema_file, mtime_col=None, on_error="fail")
    files = inv.select(local_path(F.col("path")).alias("_source_path"), F.col("collect_date").alias("inv_date"))
    return (rows.join(files, "_source_path")
            .select(F.lit(dataset).alias("dataset"), date_col.alias("collect_date"), F.lit(rule).alias("band_date_rule"), "tile"))


def hls_scenes(inv):
    """One row per HLS scene with red, NIR and Fmask files in the inventory rows `inv` (path, collect_date): `scene_id`,
    `sensor`, `mgrs_tile`, `collect_date`, `red_path`, `nir_path`, `fmask_path`. The file name rule is
    `databricks.labs.gbx.sample.hls.parse_name`'s: red is B04, NIR is B05 for L30 and B8A for S30, then the Fmask."""
    name = F.regexp_extract(F.col("path"), "[^/]+$", 0)
    rx = r"(HLS\.(L30|S30)\.(T\w{5})\.(\d{4})(\d{3})T\d{6}\.v2\.0)\.(B04|B05|B8A|Fmask)\.tif$"
    sensor, band = F.regexp_extract(F.col("n"), rx, 2), F.regexp_extract(F.col("n"), rx, 6)
    asset = (F.when(band == "B04", "red").when(band == "Fmask", "fmask")
             .when(((sensor == "L30") & (band == "B05")) | ((sensor == "S30") & (band == "B8A")), "nir"))
    f = (inv.select(local_path(F.col("path")).alias("p"), "collect_date", name.alias("n"))
         .withColumn("scene_id", F.regexp_extract("n", rx, 1)).withColumn("sensor", F.regexp_extract("n", rx, 2))
         .withColumn("mgrs_tile", F.regexp_extract("n", rx, 3)).withColumn("asset", asset)
         .where("scene_id <> '' AND asset IS NOT NULL"))
    scenes = (f.groupBy("scene_id", "sensor", "mgrs_tile")
              .agg(F.min("collect_date").alias("collect_date"),
                   F.max(F.when(F.col("asset") == "red", F.col("p"))).alias("red_path"),
                   F.max(F.when(F.col("asset") == "nir", F.col("p"))).alias("nir_path"),
                   F.max(F.when(F.col("asset") == "fmask", F.col("p"))).alias("fmask_path")))
    return scenes.where("red_path IS NOT NULL AND nir_path IS NOT NULL AND fmask_path IS NOT NULL")


def hls_tiles(spark, scenes, dataset, wkt, mask_bits=(1,), n=FANOUT, with_scene=True):
    """The NDVI tile of each scene of `scenes` (the rows of one sensor and one season, from `hls_scenes`), one row per scene,
    spread over `n` partitions (spread_key, then repartition(n, 'fan_key'))."""
    sc = spread_key(spark, scenes, "scene_id", n).repartition(n, "fan_key")
    tiles = [f"gbx_rst_fromfile({c}, 'GTiff', '{wkt}', 'EPSG:4326')" for c in ("red_path", "nir_path", "fmask_path")]
    df = sc.selectExpr("collect_date", "scene_id", f"{ndvi_sql(*tiles, mask_bits=mask_bits)} AS tile")
    return df.select(F.lit(dataset).alias("dataset"), "collect_date", *(["scene_id"] if with_scene else []),
                     F.lit("tile_date").alias("band_date_rule"), "tile")


def part_keys(part):
    """The tile keys a part of the layer is gridded from (`ATTRIBUTES`' keys; the anomaly takes Stage IV and normals)."""
    if part == "precip_anomaly":
        return ["stage4", "normals"]
    if part in HLS_DATASETS:
        return [part]
    return [key for key, ds, *_ in ATTRIBUTES if ds == part]


def view_name(part, key, season):
    """The temp-view stem of one part's gridding of one key in one season: unique over parts, keys and seasons, so two flows
    that run side by side never replace each other's views."""
    return f"{part}_{key}_{season}"


def require_same_resolution(stage4_res, normals_res):
    """The anomaly joins Stage IV to the normals on one resolution (02_fit_resolution asserts the same)."""
    if stage4_res != normals_res:
        raise ValueError(f"precip_anomaly: Stage IV is gridded at H3 res {stage4_res} and the normals at res {normals_res}, so their "
                         "cells do not join. Fix: the two must fit one resolution; check the files land staged.")


def season_frames(parts):
    """The union of the monthly frames of one dataset in one season (NB03 `season_rows`)."""
    return functools.reduce(DataFrame.unionByName, parts)


# ---- the tiles of a part, from inventory rows (a table in a flow, a file listing in land) --------------------------------------

def listing_inventory(spark, folder, source):
    """What the bronze inventory of `source` would hold for the files of `folder` (path, season, collect_date), from a file
    listing: land has no inventory table, and measures the same tiles the flows will read."""
    import fnmatch

    from _downloads import INVENTORY_SOURCES, collect_date_column, season_column

    glob = INVENTORY_SOURCES[source][1]
    paths = sorted(os.path.join(folder, n) for n in os.listdir(folder) if fnmatch.fnmatch(n, glob)) if os.path.isdir(folder) else []
    df = spark.createDataFrame([(p,) for p in paths], "path string")
    return df.select("path", season_column(source).alias("season"), collect_date_column(source).alias("collect_date"))


SCHEMA_FILES = {"normals": r"^prcp-.*\.nc$", "gws_inst": r"\.nc4$", "sfsm_inst": r"\.nc4$"}


def schema_file_for(raw, key):
    """A file of the key's NetCDF dataset, which `read_paths` takes its output schema from (None for Stage IV and HLS)."""
    if key == "gridmet" or key.startswith("gridmet_"):
        var = "vs" if key == "gridmet" else key[len("gridmet_"):]
        return first_file(f"{raw}/gridmet", rf"^{var}_\d{{4}}\.nc$")
    folder = "normals" if key == "normals" else "grace"
    return first_file(f"{raw}/{folder}", SCHEMA_FILES[key]) if key in SCHEMA_FILES else None


def hls_scene_rows(inv, dataset, season):
    """The scenes of one HLS dataset (`hls_l30`, `hls_s30`) in one season, from the inventory rows `inv("hls")`."""
    sensor = dataset[-3:].upper()
    return hls_scenes(inv("hls").where(F.year("collect_date") == season)).where(F.col("sensor") == sensor)


def part_tiles(spark, key, season, inv, bbox, wkt, mask_bits=(1,), schema_file=None, stage4_dir=None):
    """The tiles of one key in one season, from the inventory rows `inv(name)` returns (the notebook's `dataset_tiles`).
    `bbox` is the AOI box and `wkt` its polygon; `schema_file` is a file of a NetCDF key's dataset (`schema_file_for`); `stage4_dir` is the folder of the Stage IV files."""
    from databricks.labs.gbx.sample.gridmet import TIME_DIM, VARIABLE_NAMES
    from databricks.labs.gbx.sample.nclimgrid import NORMALS_VARIABLE
    from databricks.labs.gbx.sample.nclimgrid import TIME_DIM as NORMALS_TIME_DIM

    box = ",".join(str(x) for x in bbox)
    jan1 = F.make_date(F.lit(season), F.lit(1), F.lit(1))
    if key == "stage4":
        return stage4_tiles(spark, inv("stage4").where(F.year("collect_date") == season), wkt, stage4_dir, season)
    if key == "normals":  # the normals are dated in each season, so they join like the season's data
        # The normals file's time dimension is the calendar month ("time"), not gridMET's day: the reader's own option.
        opts = {"variable": NORMALS_VARIABLE, "bbox": box, "bandDim": NORMALS_TIME_DIM}
        return file_tiles(inv("normals"), opts, schema_file, "normals", "month_offset", jan1)
    if key == "gridmet" or key.startswith("gridmet_"):
        var = "vs" if key == "gridmet" else key[len("gridmet_"):]
        rows = inv("gridmet").where((F.col("season") == season) & F.col("path").rlike(rf"/{var}_\d{{4}}\.nc$"))
        opts = {"variable": VARIABLE_NAMES[var], "bbox": box, "bandDim": TIME_DIM}
        return file_tiles(rows, opts, schema_file, key, "day_of_year", jan1)
    if key in ("gws_inst", "sfsm_inst"):
        rows = inv("grace").where(F.year("collect_date") == season)
        return file_tiles(rows, {"variable": key, "bbox": box}, schema_file, key, "tile_date", F.col("inv_date"))
    if key in HLS_DATASETS:
        return hls_tiles(spark, hls_scene_rows(inv, key, season), key, wkt, mask_bits, FANOUT, with_scene=True)
    raise ValueError(f"unknown key {key!r}")
