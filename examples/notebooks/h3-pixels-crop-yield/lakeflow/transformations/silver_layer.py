"""Silver: `h3_dataset_measures`, the H3 layer of the datasets (notebook `03_datasets_to_h3`).

One streaming table with the notebook table's columns, written by one append flow per dataset and season, the notebook's
parts (`<dataset>@<season>`): `stage4`, `normals`, `gridmet`, `gridmet_heat`, `grace`, `precip_anomaly`, `hls_l30` and
`hls_s30`. A flow is declared for each season of `seasons` whose files `land` staged, so a season added later adds only its
flows, and a season dropped from `seasons` leaves its rows where they are.

Each flow is a batch append that runs once (`once=True`), not a stream over the inventory: a month's rows are an aggregate of
its days, and a streaming aggregate cannot be appended. The bronze inventories (`inv_<source>`) name the files each flow
grids, so a flow depends on its inventory; the gridding is the notebook's (`_layer`): covering assignment, `spread_key` and
`repartition(N, key)` fan-out. The table refuses a full refresh (`pipelines.reset.allowed`), and every flow only appends.

`register_gbx` runs inside each flow function, never at import.
"""
from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from _config import cfg, raw_dir, register_gbx
from _layer import (ATTRIBUTES, FANOUT, GRID_COVERAGE, HLS_DATASETS, RETILE_PX, call_partitions, daily_states, file_tiles,
                    first_file, fitted_resolution, hls_measures, hls_scenes, hls_tiles, monthly, part_names, precip_anomaly,
                    season_frames, stage4_tiles, stop_on_failed_tiles, with_h3_string)

TABLE = "h3_dataset_measures"
GRIDMET_HEAT = "gridmet_heat"

# Where each key's files are, and the name of a staged file of a season (the same names the inventories read).
_FOLDERS = {"stage4": "stage4", "normals": "normals", "gridmet": "gridmet", "gridmet_tmmx": "gridmet", "gridmet_vpd": "gridmet",
            "gws_inst": "grace", "sfsm_inst": "grace", "hls_l30": "hls", "hls_s30": "hls"}


def _staged_names(key, season):
    """The regex of a staged file name of `key` for `season`."""
    return {"stage4": rf"^nws_precip_1day_{season}\d{{4}}_conus\.nc$", "normals": r"^prcp-.*\.nc$",
            "gridmet": rf"^vs_{season}\.nc$", "gridmet_tmmx": rf"^tmmx_{season}\.nc$", "gridmet_vpd": rf"^vpd_{season}\.nc$",
            "gws_inst": rf"\.A{season}\d{{4}}\.", "sfsm_inst": rf"\.A{season}\d{{4}}\.",
            "hls_l30": rf"^HLS\.L30\..*\.{season}\d{{3}}T\d{{6}}\.", "hls_s30": rf"^HLS\.S30\..*\.{season}\d{{3}}T\d{{6}}\."}[key]


def _is_staged(raw, key, season):
    return first_file(f"{raw}/{_FOLDERS[key]}", _staged_names(key, season)) is not None


def _keys_of(dataset):
    """The inventory keys a dataset is gridded from (`ATTRIBUTES`: its tile keys; the anomaly takes Stage IV and normals)."""
    if dataset == "precip_anomaly":
        return ["stage4", "normals"]
    if dataset in HLS_DATASETS:
        return [dataset]
    return [key for key, ds, *_ in ATTRIBUTES if ds == dataset]


def _tiles(spark, c, key, season):
    """The tiles of one key in one season, from the rows of its inventory (the notebook's `dataset_tiles`)."""
    from databricks.labs.gbx.sample.gridmet import TIME_DIM, VARIABLE_NAMES
    from databricks.labs.gbx.sample.nclimgrid import NORMALS_VARIABLE

    raw, bbox, wkt = raw_dir(c), ",".join(str(x) for x in c["bbox"]), c["aoi_wkt"]
    if key == "stage4":
        inv = spark.read.table("inv_stage4").where(F.year("collect_date") == season)
        return stage4_tiles(spark, inv, wkt)
    if key == "normals":  # the normals are dated in each season, so they join like the season's data
        schema = first_file(f"{raw}/normals", r"^prcp-.*\.nc$")
        opts = {"variable": NORMALS_VARIABLE, "bbox": bbox, "bandDim": TIME_DIM}
        return file_tiles(spark.read.table("inv_normals"), opts, schema, "normals", "month_offset", F.make_date(F.lit(season), F.lit(1), F.lit(1)))
    if key == "gridmet" or key.startswith("gridmet_"):
        var = "vs" if key == "gridmet" else key[len("gridmet_"):]
        inv = spark.read.table("inv_gridmet").where((F.col("season") == season) & F.col("path").rlike(rf"/{var}_\d{{4}}\.nc$"))
        schema = first_file(f"{raw}/gridmet", rf"^{var}_\d{{4}}\.nc$")
        opts = {"variable": VARIABLE_NAMES[var], "bbox": bbox, "bandDim": TIME_DIM}
        return file_tiles(inv, opts, schema, key, "day_of_year", F.make_date(F.lit(season), F.lit(1), F.lit(1)))
    if key in ("gws_inst", "sfsm_inst"):
        inv = spark.read.table("inv_grace").where(F.year("collect_date") == season)
        schema = first_file(f"{raw}/grace", r"\.nc4$")
        return file_tiles(inv, {"variable": key, "bbox": bbox}, schema, key, "tile_date", F.col("inv_date"))
    raise ValueError(f"unknown key {key!r}")


def _hls_states(spark, c, dataset, season):
    """The daily NDVI states of one HLS dataset in one season (the notebook's `hls_measures` input)."""
    from databricks.labs.gbx.sample import hls

    sensor = dataset[-3:].upper()
    scenes = (hls_scenes(spark.read.table("inv_hls").where(F.year("collect_date") == season))
              .where(F.col("sensor") == sensor))
    tiles = hls_tiles(spark, scenes, dataset, c["aoi_wkt"], c["hls_mask_bits"], FANOUT, with_scene=True)
    res = fitted_resolution(stop_on_failed_tiles(tiles, dataset))
    if res is None:
        raise ValueError(f"{dataset}: no scene to grid in {season}. Fix: run the land task for this season, then update again")
    # A call grids every sub-tile of its Arrow batch, which is the whole partition: keep CALL_ROWS sub-tiles of a partition on
    # average. The scene count is the files `land` staged (the notebook counts the same listing).
    n_scenes = (hls.HlsDownloader().read_scenes(spark, f"{raw_dir(c)}/hls")
                .where((F.col("sensor") == sensor) & (F.year("collect_date") == season)).count())
    n_part = call_partitions(n_scenes, RETILE_PX)
    return daily_states(spark, tiles, dataset, res, GRID_COVERAGE.get(dataset, "complete"), is_hls=True, n_part=n_part,
                        view=f"{dataset}_{season}")


def season_rows(spark, c, dataset, season):
    """The monthly rows of one dataset in one season: each of its attributes, gridded from that season's tiles only."""
    frames = []
    for key, ds, attr, how, months, scale in ATTRIBUTES:
        if ds != dataset:
            continue
        tiles = _tiles(spark, c, key, season)
        res = fitted_resolution(tiles)
        if res is None:
            raise ValueError(f"{key}: no tile to grid in {season}. Fix: run the land task for this season, then update again")
        states = daily_states(spark, tiles, key, res, GRID_COVERAGE.get(key, "complete"), n_part=FANOUT, view=f"{key}_{season}")
        frames.append(monthly(states, ds, attr, how, months, scale, [season]))
    return season_frames(frames)


def build_part(spark, c, dataset, season):
    """The rows of one part, a dataset in one season (NB03 `build_part`), with the `attr_h3` twin."""
    register_gbx(spark)
    if dataset == "precip_anomaly":
        # The notebook reads the Stage IV and normals rows the table already holds; a flow cannot read its own target, so
        # the two datasets are gridded for the season again (the same calls, the same rows).
        rows = season_rows(spark, c, "stage4", season).unionByName(season_rows(spark, c, "normals", season))
        out = precip_anomaly(rows)
    elif dataset in HLS_DATASETS:
        out = hls_measures(_hls_states(spark, c, dataset, season), dataset)
    else:
        out = season_rows(spark, c, dataset, season)
    return with_h3_string(out)


dp.create_streaming_table(
    TABLE,
    comment="The datasets on H3: monthly measures per attribute and cell, at each dataset's fitted resolution (covering assignment)",
    cluster_by=["dataset", "attr_h3_cellid"],
    table_properties={"pipelines.reset.allowed": "false"},
)


def _declare(dataset, season):
    @dp.append_flow(target=TABLE, name=f"{dataset}_{season}", once=True)
    def part():
        spark = SparkSession.getActiveSession()
        return build_part(spark, cfg(spark), dataset, season)

    return part


def _declare_all():
    spark = SparkSession.getActiveSession()
    c = cfg(spark)
    raw = raw_dir(c)
    for season in c["seasons"]:
        for dataset in part_names():
            if all(_is_staged(raw, key, season) for key in _keys_of(dataset)):
                _declare(dataset, season)


_declare_all()
