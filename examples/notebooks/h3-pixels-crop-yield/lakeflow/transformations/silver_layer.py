"""Silver: `h3_dataset_measures`, the H3 layer of the datasets (notebook `03_datasets_to_h3`).

One streaming table with the notebook table's columns, written by one append flow per part (`<dataset>@<season>`), the
notebook's parts: `stage4`, `normals`, `gridmet`, `gridmet_heat`, `grace`, `precip_anomaly`, `hls_l30` and `hls_s30`.
A part is built once, after land stages it whole (it writes `<raw dir>/_staged/<part>.json`); files that arrive later for a held
part are not re-gridded. A flow is declared for every marked part, whatever `seasons` lists: narrowing `seasons` never takes a flow
out of the graph, so adding a season back cannot run a flow twice and repeat rows. A part marked later adds only its flow.

Each flow is a batch append that runs once (`once=True`), not a stream over the inventory: a month's rows are an aggregate of
its days, and a streaming aggregate cannot be appended. The bronze inventories (`inv_<source>`) name the files each flow
grids, so a flow depends on its inventory; the gridding is the notebook's (`_layer`): covering assignment, `spread_key` and
`repartition(N, key)` fan-out. The table refuses a full refresh (`pipelines.reset.allowed`), and every flow only appends.

`register_gbx` runs inside each flow function, never at import.
"""
from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from _config import cfg, raw_dir, register_gbx, staged_parts
from _layer import (ATTRIBUTES, FANOUT, GRID_COVERAGE, HLS_DATASETS, RETILE_PX, call_partitions, daily_states, file_tiles,
                    first_file, fitted_resolution, hls_measures, hls_scenes, hls_tiles, monthly, part_names,
                    precip_anomaly, require_same_resolution, season_frames, stage4_tiles, stop_on_failed_tiles, view_name,
                    with_h3_string)

TABLE = "h3_dataset_measures"
GRIDMET_HEAT = "gridmet_heat"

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
                        view=view_name(dataset, dataset, season))


def season_rows(spark, c, dataset, season, part=None, resolutions=None):
    """The monthly rows of one dataset in one season: each of its attributes, gridded from that season's tiles only (NB03
    `season_rows`). `part` is the flow it runs for (it names the temp views); `resolutions` collects each key's fitted res."""
    part = part or dataset
    frames = []
    for key, ds, attr, how, months, scale in ATTRIBUTES:
        if ds != dataset:
            continue
        tiles = _tiles(spark, c, key, season)
        res = fitted_resolution(tiles)
        if res is None:
            raise ValueError(f"{key}: no tile to grid in {season}. Fix: run the land task for this season, then update again")
        if resolutions is not None:
            resolutions[key] = res
        states = daily_states(spark, tiles, key, res, GRID_COVERAGE.get(key, "complete"), n_part=FANOUT,
                              view=view_name(part, key, season))
        frames.append(monthly(states, ds, attr, how, months, scale, [season]))
    return season_frames(frames)


def build_part(spark, c, dataset, season):
    """The rows of one part, a dataset in one season (NB03 `build_part`), with the `attr_h3` twin."""
    register_gbx(spark)
    if dataset == "precip_anomaly":
        # The notebook reads the Stage IV and normals rows the table already holds; a flow cannot read its own target, so
        # the two datasets are gridded for the season again (the same calls, the same rows).
        res = {}
        rows = (season_rows(spark, c, "stage4", season, part=dataset, resolutions=res)
                .unionByName(season_rows(spark, c, "normals", season, part=dataset, resolutions=res)))
        require_same_resolution(res["stage4"], res["normals"])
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
    """One flow for every part land marked staged (`_staged/<dataset>@<season>.json`), not filtered by `seasons`."""
    spark = SparkSession.getActiveSession()
    known = set(part_names())
    for part in sorted(staged_parts(raw_dir(cfg(spark)))):
        dataset, _, season = part.rpartition("@")
        if dataset in known and season.isdigit():
            _declare(dataset, int(season))


@dp.materialized_view(
    name="layer_resolution_check",
    comment="Distinct H3 resolutions per dataset in h3_dataset_measures: one each, or the update fails",
)
@dp.expect_or_fail("one_resolution_per_dataset", "n_res = 1")
def layer_resolution_check():
    spark = SparkSession.getActiveSession()
    return spark.read.table(TABLE).groupBy("dataset").agg(F.countDistinct("attr_h3_res").alias("n_res"))


_declare_all()
