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

A flow body only builds a lazy plan. A run-once flow that acts on a table the pipeline produces (`.first()`, `.count()`) sees it
empty on the pipeline's first update and is never run again, so land measures what the notebook reads from a tile or a count and
records it in the marker: the fitted resolution, the sub-tile side, the date rule and, for HLS, the scene count and partitions
(`_fit`). The markers are read at import, as plain JSON.

`register_gbx` runs inside each flow function, never at import.
"""
from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from _config import cfg, raw_dir, register_gbx, staged_part_info
from _layer import (ATTRIBUTES, FANOUT, FILE_READ_KEYS, GRID_COVERAGE, HLS_DATASETS, daily_states, hls_measures, monthly, part_keys, part_names,
                    part_tiles, precip_anomaly, require_same_resolution, season_frames, view_name, with_h3_string)

TABLE = "h3_dataset_measures"


def _inventory(spark):
    """`inv(name)`: the rows of a bronze inventory, as a table the pipeline reads (a lazy plan)."""
    return lambda name: spark.read.table(f"inv_{name}")


def _key_params(info, part, key):
    """What land measured for one key of a part (its marker): `h3_res`, `retile_px`, `band_date_rule`, `schema_file`, ..."""
    try:
        params = info[part]["keys"][key]
    except KeyError:
        raise ValueError(f"{part}: its marker holds no parameters for {key}. Fix: run the land task again (it measures them)") from None
    if key in FILE_READ_KEYS and not params.get("schema_file"):
        raise ValueError(f"{part}: its marker names no schema_file for {key}, so the read would open a file of the table to find the "
                         "schema, which a flow cannot do. Fix: run the land task again (it records the file)")
    return params


def _season_states(spark, c, key, season, view, params):
    """The daily states of one key in one season, gridded with the values land measured (no action in a flow body)."""
    tiles = part_tiles(spark, key, season, _inventory(spark), c["bbox"], c["aoi_wkt"], c["hls_mask_bits"], params.get("schema_file"),
                       stage4_dir=f"{raw_dir(c)}/stage4")
    is_hls = key in HLS_DATASETS
    return daily_states(spark, tiles, key, params["h3_res"], GRID_COVERAGE.get(key, "complete"), rule=params["band_date_rule"],
                        px=params["retile_px"], is_hls=is_hls, n_part=params["n_partitions"] if is_hls else FANOUT, view=view)


def season_rows(spark, c, dataset, season, info, part=None):
    """The monthly rows of one dataset in one season: each of its attributes, gridded from that season's tiles only (NB03
    `season_rows`). `info` is the markers of the parts (`staged_part_info`); `part` is the flow it runs for (it names the temp
    views), and the marker `<dataset>@<season>` holds the measured values."""
    part = part or dataset
    frames = []
    for key, ds, attr, how, months, scale in ATTRIBUTES:
        if ds != dataset:
            continue
        states = _season_states(spark, c, key, season, view_name(part, key, season), _key_params(info, f"{dataset}@{season}", key))
        frames.append(monthly(states, ds, attr, how, months, scale, [season]))
    return season_frames(frames)


def build_part(spark, c, dataset, season, info):
    """The rows of one part, a dataset in one season (NB03 `build_part`), with the `attr_h3` twin. `info` is the markers of the
    parts (`staged_part_info`): every number a body needs is in them, so the body only builds a plan."""
    register_gbx(spark)
    if dataset == "precip_anomaly":
        # The notebook reads the Stage IV and normals rows the table already holds; a flow cannot read its own target, so
        # the two datasets are gridded for the season again (the same calls, the same rows).
        require_same_resolution(info[f"stage4@{season}"]["h3_res"], info[f"normals@{season}"]["h3_res"])
        rows = (season_rows(spark, c, "stage4", season, info, part=dataset)
                .unionByName(season_rows(spark, c, "normals", season, info, part=dataset)))
        out = precip_anomaly(rows)
    elif dataset in HLS_DATASETS:
        out = hls_measures(_season_states(spark, c, dataset, season, view_name(dataset, dataset, season),
                                          _key_params(info, f"{dataset}@{season}", dataset)), dataset)
    else:
        out = season_rows(spark, c, dataset, season, info)
    return with_h3_string(out)


dp.create_streaming_table(
    TABLE,
    comment="The datasets on H3: monthly measures per attribute and cell, at each dataset's fitted resolution (covering assignment)",
    cluster_by=["dataset", "attr_h3_cellid"],
    table_properties={"pipelines.reset.allowed": "false"},
)


def _declare(dataset, season, info):
    @dp.append_flow(target=TABLE, name=f"{dataset}_{season}", once=True)
    def part():
        spark = SparkSession.getActiveSession()
        return build_part(spark, cfg(spark), dataset, season, info)

    return part


def _declare_all():
    """One flow for every part land marked staged (`_staged/<dataset>@<season>.json`), not filtered by `seasons`. The markers are
    read here, at import: plain JSON, with the values land measured."""
    spark = SparkSession.getActiveSession()
    info = staged_part_info(raw_dir(cfg(spark)))
    known = set(part_names())
    for part in sorted(info):
        dataset, _, season = part.rpartition("@")
        if dataset in known and season.isdigit():
            need = [] if dataset == "precip_anomaly" else part_keys(dataset)  # the anomaly's flow reads the markers of its two inputs
            missing = [k for k in need if k not in (info[part].get("keys") or {})]
            if "h3_res" not in info[part] or missing:
                raise ValueError(f"{part}: its marker holds no measured parameters{' for ' + ', '.join(missing) if missing else ''}. "
                                 "Fix: run the land task again")
            _declare(dataset, int(season), info)


@dp.materialized_view(
    name="layer_resolution_check",
    comment="Distinct H3 resolutions per dataset in h3_dataset_measures: one each, or the update fails",
)
@dp.expect_or_fail("one_resolution_per_dataset", "n_res = 1")
def layer_resolution_check():
    spark = SparkSession.getActiveSession()
    return spark.read.table(TABLE).groupBy("dataset").agg(F.countDistinct("attr_h3_res").alias("n_res"))


_declare_all()
