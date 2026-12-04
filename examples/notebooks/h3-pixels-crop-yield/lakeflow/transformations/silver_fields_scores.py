"""Silver: the corn fields of each season, their scores, and the check on the band cells (notebooks `04_field_polys` and
`07_score_on_the_fly`).

`field_polys` is a materialized view of the corn polys in `csb_fields_raw`, one row per field and season, with the notebook table's
columns. A season past the CSB's last year takes the polys of its rotation proxy and keeps its own label (`_fields`).

`h3_field_scores_otf` is a streaming table with the notebook table's columns, written by one run-once batch append flow for each
scored pair `(dataset, attribute, season)`: the flow reads the fields of its season and the rows of its pair in `h3_dataset_measures`,
and applies NB07's interior, band and link SQL (`_scores`). The August NDVI mean of a season has a flow of its own, over both HLS
sensors. A held score is never scored again; nothing here deletes or rewrites a row, and the table refuses a full refresh
(`pipelines.reset.allowed`).

The built seasons are the seasons that have any staged part of the dataset layer (`<raw dir>/_staged/<dataset>@<season>.json`), not
`seasons`: the same rule as the layer, so a flow is declared for every part land marked, narrowing `seasons` never takes one out of the
graph, and a score flow cannot run against fields that are not built. `field_polys`, the scores and the features all cover the built
seasons. A part marked later adds only its flows; a part's score flow runs once, when its rows are in the layer, so a part that gains
files after it is marked is not scored again.

`scores_band_check` is a materialized view with one row per built season: the band cells total against `area(band) / a13`, and the
update fails when a season is off by more than NB07's tolerance. `register_gbx` runs inside each dataset function, never at import.
"""
from pyspark import pipelines as dp
from pyspark.sql import SparkSession

from _config import cfg, raw_dir, register_gbx, staged_part_info
from _fields import built_seasons, field_polys_df
from _scores import SCORES_TABLE, band_check_df, mean_pairs, pair_resolution, scored_pairs, score_tag, season_scores


@dp.materialized_view(
    name="field_polys",
    comment="The corn polys of each built season, one row per field and season (a season past the CSB takes its rotation proxy's polys)",
    cluster_by=["field_id"],
    table_properties={"pipelines.reset.allowed": "false"},  # upstream of the scores table, which cannot be reset
)
def field_polys():
    spark = SparkSession.getActiveSession()
    register_gbx(spark)
    c = cfg(spark)
    return field_polys_df(spark, c, built_seasons(raw_dir(c)))


dp.create_streaming_table(
    SCORES_TABLE,
    comment="Field scores on the fly: the interior and band cells of each field joined to the H3 layer, one flow per dataset, attribute and season",
    cluster_by=["field_id"],
    table_properties={"pipelines.reset.allowed": "false"},
)


def _declare(dataset, attr, season, res):
    @dp.append_flow(target=SCORES_TABLE, name=f"score_{score_tag(dataset, attr, season)}", once=True)
    def pair():
        spark = SparkSession.getActiveSession()
        register_gbx(spark)
        return season_scores(spark, cfg(spark), [(dataset, attr)], season, score_tag(dataset, attr, season), res, mean_rows="exclude")

    return pair


def _declare_mean(season, pairs, res):
    tag = f"hls_ndvi_aug_mean_{season}"

    @dp.append_flow(target=SCORES_TABLE, name=f"score_{tag}", once=True)
    def mean():
        spark = SparkSession.getActiveSession()
        register_gbx(spark)
        return season_scores(spark, cfg(spark), pairs, season, tag, res, mean_rows="only")

    return mean


def _declare_all():
    """One flow for every pair of every part land marked staged, and one August NDVI mean for each season with an HLS part. The
    markers are read here, at import: plain JSON, with the resolution land fitted for each part (no flow reads the layer's table)."""
    spark = SparkSession.getActiveSession()
    info = staged_part_info(raw_dir(cfg(spark)))
    for dataset, attr, season in scored_pairs(info):
        _declare(dataset, attr, season, pair_resolution(info, [dataset], season))
    for season, pairs in sorted(mean_pairs(info).items()):
        _declare_mean(season, pairs, pair_resolution(info, [d for d, _ in pairs], season))


@dp.materialized_view(
    name="scores_band_check",
    comment="Per built season: the band cells total against area(band) / a13, within the tolerance of four standard errors, or the update fails",
)
@dp.expect_or_fail("band_total_within_tol", "ok")
def scores_band_check():
    spark = SparkSession.getActiveSession()
    register_gbx(spark)
    c = cfg(spark)
    return band_check_df(spark, c, built_seasons(raw_dir(c)))


_declare_all()
