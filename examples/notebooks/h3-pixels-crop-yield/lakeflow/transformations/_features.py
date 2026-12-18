"""The yield features of a field and a county: the SQL of `09_train_yield_model` (cells 4 and 10) as pure functions.

A field's feature is the mean, or the sum, of its monthly scores of one dataset and attribute (`feature_sql`); a county's feature is
the area-weighted mean of its fields, rounded to `FEATURE_DECIMALS` decimals. Two counties on one grid cell tie, and Spark adds in a
different order each run, which moves a tie by about 1e-13; a tree splits on that difference, so the rounding keeps a refit on the
same data reproducible. `tests/test_fields_scores_parity.py` runs the notebook's own cells and compares.
"""
from _fields import or_placeholder

SCORES_TABLE = "h3_field_scores_otf"
FIELDS_TABLE = "field_polys"
FIELD_FEATURES_TABLE = "field_features"
SCORE_COL = "score_edge_weighted"  # the edge-weighted score that NB07 maps

# feature -> (dataset, attribute, months, reduction over the months)
FEATURES = {
    "ndvi_aug": ("hls", "ndvi_aug_mean", (8,), "avg"),
    "precip_anom_jul_mm": ("precip_anomaly", "precip_anom_mm", (7,), "avg"),
    "soil_moisture_jul": ("grace", "sfsm_inst", (7,), "avg"),
    "groundwater_jul": ("grace", "gws_inst", (7,), "avg"),
    "stage4_may_sep_mm": ("stage4", "precip_mm", (5, 6, 7, 8, 9), "sum"),
    "tmax_jul_aug_k": ("gridmet_heat", "tmax_k", (7, 8), "avg"),
    "vpd_jul_aug_kpa": ("gridmet_heat", "vpd_kpa", (7, 8), "avg"),
}
FEATURE_COLS = list(FEATURES)  # the order the model sees; it travels with the model
FEATURE_DECIMALS = 6  # a county feature is rounded to this many decimals


def feature_sql(name, ds, attr, months, how, score_col=SCORE_COL):
    """One field's feature: `how` of its scores over `months`, NULL unless every month has a score (one row per month)."""
    x = (f"CASE WHEN dataset = '{ds}' AND attr_name = '{attr}' AND month(collect_date) IN ({', '.join(map(str, months))}) "
         f"THEN {score_col} END")
    return f"CASE WHEN count({x}) = {len(months)} THEN {how}({x}) END AS {name}"


def season_ids(seasons):
    return ", ".join(str(s) for s in seasons)


def field_features_sql(scores_table, seasons):
    """`field_features`: one row per field and season of `seasons`, one column per feature (NB09 cell 10)."""
    return f"""SELECT field_id, season, {', '.join(feature_sql(n, *spec) for n, spec in FEATURES.items())}
                         FROM {scores_table} WHERE season IN ({season_ids(seasons)}) GROUP BY field_id, season"""


def county_features_sql(seasons, fields_table=FIELDS_TABLE, features_table=FIELD_FEATURES_TABLE):
    """`county_features`: the area-weighted mean of each feature over a county's fields that have it, rounded to
    `FEATURE_DECIMALS`, with `n_fields` (the county's fields), `n_scored` (those with every feature) and `area_km2` (NB09 cell 10)."""
    weighted = ", ".join(f"round(sum(CASE WHEN x.{n} IS NOT NULL THEN f.area_m2 * x.{n} END) / sum(CASE WHEN x.{n} IS NOT NULL THEN f.area_m2 END), {FEATURE_DECIMALS}) AS {n}"
                         for n in FEATURE_COLS)
    all_scored = " AND ".join(f"x.{n} IS NOT NULL" for n in FEATURE_COLS)
    return f"""
  SELECT f.county_fips, f.season, count(*) AS n_fields, count_if({all_scored}) AS n_scored,
         round(sum(f.area_m2) / 1e6, 2) AS area_km2, {weighted}
  FROM {fields_table} f LEFT JOIN {features_table} x ON x.field_id = f.field_id AND x.season = f.season
  WHERE f.season IN ({season_ids(seasons)}) GROUP BY f.county_fips, f.season"""


def field_features_df(spark, seasons):
    """The `field_features` frame for `seasons` (the built seasons); no rows where none is built."""
    ids, empty = or_placeholder(seasons)
    df = spark.sql(field_features_sql(SCORES_TABLE, ids))
    return df.limit(0) if empty else df


def county_features_df(spark, seasons):
    """The `county_features` frame for `seasons` (the built seasons); no rows where none is built."""
    ids, empty = or_placeholder(seasons)
    df = spark.sql(county_features_sql(ids))
    return df.limit(0) if empty else df
