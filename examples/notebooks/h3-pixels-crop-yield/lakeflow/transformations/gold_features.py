"""Gold: the yield features of each field and county (notebook `09_train_yield_model`, the feature cells).

`field_features` has one row per field and season, one column per feature; `county_features` is the area-weighted mean of a
county's fields, rounded to six decimals so a refit on the same data reproduces. Both are materialized views over the scores and
the fields of the built seasons (the seasons with a staged part of the dataset layer, as in `silver_fields_scores`); training
chooses the seasons it uses from them.
"""
from pyspark import pipelines as dp
from pyspark.sql import SparkSession

from _config import cfg, raw_dir
from _features import county_features_df, field_features_df
from _fields import built_seasons


@dp.materialized_view(name="field_features", comment="One row per field and season: each feature is the mean or sum of the field's monthly scores")
def field_features():
    spark = SparkSession.getActiveSession()
    return field_features_df(spark, built_seasons(raw_dir(cfg(spark))))


@dp.materialized_view(name="county_features", comment="The area-weighted mean of each feature over a county's fields, rounded to six decimals")
def county_features():
    spark = SparkSession.getActiveSession()
    return county_features_df(spark, built_seasons(raw_dir(cfg(spark))))
