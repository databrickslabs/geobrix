"""Scoring task: the field and county predictions and the forecast of notebook `10_score_fields`, on the pipeline's tables.

It loads `<catalog>.<schema>.crop_yield_model@champion` (the history, features and weighting come from the model's tags and
signature), scores every field and county of the listed seasons, and writes `field_yield_pred`, `county_yield_pred` and
`yield_forecast`: `forecast_season` forecast from every history length that ends in the latest season with a NASS yield, one row
per county and history length. With no `@champion` (`train` skipped: the two-county demo) it prints one line and exits 0.
"""
import argparse
import json
import os
import sys
from pathlib import Path

import numpy as np
import pandas as pd


def transformations_dir(here=None):
    """The folder of the shared modules (`_config.py`, `_forecast.py`): next to the score folder. A job task runs this file with its
    own folder on sys.path and maybe no `__file__`, so the sys.path entries and the working directory are tried too."""
    spots = [Path(here).parent / "transformations"] if here else []
    for p in [*sys.path, os.getcwd()]:
        if p:
            spots += [Path(p) / "transformations", Path(p).parent / "transformations"]
    for spot in spots:
        if (spot / "_forecast.py").is_file():
            return str(spot.resolve())
    raise ImportError("transformations/_forecast.py not found next to the score folder. Fix: deploy the whole bundle folder.")


_here = globals().get("__file__")
_shared = transformations_dir(os.path.dirname(os.path.abspath(_here)) if _here else (sys.path[0] if sys.path else None))
if _shared not in sys.path:
    sys.path.insert(0, _shared)

import _champion as Ch  # noqa: E402
import _config as C  # noqa: E402
import _forecast as Fc  # noqa: E402

MAX_NULL = 0.20  # a feature missing for more than this share of the fields is a broken attribute, not a gap
INPUT_TABLES = ("field_polys", "field_features", "county_features", "nass_county_yield", "iowa_counties", "yield_forecast_skill")


def forecast_frame(rows_all, forecast_seasons, histories, last, feature_cols, point, recency, max_null, hgb_params, alphas):
    """The forecast of each season in `forecast_seasons` from each history length in `histories` (the seasons that end in `last`):
    one row per county and length, with p10, p50 and p90. A feature missing for more than `max_null` of a season's counties (a
    dataset not yet published) is left out of that season's fits. `rows_all` holds every county-season: its features, `area_km2`,
    `ag_district` and the NASS yield where there is one."""
    forecasts = []
    for s in forecast_seasons:
        ahead = rows_all[rows_all["season"] == s].reset_index(drop=True)
        gone = [c for c in feature_cols if ahead[c].isna().mean() > max_null]
        used = [c for c in feature_cols if c not in gone]
        assert used, f"{s}: no feature has scores yet. Fix: stage {s} and run the pipeline."
        if gone:
            print(f"... {s}: no scores yet for {', '.join(gone)}; the forecast uses models fitted without them")
        for h in histories:
            window = Fc.fit_window(rows_all, range(last - h + 1, last + 1), s, used, hgb_params, recency=recency, alphas=alphas)
            band = Fc.interval_frame(window.predict(ahead), point)
            forecasts.append(ahead[["county_fips", "season", "area_km2"]].assign(h=h, features_used=len(used), p10=band["p10"], p50=band["p50"], p90=band["p90"]))
    return pd.concat(forecasts, ignore_index=True)


def _mlflow():
    import mlflow
    import mlflow.pyfunc

    mlflow.set_registry_uri("databricks-uc")
    return mlflow


def score_fields(model, fields_pd, feature_cols, scored_seasons):
    """Each field's p10, p50 and p90 from the county model applied to its features. A field with none of the features, or of a
    season that is not scored, gets none. Returns `(band, scorable)`: an n-by-3 array and the mask of the fields scored."""
    x = fields_pd[feature_cols]
    scorable = (~x.isna().all(axis=1) & fields_pd["season"].isin(scored_seasons)).to_numpy()
    band = np.full((len(fields_pd), 3), np.nan)
    band[scorable] = model.predict(Fc.model_inputs(fields_pd[scorable], feature_cols)).to_numpy()
    assert np.isfinite(band[scorable]).all(), "the model gave a field no finite prediction"
    assert ((band[scorable, 1] > 50) & (band[scorable, 1] < 350)).all(), "a prediction is outside 50 to 350 bu/ac"
    assert (band[scorable, 0] <= band[scorable, 1]).all() and (band[scorable, 1] <= band[scorable, 2]).all(), "p10, p50 and p90 are out of order"
    return band, scorable


def write_table(df, name):
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(name)


def run_score(spark, c, client=None, load_model=None):
    from pyspark.sql import functions as F

    if client is None:
        from mlflow import MlflowClient

        _mlflow()
        client = MlflowClient()
    model_name = C.qualified(c, "crop_yield_model")
    champion = Ch.get_champion(client, model_name)
    if champion is None:
        print(f"... no @champion of {model_name} (train has not registered a model for this schema); scoring skipped")
        return 0
    for t in INPUT_TABLES:
        assert spark.catalog.tableExists(C.qualified(c, t)), f"{t} is missing. Fix: run the pipeline and the train task first."
    tbl = lambda name: C.qualified(c, name)  # noqa: E731

    version = str(champion.version)
    model = (load_model or _mlflow().pyfunc.load_model)(f"models:/{model_name}/{version}")
    feature_cols = json.loads(champion.tags["features"])
    input_cols = model.metadata.signature.inputs.input_names()
    assert input_cols == ["county_fips", "year", *feature_cols], f"the signature {input_cols} and the features tag {feature_cols} differ. Fix: run train with retrain=true."
    window = json.loads(champion.tags["seasons"])
    h_champion, point, recency = int(champion.tags["h"]), champion.tags["model"], champion.tags["weighting"] == "recency"
    last = max(window)
    print(f"... @champion is version {version}: {point}, fitted on seasons {window} (h = {h_champion}), "
          f"{'with recency weights' if recency else 'without weights'}; skill={champion.tags['skill']}")

    ids = ", ".join(str(s) for s in c["seasons"])
    cf = spark.table(tbl("county_features")).where(f"season IN ({ids})").toPandas()
    cf["season"] = cf["season"].astype(int)
    seasons = sorted(cf["season"].unique())
    seasons_sql = ", ".join(str(s) for s in seasons)
    labelled = sorted(r["year"] for r in spark.sql(f"SELECT DISTINCT year FROM {tbl('nass_county_yield')} WHERE year IN ({seasons_sql}) AND yield_bu_ac IS NOT NULL").collect())
    assert labelled, "no built season has a NASS yield. Fix: run land with full_aoi=true."

    # field features and missing values
    fields_pd = (spark.table(tbl("field_polys")).where(f"season IN ({seasons_sql})").select("field_id", "season", "county_fips", "area_m2")
                 .join(spark.table(tbl("field_features")).select("field_id", "season", *feature_cols), ["field_id", "season"], "left").toPandas())
    assert not fields_pd.duplicated(["field_id", "season"]).any(), "a field is repeated"
    x = fields_pd[feature_cols]
    by_season = x.isna().groupby(fields_pd["season"]).mean()
    scored_seasons = []
    for s in seasons:
        lacking = [col for col in feature_cols if by_season.loc[s, col] > MAX_NULL]
        if s <= last:
            assert not lacking, f"{s}: features missing for more than {MAX_NULL:.0%} of the fields: {lacking}"
        if lacking:
            print(f"... {s}: no scores yet for {', '.join(lacking)}, so its fields are not scored here")
        else:
            scored_seasons.append(s)
    has_none = x.isna().all(axis=1)
    print(f"... {int(has_none.sum()):,} of {len(x):,} field-seasons have none of the features and get no prediction; "
          f"{int(x.isna().any(axis=1).sum() - has_none.sum()):,} have some missing, which the imputer fills with the training median")

    # field_yield_pred
    band, scorable = score_fields(model, fields_pd, feature_cols, scored_seasons)
    scored = fields_pd[["field_id", "season"]].assign(pred_bu_ac=band[:, 1], p10_bu_ac=band[:, 0], p90_bu_ac=band[:, 2], model_version=version)
    field_df = spark.createDataFrame(scored).withColumn("season", F.col("season").cast("int"))
    for col in ("pred_bu_ac", "p10_bu_ac", "p90_bu_ac"):
        field_df = field_df.withColumn(col, F.when(~F.isnan(col), F.col(col)))
    write_table(field_df, tbl("field_yield_pred"))
    field_pred = spark.table(tbl("field_yield_pred"))
    assert field_pred.count() == len(fields_pd) and field_pred.where("pred_bu_ac IS NOT NULL").count() == int(scorable.sum())
    q = np.nanpercentile(band[:, 1], [1, 25, 50, 75, 99])
    print(f"... field_yield_pred: {int(scorable.sum()):,} predictions, mean {np.nanmean(band[:, 1]):.1f} bu/ac; "
          f"1st, 25th, 50th, 75th, 99th percentile {', '.join(f'{v:.0f}' for v in q)}")

    # county_yield_pred
    cf["pred_county_bu_ac"] = np.nan
    cf["p10_county_bu_ac"] = np.nan
    cf["p90_county_bu_ac"] = np.nan
    ok = cf["season"].isin(scored_seasons).to_numpy()
    cb = model.predict(Fc.model_inputs(cf[ok], feature_cols))
    cf.loc[ok, ["p10_county_bu_ac", "pred_county_bu_ac", "p90_county_bu_ac"]] = cb[["p10", "p50", "p90"]].to_numpy()
    from_fields = spark.sql(f"""
      SELECT p.county_fips, p.season, sum(p.area_m2 * y.pred_bu_ac) / sum(CASE WHEN y.pred_bu_ac IS NOT NULL THEN p.area_m2 END) AS pred_from_fields_bu_ac
      FROM {tbl('field_polys')} p JOIN {tbl('field_yield_pred')} y USING (field_id, season)
      WHERE p.season IN ({seasons_sql}) GROUP BY p.county_fips, p.season""")
    nass = spark.table(tbl("nass_county_yield")).select("county_fips", F.col("year").alias("season"), F.col("yield_bu_ac").alias("nass_yield_bu_ac"))
    status = F.when(F.col("season") > last, "forecast").when(F.col("season") < min(window), "earlier").otherwise("history")
    county_df = (spark.createDataFrame(cf[["county_fips", "season", "pred_county_bu_ac", "p10_county_bu_ac", "p90_county_bu_ac"]])
                 .withColumn("season", F.col("season").cast("int"))
                 .join(from_fields, ["county_fips", "season"], "left").join(nass, ["county_fips", "season"], "left")
                 .join(spark.table(tbl("iowa_counties")).select("county_fips", "county_name"), "county_fips", "left")
                 .withColumn("status", status)
                 .select("county_fips", "county_name", "season", "status", "nass_yield_bu_ac", "pred_county_bu_ac", "p10_county_bu_ac",
                         "p90_county_bu_ac", "pred_from_fields_bu_ac")
                 .orderBy("season", "county_fips"))
    write_table(county_df, tbl("county_yield_pred"))
    cp = spark.table(tbl("county_yield_pred")).toPandas()
    n_counties = spark.table(tbl("iowa_counties")).count()
    assert len(cp) == n_counties * len(seasons), f"{len(cp)} county-seasons, expected {n_counties * len(seasons)}"
    done = cp[cp["season"].isin(scored_seasons)]
    assert done[["county_name", "pred_county_bu_ac", "pred_from_fields_bu_ac"]].notna().all().all(), "a county has no name or no prediction"
    rmse = lambda a, b: float(np.sqrt(np.mean((a - b) ** 2)))  # noqa: E731
    for s, g in cp[cp["nass_yield_bu_ac"].notna()].groupby("season"):
        where = {"history": "in-sample", "earlier": "before the history", "forecast": "forecast"}[g["status"].iloc[0]]
        inside = float(((g["nass_yield_bu_ac"] >= g["p10_county_bu_ac"]) & (g["nass_yield_bu_ac"] <= g["p90_county_bu_ac"])).mean())
        print(f"... {s} ({where}): RMSE against NASS over {len(g)} counties: county model {rmse(g['pred_county_bu_ac'], g['nass_yield_bu_ac']):.2f} bu/ac, "
              f"mean of field predictions {rmse(g['pred_from_fields_bu_ac'], g['nass_yield_bu_ac']):.2f}; {inside:.0%} inside p10 to p90")

    # yield_forecast: forecast_season from one, two and more seasons of history
    fs = c["forecast_season"]
    if fs <= last:
        print(f"... {fs}: NASS has published it (the latest NASS season is {last}), so there is no forecast to make; yield_forecast is left as it was")
        return 0
    if fs not in seasons:
        print(f"... {fs}: no county features yet (not built), so there is no forecast to make; yield_forecast is left as it was. "
              "Add it to seasons and run the pipeline to forecast it")
        return 0
    labels_all = spark.table(tbl("nass_county_yield")).select("county_fips", F.col("year").alias("season"), "yield_bu_ac", "ag_district").toPandas()
    district_of = labels_all.drop_duplicates("county_fips").set_index("county_fips")["ag_district"]
    rows_all = cf[["county_fips", "season", *feature_cols, "area_km2"]].merge(labels_all[["county_fips", "season", "yield_bu_ac"]], on=["county_fips", "season"], how="left")
    rows_all["ag_district"] = rows_all["county_fips"].map(district_of)
    names = spark.table(tbl("iowa_counties")).select("county_fips", "county_name").toPandas()
    histories = Fc.history_lengths(labelled, last)
    skill = spark.table(tbl("yield_forecast_skill")).toPandas()
    earned = Fc.history_scores(skill, point, histories, weighting=champion.tags["weighting"]).set_index("h")
    fc = forecast_frame(rows_all, [fs], histories, last, feature_cols, point, recency, MAX_NULL, Fc.HGB_PARAMS, Fc.RIDGE_ALPHAS).merge(names, on="county_fips", how="left")
    assert fc["area_km2"].notna().all() and fc[["p10", "p50", "p90"]].notna().all().all(), "a county has no area or no forecast"
    out = (spark.createDataFrame(fc[["county_fips", "county_name", "season", "h", "features_used", "p10", "p50", "p90"]])
           .withColumn("season", F.col("season").cast("int")).withColumn("h", F.col("h").cast("int"))
           .withColumnRenamed("p10", "p10_bu_ac").withColumnRenamed("p50", "p50_bu_ac").withColumnRenamed("p90", "p90_bu_ac"))
    write_table(out, tbl("yield_forecast"))
    state = (fc.groupby(["season", "h"]).apply(lambda g: pd.Series({k: np.average(g[k], weights=g["area_km2"]) for k in ("p10", "p50", "p90")}),
                                              include_groups=False).reset_index())
    state["rmse_shared"] = state["h"].map(earned["shared_rmse"])
    state["scored_on"] = state["h"].map(lambda h: ", ".join(map(str, earned.loc[h, "targets"])) or "not scored")
    state["champion_choice"] = np.where(state["h"] == h_champion, "<--", "")
    print(f"... {fs} state mean of the county forecasts, by seasons of history (unscored; NASS publishes county yields in February {fs + 1}):")
    print(state.drop(columns="season").round(2).to_string(index=False))
    print(f"... <-- marks the champion's history, h = {h_champion}; rmse_shared is each length's walk-forward RMSE on the targets every scored length shares")
    return 0


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Score the crop-yield forecaster")
    C.add_cfg_args(p)
    return p.parse_args(argv)


def main(argv=None):
    from pyspark.sql import SparkSession

    a = parse_args(argv)
    return run_score(SparkSession.builder.getOrCreate(), C.cfg_from_args(a))


if __name__ == "__main__":
    # A Serverless Python task treats any SystemExit, even 0, as a failure: raise only on a failure code.
    _rc = main()
    if _rc:
        raise SystemExit(_rc)
