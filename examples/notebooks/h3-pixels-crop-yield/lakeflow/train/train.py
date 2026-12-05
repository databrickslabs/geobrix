"""Walk-forward training task: the yield forecaster of notebook `09_train_yield_model`, on the pipeline's tables.

It reads `county_features` and `nass_county_yield` for the listed seasons, forecasts every labelled season from the seasons before
it (four baselines, three models, each fitted with and without recency weights), writes `yield_forecast_skill`, chooses how many
seasons of history to use (a longer history stays only if it improves the mean RMSE by `min_gain` bu/acre and every shared target),
refits the chosen model on that history, and registers it in Unity Catalog as `<catalog>.<schema>.crop_yield_model`, alias
`champion`. A registered champion that already matches this run is kept, unless `--retrain true`. A season NASS has not published
(2026) is forecast by `score`, never a target here. With too few counties or seasons to train (the two-county demo) it prints one
line and exits 0.
"""
import argparse
import json
import os
import sys
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd


def transformations_dir(here=None):
    """The folder of the shared modules (`_config.py`, `_forecast.py`): next to the train folder. A job task runs this file with its
    own folder on sys.path and maybe no `__file__`, so the sys.path entries and the working directory are tried too."""
    spots = [Path(here).parent / "transformations"] if here else []
    for p in [*sys.path, os.getcwd()]:
        if p:
            spots += [Path(p) / "transformations", Path(p).parent / "transformations"]
    for spot in spots:
        if (spot / "_forecast.py").is_file():
            return str(spot.resolve())
    raise ImportError("transformations/_forecast.py not found next to the train folder. Fix: deploy the whole bundle folder.")


_here = globals().get("__file__")
_shared = transformations_dir(os.path.dirname(os.path.abspath(_here)) if _here else (sys.path[0] if sys.path else None))
if _shared not in sys.path:
    sys.path.insert(0, _shared)

import _champion as Ch  # noqa: E402
import _config as C  # noqa: E402
import _forecast as Fc  # noqa: E402
from _features import FEATURES, SCORE_COL  # noqa: E402

IN_SEASON_MONTH = 7  # the in-season forecast uses only scores of months up to July
# A feature value outside its range means a wrong unit or a fill value reached the layer.
RANGES = {"ndvi_aug": (-1, 1), "precip_anom_jul_mm": (-300, 300), "soil_moisture_jul": (0, 100), "groundwater_jul": (0, 100),
          "stage4_may_sep_mm": (0, 2000), "tmax_jul_aug_k": (270, 320), "vpd_jul_aug_kpa": (0, 6)}
MAX_IMPUTED = 0.20          # a feature missing for more than this share of the counties is a broken attribute, not a gap
EXPECTED_LABELLED = {2023: 87}  # NASS publishes 87 of the 99 Iowa counties for 2023 and pools the rest
MIN_LABELLED = 50           # any season with labels must have at least this many counties


class NotEnoughToTrain(Exception):
    """Too few labelled counties or consecutive seasons to run a walk-forward. `kind` is "seasons" (fewer than two consecutive
    labelled seasons), "counties" or "empty" (no county features); `numbers` says what was found."""

    def __init__(self, line, kind, numbers):
        super().__init__(line)
        self.kind, self.numbers = kind, numbers


def _numbers(counts, min_labelled):
    seasons = sorted(int(s) for s in counts)
    most = max(counts.values(), default=0)
    return f"{most} labelled counties in the largest season (need {min_labelled}), labelled seasons {seasons} (need two consecutive)"


def shortfall_kind(counts, min_labelled=MIN_LABELLED):
    """None where there is enough to train; "seasons" where no two labelled seasons are consecutive; else "counties"."""
    if not Fc.walk_forward_splits(sorted(int(s) for s in counts)):
        return "seasons"
    return None if max(counts.values(), default=0) >= min_labelled else "counties"


def shortfall(counts, min_labelled=MIN_LABELLED):
    """The one line that says why there is too little to train on, or None. `counts` is the labelled counties of each season: the
    walk-forward needs a season with at least `min_labelled` counties and two consecutive labelled seasons."""
    if shortfall_kind(counts, min_labelled) is None:
        return None
    return f"... not enough counties/seasons to train: {_numbers(counts, min_labelled)}; training skipped"


def labelled_seasons(df):
    """The seasons with a NASS yield: the only ones that are walk-forward targets or histories."""
    return sorted(int(s) for s in df.loc[df[Fc.LABEL].notna(), "season"].unique())


def analyse(cf, labels, *, seasons, min_gain, features=FEATURES, hgb_params=Fc.HGB_PARAMS, alphas=Fc.RIDGE_ALPHAS,
            min_labelled=MIN_LABELLED, expected=EXPECTED_LABELLED, ranges=RANGES, last_csb=C.LAST_CSB_SEASON, full_aoi=False):
    """Notebook 09, from the labels to the refit: checks the inputs, forecasts every labelled season from the seasons before it,
    applies the stop rule and refits the chosen model. `cf` is `county_features` and `labels` is `nass_county_yield`
    (`county_fips`, `year`, `yield_bu_ac`, `ag_district`), both pandas and both of the listed `seasons` only.
    Raises `NotEnoughToTrain` before anything else is checked where there is too little to train on. On a `full_aoi` run, a
    feature that is NULL for every county raises with the fix (a run without the Earthdata inputs leaves three features empty)."""
    feature_cols = list(features)
    if cf.empty:
        raise NotEnoughToTrain("... not enough counties/seasons to train: no county features; training skipped", "empty", "no county features rows")
    built = set(int(s) for s in cf["season"].unique())
    for s in (s for s in seasons if s not in built):
        print(f"... {s}: no county features yet (its layer is not built); it is left out")
    seasons = [s for s in seasons if s in built]
    cf = cf[cf["season"].isin(seasons)].assign(season=lambda d: d["season"].astype("int64")).sort_values(["season", "county_fips"]).reset_index(drop=True)
    labels = (labels[labels["year"].isin(seasons)].rename(columns={"year": "season"}).dropna(subset=[Fc.LABEL])
              [["county_fips", "season", Fc.LABEL, "ag_district", "ag_district_name"]].astype({"season": "int64"}))
    df = cf.merge(labels, on=["county_fips", "season"], how="left")
    train = df[df[Fc.LABEL].notna()].reset_index(drop=True)
    counts = train.groupby("season")["county_fips"].nunique().to_dict()
    kind = shortfall_kind(counts, min_labelled)
    if kind:
        raise NotEnoughToTrain(shortfall(counts, min_labelled), kind, _numbers(counts, min_labelled))

    lost = labels.merge(cf[["county_fips", "season"]], on=["county_fips", "season"], how="left", indicator=True).query("_merge == 'left_only'")
    assert lost.empty, f"{len(lost)} labelled counties have no feature row: {sorted(lost['county_fips'])}. Fix: check county_fips in field_polys."
    for s in seasons:
        n = int((labels["season"] == s).sum())
        if n == 0:
            print(f"... {s}: no NASS yield yet; its counties are forecast, not trained on")
            continue
        assert n >= min_labelled, f"{s}: {n} labelled counties, expected at least {min_labelled}."
        if s in expected:
            assert n == expected[s], f"{s}: {n} labelled counties, expected {expected[s]}."
        print(f"... {s}: {n} counties with a NASS yield, mean {labels.loc[labels['season'] == s, Fc.LABEL].mean():.1f} bu/ac")
    train["ag_district"] = train["ag_district"].astype(int)
    labelled = labelled_seasons(df)
    for s in (s for s in labelled if s > last_csb):  # NASS has published a season whose crop map CSB does not hold yet
        print(f"... {s}: trained on, but its fields are the CSB polys of {C.proxy_season(s, last_csb)} (the rotation proxy), not its own corn map")
    unlabelled = df[df[Fc.LABEL].isna()]
    for s, g in unlabelled.groupby("season"):
        names = ", ".join(g["county_fips"]) if s in labelled else "all of them"
        print(f"... {s}: {len(g)} county-seasons have no NASS yield and are left out of training (they keep their features): {names}")

    # missing and implausible features (notebook 09, "Missing features")
    lab = df[df["season"].isin(labelled)]
    imputed = pd.DataFrame({"imputed_train": train[feature_cols].isna().sum(), "of_train": len(train),
                            "imputed_all_counties": lab[feature_cols].isna().sum(), "of_all": len(lab)})
    print(imputed.to_string())
    share = imputed["imputed_all_counties"] / imputed["of_all"]
    empty = list(share[share >= 1].index)
    if full_aoi and empty:
        raise RuntimeError(f"every county lacks {', '.join(empty)}. Fix: a full run needs the Earthdata secret (HLS and GRACE-DA give three of the "
                           "seven features); set earthdata_secret, or run the demo target.")
    assert (share <= MAX_IMPUTED).all(), f"features missing for more than {MAX_IMPUTED:.0%} of the counties: {list(share[share > MAX_IMPUTED].index)}"
    for n, (lo, hi) in ((n, r) for n, r in ranges.items() if n in feature_cols):
        v = df[n].dropna()
        assert v.between(lo, hi).all(), f"{n} has values outside {lo} to {hi}: {v.min():.3g} to {v.max():.3g}"
    print(f"... no feature is missing for more than {MAX_IMPUTED:.0%} of the counties; every value lies in its range")

    # walk-forward forecasts
    splits = Fc.walk_forward_splits(labelled)
    assert splits, f"no season has a season before it among {labelled}."
    assert all(max(s["train"]) < s["target"] for s in splits), "a training set holds a season that is not before its target"
    july_cols = Fc.features_through(features, IN_SEASON_MONTH)
    assert july_cols, "no feature is scored through July"
    skill_full = Fc.skill_rows(train, splits, feature_cols, hgb_params, variant="full", alphas=alphas)
    skill_july = Fc.skill_rows(train, splits, july_cols, hgb_params, variant="through_july", alphas=alphas)
    skill = pd.concat([skill_full, skill_july], ignore_index=True)
    assert not skill.duplicated(["variant", "model", "weighting", "target", "h"]).any(), "a (model, target, h) is scored twice"
    assert (skill.groupby(["variant", "target", "h"])["n_counties"].nunique() == 1).all(), "models and baselines are scored on different counties"
    print(f"... {len(splits)} splits: " + ", ".join(f"{s['target']} from {s['train'][0]}" + (f"-{s['train'][-1]}" if s["h"] > 1 else "") for s in splits))

    # how many seasons of history
    full = Fc.counted(skill_full)
    mean_all = full.groupby("model")["rmse"].mean()
    rule_model = min(Fc.POINT_MODELS, key=lambda m: mean_all[m])
    curve = Fc.learning_curve(skill_full, rule_model)
    decision = Fc.stopping_rule(curve, min_gain=min_gain, oldest=min(labelled))
    h = decision["h"]
    print(f"... learning curve of {rule_model}: RMSE by target (rows) and seasons of history (columns)")
    print(curve.round(2).to_string())
    for step in decision["steps"]:
        per = ", ".join(f"{t} {g:+.2f}" for t, g in step["per_target"].items())
        print(f"... {step['from']} to {step['to']} seasons: mean gain {step['gain']:+.2f} bu/ac ({per}): "
              + ("clear, so the older season stays" if step["clear"] else "not clear"))
    print("... " + decision["message"])

    # the chosen forecaster, forecast again on each target at h (its RMSE must equal the skill table's)
    champ = Fc.pick_champion(skill_full, h)
    chosen, recency, has_skill = champ["model"], champ["weighting"] == "recency", champ["has_skill"]
    last = max(labelled)
    final_seasons = list(range(last - h + 1, last + 1))
    assert set(final_seasons) <= set(labelled), f"the history {final_seasons} is not all labelled"
    targets_at_h = sorted(s["target"] for s in splits if s["h"] == h)
    windows = {t: Fc.fit_window(train, range(t - h, t), t, feature_cols, hgb_params, recency=recency, alphas=alphas) for t in targets_at_h}
    backtest = []
    for t, win in windows.items():
        test = train[train["season"] == t].reset_index(drop=True)
        backtest.append(test[["county_fips", "season", Fc.LABEL]].join(Fc.interval_frame(win.predict(test), chosen)))
    backtest = pd.concat(backtest, ignore_index=True)
    for t in targets_at_h:
        b = backtest[backtest["season"] == t]
        row = full[(full["model"] == chosen) & (full["h"] == h) & (full["target"] == t)]["rmse"].iloc[0]
        assert abs(Fc.scores(b[Fc.LABEL], b["p50"])["rmse"] - row) < 1e-9, f"{t}: the refit does not reproduce the skill table"
    forecast_summary = {str(t): [round(float(full[(full['model'] == m) & (full['h'] == h) & (full['target'] == t)]['rmse'].iloc[0]), 2)
                                 for m in (chosen, champ["baseline"])] for t in targets_at_h}
    print(f"... history {h} season(s), ending in {last}: {final_seasons}")
    print(f"... model {chosen}, {'with recency weights' if recency else 'without weights'}; mean RMSE {champ['rmse']:.2f} bu/ac over {targets_at_h}")
    print("... the model, the weighting and h were chosen on these same targets, so this RMSE is somewhat optimistic")
    delivered = Fc.interval_stats(backtest)
    raw = full[(full["model"] == "hgb_quantile") & (full["h"] == h)][["coverage_80", "width_80"]].mean()
    print(f"... the delivered p10 to p90 interval, clamped around the {chosen} forecast, holds {delivered['coverage']:.0%} of the target counties "
          f"(mean width {delivered['width']:.1f} bu/ac); the raw quantile model's holds {raw['coverage_80']:.0%} (width {raw['width_80']:.1f})")
    if has_skill:
        print(f"... it beats the best baseline, {champ['baseline']} at {champ['baseline_rmse']:.2f} bu/ac, and wins on targets "
              f"{[t for t, w in champ['wins'].items() if w]} of {targets_at_h}")
    else:
        print(f"... NO model beats the best baseline, {champ['baseline']} at {champ['baseline_rmse']:.2f} bu/ac; the lowest is {champ['lowest']}. "
              f"No skill over {champ['baseline']}. Registered: ridge, the simplest model, tagged skill=none.")

    # the model to register: the chosen one refit on the chosen history, which ends in the latest labelled season
    final_window = Fc.fit_window(train, final_seasons, last + 1, feature_cols, hgb_params, recency=recency, alphas=alphas)
    core = Fc.IntervalForecaster(final_window, chosen)
    all_inputs = Fc.model_inputs(df, feature_cols)
    in_memory = core.predict_frame(all_inputs)
    n_rows = int(train["season"].isin(final_seasons).sum())
    this_run = {"model": chosen, "features": json.dumps(feature_cols), "seasons": json.dumps(final_seasons), "h": str(h),
                "weighting": champ["weighting"], "n_counties": str(n_rows), "forecast_rmse": f"{champ['rmse']:.3f}",
                "forecast_skill": json.dumps(forecast_summary)}
    return SimpleNamespace(df=df, train=train, labelled=labelled, skill=skill, skill_full=skill_full, full=full, rule_model=rule_model,
                           decision=decision, h=h, champ=champ, chosen=chosen, recency=recency, has_skill=has_skill, last=last,
                           final_seasons=final_seasons, targets_at_h=targets_at_h, final_window=final_window, core=core,
                           all_inputs=all_inputs, in_memory=in_memory, n_rows=n_rows, this_run=this_run, feature_cols=feature_cols,
                           hgb_params=hgb_params, forecast_summary=forecast_summary, score_col=SCORE_COL)


def yield_forecast_class():
    """The registered model's class: p10, p50 and p90 of a yield from a county, a year and the features. Defined here, not at the top,
    so that the file imports without MLflow."""
    import mlflow.pyfunc

    class YieldForecast(mlflow.pyfunc.PythonModel):
        """p10, p50 and p90 of a yield from a county, a year and the features."""

        def __init__(self, core):
            self.core = core

        def predict(self, context, model_input: pd.DataFrame, params=None) -> pd.DataFrame:
            return self.core.predict_frame(model_input)

    return YieldForecast


def register_new_version(an, model_name, spark):
    """Log one MLflow run per model, log the chosen model with a signature and an input example and register it in Unity Catalog.
    Returns `(version, run_id of the chosen model's run)`."""
    import contextlib
    import io
    import logging
    import warnings

    import cloudpickle
    import mlflow
    import mlflow.pyfunc
    import sklearn
    from databricks.sdk import WorkspaceClient
    from mlflow.models import infer_signature

    os.environ["MLFLOW_ENABLE_ARTIFACTS_PROGRESS_BAR"] = "false"
    for _name in [n for n in logging.root.manager.loggerDict if n.startswith("mlflow")]:
        logging.getLogger(_name).setLevel(logging.ERROR)  # keeps MLflow's progress messages out of the output
    mlflow.set_registry_uri("databricks-uc")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")  # the hint about integer columns does not apply: year is never missing
        sig = infer_signature(an.all_inputs, an.in_memory)
    user = spark.sql("SELECT current_user()").first()[0]
    experiment = f"/Users/{user}/geobrix/h3-pixels-crop-yield/yield-model"
    WorkspaceClient().workspace.mkdirs(experiment.rsplit("/", 1)[0])  # the experiment's folder must exist
    mlflow.set_experiment(experiment)
    champ, full, h, final_seasons = an.champ, an.full, an.h, an.final_seasons
    run_ids, version = {}, None
    for k in (champ["baseline"], *Fc.POINT_MODELS):
        at_h = full[(full["model"] == k) & (full["h"] == h)]
        with mlflow.start_run(run_name=f"{k}-h{h}-{'-'.join(map(str, final_seasons))}") as run:
            run_ids[k] = run.info.run_id
            mlflow.log_params({"model": k, "label": "NASS county corn-for-grain yield, bu/ac", "seasons": json.dumps(final_seasons), "h": h,
                               "weighting": at_h["weighting"].iloc[0], "n_counties": an.n_rows, "validation": "walk-forward, one target at a time",
                               "targets": json.dumps(an.targets_at_h), "score": an.score_col, "features": json.dumps(an.feature_cols),
                               **({"hgb": json.dumps(an.hgb_params)} if k in ("hgb", "hgb_quantile") else {}),
                               **({"ridge_alpha_refit": f"{an.final_window.alpha:.3g}"} if k == "ridge" else {})})
            mlflow.log_metrics({"forecast_rmse": float(at_h["rmse"].mean()), "baseline_rmse": champ["baseline_rmse"],
                                **{f"rmse_{int(r.target)}": float(r.rmse) for r in at_h.itertuples()}})
            mlflow.set_tag("skill", "yes" if k in Fc.POINT_MODELS and at_h["rmse"].mean() < champ["baseline_rmse"] else "none")
            mlflow.log_text(full[full["model"] == k].to_csv(index=False), "forecast_skill.csv")
            if k == an.chosen:
                quiet = io.StringIO()  # keeps MLflow's progress messages out of the output; shown if the call fails
                # The forecaster's classes live in `_forecast`, which a loading process does not have: pickle them by value.
                cloudpickle.register_pickle_by_value(Fc)
                try:
                    with contextlib.redirect_stdout(quiet), contextlib.redirect_stderr(quiet):
                        info = mlflow.pyfunc.log_model(name="model", python_model=yield_forecast_class()(an.core), signature=sig,
                                                       input_example=an.all_inputs.head(5), registered_model_name=model_name,
                                                       extra_pip_requirements=[f"scikit-learn=={sklearn.__version__}"])
                except Exception:
                    print(quiet.getvalue())
                    raise
                finally:
                    cloudpickle.unregister_pickle_by_value(Fc)
                version = str(info.registered_model_version)
    print(f"... experiment: geobrix/h3-pixels-crop-yield/yield-model in the home folder of {user}; runs: "
          + ", ".join(f"{k} {r[:8]}" for k, r in run_ids.items()))
    return version, run_ids[an.chosen]


def ensure_champion(client, model_name, this_run, retrain, register, extra_tags):
    """The version that `@champion` names after this run: the existing one where its tags equal `this_run` (unless `retrain`), else
    the version `register()` returns, which gets its tags first and the alias after, so the alias only names a complete version."""
    if not retrain:
        champion = Ch.get_champion(client, model_name)
        if champion is not None and Ch.matches_champion(champion.tags, this_run):
            print(f"... {model_name} @champion is version {champion.version}, with the same model, features, history and forecast RMSE "
                  "(kept; retrain=false)")
            return str(champion.version)
    version, run_id = register()
    for key, value in {**this_run, **extra_tags, "run_id": run_id}.items():
        client.set_model_version_tag(model_name, version, key, value)
    client.set_registered_model_alias(model_name, Ch.ALIAS, version)
    print(f"... {model_name} version {version} is @champion: {this_run['model']}, history {this_run['h']}, skill={extra_tags['skill']}")
    return version


def check_reload(reloaded, in_memory, n_rows, input_names, feature_cols, tags, has_skill):
    """The reloaded `@champion` predicts every county-season with p10, p50 and p90 equal to the refit model's, and its signature
    holds the input columns in order."""
    assert list(reloaded.columns) == ["p10", "p50", "p90"] and len(reloaded) == n_rows, "the reloaded model did not predict every county"
    assert np.isfinite(reloaded.to_numpy()).all(), "the reloaded model gave a county no finite forecast"
    gap = float(np.abs(reloaded.to_numpy() - in_memory.to_numpy()).max())
    assert gap < 1e-9, f"the reloaded model differs: max gap {gap:.3g} bu/ac. Fix: run again with retrain=true to register this run."
    assert input_names == ["county_fips", "year", *feature_cols], "the signature does not hold the input columns in order"
    assert json.loads(tags["features"]) == feature_cols and tags["skill"] == ("yes" if has_skill else "none")
    return gap


def read_inputs(spark, c):
    """`county_features` and `nass_county_yield` of the listed seasons, as pandas."""
    ids = ", ".join(str(s) for s in c["seasons"])
    cf = spark.table(C.qualified(c, "county_features")).where(f"season IN ({ids})").toPandas()
    labels = (spark.table(C.qualified(c, "nass_county_yield")).where(f"year IN ({ids})")
              .select("county_fips", "year", Fc.LABEL, "ag_district", "ag_district_name").toPandas())
    return cf, labels


def write_table(df, name):
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(name)


def run_train(spark, c, client=None):
    cf, labels = read_inputs(spark, c)
    try:
        an = analyse(cf, labels, seasons=c["seasons"], min_gain=c["min_gain"], full_aoi=c["full_aoi"])
    except NotEnoughToTrain as skip:
        # The demo area cannot train, and a run of fewer than two consecutive labelled seasons (seasons=2025) is a deliberate one-season
        # run: both print the line and exit 0. A full run that has the seasons but too few counties, or no features, is a failure.
        if not c["full_aoi"] or skip.kind == "seasons":
            print(skip)
            return 0
        raise RuntimeError(f"not enough counties/seasons to train: {skip.numbers}. Fix: run land and the pipeline for all of Iowa "
                           "(full_aoi=true) so that NASS yields and county features exist for at least two consecutive seasons, then run train again.") from skip
    skill_name = C.qualified(c, "yield_forecast_skill")
    write_table(spark.createDataFrame(an.skill), skill_name)  # a few hundred rows: always written
    print(f"... {skill_name}: {len(an.skill)} rows, one per variant, model, weighting, target and h")

    import mlflow
    import mlflow.pyfunc
    from mlflow import MlflowClient

    mlflow.set_registry_uri("databricks-uc")
    model_name = C.qualified(c, "crop_yield_model")
    champ = an.champ
    extra = {"skill": "yes" if an.has_skill else "none", "baseline_rmse": f"{champ['baseline_rmse']:.3f}", "baseline": champ["baseline"]}
    client = client or MlflowClient()
    version = ensure_champion(client, model_name, an.this_run, c["retrain"], lambda: register_new_version(an, model_name, spark), extra)

    loaded = mlflow.pyfunc.load_model(f"models:/{model_name}@{Ch.ALIAS}")
    reloaded = loaded.predict(an.all_inputs)
    tags = client.get_model_version(model_name, version).tags
    gap = check_reload(reloaded, an.in_memory, len(an.df), loaded.metadata.signature.inputs.input_names(), an.feature_cols, tags, an.has_skill)
    print(f"... @champion reproduces the refit model on {len(an.df)} county-seasons (max gap {gap:.1e} bu/ac); "
          f"the signature holds county_fips, year and the {len(an.feature_cols)} features")
    return 0


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Walk-forward training of the crop-yield forecaster")
    C.add_cfg_args(p)
    return p.parse_args(argv)


def main(argv=None):
    from pyspark.sql import SparkSession

    a = parse_args(argv)
    return run_train(SparkSession.builder.getOrCreate(), C.cfg_from_args(a))


if __name__ == "__main__":
    # A Serverless Python task treats any SystemExit, even 0, as a failure: raise only on a failure code.
    _rc = main()
    if _rc:
        raise SystemExit(_rc)
