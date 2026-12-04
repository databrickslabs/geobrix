"""The walk-forward forecaster of the crop-yield series: the code of `forecast_nb`, as a module for the train and score tasks.

Every function keeps the name, the arguments and the body of the notebook's. `forecast_nb` reads no notebook global inside a
function: what a fit needs (`feature_cols`, `hgb_params`, `alphas`, `recency`, the splits and the rows) is already an argument. The
module-level constants stand in for the notebook's own: `LABEL`, `HALF_LIFE_YEARS`, `MIN_GAIN_BU`, `YEAR_MIN_SEASONS`,
`POINT_MODELS`, `BASELINES`, `POINT_COLUMN`, `RIDGE_ALPHAS`, `HGB_PARAMS` and `FIRST_SEASON`.

Left out, because no task uses them: `permutation_importance` and the NASS state-forecast reader (`nass_state_forecasts`,
`latest_nass_forecast`).

scikit-learn is imported inside the functions that fit a model, never at the top: the pipeline loads every file of
`transformations/`, and its environment need not hold scikit-learn. `tests/test_forecast_parity.py` compares each function with the
notebook's own cell.
"""
import warnings

import numpy as np
import pandas as pd

LABEL = "yield_bu_ac"
HALF_LIFE_YEARS = 3.0   # recency weight: a season's weight halves for every 3 years before the target
MIN_GAIN_BU = 0.5       # one more year of history must improve the mean RMSE by this much, bu/ac
YEAR_MIN_SEASONS = 3    # the year is a feature only with this many seasons of history
POINT_MODELS = ("ridge", "hgb", "hgb_quantile")  # the models that give a forecast; hgb_quantile's is its median
BASELINES = ("history_mean", "persistence", "county_mean", "county_trend")
POINT_COLUMN = {"ridge": "ridge", "hgb": "hgb", "hgb_quantile": "hgb_p50"}
RIDGE_ALPHAS = np.logspace(-2, 3, 11)
HGB_PARAMS = dict(max_depth=3, min_samples_leaf=5, learning_rate=0.05, max_iter=200, random_state=0)  # small: a season has about 87 labelled counties


def walk_forward_splits(seasons, max_h=None):
    """Every (target, h) whose h seasons before the target are all in `seasons`, sorted by target and h."""
    have = sorted({int(s) for s in seasons})
    out = []
    for target in have:
        h = 1
        while (target - h) in have and (max_h is None or h <= max_h):
            out.append({"target": target, "h": h, "train": list(range(target - h, target))})
            h += 1
    return out


def recency_weights(seasons, target, half_life=HALF_LIFE_YEARS):
    """The weight of each history season: 1 at the target, halved for every `half_life` years before it."""
    age = target - np.asarray(seasons, dtype=float)
    return 0.5 ** (age / half_life)


def features_through(features, month):
    """The features whose scores all come from months up to `month`, for a forecast made at the end of that month."""
    return [name for name, spec in features.items() if max(spec[2]) <= month]


def design_columns(feature_cols):
    return list(feature_cols) + [f"{c}_anom" for c in feature_cols] + ["county_mean_yield", "year"]


def _assemble(rows, ref, feature_cols, with_year):
    """The design matrix: levels, anomalies against `ref` (one row per row of `rows`), the county's mean yield and the year.
    Without `with_year` the year column is empty, and the models leave it out."""
    x = rows[list(feature_cols)].astype(float).copy()
    for c in feature_cols:
        x[f"{c}_anom"] = rows[c].astype(float).to_numpy() - ref[c].to_numpy()
    x["county_mean_yield"] = ref[LABEL].to_numpy()
    x["year"] = rows["season"].astype(float).to_numpy() if with_year else np.nan
    return x[design_columns(feature_cols)]


def history_reference(history, feature_cols):
    """The county's mean of every feature and of the yield over the history rows."""
    return history.groupby("county_fips")[list(feature_cols) + [LABEL]].mean()


def training_design(history, feature_cols):
    """The design matrix of the history rows. A row's reference is its county's mean over the OTHER history seasons."""
    history = history.reset_index(drop=True)
    assert not history.duplicated(["county_fips", "season"]).any(), "a county has two rows for one season"
    cols = list(feature_cols) + [LABEL]
    grouped = history.groupby("county_fips")[cols]
    total, n = grouped.transform("sum"), grouped.transform("count")
    own = history[cols]
    left = n - own.notna().astype(int)
    ref = (total - own.fillna(0.0)) / left.where(left > 0)
    return _assemble(history, ref, feature_cols, history["season"].nunique() >= YEAR_MIN_SEASONS)


def target_design(rows, ref, feature_cols, with_year):
    """The design matrix of the target rows, against the history's county means. A county with no history has none."""
    rows = rows.reset_index(drop=True)
    aligned = ref.reindex(rows["county_fips"].to_numpy()).reset_index(drop=True)
    return _assemble(rows, aligned, feature_cols, with_year)


def baseline_predictions(history, test, target):
    """The baselines for the `test` rows (the labelled rows of `target`), from the history rows only."""
    history = history[history[LABEL].notna()]
    test = test.reset_index(drop=True)
    overall = history[LABEL].mean()
    by_county = history.groupby("county_fips")[LABEL].mean()
    last = history[history["season"] == target - 1].set_index("county_fips")[LABEL]
    county = test["county_fips"]
    out = pd.DataFrame(index=test.index)
    out["history_mean"] = overall
    out["persistence"] = county.map(last).fillna(overall)
    out["county_mean"] = county.map(by_county).fillna(overall)
    if history["season"].nunique() >= 2:
        line = {}
        for fips, g in history.groupby("county_fips"):
            if g["season"].nunique() >= 2:
                slope, intercept = np.polyfit(g["season"].astype(float), g[LABEL].astype(float), 1)
                line[fips] = intercept + slope * target
        out["county_trend"] = county.map(line).fillna(out["county_mean"])
    return out


def _pipe(model, scale=False):
    from sklearn.impute import SimpleImputer
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import StandardScaler

    steps = [("impute", SimpleImputer(strategy="median"))]
    if scale:
        steps.append(("scale", StandardScaler()))
    return Pipeline(steps + [("model", model)])


def fit_ridge(x, y, w, groups, alphas, inner_folds=4):
    """A fitted Ridge pipeline and the penalty its inner cross-validation chose."""
    from sklearn.linear_model import Ridge
    from sklearn.model_selection import GridSearchCV, GroupKFold

    n_groups = len(set(groups))
    kw = {} if w is None else {"model__sample_weight": w}
    if n_groups < 2:
        return _pipe(Ridge(alpha=1.0), scale=True).fit(x, y, **kw), 1.0
    search = GridSearchCV(_pipe(Ridge(), scale=True), {"model__alpha": list(alphas)},
                          cv=GroupKFold(n_splits=min(inner_folds, n_groups)), scoring="neg_root_mean_squared_error")
    search.fit(x, y, groups=groups, **kw)
    return search.best_estimator_, float(search.best_params_["model__alpha"])


def fit_hgb(x, y, w, params, quantile=None):
    from sklearn.ensemble import HistGradientBoostingRegressor

    extra = {} if quantile is None else {"loss": "quantile", "quantile": quantile}
    kw = {} if w is None else {"model__sample_weight": w}
    return _pipe(HistGradientBoostingRegressor(**params, **extra)).fit(x, y, **kw)


class FittedWindow:
    """The models fitted on one history, with the county means they need to predict a later season."""

    def __init__(self, feature_cols, seasons, target, recency, models, ref, alpha):
        self.feature_cols, self.seasons, self.target = list(feature_cols), list(seasons), int(target)
        self.recency, self.models, self.ref, self.alpha = bool(recency), models, ref, alpha

    def design(self, rows):
        return target_design(rows, self.ref, self.feature_cols, len(self.seasons) >= YEAR_MIN_SEASONS)

    def predict_design(self, x):
        """Every model's prediction for the design matrix `x`; the quantiles never cross."""
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")  # an all-empty column is left out by the imputer, as intended
            out = pd.DataFrame({k: m.predict(x) for k, m in self.models.items()})
        q = np.sort(out[["hgb_p10", "hgb_p50", "hgb_p90"]].to_numpy(), axis=1)
        out["hgb_p10"], out["hgb_p50"], out["hgb_p90"] = q[:, 0], q[:, 1], q[:, 2]
        return out

    def predict(self, rows):
        return self.predict_design(self.design(rows))


def fit_window(rows, seasons, target, feature_cols, hgb_params, recency=False, alphas=RIDGE_ALPHAS):
    """Fit every model on the labelled rows of `seasons` to predict `target`. `rows` need county_fips, season, ag_district."""
    seasons = sorted(int(s) for s in seasons)
    assert max(seasons) < target, f"history {seasons} is not before the target {target}"
    history = rows[rows["season"].isin(seasons) & rows[LABEL].notna()].reset_index(drop=True)
    assert len(history) and set(history["season"]) <= set(seasons), "the history has no labelled rows"
    x, y = training_design(history, feature_cols), history[LABEL].to_numpy(dtype=float)
    w = recency_weights(history["season"], target) if recency else None
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        ridge, alpha = fit_ridge(x, y, w, history["ag_district"].to_numpy(), alphas)
        models = {"ridge": ridge, "hgb": fit_hgb(x, y, w, hgb_params)}
        for name, q in (("hgb_p10", 0.1), ("hgb_p50", 0.5), ("hgb_p90", 0.9)):
            models[name] = fit_hgb(x, y, w, hgb_params, q)
    return FittedWindow(feature_cols, seasons, target, recency, models, history_reference(history, feature_cols), alpha)


def interval_frame(pred, point):
    """p10, p50 and p90 from a window's predictions: the point model's forecast between the quantile models' ends."""
    p50 = pred[POINT_COLUMN[point]].to_numpy()
    return pd.DataFrame({"p10": np.minimum(pred["hgb_p10"].to_numpy(), p50), "p50": p50,
                         "p90": np.maximum(pred["hgb_p90"].to_numpy(), p50)})


def model_inputs(rows, feature_cols):
    """The registered model's input: county_fips, year and the features, one row per county or field and season."""
    out = rows[["county_fips", "season", *feature_cols]].rename(columns={"season": "year"})
    return out.astype({"year": "int64"}).reset_index(drop=True)


class IntervalForecaster:
    """What the registered model holds: a fitted window and the point model that gives p50."""

    def __init__(self, window, point):
        self.window, self.point = window, point

    def predict_frame(self, model_input):
        rows = model_input.rename(columns={"year": "season"}).reset_index(drop=True)
        return interval_frame(self.window.predict(rows), self.point)


def scores(y, p):
    y, p = np.asarray(y, dtype=float), np.asarray(p, dtype=float)
    err = p - y
    ss = float(((y - y.mean()) ** 2).sum())
    return {"rmse": float(np.sqrt(np.mean(err**2))), "mae": float(np.mean(np.abs(err))),
            "r2": float(1 - (err**2).sum() / ss) if ss > 0 and len(y) > 1 else float("nan")}


def skill_rows(rows, splits, feature_cols, hgb_params, variant="full", alphas=RIDGE_ALPHAS):
    """One row per (model, weighting, target, h): the forecast of the target from the h seasons before it.
    A history of one season gives every season the same weight, so it is fitted once, unweighted."""
    out = []
    for sp in splits:
        target, h, seasons = sp["target"], sp["h"], sp["train"]
        test = rows[(rows["season"] == target) & rows[LABEL].notna()].reset_index(drop=True)
        history = rows[rows["season"].isin(seasons) & rows[LABEL].notna()]
        if test.empty or history.empty:
            continue
        y = test[LABEL].to_numpy(dtype=float)
        meta = {"variant": variant, "target": target, "h": h, "n_train": len(history), "n_counties": len(test)}
        blank = {"coverage_80": np.nan, "width_80": np.nan}
        base = baseline_predictions(history, test, target)
        for name in base.columns:
            out.append({**meta, "model": name, "weighting": "none", **scores(y, base[name]), **blank})
        for weighting in ("none", "recency") if h > 1 else ("none",):
            win = fit_window(rows, seasons, target, feature_cols, hgb_params, recency=weighting == "recency", alphas=alphas)
            pred = win.predict(test)
            for name in POINT_MODELS:
                extra = dict(blank)
                if name == "hgb_quantile":
                    inside = (y >= pred["hgb_p10"].to_numpy()) & (y <= pred["hgb_p90"].to_numpy())
                    extra = {"coverage_80": float(inside.mean()), "width_80": float((pred["hgb_p90"] - pred["hgb_p10"]).mean())}
                out.append({**meta, "model": name, "weighting": weighting, **scores(y, pred[POINT_COLUMN[name]]), **extra})
    return pd.DataFrame(out)


def counted(skill):
    """The rows of the weighting that counts for each (model, h): the lowest mean RMSE over its targets.
    The choice is made on the full variant and every other variant follows it, so variants compare like with like."""
    keys = ["model", "h"]
    chooser = skill[skill["variant"] == "full"] if (skill["variant"] == "full").any() else skill
    mean = chooser.groupby(keys + ["weighting"])["rmse"].mean().reset_index()
    best = mean.sort_values(["rmse", "weighting"]).groupby(keys).head(1)[keys + ["weighting"]]
    return skill.merge(best, on=keys + ["weighting"]).reset_index(drop=True)


def learning_curve(skill, model, variant="full"):
    """RMSE of `model` by target (rows) and history length h (columns), at the weighting that counts."""
    c = counted(skill)
    return c[(c["variant"] == variant) & (c["model"] == model)].pivot(index="target", columns="h", values="rmse")


FIRST_SEASON = 2018  # CSB rev23 holds crops from 2018, so no older season can be staged


def stopping_rule(curve, min_gain=MIN_GAIN_BU, oldest=None):
    """Choose the history length from a learning curve (targets by h). Returns the chosen h, every step and a sentence."""
    lengths = sorted(int(h) for h in curve.columns)
    h, steps, stopped = lengths[0], [], False
    while h + 1 in lengths:
        both = curve[[h, h + 1]].dropna()
        if both.empty:
            steps.append({"from": h, "to": h + 1, "targets": [], "gain": float("nan"), "per_target": {}, "clear": False})
            stopped = True
            break
        per = (both[h] - both[h + 1]).to_dict()
        gain = float(both[h].mean() - both[h + 1].mean())
        clear = gain >= min_gain and all(g > 0 for g in per.values())
        steps.append({"from": h, "to": h + 1, "targets": [int(t) for t in both.index], "gain": gain,
                      "per_target": {int(t): float(g) for t, g in per.items()}, "clear": bool(clear)})
        if not clear:
            stopped = True
            break
        h += 1
    if stopped:
        last = steps[-1]
        if last["targets"]:
            why = (f"{last['from']} to {last['to']} seasons changes the mean RMSE by {last['gain']:+.2f} bu/ac over {last['targets']}, "
                   f"and it must improve by {min_gain} and for every target")
        else:
            why = f"no target has both {last['from']} and {last['to']} seasons of history"
        message = f"History: {h} season(s). {why}."
    elif oldest is not None and oldest <= FIRST_SEASON:
        message = f"History: {h} season(s), the longest CSB allows, as its crops start in {FIRST_SEASON}."
    else:
        more = f"stage {oldest - 1}" if oldest else "stage an older season"
        message = f"History: {h} season(s), the longest the staged seasons allow. To test {h + 1}, {more}."
    single = [st for st in steps if len(st["targets"]) == 1]
    if single:
        message += f" Only one target year ({single[-1]['targets'][0]}) can compare these, so one season decides."
    return {"h": h, "steps": steps, "limited": not stopped, "message": message}


def pick_champion(skill, h, variant="full"):
    """The point model with the lowest mean RMSE at history length h, and whether it beats the best baseline there."""
    c = counted(skill)
    c = c[(c["variant"] == variant) & (c["h"] == h)]
    mean = c.groupby("model")["rmse"].mean()
    best_base = min(BASELINES, key=lambda b: mean.get(b, np.inf))
    lowest = min(POINT_MODELS, key=lambda m: mean.get(m, np.inf))
    has_skill = bool(mean[lowest] < mean[best_base])
    model = lowest if has_skill else "ridge"  # with no skill the simplest model is registered, tagged skill=none
    mine = c[c["model"] == model]
    wins = {int(r["target"]): bool(r["rmse"] < c[(c["model"] == best_base) & (c["target"] == r["target"])]["rmse"].iloc[0])
            for _, r in mine.iterrows()}
    return {"model": model, "weighting": mine["weighting"].iloc[0], "rmse": float(mean[model]), "baseline": best_base,
            "baseline_rmse": float(mean[best_base]), "has_skill": has_skill, "lowest": lowest, "wins": wins}


def history_lengths(labelled, last):
    """The history lengths that end in `last`: 1 up to the number of consecutive labelled seasons ending there."""
    run = 1
    while last - run in set(labelled):
        run += 1
    return list(range(1, run + 1))


def history_scores(skill, model, histories, variant="full", weighting=None):
    """Per history length: the mean RMSE over the targets all scored lengths share, and the targets it was scored on.
    By default each length is scored at the weighting that counts for it.
    With `weighting`, every length is scored at that one, the weighting of a refit.
    One season has no age, so h = 1 stays unweighted."""
    if weighting is None:
        c = counted(skill)
    else:
        one = skill["h"] == 1
        c = skill[(one & (skill["weighting"] == "none")) | (~one & (skill["weighting"] == weighting))]
    d = c[(c["variant"] == variant) & (c["model"] == model)]
    by_h = {h: sorted(int(t) for t in d[d["h"] == h]["target"]) for h in histories}
    scored = [set(by_h[h]) for h in histories if by_h[h]]
    shared = sorted(set.intersection(*scored)) if scored else []
    rows = []
    for h in histories:
        rmse = d[(d["h"] == h) & d["target"].isin(shared)]["rmse"]
        rows.append({"h": h, "shared_rmse": float(rmse.mean()) if len(rmse) else float("nan"), "targets": by_h[h], "shared": shared})
    return pd.DataFrame(rows)


def interval_stats(backtest):
    """Out-of-sample coverage and mean width of the delivered p10 to p90 interval, over the backtest rows."""
    inside = (backtest["yield_bu_ac"] >= backtest["p10"]) & (backtest["yield_bu_ac"] <= backtest["p90"])
    return {"coverage": float(inside.mean()), "width": float((backtest["p90"] - backtest["p10"]).mean())}
