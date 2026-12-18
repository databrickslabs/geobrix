"""Host-level tests of the walk-forward forecast helpers in the h3-pixels-crop-yield `forecast_nb` notebook.

The functions are read from the notebook's own code cells, so the test follows the notebook. The data is synthetic:
forty counties in five districts over eight seasons, each yield a county effect plus a trend plus the weather of its season.
"""

import gzip
import json
import subprocess
import sys
import textwrap
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("sklearn")

FORECAST_NB = Path(__file__).resolve().parents[1] / "notebooks" / "h3-pixels-crop-yield" / "forecast_nb.ipynb"
FEATURES = ["ndvi_aug", "precip_mm", "tmax_k"]
HGB = dict(max_depth=3, min_samples_leaf=5, learning_rate=0.05, max_iter=60, random_state=0)
ALPHAS = np.logspace(-1, 2, 4)


def load_namespace():
    nb = json.loads(FORECAST_NB.read_text())
    code = "\n".join("".join(c["source"]) for c in nb["cells"] if c["cell_type"] == "code")
    ns = {"__name__": "forecast_nb_under_test"}
    exec(compile(code, str(FORECAST_NB), "exec"), ns)  # noqa: S102 - the notebook's own definitions
    return ns


NS = load_namespace()


def synthetic(seasons=range(2018, 2026), n_counties=40, seed=1):
    """One row per county and season. Weather drives the yield, with a county effect and a trend."""
    rng = np.random.default_rng(seed)
    fips = [f"19{i:03d}" for i in range(n_counties)]
    district = {f: 10 * (1 + i % 5) for i, f in enumerate(fips)}
    county_effect = dict(zip(fips, rng.normal(0, 12, n_counties)))
    weather = {s: rng.normal(0, 1, 3) for s in seasons}  # one draw of the season's weather, shared by the counties
    rows = []
    for s in seasons:
        for f in fips:
            ndvi = 0.7 + 0.05 * weather[s][0] + rng.normal(0, 0.01)
            rain = 600 + 40 * weather[s][1] + rng.normal(0, 5)
            tmax = 300 + 1.5 * weather[s][2] + rng.normal(0, 0.2)
            y = 180 + county_effect[f] + 1.5 * (s - 2018) + 60 * (ndvi - 0.7) / 0.05 * 0.3 + 0.04 * (rain - 600) + rng.normal(0, 2)
            rows.append({"county_fips": f, "season": s, "ag_district": district[f], "ndvi_aug": ndvi, "precip_mm": rain, "tmax_k": tmax, "yield_bu_ac": y})
    return pd.DataFrame(rows)


@pytest.fixture(scope="module")
def rows():
    return synthetic()


# ---------------------------------------------------------------- splits and weights


def test_splits_with_three_seasons_are_the_three_the_user_named():
    splits = NS["walk_forward_splits"]([2023, 2024, 2025])
    assert [(s["target"], s["h"], s["train"]) for s in splits] == [(2024, 1, [2023]), (2025, 1, [2024]), (2025, 2, [2023, 2024])]


def test_an_older_season_adds_one_target_and_one_longer_history_per_later_target():
    splits = {(s["target"], s["h"]) for s in NS["walk_forward_splits"]([2022, 2023, 2024, 2025])}
    assert splits == {(2023, 1), (2024, 1), (2025, 1), (2024, 2), (2025, 2), (2025, 3)}


def test_a_gap_in_the_seasons_breaks_the_history():
    splits = {(s["target"], s["h"]) for s in NS["walk_forward_splits"]([2021, 2023, 2024])}
    assert splits == {(2024, 1)}, "2021 is not the season before 2023, so 2023 has no history"


def test_max_h_caps_the_history():
    assert max(s["h"] for s in NS["walk_forward_splits"](range(2018, 2026), max_h=3)) == 3


def test_every_split_trains_only_before_its_target():
    for s in NS["walk_forward_splits"](range(2018, 2026)):
        assert max(s["train"]) < s["target"] and len(s["train"]) == s["h"] and s["train"] == sorted(s["train"])


def test_recency_weight_halves_every_three_years():
    w = NS["recency_weights"]([2025, 2022, 2019], 2026)
    assert np.allclose(w, [0.5 ** (1 / 3), 0.5 ** (4 / 3), 0.5 ** (7 / 3)])
    assert np.isclose(NS["recency_weights"]([2020], 2023)[0], 0.5)


def test_features_through_july_drop_every_feature_with_a_later_month():
    feats = {
        "ndvi_aug": ("hls", "a", (8,), "avg"),
        "rain_jul": ("p", "b", (7,), "avg"),
        "heat": ("g", "c", (7, 8), "avg"),
        "rain_season": ("s", "d", (5, 6, 7, 8, 9), "sum"),
        "gws": ("gr", "e", (7,), "avg"),
    }
    assert NS["features_through"](feats, 7) == ["rain_jul", "gws"]


# ---------------------------------------------------------------- features inside a split


def small_history():
    return pd.DataFrame(
        {
            "county_fips": ["a", "a", "a", "b", "b", "b"],
            "season": [2021, 2022, 2023] * 2,
            "ag_district": [1] * 6,
            "x": [10.0, 20.0, 60.0, 1.0, 2.0, 3.0],
            "yield_bu_ac": [100.0, 110.0, 150.0, 200.0, 190.0, 180.0],
        }
    )


def test_training_reference_leaves_out_the_rows_own_season():
    d = NS["training_design"](small_history(), ["x"])
    # county a, 2023: the mean of its other two seasons
    assert d.loc[2, "county_mean_yield"] == pytest.approx((100 + 110) / 2)
    assert d.loc[2, "x_anom"] == pytest.approx(60 - (10 + 20) / 2)
    assert d.loc[0, "county_mean_yield"] == pytest.approx((110 + 150) / 2)
    assert d.loc[3, "x_anom"] == pytest.approx(1 - (2 + 3) / 2)
    assert list(d["year"]) == [2021, 2022, 2023] * 2, "three seasons of history give the year"


def test_the_label_is_never_in_its_own_feature():
    h = small_history()
    base = NS["training_design"](h, ["x"])
    h2 = h.copy()
    h2.loc[2, "yield_bu_ac"] = 9999.0
    changed = NS["training_design"](h2, ["x"])
    assert changed.loc[2, "county_mean_yield"] == base.loc[2, "county_mean_yield"]
    assert changed.loc[0, "county_mean_yield"] != base.loc[0, "county_mean_yield"]


def test_one_season_of_history_has_no_reference_columns():
    d = NS["training_design"](small_history().query("season == 2023"), ["x"])
    assert d["x_anom"].isna().all() and d["county_mean_yield"].isna().all()
    assert list(d["x"]) == [60.0, 3.0]


def test_target_reference_is_the_mean_over_the_whole_history():
    h = small_history()
    ref = NS["history_reference"](h, ["x"])
    target = pd.DataFrame({"county_fips": ["a", "b", "new"], "season": [2024] * 3, "x": [40.0, 5.0, 7.0]})
    d = NS["target_design"](target, ref, ["x"], True)
    assert list(d["county_mean_yield"][:2]) == pytest.approx([(100 + 110 + 150) / 3, (200 + 190 + 180) / 3])
    assert list(d["x_anom"][:2]) == pytest.approx([40 - 30, 5 - 2])
    assert np.isnan(d.loc[2, "county_mean_yield"]) and np.isnan(d.loc[2, "x_anom"]), "a county with no history has no reference"
    assert list(d["year"]) == [2024.0] * 3


def test_the_target_rows_never_move_the_reference():
    h = small_history()
    ref = NS["history_reference"](h, ["x"])
    t1 = pd.DataFrame({"county_fips": ["a"], "season": [2024], "x": [40.0], "yield_bu_ac": [1.0]})
    t2 = t1.assign(yield_bu_ac=1e6)
    d1, d2 = NS["target_design"](t1, ref, ["x"], True), NS["target_design"](t2, ref, ["x"], True)
    assert d1.equals(d2)


def test_the_year_is_a_feature_only_from_three_seasons_of_history():
    h = small_history()
    two = NS["training_design"](h.query("season >= 2022"), ["x"])
    assert two["year"].isna().all(), "two seasons: the year would only name the season"
    ref = NS["history_reference"](h.query("season >= 2022"), ["x"])
    target = pd.DataFrame({"county_fips": ["a"], "season": [2024], "x": [1.0]})
    assert NS["target_design"](target, ref, ["x"], False)["year"].isna().all()
    data = synthetic()
    win = NS["fit_window"](data, [2021, 2022], 2023, FEATURES, HGB, alphas=ALPHAS)
    assert win.design(data[data["season"] == 2023])["year"].isna().all()
    win3 = NS["fit_window"](data, [2020, 2021, 2022], 2023, FEATURES, HGB, alphas=ALPHAS)
    assert (win3.design(data[data["season"] == 2023])["year"] == 2023).all()


def test_design_has_levels_then_anomalies_then_county_mean_and_year():
    assert NS["design_columns"](["x", "z"]) == ["x", "z", "x_anom", "z_anom", "county_mean_yield", "year"]


# ---------------------------------------------------------------- no future year


def corrupt(rows, target):
    """The same rows with every label of the target season and every row after it replaced by garbage."""
    bad = rows.copy()
    later = bad["season"] > target
    bad.loc[later, FEATURES + ["yield_bu_ac"]] = 1e6
    bad.loc[bad["season"] == target, "yield_bu_ac"] = 1e6
    return bad


@pytest.mark.parametrize("target,h", [(2020, 1), (2022, 2), (2025, 3)])
def test_a_fit_ignores_the_target_labels_and_every_later_season(rows, target, h):
    seasons = list(range(target - h, target))
    test = rows[rows["season"] == target]
    clean = NS["fit_window"](rows, seasons, target, FEATURES, HGB, alphas=ALPHAS).predict(test)
    dirty = NS["fit_window"](corrupt(rows, target), seasons, target, FEATURES, HGB, alphas=ALPHAS).predict(test)
    assert np.allclose(clean.to_numpy(), dirty.to_numpy())


def test_fit_window_refuses_a_history_that_reaches_the_target(rows):
    with pytest.raises(AssertionError):
        NS["fit_window"](rows, [2022, 2023], 2023, FEATURES, HGB)


def test_baselines_ignore_the_target_labels_and_later_seasons(rows):
    seasons, target = [2021, 2022], 2023
    test = rows[rows["season"] == target]
    hist = rows[rows["season"].isin(seasons)]
    a = NS["baseline_predictions"](hist, test, target)
    b = NS["baseline_predictions"](hist, test.assign(yield_bu_ac=1e6), target)
    assert a.equals(b)


# ---------------------------------------------------------------- baselines


def test_baselines_on_a_table_worked_by_hand():
    h = pd.DataFrame({"county_fips": ["a", "a", "b", "b"], "season": [2022, 2023, 2022, 2023], "yield_bu_ac": [100.0, 120.0, 200.0, 190.0]})
    test = pd.DataFrame({"county_fips": ["a", "b", "c"], "season": 2024, "yield_bu_ac": [0.0, 0.0, 0.0]})
    p = NS["baseline_predictions"](h, test, 2024)
    assert list(p["history_mean"]) == [152.5] * 3
    assert list(p["persistence"]) == [120.0, 190.0, 152.5]
    assert list(p["county_mean"]) == [110.0, 195.0, 152.5]
    # county a rises 20 a year and b falls 10: the line reaches 140 and 180 in 2024; c has no line, so the history mean
    assert list(p["county_trend"]) == [140.0, 180.0, 152.5]


def test_one_season_has_no_trend_baseline():
    h = pd.DataFrame({"county_fips": ["a"], "season": [2023], "yield_bu_ac": [100.0]})
    p = NS["baseline_predictions"](h, pd.DataFrame({"county_fips": ["a"], "season": 2024}), 2024)
    assert list(p.columns) == ["history_mean", "persistence", "county_mean"]


def test_a_county_missing_last_year_falls_back_to_the_history_mean_for_persistence():
    h = pd.DataFrame({"county_fips": ["a", "a", "b"], "season": [2022, 2023, 2022], "yield_bu_ac": [100.0, 120.0, 200.0]})
    p = NS["baseline_predictions"](h, pd.DataFrame({"county_fips": ["a", "b"], "season": 2024}), 2024)
    assert list(p["persistence"]) == [120.0, pd.Series([100.0, 120.0, 200.0]).mean()]


def test_scores():
    s = NS["scores"]([100, 110, 120], [100, 110, 120])
    assert s["rmse"] == 0 and s["mae"] == 0 and s["r2"] == 1
    s = NS["scores"]([100, 110, 120], [110, 110, 110])
    assert s["rmse"] == pytest.approx(np.sqrt(200 / 3)) and s["mae"] == pytest.approx(20 / 3)
    assert s["r2"] == pytest.approx(0 + 1 - 200 / 200)


# ---------------------------------------------------------------- the skill table


@pytest.fixture(scope="module")
def skill(rows):
    use = rows[rows["season"].isin([2022, 2023, 2024, 2025])]
    splits = NS["walk_forward_splits"](sorted(use["season"].unique()))
    return NS["skill_rows"](use, splits, FEATURES, HGB, alphas=ALPHAS)


def test_one_row_per_model_weighting_target_and_h(skill):
    assert not skill.duplicated(["variant", "model", "weighting", "target", "h"]).any()
    assert set(skill["model"]) == {"history_mean", "persistence", "county_mean", "county_trend", "ridge", "hgb", "hgb_quantile"}


def test_a_one_season_history_is_fitted_once_unweighted(skill):
    h1 = skill[(skill["h"] == 1) & skill["model"].isin(["ridge", "hgb", "hgb_quantile"])]
    assert set(h1["weighting"]) == {"none"}
    h2 = skill[(skill["h"] == 2) & (skill["model"] == "ridge")]
    assert set(h2["weighting"]) == {"none", "recency"}


def test_the_trend_baseline_needs_two_seasons(skill):
    assert set(skill[skill["model"] == "county_trend"]["h"]) == {2, 3}


def test_every_model_and_baseline_is_scored_on_the_same_counties(skill):
    n = skill.groupby(["target", "h"])["n_counties"].nunique()
    assert (n == 1).all()


def test_only_the_quantile_model_has_interval_coverage(skill):
    q = skill["model"] == "hgb_quantile"
    assert skill.loc[q, "coverage_80"].between(0, 1).all() and skill.loc[q, "width_80"].gt(0).all()
    assert skill.loc[~q, "coverage_80"].isna().all()


def test_targets_and_histories_are_the_walk_forward_ones(skill):
    assert set(zip(skill["target"], skill["h"])) == {(2023, 1), (2024, 1), (2025, 1), (2024, 2), (2025, 2), (2025, 3)}


def test_the_models_beat_the_history_mean_on_weather_driven_data(skill):
    c = NS["counted"](skill)
    mean = c.groupby("model")["rmse"].mean()
    assert mean["hgb"] < mean["history_mean"] and mean["ridge"] < mean["history_mean"]


def test_counted_keeps_one_weighting_per_model_and_h(skill):
    c = NS["counted"](skill)
    assert (c.groupby(["variant", "model", "h"])["weighting"].nunique() == 1).all()
    assert len(c) < len(skill)


def test_counted_picks_the_weighting_with_the_lower_mean_rmse_not_the_lower_per_split():
    rows = []
    for target, none, rec in [(2024, 10.0, 9.0), (2025, 10.0, 12.0)]:  # recency wins one target and loses the other
        for weighting, rmse in (("none", none), ("recency", rec)):
            rows.append({"variant": "full", "model": "hgb", "weighting": weighting, "target": target, "h": 2, "rmse": rmse})
    c = NS["counted"](pd.DataFrame(rows))
    assert set(c["weighting"]) == {"none"}  # mean 10.0 against 10.5
    rows[1]["rmse"] = 7.0  # mean 9.5 against 10.0
    assert set(NS["counted"](pd.DataFrame(rows))["weighting"]) == {"recency"}


def test_counted_tie_goes_to_no_weights():
    rows = [{"variant": "full", "model": "hgb", "weighting": w, "target": 2025, "h": 2, "rmse": 5.0} for w in ("recency", "none")]
    assert set(NS["counted"](pd.DataFrame(rows))["weighting"]) == {"none"}


# ---------------------------------------------------------------- the stopping rule


def rule(d, oldest=None):
    c = pd.DataFrame(d).T
    c.columns.name = "h"
    return NS["stopping_rule"](c, oldest=oldest)


def test_a_clear_gain_on_every_target_adds_the_season():
    r = rule({2024: {1: 12.0, 2: 11.0}, 2025: {1: 13.0, 2: 12.0}})
    assert r["h"] == 2 and r["limited"] and r["steps"][0]["clear"]
    assert "stage an older season" in r["message"]


def test_a_mean_gain_under_half_a_bushel_stops():
    r = rule({2025: {1: 12.0, 2: 11.7}})
    assert r["h"] == 1 and not r["steps"][0]["clear"] and not r["limited"]


def test_exactly_half_a_bushel_counts():
    assert rule({2025: {1: 12.0, 2: 11.5}})["h"] == 2


def test_a_good_mean_with_one_target_worse_stops():
    r = rule({2024: {1: 12.0, 2: 10.0}, 2025: {1: 13.0, 2: 13.2}})
    assert r["steps"][0]["gain"] == pytest.approx(0.9) and r["h"] == 1


def test_a_target_with_no_change_is_not_an_improvement():
    assert rule({2024: {1: 12.0, 2: 12.0}, 2025: {1: 13.0, 2: 11.0}})["h"] == 1


def test_only_targets_with_both_lengths_count():
    # 2024 has h=1 only; the step is judged on 2025 alone
    r = rule({2024: {1: 9.0}, 2025: {1: 13.0, 2: 12.0}})
    assert r["steps"][0]["targets"] == [2025] and r["h"] == 2


def test_the_search_goes_on_while_each_step_is_clear_and_stops_at_the_first_that_is_not():
    d = {2023: {1: 14.0}, 2024: {1: 13.0, 2: 12.0}, 2025: {1: 13.0, 2: 12.0, 3: 11.0}}
    assert rule(d)["h"] == 3, "1 to 2 gains 1.0 on 2024 and 2025; 2 to 3 gains 1.0 on 2025"
    d = {2024: {1: 13.0, 2: 12.0}, 2025: {1: 13.5, 2: 12.0, 3: 11.9}}
    r = rule(d)
    assert r["h"] == 2 and len(r["steps"]) == 2 and not r["steps"][1]["clear"]


def test_a_one_length_curve_asks_for_an_older_season():
    r = rule({2024: {1: 12.0}, 2025: {1: 13.0}}, oldest=2023)
    assert r["h"] == 1 and r["limited"] and "stage 2022" in r["message"]


def test_a_step_with_no_common_target_stops():
    c = pd.DataFrame({1: [12.0, np.nan], 2: [np.nan, 11.0]}, index=[2024, 2025])
    c.columns.name = "h"
    r = NS["stopping_rule"](c)
    assert r["h"] == 1 and not r["limited"] and "no target" in r["message"]


def test_learning_curve_reads_the_counted_weighting(skill):
    c = NS["learning_curve"](skill, "hgb")
    assert set(c.columns) == {1, 2, 3} and list(c.index) == [2023, 2024, 2025]
    assert c.loc[2025, 3] == pytest.approx(NS["counted"](skill).query("model == 'hgb' and h == 3")["rmse"].iloc[0])


# ---------------------------------------------------------------- the champion and the interval


def test_pick_champion_names_the_best_model_and_whether_it_beats_the_best_baseline(skill):
    c = NS["pick_champion"](skill, 2)
    assert c["model"] in NS["POINT_MODELS"] and c["baseline"] in NS["BASELINES"]
    assert c["has_skill"] == (c["rmse"] < c["baseline_rmse"])
    assert set(c["wins"]) == {2024, 2025}


def test_interval_frame_keeps_the_point_forecast_inside_the_interval():
    pred = pd.DataFrame({"ridge": [100.0, 100.0], "hgb": [100.0, 100.0], "hgb_p10": [90.0, 105.0], "hgb_p50": [99.0, 99.0], "hgb_p90": [110.0, 98.0]})
    out = NS["interval_frame"](pred, "ridge")
    assert list(out["p10"]) == [90.0, 100.0] and list(out["p50"]) == [100.0, 100.0] and list(out["p90"]) == [110.0, 100.0]


def test_model_inputs_are_county_year_and_the_features_only(rows):
    inp = NS["model_inputs"](rows[rows["season"] == 2024].head(4), FEATURES)
    assert list(inp.columns) == ["county_fips", "year", *FEATURES] and inp["year"].dtype == "int64" and list(inp.index) == [0, 1, 2, 3]


def test_the_interval_forecaster_takes_model_inputs_and_returns_p10_p50_p90(rows):
    win = NS["fit_window"](rows, [2022, 2023], 2024, FEATURES, HGB, alphas=ALPHAS)
    test = rows[rows["season"] == 2024]
    out = NS["IntervalForecaster"](win, "hgb").predict_frame(NS["model_inputs"](test, FEATURES))
    assert list(out.columns) == ["p10", "p50", "p90"] and len(out) == len(test)
    assert (out["p10"] <= out["p50"]).all() and (out["p50"] <= out["p90"]).all()
    assert np.allclose(out["p50"], win.predict(test)["hgb"])


def test_the_quantiles_never_cross(rows):
    win = NS["fit_window"](rows, [2021, 2022], 2023, FEATURES, HGB, alphas=ALPHAS)
    p = win.predict(rows[rows["season"] == 2023])
    assert (p["hgb_p10"] <= p["hgb_p50"]).all() and (p["hgb_p50"] <= p["hgb_p90"]).all()


def test_a_county_with_no_history_still_gets_a_forecast(rows):
    win = NS["fit_window"](rows, [2021, 2022], 2023, FEATURES, HGB, alphas=ALPHAS)
    new = rows[rows["season"] == 2023].head(3).assign(county_fips="19999")
    assert np.isfinite(win.predict(new).to_numpy()).all()


def test_recency_weights_change_a_fit_with_two_seasons_and_not_with_one(rows):
    test = rows[rows["season"] == 2023]
    a = NS["fit_window"](rows, [2021, 2022], 2023, FEATURES, HGB, alphas=ALPHAS).predict(test)
    b = NS["fit_window"](rows, [2021, 2022], 2023, FEATURES, HGB, recency=True, alphas=ALPHAS).predict(test)
    assert not np.allclose(a["hgb"], b["hgb"])
    a1 = NS["fit_window"](rows, [2022], 2023, FEATURES, HGB, alphas=ALPHAS).predict(test)
    b1 = NS["fit_window"](rows, [2022], 2023, FEATURES, HGB, recency=True, alphas=ALPHAS).predict(test)
    assert np.allclose(a1["hgb"], b1["hgb"])


def test_permutation_importance_finds_the_group_that_drives_the_yield():
    rng = np.random.default_rng(3)
    n = 120
    df = pd.DataFrame(
        {
            "county_fips": [f"c{i % 40}" for i in range(n)],
            "season": [2021 + i // 40 for i in range(n)],
            "ag_district": [i % 4 for i in range(n)],
            "a": rng.normal(size=n),
            "b": rng.normal(size=n),
        }
    )
    df["yield_bu_ac"] = 150 + 20 * df["a"] + rng.normal(0, 1, n)
    win = NS["fit_window"](df, [2021, 2022], 2023, ["a", "b"], HGB, alphas=ALPHAS)
    test = df[df["season"] == 2023].assign(season=2023)
    imp = NS["permutation_importance"](win, test, {"drives": ["a"], "noise": ["b"]}, "hgb")
    assert imp["drives"] > 5 * max(imp["noise"], 0.01)


# ---------------------------------------------------------------- the NASS forecast and the model's portability


HEAD = "SHORT_DESC\tAGG_LEVEL_DESC\tSOURCE_DESC\tSTATE_ALPHA\tYEAR\tREFERENCE_PERIOD_DESC\tVALUE"
DESC = "CORN, GRAIN - YIELD, MEASURED IN BU / ACRE"


def nass_file(tmp_path, lines):
    p = tmp_path / "qs.txt.gz"
    with gzip.open(p, "wt") as fh:
        fh.write(HEAD + "\n" + "\n".join(lines) + "\n")
    return str(p)


def test_nass_forecast_reader_returns_the_state_rows_of_the_year_by_month(tmp_path):
    f = nass_file(
        tmp_path,
        [
            f"{DESC}\tSTATE\tSURVEY\tIA\t2026\tYEAR - NOV FORECAST\t201.5",
            f"{DESC}\tSTATE\tSURVEY\tIA\t2026\tYEAR - OCT FORECAST\t199.0",
            f"{DESC}\tSTATE\tSURVEY\tIA\t2026\tYEAR\t205.0",  # the final figure is not a forecast
            f"{DESC}\tSTATE\tSURVEY\tNE\t2026\tYEAR - NOV FORECAST\t180.0",  # another state
            f"{DESC}\tCOUNTY\tSURVEY\tIA\t2026\tYEAR - NOV FORECAST\t150.0",  # a county
            f"{DESC}\tSTATE\tSURVEY\tIA\t2025\tYEAR - NOV FORECAST\t210.0",  # another year
            "CORN, SILAGE - YIELD, MEASURED IN TONS / ACRE\tSTATE\tSURVEY\tIA\t2026\tYEAR - NOV FORECAST\t20.0",
        ],
    )
    assert NS["nass_state_forecasts"](f, "IA", 2026) == [("OCT", 199.0), ("NOV", 201.5)]
    assert NS["nass_state_forecasts"](f, "IA", 2030) == []


def test_the_registered_forecaster_loads_in_a_fresh_process_that_has_not_run_the_notebook(rows, tmp_path):
    # The pickles are written and read by this test alone, in its own temporary directory.
    cloudpickle = pytest.importorskip("cloudpickle")
    win = NS["IntervalForecaster"](NS["fit_window"](rows, [2022, 2023], 2024, FEATURES, HGB, alphas=ALPHAS), "ridge")
    test = NS["model_inputs"](rows[rows["season"] == 2024].head(8), FEATURES)
    expected = win.predict_frame(test)
    (tmp_path / "w.pkl").write_bytes(cloudpickle.dumps(win))
    test.to_pickle(tmp_path / "t.pkl")
    expected.to_pickle(tmp_path / "e.pkl")
    script = textwrap.dedent(f"""
        import sys
        sys.path.insert(0, {str(Path(cloudpickle.__file__).parent.parent)!r})
        import pickle, numpy as np, pandas as pd
        win = pickle.load(open({str(tmp_path / 'w.pkl')!r}, 'rb'))
        out = win.predict_frame(pd.read_pickle({str(tmp_path / 't.pkl')!r}))
        assert np.allclose(out.to_numpy(), pd.read_pickle({str(tmp_path / 'e.pkl')!r}).to_numpy())
        print('ok')
        """)
    done = subprocess.run([sys.executable, "-I", "-c", script], capture_output=True, text=True)
    assert done.returncode == 0 and "ok" in done.stdout, done.stderr


# ---------------------------------------------------------------- fix round 1


@pytest.mark.parametrize("recency", [False, True])
def test_a_weighted_fit_also_ignores_the_target_labels_and_later_seasons(rows, recency):
    test = rows[rows["season"] == 2023]
    clean = NS["fit_window"](rows, [2021, 2022], 2023, FEATURES, HGB, recency=recency, alphas=ALPHAS).predict(test)
    dirty = NS["fit_window"](corrupt(rows, 2023), [2021, 2022], 2023, FEATURES, HGB, recency=recency, alphas=ALPHAS).predict(test)
    assert np.allclose(clean.to_numpy(), dirty.to_numpy())


def test_the_skill_table_does_not_move_when_later_seasons_are_replaced_by_a_sentinel(rows):
    use = rows[rows["season"].isin([2022, 2023, 2024, 2025])]
    splits = [sp for sp in NS["walk_forward_splits"](sorted(use["season"].unique())) if sp["target"] <= 2024]
    clean = NS["skill_rows"](use, splits, FEATURES, HGB, alphas=ALPHAS)
    later = use["season"] > 2024
    dirty_rows = use.copy()
    dirty_rows.loc[later, FEATURES + ["yield_bu_ac"]] = 1e6
    dirty = NS["skill_rows"](dirty_rows, splits, FEATURES, HGB, alphas=ALPHAS)
    pd.testing.assert_frame_equal(clean, dirty)
    assert not clean.empty and clean["target"].max() == 2024


def test_the_nass_reader_picks_the_latest_month_whatever_the_file_order(tmp_path):
    f = nass_file(
        tmp_path,
        [
            f"{DESC}\tSTATE\tSURVEY\tIA\t2026\tYEAR - NOV FORECAST\t219",
            f"{DESC}\tSTATE\tSURVEY\tIA\t2026\tYEAR - AUG FORECAST\t216",
            f"{DESC}\tSTATE\tSURVEY\tIA\t2026\tYEAR - SEP FORECAST\t218",
        ],
    )
    assert NS["nass_state_forecasts"](f, "IA", 2026) == [("AUG", 216.0), ("SEP", 218.0), ("NOV", 219.0)]
    assert NS["latest_nass_forecast"](f, "IA", 2026) == ("NOV", 219.0)
    assert NS["latest_nass_forecast"](f, "IA", 2031) is None


def test_history_lengths_run_from_one_to_the_consecutive_labelled_seasons_ending_at_the_last():
    assert NS["history_lengths"]([2023, 2024, 2025], 2025) == [1, 2, 3]
    assert NS["history_lengths"]([2021, 2023, 2024, 2025], 2025) == [1, 2, 3], "the gap at 2022 ends the run"
    assert NS["history_lengths"]([2025], 2025) == [1]


def test_history_scores_compare_lengths_on_the_targets_they_share():
    rows = []
    for t, h, r in [(2024, 1, 9.0), (2025, 1, 13.0), (2025, 2, 11.0)]:
        rows.append({"variant": "full", "model": "hgb", "weighting": "none", "target": t, "h": h, "rmse": r})
    out = NS["history_scores"](pd.DataFrame(rows), "hgb", [1, 2, 3]).set_index("h")
    assert out.loc[1, "shared_rmse"] == 13.0, "h=1 is scored on 2025 only, the target h=2 has"
    assert out.loc[2, "shared_rmse"] == 11.0
    assert np.isnan(out.loc[3, "shared_rmse"]) and out.loc[3, "targets"] == []
    assert out.loc[1, "targets"] == [2024, 2025] and out.loc[1, "shared"] == [2025]


def test_history_scores_at_the_weighting_of_the_refit_ignore_the_one_that_counts():
    rows = []
    # h = 1 is unweighted only. At h = 2 recency counts (9 < 10), at h = 3 no weights count (8 < 12).
    for h, w, r in [(1, "none", 13.0), (2, "none", 10.0), (2, "recency", 9.0), (3, "none", 8.0), (3, "recency", 12.0)]:
        rows.append({"variant": "full", "model": "hgb", "weighting": w, "target": 2025, "h": h, "rmse": r})
    skill = pd.DataFrame(rows)
    counts = NS["history_scores"](skill, "hgb", [1, 2, 3]).set_index("h")["shared_rmse"]
    assert counts.to_dict() == {1: 13.0, 2: 9.0, 3: 8.0}
    none = NS["history_scores"](skill, "hgb", [1, 2, 3], weighting="none").set_index("h")["shared_rmse"]
    assert none.to_dict() == {1: 13.0, 2: 10.0, 3: 8.0}
    recency = NS["history_scores"](skill, "hgb", [1, 2, 3], weighting="recency").set_index("h")["shared_rmse"]
    assert recency.to_dict() == {1: 13.0, 2: 9.0, 3: 12.0}, "h = 1 keeps its unweighted row; the others take recency"


def test_the_stopping_rule_says_when_one_season_decides():
    r = rule({2024: {1: 9.0}, 2025: {1: 13.0, 2: 12.0}})
    assert "Only one target year (2025) can compare these, so one season decides." in r["message"]
    r = rule({2024: {1: 12.0, 2: 11.0}, 2025: {1: 13.0, 2: 12.0}})
    assert "one season decides" not in r["message"]


def test_no_older_season_is_named_before_csb_starts():
    r = rule({2025: {1: 13.0, 2: 12.0}}, oldest=2018)
    assert "stage 2017" not in r["message"] and "2018" in r["message"]
    assert "stage 2022" in rule({2025: {1: 13.0, 2: 12.0}}, oldest=2023)["message"]


def test_the_in_season_variant_uses_the_weighting_chosen_for_the_full_forecast():
    rows = []
    for variant, none, rec in (("full", 10.0, 9.0), ("through_july", 5.0, 8.0)):  # July alone would pick no weights
        for w, r in (("none", none), ("recency", rec)):
            rows.append({"variant": variant, "model": "hgb", "weighting": w, "target": 2025, "h": 2, "rmse": r})
    c = NS["counted"](pd.DataFrame(rows))
    assert set(c["weighting"]) == {"recency"} and set(c["variant"]) == {"full", "through_july"}


def test_with_no_skill_the_champion_is_ridge_and_says_so():
    rows = []
    for m, r in (("history_mean", 10.0), ("persistence", 8.0), ("county_mean", 7.0), ("ridge", 7.5), ("hgb", 7.2), ("hgb_quantile", 7.4)):
        rows.append({"variant": "full", "model": m, "weighting": "none", "target": 2025, "h": 1, "rmse": r})
    c = NS["pick_champion"](pd.DataFrame(rows), 1)
    assert not c["has_skill"] and c["model"] == "ridge" and c["lowest"] == "hgb" and c["rmse"] == 7.5
    rows[4]["rmse"] = 6.0
    c = NS["pick_champion"](pd.DataFrame(rows), 1)
    assert c["has_skill"] and c["model"] == "hgb"


def test_the_delivered_interval_is_scored_as_clamped_by_the_point_forecast():
    pred = pd.DataFrame({"ridge": [100.0, 100.0], "hgb": [0.0, 0.0], "hgb_p10": [105.0, 90.0], "hgb_p50": [0.0, 0.0], "hgb_p90": [110.0, 95.0]})
    band = NS["interval_frame"](pred, "ridge")
    stats = NS["interval_stats"](band.assign(yield_bu_ac=[100.0, 120.0]))
    assert list(band["p10"]) == [100.0, 90.0] and list(band["p90"]) == [110.0, 100.0]
    assert stats["coverage"] == 0.5 and stats["width"] == pytest.approx((10 + 10) / 2)


# ---------------------------------------------------------------- the same data gives the same fit


NB09 = FORECAST_NB.with_name("09_train_yield_model.ipynb")


def _tied_rows(seasons=range(2022, 2027)):
    """Counties 2k and 2k+1 share a grid cell: the same feature values in every season."""
    r = synthetic(seasons=seasons)
    for _, g in r.groupby("season"):
        idx = g.index.to_numpy()
        for k in range(0, len(idx) - 1, 2):
            for f in FEATURES:
                r.loc[idx[k + 1], f] = r.loc[idx[k], f]
    return r


def _rebuilt(rows, seed, decimals=None):
    """The county features as another Spark run would sum them: each value moved by about 1e-13."""
    out, rng = rows.copy(), np.random.default_rng(seed)
    for f in FEATURES:
        out[f] = out[f] + rng.normal(0, 1e-13, len(out))
        if decimals is not None:
            out[f] = out[f].round(decimals)
    return out


def _forecast(rows, history=(2024, 2025), target=2026):
    labelled = rows[rows["season"] <= max(history)]
    return NS["fit_window"](labelled, list(history), target, FEATURES, HGB, alphas=ALPHAS).predict(rows)


def test_a_later_unlabelled_season_changes_no_prediction():
    """A model trained on 2024-2025 predicts every row the same whether or not an unlabelled 2026 is in the frame."""
    full = synthetic(seasons=range(2022, 2027))
    unlabelled = full.assign(**{"yield_bu_ac": np.where(full["season"] == 2026, np.nan, full["yield_bu_ac"])})
    without = full[full["season"] <= 2025]
    a = _forecast(unlabelled).iloc[: len(without)]
    b = _forecast(without)
    gap = np.abs(a.to_numpy() - b.to_numpy()).max()
    assert gap < 1e-9, f"an unlabelled later season moved a prediction by {gap:.3g}"  # not bit-equal: BLAS rounds by frame size


def test_float_noise_on_tied_county_features_moves_a_fit_and_rounding_removes_it():
    """Two Spark runs sum the same fields in another order: ties between counties on one cell move by 1e-13, and a tree splits on that."""
    rows = _tied_rows()
    raw = np.abs(_forecast(_rebuilt(rows, 1)).to_numpy() - _forecast(_rebuilt(rows, 2)).to_numpy()).max()
    rounded = np.abs(_forecast(_rebuilt(rows, 1, 6)).to_numpy() - _forecast(_rebuilt(rows, 2, 6)).to_numpy()).max()
    assert raw > 1.0, f"the noise should move a fit, it moved {raw:.3g}"
    assert rounded == 0.0, f"rounded features should fit identically, the gap is {rounded:.3g}"


def test_nb09_rounds_every_county_feature_it_writes():
    nb = json.loads(NB09.read_text())
    code = "\n".join("".join(c["source"]) for c in nb["cells"] if c["cell_type"] == "code")
    assert "FEATURE_DECIMALS = 6" in code
    weighted_mean = "sum(CASE WHEN x.{n} IS NOT NULL THEN f.area_m2 * x.{n} END) / sum(CASE WHEN x.{n} IS NOT NULL THEN f.area_m2 END)"
    assert f"round({weighted_mean}, {{FEATURE_DECIMALS}}) AS {{n}}" in code
