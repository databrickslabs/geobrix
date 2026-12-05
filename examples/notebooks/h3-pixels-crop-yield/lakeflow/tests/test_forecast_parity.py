"""`_forecast` pinned to `forecast_nb`, and the train, score and tiles tasks' own rules.

Each ported function is compared with the notebook's own cell (run through `tests/_nb.py`) on the synthetic panels of
`examples/tests/test_h3px_forecast.py`; frames are compared with `pandas.testing.assert_frame_equal`. The registry is a fake: no
workspace and no MLflow tracking server is called.
"""
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from pandas.testing import assert_frame_equal

pytest.importorskip("sklearn")

from tests._nb import cell_namespace  # noqa: E402

TRANSFORMATIONS = Path(__file__).resolve().parents[1] / "transformations"
if str(TRANSFORMATIONS) not in sys.path:
    sys.path.insert(0, str(TRANSFORMATIONS))

import _champion as Ch  # noqa: E402
import _config as C  # noqa: E402
import _forecast as Fc  # noqa: E402
import test_h3px_forecast as FX  # noqa: E402  (the series' own synthetic panels)
from score import score as S  # noqa: E402
from tiles import tiles as Ti  # noqa: E402
from train import train as T  # noqa: E402

NB = "forecast_nb.ipynb"
FEATURES, HGB, ALPHAS = FX.FEATURES, FX.HGB, FX.ALPHAS
# The synthetic panels' features, in the shape of `_features.FEATURES` (dataset, attribute, months, reduction).
SPEC = {"ndvi_aug": ("hls", "a", (8,), "avg"), "precip_mm": ("stage4", "b", (7,), "avg"), "tmax_k": ("gridmet_heat", "c", (7, 8), "avg")}


@pytest.fixture(scope="module")
def nb():
    """The notebook's helpers: every code cell of forecast_nb run, in order, into one namespace."""
    ns = {}
    for i in (1, 3, 5, 7, 9, 11, 13, 15, 17, 19, 21):
        ns = cell_namespace(NB, i, ns)
    return ns


@pytest.fixture(scope="module")
def rows():
    return FX.synthetic()


@pytest.fixture(scope="module")
def skill(rows, nb):
    use = rows[rows["season"].isin([2022, 2023, 2024, 2025])]
    return Fc.skill_rows(use, Fc.walk_forward_splits(sorted(use["season"].unique())), FEATURES, HGB, alphas=ALPHAS)


def test_the_module_keeps_the_notebook_function_names(nb):
    ported = ["walk_forward_splits", "recency_weights", "features_through", "design_columns", "history_reference", "training_design",
              "target_design", "baseline_predictions", "fit_ridge", "fit_hgb", "fit_window", "interval_frame", "model_inputs", "scores",
              "skill_rows", "learning_curve", "stopping_rule", "pick_champion", "history_lengths", "history_scores", "interval_stats",
              "counted"]
    import inspect

    for name in ported:
        mine, theirs = inspect.signature(getattr(Fc, name)), inspect.signature(nb[name])  # an array default has no ==, so compare as text
        assert str(mine) == str(theirs), name
    for const in ("LABEL", "HALF_LIFE_YEARS", "MIN_GAIN_BU", "YEAR_MIN_SEASONS", "POINT_MODELS", "BASELINES", "POINT_COLUMN", "HGB_PARAMS", "FIRST_SEASON"):
        assert getattr(Fc, const) == nb[const], const
    assert np.array_equal(Fc.RIDGE_ALPHAS, nb["RIDGE_ALPHAS"])


def test_the_module_imports_no_scikit_learn_or_mlflow_at_the_top():
    """The pipeline loads every file under transformations/, and its environment need not hold either package."""
    import ast

    tree = ast.parse((TRANSFORMATIONS / "_forecast.py").read_text())
    top = {a.name.split(".")[0] for n in tree.body if isinstance(n, ast.Import) for a in n.names}
    top |= {n.module.split(".")[0] for n in tree.body if isinstance(n, ast.ImportFrom)}
    assert not top & {"sklearn", "mlflow"}, top


# ---- splits, weights, designs, baselines -----------------------------------------------------------------------------------

def test_splits_weights_and_features_through(nb):
    for seasons, max_h in (([2023, 2024, 2025], None), (range(2018, 2026), 3), ([2021, 2023, 2024], None)):
        assert Fc.walk_forward_splits(seasons, max_h) == nb["walk_forward_splits"](seasons, max_h)
    assert np.array_equal(Fc.recency_weights([2025, 2022, 2019], 2026), nb["recency_weights"]([2025, 2022, 2019], 2026))
    assert Fc.features_through(SPEC, 7) == nb["features_through"](SPEC, 7) == ["precip_mm"]


def test_designs_and_baselines(nb, rows):
    hist = rows[rows["season"].isin([2021, 2022, 2023])]
    assert Fc.design_columns(FEATURES) == nb["design_columns"](FEATURES)
    assert_frame_equal(Fc.training_design(hist, FEATURES), nb["training_design"](hist, FEATURES))
    assert_frame_equal(Fc.history_reference(hist, FEATURES), nb["history_reference"](hist, FEATURES))
    ref = Fc.history_reference(hist, FEATURES)
    ahead = rows[rows["season"] == 2024]
    for with_year in (True, False):
        assert_frame_equal(Fc.target_design(ahead, ref, FEATURES, with_year), nb["target_design"](ahead, ref, FEATURES, with_year))
    assert_frame_equal(Fc.baseline_predictions(hist, ahead, 2024), nb["baseline_predictions"](hist, ahead, 2024))


def test_scores_and_interval_helpers(nb, rows):
    y, p = rows["yield_bu_ac"].to_numpy()[:30], rows["yield_bu_ac"].to_numpy()[30:60]
    assert Fc.scores(y, p) == nb["scores"](y, p)
    pred = pd.DataFrame({"ridge": [100.0, 100.0], "hgb": [100.0, 100.0], "hgb_p10": [90.0, 105.0], "hgb_p50": [99.0, 99.0], "hgb_p90": [110.0, 98.0]})
    for point in Fc.POINT_MODELS:
        assert_frame_equal(Fc.interval_frame(pred, point), nb["interval_frame"](pred, point))
    assert_frame_equal(Fc.model_inputs(rows, FEATURES), nb["model_inputs"](rows, FEATURES))
    bt = pd.DataFrame({"yield_bu_ac": [1.0, 2.0, 3.0], "p10": [0.0, 2.5, 2.0], "p90": [2.0, 3.0, 4.0]})
    assert Fc.interval_stats(bt) == nb["interval_stats"](bt)


# ---- the fits ---------------------------------------------------------------------------------------------------------------

def test_fit_ridge_and_fit_hgb_match(nb, rows):
    hist = rows[rows["season"].isin([2021, 2022, 2023])].reset_index(drop=True)
    x, y = nb["training_design"](hist, FEATURES), hist["yield_bu_ac"].to_numpy()
    w = nb["recency_weights"](hist["season"], 2024)
    mine, alpha = Fc.fit_ridge(x, y, w, hist["ag_district"].to_numpy(), ALPHAS)
    theirs, alpha_nb = nb["fit_ridge"](x, y, w, hist["ag_district"].to_numpy(), ALPHAS)
    assert alpha == alpha_nb and np.allclose(mine.predict(x), theirs.predict(x))
    for q in (None, 0.1):
        assert np.allclose(Fc.fit_hgb(x, y, w, HGB, q).predict(x), nb["fit_hgb"](x, y, w, HGB, q).predict(x))


@pytest.mark.parametrize("seasons,target,recency", [([2022], 2023, False), ([2021, 2022], 2023, True), ([2020, 2021, 2022], 2023, False)])
def test_fit_window_predicts_what_the_notebooks_window_predicts(nb, rows, seasons, target, recency):
    test = rows[rows["season"] == target].reset_index(drop=True)
    mine = Fc.fit_window(rows, seasons, target, FEATURES, HGB, recency=recency, alphas=ALPHAS)
    theirs = nb["fit_window"](rows, seasons, target, FEATURES, HGB, recency=recency, alphas=ALPHAS)
    assert mine.alpha == theirs.alpha
    assert_frame_equal(mine.predict(test), theirs.predict(test))
    assert_frame_equal(mine.design(test), theirs.design(test))
    core, core_nb = Fc.IntervalForecaster(mine, "hgb"), nb["IntervalForecaster"](theirs, "hgb")
    inputs = Fc.model_inputs(test, FEATURES)
    assert_frame_equal(core.predict_frame(inputs), core_nb.predict_frame(inputs))


# ---- the skill table and what is chosen from it ------------------------------------------------------------------------------

def test_skill_rows_and_the_choices_made_from_them(nb, rows, skill):
    use = rows[rows["season"].isin([2022, 2023, 2024, 2025])]
    theirs = nb["skill_rows"](use, nb["walk_forward_splits"](sorted(use["season"].unique())), FEATURES, HGB, alphas=ALPHAS)
    assert_frame_equal(skill, theirs)
    assert_frame_equal(Fc.counted(skill), nb["counted"](skill))
    for model in ("hgb", "ridge"):
        assert_frame_equal(Fc.learning_curve(skill, model), nb["learning_curve"](skill, model))
    curve = Fc.learning_curve(skill, "hgb")
    for oldest in (None, 2022):
        assert Fc.stopping_rule(curve, oldest=oldest) == nb["stopping_rule"](curve, oldest=oldest)
    for h in (1, 2, 3):
        assert Fc.pick_champion(skill, h) == nb["pick_champion"](skill, h)
    assert Fc.history_lengths([2022, 2023, 2024, 2025], 2025) == nb["history_lengths"]([2022, 2023, 2024, 2025], 2025) == [1, 2, 3, 4]
    assert Fc.history_lengths([2022, 2024, 2025], 2025) == [1, 2]
    for weighting in (None, "recency"):
        assert_frame_equal(Fc.history_scores(skill, "hgb", [1, 2, 3], weighting=weighting), nb["history_scores"](skill, "hgb", [1, 2, 3], weighting=weighting))


def curve_of(d):
    c = pd.DataFrame(d).T
    c.columns.name = "h"
    return c


def test_a_gain_of_1_81_then_0_25_stops_at_two_seasons(nb):
    curve = curve_of({2025: {1: 14.0, 2: 14.0 - 1.81, 3: 14.0 - 1.81 - 0.25}})
    got = Fc.stopping_rule(curve, min_gain=0.5)
    assert got["h"] == 2 and [s["clear"] for s in got["steps"]] == [True, False]
    assert got["steps"][0]["gain"] == pytest.approx(1.81) and got["steps"][1]["gain"] == pytest.approx(0.25)
    assert got == nb["stopping_rule"](curve, min_gain=0.5)


# ---- a season no NASS yield covers is forecast, never a target ----------------------------------------------------------------

def test_a_final_season_with_no_label_is_never_a_target_and_is_the_forecast_row(nb):
    panel = FX.synthetic(seasons=range(2021, 2027), n_counties=40)
    panel.loc[panel["season"] == 2026, "yield_bu_ac"] = np.nan
    labelled = T.labelled_seasons(panel)
    assert labelled == [2021, 2022, 2023, 2024, 2025]
    assert 2026 not in {s["target"] for s in Fc.walk_forward_splits(labelled)}
    train = panel[panel["yield_bu_ac"].notna()]
    skill = Fc.skill_rows(train, Fc.walk_forward_splits(labelled, max_h=2), FEATURES, HGB, alphas=ALPHAS)
    assert 2026 not in set(skill["target"]) and not skill.empty
    ahead = panel[panel["season"] == 2026].reset_index(drop=True)
    window = Fc.fit_window(train, [2024, 2025], 2026, FEATURES, HGB, alphas=ALPHAS)
    design = window.design(ahead)
    assert len(design) == 40 and design["county_mean_yield"].notna().all(), "the unlabelled season is the forecast row of target_design"
    assert_frame_equal(design, nb["target_design"](ahead, window.ref, FEATURES, len(window.seasons) >= 3))
    assert window.predict(ahead).shape == (40, 5)


def analysis(panel, seasons, **kw):
    cf = panel.drop(columns=["ag_district", "yield_bu_ac"]).assign(n_fields=10, n_scored=10, area_km2=100.0)
    labels = panel[panel["yield_bu_ac"].notna()][["county_fips", "season", "yield_bu_ac", "ag_district"]].rename(columns={"season": "year"})
    labels = labels.assign(ag_district_name="d")
    return T.analyse(cf, labels, seasons=seasons, min_gain=0.5, features=SPEC, hgb_params=HGB, alphas=ALPHAS, min_labelled=30, expected={}, ranges={}, **kw)


def test_train_analyses_only_the_listed_seasons_and_forecasts_the_unlabelled_one():
    panel = FX.synthetic(seasons=range(2019, 2027), n_counties=40)
    panel.loc[panel["season"] == 2026, "yield_bu_ac"] = np.nan
    an = analysis(panel, [2023, 2024, 2025, 2026])  # 2019-2022 are built, but not listed
    assert set(an.skill["target"]) == {2024, 2025} and set(an.skill["variant"]) == {"full", "through_july"}
    assert an.labelled == [2023, 2024, 2025]
    assert an.final_seasons[-1] == 2025 and 2026 not in an.final_seasons
    assert set(an.all_inputs["year"]) == {2023, 2024, 2025, 2026}, "the registered model scores every county-season, the forecast one included"
    assert list(an.in_memory.columns) == ["p10", "p50", "p90"] and np.isfinite(an.in_memory.to_numpy()).all()
    assert an.this_run["h"] == str(an.h) and json.loads(an.this_run["seasons"]) == an.final_seasons


def test_train_stops_at_the_champions_history_with_the_stop_rule():
    panel = FX.synthetic(seasons=range(2021, 2026), n_counties=40)
    an = analysis(panel, [2021, 2022, 2023, 2024, 2025])
    rule = Fc.stopping_rule(Fc.learning_curve(an.skill_full, an.rule_model), min_gain=0.5, oldest=2021)
    assert an.h == rule["h"] and an.decision == rule


# ---- not enough to train ------------------------------------------------------------------------------------------------------

def test_the_skip_rule():
    assert T.shortfall({2024: 87, 2025: 87}) is None
    for counts in ({}, {2025: 87}, {2024: 3, 2025: 3}, {2023: 87, 2025: 87}):
        msg = T.shortfall(counts)
        assert msg.startswith("... not enough counties/seasons to train: ") and msg.endswith("training skipped"), counts
        assert "\n" not in msg
    assert "3 labelled counties" in T.shortfall({2024: 3, 2025: 3}) and "[2024, 2025]" in T.shortfall({2024: 3, 2025: 3})


def test_two_counties_do_not_train(capsys):
    panel = FX.synthetic(seasons=range(2022, 2027), n_counties=2)
    with pytest.raises(T.NotEnoughToTrain) as err:
        analysis(panel, [2022, 2023, 2024, 2025, 2026])
    assert "not enough counties/seasons to train" in str(err.value)


def test_a_full_run_with_a_feature_missing_everywhere_says_to_set_the_earthdata_secret():
    panel = FX.synthetic(seasons=range(2022, 2026), n_counties=40).assign(ndvi_aug=np.nan)
    with pytest.raises(RuntimeError) as err:
        analysis(panel, [2022, 2023, 2024, 2025], full_aoi=True)
    msg = str(err.value)
    assert "ndvi_aug" in msg and "Fix:" in msg and "earthdata_secret" in msg and "demo target" in msg
    with pytest.raises(AssertionError, match="more than 20%"):  # a run that is not a full one keeps the share check
        analysis(panel, [2022, 2023, 2024, 2025])


class NoSpark:
    """A Spark stand-in that fails on any use: a skipped task must not read or write a table."""

    def __getattr__(self, name):
        raise AssertionError(f"spark.{name} used")


def inputs(n_counties, seasons, labelled):
    panel = FX.synthetic(seasons=seasons, n_counties=n_counties)
    cf = panel.drop(columns=["ag_district", "yield_bu_ac"]).assign(n_fields=1, n_scored=1, area_km2=1.0)
    lab = panel[panel["season"].isin(labelled)]
    labels = lab[["county_fips", "season", "yield_bu_ac", "ag_district"]].rename(columns={"season": "year"}).assign(ag_district_name="d")
    return cf, labels


def run_with(monkeypatch, cf, labels, *argv):
    monkeypatch.setattr(T, "read_inputs", lambda spark, c: (cf, labels))
    return T.run_train(NoSpark(), C.cfg_from_args(T.parse_args(list(argv))))


def test_the_demo_skips_with_one_line_and_exits_zero(monkeypatch, capsys):
    cf, labels = inputs(2, range(2022, 2027), [2024, 2025])
    assert run_with(monkeypatch, cf, labels, "--full-aoi", "false") == 0
    out = capsys.readouterr().out
    assert out.count("not enough counties/seasons to train") == 1 and "training skipped" in out


def test_a_full_run_with_too_few_counties_fails_with_the_numbers_and_a_fix(monkeypatch):
    cf, labels = inputs(2, range(2022, 2027), [2024, 2025])
    with pytest.raises(RuntimeError) as err:
        run_with(monkeypatch, cf, labels)
    msg = str(err.value)
    assert "not enough counties/seasons to train" in msg and "2 labelled counties" in msg and "[2024, 2025]" in msg and "Fix:" in msg


def test_a_full_run_of_one_labelled_season_is_a_deliberate_skip(monkeypatch, capsys):
    cf, labels = inputs(60, [2025], [2025])
    assert run_with(monkeypatch, cf, labels, "--seasons", "2025") == 0
    out = capsys.readouterr().out
    assert out.count("not enough counties/seasons to train") == 1 and "training skipped" in out


def test_a_full_run_with_no_county_features_fails(monkeypatch):
    cf, labels = inputs(60, [2025], [2025])
    with pytest.raises(RuntimeError, match="no county features"):
        run_with(monkeypatch, cf.iloc[0:0], labels.iloc[0:0])


# ---- the champion: keep a matching one, register the rest ----------------------------------------------------------------------

class FakeVersion:
    def __init__(self, version, tags):
        self.version, self.tags = version, tags


class ModelGone(Exception):
    """A registry error for a model that is not there, with wording no code should rely on."""

    def get_http_status_code(self):
        return 404


class CodeGone(Exception):
    error_code = "RESOURCE_DOES_NOT_EXIST"


class FakeAlias:
    def __init__(self, alias, version):
        self.alias, self.version = alias, version


class FakeRegisteredModel:
    def __init__(self, aliases):
        self.aliases = aliases


class FakeClient:
    """The registry calls the tasks make. `champion` is a FakeVersion; `aliases` is "dict" or "list", the two shapes MLflow can give."""

    def __init__(self, champion=None, error=None, model_exists=False, aliases="dict"):
        self.champion, self.error, self.model_exists, self.shape, self.calls = champion, error, model_exists, aliases, []

    def get_registered_model(self, name):
        if self.error:
            raise self.error
        if self.champion is None and not self.model_exists:
            raise ModelGone(f"something odd happened to {name}")
        if self.champion is None:
            return FakeRegisteredModel({} if self.shape == "dict" else [FakeAlias("challenger", "9")])
        version = str(self.champion.version)
        return FakeRegisteredModel({"champion": version} if self.shape == "dict" else [FakeAlias("challenger", "9"), FakeAlias("champion", version)])

    def get_model_version(self, name, version):
        assert str(version) == str(self.champion.version)
        return self.champion

    def set_model_version_tag(self, name, version, key, value):
        self.calls.append(("tag", version, key, value))

    def set_registered_model_alias(self, name, alias, version):
        self.calls.append(("alias", alias, version))


THIS_RUN = {"model": "ridge", "features": '["a"]', "seasons": "[2024, 2025]", "h": "2", "weighting": "none", "n_counties": "174",
            "forecast_rmse": "10.123", "forecast_skill": '{"2025": [10.1, 11.2]}'}


def test_a_champion_with_equal_tags_matches_and_a_changed_tag_does_not():
    assert Ch.matches_champion(dict(THIS_RUN, run_id="x", skill="yes"), THIS_RUN)
    assert not Ch.matches_champion(dict(THIS_RUN, forecast_rmse="10.124"), THIS_RUN)
    assert not Ch.matches_champion({k: v for k, v in THIS_RUN.items() if k != "h"}, THIS_RUN)


def test_a_missing_model_is_no_champion_whatever_the_error_says():
    assert Ch.get_champion(FakeClient(), "c.s.m") is None  # an HTTP 404 with odd wording
    assert Ch.get_champion(FakeClient(error=CodeGone("anything")), "c.s.m") is None  # the error code alone


def test_a_model_with_no_champion_alias_is_no_champion():
    assert Ch.get_champion(FakeClient(model_exists=True), "c.s.m") is None
    assert Ch.get_champion(FakeClient(model_exists=True, aliases="list"), "c.s.m") is None


@pytest.mark.parametrize("shape", ["dict", "list"])
def test_the_champion_alias_gives_its_version_in_either_shape(shape):
    got = FakeVersion(3, {})
    assert Ch.get_champion(FakeClient(champion=got, aliases=shape), "c.s.m") is got


def test_any_other_registry_error_is_raised():
    with pytest.raises(PermissionError):
        Ch.get_champion(FakeClient(error=PermissionError("denied")), "c.s.m")


def ensure(client, retrain=False):
    registered = []

    def register():
        registered.append(1)
        return "7", "run-abc"

    version = T.ensure_champion(client, "c.s.m", dict(THIS_RUN), retrain, register, {"skill": "yes"})
    return version, registered


def test_a_matching_champion_is_kept_and_nothing_is_registered():
    client = FakeClient(champion=FakeVersion(3, dict(THIS_RUN)))
    version, registered = ensure(client)
    assert version == "3" and not registered and client.calls == []


def test_retrain_registers_a_new_version_even_where_one_matches():
    client = FakeClient(champion=FakeVersion(3, dict(THIS_RUN)))
    version, registered = ensure(client, retrain=True)
    assert version == "7" and registered


def test_a_new_version_gets_its_tags_before_the_alias():
    version, registered = ensure(FakeClient(champion=FakeVersion(3, dict(THIS_RUN, h="1"))))
    assert version == "7" and registered
    client = FakeClient()
    ensure(client)
    kinds = [c[0] for c in client.calls]
    assert kinds[-1] == "alias" and set(kinds[:-1]) == {"tag"} and ("alias", "champion", "7") == client.calls[-1]
    assert ("tag", "7", "run_id", "run-abc") in client.calls and ("tag", "7", "skill", "yes") in client.calls


def test_the_reload_check():
    inm = pd.DataFrame({"p10": [1.0, 2.0], "p50": [2.0, 3.0], "p90": [3.0, 4.0]})
    cols = ["county_fips", "year", "a"]
    tags = {"features": '["a"]', "skill": "yes"}
    T.check_reload(inm.copy(), inm, 2, cols, ["a"], tags, True)
    with pytest.raises(AssertionError, match="reloaded model differs"):
        T.check_reload(inm + 1.0, inm, 2, cols, ["a"], tags, True)
    with pytest.raises(AssertionError, match="signature"):
        T.check_reload(inm.copy(), inm, 2, ["year"], ["a"], tags, True)
    with pytest.raises(AssertionError):
        T.check_reload(inm.copy(), inm, 2, cols, ["a"], dict(tags, skill="none"), True)


# ---- score ----------------------------------------------------------------------------------------------------------------------

def test_score_with_no_champion_prints_a_skip_line_and_exits_zero(capsys):
    assert S.run_score(NoSpark(), C.cfg_from_args(S.parse_args([])), client=FakeClient()) == 0
    out = capsys.readouterr().out
    assert out.count("\n") == 1 and "no @champion" in out and "scoring skipped" in out


def test_the_forecast_has_one_row_per_county_and_history_length(rows):
    panel = FX.synthetic(seasons=range(2022, 2027), n_counties=40)
    panel.loc[panel["season"] == 2026, "yield_bu_ac"] = np.nan
    panel["area_km2"] = 100.0
    fc = S.forecast_frame(panel, [2026], [1, 2, 3], 2025, ["ndvi_aug", "precip_mm", "tmax_k"], "hgb", False, 0.2, HGB, ALPHAS)
    assert len(fc) == 40 * 3 and set(fc["h"]) == {1, 2, 3} and set(fc["season"]) == {2026}
    assert fc[["p10", "p50", "p90"]].notna().all().all() and (fc["p10"] <= fc["p50"]).all() and (fc["p50"] <= fc["p90"]).all()
    assert set(fc["features_used"]) == {3}
    one = Fc.fit_window(panel, range(2025, 2026), 2026, ["ndvi_aug", "precip_mm", "tmax_k"], HGB, alphas=ALPHAS)
    ahead = panel[panel["season"] == 2026].reset_index(drop=True)
    assert np.allclose(fc[fc["h"] == 1]["p50"].to_numpy(), Fc.interval_frame(one.predict(ahead), "hgb")["p50"].to_numpy())


class BandModel:
    """A registered-model stand-in: p10/p50/p90 = the NDVI feature scaled, with an optional shift of p50."""

    def __init__(self, p50_shift=0.0):
        self.p50_shift, self.seen = p50_shift, None

    def predict(self, x):
        self.seen = x
        base = 200.0 + 10.0 * x["ndvi_aug"].fillna(0.0).to_numpy()
        return pd.DataFrame({"p10": base - 20.0, "p50": base + self.p50_shift, "p90": base + 20.0})


def _fields():
    return pd.DataFrame({
        "county_fips": ["19001", "19001", "19003", "19003"],
        "season": [2025, 2025, 2026, 2024],
        "ndvi_aug": [0.8, np.nan, 0.6, 0.7],
        "precip_mm": [1.0, np.nan, 2.0, 3.0],
    })


def test_score_fields_scores_listed_seasons_with_any_feature_and_leaves_the_rest_empty():
    model = BandModel()
    band, scorable = S.score_fields(model, _fields(), ["ndvi_aug", "precip_mm"], [2025, 2026])
    # Row 1 has no feature; row 3 is a season that is not scored.
    assert scorable.tolist() == [True, False, True, False]
    assert np.isnan(band[~scorable]).all() and np.allclose(band[0], [188.0, 208.0, 228.0])
    assert model.seen["year"].tolist() == [2025, 2026] and list(model.seen.columns) == ["county_fips", "year", "ndvi_aug", "precip_mm"]


def test_score_fields_refuses_an_implausible_or_disordered_band():
    with pytest.raises(AssertionError, match="outside 50 to 350"):
        S.score_fields(BandModel(p50_shift=500.0), _fields(), ["ndvi_aug", "precip_mm"], [2025, 2026])
    with pytest.raises(AssertionError, match="out of order"):
        S.score_fields(BandModel(p50_shift=30.0), _fields(), ["ndvi_aug", "precip_mm"], [2025, 2026])


def test_a_feature_missing_for_the_forecast_season_is_left_out_of_its_fits(capsys):
    panel = FX.synthetic(seasons=range(2022, 2027), n_counties=40)
    panel.loc[panel["season"] == 2026, "yield_bu_ac"] = np.nan
    panel.loc[panel["season"] == 2026, "tmax_k"] = np.nan
    panel["area_km2"] = 100.0
    fc = S.forecast_frame(panel, [2026], [1, 2], 2025, ["ndvi_aug", "precip_mm", "tmax_k"], "ridge", False, 0.2, HGB, ALPHAS)
    assert set(fc["features_used"]) == {2} and "tmax_k" in capsys.readouterr().out


# ---- tiles ----------------------------------------------------------------------------------------------------------------------

def test_the_archive_path_is_the_notebooks_under_the_bundle_volume():
    c = C.cfg_from_args(Ti.parse_args(["--catalog", "cat", "--schema", "sch", "--volume", "vol", "--raw-dir", "/Volumes/x/y/z/shared"]))
    assert Ti.archive_path(c, "4", "0123456789abcdef", 2025) == "/Volumes/cat/sch/vol/h3-pixels-crop-yield/tiles/field_yield_pred_v4_01234567_2025.pmtiles"


def test_only_this_notebooks_older_archives_are_removed():
    names = ["field_yield_pred_v3_deadbeef_2025.pmtiles", "field_yield_pred_v4_01234567_2025.pmtiles", "field_yield_pred_v2_2024.pmtiles",
             "pop_density.pmtiles", "field_scores_v1.pmtiles", "field_yield_pred_v3_deadbeef_2025.pmtiles.tmp"]
    assert Ti.older_archives(names, "field_yield_pred_v4_01234567_2025.pmtiles") == ["field_yield_pred_v2_2024.pmtiles", "field_yield_pred_v3_deadbeef_2025.pmtiles"]


class NoTables:
    class catalog:
        @staticmethod
        def tableExists(name):
            return False

    def __getattr__(self, name):
        raise AssertionError(f"spark.{name} used")


def test_tiles_without_predictions_skips_with_one_line_and_exits_zero(capsys):
    assert Ti.run_tiles(NoTables(), C.cfg_from_args(Ti.parse_args([])), client=FakeClient()) == 0
    out = capsys.readouterr().out
    assert out.count("\n") == 1 and "no field predictions" in out and "tiles skipped" in out


class FakeRows:
    def __init__(self, rows):
        self.rows = rows

    def collect(self):
        return self.rows


class TilesSpark:
    """Just enough Spark for run_tiles up to the archive: the prediction table holds season 2025 and the model version `scored`."""

    class catalog:
        @staticmethod
        def tableExists(name):
            return True

    def __init__(self, scored):
        self.scored, self.queries = scored, []

    def sql(self, q):
        self.queries.append(q)
        if "SELECT DISTINCT year" in q:
            return FakeRows([{"year": 2025}])
        if "SELECT DISTINCT season" in q:
            return FakeRows([{"season": 2025}])
        if "SELECT DISTINCT model_version" in q:
            return FakeRows([{"model_version": v} for v in self.scored])
        return FakeRows([])


def tiles_client():
    return FakeClient(champion=FakeVersion(4, {"run_id": "0123456789abcdef"}))


def test_tiles_refuses_predictions_made_by_another_model_version(monkeypatch):
    wrote = []
    monkeypatch.setattr(Ti, "write_field_archive", lambda *a, **k: wrote.append(a))
    with pytest.raises(AssertionError, match="run score first"):
        Ti.run_tiles(TilesSpark(["3"]), C.cfg_from_args(Ti.parse_args([])), client=tiles_client())
    with pytest.raises(AssertionError, match="run score first"):
        Ti.run_tiles(TilesSpark(["3", "4"]), C.cfg_from_args(Ti.parse_args([])), client=tiles_client())
    assert not wrote


def test_tiles_writes_where_the_predictions_are_the_champions(monkeypatch):
    wrote = []
    monkeypatch.setattr(Ti, "write_field_archive", lambda spark, df, col, path, *a, **k: wrote.append(path))
    monkeypatch.setattr(Ti.C, "register_gbx", lambda spark, **k: None)
    monkeypatch.setattr(Ti.os, "listdir", lambda p: [])
    assert Ti.run_tiles(TilesSpark(["4"]), C.cfg_from_args(Ti.parse_args([])), client=tiles_client()) == 0
    assert wrote and wrote[0].endswith("field_yield_pred_v4_01234567_2025.pmtiles")


# ---- a mean gain that clears min_gain does not outweigh a target that gets worse -----------------------------------------------

def test_a_clear_mean_gain_stops_when_one_shared_target_gets_worse(nb):
    curve = curve_of({2024: {1: 20.0, 2: 21.0}, 2025: {1: 20.0, 2: 12.0}})
    got = Fc.stopping_rule(curve, min_gain=0.5)
    assert got["steps"][0]["gain"] == pytest.approx(3.5) and got["steps"][0]["per_target"][2024] < 0
    assert got["h"] == 1 and not got["steps"][0]["clear"]
    assert got == nb["stopping_rule"](curve, min_gain=0.5)
