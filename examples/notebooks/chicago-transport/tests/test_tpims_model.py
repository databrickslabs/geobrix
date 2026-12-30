"""The TPIMS availability model: hour-of-week cells, censored LOW readings, the mixed-model fit, bands, the shape prior."""

import math
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd
import pytest

from chicago import tpims_model as tm


def _snap(rows):
    base = dict(
        fetch_ts=None,
        feed="IL",
        state="IL",
        site_id="A",
        capacity=40,
        available=10,
        available_raw="10",
        is_open=True,
        trust_data=True,
        source_ts=None,
        error=None,
    )
    out = []
    for r in rows:
        d = dict(base, **r)
        if d["source_ts"] is None:
            d["source_ts"] = d["fetch_ts"]
        out.append(d)
    return pd.DataFrame(out)


def _sites(rows):
    base = dict(site_id="A", state="IL", lat=41.5, lon=-88.0, capacity=40, ownership="PU", aadt_combination=8000.0)
    return pd.DataFrame([dict(base, **r) for r in rows])


def utc(*a):
    return datetime(*a, tzinfo=timezone.utc)


# ---- prepare ---------------------------------------------------------------------------------------------


def test_prepare_puts_a_two_oclock_central_reading_in_how_2_of_its_weekday():
    # Monday 2026-12-28 08:00 UTC is 02:00 in Chicago (CST, UTC-6); the next day is how = 24 + 2
    snap = _snap([dict(fetch_ts=utc(2026, 12, 28, 8, 0)), dict(fetch_ts=utc(2026, 12, 29, 8, 0))])
    cells = tm.prepare(snap, _sites([dict()]), tz_of_state=None)
    assert sorted(cells["how"]) == [2, 26]
    assert set(cells["hour"]) == {2}


def test_prepare_marks_the_holiday_window_by_local_date():
    snap = _snap(
        [
            dict(fetch_ts=utc(2026, 12, 31, 18, 0)),  # inside
            dict(fetch_ts=utc(2026, 12, 28, 18, 0)),  # before the window
            dict(fetch_ts=utc(2027, 1, 3, 18, 0)),  # after
            dict(fetch_ts=utc(2027, 1, 3, 3, 0)),  # 2027-01-02 21:00 local: still inside
        ]
    )
    cells = tm.prepare(snap, _sites([dict()]), tz_of_state=None).set_index("local_date")["regime"]
    assert cells[pd.Timestamp("2026-12-31").date()] == "holiday"
    assert cells[pd.Timestamp("2026-12-28").date()] == "normal"
    assert cells[pd.Timestamp("2027-01-03").date()] == "normal"
    assert cells[pd.Timestamp("2027-01-02").date()] == "holiday"


def test_prepare_makes_low_a_censored_cell_and_numbers_exact_ones():
    snap = _snap(
        [
            dict(fetch_ts=utc(2026, 12, 28, 18, 0), available=None, available_raw="LOW"),
            dict(fetch_ts=utc(2026, 12, 28, 19, 0), available=20, available_raw="20"),
            dict(fetch_ts=utc(2026, 12, 28, 20, 0), available=8, available_raw="8"),
        ]
    )
    cells = tm.prepare(snap, _sites([dict()]), tz_of_state=None).sort_values("hour")
    low, ok = cells.iloc[0], cells.iloc[1]
    assert bool(low["censored"]) and not bool(ok["censored"])
    # LOW means fewer spaces than the smallest number the site ever shows (8 of 40): occupancy at least 0.8
    assert low["p"] == pytest.approx(1 - 8 / 40)
    assert ok["p"] == pytest.approx(1 - 20 / 40)
    assert low["logit_p"] == pytest.approx(math.log(0.8 / 0.2))


def test_prepare_clips_p_and_drops_unusable_readings():
    snap = _snap(
        [
            dict(fetch_ts=utc(2026, 12, 28, 18, 0), available=0, available_raw="0"),  # full: p clipped to 0.99
            dict(fetch_ts=utc(2026, 12, 28, 19, 0), available=-3, available_raw="-3"),  # over-full
            dict(fetch_ts=utc(2026, 12, 28, 20, 0), available=45, available_raw="45"),  # more than capacity: 0.01
            dict(fetch_ts=utc(2026, 12, 28, 21, 0), available=None, available_raw="Unknown"),  # no number
            dict(fetch_ts=utc(2026, 12, 28, 22, 0), available=5, available_raw="5", is_open=False),  # closed
            dict(fetch_ts=utc(2026, 12, 28, 23, 0), available=5, available_raw="5", error="HTTP 500"),  # feed error
            dict(
                fetch_ts=utc(2026, 12, 29, 1, 0), available=5, available_raw="5", source_ts=utc(2026, 12, 25, 1, 0)
            ),  # a stale clock
        ]
    )
    cells = tm.prepare(snap, _sites([dict()]), tz_of_state=None).sort_values("hour")
    assert len(cells) == 3
    assert cells["p"].min() == pytest.approx(0.01) and cells["p"].max() == pytest.approx(0.99)


def test_prepare_takes_capacity_from_the_sites_when_a_feed_row_has_none():
    snap = _snap([dict(fetch_ts=utc(2026, 12, 28, 18, 0), capacity=0, available=10, available_raw="10")])
    cells = tm.prepare(snap, _sites([dict(capacity=50)]), tz_of_state=None)
    assert cells.iloc[0]["capacity"] == 50 and cells.iloc[0]["p"] == pytest.approx(0.8)
    # no capacity anywhere: the reading cannot give an occupancy
    none = tm.prepare(snap, _sites([dict(capacity=0)]), tz_of_state=None)
    assert len(none) == 0


def test_prepare_covariates_capacity_class_site_type_and_aadt_per_space():
    snap = _snap(
        [
            dict(fetch_ts=utc(2026, 12, 28, 18, 0), site_id="A"),
            dict(fetch_ts=utc(2026, 12, 28, 18, 0), site_id="B", capacity=100),
            dict(fetch_ts=utc(2026, 12, 28, 18, 0), site_id="C", capacity=10),
        ]
    )
    sites = _sites(
        [
            dict(site_id="A", capacity=40, ownership="PU", aadt_combination=8000.0),
            dict(site_id="B", capacity=100, ownership="PR", aadt_combination=20000.0),
            dict(site_id="C", capacity=10, ownership="Indiana Toll Road", aadt_combination=None),
        ]
    )
    cells = tm.prepare(snap, sites, tz_of_state=None).set_index("site_id")
    assert cells.loc["A", "cap_class"] == "21-40" and cells.loc["B", "cap_class"] == "81+"
    assert cells.loc["C", "cap_class"] == "1-20"
    assert (cells.loc["A", "site_type"], cells.loc["B", "site_type"], cells.loc["C", "site_type"]) == (
        "public",
        "private",
        "toll_plaza",
    )
    assert cells.loc["A", "aadt_per_space"] == pytest.approx(200.0)
    assert np.isnan(cells.loc["C", "aadt_per_space"])


def test_default_time_zones_follow_the_state_and_the_county_line():
    assert tm.tz_of_site("IL", 41.5, -88.0) == "America/Chicago"
    assert tm.tz_of_site("MN", 45.0, -93.0) == "America/Chicago"
    assert tm.tz_of_site("IN", 41.55, -87.3) == "America/Chicago"  # Lake County, Indiana
    assert tm.tz_of_site("IN", 39.8, -86.1) == "America/Indiana/Indianapolis"
    assert tm.tz_of_site("KY", 38.2, -85.7) == "America/New_York"
    assert tm.tz_of_site("KY", 36.9, -86.4) == "America/Chicago"


def test_a_dict_of_state_time_zones_overrides_the_default():
    snap = _snap([dict(fetch_ts=utc(2026, 12, 28, 8, 0))])
    cells = tm.prepare(snap, _sites([dict()]), tz_of_state={"IL": "America/New_York"})
    assert cells.iloc[0]["hour"] == 3


# ---- the fit ---------------------------------------------------------------------------------------------

STATES = ["IL", "IN", "KY", "MN"]


def synthetic_cells(n_sites=52, days=7, amp=0.9, phase=2.0, weekend_amp=0.4, seed=1, holiday_shift=0.0):
    """Cells whose logit is a known daily wave plus a weekend change, a capacity effect, site and state effects."""
    rng = np.random.default_rng(seed)
    state_eff = dict(zip(STATES, rng.normal(0, 0.2, 4)))
    rows = []
    for i in range(n_sites):
        st = STATES[i % 4]
        cap = int(rng.choice([15, 30, 60, 120]))
        site_u = rng.normal(0, 0.3)
        for d in range(days):
            for h in range(24):
                dow = d % 7
                wk = dow >= 5
                ang = 2 * math.pi * (h + 0.5 - phase * 3) / 24
                y = (
                    0.2
                    + 0.5 * (cap >= 60)
                    + amp * math.sin(ang)
                    + (weekend_amp * math.cos(ang) if wk else 0.0)
                    + state_eff[st]
                    + site_u
                    + rng.normal(0, 0.25)
                )
                rows.append(
                    dict(
                        site_id=f"S{i}",
                        state=st,
                        feed=st,
                        local_date=(datetime(2027, 3, 1) + timedelta(days=d)).date(),
                        hour=h,
                        dow=dow,
                        how=24 * dow + h,
                        weekend=bool(wk),
                        regime="normal",
                        logit_p=y,
                        p=1 / (1 + math.exp(-y)),
                        censored=False,
                        cut_logit=np.nan,
                        n_obs=3,
                        capacity=cap,
                        cap_class=tm.cap_class_of(cap),
                        site_type="public" if i % 3 else "private",
                        aadt_per_space=float(rng.uniform(50, 400)),
                    )
                )
    return pd.DataFrame(rows)


def test_fit_recovers_a_known_daily_amplitude_within_ten_percent():
    cells = synthetic_cells()
    fit = tm.fit(cells)
    shape = tm.shape_coefficients(fit)
    amp = math.hypot(shape["daily"]["sin1"], shape["daily"]["cos1"])
    assert amp == pytest.approx(0.9, rel=0.10)
    assert shape["weekend_identified"] is True
    # the weekend change is a cosine of 0.4: the weekend cosine term carries it
    w_amp = math.hypot(shape["weekend"]["sin1"], shape["weekend"]["cos1"])
    assert w_amp == pytest.approx(0.4, rel=0.25)
    assert fit["n_sites"] == 52 and fit["converged"] in (True, False)


def test_fit_on_weekdays_only_leaves_the_weekend_terms_out_and_says_so():
    cells = synthetic_cells(days=5)
    fit = tm.fit(cells)
    shape = tm.shape_coefficients(fit)
    assert shape["weekend_identified"] is False and shape["weekend"] is None
    assert set(shape["daily"]) == {"sin1", "cos1", "sin2", "cos2", "sin3", "cos3"}


def test_fit_with_one_regime_has_no_holiday_term_and_with_two_it_does():
    one = tm.fit(synthetic_cells(n_sites=24))
    assert "holiday" not in one["params"]
    cells = synthetic_cells(n_sites=24)
    cells.loc[cells["dow"] < 2, "regime"] = "holiday"
    cells.loc[cells["regime"] == "holiday", "logit_p"] += 0.7
    both = tm.fit(cells)
    assert both["params"]["holiday"] == pytest.approx(0.7, abs=0.15)


def test_censored_cells_are_imputed_not_treated_as_exact():
    cells = synthetic_cells(n_sites=24)
    truth = tm.fit(cells)["params"]["const"]
    # censor every cell above logit 1.0 and report only the cut
    hi = cells["logit_p"] > 1.0
    cens = cells.copy()
    cens.loc[hi, "censored"] = True
    cens.loc[hi, "cut_logit"] = 1.0
    cens.loc[hi, "logit_p"] = 1.0
    naive = tm.fit(cens.assign(censored=False))["params"]["const"]
    fit = tm.fit(cens)
    assert abs(fit["params"]["const"] - truth) < abs(naive - truth)
    assert fit["n_censored"] == int(hi.sum())


def test_a_shape_prior_fixes_the_daily_shape_and_fits_only_the_level():
    cells = synthetic_cells()
    full = tm.fit(cells)
    prior = tm.shape_coefficients(full)
    # a short sample from one site type: a few hours of the day on a few days
    short = cells[(cells["hour"].between(10, 15)) & (cells["dow"] < 3)].copy()
    short["logit_p"] += 0.5  # a different level
    fit = tm.fit(short, shape_prior=prior)
    assert "sin1" not in fit["params"] and fit["shape_prior_used"] is True
    assert tm.shape_coefficients(fit)["daily"]["sin1"] == pytest.approx(prior["daily"]["sin1"])
    # the level moves by about the 0.5 added
    assert fit["params"]["const"] - full["params"]["const"] == pytest.approx(0.5, abs=0.25)
    pred = tm.predict(fit, _pred_sites(["S0"]), n_draws=50, seed=0)
    assert len(pred) == 168


def _pred_sites(ids, cap=60, state="IL", site_type="public", aadt=200.0):
    return pd.DataFrame(
        dict(
            site_id=ids,
            state=state,
            capacity=cap,
            cap_class=tm.cap_class_of(cap),
            site_type=site_type,
            aadt_per_space=aadt,
        )
    )


def test_predict_gives_168_hours_per_site_with_ordered_bands_inside_zero_one():
    fit = tm.fit(synthetic_cells(n_sites=24))
    sites = _pred_sites(["S0", "NEW1", "NEW2"])
    pred = tm.predict(fit, sites, n_draws=100, seed=3)
    assert len(pred) == 3 * 168
    assert set(pred.columns) >= {"site_id", "how", "p_mean", "p_lo", "p_hi", "p90"}
    assert sorted(pred["how"].unique()) == list(range(168))
    assert (pred["p_lo"] <= pred["p_mean"]).all() and (pred["p_mean"] <= pred["p_hi"]).all()
    assert pred["p_lo"].min() >= 0.01 and pred["p_hi"].max() <= 0.99
    assert (pred["p90"] >= pred["p_mean"] - 1e-9).all()
    # a known site's band is narrower than an unseen site's
    w = (pred["p_hi"] - pred["p_lo"]).groupby(pred["site_id"]).mean()
    assert w["S0"] < w["NEW1"]
    # the same seed gives the same draws
    again = tm.predict(fit, sites, n_draws=100, seed=3)
    pd.testing.assert_frame_equal(pred, again)


def test_the_predicted_wave_follows_the_fitted_wave():
    fit = tm.fit(synthetic_cells(amp=1.2, weekend_amp=0.0))
    pred = tm.predict(fit, _pred_sites(["NEWX"]), n_draws=100, seed=0)
    monday = pred[pred["how"] < 24].set_index("how")["p_mean"]
    peak_h = int(monday.idxmax())
    # sin(2*pi*(h + 0.5 - 6)/24) peaks at h = 11.5: the highest hour is 11 or 12
    assert peak_h in (11, 12)


def test_predict_refuses_a_level_the_fit_never_saw_and_says_how_to_fix_it():
    cells = synthetic_cells(n_sites=24)
    fit = tm.fit(cells[cells["cap_class"] != "81+"])
    with pytest.raises(ValueError, match="Fix:") as e:
        tm.predict(fit, _pred_sites(["BIG"], cap=200), n_draws=20, seed=0)
    assert "81+" in str(e.value)
    fit2 = tm.fit(cells[cells["site_type"] != "private"])
    with pytest.raises(ValueError, match="Fix:"):
        tm.predict(fit2, _pred_sites(["T"], site_type="toll_plaza"), n_draws=20, seed=0)


def test_the_private_offset_applies_only_to_private_sites_and_only_when_the_fit_has_no_private_level():
    cells = synthetic_cells(n_sites=30)
    public = cells[cells["site_type"] == "public"]
    fit = tm.fit(public)
    sites = pd.concat([_pred_sites(["PUB"], site_type="public"), _pred_sites(["PRV"], site_type="private")])
    base = tm.predict(fit, sites, n_draws=100, seed=2)
    up = tm.predict(fit, sites, n_draws=100, seed=2, private_offset=1.0)
    m = lambda d, s: d[d["site_id"] == s]["p_mean"].to_numpy()  # noqa: E731
    np.testing.assert_allclose(m(base, "PUB"), m(up, "PUB"))
    # a private site with no private level in the fit is the public site at the baseline, then shifted up
    np.testing.assert_allclose(m(base, "PRV"), m(base, "PUB"), atol=0.15)
    assert (m(up, "PRV") > m(base, "PRV")).all()
    # a fit that has private sites in it takes its own private coefficient: the offset is ignored
    fit_all = tm.fit(cells)
    a = tm.predict(fit_all, sites, n_draws=50, seed=2)
    b = tm.predict(fit_all, sites, n_draws=50, seed=2, private_offset=1.0)
    pd.testing.assert_frame_equal(a, b)


def _support_sites(rows):
    return pd.DataFrame(rows, columns=["site_id", "capacity", "aadt_per_space"])


def test_in_support_is_true_inside_the_sample_range_of_capacity_and_aadt_and_nan_aadt_counts_as_inside():
    cells = synthetic_cells(n_sites=24)
    caps = cells.drop_duplicates("site_id")["capacity"]
    aadt = cells.drop_duplicates("site_id")["aadt_per_space"]
    sites = _support_sites(
        [
            ("in", 60, float(aadt.median())),
            ("cap_hi", int(caps.max()) + 1, float(aadt.median())),
            ("cap_lo", int(caps.min()) - 1, float(aadt.median())),
            ("aadt_hi", 60, float(aadt.max()) * 2),
            ("aadt_lo", 60, float(aadt.min()) / 2),
            ("nan", 60, np.nan),
        ]
    )
    ok = tm.in_support(sites, cells)
    assert dict(zip(sites["site_id"], ok)) == dict(
        {"in": True, "cap_hi": False, "cap_lo": False, "aadt_hi": False, "aadt_lo": False, "nan": True}
    )


def test_a_site_whose_capacity_is_a_class_median_is_not_in_support():
    cells = synthetic_cells(n_sites=24)
    aadt = float(cells.drop_duplicates("site_id")["aadt_per_space"].median())
    sites = _support_sites([("known", 60, aadt), ("guess", 60, aadt)])
    sites["capacity_imputed"] = [False, True]
    assert list(tm.in_support(sites, cells)) == [True, False]


def test_observed_how_lists_the_hours_of_the_week_the_sample_saw():
    cells = synthetic_cells(n_sites=8, days=2)
    seen = tm.observed_how(cells)
    assert seen == sorted(set(cells["how"])) and len(seen) == 48


# ---- leave one state out ----------------------------------------------------------------------------------


def test_loso_returns_one_row_per_state_with_a_coverage_near_the_target():
    cells = synthetic_cells(n_sites=40, days=4)
    out = tm.loso(cells)
    assert sorted(out["state"]) == STATES
    assert set(out.columns) >= {"state", "n_sites", "n_cells", "coverage_80", "mae"}
    assert out["n_cells"].sum() == len(cells)
    # the bands are honest for synthetic data from the same process: not far from 80%
    assert 0.55 <= float(out["coverage_80"].mean()) <= 0.99


def test_loso_leaves_out_a_held_out_site_whose_class_the_other_states_never_had():
    cells = synthetic_cells(n_sites=40, days=4)
    cells = cells[(cells["state"] == "IL") | (cells["cap_class"] != "81+")]  # only Illinois has 81+ sites
    out = tm.loso(cells).set_index("state")
    assert out.loc["IL", "n_sites_left_out"] > 0
    assert (
        out.loc["IL", "n_sites"] + out.loc["IL", "n_sites_left_out"]
        == cells[cells["state"] == "IL"]["site_id"].nunique()
    )
    assert out.loc["IN", "n_sites_left_out"] == 0 and out.loc["IN", "coverage_80"] > 0
    assert out.loc["IL", "left_out_levels"] == "81+" and out.loc["IN", "left_out_levels"] == ""


def test_cap_state_share_thins_a_state_to_its_share_and_keeps_the_rest():
    cells = synthetic_cells(n_sites=40, days=3)
    cells.loc[cells["state"] == "MN", "n_obs"] = 1
    big = pd.concat([cells, cells[cells["state"] == "MN"].assign(site_id=lambda d: d["site_id"] + "x")] * 3)
    capped = tm.cap_state_share(big, "MN", 0.10, seed=0)
    share = (capped["state"] == "MN").mean()
    assert share == pytest.approx(0.10, abs=0.01)
    assert (capped["state"] != "MN").sum() == (big["state"] != "MN").sum()
    # a state already under its share is untouched
    assert len(tm.cap_state_share(cells, "MN", 0.9, seed=0)) == len(cells)


def test_the_low_cut_uses_the_site_minimum_then_the_feed_minimum_then_none():
    snap = _snap(
        [
            dict(fetch_ts=utc(2026, 12, 28, 18, 0), site_id="A", available=7, available_raw="7"),
            dict(fetch_ts=utc(2026, 12, 28, 19, 0), site_id="A", available=20, available_raw="20"),
            dict(fetch_ts=utc(2026, 12, 28, 20, 0), site_id="B", available=15, available_raw="15"),
            dict(fetch_ts=utc(2026, 12, 28, 21, 0), site_id="C", available=None, available_raw="LOW"),
        ]
    )
    cut = tm.low_cut_spaces(snap)
    assert cut["A"] == 7 and cut["B"] == 15
    # C has no number of its own: the smallest positive number its feed shows
    assert cut["C"] == 7
