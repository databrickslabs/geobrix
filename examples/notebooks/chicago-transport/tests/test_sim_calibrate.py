"""Calibrating the cordon hours and the load already at the sites on TPIMS, and checking on sites left out (synthetic data)."""
import numpy as np
import pandas as pd
import pytest

from chicago.sim import calibrate as cal


def test_sites_are_split_in_two_by_the_parity_of_their_id_and_the_split_is_stable():
    ids = np.array([-3, -2, 0, 1, 2, 7, 10**18 + 1])
    fit = cal.is_fit_site(ids)
    assert fit.tolist() == [False, True, True, False, True, False, False]
    assert (cal.is_fit_site(ids) == fit).all()


def test_the_observed_window_maps_the_hours_of_the_week_of_the_tpims_profile_to_hours_of_the_simulated_day():
    occ = pd.DataFrame({"site_id": [5] * 5, "how": [40, 47, 48, 58, 60], "p_mean": [0.2, 0.6, 0.7, 0.3, 0.9], "in_sample": [True] * 4 + [False],
                        "level": ["site"] * 5})
    w = cal.observed_window(occ)
    assert w.set_index("hour")["p_obs"].to_dict() == {16: 0.2, 23: 0.6, 0: 0.7, 10: 0.3}     # the hour outside the window and the other level are dropped


def test_a_held_out_site_is_predicted_as_its_own_agents_plus_the_load_of_its_hour_and_never_over_full():
    ho = pd.DataFrame({"site_id": [9, 9], "hour": [0, 1], "p_agents": [0.3, 0.9]})
    pred = cal.predict_held_out(pd.DataFrame({"site_id": [9, 9], "hour": [0, 1]}), ho, pd.Series({0: 0.5, 1: 0.4}))
    assert pred["p_sim"].tolist() == pytest.approx([0.3 + 0.5, 1.0]) and set(pred.columns) == {"site_id", "hour", "p_sim"}


def test_the_held_out_check_reports_correlation_error_and_bias_of_the_prediction_on_sites_not_in_the_fit():
    obs = pd.DataFrame({"site_id": [1, 1, 2, 2], "hour": [0, 1, 0, 1], "p_obs": [0.2, 0.4, 0.6, 0.8]})
    pred = obs.assign(p_obs=obs["p_obs"] + 0.1).rename(columns={"p_obs": "p_sim"})
    r = cal.compare(obs, pred)
    assert r["r"] == pytest.approx(1.0) and r["mae"] == pytest.approx(0.1) and r["bias"] == pytest.approx(0.1) and r["sites"] == 2 and r["site_hours"] == 4


def test_a_site_hour_the_agents_never_touched_counts_as_no_agents_there_not_as_a_missing_row():
    obs = pd.DataFrame({"site_id": [1, 1, 2, 2], "hour": [0, 1, 0, 1], "p_obs": [0.8, 0.6, 0.5, 0.9]})
    agents = pd.DataFrame({"site_id": [1], "hour": [0], "p_agents": [0.2]})              # site 2 and hour 1 of site 1 hold no agent rows
    r = cal.compare(obs, agents.rename(columns={"p_agents": "p_sim"}))
    assert r["site_hours"] == 4 and r["bias"] == pytest.approx(((0.2 - 0.8) + (0 - 0.6) + (0 - 0.5) + (0 - 0.9)) / 4)
    ho = cal.predict_held_out(obs, agents, pd.Series({0: 0.1, 1: 0.1}))
    assert len(ho) == 4 and ho["p_sim"].min() >= 0.0
    lv = cal.levels(obs.assign(hour=[16, 17, 16, 17]), agents.assign(hour=16).rename(columns={"p_agents": "p"}))
    assert lv["evening"] == pytest.approx(0.2 / 4)


def test_the_evening_level_is_the_mean_share_of_stalls_full_over_the_evening_hours_and_a_site_hour_without_agents_is_empty():
    obs = pd.DataFrame({"site_id": [1, 1, 1, 2, 2, 2], "hour": [10, 16, 20, 10, 16, 20], "p_obs": [0.9, 0.4, 0.6, 0.9, 0.2, 0.8]})
    assert cal.evening_level(obs, lo=16, hi=23) == pytest.approx((0.4 + 0.6 + 0.2 + 0.8) / 4)
    agents = pd.DataFrame({"site_id": [1, 1], "hour": [16, 20], "p_agents": [0.5, 0.7]})              # site 2 has no agent row at all
    assert cal.agents_level(obs, agents, lo=16, hi=23) == pytest.approx((0.5 + 0.7 + 0 + 0) / 4)


# ---- the joint fit of the cordon share and the load at the sites ------------------------------------------------------


def _surface(levels):
    """A candidate table from {(m, b): (evening, morning)}."""
    return pd.DataFrame([{"m": m, "b": b, "sim_evening": e, "sim_morning": mo} for (m, b), (e, mo) in levels.items()])


def test_the_joint_fit_counts_an_overshoot_as_much_as_a_shortfall():
    t = cal.joint_objective(_surface({(0.2, 0.5): (0.7, 0.6), (0.4, 0.5): (0.5, 0.6)}), {"evening": 0.6, "morning": 0.6})
    assert t["gap_evening"].tolist() == pytest.approx([0.1, -0.1])
    assert t["objective"].iloc[0] == pytest.approx(t["objective"].iloc[1])


def test_the_joint_fit_keeps_the_cell_nearest_both_levels_and_says_when_it_lies_inside_the_grid():
    ms, bs = (0.2, 0.4, 0.6), (0.0, 0.5, 1.0)
    lv = {(m, b): (0.6 + abs(m - 0.4) + 0.3 * abs(b - 0.5), 0.6 + 0.5 * abs(b - 0.5)) for m in ms for b in bs}
    best, table, interior = cal.pick_joint(_surface(lv), {"evening": 0.6, "morning": 0.6})
    assert (best["m"], best["b"]) == (0.4, 0.5) and interior
    lv_edge = {(m, b): (0.6 + abs(m - 0.2), 0.6 + abs(b - 0.5)) for m in ms for b in bs}
    best, _, interior = cal.pick_joint(_surface(lv_edge), {"evening": 0.6, "morning": 0.6})
    assert best["m"] == 0.2 and not interior


def test_the_evening_level_alone_is_met_along_a_line_of_pairs_which_the_ridge_reports():
    lv = {(m, b): (m + b, 0.0) for m in (0.2, 0.4, 0.6) for b in (0.0, 0.25, 0.5)}
    ridge = cal.evening_ridge(_surface(lv), 0.6)
    assert ridge.to_dict() == pytest.approx({0.2: 0.4, 0.4: 0.2, 0.6: 0.0})   # the background that meets the level at each cordon share


def test_the_level_of_a_run_counts_a_record_with_no_row_as_an_empty_site():
    ss = pd.DataFrame({"t": [16 * 3600.0, 16 * 3600.0 + 300], "site_id": [1, 1], "occupied": [4, 4]})   # 2 of the 12 records of the hour
    h = cal.hourly_from_state(ss, pd.Series({1: 8.0}), "occupied")
    assert h.loc[0, "p"] == pytest.approx((4 + 4) / 12 / 8.0)


def test_a_level_the_window_of_the_run_does_not_cover_leaves_the_objective_and_the_other_one_decides():
    t = cal.joint_objective(_surface({(0.2, 0.5): (0.7, np.nan), (0.4, 0.5): (0.62, np.nan)}), {"evening": 0.6, "morning": np.nan})
    assert t["objective"].tolist() == pytest.approx([0.01, 0.0004])
    obs = pd.DataFrame({"site_id": [1, 1], "hour": [16, 20], "p_obs": [0.5, 0.7]})
    assert np.isnan(cal.levels(obs)["morning"]) and cal.levels(obs)["evening"] == pytest.approx(0.6)
