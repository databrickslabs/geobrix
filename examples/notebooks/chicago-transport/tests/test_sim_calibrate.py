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


def test_the_share_of_the_load_already_at_the_sites_fills_what_the_agents_do_not():
    obs = pd.DataFrame({"site_id": [1, 1], "hour": [0, 1], "p_obs": [0.8, 0.6]})
    agents = pd.DataFrame({"site_id": [1, 1], "hour": [0, 1], "p_agents": [0.2, 0.1]})
    profile = pd.DataFrame({"site_id": [1, 1], "hour": [0, 1], "p_profile": [0.8, 0.6]})
    share = cal.background_share(obs, agents, profile)
    assert share == pytest.approx(((0.8 - 0.2) + (0.6 - 0.1)) / (0.8 + 0.6))
    assert cal.background_share(obs, agents.assign(p_agents=2.0), profile) == 0.0     # the agents alone fill the lots: no background


def test_the_part_of_the_observed_load_the_agents_do_not_explain_is_what_a_held_out_site_is_predicted_to_carry_besides_its_own_agents():
    obs = pd.DataFrame({"site_id": [1, 1, 2, 2], "hour": [0, 1, 0, 1], "p_obs": [0.8, 0.6, 0.5, 0.9]})
    agents = pd.DataFrame({"site_id": [1, 1, 2, 2], "hour": [0, 1, 0, 1], "p_agents": [0.2, 0.7, 0.1, 0.1]})
    resid = cal.residual_by_hour(obs, agents)
    assert resid.to_dict() == pytest.approx({0: (0.6 + 0.4) / 2, 1: (0.0 + 0.8) / 2})     # an hour where the agents exceed the observation leaves nothing
    ho = pd.DataFrame({"site_id": [9, 9], "hour": [0, 1], "p_agents": [0.3, 0.2]})
    pred = cal.predict_held_out(pd.DataFrame({"site_id": [9, 9], "hour": [0, 1]}), ho, resid)
    assert pred["p_sim"].tolist() == pytest.approx([0.3 + 0.5, 0.2 + 0.4]) and set(pred.columns) == {"site_id", "hour", "p_sim"}


def test_the_held_out_check_reports_correlation_error_and_bias_of_the_prediction_on_sites_not_in_the_fit():
    obs = pd.DataFrame({"site_id": [1, 1, 2, 2], "hour": [0, 1, 0, 1], "p_obs": [0.2, 0.4, 0.6, 0.8]})
    pred = obs.assign(p_obs=obs["p_obs"] + 0.1).rename(columns={"p_obs": "p_sim"})
    r = cal.compare(obs, pred)
    assert r["r"] == pytest.approx(1.0) and r["mae"] == pytest.approx(0.1) and r["bias"] == pytest.approx(0.1) and r["sites"] == 2 and r["site_hours"] == 4


def test_a_site_hour_the_agents_never_touched_counts_as_no_agents_there_not_as_a_missing_row():
    obs = pd.DataFrame({"site_id": [1, 1, 2, 2], "hour": [0, 1, 0, 1], "p_obs": [0.8, 0.6, 0.5, 0.9]})
    agents = pd.DataFrame({"site_id": [1], "hour": [0], "p_agents": [0.2]})              # site 2 and hour 1 of site 1 hold no agent rows
    resid = cal.residual_by_hour(obs, agents)
    assert resid.to_dict() == pytest.approx({0: (0.6 + 0.5) / 2, 1: (0.6 + 0.9) / 2})
    profile = pd.DataFrame({"site_id": [1, 1, 2, 2], "hour": [0, 1, 0, 1], "p_profile": [0.8, 0.6, 0.5, 0.9]})
    assert cal.background_share(obs, agents, profile) == pytest.approx((0.6 + 0.6 + 0.5 + 0.9) / (0.8 + 0.6 + 0.5 + 0.9))
    r = cal.compare(obs, agents.rename(columns={"p_agents": "p_sim"}))
    assert r["site_hours"] == 4 and r["bias"] == pytest.approx(((0.2 - 0.8) + (0 - 0.6) + (0 - 0.5) + (0 - 0.9)) / 4)
    ho = cal.predict_held_out(obs, agents, resid)
    assert len(ho) == 4 and ho["p_sim"].min() >= 0.0


def test_the_evening_level_is_the_mean_share_of_stalls_full_over_the_evening_hours_and_a_site_hour_without_agents_is_empty():
    obs = pd.DataFrame({"site_id": [1, 1, 1, 2, 2, 2], "hour": [10, 16, 20, 10, 16, 20], "p_obs": [0.9, 0.4, 0.6, 0.9, 0.2, 0.8]})
    assert cal.evening_level(obs, lo=16, hi=23) == pytest.approx((0.4 + 0.6 + 0.2 + 0.8) / 4)
    agents = pd.DataFrame({"site_id": [1, 1], "hour": [16, 20], "p_agents": [0.5, 0.7]})              # site 2 has no agent row at all
    assert cal.agents_level(obs, agents, lo=16, hi=23) == pytest.approx((0.5 + 0.7 + 0 + 0) / 4)


def test_the_cordon_can_be_picked_on_the_level_column_too():
    cands = pd.DataFrame({"m": [0.2, 0.4, 0.6, 0.8], "sim_level": [0.1, 0.35, 0.62, 0.9]})
    best, table = cal.pick_cordon(cands, observed=0.6, col="sim_level")
    assert best["m"] == 0.6 and table["ratio"].iloc[2] == pytest.approx(0.62 / 0.6)
