"""A background that is not the site's own TPIMS series, whether a calibrated share is pinned, the cordon share of FAF5, and
overflow that means no free place (synthetic data)."""
import json

import numpy as np
import pandas as pd
import pytest

from chicago.sim import calfit, calibrate, grid, run, state
from test_sim_needs import _one, _sim

# ---- a background at a TPIMS site from the other sites ---------------------------------------------------------------


def test_a_tpims_site_takes_the_mean_profile_of_the_other_tpims_sites_of_its_class_and_never_its_own():
    p = np.array([[0.2, 0.4, 0.9, 0.5, 0.7]] * 24)          # 24 hours, five truck sites
    ids = np.array([1, 2, 3, 4, 5])
    cls = np.array(["public_parking", "public_parking", "public_parking", "truck_stop", "public_parking"])
    out = run.loo_background(p, ids, cls, loo_ids=[1, 2, 3, 4])
    assert out[0, 0] == pytest.approx((0.4 + 0.9) / 2)       # site 1: the other TPIMS sites of its class (2, 3), not 5, which is no TPIMS site
    assert out[0, 2] == pytest.approx((0.2 + 0.4) / 2)
    assert out[0, 3] == pytest.approx((0.2 + 0.4 + 0.9) / 3)  # the only TPIMS truck stop: no other of its class, so the other TPIMS sites
    assert out[0, 4] == pytest.approx(0.7)                    # not a TPIMS site: its own profile (a prediction of Part 7 from its covariates)
    assert p[0, 0] == 0.2                                      # the input is left as it was


def test_a_run_given_the_tpims_sites_draws_its_background_from_the_others():
    sim = _sim(bg_share=1.0, bg_loo_ids=[11, 12])
    s = sim.prep.sites
    i11, i12 = int(np.flatnonzero(s.out_id == 11)[0]), int(np.flatnonzero(s.out_id == 12)[0])
    sim.prep.bg_p[:, i11], sim.prep.bg_p[:, i12] = 0.0, 1.0
    sim._loo_background()
    assert sim.bg_p[:, i11].tolist() == [1.0] * 24 and sim.bg_p[:, i12].tolist() == [0.0] * 24
    s.cap[i11] = 50
    sim._hour_start(12)
    assert sim.bg_occ[i11] == 50 and sim.bg_occ[i12] == 0
    plain = _sim(bg_share=1.0)
    assert plain.bg_p is plain.prep.bg_p                       # without the list, the profile of the inputs


# ---- is a calibrated share pinned by the data ---------------------------------------------------------------------------


def _table(fn, ms=(0.1, 0.2, 0.4, 0.6), bs=(0.75, 1.0, 1.25)):
    return pd.DataFrame([{"m": m, "b": b, "objective": fn(m, b)} for m in ms for b in bs])


def test_a_share_is_pinned_when_the_least_objective_along_it_rises_on_both_sides_of_an_inside_minimum():
    prof = calibrate.axis_profiles(_table(lambda m, b: (m - 0.2) ** 2 + (b - 1.0) ** 2), rise=1e-3)
    assert prof["m"]["pinned"] and prof["b"]["pinned"]
    assert prof["m"]["best"] == 0.2 and prof["b"]["best"] == 1.0
    assert prof["m"]["profile"].tolist() == pytest.approx([0.01, 0.0, 0.04, 0.16])
    assert prof["m"]["rise_low"] == pytest.approx(0.01) and prof["m"]["rise_high"] == pytest.approx(0.04)


def test_a_share_the_objective_hardly_moves_along_is_not_pinned_and_neither_is_one_at_the_grid_edge():
    flat = calibrate.axis_profiles(_table(lambda m, b: 1e-5 * m + (b - 1.0) ** 2), rise=1e-3)
    assert not flat["m"]["pinned"] and flat["b"]["pinned"]
    assert flat["m"]["range"] == pytest.approx(1e-5 * 0.5)
    edge = calibrate.axis_profiles(_table(lambda m, b: m + (b - 1.0) ** 2), rise=1e-3)
    assert edge["m"]["best"] == 0.1 and not edge["m"]["pinned"] and np.isnan(edge["m"]["rise_low"])


# ---- the cordon share from FAF5 distances ---------------------------------------------------------------------------------


def test_the_cordon_share_of_faf5_is_the_tons_weighted_share_of_the_driving_limit_used_on_the_way_to_the_cordon():
    faf = pd.DataFrame({"dms_orig": [11, 12, 171, 13], "dms_dest": [171, 181, 181, 999], "dms_mode": [1, 1, 1, 1],
                        "tons_2024": [1.0, 3.0, 9.0, 9.0], "tmiles_2024": [0.315, 3 * 0.59, 9.0, 9.0]})
    # 315 miles less 40 inside at 50 mph is 5.5 h of 11: a half; 590 less 40 is 11 h: a full day driven, a new one starts at 0
    m = calfit.cordon_share_from_faf(faf, zones=(171, 181), speed_mph=50.0, inside_mi=40.0)
    assert m == pytest.approx((1.0 * 0.5 + 3.0 * 0.0) / 4.0)   # within the zones (171 -> 181) and not to them (13 -> 999) are left out


# ---- overflow means no free place ----------------------------------------------------------------------------------------


def test_a_need_counts_as_inside_the_table_if_the_vehicle_was_inside_it_at_any_step_of_the_need(monkeypatch):
    sim = _sim()
    ag = _one(sim, state.EV, 2 * 3)
    cov = iter([np.array([-1]), np.array([0])])
    monkeypatch.setattr(sim.tt, "covered", lambda idx: next(cov))
    monkeypatch.setattr(run.arms_mod, "assign", lambda *a, **k: {})
    sim._needs(120.0, 1)
    assert not ag.need_cov[0]
    sim._needs(150.0, 1)
    assert ag.need_cov[0]


def test_a_need_never_inside_the_travel_time_table_is_no_data_and_is_neither_served_nor_overflow():
    sim = _sim()
    ag = state.Agents(5)
    ag.local[:] = False
    ag.status[:] = [state.OVERFLOW, state.OVERFLOW, state.OVERFLOW, state.OVERFLOW, state.DRIVING]
    ag.needed[:] = [True, True, True, False, True]
    ag.t_need[:] = [100.0, 100.0, 100.0, np.nan, 100.0]      # 3 never looked: it drove on past the sites to leave the region
    ag.need_cov[:] = [False, True, True, False, False]       # 0 and 4 were never inside the table while they looked
    ag.offered[:] = [False, False, True, False, False]
    ag.need_edge[:] = 0
    ag.t_end[:] = [900.0, 900.0, 900.0, 900.0, np.nan]
    sim.agents, sim.tt.agents = ag, ag
    sim.t_final = 3600.0
    t = run._needs_table(sim)
    assert t["outcome"].tolist() == ["outside the table", "overflow", "overflow", "outside the table"]
    m, s = run._metrics(sim)
    assert m["overflow"] == 2                                  # no free place in reach (1) and a place offered but not had (2)
    assert m["served_share"] == 0.0 and s["needs"] == 2        # the needs with data
    assert s["needs_outside_table"] == 2 and s["overflow_outside_table_need"] == 1 and s["overflow_past_sites"] == 1
    assert s["needs_outside_table_in_core"] + s["needs_outside_table_beyond_core"] == 2


def test_a_road_edge_inside_the_core_reaches_a_farther_cell_than_one_beyond_it():
    assert run.cover_radius_m(np.array([0.0, 60_000.0, 70_000.0])).tolist() == [run.COVER_CORE_M, run.COVER_CORE_M, run.COVER_M]
    assert run.COVER_CORE_M > run.COVER_M and run.CORE_M == pytest.approx(40 * 1609.344)


# ---- the machine of a run, when Serverless hides it ----------------------------------------------------------------------


def test_the_machine_of_a_run_says_n_a_for_what_the_worker_hides(monkeypatch):
    import socket

    monkeypatch.setattr(socket, "gethostname", lambda: "")
    assert grid._machine()["host"] == "n/a"


# ---- a progress line of the grid is a sentence of at most 25 words ------------------------------------------------------


def test_a_progress_line_of_the_grid_has_at_most_25_words():
    from chicago.sim import stage

    line = stage.progress_line("wave 2 of 2: ", 5, 6, 33.3, [22.0, 23.0], [1873, 2008], 24.0)
    assert line == "... wave 2 of 2: 5 of 6 runs done at 33.3 min; hours 22 to 23 of 24; the largest holds 2,008 MB"
    assert len(line.split()) - 1 <= 25
    assert stage.progress_line("", 0, 6, 1.0, [], [], 24.0) == "... 0 of 6 runs done at 1.0 min; no run has started a day yet"


# ---- the calibration as a whole: coarse, finer past an edge, and FAF5 when the cordon share is not pinned ----------------


def test_the_run_parameters_carry_the_tpims_sites_whose_background_comes_from_the_others():
    rp = calfit.run_params(0.2, 3, 0.85, 24, 0.0, bg_loo_ids=[5, 3, 3])
    assert rp["bg_loo_ids"] == [3, 5] and all(isinstance(i, int) for i in rp["bg_loo_ids"])
    assert "bg_loo_ids" not in calfit.run_params(0.2, 3, 0.85, 24, 0.0)


def test_a_finer_axis_goes_half_a_step_each_side_and_down_to_the_floor_past_a_low_edge():
    assert calfit.refine((0.1, 0.2, 0.4, 0.6), 0.1, 0.01) == (0.01, 0.05, 0.1, 0.15)
    assert calfit.refine((0.75, 1.0, 1.25), 1.25) == (1.12, 1.25, 1.38)
    assert calfit.refine((0.1, 0.2, 0.4, 0.6), 0.4, 0.01) == (0.3, 0.4, 0.5)


def _fake_fit(gaps):
    """A stand-in for `calfit.fit`: the evening and morning gaps of each pair from `gaps`, and the calls it got."""
    calls = []

    def fit(stager, spark, *, out_dir, cal_means, cal_bg, say_interior=True, **kw):
        calls.append((out_dir, tuple(cal_means), tuple(cal_bg)))
        t = pd.DataFrame([{"m": m, "b": b, "gap_evening": gaps(m, b)[0], "gap_morning": gaps(m, b)[1]} for m in cal_means for b in cal_bg])
        t["objective"] = t["gap_evening"] ** 2 + t["gap_morning"] ** 2
        best = t.loc[t["objective"].idxmin()]
        inside = min(cal_means) < best["m"] < max(cal_means) and min(cal_bg) < best["b"] < max(cal_bg)
        return {"cordon_mean": float(best["m"]), "bg_share": float(best["b"]), "interior": bool(inside), "candidates": t,
                "cal_runs": [calfit.cal_name(m, b) + "-A3-r00" for m in cal_means for b in cal_bg]}
    return fit, calls


def test_a_cordon_share_the_objective_does_not_pin_is_replaced_by_the_faf5_share_and_the_load_is_fitted_along_it(monkeypatch):
    fit, calls = _fake_fit(lambda m, b: (b - 1.0, 1e-3 * m))
    monkeypatch.setattr(calfit, "fit", fit)
    cal = calfit.fit_pinned(None, None, out_dir="/o", cal_means=(0.1, 0.2, 0.4, 0.6), cal_bg=(0.75, 1.0, 1.25), cal_floor=0.01,
                            faf_share=lambda: (0.37, pd.DataFrame()), run_params={}, seed=1, sites_r=None, notebook="t", inp_dir="/i")
    assert [c[0] for c in calls] == ["/o", "/o/fine", "/o/faf", "/o/faf/fine"]       # the coarse least pair is on an edge, so a finer grid first
    assert calls[2][1] == (0.37,) and calls[2][2] == (0.75, 0.88, 1.0, 1.12, 1.25)   # the line runs every load share of the grid
    assert calls[3][2] == (0.94, 1.0, 1.06)                                             # then half a step each side of its best
    assert cal["cordon_basis"] == "FAF5" and cal["cordon_mean"] == 0.37 and not cal["pinned_m"] and cal["pinned_b"]
    assert cal["bg_share"] == 1.0 and set(cal["cost_dirs"]) == {"coarse", "fine", "faf", "faf_fine"}
    assert cal["faf_line"]["b"].tolist() == [0.75, 0.88, 0.94, 1.0, 1.06, 1.12, 1.25]
    assert cal["b_band"][0] < cal["bg_share"] < cal["b_band"][1] and cal["kept_gaps"] == pytest.approx((0.0, 3.7e-4))   # the range Part 9 checks


def test_a_load_share_at_an_end_of_the_faf5_line_sends_the_line_on_until_a_run_on_each_side_fits_worse(monkeypatch):
    fit, calls = _fake_fit(lambda m, b: (b - 1.6, 1e-3 * m))
    monkeypatch.setattr(calfit, "fit", fit)
    cal = calfit.fit_pinned(None, None, out_dir="/o", cal_means=(0.1, 0.2, 0.4, 0.6), cal_bg=(0.75, 1.0, 1.25), cal_floor=0.01,
                            faf_share=lambda: (0.37, pd.DataFrame()), run_params={}, seed=1, sites_r=None, notebook="t", inp_dir="/i")
    assert [c[0] for c in calls][2:] == ["/o/faf", "/o/faf/x1", "/o/faf/x2", "/o/faf/x3", "/o/faf/fine"]
    assert [c[2] for c in calls[3:6]] == [(1.51,), (1.64,), (1.77,)]
    assert calls[6][2] == (1.57, 1.64, 1.71) and cal["bg_share"] == 1.57 and cal["pinned_b"]


def test_the_faf5_line_stops_after_its_last_step_and_says_the_load_share_is_not_pinned(monkeypatch):
    fit, calls = _fake_fit(lambda m, b: (0.00316 * (b - 10.0), 1e-3 * m))   # the best load share lies far above every line
    monkeypatch.setattr(calfit, "fit", fit)
    cal = calfit.fit_pinned(None, None, out_dir="/o", cal_means=(0.1, 0.2, 0.4, 0.6), cal_bg=(0.75, 1.0, 1.25), cal_floor=0.01,
                            faf_share=lambda: (0.37, pd.DataFrame()), run_params={}, seed=1, sites_r=None, notebook="t", inp_dir="/i")
    assert sum(c[0].startswith("/o/faf/x") for c in calls) == calfit.FAF_EXTEND and not cal["pinned_b"]


def test_a_pinned_cordon_share_is_the_fit_and_faf5_is_not_read(monkeypatch):
    fit, calls = _fake_fit(lambda m, b: (m - 0.2, b - 1.0))
    monkeypatch.setattr(calfit, "fit", fit)
    monkeypatch.setattr(calfit, "held_at", lambda *a: None)
    cal = calfit.fit_pinned(None, None, out_dir="/o", cal_means=(0.1, 0.2, 0.4, 0.6), cal_bg=(0.75, 1.0, 1.25), cal_floor=0.01,
                            faf_share=lambda: pytest.fail("FAF5 read"), run_params={}, seed=1, sites_r=None, notebook="t", inp_dir="/i")
    # the coarse least pair is inside the grid: no finer grid, and the pairs of the second seed run on their own
    assert [c[0] for c in calls] == ["/o", "/o/seed2"] and cal["cordon_basis"] == "TPIMS" and cal["pinned_m"] and cal["cordon_mean"] == 0.2


def test_a_fit_row_keeps_how_its_cordon_share_was_found():
    cal = {"notebook": "t", "start_h": 0.0, "hours": 24.0, "cordon_mean": 0.37, "bg_share": 1.0, "attract_public_min": 30.0, "obs_level": 0.6,
           "fit_sites": 31, "held_out_sites": 19, "seed": 1, "cal_means": [0.37], "candidates": pd.DataFrame({"m": [0.37]}), "held_out": None,
           "cal_runs": [], "cordon_basis": "FAF5", "pinned_m": False, "pinned_b": True}
    row = calfit.to_row({**cal, "faf_share": 0.38, "supported_m": (0.01, 0.1)}, inputs_version="v", inputs_digest="d", code_digest="c")
    assert row["cordon_basis"] == "FAF5" and row["pinned_m"] is False and row["pinned_b"] is True
    assert row["faf_share"] == 0.38 and json.loads(row["supported_m"]) == [0.01, 0.1]
    assert np.isnan(calfit.to_row(cal, inputs_version="v", inputs_digest="d", code_digest="c")["faf_share"])


def test_a_trip_end_beyond_the_near_radius_is_placed_on_the_nearest_node_within_the_far_one_and_flagged():
    from chicago.sim import inputs

    # three cells at 1 km, 10 km and 40 km east of node 7 (at 41.8 N a degree of longitude is about 83 km)
    centres = lambda c: (np.array([-87.6 + 1 / 83.0, -87.6 + 10 / 83.0, -87.6 + 40 / 83.0]), np.array([41.8, 41.8, 41.8]))  # noqa: E731
    nodes = pd.DataFrame({"id": [7, 8], "lon": [-87.6, -87.6 + 5 / 83.0], "lat": [41.8, 41.8]})
    got = inputs.place_ends(np.array([1, 2, 3]), nodes, np.array([7]), 2000.0, 25000.0, centres)
    assert got["node"].tolist() == [7, 7, -1]          # node 8 is not in the connected part
    assert got["far"].tolist() == [False, True, False]
    assert got["km"].round(0).tolist()[:2] == [1.0, 10.0]
    assert got.index.tolist() == [1, 2, 3]


def test_a_run_in_a_task_frees_the_demand_once_its_agents_are_spawned():
    from chicago.sim import run as simrun
    from sim_toy import toy_inputs

    prep = simrun.prepare(toy_inputs(), "A3")
    simrun.Sim(prep, {"arm": "A3", "seed": 1}).start()
    assert prep.demand is not None                       # a run outside a task keeps it
    simrun.Sim(prep, {"arm": "A3", "seed": 1, "free_demand": True}).start()
    assert prep.demand is None


def test_the_next_run_of_a_task_reads_the_inputs_again_when_the_demand_was_freed(tmp_path):
    from chicago.sim import grid
    from chicago.sim import run as simrun
    from sim_toy import toy_inputs

    d = tmp_path / "in"
    simrun.save_inputs(toy_inputs(), str(d))
    rows = grid.grid_rows(("A3",), ["none"], 2, 5)
    for r in rows:
        r.update(inputs_dir=str(d), out_dir=str(tmp_path / "out"), inputs_version="toy", hours=2.0, start_h=10.0)
    out = grid.apply_runs(pd.DataFrame(rows))
    assert (out["status"] == "ok").all() and len(out) == 2
    assert all(p.demand is None for p in grid._CACHE.values())


def test_a_faf5_share_outside_the_cordon_shares_tpims_supports_is_not_used_and_the_tpims_best_is_kept(monkeypatch):
    fit, calls = _fake_fit(lambda m, b: (b - 1.0, (0.05 * max(m - 0.1, 0.0) + 1e-5 * max(0.1 - m, 0.0)) ** 0.5))
    monkeypatch.setattr(calfit, "fit", fit)
    monkeypatch.setattr(calfit, "held_at", lambda *a: None)
    cal = calfit.fit_pinned(None, None, out_dir="/o", cal_means=(0.1, 0.2, 0.4, 0.6), cal_bg=(0.75, 1.0, 1.25), cal_floor=0.01,
                            faf_share=lambda: (0.37, pd.DataFrame()), run_params={}, seed=1, sites_r=None, notebook="t", inp_dir="/i")
    assert [c[0] for c in calls] == ["/o", "/o/fine"]              # no line at the FAF5 share: TPIMS rejects it
    assert cal["cordon_basis"] == "TPIMS, bounded above" and cal["cordon_mean"] == 0.1 and not cal["pinned_m"]
    assert cal["faf_share"] == 0.37 and cal["supported_m"] == (0.01, 0.1)


def test_the_best_objective_at_each_cordon_share_comes_from_straight_lines_of_the_gaps_in_the_load_share():
    rows = [(m, b) for m, bs in ((0.1, (0.75, 1.0, 1.25)), (0.2, (0.88, 1.0, 1.12)), (0.6, (0.75, 1.0)))
            for b in bs]
    t = pd.DataFrame([{"m": m, "b": b, "gap_evening": (b - 1.1) + m, "gap_morning": (b - 1.1) - m} for m, b in rows])
    t["objective"] = t["gap_evening"] ** 2 + t["gap_morning"] ** 2
    prof = calibrate.best_over(t, "m", "b")
    # at b = 1.1 the gaps are +m and -m: 2 m^2, reached between each row's own runs
    assert prof.round(6).to_dict() == {0.1: 0.02, 0.2: 0.08, 0.6: 0.72}
    far = pd.DataFrame([{"m": 0.3, "b": b, "gap_evening": b + 5.0, "gap_morning": 0.0} for b in (0.5, 1.0)])
    far["objective"] = far["gap_evening"] ** 2
    assert calibrate.best_over(far, "m", "b").round(9).to_dict() == {0.3: 25.0}   # the best load share is kept at zero or above
