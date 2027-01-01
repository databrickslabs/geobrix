"""A background pooled over the fitting sites only, the band of the cordon share from the straight-line profile and a measured
seed noise, the two causes of "none offered", the reach of a road edge, and the snap distances of the trip ends (synthetic data)."""
import gc
import json
import weakref
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from chicago import ring
from chicago.sim import arms, calfit, calibrate, grid, inputs, run, state
from test_sim_needs import _one, _sim

# ---- the held-out sites enter neither the background pool nor the fit ----------------------------------------------------


def test_the_background_of_every_tpims_site_is_pooled_over_the_fitting_sites_only():
    p = np.array([[0.2, 0.4, 0.9, 0.5, 0.7, 0.3]] * 24)       # 24 hours, six truck sites
    ids = np.array([1, 2, 3, 4, 5, 6])
    cls = np.array(["public_parking"] * 3 + ["truck_stop", "public_parking", "public_parking"])
    out = run.loo_background(p, ids, cls, loo_ids=[1, 2, 3, 4, 6], pool_ids=[2, 4, 6])   # 1 and 3 are held out
    assert out[0, 0] == pytest.approx((0.4 + 0.3) / 2)         # held-out 1: the fitting sites of its class (2, 6), not 3
    assert out[0, 2] == pytest.approx((0.4 + 0.3) / 2)         # held-out 3 likewise, never the held-out 1
    assert out[0, 1] == pytest.approx(0.3)                     # fitting 2: the other fitting site of its class, never itself
    assert out[0, 3] == pytest.approx((0.4 + 0.3) / 2)         # the only fitting truck stop: the other fitting sites
    assert out[0, 4] == pytest.approx(0.7)                     # not a TPIMS site: its own profile


def test_a_held_out_site_s_own_profile_changes_no_background_of_any_site():
    rng = np.random.default_rng(3)
    p = rng.random((24, 8))
    ids = np.arange(10, 18)
    cls = np.array(["public_parking"] * 6 + ["truck_stop"] * 2)
    tpims, fit_ids = [10, 11, 12, 13, 14, 16], [10, 12, 14, 16]
    held = sorted(set(tpims) - set(fit_ids))
    a = run.loo_background(p, ids, cls, tpims, pool_ids=fit_ids)
    q = p.copy()
    q[:, np.isin(ids, held)] = rng.random((24, len(held)))   # any other series at the held-out sites
    b = run.loo_background(q, ids, cls, tpims, pool_ids=fit_ids)
    assert np.array_equal(a, b)


def test_the_run_parameters_keep_the_fitting_pool_apart_from_the_sites_whose_series_is_replaced():
    rp = calfit.run_params(0.2, 3, 0.85, 24, 0.0, bg_loo_ids=[5, 3, 8], bg_pool_ids=[8, 8])
    assert rp["bg_loo_ids"] == [3, 5, 8] and rp["bg_pool_ids"] == [8]
    with pytest.raises(ValueError, match="Fix:"):
        calfit.run_params(0.2, 3, 0.85, 24, 0.0, bg_loo_ids=[3, 5], bg_pool_ids=[7])   # a pool site must be a TPIMS site


def test_a_run_pools_its_background_over_the_sites_it_is_given():
    sim = _sim(bg_share=1.0, bg_loo_ids=[11, 12], bg_pool_ids=[12])
    s = sim.prep.sites
    i11, i12 = int(np.flatnonzero(s.out_id == 11)[0]), int(np.flatnonzero(s.out_id == 12)[0])
    sim.prep.bg_p[:, i11], sim.prep.bg_p[:, i12] = 0.0, 1.0
    sim._loo_background()
    assert sim.bg_p[:, i11].tolist() == [1.0] * 24           # held-out 11 takes the fitting 12
    assert sim.bg_p[:, i12].tolist() == [1.0] * 24           # fitting 12 is the only fitting site: no other to pool over, so it keeps its own
    sim.prep.bg_p[:, i11] = 0.5
    sim._loo_background()
    assert sim.bg_p[:, i12].tolist() == [sim.bg_p[0, i12]] * 24 and sim.bg_p[0, i12] != 0.5


class _FakeSpark:
    """`spark.sql(...).toPandas()` returning the occupancy rows of a test."""

    def __init__(self, occ):
        self.occ = occ

    def sql(self, _q):
        return SimpleNamespace(toPandas=lambda: self.occ.copy())


def _tpims_fixture(tmp_path):
    occ = pd.DataFrame([{"level": "site", "site_id": sid, "how": how, "in_sample": True, "p_mean": 0.5}
                        for sid in (10, 11, 12, 13, 99) for how in (40, 41, 57)])
    pd.DataFrame({"site_id": [10], "keep_id": [10]}).to_parquet(tmp_path / "alias.parquet")
    sites = pd.DataFrame({"site_id": [10, 11, 12, 13], "site_class": ["public_parking"] * 4, "capacity": [20.0] * 4})
    return _FakeSpark(occ), sites


def test_the_tpims_sites_are_those_of_the_window_and_the_fitting_ones_are_the_even_ids(tmp_path):
    spark, sites = _tpims_fixture(tmp_path)
    all_ids, fit_ids = calfit.tpims_ids(spark, str(tmp_path), sites, 0.0, 24.0)
    assert all_ids == [10, 11, 12, 13]                        # 99 is no site of the inventory
    assert fit_ids == [10, 12]


def test_the_held_out_ids_are_disjoint_from_every_input_of_the_fit(tmp_path):
    spark, sites = _tpims_fixture(tmp_path)
    all_ids, fit_ids = calfit.tpims_ids(spark, str(tmp_path), sites, 0.0, 24.0)
    win_fit, win_ho = calfit.window(spark, str(tmp_path), sites, 0.0, 24.0)
    held = set(win_ho["site_id"])
    rp = calfit.run_params(0.2, 3, 0.85, 24, 0.0, bg_loo_ids=all_ids, bg_pool_ids=fit_ids)
    assert held and held == set(all_ids) - set(fit_ids)
    assert not held & set(rp["bg_pool_ids"])                 # the background pool
    assert not held & set(win_fit["site_id"])                 # the window the objective is set against


# ---- the band of the cordon share ---------------------------------------------------------------------------------------


def _surface(gap_e, gap_m, ms=(0.01, 0.05, 0.1, 0.15, 0.2), bs=(0.88, 1.0, 1.12)):
    t = pd.DataFrame([{"m": m, "b": b, "gap_evening": gap_e(m, b), "gap_morning": gap_m(m, b)} for m in ms for b in bs])
    t["objective"] = t["gap_evening"] ** 2 + t["gap_morning"] ** 2
    return t


def test_the_band_is_read_from_the_straight_line_profile_with_its_next_grid_share_and_the_floor():
    # both gaps cross zero at the same load share up to 0.1; above it the evening gap grows
    t = _surface(lambda m, b: (b - 1.03) + 1.0 * max(m - 0.1, 0.0), lambda m, b: (b - 1.03))
    band = calibrate.band(t, rise=4e-4, floor=0.01)
    assert band["supported"] == (0.01, 0.1) and band["next_above"] == 0.15
    assert band["at_floor"] and not band["pinned"]
    assert band["profile"].loc[0.05] == pytest.approx(0.0, abs=1e-12)


def test_a_cordon_share_is_not_pinned_when_only_the_raw_minimum_rises_off_its_best():
    # the raw runs miss the best load share (1.06) by different amounts in each row: the raw profile rises, the line profile is flat
    t = _surface(lambda m, b: (b - 1.06), lambda m, b: (b - 1.06), ms=(0.01, 0.05, 0.1), bs=(0.88, 1.0, 1.12))
    t.loc[t["m"] == 0.05, "objective"] -= 0.0030                # a noisy row whose raw least run happens to be low
    raw = calibrate.axis_profiles(t, 4e-4)["m"]
    assert raw["pinned"]
    band = calibrate.band(t, rise=4e-4, floor=0.01)
    assert not band["pinned"] and band["supported"] == (0.01, 0.1)


def test_a_cordon_share_the_straight_line_profile_rises_around_is_pinned():
    t = _surface(lambda m, b: (b - 1.0) + 2.0 * (m - 0.1), lambda m, b: (b - 1.0) - 2.0 * (m - 0.1))
    band = calibrate.band(t, rise=4e-4, floor=0.01)
    assert band["pinned"] and band["best"] == 0.1 and band["supported"] == (0.1, 0.1)
    assert not band["at_floor"]


def test_the_old_objective_noise_is_still_computed_for_comparison():
    first = pd.DataFrame({"m": [0.05, 0.1, 0.15], "b": [1.0] * 3, "objective": [0.0010, 0.0005, 0.0015]})
    second = first.assign(objective=[0.0013, 0.0001, 0.0015])
    noise = calibrate.seed_noise(first, second)
    assert noise["n"] == 3
    assert noise["rms"] == pytest.approx(np.sqrt((0.0003 ** 2 + 0.0004 ** 2 + 0.0) / 3))
    assert noise["threshold"] == pytest.approx(2 * noise["rms"])
    none = calibrate.seed_noise(first, first.iloc[0:0])
    assert none["n"] == 0 and none["threshold"] == calibrate.PIN_RISE and none["basis"] == "convention"


def test_the_pairs_run_twice_are_at_the_centre_load_share_and_the_cordon_shares_nearest_the_centre():
    assert calfit.replicate_pairs((0.01, 0.05, 0.1, 0.15), (0.88, 1.0, 1.12), 0.1, 1.0, k=3) == [(0.05, 1.0), (0.1, 1.0), (0.15, 1.0)]


def test_the_rows_of_a_calibration_grid_carry_a_second_seed_for_the_pairs_run_twice():
    rows, per_row, names = calfit.cal_rows([(0.1, 1.0), (0.05, 1.0)], seed=7, replicates=[(0.1, 1.0)])
    assert [r["run_id"] for r in rows] == ["c10b100-A3-r00", "c05b100-A3-r00", "c10b100s2-A3-r00"]
    assert [r["seed"] for r in rows] == [1007, 1007, 2007]
    assert per_row["c10b100s2-A3-r00"] == per_row["c10b100-A3-r00"]
    assert names == {"first": ["c10b100", "c05b100"], "second": ["c10b100s2"]}


def _fake_fit_band(gaps, second=None):
    """A stand-in for `calfit.fit` that also returns the runs of a second seed (`second(m, b)` adds to both gaps)."""
    calls = []

    def fit(stager, spark, *, out_dir, cal_means, cal_bg, say_interior=True, replicates=(), **kw):
        calls.append((out_dir, tuple(cal_means), tuple(cal_bg), tuple(replicates)))
        t = pd.DataFrame([{"m": m, "b": b, "gap_evening": gaps(m, b)[0], "gap_morning": gaps(m, b)[1]} for m in cal_means for b in cal_bg])
        t["objective"] = t["gap_evening"] ** 2 + t["gap_morning"] ** 2
        r = pd.DataFrame([{"m": m, "b": b, "gap_evening": gaps(m, b)[0] + second(m, b), "gap_morning": gaps(m, b)[1],
                           "run_dir": f"{out_dir}/cal/{calfit.cal_name(m, b)}s2-A3-r00"} for m, b in replicates]) if replicates else t.iloc[0:0]
        if len(r):
            r["objective"] = r["gap_evening"] ** 2 + r["gap_morning"] ** 2
        best = t.loc[t["objective"].idxmin()]
        inside = min(cal_means) < best["m"] < max(cal_means) and min(cal_bg) < best["b"] < max(cal_bg)
        return {"cordon_mean": float(best["m"]), "bg_share": float(best["b"]), "interior": bool(inside), "candidates": t, "replicates": r,
                "cal_runs": [calfit.cal_name(m, b) + "-A3-r00" for m in cal_means for b in cal_bg], "held_out": None}
    return fit, calls


def test_a_rejected_faf5_share_keeps_the_line_point_at_the_upper_end_of_the_band_and_checks_the_nearest_run(monkeypatch):
    # flat to 0.10 (both gaps meet at 1.03), rising above it; the raw best is not the upper end, and 1.03 is no run of the grid
    fit, calls = _fake_fit_band(lambda m, b: ((b - 1.03) + 1.0 * max(m - 0.1, 0.0), (b - 1.03)), second=lambda m, b: 0.004)
    monkeypatch.setattr(calfit, "fit", fit)
    seen = []
    monkeypatch.setattr(calfit, "held_at", lambda cal, kw, m, b, run_dir: seen.append((m, b, run_dir)) or "held")
    cal = calfit.fit_pinned(None, None, out_dir="/o", cal_means=(0.1, 0.2, 0.4, 0.6), cal_bg=(0.75, 1.0, 1.25), cal_floor=0.01,
                            faf_share=lambda: (0.37, pd.DataFrame()), run_params={}, seed=1, sites_r=None, notebook="t", inp_dir="/i")
    assert calls[1][3] == ((0.01, 1.0), (0.05, 1.0), (0.1, 1.0), (0.15, 1.0))   # the finer grid runs four pairs twice
    assert cal["cordon_basis"] == "TPIMS, bounded above" and not cal["pinned_m"]
    assert cal["supported_m"] == (0.01, 0.1) and cal["cordon_mean"] == 0.1 and cal["band_next"] == 0.15 and cal["band_floor"]
    assert cal["bg_share"] == pytest.approx(1.03) and cal["held_out"] == "held"        # the load share of the lines, not of the best run
    assert cal["kept_gaps"] == pytest.approx((0.0, 0.0), abs=1e-9) and cal["b_band"][0] < 1.03 < cal["b_band"][1]
    # the held-out check is of the nearest run of the grid, and of the same run with the second seed
    assert seen == [(0.1, 1.0, "/o/fine/cal/c10b100-A3-r00"), (0.1, 1.0, "/o/fine/cal/c10b100s2-A3-r00")]
    assert cal["rise_basis"] == "seed gaps" and cal["rise"] == pytest.approx(calibrate.gap_noise(cal["surface"], cal["seed_noise_reps"])["threshold"])
    assert cal["rise"] == pytest.approx(calibrate.CHI2_1_95 * 0.004 ** 2 / 4)   # each pair moves the evening by 0.004 and the morning not at all


def test_without_runs_of_a_second_seed_the_threshold_is_the_stated_convention(monkeypatch):
    fit, calls = _fake_fit_band(lambda m, b: (m - 0.2, b - 1.0))
    monkeypatch.setattr(calfit, "fit", lambda *a, replicates=(), **k: fit(*a, **k))
    monkeypatch.setattr(calfit, "held_at", lambda *a: None)
    cal = calfit.fit_pinned(None, None, out_dir="/o", cal_means=(0.1, 0.2, 0.4, 0.6), cal_bg=(0.75, 1.0, 1.25), cal_floor=0.01,
                            faf_share=lambda: pytest.fail("FAF5 read"), run_params={}, seed=1, sites_r=None, notebook="t", inp_dir="/i",
                            replicate=False)
    assert cal["rise_basis"] == "convention" and cal["rise"] == calibrate.PIN_RISE and cal["cordon_mean"] == 0.2


def test_a_fit_row_keeps_the_band_its_next_share_and_the_basis_of_its_threshold():
    cal = {"notebook": "t", "start_h": 0.0, "hours": 24.0, "cordon_mean": 0.1, "bg_share": 1.0, "attract_public_min": 30.0, "obs_level": 0.6,
           "fit_sites": 31, "held_out_sites": 19, "seed": 1, "cal_means": [0.1], "candidates": pd.DataFrame({"m": [0.1]}), "held_out": None,
           "cal_runs": [], "cordon_basis": "TPIMS, bounded above", "supported_m": (0.01, 0.1), "band_next": 0.15, "band_floor": True,
           "rise": 0.0004, "rise_basis": "seed", "seed_noise": {"n": 3, "rms": 0.0002, "threshold": 0.0004, "basis": "seed"},
           "line_profile": pd.Series({0.01: 1e-5, 0.1: 8e-5})}
    row = calfit.to_row(cal, inputs_version="v", inputs_digest="d", code_digest="c")
    assert json.loads(row["supported_m"]) == [0.01, 0.1] and row["band_next"] == 0.15 and row["band_floor"] is True
    assert row["rise"] == 0.0004 and row["rise_basis"] == "seed" and json.loads(row["seed_noise"])["n"] == 3
    assert json.loads(row["line_profile"]) == {"0.01": 1e-5, "0.1": 8e-5}


# ---- "none offered": no candidate in reach, or all of them full --------------------------------------------------------


def test_overflow_never_offered_a_site_is_split_into_no_candidate_in_reach_and_all_candidates_full():
    sim = _sim()
    ag = state.Agents(4)
    ag.local[:] = False
    ag.status[:] = state.OVERFLOW
    ag.needed[:] = True
    ag.t_need[:] = 100.0
    ag.need_cov[:] = True
    ag.offered[:] = [False, False, False, True]
    ag.reach_ever[:] = [False, True, True, True]               # no candidate of its kind in reach at any look; candidates, none with room
    ag.full_ever[:] = [False, True, True, False]
    ag.t_end[:] = 900.0
    sim.agents, sim.tt.agents = ag, ag
    sim.t_final = 3600.0
    _, s = run._metrics(sim)
    assert s["overflow_no_candidate"] == 1 and s["overflow_all_full"] == 2 and s["overflow_offered_not_served"] == 1
    assert s["overflow_none_offered"] == s["overflow_no_candidate"] + s["overflow_all_full"]


def test_an_arm_records_how_many_sites_were_in_reach_of_each_vehicle(monkeypatch):
    pos, site = np.array([0, 0, 2]), np.array([5, 6, 5])
    monkeypatch.setattr(arms.choice, "candidates_flat", lambda idx, tt, sites, b_s, b_m, pidx=None: (pos, site, np.zeros(3), np.zeros(3)))
    sim = SimpleNamespace(agents=SimpleNamespace(tries=np.array([0, 0, 0, 5], np.int16)), budgets=lambda idx: (np.ones(len(idx)), None), tt=None,
                          reach=np.full(10, -1, np.int64))
    out = {}
    arms._unaware(np.array([0, 1, 3]), None, sim, out)
    assert sim.reach[[0, 1, 3]].tolist() == [2, 0, 1] and out == {0: 5}   # 3 has tried its one site already


def test_a_vehicle_that_looks_and_is_offered_nothing_is_marked_by_the_cause():
    sim = _sim(arm="A3")
    ag = _one(sim, state.EV, 2 * 3, soc=0.0)                  # no charge left: no site within reach of its charge
    sim._needs(120.0, 1)
    assert not ag.offered[0] and not ag.reach_ever[0] and not ag.full_ever[0]
    sim2 = _sim(arm="A3")
    ag2 = _one(sim2, state.TRUCK, 2 * 3, d_s=10.0 * 3600.0)   # 60 minutes of driving left: a site of the table is in reach
    sim2.res.held[:] = sim2.prep.sites.cap                    # every place held: a truck in reach finds no room
    sim2._needs(120.0, 1)
    assert not ag2.offered[0] and ag2.reach_ever[0] and ag2.full_ever[0]


# ---- the reach of a road edge, and the needs outside the table by part ---------------------------------------------------


def test_the_core_radius_is_the_one_of_the_ring_module():
    assert run.CORE_M == pytest.approx(ring.CORE_MI * 1609.344)


def test_each_road_edge_uses_a_cell_within_the_reach_of_its_own_distance_from_the_core_centre():
    # four edges on a line east of the centre (metres): a cell 3 km off an edge in the core serves it; 3 km off an edge beyond does not
    node_x = np.array([0.0, 100.0, 70_000.0, 70_100.0, 0.0, 70_000.0])
    node_y = np.array([0.0, 0.0, 0.0, 0.0, 3_000.0, 3_000.0])
    net = SimpleNamespace(a_from=np.array([0, 1, 2, 3]), a_to=np.array([1, 0, 3, 2]), node_x=node_x, node_y=node_y, n_edges=2,
                          xy=lambda lon, lat: (np.zeros(1), np.zeros(1)), node_pos=lambda ids: np.asarray(ids, np.int64))
    fake = SimpleNamespace(net=net, meta={}, tt_table=SimpleNamespace(cell_ids=np.array([7, 8], np.int64)))
    cells = pd.DataFrame({"mode": ["truck", "truck"], "h3_r9": [7, 8], "node": [4, 5]})
    run.Prepared._cover(fake, cells)
    assert fake.cell_cov[0].tolist() == [0, -1]               # edge 0 (core) takes cell 7; edge 1 (beyond) is left without a cell
    assert fake.edge_r_m.round(0).tolist() == [50.0, 70_050.0]


def test_the_needs_outside_the_table_are_split_by_the_part_each_began_in():
    sim = _sim()
    ag = state.Agents(3)
    ag.local[:] = False
    ag.status[:] = state.OVERFLOW
    ag.needed[:] = True
    ag.t_need[:] = 100.0
    ag.need_cov[:] = False
    ag.need_edge[:] = [0, 2, 3]                        # arcs: edge 0, then both arcs of edge 1
    ag.t_end[:] = 900.0
    sim.agents, sim.tt.agents = ag, ag
    sim.t_final = 3600.0
    sim.prep.edge_r_m = np.array([1_000.0, run.CORE_M + 1.0] + [0.0] * (sim.prep.net.n_edges - 2))
    _, s = run._metrics(sim)
    assert s["needs_outside_table_in_core"] == 1 and s["needs_outside_table_beyond_core"] == 2


# ---- a task holds one input set at a time --------------------------------------------------------------------------------


def test_a_task_lets_go_of_the_last_input_set_before_it_builds_the_next(tmp_path, monkeypatch):
    from sim_toy import toy_inputs

    d = tmp_path / "in"
    run.save_inputs(toy_inputs(), str(d))
    rows = grid.grid_rows(("A3",), ["none"], 2, 5)
    for r in rows:
        r.update(inputs_dir=str(d), out_dir=str(tmp_path / "out"), inputs_version="toy", hours=1.0, start_h=10.0)
    live, seen = [], []
    real = run.Prepared

    class Counted(real):
        def __init__(self, *a, **k):
            gc.collect()
            seen.append(sum(r() is not None for r in live))
            super().__init__(*a, **k)
            live.append(weakref.ref(self))

    monkeypatch.setattr(grid.run_mod, "Prepared", Counted)
    grid._CACHE.clear()
    out = grid.apply_runs(pd.DataFrame(rows))
    assert (out["status"] == "ok").all() and seen == [0, 0]   # the first set is gone before the second is built


# ---- how far a trip end was snapped to the graph ------------------------------------------------------------------------


def test_the_snap_distances_are_summarised_by_mode_and_part_weighted_by_trips():
    ends = pd.DataFrame({"mode": ["truck"] * 4 + ["ev"] * 2, "part": ["core", "core", "ring", "ring", "core", "ring"],
                         "km": [0.5, 3.0, 12.0, 30.0, 0.2, 6.0], "trips": [10.0, 10.0, 5.0, 5.0, 1.0, 3.0]})
    t = inputs.snap_summary(ends, limits_km=(2, 5, 10, 25))
    r = t.loc[("truck", "ring")]
    assert r["trip_ends"] == 10.0 and r["over_10_km"] == pytest.approx(1.0) and r["over_25_km"] == pytest.approx(0.5)
    assert t.loc[("truck", "core"), "over_2_km"] == pytest.approx(0.5) and t.loc[("truck", "core"), "median_km"] == pytest.approx(0.5)
    assert t.loc[("ev", "ring"), "p95_km"] == pytest.approx(6.0)


def test_the_snap_distance_of_a_trip_end_is_from_its_cell_centre_to_its_node_and_a_point_of_entry_is_left_out():
    dem = pd.DataFrame({"segment": ["T1", "E4"], "origin_h3_r9": [1, 2], "dest_h3_r9": [3, 9], "origin_node": [100, 101], "dest_node": [102, 103],
                        "trips": [2.0, 1.0]})
    nodes = pd.DataFrame({"id": [100, 101, 102, 103], "lon": [-87.63, -87.63, -87.63 + 10 / 83.0, -87.0], "lat": [41.88] * 4})
    centres = lambda c: (np.full(len(c), -87.63), np.full(len(c), 41.88))  # noqa: E731
    e = inputs.snap_distances(dem, nodes, centres, core_m=ring.CORE_MI * 1609.344, lon0=-87.63, lat0=41.88, skip_cells={9})
    assert len(e) == 3                                         # the destination of the second trip is a point of entry
    assert e["km"].round(0).tolist() == [0.0, 0.0, 10.0] and e["mode"].tolist() == ["truck", "ev", "truck"]
    assert e["end"].tolist() == ["origin", "origin", "destination"]
    assert (e["part"] == "core").all() and e["trips"].tolist() == [2.0, 1.0, 2.0]


def test_a_trip_with_no_destination_cell_has_no_end_there_and_64_bit_cells_stay_exact():
    cell = 617700169958293503                                   # a res 9 cell: a float would round its low bits
    dem = pd.DataFrame({"segment": ["E4"], "origin_h3_r9": pd.array([cell], dtype="Int64"), "dest_h3_r9": pd.array([None], dtype="Int64"),
                        "origin_node": pd.array([100], dtype="Int64"), "dest_node": pd.array([None], dtype="Int64"), "trips": [1.0]})
    nodes = pd.DataFrame({"id": [100], "lon": [-87.63], "lat": [41.88]})
    seen = []
    centres = lambda c: seen.append(list(c)) or (np.full(len(c), -87.63), np.full(len(c), 41.88))  # noqa: E731
    e = inputs.snap_distances(dem, nodes, centres, core_m=1e5, lon0=-87.63, lat0=41.88)
    assert len(e) == 1 and e["end"].tolist() == ["origin"] and seen == [[cell]]


def test_a_trip_end_whose_cell_has_no_centre_is_left_out_and_counted():
    dem = pd.DataFrame({"segment": ["E3", "E3"], "origin_h3_r9": [1, 2], "dest_h3_r9": [1, 1], "origin_node": [100, 100], "dest_node": [100, 100],
                        "trips": [2.0, 3.0]})
    nodes = pd.DataFrame({"id": [100], "lon": [-87.63], "lat": [41.88]})
    centres = lambda c: (np.where(np.asarray(c) == 2, np.nan, -87.63), np.where(np.asarray(c) == 2, np.nan, 41.88))  # noqa: E731
    e = inputs.snap_distances(dem, nodes, centres, core_m=1e5, lon0=-87.63, lat0=41.88)
    assert len(e) == 3 and e.attrs["no_centre_trips"] == 3.0   # the origin of the second trip is no valid cell
