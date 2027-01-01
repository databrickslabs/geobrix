"""The causes of an overflow tracked over the whole need, the noise of one day measured on the gaps, the kept point of the band,
the memory handed back before an input set is built, and 64-bit cell ids kept exact through a tract lookup (synthetic data)."""
import numpy as np
import pandas as pd
import pytest

from chicago import demand
from chicago.sim import calibrate, grid, run, state
from test_sim_needs import _one, _sim

# ---- the causes of an overflow, over the whole life of the need ---------------------------------------------------------


def _step_until_out(sim, ag, t=120.0, dt=30.0, limit=4000):
    """Look each step as the loop does (arrivals, needs, overflow) while the truck's hours run out; it does not move."""
    for _ in range(limit):
        if ag.status[0] == state.OVERFLOW:
            return t
        ag.d_s[0] += dt
        t += dt
        sim.t_now = t
        sim._stranded(t)
        sim._arrivals(t)
        sim._needs(t, 1)
        sim._overflow(t)
    raise AssertionError("the truck never ran out")


def _summary(sim, t):
    sim.t_final = t + 30.0
    return run._metrics(sim)[1]


def test_a_truck_that_only_ever_saw_full_sites_counts_as_all_full_not_as_out_of_reach():
    # the reviewer's probe: 60 minutes left, every place held; at its first look sites are in reach, at its last look none is
    sim = _sim(arm="A3")
    ag = _one(sim, state.TRUCK, 2 * 3, d_s=10.0 * 3600.0)
    sim.res.held[:] = sim.prep.sites.cap
    sim._needs(120.0, 1)
    t = _step_until_out(sim, ag)
    s = _summary(sim, t)
    assert s["overflow_trucks"] == 1
    assert s["overflow_all_full"] == 1 and s["overflow_no_candidate"] == 0 and s["overflow_offered_not_served"] == 0


def test_a_vehicle_that_never_had_a_site_of_its_kind_in_reach_counts_as_out_of_reach():
    sim = _sim(arm="A3")
    ag = _one(sim, state.EV, 2 * 3, soc=0.0)                  # no charge above its reserve: no charger in reach at any look
    sim._needs(120.0, 1)
    sim._overflow(120.0)
    assert ag.status[0] == state.OVERFLOW
    s = _summary(sim, 120.0)
    assert s["overflow_no_candidate"] == 1 and s["overflow_all_full"] == 0


@pytest.mark.parametrize("arm", ["A0", "A2"])
def test_in_a_nearest_site_arm_a_truck_sent_to_full_sites_counts_as_turned_away(arm):
    sim = _sim(arm=arm)
    ag = _one(sim, state.TRUCK, 2 * 3, d_s=9.5 * 3600.0)     # 90 minutes left: it reaches the sites it is sent to
    sim.bg_occ[:] = np.where(sim.prep.sites.kind == state.TRUCK, sim.prep.sites.cap, 0)
    sim._hour_start = lambda hour: None                      # keep every truck place taken
    sim._needs(120.0, 1)
    assert ag.offered[0]                                     # the nearest rule offers a site whether or not it has room
    t = _step_until_out(sim, ag)
    s = _summary(sim, t)
    assert ag.tries[0] >= 1
    assert s["overflow_offered_not_served"] == 1 and s["overflow_turned_away"] == 1 and s["overflow_ran_out_on_way"] == 0
    assert s["overflow_all_full"] == 0 and s["overflow_no_candidate"] == 0


def test_the_causes_of_overflow_add_up_and_each_is_read_from_the_need_not_from_its_last_look():
    sim = _sim()
    ag = state.Agents(5)
    ag.local[:] = False
    ag.status[:] = state.OVERFLOW
    ag.needed[:] = True
    ag.t_need[:] = 100.0
    ag.need_cov[:] = True
    ag.t_end[:] = 900.0
    ag.offered[:] = [False, False, False, True, True]
    ag.reach_ever[:] = [False, True, True, True, True]
    ag.full_ever[:] = [False, True, True, False, False]
    ag.cap_room[:] = [False, False, True, False, False]
    ag.tries[:] = [0, 0, 0, 2, 0]
    sim.agents, sim.tt.agents = ag, ag
    sim.t_final = 3600.0
    _, s = run._metrics(sim)
    assert s["overflow_no_candidate"] == 1 and s["overflow_all_full"] == 2 and s["overflow_cap_room"] == 1
    assert s["overflow_turned_away"] == 1 and s["overflow_ran_out_on_way"] == 1 and s["overflow_offered_not_served"] == 2
    assert s["overflow_no_candidate"] + s["overflow_all_full"] + s["overflow_offered_not_served"] == s["overflow_trucks"] + s["overflow_evs"] == 5
    assert s["overflow_full_sites"] == s["overflow_all_full"] + s["overflow_turned_away"] == 3


def test_an_ev_whose_only_open_charger_with_room_lies_beyond_its_detour_cap_is_marked():
    sim = _sim(arm="A3", ev_detour_max_min=0.5)
    s = sim.prep.sites
    near = int(np.flatnonzero(s.out_id == 21)[0])
    s.open[near] = False                                     # the nearest charger is offline; the other lies minutes further
    ag = _one(sim, state.EV, 2 * 7, soc=0.2)
    sim._needs(120.0, 1)
    assert not ag.offered[0] and ag.reach_ever[0] and ag.full_ever[0] and ag.cap_room[0]


def test_a_service_closes_the_need_and_clears_what_it_saw():
    sim = _sim(arm="A3")
    ag = _one(sim, state.TRUCK, 2 * 3, d_s=10.0 * 3600.0)
    sim.res.held[:] = sim.prep.sites.cap
    sim._needs(120.0, 1)
    assert ag.reach_ever[0] and ag.full_ever[0]
    sim.res.held[:] = 0
    ag.target_site[:] = 0
    sim._begin_service(np.array([0]), 600.0, immediate=True)
    assert not ag.reach_ever[0] and not ag.full_ever[0] and not ag.cap_room[0] and not ag.offered[0]


# ---- the noise of one day, measured on the gaps ------------------------------------------------------------------------


def _reps(diffs_e, diffs_m):
    n = len(diffs_e)
    first = pd.DataFrame({"m": np.arange(n) / 10.0, "b": 1.0, "gap_evening": 0.01, "gap_morning": -0.01})
    second = first.assign(gap_evening=0.01 + np.asarray(diffs_e), gap_morning=-0.01 + np.asarray(diffs_m))
    return first, second


def test_the_noise_of_a_level_is_measured_on_the_gaps_of_pairs_run_with_two_seeds():
    first, second = _reps([0.01, -0.01, 0.01, -0.01, 0.01], [0.01, 0.01, -0.01, -0.01, 0.01])
    nz = calibrate.gap_noise(first, second)
    assert nz["n"] == 5 and nz["dof"] == 10 and nz["basis"] == "seed gaps"
    # each difference of two seeds has twice the variance of one: sigma^2 = mean(d^2) / 2
    assert nz["sigma"] == pytest.approx(0.01 / np.sqrt(2))
    assert nz["sigma_evening"] == pytest.approx(0.01 / np.sqrt(2)) and nz["sigma_morning"] == pytest.approx(0.01 / np.sqrt(2))
    # the band of one parameter at 95%: a rise of the objective of 3.84 sigma^2
    assert nz["threshold"] == pytest.approx(3.841459 * 0.01 ** 2 / 2, rel=1e-5)
    lo, hi = nz["sigma_interval"]
    assert lo < nz["sigma"] < hi
    assert len(nz["diffs"]) == 5 and nz["diffs"][0] == pytest.approx((0.01, 0.01))


def test_with_no_pair_run_twice_the_threshold_is_the_convention_and_says_so():
    first, _ = _reps([0.01], [0.01])
    nz = calibrate.gap_noise(first, first.iloc[0:0])
    assert nz["n"] == 0 and nz["basis"] == "convention" and nz["threshold"] == calibrate.PIN_RISE


def _plane(ms, bs, slope=0.10, rise_m=0.5, spread=0.02):
    """Gaps that are straight lines in the load share, zero at b = 1 - rise_m * m (so each row's best lies on that line)."""
    rows = []
    for m in ms:
        for b in bs:
            g = slope * (b - (1.0 - rise_m * m))
            rows.append({"m": m, "b": b, "gap_evening": g + spread * m, "gap_morning": g - spread * m})
    t = pd.DataFrame(rows)
    t["objective"] = t["gap_evening"] ** 2 + t["gap_morning"] ** 2
    return t


def test_the_line_profile_gives_each_cordon_share_its_own_best_load_share_and_the_gaps_there():
    t = _plane([0.1, 0.2], [0.88, 1.0, 1.12])
    lp = calibrate.line_profile(t)
    assert lp.loc[0.2, "b_star"] == pytest.approx(0.90)
    assert lp.loc[0.2, "gap_evening"] == pytest.approx(0.004) and lp.loc[0.2, "gap_morning"] == pytest.approx(-0.004)
    assert lp.loc[0.2, "objective"] == pytest.approx(2 * 0.004 ** 2)
    assert calibrate.best_over(t).to_dict() == pytest.approx(lp["objective"].to_dict())


def test_the_kept_point_is_the_line_profile_point_at_the_upper_end_of_the_band_with_its_load_share_range():
    t = _plane([0.01, 0.1, 0.2, 0.4], [0.88, 1.0, 1.12], spread=0.05)
    bd = calibrate.band(t, rise=5e-4)
    assert bd["supported"] == (0.01, 0.2)
    m, b = bd["kept"]
    assert m == 0.2 and b == pytest.approx(0.90)
    assert bd["kept_gaps"] == pytest.approx((0.01, -0.01))
    lo, hi = bd["b_band"]
    assert lo < b < hi
    # at each end of the range the line's objective is the best plus the threshold
    lp = calibrate.line_profile(t)
    for x in (lo, hi):
        assert calibrate.line_objective(lp.loc[0.2], x) == pytest.approx(float(lp["objective"].min()) + 5e-4)


def test_a_run_at_the_kept_point_is_checked_against_the_line_by_the_noise_of_a_second_seed():
    ok = calibrate.verify_point((0.01, -0.01), (0.01 + 0.005, -0.01 - 0.004), sigma=0.005)
    assert ok["pass"] and ok["chi2"] == pytest.approx((0.005 ** 2 + 0.004 ** 2) / (2 * 0.005 ** 2))
    bad = calibrate.verify_point((0.01, -0.01), (0.06, -0.01), sigma=0.005)
    assert not bad["pass"] and bad["limit"] == pytest.approx(9.2103, rel=1e-4)


# ---- memory: the last input set is handed back before the next is built -----------------------------------------------


def test_a_task_hands_the_memory_back_after_clearing_the_cache_and_before_it_builds(monkeypatch):
    seen = []
    grid._CACHE.clear()
    grid._CACHE[("old", "resolved")] = "the last set"
    monkeypatch.setattr(grid.run_mod, "trim_memory", lambda: seen.append(("trim", dict(grid._CACHE))))

    class _P:
        demand = "rows"

        def __init__(self, raw, consume=False, inventory="resolved"):
            seen.append(("build", dict(grid._CACHE)))

    monkeypatch.setattr(grid.run_mod, "Prepared", _P)
    monkeypatch.setattr(grid.run_mod, "load_inputs", lambda path, lazy=False: {})
    grid._prepared("new", "resolved")
    assert [k for k, _ in seen][:2] == ["trim", "build"] and seen[0][1] == {} and seen[1][1] == {}
    grid._CACHE.clear()


def test_the_memory_trim_is_safe_where_the_c_library_has_no_trim(monkeypatch):
    import ctypes

    def no_lib(name):
        raise OSError(name)

    monkeypatch.setattr(ctypes, "CDLL", no_lib)
    run.trim_memory()                                        # no error where libc.so.6 is missing (macOS, Windows)


# ---- cell ids kept exact through a tract lookup --------------------------------------------------------------------------


def test_a_cell_id_looked_up_by_tract_stays_exact_where_some_tracts_have_no_cell():
    h3 = pytest.importorskip("h3")
    rng = np.random.default_rng(3)
    cells = [int(h3.str_to_int(h3.latlng_to_cell(41.0 + rng.random(), -88.0 + rng.random(), 9))) for _ in range(200)]
    tracts = pd.DataFrame({"tract": [f"t{k}" for k in range(200)], "cell": np.array(cells, dtype=np.int64)})
    df = pd.DataFrame({"pickup": ["t0", "nowhere", "t7", "t199"], "dropoff": ["t5", "t1", "gone", "t3"], "n": [1, 2, 3, 4]})
    lookup = dict(zip(tracts["tract"], tracts["cell"]))
    # what Series.map does: a missing tract turns the column into float64, and each res-9 id comes back one too high
    old = df.assign(o=df["pickup"].map(lookup)).dropna(subset=["o"]).astype({"o": "int64"})
    assert (old["o"].to_numpy() - np.array([cells[0], cells[7], cells[199]])).tolist() == [1, 1, 1]
    out = demand.attach_cells(df, lookup, [("pickup", "o_cell"), ("dropoff", "d_cell")])
    assert out["o_cell"].dtype == np.int64 and out["d_cell"].dtype == np.int64
    assert out["n"].tolist() == [1, 4]                       # a row whose pickup or dropoff has no cell is dropped
    assert out["o_cell"].tolist() == [cells[0], cells[199]] and out["d_cell"].tolist() == [cells[5], cells[3]]
    assert all(h3.is_valid_cell(h3.int_to_str(int(c))) for c in out["o_cell"])


def test_a_level_the_window_of_the_runs_does_not_cover_is_left_out_of_the_noise_the_lines_and_the_check():
    first, second = _reps([0.01, -0.01, 0.01, -0.01, 0.01], [0.0] * 5)
    first["gap_morning"], second["gap_morning"] = np.nan, np.nan          # a short run from 16:00 has no morning
    nz = calibrate.gap_noise(first, second)
    assert nz["dof"] == 5 and nz["sigma"] == pytest.approx(0.01 / np.sqrt(2)) and np.isnan(nz["sigma_morning"])
    t = _plane([0.01, 0.1, 0.2, 0.4], [0.88, 1.0, 1.12], spread=0.05).assign(gap_morning=np.nan)
    t["objective"] = t["gap_evening"] ** 2
    bd = calibrate.band(t, rise=5e-4)
    # one level alone is met exactly at every cordon share, so the whole grid is in the band and its top is kept, at b = 1 - m
    assert bd["kept"] == pytest.approx((0.4, 0.6)) and np.isnan(bd["kept_gaps"][1])
    assert bd["kept_gaps"][0] == pytest.approx(0.0, abs=1e-12) and bd["b_band"][0] < bd["kept"][1] < bd["b_band"][1]
    ok = calibrate.verify_point((0.0, np.nan), (0.004, np.nan), sigma=0.005)
    assert ok["pass"] and ok["chi2"] == pytest.approx(0.004 ** 2 / (2 * 0.005 ** 2)) and ok["limit"] == pytest.approx(6.6349, rel=1e-4)
