"""The grids of a calibration share runs (the finer grid reads the coarse grid's pair, a replicate is run once) and FAF5's share at each assumption."""
import zipfile

import numpy as np
import pandas as pd
import pytest

from chicago.sim import calfit, calibrate
from test_sim_round4 import _fake_fit_band

# ---- a pair the coarse grid ran is read by the finer grid, not run again ------------------------------------------------------


class _Stager:
    """Records the run ids of each stage it is asked to run."""

    def __init__(self):
        self.staged = []

    def stage(self, name, rows, out_dir, params, per_row=None, max_parallel=None):
        self.staged.append((out_dir, [r["run_id"] for r in rows]))


def _real_fit(monkeypatch):
    """Everything `calfit.fit` reads from the Volume and the session is replaced by a small fixed one; its own logic runs."""
    win = pd.DataFrame({"site_id": [2, 4] * 24, "hour": [h for h in range(24) for _ in (0, 1)], "p_obs": 0.6})
    monkeypatch.setattr(calfit, "window", lambda spark, inp_dir, sites_r, start_h, hours: (win, win.iloc[0:0]))
    monkeypatch.setattr(calfit, "truck_capacity", lambda sites_r: pd.Series({2: 10, 4: 10}))
    monkeypatch.setattr(calfit, "hourly", lambda run_dir, cap: run_dir)          # a run is its folder; `levels` reads the folder name
    monkeypatch.setattr(calfit, "profile", lambda inp_dir: pd.DataFrame({"site_id": [2, 4], "hour": [0, 0], "p_profile": 0.5}))
    monkeypatch.setattr(calibrate, "levels", lambda obs, sim=None, col="p": ({"evening": 0.62, "morning": 0.66} if isinstance(sim, str) else {"evening": 0.607, "morning": 0.657}))


def test_a_pair_the_coarse_grid_ran_is_read_from_its_folder_by_the_finer_grid_and_not_run_again(monkeypatch, capsys):
    _real_fit(monkeypatch)
    stager, reuse = _Stager(), {(0.1, 1.0): "/o/cal/c10b100-A3-r00"}
    cal = calfit.fit(stager, None, inp_dir="/i", out_dir="/o/fine", run_params={"start_h": 0, "hours": 24}, cal_means=(0.05, 0.1), cal_bg=(0.88, 1.0),
                     seed=1, sites_r=None, notebook="t", check_held=False, reuse=reuse)
    (out_dir, ran), = stager.staged
    assert out_dir == "/o/fine/cal" and sorted(ran) == ["c05b088-A3-r00", "c05b100-A3-r00", "c10b088-A3-r00"]   # three of the four pairs run
    run_dir = {(float(r.m), float(r.b)): r.run_dir for r in cal["candidates"].itertuples()}
    assert run_dir[(0.1, 1.0)] == "/o/cal/c10b100-A3-r00"                    # the fit reads the earlier run where it is
    assert run_dir[(0.05, 1.0)] == "/o/fine/cal/c05b100-A3-r00" and len(run_dir) == 4
    assert "1 pair(s) of this grid ran in an earlier grid with the same seed" in capsys.readouterr().out


def test_with_nothing_to_reuse_every_pair_of_the_grid_runs(monkeypatch):
    _real_fit(monkeypatch)
    stager = _Stager()
    calfit.fit(stager, None, inp_dir="/i", out_dir="/o", run_params={"start_h": 0, "hours": 24}, cal_means=(0.05, 0.1), cal_bg=(0.88, 1.0),
               seed=1, sites_r=None, notebook="t", check_held=False)
    assert len(stager.staged[0][1]) == 4


def test_the_finer_grid_is_handed_every_run_of_the_coarse_grid_to_read(monkeypatch):
    seen = []
    fit, calls = _fake_fit_band(lambda m, b: ((b - 1.03) + 1.0 * max(m - 0.1, 0.0), (b - 1.03)), second=lambda m, b: 0.004)
    monkeypatch.setattr(calfit, "fit", lambda *a, reuse=None, **k: seen.append(reuse) or fit(*a, **k))
    monkeypatch.setattr(calfit, "held_at", lambda *a: None)
    calfit.fit_pinned(None, None, out_dir="/o", cal_means=(0.1, 0.2, 0.4, 0.6), cal_bg=(0.75, 1.0, 1.25), cal_floor=0.01,
                      faf_share=lambda: (0.37, pd.DataFrame()), run_params={}, seed=1, sites_r=None, notebook="t", inp_dir="/i")
    assert seen[0] is None and len(seen[1]) == 12                              # the coarse grid reads none, the finer one its twelve
    assert seen[1][(0.1, 1.0)] == "/o/cal/c10b100-A3-r00" and seen[1][(0.6, 1.25)] == "/o/cal/c60b125-A3-r00"


# ---- a pair the coarse grid ran twice is not run a third time by the finer grid -----------------------------------------------


def test_a_pair_the_coarse_grid_ran_with_a_second_seed_is_left_out_of_the_replicates_of_the_finer_grid(monkeypatch):
    fit, calls = _fake_fit_band(lambda m, b: ((b - 1.03) + 1.0 * max(m - 0.1, 0.0), (b - 1.03)), second=lambda m, b: 0.004)
    monkeypatch.setattr(calfit, "fit", lambda *a, reuse=None, **k: fit(*a, **k))
    monkeypatch.setattr(calfit, "held_at", lambda *a: None)
    cal = calfit.fit_pinned(None, None, out_dir="/o", cal_means=(0.1, 0.2, 0.4, 0.6), cal_bg=(0.75, 1.0, 1.25), cal_floor=0.01,
                            faf_share=lambda: (0.37, pd.DataFrame()), run_params={}, seed=1, sites_r=None, notebook="t", inp_dir="/i",
                            coarse_replicates=((0.1, 1.0), (0.2, 1.0)))
    assert calls[0][3] == ((0.1, 1.0), (0.2, 1.0))
    assert calls[1][3] == ((0.01, 1.0), (0.05, 1.0), (0.15, 1.0))              # the fine grid's four, less (0.1, 1.0) the coarse grid ran twice
    assert cal["seed_noise"]["n"] == 5 and len(cal["seed_noise_reps"]) == 5    # each pair counts once in the noise


# ---- the FAF5 share at each assumed speed and miles inside the region -------------------------------------------------------


def _faf_zip(tmp_path, rows):
    p = tmp_path / "faf.zip"
    with zipfile.ZipFile(p, "w") as z:
        z.writestr("f.csv", pd.DataFrame(rows).to_csv(index=False))
    return str(p)


def test_the_faf5_share_is_given_at_each_speed_and_each_distance_inside_the_region(tmp_path):
    # one flow of 600 miles (6.0 million ton-miles over 10 thousand tons) into the Illinois zone, by truck, and flows the share leaves out
    rows = [{"dms_orig": 1, "dms_dest": 171, "dms_mode": 1, "tons_2024": 10.0, "tmiles_2024": 6.0},
            {"dms_orig": 171, "dms_dest": 181, "dms_mode": 1, "tons_2024": 99.0, "tmiles_2024": 1.0},    # within the zones
            {"dms_orig": 1, "dms_dest": 171, "dms_mode": 5, "tons_2024": 99.0, "tmiles_2024": 1.0}]      # not by truck
    t = calfit.faf_shares(_faf_zip(tmp_path, rows), member="f.csv")
    assert list(t.columns) == ["speed_mph", "inside_mi", "share"] and len(t) == 9
    assert sorted(set(t["speed_mph"])) == [45.0, 50.0, 55.0] and sorted(set(t["inside_mi"])) == [20.0, 40.0, 60.0]
    for r in t.itertuples():
        hours = (600.0 - r.inside_mi) / r.speed_mph
        assert r.share == pytest.approx(np.mod(hours, 11.0) / 11.0, abs=1e-6)     # the hours used of the last 11-hour limit
    at = t[(t["speed_mph"] == 50.0) & (t["inside_mi"] == 40.0)]["share"].iloc[0]
    assert at == pytest.approx(0.2 / 11.0, abs=1e-6)


def test_the_central_faf5_share_is_the_one_at_the_assumed_speed_and_miles(tmp_path, monkeypatch):
    rows = [{"dms_orig": 1, "dms_dest": 171, "dms_mode": 1, "tons_2024": 10.0, "tmiles_2024": 6.0}]
    z, orig = _faf_zip(tmp_path, rows), calfit.faf_shares
    monkeypatch.setattr(calfit, "faf_shares", lambda faf_zip: orig(faf_zip, member="f.csv"))
    share, table = calfit.faf_basis(z)
    assert share == pytest.approx(0.2 / 11.0, abs=1e-6) and len(table) == 9
    assert (calfit.FAF_SPEED_MPH, calfit.FAF_INSIDE_MI) == (50.0, 40.0)
