"""The stored calibration: which fit a run reads, and what it says when there is none."""
import numpy as np
import pandas as pd
import pytest

from chicago.sim import calfit


def _row(fit_id, at, digest="d1", version="v3", start=0.0, hours=24.0, cordon=0.6):
    return {"fit_id": fit_id, "fitted_at": pd.Timestamp(at), "inputs_version": version, "inputs_digest": digest, "start_h": start, "hours": hours, "cordon_mean": cordon,
            "bg_share": 0.7, "held_out": "[]"}


def test_the_newest_fit_of_the_same_inputs_and_window_is_read():
    rows = pd.DataFrame([_row("a", "2026-12-30", cordon=0.4), _row("b", "2026-12-31", cordon=0.6), _row("c", "2027-01-01", start=16.0, hours=8.0, cordon=0.2)])
    got = calfit.choose(rows, inputs_version="v3", inputs_digest="d1", start_h=0.0, hours=24.0)
    assert got["fit_id"] == "b" and got["cordon_mean"] == 0.6


def test_no_fit_of_the_window_says_which_notebook_to_run():
    rows = pd.DataFrame([_row("a", "2026-12-30", start=16.0, hours=8.0)])
    with pytest.raises(ValueError, match="09a_calibration"):
        calfit.choose(rows, inputs_version="v3", inputs_digest="d1", start_h=0.0, hours=24.0)


def test_a_fit_made_before_the_inputs_changed_is_refused_with_the_fix():
    rows = pd.DataFrame([_row("a", "2026-12-30", digest="old")])
    with pytest.raises(ValueError, match="changed after the calibration a was fitted"):
        calfit.choose(rows, inputs_version="v3", inputs_digest="new", start_h=0.0, hours=24.0)


def test_a_fit_becomes_a_row_with_its_provenance_and_the_held_out_frame_comes_back():
    held = pd.DataFrame({"r": [0.1], "mae": [0.3], "bias": [0.0], "sites": [4], "site_hours": [40]}, index=["agents alone"])
    cal = {"notebook": "09a_calibration", "start_h": 0.0, "hours": 24.0, "cordon_mean": 0.6, "bg_share": 0.7, "attract_public_min": 30.0, "obs_rise": 200.0, "fit_sites": 30,
           "held_out_sites": 20, "seed": 7, "cal_means": [0.2, 0.6], "candidates": pd.DataFrame({"m": [0.2, 0.6], "sim_rise": [1.0, 2.0]}), "held_out": held, "cal_runs": ["cal20-A3-r00"]}
    row = calfit.to_row(cal, inputs_version="v3", inputs_digest="d1", code_digest="c1", fitted_at="2026-12-31T12:00:00Z")
    assert row["fit_id"].startswith("09a_calibration-20261231T120000") and row["inputs_digest"] == "d1" and row["hours"] == 24.0
    assert np.isclose(pd.read_json(row["candidates"])["sim_rise"].sum(), 3.0)
    r = calfit.choose(pd.DataFrame([row]), inputs_version="v3", inputs_digest="d1", start_h=0.0, hours=24.0)
    assert pd.DataFrame(__import__("json").loads(r["held_out"]))["r"].tolist() == [0.1]


def test_the_profile_of_the_sites_keeps_the_64_bit_ids_that_a_float_column_would_round(tmp_path):
    big = 7_000_000_000_000_000_001                     # not a number a double can hold
    occ = pd.DataFrame({"level": ["site", "site", "class"], "site_id": pd.array([big, big, None], dtype="Int64"), "site_class": ["public_parking"] * 3,
                        "hour": [0, 1, 0], "p_mean": [0.5, 0.6, 0.4], "in_sample": [True, True, False]})
    occ.to_parquet(tmp_path / "occupancy.parquet", index=False)
    prof = calfit.profile(str(tmp_path))
    assert prof["site_id"].tolist() == [big, big] and prof["p_profile"].tolist() == [0.5, 0.6] and prof["hour"].tolist() == [0, 1]


def test_a_fit_is_written_as_a_file_and_the_newest_one_of_the_folder_is_read_back(tmp_path):
    folder = str(tmp_path / "sim_calibration")
    held = pd.DataFrame({"r": [0.1], "mae": [0.3], "bias": [0.0], "sites": [4], "site_hours": [40]}, index=["agents alone"])
    base = {"notebook": "09a_calibration", "start_h": 0.0, "hours": 24.0, "bg_share": 0.7, "attract_public_min": 30.0, "obs_rise": 200.0, "fit_sites": 30, "held_out_sites": 20, "seed": 7,
            "cal_means": [0.2, 0.6], "candidates": pd.DataFrame({"m": [0.2, 0.6], "sim_rise": [1.0, 2.0]}), "held_out": held, "cal_runs": ["cal20-A3-r00"]}
    for cordon, at in ((0.4, "2026-12-30T10:00:00Z"), (0.6, "2026-12-31T10:00:00Z")):
        calfit.save(folder, calfit.to_row({**base, "cordon_mean": cordon}, inputs_version="v3", inputs_digest="d1", code_digest="c1", fitted_at=at))
    got = calfit.latest(folder, inputs_version="v3", inputs_digest="d1", start_h=0.0, hours=24.0)
    assert got["cordon_mean"] == 0.6 and got["held_out_frame"].loc["agents alone", "r"] == 0.1 and got["fitted_at"] == pd.Timestamp("2026-12-31T10:00:00")
    with pytest.raises(ValueError, match="No calibration is stored"):
        calfit.latest(str(tmp_path / "none"), inputs_version="v3", inputs_digest="d1", start_h=0.0, hours=24.0)
