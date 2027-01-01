"""Staging of runs: the digests that decide whether a stage is done again, and the stage that is read instead of run."""
import json

import pandas as pd

from chicago.sim import stage


class _Fs:
    def mkdirs(self, p):
        import os

        os.makedirs(p, exist_ok=True)


class _Db:
    fs = _Fs()


def _stager(tmp_path, force=False):
    return stage.Stager(spark=None, dbutils=_Db(), inp_dir=str(tmp_path / "inp"), sim_hours=24, force=force)


def test_the_inputs_digest_changes_when_a_file_of_the_inputs_changes_size_and_ignores_markers(tmp_path):
    inp = tmp_path / "inp"
    inp.mkdir()
    (inp / "a.parquet").write_bytes(b"x" * 10)
    s = _stager(tmp_path)
    d1 = s.inputs_digest()
    (inp / "_SUCCESS").write_bytes(b"")
    assert s.inputs_digest() == d1
    (inp / "a.parquet").write_bytes(b"x" * 11)
    assert s.inputs_digest() != d1


def test_a_stage_with_the_same_code_inputs_parameters_and_seeds_is_read_from_the_volume_not_run(tmp_path, capsys):
    (tmp_path / "inp").mkdir()
    s = _stager(tmp_path)
    out = tmp_path / "out"
    out.mkdir()
    rows = [{"run_id": "r0", "seed": 1}]
    manifest = pd.DataFrame({"run_id": ["r0"], "status": ["ok"], "n_agents_peak": [3]})
    manifest.to_parquet(out / "manifest.parquet")
    digest, _, _ = s.code_digest()
    json.dump({"rows": [["r0", 1]], "params": {"a": 1}, "per_row": {}, "inputs": s.inputs_digest(), "code": digest}, open(out / "stage_stamp.json", "w"))
    got, secs = s.stage("calibration", rows, str(out), {"a": 1})
    assert secs is None and got["run_id"].tolist() == ["r0"] and "read, not run again" in capsys.readouterr().out


def test_a_stage_whose_parameters_changed_is_not_read_back(tmp_path):
    (tmp_path / "inp").mkdir()
    s = _stager(tmp_path)
    s.run_grid = lambda rows, out_dir, params, per_row=None, max_parallel=None: (pd.DataFrame({"run_id": ["r0"], "status": ["ok"], "n_agents_peak": [5], "out_dir": [out_dir]}), 1.0)
    out = tmp_path / "out"
    out.mkdir()
    pd.DataFrame({"run_id": ["old"], "status": ["ok"], "n_agents_peak": [1]}).to_parquet(out / "manifest.parquet")
    json.dump({"rows": [["r0", 1]], "params": {"a": 1}, "per_row": {}, "inputs": s.inputs_digest(), "code": s.code_digest()[0]}, open(out / "stage_stamp.json", "w"))
    got, secs = s.stage("grid", [{"run_id": "r0", "seed": 1}], str(out), {"a": 2})
    assert secs == 1.0 and got["run_id"].tolist() == ["r0"]


def test_a_grid_wider_than_its_limit_runs_in_waves_of_at_most_that_many_runs(tmp_path):
    (tmp_path / "inp").mkdir()
    s = _stager(tmp_path)
    waves = []

    def wave(rows, out_dir, params, per_row=None, progress_every_s=60, label=""):
        waves.append([r["run_id"] for r in rows])
        return pd.DataFrame({"run_id": [r["run_id"] for r in rows], "status": "ok", "n_agents_peak": 1, "out_dir": out_dir})

    s._run_wave = wave
    s.ship_code = lambda: "c"
    rows = [{"run_id": f"r{k}", "seed": k} for k in range(5)]
    manifest, secs = s.run_grid(rows, str(tmp_path / "out"), {}, max_parallel=2)
    assert waves == [["r0", "r1"], ["r2", "r3"], ["r4"]] and manifest["run_id"].tolist() == [f"r{k}" for k in range(5)]
    waves.clear()
    s.run_grid(rows, str(tmp_path / "out"), {})
    assert len(waves) == 1
