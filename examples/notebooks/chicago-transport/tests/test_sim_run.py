"""One run and the grid of runs (synthetic data)."""
import numpy as np
import pandas as pd
import pytest

from chicago.sim import arms, grid, run
from sim_toy import toy_inputs

P = {"arm": "A3", "seed": 11, "shock": "none", "hours": 4.0, "start_h": 10.0}


def test_a_run_is_deterministic_for_a_seed():
    a = run.run_one(P, toy_inputs())["metrics"]
    b = run.run_one(P, toy_inputs())["metrics"]
    assert a == b
    c = run.run_one(dict(P, seed=12), toy_inputs())["metrics"]
    assert set(a) == set(c)


def test_the_metrics_have_the_metric_columns_and_no_nan():
    m = run.run_one(P, toy_inputs())["metrics"]
    assert list(run.METRIC_COLS) == ["overflow", "p95_wait_min", "share_wait_over_30", "idle_site_share", "absorbed_by_ring", "n_agents"]
    for c in run.METRIC_COLS:
        assert c in m and np.isfinite(m[c]), c
    assert m["n_agents"] == 7


def test_the_run_returns_density_site_state_and_parked_tables():
    out = run.run_one(P, toy_inputs())
    assert set(out) >= {"metrics", "density_r9", "density_r10", "site_state", "parked"}
    assert list(out["density_r9"].columns) == ["t", "h3_r9", "n_trucks", "n_evs"]
    assert list(out["density_r10"].columns) == ["t", "h3_r10", "n_trucks", "n_evs"]
    assert list(out["site_state"].columns) == ["t", "site_id", "occupied", "queue", "reserved"]
    assert len(out["density_r9"]) > 0 and len(out["site_state"]) > 0
    slices = out["density_r9"]["t"].nunique()  # a slice is recorded every 5 minutes and has rows when a vehicle is on a road or at a site
    assert 0 < slices <= 4 * 12
    assert out["density_r9"]["t"].min() >= 10 * 3600 and out["density_r9"]["t"].max() < 14 * 3600


def test_every_arm_runs_on_the_toy_network():
    for arm in arms.ARMS:
        m = run.run_one(dict(P, arm=arm), toy_inputs(truck_cap=1, ev_ports=1))["metrics"]
        assert m["n_agents"] == 7 and np.isfinite(m["p95_wait_min"]), arm


def test_agents_that_charge_or_park_leave_a_parked_record_at_their_site():
    out = run.run_one(dict(P, hos0={"T3": 0.9}), toy_inputs(n_trucks=3, n_evs=0))
    pk = out["parked"]
    assert len(pk) >= 1 and set(pk["site_id"]) <= {11, 12}
    assert {"site_id", "cls", "t_start", "t_end", "lon", "lat", "h3_15"} <= set(pk.columns)


def test_the_grid_has_one_row_per_arm_and_replicate_with_distinct_seeds():
    rows = grid.grid_rows(arms.ARMS, ["none"], 20, 1)
    assert len(rows) == 100
    assert len({r["seed"] for r in rows}) == 100
    assert len({r["run_id"] for r in rows}) == 100
    r = [x for x in rows if x["arm"] == "A3" and x["rep"] == 7][0]
    assert r["run_id"] == "none-A3-r07" and r["shock"] == "none"
    assert {r["arm"] for r in rows} == set(arms.ARMS) and {r["rep"] for r in rows} == set(range(20))


def test_apply_runs_returns_one_manifest_row_per_run_and_writes_the_tables(tmp_path):
    inp = toy_inputs()
    d = tmp_path / "in"
    run.save_inputs(inp, str(d))
    rows = grid.grid_rows(("A0", "A3"), ["none"], 2, 5)
    for r in rows:
        r.update(inputs_dir=str(d), out_dir=str(tmp_path / "out"), inputs_version="toy", hours=2.0, start_h=10.0)
    out = grid.apply_runs(pd.DataFrame(rows))
    assert list(out.columns) == [f.split()[0] for f in grid.SCHEMA.split(",")]
    assert len(out) == 4 and (out["status"] == "ok").all()
    for p in out["out_dir"]:
        for name in ("metrics", "density_r9", "density_r10", "site_state"):
            assert (tmp_path / "out" / p.split("/")[-1] / f"{name}.parquet").exists()


def test_a_vehicle_served_and_gone_keeps_the_wait_it_had_not_the_time_to_the_end_of_the_run():
    from types import SimpleNamespace

    from chicago.sim import state as st

    ag = st.Agents(3)
    ag.needed[:] = True
    ag.t_need[:] = 100.0
    ag.served[0] = True                  # served after 120 s in line, then released: its clocks were reset
    ag.wait_s[0] = 120.0
    ag.t_end[:] = np.nan
    ag.t_first_arr[2] = 500.0            # arrived at 500 s and still waiting at the end
    sim = SimpleNamespace(agents=ag, t_final=3600.0)
    idx, w = run._wait_minutes(sim)
    assert list(idx) == [0, 1, 2]
    assert w[0] == pytest.approx(2.0)                   # 120 s
    assert w[2] == pytest.approx((3600.0 - 500.0) / 60.0)
    assert w[1] == pytest.approx((3600.0 - 100.0) / 60.0)   # needed and never arrived: waiting since it needed


def test_a_run_writes_its_progress_to_the_heartbeat_file(tmp_path):
    import json

    hb = tmp_path / "heartbeat.json"
    run.run_one(dict(P, hours=1.0, heartbeat=str(hb)), toy_inputs())
    d = json.loads(hb.read_text())
    assert d["n_steps"] == 120 and d["step"] == 0 and d["elapsed_s"] >= 0


def test_map_runs_returns_the_manifest_of_each_batch(tmp_path):
    rows = grid.grid_rows(["A0"], ["none"], 1, 5)
    pdf = pd.DataFrame(rows).assign(inputs_dir=str(tmp_path / "missing"), out_dir=str(tmp_path / "out"), hours=0.1)
    out = pd.concat(list(grid.map_runs(iter([pdf]))))
    assert list(out.columns) == grid.RUN_COLS and out["status"].tolist() == ["failed"]   # the inputs are missing: a failed row, not an error
    assert (tmp_path / "out" / "none-A0-r00" / "error.txt").exists()


def test_a_bigint_column_with_nulls_keeps_its_64_bit_ids_when_read(tmp_path):
    big = -2221530000000000123          # a float64 cannot hold this: it rounds to a neighbour
    pd.DataFrame({"site_id": pd.array([big, None], dtype="Int64"), "p": [0.5, 0.1]}).to_parquet(tmp_path / "x.parquet")
    d = run._read(str(tmp_path / "x.parquet"))
    assert int(d["site_id"].iloc[0]) == big and pd.isna(d["site_id"].iloc[1])
