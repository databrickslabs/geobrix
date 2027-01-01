"""One run and the grid of runs (synthetic data)."""
import numpy as np
import pandas as pd
import pytest

from chicago.sim import arms, grid, run, state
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
    assert list(run.METRIC_COLS) == ["overflow", "served_share", "p95_wait_min", "mean_wait_min", "share_wait_over_30", "mean_ttp_min", "p95_ttp_min", "idle_site_share",
                                     "absorbed_by_ring", "n_agents"]
    for c in run.METRIC_COLS:
        assert c in m and np.isfinite(m[c]), c
    assert m["n_agents"] == 7


def test_the_run_returns_density_site_state_and_parked_tables():
    out = run.run_one(P, toy_inputs())
    assert set(out) >= {"metrics", "density_r9", "density_r10", "site_state", "parked"}
    assert list(out["density_r9"].columns) == ["t", "h3_r9", "n_trucks", "n_evs", "n_general"]
    assert list(out["density_r10"].columns) == ["t", "h3_r10", "n_trucks", "n_evs", "n_general"]
    assert list(out["site_state"].columns) == ["t", "site_id", "occupied", "queue", "reserved", "agents"]
    assert len(out["density_r9"]) > 0 and len(out["site_state"]) > 0
    slices = out["density_r9"]["t"].nunique()  # a slice is recorded every 5 minutes and has rows when a vehicle is on a road or at a site
    assert 0 < slices <= 4 * 12
    assert out["density_r9"]["t"].min() >= 10 * 3600 and out["density_r9"]["t"].max() < 14 * 3600


def test_every_arm_runs_on_the_toy_network():
    for arm in arms.ARMS:
        m = run.run_one(dict(P, arm=arm), toy_inputs(truck_cap=1, ev_ports=1))["metrics"]
        assert m["n_agents"] == 7 and np.isfinite(m["p95_wait_min"]) and np.isfinite(m["mean_wait_min"]), arm


def test_agents_that_charge_or_park_leave_a_parked_record_at_their_site():
    out = run.run_one(dict(P, hos0={"T3": 0.9}), toy_inputs(n_trucks=3, n_evs=0))
    pk = out["parked"]
    assert len(pk) >= 1 and set(pk["site_id"]) <= {11, 12}
    assert {"site_id", "cls", "t_start", "t_end", "lon", "lat", "h3_15"} <= set(pk.columns)


def test_the_grid_has_one_row_per_arm_and_replicate_with_a_seed_shared_by_the_arms_of_a_replicate():
    rows = grid.grid_rows(arms.ARMS, ["none"], 20, 1)
    assert len(rows) == 100
    assert len({r["run_id"] for r in rows}) == 100
    assert len({r["seed"] for r in rows}) == 20  # distinct per replicate, the same for all five arms of it
    for rep in range(20):
        assert len({r["seed"] for r in rows if r["rep"] == rep}) == 1
    r = [x for x in rows if x["arm"] == "A3" and x["rep"] == 7][0]
    assert r["run_id"] == "none-A3-r07" and r["shock"] == "none"
    assert {r["arm"] for r in rows} == set(arms.ARMS) and {r["rep"] for r in rows} == set(range(20))


def test_arms_of_one_replicate_start_the_same_vehicles_and_the_same_compliance_draw():
    a = run.Sim(run.prepare(toy_inputs(), "A0"), dict(P, arm="A0"))
    b = run.Sim(run.prepare(toy_inputs(), "A3"), dict(P, arm="A3"))
    ag_a, ag_b = a.start(), b.start()
    assert np.array_equal(ag_a.t_depart, ag_b.t_depart) and np.array_equal(ag_a.soc, ag_b.soc, equal_nan=True)
    assert np.array_equal(ag_a.aware, ag_b.aware) and np.array_equal(a.trace_ids, b.trace_ids)
    c = run.Sim(run.prepare(toy_inputs(), "A0"), dict(P, arm="A0", seed=P["seed"] + 1))
    assert not np.array_equal(c.start().t_depart, ag_a.t_depart)


def test_spawn_background_and_choice_draw_from_separate_streams_of_one_seed():
    s = run.Sim(run.prepare(toy_inputs()), P)
    first = [g.random() for g in (s.rng_spawn, s.rng_bg, s.rng)]
    assert len(set(first)) == 3
    s2 = run.Sim(run.prepare(toy_inputs()), P)
    s2.rng.random(1000)  # the choice stream running ahead leaves the spawn stream where it was
    assert s2.rng_spawn.random() == first[0]


def test_the_wait_divisor_the_seek_threshold_and_the_hours_reach_the_run(tmp_path, monkeypatch):
    seen = {}

    def fake(params, prep):
        seen.update(params)
        raise RuntimeError("stop")

    monkeypatch.setattr(run, "run_one", fake)
    monkeypatch.setattr(grid, "_prepared", lambda path, inventory: object())
    rows = grid.grid_rows(["A3"], ["none"], 1, 5)
    pdf = pd.DataFrame(rows).assign(inputs_dir="x", out_dir=str(tmp_path), params_json='{"divisor": 5.0, "seek_at": 0.5, "hours": 6.0, "start_h": 3.0}')
    grid.apply_runs(pdf)
    assert seen["divisor"] == 5.0 and seen["seek_at"] == 0.5 and seen["hours"] == 6.0 and seen["start_h"] == 3.0
    sim = run.Sim(run.prepare(toy_inputs(), "A3"), {**seen, "arm": "A3", "seed": 1})
    assert sim.divisor == 5.0 and sim.seek_at == 0.5 and sim.hours == 6.0 and sim.start_s == 3 * 3600.0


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


def test_the_timing_of_a_run_holds_its_cpu_time_and_the_machine_so_a_slow_run_can_be_told_from_a_busy_worker(tmp_path):
    import json

    inp = toy_inputs()
    d = tmp_path / "in"
    run.save_inputs(inp, str(d))
    rows = grid.grid_rows(("A3",), ["none"], 1, 5)
    for r in rows:
        r.update(inputs_dir=str(d), out_dir=str(tmp_path / "out"), inputs_version="toy", hours=2.0, start_h=10.0)
    out = grid.apply_runs(pd.DataFrame(rows))
    t = json.load(open(f"{out['out_dir'].iloc[0]}/timing.json"))
    assert {"inputs_s", "run_s", "rss_peak_mb", "cpu_s", "host", "ncpu", "load1"} <= set(t)
    assert 0.0 <= t["cpu_s"] <= t["run_s"] * (t["ncpu"] or 1) + 1.0 and t["ncpu"] >= 1 and isinstance(t["host"], str)


def test_a_wait_runs_from_the_first_arrival_at_a_site_to_the_service_and_only_the_served_have_one():
    from types import SimpleNamespace

    from chicago.sim import state as st

    ag = st.Agents(4)
    ag.local[:] = False
    ag.t_first_arr[1] = 500.0              # arrived at 500 s and is still waiting at the end of the run: no wait, a censored time to a place
    sim = SimpleNamespace(agents=ag, t_final=3600.0, ep_agent=[np.array([0])], ep_wait=[np.array([120.0])])   # agent 0 was served after 120 s
    idx, w = run._episodes(sim)
    assert idx.tolist() == [0] and w.tolist() == pytest.approx([2.0])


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


def test_travel_times_of_a_merged_site_are_read_as_those_of_the_site_it_was_merged_into_with_64_bit_ids_kept():
    raw = toy_inputs()
    tt = raw["tt"]
    drop = int(tt["site_id"].iloc[0])
    big = -9174497334226902993                                   # an id a float64 round trip would change
    raw["tt"] = pd.concat([tt, tt[tt["site_id"] == drop].assign(site_id=big)], ignore_index=True)
    raw["alias"] = pd.DataFrame({"site_id": np.array([big], dtype=np.int64), "keep_id": np.array([drop], dtype=np.int64)})
    prep = run.Prepared(raw, inventory="resolved")
    base = run.Prepared(toy_inputs(), inventory="resolved")
    assert (prep.tt_table.count == base.tt_table.count).all()   # the rows of the merged site are the kept site's rows, once


def test_a_demand_row_whose_destination_has_no_place_is_counted_as_one_that_cannot_start():
    raw = toy_inputs()
    d = raw["demand"].copy()
    d.loc[d.index[0], "dest_lon"] = np.nan
    raw["demand"] = d
    prep = run.Prepared(raw, inventory="resolved")
    assert len(prep.demand) == len(d) - 1
    assert prep.demand[["dest_lon", "dest_lat"]].notna().all().all()
    u = prep.uncovered
    assert u["uncovered"].sum() >= d["trips"].iloc[0]


def test_a_run_of_a_window_of_the_day_starts_the_vehicles_that_depart_in_it_only():
    prep = run.prepare(toy_inputs(), "A3")
    late = run.Sim(prep, {"arm": "A3", "seed": 3, "hours": 2.0, "start_h": 12.0}).run()
    started = late.agents.status != state.PENDING
    assert started.any()
    assert (late.agents.t_depart[started] >= 12.0 * 3600.0 - 1e-6).all()


def test_a_run_that_spills_its_tables_to_disk_writes_the_same_tables_as_one_that_keeps_them(tmp_path):
    prep = run.prepare(toy_inputs(), "A3")
    kept = run.run_one({**P, "hours": 3.0}, prep)
    spilled = run.run_one({**P, "hours": 3.0, "spill_dir": str(tmp_path / "spill"), "spill_rows": 5}, prep)
    assert list((tmp_path / "spill").glob("*.parquet")), "the rows of the run were held in memory, not written in parts"
    for k in ("density_r9", "density_r10", "site_state", "trace"):
        want = kept[k].reset_index(drop=True)
        spilled[k].to_parquet(str(tmp_path / f"{k}.parquet"), index=False, compression="zstd")
        got = pd.read_parquet(tmp_path / f"{k}.parquet")
        pd.testing.assert_frame_equal(got, want, check_dtype=True)
    assert not list((tmp_path / "spill").glob("*.parquet"))      # the parts are gone once the table is written
    assert len(spilled["density_r9"]) == len(kept["density_r9"])


def test_the_table_of_the_metrics_holds_every_metric_of_a_run():
    cols = [c.split()[0] for c in grid.SIM_TABLES["sim_metrics"].split(", ")]
    assert set(run.METRIC_COLS) <= set(cols)
