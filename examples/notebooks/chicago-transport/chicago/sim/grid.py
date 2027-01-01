"""The grid of runs: the rows, one `applyInPandas` function that runs them, and the DDL of the five tables."""
import json
import os
import shutil
import tempfile
import time
import traceback

import pandas as pd

from . import run as run_mod

SCHEMA = "run_id string, shock string, arm string, rep int, seed bigint, status string, n_agents_peak int, out_dir string"
RUN_COLS = ["run_id", "shock", "arm", "rep", "seed", "status", "n_agents_peak", "out_dir"]

SIM_TABLES = {
    "sim_runs": "run_id STRING, arm STRING, shock STRING, rep INT, seed BIGINT, status STRING, n_agents_peak INT, inputs_version STRING",
    "sim_metrics": "run_id STRING, arm STRING, shock STRING, rep INT, overflow BIGINT, p95_wait_min DOUBLE, mean_wait_min DOUBLE, share_wait_over_30 DOUBLE, "
    "idle_site_share DOUBLE, absorbed_by_ring DOUBLE, n_agents INT, served_share DOUBLE, mean_ttp_min DOUBLE, p95_ttp_min DOUBLE",
    "sim_density_r9": "run_id STRING, arm STRING, shock STRING, stat STRING, t TIMESTAMP, h3_r9 BIGINT, n_trucks INT, n_evs INT, n_general INT",
    "sim_density_r10": "run_id STRING, arm STRING, shock STRING, stat STRING, t TIMESTAMP, h3_r10 BIGINT, n_trucks INT, n_evs INT, n_general INT",
    "sim_site_state": "run_id STRING, arm STRING, shock STRING, stat STRING, t TIMESTAMP, site_id BIGINT, class STRING, occupied INT, "
    "queue INT, reserved INT",
    "sim_validation": "run_id STRING, arm STRING, shock STRING, rep INT, kind STRING, metric STRING, value DOUBLE",
}


def grid_rows(arms, shocks, reps, base_seed):
    """One dict per run: every arm and replicate of every shock.

    The seed is the replicate's (`base_seed` plus `rep`): the five arms of a replicate share it, so they start the same vehicles
    with the same tanks and hours, and a difference between arms is the arm and not the draw (common random numbers).
    """
    rows = []
    for shock in shocks:
        for arm in arms:
            for rep in range(reps):
                rows.append({"run_id": f"{shock}-{arm}-r{rep:02d}", "shock": shock, "arm": arm, "rep": rep, "seed": base_seed + rep})
    return rows


_CACHE = {}


def _rss_peak_mb():
    """The most memory the process has held, in MB (a task of a Serverless grid has little)."""
    import resource

    return int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024)


def _cpu_s():
    """The CPU seconds the process has used, user and system."""
    import resource

    u = resource.getrusage(resource.RUSAGE_SELF)
    return u.ru_utime + u.ru_stime


def _machine():
    """`host`, `ncpu`, `load1`: the worker a run ran on, its cores and its load over the last minute (to tell a slow run from a busy worker)."""
    import socket

    try:
        load1 = round(os.getloadavg()[0], 2)
    except OSError:
        load1 = None
    return {"host": socket.gethostname() or "n/a", "ncpu": os.cpu_count() or 1, "load1": load1}


def _prepared(path, inventory="resolved"):
    """The inputs of a folder for one inventory, built once for every run of that inventory a process makes."""
    key = (path, inventory)
    if key not in _CACHE or _CACHE[key].demand is None:  # a run frees the demand once its agents are spawned
        _CACHE.clear()
        # a Python worker that ran a task before still holds that task's heap: hand it back before this set is built on top of it
        run_mod.trim_memory()
        _CACHE[key] = run_mod.Prepared(run_mod.load_inputs(path, lazy=True), consume=True, inventory=inventory)
        run_mod.trim_memory()  # and the memory of the frames the build read
    return _CACHE[key]


def _long(row, d, kind):
    return pd.DataFrame({"run_id": row["run_id"], "arm": row["arm"], "shock": row["shock"], "rep": int(row["rep"]), "kind": kind,
                         "metric": list(d), "value": [float(v) for v in d.values()]})


def _write_run(row, out, folder):
    os.makedirs(folder, exist_ok=True)
    m = out["metrics"]
    pd.DataFrame([{"run_id": row["run_id"], "arm": row["arm"], "shock": row["shock"], "rep": int(row["rep"]), **{c: m[c] for c in run_mod.METRIC_COLS}}]).to_parquet(f"{folder}/metrics.parquet", index=False)
    for k in ("density_r9", "density_r10", "site_state", "parked", "trace"):
        out[k].to_parquet(f"{folder}/{k}.parquet", index=False, compression="zstd")
    extras = pd.concat([_long(row, out["summary"], "summary"), _long(row, out["validation"], "validation")], ignore_index=True)
    extras.to_parquet(f"{folder}/extras.parquet", index=False)
    pd.DataFrame({"idx": range(out["interstate"].shape[1]), "trucks": out["interstate"][0], "evs": out["interstate"][1]}).to_parquet(f"{folder}/interstate.parquet", index=False)


def apply_runs(pdf):
    """The `applyInPandas` function: run every row of `pdf` (one run each), write its tables, return the run manifest.

    A row carries `inputs_dir`, `out_dir` (the folder of one inputs version) and optionally `params_json` (more run parameters).
    The inputs are read and built once per process; a failed run is a manifest row with status `failed` and an `error.txt`.
    """
    out_rows = []
    prep = out = None
    for _, r in pdf.iterrows():
        prep = out = None  # the last run's inputs and tables: let go of them before `_prepared` builds the next set (a task holds one)
        row = r.to_dict()
        params = {k: row[k] for k in ("arm", "shock", "seed", "hours", "start_h") if k in row and pd.notna(row[k])}
        params.update(json.loads(row["params_json"]) if row.get("params_json") else {})
        folder = f"{row['out_dir']}/{row['run_id']}"
        try:
            t0 = time.time()
            rss0 = run_mod._rss_mb()  # what the worker holds before it builds: a reused worker may hold the last task's heap
            prep = _prepared(row["inputs_dir"], run_mod.inventory_of(row["arm"]))
            rss1 = run_mod._rss_mb()
            t_prep, c0 = time.time() - t0, _cpu_s()
            os.makedirs(folder, exist_ok=True)
            params["heartbeat"] = f"{folder}/heartbeat.json"
            params["free_demand"] = True
            spill = tempfile.mkdtemp(prefix="gbx-sim-")  # the tables of the day are written in parts here as the run goes, then to the Volume
            params["spill_dir"] = spill
            try:
                out = run_mod.run_one(params, prep)
                with open(f"{folder}/timing.json", "w") as f:
                    json.dump({"inputs_s": round(t_prep, 1), "run_s": round(time.time() - t0 - t_prep, 1), "cpu_s": round(_cpu_s() - c0, 1), "rss_peak_mb": _rss_peak_mb(),
                               "rss_before_inputs_mb": rss0, "rss_after_inputs_mb": rss1, "pid": os.getpid(), **_machine()}, f)
                _write_run(row, out, folder)
            finally:
                shutil.rmtree(spill, ignore_errors=True)
            status, peak = "ok", int(out["summary"]["n_agents_peak"])
        except Exception:  # a run that fails is a row of the manifest, so one bad run does not hide the others
            os.makedirs(folder, exist_ok=True)
            with open(f"{folder}/error.txt", "w") as f:
                f.write(traceback.format_exc())
            status, peak = "failed", 0
        out_rows.append({"run_id": row["run_id"], "shock": row["shock"], "arm": row["arm"], "rep": int(row["rep"]), "seed": int(row["seed"]),
                         "status": status, "n_agents_peak": peak, "out_dir": folder})
    del prep, out
    return pd.DataFrame(out_rows, columns=RUN_COLS)


def map_runs(batches):
    """The `mapInPandas` form of `apply_runs`: it needs no grouping, so a partition holds exactly the rows it was given."""
    for pdf in batches:
        yield apply_runs(pdf)
