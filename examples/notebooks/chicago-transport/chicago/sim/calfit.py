"""The calibration stage: fit the cordon hours and the load at the sites to TPIMS together, store the fit, read it back.

`fit` runs arm A3 for each pair of a mean share of the driving limit used at the cordon and a share of the load of the TPIMS profile,
both in place in the run. It keeps the pair whose stalls are full, at the fitting sites, as TPIMS saw in the evening and in the
morning of its window (see `calibrate`), and checks it on the held-out sites. `save` writes the fit to a JSON file of a folder on
the Volume, and `latest` reads the newest fit of the same inputs, window, code and run parameters, and says plainly when there is none.
"""
import json
import os

import numpy as np
import pandas as pd

from . import calibrate, grid, inventory


def run_params(local_sample, divisor, seek_at, hours, start_h):
    """The parameters every run of a notebook shares, so the calibration and the grid are run with the same ones (and a fit is keyed by them).

    The charging sites carry no load of other cars (`ev_bg_share` 0): the only figure for it, 16.2% of a day, is the check of the runs.
    """
    return {"local_sample": local_sample, "divisor": divisor, "seek_at": seek_at, "hours": hours, "start_h": start_h, "ev_detour_max_min": 10.0, "compliance": 1.0,
            "attract_public_min": 30.0, "ev_bg_share": 0.0}


def profile(inp_dir):
    """`site_id`, `hour`, `p_profile`: the occupancy profile of the sites, read so that a 64-bit id stays exact (the file has null ids in its class rows)."""
    from . import run as simrun

    prof = simrun._read(f"{inp_dir}/occupancy.parquet")
    prof = prof[prof["level"] == "site"]
    return pd.DataFrame({"site_id": prof["site_id"].astype(np.int64).to_numpy(), "hour": prof["hour"].astype(int).to_numpy(), "p_profile": prof["p_mean"].to_numpy(float)})


def hourly(run_dir, cap, col="occupied"):
    """`site_id`, `hour`, `p`: the share of the stalls full at each site in each hour of a run, from its site state (`occupied`, or `agents` alone)."""
    ss = pd.read_parquet(f"{run_dir}/site_state.parquet", columns=["t", "site_id", col])
    return calibrate.hourly_from_state(ss, cap, col)


def cal_name(m, b):
    """The shock name of the calibration run of cordon share `m` and load share `b`."""
    return f"c{int(round(m * 100)):02d}b{int(round(b * 100)):03d}"


def truck_capacity(sites_r):
    """The places of each truck site of the resolved inventory, by site id."""
    return sites_r[sites_r["site_class"].isin(["truck_stop", "public_parking"])].set_index("site_id")["capacity"].astype(float)


def held_out_check(win_fit, win_ho, prof, run_dir, cap, bg):
    """The held-out check of a run (`r`, `mae`, `bias` of the share of stalls full) against what TPIMS saw at the sites left out of the fit.

    The test predicts a held-out site from the run's own trucks there plus `bg` times the mean profile of the fitting sites in the
    hour: nothing of the held-out site's TPIMS data enters it. The run itself carries `bg` times the site's own profile, which Part 7
    fitted on all TPIMS sites, held-out ones too, so that line is a fit check.
    """
    tot, ag = hourly(run_dir, cap, "occupied"), hourly(run_dir, cap, "agents")
    fit_prof = win_fit[["site_id", "hour"]].merge(prof, on=["site_id", "hour"], how="left").groupby("hour")["p_profile"].mean()
    ho = ag[ag["site_id"].isin(set(win_ho["site_id"]))].rename(columns={"p": "p_agents"})
    pred = calibrate.predict_held_out(win_ho, ho, bg * fit_prof)
    fit_mean = win_fit.groupby("hour")["p_obs"].mean()
    clim = win_ho[["site_id", "hour"]].assign(p_sim=lambda d: d["hour"].map(fit_mean))
    res = {"agents of the run and the load, from the fitting sites (the test)": calibrate.compare(win_ho, pred),
           "the run at the held-out sites (a fit check: their own profile is in it)": calibrate.compare(win_ho, tot.rename(columns={"p": "p_sim"})),
           "agents of the run alone": calibrate.compare(win_ho, ho.rename(columns={"p_agents": "p_sim"})),
           "mean of the fitting sites, no agents": calibrate.compare(win_ho, clim)}
    return pd.DataFrame(res).T


def window(spark, inp_dir, sites_r, start_h, hours):
    """`(win_fit, win_ho)`: what TPIMS saw at the truck sites of the resolved inventory in the hours the run covers, split by the parity of the site id."""
    occ_w = spark.sql("""SELECT level, site_id, how, in_sample, p_mean FROM occupancy_profile WHERE regime = 'normal' AND level = 'site' AND how BETWEEN 40 AND 58""").toPandas()
    alias_pdf = pd.read_parquet(f"{inp_dir}/alias.parquet")
    win = calibrate.observed_window(occ_w)
    win["site_id"] = inventory.lookup(win["site_id"], alias_pdf["site_id"], alias_pdf["keep_id"], win["site_id"])
    win = win.drop_duplicates(["site_id", "hour"])
    cap = truck_capacity(sites_r)
    # only the hours the run covers: an hour it does not simulate is not an hour with no agents
    win = win[win["site_id"].isin(cap.index) & win["hour"].isin([int(start_h + k) % 24 for k in range(int(hours))])]
    fit_site = pd.Series(calibrate.is_fit_site(win["site_id"].unique()), index=win["site_id"].unique())
    return win[win["site_id"].map(fit_site)], win[~win["site_id"].map(fit_site)]


def fit(stager, spark, *, inp_dir, out_dir, run_params, cal_means, cal_bg, seed, sites_r, notebook, max_parallel=None):
    """Run the calibration runs (or read them, when this code, these inputs and parameters ran them already) and fit. Returns the fit as a dict."""
    cal_dir = f"{out_dir}/cal"
    start_h, hours = float(run_params["start_h"]), float(run_params["hours"])
    pairs = [(m, b) for m in cal_means for b in cal_bg]
    names = [cal_name(m, b) for m, b in pairs]
    cal_rows = grid.grid_rows(["A3"], names, 1, seed + 1000)  # one seed for every pair: a difference between pairs is the pair and not the draw
    per_row = {f"{nm}-A3-r00": {"hos0": {"T3": [5 * m, 5 * (1 - m)], "T4": [5 * m, 5 * (1 - m)]}, "bg_share": b} for nm, (m, b) in zip(names, pairs)}
    stager.stage("calibration", cal_rows, cal_dir, run_params, per_row, max_parallel=max_parallel)
    win_fit, win_ho = window(spark, inp_dir, sites_r, start_h, hours)
    print(f"... TPIMS saw {win_fit['site_id'].nunique() + win_ho['site_id'].nunique()} truck sites of the resolved inventory in the window.")
    print(f"... {win_fit['site_id'].nunique()} of them fit the calibration and {win_ho['site_id'].nunique()} are held out.")
    obs = calibrate.levels(win_fit)
    cap = truck_capacity(sites_r)
    cands = []
    for (m, b), nm in zip(pairs, names):
        lv = calibrate.levels(win_fit, hourly(f"{cal_dir}/{nm}-A3-r00", cap))
        cands.append({"m": m, "b": b, "sim_evening": lv["evening"], "sim_morning": lv["morning"]})
    best, table, interior = calibrate.pick_joint(pd.DataFrame(cands), obs)
    print(f"... at the fitting sites TPIMS saw {obs['evening']:.1%} of the stalls full from 16:00 to 23:00, and {obs['morning']:.1%} from 0:00 to 10:00.")
    prof = profile(inp_dir)
    alone = calibrate.levels(win_fit, win_fit[["site_id", "hour"]].merge(prof, on=["site_id", "hour"], how="left").fillna({"p_profile": 0.0}), col="p_profile")
    print(f"... the TPIMS profile of Part 7 alone gives {alone['evening']:.1%} and {alone['morning']:.1%} there: the load is fitted to the same feed.")
    for col, what in (("gap_evening", "the evening level of each run less TPIMS's"), ("gap_morning", "the morning level of each run less TPIMS's"),
                      ("objective", "the objective, the sum of the two squared gaps")):
        print(f"... {what}. Rows: cordon share. Columns: load share.")
        print(table.pivot(index="m", columns="b", values=col).round(3).to_string())
    ridge = calibrate.evening_ridge(table, obs["evening"])
    print("... the evening level alone is met along a line of pairs. The load share that meets it, at each cordon share:")
    print(ridge.round(2).to_string())
    cordon, bg = float(best["m"]), float(best["b"])
    print(f"... the least objective is at cordon share {cordon:.2f} and load share {bg:.2f}. The gaps are {best['gap_evening']:+.3f} and {best['gap_morning']:+.3f}.")
    print("... that pair lies inside the grid." if interior else "... that pair lies on an edge of the grid, so the grid does not bracket the optimum.")
    best_dir = f"{cal_dir}/{cal_name(cordon, bg)}-A3-r00"
    held = None
    if len(win_ho):
        held = held_out_check(win_fit, win_ho, prof, best_dir, cap, bg)
        print(f"... held-out check of that run at {int(held.iloc[0]['sites'])} sites and {int(held.iloc[0]['site_hours'])} site-hours (share of stalls full):")
        print(held[["r", "mae", "bias"]].round(3).to_string())
    else:
        print("... no site is held out: too few truck sites of the inventory are in the TPIMS profile")
    return {"cordon_mean": cordon, "bg_share": bg, "obs_level": obs["evening"], "obs_morning": obs["morning"], "interior": interior,
            "fit_sites": int(win_fit["site_id"].nunique()), "held_out_sites": int(win_ho["site_id"].nunique()), "held_out": held,
            "candidates": table, "cal_runs": [f"{nm}-A3-r00" for nm in names], "cal_means": list(cal_means), "cal_bg": list(cal_bg), "start_h": start_h, "hours": hours,
            "profile_levels": alone, "seed": int(seed), "attract_public_min": float(run_params.get("attract_public_min", 0.0)), "run_params": dict(run_params), "notebook": notebook,
            "fit_window": win_fit, "held_window": win_ho}


def to_row(cal, *, inputs_version, inputs_digest, code_digest, fitted_at=None):
    """The fit as one row of `sim_calibration` (a dict of plain values)."""
    at = pd.Timestamp(fitted_at) if fitted_at is not None else pd.Timestamp.now(tz="UTC")
    held = cal.get("held_out")
    return {"fit_id": f"{cal['notebook']}-{at.strftime('%Y%m%dT%H%M%S')}", "fitted_at": at.tz_convert("UTC").tz_localize(None).to_pydatetime(), "notebook": cal["notebook"],
            "inputs_version": inputs_version, "inputs_digest": inputs_digest, "code_digest": code_digest, "start_h": float(cal["start_h"]), "hours": float(cal["hours"]),
            "cordon_mean": float(cal["cordon_mean"]), "bg_share": float(cal["bg_share"]), "attract_public_min": float(cal["attract_public_min"]), "obs_level": float(cal["obs_level"]),
            "fit_sites": int(cal["fit_sites"]), "held_out_sites": int(cal["held_out_sites"]), "seed": int(cal["seed"]), "cal_means": json.dumps(cal["cal_means"]),
            "candidates": cal["candidates"].to_json(orient="records"), "held_out": held.reset_index().to_json(orient="records") if held is not None else "[]",
            "cal_runs": json.dumps(cal["cal_runs"]), "obs_morning": float(cal.get("obs_morning", np.nan)), "interior": bool(cal.get("interior", False)),
            "cal_bg": json.dumps(cal.get("cal_bg", [])), "run_params": json.dumps(cal.get("run_params", {}), sort_keys=True),
            "fit_window": _frame_json(cal.get("fit_window")), "held_window": _frame_json(cal.get("held_window"))}


def _frame_json(df):
    """A small frame as JSON records with the 64-bit ids exact (`to_json` would pass them through floats)."""
    if df is None:
        return "[]"
    return json.dumps([{"site_id": int(a), "hour": int(h), "p_obs": float(p)} for a, h, p in zip(df["site_id"], df["hour"], df["p_obs"])])


def window_frame(text):
    """The frame of a stored window (`site_id`, `hour`, `p_obs`)."""
    return pd.DataFrame(json.loads(text or "[]"), columns=["site_id", "hour", "p_obs"]).astype({"site_id": np.int64, "hour": int, "p_obs": float})


def save(folder, row):
    """Write the fit as a JSON file of the folder (on the Volume), named by its id; a fit is never overwritten."""
    os.makedirs(folder, exist_ok=True)
    path = os.path.join(folder, f"{row['fit_id']}.json")
    with open(path, "w") as f:
        json.dump({k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in row.items()}, f, indent=1)
    return path


def read_all(folder):
    """Every stored fit of the folder as a frame (empty when there is none)."""
    rows = []
    for name in sorted(os.listdir(folder)) if os.path.isdir(folder) else []:
        if name.endswith(".json"):
            rows.append(json.load(open(os.path.join(folder, name))))
    df = pd.DataFrame(rows)
    if len(df):
        df["fitted_at"] = pd.to_datetime(df["fitted_at"])
    return df


def choose(rows, *, inputs_version, inputs_digest, start_h, hours, code_digest, run_params):
    """The newest fit of these inputs and this window, as a dict. Raises with the fix when there is none, or when the inputs, the code
    or a parameter of the runs changed since it was fitted (a fit made under other rules would be read silently otherwise)."""
    fix = 'Fix: run the calibration notebook (09a_calibration) again, or set SIM_SIZE = "full" here to fit again.'
    r = rows[(rows["inputs_version"] == inputs_version) & np.isclose(rows["start_h"], start_h) & np.isclose(rows["hours"], hours)]
    if r.empty:
        raise ValueError(f"There is no calibration of inputs {inputs_version} for a window of {hours:g} hours from {start_h:g}:00. "
                         f"Fix: run the calibration notebook (09a_calibration) with the same SIM_SIZE, or set SIM_SIZE = \"full\" here to fit again.")
    r = r.sort_values("fitted_at").iloc[-1]
    if r["inputs_digest"] != inputs_digest:
        raise ValueError(f"The inputs {inputs_version} changed after the calibration {r['fit_id']} was fitted (their digest was {r['inputs_digest']}, it is now {inputs_digest}). {fix}")
    if r.get("code_digest") != code_digest:
        raise ValueError(f"The calibration {r['fit_id']} was fitted by other code (code {r.get('code_digest')}, this run's is {code_digest}). {fix}")
    stored = r.get("run_params")
    if not isinstance(stored, str) or not stored:
        raise ValueError(f"The calibration {r['fit_id']} was stored without the parameters of its runs, so it cannot be told apart from a fit under other rules. {fix}")
    stored, now = json.loads(stored), json.loads(json.dumps(run_params, sort_keys=True))
    diff = sorted(k for k in set(stored) | set(now) if stored.get(k) != now.get(k))
    if diff:
        raise ValueError(f"The calibration {r['fit_id']} was fitted with other run parameters: " + ", ".join(f"{k} {stored.get(k)} there, {now.get(k)} here" for k in diff) + f". {fix}")
    return r.to_dict()


def latest(folder, **kw):
    """`choose` over the stored fits; the result also carries `held_out_frame`, the held-out frame, for the checks of the notebook."""
    rows = read_all(folder)
    if rows.empty:
        raise ValueError(f"No calibration is stored in {folder}. Fix: run the calibration notebook (09a_calibration), or set SIM_SIZE = \"full\" here to fit.")
    r = choose(rows, **kw)
    held = pd.DataFrame(json.loads(r["held_out"]))
    r["held_out_frame"] = held.set_index("index") if len(held) else None
    return r
