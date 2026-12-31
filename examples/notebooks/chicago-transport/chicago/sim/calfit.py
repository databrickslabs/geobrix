"""The calibration stage: fit the cordon hours and the load at the sites to TPIMS, store the fit, read it back.

`fit` runs arm A3 with no load at the sites for each mean share of the driving limit, keeps the share whose evening rests match the
build-up TPIMS saw at the fitting sites, and measures the load the agents leave unexplained (see `calibrate`). `save` writes the fit to a
JSON file of a folder on the Volume, `latest` reads the newest fit of the same inputs and window, and says plainly when there is none.
"""
import json
import os

import numpy as np
import pandas as pd

from . import calibrate, grid, inventory



def run_params(local_sample, divisor, seek_at, hours, start_h):
    """The parameters every run of a notebook shares, so the calibration and the grid are run with the same ones."""
    return {"local_sample": local_sample, "divisor": divisor, "seek_at": seek_at, "hours": hours, "start_h": start_h, "ev_detour_max_min": 10.0, "compliance": 1.0,
            "attract_public_min": 30.0}


def profile(inp_dir):
    """`site_id`, `hour`, `p_profile`: the occupancy profile of the sites, read so that a 64-bit id stays exact (the file has null ids in its class rows)."""
    from . import run as simrun

    prof = simrun._read(f"{inp_dir}/occupancy.parquet")
    prof = prof[prof["level"] == "site"]
    return pd.DataFrame({"site_id": prof["site_id"].astype(np.int64).to_numpy(), "hour": prof["hour"].astype(int).to_numpy(), "p_profile": prof["p_mean"].to_numpy(float)})


def hourly(cal_dir, run_id, cap):
    """The mean places taken at each site in each hour of the day, from the site state of a run (every 5 minutes), as a share of the stalls too."""
    ss = pd.read_parquet(f"{cal_dir}/{run_id}/site_state.parquet", columns=["t", "site_id", "occupied"])
    ss = ss[ss["site_id"].isin(cap.index)].assign(hour=lambda d: (d["t"] // 3600).astype(int) % 24)
    h = ss.groupby(["site_id", "hour"], as_index=False)["occupied"].mean()
    return h.assign(p_agents=h["occupied"] / h["site_id"].map(cap))


def fit(stager, spark, *, inp_dir, out_dir, run_params, cal_means, seed, sites_r, notebook):
    """Run the calibration runs (or read them, when this code and these inputs ran them already) and fit. Returns the fit as a dict."""
    cal_dir = f"{out_dir}/cal"
    start_h, hours = float(run_params["start_h"]), float(run_params["hours"])
    names = [f"cal{int(m * 100)}" for m in cal_means]
    cal_rows = grid.grid_rows(["A3"], names, 1, seed + 1000)
    cal_params = {**run_params, "bg_share": 0.0}
    cal_per_row = {f"{nm}-A3-r00": {"hos0": {"T3": [5 * m, 5 * (1 - m)], "T4": [5 * m, 5 * (1 - m)]}} for nm, m in zip(names, cal_means)}
    stager.stage("calibration", cal_rows, cal_dir, cal_params, cal_per_row)
    # the TPIMS profile of Part 7 in its window, for the truck sites of the resolved inventory
    occ_w = spark.sql("""SELECT level, site_id, how, in_sample, p_mean FROM occupancy_profile WHERE regime = 'normal' AND level = 'site' AND how BETWEEN 40 AND 58""").toPandas()
    alias_pdf = pd.read_parquet(f"{inp_dir}/alias.parquet")
    win = calibrate.observed_window(occ_w)
    win["site_id"] = inventory.lookup(win["site_id"], alias_pdf["site_id"], alias_pdf["keep_id"], win["site_id"])
    win = win.drop_duplicates(["site_id", "hour"])
    cap = sites_r[sites_r["site_class"].isin(["truck_stop", "public_parking"])].set_index("site_id")["capacity"].astype(float)
    # only the hours the run covers: an hour it does not simulate is not an hour with no agents
    win = win[win["site_id"].isin(cap.index) & win["hour"].isin([int(start_h + k) % 24 for k in range(int(hours))])]
    fit_site = pd.Series(calibrate.is_fit_site(win["site_id"].unique()), index=win["site_id"].unique())
    win_fit, win_ho = win[win["site_id"].map(fit_site)], win[~win["site_id"].map(fit_site)]
    print(f"... TPIMS profile in the window: {win['site_id'].nunique()} truck sites of the resolved inventory, {int(fit_site.sum())} fit the calibration and {int((~fit_site).sum())} are held out")
    obs_rise = float(calibrate.evening_rise(win_fit, cap).sum())
    cands, agents_of = [], {}
    for m, nm in zip(cal_means, names):
        h = hourly(cal_dir, f"{nm}-A3-r00", cap)
        agents_of[m] = h
        p = h[h["site_id"].isin(win_fit["site_id"])].pivot_table(index="site_id", columns="hour", values="occupied")
        cands.append({"m": m, "sim_rise": float((p[23] - p[16]).clip(lower=0.0).sum())})
    best, table = calibrate.pick_cordon(pd.DataFrame(cands), obs_rise)
    print(f"... evening build-up of occupied places (16:00 to 23:00) at the fitting sites; TPIMS saw {obs_rise:.1f} places fill:")
    print(table.round(3).to_string(index=False))
    cordon = float(best["m"])
    print(f"... the calibrated mean share of the driving limit already used at the cordon: {cordon:.1f}")
    prof = profile(inp_dir)
    ag = agents_of[cordon][["site_id", "hour", "p_agents"]]
    fit_ids = set(win_fit["site_id"])
    bg = calibrate.background_share(win_fit, ag[ag["site_id"].isin(fit_ids)], prof[prof["site_id"].isin(fit_ids)])
    print(f"... the share of the load already at the sites that the agents do not carry, at the fitting sites: {bg:.2f}; the runs of the notebook scale that load by it")
    held = None
    if len(win_ho):
        resid = calibrate.residual_by_hour(win_fit, ag[ag["site_id"].isin(fit_ids)])
        ho = ag[ag["site_id"].isin(set(win_ho["site_id"]))]
        pred = calibrate.predict_held_out(win_ho, ho, resid)
        fit_mean = win_fit.groupby("hour")["p_obs"].mean()
        clim = win_ho[["site_id", "hour"]].assign(p_sim=lambda d: d["hour"].map(fit_mean))
        res = {"agents and the calibrated rest of the load": calibrate.compare(win_ho, pred),
               "agents alone": calibrate.compare(win_ho, ho.rename(columns={"p_agents": "p_sim"})[["site_id", "hour", "p_sim"]]),
               "mean of the fitting sites, no agents": calibrate.compare(win_ho, clim)}
        held = pd.DataFrame(res).T
        print(f"... held-out check at {int(held.iloc[0]['sites'])} sites that were not in the fit, {int(held.iloc[0]['site_hours'])} site-hours of the TPIMS profile (share of stalls full):")
        print(held[["r", "mae", "bias"]].round(3).to_string())
    else:
        print("... no site is held out: too few truck sites of the inventory are in the TPIMS profile")
    return {"cordon_mean": cordon, "bg_share": float(bg), "obs_rise": obs_rise, "fit_sites": int(fit_site.sum()), "held_out_sites": int((~fit_site).sum()), "held_out": held,
            "candidates": table, "cal_runs": [f"{nm}-A3-r00" for nm in names], "cal_means": list(cal_means), "start_h": start_h, "hours": hours, "seed": int(seed),
            "attract_public_min": float(run_params.get("attract_public_min", 0.0)), "notebook": notebook}


def to_row(cal, *, inputs_version, inputs_digest, code_digest, fitted_at=None):
    """The fit as one row of `sim_calibration` (a dict of plain values)."""
    at = pd.Timestamp(fitted_at) if fitted_at is not None else pd.Timestamp.now(tz="UTC")
    held = cal.get("held_out")
    return {"fit_id": f"{cal['notebook']}-{at.strftime('%Y%m%dT%H%M%S')}", "fitted_at": at.tz_convert("UTC").tz_localize(None).to_pydatetime(), "notebook": cal["notebook"],
            "inputs_version": inputs_version, "inputs_digest": inputs_digest, "code_digest": code_digest, "start_h": float(cal["start_h"]), "hours": float(cal["hours"]),
            "cordon_mean": float(cal["cordon_mean"]), "bg_share": float(cal["bg_share"]), "attract_public_min": float(cal["attract_public_min"]), "obs_rise": float(cal["obs_rise"]),
            "fit_sites": int(cal["fit_sites"]), "held_out_sites": int(cal["held_out_sites"]), "seed": int(cal["seed"]), "cal_means": json.dumps(cal["cal_means"]),
            "candidates": cal["candidates"].to_json(orient="records"), "held_out": held.reset_index().to_json(orient="records") if held is not None else "[]",
            "cal_runs": json.dumps(cal["cal_runs"])}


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


def choose(rows, *, inputs_version, inputs_digest, start_h, hours):
    """The newest fit of these inputs and this window, as a dict. Raises with the fix when there is none, or the inputs changed since."""
    r = rows[(rows["inputs_version"] == inputs_version) & np.isclose(rows["start_h"], start_h) & np.isclose(rows["hours"], hours)]
    if r.empty:
        raise ValueError(f"There is no calibration of inputs {inputs_version} for a window of {hours:g} hours from {start_h:g}:00. "
                         f"Fix: run the calibration notebook (09a_calibration) with the same SIM_SIZE, or set SIM_SIZE = \"full\" here to fit again.")
    r = r.sort_values("fitted_at").iloc[-1]
    if r["inputs_digest"] != inputs_digest:
        raise ValueError(f"The inputs {inputs_version} changed after the calibration {r['fit_id']} was fitted (their digest was {r['inputs_digest']}, it is now {inputs_digest}). "
                         f"Fix: run the calibration notebook (09a_calibration) again, or set SIM_SIZE = \"full\" here to fit again.")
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
