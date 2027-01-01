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


def run_params(local_sample, divisor, seek_at, hours, start_h, bg_loo_ids=None, bg_pool_ids=None):
    """The parameters every run of a notebook shares, so the calibration and the grid are run with the same ones (and a fit is keyed by them).

    The charging sites carry no load of other cars (`ev_bg_share` 0): the only figure for it, 16.2% of a day, is the check of the runs.
    `bg_loo_ids` are the TPIMS sites, whose own series is replaced; `bg_pool_ids` the fitting ones among them, the only sites the
    replacement is pooled over. So the background of a TPIMS site is the mean profile of fitting sites, never its own series, and
    the series of a held-out site enters no run.
    """
    rp = {"local_sample": local_sample, "divisor": divisor, "seek_at": seek_at, "hours": hours, "start_h": start_h, "ev_detour_max_min": 10.0, "compliance": 1.0,
          "attract_public_min": 30.0, "ev_bg_share": 0.0}
    if bg_loo_ids is not None:
        rp["bg_loo_ids"] = sorted({int(i) for i in bg_loo_ids})
    if bg_pool_ids is not None:
        pool = sorted({int(i) for i in bg_pool_ids})
        stray = sorted(set(pool) - set(rp.get("bg_loo_ids", [])))
        if stray:
            raise ValueError(f"{len(stray)} sites of the background pool are no TPIMS site of bg_loo_ids (the first is {stray[0]}). "
                             "Fix: pass the fitting sites of calfit.tpims_ids as bg_pool_ids and all of its sites as bg_loo_ids.")
        rp["bg_pool_ids"] = pool
    return rp


def tpims_ids(spark, inp_dir, sites_r, start_h, hours):
    """`(all_ids, fit_ids)`: the TPIMS sites of the resolved inventory in the window of the run, and the fitting ones among them."""
    win_fit, win_ho = window(spark, inp_dir, sites_r, start_h, hours)
    fit_ids = sorted({int(i) for i in win_fit["site_id"]})
    return sorted(set(fit_ids) | {int(i) for i in win_ho["site_id"]}), fit_ids


def replicate_pairs(ms, bs, m_centre, b_centre, k=3):
    """The pairs a grid runs a second time to measure the noise of one seed: the load share of the centre, at the `k` cordon shares nearest it."""
    near = sorted(sorted(ms), key=lambda m: (abs(m - m_centre), m))[:k]
    b = min(bs, key=lambda v: abs(v - b_centre))
    return [(float(m), float(b)) for m in sorted(near)]


def cal_rows(pairs, seed, replicates=()):
    """`(rows, per_row, names)` of a calibration grid: one run of arm A3 per pair with the grid's seed, and the `replicates` again with a second.

    One seed for every pair of the grid, so a difference between pairs is the pair and not the draw; the second seed (`seed` + 2000)
    runs some of them again, so the change one seed makes can be measured. `names` has the shocks of each seed (`first`, `second`).
    """
    first = [cal_name(m, b) for m, b in pairs]
    second = [cal_name(m, b) + "s2" for m, b in replicates]
    rows = grid.grid_rows(["A3"], first, 1, seed + 1000) + grid.grid_rows(["A3"], second, 1, seed + 2000)
    per_row = {f"{nm}-A3-r00": {"hos0": {"T3": [5 * m, 5 * (1 - m)], "T4": [5 * m, 5 * (1 - m)]}, "bg_share": b}
               for nm, (m, b) in zip(first + second, list(pairs) + list(replicates))}
    return rows, per_row, {"first": first, "second": second}


def refine(vals, best, floor=None):
    """A finer axis around `best` of the axis `vals`: half a step to each side, and down to `floor` past a low edge."""
    vals = sorted(vals)
    i = vals.index(best)
    lo = (vals[i - 1] + best) / 2 if i > 0 else best - (vals[1] - best) / 2
    hi = (vals[i + 1] + best) / 2 if i < len(vals) - 1 else best + (best - vals[i - 1]) / 2
    pts = {lo, best, hi} | ({floor} if floor is not None and i == 0 else set())
    return tuple(sorted({round(p, 2) for p in pts if floor is None or p >= floor}))


FAF_ZONES = (171, 181)  # the FAF5 zones of the Chicago area: its Illinois and Indiana parts


def cordon_share_from_faf(faf_od, zones=FAF_ZONES, speed_mph=50.0, inside_mi=40.0, limit_h=11.0, year=2024, mode=1):
    """The mean share of the driving limit a long-haul truck has used when it reaches the cordon, from FAF5 truck flows into `zones`.

    A flow's distance is its ton-miles over its tons. The truck drives that, less `inside_mi` inside the region, at `speed_mph`,
    and starts a new limit of `limit_h` hours after each full one (a rest), so it has used the remainder. The mean is weighted by
    tons. Flows within the zones and flows that do not end in them are left out.
    """
    z = set(zones)
    f = faf_od[(faf_od["dms_mode"] == mode) & faf_od["dms_dest"].isin(z) & ~faf_od["dms_orig"].isin(z) & (faf_od[f"tons_{year}"] > 0)]
    miles = 1000.0 * f[f"tmiles_{year}"].to_numpy(float) / f[f"tons_{year}"].to_numpy(float)   # million ton-miles over thousand tons
    hours = np.maximum(miles - inside_mi, 0.0) / speed_mph
    used = np.mod(hours + 1e-9, limit_h) / limit_h
    used = np.where(used < 1e-6, 0.0, used)
    return float(np.average(used, weights=f[f"tons_{year}"].to_numpy(float)))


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
    hour: nothing of the held-out site's TPIMS data enters it. The run itself gives a TPIMS site the mean profile of the other TPIMS
    sites as its background, so the run at the held-out sites is a test too.
    """
    tot, ag = hourly(run_dir, cap, "occupied"), hourly(run_dir, cap, "agents")
    fit_prof = win_fit[["site_id", "hour"]].merge(prof, on=["site_id", "hour"], how="left").groupby("hour")["p_profile"].mean()
    ho = ag[ag["site_id"].isin(set(win_ho["site_id"]))].rename(columns={"p": "p_agents"})
    pred = calibrate.predict_held_out(win_ho, ho, bg * fit_prof)
    fit_mean = win_fit.groupby("hour")["p_obs"].mean()
    clim = win_ho[["site_id", "hour"]].assign(p_sim=lambda d: d["hour"].map(fit_mean))
    res = {"agents of the run and the load, from the fitting sites (the test)": calibrate.compare(win_ho, pred),
           "the run at the held-out sites (their background is the other sites' profile)": calibrate.compare(win_ho, tot.rename(columns={"p": "p_sim"})),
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


def fit(stager, spark, *, inp_dir, out_dir, run_params, cal_means, cal_bg, seed, sites_r, notebook, max_parallel=None, say_interior=True, replicates=(),
        check_held=True, reuse=None):
    """Run the calibration runs (or read them, when this code, these inputs and parameters ran them already) and fit. Returns the fit as a dict.

    `replicates` are pairs run again with a second seed; their levels are returned as `replicates` (the grid's own are `candidates`).
    `reuse` maps a pair that an earlier grid ran with the same seed to its folder: it is read from there, not run again (the same
    seed gives the same day). Each candidate carries `run_dir`, the folder of its run.
    """
    cal_dir = f"{out_dir}/cal"
    start_h, hours = float(run_params["start_h"]), float(run_params["hours"])
    pairs = [(m, b) for m in cal_means for b in cal_bg]
    reuse = {(round(float(m), 4), round(float(b), 4)): d for (m, b), d in (reuse or {}).items()}
    to_run = [p for p in pairs if (round(p[0], 4), round(p[1], 4)) not in reuse]
    rows, per_row, names2 = cal_rows(to_run, seed, replicates)
    names = names2["first"]
    dir_of = {p: reuse.get((round(p[0], 4), round(p[1], 4)), f"{cal_dir}/{cal_name(*p)}-A3-r00") for p in pairs}
    if len(to_run) < len(pairs):
        print(f"... {len(pairs) - len(to_run)} pair(s) of this grid ran in an earlier grid with the same seed: they are read from there, not run again.")
    stager.stage("calibration", rows, cal_dir, run_params, per_row, max_parallel=max_parallel)
    win_fit, win_ho = window(spark, inp_dir, sites_r, start_h, hours)
    print(f"... TPIMS saw {win_fit['site_id'].nunique() + win_ho['site_id'].nunique()} truck sites of the resolved inventory in the window.")
    print(f"... {win_fit['site_id'].nunique()} of them fit the calibration and {win_ho['site_id'].nunique()} are held out.")
    obs = calibrate.levels(win_fit)
    cap = truck_capacity(sites_r)
    cands = []
    for m, b in pairs:
        lv = calibrate.levels(win_fit, hourly(dir_of[(m, b)], cap))
        cands.append({"m": m, "b": b, "sim_evening": lv["evening"], "sim_morning": lv["morning"], "run_dir": dir_of[(m, b)]})
    best, table, interior = calibrate.pick_joint(pd.DataFrame(cands), obs)
    reps = []
    for (m, b), nm in zip(replicates, names2["second"]):
        lv = calibrate.levels(win_fit, hourly(f"{cal_dir}/{nm}-A3-r00", cap))
        reps.append({"m": m, "b": b, "sim_evening": lv["evening"], "sim_morning": lv["morning"], "run_dir": f"{cal_dir}/{nm}-A3-r00"})
    reps = calibrate.joint_objective(pd.DataFrame(reps, columns=["m", "b", "sim_evening", "sim_morning", "run_dir"]), obs)
    print(f"... at the fitting sites TPIMS saw {obs['evening']:.1%} of the stalls full from 16:00 to 23:00, and {obs['morning']:.1%} from 0:00 to 10:00.")
    prof = profile(inp_dir)
    alone = calibrate.levels(win_fit, win_fit[["site_id", "hour"]].merge(prof, on=["site_id", "hour"], how="left").fillna({"p_profile": 0.0}), col="p_profile")
    print(f"... the TPIMS profile of Part 7 alone gives {alone['evening']:.1%} and {alone['morning']:.1%} there: it is the site's own series.")
    loo_ids = run_params.get("bg_loo_ids") or []
    if loo_ids:
        piv = prof[prof["site_id"].isin(loo_ids)].pivot_table(index="hour", columns="site_id", values="p_profile")
        cls = sites_r.set_index("site_id")["site_class"].reindex(piv.columns).fillna("").to_numpy()
        from . import run as simrun

        pool = run_params.get("bg_pool_ids")
        loo = pd.DataFrame(simrun.loo_background(piv.to_numpy(), piv.columns.to_numpy(np.int64), cls, loo_ids, pool), index=piv.index, columns=piv.columns)
        loo = loo.stack().rename("p_profile").reset_index()
        bg_lv = calibrate.levels(win_fit, win_fit[["site_id", "hour"]].merge(loo, on=["site_id", "hour"], how="left").fillna({"p_profile": 0.0}), col="p_profile")
        print(f"... the background of the runs gives {bg_lv['evening']:.1%} and {bg_lv['morning']:.1%} at a load share of 1.")
        print("... at each TPIMS site it is the mean profile of the other fitting sites of its class, never the site's own.")
        if pool is not None:
            held_in = sorted(set(pool) & set(win_ho["site_id"].astype(np.int64)))
            assert not held_in, f"{len(held_in)} held-out sites are in the background pool. Fix: pass the fitting sites of calfit.tpims_ids as bg_pool_ids."
            print(f"... the pool is the {len(pool)} fitting sites: no held-out site's series enters a background or the fit.")
    for col, what in (("gap_evening", "the evening level of each run less TPIMS's"), ("gap_morning", "the morning level of each run less TPIMS's"),
                      ("objective", "the objective, the sum of the two squared gaps")):
        print(f"... {what}. Rows: cordon share. Columns: load share.")
        print(table.pivot(index="m", columns="b", values=col).round(3).to_string())
    ridge = calibrate.evening_ridge(table, obs["evening"])
    print("... the evening level alone is met along a line of pairs. The load share that meets it, at each cordon share:")
    print(ridge.round(2).to_string())
    cordon, bg = float(best["m"]), float(best["b"])
    print(f"... the least objective is at cordon share {cordon:.2f} and load share {bg:.2f}. The gaps are {best['gap_evening']:+.3f} and {best['gap_morning']:+.3f}.")
    if say_interior:
        print("... that pair lies inside the grid." if interior else "... that pair lies on an edge of the grid, so the grid does not bracket the optimum.")
    best_dir = dir_of[(best["m"], best["b"])] if (best["m"], best["b"]) in dir_of else f"{cal_dir}/{cal_name(cordon, bg)}-A3-r00"
    held = None
    if not check_held:
        pass
    elif len(win_ho):
        held = held_out_check(win_fit, win_ho, prof, best_dir, cap, bg)
        print(f"... held-out check of that run at {int(held.iloc[0]['sites'])} sites and {int(held.iloc[0]['site_hours'])} site-hours (share of stalls full):")
        print(held[["r", "mae", "bias"]].round(3).to_string())
    else:
        print("... no site is held out: too few truck sites of the inventory are in the TPIMS profile")
    return {"cordon_mean": cordon, "bg_share": bg, "obs_level": obs["evening"], "obs_morning": obs["morning"], "interior": interior,
            "fit_sites": int(win_fit["site_id"].nunique()), "held_out_sites": int(win_ho["site_id"].nunique()), "held_out": held,
            "candidates": table, "cal_runs": [f"{nm}-A3-r00" for nm in names + names2["second"]], "cal_means": list(cal_means), "cal_bg": list(cal_bg), "start_h": start_h, "hours": hours,
            "profile_levels": alone, "seed": int(seed), "attract_public_min": float(run_params.get("attract_public_min", 0.0)), "run_params": dict(run_params), "notebook": notebook,
            "fit_window": win_fit, "held_window": win_ho, "replicates": reps, "cal_dir": cal_dir}


def faf_shares(faf_zip, speeds=(45.0, 50.0, 55.0), insides=(20.0, 40.0, 60.0), member="FAF5.7.1_2018-2024.csv"):
    """`cordon_share_from_faf` of the FAF5 file `faf_zip` at each assumed speed and miles driven inside the region: a frame."""
    import zipfile

    with zipfile.ZipFile(faf_zip) as z, z.open(member) as f:
        od = pd.read_csv(f, usecols=["dms_orig", "dms_dest", "dms_mode", "tons_2024", "tmiles_2024"])
    return pd.DataFrame([{"speed_mph": v, "inside_mi": d, "share": cordon_share_from_faf(od, speed_mph=v, inside_mi=d)} for v in speeds for d in insides])


FAF_SPEED_MPH, FAF_INSIDE_MI = 50.0, 40.0  # assumed: the mean speed of a long-haul truck, and the miles it drives inside the region


def faf_basis(faf_zip):
    """`(share, table)`: the cordon share of FAF5 at the assumed speed and miles inside, and the table of it at other assumptions."""
    table = faf_shares(faf_zip)
    central = table[(table["speed_mph"] == FAF_SPEED_MPH) & (table["inside_mi"] == FAF_INSIDE_MI)]["share"].iloc[0]
    return float(central), table


def print_pins(pins, rise):
    """Say, for each share, how the least objective moves along it and whether the data pin it."""
    names = {"m": "cordon share", "b": "load share"}
    for ax, p in pins.items():
        print(f"... the least objective at each {names[ax]} (over the other share):")
        print(p["profile"].round(5).to_string())
        if p["pinned"]:
            print(f"... the {names[ax]} is pinned at {p['best']:.2f}: a step off it raises the objective by {p['rise_low']:.4f} and {p['rise_high']:.4f}.")
        elif not (np.isfinite(p["rise_low"]) and np.isfinite(p["rise_high"])):
            print(f"... the {names[ax]} is not pinned: its best, {p['best']:.2f}, lies on an edge of the grid.")
        else:
            print(f"... the {names[ax]} is not pinned: a step off its best raises the objective by {min(p['rise_low'], p['rise_high']):.5f}, under {rise:.4f}.")
        print(f"... across the grid the least objective moves by {p['range']:.5f}" + (f", with a curvature of {p['curvature']:.3f}." if np.isfinite(p["curvature"]) else "."))


def held_at(cal, kw, m, b, run_dir):
    """The held-out check (`held_out_check`) of the run of pair `(m, b)` in folder `run_dir`, printed."""
    win_fit, win_ho = cal["fit_window"], cal["held_window"]
    if not len(win_ho):
        print("... no site is held out: too few truck sites of the inventory are in the TPIMS profile")
        return None
    held = held_out_check(win_fit, win_ho, profile(kw["inp_dir"]), run_dir, truck_capacity(kw["sites_r"]), b)
    print(f"... held-out check of the run at cordon share {m:.2f} and load share {b:.2f}, at {int(held.iloc[0]['sites'])} sites and "
          f"{int(held.iloc[0]['site_hours'])} site-hours:")
    print(held[["r", "mae", "bias"]].round(3).to_string())
    return held


def _run_dir(surface, m, b):
    """The folder of the run of pair `(m, b)` of the surface."""
    return surface[np.isclose(surface["m"], m) & np.isclose(surface["b"], b)]["run_dir"].iloc[-1]


def _with_dirs(cands, folder):
    """The candidates of a grid with the folder of each run (`run_dir`), where the grid did not give it."""
    if "run_dir" in cands:
        return cands
    return cands.assign(run_dir=[f"{folder}/cal/{cal_name(m, b)}-A3-r00" for m, b in zip(cands["m"], cands["b"])])


MIN_REPLICATES = 5   # pairs run with two seeds below which the noise of a day is too rough to set a band on


def fit_pinned(stager, spark, *, inp_dir, out_dir, run_params, cal_means, cal_bg, cal_floor, seed, sites_r, notebook, faf_share, max_parallel=None,
               replicate=True, k_replicates=4, coarse_replicates=()):
    """The calibration as a whole: a coarse grid, a finer one when its least pair is on an edge, the noise of one day, and the band.

    The coarse grid runs `coarse_replicates` again with a second seed, and the finer grid `k_replicates` of its pairs (the load
    share of its centre, at the cordon shares nearest it); when no finer grid is needed they run on their own. A pair the coarse
    grid ran is not run again by the finer one. The noise of one day is measured on the gaps of those pairs (`calibrate.gap_noise`),
    and the threshold of the band is the rise of a profile likelihood of one parameter at 95%, 3.84 sigma^2 (`PIN_RISE`, a
    convention, when `replicate` is False). The load share is pinned on its raw profile; the cordon share on the straight-line
    profile (`calibrate.band`), which also gives the band the data cannot tell apart.

    When the cordon share is not pinned, FAF5 gives one (`faf_share()` returns the share and its table of assumptions). If it lies
    in the band it is the fit and the load share is fitted along a line at it. If not, the model at the FAF5 share misses TPIMS,
    and the fit keeps the point of the straight-line profile at the upper end of the band: the highest cordon share the band holds,
    at the load share of its lines (`kept`), with the gaps the lines give there. That pair need not be a run of the grid; Part 9
    runs it and checks it. Returns the fit of `fit`, with `cordon_basis` (`TPIMS`, `FAF5` or `TPIMS, bounded above`), `pinned_m`,
    `pinned_b`, `surface` (every pair run), `cost_dirs` (the folders of the runs, by grid), `supported_m`, `band_next`,
    `band_floor`, `line_profile`, `rise`, `rise_basis`, `seed_noise`, `b_band`, `kept_gaps`, `kept_objective`, `best_objective`
    and `held_out` (at the grid run nearest the pair kept; `held_out_seed2` at its second seed when it ran twice).
    """
    kw = dict(inp_dir=inp_dir, run_params=run_params, seed=seed, sites_r=sites_r, notebook=notebook, max_parallel=max_parallel)
    creps = list(coarse_replicates) if replicate else []
    if creps:
        print(f"... the coarse grid also runs {len(creps)} of its pairs again with a second seed: {', '.join(f'({m:.2f}, {b:.2f})' for m, b in creps)}.")
    cal = fit(stager, spark, out_dir=out_dir, cal_means=cal_means, cal_bg=cal_bg, check_held=False, replicates=creps, **kw)
    tables, dirs = [_with_dirs(cal["candidates"], out_dir).assign(grid="coarse")], {"coarse": (f"{out_dir}/cal", cal["cal_runs"])}
    reps = [cal.get("replicates")]
    coarse_dirs = {(float(r.m), float(r.b)): r.run_dir for r in tables[0].itertuples()}
    if not cal["interior"]:
        fm, fb = refine(cal_means, cal["cordon_mean"], cal_floor), refine(cal_bg, cal["bg_share"])
        rp = replicate_pairs(fm, fb, cal["cordon_mean"], cal["bg_share"], k_replicates) if replicate else []
        rp = [p for p in rp if not any(np.isclose(p[0], c[0]) and np.isclose(p[1], c[1]) for c in creps)]
        print(f"... the finer grid: cordon shares {fm} and load shares {fb}, {len(fm) * len(fb)} pairs; {len(rp)} of them run again with a second seed.")
        cal = fit(stager, spark, out_dir=f"{out_dir}/fine", cal_means=fm, cal_bg=fb, replicates=rp, check_held=False, reuse=coarse_dirs, **kw)
        tables.append(_with_dirs(cal["candidates"], f"{out_dir}/fine").assign(grid="fine"))
        dirs["fine"] = (f"{out_dir}/fine/cal", cal["cal_runs"])
        reps.append(cal.get("replicates"))
    elif replicate:
        rp = replicate_pairs(cal_means, cal_bg, cal["cordon_mean"], cal["bg_share"], k_replicates)
        rp = [p for p in rp if not any(np.isclose(p[0], c[0]) and np.isclose(p[1], c[1]) for c in creps)]
        print(f"... {len(rp)} more pairs run again with a second seed.")
        c2 = fit(stager, spark, out_dir=f"{out_dir}/seed2", cal_means=sorted({m for m, _ in rp}), cal_bg=(rp[0][1],), replicates=rp, say_interior=False,
                 check_held=False, reuse=coarse_dirs, **kw)
        reps.append(c2.get("replicates"))
    surface = pd.concat(tables, ignore_index=True).drop_duplicates(["m", "b"], keep="last")
    reps = [r for r in reps if r is not None and len(r)]
    reps = pd.concat(reps, ignore_index=True) if reps else pd.DataFrame(columns=["m", "b", "gap_evening", "gap_morning", "objective"])
    noise = calibrate.gap_noise(surface, reps)
    rise = float(noise["threshold"])
    if noise["n"]:
        print(f"... {noise['n']} pairs ran with a second seed. The change of each gap (evening, morning), second seed less first:")
        for (m, b), ds in zip(noise["pairs"], noise["diffs"]):
            print(f"    cordon {m:.2f}, load {b:.2f}: " + ", ".join(f"{v:+.4f}" for v in ds))
        lo, hi = noise["sigma_interval"]
        print(f"... one day moves a level by sigma = {noise['sigma']:.4f} (evening {noise['sigma_evening']:.4f}, morning {noise['sigma_morning']:.4f}), "
              f"from {noise['dof']} differences; 90% interval {lo:.4f} to {hi:.4f}.")
        print(f"... the threshold is 3.84 sigma^2 = {rise:.5f}: a profile likelihood of one share at 95%. Shares within it of the best cannot be told apart.")
        if noise["n"] < MIN_REPLICATES:
            print(f"... only {noise['n']} pairs ran twice, fewer than {MIN_REPLICATES}: sigma is a rough figure.")
    else:
        print(f"... no pair ran twice, so the threshold is a convention: {rise:.4f}, the objective of a gap of 2 points on one level.")
    pins = calibrate.axis_profiles(surface, rise)
    print("... is the load share pinned by the data? Both grids together:")
    print_pins({"b": pins["b"]}, rise)
    bd = calibrate.band(surface, rise, floor=cal_floor)
    print("... the least objective at each cordon share, the load share at its best and the gaps there (each gap a straight line in the load share):")
    print(bd["lines"][["objective", "b_star", "gap_evening", "gap_morning"]].round({"objective": 5, "b_star": 3, "gap_evening": 4, "gap_morning": 4}).to_string())
    supported = bd["supported"]
    pins["m"] = {**pins["m"], "pinned": bd["pinned"], "best": bd["best"], "profile": bd["profile"]}
    if bd["pinned"]:
        print(f"... the cordon share is pinned at {bd['best']:.2f}: a step off it raises that objective by {bd['rise_low']:.5f} and {bd['rise_high']:.5f}.")
    else:
        print(f"... the cordon share is not pinned. TPIMS supports {supported[0]:.2f} to {supported[1]:.2f}: their objective is within {rise:.5f} of the best.")
        nxt = f"{bd['next_above']:.2f}" if np.isfinite(bd["next_above"]) else "the top of the grid"
        print(f"... the true upper edge lies between {supported[1]:.2f} and {nxt}, the next share the grids ran.")
        if bd["at_floor"]:
            print(f"... the lower end, {supported[0]:.2f}, is the lowest share the grids run: it is no bound of the data.")
    band_fields = dict(supported_m=supported, band_next=bd["next_above"], band_floor=bd["at_floor"], line_profile=bd["profile"], rise=rise,
                       rise_basis=noise["basis"], seed_noise=noise, seed_noise_reps=reps, surface=surface, cost_dirs=dirs, pins=pins, pinned_b=bool(pins["b"]["pinned"]),
                       best_objective=float(bd["profile"].min()), lines=bd["lines"])
    basis = "TPIMS"
    if not bd["pinned"]:
        m_faf, table = faf_share()
        m_faf = round(float(m_faf), 2)
        prof = bd["profile"]
        print(f"... FAF5 gives {m_faf:.2f}, from the distance a truck bound for the region has driven.")
        if len(table):
            print(f"... the FAF5 share at other speeds (mph) and miles driven inside the region; {FAF_SPEED_MPH:.0f} mph and {FAF_INSIDE_MI:.0f} miles are used:")
            print(table.pivot(index="speed_mph", columns="inside_mi", values="share").round(2).to_string())
        cal.update(faf_share=m_faf, faf_table=table)
        if supported[0] <= m_faf <= supported[1]:
            print(f"... so the cordon share is set from FAF5: {m_faf:.2f}, and the load share is fitted at it.")
            cal, line, line_dirs = _faf_line(stager, spark, out_dir, m_faf, sorted({round(float(b), 2) for b in surface["b"]}), kw)
            dirs.update(line_dirs)
            line_pin = calibrate.axis_profiles(line.assign(m=m_faf), rise, axes=("b",))["b"]
            print("... the load share at the FAF5 share, along its line (gaps: the run less TPIMS):")
            print(line.set_index("b")[["gap_evening", "gap_morning", "objective"]].round(4).to_string())
            print(f"... the least objective is at load share {cal['bg_share']:.2f}. "
                  + ("Runs on both sides of it fit worse." if line_pin["pinned"] else "The line does not pin it."))
            pins["b"] = line_pin
            # the load shares at the FAF5 share that stay within the threshold of the best, on straight lines through the line's runs
            lp = calibrate.line_profile(line.assign(m=m_faf)).iloc[0]
            b_band = calibrate._b_range(lp, float(bd["profile"].min()) + rise)
            kept = line[np.isclose(line["b"], cal["bg_share"])].iloc[0]
            print(f"... at the FAF5 share the load shares {b_band[0]:.3f} to {b_band[1]:.3f} stay within the threshold of the best.")
            cal.update(faf_share=m_faf, faf_table=table, faf_line=line, **{**band_fields, "pinned_b": bool(line_pin["pinned"])})
            cal.update(cordon_basis="FAF5", pinned_m=False, b_band=b_band, kept_gaps=(float(kept["gap_evening"]), float(kept["gap_morning"])),
                       kept_objective=float(kept["objective"]))
            return cal
        there = float(np.interp(m_faf, prof.index.to_numpy(float), prof.to_numpy(float)))
        print(f"... at the FAF5 share the model misses TPIMS: the objective there is about {there:.4f}, against {float(prof.min()):.5f} at the best.")
        print("... where the model puts trucks is not validated, so this rejects the model at that share, not FAF5's estimate.")
        basis = "TPIMS, bounded above"
    cordon, bg = bd["kept"] if basis == "TPIMS, bounded above" else (bd["best"], float(bd["lines"].loc[bd["best"], "b_star"]))
    row_lines = bd["lines"].loc[cordon]
    gaps = (float(row_lines["gap_evening"]), float(row_lines["gap_morning"]))
    b_band = calibrate._b_range(row_lines, float(bd["profile"].min()) + rise)
    what = "the upper end of the band" if basis == "TPIMS, bounded above" else "the best cordon share"
    print(f"... the fit keeps the point of the straight-line profile at {what}: cordon share {cordon:.2f}, load share {bg:.3f}.")
    print(f"... there the lines give gaps of {gaps[0]:+.4f} (evening) and {gaps[1]:+.4f} (morning), an objective of {float(row_lines['objective']):.5f}.")
    print(f"... at that cordon share the load shares {b_band[0]:.3f} to {b_band[1]:.3f} stay within the threshold. Part 9 runs the pair and checks it.")
    cal.update(cordon_mean=float(cordon), bg_share=float(bg), cordon_basis=basis, pinned_m=bool(bd["pinned"]), kept_gaps=gaps, b_band=b_band,
               kept_objective=float(row_lines["objective"]), **band_fields)
    row = surface[np.isclose(surface["m"], cordon)]
    b_near = float(row.iloc[int(np.argmin(np.abs(row["b"].to_numpy(float) - bg)))]["b"])
    print(f"... the held-out check below is of the grid's run nearest that pair, at load share {b_near:.2f}; Part 9 checks the pair itself.")
    cal["held_out"] = held_at(cal, kw, cordon, b_near, _run_dir(surface, cordon, b_near))
    twice = reps[np.isclose(reps["m"], cordon) & np.isclose(reps["b"], b_near)] if len(reps) else reps
    if len(twice):
        print("... the same run with the second seed:")
        cal["held_out_seed2"] = held_at(cal, kw, cordon, b_near, twice.iloc[-1]["run_dir"])
    return cal


FAF_EXTEND = 4   # at most this many runs past an end of the load line at the FAF5 share
B_FLOOR = 0.05   # the least load share the line goes down to


def _faf_line(stager, spark, out_dir, m, bs, kw):
    """The load share at a set cordon share `m`: a line over `bs`, runs past an end while its best lies there, and half a step each side of the best.

    Returns the fit of the last line, every run of the line (`b`, gaps, `objective`) and the folders of its runs.
    """
    runs, dirs = [], {}

    def go(name, folder, line):
        cal = fit(stager, spark, out_dir=folder, cal_means=(m,), cal_bg=tuple(line), say_interior=False, **kw)
        runs.append(cal["candidates"])
        dirs[name] = (f"{folder}/cal", cal["cal_runs"])
        seen = pd.concat(runs, ignore_index=True).drop_duplicates("b", keep="last").sort_values("b").reset_index(drop=True)
        return cal, seen, float(seen.loc[seen["objective"].idxmin(), "b"])

    cal, seen, best = go("faf", f"{out_dir}/faf", bs)
    for k in range(1, FAF_EXTEND + 1):
        b = seen["b"].tolist()
        if b[0] < best < b[-1]:
            break
        nxt = round(best + (b[-1] - b[-2]) if best == b[-1] else best - (b[1] - b[0]), 2)
        if nxt < B_FLOOR:
            break
        print(f"... the load share {best:.2f} lies at an end of the line, so the line goes on to {nxt:.2f}.")
        cal, seen, best = go(f"faf_x{k}", f"{out_dir}/faf/x{k}", (nxt,))
    cal, seen, best = go("faf_fine", f"{out_dir}/faf/fine", refine(seen["b"].tolist(), best, B_FLOOR))
    return cal, seen[["b", "gap_evening", "gap_morning", "objective"]], dirs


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
            "fit_window": _frame_json(cal.get("fit_window")), "held_window": _frame_json(cal.get("held_window")),
            "cordon_basis": str(cal.get("cordon_basis", "TPIMS")), "pinned_m": bool(cal.get("pinned_m", False)), "pinned_b": bool(cal.get("pinned_b", False)),
            "faf_share": float(cal.get("faf_share", np.nan)), "supported_m": json.dumps([float(x) for x in cal.get("supported_m", ())]),
            "band_next": float(cal.get("band_next", np.nan)), "band_floor": bool(cal.get("band_floor", False)), "rise": float(cal.get("rise", np.nan)),
            "rise_basis": str(cal.get("rise_basis", "")), "seed_noise": json.dumps(cal.get("seed_noise", {}), default=float),
            "line_profile": json.dumps({str(round(float(k), 4)): float(v) for k, v in cal.get("line_profile", pd.Series(dtype=float)).items()}),
            "held_out_seed2": cal["held_out_seed2"].reset_index().to_json(orient="records") if cal.get("held_out_seed2") is not None else "[]",
            "b_band": json.dumps([float(x) for x in cal.get("b_band", ())]), "kept_gaps": json.dumps([float(x) for x in cal.get("kept_gaps", ())]),
            "kept_objective": float(cal.get("kept_objective", np.nan)), "best_objective": float(cal.get("best_objective", np.nan)),
            "sigma": float(cal.get("seed_noise", {}).get("sigma", np.nan))}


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
