"""Calibrating the cordon hours and the load at the sites on TPIMS, and checking on sites that were not in the fit.

The TPIMS profile of Part 7 covers one stretch of the week (Tuesday 16:00 to Wednesday 10:00). Half of the truck sites (by the parity
of their id) fit two numbers together; the other half checks them, and its profile enters nothing else:

- the **cordon hours**: the mean share of the driving limit a long-haul truck has used when it enters;
- the **share of the load** of the TPIMS profile the sites still carry besides the simulated trucks.

Each candidate pair is a run of arm A3 with both in place. A run's share of the stalls full is set against TPIMS at the fitting
sites in two levels of the window, the evening (16:00 to 23:00) and the morning (0:00 to 10:00). The objective is the sum of the
squared gaps, so an overshoot counts as much as a shortfall. One level alone is met along a line of pairs (`evening_ridge`).
"""
import numpy as np
import pandas as pd

WINDOW_HOW = (40, 58)  # Tuesday 16:00 to Wednesday 10:00, hours of the week



def is_fit_site(site_ids):
    """True for the sites that fit (even ids); the others are held out."""
    return np.array([int(i) % 2 == 0 for i in np.asarray(site_ids)])


def observed_window(occ):
    """`site_id`, `hour`, `p_obs`: the share of stalls full at each site, by hour of the simulated day, in the window the feed was read.

    `occ` is `occupancy_profile` (`level`, `site_id`, `how` the hour of the week, `p_mean`, `in_sample`): the rows of a site that fall in
    the stretch from Tuesday 16:00 to Wednesday 10:00.
    """
    o = occ[(occ["level"] == "site") & occ["in_sample"].astype(bool) & occ["how"].between(*WINDOW_HOW)]
    return pd.DataFrame({"site_id": o["site_id"].to_numpy(np.int64), "hour": (o["how"].to_numpy() % 24), "p_obs": o["p_mean"].to_numpy(float)})


def predict_held_out(obs, agents, resid):
    """`site_id`, `hour`, `p_sim`: a site's own agents plus the load `resid` of its hour (a share of its stalls), at most 1.

    One row for each site-hour of `obs`; a site-hour with no agent row had no agent.
    """
    d = obs[["site_id", "hour"]].merge(agents, on=["site_id", "hour"], how="left").fillna({"p_agents": 0.0})
    d["p_sim"] = (d["p_agents"] + d["hour"].map(resid).fillna(0.0)).clip(upper=1.0)
    return d[["site_id", "hour", "p_sim"]]


def evening_level(obs, lo=16, hi=23):
    """The mean share of the stalls TPIMS saw full over the hours `lo` to `hi` at the sites of `obs` (`site_id`, `hour`, `p_obs`)."""
    return float(obs[obs["hour"].between(lo, hi)]["p_obs"].mean())


def agents_level(obs, agents, lo=16, hi=23):
    """The same mean for the agents, at the same site-hours: a site-hour with no agent row is empty of agents."""
    d = obs[obs["hour"].between(lo, hi)][["site_id", "hour"]].merge(agents, on=["site_id", "hour"], how="left").fillna({"p_agents": 0.0})
    return float(d["p_agents"].mean())


def compare(obs, pred):
    """How well `pred` (`site_id`, `hour`, `p_sim`) follows `obs` (`site_id`, `hour`, `p_obs`): correlation, mean absolute error, bias."""
    d = obs.merge(pred, on=["site_id", "hour"], how="left").fillna({"p_sim": 0.0})  # a site-hour the agents never touched is empty of them
    r = float(np.corrcoef(d["p_obs"], d["p_sim"])[0, 1]) if len(d) > 2 and d["p_obs"].std() > 0 and d["p_sim"].std() > 0 else float("nan")
    return {"r": r, "mae": float((d["p_sim"] - d["p_obs"]).abs().mean()), "bias": float((d["p_sim"] - d["p_obs"]).mean()),
            "sites": int(d["site_id"].nunique()), "site_hours": int(len(d))}


LEVELS = {"evening": (16, 23), "morning": (0, 10)}  # the two stretches of the TPIMS window the fit sets the runs against


def hourly_from_state(ss, cap, col, site_s=300.0):
    """`site_id`, `hour`, `p`: the mean of `col` over the records of each hour (every `site_s` seconds) as a share of `cap` (a Series by site).

    A run records a site only when something is there, so a record with no row of the site is an empty site, not a missing one.
    """
    per_hour = 3600.0 / site_s
    ss = ss[ss["site_id"].isin(cap.index)].assign(hour=lambda d: (d["t"] // 3600).astype(int) % 24)
    h = ss.groupby(["site_id", "hour"], as_index=False)[col].sum()
    h["p"] = h[col] / per_hour / h["site_id"].map(cap)
    return h[["site_id", "hour", "p"]]


def levels(obs, sim=None, col="p"):
    """The mean share of the stalls full over each stretch of `LEVELS`, at the site-hours of `obs`: observed (`p_obs`) when `sim` is None,
    else the simulated `col` of `sim` (`site_id`, `hour`, `col`; a site-hour with no row is empty)."""
    out = {}
    for k, (lo, hi) in LEVELS.items():
        o = obs[obs["hour"].between(lo, hi)]
        if o.empty:  # the run does not cover these hours
            out[k] = float("nan")
        elif sim is None:
            out[k] = float(o["p_obs"].mean())
        else:
            d = o[["site_id", "hour"]].merge(sim[["site_id", "hour", col]], on=["site_id", "hour"], how="left").fillna({col: 0.0})
            out[k] = float(d[col].mean())
    return out


def joint_objective(cands, observed):
    """`cands` (`m`, `b`, `sim_evening`, `sim_morning`) with the signed gaps to `observed` and the objective, the sum of their squares."""
    t = cands.copy()
    used = [k for k in LEVELS if np.isfinite(observed.get(k, np.nan))]  # a level the window of the run does not cover leaves the objective
    for k in LEVELS:
        t[f"gap_{k}"] = t[f"sim_{k}"] - observed.get(k, np.nan)
    t["objective"] = sum(t[f"gap_{k}"] ** 2 for k in used)
    return t


def pick_joint(cands, observed):
    """`(best row, table, interior)`: the pair with the least objective, and whether it lies inside the grid in both numbers (not on an edge)."""
    t = joint_objective(cands, observed)
    best = t.loc[t["objective"].idxmin()]
    ms, bs = np.unique(t["m"]), np.unique(t["b"])
    interior = bool(ms[0] < best["m"] < ms[-1] and bs[0] < best["b"] < bs[-1])
    return best, t, interior


def evening_ridge(cands, observed_evening):
    """For each cordon share, the load share at which the simulated evening level meets the observed one (linear between runs; NaN if none)."""
    out = {}
    for m, g in cands.sort_values("b").groupby("m"):
        b, e = g["b"].to_numpy(float), g["sim_evening"].to_numpy(float) - observed_evening
        hit = np.nan
        if (e == 0).any():
            hit = float(b[np.flatnonzero(e == 0)[0]])
        else:
            k = np.flatnonzero(np.sign(e[:-1]) != np.sign(e[1:]))
            if len(k):
                i = int(k[0])
                hit = float(b[i] + (0.0 - e[i]) / (e[i + 1] - e[i]) * (b[i + 1] - b[i]))
        out[float(m)] = hit
    return pd.Series(out, name="load share at the evening level")


PIN_RISE = 4e-4  # a convention, used when no pair is run twice: the objective of a gap of 2 points on one level


def axis_profiles(table, rise=PIN_RISE, axes=("m", "b")):
    """Whether the data pin each share: along each axis, the least objective over the other one, and how it rises around its best.

    Returns, for each axis, `profile` (the least objective at each value, in order), `best`, `rise_low` and `rise_high` (the rise
    one step below and above the best, NaN at an edge of the grid), `curvature` (of the parabola through the best and its two
    neighbours, NaN at an edge), `range` (largest less least) and `pinned`: the best lies inside the grid and the objective rises
    by at least `rise` on both sides.
    """
    out = {}
    for ax in axes:
        prof = table.groupby(ax)["objective"].min().sort_index()
        x, y = prof.index.to_numpy(float), prof.to_numpy(float)
        i = int(np.argmin(y))
        lo = y[i - 1] - y[i] if i > 0 else np.nan
        hi = y[i + 1] - y[i] if i < len(y) - 1 else np.nan
        curv = float(2.0 * np.polyfit(x[i - 1: i + 2], y[i - 1: i + 2], 2)[0]) if 0 < i < len(y) - 1 else np.nan
        out[ax] = {"profile": prof, "best": float(x[i]), "rise_low": float(lo), "rise_high": float(hi), "curvature": curv,
                   "range": float(y.max() - y.min()), "pinned": bool(np.isfinite(lo) and np.isfinite(hi) and lo >= rise and hi >= rise)}
    return out


def best_over(table, ax="m", other="b", steps=3, gaps=("gap_evening", "gap_morning")):
    """The least objective at each value of `ax` with `other` at its best, from a straight line of each gap in `other`.

    The load share scales the background, so each level gap of a row is close to a straight line in it. The best load share
    of a row minimises the sum of the squared lines, kept at or above zero and within `steps` grid steps of the row's runs; the
    coarse and the finer grid run different load shares, and the least of each row's own runs would favour the finer grid.
    A row with one run keeps that run's objective.
    """
    out = {}
    for v, g in table.groupby(ax):
        g = g.sort_values(other)
        x = g[other].to_numpy(float)
        best = float(g["objective"].min())
        if len(x) >= 2:
            lines = [np.polyfit(x, g[c].to_numpy(float), 1) for c in gaps if g[c].notna().all()]
            den = sum(k[0] ** 2 for k in lines)
            if lines and den > 0:
                step = float(np.min(np.diff(x)))
                xb = -sum(k[0] * k[1] for k in lines) / den
                xb = float(np.clip(xb, max(0.0, x.min() - steps * step), x.max() + steps * step))
                best = min(best, float(sum((k[0] * xb + k[1]) ** 2 for k in lines)))
        out[float(v)] = best
    return pd.Series(out).sort_index()


def band(table, rise=PIN_RISE, floor=None, ax="m", other="b"):
    """The cordon shares the data cannot tell apart, from the straight-line profile of `best_over` (not the raw least run of a row).

    Returns `profile` (the least objective at each cordon share, the load share at its best), `best`, `supported` (the least and
    the highest share of the grid whose profile lies within `rise` of the best; the shares between are all within it too only if
    the profile is flat there), `next_above` (the grid share above the upper end, NaN at the top of the grid: the true upper edge
    lies between the two), `at_floor` (the lower end is `floor`, the lowest share the grid runs, so it is no bound of the data) and
    `pinned` (the best lies inside the grid and the profile rises by at least `rise` one step to each side of it).
    """
    prof = best_over(table, ax, other)
    x, y = prof.index.to_numpy(float), prof.to_numpy(float)
    i = int(np.argmin(y))
    inside = x[y <= y[i] + rise]
    lo_s, hi_s = float(inside.min()), float(inside.max())
    above = x[x > hi_s]
    lo = y[i - 1] - y[i] if i > 0 else np.nan
    hi = y[i + 1] - y[i] if i < len(y) - 1 else np.nan
    pinned = bool(np.isfinite(lo) and np.isfinite(hi) and lo >= rise and hi >= rise)
    floor = float(x.min()) if floor is None else float(floor)
    return {"profile": prof, "best": float(x[i]), "supported": (lo_s, hi_s), "next_above": float(above.min()) if len(above) else float("nan"),
            "at_floor": bool(np.isclose(lo_s, floor)), "pinned": pinned, "rise_low": float(lo), "rise_high": float(hi)}


def seed_noise(first, second, keys=("m", "b")):
    """How much one seed moves the objective of a pair: `first` and `second` are runs of the same pairs with two seeds (`m`, `b`, `objective`).

    Returns `n` (pairs run twice), `diffs` (the change of each), `rms` (their root mean square) and `threshold`, twice the rms: two
    shares whose objectives differ by less cannot be told apart by one run each. With no pair run twice the threshold is `PIN_RISE`
    and `basis` says it is a convention.
    """
    d = first.merge(second, on=list(keys), suffixes=("", "_2"))
    if d.empty:
        return {"n": 0, "diffs": [], "rms": float("nan"), "threshold": PIN_RISE, "basis": "convention"}
    diffs = (d["objective_2"] - d["objective"]).to_numpy(float)
    rms = float(np.sqrt(np.mean(diffs ** 2)))
    return {"n": int(len(d)), "diffs": [round(float(v), 7) for v in diffs], "pairs": [(float(a), float(b)) for a, b in zip(d[keys[0]], d[keys[1]])],
            "rms": rms, "threshold": 2.0 * rms, "basis": "seed"}
