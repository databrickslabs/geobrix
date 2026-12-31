"""Calibrating the cordon hours and the load at the sites on TPIMS, and checking on sites that were not in the fit.

The TPIMS profile of Part 7 covers one stretch of the week (Tuesday 16:00 to Wednesday 10:00). Half of the truck sites (by the parity
of their id) fit two numbers; the other half checks them, and its profile enters nothing else:

- the **cordon hours**: the mean share of the driving limit a long-haul truck has used when it enters. Agents alone (no load at
  the sites) are run for several means; the mean whose agents fill, from 16:00 to 23:00, as large a share of the stalls as TPIMS saw is kept;
- the **share of today's load** the sites still carry: what the observed occupancy has that the agents do not bring.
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


def residual_by_hour(obs, agents):
    """For each hour, the mean over sites of what was observed and the agents do not carry: `max(p_obs - p_agents, 0)`."""
    d = obs.merge(agents, on=["site_id", "hour"], how="left").fillna({"p_agents": 0.0})  # a site-hour with no agent row had no agent
    return (d["p_obs"] - d["p_agents"]).clip(lower=0.0).groupby(d["hour"]).mean()


def predict_held_out(obs, agents, resid):
    """`site_id`, `hour`, `p_sim`: a site's own agents plus the residual of its hour, as a share of its stalls (at most 1).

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


def pick_cordon(cands, observed, col):
    """`(best row, table)`: the candidate whose simulated `col` is nearest the observed value, in the ratio of the two."""
    t = cands.assign(ratio=cands[col] / max(observed, 1e-9))
    t["gap"] = np.abs(np.log(np.maximum(t["ratio"], 1e-6)))
    return t.loc[t["gap"].idxmin()], t


def background_share(obs, agents, profile):
    """The share of the occupancy profile the sites still carry besides the agents: `(observed - agents) / profile`, kept in 0 to 1."""
    d = obs.merge(agents, on=["site_id", "hour"], how="left").fillna({"p_agents": 0.0}).merge(profile, on=["site_id", "hour"])
    gap = (d["p_obs"] - d["p_agents"]).clip(lower=0.0).sum()
    return float(np.clip(gap / max(d["p_profile"].sum(), 1e-9), 0.0, 1.0))


def compare(obs, pred):
    """How well `pred` (`site_id`, `hour`, `p_sim`) follows `obs` (`site_id`, `hour`, `p_obs`): correlation, mean absolute error, bias."""
    d = obs.merge(pred, on=["site_id", "hour"], how="left").fillna({"p_sim": 0.0})  # a site-hour the agents never touched is empty of them
    r = float(np.corrcoef(d["p_obs"], d["p_sim"])[0, 1]) if len(d) > 2 and d["p_obs"].std() > 0 and d["p_sim"].std() > 0 else float("nan")
    return {"r": r, "mae": float((d["p_sim"] - d["p_obs"]).abs().mean()), "bias": float((d["p_sim"] - d["p_obs"]).mean()),
            "sites": int(d["site_id"].nunique()), "site_hours": int(len(d))}
