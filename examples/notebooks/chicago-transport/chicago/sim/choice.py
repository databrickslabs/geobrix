"""Choice of a site: candidate sites from the travel-time table, the aware cost, and in-memory reservations."""
from collections import namedtuple

import numpy as np
import pandas as pd

from . import state as st

PERIODS = (0, 3, 7)  # the periods tt_cell_site holds: free flow, CMAP's 7-9 am and 4-6 pm
Cand = namedtuple("Cand", "site tt_s dist_m")


def aware_cost(detour_min, wait_min, divisor=3.0):
    """Detour plus wait / divisor, in minutes: at divisor 3 a 10-minute detour that saves 30 minutes of waiting breaks even."""
    return np.asarray(detour_min, dtype=float) + np.asarray(wait_min, dtype=float) / np.asarray(divisor, dtype=float)


class Reservations:
    """Places held in memory for one run: an agent that holds one has it when it arrives. `occupied` is kept by the site model."""

    def __init__(self, capacity):
        self.cap = np.asarray(capacity, dtype=np.int64)
        self.held = np.zeros(len(self.cap), np.int64)
        self.occupied = np.zeros(len(self.cap), np.int64)
        self.by_agent = {}

    def free(self, site):
        return int(self.cap[site] - self.occupied[site] - self.held[site])

    def free_all(self):
        return self.cap - self.occupied - self.held

    def hold(self, site, agent):
        """Hold a place for `agent`; False when none is free. An agent holds one at a time."""
        if agent in self.by_agent:
            return self.by_agent[agent] == site
        if self.free(site) <= 0:
            return False
        self.held[site] += 1
        self.by_agent[agent] = site
        return True

    def release(self, agent):
        site = self.by_agent.pop(agent, None)
        if site is not None:
            self.held[site] -= 1


class TTTable:
    """`tt_cell_site` as sorted arrays: for (mode, period, covered cell) the K nearest sites of each class with time and distance.

    `tt_site` is, for each site of the inventory (in the order of its arrays), the resolved site whose rows it takes: a
    record of a single source that lists one place twice has the rows of that place twice, one set for each record.
    """

    def __init__(self, tt, tt_site):
        tt_site = np.asarray(tt_site, dtype=np.int64)
        t = tt[tt["site_id"].isin(np.unique(tt_site))].copy()
        self.cell_ids = np.unique(tt["h3_r9"].to_numpy(np.int64))
        C = len(self.cell_ids)
        self.C = C
        t["m"] = (t["mode"] == "ev").astype(np.int64)
        t["pi"] = t["period"].map({p: i for i, p in enumerate(PERIODS)}).astype(np.int64)
        t["c"] = np.searchsorted(self.cell_ids, t["h3_r9"].to_numpy(np.int64))
        t["key"] = (t["m"] * len(PERIODS) + t["pi"]) * C + t["c"]
        rows = pd.DataFrame({"site_id": tt_site, "s": np.arange(len(tt_site))})
        t = t.merge(rows, on="site_id")  # a resolved site that two records name gives rows to both
        t = t.sort_values(["key", "tt_s", "s"], kind="stable")
        self.site = t["s"].to_numpy(np.int32)
        self.tt_s = t["tt_s"].to_numpy(np.float64)
        self.dist_m = t["dist_m"].to_numpy(np.float64)
        n = 2 * len(PERIODS) * C
        self.count = np.bincount(t["key"].to_numpy(np.int64), minlength=n).astype(np.int64)
        self.start = np.cumsum(self.count) - self.count
        self.max_tt_s = float(self.tt_s.max()) if len(t) else 0.0


class TT:
    """The view of the table for the agents of a run: `agents` and `pidx` (index into PERIODS) change as the run goes."""

    def __init__(self, table, net, agents, cell_cov):
        self.table, self.net, self.agents, self.cell_cov = table, net, agents, cell_cov
        self.pidx = 0

    def covered(self, idx):
        ag = self.agents
        return self.cell_cov[ag.cls[idx], ag.edge[idx] >> 1]

    def lookup(self, idx, pidx=None):
        """The table rows of each agent in `idx`: flat arrays (agent position, site, tt_s, dist_m) with rows in time order."""
        tb = self.table
        pi = self.pidx if pidx is None else pidx
        ag = self.agents
        cov = self.covered(idx)
        key = (ag.cls[idx].astype(np.int64) * len(PERIODS) + pi) * tb.C + np.where(cov >= 0, cov, 0)
        cnt = np.where(cov >= 0, tb.count[key], 0)
        start = tb.start[key]
        tot = int(cnt.sum())
        pos = np.repeat(np.arange(len(idx)), cnt)
        ri = np.repeat(start, cnt) + (np.arange(tot) - np.repeat(np.cumsum(cnt) - cnt, cnt))
        return pos, tb.site[ri].astype(np.int64), tb.tt_s[ri], tb.dist_m[ri]


def candidates_flat(agents_idx, tt, sites, budget, budget_m=None, pidx=None):
    """Feasible (agent position, site, tt_s, dist_m) rows: a site of the agent's kind, in budget, nearest first per agent.

    `budget` is each agent's time in seconds (to F = 1 for a truck); `budget_m` an optional reach in metres (an EV's charge).
    An EV is offered level-2 sites only when no DC site is feasible.
    """
    idx = np.asarray(agents_idx)
    pos, site, t, d = tt.lookup(idx, pidx)
    ag = tt.agents
    keep = sites.kind[site] == ag.cls[idx][pos]
    keep &= t <= np.asarray(budget, dtype=float)[pos]
    if budget_m is not None:
        keep &= d <= np.asarray(budget_m, dtype=float)[pos]
    pos, site, t, d = pos[keep], site[keep], t[keep], d[keep]
    ev_row = ag.cls[idx][pos] == st.EV
    has_dc = np.zeros(len(idx), bool)
    dc = ev_row & (sites.cls_code[site] == 2)
    has_dc[pos[dc]] = True
    drop = ev_row & (sites.cls_code[site] == 3) & has_dc[pos]
    pos, site, t, d = pos[~drop], site[~drop], t[~drop], d[~drop]
    o = np.lexsort((t, pos))
    return pos[o], site[o], t[o], d[o]


def candidates(agents_idx, tt, sites, budget, budget_m=None):
    """One `Cand(site, tt_s, dist_m)` per agent of `agents_idx`, nearest site first (empty arrays when none is in reach)."""
    pos, site, t, d = candidates_flat(agents_idx, tt, sites, budget, budget_m)
    n = len(np.asarray(agents_idx))
    cut = np.cumsum(np.bincount(pos, minlength=n))[:-1]
    return [Cand(a, b, c) for a, b, c in zip(np.split(site, cut), np.split(t, cut), np.split(d, cut))]
