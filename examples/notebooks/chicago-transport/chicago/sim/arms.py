"""The five arms, which differ in the inventory an agent sees and in how it picks among the sites in reach.

A0 and A1 read the records of one source (its points, counts, duplicates and closed records, `inventory.single_source`);
A2, A3 and A4 read the resolved sites. The inventory is chosen when the inputs are prepared (`run.prepare(raw, arm)`). A0 and A2 are unaware: they go to the nearest
site and, finding it full, to the next. A1 and A3 are aware: they pick by `aware_cost` on live availability and hold a place.
A4 is system optimal: one min-cost flow each step over the agents that need a site (OR-Tools).
"""
import numpy as np

from . import choice
from . import state as st

ARMS = ("A0", "A1", "A2", "A3", "A4")
AWARE = {"A0": False, "A1": True, "A2": False, "A3": True, "A4": True}
QUEUE_SLOTS = 3  # places in the line an EV may be given by the system optimum at a site with no free port
BIG = 10**7  # the cost of leaving an agent without a place, in hundredths of a minute


def _flow_api():
    from ortools.graph.python import min_cost_flow

    return min_cost_flow.SimpleMinCostFlow()


def min_cost_assign(cost, capacity):
    """Assign each row (agent) of `cost` (minutes; inf = not allowed) to a column (place) so the total cost is least.

    `capacity[j]` agents may take column `j`. Returns the column of each row, -1 where no allowed column has room.
    One OR-Tools `SimpleMinCostFlow`: source -> agent -> column -> sink, plus an agent -> sink arc that costs `BIG`.
    """
    cost = np.asarray(cost, dtype=float)
    cap = np.asarray(capacity, dtype=np.int64)
    n, m = cost.shape
    out = np.full(n, -1, np.int64)
    if n == 0 or m == 0:
        return out
    ai, cj = np.nonzero(np.isfinite(cost))
    if ai.size == 0:
        return out
    f = _flow_api()
    src, sink = 0, n + m + 1
    tails = np.concatenate([np.full(n, src), 1 + ai, 1 + n + np.arange(m), 1 + np.arange(n)])
    heads = np.concatenate([1 + np.arange(n), 1 + n + cj, np.full(m, sink), np.full(n, sink)])
    caps = np.concatenate([np.ones(n), np.ones(ai.size), cap, np.ones(n)]).astype(np.int64)
    costs = np.concatenate([np.zeros(n), np.round(cost[ai, cj] * 100.0), np.zeros(m), np.full(n, BIG)]).astype(np.int64)
    f.add_arcs_with_capacity_and_unit_cost(tails.astype(np.int32), heads.astype(np.int32), caps, costs)
    f.set_node_supply(src, n)
    f.set_node_supply(sink, -n)
    if f.solve() != f.OPTIMAL:
        raise RuntimeError("the min-cost flow of the system-optimal arm found no solution. Fix: check that the places and costs are finite.")
    flow = f.flows(np.arange(n + ai.size, dtype=np.int32)) if hasattr(f, "flows") else np.array([f.flow(i) for i in range(n + ai.size)])
    take = np.flatnonzero(flow[n:] > 0)
    out[ai[take]] = cj[take]
    return out


def _wait_min(sim, sites_idx):
    """The predicted wait in minutes at each site (live availability): 0 with a free place, the line's length over the service rate otherwise."""
    free = sim.res.free_all()[sites_idx]
    s = sim.prep.sites
    ports = np.maximum(s.cap[sites_idx], 1)
    ev = s.kind[sites_idx] == st.EV
    line = sim.queue_len(sites_idx)
    w = 60.0 * (line + 1.0) / (ports * s.mu_h[sites_idx])
    w = np.where(free > 0, 0.0, np.where(ev, w, np.inf))
    return np.where(s.open[sites_idx], w, np.inf)  # a closed charger shows as offline in a live view


def _within_detour(sim, sites, idx, pos, site, t, d, detour):
    """An EV takes a longer drive only to save more time than it costs: up to `sim.ev_detour_max_min` minutes (10) over the nearest site.

    With the cost rule at divisor 3 a detour of 10 minutes is taken when it saves 30 minutes of waiting, so the bound is the
    budget of that rule. Trucks have no bound but their hours.
    """
    ev = sites.kind[site] == st.EV
    keep = ~ev | (detour <= sim.ev_detour_max_min + 1e-9)
    look = getattr(sim, "cap_look", None)
    if look is not None and (~keep).any():  # a site with room the cap leaves out: the run counts it apart from a full one
        out = ~keep
        room = (sim.res.free_all()[site[out]] > 0) & sites.open[site[out]]
        look[idx[pos[out][room]]] = True
    return pos[keep], site[keep], t[keep], d[keep], detour[keep]


def _note_reach(sim, idx, pos):
    """Write the number of sites of its kind in reach of each agent of `idx` to `sim.reach` (when the run keeps it)."""
    reach = getattr(sim, "reach", None)
    if reach is not None and len(idx):
        reach[idx] = np.bincount(pos, minlength=len(idx))


def _unaware(idx, sites, sim, out):
    """Each agent goes to the nearest site in free flow, to its `tries`-th nearest after a full one."""
    if len(idx) == 0:
        return
    ag = sim.agents
    b_s, b_m = sim.budgets(idx)
    pos, site, t, d = choice.candidates_flat(idx, sim.tt, sites, b_s, b_m, pidx=0)
    _note_reach(sim, idx, pos)
    n = len(idx)
    cnt = np.bincount(pos, minlength=n)
    first = np.cumsum(cnt) - cnt
    rank = ag.tries[idx].astype(np.int64)
    ok = rank < cnt
    pick = first[ok] + rank[ok]
    for a, s in zip(idx[ok], site[pick]):
        out[int(a)] = int(s)


def _aware(idx, sites, sim, out, rng):
    """Cost rule on live availability, places held; contested places go to the cheapest agent and the rest choose again."""
    if len(idx) == 0:
        return
    b_s, b_m = sim.budgets(idx)
    pos, site, t, d = choice.candidates_flat(idx, sim.tt, sites, b_s, b_m, pidx=sim.pidx)
    _note_reach(sim, idx, pos)
    if len(pos) == 0:
        return
    n = len(idx)
    tmin = np.full(n, np.inf)
    np.minimum.at(tmin, pos, t)
    detour = (t - tmin[pos]) / 60.0
    pos, site, t, d, detour = _within_detour(sim, sites, idx, pos, site, t, d, detour)
    if len(pos) == 0:
        return
    div = np.broadcast_to(np.asarray(sim.divisor, dtype=float), (n,))
    left = np.ones(n, bool)
    for _ in range(6):
        if not left.any():
            break
        wait = _wait_min(sim, site)
        cost = np.where(left[pos], choice.aware_cost(detour, wait, div[pos]) - sim.attract_min[site], np.inf)
        order = np.lexsort((cost, pos))
        first = np.r_[True, pos[order][1:] != pos[order][:-1]]
        best = order[first]
        best = best[np.isfinite(cost[best])]
        if best.size == 0:
            break
        won = np.zeros(len(best), bool)
        o2 = np.argsort(cost[best], kind="stable")
        for k in o2:
            r = best[k]
            a, s = int(idx[pos[r]]), int(site[r])
            if sim.res.free(s) > 0:
                won[k] = sim.res.hold(s, a)
            elif sites.kind[s] == st.EV:  # no free port but the cost rule still prefers it: join the line without a hold
                won[k] = True
            if won[k]:
                out[a] = s
        left[pos[best[won]]] = False


def _optimal(idx, sites, sim, out):
    """The system optimum over `idx` and the sites in reach: one place per free stall or port, and a few places in a line."""
    if len(idx) == 0:
        return
    b_s, b_m = sim.budgets(idx)
    pos, site, t, d = choice.candidates_flat(idx, sim.tt, sites, b_s, b_m, pidx=sim.pidx)
    _note_reach(sim, idx, pos)
    if len(pos) == 0:
        return
    n = len(idx)
    tmin = np.full(n, np.inf)
    np.minimum.at(tmin, pos, t)
    detour = (t - tmin[pos]) / 60.0
    pos, site, t, d, detour = _within_detour(sim, sites, idx, pos, site, t, d, detour)
    if len(pos) == 0:
        return
    used = np.unique(site)
    free = np.maximum(sim.res.free_all()[used], 0)
    ev = sites.kind[used] == st.EV
    ports = np.maximum(sites.cap[used], 1)
    line = sim.queue_len(used)
    slots_site, slots_wait = [], []
    for k, s in enumerate(used):
        for j in range(int(free[k])):
            slots_site.append(k)
            slots_wait.append(0.0)
        if ev[k]:
            for j in range(QUEUE_SLOTS):
                slots_site.append(k)
                slots_wait.append(60.0 * (line[k] + 1 + j) / (ports[k] * sites.mu_h[s]))
    if not slots_site:
        return
    slots_site, slots_wait = np.array(slots_site), np.array(slots_wait)
    col_of = {int(s): k for k, s in enumerate(used)}
    cost = np.full((n, len(slots_site)), np.inf)
    div = np.broadcast_to(np.asarray(sim.divisor, dtype=float), (n,))
    for p, s, dt in zip(pos, site, detour):
        m = slots_site == col_of[int(s)]
        cost[p, m] = choice.aware_cost(dt, slots_wait[m], div[p]) - sim.attract_min[int(s)]
    got = min_cost_assign(cost, np.ones(len(slots_site), np.int64))
    for p in np.flatnonzero(got >= 0):
        s = int(used[slots_site[got[p]]])
        a = int(idx[p])
        if sim.res.free(s) > 0:
            sim.res.hold(s, a)
        out[a] = s


def assign(arm, needing, sites, tt, state, rng):
    """The site chosen by each agent of `needing` for this step: `{agent index: site index}` (an agent with none in reach is left out).

    Aware agents (the compliant share, in the aware arms) hold a place in `state.res` once they choose.
    """
    if arm not in ARMS:
        raise ValueError(f"unknown arm {arm!r}; the arms are {ARMS}")
    idx = np.asarray(needing, dtype=np.int64)
    out = {}
    if idx.size == 0:
        return out
    aware = state.agents.aware[idx] & AWARE[arm]
    if arm == "A4":
        _optimal(idx[aware], sites, state, out)
    else:
        _aware(idx[aware], sites, state, out, rng)
    _unaware(idx[~aware], sites, state, out)
    return out
