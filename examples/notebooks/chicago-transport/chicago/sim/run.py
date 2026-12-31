"""One simulation run: the inputs, the 30-second loop and the tables it returns.

The loop, in this order each step: new departures, background EV arrivals and releases at the sites, motion, arrivals at
sites, the line at each charger, vehicles that need a site choose one (the arm), trips that end, vehicles with nowhere to
stop. Every 5 minutes the sites' state and the density of vehicles per res 9 and res 10 cell are recorded.

Background load: a truck site starts each hour with the occupancy of the TPIMS-fitted profile and an EV site has the
arrivals of the utilisation fitted in Part 7 (an M/M/c queue). The simulated agents take places on top of them.
"""
import json
import os
import time

import numpy as np
import pandas as pd

from . import arms as arms_mod
from . import choice
from . import state as st
from . import step

METRIC_COLS = ("overflow", "p95_wait_min", "share_wait_over_30", "idle_site_share", "absorbed_by_ring", "n_agents")
INPUT_FILES = ("edges", "nodes", "turns", "tt", "cells", "sites", "occupancy", "demand", "weather")
HEARTBEAT_STEPS = 120  # a run writes its progress every hour of the simulated day
COVER_M = 2000.0  # an agent mid-route uses the travel times of the nearest origin cell with rows if one lies within this
ARRIVE_M = 800.0  # a trip ends when the vehicle is this close to its destination at the end of a step
PEAK_HOURS = (12, 18)  # EV load peaks from noon to 6 pm
SESSION_MAX_L2_S = 3 * 3600.0
EV_CHARGE_TO = 0.80
CHARGE_EFF = 0.9
TRUCK_BREAK_S, TRUCK_REST_S = 1800.0, 10 * 3600.0
LON0, LAT0 = -87.6298, 41.8781


# ---- inputs -------------------------------------------------------------------------------------------------------


def save_inputs(raw, folder):
    os.makedirs(folder, exist_ok=True)
    for k in INPUT_FILES:
        raw[k].to_parquet(os.path.join(folder, f"{k}.parquet"), index=False)
    with open(os.path.join(folder, "meta.json"), "w") as f:
        json.dump(raw.get("meta", {}), f)


def _read(path):
    """A parquet file as a frame; a BIGINT column with nulls stays integer (pandas would turn it into a float and round 64-bit ids)."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    return pq.read_table(path).to_pandas(types_mapper={pa.int64(): pd.Int64Dtype()}.get)


def load_inputs(folder):
    raw = {k: pd.read_parquet(os.path.join(folder, f"{k}.parquet")) for k in INPUT_FILES if k != "occupancy"}
    raw["occupancy"] = _read(os.path.join(folder, "occupancy.parquet"))
    mp = os.path.join(folder, "meta.json")
    raw["meta"] = json.load(open(mp)) if os.path.exists(mp) else {}
    return raw


class Prepared:
    """The inputs of a run as arrays, built once per process: the same object serves every run of a task."""

    def __init__(self, raw, consume=False):
        """`consume` empties `raw` as each frame is turned into arrays, so the peak memory is lower (a Serverless task has little)."""
        take = (lambda k: raw.pop(k)) if consume else (lambda k: raw[k])
        meta = raw.get("meta", {})
        lon0, lat0 = meta.get("lon0", LON0), meta.get("lat0", LAT0)
        self.meta = meta
        self.net = step.Net(take("edges"), take("nodes"), take("turns"), lon0, lat0)
        sites_raw = take("sites")
        sites = st.Sites(st.sites_frame(sites_raw))
        self.sites = sites
        self.tt_table = choice.TTTable(take("tt"), sites.index)
        weather = take("weather")
        self.weather = step.Weather.from_frame(weather, self.net) if len(weather) else None
        self._cover(take("cells"))
        self._occupancy(take("occupancy"))
        self._ghosts()
        self._demand(take("demand"))

    def _cover(self, cells):
        from scipy.spatial import cKDTree

        net = self.net
        ax, bx = net.a_from[0::2], net.a_to[0::2]
        mx, my = (net.node_x[ax] + net.node_x[bx]) / 2, (net.node_y[ax] + net.node_y[bx]) / 2
        cov = np.full((2, net.n_edges), -1, np.int32)
        ids = self.tt_table.cell_ids
        for m, mode in enumerate(("truck", "ev")):
            c = cells[(cells["mode"] == mode) & cells["h3_r9"].isin(ids)]
            c = c[c["node"].isin(list(net.node_index))]
            if c.empty:
                continue
            ni = np.array([net.node_index[int(n)] for n in c["node"]])
            tree = cKDTree(np.column_stack([net.node_x[ni], net.node_y[ni]]))
            d, j = tree.query(np.column_stack([mx, my]), distance_upper_bound=COVER_M)
            ok = np.isfinite(d)
            cov[m, ok] = np.searchsorted(ids, c["h3_r9"].to_numpy(np.int64)[j[ok]])
        self.cell_cov = cov

    def _occupancy(self, occ):
        s = self.sites
        S = s.n
        p = np.zeros((24, S))
        obs = np.full((24, S), np.nan)
        site_rows = occ[occ["level"] == "site"]
        cls_rows = occ[occ["level"] == "class"]
        cmap = {(c, int(h)): v for c, h, v in zip(cls_rows["site_class"], cls_rows["hour"], cls_rows["p_mean"])}
        by_site = {(int(a), int(h)): (v, bool(i)) for a, h, v, i in zip(site_rows["site_id"], site_rows["hour"], site_rows["p_mean"], site_rows["in_sample"])}
        for i in np.flatnonzero(s.kind == st.TRUCK):
            for h in range(24):
                hit = by_site.get((int(s.site_id[i]), h))
                if hit is not None:
                    p[h, i] = hit[0]
                    if hit[1]:
                        obs[h, i] = hit[0]
                else:
                    p[h, i] = cmap.get((str(s.site_class[i]), h), 0.0)
        self.bg_p, self.obs_p = p, obs

    def _ghosts(self):
        s = self.sites
        lam = np.zeros((24, s.n))
        off = s.lam_offpeak()
        for h in range(24):
            lam[h] = np.where((h >= PEAK_HOURS[0]) & (h < PEAK_HOURS[1]), s.lam_peak, off)
        lam[:, s.kind != st.EV] = 0.0
        self.lam = lam

    def _demand(self, d):
        net = self.net
        d = d.copy()
        node = d["origin_node"].to_numpy(np.int64)
        known = np.isin(node, net.node_id)
        self.uncovered = (
            d.assign(uncovered=~known).groupby("segment").apply(lambda g: pd.Series({"trips": g["trips"].sum(), "uncovered": g.loc[g["uncovered"], "trips"].sum()}))
        )
        d = d[known].copy()
        d["origin_node"] = np.searchsorted(net.node_id, d["origin_node"].to_numpy(np.int64))
        self.demand = d.reset_index(drop=True)


# ---- the run ------------------------------------------------------------------------------------------------------


def _cmap_period(hour):
    """CMAP's period 1 to 8 of a local hour."""
    return 1 if (hour < 6 or hour >= 20) else {6: 2, 7: 3, 8: 3, 9: 4, 10: 5, 11: 5, 12: 5, 13: 5, 14: 6, 15: 6, 16: 7, 17: 7, 18: 8, 19: 8}[hour]


def _pidx(period):
    return 1 if period == 3 else 2 if period == 7 else 0


class Sim:
    """State of one run. `agents`, `res` (reservations), `tt`, `divisor` and `budgets` are what the arms read."""

    def __init__(self, prep, params):
        self.prep, self.p = prep, params
        self.arm = params.get("arm", "A3")
        self.rng = np.random.default_rng(int(params.get("seed", 0)))
        self.divisor = float(params.get("divisor", 3.0))
        self.compliance = float(params.get("compliance", 1.0))
        self.dt = float(params.get("dt_s", 30.0))
        self.site_s = float(params.get("site_s", 300.0))
        self.start_s = float(params.get("start_h", 0.0)) * 3600.0
        self.hours = float(params.get("hours", 24.0))
        self.bg_share = float(params.get("bg_share", 1.0))
        s = prep.sites
        S = s.n
        self.res = choice.Reservations(s.cap)
        self.agents = st.Agents(0)
        self.tt = choice.TT(prep.tt_table, prep.net, self.agents, prep.cell_cov)
        self.pidx = 0
        self.bg_occ = np.zeros(S, np.int64)  # trucks parked at a site that the simulated agents did not bring
        self.occ_a = np.zeros(S, np.int64)  # agents in a place
        self.occ_g = np.zeros(S, np.int64)  # background cars charging
        self.q_g = np.zeros(S, np.int64)  # background cars in line
        self.q_a = np.zeros(S, np.int64)  # agents in line
        self.busy_s = np.zeros(S)
        self.visits = np.zeros(S, np.int64)
        self.peak_active = 0
        self.stuck = 0
        self.parked_rows = []
        self.interstate = np.zeros((2, max(prep.net.n_interstate, 1)))
        self.occ_hist = {}

    # --- what the arms read
    def queue_len(self, site_idx):
        return (self.q_a + self.q_g)[site_idx]

    def budgets(self, idx):
        """Time in seconds a vehicle can still drive before it must stop, and for an EV the metres its charge reaches."""
        ag = self.agents
        idx = np.asarray(idx)
        t_left = np.minimum(np.minimum(st.HOURS_D - ag.d_s[idx], st.HOURS_W - ag.w_s[idx]), st.HOURS_B - ag.b_s[idx])
        ev = ag.cls[idx] == st.EV
        soc = np.nan_to_num(ag.soc[idx], nan=1.0)
        per_km = step.kwh_per_km(20.0, 10.0)
        reach = np.where(ev, np.maximum(soc - ag.soc_res[idx], 0.0) * np.nan_to_num(ag.battery_kwh[idx], nan=75.0) / per_km * 1000.0, np.inf)
        return np.where(ev, 3 * 3600.0, np.maximum(t_left, 0.0)), reach

    def _occupied_total(self):
        s = self.prep.sites
        return np.where(s.kind == st.TRUCK, self.bg_occ + self.occ_a, self.occ_a + self.occ_g)

    def _sync_res(self):
        self.res.occupied = self._occupied_total()

    # --- setup
    def start(self):
        p, prep = self.p, self.prep
        ag = st.spawn(prep.demand, self.rng, 0.0, local_sample=float(p.get("local_sample", 1.0)), params=p)
        order = np.argsort(ag.t_depart, kind="stable")
        self.agents = ag
        self.tt.agents = ag
        self.order = order
        self.ptr = 0
        net = prep.net
        ag.dest_x[:], ag.dest_y[:] = net.xy(ag.dest_lon, ag.dest_lat)
        ag.aware[:] = self.rng.random(len(ag)) < self.compliance
        self.trace_ids = self.rng.choice(len(ag), size=min(int(p.get("trace_n", 300)), len(ag)), replace=False) if len(ag) else np.array([], int)
        self.active = np.zeros(0, np.int64)
        # the exit cells: destinations at a point of entry
        return ag

    # --- one step
    def _spawn(self, t):
        ag, net = self.agents, self.prep.net
        hi = np.searchsorted(ag.t_depart[self.order[self.ptr:]], t + self.dt, side="left") + self.ptr
        new = self.order[self.ptr:hi]
        self.ptr = hi
        if new.size == 0:
            return
        ag.tgt_x[new], ag.tgt_y[new] = ag.dest_x[new], ag.dest_y[new]
        arc = net.first_arc(ag.origin_node[new], ag.tgt_x[new], ag.tgt_y[new], ag.cls[new].astype(np.int64), self.rng)
        ok = arc >= 0
        ag.edge[new[ok]] = arc[ok]
        ag.offset_m[new[ok]] = 0.0
        ag.status[new[ok]] = st.DRIVING
        ag.status[new[~ok]] = st.STUCK
        self.stuck += int((~ok).sum())
        sx, sy = net.node_x[ag.origin_node[new]], net.node_y[ag.origin_node[new]]
        straight = np.hypot(ag.dest_x[new] - sx, ag.dest_y[new] - sy)
        ag.trip_cap_s[new] = 3.0 * straight + 5000.0  # a trip that drives more metres than this has lost its way
        ag.t_spawn[new] = t
        self.active = np.concatenate([self.active, new[ok]])

    def _hour_start(self, hour):
        s = self.prep.sites
        tr = s.kind == st.TRUCK
        p = np.clip(self.prep.bg_p[hour] * self.bg_share, 0.0, 1.0)
        self.bg_occ = np.where(tr, self.rng.binomial(s.cap, p), 0).astype(np.int64)

    def _ghosts(self, hour, t):
        s = self.prep.sites
        ev = s.kind == st.EV
        if not ev.any():
            return
        done = self.rng.binomial(self.occ_g, 1.0 - np.exp(-s.mu_h * self.dt / 3600.0))
        self.occ_g -= done
        lam = self.prep.lam[hour] * self.bg_share * self.dt / 3600.0
        arr = self.rng.poisson(lam)
        free = np.maximum(s.cap - self.occ_a - self.occ_g - self.res.held, 0)
        now = np.minimum(arr, free)
        self.occ_g += now
        self.q_g += arr - now

    def _start_queue(self, t):
        """Free ports go to the cars in line, agents and background cars in proportion to their numbers; agents in arrival order."""
        s = self.prep.sites
        free = np.maximum(s.cap - self.occ_a - self.occ_g - self.res.held, 0)
        free[s.kind != st.EV] = 0
        can = np.flatnonzero((free > 0) & ((self.q_a + self.q_g) > 0))
        if can.size == 0:
            return
        k = np.minimum(free[can], self.q_a[can] + self.q_g[can])
        n_a = np.zeros(len(s.cap), np.int64)
        n_g = np.zeros(len(s.cap), np.int64)
        qa, qg = self.q_a[can], self.q_g[can]
        both = (qa > 0) & (qg > 0)
        a = np.where(both, 0, np.where(qa > 0, np.minimum(k, qa), 0))
        if both.any():
            a[both] = self.rng.hypergeometric(qa[both], qg[both], k[both])
        n_a[can] = a
        n_g[can] = k - a
        self.occ_g += n_g
        self.q_g -= n_g
        sel = np.flatnonzero(n_a > 0)
        if sel.size:
            ag = self.agents
            queued = self.active[ag.status[self.active] == st.QUEUED]
            qs = ag.target_site[queued]
            m = np.isin(qs, sel)
            queued = queued[m]
            o = np.lexsort((ag.t_first_arr[queued], ag.target_site[queued]))
            queued = queued[o]
            site = ag.target_site[queued]
            first = np.r_[True, site[1:] != site[:-1]]
            rank = np.arange(len(queued)) - np.maximum.accumulate(np.where(first, np.arange(len(queued)), 0))
            go = queued[rank < n_a[site]]
            self.q_a -= np.bincount(ag.target_site[go], minlength=len(s.cap))
            self._begin_service(go, t)

    def _session(self, idx, site):
        """Seconds an EV stays at the charger and the charge it takes: the sampled session, or the time to 80%, whichever is less."""
        s = self.prep.sites
        ag = self.agents
        mean_s = s.sess_min[site] * 60.0
        sg = s.sess_sigma[site]
        sample = np.exp(np.log(mean_s) - sg**2 / 2 + sg * self.rng.standard_normal(len(idx)))
        kw = np.where(s.kw[site] > 0, s.kw[site], 50.0) * CHARGE_EFF
        need_kwh = np.maximum(EV_CHARGE_TO - ag.soc[idx], 0.0) * ag.battery_kwh[idx]
        t80 = need_kwh / kw * 3600.0
        low = s.cls_code[site] == 3
        dur = np.where(low, np.minimum(t80, SESSION_MAX_L2_S), np.minimum(t80, sample))
        gain = kw * dur / 3600.0
        return dur, gain

    def _begin_service(self, idx, t, immediate=False):
        """The agents `idx` take a place at their `target_site`: a stall for a truck, a port for an EV."""
        if len(idx) == 0:
            return
        s = self.prep.sites
        ag = self.agents
        site = ag.target_site[idx]
        tr = ag.cls[idx] == st.TRUCK
        first = np.isnan(ag.t_first_arr[idx])
        ag.t_first_arr[idx[first]] = ag.t_site_arr[idx[first]]
        ag.t_served[idx] = t
        ag.wait_s[idx] = 0.0 if immediate else np.maximum(t - ag.t_first_arr[idx], 0.0)
        ag.served[idx] = True
        dur = np.zeros(len(idx))
        if (~tr).any():
            e = np.flatnonzero(~tr)
            d, g = self._session(idx[e], site[e])
            dur[e] = d
            ag.soc[idx[e]] = np.minimum(ag.soc[idx[e]] + g / ag.battery_kwh[idx[e]], 1.0)
            ag.kind[idx[e]] = 2
        if tr.any():
            k = np.flatnonzero(tr)
            long = (ag.d_s[idx[k]] >= st.SEEK_AT * st.HOURS_D) | (ag.w_s[idx[k]] >= st.SEEK_AT * st.HOURS_W)
            dur[k] = np.where(long, TRUCK_REST_S + self.rng.random(len(k)) * 1800.0, TRUCK_BREAK_S + self.rng.random(len(k)) * 900.0)
            ag.kind[idx[k]] = np.where(long, 1, 0)
        ag.status[idx] = st.PARKED
        ag.t_free[idx] = t + dur
        ag.dwell_s[idx] = dur
        ag.speed_ms[idx] = 0.0
        np.add.at(self.occ_a, site, 1)
        np.add.at(self.visits, site, 1)
        rows = pd.DataFrame(
            {
                "agent": idx, "site_id": s.site_id[site], "cls": np.where(tr, "truck", "ev"), "t_start": t, "t_end": t + dur,
                "lon": s.lon[site], "lat": s.lat[site], "h3_15": s.site_h3_15[site], "kind": ag.kind[idx], "wait_s": ag.wait_s[idx],
            }
        )
        self.parked_rows.append(rows)
        self._sync_res()

    def _release(self, t):
        ag = self.agents
        pk = self.active[ag.status[self.active] == st.PARKED]
        done = pk[ag.t_free[pk] <= t]
        if done.size == 0:
            return
        np.subtract.at(self.occ_a, ag.target_site[done], 1)
        tr = ag.cls[done] == st.TRUCK
        rest = done[tr & (ag.kind[done] == 1)]
        brk = done[tr & (ag.kind[done] == 0)]
        ag.d_s[rest], ag.w_s[rest], ag.b_s[rest] = 0.0, 0.0, 0.0
        ag.b_s[brk] = 0.0
        self._resume_from_site(done)
        ag.tries[done] = 0
        ag.t_first_arr[done] = np.nan
        ag.t_served[done] = np.nan
        self._sync_res()

    def _arrivals(self, t):
        """Vehicles whose travel time to their site has run out reach it: a held place, a free place, a line or the next site."""
        ag, s = self.agents, self.prep.sites
        sk = self.active[ag.status[self.active] == st.SEEKING]
        arr = sk[ag.t_site_arr[sk] <= t]
        if arr.size == 0:
            return
        first = np.isnan(ag.t_first_arr[arr])
        ag.t_first_arr[arr[first]] = ag.t_site_arr[arr[first]]
        # a vehicle that holds a place has it
        held = np.array([a in self.res.by_agent for a in arr.tolist()], bool)
        for a in arr[held].tolist():
            self.res.release(a)
        self._sync_res()
        go = [arr[held]]
        rest = arr[~held]
        if rest.size:
            o = np.lexsort((ag.t_site_arr[rest], ag.target_site[rest]))
            rest = rest[o]
            rs = ag.target_site[rest]
            free_now = np.maximum(s.cap - self._occupied_total() - self.res.held - np.bincount(ag.target_site[arr[held]], minlength=s.n), 0)
            # places left after the vehicles that held one start
            f = free_now[rs]
            firstrow = np.r_[True, rs[1:] != rs[:-1]]
            rank = np.arange(len(rest)) - np.maximum.accumulate(np.where(firstrow, np.arange(len(rest)), 0))
            ok = rank < f
            go.append(rest[ok])
            bad = rest[~ok]
            ev = bad[ag.cls[bad] == st.EV]
            tr = bad[ag.cls[bad] == st.TRUCK]
            if ev.size:  # join the line at the charger
                ag.status[ev] = st.QUEUED
                np.add.at(self.q_a, ag.target_site[ev], 1)
                ag.t_site_arr[ev] = np.minimum(ag.t_site_arr[ev], t)
            if tr.size:  # a full lot: back on the road from the lot for the next nearest
                ag.tries[tr] += 1
                self._resume_from_site(tr)
        go = np.concatenate(go)
        if go.size:
            self._begin_service(go, t, immediate=True)

    def _resume_from_site(self, idx):
        """Put the vehicles `idx` back on the road at the node of their site, heading for their destination."""
        ag, net, s = self.agents, self.prep.net, self.prep.sites
        if len(idx) == 0:
            return
        site = ag.target_site[idx]
        node = np.array([net.node_index[int(n)] for n in s.node[site]])
        ag.tgt_x[idx], ag.tgt_y[idx] = ag.dest_x[idx], ag.dest_y[idx]
        arc = net.first_arc(node, ag.tgt_x[idx], ag.tgt_y[idx], ag.cls[idx].astype(np.int64), self.rng)
        ok = arc >= 0
        ag.edge[idx[ok]] = arc[ok]
        ag.offset_m[idx[ok]] = 0.0
        ag.status[idx[ok]] = st.DRIVING
        ag.status[idx[~ok]] = st.STUCK
        ag.target_site[idx] = -1
        ag.t_site_arr[idx] = np.inf

    def _needs(self, t, period):
        self._sync_res()
        ag, net = self.agents, self.prep.net
        act = self.active
        drv = act[(ag.status[act] == st.DRIVING) & (ag.target_site[act] == -1) & ~ag.local[act]]
        if drv.size == 0:
            return
        tr = ag.cls[drv] == st.TRUCK
        f = st.fatigue_of(ag, drv)
        need = np.where(tr, f >= st.SEEK_AT, np.nan_to_num(ag.soc[drv], nan=1.0) <= ag.soc_trig[drv])
        idx = drv[need]
        if idx.size == 0:
            return
        new = np.isnan(ag.t_need[idx])
        ag.t_need[idx[new]] = t
        ag.needed[idx] = True
        got = arms_mod.assign(self.arm, idx, self.prep.sites, self.tt, self, self.rng)
        if not got:
            return
        a = np.fromiter(got.keys(), np.int64, len(got))
        sidx = np.fromiter(got.values(), np.int64, len(got))
        tt_s = self._tt_pairs(a, sidx)
        ag.target_site[a] = sidx
        ag.status[a] = st.SEEKING
        ag.t_site_arr[a] = t + tt_s
        s = self.prep.sites
        ag.tgt_x[a], ag.tgt_y[a] = net.xy(s.lon[sidx], s.lat[sidx])

    def _tt_pairs(self, agents_idx, site_idx):
        """Travel time from each agent's place to its chosen site, from the table of the current period."""
        pos, site, t, d = self.tt.lookup(agents_idx, self.pidx)
        key = {}
        for p_, s_, t_ in zip(pos.tolist(), site.tolist(), t.tolist()):
            key.setdefault((p_, s_), t_)
        pos2, site2, t2, d2 = self.tt.lookup(agents_idx, 0)
        key0 = {}
        for p_, s_, t_ in zip(pos2.tolist(), site2.tolist(), t2.tolist()):
            key0.setdefault((p_, s_), t_)
        return np.array([key.get((i, int(s)), key0.get((i, int(s)), 600.0)) for i, s in enumerate(site_idx)])

    def _trips(self, t):
        """End the trip of vehicles near their destination, and of those that have driven past their allowance."""
        ag, net = self.agents, self.prep.net
        act = self.active
        drv = act[(ag.status[act] == st.DRIVING)]
        if drv.size == 0:
            return
        x, y = net.xy_of(ag.edge[drv], ag.offset_m[drv])
        near = np.hypot(x - ag.dest_x[drv], y - ag.dest_y[drv]) < ARRIVE_M
        lost = ag.dist_m[drv] > ag.trip_cap_s[drv]
        arrived = drv[near]
        ag.arrived[arrived] = True
        ex = arrived[ag.dest_exit[arrived]]
        stay = arrived[~ag.dest_exit[arrived]]
        ag.status[stay] = st.DONE
        ag.status[ex] = st.EXITED
        gone = drv[lost & ~near]
        ag.status[gone] = st.DONE
        ag.t_end[np.concatenate([arrived, gone])] = t

    def _overflow(self, t):
        ag = self.agents
        act = self.active
        drv = act[(ag.status[act] == st.DRIVING) & (ag.target_site[act] == -1) & ~ag.local[act]]
        if drv.size == 0:
            return
        tr = ag.cls[drv] == st.TRUCK
        dead = np.where(tr, st.fatigue_of(ag, drv) >= 1.0, np.nan_to_num(ag.soc[drv], nan=1.0) <= ag.soc_res[drv])
        stop = drv[dead]
        ag.status[stop] = st.OVERFLOW
        ag.needed[stop] = True
        ag.t_end[stop] = t
        ag.speed_ms[stop] = 0.0

    def _record(self, t):
        ag, net, s = self.agents, self.prep.net, self.prep.sites
        act = self.active
        stt = ag.status[act]
        mv = act[(stt == st.DRIVING) | (stt == st.SEEKING)]
        at = act[(stt == st.QUEUED) | (stt == st.PARKED) | (stt == st.OVERFLOW)]
        out = {}
        for res in (9, 10):
            cells = np.concatenate([net.cell_of(ag.edge[mv], ag.offset_m[mv], res), (net.node_c9 if res == 9 else net.node_c10)[self._node_of(at)]])
            sel = np.concatenate([mv, at])
            w = ag.weight[sel]
            ev = (ag.cls[sel] == st.EV).astype(np.int64)
            if len(cells) == 0:
                out[res] = pd.DataFrame({"t": [], f"h3_r{res}": [], "n_trucks": [], "n_evs": []})
                continue
            u, inv = np.unique(cells, return_inverse=True)
            nt = np.bincount(inv, weights=w * (1 - ev), minlength=len(u))
            ne = np.bincount(inv, weights=w * ev, minlength=len(u))
            out[res] = pd.DataFrame({"t": t, f"h3_r{res}": u, "n_trucks": np.rint(nt).astype(np.int32), "n_evs": np.rint(ne).astype(np.int32)})
        self.dens9.append(out[9])
        self.dens10.append(out[10])
        occ = self._occupied_total()
        q = self.q_a + self.q_g
        keep = np.flatnonzero((occ > 0) | (q > 0) | (self.res.held > 0))
        self.site_rows.append(
            pd.DataFrame({"t": t, "site_id": s.site_id[keep], "occupied": occ[keep].astype(np.int32), "queue": q[keep].astype(np.int32), "reserved": self.res.held[keep].astype(np.int32)})
        )
        self.occ_hist[int(t // 300)] = occ.copy()
        if len(self.trace_ids):
            tid = self.trace_ids
            m = np.isin(ag.status[tid], (st.DRIVING, st.SEEKING))
            tid = tid[m]
            lon, lat = net.lonlat_of(ag.edge[tid], ag.offset_m[tid], ag.lateral_m[tid])
            self.trace_rows.append(pd.DataFrame({"t": t, "agent": tid, "cls": np.where(ag.cls[tid] == st.TRUCK, "truck", "ev"), "lon": lon, "lat": lat}))

    def _node_of(self, idx):
        """The graph node at a stopped vehicle: its site's node, or the end of its arc."""
        ag, s, net = self.agents, self.prep.sites, self.prep.net
        out = net.a_to[ag.edge[idx]].astype(np.int64)
        has = ag.target_site[idx] >= 0
        if has.any():
            out[has] = [net.node_index[int(n)] for n in s.node[ag.target_site[idx][has]]]
        return out

    def _heartbeat(self, k, n_steps, elapsed_s):
        """Write the steps done to the file of `params["heartbeat"]` (when given), so the notebook can show how far a run is."""
        path = self.p.get("heartbeat")
        if path:
            with open(path, "w") as f:
                json.dump({"step": int(k), "n_steps": int(n_steps), "elapsed_s": round(float(elapsed_s), 1), "active": int(len(self.active))}, f)

    def run(self):
        ag = self.start()
        prep, net = self.prep, self.prep.net
        n_steps = int(round(self.hours * 3600.0 / self.dt))
        every = max(int(round(self.site_s / self.dt)), 1)
        self.dens9, self.dens10, self.site_rows, self.trace_rows = [], [], [], []
        last_hour = -1
        t_wall = time.time()
        for k in range(n_steps):
            if k % HEARTBEAT_STEPS == 0:
                self._heartbeat(k, n_steps, time.time() - t_wall)
            t = self.start_s + k * self.dt
            hour = int(t // 3600) % 24
            period = _cmap_period(hour)
            self.pidx = _pidx(period)
            if hour != last_hour:
                self._hour_start(hour)
                last_hour = hour
            self._spawn(t)
            self._ghosts(hour, t)
            self._release(t)
            self._sync_res()
            step.advance(ag, net, None, self.dt, period, prep.weather, self.rng, hour=hour, interstate_counts=self.interstate, active=self.active)
            self._arrivals(t + self.dt)
            self._start_queue(t + self.dt)
            self._needs(t, period)
            self._trips(t)
            self._overflow(t)
            ev = prep.sites.kind == st.EV
            self.busy_s += np.where(ev, self.occ_a + self.occ_g, self.occ_a + self.bg_occ) * self.dt
            if k % 10 == 0:
                self.active = self.active[~np.isin(ag.status[self.active], (st.DONE, st.EXITED, st.STUCK))]
            self.peak_active = max(self.peak_active, len(self.active))
            if k % every == 0:
                self._record(t)
        self.t_final = self.start_s + n_steps * self.dt
        return self


def _wait_minutes(sim):
    """Wait of each agent that needed a site, in minutes: first arrival at a site to service, or to the end of the run."""
    ag = sim.agents
    need = ag.needed & ~ag.local
    idx = np.flatnonzero(need)
    end = np.where(np.isnan(ag.t_end[idx]), sim.t_final, ag.t_end[idx])
    served = ag.served[idx]
    arrived = ~np.isnan(ag.t_first_arr[idx])
    w = np.where(served, ag.wait_s[idx], np.where(arrived, end - ag.t_first_arr[idx], end - np.nan_to_num(ag.t_need[idx], nan=0.0)))
    # an agent served earlier in the day is not in line now; wait_s holds its last wait
    return idx, np.maximum(w, 0.0) / 60.0


def _metrics(sim):
    ag, s = sim.agents, sim.prep.sites
    idx, w = _wait_minutes(sim)
    n_need = len(idx)
    over = int((ag.status == st.OVERFLOW).sum())
    exited_needing = int(((ag.status == st.EXITED) & ag.needed & ~ag.served).sum())
    started = ~np.isnan(ag.t_spawn) & (ag.status != st.PENDING)
    n_agents = int(np.rint(ag.weight[started].sum())) if len(ag) else 0
    m = {
        "overflow": over,
        "p95_wait_min": float(np.percentile(w, 95)) if n_need else 0.0,
        "share_wait_over_30": float((w > 30).mean()) if n_need else 0.0,
        "idle_site_share": float((sim.visits[s.cap > 0] == 0).mean()) if (s.cap > 0).any() else 0.0,
        "absorbed_by_ring": float(exited_needing / n_need) if n_need else 0.0,
        "n_agents": n_agents,
    }
    tr = ag.cls[idx] == st.TRUCK
    summary = {
        "n_agents_peak": int(sim.peak_active),
        "n_needed": int(n_need),
        "n_needed_trucks": int(tr.sum()),
        "n_needed_evs": int((~tr).sum()),
        "overflow_trucks": int(((ag.status == st.OVERFLOW) & (ag.cls == st.TRUCK)).sum()),
        "overflow_evs": int(((ag.status == st.OVERFLOW) & (ag.cls == st.EV)).sum()),
        "served": int(ag.served.sum()),
        "p95_wait_trucks": float(np.percentile(w[tr], 95)) if tr.any() else 0.0,
        "p95_wait_evs": float(np.percentile(w[~tr], 95)) if (~tr).any() else 0.0,
        "arrived": int(ag.arrived.sum()),
        "stuck": int(sim.stuck),
        "started": int(started.sum()),
    }
    ov = np.flatnonzero(ag.status == st.OVERFLOW)
    # a vehicle that ran out of hours or charge where the travel-time table has no cell within reach: no site could be offered
    summary["overflow_outside_table"] = int((sim.tt.covered(ov) < 0).sum()) if len(ov) else 0
    for k, name in enumerate(st.SEGMENTS):
        summary[f"overflow_{name}"] = int(((ag.status == st.OVERFLOW) & (ag.segment == k)).sum())
        summary[f"needed_{name}"] = int((ag.segment[idx] == k).sum())
    return m, summary


def _validation(sim):
    """Quantities the notebook sets against AADT, TPIMS and the 94% figure, and the EV utilisation."""
    s = sim.prep.sites
    hrs = sim.hours
    out = {}
    dc = s.cls_code == 2
    if dc.any():
        out["ev_dc_util_day"] = float(sim.busy_s[dc].sum() / (s.cap[dc].sum() * hrs * 3600.0))
    ev = s.kind == st.EV
    if ev.any():
        out["ev_util_day"] = float(sim.busy_s[ev].sum() / (s.cap[ev].sum() * hrs * 3600.0))
    # truck occupancy by clock hour (records every 5 minutes)
    start_h = sim.start_s / 3600.0
    pub = s.cls_code == 1
    tr = s.kind == st.TRUCK
    by_hour_pub, by_hour_all, err = {}, {}, []
    for k, occ in sim.occ_hist.items():
        h = int((k * 300 // 3600 + 0) % 24)
        by_hour_pub.setdefault(h, []).append(occ[pub].sum() / max(s.cap[pub].sum(), 1) if pub.any() else np.nan)
        by_hour_all.setdefault(h, []).append(occ[tr].sum() / max(s.cap[tr].sum(), 1) if tr.any() else np.nan)
        obs = sim.prep.obs_p[h]
        m = ~np.isnan(obs) & tr & (s.cap > 0)
        if m.any():
            err.append((occ[m] / s.cap[m] - obs[m]).mean())
    if by_hour_pub:
        out["public_peak_util"] = float(max(np.nanmean(v) for v in by_hour_pub.values()))
        out["truck_peak_util"] = float(max(np.nanmean(v) for v in by_hour_all.values()))
    if err:
        out["tpims_bias"] = float(np.mean(err))
    out["start_h"] = float(start_h)
    return out


def prepare(raw):
    return raw if isinstance(raw, Prepared) else Prepared(raw)


def run_one(params, inputs):
    """One run for `params` (arm, shock, seed, hours, ...) on `inputs` (raw frames or a `Prepared`): tables and metrics."""
    prep = prepare(inputs)
    sim = Sim(prep, params).run()
    metrics, summary = _metrics(sim)

    def cat(rows, cols):
        return pd.concat(rows, ignore_index=True) if rows else pd.DataFrame({c: [] for c in cols})

    parked = cat(sim.parked_rows, ["agent", "site_id", "cls", "t_start", "t_end", "lon", "lat", "h3_15", "kind", "wait_s"])
    t0 = pd.Timestamp(params.get("sim_start", "2026-01-30T06:00:00Z"))
    if t0.tzinfo is None:
        t0 = t0.tz_localize("UTC")
    # `t` is seconds after local midnight; the notebook turns it into a timestamp
    return {
        "metrics": metrics,
        "summary": summary,
        "density_r9": cat(sim.dens9, ["t", "h3_r9", "n_trucks", "n_evs"]),
        "density_r10": cat(sim.dens10, ["t", "h3_r10", "n_trucks", "n_evs"]),
        "site_state": cat(sim.site_rows, ["t", "site_id", "occupied", "queue", "reserved"]),
        "parked": parked,
        "trace": cat(sim.trace_rows, ["t", "agent", "cls", "lon", "lat"]),
        "validation": _validation(sim),
        "interstate": sim.interstate,
    }


def smoke(path, arm="A3", seed=1, hours=24.0, **kw):
    """Load a folder of input parquet and run once (the local probe before the grid): prints the metrics and returns them."""
    import time

    raw = load_inputs(path)
    t = time.time()
    prep = Prepared(raw)
    print(f"... inputs prepared in {time.time() - t:.1f} s: {prep.net.n_edges:,} edges, {prep.sites.n:,} sites, {len(prep.demand):,} demand rows")
    t = time.time()
    out = run_one({"arm": arm, "shock": "none", "seed": seed, "hours": hours, **kw}, prep)
    print(f"... one run ({arm}, seed {seed}) in {time.time() - t:.1f} s")
    print("metrics:", json.dumps(out["metrics"], indent=1))
    print("summary:", json.dumps(out["summary"], indent=1))
    print("validation:", json.dumps(out["validation"], indent=1))
    return out["metrics"]
