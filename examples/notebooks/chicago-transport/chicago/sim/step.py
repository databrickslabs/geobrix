"""The road graph as arrays and the motion step: speed, turns, lateral error, fatigue clocks and charge.

RUST-REVISIT: `advance` and `Net.next_arc` (the stepper: 50k to 150k agents over 2,880 steps) and `Net.cell_of` (the
position-to-cell lookup) are the register's simulation rows. The numpy form is kernel-bound; batch first, measure again.
"""
import numpy as np

from . import state as st

BIAS = 3.0  # how strongly a turn toward the target is preferred: weight = p * exp(BIAS * cos(angle to the target))
LATERAL_SD_M = 1.5  # lateral error about the centreline, N(0, 1.5 m), clipped to the road's half-width
MAX_PASSES = 80  # a step crosses at most this many edges
E0_KWH_KM, V_REF_MS = 0.18, 27.0  # an EV's use at 97 km/h (assumed)
COLD_PER_C, COLD_MAX = 0.012, 0.5  # extra use per degree C below 20 C, at most +50% (assumed)
DEFAULT_TEMP_C = 20.0


def fatigue(agents):
    """`F = max(d / 11 h, w / 14 h, b / 8 h)` of every agent."""
    return st.fatigue_of(agents)


def kwh_per_km(speed_ms, temp_c):
    """kWh per km: raised by speed (a drag term) and by cold (assumed shapes)."""
    v = np.asarray(speed_ms, dtype=float)
    speed_term = 0.55 + 0.45 * (v / V_REF_MS) ** 2
    cold = 1.0 + np.minimum(COLD_PER_C * np.clip(20.0 - np.asarray(temp_c, dtype=float), 0.0, 40.0), COLD_MAX)
    return E0_KWH_KM * speed_term * cold


class Net:
    """Edges and turns as arrays. Arc `2 * row` runs source to target and arc `2 * row + 1` back (absent on a one-way edge)."""

    def __init__(self, edges, nodes, turns, lon0, lat0):
        self.lon0, self.lat0 = float(lon0), float(lat0)
        self._kx = 111320.0 * np.cos(np.radians(lat0))
        self._ky = 110574.0
        e = edges.reset_index(drop=True)
        self.n_edges = E = len(e)
        self.edge_id = e["id"].to_numpy(np.int64).copy()  # a copy: a view would keep the whole block of the frame alive
        nid = np.unique(np.concatenate([e["source"].to_numpy(np.int64), e["target"].to_numpy(np.int64)]))
        nd = nodes.drop_duplicates("id").set_index("id").reindex(nid)
        self.node_id = nid
        self.node_lon = nd["lon"].to_numpy(float)
        self.node_lat = nd["lat"].to_numpy(float)
        self.node_x, self.node_y = self.xy(self.node_lon, self.node_lat)
        self.node_c9 = nd["h3_r9"].fillna(0).to_numpy(np.int64) if "h3_r9" in nd else np.zeros(len(nid), np.int64)
        self.node_c10 = nd["h3_r10"].fillna(0).to_numpy(np.int64) if "h3_r10" in nd else np.zeros(len(nid), np.int64)
        src = np.searchsorted(nid, e["source"].to_numpy(np.int64))
        tgt = np.searchsorted(nid, e["target"].to_numpy(np.int64))
        A = 2 * E
        self.a_from = np.empty(A, np.int32)
        self.a_to = np.empty(A, np.int32)
        self.a_from[0::2], self.a_to[0::2] = src, tgt
        self.a_from[1::2], self.a_to[1::2] = tgt, src
        length = e["length"].to_numpy(float)
        self.arc_len = np.repeat(length, 2).astype(np.float64)
        self.arc_base = np.repeat(e["speed_ms"].to_numpy(float), 2).astype(np.float32)
        self.arc_valid = np.ones(A, bool)
        self.arc_valid[1::2] = ~e["oneway"].to_numpy(bool)
        self.arc_truck = np.repeat(e["truck_ok"].to_numpy(bool), 2)
        dx = self.node_x[tgt] - self.node_x[src]
        dy = self.node_y[tgt] - self.node_y[src]
        dn = np.hypot(dx, dy) + 1e-9
        self.ux = np.empty(A, np.float32)
        self.uy = np.empty(A, np.float32)
        self.ux[0::2], self.uy[0::2] = dx / dn, dy / dn
        self.ux[1::2], self.uy[1::2] = -dx / dn, -dy / dn
        self.tod = np.stack([e[f"tod{i}"].to_numpy(np.float32) for i in range(1, 9)], axis=1) if "tod1" in e else np.ones((E, 8), np.float32)
        self.edge_r7 = e["h3_r7"].to_numpy(np.int64).copy()
        self.c9 = np.stack([e["c9a"], e["c9m"], e["c9b"]], axis=1).astype(np.int64)
        self.c10 = np.stack([e["c10a"], e["c10m"], e["c10b"]], axis=1).astype(np.int64)
        iflag = e["interstate"].to_numpy(bool) if "interstate" in e else np.zeros(E, bool)
        self.interstate_idx = np.where(iflag, np.cumsum(iflag) - 1, -1).astype(np.int32)
        self.n_interstate = int(iflag.sum())
        self.interstate_rows = np.flatnonzero(iflag)
        # a vehicle only drives on arcs of the largest part of the graph that is connected both ways for its kind: no dead ends
        self.arc_ok = np.stack([self._strong_arcs(self.arc_truck), self._strong_arcs(np.ones(A, bool))])
        # turns: rows of signed arcs -> CSR over arcs
        order = np.argsort(self.edge_id)
        sid = self.edge_id[order]

        def arc_of(signed):
            a = np.abs(signed)
            pos = np.clip(np.searchsorted(sid, a), 0, E - 1)
            ok = sid[pos] == a
            return np.where(ok, 2 * order[pos] + (signed < 0), -1)

        fa, ta = arc_of(turns["from_edge"].to_numpy(np.int64)), arc_of(turns["to_edge"].to_numpy(np.int64))
        keep = (fa >= 0) & (ta >= 0)
        keep &= self.arc_valid[np.where(keep, fa, 0)] & self.arc_valid[np.where(keep, ta, 0)]
        fa, ta, p = fa[keep], ta[keep], turns["p"].to_numpy(float)[keep]
        o = np.argsort(fa, kind="stable")
        self.t_to = ta[o].astype(np.int32)
        self.t_p = p[o].astype(np.float32)
        self.t_ptr = np.zeros(A + 1, np.int64)
        np.cumsum(np.bincount(fa, minlength=A), out=self.t_ptr[1:])
        # arcs that leave a node
        va = np.flatnonzero(self.arc_valid)
        o = va[np.argsort(self.a_from[va], kind="stable")]
        self.n_arcs = o.astype(np.int32)
        self.n_ptr = np.zeros(len(nid) + 1, np.int64)
        np.cumsum(np.bincount(self.a_from[va], minlength=len(nid)), out=self.n_ptr[1:])
        self.max_out = int(np.diff(self.n_ptr).max()) if len(nid) else 0
        self.arc_rank = np.zeros(A, np.int64)  # the place of each arc among the arcs that leave its node
        self.arc_rank[self.n_arcs] = np.arange(len(self.n_arcs)) - self.n_ptr[self.a_from[self.n_arcs]]

    def encode(self, arcs):
        """The arcs of a path as choices (one byte each): the place of each arc among the arcs that leave the node it starts at.

        A path of arcs is kept this way because it is a quarter of the size and a vehicle only needs the arc after the one it is on.
        """
        if self.max_out > 255:
            raise ValueError(f"a node has {self.max_out} arcs leaving it; a choice is one byte")
        return self.arc_rank[np.asarray(arcs, np.int64)].astype(np.uint8)

    def decode(self, node, choice):
        """The arc each `choice` takes from graph node index `node` (the inverse of `encode`)."""
        return self.n_arcs[self.n_ptr[np.asarray(node, np.int64)] + np.asarray(choice, np.int64)].astype(np.int64)

    def node_pos(self, ids):
        """Position in `node_id` of each of `ids`, -1 for an id that is not a node of the graph."""
        ids = np.asarray(ids, np.int64)
        pos = np.clip(np.searchsorted(self.node_id, ids), 0, max(len(self.node_id) - 1, 0))
        return np.where(self.node_id[pos] == ids, pos, -1) if len(self.node_id) else np.full(len(ids), -1)

    def _strong_arcs(self, allowed):
        """The arcs of `allowed` whose two ends lie in the largest strongly connected part of the graph made of those arcs."""
        from scipy.sparse import csr_matrix
        from scipy.sparse.csgraph import connected_components

        n = len(self.node_id)
        a = np.flatnonzero(allowed & self.arc_valid)
        m = csr_matrix((np.ones(len(a)), (self.a_from[a], self.a_to[a])), shape=(n, n))
        _, lab = connected_components(m, directed=True, connection="strong")
        big = lab == np.bincount(lab).argmax()
        return allowed & self.arc_valid & big[self.a_from] & big[self.a_to]

    def roads(self, mode):
        """The `routing.Roads` of a kind of vehicle (0 truck, 1 car), built the first time it is asked for."""
        from . import routing

        if not hasattr(self, "_roads"):
            self._roads = {}
        if mode not in self._roads:
            self._roads[mode] = routing.Roads(self, int(mode))
        return self._roads[mode]

    @classmethod
    def from_frames(cls, edges, nodes, turns, lon0, lat0):
        return cls(edges, nodes, turns, lon0, lat0)

    def xy(self, lon, lat):
        return (np.asarray(lon) - self.lon0) * self._kx, (np.asarray(lat) - self.lat0) * self._ky

    def arc_speed(self, arcs, period):
        """Base speed times the period factor of the edge (period 0 is free flow, p uses element p - 1)."""
        v = self.arc_base[arcs].astype(np.float64)
        if period:
            v = v * self.tod[arcs >> 1, int(period) - 1]
        return v

    def xy_of(self, arcs, offset):
        arcs = np.asarray(arcs)
        f = np.clip(np.asarray(offset) / np.maximum(self.arc_len[arcs], 1e-6), 0.0, 1.0)
        a, b = self.a_from[arcs], self.a_to[arcs]
        return self.node_x[a] + f * (self.node_x[b] - self.node_x[a]), self.node_y[a] + f * (self.node_y[b] - self.node_y[a])

    def lonlat_of(self, arcs, offset, lateral=None):
        """Position on the chord of the arc, moved sideways by `lateral` metres to the left of travel."""
        arcs = np.asarray(arcs)
        f = np.clip(np.asarray(offset) / np.maximum(self.arc_len[arcs], 1e-6), 0.0, 1.0)
        a, b = self.a_from[arcs], self.a_to[arcs]
        lon = self.node_lon[a] + f * (self.node_lon[b] - self.node_lon[a])
        lat = self.node_lat[a] + f * (self.node_lat[b] - self.node_lat[a])
        if lateral is not None:
            lon = lon - self.uy[arcs] * lateral / self._kx
            lat = lat + self.ux[arcs] * lateral / self._ky
        return lon, lat

    def cell_of(self, arcs, offset, res=9):
        """The res 9 or 10 cell of a position: the cell of the edge's start, middle or end by the third of its length. RUST-REVISIT"""
        arcs = np.asarray(arcs)
        f = np.clip(np.asarray(offset) / np.maximum(self.arc_len[arcs], 1e-6), 0.0, 1.0)
        f = np.where(arcs & 1, 1.0 - f, f)  # along the edge's own direction
        third = np.minimum((f * 3).astype(np.int64), 2)
        table = self.c9 if res == 9 else self.c10
        return table[arcs >> 1, third]

    def next_arc(self, arcs, tx, ty, mode, rng, beta=BIAS):
        """The arc each vehicle takes at the end of `arcs`: the turn table's p, tilted toward the target; -1 when stuck.

        `mode` is 0 for a truck and 1 for a car: each drives only on the arcs of its own connected part of the graph.
        """
        k = len(arcs)
        out = np.full(k, -1, np.int64)
        start = self.t_ptr[arcs]
        ln = self.t_ptr[arcs + 1] - start
        sel = np.flatnonzero(ln > 0)
        done = np.zeros(k, bool)
        if sel.size:
            n = ln[sel]
            tot = int(n.sum())
            seg_start = np.cumsum(n) - n
            rep = np.repeat(np.arange(sel.size), n)
            ti = start[sel][rep] + (np.arange(tot) - seg_start[rep])
            cand = self.t_to[ti]
            node = self.a_to[arcs[sel]]
            dx = tx[sel][rep] - self.node_x[node][rep]
            dy = ty[sel][rep] - self.node_y[node][rep]
            cos = (self.ux[cand] * dx + self.uy[cand] * dy) / (np.hypot(dx, dy) + 1.0)
            cos = np.where(np.isfinite(cos), cos, 0.0)  # a target without a place gives no tilt (a NaN would spoil the sums of the vehicles after it)
            w = self.t_p[ti].astype(np.float64) * np.exp(beta * cos)
            w = w * self.arc_ok[mode[sel][rep], cand]
            cs = np.cumsum(w)
            seg_end = seg_start + n - 1
            base = np.where(seg_start > 0, cs[np.maximum(seg_start - 1, 0)], 0.0)
            seg_tot = cs[seg_end] - base
            r = base + rng.random(sel.size) * seg_tot
            j = np.clip(np.searchsorted(cs, r, side="right"), seg_start, seg_end)
            ok = seg_tot > 0
            out[sel[ok]] = cand[j[ok]]
            done[sel[ok]] = True
        back = arcs ^ 1  # no way on: turn round where the road allows it
        todo = ~done & self.arc_ok[mode, back]
        out[todo] = back[todo]
        return out

    def first_arc(self, node_idx, tx, ty, mode, rng):
        """An arc leaving each node, drawn with the same tilt toward the target (uniform in p); -1 when none leaves."""
        s = self.n_ptr[node_idx]
        n = self.n_ptr[node_idx + 1] - s
        out = np.full(len(node_idx), -1, np.int64)
        sel = np.flatnonzero(n > 0)
        if sel.size:
            ln = n[sel]
            tot = int(ln.sum())
            seg_start = np.cumsum(ln) - ln
            rep = np.repeat(np.arange(sel.size), ln)
            cand = self.n_arcs[s[sel][rep] + (np.arange(tot) - seg_start[rep])]
            dx, dy = tx[sel][rep] - self.node_x[node_idx[sel]][rep], ty[sel][rep] - self.node_y[node_idx[sel]][rep]
            cos = (self.ux[cand] * dx + self.uy[cand] * dy) / (np.hypot(dx, dy) + 1.0)
            cos = np.where(np.isfinite(cos), cos, 0.0)  # a target without a place gives no tilt (a NaN would spoil the sums of the vehicles after it)
            w = np.exp(BIAS * cos) * self.arc_ok[mode[sel][rep], cand]
            cs = np.cumsum(w)
            seg_end = seg_start + ln - 1
            base = np.where(seg_start > 0, cs[np.maximum(seg_start - 1, 0)], 0.0)
            tot_w = cs[seg_end] - base
            j = np.clip(np.searchsorted(cs, base + rng.random(sel.size) * tot_w, side="right"), seg_start, seg_end)
            ok = tot_w > 0
            out[sel[ok]] = cand[j[ok]]
        return out


class Weather:
    """Hourly temperature (and an optional speed derate) of the res 7 cell of each edge."""

    def __init__(self, tmp, speed_f, col):
        self.tmp, self.speed_f, self.col = tmp, speed_f, col  # (24, R), (24, R), (E,) column of each edge's cell, -1 when none

    @classmethod
    def from_frame(cls, w, net):
        cells = np.unique(net.edge_r7)
        hours = np.arange(24)
        piv = w.pivot_table(index="hour", columns="h3_r7", values="tmp_c", aggfunc="mean").reindex(index=hours)
        piv = piv.reindex(columns=cells)
        fill = piv.mean(axis=1).fillna(DEFAULT_TEMP_C)
        tmp = piv.apply(lambda c: c.fillna(fill)).to_numpy(np.float32)
        col = np.searchsorted(cells, net.edge_r7).astype(np.int32)
        return cls(tmp, np.ones_like(tmp), col)

    def temp_at(self, rows, hour):
        return self.tmp[int(hour) % 24, self.col[rows]]

    def derate_at(self, rows, hour):
        return self.speed_f[int(hour) % 24, self.col[rows]]


def advance(agents, edges, turns, dt_s, period, weather, rng, hour=0, interstate_counts=None, active=None, paths=None):
    """Move every driving agent by `dt_s`: speed on each arc, the turn at each junction, lateral error, clocks and charge.

    `edges` is the `Net` of `Net.from_frames(edges, nodes, turns, ...)` (`turns` is already in it). `period` is CMAP's period 0
    to 8; `weather` a `Weather` or None; `interstate_counts`, a (2, n_interstate) array when given, gets the weight of each agent that enters an Interstate edge (row 0 trucks, row 1 EVs).
    A vehicle with a route (`route_ptr` below `route_end`, the arcs in `paths`) drives it arc by arc and holds at the end of the
    last one; a vehicle without drives the tilted walk toward its target. A vehicle with no way on is marked STUCK. The clocks `d` and `b` run while driving, `w` while on duty. `active` limits the
    search for moving agents to those indices.
    """
    net = edges
    ag = agents
    pool = np.arange(len(ag)) if active is None else np.asarray(active)
    s = ag.status[pool]
    moving = pool[(s == st.DRIVING) | (s == st.SEEKING)]
    on_duty = pool[(s == st.DRIVING) | (s == st.SEEKING) | (s == st.QUEUED) | (s == st.PARKED) | (s == st.OVERFLOW)]
    ag.w_s[on_duty] += dt_s
    if moving.size == 0:
        return
    ag.d_s[moving] += dt_s
    ag.b_s[moving] += dt_s
    e = ag.edge[moving].copy()
    off = ag.offset_m[moving].copy()
    rem = np.full(moving.size, float(dt_s))
    vf = ag.vfac[moving]
    mode = ag.cls[moving].astype(np.int64)
    ev = mode == st.EV
    tx, ty = ag.tgt_x[moving], ag.tgt_y[moving]
    rptr, rend = ag.route_ptr[moving].copy(), ag.route_end[moving].copy()
    cls_m, wt_m = ag.cls[moving], ag.weight[moving]
    dist = np.zeros(moving.size)
    kwh = np.zeros(moving.size)
    last_v = np.zeros(moving.size)
    stuck = np.zeros(moving.size, bool)
    alive = np.arange(moving.size)
    for _ in range(MAX_PASSES):
        if alive.size == 0:
            break
        arc = e[alive]
        row = arc >> 1
        v = net.arc_speed(arc, period) * vf[alive]
        if weather is not None:
            v = v * weather.derate_at(row, hour)
        v = np.maximum(v, 0.5)
        left = net.arc_len[arc] - off[alive]
        t_left = left / v
        r = rem[alive]
        stay = r <= t_left
        piece = np.where(stay, v * r, left)
        dist[alive] += piece
        last_v[alive] = v
        evm = ev[alive]
        if evm.any():
            tmp = weather.temp_at(row[evm], hour) if weather is not None else DEFAULT_TEMP_C
            kwh[alive[evm]] += piece[evm] / 1000.0 * kwh_per_km(v[evm], tmp)
        s = alive[stay]
        off[s] += piece[stay]
        rem[s] = 0.0
        c = alive[~stay]
        if c.size == 0:
            break
        rem[c] -= t_left[~stay]
        nxt = np.full(c.size, -1, np.int64)
        routed = rptr[c] >= 0
        follow = routed & (rptr[c] < rend[c])
        if follow.any():
            cf = c[follow]
            nxt[follow] = net.decode(net.a_to[e[cf]], paths[rptr[cf]])  # the path is choices at the end node of the arc the vehicle is on
            rptr[cf] += 1
        hold = routed & ~follow  # the route is driven: wait at the end of its last arc
        if hold.any():
            ch = c[hold]
            off[ch] = net.arc_len[e[ch]]
            rem[ch] = 0.0
        walk = ~routed
        if walk.any():
            cw = c[walk]
            nxt[walk] = net.next_arc(e[cw], tx[cw], ty[cw], mode[cw], rng)
        dead = (nxt < 0) & ~hold
        if hold.any():
            c, nxt = c[~hold], nxt[~hold]
            dead = dead[~hold]
        if dead.any():
            stuck[c[dead]] = True
            off[c[dead]] = net.arc_len[e[c[dead]]]
        c, nxt = c[~dead], nxt[~dead]
        e[c] = nxt
        off[c] = 0.0
        if interstate_counts is not None:
            ii = net.interstate_idx[nxt >> 1]
            hit = ii >= 0
            if hit.any():
                np.add.at(interstate_counts, (cls_m[c][hit], ii[hit]), wt_m[c][hit])
        alive = c
    ag.edge[moving] = e
    ag.route_ptr[moving] = rptr
    ag.offset_m[moving] = off
    ag.speed_ms[moving] = last_v
    ag.dist_m[moving] += dist
    evi = moving[ev]
    if evi.size:
        ag.soc[evi] -= kwh[ev] / ag.battery_kwh[evi]
    ag.lateral_m[moving] = np.clip(rng.normal(0.0, LATERAL_SD_M, moving.size), -ag.half_width_m[moving], ag.half_width_m[moving])
    if stuck.any():
        ag.status[moving[stuck]] = st.STUCK
