"""Agents (struct-of-arrays numpy), their spawn from the demand rows, and the static site arrays."""
import numpy as np

TRUCK, EV = 0, 1
(PENDING, DRIVING, SEEKING, QUEUED, PARKED, DONE, OVERFLOW, EXITED, STUCK) = range(9)
SEGMENTS = ("T1", "T2", "T3", "T4", "E1", "E2", "E3", "E4", "E5", "E6")
LOCAL_SAMPLED = ("T1", "T2", "E1")  # home-based segments that never need a public stop; sampled, each agent weighs 1 / sample
HOURS_D, HOURS_W, HOURS_B = 11 * 3600.0, 14 * 3600.0, 8 * 3600.0  # 49 CFR 395.3: driving, on-duty window, driving since a break
SEEK_AT = 0.85  # a driver looks for a stop at this share of the limit (config_nb FATIGUE_SEEK)

# CMAP's eight periods in local hours (data user guide): 8 pm-6 am, 6-7, 7-9, 9-10, 10-2, 2-4, 4-6, 6-8 pm
TOD_HOURS = {
    "TOD1": ((0.0, 6.0), (20.0, 24.0)),
    "TOD2": ((6.0, 7.0),),
    "TOD3": ((7.0, 9.0),),
    "TOD4": ((9.0, 10.0),),
    "TOD5": ((10.0, 14.0),),
    "TOD6": ((14.0, 16.0),),
    "TOD7": ((16.0, 18.0),),
    "TOD8": ((18.0, 20.0),),
}

# Assumed starting conditions, swept by the caller (params "hos0" and "soc0"): not observations.
HOS0 = {"T3": (3.0, 2.0), "T4": (3.0, 2.0)}  # Beta(a, b) of the share of the driving limit already used when a long-haul truck enters
SOC0 = {"E1": (8.0, 2.0), "E2": (2.5, 1.5), "E3": (2.0, 2.0), "E4": (4.0, 2.0), "E5": (3.0, 2.0), "E6": (2.5, 2.5)}

_FIELDS = {
    "id": ("i8", 0), "cls": ("i1", 0), "segment": ("i1", 0), "edge": ("i8", 0), "offset_m": ("f8", 0.0),
    "speed_ms": ("f8", 0.0), "d_s": ("f8", 0.0), "w_s": ("f8", 0.0), "b_s": ("f8", 0.0), "soc": ("f8", np.nan),
    "battery_kwh": ("f8", np.nan), "target_site": ("i8", -1), "status": ("i1", 0), "lateral_m": ("f8", 0.0),
    "t_depart": ("f8", 0.0), "origin_node": ("i8", -1), "dest_lon": ("f8", 0.0), "dest_lat": ("f8", 0.0),
    "dest_exit": ("?", False), "dest_x": ("f8", 0.0), "dest_y": ("f8", 0.0), "tgt_x": ("f8", 0.0), "tgt_y": ("f8", 0.0),
    "vfac": ("f8", 1.0), "dist_m": ("f8", 0.0), "half_width_m": ("f8", 3.5), "aware": ("?", False),
    "weight": ("f8", 1.0), "local": ("?", False), "soc_trig": ("f8", 0.25), "soc_res": ("f8", 0.07),
    "t_site_arr": ("f8", np.inf), "t_free": ("f8", np.inf), "dwell_s": ("f8", 0.0), "kind": ("i1", 0),
    "t_need": ("f8", np.nan), "t_first_arr": ("f8", np.nan), "t_served": ("f8", np.nan), "wait_s": ("f8", np.nan),
    "tries": ("i2", 0), "needed": ("?", False), "served": ("?", False), "arrived": ("?", False), "t_end": ("f8", np.nan),
    "trip_cap_s": ("f8", np.inf), "t_spawn": ("f8", np.nan), "tried_mask": ("i8", 0),
    "route_ptr": ("i8", -1), "route_end": ("i8", -1), "main_ptr": ("i8", -1), "main_end": ("i8", -1), "det_ptr": ("i8", -1), "det_end": ("i8", -1),  # the arcs still to drive (a route), and the main route kept while a detour is driven
    "dest_node": ("i8", -1), "patience_s": ("f8", np.inf), "lost": ("?", False), "t_leave": ("f8", np.nan),
    "stretched": ("?", False), "det_s": ("f8", 0.0), "leave_node": ("i8", -1),
    # the need of the current stop: whether the vehicle was inside the travel-time table at some step of it, whether a site was
    # offered since, and the arc it was on when it began to look
    "need_cov": ("?", False), "offered": ("?", False), "need_edge": ("i8", -1),
    # what the vehicle saw over the whole need (a vehicle that runs out has no hours or charge left at its last look, so that look
    # says nothing): a site of its kind in reach at some look; a look with sites in reach and none offered (all full, closed or
    # tried); an EV whose only sites with room lay beyond its detour cap at such a look
    "reach_ever": ("?", False), "full_ever": ("?", False), "cap_room": ("?", False),
}
ROUTED = SEGMENTS  # every trip follows the shortest path of its origin and destination nodes


class Agents:
    """Numpy struct-of-arrays. `status` is one of PENDING .. STUCK; `edge` is an arc (two per edge: forward, reverse)."""

    def __init__(self, n=0):
        object.__setattr__(self, "n", int(n))
        for name, (dt, fill) in _FIELDS.items():
            object.__setattr__(self, name, np.full(int(n), fill, dtype=dt))

    def __len__(self):
        return self.n

    def fields(self):
        return list(_FIELDS)


def fatigue_of(ag, idx=None):
    """`F = max(d / 11 h, w / 14 h, b / 8 h)` of the agents `idx` (all when None)."""
    sl = slice(None) if idx is None else idx
    return np.maximum(np.maximum(ag.d_s[sl] / HOURS_D, ag.w_s[sl] / HOURS_W), ag.b_s[sl] / HOURS_B)


def _hour_weights(demand):
    """Trips per hour of the day, from the rows that have a period; flat when no row does."""
    w = np.zeros(24)
    sub = demand[demand["tod"] != "daily"]
    if len(sub):
        for tod, g in sub.groupby("tod", observed=True):
            pieces = TOD_HOURS[tod]
            span = sum(b - a for a, b in pieces)
            for a, b in pieces:
                for h in range(int(a), int(b)):
                    w[h] += g["trips"].sum() / span
    if w.sum() <= 0:
        w[:] = 1.0
    return w / w.sum()


def _departures(tods, rng, shape):
    """Seconds after local midnight for each row of `tods` (a numpy array of period names)."""
    out = np.empty(len(tods))
    cum = np.cumsum(shape)
    for tod in np.unique(tods):
        m = tods == tod
        k = int(m.sum())
        if tod == "daily":
            h = np.searchsorted(cum, rng.random(k) * cum[-1], side="right").clip(0, 23)
            out[m] = (h + rng.random(k)) * 3600.0
        else:
            pieces = TOD_HOURS[tod]
            lens = np.array([b - a for a, b in pieces])
            which = rng.choice(len(pieces), size=k, p=lens / lens.sum())
            lo = np.array([a for a, _ in pieces])[which]
            out[m] = (lo + rng.random(k) * lens[which]) * 3600.0
    return out


def spawn(demand_pdf, rng, t0=0.0, local_sample=1.0, params=None):
    """One agent per whole vehicle trip of `demand_pdf` (columns segment, tod, trips, origin_node, dest_lon, dest_lat, dest_exit).

    Departure times fall in the row's period (`daily` follows the hourly shape of the other rows); trucks and EVs get their
    start clocks and charge by segment. The home-based segments `LOCAL_SAMPLED` keep `local_sample` of their trips and each
    kept agent weighs `1 / local_sample` in the density counts (they never take a place at a site).
    """
    params = params or {}
    d = demand_pdf.reset_index(drop=True)
    seg_row = d["segment"].to_numpy()
    local_row = np.isin(seg_row, LOCAL_SAMPLED)
    # a row holds a fractional number of trips (CMAP's flows are spread over origins, destinations and periods): it spawns
    # the whole part and one more vehicle with the probability of the rest, so the expected number is the trips of the row
    if "sample_u" in d:  # the rows of the sample are fixed in the demand (the routes are built for them): a kept row spawns all its trips
        keep = ~local_row | (d["sample_u"].to_numpy(float) < local_sample)
        expect = d["trips"].to_numpy(float) * keep
    else:
        expect = d["trips"].to_numpy(float) * np.where(local_row & (local_sample < 1.0), local_sample, 1.0)
    whole = np.floor(expect + 1e-9)
    n_row = (whole + (rng.random(len(d)) < (expect - whole))).astype(np.int64)
    rows = np.repeat(np.arange(len(d)), n_row)
    n = len(rows)
    ag = Agents(n)
    ag.id[:] = np.arange(n)
    seg = seg_row[rows]
    ag.segment[:] = [SEGMENTS.index(s) for s in seg]
    ag.cls[:] = np.where(np.char.startswith(seg.astype(str), "T"), TRUCK, EV)
    ag.local[:] = local_row[rows]
    ag.weight[:] = np.where(ag.local, 1.0 / local_sample if local_sample < 1.0 else 1.0, 1.0)
    ag.t_depart[:] = t0 + _departures(d["tod"].to_numpy()[rows], rng, _hour_weights(d))
    ag.origin_node[:] = d["origin_node"].to_numpy()[rows]
    ag.dest_lon[:] = d["dest_lon"].to_numpy()[rows]
    ag.dest_lat[:] = d["dest_lat"].to_numpy()[rows]
    ag.dest_exit[:] = d["dest_exit"].to_numpy()[rows]
    if "dest_node" in d:
        ag.dest_node[:] = d["dest_node"].to_numpy(np.int64)[rows]
    ag.status[:] = PENDING
    ag.vfac[:] = np.exp(rng.normal(0.0, 0.10, n))  # each driver's own speed against the road's
    ag.half_width_m[:] = 3.5
    ag.t_spawn[:] = ag.t_depart

    hos0 = {**HOS0, **(params.get("hos0") or {})}
    for s, spec in hos0.items():
        m = seg == s
        k = int(m.sum())
        if not k:
            continue
        if isinstance(spec, (int, float)):  # a fixed start fatigue (tests, sweeps)
            d0 = np.full(k, float(spec) * HOURS_D)
            w0, b0 = d0.copy(), np.zeros(k)
        else:
            f = np.minimum(rng.beta(spec[0], spec[1], k), 0.98)
            d0 = f * HOURS_D
            w0 = np.minimum(d0 + rng.random(k) * 3 * 3600.0, 0.999 * HOURS_W)
            b0 = np.minimum(d0, rng.random(k) * HOURS_B)
        ag.d_s[m], ag.w_s[m], ag.b_s[m] = d0, w0, b0
    soc0 = {**SOC0, **(params.get("soc0") or {})}
    ev = ag.cls == EV
    ag.battery_kwh[ev] = np.clip(rng.normal(75.0, 12.0, int(ev.sum())), 40.0, 110.0)
    for s, (a, b) in soc0.items():
        m = seg == s
        k = int(m.sum())
        if k:
            ag.soc[m] = np.clip(rng.beta(a, b, k), 0.02, 1.0)
    ag.soc_trig[ev] = rng.uniform(0.20, 0.30, int(ev.sum()))
    ag.soc_res[ev] = rng.uniform(0.05, 0.10, int(ev.sum()))
    return ag


class Sites:
    """The sites of an inventory as arrays; row `i` of every array is one site.

    `site_id` is the key of the row (unique in the inventory), `out_id` the resolved site it is reported as and `tt_site` the
    resolved site whose travel times it uses. `cap` is the places there are: a closed record has none, though a driver who reads
    the inventory is sent to it.
    """

    CLASSES = ("truck_stop", "public_parking", "ev_dc", "ev_l2")

    def __init__(self, df):
        d = df.reset_index(drop=True)
        self.n = len(d)
        self.site_id = d["site_id"].to_numpy(np.int64)
        self.out_id = d["out_id"].to_numpy(np.int64) if "out_id" in d else self.site_id
        self.tt_site = d["tt_site"].to_numpy(np.int64) if "tt_site" in d else self.site_id
        self.site_class = d["site_class"].to_numpy()
        self.cls_code = np.array([self.CLASSES.index(c) for c in self.site_class], dtype=np.int8)
        self.kind = np.where(self.cls_code <= 1, TRUCK, EV).astype(np.int8)
        self.lon = d["lon"].to_numpy(float)
        self.lat = d["lat"].to_numpy(float)
        self.site_h3_15 = d["site_h3_15"].to_numpy(np.int64)
        self.node = d["node"].to_numpy(np.int64)
        self.open = d["open"].to_numpy(bool) if "open" in d else np.ones(self.n, bool)
        self.cap_listed = d["capacity"].to_numpy(float).astype(np.int64)
        self.cap = np.where(self.open, self.cap_listed, 0).astype(np.int64)
        self.kw = d["kw_per_port"].fillna(0.0).to_numpy(float)
        self.sess_min = d["session_min_mean"].fillna(32.8).to_numpy(float)
        self.sess_sigma = d["session_sigma"].fillna(0.6).to_numpy(float)
        self.mu_h = d["mu_per_h"].fillna(60.0 / 32.8).to_numpy(float)
        self.lam_peak = d["lambda_peak_per_h"].fillna(0.0).to_numpy(float)
        self.util = d["util"].fillna(0.0).to_numpy(float)
        self.util_peak = d["util_peak"].fillna(0.0).to_numpy(float)
        self.index = {int(s): i for i, s in enumerate(self.site_id)}

    def lam_offpeak(self):
        """Arrivals per hour outside noon to 6 pm that keep the 24-hour mean utilisation (see `chicago.evq`)."""
        u_off = np.clip((24 * self.util - 6 * self.util_peak) / 18.0, 0.0, None)
        return u_off * self.cap * self.mu_h


def sites_frame(raw_sites):
    """The sites of an inventory: every row has a count (the inventory builder gives one to each)."""
    return raw_sites[raw_sites["capacity"].notna()].reset_index(drop=True)


