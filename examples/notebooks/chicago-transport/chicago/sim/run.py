"""One simulation run: the inputs, the 30-second loop and the tables it returns.

The loop, in this order each step: new departures, background EV arrivals and releases at the sites, motion, arrivals at
sites, the line at each charger, vehicles that need a site choose one (the arm), trips that end, vehicles with nowhere to
stop. Every 5 minutes the sites' state and the density of vehicles per res 9 and res 10 cell are recorded.

Background load: a truck site starts each hour with `bg_share` of the occupancy of the TPIMS-fitted profile. A charger has
`ev_bg_share` of the arrivals of the utilisation fitted in Part 7 (an M/M/c queue): 0 unless a caller sets it, since the only
EV figure (16.2% a day) is the check of the runs. The simulated agents take places on top of the load.

A need for a site opens when a vehicle first looks for one and closes when it is served. Its time to a place runs from the
opening to the service; a need never served is censored where the vehicle gives up (overflow, end of trip) or the run ends.
"""
import json
import os
import time
from collections import defaultdict

import numpy as np
import pandas as pd

from .. import ring
from . import arms as arms_mod
from . import choice
from . import inventory as inventory_mod
from . import routing
from . import state as st
from . import step

METRIC_COLS = ("overflow", "served_share", "p95_wait_min", "mean_wait_min", "share_wait_over_30", "mean_ttp_min", "p95_ttp_min", "idle_site_share",
               "absorbed_by_ring", "n_agents")
INPUT_FILES = ("edges", "nodes", "turns", "tt", "cells", "sites", "sites_single", "alias", "occupancy", "demand", "weather")
OPTIONAL_FILES = ("routes", "general")  # the paths of long trips, and the hourly vehicles of general traffic per cell
SINGLE_ARMS = ("A0", "A1")  # the arms that read the records of one source; the others read the resolved sites
HEARTBEAT_STEPS = 120  # a run writes its progress every hour of the simulated day
COVER_M = 2000.0  # an agent mid-route uses the travel times of the nearest origin cell with rows if one lies within this
CORE_M = ring.CORE_MI * 1609.344  # the core of Part 8: the travel-time table covers its cells, the ring beyond has none
COVER_CORE_M = 5000.0  # inside the core a road between the cells of the table reaches a cell this far (the holes are 2 to 3.4 km)
ARRIVE_M = 800.0  # a trip ends when the vehicle is this close to its destination at the end of a step
PEAK_HOURS = (12, 18)  # EV load peaks from noon to 6 pm
SESSION_MAX_L2_S = 3 * 3600.0
EV_CHARGE_TO = 0.80
CHARGE_EFF = 0.9
TRUCK_BREAK_S, TRUCK_REST_S = 1800.0, 10 * 3600.0
LON0, LAT0 = -87.6298, 41.8781
ROUTED_IDX = np.array([st.SEGMENTS.index(x) for x in st.ROUTED])
PATIENCE_MIN = (15.0, 45.0)  # an EV in line leaves after a patience drawn between these minutes (assumed)
RING_MARGIN_MIN = 30.0  # a through vehicle that can reach its exit with this much left stretches to a site beyond it (assumed)
CRUISE_MS = 25.0  # the speed a remaining distance is turned into time at, for the stretch rule
DENS_DTYPES = {  # the columns of the tables a run writes in parts
    "density_r9": {"t": "float64", "h3_r9": "int64", "n_trucks": "int32", "n_evs": "int32", "n_general": "int32"},
    "density_r10": {"t": "float64", "h3_r10": "int64", "n_trucks": "int32", "n_evs": "int32", "n_general": "int32"},
    "site_state": {"t": "float64", "site_id": "int64", "occupied": "int32", "queue": "int32", "reserved": "int32", "agents": "int32"},
    "trace": {"t": "float64", "agent": "int64", "cls": "object", "lon": "float64", "lat": "float64"},
}
PATHS_HIGH = 4_000_000  # detour arcs kept before the store drops the paths nobody drives
FULL_TREES = 8  # unbounded searches from a site kept per kind of vehicle and direction (each holds the whole graph)
REJOIN_SCAN = 1500  # arcs of the route ahead a vehicle may rejoin after a stop
SEEK_WIDEN, SEEK_FLOOR_S = 2.0, 900.0  # the wider search for the way to a site: this many times the table's time, and at least this far
ID_COLS = {  # 64-bit ids of the inputs: a float column would have rounded them
    "edges": ("id", "source", "target"), "nodes": ("id",), "tt": ("site_id", "h3_r9"), "cells": ("h3_r9", "node"),
    "sites": ("site_id", "out_id", "tt_site", "node", "site_h3_15"), "sites_single": ("site_id", "out_id", "tt_site", "node", "site_h3_15"),
    "alias": ("site_id", "keep_id"), "demand": ("origin_node", "dest_node"),
}
ROUTE_RESERVE = 6_000_000  # arcs kept free in the path store for the detours of one run


# ---- inputs -------------------------------------------------------------------------------------------------------


def _write_frame(df, path):
    out = df.copy(deep=False)
    out.attrs = {}  # a frame from Spark Connect carries plan metrics that parquet cannot store
    out.to_parquet(path, index=False)


def save_inputs(raw, folder):
    os.makedirs(folder, exist_ok=True)
    for k in INPUT_FILES + OPTIONAL_FILES:
        if k in raw and isinstance(raw[k], pd.DataFrame):
            _write_frame(raw[k], os.path.join(folder, f"{k}.parquet"))
    with open(os.path.join(folder, "meta.json"), "w") as f:
        json.dump(raw.get("meta", {}), f)


def _read(path):
    """A parquet file as a frame; a BIGINT column with nulls stays integer (pandas would turn it into a float and round 64-bit ids)."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    return pq.read_table(path).to_pandas(types_mapper={pa.int64(): pd.Int64Dtype()}.get)


def _read_routes(path):
    """`(mode, o, d, ptr, arcs)` of a routes file (columns `mode`, `o`, `d`, `arcs`), the choices of the paths (`step.Net.encode`) as one flat uint8 array."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    t = pq.read_table(path, columns=["mode", "o", "d", "arcs"])
    col = t.column("arcs").combine_chunks()
    buf = col.buffers()
    width = np.int64 if pa.types.is_large_binary(col.type) else np.int32
    off = np.frombuffer(buf[1], dtype=width)[col.offset: col.offset + len(col) + 1].astype(np.int64)
    flat = np.frombuffer(buf[2], dtype=np.uint8)[off[0]: off[-1]]
    return t.column("mode").to_numpy(), t.column("o").to_numpy(), t.column("d").to_numpy(), off - off[0], flat


class SpillList:
    """The frames of one table of a run, kept in memory up to `max_rows` and then written to a part file of `folder`.

    A day of density rows is several hundred MB, and joining them at the end doubles it; a Serverless task has no room for
    that. `to_parquet` writes the parts one after the other into one file and removes them, so only a part is ever in memory.
    """

    def __init__(self, folder, name, dtypes, max_rows=500_000):
        self.folder, self.name, self.dtypes, self.max_rows = folder, name, dtypes, int(max_rows)
        self.parts, self.rows, self._buf, self._n = [], 0, [], 0
        os.makedirs(folder, exist_ok=True)

    def append(self, df):
        if len(df):
            self._buf.append(df.astype(self.dtypes))
            self._n += len(df)
            self.rows += len(df)
            if self._n >= self.max_rows:
                self._flush()

    def _flush(self):
        if self._buf:
            path = os.path.join(self.folder, f"{self.name}-{len(self.parts):05d}.parquet")
            pd.concat(self._buf, ignore_index=True).to_parquet(path, index=False, compression="zstd")
            self.parts.append(path)
            self._buf, self._n = [], 0

    def __len__(self):
        return self.rows

    def to_parquet(self, path, index=False, compression="zstd", **kw):
        import pyarrow as pa
        import pyarrow.parquet as pq

        self._flush()
        kinds = {"float64": pa.float64(), "int64": pa.int64(), "int32": pa.int32(), "object": pa.string()}
        schema = pa.schema([(c, kinds[t]) for c, t in self.dtypes.items()])
        with pq.ParquetWriter(path, schema, compression=compression) as w:
            for part in self.parts:
                w.write_table(pq.read_table(part).cast(schema))
                os.remove(part)
        self.parts = []


def trim_memory():
    """Hand the memory a stage freed back to the system (glibc keeps it otherwise, and the task's footprint is what the cluster limits)."""
    import gc

    gc.collect()
    try:
        import pyarrow as pa

        pa.default_memory_pool().release_unused()  # arrow's pool keeps what a parquet read freed
    except Exception:  # noqa: BLE001
        pass
    try:
        import ctypes

        ctypes.CDLL("libc.so.6").malloc_trim(0)
    except (OSError, AttributeError):
        pass


class LazyInputs:
    """The inputs of a folder, each read when `pop` or `[]` asks for it: a task holds one frame at a time, not all of them.

    `Prepared(..., consume=True)` pops each as it turns it into arrays, so the frame is freed before the next is read.
    """

    def __init__(self, folder):
        try:  # the system allocator gives freed memory back; arrow's own pool keeps it, which is a quarter of a GB here
            import pyarrow as pa

            pa.set_memory_pool(pa.system_memory_pool())
        except Exception:  # noqa: BLE001
            pass
        self.folder = folder
        names = [k for k in INPUT_FILES + OPTIONAL_FILES if os.path.exists(os.path.join(folder, f"{k}.parquet"))]
        self.names = set(names) | ({"routes"} if os.path.exists(os.path.join(folder, "routes.parquet")) else set())
        mp = os.path.join(folder, "meta.json")
        self.meta = json.load(open(mp)) if os.path.exists(mp) else {}

    def __contains__(self, k):
        return k in self.names or k == "meta"

    def get(self, k, default=None):
        return self[k] if k in self else default

    def __getitem__(self, k):
        if k == "meta":
            return self.meta
        if k not in self.names:
            raise KeyError(k)
        path = os.path.join(self.folder, f"{k}.parquet")
        if k == "routes":
            return _read_routes(path)
        return _read(path) if k == "occupancy" else pd.read_parquet(path)

    def pop(self, k, *default):
        if k == "meta":
            return self.meta
        if k not in self.names:
            if default:
                return default[0]
            raise KeyError(k)
        v = self[k]
        self.names.discard(k)
        return v


def _check_ids(name, frame):
    """Refuse a frame whose 64-bit id columns are not integers: a float column has rounded the ids, and a site or node would be lost."""
    if not isinstance(frame, pd.DataFrame):
        return
    bad = [c for c in ID_COLS.get(name, ()) if c in frame and len(frame) and not pd.api.types.is_integer_dtype(frame[c])]
    if bad:
        raise ValueError(f"The input {name} has id columns that are not integers ({', '.join(f'{c}: {frame[c].dtype}' for c in bad)}), so 64-bit ids may be rounded. "
                         "Fix: build the inputs again (run Part 9a with a new INPUTS_VERSION), which writes them as BIGINT.")


def load_inputs(folder, lazy=False):
    if lazy:
        return LazyInputs(folder)
    raw = {k: pd.read_parquet(os.path.join(folder, f"{k}.parquet")) for k in INPUT_FILES if k != "occupancy"}
    raw["occupancy"] = _read(os.path.join(folder, "occupancy.parquet"))
    if os.path.exists(os.path.join(folder, "routes.parquet")):
        raw["routes"] = _read_routes(os.path.join(folder, "routes.parquet"))
    if os.path.exists(os.path.join(folder, "general.parquet")):
        raw["general"] = pd.read_parquet(os.path.join(folder, "general.parquet"))
    mp = os.path.join(folder, "meta.json")
    raw["meta"] = json.load(open(mp)) if os.path.exists(mp) else {}
    return raw


class Prepared:
    """The inputs of a run as arrays, built once per process: the same object serves every run of a task."""

    def __init__(self, raw, consume=False, inventory="resolved"):
        """`consume` empties `raw` as each frame is turned into arrays, so the peak memory is lower (a Serverless task has little).

        `inventory` is `resolved` (every resolved site) or `single` (the records of one source): the sites of the choice set
        and the travel-time rows of each.
        """
        if inventory not in ("resolved", "single"):
            raise ValueError(f"unknown inventory {inventory!r}; it is 'resolved' or 'single'")
        self.inventory = inventory
        # searches from a site depend on the roads alone, so the runs of a task share them (kept within a budget of entries)
        self.rev, self.fwd = {}, {}
        def take(k):
            if consume:
                trim_memory()  # the frame before this one is freed: give its memory back before the next is read
                v = raw.pop(k)
            else:
                v = raw[k]
            _check_ids(k, v)
            return v

        meta = raw.get("meta", {})
        lon0, lat0 = meta.get("lon0", LON0), meta.get("lat0", LAT0)
        self.meta = meta
        self.net = step.Net(take("edges"), take("nodes"), take("turns"), lon0, lat0)
        mine, other = ("sites", "sites_single") if inventory == "resolved" else ("sites_single", "sites")
        sites_raw = take(mine)
        if other in raw:
            take(other)
        sites = st.Sites(st.sites_frame(sites_raw))
        self.sites = sites
        tt = take("tt")
        alias = take("alias") if "alias" in raw else None
        if alias is not None and len(alias):  # a site merged into another of its lot has the travel times of the one kept
            tt = tt.assign(site_id=inventory_mod.lookup(tt["site_id"], alias["site_id"], alias["keep_id"], tt["site_id"]))
            tt = tt.sort_values("tt_s", kind="stable").drop_duplicates(["h3_r9", "site_id", "mode", "period"])
        self.tt_table = choice.TTTable(tt, sites.tt_site)
        self.site_node_idx = np.searchsorted(self.net.node_id, sites.node)
        self.routes, self.paths = None, routing.PathStore(np.zeros(0, np.uint8), reserve=ROUTE_RESERVE)
        if "routes" in raw:
            mode, o, d, ptr, arcs = take("routes")
            self.set_routes(routing.RouteTable(mode, o, d, ptr, arcs, len(self.net.node_id)))
            del mode, o, d, ptr, arcs
        weather = take("weather")
        self.weather = step.Weather.from_frame(weather, self.net) if len(weather) else None
        self._cover(take("cells"))
        self._occupancy(take("occupancy"))
        self._ghosts()
        self._general(take("general") if "general" in raw else None)
        self._demand(take("demand"))
        if consume:
            trim_memory()

    def set_routes(self, table):
        """Use `table` (a `routing.RouteTable`) for the long trips; the path store starts from its arcs."""
        if table.arcs.dtype != np.uint8:  # a table of arc numbers is turned into choices, the form of the store
            table.arcs = self.net.encode(table.arcs)
        self.paths = routing.PathStore(table.arcs, reserve=ROUTE_RESERVE, on_disk=len(table.arcs) > 50_000_000)
        table.arcs = None  # the store holds the arcs; a second copy of them is 190 MB a task
        self.routes = table

    def _general(self, g):
        """General traffic: vehicles on the road of each cell in each hour, as sorted cell arrays by resolution and hour."""
        self.general = {9: {}, 10: {}}
        if g is None or len(g) == 0:
            return
        for (res, hour), x in g.groupby(["res", "hour"]):
            x = x.sort_values("h3")
            self.general[int(res)][int(hour)] = (x["h3"].to_numpy(np.int64), x["vehicles"].to_numpy(float))

    def general_at(self, cells, hour, res):
        """General traffic vehicles in each of `cells` during `hour` of the day (0 where the cell has none)."""
        ent = self.general[res].get(int(hour))
        if ent is None or len(cells) == 0:
            return np.zeros(len(cells))
        ids, v = ent
        pos = np.clip(np.searchsorted(ids, cells), 0, len(ids) - 1)
        return np.where(ids[pos] == cells, v[pos], 0.0)

    def _cover(self, cells):
        from scipy.spatial import cKDTree

        net = self.net
        ax, bx = net.a_from[0::2], net.a_to[0::2]
        mx, my = (net.node_x[ax] + net.node_x[bx]) / 2, (net.node_y[ax] + net.node_y[bx]) / 2
        lx, ly = net.xy(np.array([self.meta.get("lon0", LON0)]), np.array([self.meta.get("lat0", LAT0)]))
        self.edge_r_m = np.hypot(mx - lx[0], my - ly[0])  # how far each edge lies from the centre of the core
        reach = cover_radius_m(self.edge_r_m)
        cov = np.full((2, net.n_edges), -1, np.int32)
        ids = self.tt_table.cell_ids
        for m, mode in enumerate(("truck", "ev")):
            c = cells[(cells["mode"] == mode) & cells["h3_r9"].isin(ids)]
            c = c[net.node_pos(c["node"].to_numpy(np.int64)) >= 0]
            if c.empty:
                continue
            ni = net.node_pos(c["node"].to_numpy(np.int64))
            tree = cKDTree(np.column_stack([net.node_x[ni], net.node_y[ni]]))
            d, j = tree.query(np.column_stack([mx, my]), distance_upper_bound=max(COVER_M, COVER_CORE_M))
            ok = np.isfinite(d) & (d <= reach)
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
                hit = by_site.get((int(s.out_id[i]), h))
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
        node = d["origin_node"].to_numpy(np.int64)
        # a trip starts at a node of the graph and ends at one: a trip whose origin or destination cell has no node within the
        # inputs' far radius (25 km) cannot be driven (it would wander toward a place no road reaches), so it is counted and left out
        orig = np.isin(node, net.node_id)
        dest = np.isfinite(d["dest_lon"].to_numpy(float)) & np.isfinite(d["dest_lat"].to_numpy(float))
        if "dest_node" in d:
            dest &= d["dest_node"].to_numpy(np.int64) >= 0
        known = orig & dest
        total = d.groupby("segment")["trips"].sum()
        no_o = d["trips"].where(~orig, 0.0).groupby(d["segment"]).sum().reindex(total.index)
        no_d = d["trips"].where(orig & ~dest, 0.0).groupby(d["segment"]).sum().reindex(total.index)
        self.uncovered = pd.DataFrame({"trips": total, "no_origin": no_o, "no_destination": no_d, "uncovered": no_o + no_d})
        d = d[known].drop(columns=["origin_h3_r9", "dest_h3_r9"], errors="ignore").copy()
        for c in ("segment", "tod"):  # a few names over millions of rows
            d[c] = d[c].astype("category")
        d["origin_node"] = np.searchsorted(net.node_id, d["origin_node"].to_numpy(np.int64))
        if "dest_node" in d:
            dn = d["dest_node"].to_numpy(np.int64)
            pos = np.clip(np.searchsorted(net.node_id, dn), 0, len(net.node_id) - 1)
            d["dest_node"] = np.where(net.node_id[pos] == dn, pos, -1)
        self.demand = d.reset_index(drop=True)


# ---- the run ------------------------------------------------------------------------------------------------------


def cover_radius_m(r_m):
    """How far from a road edge a cell of the travel-time table may be and still serve it, by the edge's distance from the core's centre."""
    return np.where(np.asarray(r_m) <= CORE_M, COVER_CORE_M, COVER_M)


def loo_background(p, site_ids, site_class, loo_ids, pool_ids=None):
    """The background profile `p` (hours by sites) with each site of `loo_ids` given the mean profile of other sites of `pool_ids`.

    A site of `loo_ids` is a TPIMS site: its own profile holds its own TPIMS series, so it takes the mean of the other sites of
    `pool_ids` of its class instead (of all the other sites of `pool_ids` when its class has no other). `pool_ids` are the fitting
    sites (all of `loo_ids` when not given), so a held-out site's series enters no background. Any other site keeps its profile.
    Returns a new array.
    """
    out = np.array(p, dtype=float, copy=True)
    ids = np.asarray(site_ids, dtype=np.int64)
    cls = np.asarray(site_class).astype(str)
    member = np.isin(ids, np.asarray(list(loo_ids), dtype=np.int64))
    in_pool = member & np.isin(ids, np.asarray(list(loo_ids if pool_ids is None else pool_ids), dtype=np.int64))
    for i in np.flatnonzero(member):
        others = in_pool & (np.arange(len(ids)) != i)
        same = others & (cls == cls[i])
        pool = same if same.any() else others
        if pool.any():
            out[:, i] = np.asarray(p, dtype=float)[:, pool].mean(axis=1)
    return out


def _rss_mb():
    """The memory the process holds now, in MB (0 where /proc is not there)."""
    try:
        with open("/proc/self/statm") as f:
            return int(int(f.read().split()[1]) * os.sysconf("SC_PAGE_SIZE") / 2**20)
    except (OSError, ValueError):
        return 0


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
        if prep.inventory != inventory_of(self.arm):
            raise ValueError(f"arm {self.arm} reads the {inventory_of(self.arm)} inventory but the inputs were prepared with the {prep.inventory} one. Fix: prepare them with run.prepare(raw, arm).")
        # one stream each for the vehicles (spawn, charge, hours, compliance), the load already at the sites, and the choices and motion:
        # the arms of a replicate share the seed, so the first two are the same in every arm, whatever the choices drew
        ss = np.random.SeedSequence(int(params.get("seed", 0)))
        self.rng_spawn, self.rng_bg, self.rng = (np.random.default_rng(s) for s in ss.spawn(3))
        self.seek_at = float(params.get("seek_at", st.SEEK_AT))
        self.ev_detour_max_min = float(params.get("ev_detour_max_min", 10.0))
        self.divisor = float(params.get("divisor", 3.0))
        self.compliance = float(params.get("compliance", 1.0))
        self.dt = float(params.get("dt_s", 30.0))
        self.site_s = float(params.get("site_s", 300.0))
        self.start_s = float(params.get("start_h", 0.0)) * 3600.0
        self.hours = float(params.get("hours", 24.0))
        self.bg_share = float(params.get("bg_share", 1.0))  # of the truck profile
        self.bg_loo_ids = list(params.get("bg_loo_ids") or [])  # TPIMS sites: their background is the fitting sites' profile, not their own
        self.bg_pool_ids = params.get("bg_pool_ids")  # the fitting TPIMS sites the background is pooled over (all of bg_loo_ids when not given)
        self.ev_bg_share = float(params.get("ev_bg_share", 0.0))  # of the charging arrivals of Part 7: no EV source but the check itself
        self.patience = tuple(params.get("patience_min", PATIENCE_MIN))
        self.ring_margin_s = float(params.get("ring_margin_min", RING_MARGIN_MIN)) * 60.0
        self.paths_high = int(params.get("paths_high", PATHS_HIGH))
        self.cap_factor = float(params.get("trip_cap_factor", 3.0))
        self.cap_add_m = float(params.get("trip_cap_add_m", 5000.0))
        s = prep.sites
        S = s.n
        self.res = choice.Reservations(s.cap)
        # what a site is worth to a driver beyond the drive and the wait, in minutes: a public rest area, and the log of the places against a lot of 24
        self.attract_min = (float(params.get("attract_public_min", 0.0)) * (s.cls_code == 1)
                            + float(params.get("attract_cap_min", 0.0)) * np.log(np.maximum(s.cap, 1) / 24.0) * (s.kind == st.TRUCK))
        self.agents = st.Agents(0)
        self.tt = choice.TT(prep.tt_table, prep.net, self.agents, prep.cell_cov)
        self.pidx = 0
        self.hour = 0
        self.paths = prep.paths
        self.paths.reset()
        self.rev, self.fwd = prep.rev, prep.fwd  # bounded searches from a site, by kind of vehicle: the way to it and the way back
        self.bg_occ = np.zeros(S, np.int64)  # trucks parked at a site that the simulated agents did not bring
        self.bg_p = prep.bg_p
        self._loo_background()
        self.occ_a = np.zeros(S, np.int64)  # agents in a place
        self.occ_g = np.zeros(S, np.int64)  # background cars charging
        self.q_g = np.zeros(S, np.int64)  # background cars in line
        self.q_a = np.zeros(S, np.int64)  # agents in line
        self.busy_s = np.zeros(S)
        self.visits = np.zeros(S, np.int64)
        self.peak_active = 0
        self.stuck = 0
        self.cnt = defaultdict(int)  # things the run counts so the notebook can print them: caps, failed routes, closed sites, reneges
        for k in ("rejoin_ahead", "rejoin_replanned", "replan_failed", "seek_route_wide", "seek_route_none", "walk_after_stop", "walk_no_destination", "full_searches"):
            self.cnt[k] = 0
        self.ep_agent, self.ep_wait = [], []  # one row for each wait that ended in a service: the agent and its wait in seconds
        self.ttp_agent, self.ttp_s = [], []  # one row for each need that ended in a service: the agent and its time from the need to the place
        self.full = {}  # unbounded searches from a site, by (kind of vehicle, direction, node), the most recent FULL_TREES of each kind
        self.parked_rows = []
        self.interstate = np.zeros((2, max(prep.net.n_interstate, 1)))
        self.occ_hist = {}

    # --- what the arms read
    def queue_len(self, site_idx):
        return (self.q_a + self.q_g)[site_idx]

    def budgets(self, idx):
        """Time in seconds a vehicle can still drive before it must stop, and for an EV the metres its charge reaches.

        The reach uses the cold of the edge the car is on and the speed it drives there, not a fixed temperature and speed.
        """
        ag, net = self.agents, self.prep.net
        idx = np.asarray(idx)
        t_left = np.minimum(np.minimum(st.HOURS_D - ag.d_s[idx], st.HOURS_W - ag.w_s[idx]), st.HOURS_B - ag.b_s[idx])
        ev = ag.cls[idx] == st.EV
        soc = np.nan_to_num(ag.soc[idx], nan=1.0)
        arc = np.clip(ag.edge[idx], 0, None)
        weather = self.prep.weather
        temp = weather.temp_at(arc >> 1, self.hour) if weather is not None else step.DEFAULT_TEMP_C
        v = np.maximum(net.arc_base[arc].astype(float) * ag.vfac[idx], 8.0)
        per_km = step.kwh_per_km(v, temp)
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
        ag = st.spawn(prep.demand, self.rng_spawn, 0.0, local_sample=float(p.get("local_sample", 1.0)), params=p)
        if p.get("free_demand"):  # a task runs one day and has little memory: the rows are in the agents now (`grid._prepared` reads them again)
            prep.demand = None
            trim_memory()
        order = np.argsort(ag.t_depart, kind="stable")
        self.agents = ag
        self.tt.agents = ag
        self.order = order
        self.ptr = int(np.searchsorted(ag.t_depart[order], self.start_s, side="left"))  # a run of a window of the day starts at its first departure
        net = prep.net
        ag.dest_x[:], ag.dest_y[:] = net.xy(ag.dest_lon, ag.dest_lat)
        ag.aware[:] = self.rng_spawn.random(len(ag)) < self.compliance
        ev = ag.cls == st.EV
        ag.patience_s[ev] = self.rng_spawn.uniform(self.patience[0], self.patience[1], int(ev.sum())) * 60.0
        self.trace_ids = self.rng_spawn.choice(len(ag), size=min(int(p.get("trace_n", 300)), len(ag)), replace=False) if len(ag) else np.array([], int)
        self.active = np.zeros(0, np.int64)
        return ag

    # --- searches from a site
    def _cache(self, kind, mode):
        d = self.rev if kind == "rev" else self.fwd
        if mode not in d:
            d[mode] = routing.TreeCache(self.prep.net.roads(mode), kind)
        return d[mode]

    def _detours(self, agents, sites, kind, other_nodes, need_s):
        """Paths between each agent's node `other_nodes` and its site: `(start, end, ok)` of each in the path store.

        `rev` is the way to the site (from the agent's node), `fwd` the way from the site back to the node. A search is made for
        each site and kind of vehicle, and shared by the vehicles that name that site.
        """
        ag, prep = self.agents, self.prep
        n = len(agents)
        start, end, ok = np.full(n, -1, np.int64), np.full(n, -1, np.int64), np.zeros(n, bool)
        ns = prep.site_node_idx[sites]
        key = ag.cls[agents].astype(np.int64) * (len(prep.net.node_id) + 1) + ns
        for k in np.unique(key):
            m = np.flatnonzero(key == k)
            mode, root = int(ag.cls[agents[m[0]]]), int(ns[m[0]])
            road = prep.net.roads(mode)
            tr = self._cache(kind, mode).get(root, float(np.max(need_s[m])))
            if kind == "rev":
                ptr, flat, good = routing.paths_to_root(road, tr, root, other_nodes[m])
            else:
                ptr, flat, good = routing.paths_from_root(road, tr, root, other_nodes[m])
            s0, e0 = self.paths.add(ptr, prep.net.encode(flat), raw=flat)
            start[m], end[m], ok[m] = s0, e0, good
        return start, end, ok

    # --- one step
    def _spawn(self, t):
        ag, net = self.agents, self.prep.net
        hi = np.searchsorted(ag.t_depart[self.order[self.ptr:]], t + self.dt, side="left") + self.ptr
        new = self.order[self.ptr:hi]
        self.ptr = hi
        if new.size == 0:
            return
        zero = (ag.dest_node[new] >= 0) & (ag.dest_node[new] == ag.origin_node[new])  # a trip within one node: there is no road to drive
        if zero.any():
            z = new[zero]
            ag.status[z], ag.arrived[z], ag.t_spawn[z], ag.t_end[z] = st.DONE, True, t, t
            self.cnt["zero_length"] += int(z.size)
            new = new[~zero]
            if new.size == 0:
                return
        ag.tgt_x[new], ag.tgt_y[new] = ag.dest_x[new], ag.dest_y[new]
        routed = np.zeros(len(new), bool)
        rt = self.prep.routes
        if rt is not None and len(rt):
            cand = np.flatnonzero(np.isin(ag.segment[new], ROUTED_IDX) & (ag.dest_node[new] >= 0))
            if cand.size:
                a = new[cand]
                start, end = rt.find(ag.cls[a], ag.origin_node[a], ag.dest_node[a])
                ok = (start >= 0) & (end > start)
                r = a[ok]
                ag.edge[r] = net.decode(ag.origin_node[r], self.paths.arcs[start[ok]])  # the first choice is at the origin node
                ag.route_ptr[r], ag.route_end[r] = start[ok] + 1, end[ok]
                ag.offset_m[r] = 0.0
                ag.status[r] = st.DRIVING
                routed[cand[ok]] = True
                self.cnt["route_missing"] += int((~ok).sum())
        walk = new[~routed]
        self.cnt["walk_no_destination"] += int((ag.dest_node[walk] < 0).sum())
        arc = net.first_arc(ag.origin_node[walk], ag.tgt_x[walk], ag.tgt_y[walk], ag.cls[walk].astype(np.int64), self.rng)
        ok = arc >= 0
        ag.edge[walk[ok]] = arc[ok]
        ag.offset_m[walk[ok]] = 0.0
        ag.status[walk[ok]] = st.DRIVING
        ag.status[walk[~ok]] = st.STUCK
        self.stuck += int((~ok).sum())
        sx, sy = net.node_x[ag.origin_node[new]], net.node_y[ag.origin_node[new]]
        straight = np.hypot(ag.dest_x[new] - sx, ag.dest_y[new] - sy)
        ag.trip_cap_s[new] = self.cap_factor * straight + self.cap_add_m  # a trip that drives more metres than this has lost its way
        ag.t_spawn[new] = t
        self.active = np.concatenate([self.active, new[routed | np.isin(new, walk[ok])]])

    def _loo_background(self):
        """The background of the run: the profile of the inputs, with the TPIMS sites of `bg_loo_ids` given the fitting sites' profile."""
        if self.bg_loo_ids:
            s = self.prep.sites
            self.bg_p = loo_background(self.prep.bg_p, s.out_id, s.site_class, self.bg_loo_ids, self.bg_pool_ids)

    def _hour_start(self, hour):
        """The trucks the profile puts at each site this hour; they never take a place an agent holds."""
        s = self.prep.sites
        tr = s.kind == st.TRUCK
        p = np.clip(self.bg_p[hour] * self.bg_share, 0.0, 1.0)
        draw = self.rng_bg.binomial(s.cap, p)
        room = np.maximum(s.cap - self.occ_a - self.res.held, 0)
        self.bg_occ = np.where(tr, np.minimum(draw, room), 0).astype(np.int64)

    def _ghosts(self, hour, t):
        s = self.prep.sites
        ev = s.kind == st.EV
        if not ev.any():
            return
        done = self.rng_bg.binomial(self.occ_g, 1.0 - np.exp(-s.mu_h * self.dt / 3600.0))
        self.occ_g -= done
        lam = self.prep.lam[hour] * self.ev_bg_share * self.dt / 3600.0  # never the truck share: the chargers have their own
        arr = self.rng_bg.poisson(lam)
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
        """The agents `idx` take a place at their `target_site`: a stall for a truck, a port for an EV.

        The wait is the time from the vehicle's first arrival at any site of this stop to the start of its service: a truck turned
        away from a full lot and served at the next has waited from its first arrival.
        """
        if len(idx) == 0:
            return
        s = self.prep.sites
        ag = self.agents
        site = ag.target_site[idx]
        tr = ag.cls[idx] == st.TRUCK
        first = np.isnan(ag.t_first_arr[idx])
        ag.t_first_arr[idx[first]] = ag.t_site_arr[idx[first]]
        ag.t_served[idx] = t
        direct = immediate & (ag.tries[idx] == 0)  # a place was free on its first arrival: the step the loop notices it in is not a wait
        ag.wait_s[idx] = np.where(direct, 0.0, np.maximum(t - ag.t_first_arr[idx], 0.0))
        ag.served[idx] = True
        self.ep_agent.append(idx.copy())
        self.ep_wait.append(ag.wait_s[idx].copy())
        opened = ~np.isnan(ag.t_need[idx])
        self.ttp_agent.append(idx[opened].copy())
        self.ttp_s.append(np.maximum(t - ag.t_need[idx[opened]], 0.0))
        ag.t_need[idx], ag.need_cov[idx], ag.offered[idx] = np.nan, False, False  # the need is closed: a later one opens anew
        ag.reach_ever[idx], ag.full_ever[idx], ag.cap_room[idx] = False, False, False
        dur = np.zeros(len(idx))
        if (~tr).any():
            e = np.flatnonzero(~tr)
            d, g = self._session(idx[e], site[e])
            dur[e] = d
            ag.soc[idx[e]] = np.minimum(ag.soc[idx[e]] + g / ag.battery_kwh[idx[e]], 1.0)
            ag.kind[idx[e]] = 2
        if tr.any():
            k = np.flatnonzero(tr)
            long = (ag.d_s[idx[k]] >= self.seek_at * st.HOURS_D) | (ag.w_s[idx[k]] >= self.seek_at * st.HOURS_W)
            dur[k] = np.where(long, TRUCK_REST_S + self.rng.random(len(k)) * 1800.0, TRUCK_BREAK_S + self.rng.random(len(k)) * 900.0)
            ag.kind[idx[k]] = np.where(long, 1, 0)
        ag.status[idx] = st.PARKED
        ag.route_ptr[idx] = -1
        ag.t_free[idx] = t + dur
        ag.dwell_s[idx] = dur
        ag.speed_ms[idx] = 0.0
        np.add.at(self.occ_a, site, 1)
        np.add.at(self.visits, site, 1)
        rows = pd.DataFrame(
            {
                "agent": idx, "site_id": s.out_id[site], "cls": np.where(tr, "truck", "ev"), "t_start": t, "t_end": t + dur,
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
        ag.route_ptr[arr], ag.route_end[arr] = -1, -1  # the drive to the site is over; the main route is kept for the way back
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
            is_ev = ag.cls[bad] == st.EV
            line = bad[is_ev & s.open[ag.target_site[bad]]]  # an open charger with every port in use: join the line
            turned = bad[~(is_ev & s.open[ag.target_site[bad]])]  # a full lot, or a closed listing: on to the next site
            if line.size:
                ag.status[line] = st.QUEUED
                np.add.at(self.q_a, ag.target_site[line], 1)
                ag.t_site_arr[line] = np.minimum(ag.t_site_arr[line], t)
            if turned.size:
                self.cnt["closed_arrivals"] += int((~s.open[ag.target_site[turned]]).sum())
                ag.tries[turned] += 1
                self._resume_from_site(turned)
        go = np.concatenate(go)
        if go.size:
            self._begin_service(go, t, immediate=True)

    def _renege(self, t):
        """An EV that has waited in a line longer than its patience leaves it for the next site (a truck at a full lot leaves at once)."""
        ag = self.agents
        q = self.active[ag.status[self.active] == st.QUEUED]
        gone = q[(t - ag.t_site_arr[q]) > ag.patience_s[q]]
        if gone.size == 0:
            return
        np.subtract.at(self.q_a, ag.target_site[gone], 1)
        ag.tries[gone] += 1
        self.cnt["reneged"] += int(gone.size)
        self._resume_from_site(gone)

    def _resume_from_site(self, idx):
        """Put the vehicles `idx` back on the road at the node of their site.

        A vehicle goes back to the node it left its route at, by the reverse of its way there or a search from the site, and
        drives the rest of the route. When that search does not reach the node, it plans the shortest path from the site to its
        destination with a search of the whole graph. Only a vehicle with no destination node would walk, and it is counted.
        """
        ag, net, prep = self.agents, self.prep.net, self.prep
        if len(idx) == 0:
            return
        idx = np.asarray(idx)
        site = ag.target_site[idx]
        node = prep.site_node_idx[site]
        routed = ag.main_ptr[idx] >= 0
        placed = np.zeros(len(idx), bool)
        replan = np.zeros(len(idx), bool)
        if routed.any():
            r = idx[routed]
            # the way back is the reverse of the way there where every arc of it can be driven backwards; a search is for the others
            rev_arcs = [None] * len(r)
            for j, a in enumerate(r):
                if ag.det_ptr[a] >= self.paths.S0:
                    back = self.paths.raw_of(ag.det_ptr[a], ag.det_end[a])[::-1] ^ 1
                    if net.arc_ok[int(ag.cls[a]), back].all():
                        rev_arcs[j] = back
            need = np.array([x is None for x in rev_arcs])
            start, end, ok = np.zeros(len(r), np.int64), np.zeros(len(r), np.int64), np.ones(len(r), bool)
            if need.any():
                start[need], end[need], ok[need] = self._detours(r[need], site[routed][need], "fwd", ag.leave_node[r[need]], np.maximum(ag.det_s[r[need]], 120.0))
            ag.det_ptr[r], ag.det_end[r] = -1, -1
            pos_r = np.flatnonzero(routed)
            for j, a in enumerate(r):
                if not ok[j]:
                    # the node the vehicle left its route at is out of the bounded search from the site (it lies behind a one-way
                    # road): the best node of the route ahead that the search reaches, else a new path from the site
                    path = self._rejoin_ahead(a, node[pos_r[j]])
                    if path is None:
                        replan[pos_r[j]] = True
                    else:
                        self._drive_from(a, node[pos_r[j]], path)
                        placed[pos_r[j]] = True
                        self.cnt["rejoin_ahead"] += 1
                    continue
                if rev_arcs[j] is not None:
                    back = net.encode(rev_arcs[j])
                    self.cnt["rejoin_reversed"] += 1
                else:
                    back = self.paths.arcs[start[j]: end[j]]
                rest = self.paths.arcs[ag.main_ptr[a]: ag.main_end[a]]
                self._drive_from(a, node[pos_r[j]], np.concatenate([back, rest]))
                placed[pos_r[j]] = True
            ag.main_ptr[r], ag.main_end[r] = -1, -1
        replan |= ~routed & (ag.dest_node[idx] >= 0)  # a vehicle off any route that has a destination node plans its path too
        if replan.any():
            rp = np.flatnonzero(replan)
            s0, e0, ok = self._full_paths(idx[rp], node[rp], "fwd", ag.dest_node[idx[rp]])
            self.cnt["rejoin_replanned"] += int(ok.sum())
            for j, a in enumerate(idx[rp]):
                if ok[j]:
                    self._drive_from(a, node[rp[j]], self.paths.arcs[s0[j]: e0[j]], new=False, start=s0[j])
                else:  # the destination cannot be reached from the site by road
                    ag.status[a] = st.STUCK
                    self.cnt["replan_failed"] += 1
                placed[rp[j]] = True
        walk = idx[~placed]
        if walk.size:
            self.cnt["walk_after_stop"] += int(walk.size)
            ag.route_ptr[walk], ag.route_end[walk] = -1, -1
            ag.tgt_x[walk], ag.tgt_y[walk] = ag.dest_x[walk], ag.dest_y[walk]
            arc = net.first_arc(prep.site_node_idx[ag.target_site[walk]], ag.tgt_x[walk], ag.tgt_y[walk], ag.cls[walk].astype(np.int64), self.rng)
            ok = arc >= 0
            ag.edge[walk[ok]] = arc[ok]
            ag.offset_m[walk[ok]] = 0.0
            ag.status[walk[ok]] = st.DRIVING
            ag.status[walk[~ok]] = st.STUCK
        ag.target_site[idx] = -1
        ag.t_site_arr[idx] = np.inf

    def _rejoin_ahead(self, a, root, scan=REJOIN_SCAN):
        """The way on of vehicle `a` from site node `root`: the shortest way to the node of the rest of its route that makes the trip shortest.

        The nodes are the first `scan` of the rest of its route, and the search from the site is the bounded one of the way
        back. Returns the path as choices at the nodes, or None when the search reaches none of them.
        """
        ag, net = self.agents, self.prep.net
        mode = int(ag.cls[a])
        tr = self._cache("fwd", mode).get(int(root), max(float(ag.det_s[a]), 120.0))  # the search of the way back: it is in the cache already
        ch = self.paths.arcs[ag.main_ptr[a]: min(ag.main_end[a], ag.main_ptr[a] + scan)]
        nodes, cum, n, t = [], [], int(ag.leave_node[a]), 0.0
        for c in ch.tolist():  # the nodes of the route ahead, and the free-flow seconds of the route up to each
            arc = int(net.n_arcs[net.n_ptr[n] + c])
            t += float(net.arc_len[arc]) / max(float(net.arc_base[arc]), 0.5)
            n = int(net.a_to[arc])
            nodes.append(n)
            cum.append(t)
        if not nodes:
            return None
        d = tr.dist_of(np.array(nodes)) - np.array(cum)  # the time to the node from the site, less the route time it saves
        if not np.isfinite(d).any():
            return None
        k = int(np.argmin(np.where(np.isfinite(d), d, np.inf)))
        ptr, flat, good = routing.paths_from_root(net.roads(mode), tr, int(root), np.array([nodes[k]]))
        if not good[0]:
            return None
        return np.concatenate([net.encode(flat), self.paths.arcs[ag.main_ptr[a] + k + 1: ag.main_end[a]]])

    def _drive_from(self, a, node, choices, new=True, start=None):
        """Vehicle `a` drives the path `choices` (choices at the nodes) from graph node `node`; an empty path means it is at its destination."""
        ag, net = self.agents, self.prep.net
        if len(choices) == 0:
            ag.status[a] = st.DONE
            ag.arrived[a] = True
            ag.t_end[a] = self.t_now
            return
        if new:
            start = self.paths.add(np.array([0, len(choices)]), choices)[0][0]
        ag.edge[a] = net.decode(np.array([node]), self.paths.arcs[start: start + 1])[0]  # the first choice is at the node of the site
        ag.offset_m[a] = 0.0
        ag.route_ptr[a], ag.route_end[a] = start + 1, start + len(choices)
        ag.status[a] = st.DRIVING

    def _full_tree(self, mode, kind, root):
        """The predecessors of an unbounded search from node `root` (`fwd` on the graph, `rev` on the reversed one), the most recent kept."""
        from collections import OrderedDict

        d = self.full.setdefault((mode, kind), OrderedDict())
        tr = d.get(root)
        if tr is not None:
            d.move_to_end(root)
            return tr
        _, pred = routing.tree(self.prep.net.roads(mode), root, kind)
        tr = pred.astype(np.int32)
        d[root] = tr
        self.cnt["full_searches"] += 1
        while len(d) > FULL_TREES:
            d.popitem(last=False)
        return tr

    def _full_paths(self, agents, roots, kind, other_nodes):
        """Paths between each vehicle's site node `roots` and its node `other_nodes`, from unbounded searches: `(start, end, ok)` in the path store.

        `rev` is the way to the site (from the vehicle's node), `fwd` the way from the site to the node.
        """
        ag, net = self.agents, self.prep.net
        n = len(agents)
        start, end, ok = np.full(n, -1, np.int64), np.full(n, -1, np.int64), np.zeros(n, bool)
        roots = np.asarray(roots, np.int64)
        key = ag.cls[agents].astype(np.int64) * (len(net.node_id) + 1) + roots
        for k in np.unique(key):
            m = np.flatnonzero(key == k)
            mode, root = int(ag.cls[agents[m[0]]]), int(roots[m[0]])
            road = net.roads(mode)
            tr = self._full_tree(mode, kind, root)
            if kind == "rev":
                ptr, flat, good = routing.paths_to_root(road, tr, root, np.asarray(other_nodes)[m])
            else:
                ptr, flat, good = routing.paths_from_root(road, tr, root, np.asarray(other_nodes)[m])
            s0, e0 = self.paths.add(ptr, net.encode(flat), raw=flat)
            start[m], end[m], ok[m] = s0, e0, good
        return start, end, ok

    def _stretch(self, idx):
        """The through vehicles of `idx` that can reach their exit with `ring_margin_min` to spare drive on: a site up the road takes them.

        They are not counted as needing a site here. The agents that must stop now are returned.
        """
        ag = self.agents
        thr = idx[ag.dest_exit[idx]]
        if thr.size == 0:
            return idx
        b_s, b_m = self.budgets(thr)
        net = self.prep.net
        x, y = net.xy_of(ag.edge[thr], ag.offset_m[thr])
        rem_m = np.hypot(x - ag.dest_x[thr], y - ag.dest_y[thr])
        ev = ag.cls[thr] == st.EV
        can = np.where(ev, rem_m + self.ring_margin_s * CRUISE_MS <= b_m, rem_m / CRUISE_MS + self.ring_margin_s <= b_s)
        go = thr[can]
        ag.stretched[go] = True
        self.cnt["stretched"] += int(go.size)
        return idx[~np.isin(idx, go)]

    def _needs(self, t, period):
        self._sync_res()
        ag, net = self.agents, self.prep.net
        act = self.active
        drv = act[(ag.status[act] == st.DRIVING) & (ag.target_site[act] == -1) & ~ag.local[act] & ~ag.stretched[act]]
        if drv.size == 0:
            return
        tr = ag.cls[drv] == st.TRUCK
        f = st.fatigue_of(ag, drv)
        need = np.where(tr, f >= self.seek_at, np.nan_to_num(ag.soc[drv], nan=1.0) <= ag.soc_trig[drv])
        idx = drv[need]
        if idx.size == 0:
            return
        idx = self._stretch(idx)
        if idx.size == 0:
            return
        new = np.isnan(ag.t_need[idx])
        ag.t_need[idx[new]] = t
        ag.need_edge[idx[new]] = ag.edge[idx[new]]
        ag.need_cov[idx] |= self.tt.covered(idx) >= 0  # a site can be offered only inside the table: was the vehicle there at some step of the need
        ag.needed[idx] = True
        if len(getattr(self, "reach", ())) != len(ag):  # what the arms saw at this look: the sites of its kind in reach of each vehicle,
            self.reach = np.full(len(ag), -1, np.int64)   # and whether a site with room lay beyond an EV's detour cap
            self.cap_look = np.zeros(len(ag), bool)
        self.reach[idx] = -1
        self.cap_look[idx] = False
        got = arms_mod.assign(self.arm, idx, self.prep.sites, self.tt, self, self.rng)
        a = np.fromiter(got.keys(), np.int64, len(got))
        left = idx[~np.isin(idx, a)]  # offered nothing this step: none of its kind in reach, or none with room (A0, A2: all tried)
        # kept over the whole need: at the step a vehicle runs out its hours or charge are gone, so its last look finds nothing in reach
        ag.reach_ever[idx] |= self.reach[idx] > 0
        ag.full_ever[left] |= self.reach[left] > 0
        ag.cap_room[left] |= self.cap_look[left] & (self.reach[left] > 0)
        if not got:
            return
        sidx = np.fromiter(got.values(), np.int64, len(got))
        tt_s = self._tt_pairs(a, sidx)
        s = self.prep.sites
        ag.target_site[a] = sidx
        ag.offered[a] = True
        ag.status[a] = st.SEEKING
        ag.t_site_arr[a] = t + tt_s
        ag.det_s[a] = tt_s
        ag.tgt_x[a], ag.tgt_y[a] = net.xy(s.lon[sidx], s.lat[sidx])
        # the drive to the site: the shortest path from the end of the arc the vehicle is on
        u = net.a_to[ag.edge[a]].astype(np.int64)
        ag.leave_node[a] = u
        was_routed = ag.route_ptr[a] >= 0
        ag.main_ptr[a] = np.where(was_routed, ag.route_ptr[a], -1)
        ag.main_end[a] = np.where(was_routed, ag.route_end[a], -1)
        start, end, ok = self._detours(a, sidx, "rev", u, tt_s)
        if (~ok).any():  # no path in the bounded search: a wider one (the table's time is of a cell, the vehicle's node may lie behind a one-way road)
            bad = np.flatnonzero(~ok)
            s2, e2, ok2 = self._detours(a[bad], sidx[bad], "rev", u[bad], np.maximum(SEEK_WIDEN * tt_s[bad], SEEK_FLOOR_S))
            start[bad], end[bad], ok[bad] = s2, e2, ok2
            self.cnt["seek_route_wide"] += int(ok2.sum())
        ag.route_ptr[a[ok]], ag.route_end[a[ok]] = start[ok], end[ok]
        ag.det_ptr[a[ok]], ag.det_end[a[ok]] = start[ok], end[ok]  # kept for the way back
        # no path even then: the vehicle drives on along its route until the table's time brings it to the site (it never walks)
        self.cnt["seek_route_none"] += int((~ok).sum())

    def _tt_pairs(self, agents_idx, site_idx):
        """Travel time from each agent's place to its chosen site, from the table of the current period (free flow if the period has no row)."""
        n = len(agents_idx)
        out = np.full(n, np.nan)
        for pidx in (self.pidx, 0):
            pos, site, t, d = self.tt.lookup(agents_idx, pidx)
            k = pos.astype(np.int64) * (self.prep.sites.n + 1) + site
            order = np.lexsort((t, k))
            k, tt_sorted = k[order], t[order]
            want = np.arange(n, dtype=np.int64) * (self.prep.sites.n + 1) + np.asarray(site_idx, dtype=np.int64)
            at = np.clip(np.searchsorted(k, want), 0, max(len(k) - 1, 0))
            hit = (k[at] == want) if len(k) else np.zeros(n, bool)
            fill = np.isnan(out) & hit
            out[fill] = tt_sorted[at[fill]]
        miss = np.isnan(out)
        if miss.any():  # no row for the pair in either period: ten minutes, and it is counted
            self.cnt["tt_fallback"] += int(miss.sum())
            out[miss] = 600.0
        return out

    def _trips(self, t):
        """End the trip of vehicles that arrive, and count the ones that have driven past their allowance (`lost`)."""
        ag, net = self.agents, self.prep.net
        act = self.active
        drv = act[(ag.status[act] == st.DRIVING)]
        if drv.size == 0:
            return
        x, y = net.xy_of(ag.edge[drv], ag.offset_m[drv])
        routed = ag.route_ptr[drv] >= 0
        at_end = (ag.route_ptr[drv] >= ag.route_end[drv]) & (ag.offset_m[drv] >= net.arc_len[ag.edge[drv]] - 1.0)
        near = np.where(routed, at_end, np.hypot(x - ag.dest_x[drv], y - ag.dest_y[drv]) < ARRIVE_M)
        lost = ~routed & (ag.dist_m[drv] > ag.trip_cap_s[drv])
        arrived = drv[near]
        ag.arrived[arrived] = True
        ex = arrived[ag.dest_exit[arrived]]
        stay = arrived[~ag.dest_exit[arrived]]
        ag.status[stay] = st.DONE
        ag.status[ex] = st.EXITED
        gone = drv[lost & ~near]
        ag.status[gone] = st.DONE
        ag.lost[gone] = True
        ag.t_end[np.concatenate([arrived, gone])] = t

    def _stranded(self, t):
        """A vehicle on its way to a site that runs out of charge (an EV) or hours (a truck) before it gets there stops where it is."""
        ag = self.agents
        sk = self.active[ag.status[self.active] == st.SEEKING]
        if sk.size == 0:
            return
        ev = ag.cls[sk] == st.EV
        dead = np.where(ev, np.nan_to_num(ag.soc[sk], nan=1.0) <= 0.0, st.fatigue_of(ag, sk) >= 1.0)
        stop = sk[dead]
        if stop.size == 0:
            return
        for a in stop.tolist():
            self.res.release(a)
        ag.status[stop] = st.OVERFLOW
        ag.target_site[stop] = -1
        ag.route_ptr[stop], ag.route_end[stop] = -1, -1
        ag.needed[stop] = True
        ag.t_end[stop] = t
        ag.speed_ms[stop] = 0.0
        self.cnt["stranded_seeking"] += int(stop.size)

    def _release_dead(self):
        """A place held for a vehicle that is stuck, out of hours or finished goes back to the site."""
        dead = (st.STUCK, st.OVERFLOW, st.DONE, st.EXITED)
        for a in [a for a in self.res.by_agent if self.agents.status[a] in dead]:
            self.res.release(a)
            self.cnt["held_places_freed"] += 1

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
        hour = int(t // 3600) % 24
        for res in (9, 10):
            cells = np.concatenate([net.cell_of(ag.edge[mv], ag.offset_m[mv], res), (net.node_c9 if res == 9 else net.node_c10)[self._node_of(at)]])
            sel = np.concatenate([mv, at])
            w = ag.weight[sel]
            ev = (ag.cls[sel] == st.EV).astype(np.int64)
            if len(cells) == 0:
                out[res] = pd.DataFrame({c: pd.Series(dtype=t) for c, t in DENS_DTYPES[f"density_r{res}"].items()})  # typed: a float column would round 64-bit cell ids
                continue
            u, inv = np.unique(cells, return_inverse=True)
            nt = np.bincount(inv, weights=w * (1 - ev), minlength=len(u))
            ne = np.bincount(inv, weights=w * ev, minlength=len(u))
            out[res] = pd.DataFrame({"t": t, f"h3_r{res}": u, "n_trucks": np.rint(nt).astype(np.int32), "n_evs": np.rint(ne).astype(np.int32),
                                     "n_general": np.rint(self.prep.general_at(u, hour, res)).astype(np.int32)})
        self.dens9.append(out[9])
        self.dens10.append(out[10])
        occ = self._occupied_total()
        q = self.q_a + self.q_g
        keep = np.flatnonzero((occ > 0) | (q > 0) | (self.res.held > 0))
        rows = pd.DataFrame({"t": t, "site_id": s.out_id[keep], "occupied": occ[keep].astype(np.int32), "queue": q[keep].astype(np.int32), "reserved": self.res.held[keep].astype(np.int32),
                             "agents": self.occ_a[keep].astype(np.int32)})  # the simulated vehicles among the occupied: the rest is the load already there
        self.site_rows.append(rows.groupby(["t", "site_id"], as_index=False).sum())  # two records of one place are one site in the output
        self.occ_hist[int(t // 300)] = occ.copy()
        if len(self.trace_ids):
            tid = self.trace_ids
            m = np.isin(ag.status[tid], (st.DRIVING, st.SEEKING))
            tid = tid[m]
            lon, lat = net.lonlat_of(ag.edge[tid], ag.offset_m[tid], ag.lateral_m[tid])
            self.trace_rows.append(pd.DataFrame({"t": t, "agent": tid, "cls": np.where(ag.cls[tid] == st.TRUCK, "truck", "ev"), "lon": lon, "lat": lat}))

    def _node_of(self, idx):
        """The graph node at a stopped vehicle: its site's node, or the end of its arc."""
        ag, net = self.agents, self.prep.net
        out = net.a_to[ag.edge[idx]].astype(np.int64)
        has = ag.target_site[idx] >= 0
        if has.any():
            out[has] = self.prep.site_node_idx[ag.target_site[idx][has]]
        return out

    def _paths_gc(self):
        """Forget the detour paths nobody drives any more, when they have grown past `paths_high` arcs (a day adds tens of millions)."""
        ps = self.paths
        if ps.top - ps.S0 < self.paths_high:
            return
        ag = self.agents
        dead = np.isin(ag.status, (st.DONE, st.EXITED, st.STUCK, st.OVERFLOW))
        pairs = (("route_ptr", "route_end"), ("main_ptr", "main_end"), ("det_ptr", "det_end"))
        rows = [np.flatnonzero(getattr(ag, a) >= ps.S0) for a, _ in pairs]
        keep = [r[~dead[r]] for r in rows]
        for (a, b), r in zip(pairs, rows):
            gone = r[dead[r]]
            getattr(ag, a)[gone], getattr(ag, b)[gone] = -1, -1
        new_s, new_e = ps.compact(np.concatenate([getattr(ag, a)[k] for (a, _), k in zip(pairs, keep)]),
                                  np.concatenate([getattr(ag, b)[k] for (_, b), k in zip(pairs, keep)]))
        at = 0
        for (a, b), k in zip(pairs, keep):
            getattr(ag, a)[k], getattr(ag, b)[k] = new_s[at: at + len(k)], new_e[at: at + len(k)]
            at += len(k)
        self.cnt["paths_compacted"] += 1

    def _heartbeat(self, k, n_steps, elapsed_s):
        """Write the steps done to the file of `params["heartbeat"]` (when given), so the notebook can show how far a run is."""
        path = self.p.get("heartbeat")
        if path:
            with open(path, "w") as f:
                json.dump({"step": int(k), "n_steps": int(n_steps), "elapsed_s": round(float(elapsed_s), 1), "active": int(len(self.active)), "rss_mb": _rss_mb()}, f)

    def run(self):
        ag = self.start()
        prep, net = self.prep, self.prep.net
        n_steps = int(round(self.hours * 3600.0 / self.dt))
        every = max(int(round(self.site_s / self.dt)), 1)
        self.dens9, self.dens10, self.site_rows, self.trace_rows = [], [], [], []
        spill = self.p.get("spill_dir")
        if spill:  # the tables of the day are written in parts as the run goes (a task has little memory to hold them)
            rows = int(self.p.get("spill_rows", 500_000))
            self.dens9 = SpillList(spill, "density_r9", DENS_DTYPES["density_r9"], rows)
            self.dens10 = SpillList(spill, "density_r10", DENS_DTYPES["density_r10"], rows)
            self.site_rows = SpillList(spill, "site_state", DENS_DTYPES["site_state"], rows)
            self.trace_rows = SpillList(spill, "trace", DENS_DTYPES["trace"], rows)
        last_hour = -1
        t_wall = time.time()
        for k in range(n_steps):
            if k % HEARTBEAT_STEPS == 0:
                self._heartbeat(k, n_steps, time.time() - t_wall)
            t = self.start_s + k * self.dt
            self.t_now = t
            hour = int(t // 3600) % 24
            self.hour = hour
            period = _cmap_period(hour)
            self.pidx = _pidx(period)
            if hour != last_hour:
                self._hour_start(hour)
                last_hour = hour
            self._paths_gc()
            self._spawn(t)
            self._ghosts(hour, t)
            self._release(t)
            self._sync_res()
            step.advance(ag, net, None, self.dt, period, prep.weather, self.rng, hour=hour, interstate_counts=self.interstate, active=self.active, paths=self.paths.arcs)
            self._stranded(t)
            self._arrivals(t + self.dt)
            self._renege(t + self.dt)
            self._start_queue(t + self.dt)
            self._needs(t, period)
            self._trips(t)
            self._overflow(t)
            self._release_dead()
            ev = prep.sites.kind == st.EV
            self.busy_s += np.where(ev, self.occ_a + self.occ_g, self.occ_a + self.bg_occ) * self.dt
            if k % 10 == 0:
                self.active = self.active[~np.isin(ag.status[self.active], (st.DONE, st.EXITED, st.STUCK))]
            self.peak_active = max(self.peak_active, len(self.active))
            if k % every == 0:
                self._record(t)
        self.t_final = self.start_s + n_steps * self.dt
        return self


def _episodes(sim):
    """Every wait that ended in a service as `(agent, minutes)`: from the first arrival at a site of the stop to the start of the service.

    A wait is of the served only, in every arm. The time of a need that was never served is in `_needs_table`.
    """
    if sim.ep_agent:
        return np.concatenate(sim.ep_agent), np.concatenate(sim.ep_wait) / 60.0
    return np.zeros(0, np.int64), np.zeros(0)


UNSERVED = ("overflow", "trip ended", "looking at the end", "stuck")
NO_DATA = "outside the table"  # a need never inside the travel-time table: no site could be offered, so it is neither served nor overflow


def _needs_table(sim):
    """Every need for a site as a frame: `agent`, `minutes` (the time to a place), `served` and `outcome`.

    A served need runs from the step the vehicle first looked to the start of its service. A need never served is censored: it
    runs to the step the vehicle gave up (ran out of hours or charge, or ended its trip) or to the end of the run, and its
    minutes are a lower bound of the time it would have taken. A need never served while the vehicle was never inside the travel-time
    table has the outcome `outside the table`: the data could offer it no site.
    """
    ag = sim.agents
    if sim.ttp_agent:
        a_s, m_s = np.concatenate(sim.ttp_agent), np.concatenate(sim.ttp_s) / 60.0
    else:
        a_s, m_s = np.zeros(0, np.int64), np.zeros(0)
    op = np.flatnonzero(~np.isnan(ag.t_need) & ~ag.local)
    end = np.where(np.isnan(ag.t_end[op]), sim.t_final, ag.t_end[op])
    stt = ag.status[op]
    outcome = np.where(stt == st.OVERFLOW, UNSERVED[0], np.where(np.isin(stt, (st.DONE, st.EXITED)), UNSERVED[1],
                                                                  np.where(stt == st.STUCK, UNSERVED[3], UNSERVED[2])))
    outcome = np.where(ag.need_cov[op], outcome, NO_DATA)
    return pd.DataFrame({"agent": np.concatenate([a_s, op]), "minutes": np.concatenate([m_s, np.maximum(end - ag.t_need[op], 0.0) / 60.0]),
                         "served": np.concatenate([np.ones(len(a_s), bool), np.zeros(len(op), bool)]),
                         "outcome": np.concatenate([np.full(len(a_s), "served", dtype=object), outcome.astype(object)])})


def _metrics(sim):
    ag, s = sim.agents, sim.prep.sites
    idx, w = _episodes(sim)
    nt_all = _needs_table(sim)
    nodata = (nt_all["outcome"] == NO_DATA).to_numpy()
    nt = nt_all[~nodata]                       # the needs the data could serve: served share and times are of these
    need = np.flatnonzero(ag.needed & ~ag.local)
    n_need = len(need)
    n_wait = len(idx)
    is_over = ag.status == st.OVERFLOW
    sought = ~np.isnan(ag.t_need)
    real_over = is_over & sought & ag.need_cov  # no free place: it looked inside the table and ran out of hours or charge unserved
    over = int(real_over.sum())
    n_stretch = int(ag.stretched.sum())
    started = ~np.isnan(ag.t_spawn) & (ag.status != st.PENDING)
    n_agents = int(np.rint(ag.weight[started].sum())) if len(ag) else 0
    used = (s.cls_code <= 2) & s.open & (s.cap > 0)  # truck stops, public parking and DC sites: a level-2 charger is not a place a trip is planned around
    used2 = (s.cls_code == 3) & s.open & (s.cap > 0)
    ttp = nt["minutes"].to_numpy()
    m = {
        "overflow": over,
        "served_share": float(nt["served"].mean()) if len(nt) else 0.0,
        "p95_wait_min": float(np.percentile(w, 95)) if n_wait else 0.0,
        "mean_wait_min": float(w.mean()) if n_wait else 0.0,
        "share_wait_over_30": float((w > 30).mean()) if n_wait else 0.0,
        "mean_ttp_min": float(ttp.mean()) if len(ttp) else 0.0,
        "p95_ttp_min": float(np.percentile(ttp, 95)) if len(ttp) else 0.0,
        "idle_site_share": float((sim.visits[used] == 0).mean()) if used.any() else 0.0,
        "absorbed_by_ring": float(n_stretch / (n_need + n_stretch)) if (n_need + n_stretch) else 0.0,
        "n_agents": n_agents,
    }
    tr_e = ag.cls[idx] == st.TRUCK
    tr_n = ag.cls[nt["agent"].to_numpy(np.int64)] == st.TRUCK
    sv = nt["served"].to_numpy()
    summary = {
        "n_agents_peak": int(sim.peak_active),
        "n_needed": int(n_need),
        "n_needed_trucks": int((ag.cls[need] == st.TRUCK).sum()),
        "n_needed_evs": int((ag.cls[need] == st.EV).sum()),
        "overflow_trucks": int((real_over & (ag.cls == st.TRUCK)).sum()),
        "overflow_evs": int((real_over & (ag.cls == st.EV)).sum()),
        "served": int(ag.served.sum()),
        "waits": int(n_wait),
        "needs": int(len(nt)),
        "needs_served": int(sv.sum()),
        "needs_trucks": int(tr_n.sum()),
        "needs_served_trucks": int((sv & tr_n).sum()),
        "needs_evs": int((~tr_n).sum()),
        "needs_served_evs": int((sv & ~tr_n).sum()),
        "p95_wait_trucks": float(np.percentile(w[tr_e], 95)) if tr_e.any() else 0.0,
        "p95_wait_evs": float(np.percentile(w[~tr_e], 95)) if (~tr_e).any() else 0.0,
        "mean_ttp_served_min": float(ttp[sv].mean()) if sv.any() else 0.0,
        "p95_ttp_served_min": float(np.percentile(ttp[sv], 95)) if sv.any() else 0.0,
        "mean_ttp_unserved_min": float(ttp[~sv].mean()) if (~sv).any() else 0.0,
        "arrived": int(ag.arrived.sum()),
        "stuck": int((ag.status == st.STUCK).sum()),
        "started": int(started.sum()),
        "stretched": n_stretch,
        "lost_total": int(ag.lost.sum()),
        "lost_weighted": int(np.rint(ag.weight[ag.lost].sum())),
        "idle_site_share_l2": float((sim.visits[used2] == 0).mean()) if used2.any() else 0.0,
        "dispatched_total": int(((~np.isnan(ag.t_spawn)) & ~ag.local).sum()),
    }
    for o in UNSERVED:
        summary[f"needs_unserved_{o.split()[0]}"] = int((nt["outcome"] == o).sum())
    # the needs the data could not serve: never inside the travel-time table while the vehicle looked, beyond the core or in a hole of it
    nd_agents = nt_all["agent"].to_numpy(np.int64)[nodata]
    nd_edge = ag.need_edge[nd_agents]
    r_m = getattr(sim.prep, "edge_r_m", None)
    in_core = (nd_edge >= 0) & (r_m[np.maximum(nd_edge, 0) >> 1] <= CORE_M) if r_m is not None else np.zeros(len(nd_edge), bool)
    summary["needs_outside_table"] = int(nodata.sum())
    summary["needs_outside_table_in_core"] = int(in_core.sum())
    summary["needs_outside_table_beyond_core"] = int((~in_core).sum())
    summary["needs_outside_table_trucks"] = int((ag.cls[nd_agents] == st.TRUCK).sum())
    # what an overflow is made of: no site offered, or a site offered but no place had; and the vehicles that ran out and are not
    # overflow: those that never looked inside the table, and those that drove on past the sites to leave the region
    ov = np.flatnonzero(real_over)
    # each cause is read from the whole need, not its last look (at the step a vehicle runs out nothing is in reach any more)
    off, reach, full, tried = ag.offered[ov], ag.reach_ever[ov], ag.full_ever[ov], ag.tries[ov] > 0
    summary["overflow_none_offered"] = int((~off).sum())
    # never offered, and no site of its kind in reach at any look (the 20 nearest of the cell, within its hours or charge)
    summary["overflow_no_candidate"] = int((~off & ~reach).sum())
    # never offered, though sites lay in reach: at each look every one was full, closed or tried (A0, A2) or lost to another driver
    summary["overflow_all_full"] = int((~off & reach).sum())
    summary["overflow_cap_room"] = int((~off & full & ag.cap_room[ov]).sum())  # of those: an EV whose sites with room lay beyond its detour cap
    summary["overflow_offered_not_served"] = int(off.sum())
    summary["overflow_turned_away"] = int((off & tried).sum())                   # sent to a site with no place for it (or left its line), at least once
    summary["overflow_ran_out_on_way"] = int((off & ~tried).sum())               # ran out on the way to the site it was offered
    summary["overflow_full_sites"] = summary["overflow_all_full"] + summary["overflow_turned_away"]
    summary["overflow_outside_table_need"] = int((is_over & sought & ~ag.need_cov).sum())
    summary["overflow_past_sites"] = int((is_over & ~sought).sum())
    for k, name in enumerate(st.SEGMENTS):
        summary[f"overflow_{name}"] = int((real_over & (ag.segment == k)).sum())
        summary[f"needed_{name}"] = int((ag.segment[need] == k).sum())
        summary[f"lost_{name}"] = int((ag.lost & (ag.segment == k)).sum())
        summary[f"started_{name}"] = int((started & (ag.segment == k)).sum())
    for k, v in sim.cnt.items():
        summary[f"n_{k}"] = int(v)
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
    def peak_mean(by_hour):
        means = [float(np.mean([x for x in v if np.isfinite(x)])) for v in by_hour.values() if any(np.isfinite(x) for x in v)]
        return max(means) if means else None

    for key, by_hour in (("public_peak_util", by_hour_pub), ("truck_peak_util", by_hour_all)):
        val = peak_mean(by_hour)
        if val is not None:
            out[key] = val
    if err:
        out["tpims_bias"] = float(np.mean(err))
    out["start_h"] = float(start_h)
    return out


def inventory_of(arm):
    """`single` for the arms that read one source (A0, A1), `resolved` for the others."""
    return "single" if arm in SINGLE_ARMS else "resolved"


def prepare(raw, arm="A3"):
    """The inputs of a run as a `Prepared` with the inventory of `arm` (a `Prepared` given is returned as it is)."""
    return raw if isinstance(raw, Prepared) else Prepared(raw, inventory=inventory_of(arm))


def run_one(params, inputs):
    """One run for `params` (arm, shock, seed, hours, ...) on `inputs` (raw frames or a `Prepared`): tables and metrics."""
    prep = prepare(inputs, params.get("arm", "A3"))
    sim = Sim(prep, params).run()
    metrics, summary = _metrics(sim)

    def cat(rows, cols, table=None):
        if isinstance(rows, SpillList):
            return rows
        if rows:
            return pd.concat(rows, ignore_index=True)
        return pd.DataFrame({c: pd.Series(dtype=DENS_DTYPES[table][c]) if table in DENS_DTYPES else [] for c in cols})

    parked = cat(sim.parked_rows, ["agent", "site_id", "cls", "t_start", "t_end", "lon", "lat", "h3_15", "kind", "wait_s"])
    t0 = pd.Timestamp(params.get("sim_start", "2026-01-30T06:00:00Z"))
    if t0.tzinfo is None:
        t0 = t0.tz_localize("UTC")
    # `t` is seconds after local midnight; the notebook turns it into a timestamp
    return {
        "metrics": metrics,
        "summary": summary,
        "density_r9": cat(sim.dens9, ["t", "h3_r9", "n_trucks", "n_evs", "n_general"], "density_r9"),
        "density_r10": cat(sim.dens10, ["t", "h3_r10", "n_trucks", "n_evs", "n_general"], "density_r10"),
        "site_state": cat(sim.site_rows, ["t", "site_id", "occupied", "queue", "reserved", "agents"], "site_state"),
        "parked": parked,
        "trace": cat(sim.trace_rows, ["t", "agent", "cls", "lon", "lat"], "trace"),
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
