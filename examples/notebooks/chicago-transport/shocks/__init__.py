"""The shocks of Part 10: which bridge closes, the plume of a release, the storm's slower roads, a burst of truck trips, and the
edits they make to the inputs of the simulation.

The package sits beside `chicago`, not in it. The stored calibration is keyed by a digest of the `chicago` package, so code
added there would make Parts 9 and 9a refuse their fit. Everything here runs on the driver; the workers run `chicago.sim`
on the edited inputs.

A shock edits the inputs, never the engine:
- a closed edge keeps its row and its place in the graph and gets a length no route takes (`CLOSED_LENGTH_M`), so the one-byte
  route encoding of every other path stays valid; the paths that drove it are searched again;
- a slower road multiplies the speed factor of each of CMAP's eight periods (`tod1` to `tod8`) of its edges, and carries the
  factor of the free-flow hours (`ff_factor`) that the free-flow travel times divide by;
- a closed edge also loses the turns into it, so a vehicle without a route (the tilted walk) never enters it;
- a burst multiplies the trips of the truck rows of the demand whose path drives the corridor.
The travel times to the sites (`tt_cell_site`) are searched again for every cell an edit can reach.
"""
import math
import re

import numpy as np
import pandas as pd

from chicago.sim import stage as _stage

SHOCKS = ("bridge", "hazmat", "storm", "burst")
CLOSED_LENGTH_M = 1.0e7  # a closed edge: 10,000 km, a length no shortest path takes while another way exists

# FHWA Road Weather Management Program, "How do weather events impact roads?" (ops.fhwa.dot.gov/weather/q1_roadimpact.htm):
# light snow cuts freeway speed by 3% to 13%, heavy snow by 5% to 40%, low visibility by 10% to 12%.
SNOW_FACTOR = 0.87     # the upper end of the light-snow cut: HRRR's snow flag says nothing about the rate
LOW_VIS_FACTOR = 0.89  # the middle of the low-visibility cut
LOW_VIS_M = 400.0      # a quarter mile

_LAKE_COUNTY_IN = (18, 89)  # state and county FIPS of Lake County, Indiana: the Borman Expressway


def _numbers(text):
    return [int(x) for x in re.findall(r"\d+", str(text or ""))]


def _direction(text):
    m = re.search(r"\b(EB|WB|NB|SB)\b", str(text or "").upper())
    return m.group(1) if m else None


def _calumet(text):
    """True for a crossing of the Calumet River itself (not the Little or the Grand Calumet)."""
    t = " ".join(str(text or "").upper().split())
    return bool(re.search(r"(?<!LITTLE )(?<!LT )(?<!GRAND )(?<!GR )CALUMET R", t))


def pick_bridge(nbi_pdf):
    """The NBI structure with the highest ADT that carries I-80/94 in Lake County, Indiana (the Borman), or crosses the Calumet River.

    `nbi_pdf` has the NBI columns `STATE_CODE_001`, `COUNTY_CODE_003`, `STRUCTURE_NUMBER_008`, `FACILITY_CARRIED_007`,
    `FEATURES_DESC_006A`, `ADT_029`, `YEAR_ADT_030`, `LONGDD`, `LATDD`. A tie on ADT goes to the lower structure number.
    Returns `structure`, `name`, `lon`, `lat`, `adt`, `adt_year`, `direction` (EB, WB, NB, SB or None) and `routes` (the numbers
    of the road it carries).
    """
    n = nbi_pdf.copy()
    state = pd.to_numeric(n["STATE_CODE_001"], errors="coerce")
    county = pd.to_numeric(n["COUNTY_CODE_003"], errors="coerce")
    nums = n["FACILITY_CARRIED_007"].map(_numbers)
    borman = (state == _LAKE_COUNTY_IN[0]) & (county == _LAKE_COUNTY_IN[1]) & nums.map(lambda x: 80 in x and 94 in x)
    keep = n[borman | n["FEATURES_DESC_006A"].map(_calumet)].copy()
    if keep.empty:
        raise ValueError("No NBI structure carries I-80/94 in Lake County, Indiana, or crosses the Calumet River. "
                         "Fix: download the NBI for a box that holds the Borman Expressway (Part 8 does, for the core).")
    keep["adt"] = pd.to_numeric(keep["ADT_029"], errors="coerce").fillna(0)
    keep["sn"] = keep["STRUCTURE_NUMBER_008"].astype(str).str.strip()
    r = keep.sort_values(["adt", "sn"], ascending=[False, True]).iloc[0]
    facility, feature = " ".join(str(r["FACILITY_CARRIED_007"]).split()), " ".join(str(r["FEATURES_DESC_006A"]).split())
    return {"structure": r["sn"], "name": f"{facility} over {feature}", "lon": float(r["LONGDD"]), "lat": float(r["LATDD"]),
            "adt": int(r["adt"]), "adt_year": int(pd.to_numeric(r["YEAR_ADT_030"], errors="coerce")) if pd.notna(r["YEAR_ADT_030"]) else None,
            "direction": _direction(facility), "routes": sorted(set(_numbers(facility))), "state": int(r["STATE_CODE_001"]),
            "county": int(r["COUNTY_CODE_003"])}


def _local_xy(lon, lat, lon0, lat0):
    return (np.asarray(lon, float) - lon0) * 111320.0 * math.cos(math.radians(lat0)), (np.asarray(lat, float) - lat0) * 110574.0


def bridge_edges(edges_pdf, bridge, radius_m=50.0):
    """The ids of the edges the bridge carries: edges of its road within `radius_m` of the structure, in its direction.

    `edges_pdf` has `id`, `ref`, `name`, `oneway` and `wkb` (EPSG:4326). An edge is on the road when the numbers of its `ref`
    include one the structure carries. With a direction (EB, WB, NB, SB) a one-way edge must head that way; a two-way edge carries both.
    """
    import shapely

    routes = set(bridge["routes"])
    on_road = edges_pdf["ref"].map(lambda r: bool(routes & set(_numbers(r))))
    e = edges_pdf[on_road].reset_index(drop=True)
    if e.empty:
        return []
    geoms = shapely.from_wkb(e["wkb"].map(bytes).to_numpy())
    lon0, lat0 = bridge["lon"], bridge["lat"]
    kx, ky = 111320.0 * math.cos(math.radians(lat0)), 110574.0
    local = shapely.transform(geoms, lambda c: np.column_stack([(c[:, 0] - lon0) * kx, (c[:, 1] - lat0) * ky]))
    near = shapely.distance(local, shapely.Point(0.0, 0.0)) <= radius_m
    d = bridge.get("direction")
    if d:
        first = shapely.get_point(local, 0)
        last = shapely.get_point(local, -1)
        dx = shapely.get_x(last) - shapely.get_x(first)
        dy = shapely.get_y(last) - shapely.get_y(first)
        heads = {"EB": dx > 0, "WB": dx < 0, "NB": dy > 0, "SB": dy < 0}[d]
        near &= heads | ~e["oneway"].to_numpy(bool)
    return sorted(int(i) for i in e.loc[near, "id"])


def plume(lon, lat, wind_dir_deg, wind_ms, hours, h3_res=9, sigma_deg=20.0, iso_m=800.0, max_reach_m=11000.0, min_p=0.01):
    """A Gaussian sector plume: the share `p_affected` of each H3 cell a release at (`lon`, `lat`) reaches.

    The wind comes from `wind_dir_deg` (the meteorological convention) at `wind_ms`; the plume runs downwind. Within `iso_m` of the
    source every cell has p = 1 (an initial isolation zone). Beyond it, p = exp(-0.5 (angle / sigma_deg)^2) * exp(-0.5 (d / reach)^2),
    with d the distance past the isolation zone and reach the distance the wind carries the release in `hours`, at most
    `max_reach_m`. This is a screening footprint, not a dispersion model. Cells with p below `min_p` are left out.
    """
    import h3

    reach = max(min(float(wind_ms) * float(hours) * 3600.0, float(max_reach_m)), 1.0)
    radius = iso_m + 3.0 * reach
    edge_m = h3.average_hexagon_edge_length(h3_res, unit="m")
    k = int(math.ceil(radius / (1.5 * edge_m))) + 1
    cells = list(h3.grid_disk(h3.latlng_to_cell(lat, lon, h3_res), k))
    ll = np.array([h3.cell_to_latlng(c) for c in cells])
    x, y = _local_xy(ll[:, 1], ll[:, 0], lon, lat)
    r = np.hypot(x, y)
    down = math.radians((float(wind_dir_deg) + 180.0) % 360.0)   # the bearing the plume runs to, clockwise from north
    bearing = np.arctan2(x, y)
    ang = np.degrees(np.abs((bearing - down + np.pi) % (2 * np.pi) - np.pi))
    past = np.maximum(r - iso_m, 0.0)
    p = np.where(r <= iso_m, 1.0, np.exp(-0.5 * (ang / sigma_deg) ** 2) * np.exp(-0.5 * (past / reach) ** 2))
    keep = p >= min_p
    return pd.DataFrame({"h3_r9": [h3.str_to_int(c) for c, k_ in zip(cells, keep) if k_], "p_affected": p[keep]})


def storm_derate(weather_pdf, snow_factor=SNOW_FACTOR, vis_factor=LOW_VIS_FACTOR, vis_m=LOW_VIS_M):
    """The speed factor of each res 7 cell and hour: `h3_r7`, `hour`, `factor` (1 is no change).

    `weather_pdf` has `h3_r7`, `hour`, `csnow` (HRRR's snow flag, 0 or 1) and optionally `vis_m`. A snowing hour takes
    `snow_factor`; an hour with less than `vis_m` of visibility takes `vis_factor` on top.
    """
    w = weather_pdf
    f = np.where(w["csnow"].fillna(0.0).to_numpy(float) >= 0.5, snow_factor, 1.0)
    if "vis_m" in w:
        f = f * np.where(w["vis_m"].fillna(np.inf).to_numpy(float) < vis_m, vis_factor, 1.0)
    return pd.DataFrame({"h3_r7": w["h3_r7"].to_numpy(np.int64), "hour": w["hour"].to_numpy(int), "factor": f})


def _cmap_period(hour):
    from chicago.sim import run

    return run._cmap_period(int(hour))


def period_factors(derate):
    """The mean factor of each res 7 cell over the hours of each of CMAP's periods: `h3_r7`, `p1` to `p8`, and `ff`, `am`, `pm`.

    The travel-time table has three periods. `am` is CMAP's period 3 and `pm` its period 7; `ff` is the mean over the other hours,
    when the simulation reads the free-flow times. A cell with no row for an hour counts that hour as 1.
    """
    hours = pd.DataFrame({"hour": range(24), "period": [_cmap_period(h) for h in range(24)]})
    cells = derate["h3_r7"].unique()
    full = pd.MultiIndex.from_product([cells, range(24)], names=["h3_r7", "hour"]).to_frame(index=False)
    d = full.merge(derate.groupby(["h3_r7", "hour"], as_index=False)["factor"].mean(), on=["h3_r7", "hour"], how="left").fillna({"factor": 1.0})
    d = d.merge(hours, on="hour")
    out = d.pivot_table(index="h3_r7", columns="period", values="factor", aggfunc="mean").reindex(columns=range(1, 9)).fillna(1.0)
    out.columns = [f"p{p}" for p in out.columns]
    out["ff"] = d[~d["period"].isin([3, 7])].groupby("h3_r7")["factor"].mean().reindex(out.index).fillna(1.0)
    out["am"], out["pm"] = out["p3"], out["p7"]
    return out.reset_index()


def burst(edges_pdf, corridors, factor):
    """`id`, `factor`: `factor` on the edges whose `name` is one of `corridors` (any case), 1 on every other edge."""
    names = {str(c).strip().lower() for c in corridors}
    on = edges_pdf["name"].fillna("").str.strip().str.lower().isin(names)
    return pd.DataFrame({"id": edges_pdf["id"].to_numpy(np.int64), "factor": np.where(on, float(factor), 1.0)})


def scale_trips(demand, pairs, factor):
    """The demand with the trips of its truck rows multiplied by `factor` where the row's (origin node, destination node) is a truck
    pair of `pairs` (`mode` 0 for trucks, `o_id`, `d_id` as node ids). Other rows are unchanged."""
    p = pairs[pairs["mode"] == 0]
    key = set(zip(p["o_id"].astype(np.int64), p["d_id"].astype(np.int64)))
    truck = demand["segment"].astype(str).str.startswith("T").to_numpy()
    on = np.array([(int(o), int(d)) in key for o, d in zip(demand["origin_node"], demand["dest_node"])]) & truck
    out = demand.copy()
    out["trips"] = np.where(on, out["trips"].to_numpy(float) * float(factor), out["trips"].to_numpy(float))
    return out


def routes_using(routes, net, edge_rows):
    """`(hit, end)`: for each path of `routes` whether it drives an edge of `edge_rows` (row numbers of `net`), and the node it ends at.

    `routes` is `(mode, o, d, ptr, choices)` as `chicago.sim.run._read_routes` reads a routes file; `net` is the `step.Net` the
    choices were encoded on. The walks run together, one choice of every path at a time.
    """
    mode, o, d, ptr, flat = routes
    ptr = np.asarray(ptr, np.int64)
    flat = np.asarray(flat)
    on = np.zeros(net.n_edges, bool)
    on[np.asarray(list(edge_rows), np.int64)] = True
    node = np.asarray(o, np.int64).copy()
    lens = np.diff(ptr)
    hit = np.zeros(len(node), bool)
    active = np.flatnonzero(lens > 0)
    k = 0
    while active.size:
        c = flat[ptr[active] + k].astype(np.int64)
        arc = net.n_arcs[net.n_ptr[node[active]] + c].astype(np.int64)
        hit[active] |= on[arc >> 1]
        node[active] = net.a_to[arc]
        k += 1
        active = active[lens[active] > k]
    return hit, node


def close_edges(edges_pdf, ids):
    """The edges with each of `ids` closed: the same rows, with `length` set to `CLOSED_LENGTH_M`."""
    out = edges_pdf.copy()
    out.loc[out["id"].isin([int(i) for i in ids]), "length"] = CLOSED_LENGTH_M
    return out


def derate_edges(edges_pdf, factors):
    """The edges with the speed factor of each CMAP period (`tod1` to `tod8`) multiplied by `factors` (`id`, `p1` to `p8`).

    With a column `ff` in `factors`, the edges also carry `ff_factor`: the factor of the free-flow hours, which `graph_of` divides
    the free-flow travel time by. The engine's motion reads `tod1` to `tod8` only.
    """
    out = edges_pdf.copy()
    f = out[["id"]].merge(factors, on="id", how="left")
    for i in range(1, 9):
        out[f"tod{i}"] = out[f"tod{i}"].to_numpy(float) * f[f"p{i}"].fillna(1.0).to_numpy(float)
    if "ff" in f:
        was = out["ff_factor"].to_numpy(float) if "ff_factor" in out else np.ones(len(out))
        out["ff_factor"] = was * f["ff"].fillna(1.0).to_numpy(float)
    return out


def close_turns(turns_pdf, ids):
    """The turns without those into each of `ids` (either direction): the tilted walk draws its next edge from the turns only."""
    shut = np.asarray([int(i) for i in ids], np.int64)
    return turns_pdf[~np.isin(np.abs(turns_pdf["to_edge"].to_numpy(np.int64)), shut)].reset_index(drop=True)


def closed_tails(edges_pdf, ids):
    """The nodes a closed edge can be entered from without a turn: its source, and its target when it is two-way.

    A vehicle that starts a walk at a node draws any edge that leaves it, so no walk may start at one of these."""
    c = edges_pdf[edges_pdf["id"].isin([int(i) for i in ids])]
    return {int(n) for n in c["source"]} | {int(n) for n in c.loc[~c["oneway"].astype(bool), "target"]}


def graph_of(edges_pdf, mode):
    """The graph of the travel times of a kind of vehicle (`truck` or `ev`) from the edges of the simulation's inputs, in the form Part 8
    writes (`graph_<mode>.parquet`): free-flow time is length over speed, divided by `ff_factor` where the edges carry it (a
    storm); the morning and evening times divide length over speed by the factor of CMAP's periods 3 and 7. Trucks drive only
    the edges that are `truck_ok`."""
    e = edges_pdf[edges_pdf["truck_ok"]] if mode == "truck" else edges_pdf
    free = e["length"].to_numpy(float) / e["speed_ms"].to_numpy(float)
    ff = free / e["ff_factor"].to_numpy(float) if "ff_factor" in e else free
    return pd.DataFrame({"source": e["source"].to_numpy(np.int64), "target": e["target"].to_numpy(np.int64), "length": e["length"].to_numpy(float),
                         "oneway": e["oneway"].to_numpy(bool), "tt_ff_s": ff, "tt_am_s": free / e["tod3"].to_numpy(float),
                         "tt_pm_s": free / e["tod7"].to_numpy(float)})


def effect_table(tab, shock_names, arms, metrics):
    """Each shock against the plain day (`shock == 'base'`), by arm and metric.

    `change` is the mean over the shocked replicates of the shocked value less the plain day's value on the same seed (rep).
    `lo` and `hi` are the 5th and 95th percentiles of those per-replicate changes: a spread, not a confidence interval.
    `plain_spread` is the plain day's largest value less its smallest over its `n_plain` seeds: how far plain days differ by
    chance, a spread from that many runs, not a confidence interval. `beyond_spread` says the change is larger than it.
    """
    rows = []
    base = tab[tab["shock"] == "base"]
    for s in shock_names:
        for a in arms:
            b = base[base["arm"] == a].set_index("rep")
            x = tab[(tab["shock"] == s) & (tab["arm"] == a)].set_index("rep")
            for c in metrics:
                d = (x[c] - b[c].reindex(x.index)).dropna()
                bc = b[c].dropna()
                rows.append({"shock": s, "arm": a, "metric": c, "plain": float(b[c].reindex(x.index).mean()), "shocked": float(x[c].mean()),
                             "change": float(d.mean()), "lo": float(d.quantile(0.05)), "hi": float(d.quantile(0.95)),
                             "plain_spread": float(bc.max() - bc.min()) if len(bc) else np.nan, "n_plain": int(len(bc))})
    out = pd.DataFrame(rows)
    out["beyond_spread"] = out["change"].abs() > out["plain_spread"]
    return out


def affected_cells(tt, cells, edited):
    """The cells (`mode`, `h3_r9`) whose travel times an edit can change.

    A route from a cell that drives an edited edge is at least as long as the straight line from the cell to that edge. So a cell
    whose longest kept route (`dist_m` over its rows of `tt`) is shorter than its distance to every edited edge keeps its times: a
    closure or a slower road only makes the routes through it slower, and a site beyond the kept ones only gets slower too.
    `cells` has `mode`, `h3_r9` and the position of its node `x`, `y` (metres); `edited` the ends of each edited edge `x0`, `y0`,
    `x1`, `y1`. The distance to an edge is bounded below by the distance to its nearer end less the longest edited edge.
    """
    from scipy.spatial import cKDTree

    if edited.empty:
        return cells.iloc[0:0]
    ends = np.vstack([edited[["x0", "y0"]].to_numpy(float), edited[["x1", "y1"]].to_numpy(float)])
    slack = float(np.hypot(edited["x1"] - edited["x0"], edited["y1"] - edited["y0"]).max())
    d, _ = cKDTree(ends).query(cells[["x", "y"]].to_numpy(float))
    reach = tt.groupby(["mode", "h3_r9"])["dist_m"].max()
    longest = reach.reindex(pd.MultiIndex.from_frame(cells[["mode", "h3_r9"]])).fillna(-1.0).to_numpy()
    return cells[(d - slack) <= longest].reset_index(drop=True)


_QUOTA_WORDS = ("QUOTA", "LIMIT_EXCEEDED", "RESOURCE_EXHAUSTED")


def ensure_table(spark, name, ddl, using="DELTA"):
    """Create the table `name` with the columns `ddl` when it is missing, or check the columns of the one there.

    The notebook calls this before any heavy work, so a metastore with no room for a new table fails in the first cells, with a
    plain message, not after the searches. Returns `"created"` or `"checked"`.
    """
    want = [c.strip().split()[0] for c in ddl.split(",")]
    if spark.catalog.tableExists(name):
        have = list(spark.table(name).columns)
        assert have == want, f"The table {name} has the columns {have}, not {want}. Fix: drop it, or set another schema in config_nb."
        return "checked"
    try:
        spark.sql(f"CREATE TABLE IF NOT EXISTS {name} ({ddl}) USING {using}")
    except Exception as e:  # noqa: BLE001 - the message of a full metastore is turned into a plain one; others pass through
        if any(w in str(e).upper() for w in _QUOTA_WORDS):
            first = str(e).strip().splitlines()[0][:200] if str(e).strip() else type(e).__name__
            raise RuntimeError(f"The metastore has no room for the new table {name} ({first}). "
                               "Fix: drop a table you no longer need in this metastore, or ask its admin for room, then run again.") from None
        raise
    return "created"


class ShockStager(_stage.Stager):
    """A `chicago.sim.stage.Stager` whose runs read the inputs folder of their shock (`dirs`: shock to folder; others read `inp_dir`).

    So the runs of every shock and of the plain day share the waves, five at a time, instead of one wave per folder.
    """

    def __init__(self, spark, dbutils, inp_dir, sim_hours, force=False, dirs=None):
        super().__init__(spark, dbutils, inp_dir, sim_hours, force)
        self.dirs = dict(dirs or {})

    def code_digest(self):
        """The digest of the `chicago` package and of this one, so a change to the shocks code runs the grid again.

        The files shipped to the workers stay those of `chicago`; the calibration is read with a plain `Stager`, so its key is
        unchanged."""
        import hashlib
        import os

        digest, root, files = super().code_digest()
        here = os.path.dirname(os.path.abspath(__file__))
        mine = sorted(os.path.join(d, f) for d, _, fs in os.walk(here) for f in fs if f.endswith(".py"))
        both = hashlib.sha1(digest.encode() + b"".join(open(f, "rb").read() for f in mine)).hexdigest()[:10]
        return both, root, files

    def ship_code(self):
        """The `chicago` package to the workers under the name a plain `Stager` gives it, so the same zip is not sent twice."""
        return _stage.Stager(self.spark, self.dbutils, None, self.sim_hours).ship_code()

    def _run_wave(self, rows, out_dir, params, per_row=None, progress_every_s=60, label=""):
        base = self.inp_dir
        self.inp_dir = [self.dirs.get(r.get("shock"), base) for r in rows]   # the wave assigns this to its rows, one folder each
        try:
            return super()._run_wave(rows, out_dir, params, per_row, progress_every_s, label)
        finally:
            self.inp_dir = base

    def inputs_digest(self):
        """The digest of every folder the runs read, so the stamp of a grid changes when any of them does."""
        import hashlib

        parts = [_stage.Stager.inputs_digest(self)]
        base = self.inp_dir
        try:
            for name in sorted(self.dirs):
                self.inp_dir = self.dirs[name]
                parts.append(f"{name}:{_stage.Stager.inputs_digest(self)}")
        finally:
            self.inp_dir = base
        return hashlib.sha1("|".join(parts).encode()).hexdigest()[:10]
