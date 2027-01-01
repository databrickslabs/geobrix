"""The inputs of the runs, from the tables of the earlier parts: the two inventories, the demand's nodes, routes and general traffic.

The functions take and return pandas frames so they can be tested without Spark; the notebook reads the tables, calls them, and
writes what they return as parquet files on the Volume.
"""
import numpy as np
import pandas as pd

from .. import network
from . import inventory as inv
from . import routing
from . import state as st

TRUCK_CLASSES = ("truck_stop", "public_parking")
EV_PARAMS = ("kw_per_port", "session_min_mean", "session_sigma", "mu_per_h", "util", "util_peak")
SITE_COLS = ["site_id", "out_id", "tt_site", "site_class", "lon", "lat", "site_h3_15", "node", "capacity", "open", "basis"] + list(EV_PARAMS) + ["lambda_peak_per_h"]


def _provider(uri):
    return uri.split("/")[2]


def _ev_params(frame, params, class_med):
    """The columns of a charging site: its own fitted ones where `params` has the site, else the median of its class."""
    f = frame.merge(params[["site_id", *EV_PARAMS]], left_on="out_id", right_on="site_id", how="left", suffixes=("", "_p"))
    for c in EV_PARAMS:
        med = f["site_class"].map({k: v[c] for k, v in class_med.items()})
        f[c] = f[c].fillna(med)
    f["lambda_peak_per_h"] = f["util_peak"] * f["capacity"] * f["mu_per_h"]
    return f.drop(columns=[c for c in f.columns if c.endswith("_p") or c == "site_id_p"])


def build_inventories(sr, ev_sites, ev_params, poi, stated, area, node, tt_ids, fit=None):
    """Both inventories of the arms from the tables of the earlier parts: a dict of frames and a `report` of what was done.

    `sr` is `sites_resolved` (`site_id`, `site_class`, `lon`, `lat`, `site_h3_15`, `lot_key`, `members`) for the four classes;
    `ev_sites`, `ev_params`, `poi` (`poi_uri`, `provider`, `lon`, `lat`, `h3_r15`, `stated_capacity`), `stated` (`site_capacity_l0`
    for trucks), `area` (`site_footprint_prior`), `node` (`site_id`, `node`) and `tt_ids` (the sites with travel times) are the
    tables of Parts 3, 6 and 8. Returns `sites` (resolved), `alias`, `single_truck`, `single_ev` and `sites_single` (both).
    """
    rep = {}
    ok = sr["site_id"].isin(node["site_id"]) & sr["site_id"].isin(tt_ids)
    rep["dropped_no_node_or_tt"] = int((~ok).sum())
    # a site with no road node of Part 8, or in none of the 20 nearest sites of any cell of Part 8's travel-time table, cannot be chosen
    gone = sr[~ok].assign(no_node=~sr["site_id"].isin(node["site_id"]), no_travel_times=~sr["site_id"].isin(tt_ids))
    rep["dropped_by_class"] = {c: {"no_node": int(g["no_node"].sum()), "no_travel_times": int(g["no_travel_times"].sum())} for c, g in gone.groupby("site_class")}
    sr = sr[ok].merge(node[["site_id", "node"]].drop_duplicates("site_id"), on="site_id")
    closed_ev = set(ev_sites.loc[ev_sites["status"] != "E", "site_id"])
    rep["closed_ev_sites_dropped"] = int(sr["site_id"].isin(closed_ev).sum())
    res = sr[~sr["site_id"].isin(closed_ev)].copy()
    # --- places: trucks, from a stated count, the footprint or the class prior; chargers, from AFDC, OSM or the class prior
    tr = res[res["site_class"].isin(TRUCK_CLASSES)]
    st_a = stated.merge(area, on="site_id")
    st_a = st_a.assign(count=st_a["value"]) if "count" not in st_a else st_a
    fit = fit or inv.calibrate_footprint(st_a[["site_id", "count", "lot_area_m2"]])
    rep["footprint_fit"] = fit
    prior_t = stated.merge(tr[["site_id", "site_class"]], on="site_id").groupby("site_class")["value"].median().round().astype(int).to_dict()
    rep["truck_class_prior"] = prior_t
    cap_t = inv.truck_capacity(tr[["site_id", "site_class"]].merge(area, on="site_id", how="left"), stated, fit, prior_t)
    ev = res[res["site_class"].isin(inv.EV_CLASSES)]
    afdc = ev_sites.assign(ports=np.where(ev_sites["site_class"] == "ev_dc", ev_sites["ports_dc"], ev_sites["ports_l2"]))[["site_id", "ports"]]
    mem = ev[["site_id", "members"]].explode("members").dropna()
    mem["poi_uri"] = mem["members"]
    osm = mem.merge(poi[poi["provider"] == "osm"][["poi_uri", "stated_capacity"]], on="poi_uri")
    osm = osm[osm["stated_capacity"] > 0].groupby("site_id")["stated_capacity"].max().rename("ports").reset_index()
    prior_e = pd.concat([afdc.merge(ev[["site_id", "site_class"]], on="site_id"), osm.merge(ev[["site_id", "site_class"]], on="site_id")]).groupby("site_class")["ports"].median().round().astype(int).to_dict()
    rep["ev_class_prior"] = prior_e
    cap_e = inv.ev_ports(ev[["site_id", "site_class"]], afdc, osm, prior_e)
    cap = pd.concat([cap_t, cap_e], ignore_index=True)
    res = res.merge(cap, on="site_id")
    # --- one site for each lot
    before = res.groupby("site_class").size().to_dict()
    res, alias = inv.dedupe_lots(res)
    rep["lot_merges"] = {k: before[k] - int((res["site_class"] == k).sum()) for k in before}
    # --- the columns of a site
    class_med = {c: ev_params.merge(sr[["site_id", "site_class"]], on="site_id").query("site_class == @c")[list(EV_PARAMS)].median().to_dict() for c in inv.EV_CLASSES}
    res = res.assign(out_id=res["site_id"], tt_site=res["site_id"], open=True)
    ev_part = _ev_params(res[res["site_class"].isin(inv.EV_CLASSES)], ev_params, class_med)
    sites = pd.concat([res[~res["site_class"].isin(inv.EV_CLASSES)], ev_part], ignore_index=True)
    for c in SITE_COLS:
        if c not in sites:
            sites[c] = np.nan
    sites = sites[SITE_COLS + ["lot_key"]].drop(columns=["lot_key"])
    rep["resolved_sites"] = sites.groupby("site_class").agg(sites=("site_id", "size"), places=("capacity", "sum")).to_dict("index")
    rep["resolved_basis"] = {f"{c} / {b}": int(n) for (c, b), n in sites.groupby(["site_class", "basis"]).size().items()}
    # --- the single source of each kind of vehicle
    nd = node.drop_duplicates("site_id").set_index("site_id")["node"].to_dict()
    sr_all = sr.assign(keep=inv.lookup(sr["site_id"], alias["site_id"], alias["keep_id"], sr["site_id"]))
    trk = sr_all[sr_all["site_class"].isin(TRUCK_CLASSES)][["site_id", "keep", "site_class", "members"]].explode("members").dropna(subset=["members"])
    trk["provider"] = trk["members"].map(_provider)
    listed = trk.drop_duplicates(["site_id", "provider"]).groupby("provider")["site_id"].nunique().sort_values(ascending=False)
    rep["truck_listings"] = listed.to_dict()
    best = listed.index[0]
    rec = trk[trk["provider"] == best].merge(poi.rename(columns={"poi_uri": "members"})[["members", "lon", "lat", "h3_r15", "stated_capacity"]], on="members")
    rec = rec[rec["keep"].isin(sites["site_id"])]
    rec = pd.DataFrame({"rec_id": np.arange(1, len(rec) + 1), "site_class": rec["site_class"].to_numpy(), "tt_site": rec["keep"].to_numpy(), "out_id": rec["keep"].to_numpy(),
                        "lon": rec["lon"].to_numpy(), "lat": rec["lat"].to_numpy(), "h3_15": rec["h3_r15"].to_numpy(), "stated": rec["stated_capacity"].to_numpy(float), "closed": False})
    fb = {k: v for k, v in prior_t.items()}
    s_tr, prior_s = inv.single_source(rec, fallback=fb)
    s_tr["node"] = s_tr["tt_site"].map(nd).astype(np.int64)  # every record's site has a node: a missing one would make the ids floats
    rep["single_provider"] = {"truck": best, "ev": "afdc"}
    rep["single_truck_prior"] = prior_s
    # AFDC lists every charger of its own: a record each, with its listed ports and its status
    ae = ev_sites[ev_sites["site_id"].isin(node["site_id"]) & ev_sites["site_id"].isin(tt_ids)]
    keep = pd.Series(inv.lookup(ae["site_id"], alias["site_id"], alias["keep_id"], ae["site_id"]), index=ae.index)
    rep["single_ev_records_dropped"] = int(len(ev_sites) - len(ae))
    rec = pd.DataFrame({"rec_id": np.arange(1, len(ae) + 1), "site_class": ae["site_class"].to_numpy(), "tt_site": keep.to_numpy(), "out_id": keep.to_numpy(),
                        "lon": ae["afdc_lon"].to_numpy(), "lat": ae["afdc_lat"].to_numpy(), "h3_15": inv.lookup(ae["site_id"], sr["site_id"], sr["site_h3_15"], 0),
                        "stated": np.where(ae["site_class"] == "ev_dc", ae["ports_dc"], ae["ports_l2"]).astype(float), "closed": (ae["status"] != "E").to_numpy()})
    s_ev, prior_ev = inv.single_source(rec)
    s_ev["node"] = s_ev["tt_site"].map(nd).astype(np.int64)
    s_ev = _ev_params(s_ev, ev_params, class_med)
    rep["single_counts"] = {"truck_records": len(s_tr), "ev_records": len(s_ev), "ev_closed": int((~s_ev["open"]).sum())}
    s_tr = s_tr.assign(**{c: np.nan for c in (*EV_PARAMS, "lambda_peak_per_h")})
    both = pd.concat([s_tr, s_ev], ignore_index=True)
    both["site_id"] = np.arange(1, len(both) + 1)  # a key of its own for each record, across both kinds
    return {"sites": sites, "alias": alias, "single_truck": s_tr, "single_ev": s_ev, "sites_single": both[SITE_COLS], "report": rep}


def demand_nodes(d, node_of, entry_cells):
    """`d` with `origin_node`, `dest_node` (graph node ids, -1 where the cell has none for the vehicle's mode) and `dest_exit`.

    `node_of` maps `truck` and `ev` to {cell: node id}; `entry_cells` are the cells of the points of entry.
    """
    mode = np.where(d["segment"].str.startswith("T"), "truck", "ev")
    out = d.copy()
    for col, cell in (("origin_node", "origin_h3_r9"), ("dest_node", "dest_h3_r9")):
        out[col] = np.array([node_of[m].get(int(c), -1) for m, c in zip(mode, d[cell])], dtype=np.int64)
    out["dest_exit"] = d["dest_h3_r9"].isin(entry_cells).to_numpy()
    # the same row is in the sample of a run whenever it is built: a number from the row's own cells and period, not from the run's draws
    h = pd.util.hash_pandas_object(d[["segment", "tod", "origin_h3_r9", "dest_h3_r9"]], index=False).to_numpy(np.uint64)
    out["sample_u"] = (h >> np.uint64(11)).astype(np.float64) / float(1 << 53)
    return out


def route_pairs(d, node_id, local_sample=1.0):
    """The distinct `(mode, o, d)` of the trips of `d` as node indices (`node_id` the sorted ids of the graph's nodes).

    A row of a home-based segment (`st.LOCAL_SAMPLED`) is simulated only when its `sample_u` is under `local_sample`, so only those get paths.
    """
    in_sample = ~d["segment"].isin(st.LOCAL_SAMPLED) | (d["sample_u"] < local_sample if "sample_u" in d else True)
    r = d[d["segment"].isin(st.ROUTED) & in_sample & (d["origin_node"] >= 0) & (d["dest_node"] >= 0)]
    mode = np.where(r["segment"].str.startswith("T"), 0, 1)
    o = np.searchsorted(node_id, r["origin_node"].to_numpy(np.int64))
    dn = np.searchsorted(node_id, r["dest_node"].to_numpy(np.int64))
    ok = (o < len(node_id)) & (dn < len(node_id))
    ok &= node_id[np.clip(o, 0, len(node_id) - 1)] == r["origin_node"].to_numpy(np.int64)
    ok &= node_id[np.clip(dn, 0, len(node_id) - 1)] == r["dest_node"].to_numpy(np.int64)
    out = pd.DataFrame({"mode": mode[ok], "o": o[ok], "d": dn[ok]})
    return out[out["o"] != out["d"]].drop_duplicates().reset_index(drop=True)


def general_traffic(edges, hour_w, min_vehicles=0.5):
    """Vehicles of general traffic on the road in each cell and hour: `res`, `h3`, `hour`, `vehicles`.

    An edge holds `link_vol` vehicles a day (CMAP's assigned volumes); at one hour it carries `link_vol * w[hour]` an hour and a
    vehicle stays `length / speed` seconds, so the edge holds that many vehicles at once. They are split over the three cells
    of the edge (start, middle, end), the way the simulation puts its own vehicles in cells.
    """
    base = (edges["link_vol"].fillna(0.0).to_numpy(float) * edges["length"].to_numpy(float) / np.maximum(edges["speed_ms"].to_numpy(float), 1.0) / 3600.0 / 3.0)
    w = np.asarray(hour_w, dtype=float)
    out = []
    for res, cols in ((9, ("c9a", "c9m", "c9b")), (10, ("c10a", "c10m", "c10b"))):
        cells = pd.concat([pd.DataFrame({"h3": edges[c].to_numpy(np.int64), "b": base}) for c in cols]).groupby("h3", as_index=False)["b"].sum()
        for h in range(24):
            v = cells["b"].to_numpy() * w[h]
            keep = v >= min_vehicles
            out.append(pd.DataFrame({"res": res, "h3": cells["h3"].to_numpy()[keep], "hour": h, "vehicles": v[keep]}))
    return pd.concat(out, ignore_index=True)


def routes_from_frames(edges, nodes, pairs):
    """`routing.RouteTable` of the pairs, from the frames of edges and nodes (a notebook task builds the graph without its turns)."""
    from . import step

    turns = pd.DataFrame({"from_edge": np.zeros(0, np.int64), "to_edge": np.zeros(0, np.int64), "p": np.zeros(0)})
    net = step.Net(edges, nodes, turns, -87.6298, 41.8781)
    return routing.build_routes(net, pairs)


def write_frame(df, path, **kw):
    """Write a pandas frame to parquet. A frame from `toPandas()` on Spark Connect carries `attrs` (plan metrics) that parquet cannot store."""
    out = df.copy(deep=False)
    out.attrs = {}
    kw.setdefault("index", False)
    out.to_parquet(path, **kw)


def cell_centres(cells):
    """`(lon, lat)` arrays of the centres of H3 cells given as integers."""
    import h3

    ll = np.array([h3.cell_to_latlng(h3.int_to_str(int(c))) for c in cells], dtype=float).reshape(-1, 2)
    return ll[:, 1], ll[:, 0]


def cell_of(lon, lat, res):
    """The H3 cell (an integer) of each point at resolution `res`."""
    import h3

    return np.array([h3.str_to_int(h3.latlng_to_cell(float(y), float(x), res)) for x, y in zip(lon, lat)], dtype=np.int64)


def place_cells(cells, nodes, in_part, max_m, centres=cell_centres):
    """A series from each cell to the nearest road node (`nodes` has `id`, `lon`, `lat`) of the connected part `in_part`, or -1 beyond `max_m`.

    `centres` turns the cells into `(lon, lat)`; the notebook passes the H3 functions of the warehouse, which Part 8 used too.
    """
    cells = np.asarray(cells, np.int64)
    lon, lat = centres(cells)
    pool = nodes[nodes["id"].isin(in_part)]
    ok = np.isfinite(lon) & np.isfinite(lat)  # a cell with no centre cannot be placed
    out = np.full(len(cells), -1, dtype=np.int64)
    if ok.any():
        out[ok] = network.snap(lon[ok], lat[ok], pool, max_m)
    return pd.Series(out, index=cells)


def place_ends(cells, nodes, in_part, near_m, far_m, centres=cell_centres):
    """Each trip-end cell on the nearest road node of `in_part` within `far_m`: a frame of `node` (-1 beyond), `km` and `far`.

    Outside the 40-mile core the graph keeps only the main roads, so a cell there can lie kilometres from a node; its trips
    start or end at the node nearest it (`far`: the node lies beyond `near_m`), and the stretch off the graph is not driven.
    """
    cells = np.asarray(cells, np.int64)
    lon, lat = centres(cells)
    pool = nodes[nodes["id"].isin(in_part)]
    ok = np.isfinite(lon) & np.isfinite(lat)
    node, km = np.full(len(cells), -1, dtype=np.int64), np.full(len(cells), np.nan)
    if ok.any() and len(pool):
        lat0 = float(np.mean(pool["lat"]))
        d, i = network._nearest(network._plane(lon[ok], lat[ok], lat0), network._plane(pool["lon"], pool["lat"], lat0))
        km[ok] = d
        node[ok] = np.where(d * 1000.0 <= far_m, pool["id"].to_numpy()[i], -1)
    return pd.DataFrame({"node": node, "km": km, "far": (node >= 0) & (km * 1000.0 > near_m)}, index=cells)


def snap_distances(demand, nodes, centres, core_m, lon0, lat0, skip_cells=()):
    """How far each trip end was moved onto the graph: one row per trip end (`mode`, `end`, `part`, `km`, `trips`).

    `demand` has `segment`, `origin_h3_r9`, `dest_h3_r9`, `origin_node`, `dest_node` (node ids) and `trips`; `nodes` has `id`,
    `lon`, `lat`; `centres` turns cells into `(lon, lat)`. The distance is from the centre of the cell to its node; `part` is the
    core (the cell centre within `core_m` of `(lon0, lat0)`) or the ring. An end that was not placed, and the cells of
    `skip_cells` (the points of entry, which start at their own node), are left out; so is a cell with no centre (`centres` gives
    NaN for an id that is no valid cell), whose trips are in `attrs["no_centre_trips"]`.
    """
    nd = nodes.drop_duplicates("id").set_index("id")
    out, no_centre = [], 0.0
    for end, cc, nc in (("origin", "origin_h3_r9", "origin_node"), ("destination", "dest_h3_r9", "dest_node")):
        d = demand[demand[cc].notna() & demand[nc].notna()]  # a trip with no destination cell (origin-only demand) has no end there
        d = d[(d[nc].astype("int64") >= 0) & ~d[cc].astype("int64").isin(list(skip_cells))]
        if d.empty:
            continue
        cells = d[cc].to_numpy(np.int64)
        u, inv = np.unique(cells, return_inverse=True)
        ulon, ulat = centres(u)
        lon, lat = np.asarray(ulon, float)[inv], np.asarray(ulat, float)[inv]
        has = np.isfinite(lon) & np.isfinite(lat)
        no_centre += float(d["trips"].to_numpy(float)[~has].sum())
        d, lon, lat = d[has], lon[has], lat[has]
        n = nd.reindex(d[nc].to_numpy(np.int64))
        kx = np.cos(np.deg2rad(lat)) * 111.32
        km = np.hypot((lon - n["lon"].to_numpy(float)) * kx, (lat - n["lat"].to_numpy(float)) * 110.57)
        r_km = np.hypot((lon - lon0) * kx, (lat - lat0) * 110.57)
        out.append(pd.DataFrame({"mode": np.where(d["segment"].astype(str).str.startswith("T"), "truck", "ev"), "end": end,
                                 "part": np.where(r_km * 1000.0 <= core_m, "core", "ring"), "km": km, "trips": d["trips"].to_numpy(float)}))
    res = pd.concat(out, ignore_index=True) if out else pd.DataFrame(columns=["mode", "end", "part", "km", "trips"])
    res.attrs["no_centre_trips"] = no_centre
    return res


def _wquantile(x, w, q):
    o = np.argsort(x)
    x, c = np.asarray(x, float)[o], np.cumsum(np.asarray(w, float)[o])
    return float(x[np.searchsorted(c, q * c[-1])]) if len(x) else float("nan")


def snap_summary(ends, limits_km=(2, 5, 10, 25)):
    """`snap_distances` by mode and part, weighted by trips: the trip ends, the median and 90th and 95th percentile km, and the share over each limit."""
    rows = {}
    for (mode, part), g in ends.groupby(["mode", "part"]):
        w, km = g["trips"].to_numpy(float), g["km"].to_numpy(float)
        r = {"trip_ends": float(w.sum()), "median_km": _wquantile(km, w, 0.5), "p90_km": _wquantile(km, w, 0.9), "p95_km": _wquantile(km, w, 0.95)}
        for lim in limits_km:
            r[f"over_{lim}_km"] = float(w[km > lim].sum() / w.sum()) if w.sum() else 0.0
        rows[(mode, part)] = r
    return pd.DataFrame(rows).T


def hour_weights(demand):
    """The share of the day's trips that depart in each hour, from the periods of the demand rows (`tod`, `trips`)."""
    return st._hour_weights(demand)


def route_rows(edges, nodes, pairs):
    """The paths of `pairs` as rows `mode`, `o`, `d`, `arcs` (the choices of the path as bytes, one a step: `step.Net.encode`): the form a notebook task returns."""
    from . import step

    turns = pd.DataFrame({"from_edge": np.zeros(0, np.int64), "to_edge": np.zeros(0, np.int64), "p": np.zeros(0)})
    net = step.Net(edges, nodes, turns, -87.6298, 41.8781)
    t = routing.build_routes(net, pairs)
    ch = net.encode(t.arcs)                      # a byte a step: the notebook keeps every path of the day in a task
    arcs = [ch[a:b].tobytes() for a, b in zip(t.ptr[:-1], t.ptr[1:])]
    return pd.DataFrame({"mode": t.mode.astype(np.int32), "o": t.o.astype(np.int32), "d": t.d.astype(np.int32), "arcs": arcs})


def faf_cu_trips(zip_path, ids=None, member="Assignment Flow Tables/CSV Format/FAF5 Total CU Truck Flows by Commodity_2022.csv"):
    """Daily combination-unit truck trips of each FAF5 network link (`link id -> trips`), from FHWA's FAF5 highway assignment results zip.

    The table is the 2022 assignment of freight truck flows to the FAF5 network; `TOT Trips` is the daily trips of both directions.
    `ids` keeps only those links.
    """
    import zipfile

    with zipfile.ZipFile(zip_path) as z, z.open(member) as f:
        t = pd.read_csv(f, usecols=["ID", "TOT Trips_22 CU"])
    t = t.set_index("ID")["TOT Trips_22 CU"].astype(float)
    return t[t.index.isin(list(ids))] if ids is not None else t


def poe_faf_flows(edges, faf):
    """`{point-of-entry zone: daily CU trips}`: the flow of the FAF5 links that meet at the tier-two node of each point of entry.

    `edges` has `segment_id`, `source`, `target`, `tier` (a stitch edge's `segment_id` is `entry:point of entry <zone>:t2`; a FAF5
    link's is its id); `faf` is `faf_cu_trips`. A link's flow is both directions, so it is what enters and leaves there together.
    """
    stitch = edges[edges["segment_id"].astype(str).str.startswith("entry:") & edges["segment_id"].astype(str).str.endswith(":t2")]
    zone = stitch["segment_id"].str.extract(r"point of entry (\d+)")[0].astype(int)
    link = edges[(edges["tier"] == 2) & ~edges["segment_id"].astype(str).str.startswith("entry:")].copy()
    link["fid"] = link["segment_id"].astype(float).astype(np.int64)
    link["trips"] = link["fid"].map(faf).fillna(0.0)
    out = {}
    for z, node in zip(zone, stitch["target"]):
        at = link[(link["source"] == node) | (link["target"] == node)]
        out[int(z)] = float(at["trips"].sum())
    return pd.Series(out)


def through_trucks(zones, faf_flow, modelled, tod_share, min_sep_km=100.0):
    """Demand rows (segment T4) for the trucks FAF5 counts at a point of entry that the modelled demand does not carry.

    `zones` (`zone`, `lon`, `lat`, `h3_r9`) are the points of entry; `faf_flow` the daily FAF5 combination-truck crossings at each
    and `modelled` the crossings of the demand's own T3 and T4 trips. Where FAF5 counts more, the difference is the trucks of
    trips the demand lacks: each trip crosses twice, so a shortfall of `s` crossings is `s / 2` trips that enter at that point
    and leave at another one at least `min_sep_km` away, shared among the others in proportion to their FAF5 flow. `tod_share`
    (`tod -> share`) spreads a trip over the periods of the day.
    """
    z = zones.set_index("zone")
    short = (faf_flow.reindex(z.index).fillna(0.0) - modelled.reindex(z.index).fillna(0.0)).clip(lower=0.0)
    rows = []
    for i in z.index[short.to_numpy() > 0]:
        dx = (z["lon"].to_numpy() - z.at[i, "lon"]) * np.cos(np.deg2rad(z.at[i, "lat"])) * 111.32
        dy = (z["lat"].to_numpy() - z.at[i, "lat"]) * 110.57
        far = (np.hypot(dx, dy) >= min_sep_km) & (z.index.to_numpy() != i)
        w = faf_flow.reindex(z.index).fillna(0.0).to_numpy() * far
        if w.sum() <= 0:
            continue
        for j, wj in zip(z.index[w > 0], w[w > 0] / w.sum()):
            for tod, sh in tod_share.items():
                rows.append({"segment": "T4", "tod": tod, "origin_h3_r9": int(z.at[i, "h3_r9"]), "dest_h3_r9": int(z.at[j, "h3_r9"]), "trips": float(short[i] / 2.0 * wj * sh)})
    return pd.DataFrame(rows, columns=["segment", "tod", "origin_h3_r9", "dest_h3_r9", "trips"])
