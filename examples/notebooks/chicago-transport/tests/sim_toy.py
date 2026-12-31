"""A 20-edge toy network and its raw inputs, in the schema `chicago.sim.run.prepare` reads (synthetic, for the unit tests only)."""
import math

import numpy as np
import pandas as pd

LON0, LAT0 = -87.6298, 41.8781
N = 20
RADIUS_M = 3000.0
SPEED = 25.0
HOURS = ["TOD%d" % i for i in range(1, 9)]


def _ring():
    ang = 2 * math.pi * np.arange(N) / N
    lon = LON0 + RADIUS_M * np.cos(ang) / (111320 * math.cos(math.radians(LAT0)))
    lat = LAT0 + RADIUS_M * np.sin(ang) / 110574
    return lon, lat


def toy_inputs(truck_cap=2, ev_ports=2, n_trucks=3, n_evs=4):
    lon, lat = _ring()
    nid = 100 + np.arange(N)
    nodes = pd.DataFrame({"id": nid, "lon": lon, "lat": lat, "h3_r9": 9000 + np.arange(N), "h3_r10": 10000 + np.arange(N), "entry": False})
    length = 2 * math.pi * RADIUS_M / N
    eid = 1000 + np.arange(N)
    edges = pd.DataFrame(
        {
            "id": eid,
            "source": nid,
            "target": np.roll(nid, -1),
            "length": length,
            "speed_ms": SPEED,
            "class": "primary",
            "interstate": False,
            "oneway": False,
            "truck_ok": True,
            "h3_r7": 7000 + (np.arange(N) // 10),
            "c9a": 9000 + np.arange(N),
            "c9m": 9000 + np.arange(N),
            "c9b": 9000 + (np.arange(N) + 1) % N,
            "c10a": 10000 + np.arange(N),
            "c10m": 10000 + np.arange(N),
            "c10b": 10000 + (np.arange(N) + 1) % N,
        }
    )
    for i in range(1, 9):
        edges[f"tod{i}"] = 1.0
    rows = [(int(e), int(e)) for e in eid]
    turns = pd.DataFrame(
        [{"from_edge": int(e), "to_edge": int(eid[(i + 1) % N]), "p": 1.0} for i, e in enumerate(eid)]
        + [{"from_edge": -int(e), "to_edge": -int(eid[(i - 1) % N]), "p": 1.0} for i, e in enumerate(eid)]
    )
    del rows
    sites = pd.DataFrame(
        {
            "site_id": [11, 12, 21, 22],
            "site_class": ["truck_stop", "public_parking", "ev_dc", "ev_dc"],
            "lon": [lon[5], lon[12], lon[8], lon[16]],
            "lat": [lat[5], lat[12], lat[8], lat[16]],
            "site_h3_15": [15_000_000 + k for k in range(4)],
            "node": [int(nid[5]), int(nid[12]), int(nid[8]), int(nid[16])],
            "capacity": [truck_cap, truck_cap, ev_ports, ev_ports],
            "open": True,
            "basis": "stated",
            "kw_per_port": [np.nan, np.nan, 150.0, 150.0],
            "session_min_mean": [np.nan, np.nan, 32.8, 32.8],
            "session_sigma": [np.nan, np.nan, 0.6, 0.6],
            "mu_per_h": [np.nan, np.nan, 60 / 32.8, 60 / 32.8],
            "lambda_peak_per_h": [np.nan, np.nan, 0.0, 0.0],
            "util": [np.nan, np.nan, 0.0, 0.0],
            "util_peak": [np.nan, np.nan, 0.0, 0.0],
        }
    )
    sites["out_id"] = sites["site_id"]
    sites["tt_site"] = sites["site_id"]
    # the single source lists site 11 twice (a duplicate record), site 21, and a closed record of the charger 22; it has never heard of site 12
    single = sites[sites["site_id"].isin([11, 21])].copy()
    dup = single[single["site_id"] == 11].assign(site_id=111)
    closed = sites[sites["site_id"] == 22].assign(site_id=122, open=False)
    single = pd.concat([single, dup, closed], ignore_index=True)
    single["out_id"] = [11, 21, 11, 22]
    single["tt_site"] = [11, 21, 11, 22]
    alias = pd.DataFrame({"site_id": pd.array([], dtype="int64"), "keep_id": pd.array([], dtype="int64")})
    cells = pd.DataFrame(
        [{"mode": m, "h3_r9": 9000 + i, "node": int(nid[i])} for m in ("truck", "ev") for i in range(N)]
    )
    tt = []
    site_node = {11: 5, 12: 12, 21: 8, 22: 16}
    cls = dict(zip(sites["site_id"], sites["site_class"]))
    for m, ids in (("truck", (11, 12)), ("ev", (21, 22))):
        for i in range(N):
            for s in ids:
                steps = min((i - site_node[s]) % N, (site_node[s] - i) % N)
                for p in (0, 3, 7):
                    tt.append(
                        {"h3_r9": 9000 + i, "site_id": s, "site_class": cls[s], "mode": m, "period": p,
                         "tt_s": steps * length / SPEED * (1.2 if p else 1.0) + 60.0, "dist_m": steps * length + 100.0}
                    )
    tt = pd.DataFrame(tt)
    occupancy = pd.DataFrame(
        [{"site_id": float(s), "site_class": cls[s], "hour": h, "p_mean": 0.0, "in_sample": False, "level": "site"}
         for s in (11, 12) for h in range(24)]
        + [{"site_id": np.nan, "site_class": c, "hour": h, "p_mean": 0.0, "in_sample": False, "level": "class"}
           for c in ("truck_stop", "public_parking") for h in range(24)]
    )
    d = []
    for i in range(n_trucks):
        d.append({"segment": "T3", "tod": "TOD5", "origin_h3_r9": 9000, "dest_h3_r9": 9010, "trips": 1.0})
    for i in range(n_evs):
        d.append({"segment": "E5", "tod": "TOD5", "origin_h3_r9": 9002, "dest_h3_r9": 9012, "trips": 1.0})
    demand = pd.DataFrame(d)
    demand["origin_node"] = np.where(demand["segment"].str.startswith("T"), int(nid[0]), int(nid[2]))
    demand["dest_lon"] = np.where(demand["segment"].str.startswith("T"), lon[10], lon[12])
    demand["dest_lat"] = np.where(demand["segment"].str.startswith("T"), lat[10], lat[12])
    demand["dest_exit"] = False
    demand["dest_node"] = np.where(demand["segment"].str.startswith("T"), int(nid[10]), int(nid[12]))
    weather = pd.DataFrame([{"h3_r7": 7000 + k, "hour": h, "tmp_c": 20.0, "csnow": 0.0} for k in range(2) for h in range(24)])
    return {
        "edges": edges,
        "nodes": nodes,
        "turns": turns,
        "tt": tt,
        "cells": cells,
        "sites": sites,
        "sites_single": single,
        "alias": alias,
        "occupancy": occupancy,
        "demand": demand,
        "weather": weather,
        "meta": {"inputs_version": "toy", "sim_hours": 24, "lon0": LON0, "lat0": LAT0},
    }
