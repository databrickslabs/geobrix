"""The shock edits of Part 10 on toy data (synthetic): the bridge pick, the plume, the storm derate, the burst, and the edits of the inputs."""
import math

import numpy as np
import pandas as pd
import pytest
import shapely

import shocks
from chicago.sim import routing, step
from sim_toy import LAT0, LON0, toy_inputs


def _nbi():
    """Toy NBI rows: two Borman structures, a Calumet River crossing, a Kingery structure in Cook County and an I-294/80 one."""
    return pd.DataFrame({
        "STATE_CODE_001": ["18", "18", "17", "17", "18", "17"],
        "COUNTY_CODE_003": ["089", "089", "031", "031", "089", "031"],
        "STRUCTURE_NUMBER_008": ["076882", "076884", "016279200000000", "016972100000000", "045695", "099"],
        "FACILITY_CARRIED_007": ["I-80 I-94 EB", "I-80 I-94 WB", "I- 80 94 KINGERY", "I-294 80 EB", "I-80", "HALSTED ST"],
        "FEATURES_DESC_006A": ["US 41 N RMP", "US 41 N RAMP", "BIKEWAY AVE", "THORN CR", "LITTLE CALUMET RIVER", "CALUMET RIVER"],
        "ADT_029": [175670, 88825, 254100, 87000, 98335, 30000],
        "YEAR_ADT_030": [2020, 2020, 2024, 2023, 2022, 2021],
        "LONGDD": [-87.48, -87.4803, -87.56, -87.70, -87.41, -87.64],
        "LATDD": [41.574, 41.5744, 41.69, 41.60, 41.56, 41.66],
    })


def test_the_bridge_is_the_highest_adt_borman_structure_in_lake_county_or_a_calumet_river_crossing():
    b = shocks.pick_bridge(_nbi())
    assert b["structure"] == "076882" and b["adt"] == 175670 and b["direction"] == "EB"
    assert b["routes"] == [80, 94] and "I-80 I-94 EB" in b["name"] and "US 41" in b["name"]
    assert (b["lon"], b["lat"]) == (-87.48, 41.574)


def test_the_kingery_in_cook_county_and_the_i294_are_not_borman_structures_but_a_calumet_crossing_is():
    nbi = _nbi()
    nbi = nbi[~nbi["STRUCTURE_NUMBER_008"].isin(["076882", "076884", "045695"])]
    b = shocks.pick_bridge(nbi)
    assert b["structure"] == "099" and b["direction"] is None   # Halsted over the Calumet River: the only one left by the rule


def _edges_near(lon0, lat0):
    """Two one-way carriageways 30 m apart through the bridge point (east and west), a ramp, and a street 400 m away."""
    dy = 30.0 / 110574
    dx = 500.0 / (111320 * math.cos(math.radians(lat0)))
    lines = [((lon0 - dx, lat0 - dy / 2), (lon0 + dx, lat0 - dy / 2)), ((lon0 + dx, lat0 + dy / 2), (lon0 - dx, lat0 + dy / 2)),
             ((lon0, lat0 - 0.0004), (lon0 + dx, lat0 - 0.0001)), ((lon0 - dx, lat0 + 0.0036), (lon0 + dx, lat0 + 0.0036))]
    return pd.DataFrame({"id": [1, 2, 3, 4], "ref": ["80", "80", None, "41"], "name": ["Borman Expressway", "Borman Expressway", None, "Indianapolis"],
                         "oneway": [True, True, True, False], "wkb": [shapely.LineString(line).wkb for line in lines]})


def test_the_bridge_closes_the_carriageway_of_its_direction_within_the_radius_and_no_other_road():
    b = shocks.pick_bridge(_nbi())
    e = _edges_near(b["lon"], b["lat"])
    assert shocks.bridge_edges(e, b, radius_m=50) == [1]          # east-bound only: the WB carriageway, the ramp and the street stay open
    assert shocks.bridge_edges(e, {**b, "direction": None}, radius_m=50) == [1, 2]


def test_the_plume_is_largest_on_the_downwind_axis_and_sums_to_a_finite_area():
    lon, lat = -87.6, 41.8
    p = shocks.plume(lon, lat, wind_dir_deg=270.0, wind_ms=4.0, hours=2.0)   # wind from the west: the plume runs east
    assert {"h3_r9", "p_affected"} <= set(p.columns) and len(p) > 0
    assert np.isfinite(p["p_affected"].sum()) and p["p_affected"].between(0, 1).all()
    import h3

    ll = np.array([h3.cell_to_latlng(h3.int_to_str(int(c))) for c in p["h3_r9"]])
    east = (ll[:, 1] - lon) * 111320 * math.cos(math.radians(lat))
    north = (ll[:, 0] - lat) * 110574
    far = np.hypot(east, north) > 1500
    # at the same distance a cell downwind (east) is more affected than one across the wind (north) or upwind (west)
    down = p["p_affected"].to_numpy()[far & (np.abs(north) < 300) & (east > 0)]
    across = p["p_affected"].to_numpy()[far & (np.abs(east) < 300)]
    up = p["p_affected"].to_numpy()[far & (np.abs(north) < 300) & (east < 0)]
    assert down.max() > 0.5 and (across.max() if len(across) else 0.0) < down.max() and (up.max() if len(up) else 0.0) < down.max()


def test_the_storm_derate_is_one_without_snow_and_low_visibility_and_lower_with_them():
    w = pd.DataFrame({"h3_r7": [1, 1, 2, 2], "hour": [0, 1, 0, 1], "csnow": [0.0, 1.0, 0.0, 1.0], "vis_m": [10000.0, 10000.0, 10000.0, 200.0]})
    d = shocks.storm_derate(w).set_index(["h3_r7", "hour"])["factor"]
    assert d[(1, 0)] == 1.0 and d[(2, 0)] == 1.0
    assert d[(1, 1)] == pytest.approx(shocks.SNOW_FACTOR) and d[(2, 1)] == pytest.approx(shocks.SNOW_FACTOR * shocks.LOW_VIS_FACTOR)
    nosnow = shocks.storm_derate(w.assign(csnow=0.0, vis_m=10000.0))
    assert (nosnow["factor"] == 1.0).all()


def test_the_period_factor_is_the_mean_derate_of_the_hours_of_each_cmap_period():
    w = pd.DataFrame({"h3_r7": 1, "hour": range(24), "csnow": [1.0 if h in (7, 16) else 0.0 for h in range(24)], "vis_m": 10000.0})
    f = shocks.period_factors(shocks.storm_derate(w)).set_index("h3_r7").loc[1]
    assert f["p3"] == pytest.approx((shocks.SNOW_FACTOR + 1.0) / 2)        # CMAP period 3 is 7:00 to 9:00
    assert f["p7"] == pytest.approx((shocks.SNOW_FACTOR + 1.0) / 2)        # period 7 is 16:00 to 18:00
    assert f["p1"] == 1.0 and f["ff"] == 1.0                                # free flow: the hours outside the two peaks, with no snow


def test_the_burst_scales_only_the_corridor_edges():
    e = pd.DataFrame({"id": [1, 2, 3, 4], "name": ["Borman Expressway", "Kingery Expressway", "Dan Ryan Expressway", None]})
    b = shocks.burst(e, ["Borman Expressway", "kingery expressway"], 3.0).set_index("id")["factor"]
    assert b.to_dict() == {1: 3.0, 2: 3.0, 3: 1.0, 4: 1.0}


def _toy_net():
    raw = toy_inputs()
    turns = pd.DataFrame({"from_edge": np.zeros(0, np.int64), "to_edge": np.zeros(0, np.int64), "p": np.zeros(0)})
    return raw, step.Net(raw["edges"], raw["nodes"], turns, LON0, LAT0)


def _routes(net, pairs):
    t = routing.build_routes(net, pd.DataFrame(pairs, columns=["mode", "o", "d"]))
    ch = net.encode(t.arcs)
    return t.mode, t.o, t.d, t.ptr, ch


def test_the_routes_that_drive_an_edge_are_found_by_walking_their_choices():
    raw, net = _toy_net()
    routes = _routes(net, [(0, 0, 3), (0, 10, 13), (1, 5, 1)])   # node indices on the 20-node ring
    hit, end = shocks.routes_using(routes, net, [1])              # edge row 1 joins nodes 1 and 2
    assert hit.tolist() == [True, False, True]
    assert end.tolist() == routes[2].tolist()                     # each walk ends at its destination


def test_a_closed_edge_keeps_its_row_and_no_rebuilt_route_drives_it():
    raw, net = _toy_net()
    closed = shocks.close_edges(raw["edges"], [raw["edges"]["id"].iloc[1]])
    assert len(closed) == len(raw["edges"]) and closed["length"].iloc[1] == shocks.CLOSED_LENGTH_M
    assert (closed.drop(columns="length") == raw["edges"].drop(columns="length")).all().all()
    turns = pd.DataFrame({"from_edge": np.zeros(0, np.int64), "to_edge": np.zeros(0, np.int64), "p": np.zeros(0)})
    net2 = step.Net(closed, raw["nodes"], turns, LON0, LAT0)
    routes = _routes(net2, [(0, 0, 3)])
    hit, end = shocks.routes_using(routes, net2, [1])
    assert not hit.any() and end.tolist() == [3]                  # it goes the other way round the ring


def test_the_derate_multiplies_the_period_factors_of_the_edges_and_leaves_the_rest():
    raw, _ = _toy_net()
    e = raw["edges"]
    f = pd.DataFrame({"id": e["id"].iloc[:2], **{f"p{i}": 0.5 for i in range(1, 9)}})
    out = shocks.derate_edges(e, f)
    assert (out["tod3"].iloc[:2] == 0.5).all() and (out["tod3"].iloc[2:] == 1.0).all() and (out["speed_ms"] == e["speed_ms"]).all()
    assert "ff_factor" not in out                                  # no free-flow factor given: none written
    out = shocks.derate_edges(e, f.assign(ff=0.9))
    assert (out["ff_factor"].iloc[:2] == 0.9).all() and (out["ff_factor"].iloc[2:] == 1.0).all()


def test_the_graph_of_the_travel_times_is_the_one_part_8_builds_and_carries_the_edits():
    raw, _ = _toy_net()
    e = raw["edges"].assign(tod3=0.5, tod7=0.8)
    g = shocks.graph_of(e, "truck")
    assert list(g.columns) == ["source", "target", "length", "oneway", "tt_ff_s", "tt_am_s", "tt_pm_s"]
    assert np.allclose(g["tt_ff_s"], e["length"] / e["speed_ms"]) and np.allclose(g["tt_am_s"], g["tt_ff_s"] / 0.5) and np.allclose(g["tt_pm_s"], g["tt_ff_s"] / 0.8)
    slow = shocks.graph_of(e.assign(ff_factor=0.8), "truck")      # the storm's free-flow factor slows the free-flow times too
    free = e["length"] / e["speed_ms"]
    assert np.allclose(slow["tt_ff_s"], free / 0.8) and np.allclose(slow["tt_am_s"], free / 0.5) and np.allclose(slow["tt_pm_s"], free / 0.8)
    closed = shocks.graph_of(shocks.close_edges(e, [e["id"].iloc[0]]), "ev")
    assert closed["tt_ff_s"].iloc[0] >= shocks.CLOSED_LENGTH_M / e["speed_ms"].iloc[0] - 1e-6


def test_a_cell_is_recomputed_only_when_an_edited_edge_lies_within_the_length_of_its_longest_route():
    tt = pd.DataFrame({"mode": "truck", "h3_r9": [1, 1, 2], "dist_m": [900.0, 1500.0, 400.0]})
    cells = pd.DataFrame({"mode": "truck", "h3_r9": [1, 2], "x": [0.0, 5000.0], "y": [0.0, 0.0]})
    edited = pd.DataFrame({"x0": [1000.0], "y0": [0.0], "x1": [1100.0], "y1": [0.0]})
    got = shocks.affected_cells(tt, cells, edited)
    assert got[["mode", "h3_r9"]].to_records(index=False).tolist() == [("truck", 1)]   # cell 2 is 3.9 km off, its routes at most 400 m


def test_truck_trips_whose_route_drives_the_corridor_are_multiplied_and_others_are_not():
    d = pd.DataFrame({"segment": ["T1", "T4", "E2", "T2"], "origin_node": [10, 11, 10, 12], "dest_node": [20, 21, 20, 22], "trips": [1.0, 2.0, 3.0, 4.0]})
    pairs = pd.DataFrame({"mode": [0, 1], "o_id": [10, 10], "d_id": [20, 20]})
    out = shocks.scale_trips(d, pairs, 3.0)
    assert out["trips"].tolist() == [3.0, 2.0, 3.0, 4.0]          # the T1 row on the corridor; an electric car on the same pair is not a truck


def test_the_mixed_stager_gives_each_row_its_own_inputs_folder(monkeypatch):
    from chicago.sim import stage as simstage

    seen = {}

    def fake_wave(self, rows, out_dir, params, per_row=None, progress_every_s=60, label=""):
        seen["dirs"] = list(self.inp_dir)
        return pd.DataFrame(rows)

    monkeypatch.setattr(simstage.Stager, "_run_wave", fake_wave)
    st = shocks.ShockStager(None, None, "/base", 24, dirs={"bridge": "/b", "storm": "/s"})
    st._run_wave([{"run_id": "bridge-A3-r00", "shock": "bridge"}, {"run_id": "base-A3-r00", "shock": "base"}], "/o", {})
    assert seen["dirs"] == ["/b", "/base"] and st.inp_dir == "/base"


def test_a_closed_edge_takes_no_turn_so_a_vehicle_without_a_route_never_enters_it():
    raw = toy_inputs()
    e, turns = raw["edges"], raw["turns"]
    shut = int(e["id"].iloc[1])                                     # edge row 1: arcs 2 (forward) and 3 (back)
    kept = shocks.close_turns(turns, [shut])
    assert not kept["to_edge"].abs().eq(shut).any() and len(kept) == len(turns) - 2
    net = step.Net(shocks.close_edges(e, [shut]), raw["nodes"], kept, LON0, LAT0)
    rng = np.random.default_rng(0)
    arcs = np.zeros(500, np.int64)                                  # every vehicle at the end of edge row 0, heading on
    got = net.next_arc(arcs, np.full(500, 1e6), np.zeros(500), np.zeros(500, np.int64), rng)
    assert not np.isin(got, [2, 3]).any()
    assert shocks.closed_tails(e, [shut]) == {int(e["source"].iloc[1]), int(e["target"].iloc[1])}   # two-way: both ends
    assert shocks.closed_tails(e.assign(oneway=True), [shut]) == {int(e["source"].iloc[1])}


def test_the_stager_of_the_shocks_keys_its_runs_on_the_shocks_code_as_well():
    from chicago.sim import stage as simstage

    plain = simstage.Stager(None, None, "/base", 24).code_digest()
    mixed = shocks.ShockStager(None, None, "/base", 24).code_digest()
    assert mixed[0] != plain[0] and mixed[1:] == plain[1:]            # the same files are shipped; the stamp also covers shocks/
    assert mixed[0] == shocks.ShockStager(None, None, "/x", 8).code_digest()[0]


def test_an_effect_is_the_paired_change_and_counts_only_beyond_the_spread_of_the_plain_day():
    tab = pd.DataFrame({"shock": ["base"] * 3 + ["storm"] * 3, "arm": "A3", "rep": [0, 1, 2, 0, 1, 2],
                        "overflow": [100.0, 104.0, 98.0, 120.0, 118.0, 125.0], "served_share": [0.90, 0.91, 0.89, 0.90, 0.905, 0.895]})
    eff = shocks.effect_table(tab, ["storm"], ["A3"], ["overflow", "served_share"]).set_index("metric")
    o = eff.loc["overflow"]
    assert o["n_plain"] == 3 and o["plain_spread"] == 6.0 and o["change"] == pytest.approx((20 + 14 + 27) / 3) and o["beyond_spread"]
    assert o["lo"] == pytest.approx(np.quantile([20, 14, 27], 0.05)) and o["hi"] == pytest.approx(np.quantile([20, 14, 27], 0.95))
    assert not eff.loc["served_share", "beyond_spread"]                # a change inside the plain day's spread is not claimed
    one = shocks.effect_table(tab[tab["rep"].isin([0, 1, 2]) & ~((tab["shock"] == "storm") & (tab["rep"] > 0))], ["storm"], ["A3"], ["overflow"]).iloc[0]
    assert one["change"] == 20.0 and one["plain_spread"] == 6.0 and one["n_plain"] == 3   # one shocked replicate against three plain seeds


class _FakeSpark:
    """Enough of a Spark session for `ensure_table`: a catalog of table columns and `sql`, which can fail as a full metastore does."""

    def __init__(self, tables=None, fail=None):
        self.tables, self.fail, self.sql_seen = dict(tables or {}), fail, []
        self.catalog = type("C", (), {"tableExists": lambda _, n: n in self.tables})()

    def table(self, name):
        return type("T", (), {"columns": self.tables[name]})()

    def sql(self, q):
        self.sql_seen.append(q)
        if self.fail:
            raise Exception(self.fail)


def test_a_new_table_is_created_up_front_and_a_full_metastore_fails_fast_with_a_plain_message():
    ddl = "shock STRING, edge_id BIGINT"
    sp = _FakeSpark()
    assert shocks.ensure_table(sp, "shock_edges", ddl) == "created" and "CREATE TABLE IF NOT EXISTS shock_edges (shock STRING, edge_id BIGINT) USING DELTA" in sp.sql_seen[0]
    assert shocks.ensure_table(_FakeSpark({"shock_edges": ["shock", "edge_id"]}), "shock_edges", ddl) == "checked"
    with pytest.raises(AssertionError, match="Fix: drop it"):
        shocks.ensure_table(_FakeSpark({"shock_edges": ["shock", "speed_factor"]}), "shock_edges", ddl)
    with pytest.raises(RuntimeError, match="no room for the new table shock_edges"):
        shocks.ensure_table(_FakeSpark(fail="[QUOTA_EXCEEDED] The metastore has 10000 tables"), "shock_edges", ddl)
    with pytest.raises(Exception, match="PARSE_SYNTAX_ERROR"):
        shocks.ensure_table(_FakeSpark(fail="[PARSE_SYNTAX_ERROR] near STRING"), "shock_edges", ddl)   # other errors pass through
