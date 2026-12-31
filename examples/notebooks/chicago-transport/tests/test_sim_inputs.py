"""Building the inputs of the runs from the tables of the earlier parts (synthetic data)."""
import numpy as np
import pandas as pd
import pytest

from chicago.sim import inputs, routing, run
from sim_toy import toy_inputs


def _frames():
    sr = pd.DataFrame({
        "site_id": [1, 2, 3, 4, 5, 6, 7], "site_class": ["public_parking", "public_parking", "truck_stop", "ev_dc", "ev_l2", "ev_l2", "ev_dc"],
        "lon": np.arange(7) * 0.01, "lat": 0.0, "site_h3_15": np.arange(7) + 100,
        "lot_key": ["lotA", "lotA", None, None, "lotB", "lotB", None],
        "members": [["poi://ntad/a"], ["poi://osm/b"], ["poi://osm/c", "poi://overture/c"], ["poi://afdc/4"], ["poi://afdc/5"], ["poi://osm/6"], ["poi://afdc/7"]],
    })
    ev_sites = pd.DataFrame({"site_id": [4, 5, 7], "site_class": ["ev_dc", "ev_l2", "ev_dc"], "status": ["E", "E", "T"], "ports_dc": [4, 0, 2], "ports_l2": [0, 3, 0],
                             "afdc_lon": [0.03, 0.04, 0.06], "afdc_lat": [0.0, 0.0, 0.0]})
    params = pd.DataFrame({"site_id": [4, 5], "n_ports": [4, 3], "kw_per_port": [150.0, 7.0], "session_min_mean": [30.0, 120.0], "session_sigma": [0.6, 0.5],
                           "util": [0.16, 0.1], "util_peak": [0.24, 0.15], "lambda_peak_per_h": [3.0, 0.5], "mu_per_h": [2.0, 0.5]})
    poi = pd.DataFrame({"poi_uri": ["poi://ntad/a", "poi://osm/b", "poi://osm/c", "poi://overture/c", "poi://osm/6"], "provider": ["ntad", "osm", "osm", "overture", "osm"],
                        "lon": [0.0, 0.01, 0.02, 0.02, 0.05], "lat": 0.0, "h3_r15": [1, 2, 3, 3, 6], "stated_capacity": [40.0, np.nan, np.nan, np.nan, 6.0]})
    return dict(
        sr=sr, ev_sites=ev_sites, ev_params=params, poi=poi,
        stated=pd.DataFrame({"site_id": [1], "value": [40], "source": ["ntad:number_of_spots"]}),
        area=pd.DataFrame({"site_id": [1, 2], "lot_area_m2": [12000.0, 12000.0]}),
        node=pd.DataFrame({"site_id": [1, 2, 3, 4, 5, 6, 7], "node": [11, 12, 13, 14, 15, 16, 17]}),
        tt_ids=np.array([1, 2, 3, 4, 5, 6, 7]),
    )


def _build(**kw):
    f = _frames()
    f.update(kw)
    fit = {"m2_per_stall": 300.0, "cap_max": 100, "n": 9, "q25": 200, "q75": 400, "loo_median_abs_pct": 0.2, "within_2x": 0.9}
    return inputs.build_inventories(**f, fit=fit)


def test_the_resolved_inventory_merges_sites_on_one_lot_adds_the_chargers_afdc_lacks_and_drops_the_closed_one():
    out = _build()
    res = out["sites"].set_index("site_id")
    assert 2 not in res.index and 6 not in res.index and out["alias"].set_index("site_id")["keep_id"].to_dict() == {2: 1, 6: 5}   # 1 and 2 share lot A (1 has a stated count); 5 and 6 share lot B
    assert 7 not in res.index                                   # the closed AFDC listing is not a place
    assert res.loc[1, "capacity"] == 40 and res.loc[1, "basis"].startswith("stated")
    assert res.loc[3, "basis"] == "class_prior"
    assert res.loc[5, "capacity"] == 3                          # the OSM count on its lot is the same charger described again
    assert {"node", "kw_per_port", "util", "lambda_peak_per_h"} <= set(res.columns) and res["node"].notna().all()


def test_the_single_source_inventory_keeps_afdc_records_with_their_closed_and_duplicate_ones():
    out = _build()
    ev = out["single_ev"]
    assert sorted(ev["tt_site"].tolist()) == [4, 5, 7] and ev.set_index("tt_site").loc[7, "open"] == False   # noqa: E712
    assert ev.set_index("tt_site").loc[4, "capacity"] == 4 and ev.set_index("tt_site").loc[5, "capacity"] == 3
    assert out["report"]["single_provider"]["truck"] in ("osm", "ntad", "overture")


def test_the_single_truck_source_is_the_provider_that_lists_the_most_sites_and_its_records_are_sites_of_their_own():
    out = _build()
    tr = out["single_truck"]
    assert out["report"]["single_provider"]["truck"] == "osm" and sorted(tr["tt_site"].tolist()) == [1, 3]   # record osm/b names site 2, which is merged into 1
    assert set(tr["basis"]) <= {"stated", "source_median"}
    assert len(tr) == len(set(tr["site_id"]))                    # every record has a key of its own


def test_a_site_without_a_road_node_or_travel_times_is_left_out_and_counted():
    out = _build(node=_frames()["node"].iloc[:5], tt_ids=np.array([1, 2, 3, 4]))
    assert set(out["sites"]["site_id"]) <= {1, 3, 4}
    assert out["report"]["dropped_no_node_or_tt"] >= 2


def test_demand_rows_get_origin_and_destination_nodes_from_their_cells_and_a_cell_the_graph_cannot_place_stays_out():
    d = pd.DataFrame({"segment": ["T3", "E5", "E5"], "tod": ["TOD5"] * 3, "origin_h3_r9": [1, 2, 3], "dest_h3_r9": [4, 4, 4], "trips": [10.0, 5.0, 2.0]})
    node = {"truck": {1: 100, 4: 104}, "ev": {2: 200, 4: 104, 3: -1}}
    out = inputs.demand_nodes(d, node, entry_cells={4})
    assert out["origin_node"].tolist() == [100, 200, -1] and out["dest_node"].tolist() == [104, 104, 104]
    assert out["dest_exit"].tolist() == [True, True, True]


def test_route_pairs_are_the_distinct_node_pairs_of_the_long_trip_segments():
    d = pd.DataFrame({"segment": ["T3", "T3", "E5", "T1", "E4"], "origin_node": [10, 10, 11, 12, -1], "dest_node": [20, 20, 21, 22, 23], "trips": [1.0] * 5})
    nid = np.array([10, 11, 12, 20, 21, 22, 23])
    pairs = inputs.route_pairs(d, nid)
    assert pairs.sort_values(["mode", "o"]).to_dict("list") == {"mode": [0, 1], "o": [0, 1], "d": [3, 4]}


def test_general_traffic_spreads_a_link_volume_over_its_cells_and_the_hours_of_the_day():
    e = pd.DataFrame({"length": [1000.0], "speed_ms": [20.0], "link_vol": [72000.0], "c9a": [1], "c9m": [2], "c9b": [2], "c10a": [11], "c10m": [12], "c10b": [13]})
    w = np.zeros(24)
    w[8], w[9] = 0.25, 0.75
    g = inputs.general_traffic(e, w, min_vehicles=0.0)
    got = g[(g["res"] == 9)].groupby(["h3", "hour"])["vehicles"].sum()
    assert got[(2, 9)] == pytest.approx(2 * 0.75 * 72000.0 * (1000 / 20) / 3600 / 3)   # two thirds of the edge lie in cell 2
    assert got[(1, 8)] == pytest.approx(0.25 * 72000.0 * 50 / 3600 / 3)


def test_the_routes_of_the_pairs_are_built_from_the_frames_of_edges_and_nodes():
    raw = toy_inputs()
    pairs = pd.DataFrame({"mode": [0], "o": [0], "d": [10]})
    rt = inputs.routes_from_frames(raw["edges"], raw["nodes"], pairs)
    s, e = rt.find(np.array([0]), np.array([0]), np.array([10]))
    assert (e - s).tolist() == [10]


def test_a_cell_is_placed_on_the_nearest_road_node_of_its_kind_within_the_radius_or_not_at_all():
    import h3

    near, far = h3.str_to_int(h3.latlng_to_cell(41.80, -87.60, 9)), h3.str_to_int(h3.latlng_to_cell(42.20, -87.00, 9))
    lon, lat = inputs.cell_centres(np.array([near, far]))
    assert lat[0] == pytest.approx(41.80, abs=0.01) and lon[1] == pytest.approx(-87.00, abs=0.01)
    nodes = pd.DataFrame({"id": [7, 8, 9], "lon": [lon[0] + 0.005, lon[0] + 0.3, lon[1] + 0.2], "lat": [lat[0], lat[0], lat[1]]})
    got = inputs.place_cells(np.array([near, far]), nodes, np.array([7, 9]), 2000.0)
    assert got.to_dict() == {near: 7, far: -1}        # node 8 is nearer to neither and not in the connected part; node 9 lies too far from `far`


def test_a_cell_whose_centre_cannot_be_computed_is_not_placed_and_does_not_stop_the_others():
    nodes = pd.DataFrame({"id": [7], "lon": [-87.6], "lat": [41.8]})
    centres = lambda c: (np.array([-87.6, np.nan]), np.array([41.8, np.nan]))  # noqa: E731
    got = inputs.place_cells(np.array([1, 2]), nodes, np.array([7]), 2000.0, centres)
    assert got.to_dict() == {1: 7, 2: -1}


def test_the_cell_of_a_point_is_its_h3_cell_as_an_integer():
    import h3

    assert inputs.cell_of(np.array([-87.6]), np.array([41.8]), 9)[0] == h3.str_to_int(h3.latlng_to_cell(41.8, -87.6, 9))


def test_hour_weights_follow_the_periods_of_the_demand_rows_and_sum_to_one():
    d = pd.DataFrame({"segment": ["E1", "E1"], "tod": ["TOD5", "TOD1"], "trips": [40.0, 60.0]})
    w = inputs.hour_weights(d)
    assert w.sum() == pytest.approx(1.0) and w[10] == pytest.approx(0.1) and w[22] == pytest.approx(60.0 / 100 / 10)


def test_route_rows_give_one_row_for_each_pair_with_its_arcs_as_a_list():
    raw = toy_inputs()
    rows = inputs.route_rows(raw["edges"], raw["nodes"], pd.DataFrame({"mode": [0], "o": [0], "d": [10]}))
    assert list(rows.columns) == ["mode", "o", "d", "arcs"] and len(rows) == 1 and len(rows["arcs"].iloc[0]) == 10


def test_a_frame_from_spark_connect_with_unserializable_attrs_is_written_to_parquet(tmp_path):
    class PlanMetrics:                                       # what a Spark Connect toPandas() leaves in df.attrs
        pass

    d = pd.DataFrame({"a": [1, 2]})
    d.attrs["metrics"] = [PlanMetrics()]
    with pytest.raises(TypeError):
        d.to_parquet(tmp_path / "plain.parquet", index=False)  # the failure of the workspace run
    inputs.write_frame(d, str(tmp_path / "x.parquet"))
    assert pd.read_parquet(tmp_path / "x.parquet")["a"].tolist() == [1, 2]
    assert "metrics" in d.attrs                              # the caller's frame is left as it was
