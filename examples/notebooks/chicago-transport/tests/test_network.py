
import numpy as np
import pandas as pd
import pytest
import shapely
from shapely.geometry import LineString

from chicago import network

# A toy road in Chicago (UTM zone 16N): about 600 m east along the line, a little north.
LON0, LAT0 = -87.63, 41.88
LINE = LineString([(LON0, LAT0), (LON0 + 0.004, LAT0 + 0.0005), (LON0 + 0.008, LAT0)])


def utm_length(geom):
    import geopandas as gpd

    return float(gpd.GeoSeries([geom], crs=4326).to_crs(32616).length.iloc[0])


def segment(sid="s1", at=(0.0, 0.4, 1.0), line=LINE, **extra):
    row = dict(
        id=sid,
        wkb=line.wkb,
        connectors=[{"connector_id": f"{sid}-c{i}", "at": a} for i, a in enumerate(at)],
        **{"class": "primary"},
    )
    row.update(extra)
    return row


# ---- split_at_connectors ---------------------------------------------------------------------------------------------


def test_split_makes_two_edges_with_the_right_lengths():
    nodes, edges = network.split_at_connectors(pd.DataFrame([segment()]))
    assert len(nodes) == 3 and len(edges) == 2
    total = utm_length(LINE)
    got = sorted(edges["length"])
    assert got[0] == pytest.approx(0.4 * total, rel=1e-6)
    assert got[1] == pytest.approx(0.6 * total, rel=1e-6)
    assert sum(got) == pytest.approx(total, rel=1e-6)


def test_split_edges_chain_source_to_target_and_carry_the_piece_of_the_line():
    nodes, edges = network.split_at_connectors(pd.DataFrame([segment()]))
    first = edges.sort_values("length").iloc[0]
    second = edges.sort_values("length").iloc[1]
    assert first["target"] == second["source"]
    assert set(edges["source"]) | set(edges["target"]) == set(nodes["id"])
    # the geometry of the first piece starts at the first connector and ends where the second one starts
    g1, g2 = shapely.from_wkb(first["wkb"]), shapely.from_wkb(second["wkb"])
    assert g1.coords[-1] == pytest.approx(g2.coords[0])
    assert g1.coords[0] == pytest.approx(LINE.coords[0])
    assert g2.coords[-1] == pytest.approx(LINE.coords[-1])


def test_split_node_positions_follow_the_connector_fraction():
    nodes, _ = network.split_at_connectors(pd.DataFrame([segment()]))
    mid = shapely.line_interpolate_point(LINE, 0.4, normalized=True)
    node = nodes.set_index("id").loc[network.node_id("s1-c1")]
    assert (node["lon"], node["lat"]) == pytest.approx((mid.x, mid.y))


def test_split_shares_a_node_between_segments_with_the_same_connector():
    a = segment("a", at=(0.0, 1.0))
    b = segment("b", at=(0.0, 1.0))
    b["connectors"][0]["connector_id"] = a["connectors"][1]["connector_id"]  # b starts where a ends
    nodes, edges = network.split_at_connectors(pd.DataFrame([a, b]))
    assert len(nodes) == 3 and len(edges) == 2
    ea, eb = edges.set_index("segment_id").loc["a"], edges.set_index("segment_id").loc["b"]
    assert ea["target"] == eb["source"]


def test_split_edge_ids_are_stable_and_unique():
    _, e1 = network.split_at_connectors(pd.DataFrame([segment()]))
    _, e2 = network.split_at_connectors(pd.DataFrame([segment()]))
    assert list(e1["id"]) == list(e2["id"])
    assert e1["id"].is_unique and (e1["id"] > 0).all()


def test_split_one_way_forward_and_backward():
    fwd = network.split_at_connectors(pd.DataFrame([segment(direction="forward")]))[1]
    bwd = network.split_at_connectors(pd.DataFrame([segment(direction="backward")]))[1]
    both = network.split_at_connectors(pd.DataFrame([segment()]))[1]
    assert fwd["oneway"].all() and bwd["oneway"].all() and not both["oneway"].any()
    # a backward one-way edge is driven from the high fraction to the low one: its geometry is reversed
    first = bwd.sort_values("length").iloc[0]  # the 0.4 piece, driven towards the start
    g = shapely.from_wkb(first["wkb"])
    assert g.coords[-1] == pytest.approx(LINE.coords[0])


def test_split_drops_the_piece_before_the_first_connector_and_zero_length_pieces():
    _, edges = network.split_at_connectors(pd.DataFrame([segment(at=(0.2, 0.2, 0.8))]))
    assert len(edges) == 1
    assert edges.iloc[0]["length"] == pytest.approx(0.6 * utm_length(LINE), rel=1e-6)


def test_split_free_flow_time_is_length_over_speed():
    _, edges = network.split_at_connectors(pd.DataFrame([segment(speed_ms=20.0)]))
    assert np.allclose(edges["tt_ff_s"], edges["length"] / 20.0)


def test_split_uses_a_class_default_speed_when_the_segment_has_none():
    _, edges = network.split_at_connectors(pd.DataFrame([segment()]))
    assert (edges["speed_ms"] == network.DEFAULT_SPEED_MS["primary"]).all()


# ---- turn_table ---------------------------------------------------------------------------------------------------


def edge(i, s, t, oneway=False):
    return dict(id=i, source=s, target=t, oneway=oneway)


def test_turn_probabilities_sum_to_one_per_from_edge():
    # a T junction at node 2: edge 1 arrives, edges 2 (to 3) and 3 (to 4) leave
    edges = pd.DataFrame([edge(1, 1, 2, True), edge(2, 2, 3, True), edge(3, 2, 4, True)])
    vols = pd.DataFrame({"arc": [2, 3], "vol": [300.0, 100.0]})
    t = network.turn_table(edges, vols)
    row = t[t["from_edge"] == 1].set_index("to_edge")["p"]
    assert row[2] == pytest.approx(0.75) and row[3] == pytest.approx(0.25)
    sums = t.groupby("from_edge")["p"].sum()
    assert np.allclose(sums, 1.0)


def test_turns_are_uniform_where_no_volume():
    edges = pd.DataFrame([edge(1, 1, 2, True), edge(2, 2, 3, True), edge(3, 2, 4, True), edge(4, 2, 5, True)])
    t = network.turn_table(edges, pd.DataFrame({"arc": [], "vol": []}))
    row = t[t["from_edge"] == 1]
    assert np.allclose(row["p"], 1 / 3)


def test_turns_use_signed_arcs_for_two_way_edges_and_skip_the_u_turn():
    # 1 -- 2 -- 3 and 2 -- 4, all two-way. Arriving at 2 along edge 1 (forward, +1): leave by 2 (+2) or 3 (+3), not back (-1).
    edges = pd.DataFrame([edge(1, 1, 2), edge(2, 2, 3), edge(3, 2, 4)])
    t = network.turn_table(edges, pd.DataFrame({"arc": [], "vol": []}))
    row = t[t["from_edge"] == 1]
    assert sorted(row["to_edge"]) == [2, 3]
    # arriving at 2 from 3 (driving edge 2 backwards, arc -2): leave by +3 or -1
    row = t[t["from_edge"] == -2]
    assert sorted(row["to_edge"]) == [-1, 3]
    assert np.allclose(t.groupby("from_edge")["p"].sum(), 1.0)


def test_a_dead_end_turns_back_on_itself():
    edges = pd.DataFrame([edge(1, 1, 2)])
    t = network.turn_table(edges, pd.DataFrame({"arc": [], "vol": []}))
    row = t[t["from_edge"] == 1]
    assert list(row["to_edge"]) == [-1] and row["p"].iloc[0] == pytest.approx(1.0)


def test_a_dead_end_of_a_one_way_edge_has_no_turn():
    edges = pd.DataFrame([edge(1, 1, 2, True)])
    t = network.turn_table(edges, pd.DataFrame({"arc": [], "vol": []}))
    assert t.empty


def test_a_known_volume_beats_an_unknown_one_but_an_unknown_one_keeps_a_chance():
    edges = pd.DataFrame([edge(1, 1, 2, True), edge(2, 2, 3, True), edge(3, 2, 4, True)])
    t = network.turn_table(edges, pd.DataFrame({"arc": [2], "vol": [999.0]}))
    p = t[t["from_edge"] == 1].set_index("to_edge")["p"]
    assert p[2] > p[3] > 0 and p.sum() == pytest.approx(1.0)


# ---- truck_ok -----------------------------------------------------------------------------------------------------


def ok_edges():
    near = LineString([(LON0, LAT0), (LON0 + 0.001, LAT0)])  # about 80 m
    far = LineString([(LON0 + 0.05, LAT0 + 0.05), (LON0 + 0.051, LAT0 + 0.05)])
    return pd.DataFrame({"id": [1, 2], "wkb": [near.wkb, far.wkb]})


EMPTY = pd.DataFrame({"lon": [], "lat": [], "clearance_m": []})


def test_an_edge_under_a_low_bridge_is_not_truck_ok():
    nbi = pd.DataFrame({"lon": [LON0 + 0.0005], "lat": [LAT0], "clearance_m": [3.9]})
    ok = network.truck_ok(ok_edges(), nbi, EMPTY, pd.DataFrame({"edge_id": [], "heavy_ok": []}))
    assert list(ok) == [False, True]


def test_a_bridge_at_or_above_the_minimum_clearance_is_fine():
    nbi = pd.DataFrame({"lon": [LON0 + 0.0005], "lat": [LAT0], "clearance_m": [4.27]})
    ok = network.truck_ok(ok_edges(), nbi, EMPTY, pd.DataFrame({"edge_id": [], "heavy_ok": []}))
    assert list(ok) == [True, True]


def test_a_city_height_limit_blocks_the_edge_it_is_on():
    heights = pd.DataFrame({"lon": [LON0 + 0.0004], "lat": [LAT0], "clearance_m": [3.5]})
    ok = network.truck_ok(ok_edges(), EMPTY, heights, pd.DataFrame({"edge_id": [], "heavy_ok": []}))
    assert list(ok) == [False, True]


def test_a_link_that_does_not_allow_heavy_trucks_blocks_the_edge():
    res = pd.DataFrame({"edge_id": [2], "heavy_ok": [False]})
    ok = network.truck_ok(ok_edges(), EMPTY, EMPTY, res)
    assert list(ok) == [True, False]


def test_a_bridge_deck_is_not_blocked_by_the_clearance_under_it():
    # the road over the bridge is on level 1; only the road under it (level 0) loses its truck access
    e = ok_edges()
    e["level"] = [1, 0]
    nbi = pd.DataFrame({"lon": [LON0 + 0.0005], "lat": [LAT0], "clearance_m": [3.9]})
    ok = network.truck_ok(e, nbi, EMPTY, pd.DataFrame({"edge_id": [], "heavy_ok": []}))
    assert list(ok) == [True, True]


# ---- travel_times -------------------------------------------------------------------------------------------------


def toy_graph():
    #   10 -(60)-> 20 -(30)-> 30
    #    \                    ^
    #     \--(100, 2 km)-----/ 40 is two-way to 30 only
    return pd.DataFrame(
        {
            "id": [1, 2, 3, 4],
            "source": [10, 20, 10, 30],
            "target": [20, 30, 30, 40],
            "tt_ff_s": [60.0, 30.0, 100.0, 15.0],
            "length": [500.0, 300.0, 2000.0, 100.0],
            "oneway": [True, True, True, False],
        }
    )


def test_travel_times_equal_the_hand_answer():
    tt = network.travel_times(toy_graph(), origins=[10, 20], sites=[30, 40])
    got = {(r.origin, r.site): (r.tt_s, r.dist_m) for r in tt.itertuples()}
    assert got[(10, 30)] == (pytest.approx(90.0), pytest.approx(800.0))  # via 20, not the direct 100 s edge
    assert got[(20, 30)] == (pytest.approx(30.0), pytest.approx(300.0))
    assert got[(10, 40)] == (pytest.approx(105.0), pytest.approx(900.0))
    assert got[(20, 40)] == (pytest.approx(45.0), pytest.approx(400.0))


def test_travel_times_honour_one_way_edges_and_use_two_way_ones_both_ways():
    tt = network.travel_times(toy_graph(), origins=[40, 30], sites=[10, 30])
    got = {(r.origin, r.site): r.tt_s for r in tt.itertuples()}
    assert (40, 10) not in got and (30, 10) not in got  # 10 cannot be reached against the one-way edges
    assert got[(40, 30)] == pytest.approx(15.0)  # the two-way edge 30-40, driven backwards
    assert got[(30, 30)] == 0.0


def test_travel_times_drop_pairs_over_the_cap():
    tt = network.travel_times(toy_graph(), origins=[10], sites=[30, 40], cap_s=100.0)
    assert list(tt["site"]) == [30]


def test_travel_times_batches_give_the_same_answer():
    a = network.travel_times(toy_graph(), origins=[10, 20, 30, 40], sites=[10, 20, 30, 40], batch=1)
    b = network.travel_times(toy_graph(), origins=[10, 20, 30, 40], sites=[10, 20, 30, 40], batch=64)
    cols = ["origin", "site"]
    pd.testing.assert_frame_equal(
        a.sort_values(cols).reset_index(drop=True), b.sort_values(cols).reset_index(drop=True)
    )


def test_travel_times_take_the_weight_column_named():
    g = toy_graph()
    g["tt_p1_s"] = [600.0, 30.0, 100.0, 15.0]
    tt = network.travel_times(g, origins=[10], sites=[30], weight="tt_p1_s")
    assert tt["tt_s"].iloc[0] == pytest.approx(100.0)  # the busy first edge makes the direct edge faster


def test_travel_times_with_parallel_edges_take_the_faster_one():
    g = pd.concat(
        [
            toy_graph(),
            pd.DataFrame(
                {"id": [9], "source": [10], "target": [20], "tt_ff_s": [20.0], "length": [150.0], "oneway": [True]}
            ),
        ],
        ignore_index=True,
    )
    tt = network.travel_times(g, origins=[10], sites=[20])
    assert tt["tt_s"].iloc[0] == pytest.approx(20.0) and tt["dist_m"].iloc[0] == pytest.approx(150.0)


# ---- pgr_edges ----------------------------------------------------------------------------------------------------


def test_pgr_edges_sets_reverse_cost_minus_one_on_one_way_edges():
    g = toy_graph()
    g["wkb"] = [LINE.wkb] * 4
    p = network.pgr_edges(g)
    assert list(p.columns) == ["id", "source", "target", "cost", "reverse_cost", "wkb"]
    one = p.set_index("id")
    assert one.loc[1, "reverse_cost"] == -1 and one.loc[2, "reverse_cost"] == -1 and one.loc[3, "reverse_cost"] == -1
    assert one.loc[4, "reverse_cost"] == 15.0 and one.loc[4, "cost"] == 15.0
    assert one.loc[1, "cost"] == 60.0


# ---- stitch -------------------------------------------------------------------------------------------------------


def test_stitch_joins_tier_two_to_the_nearest_tier_one_node_at_each_entry_point():
    tier1 = pd.DataFrame({"id": [1, 2], "lon": [LON0, LON0 + 0.1], "lat": [LAT0, LAT0]})
    links = pd.DataFrame(
        {
            "id": ["a", "b"],
            "wkb": [
                LineString([(LON0 + 0.2, LAT0), (LON0 + 0.3, LAT0)]).wkb,
                LineString([(LON0 + 0.3, LAT0), (LON0 + 0.4, LAT0)]).wkb,
            ],
            "class": ["motorway", "motorway"],
            "direction": ["both", "both"],
            "speed_ms": [30.0, 30.0],
        }
    )
    entry = pd.DataFrame({"name": ["east"], "lon": [LON0 + 0.2], "lat": [LAT0]})
    nodes, edges = network.stitch(tier1, links, entry)
    assert set(edges["tier"]) == {2, 1}  # the two links, and the joining edge
    joins = edges[edges["segment_id"].str.startswith("entry:")].set_index("segment_id")
    entry_node = network.node_id("entry:east")
    assert set(joins["source"]) == {entry_node}
    assert (
        joins.loc["entry:east:t1", "target"] == 2 and joins.loc["entry:east:t1", "tier"] == 1
    )  # the nearer tier-1 node
    # the link nodes are shared: link a ends where link b starts, and the entry point joins the start of link a
    a = edges.set_index("segment_id").loc["a"]
    b = edges.set_index("segment_id").loc["b"]
    assert a["target"] == b["source"] and joins.loc["entry:east:t2", "target"] == a["source"]
    assert nodes.set_index("id").loc[entry_node, "entry_name"] == "east"


def _toy_tier_two():
    return pd.DataFrame(
        {
            "id": ["a", "b"],
            "wkb": [
                LineString([(LON0 + 0.2, LAT0), (LON0 + 0.3, LAT0)]).wkb,
                LineString([(LON0 + 0.3, LAT0), (LON0 + 0.4, LAT0)]).wkb,
            ],
            "class": ["motorway", "motorway"],
            "direction": ["both", "both"],
            "speed_ms": [30.0, 30.0],
        }
    )


def test_stitch_keeps_only_the_entry_joins_that_are_short_and_the_nearest_one_always():
    tier1 = pd.DataFrame({"id": [1], "lon": [LON0 - 1.0], "lat": [LAT0]})  # about 83 km from the entry point
    entry = pd.DataFrame({"name": ["east"], "lon": [LON0 + 0.2], "lat": [LAT0]})
    _, edges = network.stitch(tier1, _toy_tier_two(), entry, max_join_km=25.0)
    assert sorted(edges.loc[edges["segment_id"].str.startswith("entry:"), "segment_id"]) == ["entry:east:t2"]
    far = pd.DataFrame(
        {"name": ["far"], "lon": [LON0 + 5.0], "lat": [LAT0]}
    )  # nothing within 25 km: the nearest tier is kept
    _, edges = network.stitch(tier1, _toy_tier_two(), far, max_join_km=25.0)
    assert list(edges.loc[edges["segment_id"].str.startswith("entry:"), "segment_id"]) == ["entry:far:t2"]


def test_stitch_joins_a_dangling_tier_two_end_to_a_close_tier_one_node_but_not_a_shared_node():
    tier1 = pd.DataFrame({"id": [1], "lon": [LON0 + 0.1], "lat": [LAT0]})  # 8 km from the west end of link a
    entry = pd.DataFrame({"name": ["east"], "lon": [LON0 + 0.4], "lat": [LAT0]})
    nodes, edges = network.stitch(tier1, _toy_tier_two(), entry, boundary_km=10.0)
    joins = edges[edges["segment_id"].str.startswith("join:")]
    assert len(joins) == 1 and not joins["oneway"].iloc[0] and joins["tier"].iloc[0] == 1
    a = edges.set_index("segment_id").loc["a"]
    assert {joins["source"].iloc[0], joins["target"].iloc[0]} == {
        a["source"],
        1,
    }  # the west end of a, and the tier-one node
    _, edges = network.stitch(tier1, _toy_tier_two(), entry, boundary_km=5.0)
    assert not edges["segment_id"].str.startswith("join:").any()


def test_stitch_with_tier_one_edges_joins_an_entry_point_to_the_part_a_vehicle_can_also_leave():
    tier1 = pd.DataFrame({"id": [1, 2], "lon": [LON0 + 0.17, LON0 + 0.1], "lat": [LAT0, LAT0]})
    tier1_edges = pd.DataFrame({"source": [1], "target": [2], "oneway": [False]})
    links = _toy_tier_two()
    links = pd.concat(
        [
            links,
            pd.DataFrame(  # a one-way spur: a vehicle can drive to its end and not away from it
                {
                    "id": ["c"],
                    "wkb": [LineString([(LON0 + 0.2, LAT0 + 0.005), (LON0 + 0.25, LAT0 + 0.005)]).wkb],
                    "class": ["motorway"],
                    "direction": ["forward"],
                    "speed_ms": [30.0],
                }
            ),
        ],
        ignore_index=True,
    )
    entry = pd.DataFrame({"name": ["north"], "lon": [LON0 + 0.25], "lat": [LAT0 + 0.01]})
    _, plain = network.stitch(tier1, links, entry, boundary_km=5.0)
    _, edges = network.stitch(tier1, links, entry, boundary_km=5.0, tier1_edges=tier1_edges)
    spur_end = plain.set_index("segment_id").loc["c", "target"]
    assert plain.set_index("segment_id").loc["entry:north:t2", "target"] == spur_end
    assert edges.set_index("segment_id").loc["entry:north:t2", "target"] != spur_end


# ---- the small helpers ---------------------------------------------------------------------------------------------


def test_speed_from_limits_reads_mph_and_kmh():
    assert network.speed_ms([{"max_speed": {"value": 30, "unit": "mph"}}], "primary") == pytest.approx(30 * 0.44704)
    assert network.speed_ms([{"max_speed": {"value": 50, "unit": "km/h"}}], "primary") == pytest.approx(50 / 3.6)
    assert network.speed_ms(None, "motorway") == network.DEFAULT_SPEED_MS["motorway"]
    assert network.speed_ms([], "residential") == network.DEFAULT_SPEED_MS["residential"]


def test_speed_from_limits_ignores_a_limit_that_applies_only_to_one_vehicle_type_or_time():
    lim = [
        {"max_speed": {"value": 10, "unit": "mph"}, "when": {"mode": ["foot"]}},
        {"max_speed": {"value": 40, "unit": "mph"}},
    ]
    assert network.speed_ms(lim, "secondary") == pytest.approx(40 * 0.44704)


def test_link_volumes_go_to_the_edges_beside_a_link_in_its_direction():
    import geopandas as gpd

    # an eastbound CMAP link on the toy road and one westbound; the edge is digitised eastbound
    line = LineString([(LON0, LAT0), (LON0 + 0.004, LAT0)])
    edges = pd.DataFrame({"id": [7], "wkb": [line.wkb], "class": ["primary"], "oneway": [False]})
    links = gpd.GeoDataFrame(
        {"vol": [1000.0, 400.0]},
        geometry=[
            LineString([(LON0, LAT0 + 0.00005), (LON0 + 0.004, LAT0 + 0.00005)]),
            LineString([(LON0 + 0.004, LAT0 - 0.00005), (LON0, LAT0 - 0.00005)]),
        ],
        crs=4326,
    )
    got = network.match_link_volumes(edges, links, "vol", max_m=25.0)
    row = got.set_index("arc")["vol"]
    assert row[7] == pytest.approx(1000.0) and row[-7] == pytest.approx(400.0)


def test_a_link_across_the_edge_is_not_matched():
    import geopandas as gpd

    line = LineString([(LON0, LAT0), (LON0 + 0.004, LAT0)])
    edges = pd.DataFrame({"id": [7], "wkb": [line.wkb], "class": ["primary"], "oneway": [False]})
    cross = gpd.GeoDataFrame(
        {"vol": [1000.0]},
        geometry=[LineString([(LON0 + 0.002, LAT0 - 0.0005), (LON0 + 0.002, LAT0 + 0.0005)])],
        crs=4326,
    )
    assert network.match_link_volumes(edges, cross, "vol", max_m=25.0).empty


def test_tiles_split_a_box_until_each_part_holds_few_enough_features():
    # features sit on the diagonal at (0.13, 0.13), (0.23, 0.23), ...; a box holds the ones inside it
    xs = [0.03 + i / 10 for i in range(1, 10)]

    def count(bb):
        return sum(1 for x in xs if bb[0] <= x <= bb[2] and bb[1] <= x <= bb[3])

    tiles = network.tiles_under((0.0, 0.0, 1.0, 1.0), count, limit=3)
    assert all(count(t) <= 3 for t in tiles)
    assert len(tiles) >= 3
    assert sum(count(t) for t in tiles) == 9  # every feature is in a tile
    # the tiles cover the box: their areas add up to 1
    assert sum((t[2] - t[0]) * (t[3] - t[1]) for t in tiles) == pytest.approx(1.0)


def test_tiles_keep_a_box_that_is_small_enough_and_stop_at_the_smallest_size():
    assert network.tiles_under((0.0, 0.0, 1.0, 1.0), lambda bb: 1, limit=5) == [(0.0, 0.0, 1.0, 1.0)]
    tiles = network.tiles_under((0.0, 0.0, 1.0, 1.0), lambda bb: 10**6, limit=5, min_deg=0.25)
    assert len(tiles) == 16  # never smaller than 0.25 degrees: a box that dense is returned as it is


def test_route_gives_the_signed_edges_of_the_fastest_path():
    tt, arcs = network.route(toy_graph(), origin=10, site=40)
    assert tt == pytest.approx(105.0) and arcs == [1, 2, 4]
    tt, arcs = network.route(toy_graph(), origin=40, site=30)
    assert tt == pytest.approx(15.0) and arcs == [-4]  # the two-way edge, driven from its target to its source


def test_route_is_empty_when_the_site_cannot_be_reached():
    tt, arcs = network.route(toy_graph(), origin=30, site=10)
    assert tt is None and arcs == []


# ---- segments, FAF5 links, snapping ------------------------------------------------------------------------------------


def overture_row(**kw):
    row = dict(
        id="x1",
        geometry=LINE.wkb,
        connectors=[{"connector_id": "a", "at": 0.0}, {"connector_id": "b", "at": 1.0}],
        subtype="road",
        names={"primary": "Test Street"},
        routes=[{"network": "US:I", "ref": "90"}],
        level_rules=None,
        speed_limits=[{"max_speed": {"value": 35, "unit": "mph"}, "when": None, "between": None}],
        access_restrictions=[
            {
                "access_type": "denied",
                "when": {
                    "heading": "backward",
                    "mode": None,
                    "vehicle": None,
                    "during": None,
                    "using": None,
                    "recognized": None,
                },
                "between": None,
            },
            {
                "access_type": "denied",
                "when": {
                    "heading": None,
                    "mode": ["hgv"],
                    "vehicle": None,
                    "during": None,
                    "using": None,
                    "recognized": None,
                },
                "between": None,
            },
        ],
    )
    row["class"] = "primary"
    row.update(kw)
    return row


def test_segments_frame_reads_the_overture_columns():
    out = network.segments_frame(pd.DataFrame([overture_row()]))
    r = out.iloc[0]
    assert r["id"] == "x1" and r["class"] == "primary" and r["name"] == "Test Street" and r["ref"] == "90"
    assert r["direction"] == "forward" and bool(r["hgv_denied"]) and r["level"] == 0
    assert r["speed_ms"] == pytest.approx(35 * 0.44704)
    assert r["wkb"] == LINE.wkb


def test_segments_frame_level_comes_from_a_whole_segment_level_rule_and_names_may_be_missing():
    out = network.segments_frame(
        pd.DataFrame(
            [
                overture_row(
                    level_rules=[{"value": 1, "between": None}], names=None, routes=None, access_restrictions=None
                )
            ]
        )
    )
    r = out.iloc[0]
    assert (
        r["level"] == 1 and r["name"] is None and r["ref"] is None and r["direction"] == "both" and not r["hgv_denied"]
    )


def test_faf5_links_map_class_direction_and_speed():
    g = pd.DataFrame(
        {
            "ID": [1, 2, 3],
            "F_Class": [1, 2, 2],
            "DIR": [1, 0, -1],
            "AB_FinalSpeed": [65.0, 45.0, np.nan],
            "BA_FinalSpeed": [60.0, 40.0, 50.0],
            "Road_Name": ["I 80", None, None],
            "Sign_Rte": ["I 80", None, None],
            "wkb": [LINE.wkb] * 3,
        }
    )
    out = network.faf5_links(g)
    assert list(out["id"]) == ["1", "2", "3"]
    assert list(out["class"]) == ["motorway", "trunk", "trunk"]
    assert list(out["direction"]) == ["forward", "both", "backward"]
    assert out["speed_ms"].tolist() == pytest.approx([65 * 0.44704, 42.5 * 0.44704, 50 * 0.44704])


def test_snap_finds_the_nearest_node_within_the_distance():
    nodes = pd.DataFrame({"id": [1, 2], "lon": [LON0, LON0 + 0.1], "lat": [LAT0, LAT0]})
    pts = pd.DataFrame({"lon": [LON0 + 0.0001, LON0 + 0.0999, LON0 + 0.5], "lat": [LAT0, LAT0, LAT0]})
    got = network.snap(pts["lon"], pts["lat"], nodes, max_m=1000.0)
    assert got[0] == 1 and got[1] == 2 and got[2] == -1  # the third point has no node within 1 km


def test_the_largest_component_leaves_out_islands_and_dead_one_way_pockets():
    e = pd.DataFrame(
        {
            "source": [1, 2, 3, 10, 20, 7],
            "target": [2, 3, 1, 20, 10, 8],
            "oneway": [True, True, True, False, False, True],  # 1-2-3 is a loop, 10-20 an island, 7 to 8 a dead end
        }
    )
    assert sorted(network.largest_component(e)) == [1, 2, 3]


def test_travel_times_with_groups_keep_the_k_fastest_per_group_and_name_the_group():
    g = toy_graph()
    tt = network.travel_times(g, origins=[10], sites=[20, 30, 40, 40], site_groups=["a", "a", "a", "b"], k=1)
    got = {(r.site, r.group): r.tt_s for r in tt.itertuples()}
    assert got == {(20, "a"): pytest.approx(60.0), (40, "b"): pytest.approx(105.0)}
