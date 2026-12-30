"""Demand segments: the ten streams, their shares as given, the period split and the cordon flows."""

import numpy as np
import pandas as pd
import pytest

from chicago import demand

TOD_UNIFORM = [0.125] * 8
TOD = {c: TOD_UNIFORM for c in ("B-plate truck", "Light truck", "Medium truck", "Heavy truck")}
TOD.update(
    {
        "Truck point-of-entry": [0.25, 0.25, 0.25, 0.25, 0, 0, 0, 0],
        "Auto point-of-entry": TOD_UNIFORM,
        "Airport auto point-of-entry": TOD_UNIFORM,
    }
)


def _od(rows, o, d):
    return demand.OD(np.array(rows, dtype=float), np.array(o), np.array(d))


def _inputs(local_scale=1.0):
    # cell 1 and 2 send medium and heavy trucks to cells 10, 11, 12; the totals are large, so the draws sit near their means
    heavy = _od([[0, 6000, 2000], [1000, 1000, 0]], [1, 2], [10, 11, 12])
    medium = _od([[4000, 0, 4000], [0, 0, 2000]], [1, 2], [10, 11, 12])
    cmap_trips = dict(
        local={"Medium truck": medium, "Heavy truck": heavy},
        t3=pd.DataFrame(dict(o_cell=[900, 900], d_cell=[1, 2], trips=[10.0, 30.0])),
        t4=pd.DataFrame(dict(o_cell=[900], d_cell=[901], trips=[8.0])),
        visitors=_od([[0, 30000], [20000, 0]], [3, 4], [1, 2]),
        e6=pd.DataFrame(dict(o_cell=[900], d_cell=[901], trips=[200.0])),
        tod=TOD,
    )
    faf = pd.DataFrame(
        dict(
            dms_orig=[171, 11, 171, 11],
            dms_dest=[11, 171, 171, 12],
            dms_mode=[1, 1, 1, 1],
            tons_2024=[1000.0, 2000.0, 5000.0, 7.0],
        )
    )
    lodes = pd.DataFrame(dict(home_cell=[50, 51], work_cell=[1, 2], jobs=[120.0, 30.0]))
    acs = pd.DataFrame(dict(cell=[1, 2], vehicles=[1000.0, 500.0], sf_share=[1.0, 0.0]))
    ridehail = pd.DataFrame(dict(o_cell=[1, 1, 2], hour=[8, 9, 3], trips_per_day=[100000.0, 50000.0, 40000.0]))
    ridehail_od = pd.DataFrame(dict(o_cell=[1, 1], d_cell=[7, 8], trips=[3.0, 1.0]))  # cell 2 has no destination data
    return cmap_trips, faf, lodes, acs, ridehail, ridehail_od


# where the residents of cells 1 and 2 go: the destination mix of the home-based trips of their zone
RESIDENT_DESTS = {1: (np.array([20, 21]), np.array([0.75, 0.25])), 2: (np.array([22]), np.array([1.0]))}


def _seg(shares=None, seed=0, resident_dests=RESIDENT_DESTS):
    cmap_trips, faf, lodes, acs, ridehail, ridehail_od = _inputs()
    return demand.segments(
        cmap_trips,
        faf,
        lodes,
        acs,
        ridehail,
        shares=shares,
        ridehail_od=ridehail_od,
        resident_dests=resident_dests,
        seed=seed,
    )


def test_all_ten_segments_and_the_columns():
    out = _seg()
    assert list(out.columns) == demand.COLUMNS
    assert set(out["segment"]) == set(demand.SEGMENTS) and len(demand.SEGMENTS) == 10
    assert set(out["tod"]) <= set(demand.TODS) | {demand.DAILY}
    assert (out["trips"] > 0).all()
    assert str(out["origin_h3_r9"].dtype) == "Int64" and str(out["dest_h3_r9"].dtype) == "Int64"


def test_only_medium_and_heavy_trucks_are_truck_agents():
    assert demand.TRUCK_CLASSES == ("Medium truck", "Heavy truck")
    assert demand.EXCLUDED_CLASSES == ("B-plate truck", "Light truck")


def test_segment_shares_are_kept_as_given_within_the_sampling_noise():
    sh = dict(demand.DEFAULT_SHARES, t1_of_local=0.3, ev_fleet=0.10, home_charger_sf=0.9, home_charger_mf=0.1)
    out = _seg(sh)
    tot = out.groupby("segment")["trips"].sum()
    # local trucks: 20,000 medium and heavy trips in all, split t1_of_local : 1 - t1_of_local
    assert tot["T1"] + tot["T2"] == pytest.approx(20000.0, rel=0.02)
    assert tot["T1"] / (tot["T1"] + tot["T2"]) == pytest.approx(0.3, abs=0.02)
    # residents: vehicles * ev_fleet * trips_per_vehicle in whole trips; cell 1 is single-family, cell 2 multifamily
    ev = (1000 + 500) * 0.10 * sh["trips_per_vehicle"]
    assert tot["E1"] + tot["E2"] == pytest.approx(ev, abs=2)
    assert tot["E1"] == pytest.approx(1000 * 0.1 * 3.5 * 0.9 + 500 * 0.1 * 3.5 * 0.1, abs=2)
    # the electric share scales E1, E2, E4, E5 and E6 and no truck segment
    base = _seg(dict(sh, ev_fleet=0.05)).groupby("segment")["trips"].sum()
    for s in ("E4", "E6"):
        assert tot[s] == pytest.approx(2 * base[s])
    for s in ("E1", "E2"):
        assert tot[s] == pytest.approx(2 * base[s], rel=0.05)
    assert tot["E5"] == pytest.approx(2 * base["E5"], rel=0.05)
    for s in ("T3", "T4", "E3"):
        assert tot[s] == pytest.approx(base[s], rel=0.05)


def test_local_trucks_keep_their_destination_and_follow_the_period_factors():
    out = _seg()
    t1 = out[out["segment"] == "T1"]
    assert t1["dest_h3_r9"].notna().all() and set(t1["dest_h3_r9"]) <= {10, 11, 12} and t1["dest_site_id"].isna().all()
    assert set(t1["origin_h3_r9"]) == {1, 2}
    # origin 1 sends 8000 medium + 8000 heavy trips: its T1 volume is 60% of 16000, spread evenly over the eight periods
    by_o = t1.groupby("origin_h3_r9")["trips"].sum()
    assert by_o[1] == pytest.approx(0.6 * 16000, rel=0.03)
    assert by_o[2] == pytest.approx(0.6 * 4000, rel=0.05)
    per_tod = t1[t1["origin_h3_r9"] == 1].groupby("tod")["trips"].sum()
    assert len(per_tod) == 8 and per_tod.max() / per_tod.min() < 1.2


def test_the_destination_of_a_draw_follows_the_matrix_row():
    od = _od([[0, 8000, 2000]], [1], [10, 11, 12])
    rng = np.random.default_rng(1)
    out = demand.sample_od(od, TOD_UNIFORM, 1.0, rng)
    share = out.groupby("d_cell")["trips"].sum() / out["trips"].sum()
    assert out["trips"].sum() == pytest.approx(10000, rel=0.01)
    assert (
        share[11] == pytest.approx(0.8, abs=0.02)
        and share[12] == pytest.approx(0.2, abs=0.02)
        and 10 not in share.index
    )


def test_sampling_is_reproducible_and_keeps_an_expected_total_for_small_volumes():
    od = _od([[0.3, 0.2]] * 400, list(range(400)), [10, 11])
    a = demand.sample_od(od, [1.0] + [0.0] * 7, 1.0, np.random.default_rng(5))
    b = demand.sample_od(od, [1.0] + [0.0] * 7, 1.0, np.random.default_rng(5))
    pd.testing.assert_frame_equal(a, b)
    assert a["trips"].sum() == pytest.approx(
        0.5 * 400, rel=0.15
    )  # a volume below one trip is drawn as 0 or 1 with that chance


def test_ride_hail_keeps_the_dropoff_where_the_data_has_one_and_is_binned_by_pickup_hour():
    out = _seg()
    e3 = out[out["segment"] == "E3"]
    c1 = e3[e3["origin_h3_r9"] == 1]
    assert set(c1["dest_h3_r9"]) <= {7, 8} and c1["dest_h3_r9"].notna().all()
    t = c1.groupby("tod")["trips"].sum()
    assert t["TOD3"] == pytest.approx(100000 * 0.05, rel=0.03)  # 8 am is TOD3 (7-9)
    assert t["TOD4"] == pytest.approx(50000 * 0.05, rel=0.03)  # 9 am is TOD4
    assert c1[c1["dest_h3_r9"] == 7]["trips"].sum() / c1["trips"].sum() == pytest.approx(0.75, abs=0.03)
    c2 = e3[e3["origin_h3_r9"] == 2]  # no dropoff data: an origin-only row, exact
    assert c2["dest_h3_r9"].isna().all() and c2["trips"].sum() == pytest.approx(40000 * 0.05)


def test_trucks_at_points_of_entry_follow_the_period_factors_and_keep_both_ends():
    out = _seg()
    t3 = out[out["segment"] == "T3"]
    assert set(t3["tod"]) == {"TOD1", "TOD2", "TOD3", "TOD4"}  # the point-of-entry factors are zero after TOD4
    assert t3["trips"].sum() == pytest.approx(40.0)
    assert set(t3["origin_h3_r9"]) == {900} and set(t3["dest_h3_r9"]) == {1, 2}


def test_commuters_visitors_and_through_evs():
    out = _seg()
    e4 = out[out["segment"] == "E4"]
    assert set(e4["tod"]) == {demand.DAILY} and e4["trips"].sum() == pytest.approx(150 * 0.05)
    assert set(e4["dest_h3_r9"]) == {1, 2}
    e6 = out[out["segment"] == "E6"]
    assert e6["trips"].sum() == pytest.approx(200 * 0.05) and set(e6["dest_h3_r9"]) == {901}
    e5 = out[out["segment"] == "E5"]
    assert e5["trips"].sum() == pytest.approx(50000 * 0.05, rel=0.03)
    assert e5["dest_h3_r9"].notna().all() and set(e5["dest_h3_r9"]) == {1, 2}
    # the visitors of cell 3 go to cell 2, those of cell 4 to cell 1
    assert set(e5[e5["origin_h3_r9"] == 3]["dest_h3_r9"]) == {2} and set(e5[e5["origin_h3_r9"] == 4]["dest_h3_r9"]) == {
        1
    }


def test_residents_go_where_the_home_based_trips_of_their_zone_go():
    out = _seg(dict(demand.DEFAULT_SHARES, ev_fleet=0.5))  # many trips, so the draws sit near the mix
    for s in ("E1", "E2"):
        r = out[out["segment"] == s]
        assert r["dest_h3_r9"].notna().all() and set(r["tod"]) == {demand.DAILY}
    e1 = out[(out["segment"] == "E1") & (out["origin_h3_r9"] == 1)].groupby("dest_h3_r9")["trips"].sum()
    assert set(e1.index) == {20, 21} and e1[20] / e1.sum() == pytest.approx(0.75, abs=0.05)
    assert set(out[(out["segment"].isin(["E1", "E2"])) & (out["origin_h3_r9"] == 2)]["dest_h3_r9"]) == {22}


def test_a_resident_cell_with_no_zone_row_keeps_an_exact_origin_only_row():
    out = _seg(resident_dests={1: RESIDENT_DESTS[1]})
    r = out[(out["segment"].isin(["E1", "E2"])) & (out["origin_h3_r9"] == 2)]
    assert r["dest_h3_r9"].isna().all() and r["trips"].sum() == pytest.approx(500 * 0.05 * 3.5)


def test_the_faf_check_is_attached_and_counts_chicago_zone_trucks():
    out = _seg()
    faf = out.attrs["faf"].set_index("direction")
    assert faf.loc["inbound", "tons_thousand"] == pytest.approx(2000.0)
    assert faf.loc["outbound", "tons_thousand"] == pytest.approx(1000.0)
    assert faf.loc["within", "tons_thousand"] == pytest.approx(5000.0)
    assert faf.loc["inbound", "trucks_per_day"] == pytest.approx(2000 * 1000 / 16 / 365)


def test_tod_of_hour_covers_the_clock():
    got = [demand.tod_of_hour(h) for h in range(24)]
    assert got[:6] == ["TOD1"] * 6 and got[6] == "TOD2" and got[7:9] == ["TOD3"] * 2 and got[9] == "TOD4"
    assert got[10:14] == ["TOD5"] * 4 and got[14:16] == ["TOD6"] * 2 and got[16:18] == ["TOD7"] * 2
    assert got[18:20] == ["TOD8"] * 2 and got[20:] == ["TOD1"] * 4
    assert set(got) == set(demand.TODS)


def test_cordon_flows_split_inbound_from_through():
    zones = [1, 2, 900, 901]
    mat = pd.DataFrame(
        np.array([[0, 0, 5, 0], [0, 0, 0, 7], [3.0, 4.0, 0, 6.0], [1.0, 0, 2.0, 0]]), index=zones, columns=zones
    )
    inbound, through = demand.cordon_flows(mat, [900, 901])
    assert sorted(zip(inbound["o_zone"], inbound["d_zone"], inbound["trips"])) == [
        (900, 1, 3.0),
        (900, 2, 4.0),
        (901, 1, 1.0),
    ]
    assert sorted(zip(through["o_zone"], through["d_zone"], through["trips"])) == [(900, 901, 6.0), (901, 900, 2.0)]


def test_origin_totals_sum_over_the_listed_destinations_only():
    mat = pd.DataFrame(
        np.array([[1.0, 2.0, 4.0], [0.0, 3.0, 8.0], [5.0, 5.0, 5.0]]), index=[1, 2, 900], columns=[1, 2, 900]
    )
    got = demand.origin_totals(mat, [1, 2])
    assert got.to_dict() == {1: 3.0, 2: 3.0}
