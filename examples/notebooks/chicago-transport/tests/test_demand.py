"""Demand segments: the ten streams, their shares as given, the period split and the cordon flows."""
import numpy as np
import pandas as pd
import pytest

from chicago import demand

TOD_UNIFORM = [0.125] * 8
TOD = {c: TOD_UNIFORM for c in demand.TRUCK_CLASSES}
TOD.update({"Truck point-of-entry": [0.25, 0.25, 0.25, 0.25, 0, 0, 0, 0], "Auto point-of-entry": TOD_UNIFORM, "Airport auto point-of-entry": TOD_UNIFORM})


def _inputs():
    cmap_trips = dict(
        local=pd.DataFrame(
            dict(o_cell=[1, 1, 2], cls=["Light truck", "Heavy truck", "Light truck"], trips=[80.0, 20.0, 40.0])
        ),
        t3=pd.DataFrame(dict(o_cell=[900, 900], d_cell=[1, 2], trips=[10.0, 30.0])),
        t4=pd.DataFrame(dict(o_cell=[900], d_cell=[901], trips=[8.0])),
        visitors=pd.DataFrame(dict(o_cell=[3, 4], trips=[100.0, 60.0])),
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
    ridehail = pd.DataFrame(dict(o_cell=[1, 1, 2], hour=[8, 9, 3], trips_per_day=[1000.0, 500.0, 40.0]))
    return cmap_trips, faf, lodes, acs, ridehail


def _seg(shares=None):
    return demand.segments(*_inputs(), shares=shares)


def test_all_ten_segments_and_the_columns():
    out = _seg()
    assert list(out.columns) == demand.COLUMNS
    assert set(out["segment"]) == set(demand.SEGMENTS) and len(demand.SEGMENTS) == 10
    assert set(out["tod"]) <= set(demand.TODS) | {demand.DAILY}
    assert (out["trips"] > 0).all()
    assert str(out["origin_h3_r9"].dtype) == "Int64" and str(out["dest_h3_r9"].dtype) == "Int64"


def test_segment_shares_are_kept_as_given():
    sh = dict(demand.DEFAULT_SHARES, t1_of_local=0.3, ev_fleet=0.10, home_charger_sf=0.9, home_charger_mf=0.1)
    out = _seg(sh)
    tot = out.groupby("segment")["trips"].sum()
    # local trucks: 140 trips in all, split t1_of_local : 1 - t1_of_local
    assert tot["T1"] + tot["T2"] == pytest.approx(140.0)
    assert tot["T1"] / (tot["T1"] + tot["T2"]) == pytest.approx(0.3)
    # residents: vehicles * ev_fleet * trips_per_vehicle; cell 1 is all single-family (0.9), cell 2 all multifamily (0.1)
    ev = (1000 + 500) * 0.10 * sh["trips_per_vehicle"]
    assert tot["E1"] + tot["E2"] == pytest.approx(ev)
    assert tot["E1"] == pytest.approx(1000 * 0.1 * 3.5 * 0.9 + 500 * 0.1 * 3.5 * 0.1)
    # the electric share scales E1, E2, E4, E5 and E6 and no truck segment
    base = _seg(dict(sh, ev_fleet=0.05)).groupby("segment")["trips"].sum()
    for s in ("E1", "E2", "E4", "E5", "E6"):
        assert tot[s] == pytest.approx(2 * base[s])
    for s in ("T1", "T2", "T3", "T4", "E3"):
        assert tot[s] == pytest.approx(base[s])


def test_trucks_follow_the_cmap_period_factors_and_origins():
    out = _seg()
    t3 = out[out["segment"] == "T3"]
    assert set(t3["tod"]) == {"TOD1", "TOD2", "TOD3", "TOD4"}  # the point-of-entry factors are zero after TOD4
    assert t3["trips"].sum() == pytest.approx(40.0)
    assert set(t3["origin_h3_r9"]) == {900} and set(t3["dest_h3_r9"]) == {1, 2}
    t1 = out[out["segment"] == "T1"]
    assert t1["dest_h3_r9"].isna().all() and t1["dest_site_id"].isna().all()
    assert t1.groupby("origin_h3_r9")["trips"].sum().to_dict() == pytest.approx({1: 100 * 0.6, 2: 40 * 0.6})


def test_ride_hail_is_binned_to_the_cmap_periods_by_pickup_hour():
    out = _seg()
    e3 = out[out["segment"] == "E3"].set_index(["origin_h3_r9", "tod"])["trips"]
    assert e3[(1, "TOD3")] == pytest.approx(1000 * 0.05)  # 8 am is TOD3 (7-9)
    assert e3[(1, "TOD4")] == pytest.approx(500 * 0.05)  # 9 am is TOD4
    assert e3[(2, "TOD1")] == pytest.approx(40 * 0.05)  # 3 am is TOD1


def test_commuters_and_visitors_and_through_evs():
    out = _seg()
    e4 = out[out["segment"] == "E4"]
    assert set(e4["tod"]) == {demand.DAILY} and e4["trips"].sum() == pytest.approx(150 * 0.05)
    assert set(e4["dest_h3_r9"]) == {1, 2}
    e6 = out[out["segment"] == "E6"]
    assert e6["trips"].sum() == pytest.approx(200 * 0.05) and set(e6["dest_h3_r9"]) == {901}
    e5 = out[out["segment"] == "E5"]
    assert e5["dest_h3_r9"].isna().all() and e5["trips"].sum() == pytest.approx(160 * 0.05)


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
    assert sorted(zip(inbound["o_zone"], inbound["d_zone"], inbound["trips"])) == [(900, 1, 3.0), (900, 2, 4.0), (901, 1, 1.0)]
    assert sorted(zip(through["o_zone"], through["d_zone"], through["trips"])) == [(900, 901, 6.0), (901, 900, 2.0)]


def test_origin_totals_sum_over_the_listed_destinations_only():
    mat = pd.DataFrame(np.array([[1.0, 2.0, 4.0], [0.0, 3.0, 8.0], [5.0, 5.0, 5.0]]), index=[1, 2, 900], columns=[1, 2, 900])
    got = demand.origin_totals(mat, [1, 2])
    assert got.to_dict() == {1: 3.0, 2: 3.0}
