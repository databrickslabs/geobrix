"""The two inventories of the arms: the resolved sites and the records of a single source (synthetic data)."""
import numpy as np
import pandas as pd
import pytest

from chicago.sim import inventory as inv


def _stated(n=60, m2=300.0, seed=1):
    rng = np.random.default_rng(seed)
    count = rng.integers(8, 80, n)
    area = count * m2 * np.exp(rng.normal(0, 0.15, n))
    return pd.DataFrame({"site_id": np.arange(n), "count": count, "lot_area_m2": area})


def test_the_footprint_fit_is_the_median_area_per_stated_stall_and_reports_its_own_error():
    fit = inv.calibrate_footprint(_stated())
    assert fit["m2_per_stall"] == pytest.approx(300.0, rel=0.1)
    assert fit["n"] == 60 and fit["q25"] < fit["m2_per_stall"] < fit["q75"]
    assert 0 <= fit["loo_median_abs_pct"] < 0.3 and fit["within_2x"] > 0.9
    assert fit["cap_max"] >= 60


def test_footprint_capacity_divides_by_the_fitted_area_and_is_capped_at_the_largest_stated_count():
    fit = {"m2_per_stall": 300.0, "cap_max": 120}
    got = inv.footprint_capacity(np.array([600.0, 29999.0, 1e7, 10.0]), fit)
    assert got.tolist() == [2, 99, 120, 1]


def test_truck_capacity_prefers_a_stated_count_then_the_footprint_then_the_class_prior():
    sites = pd.DataFrame({"site_id": [1, 2, 3, 4], "site_class": ["public_parking"] * 3 + ["truck_stop"], "lot_area_m2": [9000.0, 9000.0, np.nan, np.nan]})
    stated = pd.DataFrame({"site_id": [1, 1], "value": [40, 22], "source": ["osm:capacity", "tpims:capacity"]})
    out = inv.truck_capacity(sites, stated, {"m2_per_stall": 300.0, "cap_max": 100}, {"public_parking": 25, "truck_stop": 12})
    out = out.set_index("site_id")
    assert out.loc[1, "capacity"] == 22 and out.loc[1, "basis"] == "stated:tpims:capacity"   # the better source wins
    assert out.loc[2, "capacity"] == 30 and out.loc[2, "basis"] == "footprint"
    assert out.loc[3, "capacity"] == 25 and out.loc[3, "basis"] == "class_prior"
    assert out.loc[4, "capacity"] == 12 and out.loc[4, "basis"] == "class_prior"


def test_sites_that_share_a_lot_polygon_become_one_site_and_the_others_alias_to_it():
    s = pd.DataFrame({
        "site_id": [10, 11, 12, 20], "site_class": ["public_parking"] * 3 + ["ev_dc"], "lot_key": ["a", "a", "b", "a"],
        "capacity": [30, 50, 20, 4], "basis": ["footprint", "stated:ntad:number_of_spots", "footprint", "afdc"],
    })
    kept, alias = inv.dedupe_lots(s)
    assert sorted(kept["site_id"]) == [11, 12, 20]            # 11 holds a stated count; 20 is another class on the same polygon
    assert alias.set_index("site_id")["keep_id"].to_dict() == {10: 11}
    assert kept.set_index("site_id").loc[11, "capacity"] == 50   # a truck lot counts once: the stated count, not the sum


def test_charging_sites_afdc_lists_on_one_lot_pool_their_ports_and_another_sources_listing_adds_none():
    s = pd.DataFrame({"site_id": [1, 2, 3], "site_class": ["ev_l2"] * 3, "lot_key": ["x", "x", "x"], "capacity": [3, 4, 6], "basis": ["afdc", "afdc", "osm:capacity"]})
    kept, alias = inv.dedupe_lots(s)
    assert len(kept) == 1 and kept["capacity"].iloc[0] == 7 and len(alias) == 2      # the OSM count is the same chargers described again
    s = pd.DataFrame({"site_id": [1, 2], "site_class": ["ev_l2"] * 2, "lot_key": ["x", "x"], "capacity": [3, 6], "basis": ["osm:capacity", "class_prior"]})
    kept, _ = inv.dedupe_lots(s)
    assert kept["capacity"].iloc[0] == 3


def test_a_site_without_a_lot_polygon_is_never_merged():
    s = pd.DataFrame({"site_id": [1, 2], "site_class": ["ev_l2"] * 2, "lot_key": [None, None], "capacity": [3, 4], "basis": ["stated"] * 2})
    kept, alias = inv.dedupe_lots(s)
    assert len(kept) == 2 and alias.empty


def test_ev_ports_of_a_charger_that_afdc_does_not_list_come_from_osm_else_the_class_prior():
    sites = pd.DataFrame({"site_id": [1, 2, 3], "site_class": ["ev_dc", "ev_l2", "ev_l2"]})
    afdc = pd.DataFrame({"site_id": [1], "ports": [8]})
    osm = pd.DataFrame({"site_id": [2], "ports": [6]})
    out = inv.ev_ports(sites, afdc, osm, {"ev_dc": 4, "ev_l2": 2}).set_index("site_id")
    assert out["capacity"].tolist() == [8, 6, 2]
    assert out["basis"].tolist() == ["afdc", "osm:capacity", "class_prior"]


def test_a_single_source_keeps_its_own_counts_duplicates_and_closed_records():
    rec = pd.DataFrame({
        "rec_id": [100, 101, 102, 103], "site_class": ["public_parking", "public_parking", "public_parking", "ev_dc"],
        "tt_site": [1, 1, 2, 5], "out_id": [1, 1, 2, 5], "lon": [0.0, 0.0, 1.0, 2.0], "lat": [0.0, 0.0, 1.0, 2.0], "h3_15": [7, 7, 8, 9],
        "stated": [20.0, np.nan, 40.0, 6.0], "closed": [False, False, False, True],
    })
    out, prior = inv.single_source(rec)
    assert len(out) == 4 and out["site_id"].tolist() == [100, 101, 102, 103]          # a duplicate stays a site of its own
    assert out["capacity"].tolist()[:3] == [20, 30, 40]                                  # no count: the median of the source's counts for the class
    assert out["basis"].tolist()[:3] == ["stated", "source_median", "stated"]
    assert out["open"].tolist() == [True, True, True, False] and out["capacity"].iloc[3] == 6   # a closed record keeps its listed count
    assert prior["public_parking"] == 30


def test_an_id_is_followed_to_the_site_it_was_merged_into_without_losing_the_digits_of_a_64_bit_id():
    big = np.array([-9174497334226902993, -9013211896283572109, 1957915903601494017], dtype=np.int64)
    got = inv.lookup(big, keys=big[:1], values=[big[2]], default=big)
    assert got.dtype == np.int64 and got.tolist() == [big[2], big[1], big[2]]
