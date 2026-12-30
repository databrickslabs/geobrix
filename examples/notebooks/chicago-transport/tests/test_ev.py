"""EV site profile: profile SQL, source coverage, growth, freshness, the DC pick and the chip boxes."""

import math

import pandas as pd
import pytest

from chicago import ev

# ---- coverage ---------------------------------------------------------------------------------------------------


def _sites():
    """Five AFDC stations: four open, one temporarily unavailable (left out of the reference)."""
    return pd.DataFrame(
        {
            "site_id": [1, 2, 3, 4, 5],
            "status": ["E", "E", "E", "E", "T"],
            "ports_dc": [10, 6, 0, 4, 50],
            "osm_matched": [True, True, False, False, True],
            "overture_matched": [True, False, True, False, True],
        }
    )


def test_coverage_shares_of_open_stations_and_dc_ports():
    out = ev.coverage(_sites()).set_index("source")
    ref = out.loc["AFDC"]
    assert (
        ref["stations"],
        ref["dc_ports"],
        ref["station_share"],
        ref["dc_port_share"],
    ) == (4, 20, 1.0, 1.0)
    osm = out.loc["OpenStreetMap"]  # sites 1 and 2: 2 of 4 stations, 16 of 20 DC ports
    assert (osm["stations"], osm["dc_ports"]) == (2, 16)
    assert osm["station_share"] == pytest.approx(0.5)
    assert osm["dc_port_share"] == pytest.approx(0.8)
    ov = out.loc["Overture"]  # sites 1 and 3
    assert (ov["stations"], ov["dc_ports"]) == (2, 10)
    assert ov["dc_port_share"] == pytest.approx(0.5)


def test_coverage_union_and_intersection_of_the_two_sources():
    out = ev.coverage(_sites()).set_index("source")
    either = out.loc["OpenStreetMap or Overture"]  # sites 1, 2, 3
    both = out.loc["Both"]  # site 1
    assert (either["stations"], either["dc_ports"]) == (3, 16)
    assert (both["stations"], both["dc_ports"]) == (1, 10)
    assert either["station_share"] == pytest.approx(0.75)
    assert both["dc_port_share"] == pytest.approx(0.5)


def test_coverage_counts_dc_stations_apart_from_all_stations():
    out = ev.coverage(_sites()).set_index("source")
    assert out.loc["AFDC", "dc_stations"] == 3  # site 3 has no DC port
    assert out.loc["OpenStreetMap", "dc_stations"] == 2
    assert out.loc["OpenStreetMap", "dc_station_share"] == pytest.approx(2 / 3)
    assert out.loc["Overture", "dc_stations"] == 1


def test_coverage_row_order_and_columns():
    out = ev.coverage(_sites())
    assert list(out["source"]) == [
        "AFDC",
        "OpenStreetMap",
        "Overture",
        "OpenStreetMap or Overture",
        "Both",
    ]
    assert list(out.columns) == [
        "source",
        "stations",
        "station_share",
        "dc_stations",
        "dc_station_share",
        "dc_ports",
        "dc_port_share",
    ]


def test_coverage_without_a_status_column_counts_every_row():
    out = ev.coverage(_sites().drop(columns="status")).set_index("source")
    assert out.loc["AFDC", "stations"] == 5
    assert out.loc["AFDC", "dc_ports"] == 70


def test_coverage_of_an_empty_reference_is_nan_not_an_error():
    out = ev.coverage(_sites().iloc[0:0]).set_index("source")
    assert out.loc["AFDC", "stations"] == 0
    assert math.isnan(out.loc["OpenStreetMap", "station_share"])


def test_coverage_treats_a_null_flag_as_not_matched():
    pdf = _sites()
    pdf["osm_matched"] = pdf["osm_matched"].astype("object")
    pdf.loc[0, "osm_matched"] = None
    out = ev.coverage(pdf).set_index("source")
    assert out.loc["OpenStreetMap", "stations"] == 1


# ---- growth -----------------------------------------------------------------------------------------------------


def test_growth_counts_by_year_since_and_keeps_nulls_apart():
    pdf = pd.DataFrame(
        {
            "open_date": pd.to_datetime(["2019-05-01", "2020-01-10", "2020-12-31", "2022-03-01", None, None]),
            "ports_dc": [2, 4, 0, 8, 6, 6],
        }
    )
    out = ev.growth(pdf, since=2020)
    dated = out[out["year"].notna()]
    assert list(dated["year"]) == [2020, 2021, 2022]
    assert list(dated["stations"]) == [2, 0, 1]  # a year with no opening is a zero row
    assert list(dated["ports_dc"]) == [4, 0, 8]
    assert list(dated["cumulative_stations"]) == [
        3,
        3,
        4,
    ]  # the one before 2020 starts the count
    nulls = out[out["year"].isna()]
    assert len(nulls) == 1
    assert nulls["stations"].iloc[0] == 2
    assert nulls["ports_dc"].iloc[0] == 12
    assert out.iloc[-1]["year"] is pd.NA or pd.isna(out.iloc[-1]["year"])  # the null row is last
    assert pd.isna(nulls["cumulative_stations"].iloc[0])


def test_growth_reads_open_date_text_and_date_objects():
    import datetime as dt

    text = pd.DataFrame({"open_date": ["2021-06-01", "2021-07-04"], "ports_dc": [1, 1]})
    dates = pd.DataFrame({"open_date": [dt.date(2021, 6, 1), dt.date(2021, 7, 4)], "ports_dc": [1, 1]})
    for pdf in (text, dates):
        out = ev.growth(pdf, since=2021)
        dated = out[out["year"].notna()]
        assert list(dated["year"]) == [2021]
        assert list(dated["stations"]) == [2]


def test_growth_with_nothing_since_the_year_still_returns_the_null_row():
    pdf = pd.DataFrame({"open_date": [None], "ports_dc": [3]})
    out = ev.growth(pdf, since=2020)
    assert len(out) == 1 and pd.isna(out["year"].iloc[0]) and out["stations"].iloc[0] == 1


# ---- freshness --------------------------------------------------------------------------------------------------


def test_freshness_median_age_and_share_over_twelve_months():
    pdf = pd.DataFrame({"last_confirmed": pd.to_datetime(["2026-12-20", "2026-12-10", "2025-01-01", None])})
    f = ev.freshness(pdf, as_of="2026-12-30")
    assert f["n"] == 4
    assert f["n_confirmed"] == 3
    assert f["median_age_days"] == 20  # 10, 20 and 728 days
    assert f["share_over_12_months"] == pytest.approx(1 / 3)
    assert f["share_unconfirmed"] == pytest.approx(0.25)


# ---- the DC pick ------------------------------------------------------------------------------------------------


def _pool():
    """Networks by DC ports: A 30 (3 sites), B 20 (2), C 5 (1). One closed, one L2 and one pending site."""
    rows = [
        # site_id, afdc_id, network, ports_dc, site_class, status
        (1, "a1", "A", 10, "ev_dc", "E"),
        (2, "a2", "A", 12, "ev_dc", "E"),
        (3, "a3", "A", 8, "ev_dc", "E"),
        (4, "b1", "B", 10, "ev_dc", "E"),
        (5, "b2", "B", 10, "ev_dc", "E"),
        (6, "c1", "C", 5, "ev_dc", "E"),
        (7, "a9", "A", 99, "ev_dc", "T"),  # temporarily unavailable: never picked
        (8, "d1", "D", 40, "ev_l2", "E"),  # not a DC site
        (9, "e1", "E", 60, "ev_dc", "P"),  # planned
    ]
    return pd.DataFrame(
        rows,
        columns=["site_id", "afdc_id", "network", "ports_dc", "site_class", "status"],
    )


def test_pick_deals_round_robin_across_networks_by_total_dc_ports():
    out = ev.pick_dc_sites(_pool(), n=50)
    # round 1: A (12), B (b1 by afdc_id), C; round 2: A (10), B (b2); round 3: A (8)
    assert list(out["afdc_id"]) == ["a2", "b1", "c1", "a1", "b2", "a3"]
    assert list(out["pick_rank"]) == [1, 2, 3, 4, 5, 6]


def test_pick_only_open_dc_sites():
    out = ev.pick_dc_sites(_pool(), n=50)
    assert set(out["afdc_id"]).isdisjoint({"a9", "d1", "e1"})
    assert len(out) == 6


def test_pick_ties_on_ports_break_by_afdc_id_ascending():
    pool = _pool()
    pool.loc[pool["afdc_id"] == "b2", "afdc_id"] = "a0b"  # b2 now sorts before b1 inside network B
    out = ev.pick_dc_sites(pool, n=50)
    assert list(out["afdc_id"])[:3] == ["a2", "a0b", "c1"]


def test_pick_stops_at_n_and_keeps_the_deal_order():
    out = ev.pick_dc_sites(_pool(), n=4)
    assert list(out["afdc_id"]) == ["a2", "b1", "c1", "a1"]


def test_pick_orders_networks_by_total_dc_ports_then_name():
    pool = pd.DataFrame(
        {
            "site_id": [1, 2, 3],
            "afdc_id": ["x", "y", "z"],
            "network": ["N2", "N1", "N3"],
            "ports_dc": [5, 5, 9],
            "site_class": "ev_dc",
            "status": "E",
        }
    )
    assert list(ev.pick_dc_sites(pool)["network"]) == [
        "N3",
        "N1",
        "N2",
    ]  # N1 and N2 tie on 5, name decides


def test_pick_keeps_a_site_with_no_network_under_its_own_name_and_skips_zero_ports():
    pool = _pool()
    pool.loc[pool["afdc_id"] == "c1", "network"] = None
    pool.loc[pool["afdc_id"] == "b2", "ports_dc"] = 0
    out = ev.pick_dc_sites(pool)
    assert "c1" in set(out["afdc_id"])
    assert "b2" not in set(out["afdc_id"])
    assert out.loc[out["afdc_id"] == "c1", "network"].iloc[0] == ev.NO_NETWORK


def test_pick_output_columns_and_types():
    out = ev.pick_dc_sites(_pool())
    assert list(out.columns) == [
        "site_id",
        "afdc_id",
        "network",
        "ports_dc",
        "pick_rank",
    ]
    assert str(out["ports_dc"].dtype).startswith("int") and str(out["pick_rank"].dtype).startswith("int")


def test_pick_of_an_empty_pool_is_an_empty_frame_with_the_columns():
    out = ev.pick_dc_sites(_pool().iloc[0:0])
    assert len(out) == 0 and list(out.columns) == [
        "site_id",
        "afdc_id",
        "network",
        "ports_dc",
        "pick_rank",
    ]


def test_persist_dc_pick_writes_one_table_through_the_given_persist(spark, monkeypatch):
    seen = {}

    def fake_persist(df, name, **kw):
        seen["name"], seen["kw"], seen["rows"], seen["schema"] = (
            name,
            kw,
            df.collect(),
            df.schema.simpleString(),
        )
        return df

    monkeypatch.setattr(ev, "dc_candidates", lambda spark_, cat=None, sch=None: _pool())
    ev.persist_dc_pick(spark, n=3, persist=fake_persist)
    assert seen["name"] == "ev_dc_pick"
    assert seen["schema"] == "struct<site_id:bigint,afdc_id:string,network:string,ports_dc:int,pick_rank:int>"
    assert [r["afdc_id"] for r in seen["rows"]] == ["a2", "b1", "c1"]


# ---- profile SQL ------------------------------------------------------------------------------------------------


def test_profile_sql_names_the_catalog_and_schema_and_every_ev_sites_column():
    sql = ev.profile_sql("cat", "sch")
    assert "cat.sch.sites_resolved" in sql and "cat.sch.poi_bronze_afdc" in sql
    for col in ev.EV_SITES_COLUMNS:
        assert f"AS {col}" in sql or f" {col}," in sql or sql.rstrip().endswith(col), col
    assert "NEVI" in sql and "date_last_confirmed" in sql and "poi://osm/" in sql and "poi://overture/" in sql


def test_ev_sites_columns_hold_what_the_later_notebooks_read():
    for col in (
        "site_id",
        "afdc_id",
        "ports_dc",
        "ports_l2",
        "max_kw",
        "connectors",
        "network",
        "status",
        "open_date",
        "nevi",
        "vehicle_class",
        "last_confirmed",
        "osm_matched",
        "overture_matched",
        "canopy_m2",
    ):
        assert col in ev.EV_SITES_COLUMNS


# ---- the reconciliation of ev_sites with the AFDC table ---------------------------------------------------------


def test_reconcile_sql_counts_each_status_against_the_ring_and_ev_sites():
    sql = ev.reconcile_sql("cat", "sch")
    assert "cat.sch.poi_bronze_afdc" in sql and "cat.sch.poi_std" in sql and "cat.sch.ev_sites" in sql
    for col in ("status", "stations", "in_ring", "in_ev_sites"):
        assert f"AS {col}" in sql


def test_unreconciled_is_empty_when_every_station_in_the_ring_is_in_ev_sites():
    pdf = pd.DataFrame(
        {
            "status": ["E", "P", "T"],
            "stations": [100, 5, 10],
            "in_ring": [80, 0, 9],
            "in_ev_sites": [80, 0, 9],
        }
    )
    assert len(ev.unreconciled(pdf)) == 0


def test_unreconciled_names_a_status_whose_ring_stations_are_missing_from_ev_sites():
    pdf = pd.DataFrame({"status": ["E", "T"], "stations": [100, 10], "in_ring": [80, 9], "in_ev_sites": [79, 9]})
    out = ev.unreconciled(pdf)
    assert list(out["status"]) == ["E"]


# ---- chip boxes -------------------------------------------------------------------------------------------------


def test_chip_bbox_is_a_square_of_the_asked_half_width_in_metres():
    west, south, east, north = ev.chip_bbox(-87.6, 41.9, 100)
    lat_m = (north - south) * 111_320
    lon_m = (east - west) * 111_320 * math.cos(math.radians(41.9))
    assert lat_m == pytest.approx(200, rel=0.01)
    assert lon_m == pytest.approx(200, rel=0.01)
    assert (west + east) / 2 == pytest.approx(-87.6) and (south + north) / 2 == pytest.approx(41.9)


def test_chip_box_wkt_is_the_bbox_as_a_closed_polygon():
    wkt = ev.chip_box_wkt(-87.6, 41.9, 50)
    assert wkt.startswith("POLYGON((") and wkt.count(",") == 4
    first, last = wkt[9:-2].split(",")[0], wkt[9:-2].split(",")[-1]
    assert first == last
