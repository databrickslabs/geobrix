"""The flight pick of Part 4 and its time rules, on toy data (synthetic): the 3DEP index, the EPT projects, GPS time to UTC, passes."""
import json

import pytest

from lidar_lots import lidar_sites


def _feature(workunit, project, start_ms, end_ms, ql, bbox, method="Linear-mode lidar"):
    w, s, e, n = bbox
    return {"type": "Feature",
            "properties": {"workunit": workunit, "project": project, "collect_start": start_ms, "collect_end": end_ms, "ql": ql,
                           "p_method": method},
            "geometry": {"type": "Polygon", "coordinates": [[[w, s], [e, s], [e, n], [w, n], [w, s]]]}}


def _index():
    """Three flights over one box near Alsip and one far away. Dates are epoch milliseconds, as the index serves them."""
    box = (-87.8, 41.6, -87.6, 41.7)
    return {"type": "FeatureCollection", "features": [
        _feature("IL_4County_Cook_2017", "IL_4_County_QL1_LiDAR_2016_B16", 1492300800000, 1494115200000, "QL 1", box, "Geiger-mode LIDAR"),
        _feature("IL_Cook_2008", "IL_Cook_2008", 1207008000000, 1209600000000, "QL 3", box),
        _feature("IL_19County_2_D24", "IL_19County_D24", 1732579200000, 1735948800000, "QL 2", box),
        _feature("WI_SEWRPC_2017", "WI_SEWRPC", 1427155200000, 1427932800000, "QL 2", (-88.2, 42.8, -87.8, 43.2)),
    ]}


def _resources():
    """The usgs-lidar resources file: one feature per EPT project, its name and the URL of its ept.json."""
    def f(name):
        return {"type": "Feature", "properties": {"name": name, "url": f"https://s3-us-west-2.amazonaws.com/usgs-lidar-public/{name}/ept.json"},
                "geometry": {"type": "Polygon", "coordinates": [[[-88, 41], [-87, 41], [-87, 42], [-88, 42], [-88, 41]]]}}
    return {"type": "FeatureCollection", "features": [f("USGS_LPC_IL_4County_Cook_2017_LAS_2019"), f("IL_Cook_2008"), f("WI_SEWRPC_2017")]}


def test_flights_for_keeps_the_flights_over_the_site_with_dates_and_quality_level():
    fl = lidar_sites.flights_for(_index(), (-87.702, 41.662, -87.699, 41.665))
    assert sorted(f["workunit"] for f in fl) == ["IL_19County_2_D24", "IL_4County_Cook_2017", "IL_Cook_2008"]
    cook = next(f for f in fl if f["workunit"] == "IL_4County_Cook_2017")
    assert cook["project"] == "IL_4_County_QL1_LiDAR_2016_B16"
    assert (cook["collect_start"], cook["collect_end"]) == ("2017-04-16", "2017-05-07")
    assert cook["ql"] == "QL1" and cook["p_method"] == "Geiger-mode LIDAR"


def test_flights_for_reads_a_geojson_file_and_a_loaded_index_alike(tmp_path):
    p = tmp_path / "index.geojson"
    p.write_text(json.dumps(_index()))
    bbox = (-87.702, 41.662, -87.699, 41.665)
    assert lidar_sites.flights_for(str(p), bbox) == lidar_sites.flights_for(lidar_sites.load_index(str(p)), bbox)


def test_ept_projects_maps_each_name_to_its_base_url():
    ept = lidar_sites.ept_projects(_resources())
    assert ept["IL_Cook_2008"] == "https://s3-us-west-2.amazonaws.com/usgs-lidar-public/IL_Cook_2008"
    assert len(ept) == 3


def test_pick_flight_prefers_ql1_over_a_newer_ql2_and_needs_an_ept():
    fl = lidar_sites.flights_for(_index(), (-87.702, 41.662, -87.699, 41.665))
    pick = lidar_sites.pick_flight(fl, lidar_sites.ept_projects(_resources()))
    # the 2024 QL2 flight is newer but has no EPT on the bucket; the 2017 QL1 flight beats the 2008 QL3 one
    assert pick["workunit"] == "IL_4County_Cook_2017"
    assert pick["ept"] == "USGS_LPC_IL_4County_Cook_2017_LAS_2019"
    assert pick["ept_url"].endswith("/USGS_LPC_IL_4County_Cook_2017_LAS_2019")


def test_pick_flight_takes_the_newest_of_one_quality_level():
    fl = [{"workunit": "A_2015", "project": "A", "collect_start": "2015-03-01", "collect_end": "2015-04-01", "ql": "QL1", "p_method": ""},
          {"workunit": "B_2023", "project": "B", "collect_start": "2023-03-01", "collect_end": "2023-04-01", "ql": "QL1", "p_method": ""},
          {"workunit": "C_2024", "project": "C", "collect_start": "2024-03-01", "collect_end": "2024-04-01", "ql": "QL2", "p_method": ""}]
    ept = {"A_2015": "https://x/A_2015", "B_2023": "https://x/B_2023", "C_2024": "https://x/C_2024"}
    assert lidar_sites.pick_flight(fl, ept)["workunit"] == "B_2023"
    assert lidar_sites.pick_flight(fl, {"C_2024": "https://x/C_2024"})["workunit"] == "C_2024"
    assert lidar_sites.pick_flight(fl, {}) is None


def test_the_leap_second_table_reaches_18_on_2017_01_01():
    assert lidar_sites.LEAP_SECONDS[-1] == ("2017-01-01", 18)
    assert lidar_sites.leap_seconds("2017-04-17") == 18
    assert lidar_sites.leap_seconds("2016-06-01") == 17
    assert lidar_sites.leap_seconds("2013-01-01") == 16


def test_gpstime_utc_sql_is_the_adjusted_gps_rule():
    assert lidar_sites.gpstime_utc_sql("gps_time", 18) == "timestamp_seconds(gps_time + 1e9 + 315964800 - 18)"


def test_gpstime_utc_sql_turns_a_2017_adjusted_gps_time_into_april_2017_utc(spark):
    q = (f"SELECT {lidar_sites.gpstime_utc_sql('g', lidar_sites.leap_sql('g'))} AS t, {lidar_sites.leap_sql('g')} AS leap "
         "FROM VALUES (1.76e8), (1.1e8) AS v(g)")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    rows = spark.sql(q).collect()
    assert rows[0]["t"].year == 2017 and rows[0]["t"].month == 4 and rows[0]["leap"] == 18
    # 1.76e8 s of adjusted GPS time: 1.76e8 + 1e9 + 315964800 - 18 = 1491964782 s after 1970, 2017-04-12 02:39:42 UTC
    assert rows[0]["t"].strftime("%Y-%m-%d %H:%M:%S") == "2017-04-12 02:39:42"
    assert rows[1]["t"].year == 2015 and rows[1]["leap"] == 16


def test_split_passes_sql_splits_at_a_600_second_gap(spark):
    text = lidar_sites.split_passes_sql("gps_time")
    assert "> 600" in text
    spark.createDataFrame([(1, 0.2), (1, 10.7), (1, 700.0), (1, 705.5), (1, 2000.0), (2, 5.0), (2, 3000.0)],
                          "site_id bigint, gps_time double").createOrReplaceTempView("site_seconds_src")
    got = spark.sql(lidar_sites.split_passes_sql("gps_time", source="site_seconds_src")).orderBy("site_id", "sec").collect()
    assert [(r["site_id"], r["sec"], r["pass_id"]) for r in got] == [(1, 0, 1), (1, 10, 1), (1, 700, 2), (1, 705, 2), (1, 2000, 3), (2, 5, 1), (2, 3000, 2)]
    assert [r["pass_id"] for r in spark.sql(lidar_sites.split_passes_sql("gps_time", gap_s=3600, source="site_seconds_src"))
            .orderBy("site_id", "sec").collect()] == [1, 1, 1, 1, 1, 1, 1]


def test_window_is_300_m_unless_the_lot_needs_250_m_each_side():
    w = lidar_sites.window(500_000.0, 4_600_000.0, lot_bounds=(499_900.0, 4_599_950.0, 500_080.0, 4_600_050.0))
    assert w["half_m"] == 150 and w["xmin"] == 499_850.0 and w["width"] == 600
    big = lidar_sites.window(500_000.0, 4_600_000.0, lot_bounds=(499_820.0, 4_599_950.0, 500_160.0, 4_600_050.0))
    assert big["half_m"] == 250 and big["width"] == 1000 and not big["lot_clipped"]
    huge = lidar_sites.window(500_000.0, 4_600_000.0, lot_bounds=(499_500.0, 4_599_950.0, 500_600.0, 4_600_050.0))
    assert huge["half_m"] == 250 and huge["lot_clipped"]
    assert lidar_sites.window(500_000.2, 4_600_000.7)["xmin"] == 499_850.0   # snapped to the 0.5 m grid, no lot: 150 m


def test_local_time_of_a_pass_is_chicago_time_with_its_zone():
    assert lidar_sites.local_minute("2017-04-17T07:39:10Z") == "2017-04-17 02:39 CDT"
    assert lidar_sites.local_minute("2017-01-17T07:39:10Z") == "2017-01-17 01:39 CST"


@pytest.mark.parametrize("ql,rank", [("QL 1", 1), ("QL1", 1), ("QL 0", 0), ("QL 2", 2), ("Other", 9), (None, 9)])
def test_quality_level_rank(ql, rank):
    assert lidar_sites.ql_rank(ql) == rank


def test_ensure_tables_checks_site_rasters_by_its_column_names_not_its_nested_type():
    import lidar_lots

    calls = []

    class _Cat:
        def tableExists(self, name):
            return name == "site_rasters"

    class _Tbl:
        columns = ["site_id", "layer", "tile"]

    class _Spark:
        catalog = _Cat()

        def table(self, name):
            return _Tbl()

    def fake_ensure(spark, name, ddl):
        calls.append((name, ddl))
        return "created"

    tile = "struct<cellid:bigint,raster:binary,metadata:map<string,string>>"
    made = lidar_lots.ensure_tables(_Spark(), fake_ensure, tile)
    assert made["site_rasters"] == "checked"
    assert "site_rasters" not in [n for n, _ in calls]
    assert sorted(n for n, _ in calls) == sorted(n for n in lidar_lots.TABLES if n != "site_rasters")

    class _Bad(_Tbl):
        columns = ["site_id", "tile"]

    _Spark.table = lambda self, name: _Bad()
    with pytest.raises(AssertionError, match="site_rasters"):
        lidar_lots.ensure_tables(_Spark(), fake_ensure, tile)
