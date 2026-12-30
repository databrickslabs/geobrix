import math

import pytest

from chicago.ring import LOOP, ring_bbox, ring_zone, ring_zone_sql, utm_epsg, utm_epsg_sql

EARTH_RADIUS_MI = 3958.7613


def haversine_mi(lon1, lat1, lon2, lat2):
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * EARTH_RADIUS_MI * math.asin(math.sqrt(a))


def test_ring_bbox_contains_loop_and_north_edge_is_250_miles():
    w, s, e, n = ring_bbox()
    lon, lat = LOOP
    assert w < lon < e and s < lat < n
    assert abs(haversine_mi(lon, lat, lon, n) - 250) <= 0.5


def test_ring_bbox_holds_the_whole_circle():
    w, s, e, n = ring_bbox()
    lon, lat = LOOP
    # the east and west edges are never closer than the ring radius to the Loop
    assert haversine_mi(lon, lat, e, lat) >= 250
    assert haversine_mi(lon, lat, w, lat) >= 250
    assert haversine_mi(lon, lat, lon, s) >= 250 - 0.5


def test_ring_bbox_scales_with_miles():
    w1, s1, e1, n1 = ring_bbox(miles=100)
    w2, s2, e2, n2 = ring_bbox(miles=250)
    assert (e1 - w1) < (e2 - w2) and (n1 - s1) < (n2 - s2)


@pytest.mark.parametrize(
    "miles,zone",
    [(0, "core"), (39.9, "core"), (40, "core"), (40.1, "stretch"), (100, "stretch"), (100.1, "long_haul"),
     (250, "long_haul"), (250.1, "outside")],
)
def test_ring_zone(miles, zone):
    assert ring_zone(miles) == zone


def test_ring_zone_sql_matches_python():
    sql = ring_zone_sql("d")
    assert "CASE" in sql and "'core'" in sql and "'outside'" in sql
    assert "40" in sql and "100" in sql and "250" in sql


def test_ring_zone_sql_runs_in_spark(spark):
    rows = spark.sql(
        f"SELECT d, {ring_zone_sql('d')} AS z FROM VALUES (CAST(39.9 AS DOUBLE)), (40.1), (100.0), (250.0), (250.1), "
        "(CAST(NULL AS DOUBLE)) AS t(d)"
    ).collect()
    got = {r["d"]: r["z"] for r in rows}
    assert got[39.9] == "core" and got[40.1] == "stretch" and got[100.0] == "stretch"
    assert got[250.0] == "long_haul" and got[250.1] == "outside" and got[None] is None


@pytest.mark.parametrize("lon,epsg", [(-87.63, 32616), (-91.5, 32615), (-83.0, 32617), (-90.0, 32616)])
def test_utm_epsg(lon, epsg):
    assert utm_epsg(lon) == epsg


def test_utm_epsg_sql_runs_in_spark(spark):
    rows = spark.sql(
        f"SELECT lon, {utm_epsg_sql('lon')} AS e FROM VALUES (CAST(-87.63 AS DOUBLE)), (-91.5), (-83.0), (-90.0) AS t(lon)"
    ).collect()
    assert {r["lon"]: r["e"] for r in rows} == {-87.63: 32616, -91.5: 32615, -83.0: 32617, -90.0: 32616}
