"""Runs the examples of docs/docs/api/subdivide-geometries.mdx that need no Databricks product function.

The zonal-statistics recipe is checked against the statistics of the unsplit zone: the count and the sum add up, and
the mean, the least and the greatest agree. The recipes with product ``h3_*`` and ``st_*`` functions run on Databricks
(docs/tests-dbr/python/api/test_subdivide_geometries_dbr_examples.py).
"""

import math
import sys
from pathlib import Path

import pytest
import shapely
from shapely import wkb, wkt

sys.path.insert(0, str(Path(__file__).parent))
import subdivide_geometries_examples as ex  # noqa: E402

ZONE_VERTICES = 600


def _wavy_circle(cx, cy, radius, vertices):
    """A closed ring whose radius waves, so every vertex matters to the shape."""
    points = []
    for i in range(vertices):
        angle = 2 * math.pi * i / vertices
        r = radius * (1 + 0.15 * math.sin(7 * angle))
        points.append((cx + r * math.cos(angle), cy + r * math.sin(angle)))
    return shapely.Polygon(points)


def _dense_square(x0, y0, side, per_side):
    """A square with ``per_side`` vertices on each side."""
    step = side / per_side
    ring = (
        [(x0 + i * step, y0) for i in range(per_side)]
        + [(x0 + side, y0 + i * step) for i in range(per_side)]
        + [(x0 + side - i * step, y0 + side) for i in range(per_side)]
        + [(x0, y0 + side - i * step) for i in range(per_side)]
    )
    return shapely.Polygon(ring)


def _zones():
    """Two zones over the DEM (EPSG:32618, 500000-500640 by 4500000-4500640), in the raster's CRS."""
    return {
        1: _wavy_circle(500320.0, 4500320.0, 220.0, ZONE_VERTICES),
        2: _dense_square(500400.0, 4500030.0, 200.0, 75),
    }


@pytest.fixture(scope="module")
def setup(spark):
    from databricks.labs.gbx import manager as gbx_manager  # noqa: PLC0415
    from databricks.labs.gbx.manager import register as gbx_register  # noqa: PLC0415
    from ._fixtures import create_setup_views_light  # noqa: PLC0415

    gbx_manager.register_family(spark, ("gbx_rst_", "gbx_pmtiles_"), level="L3")
    gbx_register(spark, only=["gbx_st_subdivide", "gbx_st_makevalid"])
    create_setup_views_light(spark)
    spark.table("dem_rasters").createOrReplaceTempView("dem")
    zones = _zones()
    spark.createDataFrame([(k, g.wkt) for k, g in zones.items()], ["geo_id", "geom"]).createOrReplaceTempView("zones")
    features = [
        (1, "wavy", zones[1].wkt),
        (2, "square", zones[2].wkt),
        (3, "triangle", "POLYGON ((0 0, 4 0, 2 3, 0 0))"),
    ]
    spark.createDataFrame(features, ["geo_id", "name", "geom"]).createOrReplaceTempView("features")
    return spark


def _union_area(rows):
    return shapely.union_all([wkb.loads(bytes(r["geom"])) for r in rows]).area


def test_the_stored_key_numbers_the_rows_from_one_and_is_kept_in_the_table(setup):
    """The key is written once into a real table, and later reads give the same key for the same row."""
    spark = setup
    spark.createDataFrame(
        [("p2", "b", "POINT (1 1)"), ("p1", "a", "POINT (0 0)"), ("p3", "c", "POINT (2 2)")],
        ["code", "name", "geom"],
    ).createOrReplaceTempView("raw_features")
    spark.sql("DROP TABLE IF EXISTS stored_features")
    try:
        # the local session has no Delta: the same statement writes a Parquet table instead
        spark.sql(ex.STORED_KEY_SQL.replace("CREATE OR REPLACE TABLE features", "CREATE TABLE stored_features USING parquet"))
        first = {r["code"]: r["geo_id"] for r in spark.table("stored_features").collect()}
        assert first == {"p1": 1, "p2": 2, "p3": 3}
        # a later query over the stored column gives the same key for the same row
        again = {r["code"]: r["geo_id"] for r in spark.sql("SELECT code, geo_id FROM stored_features").collect()}
        assert again == first
    finally:
        spark.sql("DROP TABLE IF EXISTS stored_features")


def test_subdivide_sql_keeps_the_key_and_covers_each_geometry(setup):
    rows = setup.sql(ex.SUBDIVIDE_SQL).collect()
    zones = _zones()
    for geo_id in (1, 2):
        mine = [r for r in rows if r["geo_id"] == geo_id]
        assert len(mine) > 1, "a geometry over 256 vertices is split"
        assert sorted(r["part"] for r in mine) == list(range(1, len(mine) + 1))
        assert all(shapely.get_num_coordinates(wkb.loads(bytes(r["geom"]))) <= 256 for r in mine)
        assert _union_area(mine) == pytest.approx(zones[geo_id].area, rel=1e-9)
    small = [r for r in rows if r["geo_id"] == 3]
    assert [r["part"] for r in small] == [1], "a geometry under the limit is one part"


def test_subdivide_python_gives_the_same_parts_as_sql(setup):
    py = ex.subdivide_python(setup)
    assert py.columns == ["geo_id", "part", "geom"]
    py_rows = {(r["geo_id"], r["part"]): bytes(r["geom"]) for r in py.collect()}
    sql_rows = {(r["geo_id"], r["part"]): bytes(r["geom"]) for r in setup.sql(ex.SUBDIVIDE_SQL).collect()}
    assert py_rows == sql_rows


def _stats(spark, sql):
    return {(r["geo_id"], r["band"]): r for r in spark.sql(sql).collect()}


def test_zonal_statistics_of_the_parts_merge_to_those_of_the_zone(setup):
    parts = _stats(setup, ex.ZONAL_SQL)
    whole = _stats(setup, ex.ZONAL_UNSPLIT_SQL)
    n_parts = {
        r["geo_id"]: r["n"]
        for r in setup.sql(
            "SELECT z.geo_id, count(*) AS n FROM zones z, LATERAL gbx_st_subdivide(z.geom, 100) s GROUP BY z.geo_id"
        ).collect()
    }
    assert set(parts) == set(whole) == {(1, 1), (2, 1)}
    for key, w in whole.items():
        p = parts[key]
        assert w["count"] > 100, "the zone covers many pixels"
        assert n_parts[key[0]] > 1, "the zone really was split"
        assert p["count"] == w["count"], "no pixel is counted twice or lost"
        assert p["sum"] == pytest.approx(w["sum"], rel=1e-9)
        assert p["mean"] == pytest.approx(w["mean"], rel=1e-9)
        assert p["min"] == w["min"]
        assert p["max"] == w["max"]


def test_the_mean_of_the_part_means_is_not_the_mean_of_the_zone(setup):
    """The reason the page tells you to add counts and sums."""
    sql = """WITH parts AS (
      SELECT z.geo_id, s.geom FROM zones z, LATERAL gbx_st_subdivide(z.geom, 100) s WHERE z.geo_id = 1
    ),
    per_part AS (
      SELECT gbx_rst_stats_partial(gbx_rst_clip(d.tile, p.geom, false)) AS stats FROM parts p CROSS JOIN dem d
    )
    SELECT avg(sum / count) AS mean_of_means FROM (SELECT inline(stats) FROM per_part)"""
    wrong = setup.sql(sql).first()["mean_of_means"]
    right = _stats(setup, ex.ZONAL_UNSPLIT_SQL)[(1, 1)]["mean"]
    assert wrong != pytest.approx(right, rel=1e-6)


def test_makevalid_first_repairs_a_bow_tie_before_the_split(setup):
    """Last in the file: it replaces the ``features`` view."""
    spark = setup
    bow_tie = "POLYGON ((0 0, 10 10, 10 0, 0 10, 0 0))"
    spark.createDataFrame([(9, "bow tie", bow_tie)], ["geo_id", "name", "geom"]).createOrReplaceTempView("features")
    rows = spark.sql(ex.VALID_FIRST_SQL).collect()
    assert rows
    for row in rows:
        assert wkb.loads(bytes(row["geom"])).is_valid
    assert _union_area(rows) == pytest.approx(shapely.make_valid(wkt.loads(bow_tie)).area)
