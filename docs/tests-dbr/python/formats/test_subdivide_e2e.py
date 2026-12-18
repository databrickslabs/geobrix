"""``gbx_st_subdivide`` end to end on Databricks: the SQL table function and the Python call over a table, the parts
stored in a table and read back as GEOMETRY, the refusals, and one large polygon.

Every outcome is a record, written to ``<results dir>/<runtime tag>-subdivide.json`` on a Volume that outlives the schema
the session drops. The cases assert the contract the page states: the parts hold at most ``max_vertices`` vertices,
rebuild the input without overlap, keep the SRID, and a bad argument or an unreadable geometry raises with the function's
name. Select with ``--markers subdivide``.
"""

import math
import os
import sys
from pathlib import Path

import pytest
import shapely

sys.path.insert(0, str(Path(__file__).parent))
from _helpers import is_connect  # noqa: E402
from _records import Recorder, runtime_tag  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "api"))
import subdivide_geometries_dbr_examples as ex  # noqa: E402

pytestmark = pytest.mark.subdivide

BASE = os.environ.get("GBX_SUBDIVIDE_BASE", "/Volumes/geospatial_docs/geobrix/sample-data/geobrix/0.6.1-subdivide")
RESULTS_DIR = os.environ.get("GBX_SUBDIVIDE_RESULTS_DIR", BASE + "/results")
SRID = 4326
LIMIT = 64


def _wavy_ring(cx, cy, radius, vertices):
    points = []
    for i in range(vertices):
        angle = 2 * math.pi * i / vertices
        r = radius * (1 + 0.15 * math.sin(7 * angle))
        points.append((cx + r * math.cos(angle), cy + r * math.sin(angle)))
    return points


def _geoms():
    """id -> geometry: a polygon with a hole, a multi-polygon, a line, a multi-point, one under the limit."""
    shell = _wavy_ring(0.0, 0.0, 1.0, 900)
    hole = _wavy_ring(0.0, 0.0, 0.4, 300)
    return {
        1: shapely.Polygon(shell, [hole]),
        2: shapely.MultiPolygon([shapely.Polygon(_wavy_ring(0, 0, 1, 400)), shapely.Polygon(_wavy_ring(5, 0, 1, 400))]),
        3: shapely.LineString([(i / 100.0, math.sin(i / 7.0)) for i in range(1500)]),
        4: shapely.MultiPoint([(i / 10.0, (i * 7 % 13) / 10.0) for i in range(500)]),
        5: shapely.Polygon([(0, 0), (4, 0), (2, 3)]),
    }


def _measure(g):
    return {2: shapely.area, 1: shapely.length}.get(shapely.get_dimensions(g))


def _info(spark):
    import pyspark

    return {
        "dbr": os.environ.get("DATABRICKS_RUNTIME_VERSION", "unknown"),
        "pyspark": pyspark.__version__,
        "spark": spark.version,
        "python": sys.version.split()[0],
        "connect": is_connect(spark),
    }


@pytest.fixture(scope="module")
def srec(request, gpq):
    reporter = request.config.pluginmanager.get_plugin("terminalreporter")
    emit = (lambda line: reporter.write_line(line)) if reporter is not None else print  # noqa: E731
    r = Recorder(RESULTS_DIR, runtime_tag(pyspark_version=_info(gpq.spark)["pyspark"]), "subdivide", _info(gpq.spark), emit)
    r("runtime", r.info, suite="subdivide")
    yield r
    r.flush()
    emit("SUBDIVIDE-RESULTS " + ", ".join(r.written))


@pytest.fixture(scope="module")
def world(gpq):
    from databricks.labs.gbx import register

    spark = gpq.spark
    register(spark, only=["gbx_st_subdivide"])
    geoms = _geoms()
    rows = [(k, shapely.to_wkb(shapely.set_srid(g, SRID), include_srid=True)) for k, g in geoms.items()]
    rows.append((6, shapely.to_wkb(shapely.Polygon(), include_srid=True)))  # empty
    rows.append((7, None))  # NULL
    base = f"{gpq.catalog}.{gpq.schema}"
    spark.createDataFrame(rows, "id INT, ewkb BINARY").write.saveAsTable(f"{base}.sub_input")
    return type("W", (), {"spark": spark, "base": base, "geoms": geoms})


def _parts_by_id(spark, sql):
    out = {}
    for r in spark.sql(sql).collect():
        out.setdefault(r["id"], []).append((r["part"], bytes(r["geom"])))
    return out


def test_sql_parts_hold_the_limit_and_rebuild_each_geometry(world, srec):
    sql = f"SELECT t.id, s.part, s.geom FROM {world.base}.sub_input t, LATERAL gbx_st_subdivide(t.ewkb, {LIMIT}) s"
    parts = _parts_by_id(world.spark, sql)
    assert set(parts) == {1, 2, 3, 4, 5}, "an empty and a NULL geometry give no rows"
    counts = {}
    for gid, rows in parts.items():
        assert sorted(p for p, _ in rows) == list(range(1, len(rows) + 1)), "part numbers run 1..n"
        gs = [shapely.from_wkb(b) for _, b in rows]
        assert all(int(shapely.get_srid(g)) == SRID for g in gs), "every part keeps the SRID"
        assert all(shapely.get_num_coordinates(g) <= LIMIT for g in gs)
        whole = world.geoms[gid]
        if shapely.get_dimensions(whole) == 0:
            assert sum(shapely.get_num_geometries(g) for g in gs) == shapely.get_num_geometries(whole)
        else:
            m = _measure(whole)
            assert sum(m(g) for g in gs) == pytest.approx(m(whole), rel=1e-9), "the parts add up to the input"
        counts[gid] = len(rows)
    assert counts[5] == 1, "a geometry within the limit is one part"
    assert all(counts[i] > 1 for i in (1, 2, 3, 4))
    srec("sql_parts_per_geometry", counts, True, suite="subdivide")


def test_the_python_call_gives_the_same_parts_as_sql(world):
    from databricks.labs.gbx.vectorx import functions as vx

    df = world.spark.table(f"{world.base}.sub_input").where("id IN (1, 2, 3)")
    py = {(r["id"], r["part"]): bytes(r["geom"]) for r in vx.st_subdivide(df, "ewkb", LIMIT).collect()}
    sql = f"SELECT t.id, s.part, s.geom FROM {world.base}.sub_input t, LATERAL gbx_st_subdivide(t.ewkb, {LIMIT}) s WHERE t.id IN (1, 2, 3)"
    sq = {(r["id"], r["part"]): bytes(r["geom"]) for r in world.spark.sql(sql).collect()}
    assert py == sq and len(py) > 3


def test_the_parts_are_stored_and_read_back_as_geometry(world, gpq, srec):
    spark = world.spark
    try:
        spark.sql("SELECT st_geomfromtext('POINT (0 0)')").collect()
    except Exception as err:  # noqa: BLE001
        if os.environ.get("GBX_DBR_CLUSTER") == "1":
            raise
        pytest.skip(f"product ST functions are not available here: {err}")
    table = f"{world.base}.sub_parts"
    spark.sql(
        f"CREATE OR REPLACE TABLE {table} AS "
        f"SELECT t.id AS geo_id, s.part, s.geom FROM {world.base}.sub_input t, LATERAL gbx_st_subdivide(t.ewkb, {LIMIT}) s"
    )
    rows = spark.sql(
        f"SELECT geo_id, count(*) AS n, min(st_srid(st_geomfromewkb(geom))) AS lo, max(st_srid(st_geomfromewkb(geom))) AS hi, "
        f"max(st_npoints(st_geomfromewkb(geom))) AS most FROM {table} GROUP BY geo_id"
    ).collect()
    got = {r["geo_id"]: r for r in rows}
    assert set(got) == {1, 2, 3, 4, 5}
    for r in got.values():
        assert r["lo"] == r["hi"] == SRID
        assert r["most"] <= LIMIT
    srec("parts_table_geometry_roundtrip", {k: v["n"] for k, v in got.items()}, True, suite="subdivide")


def test_the_parts_are_the_same_on_every_run(world):
    sql = f"SELECT t.id, s.part, s.geom FROM {world.base}.sub_input t, LATERAL gbx_st_subdivide(t.ewkb, {LIMIT}) s WHERE t.id <= 3"
    assert _parts_by_id(world.spark, sql) == _parts_by_id(world.spark, sql)


def test_a_bad_limit_is_refused_with_the_functions_name(world, srec):
    with pytest.raises(Exception) as err:
        world.spark.sql(f"SELECT s.part FROM {world.base}.sub_input t, LATERAL gbx_st_subdivide(t.ewkb, 4) s").collect()
    text = str(err.value)
    assert "max_vertices" in text and "Fix:" in text, text[-600:]
    srec("refusal_limit_below_five", text[-300:], True, suite="subdivide")


def test_an_unreadable_geometry_raises(world, srec):
    with pytest.raises(Exception) as err:
        world.spark.sql("SELECT s.part FROM (SELECT X'DEADBEEF' AS g) t, LATERAL gbx_st_subdivide(t.g, 64) s").collect()
    srec("refusal_unreadable_geometry", str(err.value)[-300:], True, suite="subdivide")


def test_a_large_polygon_is_split_in_one_task(world, srec):
    """A 100,000-vertex ring: the parts hold the limit and add up to the input."""
    import time

    spark = world.spark
    big = shapely.Polygon(_wavy_ring(0.0, 0.0, 1.0, 100_000))
    spark.createDataFrame([(1, shapely.to_wkb(shapely.set_srid(big, SRID), include_srid=True))], "id INT, ewkb BINARY").createOrReplaceTempView("big")
    t0 = time.time()
    rows = spark.sql("SELECT s.part, s.geom FROM big t, LATERAL gbx_st_subdivide(t.ewkb, 256) s").collect()
    seconds = time.time() - t0
    gs = [shapely.from_wkb(bytes(r["geom"])) for r in rows]
    assert len(gs) > 100 and max(shapely.get_num_coordinates(g) for g in gs) <= 256
    assert sum(g.area for g in gs) == pytest.approx(big.area, rel=1e-9)
    srec("large_polygon_100k_vertices", {"parts": len(gs), "seconds": round(seconds, 2)}, True, suite="subdivide")


def test_zonal_statistics_by_tile_and_bounding_box_equal_those_of_the_whole_zone(world, gpq, srec, tmp_path):
    """The page's tiles recipe: each part joins the tiles its bounding box touches; counts and sums add to the whole zone's."""
    import shutil

    import numpy as np
    import rasterio
    from rasterio.transform import from_bounds

    spark = world.spark
    from databricks.labs.gbx import register
    from databricks.labs.gbx.manager import register_sources

    try:
        spark.sql("SELECT st_geomfromtext('POINT (0 0)')").collect()
    except Exception as err:  # noqa: BLE001
        if os.environ.get("GBX_DBR_CLUSTER") == "1":
            raise
        pytest.skip(f"product ST functions are not available here: {err}")
    register(spark, only=["gbx_rst_retile", "gbx_rst_boundingbox", "gbx_rst_clip", "gbx_rst_stats_partial"])
    register_sources(spark, only=["gtiff_gbx"])
    width, height = 800, 400  # two tiles across at 512 pixels; the second zone crosses the tile edge at x = 1.56
    heights = np.random.default_rng(5).normal(300, 40, (height, width)).astype("float32")
    path = str(tmp_path / "zonal_dem.tif")
    with rasterio.open(path, "w", driver="GTiff", width=width, height=height, count=1, dtype="float32", crs="EPSG:4326",
                       transform=from_bounds(-1.0, -1.0, 3.0, 1.0, width, height)) as dst:  # fmt: skip
        dst.write(heights, 1)
    os.makedirs(gpq.volume + "/zonal", exist_ok=True)
    shutil.copyfile(path, gpq.volume + "/zonal/zonal_dem.tif")
    spark.read.format("gtiff_gbx").load(gpq.volume + "/zonal/zonal_dem.tif").createOrReplaceTempView("dem")
    zones = {1: _wavy_ring(0.0, 0.0, 0.8, 600), 2: _wavy_ring(1.56, 0.1, 0.8, 600)}
    rows = [(k, shapely.to_wkb(shapely.Polygon(r))) for k, r in zones.items()]
    spark.createDataFrame(rows, "geo_id INT, wkb BINARY").createOrReplaceTempView("zone_wkb")
    spark.sql(f"CREATE OR REPLACE TEMP VIEW features AS SELECT geo_id, st_geomfromwkb(wkb, {SRID}) AS geom FROM zone_wkb")
    table = f"{world.base}.zonal_dem_tiles"
    spark.sql(ex.TILES_SQL.replace("dem_tiles", table))
    assert spark.table(table).count() == 2
    parts = {r["geo_id"]: r for r in spark.sql(ex.ZONAL_TILES_SQL.replace("dem_tiles", table)).collect()}
    whole = {r["geo_id"]: r for r in spark.sql(ex.ZONAL_TILES_UNSPLIT_SQL.replace("dem_tiles", table)).collect()}
    n_parts = {r["geo_id"]: r["n"] for r in spark.sql(
        "SELECT f.geo_id, count(*) AS n FROM features f, LATERAL gbx_st_subdivide(st_asewkb(f.geom), 256) s GROUP BY f.geo_id").collect()}  # fmt: skip
    assert set(parts) == set(whole) == {1, 2}
    for gid, w in whole.items():
        p = parts[gid]
        assert n_parts[gid] > 1, "the zone was split"
        assert w["count"] > 1000
        assert p["count"] == w["count"], "no pixel is counted twice or lost"
        assert p["sum"] == pytest.approx(w["sum"], rel=1e-9)
        assert p["mean"] == pytest.approx(w["mean"], rel=1e-9)
        assert p["min"] == w["min"] and p["max"] == w["max"]
    srec("zonal_tiles_equal_whole", {k: {"parts": n_parts[k], "pixels": whole[k]["count"]} for k in whole}, True, suite="subdivide")
