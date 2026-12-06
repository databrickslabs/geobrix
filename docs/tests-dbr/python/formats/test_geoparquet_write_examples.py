"""Runs every example of docs/docs/writers/geoparquet.mdx on Databricks and checks the files it writes."""

import json
import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
import geoparquet_write_examples as ex  # noqa: E402
from _helpers import footer_facts, int64_ranges, logical_types  # noqa: E402

from databricks.labs.gbx.geoparquet import GeoParquetError, gbx_geoparquet_read, gbx_geoparquet_write  # noqa: E402
from databricks.labs.gbx.geoparquet._patch import geometry_type_name  # noqa: E402


def _roads(gpq, name="roads", srid=27700):
    table = f"{gpq.catalog}.{gpq.schema}.{name}"
    pts = {27700: ("POINT (530000 180000)", "LINESTRING (530000 180000, 531000 181000)",
                   "POLYGON ((530000 180000, 531000 180000, 531000 181000, 530000 180000))"),
           4326: ("POINT (-0.12 51.5)", "LINESTRING (-0.12 51.5, -0.11 51.51)",
                  "POLYGON ((-0.12 51.5, -0.11 51.5, -0.11 51.51, -0.12 51.5))")}[srid]  # fmt: skip
    gpq.spark.sql(
        f"CREATE OR REPLACE TABLE {table} AS SELECT id, kind, st_geomfromwkt(w, {srid}) AS geometry FROM VALUES "
        f"(1, 'a', '{pts[0]}'), (2, 'b', '{pts[1]}'), (3, 'c', '{pts[2]}') t(id, kind, w)"
    )
    return table


def _geo(out):
    return json.loads(footer_facts(out).kv["geo"])


def _simple(df, name="geometry"):
    return df.schema[name].dataType.simpleString()


def test_write_table(gpq):
    out = gpq.volume + "/out/roads_20"
    result = ex.write_table(gpq.spark, _roads(gpq), out)
    assert (result["version"], result["rows"]) == ("2.0.0", 3) and result["files"] >= 1
    geo = _geo(out)
    col = geo["columns"]["geometry"]
    assert geo["version"] == "2.0.0" and col["crs"]["id"]["code"] == 27700 and "covering" in col
    assert logical_types(out)["geometry"][:2] == ("GEOMETRY", "EPSG:27700")
    native = gpq.spark.read.parquet(out)
    assert _simple(native) == "geometry(27700)" and native.count() == 3
    back = gbx_geoparquet_read(gpq.spark, out)
    assert _simple(back) == "geometry(27700)" and "geometry_srid_proj" not in back.columns


def test_write_version_11(gpq):
    out = gpq.volume + "/out/roads_11"
    ex.write_version_11(gpq.spark, gpq.spark.table(_roads(gpq, "roads11")), out)
    assert _geo(out)["version"] == "1.1.0" and "geometry" not in logical_types(out)  # BINARY: no logical type
    assert _geo(out)["columns"]["geometry"]["crs"]["id"]["code"] == 27700  # only the geo key holds the CRS
    back = gbx_geoparquet_read(gpq.spark, out)
    assert _simple(back) == "geometry(27700)" and back.count() == 3


def test_write_arcgis(gpq):
    out = gpq.volume + "/out/roads_arcgis"
    result = ex.write_arcgis(gpq.spark, gpq.spark.table(_roads(gpq, "roads_arcgis")).where("kind = 'c'"), out)
    assert result["version"] == "1.1.0"
    facts = footer_facts(out)
    assert {c.codec for c in facts.chunks} == {"SNAPPY"} and "bbox" not in [n.name for n in facts.top_level]
    assert not [r for r in ex.evaluate_arcgis(gpq.spark, out).collect() if r["check"].startswith("arcgis_")]


def test_arcgis_refuses_what_it_cannot_open(gpq):
    table = _roads(gpq, "roads_arcgis_bad")
    out = gpq.volume + "/out/roads_arcgis_bad"
    with pytest.raises(GeoParquetError, match="Fix:"):  # three geometry types
        gbx_geoparquet_write(gpq.spark, table, out, profile="arcgis")
    with pytest.raises(GeoParquetError, match="Fix:"):  # zstd
        gbx_geoparquet_write(gpq.spark, gpq.spark.table(table).where("kind = 'c'"), out, profile="arcgis",
                             compression="zstd")  # fmt: skip
    with pytest.raises(GeoParquetError, match="Fix:"):  # a DATE column
        df = gpq.spark.table(table).where("kind = 'c'").selectExpr("*", "current_date() AS d")
        gbx_geoparquet_write(gpq.spark, df, out, profile="arcgis")
    assert not os.path.isdir(out) or not os.listdir(out)


def _spread(gpq, name="spread"):
    """Nine points about 0.5 degrees apart, so every row sits in its own quadbin cell at zoom 12."""
    table = f"{gpq.catalog}.{gpq.schema}.{name}"
    gpq.spark.sql(
        f"CREATE OR REPLACE TABLE {table} AS SELECT CAST(id AS INT) AS id, st_geomfromwkt("
        "concat('POINT (', CAST(id * 0.5 - 2 AS STRING), ' ', CAST(50 + id * 0.3 AS STRING), ')'), 4326) AS geometry "
        "FROM range(9)"
    )
    return table


def test_write_sorted_by_cell(gpq):
    table = _spread(gpq)
    out = gpq.volume + "/out/roads_cells"
    result = ex.write_sorted_by_cell(gpq.spark, table, out)
    assert result["rows"] == 9
    assert _simple(gbx_geoparquet_read(gpq.spark, out)) == "geometry(4326)"
    assert set(gpq.spark.read.parquet(out).columns) == {"id", "geometry", "cell", "bbox"}  # every column is kept


def test_sorted_by_cell_gives_part_files_with_disjoint_cell_ranges(gpq):
    import databricks.labs.gbx as gbx
    from pyspark.sql import functions as F

    gbx.register(gpq.spark)  # registers gbx_quadbin_pointascell
    df = gpq.spark.table(_spread(gpq, "spread2")).withColumn(
        "cell", F.expr("gbx_quadbin_pointascell(st_x(geometry), st_y(geometry), 12)"))  # fmt: skip
    out = gpq.volume + "/out/cells_split"
    result = gbx_geoparquet_write(gpq.spark, df, out, sort_col="cell", max_records_per_file=2)
    assert result["files"] >= 2
    ranges = int64_ranges(out, "cell")
    assert all(a_max <= b_min for (_, a_max), (b_min, _) in zip(ranges, ranges[1:])), ranges


def test_geo_statistics_by_version(gpq, rec):
    table = _roads(gpq, "roads_stats")
    box = [530000.0, 180000.0, 531000.0, 181000.0]
    out20 = gpq.volume + "/out/stats_20"
    gbx_geoparquet_write(gpq.spark, table, out20)
    col = _geo(out20)["columns"]["geometry"]
    assert col["bbox"] == box
    # the types come from the file's own statistics: DBR 18 and DBR 19 write them, Serverless environment 6 writes the
    # bbox only, and the geo key then holds an empty list (GeoParquet: any type)
    stats_types = {c for ch in footer_facts(out20).chunks_of("geometry") for c in ch.geo_types}
    assert col["geometry_types"] == [geometry_type_name(c) for c in sorted(stats_types)]
    rec("i22_geo_types_in_statistics", sorted(stats_types), ok=True)
    out11 = gpq.volume + "/out/stats_11"
    gbx_geoparquet_write(gpq.spark, table, out11, version="1.1")
    assert _geo(out11)["columns"]["geometry"]["bbox"] == box  # from the covering column
    out11n = gpq.volume + "/out/stats_11_nobbox"
    gbx_geoparquet_write(gpq.spark, table, out11n, version="1.1", bbox=False)
    assert "bbox" not in _geo(out11n)["columns"]["geometry"]


def test_geography_has_no_types_and_no_bbox_in_2_0(gpq):
    df = gpq.spark.sql("SELECT 1 AS id, st_geogfromwkt('POINT (1 2)') AS geog")
    out = gpq.volume + "/out/geog"
    gbx_geoparquet_write(gpq.spark, df, out)
    col = _geo(out)["columns"]["geog"]
    assert col["geometry_types"] == [] and "bbox" not in col


def test_crs_per_srid_in_the_file_and_in_the_geo_key(gpq):
    df = gpq.spark.sql(
        "SELECT st_geomfromwkt('POINT (1 2)', 4326) AS g4326, st_geomfromwkt('POINT (1 2)', 4269) AS g4269, "
        "st_geomfromwkt('POINT (1 2)', 4267) AS g4267, st_geomfromwkt('POINT (1 2)', 102100) AS g102100"
    )
    out = gpq.volume + "/out/crs_per_srid"
    gbx_geoparquet_write(gpq.spark, df, out)
    lt = logical_types(out)
    cols = _geo(out)["columns"]
    for name, logical, authority, code in (("g4326", "OGC:CRS84", "OGC", "CRS84"), ("g4269", "OGC:CRS83", "OGC", "CRS83"),
                                           ("g4267", "OGC:CRS27", "OGC", "CRS27"), ("g102100", "ESRI:102100", "ESRI", 102100)):  # fmt: skip
        assert lt[name][:2] == ("GEOMETRY", logical)
        assert cols[name]["crs"]["id"] == {"authority": authority, "code": code}
    assert "bbox" in [n.name for n in footer_facts(out).top_level] and "g4269_bbox" in [
        n.name for n in footer_facts(out).top_level]  # fmt: skip


def test_arcgis_accepts_a_polygon_multipolygon_mix_and_refuses_a_collection(gpq):
    ok = gpq.spark.sql("SELECT st_geomfromwkt(w, 4326) AS g FROM VALUES ('POLYGON ((0 0, 1 0, 1 1, 0 0))'), "
                       "('MULTIPOLYGON (((0 0, 1 0, 1 1, 0 0)), ((5 5, 6 5, 6 6, 5 5)))') t(w)")  # fmt: skip
    gbx_geoparquet_write(gpq.spark, ok, gpq.volume + "/out/arcgis_poly", profile="arcgis")
    bad = gpq.spark.sql("SELECT st_geomfromwkt('GEOMETRYCOLLECTION (POINT (1 2))', 4326) AS g")
    with pytest.raises(GeoParquetError, match="collection.*Fix:"):
        gbx_geoparquet_write(gpq.spark, bad, gpq.volume + "/out/arcgis_gc", profile="arcgis")
    zero = gpq.spark.sql("SELECT st_geomfromwkt('POINT (1 2)', 0) AS g")
    with pytest.raises(GeoParquetError, match="SRID 0.*Fix:"):
        gbx_geoparquet_write(gpq.spark, zero, gpq.volume + "/out/arcgis_srid0", profile="arcgis")


def test_non_planar_edges_need_a_geography_type_and_version_2(gpq):
    src = gbx_geoparquet_read(gpq.spark, gpq.fixtures + "/b_geog_vincenty.parquet")  # GEOMETRY(4326), edges vincenty
    out = gpq.volume + "/out/vincenty_back"
    gbx_geoparquet_write(gpq.spark, src, out)
    assert logical_types(out)["g"][0] == "GEOGRAPHY" and logical_types(out)["g"][2] == 1  # VINCENTY is kept
    with pytest.raises(GeoParquetError, match="1.1.*Fix:"):
        gbx_geoparquet_write(gpq.spark, src, gpq.volume + "/out/vincenty_11", version="1.1")


def test_write_time_travel(gpq):
    table = _roads(gpq, "roads_tt")
    gpq.spark.sql(f"DELETE FROM {table} WHERE id = 3")
    assert gpq.spark.table(table).count() == 2
    out = gpq.volume + "/out/roads_v0"
    result = ex.write_time_travel(gpq.spark, table, out)
    assert result["rows"] == 3
    assert sorted(r["id"] for r in gpq.spark.read.parquet(out).select("id").collect()) == [1, 2, 3]  # the deleted row is back


def test_geometry_any_is_refused_before_any_write(gpq):
    df = gpq.spark.sql(
        "SELECT st_geomfromwkt('POINT (1 2)', 4326) AS g UNION ALL SELECT st_geomfromwkt('POINT (1 2)', 3857) AS g"
    )
    out = gpq.volume + "/out/any"
    with pytest.raises(GeoParquetError, match="GEOMETRY\\(ANY\\).*Fix:"):
        gbx_geoparquet_write(gpq.spark, df, out)
    assert not os.path.isdir(out)


def test_a_cloud_uri_is_refused(gpq):
    with pytest.raises(GeoParquetError, match="Fix:"):
        gbx_geoparquet_write(gpq.spark, _roads(gpq, "roads_cloud"), "s3://bucket/roads")


def test_overwrite_replaces_parquet_files_and_keeps_the_rest(gpq):
    table = _roads(gpq, "roads_over")
    out = gpq.volume + "/out/roads_over"
    gbx_geoparquet_write(gpq.spark, table, out)
    Path(out, "README.txt").write_text("keep me")
    with pytest.raises(GeoParquetError, match="Fix:"):  # the default mode refuses a folder that holds files
        gbx_geoparquet_write(gpq.spark, table, out)
    result = gbx_geoparquet_write(gpq.spark, table, out, mode="overwrite")
    assert Path(out, "README.txt").read_text() == "keep me"
    assert any("kept 1 files" in n for n in result["notes"])
    # Spark's reader opens every file of a folder, README.txt included; the part files are the Parquet ones
    assert gpq.spark.read.option("pathGlobFilter", "*.parquet").parquet(out).count() == 3  # no duplicates from old parts


def test_a_delta_path_is_a_source_and_a_delta_folder_is_not_a_destination(gpq):
    delta = gpq.volume + "/delta/roads"
    gpq.spark.table(_roads(gpq, "roads_delta")).write.format("delta").mode("overwrite").save(delta)
    result = gbx_geoparquet_write(gpq.spark, delta, gpq.volume + "/out/from_delta_path")
    assert result["rows"] == 3
    for mode in ("errorifexists", "overwrite"):
        with pytest.raises(GeoParquetError, match="_delta_log.*Fix:"):
            gbx_geoparquet_write(gpq.spark, delta, delta, mode=mode)


def test_srid0_text_round_trips(gpq):
    """A GEOMETRY(0) column with CRS text: the file holds the PROJJSON; Spark alone opens it as GEOMETRY(0) without the
    CRS (measured on DBR 18, DBR 19 and Serverless environment 6), GeoBrix restores the CRS."""
    src = gbx_geoparquet_read(gpq.spark, gpq.fixtures + "/b_geom_projjson_27700_id.parquet")
    df = src.selectExpr("id", "kind", "st_setsrid(g, 0) AS g", "g_srid_proj")  # SRID 0, the text in g_srid_proj
    out = gpq.volume + "/out/srid0"
    result = gbx_geoparquet_write(gpq.spark, df, out)
    assert any("PROJJSON" in n for n in result["notes"])
    assert logical_types(out)["g"][1].startswith("{") and _geo(out)["columns"]["g"]["crs"]["type"] == "ProjectedCRS"
    assert _simple(gpq.spark.read.parquet(out), "g") == "geometry(0)"
    back = gbx_geoparquet_read(gpq.spark, out)
    assert _simple(back, "g") == "geometry(27700)" and "g_srid_proj" in back.columns
