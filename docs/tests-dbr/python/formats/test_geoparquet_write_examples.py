"""Runs every example of docs/docs/writers/geoparquet.mdx on Databricks and checks the files it writes."""

import json
import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
import geoparquet_write_examples as ex  # noqa: E402
from _helpers import footer_facts, logical_types  # noqa: E402

from databricks.labs.gbx.geoparquet import GeoParquetError, gbx_geoparquet_read, gbx_geoparquet_write  # noqa: E402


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
    assert _geo(out)["version"] == "1.1.0" and "geometry" not in logical_types(out)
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


def test_write_sorted_by_cell(gpq):
    table = _roads(gpq, "roads_4326", srid=4326)
    out = gpq.volume + "/out/roads_cells"
    result = ex.write_sorted_by_cell(gpq.spark, table, out)
    assert result["rows"] == 3
    assert _simple(gbx_geoparquet_read(gpq.spark, out)) == "geometry(4326)"
    assert "cell" in gpq.spark.read.parquet(out).columns


def test_write_time_travel(gpq):
    table = _roads(gpq, "roads_tt")
    gpq.spark.sql(f"DELETE FROM {table} WHERE id = 3")
    assert gpq.spark.table(table).count() == 2
    result = ex.write_time_travel(gpq.spark, table, gpq.volume + "/out/roads_v0")
    assert result["rows"] == 3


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
    assert gpq.spark.read.parquet(out).count() == 3  # no duplicate rows from the old parts


def test_a_delta_path_is_a_source_and_a_delta_folder_is_not_a_destination(gpq):
    delta = gpq.volume + "/delta/roads"
    gpq.spark.table(_roads(gpq, "roads_delta")).write.format("delta").mode("overwrite").save(delta)
    result = gbx_geoparquet_write(gpq.spark, delta, gpq.volume + "/out/from_delta_path")
    assert result["rows"] == 3
    for mode in ("errorifexists", "overwrite"):
        with pytest.raises(GeoParquetError, match="_delta_log.*Fix:"):
            gbx_geoparquet_write(gpq.spark, delta, delta, mode=mode)


def test_srid0_text_round_trips(gpq):
    """A GEOMETRY(0) column with CRS text: the file holds the PROJJSON; Spark alone refuses it, GeoBrix reads it."""
    src = gbx_geoparquet_read(gpq.spark, gpq.fixtures + "/b_geom_projjson_27700_id.parquet")
    df = src.selectExpr("id", "kind", "st_setsrid(g, 0) AS g", "g_srid_proj")  # SRID 0, the text in g_srid_proj
    out = gpq.volume + "/out/srid0"
    result = gbx_geoparquet_write(gpq.spark, df, out)
    assert any("PROJJSON" in n for n in result["notes"])
    assert logical_types(out)["g"][1].startswith("{") and _geo(out)["columns"]["g"]["crs"]["type"] == "ProjectedCRS"
    with pytest.raises(Exception, match="INVALID_CRS_VALUE"):
        gpq.spark.read.parquet(out).schema
    back = gbx_geoparquet_read(gpq.spark, out)
    assert _simple(back, "g") == "geometry(27700)" and "g_srid_proj" in back.columns
