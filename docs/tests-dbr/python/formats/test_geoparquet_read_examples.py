"""Runs every example of docs/docs/readers/geoparquet.mdx on Databricks."""

import contextlib
import io
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
import geoparquet_read_examples as ex  # noqa: E402
from _helpers import copy_tree  # noqa: E402

from databricks.labs.gbx.geoparquet import GeoParquetError, gbx_geoparquet_read, reader  # noqa: E402


def _types(df):
    return {f.name: f.dataType.simpleString() for f in df.schema.fields}


def test_read_default(gpq):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df = ex.read_default(gpq.spark, gpq.volume + "/raw/roads_projjson/")
    assert buf.getvalue().strip() == ex.READ_DEFAULT_output.strip()
    assert df.count() == 12 and df.schema["g"].metadata["geoparquet"]["encoding"] == "WKB"
    assert df.select("g_srid_proj").distinct().count() == 1  # one PROJJSON text on every row


def test_read_to_4326(gpq):
    df = ex.read_to_4326(gpq.spark, gpq.volume + "/raw/roads_projjson/")
    assert _types(df)["g"] == "geometry(4326)" and "g_srid_proj" not in df.columns
    lon, lat = df.selectExpr("st_x(g)", "st_y(g)").where("kind = 'point'").first()
    assert -0.2 < lon < 0.0 and 51.4 < lat < 51.6


def test_read_with_options(gpq):
    path = gpq.fixtures + "/b_gpq11_projjson_27700_bbox.parquet"
    assert "g_srid_proj" in gbx_geoparquet_read(gpq.spark, path).columns  # the defaults keep both columns
    assert "bbox" in gbx_geoparquet_read(gpq.spark, path).columns
    assert ex.read_with_options(gpq.spark, path).columns == ["id", "kind", "g"]


def test_read_with_source_crs(gpq):
    df = ex.read_with_source_crs(gpq.spark, gpq.fixtures + "/b_geom_crs_empty.parquet")
    assert _types(df)["g"] == "geometry(4326)"


def test_read_source_crs_by_column(gpq):
    df = ex.read_source_crs_by_column(gpq.spark, gpq.fixtures + "/b_geom_crs_empty.parquet")
    assert _types(df)["g"] == "geometry(4326)"


def test_empty_crs_without_source_crs_loads_as_srid_0_with_a_warning(gpq):
    with pytest.warns(RuntimeWarning, match="GEOMETRY\\(0\\)"):
        df = gbx_geoparquet_read(gpq.spark, gpq.fixtures + "/b_geom_crs_empty.parquet")
    assert _types(df)["g"] == "geometry(0)"


def test_read_geography(gpq):
    assert _types(ex.read_geography(gpq.spark, gpq.fixtures + "/b_geog_spherical.parquet"))["g"] == "geography(4326)"
    default = gbx_geoparquet_read(gpq.spark, gpq.fixtures + "/b_geog_spherical.parquet")
    assert _types(default)["g"] == "geometry(4326)"
    assert default.schema["g"].metadata["geoparquet"]["edges"] == "spherical"


def test_geography_with_other_edges_warns_and_keeps_the_edges(gpq):
    with pytest.warns(RuntimeWarning, match="(?i)spherical"):
        df = gbx_geoparquet_read(gpq.spark, gpq.fixtures + "/b_geog_vincenty.parquet", as_geography=True)
    assert _types(df)["g"] == "geography(4326)"
    plain = gbx_geoparquet_read(gpq.spark, gpq.fixtures + "/b_geog_vincenty.parquet")
    assert plain.schema["g"].metadata["geoparquet"]["edges"] == "vincenty"


def test_evaluate_first(gpq):
    rows = ex.evaluate_first(gpq.spark, gpq.volume + "/raw/roads_projjson/").collect()
    assert rows[-1]["check"] == "verdict" and rows[-1]["message"].startswith("GEOBRIX: ")
    native = ex.evaluate_first(gpq.spark, gpq.volume + "/raw/roads_epsg/").collect()
    assert native[-1]["message"].startswith("NATIVE: ")


def test_a_folder_that_disagrees_on_the_crs_is_refused_even_with_source_crs(gpq):
    two = gpq.volume + "/raw/two_crs"
    copy_tree(Path(__file__).parent / "fixtures" / "folders" / "two_crs", two)
    with pytest.raises(GeoParquetError, match="Fix:"):
        gbx_geoparquet_read(gpq.spark, two)
    with pytest.raises(GeoParquetError, match="Fix:"):
        gbx_geoparquet_read(gpq.spark, two, source_crs="EPSG:27700")
    assert gbx_geoparquet_read(gpq.spark, two, filter_regex=".*/a.parquet").count() == 1


def test_to_crs_refuses_a_text_target(gpq):
    path = gpq.fixtures + "/b_geom_epsg_27700.parquet"
    with pytest.raises(GeoParquetError, match="Fix:"):
        gbx_geoparquet_read(gpq.spark, path, to_crs='{"type": "GeographicCRS"}')


def test_option_keys_are_camel_case_strings(gpq):
    path = gpq.fixtures + "/b_geom_epsg_27700.parquet"
    df = reader(gpq.spark).option("toCrs", "4326").load(path)
    assert _types(df)["g"] == "geometry(4326)"
    with pytest.raises(GeoParquetError, match="Fix:"):
        reader(gpq.spark).option("to_crs", "4326")


def test_stream_folder(gpq):
    table = f"{gpq.catalog}.{gpq.schema}.roads_stream"
    ex.stream_folder(gpq.spark, gpq.volume + "/raw/roads_projjson/", gpq.volume + "/chk/roads", table)
    t = gpq.spark.table(table)
    assert t.count() == 12 and t.schema["g"].dataType.simpleString() == "geometry(27700)"


def test_stream_of_an_empty_folder_is_refused(gpq):
    import os

    empty = gpq.volume + "/raw/nothing_yet"
    os.makedirs(empty, exist_ok=True)
    with pytest.raises(GeoParquetError, match="Fix:"):
        gbx_geoparquet_read(gpq.spark, empty, stream=True)
