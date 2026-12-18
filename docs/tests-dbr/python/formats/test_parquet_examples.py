"""Runs every example of docs/docs/formats/parquet.mdx on Databricks."""

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import parquet_examples as ex  # noqa: E402
from _helpers import footer_facts, logical_types  # noqa: E402

DOC_PATH = "/Volumes/main/geo/raw/roads_epsg/"


def test_read_files_sql(gpq):
    assert DOC_PATH in ex.READ_FILES_SQL  # the page shows this path; the test runs the same text on the fixtures
    df = gpq.spark.sql(ex.READ_FILES_SQL.replace(DOC_PATH, gpq.volume + "/raw/roads_epsg/"))
    assert df.schema["g"].dataType.simpleString() == "geometry(27700)" and df.count() == 12


def test_native_read_and_write(gpq):
    df = ex.native_read(gpq.spark, gpq.volume + "/raw/roads_epsg/")
    assert df.schema["g"].dataType.simpleString() == "geometry(27700)"
    out = gpq.volume + "/out/native"
    ex.native_write(df, out)
    assert logical_types(out)["g"][:2] == ("GEOMETRY", "EPSG:27700") and "geo" not in footer_facts(out).kv


def test_geobrix_round_trip(gpq):
    out = gpq.volume + "/out/round_trip"
    df = ex.geobrix_round_trip(gpq.spark, gpq.volume + "/raw/roads_projjson/", out)
    assert df.schema["g"].dataType.simpleString() == "geometry(27700)" and df.count() == 12
    assert "g_srid_proj" not in df.columns  # an exact code needs no CRS text in the file
    assert json.loads(footer_facts(out).kv["geo"])["version"] == "2.0.0"
