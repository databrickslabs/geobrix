"""GeoJSON tiles in tile tables, folders and series; refused by PMTiles."""

import datetime as dt
import gzip
import json
import os

import pytest

from databricks.labs.gbx.ds.tiles.merge import is_geojson, merge_geojson_blobs
from databricks.labs.gbx.pyvx import _geojson as G
from databricks.labs.gbx.tiles import functions as tf

pytestmark = pytest.mark.delta
UTC = dt.timezone.utc


def blob(lon, lat, k, z=0):
    return next(
        b for zz, x, y, b in G.pyramid_tiles(f"POINT ({lon} {lat})", {"k": k}, z, z)
    )


def test_merge_concatenates_features():
    out = json.loads(merge_geojson_blobs([blob(10, 10, 1), blob(20, 20, 2)]))
    assert out["type"] == "FeatureCollection"
    assert [f["properties"]["k"] for f in out["features"]] == [1, 2]


def test_merge_keeps_gzip_and_reads_pretty_json():
    gz = merge_geojson_blobs(
        [gzip.compress(blob(10, 10, 1)), gzip.compress(blob(20, 20, 2))]
    )
    assert gz[:2] == b"\x1f\x8b"
    assert [
        f["properties"]["k"] for f in json.loads(gzip.decompress(gz))["features"]
    ] == [1, 2]
    pretty = json.dumps(
        {
            "type": "FeatureCollection",
            "features": [{"type": "Feature", "properties": {"k": 3}, "geometry": None}],
        },
        indent=1,
    ).encode()
    out = json.loads(merge_geojson_blobs([blob(10, 10, 1), pretty]))
    assert [f["properties"]["k"] for f in out["features"]] == [1, 3]


def test_is_geojson_looks_through_white_space_only():
    assert is_geojson(blob(1, 1, 1)) and is_geojson(b' \n{"type":"FeatureCollection"}')
    assert not is_geojson(b"\x1a\x05hello") and not is_geojson(b"")


def test_table_merges_rows_of_one_tile_and_folder_writes_geojson(spark, tmp_path):
    name = f"gj_{os.getpid()}"
    df = spark.createDataFrame(
        [(0, 0, 0, blob(10, 10, 1)), (0, 0, 0, blob(20, 20, 2))],
        "z INT, x INT, y INT, tile BINARY",
    )
    tf.gbx_tiles_write(df, name, mode="overwrite")
    try:
        props = {
            r["key"]: r["value"]
            for r in spark.sql(f"SHOW TBLPROPERTIES {name}").collect()
        }
        assert props["gbx.tiles.tile_type"] == "geojson"
        tf.gbx_tiles_to_folder(
            spark, name, str(tmp_path / "f"), tileCompression="gzip", catalog="tilejson"
        )
        fc = json.loads(
            gzip.decompress((tmp_path / "f" / "0" / "0" / "0.geojson").read_bytes())
        )
        assert len(fc["features"]) == 2
        assert json.load(open(tmp_path / "f" / "tilejson.json"))["tiles"] == [
            "{z}/{x}/{y}.geojson"
        ]
        with pytest.raises(Exception, match="GeoJSON.*Fix: encode MVT for PMTiles"):
            tf.gbx_tiles_to_pmtiles(spark, name, str(tmp_path / "a.pmtiles"))
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_gzip_geojson_table_is_geojson(spark):
    name = f"gjz_{os.getpid()}"
    df = spark.createDataFrame(
        [(0, 0, 0, gzip.compress(blob(10, 10, 1)))], "z INT, x INT, y INT, tile BINARY"
    )
    tf.gbx_tiles_write(df, name, mode="overwrite")
    try:
        props = {
            r["key"]: r["value"]
            for r in spark.sql(f"SHOW TBLPROPERTIES {name}").collect()
        }
        assert props["gbx.tiles.tile_type"] == "geojson"
        assert props["gbx.tiles.tile_compression"] == "gzip"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_geojson_folder_series(spark, tmp_path):
    from databricks.labs.gbx import manager

    manager.register_sources(spark, only=["xyz_gbx", "pmtiles_gbx"])
    h0 = dt.datetime(2026, 6, 1, tzinfo=UTC)
    rows = [
        (h0 + dt.timedelta(hours=h), 0, 0, 0, blob(10 + h, 10, h)) for h in range(3)
    ]
    df = spark.createDataFrame(rows, "t TIMESTAMP, z INT, x INT, y INT, bytes BINARY")
    (
        df.write.format("xyz_gbx")
        .mode("append")
        .option("timeCol", "t")
        .option("period", "PT1H")
        .save(str(tmp_path / "s"))
    )
    doc = json.load(open(tmp_path / "s" / "tilejson.json"))
    assert (
        doc["tiles"] == ["{time}/{z}/{x}/{y}.geojson"]
        and len(doc["time"]["tokens"]) == 3
    )
    assert (tmp_path / "s" / "20260601T00Z" / "0" / "0" / "0.geojson").is_file()
    with pytest.raises(Exception, match="GeoJSON.*Fix:"):
        (
            df.write.format("pmtiles_gbx")
            .mode("overwrite")
            .option("timeCol", "t")
            .save(str(tmp_path / "p"))
        )


def test_single_pmtiles_writer_refuses_geojson(spark, tmp_path):
    from databricks.labs.gbx import manager

    manager.register_sources(spark, only=["pmtiles_gbx"])
    df = spark.createDataFrame(
        [(0, 0, 0, blob(10, 10, 1))], "z INT, x INT, y INT, bytes BINARY"
    )
    with pytest.raises(Exception, match="GeoJSON.*Fix: encode MVT for PMTiles"):
        df.write.format("pmtiles_gbx").mode("overwrite").save(
            str(tmp_path / "one.pmtiles")
        )
