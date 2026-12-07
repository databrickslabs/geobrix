"""gbx_tiles_write / gbx_tiles_tilejson on a local Delta session."""

import gzip
import json

import pytest
from pmtiles.tile import zxy_to_tileid

from databricks.labs.gbx.tiles._write import table_properties
from databricks.labs.gbx.tiles.errors import TileTableError
from databricks.labs.gbx.tiles.functions import gbx_tiles_tilejson, gbx_tiles_write

pytestmark = pytest.mark.delta
PNG = b"\x89PNG\r\n\x1a\n" + bytes(16)
DAY = "day STRING, z INT, x INT, y INT, bytes BINARY"


def _frame(spark, rows, schema="z INT, x INT, y INT, bytes BINARY"):
    return spark.createDataFrame(rows, schema)


def _mvt(name, k, xy=10):
    from databricks.labs.gbx.pyvx._mvt import encode_layer

    return encode_layer(
        [{"geometry": f"POINT ({xy} {xy})", "properties": {"k": k}}], name
    )


def test_overwrite_creates_the_contract(spark_delta):
    t = "default.tt_png"
    gbx_tiles_write(_frame(spark_delta, [(0, 0, 0, PNG), (1, 1, 0, PNG)]), t)
    rows = spark_delta.table(t).orderBy("tile_id").collect()
    assert [r.tile_id for r in rows] == [zxy_to_tileid(0, 0, 0), zxy_to_tileid(1, 1, 0)]
    assert spark_delta.table(t).columns[:5] == ["tile_id", "z", "x", "y", "tile"]
    props = {
        r.key: r.value for r in spark_delta.sql(f"SHOW TBLPROPERTIES {t}").collect()
    }
    assert props["gbx.tiles.tile_type"] == "png" and props["gbx.tiles.maxzoom"] == "1"
    assert props["delta.enableChangeDataFeed"] == "true"
    detail = spark_delta.sql(f"DESCRIBE DETAIL {t}").first()
    assert list(detail.clusteringColumns) == ["tile_id"]
    tj = gbx_tiles_tilejson(spark_delta, t, tiles_url="u/{z}/{x}/{y}.png")
    assert tj["maxzoom"] == 1 and tj["tiles"] == ["u/{z}/{x}/{y}.png"]
    # bounds are the tiles at the top zoom: the z1 tile (1, 0) is the north-east quadrant
    assert tj["bounds"][0] == pytest.approx(0.0) and tj["bounds"][2] == pytest.approx(
        180.0
    )
    assert tj["bounds"][1] == pytest.approx(0.0) and tj["bounds"][3] > 80.0
    spark_delta.sql(f"DROP TABLE {t}")


def test_bigint_zxy_cast(spark_delta):
    t = "default.tt_big"
    gbx_tiles_write(
        _frame(
            spark_delta, [(2, 3, 1, PNG)], "z BIGINT, x BIGINT, y BIGINT, bytes BINARY"
        ),
        t,
    )
    assert spark_delta.table(t).schema["z"].dataType.simpleString() == "int"
    spark_delta.sql(f"DROP TABLE {t}")


def test_raster_duplicates_refused(spark_delta):
    with pytest.raises(TileTableError, match="duplicate") as err:
        gbx_tiles_write(
            _frame(spark_delta, [(1, 0, 0, PNG), (1, 0, 0, PNG)]), "default.tt_dup"
        )
    assert "Fix:" in str(err.value) and "1/0/0" in str(err.value)
    assert not spark_delta.catalog.tableExists("default.tt_dup")


def test_out_of_range_refused(spark_delta):
    with pytest.raises(TileTableError, match="out of range") as err:
        gbx_tiles_write(_frame(spark_delta, [(1, 2, 0, PNG)]), "default.tt_oor")
    assert "1/2/0" in str(err.value)


def test_merge_with_time_key_replaces_only_that_slice(spark_delta):
    t = "default.tt_time"
    gbx_tiles_write(
        spark_delta.createDataFrame([("d1", 0, 0, 0, PNG), ("d2", 0, 0, 0, PNG)], DAY),
        t,
        time_col="day",
    )
    assert spark_delta.table(t).columns == ["day", "tile_id", "z", "x", "y", "tile"]
    new = PNG + b"new"
    gbx_tiles_write(
        spark_delta.createDataFrame([("d2", 0, 0, 0, new)], DAY),
        t,
        time_col="day",
        mode="merge",
    )
    got = {r.day: bytes(r.tile) for r in spark_delta.table(t).collect()}
    assert got == {"d1": PNG, "d2": new}
    spark_delta.sql(f"DROP TABLE {t}")


def test_append_refuses_existing_keys_and_other_key_shape(spark_delta):
    t = "default.tt_app"
    gbx_tiles_write(_frame(spark_delta, [(0, 0, 0, PNG)]), t)
    with pytest.raises(TileTableError, match="already"):
        gbx_tiles_write(_frame(spark_delta, [(0, 0, 0, PNG)]), t, mode="append")
    with pytest.raises(TileTableError, match="time_col"):
        gbx_tiles_write(
            spark_delta.createDataFrame([("d", 1, 0, 0, PNG)], DAY),
            t,
            mode="append",
            time_col="day",
        )
    spark_delta.sql(f"DROP TABLE {t}")


def test_mvt_duplicates_merge_layers(spark_delta):
    import mapbox_vector_tile

    a, b = _mvt("a", 1), _mvt("b", 2, 20)
    t = "default.tt_mvt"
    gbx_tiles_write(_frame(spark_delta, [(3, 1, 1, a), (3, 1, 1, b), (3, 2, 1, a)]), t)
    rows = {(r.z, r.x, r.y): bytes(r.tile) for r in spark_delta.table(t).collect()}
    assert len(rows) == 2
    assert set(mapbox_vector_tile.decode(rows[(3, 1, 1)])) == {"a", "b"}
    assert rows[(3, 2, 1)] == a  # a key without duplicates is stored as given
    assert table_properties(spark_delta, t)["gbx.tiles.tile_type"] == "mvt"
    spark_delta.sql(f"DROP TABLE {t}")


def test_tile_type_contradiction_refused(spark_delta):
    with pytest.raises(TileTableError, match="tile_type"):
        gbx_tiles_write(
            _frame(spark_delta, [(0, 0, 0, PNG)]), "default.tt_tt", tile_type="mvt"
        )


def test_gzip_mvt_sets_compression(spark_delta):
    t = "default.tt_gz"
    gbx_tiles_write(_frame(spark_delta, [(0, 0, 0, gzip.compress(_mvt("a", 1)))]), t)
    assert table_properties(spark_delta, t)["gbx.tiles.tile_compression"] == "gzip"
    with pytest.raises(TileTableError, match="tile_compression"):
        gbx_tiles_write(
            _frame(spark_delta, [(0, 0, 0, gzip.compress(_mvt("a", 1)))]),
            "default.tt_gz2",
            tile_compression="none",
        )
    spark_delta.sql(f"DROP TABLE {t}")


def test_mixed_payload_types_refused(spark_delta):
    with pytest.raises(TileTableError, match="mixed"):
        gbx_tiles_write(
            _frame(spark_delta, [(1, 0, 0, PNG), (1, 1, 0, _mvt("a", 1))]),
            "default.tt_mixed",
        )


def test_callers_tile_id_is_recomputed_and_other_columns_dropped(spark_delta):
    t = "default.tt_tid"
    df = spark_delta.createDataFrame(
        [(999, "junk", 1, 1, 0, PNG)],
        "tile_id BIGINT, extra STRING, z INT, x INT, y INT, bytes BINARY",
    )
    gbx_tiles_write(df, t)
    got = spark_delta.table(t)
    assert got.columns == ["tile_id", "z", "x", "y", "tile"]
    assert got.first().tile_id == zxy_to_tileid(1, 1, 0)
    spark_delta.sql(f"DROP TABLE {t}")


def test_tileset_and_time_column_order_and_clustering(spark_delta):
    t = "default.tt_ts"
    df = spark_delta.createDataFrame(
        [("roads", "d1", 0, 0, 0, PNG)],
        "ts STRING, day STRING, z INT, x INT, y INT, bytes BINARY",
    )
    gbx_tiles_write(df, t, tileset_col="ts", time_col="day", metadata={"name": "n"})
    assert spark_delta.table(t).columns == [
        "ts",
        "day",
        "tile_id",
        "z",
        "x",
        "y",
        "tile",
    ]
    detail = spark_delta.sql(f"DESCRIBE DETAIL {t}").first()
    assert list(detail.clusteringColumns) == ["ts", "day", "tile_id"]
    assert gbx_tiles_tilejson(spark_delta, t)["name"] == "n"
    spark_delta.sql(f"DROP TABLE {t}")


def test_append_extends_zoom_and_bounds(spark_delta):
    t = "default.tt_ext"
    gbx_tiles_write(_frame(spark_delta, [(1, 0, 0, PNG)]), t)
    gbx_tiles_write(_frame(spark_delta, [(2, 3, 3, PNG)]), t, mode="append")
    props = table_properties(spark_delta, t)
    assert props["gbx.tiles.minzoom"] == "1" and props["gbx.tiles.maxzoom"] == "2"
    # the new bounds are the z2 tile (3, 3): the south-east corner of the map
    west, south, east, north = json.loads(props["gbx.tiles.bounds"])
    assert (
        west == pytest.approx(90.0)
        and east == pytest.approx(180.0)
        and north < 0
        and south < -80
    )
    assert spark_delta.table(t).count() == 2
    spark_delta.sql(f"DROP TABLE {t}")


def test_append_to_missing_table_creates_it(spark_delta):
    t = "default.tt_new"
    gbx_tiles_write(_frame(spark_delta, [(0, 0, 0, PNG)]), t, mode="merge")
    assert spark_delta.table(t).count() == 1
    spark_delta.sql(f"DROP TABLE {t}")


def test_overwrite_never_replaces_a_plain_table(spark_delta):
    t = "default.tt_plain"
    spark_delta.sql(f"CREATE TABLE {t} (a INT) USING delta")
    with pytest.raises(TileTableError, match="not a GeoBrix tile table"):
        gbx_tiles_write(_frame(spark_delta, [(0, 0, 0, PNG)]), t)
    spark_delta.sql(f"DROP TABLE {t}")


def test_null_key_and_empty_frames_refused(spark_delta):
    with pytest.raises(TileTableError, match="NULL"):
        gbx_tiles_write(
            spark_delta.createDataFrame([(None, 0, 0, 0, PNG)], DAY),
            "default.tt_nk",
            time_col="day",
        )
    with pytest.raises(TileTableError, match="no rows"):
        gbx_tiles_write(_frame(spark_delta, []), "default.tt_empty")


def test_metadata_with_quotes_round_trips(spark_delta):
    t = "default.tt_meta"
    gbx_tiles_write(
        _frame(spark_delta, [(0, 0, 0, PNG)]),
        t,
        metadata={"description": 'it\'s a \\ "tile"'},
    )
    assert gbx_tiles_tilejson(spark_delta, t)["description"] == 'it\'s a \\ "tile"'
    spark_delta.sql(f"DROP TABLE {t}")


def test_tilejson_of_a_plain_table_refuses(spark_delta):
    t = "default.tt_plain2"
    spark_delta.sql(f"CREATE TABLE {t} (a INT) USING delta")
    with pytest.raises(TileTableError, match="gbx_tiles_write"):
        gbx_tiles_tilejson(spark_delta, t)
    spark_delta.sql(f"DROP TABLE {t}")
