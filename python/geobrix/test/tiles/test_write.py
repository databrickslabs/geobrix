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
    assert gbx_tiles_tilejson(spark_delta, t, tileset="roads")["name"] == "n"
    spark_delta.sql(f"DROP TABLE {t}")


def test_append_extends_zoom_and_bounds(spark_delta):
    t = "default.tt_ext"
    gbx_tiles_write(_frame(spark_delta, [(1, 0, 0, PNG)]), t)
    gbx_tiles_write(_frame(spark_delta, [(2, 3, 3, PNG)]), t, mode="append")
    props = table_properties(spark_delta, t)
    assert props["gbx.tiles.minzoom"] == "1" and props["gbx.tiles.maxzoom"] == "2"
    # no finer tile covers the z1 tile (0, 0) (the north-west quadrant), so the bounds hold it and the z2 tile (3, 3)
    # (the south-east corner): the whole width of the map
    west, south, east, north = json.loads(props["gbx.tiles.bounds"])
    assert (
        west == pytest.approx(-180.0)
        and east == pytest.approx(180.0)
        and north > 80
        and south < -80
    )
    assert spark_delta.table(t).count() == 2
    spark_delta.sql(f"DROP TABLE {t}")


def test_bounds_of_a_nested_pyramid_are_the_top_zoom_box(spark_delta):
    t = "default.tt_nested"
    # z0 root, its z1 child (1, 0), and that tile's z2 child (2, 1): every coarser tile holds a finer one
    rows = [(0, 0, 0, PNG), (1, 1, 0, PNG), (2, 2, 1, PNG)]
    gbx_tiles_write(_frame(spark_delta, rows), t)
    west, south, east, north = json.loads(
        table_properties(spark_delta, t)["gbx.tiles.bounds"]
    )
    # the z2 tile (2, 1) spans 0 to 90 degrees east and 0 to about 66.5 north
    assert west == pytest.approx(0.0) and east == pytest.approx(90.0)
    assert south == pytest.approx(0.0) and 60 < north < 70
    spark_delta.sql(f"DROP TABLE {t}")


def test_bounds_include_the_coarse_tiles_that_no_finer_tile_covers(spark_delta):
    t = "default.tt_wide"
    # a basin at z1 (all four tiles) and one small area at z3: the z1 tiles that hold no z3 tile are data the finer zoom lacks
    rows = [(1, x, y, PNG) for x in (0, 1) for y in (0, 1)] + [(3, 7, 7, PNG)]
    gbx_tiles_write(_frame(spark_delta, rows), t)
    west, south, east, north = json.loads(
        table_properties(spark_delta, t)["gbx.tiles.bounds"]
    )
    assert west == pytest.approx(-180.0) and east == pytest.approx(180.0)
    assert north > 80 and south < -80
    spark_delta.sql(f"DROP TABLE {t}")


def test_bounds_override_sets_the_property_the_centre_and_the_tilejson(spark_delta):
    t = "default.tt_override"
    gbx_tiles_write(
        _frame(spark_delta, [(2, 3, 3, PNG)]), t, bounds=(-105.0, 31.0, -103.0, 33.0)
    )
    props = table_properties(spark_delta, t)
    assert json.loads(props["gbx.tiles.bounds"]) == [-105.0, 31.0, -103.0, 33.0]
    assert json.loads(props["gbx.tiles.center"]) == [-104.0, 32.0, 2]
    assert gbx_tiles_tilejson(spark_delta, t)["bounds"] == [-105.0, 31.0, -103.0, 33.0]
    spark_delta.sql(f"DROP TABLE {t}")


def test_an_append_or_merge_without_bounds_keeps_the_override_and_an_overwrite_drops_it(
    spark_delta,
):
    t = "default.tt_override_kept"
    box = [-105.0, 31.0, -103.0, 33.0]
    gbx_tiles_write(_frame(spark_delta, [(2, 3, 3, PNG)]), t, bounds=tuple(box))
    gbx_tiles_write(_frame(spark_delta, [(2, 1, 1, PNG)]), t, mode="append")
    gbx_tiles_write(_frame(spark_delta, [(2, 0, 0, PNG)]), t, mode="merge")
    props = table_properties(spark_delta, t)
    assert json.loads(props["gbx.tiles.bounds"]) == box
    assert json.loads(props["gbx.tiles.bounds_override"]) == box
    assert spark_delta.table(t).count() == 3
    assert "bounds_override" not in gbx_tiles_tilejson(
        spark_delta, t
    )  # not a metadata key of the document
    gbx_tiles_write(
        _frame(spark_delta, [(2, 3, 3, PNG)]), t
    )  # a new table: no override
    props = table_properties(spark_delta, t)
    assert "gbx.tiles.bounds_override" not in props
    assert json.loads(props["gbx.tiles.bounds"]) != box
    spark_delta.sql(f"DROP TABLE {t}")


def test_the_tilejson_of_a_tileset_has_its_own_zooms_and_bounds(spark_delta):
    t = "default.tt_two_sets"
    rows = [("basin", 1, x, y, PNG) for x in (0, 1) for y in (0, 1)] + [
        ("lease", 3, 7, 7, PNG)
    ]
    gbx_tiles_write(
        _frame(spark_delta, rows, "ts STRING, z INT, x INT, y INT, bytes BINARY"),
        t,
        tileset_col="ts",
    )
    whole = gbx_tiles_tilejson(spark_delta, t)
    basin = gbx_tiles_tilejson(spark_delta, t, tileset="basin")
    lease = gbx_tiles_tilejson(spark_delta, t, tileset="lease")
    assert (whole["minzoom"], whole["maxzoom"]) == (1, 3)
    assert whole["bounds"][0] == pytest.approx(-180.0)
    assert (basin["minzoom"], basin["maxzoom"]) == (1, 1)
    assert basin["bounds"][0] == pytest.approx(-180.0) and basin["bounds"][
        2
    ] == pytest.approx(180.0)
    assert (lease["minzoom"], lease["maxzoom"]) == (3, 3)
    assert lease["bounds"][0] == pytest.approx(135.0) and lease["bounds"][
        2
    ] == pytest.approx(180.0)
    assert (
        lease["bounds"][3] < 0
    )  # the z3 tile (7, 7) is the south-east corner: its own box, not the table's
    with pytest.raises(TileTableError, match="no time column"):
        gbx_tiles_tilejson(spark_delta, t, time="d")
    with pytest.raises(TileTableError, match="no tiles"):
        gbx_tiles_tilejson(spark_delta, t, tileset="nothing")
    spark_delta.sql(f"DROP TABLE {t}")


@pytest.mark.parametrize(
    "bad",
    [
        (1, 2, 3),
        (10, 0, 5, 5),
        (0, 0, 0, 5),
        (-181, 0, 5, 5),
        (0, -91, 5, 5),
        ("a", 0, 1, 1),
        (0, 0, float("nan"), 1),
    ],
)
def test_a_bounds_override_that_is_not_a_box_is_refused(spark_delta, bad):
    with pytest.raises(TileTableError, match="bounds") as err:
        gbx_tiles_write(
            _frame(spark_delta, [(0, 0, 0, PNG)]), "default.tt_badbounds", bounds=bad
        )
    assert "Fix:" in str(err.value)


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


# ---- fix round 1 ----


def _stages(spark):
    names = [r.tableName for r in spark.sql("SHOW TABLES IN default").collect()]
    return [n for n in names if "gbx_tiles_stage" in n]


def test_contract_columns_are_not_null(spark_delta):
    t = "default.tt_nn"
    df = spark_delta.createDataFrame(
        [("roads", "d1", 0, 0, 0, PNG)],
        "ts STRING, day STRING, z INT, x INT, y INT, bytes BINARY",
    )
    gbx_tiles_write(df, t, tileset_col="ts", time_col="day")
    assert {f.name: f.nullable for f in spark_delta.table(t).schema.fields} == {
        n: False for n in ("ts", "day", "tile_id", "z", "x", "y", "tile")
    }
    assert _stages(spark_delta) == []
    spark_delta.sql(f"DROP TABLE {t}")


def test_null_payload_refused_with_a_tile_table_error(spark_delta):
    for rows in ([(0, 0, 0, None)], [(1, 0, 0, PNG), (1, 1, 0, None)]):
        with pytest.raises(TileTableError, match="NULL tile payload") as err:
            gbx_tiles_write(_frame(spark_delta, rows), "default.tt_nullp")
        assert "Fix:" in str(err.value)
    assert _stages(spark_delta) == []


def test_empty_payload_refused(spark_delta):
    with pytest.raises(TileTableError, match="empty payload") as err:
        gbx_tiles_write(
            _frame(spark_delta, [(1, 0, 0, PNG), (1, 1, 0, b"")]), "default.tt_emptyp"
        )
    assert "1/1/0" in str(err.value) and "Fix:" in str(err.value)


def test_bigint_overflow_is_out_of_range_not_wrapped(spark_delta):
    schema = "z BIGINT, x BIGINT, y BIGINT, bytes BINARY"
    with pytest.raises(TileTableError, match="out of range") as err:
        gbx_tiles_write(
            _frame(spark_delta, [(2, 4294967297, 1, PNG)], schema), "default.tt_ovf"
        )
    assert "4294967297" in str(err.value)


def test_null_zxy_reported_separately(spark_delta):
    with pytest.raises(TileTableError, match="NULL z, x or y"):
        gbx_tiles_write(_frame(spark_delta, [(1, None, 0, PNG)]), "default.tt_nullz")


@pytest.mark.parametrize(
    "name", ["t --", "a.b.c.d", "t; drop", "", "a..b", "`unclosed"]
)
def test_bad_table_names_refused_before_any_job(spark_delta, monkeypatch, name):
    from databricks.labs.gbx.tiles import _write

    monkeypatch.setattr(_write, "_materialise", _boom)
    with pytest.raises(TileTableError, match="Fix:"):
        gbx_tiles_write(_frame(spark_delta, [(0, 0, 0, PNG)]), name)


def _boom(*a, **k):
    raise AssertionError("a job ran before the key-shape refusal")


def test_backticked_table_name_is_accepted(spark_delta):
    # open-source Delta refuses a hyphen even in backticks (Databricks accepts it), so the test quotes a plain name
    t = "`default`.`tt_bt`"
    gbx_tiles_write(_frame(spark_delta, [(0, 0, 0, PNG)]), t)
    assert spark_delta.table(t).count() == 1
    assert _stages(spark_delta) == []
    spark_delta.sql(f"DROP TABLE {t}")


def test_key_shape_refusals_happen_before_the_stage(spark_delta, monkeypatch):
    from databricks.labs.gbx.tiles import _write

    t = "default.tt_shape"
    gbx_tiles_write(
        spark_delta.createDataFrame([("d", 0, 0, 0, PNG)], DAY), t, time_col="day"
    )
    monkeypatch.setattr(_write, "_materialise", _boom)
    with pytest.raises(TileTableError, match="time_col"):
        gbx_tiles_write(_frame(spark_delta, [(0, 0, 0, PNG)]), t, mode="append")
    with pytest.raises(TileTableError, match="DATE|key column is string"):
        gbx_tiles_write(
            spark_delta.createDataFrame(
                [(1, 0, 0, 0, PNG)], "day INT, z INT, x INT, y INT, bytes BINARY"
            ),
            t,
            time_col="day",
            mode="merge",
        )
    spark_delta.sql(f"DROP TABLE {t}")


@pytest.mark.parametrize("mode", ["append", "merge"])
def test_an_encoding_mismatch_is_refused_before_any_job(
    spark_delta, terrain_tile, monkeypatch, mode
):
    from databricks.labs.gbx.tiles import _write
    from databricks.labs.gbx.tiles._contract import WriteOptions

    t = f"default.tt_enc_early_{mode}"
    gbx_tiles_write(
        _frame(spark_delta, [(0, 0, 0, terrain_tile("terrain-rgb"))]),
        t,
        encoding="terrain-rgb",
    )

    class _NeverEvaluated:
        """A frame with the right schema whose evaluation raises: any job on it would fail the test."""

        def __init__(self, df):
            self._df = df
            self.schema = df.schema
            self.sparkSession = df.sparkSession

        def __getattr__(self, name):
            raise AssertionError(f"the frame was touched: {name}")

    monkeypatch.setattr(_write, "_materialise", _boom)
    frame = _NeverEvaluated(_frame(spark_delta, [(1, 0, 0, PNG)]))
    for encoding in ("terrarium", None):
        with pytest.raises(TileTableError, match="encoding") as err:
            _write.write(
                frame,
                t,
                WriteOptions(mode=mode, encoding=encoding),
            )
        assert "Fix:" in str(err.value)
    spark_delta.sql(f"DROP TABLE {t}")


def test_append_to_missing_table_with_mode_append_creates_it(spark_delta):
    t = "default.tt_app_new"
    gbx_tiles_write(_frame(spark_delta, [(0, 0, 0, PNG)]), t, mode="append")
    assert spark_delta.table(t).count() == 1
    spark_delta.sql(f"DROP TABLE {t}")


def test_mvt_duplicates_with_a_time_key(spark_delta):
    import mapbox_vector_tile

    s = DAY
    a, b = _mvt("a", 1), _mvt("b", 2, 20)
    t = "default.tt_mvt_time"
    gbx_tiles_write(
        spark_delta.createDataFrame(
            [("d1", 3, 1, 1, a), ("d1", 3, 1, 1, b), ("d2", 3, 1, 1, a)], s
        ),
        t,
        time_col="day",
    )
    got = {r.day: bytes(r.tile) for r in spark_delta.table(t).collect()}
    assert set(mapbox_vector_tile.decode(got["d1"])) == {"a", "b"} and got["d2"] == a
    spark_delta.sql(f"DROP TABLE {t}")


def test_mvt_duplicates_in_merge_mode(spark_delta):
    import mapbox_vector_tile

    a, b, c = _mvt("a", 1), _mvt("b", 2, 20), _mvt("c", 3, 30)
    t = "default.tt_mvt_merge"
    gbx_tiles_write(_frame(spark_delta, [(3, 1, 1, a), (3, 2, 1, a)]), t)
    gbx_tiles_write(_frame(spark_delta, [(3, 1, 1, b), (3, 1, 1, c)]), t, mode="merge")
    rows = {(r.x, r.y): bytes(r.tile) for r in spark_delta.table(t).collect()}
    assert set(mapbox_vector_tile.decode(rows[(1, 1)])) == {
        "b",
        "c",
    }  # replaced, merged
    assert rows[(2, 1)] == a
    assert _stages(spark_delta) == []
    spark_delta.sql(f"DROP TABLE {t}")


def test_undecodable_mvt_duplicate_refuses_naming_a_key(spark_delta):
    t = "default.tt_mvt_bad"
    bad = b"\xff\xff\xff\xff-not a tile"
    with pytest.raises(TileTableError, match="not decodable") as err:
        gbx_tiles_write(
            _frame(spark_delta, [(3, 1, 1, _mvt("a", 1)), (3, 1, 1, bad)]), t
        )
    assert "3/1/1" in str(err.value) and "Fix:" in str(err.value)
    assert not spark_delta.catalog.tableExists(t) and _stages(spark_delta) == []


def _counting_frame(spark, tmp_path, rows):
    """A frame whose payload column evaluation is observable: each evaluated row appends a line to a file."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import BinaryType

    log = tmp_path / "evals.log"
    log.write_text("")
    path = str(log)

    def touch(b):
        with open(path, "a") as fh:
            fh.write("x\n")
        return b

    df = _frame(spark, rows)
    return df.withColumn("bytes", F.udf(touch, BinaryType())("bytes")), log


def _evals(log):
    return len(log.read_text().splitlines())


def test_source_frame_is_evaluated_once_per_mode(spark_delta, tmp_path):
    t = "default.tt_once"
    a, b = _mvt("a", 1), _mvt("b", 2, 20)
    df, log = _counting_frame(
        spark_delta, tmp_path, [(3, 1, 1, a), (3, 1, 1, b), (3, 2, 1, a)]
    )
    gbx_tiles_write(df, t)  # overwrite with MVT duplicates
    assert _evals(log) == 3 and _stages(spark_delta) == []
    df, log = _counting_frame(spark_delta, tmp_path, [(3, 4, 1, a), (3, 5, 1, b)])
    gbx_tiles_write(df, t, mode="append")
    assert _evals(log) == 2 and _stages(spark_delta) == []
    df, log = _counting_frame(
        spark_delta, tmp_path, [(3, 4, 1, b), (3, 4, 1, a), (3, 6, 1, a)]
    )
    gbx_tiles_write(df, t, mode="merge")  # merge with MVT duplicates
    assert _evals(log) == 3 and _stages(spark_delta) == []
    assert spark_delta.table(t).count() == 5
    spark_delta.sql(f"DROP TABLE {t}")


def test_stage_is_dropped_after_a_refusal(spark_delta):
    with pytest.raises(TileTableError):
        gbx_tiles_write(_frame(spark_delta, [(1, 2, 0, PNG)]), "default.tt_ref")
    with pytest.raises(TileTableError):
        gbx_tiles_write(
            _frame(spark_delta, [(1, 0, 0, PNG), (1, 0, 0, PNG)]), "default.tt_ref"
        )
    assert _stages(spark_delta) == []


def test_failed_overwrite_leaves_the_existing_table_intact(spark_delta):
    t = "default.tt_keep"
    gbx_tiles_write(_frame(spark_delta, [(0, 0, 0, PNG)]), t)
    bad = b"\xff\xff\xff\xff-not a tile"
    with pytest.raises(TileTableError, match="not decodable"):
        gbx_tiles_write(
            _frame(spark_delta, [(3, 1, 1, _mvt("a", 1)), (3, 1, 1, bad)]), t
        )
    assert spark_delta.table(t).count() == 1 and _stages(spark_delta) == []
    spark_delta.sql(f"DROP TABLE {t}")


# ---- fix round 2 ----


def _history(spark, t):
    return [
        (r.version, r.operation, r.operationParameters)
        for r in spark.sql(f"DESCRIBE HISTORY {t}").collect()
    ]


def test_same_shape_overwrite_is_one_insert_overwrite_commit(spark_delta):
    t = "default.tt_ow"
    gbx_tiles_write(
        _frame(spark_delta, [(0, 0, 0, PNG), (1, 0, 0, PNG)]),
        t,
        metadata={"name": "old", "description": "old text"},
    )
    v0 = max(v for v, _, _ in _history(spark_delta, t))
    gbx_tiles_write(_frame(spark_delta, [(2, 1, 1, PNG)]), t, metadata={"name": "new"})
    after = [h for h in _history(spark_delta, t) if h[0] > v0]
    ops = [op for _, op, _ in after]
    assert not any(
        op.startswith("CREATE") or op.startswith("REPLACE") for op in ops
    ), ops
    data = [p for _, op, p in after if op == "WRITE"]
    assert len(data) == 1 and data[0]["mode"] == "Overwrite", after
    # the NOT NULL schema, clustering and new properties came through; the dropped description is unset
    assert all(not f.nullable for f in spark_delta.table(t).schema.fields)
    assert list(spark_delta.sql(f"DESCRIBE DETAIL {t}").first().clusteringColumns) == [
        "tile_id"
    ]
    tj = gbx_tiles_tilejson(spark_delta, t)
    assert (
        tj["name"] == "new"
        and "description" not in tj
        and tj["minzoom"] == 2
        and tj["maxzoom"] == 2
    )
    assert [(r.z, r.x, r.y) for r in spark_delta.table(t).collect()] == [(2, 1, 1)]
    spark_delta.sql(f"DROP TABLE {t}")


def test_failure_during_a_same_shape_overwrite_keeps_the_old_rows(
    spark_delta, monkeypatch
):
    """The INSERT OVERWRITE statement is replaced by one whose job fails while it runs (raise_error in the SELECT)."""
    from databricks.labs.gbx.tiles import _write

    t = "default.tt_owfail"
    gbx_tiles_write(_frame(spark_delta, [(0, 0, 0, PNG)]), t, metadata={"name": "old"})

    def failing(table, names, view):
        sel = ", ".join(
            "CAST(raise_error('boom') AS BINARY)" if n == "tile" else _write._q(n)
            for n in names
        )
        return f"INSERT OVERWRITE {table} SELECT {sel} FROM {_write._q(view)}"

    monkeypatch.setattr(_write, "_overwrite_sql", failing)
    with pytest.raises(Exception, match="boom"):
        gbx_tiles_write(
            _frame(spark_delta, [(2, 1, 1, PNG)]), t, metadata={"name": "new"}
        )
    assert [(r.z, r.x, r.y) for r in spark_delta.table(t).collect()] == [(0, 0, 0)]
    assert gbx_tiles_tilejson(spark_delta, t)["name"] == "old"
    assert _stages(spark_delta) == []
    spark_delta.sql(f"DROP TABLE {t}")


def test_overwrite_with_a_new_key_shape_replaces_the_table(spark_delta):
    t = "default.tt_owshape"
    gbx_tiles_write(
        spark_delta.createDataFrame([("d1", 0, 0, 0, PNG)], DAY), t, time_col="day"
    )
    gbx_tiles_write(_frame(spark_delta, [(1, 0, 0, PNG)]), t)
    got = spark_delta.table(t)
    assert got.columns == ["tile_id", "z", "x", "y", "tile"] and got.count() == 1
    assert all(not f.nullable for f in got.schema.fields)
    assert "gbx.tiles.time_col" not in table_properties(spark_delta, t)
    spark_delta.sql(f"DROP TABLE {t}")


def _fake_stage(spark, suffix):
    name = f"__gbx_tiles_stage_{suffix}"
    spark.sql(f"CREATE TABLE default.{name} (a INT) USING delta")
    return name


def test_stale_stage_tables_are_swept_and_fresh_ones_kept(spark_delta, monkeypatch):
    import datetime as dt

    from databricks.labs.gbx.tiles import _write

    stale, fresh = "a" * 32, "b" * 32
    s_name, f_name = _fake_stage(spark_delta, stale), _fake_stage(
        spark_delta, fresh + "_m"
    )
    other = _fake_stage(
        spark_delta, "keepme"
    )  # the prefix without the writer's name shape
    t = "default.tt_sweep"
    gbx_tiles_write(
        _frame(spark_delta, [(0, 0, 0, PNG)]), t
    )  # real clock: nothing is 24 hours old
    names = {r.tableName for r in spark_delta.sql("SHOW TABLES IN default").collect()}
    assert {s_name, f_name, other} <= names
    monkeypatch.setattr(
        _write,
        "_now",
        lambda: dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=25),
    )
    gbx_tiles_write(_frame(spark_delta, [(0, 0, 0, PNG)]), t)
    names = {r.tableName for r in spark_delta.sql("SHOW TABLES IN default").collect()}
    assert not ({s_name, f_name} & names) and other in names
    spark_delta.sql(f"DROP TABLE default.{other}")
    spark_delta.sql(f"DROP TABLE {t}")


def test_sweep_age_accepts_a_tz_aware_created_at(monkeypatch):
    import datetime as dt

    from databricks.labs.gbx.tiles import _write

    now = dt.datetime(2026, 1, 3, tzinfo=dt.timezone.utc)
    monkeypatch.setattr(_write, "_now", lambda: now)
    old_aware = now - dt.timedelta(hours=25)
    assert _write._is_stale(old_aware)
    assert not _write._is_stale(now - dt.timedelta(hours=1))
    assert _write._is_stale(old_aware.replace(tzinfo=None))  # a naive value is UTC
    assert not _write._is_stale(None)
    # a non-UTC aware value is converted, not compared by wall clock
    cet = dt.timezone(dt.timedelta(hours=14))
    assert not _write._is_stale((now - dt.timedelta(hours=23)).astimezone(cet))


# ---- final fix wave ----


@pytest.mark.parametrize("name", ["t; drop table x", "a.b.c.d", "t --"])
def test_tilejson_and_table_properties_refuse_a_bad_table_string(spark_delta, name):
    from databricks.labs.gbx.tiles import _write

    with pytest.raises(TileTableError, match="Fix:"):
        gbx_tiles_tilejson(spark_delta, name)
    with pytest.raises(TileTableError, match="Fix:"):
        _write.table_properties(spark_delta, name)


JPEG = b"\xff\xd8\xff\xe0" + bytes(16)
WEBP = b"RIFF\x00\x00\x00\x00WEBPVP8 " + bytes(8)
AVIF = b"\x00\x00\x00\x1cftypavif" + bytes(12)
#: major brand mif1 with avif as a compatible brand at byte 16: AVIF for the sniff (``b"avif" in data[8:20]``)
AVIF_MIF1 = b"\x00\x00\x00\x1cftypmif1" + bytes(4) + b"avif" + bytes(8)


def _late_row_frame(spark, head, tail, z=7):
    """100 ``head`` tiles, then ``tail`` rows, in ONE partition so the 64-payload sample sees only the head."""
    rows = [(z, x, y, head) for x in range(10) for y in range(10)]
    rows += [(z, 10 + i, 0, p) for i, p in enumerate(tail)]
    return _frame(spark, rows).coalesce(1)


@pytest.mark.parametrize(
    "late,label",
    [(JPEG, "jpeg"), (WEBP, "webp"), (AVIF, "avif"), (_mvt("a", 1), "mvt")],
)
def test_a_late_row_of_another_tile_type_is_refused(spark_delta, late, label):
    t = "default.tt_late_type"
    with pytest.raises(TileTableError, match="not png") as err:
        gbx_tiles_write(_late_row_frame(spark_delta, PNG, [late]), t)
    assert "7/10/0" in str(err.value) and f"({label})" in str(err.value)
    assert "1 payload" in str(err.value) and "Fix:" in str(err.value)
    assert not spark_delta.catalog.tableExists(t) and _stages(spark_delta) == []


def test_a_late_gzip_row_in_an_mvt_frame_is_refused(spark_delta):
    t = "default.tt_late_gz"
    plain = _mvt("a", 1)
    with pytest.raises(TileTableError, match="not mvt") as err:
        gbx_tiles_write(
            _late_row_frame(spark_delta, plain, [gzip.compress(_mvt("a", 2))]), t
        )
    assert "(gzip)" in str(err.value) and "Fix:" in str(err.value)
    assert not spark_delta.catalog.tableExists(t)


def test_a_late_plain_row_in_a_gzip_frame_is_refused(spark_delta):
    t = "default.tt_late_plain"
    with pytest.raises(TileTableError, match="not gzip") as err:
        gbx_tiles_write(
            _late_row_frame(spark_delta, gzip.compress(_mvt("a", 1)), [_mvt("a", 2)]),
            t,
        )
    assert "(mvt)" in str(err.value)


def test_a_uniform_frame_of_each_type_passes_the_whole_frame_check(spark_delta):
    for body, kind in (
        (JPEG, "jpeg"),
        (WEBP, "webp"),
        (AVIF, "avif"),
        (AVIF_MIF1, "avif"),
    ):
        t = f"default.tt_uniform_{kind}_{len(body)}_{body[8:12].hex()}"
        gbx_tiles_write(_late_row_frame(spark_delta, body, [body]), t)
        assert table_properties(spark_delta, t)["gbx.tiles.tile_type"] == kind
        spark_delta.sql(f"DROP TABLE {t}")


def _plan(df) -> str:
    return df._jdf.queryExecution().executedPlan().toString()


def test_documented_lookup_pushes_the_id_filter_and_the_function_form_does_not(
    spark_delta,
):
    """The documented lookup (the id computed first, then ``WHERE tile_id = :tile_id``) pushes the id into the scan.
    A filter that calls ``gbx_tile_id`` plans a Python evaluation over the whole scan (open-source Delta's EXPLAIN shows
    pushed filters, so the test asserts the literal in PushedFilters)."""
    from databricks.labs.gbx import manager as gbx_manager

    gbx_manager.register_family(spark_delta, ("gbx_tile_",), level="L3")
    t = "default.tt_lookup_plan"
    rows = [
        (z, x, y, PNG)
        for z in range(0, 5)
        for x in range(1 << z)
        for y in range(1 << z)
    ]
    gbx_tiles_write(_frame(spark_delta, rows), t)
    want = zxy_to_tileid(4, 9, 6)

    first = (
        spark_delta.sql(
            "SELECT gbx_tile_id(:z, :x, :y) AS t", args={"z": 4, "x": 9, "y": 6}
        )
        .first()
        .t
    )
    assert first == want
    good = spark_delta.sql(
        f"SELECT tile FROM {t} WHERE tile_id = :t", args={"t": first}
    )
    plan = _plan(good)
    assert f"EqualTo(tile_id,{want})" in plan and "EvalPython" not in plan
    assert bytes(good.first().tile) == PNG

    bad = spark_delta.sql(f"SELECT tile FROM {t} WHERE tile_id = gbx_tile_id(4, 9, 6)")
    bad_plan = _plan(bad)
    assert "EvalPython" in bad_plan and f"EqualTo(tile_id,{want})" not in bad_plan
    spark_delta.sql(f"DROP TABLE {t}")


def _png_table(spark, t, rows=None, **kw):
    return gbx_tiles_write(_frame(spark, rows or [(0, 0, 0, PNG)]), t, **kw)


def _props(spark, t):
    return table_properties(spark, t)


@pytest.mark.parametrize(
    "encoding,client", [("terrain-rgb", "mapbox"), ("terrarium", "terrarium")]
)
@pytest.mark.parametrize("fmt", ["PNG", "WEBP"])
def test_encoding_is_recorded_and_reaches_tilejson(
    spark_delta, terrain_tile, encoding, client, fmt
):
    t = f"default.tt_enc_{encoding.replace('-', '')}_{fmt.lower()}"
    rows = [
        (0, 0, 0, terrain_tile(encoding, fmt)),
        (1, 0, 0, terrain_tile(encoding, fmt, 5.0)),
    ]
    gbx_tiles_write(_frame(spark_delta, rows), t, encoding=encoding)
    props = _props(spark_delta, t)
    assert props["gbx.tiles.encoding"] == encoding
    assert props["gbx.tiles.tile_type"] == fmt.lower()
    assert gbx_tiles_tilejson(spark_delta, t)["encoding"] == client
    spark_delta.sql(f"DROP TABLE {t}")


def test_imagery_table_has_no_encoding(spark_delta):
    t = "default.tt_enc_none"
    _png_table(spark_delta, t)
    assert "gbx.tiles.encoding" not in _props(spark_delta, t)
    assert "encoding" not in gbx_tiles_tilejson(spark_delta, t)
    spark_delta.sql(f"DROP TABLE {t}")


@pytest.mark.parametrize(
    "payload,label",
    [
        (lambda: _mvt("pts", 1), "mvt"),
        (lambda: b"\xff\xd8\xff\xe0" + bytes(32), "jpeg"),
    ],
)
def test_encoding_with_a_non_png_webp_payload_refused(spark_delta, payload, label):
    t = f"default.tt_enc_bad_{label}"
    with pytest.raises(TileTableError, match=label) as err:
        gbx_tiles_write(
            _frame(spark_delta, [(0, 0, 0, payload())]), t, encoding="terrarium"
        )
    assert "Fix:" in str(err.value) and "png or webp" in str(err.value)
    assert not spark_delta.catalog.tableExists(t)


def test_unknown_encoding_refused_before_any_write(spark_delta):
    t = "default.tt_enc_unknown"
    with pytest.raises(TileTableError, match="'dem'") as err:
        gbx_tiles_write(_frame(spark_delta, [(0, 0, 0, PNG)]), t, encoding="dem")
    assert "Fix:" in str(err.value) and not spark_delta.catalog.tableExists(t)


def test_encoding_inside_metadata_refused(spark_delta):
    with pytest.raises(TileTableError, match="Fix: pass encoding="):
        gbx_tiles_write(
            _frame(spark_delta, [(0, 0, 0, PNG)]),
            "default.tt_enc_meta",
            metadata={"encoding": "terrarium"},
        )
    assert not spark_delta.catalog.tableExists("default.tt_enc_meta")


@pytest.mark.parametrize("mode", ["append", "merge"])
def test_a_different_encoding_is_refused(spark_delta, terrain_tile, mode):
    t = f"default.tt_enc_diff_{mode}"
    gbx_tiles_write(
        _frame(spark_delta, [(0, 0, 0, terrain_tile("terrain-rgb"))]),
        t,
        encoding="terrain-rgb",
    )
    with pytest.raises(TileTableError, match="encoding") as err:
        gbx_tiles_write(
            _frame(spark_delta, [(1, 0, 0, terrain_tile("terrarium"))]),
            t,
            mode=mode,
            encoding="terrarium",
        )
    assert "Fix:" in str(err.value)
    assert spark_delta.table(t).count() == 1
    assert _props(spark_delta, t)["gbx.tiles.encoding"] == "terrain-rgb"
    spark_delta.sql(f"DROP TABLE {t}")


@pytest.mark.parametrize("mode", ["append", "merge"])
def test_append_encoding_absent_vs_present_refused(spark_delta, terrain_tile, mode):
    # imagery first, then terrain of the same PNG type
    a = f"default.tt_enc_abs_a_{mode}"
    _png_table(spark_delta, a)
    with pytest.raises(TileTableError, match="encoding") as err:
        gbx_tiles_write(
            _frame(spark_delta, [(1, 0, 0, terrain_tile("terrarium"))]),
            a,
            mode=mode,
            encoding="terrarium",
        )
    assert "Fix:" in str(err.value) and spark_delta.table(a).count() == 1
    assert "gbx.tiles.encoding" not in _props(spark_delta, a)
    spark_delta.sql(f"DROP TABLE {a}")
    # terrain first, then imagery
    b = f"default.tt_enc_abs_b_{mode}"
    gbx_tiles_write(
        _frame(spark_delta, [(0, 0, 0, terrain_tile("terrarium"))]),
        b,
        encoding="terrarium",
    )
    with pytest.raises(TileTableError, match="encoding") as err:
        gbx_tiles_write(_frame(spark_delta, [(1, 0, 0, PNG)]), b, mode=mode)
    assert "Fix:" in str(err.value) and spark_delta.table(b).count() == 1
    assert _props(spark_delta, b)["gbx.tiles.encoding"] == "terrarium"
    spark_delta.sql(f"DROP TABLE {b}")


@pytest.mark.parametrize("mode", ["append", "merge"])
def test_the_same_encoding_appends_and_merges(spark_delta, terrain_tile, mode):
    t = f"default.tt_enc_same_{mode}"
    gbx_tiles_write(
        _frame(spark_delta, [(0, 0, 0, terrain_tile("terrarium"))]),
        t,
        encoding="terrarium",
    )
    gbx_tiles_write(
        _frame(spark_delta, [(1, 0, 0, terrain_tile("terrarium", "PNG", 9.0))]),
        t,
        mode=mode,
        encoding="terrarium",
    )
    assert spark_delta.table(t).count() == 2
    assert _props(spark_delta, t)["gbx.tiles.encoding"] == "terrarium"
    spark_delta.sql(f"DROP TABLE {t}")


def test_overwrite_replaces_the_encoding_and_removes_it(spark_delta, terrain_tile):
    t = "default.tt_enc_ow"
    gbx_tiles_write(
        _frame(spark_delta, [(0, 0, 0, terrain_tile("terrain-rgb"))]),
        t,
        encoding="terrain-rgb",
    )
    v0 = max(v for v, _, _ in _history(spark_delta, t))
    gbx_tiles_write(
        _frame(spark_delta, [(0, 0, 0, terrain_tile("terrarium"))]),
        t,
        encoding="terrarium",
    )
    ops = [op for v, op, _ in _history(spark_delta, t) if v > v0]
    assert not any(op.startswith(("CREATE", "REPLACE")) for op in ops), ops
    assert _props(spark_delta, t)["gbx.tiles.encoding"] == "terrarium"
    # a same-shape overwrite with no encoding unsets the property (the UNSET path)
    gbx_tiles_write(_frame(spark_delta, [(0, 0, 0, PNG)]), t)
    assert "gbx.tiles.encoding" not in _props(spark_delta, t)
    assert "encoding" not in gbx_tiles_tilejson(spark_delta, t)
    # and a key-shape change (CREATE OR REPLACE) carries the new encoding
    gbx_tiles_write(
        spark_delta.createDataFrame([("d", 0, 0, 0, terrain_tile("terrain-rgb"))], DAY),
        t,
        time_col="day",
        encoding="terrain-rgb",
    )
    assert _props(spark_delta, t)["gbx.tiles.encoding"] == "terrain-rgb"
    spark_delta.sql(f"DROP TABLE {t}")


def test_the_merge_of_repeated_tiles_is_spread_over_tasks(spark_delta):
    from databricks.labs.gbx.tiles import _write

    cap = int(spark_delta.conf.get("spark.sql.shuffle.partitions"))
    assert _write._merge_partitions(spark_delta, 0) == 1
    assert _write._merge_partitions(spark_delta, 1999) == 1
    assert _write._merge_partitions(spark_delta, 4001) == min(3, cap)
    assert _write._merge_partitions(spark_delta, 10**9) == cap

    class Auto:
        class conf:
            @staticmethod
            def get(key):
                return "auto"

    assert _write._merge_partitions(Auto, 10**9) == 128  # a session with no number
