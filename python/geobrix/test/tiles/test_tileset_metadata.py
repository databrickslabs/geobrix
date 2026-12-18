"""Each tileset of a tile table keeps its own metadata, and two writers of one table at once both land.

A tile table with a tileset column holds many tilesets (a strata table held eleven). Their name, description, attribution and
legend used to be table properties that every write replaced, so each tileset's TileJSON and archive told the last writer's.
They are now kept under each tileset's own prefix (``gbx.tiles.ts.<tileset>.``), with the table-wide keys read as a fallback.
A write that meets another writer's commit is run again (``retry_conflict``), so two tasks writing tilesets of one table at
the same time both succeed.
"""

import json
import threading

import pytest

from databricks.labs.gbx.tiles import _contract as C
from databricks.labs.gbx.tiles import _write as W
from databricks.labs.gbx.tiles._write import table_properties
from databricks.labs.gbx.tiles.errors import TileTableError
from databricks.labs.gbx.tiles.functions import (
    gbx_tiles_set_metadata,
    gbx_tiles_tilejson,
    gbx_tiles_to_pmtiles,
    gbx_tiles_write,
)

pytestmark = pytest.mark.delta
PNG = b"\x89PNG\r\n\x1a\n" + bytes(16)
SCHEMA = "ts STRING, z INT, x INT, y INT, bytes BINARY"


def _write(spark, t, name, xs, meta, mode="append"):
    rows = [(name, 2, x, 1, PNG) for x in xs]
    gbx_tiles_write(
        spark.createDataFrame(rows, SCHEMA),
        t,
        mode=mode,
        tileset_col="ts",
        metadata=meta,
    )


def test_two_tilesets_keep_their_own_name_and_legend(spark_delta, tmp_path):
    t = "default.tt_meta_sets"
    _write(
        spark_delta,
        t,
        "cir",
        [0],
        {"name": "cir", "legend": json.dumps({"unit": "band"})},
        mode="overwrite",
    )
    _write(
        spark_delta,
        t,
        "ndvi",
        [1],
        {
            "name": "ndvi",
            "legend": json.dumps({"unit": "NDVI"}),
            "description": "the NDVI",
        },
    )
    props = table_properties(spark_delta, t)
    assert (
        props["gbx.tiles.ts.cir.name"] == "cir"
        and props["gbx.tiles.ts.ndvi.name"] == "ndvi"
    )
    assert (
        "gbx.tiles.name" not in props and "gbx.tiles.legend" not in props
    )  # nothing written table-wide
    cir, ndvi = (gbx_tiles_tilejson(spark_delta, t, tileset=n) for n in ("cir", "ndvi"))
    assert (
        cir["name"] == "cir"
        and ndvi["name"] == "ndvi"
        and ndvi["description"] == "the NDVI"
        and "description" not in cir
    )
    assert json.loads(C.read_properties(props, "ndvi")["metadata"]["legend"]) == {
        "unit": "NDVI"
    }
    assert json.loads(C.read_properties(props, "cir")["metadata"]["legend"]) == {
        "unit": "band"
    }
    # a rewrite of one tileset changes only its own
    spark_delta.sql(f"DELETE FROM {t} WHERE ts = 'cir'")
    _write(
        spark_delta,
        t,
        "cir",
        [0],
        {"name": "cir", "legend": json.dumps({"unit": "band", "v": 2})},
    )
    props = table_properties(spark_delta, t)
    assert json.loads(props["gbx.tiles.ts.cir.legend"])["v"] == 2 and json.loads(
        props["gbx.tiles.ts.ndvi.legend"]
    ) == {"unit": "NDVI"}
    # the archive of a tileset carries its own metadata
    from pmtiles.reader import MmapSource, Reader

    path = gbx_tiles_to_pmtiles(
        spark_delta, t, str(tmp_path / "ndvi.pmtiles"), tileset="ndvi"
    )
    with open(path, "rb") as f:
        meta = Reader(MmapSource(f)).metadata()
    assert meta["name"] == "ndvi" and json.loads(meta["legend"]) == {"unit": "NDVI"}
    spark_delta.sql(f"DROP TABLE {t}")


def test_the_table_wide_keys_of_an_older_table_are_read_as_a_fallback(spark_delta):
    t = "default.tt_meta_legacy"
    _write(spark_delta, t, "a", [0], {}, mode="overwrite")
    spark_delta.sql(
        f"ALTER TABLE {t} SET TBLPROPERTIES ('gbx.tiles.name' = 'old', 'gbx.tiles.attribution' = 'USGS')"
    )
    _write(spark_delta, t, "b", [1], {"name": "b"})
    a, b = (gbx_tiles_tilejson(spark_delta, t, tileset=n) for n in ("a", "b"))
    assert (
        a["name"] == "old" and a["attribution"] == "USGS"
    )  # no metadata of its own: the old table-wide keys
    assert (
        b["name"] == "b" and b["attribution"] == "USGS"
    )  # its own key wins; the rest falls back
    spark_delta.sql(f"DROP TABLE {t}")


def test_a_tileset_name_with_any_character_is_a_safe_key_and_a_reserved_key_is_refused():
    assert C.tileset_prefix("relief_basin") == "gbx.tiles.ts.relief_basin."
    assert C.tileset_prefix("a b/c") == "gbx.tiles.ts.a~20~b~2f~c."
    assert C.tileset_prefix("a b") != C.tileset_prefix("a_b")
    with pytest.raises(TileTableError, match="reserved"):
        C._check_metadata_keys({"ts.cir.name": "x"})


def test_a_conflict_is_tried_again_and_any_other_error_is_not():
    calls, slept = [], []

    def flaky():
        calls.append(1)
        if len(calls) < 3:
            raise RuntimeError(
                "[DELTA_METADATA_CHANGED] MetadataChangedException: The metadata of the Delta table has been changed by a concurrent update"
            )
        return "done"

    assert (
        W.retry_conflict(flaky, "x", sleep=slept.append) == "done"
        and len(calls) == 3
        and len(slept) == 2
    )
    with pytest.raises(ValueError):
        W.retry_conflict(
            lambda: (_ for _ in ()).throw(ValueError("a real error")),
            "x",
            sleep=slept.append,
        )

    def always():
        raise RuntimeError("[DELTA_CONCURRENT_APPEND] ConcurrentAppendException")

    with pytest.raises(RuntimeError, match="CONCURRENT_APPEND"):
        W.retry_conflict(always, "x", attempts=3, sleep=lambda s: None)


def test_two_writers_of_one_table_at_once_both_land_with_their_own_metadata(
    spark_delta,
):
    t = "default.tt_meta_concurrent"
    _write(spark_delta, t, "seed", [3], {"name": "seed"}, mode="overwrite")
    errors = []

    def writer(name, xs):
        try:
            for _ in range(2):
                W.retry_conflict(
                    lambda: spark_delta.sql(f"DELETE FROM {t} WHERE ts = '{name}'"),
                    "delete",
                )
                _write(spark_delta, t, name, xs, {"name": name, "legend": name})
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [
        threading.Thread(target=writer, args=(n, xs))
        for n, xs in (("lrm", [0]), ("ndvi", [1]))
    ]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    assert not errors, errors
    props = table_properties(spark_delta, t)
    assert (
        props["gbx.tiles.ts.lrm.legend"] == "lrm"
        and props["gbx.tiles.ts.ndvi.legend"] == "ndvi"
        and props["gbx.tiles.ts.seed.name"] == "seed"
    )
    counts = {
        r.ts: r.n
        for r in spark_delta.sql(
            f"SELECT ts, count(*) AS n FROM {t} GROUP BY ts"
        ).collect()
    }
    assert counts == {"seed": 1, "lrm": 1, "ndvi": 1}
    assert props["gbx.tiles.minzoom"] == "2" and props["gbx.tiles.maxzoom"] == "2"
    spark_delta.sql(f"DROP TABLE {t}")


def test_set_metadata_corrects_a_tileset_with_no_tile_written_and_drops_the_old_table_wide_keys(
    spark_delta,
):
    t = "default.tt_meta_set"
    _write(spark_delta, t, "a", [0], {}, mode="overwrite")
    _write(spark_delta, t, "b", [1], {"name": "b", "legend": "old"})
    spark_delta.sql(
        f"ALTER TABLE {t} SET TBLPROPERTIES ('gbx.tiles.name' = 'stale', 'gbx.tiles.made_by' = 'another task')"
    )
    version = (
        spark_delta.sql(f"DESCRIBE HISTORY {t}").agg({"version": "max"}).collect()[0][0]
    )
    gbx_tiles_set_metadata(
        spark_delta, t, {"name": "b", "legend": json.dumps({"unit": "m"})}, tileset="b"
    )
    props = table_properties(spark_delta, t)
    assert json.loads(props["gbx.tiles.ts.b.legend"]) == {"unit": "m"}
    assert (
        props["gbx.tiles.made_by"] == "another task"
    )  # tileset a has no metadata of its own yet: the fallback stays
    gbx_tiles_set_metadata(spark_delta, t, {"name": "a"}, tileset="a")
    props = table_properties(spark_delta, t)
    assert (
        "gbx.tiles.name" not in props and "gbx.tiles.made_by" not in props
    )  # every tileset has its own now
    assert (
        gbx_tiles_tilejson(spark_delta, t, tileset="a")["name"] == "a"
        and "made_by" not in C.read_properties(props, "b")["metadata"]
    )
    # a key left out is removed, and no tile was written
    gbx_tiles_set_metadata(spark_delta, t, {"name": "b"}, tileset="b")
    assert "gbx.tiles.ts.b.legend" not in table_properties(spark_delta, t)
    ops = {
        r.operation
        for r in spark_delta.sql(f"DESCRIBE HISTORY {t}")
        .where(f"version > {version}")
        .collect()
    }
    assert ops <= {"SET TBLPROPERTIES", "UNSET TBLPROPERTIES"}, ops
    assert spark_delta.table(t).count() == 2
    with pytest.raises(TileTableError, match="no tile of tileset"):
        gbx_tiles_set_metadata(spark_delta, t, {"name": "c"}, tileset="c")
    with pytest.raises(TileTableError, match="reserved"):
        gbx_tiles_set_metadata(spark_delta, t, {"minzoom": 3}, tileset="a")
    spark_delta.sql(f"DROP TABLE {t}")


def test_set_metadata_of_a_table_with_no_tileset_column(spark_delta):
    t = "default.tt_meta_plain"
    gbx_tiles_write(
        spark_delta.createDataFrame(
            [(2, 0, 1, PNG)], "z INT, x INT, y INT, bytes BINARY"
        ),
        t,
        metadata={"name": "x", "attribution": "USGS"},
    )
    gbx_tiles_set_metadata(spark_delta, t, {"name": "y"})
    doc = gbx_tiles_tilejson(spark_delta, t)
    assert doc["name"] == "y" and "attribution" not in doc and doc["minzoom"] == 2
    with pytest.raises(TileTableError, match="no tileset column"):
        gbx_tiles_set_metadata(spark_delta, t, {"name": "y"}, tileset="a")
    spark_delta.sql(f"DROP TABLE {t}")


def test_the_tables_own_document_takes_no_tilesets_metadata(spark_delta):
    t = "default.tt_meta_table_doc"
    _write(
        spark_delta, t, "a", [0], {"name": "a", "attribution": "USGS"}, mode="overwrite"
    )
    _write(spark_delta, t, "b", [1], {})
    doc = gbx_tiles_tilejson(spark_delta, t)  # the table's, not a tileset's
    assert "name" not in doc and "attribution" not in doc
    assert gbx_tiles_tilejson(spark_delta, t, tileset="a")["name"] == "a"
    spark_delta.sql(f"DROP TABLE {t}")


def test_two_first_appends_to_a_new_table_both_land(spark_delta):
    t = "default.tt_meta_first_writers"
    spark_delta.sql(f"DROP TABLE IF EXISTS {t}")
    errors, barrier = [], threading.Barrier(2)

    def writer(name, xs):
        try:
            barrier.wait()
            _write(
                spark_delta, t, name, xs, {"name": name}
            )  # an append onto a table that does not exist yet
        except Exception as exc:  # noqa: BLE001
            errors.append(str(exc)[:1500])

    threads = [
        threading.Thread(target=writer, args=(n, xs))
        for n, xs in (("lrm", [0]), ("ndvi", [1]))
    ]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    assert not errors, errors
    counts = {
        r.ts: r.n
        for r in spark_delta.sql(
            f"SELECT ts, count(*) AS n FROM {t} GROUP BY ts"
        ).collect()
    }
    assert counts == {"lrm": 1, "ndvi": 1}
    props = table_properties(spark_delta, t)
    assert (
        props["gbx.tiles.ts.lrm.name"] == "lrm"
        and props["gbx.tiles.ts.ndvi.name"] == "ndvi"
    )
    spark_delta.sql(f"DROP TABLE {t}")


def test_the_extent_holds_a_commit_that_came_between_the_read_and_the_alter(
    spark_delta, monkeypatch
):
    t = "default.tt_meta_settled"
    _write(spark_delta, t, "a", [0], {"name": "a"}, mode="overwrite")
    real, calls = W._refresh, []

    def refresh_then_another_commit(spark, table, *a, **kw):
        real(spark, table, *a, **kw)
        if (
            not calls
        ):  # another writer's tile at z5 lands after this refresh read the table
            calls.append(1)
            spark.createDataFrame(
                [("c", 0, 5, 3, 3, PNG)],
                "ts STRING, tile_id BIGINT, z INT, x INT, y INT, tile BINARY",
            ).createOrReplaceTempView("tt_other")
            spark.sql(
                f"INSERT INTO {t} SELECT ts, tile_id, z, x, y, tile FROM tt_other"
            )

    monkeypatch.setattr(W, "_refresh", refresh_then_another_commit)
    _write(spark_delta, t, "b", [1], {"name": "b"})
    assert (
        table_properties(spark_delta, t)["gbx.tiles.maxzoom"] == "5"
    )  # refreshed again: the other commit is in the extent
    spark_delta.sql(f"DROP TABLE {t}")
