"""Overviews per step: new steps built, unchanged ones skipped, a changed one refused unless replace."""

import datetime as dt
import json
import os

import pytest

from databricks.labs.gbx.tiles import functions as tf

pytestmark = pytest.mark.delta
UTC = dt.timezone.utc
H0 = dt.datetime(2026, 6, 1, tzinfo=UTC)


def leaf(v):
    import io

    import numpy as np
    from PIL import Image

    buf = io.BytesIO()
    Image.fromarray(np.full((256, 256, 4), v, dtype=np.uint8), "RGBA").save(buf, "PNG")
    return buf.getvalue()


def write(spark, name, hours, mode="append", v=10, **kw):
    rows = [
        (H0 + dt.timedelta(hours=h), 2, x, y, leaf(v + h))
        for h in hours
        for x in (0, 1)
        for y in (0, 1)
    ]
    df = spark.createDataFrame(rows, "t TIMESTAMP, z INT, x INT, y INT, tile BINARY")
    tf.gbx_tiles_write(df, name, mode=mode, time_col="t", **kw)


@pytest.fixture
def table(spark):
    name = f"ovr_series_{os.getpid()}"
    write(spark, name, [0, 1], mode="overwrite")
    yield name
    spark.sql(f"DROP TABLE IF EXISTS {name}")
    spark.sql(f"DROP TABLE IF EXISTS {name}__gbx_state")


def state(spark, name):
    return {
        r["time_text"]: r["record"]
        for r in spark.table(f"{name}__gbx_state").where("kind = 'overviews'").collect()
    }


def props(spark, name):
    return {r["key"] for r in spark.sql(f"SHOW TBLPROPERTIES {name}").collect()}


def count_z(spark, name, z):
    return spark.table(name).where(f"z = {z}").count()


def test_first_build_records_each_step(spark, table):
    assert tf.gbx_tiles_build_overviews(spark, table, 0) == table
    assert set(state(spark, table)) == {
        "2026-06-01T00:00:00Z",
        "2026-06-01T01:00:00Z",
    }
    assert count_z(spark, table, 0) == 2  # one z0 tile per step
    assert "gbx.tiles.overviews" not in props(spark, table)
    p = {
        r["key"]: r["value"]
        for r in spark.sql(f"SHOW TBLPROPERTIES {table}__gbx_state").collect()
    }
    assert p["gbx.tiles.state_of"] == table


def test_append_builds_only_the_new_step(spark, table):
    tf.gbx_tiles_build_overviews(spark, table, 0)
    before = state(spark, table)
    write(spark, table, [2])
    tf.gbx_tiles_build_overviews(spark, table, 0)
    after = state(spark, table)
    assert set(after) == set(before) | {"2026-06-01T02:00:00Z"}
    assert {k: after[k] for k in before} == before  # untouched records
    assert count_z(spark, table, 0) == 3


def test_a_rerun_builds_nothing(spark, table):
    tf.gbx_tiles_build_overviews(spark, table, 0)
    version = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"]
    tf.gbx_tiles_build_overviews(spark, table, 0)
    assert spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"] == version


def test_changed_step_refused_unless_replace(spark, table):
    tf.gbx_tiles_build_overviews(spark, table, 0)
    spark.sql(
        f"DELETE FROM {table} WHERE z = 2 AND x = 0 AND y = 0 AND t = TIMESTAMP'2026-06-01 01:00:00Z'"
    )
    with pytest.raises(Exception, match="2026-06-01T01:00:00Z.*Fix: .*replace=True"):
        tf.gbx_tiles_build_overviews(spark, table, 0)
    tf.gbx_tiles_build_overviews(
        spark, table, 0, replace=True, time=[H0 + dt.timedelta(hours=1)]
    )
    assert count_z(spark, table, 0) == 2


def test_time_selects_steps(spark, table):
    tf.gbx_tiles_build_overviews(spark, table, 0, time="latest")
    assert set(state(spark, table)) == {"2026-06-01T01:00:00Z"}
    assert count_z(spark, table, 0) == 1


def test_a_lower_min_z_extends_each_step(spark, table):
    tf.gbx_tiles_build_overviews(spark, table, 1)
    assert count_z(spark, table, 1) == 2 * 1 and count_z(spark, table, 0) == 0
    tf.gbx_tiles_build_overviews(spark, table, 0)
    assert count_z(spark, table, 0) == 2
    assert all(json.loads(r)["built_to"] == 0 for r in state(spark, table).values())


def test_steps_at_different_levels_build_in_their_own_groups(spark, table):
    tf.gbx_tiles_build_overviews(spark, table, 1)
    write(spark, table, [2])
    tf.gbx_tiles_build_overviews(
        spark, table, 0
    )  # two steps continue from 1, one starts from 2
    assert count_z(spark, table, 1) == 3 and count_z(spark, table, 0) == 3
    assert all(json.loads(r)["built_to"] == 0 for r in state(spark, table).values())


def test_inferred_irregular_period_is_never_checked(spark):
    name = f"ovr_irr_{os.getpid()}"
    write(spark, name, [0, 1, 5], mode="overwrite")
    try:
        tf.gbx_tiles_build_overviews(spark, name, 0)
        assert count_z(spark, name, 0) == 3
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        spark.sql(f"DROP TABLE IF EXISTS {name}__gbx_state")


def test_declared_period_table_builds(spark):
    name = f"ovr_decl_{os.getpid()}"
    write(spark, name, [0, 1, 2], mode="overwrite", period="PT1H")
    try:
        tf.gbx_tiles_build_overviews(
            spark, name, 0, time=[H0, H0 + dt.timedelta(hours=1)]
        )
        assert count_z(spark, name, 0) == 2
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        spark.sql(f"DROP TABLE IF EXISTS {name}__gbx_state")


def test_tilesets_keep_their_own_steps(spark):
    name = f"ovr_ts_{os.getpid()}"
    rows = [
        (ts, H0 + dt.timedelta(hours=h), 2, x, y, leaf(20 + h))
        for ts, hours in (("a", [0, 1]), ("b", [1, 2]))
        for h in hours
        for x in (0, 1)
        for y in (0, 1)
    ]
    df = spark.createDataFrame(
        rows, "ts STRING, t TIMESTAMP, z INT, x INT, y INT, tile BINARY"
    )
    tf.gbx_tiles_write(df, name, mode="overwrite", time_col="t", tileset_col="ts")
    try:
        tf.gbx_tiles_build_overviews(spark, name, 0, time="latest")
        got = {
            (r["ts"], r["t"].astimezone(UTC))
            for r in spark.table(name).where("z = 0").collect()
        }
        # each tileset's own latest step
        assert got == {
            ("a", H0 + dt.timedelta(hours=1)),
            ("b", H0 + dt.timedelta(hours=2)),
        }
        rows = spark.table(f"{name}__gbx_state").collect()
        assert {(r["tileset"], r["time_text"]) for r in rows} == {
            ("a", "2026-06-01T01:00:00Z"),
            ("b", "2026-06-01T02:00:00Z"),
        }
        tf.gbx_tiles_build_overviews(spark, name, 0)
        assert spark.table(name).where("z = 0").count() == 4
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        spark.sql(f"DROP TABLE IF EXISTS {name}__gbx_state")


def test_time_free_table_keeps_the_property(spark):
    name = f"ovr_plain_{os.getpid()}"
    rows = [(2, x, y, leaf(5)) for x in (0, 1) for y in (0, 1)]
    tf.gbx_tiles_write(
        spark.createDataFrame(rows, "z INT, x INT, y INT, tile BINARY"),
        name,
        mode="overwrite",
    )
    try:
        tf.gbx_tiles_build_overviews(spark, name, 0)
        assert "gbx.tiles.overviews" in props(spark, name)
        assert not spark.catalog.tableExists(f"{name}__gbx_state")
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_non_series_time_key_keeps_the_property(spark):
    name = f"ovr_year_{os.getpid()}"
    rows = [(2024, 2, x, y, leaf(5)) for x in (0, 1) for y in (0, 1)]
    df = spark.createDataFrame(rows, "yr INT, z INT, x INT, y INT, tile BINARY")
    tf.gbx_tiles_write(df, name, mode="overwrite", time_col="yr")
    try:
        tf.gbx_tiles_build_overviews(spark, name, 0)
        assert "gbx.tiles.overviews" in props(spark, name)
        assert not spark.catalog.tableExists(f"{name}__gbx_state")
        with pytest.raises(Exception, match="yr.*Fix: "):
            tf.gbx_tiles_build_overviews(spark, name, 0, time="latest")
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_property_record_of_an_older_build_becomes_step_records(spark, table):
    from databricks.labs.gbx.tiles import _overviews as ov

    tf.gbx_tiles_build_overviews(spark, table, 0)
    recs = [json.loads(r) for r in state(spark, table).values()]
    spark.sql(f"DROP TABLE {table}__gbx_state")
    rec = dict(
        {
            k: recs[0][k]
            for k in ("resampling", "encoding", "nodata_height", "background")
        },
        from_z=2,
        built_to=0,
        fingerprint=ov._fingerprint(spark, table, 2, ["t"]),
    )
    ov._record(spark, table, rec)
    version = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"]
    tf.gbx_tiles_build_overviews(spark, table, 0)  # nothing to rebuild
    assert len(state(spark, table)) == 2
    assert "gbx.tiles.overviews" not in props(spark, table)
    after = spark.sql(f"DESCRIBE HISTORY {table}").collect()
    assert not [
        r for r in after if r["version"] > version and r["operation"] == "MERGE"
    ]
    assert count_z(spark, table, 0) == 2


def test_frame_source_refuses_a_time(spark):
    df = spark.createDataFrame([(0, 0, 0, leaf(1))], "z INT, x INT, y INT, tile BINARY")
    with pytest.raises(ValueError, match="Fix: "):
        tf.gbx_tiles_build_overviews(spark, df, 0, time="latest")
