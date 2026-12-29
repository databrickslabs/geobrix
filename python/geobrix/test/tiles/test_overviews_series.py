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
        with pytest.raises(Exception, match="yr.*Fix: .*make_date"):
            tf.gbx_tiles_build_overviews(spark, name, 0, time="latest")
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def as_c_built(spark, table, **settings):
    """Turn the table's step records into the one ``gbx.tiles.overviews`` property record C wrote (``settings``
    overrides the recorded build settings)."""
    from databricks.labs.gbx.tiles import _overviews as ov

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
    ov._record(spark, table, dict(rec, **settings))


def test_property_record_of_an_older_build_becomes_step_records(spark, table):
    tf.gbx_tiles_build_overviews(spark, table, 0)
    as_c_built(spark, table)
    version = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"]
    tf.gbx_tiles_build_overviews(spark, table, 0)  # nothing to rebuild
    assert len(state(spark, table)) == 2
    assert "gbx.tiles.overviews" not in props(spark, table)
    after = spark.sql(f"DESCRIBE HISTORY {table}").collect()
    assert not [
        r for r in after if r["version"] > version and r["operation"] == "MERGE"
    ]
    assert count_z(spark, table, 0) == 2


def test_a_step_added_after_a_c_build_is_built_and_the_others_kept(spark, table):
    tf.gbx_tiles_build_overviews(spark, table, 0)
    as_c_built(spark, table)
    write(spark, table, [2])
    tf.gbx_tiles_build_overviews(spark, table, 0, time="latest")  # not refused
    assert set(state(spark, table)) == {
        "2026-06-01T00:00:00Z",
        "2026-06-01T01:00:00Z",
        "2026-06-01T02:00:00Z",
    }
    assert count_z(spark, table, 0) == 3 and count_z(spark, table, 1) == 3
    assert "gbx.tiles.overviews" not in props(spark, table)


def test_replace_of_one_step_keeps_the_levels_of_the_others(spark, table):
    tf.gbx_tiles_build_overviews(spark, table, 0)
    as_c_built(spark, table)
    write(spark, table, [2])
    tf.gbx_tiles_build_overviews(
        spark, table, 0, replace=True, time=[H0 + dt.timedelta(hours=2)]
    )
    assert count_z(spark, table, 0) == 3 and count_z(spark, table, 1) == 3


def test_changed_leaves_under_a_c_record_need_every_step_replaced(spark, table):
    tf.gbx_tiles_build_overviews(spark, table, 0)
    as_c_built(spark, table)
    spark.sql(
        f"DELETE FROM {table} WHERE z = 2 AND x = 0 AND y = 0 AND t = TIMESTAMP'2026-06-01 01:00:00Z'"
    )
    with pytest.raises(Exception, match="stale.*Fix: .*time=.all"):
        tf.gbx_tiles_build_overviews(spark, table, 0)
    one = [H0 + dt.timedelta(hours=1)]
    with pytest.raises(Exception, match="not in time=.*Fix: .*time=.all"):
        tf.gbx_tiles_build_overviews(spark, table, 0, replace=True, time=one)
    assert count_z(spark, table, 0) == 2  # nothing was deleted
    tf.gbx_tiles_build_overviews(spark, table, 0, replace=True)
    assert count_z(spark, table, 0) == 2
    assert "gbx.tiles.overviews" not in props(spark, table)


def test_overwrite_with_the_same_rows_rebuilds_the_overviews(spark, table):
    tf.gbx_tiles_build_overviews(spark, table, 0)
    write(spark, table, [0, 1], mode="overwrite")
    assert count_z(spark, table, 0) == 0
    assert state(spark, table) == {}
    tf.gbx_tiles_build_overviews(spark, table, 0)
    assert count_z(spark, table, 0) == 2


def test_a_table_created_again_under_the_name_rebuilds_the_overviews(spark, table):
    tf.gbx_tiles_build_overviews(spark, table, 0)
    spark.sql(f"DROP TABLE {table}")  # the sidecar stays: it belonged to the old table
    write(
        spark, table, [0, 1], mode="append"
    )  # creates it: no overwrite to clear the records
    assert len(state(spark, table)) == 2  # stale records of the table that was dropped
    tf.gbx_tiles_build_overviews(spark, table, 0)
    assert count_z(spark, table, 0) == 2


def two_tilesets(spark, name):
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


def built_steps(spark, name):
    return {
        (r["ts"], r["t"].astimezone(UTC))
        for r in spark.table(name).where("z = 0").collect()
    }


@pytest.mark.parametrize(
    "time,want",
    [
        ([H0 + dt.timedelta(hours=2)], {("b", 2)}),  # a list naming a step only b has
        ((H0 + dt.timedelta(hours=2), None), {("b", 2)}),  # a range only b reaches
        ([H0, H0 + dt.timedelta(hours=1)], {("a", 0), ("a", 1), ("b", 1)}),
        ((None, H0 + dt.timedelta(hours=1)), {("a", 0), ("a", 1), ("b", 1)}),
    ],
)
def test_lists_and_ranges_name_steps_of_any_tileset(spark, time, want):
    name = f"ovr_ts2_{os.getpid()}"
    two_tilesets(spark, name)
    try:
        tf.gbx_tiles_build_overviews(spark, name, 0, time=time)
        assert built_steps(spark, name) == {
            (ts, H0 + dt.timedelta(hours=h)) for ts, h in want
        }
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        spark.sql(f"DROP TABLE IF EXISTS {name}__gbx_state")


def test_a_step_no_tileset_has_is_refused(spark):
    name = f"ovr_ts3_{os.getpid()}"
    two_tilesets(spark, name)
    try:
        with pytest.raises(Exception, match="no step.*Fix: "):
            tf.gbx_tiles_build_overviews(
                spark, name, 0, time=[H0 + dt.timedelta(hours=5)]
            )
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        spark.sql(f"DROP TABLE IF EXISTS {name}__gbx_state")


def test_a_large_selection_uses_a_semi_join_and_a_merge_delete(
    spark, table, monkeypatch
):
    from databricks.labs.gbx.tiles import _overviews as ov

    monkeypatch.setattr(ov, "LITERAL_MAX", 1)  # two steps is "large"
    h = [H0, H0 + dt.timedelta(hours=1)]
    write(spark, table, [2])
    tf.gbx_tiles_build_overviews(spark, table, 0, time=h)
    assert set(state(spark, table)) == {"2026-06-01T00:00:00Z", "2026-06-01T01:00:00Z"}
    assert count_z(spark, table, 0) == 2
    tf.gbx_tiles_build_overviews(
        spark, table, 0, time=h, replace=True
    )  # MERGE ... DELETE
    assert count_z(spark, table, 0) == 2 and count_z(spark, table, 2) == 12


def test_two_first_builds_both_create_the_sidecar():
    from databricks.labs.gbx.tiles import _overviews as ov

    class Spark:
        """A session where another build created the sidecar between the existence check and the CREATE."""

        def __init__(self):
            self.made = False
            self.catalog = self

        def tableExists(self, name):
            seen, self.made = self.made, True
            return seen

        def sql(self, text):
            raise RuntimeError("[TABLE_OR_VIEW_ALREADY_EXISTS] already exists")

    assert ov._open_state(Spark(), "t", "id") == "t__gbx_state"


def drop_leaves(spark, table, hour):
    """Delete the leaf tiles of one step, keeping its overview rows."""
    spark.sql(
        f"DELETE FROM {table} WHERE z = 2 AND t = TIMESTAMP'2026-06-01 0{hour}:00:00Z'"
    )


def rows_of(spark, table, hour, where="z < 2"):
    return (
        spark.table(table)
        .where(f"{where} AND t = TIMESTAMP'2026-06-01 0{hour}:00:00Z'")
        .count()
    )


def test_a_step_whose_leaves_are_gone_loses_its_overviews_under_a_c_record(
    spark, table
):
    tf.gbx_tiles_build_overviews(spark, table, 0)
    as_c_built(spark, table)
    drop_leaves(spark, table, 1)
    with pytest.raises(Exception, match="changed or were added.*Fix: .*time=.all"):
        tf.gbx_tiles_build_overviews(spark, table, 0)
    tf.gbx_tiles_build_overviews(
        spark, table, 0, replace=True
    )  # no loop back to itself
    assert rows_of(spark, table, 1) == 0
    assert rows_of(spark, table, 0) > 0 and count_z(spark, table, 0) == 1
    assert set(state(spark, table)) == {"2026-06-01T00:00:00Z"}
    assert "gbx.tiles.overviews" not in props(spark, table)


def test_a_step_whose_leaves_are_gone_loses_overviews_and_record(spark, table, caplog):
    tf.gbx_tiles_build_overviews(spark, table, 0)
    drop_leaves(spark, table, 1)
    with caplog.at_level("WARNING"):
        tf.gbx_tiles_build_overviews(spark, table, 0)  # no replace needed
    assert "removed the overviews of 1 step(s) whose leaf tiles are gone" in caplog.text
    assert rows_of(spark, table, 1) == 0 and rows_of(spark, table, 0) > 0
    assert set(state(spark, table)) == {"2026-06-01T00:00:00Z"}


def test_latest_is_the_latest_step_with_leaf_tiles(spark, table):
    tf.gbx_tiles_build_overviews(spark, table, 0)
    drop_leaves(spark, table, 1)  # step 1 has overview rows only
    tf.gbx_tiles_build_overviews(
        spark, table, 0, time="latest"
    )  # step 0: built, nothing to do
    assert rows_of(spark, table, 1) > 0
    assert set(state(spark, table)) == {"2026-06-01T00:00:00Z", "2026-06-01T01:00:00Z"}
    tf.gbx_tiles_build_overviews(
        spark, table, 0
    )  # a series form that selects it removes them
    assert rows_of(spark, table, 1) == 0


def test_a_tileset_with_coarser_leaves_is_left_alone(spark):
    """Tilesets of different finest zooms: a plain build must not read the coarser one's leaf tiles as stale overviews."""
    name = f"ovr_mixed_{os.getpid()}"
    rows = [("a", H0, 2, x, y, leaf(1)) for x in range(4) for y in range(4)] + [
        ("b", H0, 3, x, y, leaf(2)) for x in range(8) for y in range(8)
    ]
    df = spark.createDataFrame(
        rows, "ts STRING, t TIMESTAMP, z INT, x INT, y INT, tile BINARY"
    )
    tf.gbx_tiles_write(df, name, mode="overwrite", time_col="t", tileset_col="ts")
    try:
        tf.gbx_tiles_build_overviews(spark, name, 0)
        per = {
            (r["ts"], r["z"]): r["n"]
            for r in spark.sql(
                f"SELECT ts, z, count(*) n FROM {name} GROUP BY ts, z"
            ).collect()
        }
        assert per[("a", 2)] == 16 and not [k for k in per if k[0] == "a" and k[1] != 2]
        assert per[("b", 3)] == 64 and per[("b", 0)] == 1
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        spark.sql(f"DROP TABLE IF EXISTS {name}__gbx_state")


def test_a_step_coarser_than_from_z_keeps_its_tiles(spark, table):
    write(spark, table, [2])  # steps 0, 1, 2 at z2
    finer = [
        (H0 + dt.timedelta(hours=3), 3, x, y, leaf(4))
        for x in range(8)
        for y in range(8)
    ]
    df = spark.createDataFrame(finer, "t TIMESTAMP, z INT, x INT, y INT, tile BINARY")
    tf.gbx_tiles_write(df, table, mode="append", time_col="t")
    tf.gbx_tiles_build_overviews(spark, table, 0, from_z=3)
    for hour in (0, 1, 2):
        assert rows_of(spark, table, hour, "z = 2") == 4  # leaf tiles untouched
        assert rows_of(spark, table, hour) == 0
    assert set(state(spark, table)) == {"2026-06-01T03:00:00Z"}


def test_a_refused_build_removes_nothing(spark, table):
    tf.gbx_tiles_build_overviews(spark, table, 0)
    drop_leaves(spark, table, 1)  # step 1: recorded, leaves gone
    spark.sql(
        f"DELETE FROM {table} WHERE z = 2 AND x = 0 AND y = 0 AND t = TIMESTAMP'2026-06-01 00:00:00Z'"
    )  # step 0: leaves changed
    with pytest.raises(Exception, match="2026-06-01T00:00:00Z.*Fix: .*replace=True"):
        tf.gbx_tiles_build_overviews(spark, table, 0)
    assert rows_of(spark, table, 1) > 0
    assert set(state(spark, table)) == {"2026-06-01T00:00:00Z", "2026-06-01T01:00:00Z"}


def test_frame_source_refuses_a_time(spark):
    df = spark.createDataFrame([(0, 0, 0, leaf(1))], "z INT, x INT, y INT, tile BINARY")
    with pytest.raises(ValueError, match="Fix: "):
        tf.gbx_tiles_build_overviews(spark, df, 0, time="latest")


def rewrite_coarse(spark, table, hour, mode="merge"):
    """Write the step's one z1 tile again as a SOURCE tile (new bytes), inside the levels its record names."""
    df = spark.createDataFrame(
        [(H0 + dt.timedelta(hours=hour), 1, 0, 0, leaf(200))],
        "t TIMESTAMP, z INT, x INT, y INT, tile BINARY",
    )
    tf.gbx_tiles_write(df, table, mode=mode, time_col="t")


def tile_of(spark, table, hour, z):
    rows = (
        spark.table(table)
        .where(f"z = {z} AND t = TIMESTAMP'2026-06-01 0{hour}:00:00Z'")
        .collect()
    )
    return [bytes(r["tile"]) for r in rows]


def test_source_tiles_rewritten_into_a_built_step_survive_a_build(spark, table):
    """A step built from z2 loses its leaves and is written again at z1: the new z1 tiles are sources, not overviews."""
    tf.gbx_tiles_build_overviews(spark, table, 0)
    drop_leaves(spark, table, 1)
    rewrite_coarse(spark, table, 1)
    tf.gbx_tiles_build_overviews(spark, table, 0)  # no replace
    assert tile_of(spark, table, 1, 1) == [leaf(200)]


def test_a_write_forgets_only_the_steps_it_writes(spark, table):
    tf.gbx_tiles_build_overviews(spark, table, 0)
    before = state(spark, table)
    write(spark, table, [2])  # an append of a new step
    assert state(spark, table) == before
    rewrite_coarse(spark, table, 1)  # a merge into step 1
    assert state(spark, table) == {
        "2026-06-01T00:00:00Z": before["2026-06-01T00:00:00Z"]
    }


def test_a_refused_write_keeps_the_records(spark, table):
    tf.gbx_tiles_build_overviews(spark, table, 0)
    before = state(spark, table)
    with pytest.raises(Exception, match="already exist"):
        rewrite_coarse(spark, table, 1, mode="append")  # the z1 key is taken
    assert state(spark, table) == before


def test_source_tiles_rewritten_under_a_c_record_survive_a_plain_build(spark, table):
    tf.gbx_tiles_build_overviews(spark, table, 0)
    as_c_built(spark, table)
    drop_leaves(spark, table, 1)
    rewrite_coarse(spark, table, 1)
    with pytest.raises(Exception, match="changed or were added.*Fix: "):
        tf.gbx_tiles_build_overviews(spark, table, 0)  # refused, nothing removed
    assert tile_of(spark, table, 1, 1) == [leaf(200)]


def test_a_step_built_from_another_from_z_whose_leaves_are_gone_is_removed(
    spark, table, caplog
):
    tf.gbx_tiles_build_overviews(spark, table, 0)  # steps 0 and 1 from z2
    finer = [
        (H0 + dt.timedelta(hours=3), 3, x, y, leaf(4))
        for x in range(8)
        for y in range(8)
    ]
    df = spark.createDataFrame(finer, "t TIMESTAMP, z INT, x INT, y INT, tile BINARY")
    tf.gbx_tiles_write(df, table, mode="append", time_col="t")  # from_z is now 3
    drop_leaves(spark, table, 1)
    with caplog.at_level("WARNING"):
        tf.gbx_tiles_build_overviews(spark, table, 0)
    assert "removed the overviews of 1 step(s) whose leaf tiles are gone" in caplog.text
    assert rows_of(spark, table, 1, "z < 3") == 0  # step 1: its recorded levels
    assert rows_of(spark, table, 0, "z = 2") == 4  # step 0: its leaves are still there
    assert rows_of(spark, table, 0) == 2
    assert set(state(spark, table)) == {"2026-06-01T00:00:00Z", "2026-06-01T03:00:00Z"}


def test_a_replace_that_stopped_leaves_no_orphan_levels(spark, table, monkeypatch):
    from databricks.labs.gbx.tiles import _overviews as ov

    tf.gbx_tiles_build_overviews(spark, table, 0)

    def stop(self, cond):
        raise RuntimeError("stopped")

    with monkeypatch.context() as m:
        m.setattr(ov._StepFilter, "delete", stop)
        with pytest.raises(
            RuntimeError, match="stopped"
        ):  # after its records, before its DELETE
            tf.gbx_tiles_build_overviews(
                spark, table, 0, replace=True, time=[H0 + dt.timedelta(hours=1)]
            )
    assert json.loads(state(spark, table)["2026-06-01T01:00:00Z"])["built_to"] == 2
    drop_leaves(spark, table, 1)
    tf.gbx_tiles_build_overviews(spark, table, 0)
    assert rows_of(spark, table, 1) == 0
    assert set(state(spark, table)) == {"2026-06-01T00:00:00Z"}


def test_replace_over_a_c_record_of_other_settings_removes_gone_steps(spark, table):
    tf.gbx_tiles_build_overviews(spark, table, 0)
    as_c_built(spark, table, resampling="nearest")
    drop_leaves(spark, table, 1)
    tf.gbx_tiles_build_overviews(spark, table, 0, replace=True)
    assert rows_of(spark, table, 1) == 0
    assert rows_of(spark, table, 0) == 2
    assert set(state(spark, table)) == {"2026-06-01T00:00:00Z"}
    assert "gbx.tiles.overviews" not in props(spark, table)


def version_of(spark, table):
    return spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"]


def test_a_merge_rerun_with_the_same_leaves_is_skipped(spark, table):
    tf.gbx_tiles_build_overviews(spark, table, 0)
    before = state(spark, table)
    write(
        spark, table, [1], mode="merge"
    )  # the same bytes again: a re-run of the ingest
    assert state(spark, table) == before  # a write at the leaf zoom keeps the record
    version = version_of(spark, table)
    tf.gbx_tiles_build_overviews(
        spark, table, 0
    )  # the fingerprint matches: nothing to do
    assert version_of(spark, table) == version


def test_a_corrected_leaf_is_refused_as_changed_and_a_new_step_still_builds(
    spark, table
):
    tf.gbx_tiles_build_overviews(spark, table, 0)
    write(spark, table, [1], mode="merge", v=50)  # corrected leaf tiles of step 1
    write(spark, table, [2])  # a new step
    with pytest.raises(Exception) as err:
        tf.gbx_tiles_build_overviews(spark, table, 0)
    what = str(err.value).split("Fix:")[0]
    assert "leaf tiles of 2026-06-01T01:00:00Z changed" in what
    assert "00:00:00Z" not in what.replace("01:00:00Z", "")
    assert "02:00:00Z" not in what
    assert "time=" in str(err.value).split("Fix:")[1]
    tf.gbx_tiles_build_overviews(spark, table, 0, time=[H0 + dt.timedelta(hours=2)])
    assert rows_of(spark, table, 2) == 2  # the new step: z1 and z0
    tf.gbx_tiles_build_overviews(
        spark, table, 0, replace=True, time=[H0 + dt.timedelta(hours=1)]
    )
    assert count_z(spark, table, 0) == 3


def test_the_foreign_refusal_of_a_step_names_its_time(spark, table):
    tf.gbx_tiles_build_overviews(spark, table, 0)
    spark.sql(
        f"DELETE FROM {table}__gbx_state WHERE time_text = '2026-06-01T01:00:00Z'"
    )
    with pytest.raises(Exception, match="did not build") as err:
        tf.gbx_tiles_build_overviews(spark, table, 0)
    fix = str(err.value).split("Fix:")[1]
    assert "replace=True" in fix and "time=" in fix and "2026-06-01T01:00:00Z" in fix
