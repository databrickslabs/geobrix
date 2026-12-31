"""gbx_tiles_write: the Spark round trips of a one-step append are pinned (each is 1 to 5 s on Serverless)."""

import collections
import datetime as dt

import pytest

from databricks.labs.gbx.tiles.functions import gbx_tiles_write

pytestmark = pytest.mark.delta
PNG = b"\x89PNG\r\n\x1a\n" + bytes(16)
UTC = dt.timezone.utc
H0 = dt.datetime(2026, 6, 1, tzinfo=UTC)
SCHEMA = "t TIMESTAMP, z INT, x INT, y INT, bytes BINARY"


def _hours(spark, hours):
    rows = [
        (H0 + dt.timedelta(hours=h), z, x, y, PNG)
        for h in hours
        for z, x, y in ((0, 0, 0), (1, 1, 0), (1, 0, 0))
    ]
    return spark.createDataFrame(rows, SCHEMA)


@pytest.fixture
def spy(spark_delta, monkeypatch):
    """Counts the statements (``spark.sql``) and the actions (collect, count, first) a write issues."""
    DataFrame = type(spark_delta.range(1))

    calls = collections.Counter()
    real_sql = type(spark_delta).sql

    def sql(self, q, *a, **k):
        word = " ".join(str(q).split())[:40].split(" ")
        calls["sql:" + (" ".join(word[:2]).upper())] += 1
        return real_sql(self, q, *a, **k)

    monkeypatch.setattr(type(spark_delta), "sql", sql)
    if "sql" in vars(spark_delta):
        # the session is shared by the directory: an attribute an earlier test left on it would hide the class's patch
        monkeypatch.delattr(spark_delta, "sql")
    for name in ("collect", "count", "first"):
        real = getattr(DataFrame, name)

        def wrap(self, *a, _real=real, _name=name, **k):
            calls["action:" + _name] += 1
            return _real(self, *a, **k)

        monkeypatch.setattr(DataFrame, name, wrap)
    return calls


def _append_counts(spark, spy, table, **kw):
    gbx_tiles_write(_hours(spark, [0, 1, 2]), table, time_col="t", period="PT1H")
    spy.clear()
    gbx_tiles_write(
        _hours(spark, [3]), table, mode="append", time_col="t", period="PT1H", **kw
    )
    out = dict(spy)
    spark.sql(f"DROP TABLE {table}")
    return out


def test_a_one_hour_append_issues_a_pinned_number_of_round_trips(spark_delta, spy):
    """Each is a Spark job or a Delta statement; the extent and the steps of the table come from ONE scan, and the
    stage for repeated keys is dropped only when it was made. DESCRIBE HISTORY twice is the concurrent-writer check:
    the version before the table is read and the version after the ALTER bracket it."""
    counts = _append_counts(spark_delta, spy, "default.tt_cost_append")
    assert counts == {
        "action:collect": 9,
        "sql:ALTER TABLE": 1,
        "sql:DESCRIBE HISTORY": 2,
        "sql:DROP TABLE": 1,  # the stage; no stage for repeated keys was made
        "sql:MERGE INTO": 1,
        "sql:SHOW TABLES": 1,
        "sql:SHOW TBLPROPERTIES": 2,
    }, sorted(counts.items())


def test_the_stage_for_repeated_keys_is_dropped_when_it_was_made(spark_delta, spy):
    from databricks.labs.gbx.pyvx._mvt import encode_layer

    def mvt(name, k):
        return encode_layer(
            [{"geometry": "POINT (10 10)", "properties": {"k": k}}], name
        )

    t = "default.tt_cost_dups"
    rows = [(3, 1, 1, mvt("a", 1)), (3, 1, 1, mvt("b", 2))]
    gbx_tiles_write(
        spark_delta.createDataFrame(rows, "z INT, x INT, y INT, bytes BINARY"), t
    )
    assert spy["sql:DROP TABLE"] == 2  # the stage and the stage of the merged keys
    left = spark_delta.sql(
        "SHOW TABLES IN default LIKE '__gbx_tiles_stage_*'"
    ).collect()
    assert not left
    spark_delta.sql(f"DROP TABLE {t}")
