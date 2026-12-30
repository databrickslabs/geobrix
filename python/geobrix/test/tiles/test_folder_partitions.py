"""gbx_tiles_to_folder fans a table out over tasks: the writer is one file per tile in one loop per partition."""

import os

import pytest

from databricks.labs.gbx.tiles import functions as tf

pytestmark = pytest.mark.delta
DDL = "z INT, x INT, y INT, tile BINARY"
PNG = b"\x89PNG\r\n\x1a\n" + bytes(16)


def _table(spark, request, n):
    name = f"folder_partitions_{n}_{os.getpid()}"
    rows = [(5, x, y, PNG) for x in range(n) for y in range(n)]
    tf.gbx_tiles_write(spark.createDataFrame(rows, DDL), name, mode="overwrite")
    request.addfinalizer(lambda: spark.sql(f"DROP TABLE IF EXISTS {name}"))
    return name


def test_the_folder_write_is_spread_over_partitions_by_tile(
    spark, request, tmp_path, monkeypatch
):
    """A plain scan of a small table is one or two partitions, which would write a county one tile at a time."""
    name = _table(spark, request, 6)
    DataFrame = type(spark.range(1))
    seen = []
    real = DataFrame.repartition

    def spy(self, *args, **kw):
        seen.append(args)
        return real(self, *args, **kw)

    monkeypatch.setattr(DataFrame, "repartition", spy)
    out = tf.gbx_tiles_to_folder(spark, name, str(tmp_path / "f"))
    assert out == str(tmp_path / "f")
    folder = [a for a in seen if a and isinstance(a[0], int)]
    assert folder, "the folder write did not repartition"
    n, *cols = folder[-1]
    assert n > 1 and cols == ["z", "x", "y"]
    files = [
        f for _r, _d, fs in os.walk(tmp_path / "f") for f in fs if f.endswith(".png")
    ]
    assert len(files) == 36


def test_the_folder_series_write_is_spread_over_partitions_by_step_and_tile(
    spark, request, tmp_path, monkeypatch
):
    """A series is one write of every step; fanned out by step and tile, not a plain scan."""
    import datetime as dt

    name = f"folder_series_partitions_{os.getpid()}"
    t0 = dt.datetime(2026, 6, 1, tzinfo=dt.timezone.utc)
    rows = [
        (t0 + dt.timedelta(hours=h), 5, x, y, PNG)
        for h in range(3)
        for x in range(3)
        for y in range(3)
    ]
    tf.gbx_tiles_write(
        spark.createDataFrame(rows, "t TIMESTAMP, " + DDL),
        name,
        mode="overwrite",
        time_col="t",
    )
    request.addfinalizer(lambda: spark.sql(f"DROP TABLE IF EXISTS {name}"))
    DataFrame = type(spark.range(1))
    seen = []
    real = DataFrame.repartition

    def spy(self, *args, **kw):
        seen.append(args)
        return real(self, *args, **kw)

    monkeypatch.setattr(DataFrame, "repartition", spy)
    tf.gbx_tiles_to_folder(spark, name, str(tmp_path / "s"), time="all")
    series = [a for a in seen if a and isinstance(a[0], int)]
    assert series, "the folder series write did not repartition"
    n, *cols = series[-1]
    assert n > 1 and [str(c) for c in cols][1:] == ["z", "x", "y"]
    assert "t" in str(cols[0])
    files = [
        f for _r, _d, fs in os.walk(tmp_path / "s") for f in fs if f.endswith(".png")
    ]
    assert len(files) == 27
