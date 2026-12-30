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
