"""gbx_tile_id and gbx_tile_zxy as SQL functions at the Python level: int64 stays exact, NULLs stay NULL."""

import pytest
from pmtiles.tile import zxy_to_tileid

from databricks.labs.gbx import manager as gbx_manager

pytestmark = pytest.mark.delta

BIG = [(28, 123456789, 98765432), (31, (1 << 31) - 1, 5), (27, 0, (1 << 27) - 1)]


def _register(spark):
    gbx_manager.register_family(spark, ("gbx_tile_",), level="L3")


def test_tile_id_exact_past_2_53_with_nulls_in_batch(spark):
    _register(spark)
    rows = BIG + [
        (None, 1, 1),
        (3, 9, 0),
    ]  # a NULL and an out-of-range row in the same batch
    df = spark.createDataFrame(rows, "z INT, x INT, y INT")
    got = [r.t for r in df.selectExpr("gbx_tile_id(z, x, y) AS t").collect()]
    assert got == [zxy_to_tileid(*t) for t in BIG] + [None, None]


def test_tile_zxy_round_trip_exact(spark):
    _register(spark)
    ids = [zxy_to_tileid(*t) for t in BIG] + [None, -1]
    df = spark.createDataFrame([(i,) for i in ids], "tid BIGINT")
    got = [
        None if r.s is None else (r.s.z, r.s.x, r.s.y)
        for r in df.selectExpr("gbx_tile_zxy(tid) AS s").collect()
    ]
    assert got == BIG + [None, None]


@pytest.fixture
def arrow_python_udfs(spark):
    """``spark.sql.execution.pythonUDF.arrow.enabled=true`` on the shared local session, restored afterwards."""
    key = "spark.sql.execution.pythonUDF.arrow.enabled"
    old = spark.conf.get(key, None)
    spark.conf.set(key, "true")
    yield
    if old is None:
        spark.conf.unset(key)
    else:
        spark.conf.set(key, old)


def test_ids_past_2_53_with_nulls_stay_exact_with_arrow_python_udfs_on(
    spark, arrow_python_udfs
):
    """The row fallback must not take pandas (a BIGINT with a NULL becomes float64) when Arrow Python UDFs are on."""
    _register(spark)
    ids = [zxy_to_tileid(*t) for t in BIG] + [None, zxy_to_tileid(31, 5, 7)]
    df = spark.createDataFrame([(i,) for i in ids], "tid BIGINT").coalesce(1)
    got = [
        None if r.s is None else (r.s.z, r.s.x, r.s.y)
        for r in df.selectExpr("gbx_tile_zxy(tid) AS s").collect()
    ]
    assert got == BIG + [None, (31, 5, 7)]
    back = df.selectExpr("gbx_tile_zxy(tid) AS s").selectExpr(
        "gbx_tile_id(s.z, s.x, s.y) AS t"
    )
    assert [r.t for r in back.collect()] == ids


def test_row_fallback_pins_use_arrow_false(spark, arrow_python_udfs):
    """PySpark 4.0 has no arrow_udf: the row fallback, built while Arrow Python UDFs are on, is still a plain batched
    Python UDF (the eval type is chosen when the UDF is created), so no value takes the Arrow/pandas route.
    """
    from pyspark.sql import functions as F
    from pyspark.util import PythonEvalType

    from databricks.labs.gbx.tiles import _udfs

    if getattr(F, "arrow_udf", None) is not None:
        pytest.skip("PySpark 4.1+ builds Arrow UDFs, not the row fallback")
    for built in _udfs._build():
        assert built.evalType == PythonEvalType.SQL_BATCHED_UDF
