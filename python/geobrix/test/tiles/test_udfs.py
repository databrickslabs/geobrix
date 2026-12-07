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
