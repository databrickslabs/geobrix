"""A FLOAT covering rounds outward (ruling GP-J): the min bound down, the max bound up, to the next float32.

The rounding is Spark SQL arithmetic (``_sql._outward_float``), so it is proved over values in a local Spark session:
bounds float32 cannot hold, exact bounds, powers of two (where the spacing halves), subnormals, zero and the float32
range ends. The product ``st_xmin`` is not needed: the expression takes any numeric value.
"""

import math
import struct

import numpy as np
import pytest

from databricks.labs.gbx.geoparquet import _sql

FLT_MAX = float(np.finfo(np.float32).max)

# Bounds a float32 cannot hold (nearest rounding lands on either side), exact ones, powers of two and their
# neighbours, subnormal and zero, and values beyond the float32 range.
VALUES = [
    0.1, -0.1, 0.3, -0.3, 530000.123456789, -530000.123456789, 180000.987654321, 16777217.0, -16777217.0,
    1.0, -1.0, 2.0, -2.0, 4.0, 0.5, -0.5, 1.0000000001, -1.0000000001, 0.9999999999, -0.9999999999,
    1.0 + 2**-23, 1.0 - 2**-24, 2.0 - 2**-23, 2.0 + 2**-22, 1e-45, -1e-45, 1e-50, -1e-50, 2**-126, -(2**-126),
    2**-126 - 2**-149, 0.0, 12.5, 170.5, -179.999999999, 3.14159265358979, 1e30, -1e30, FLT_MAX, -FLT_MAX,
    FLT_MAX * 1.0000000001, -FLT_MAX * 1.0000000001, 1e39, -1e39,
]  # fmt: skip


def _float32_of(value):
    with np.errstate(over="ignore"):
        return np.float32(value)


def _expected(value, direction):
    """The largest float32 at or below ``value`` (down), or the smallest at or above it (up), by numpy."""
    with np.errstate(over="ignore"):
        return _expected_float(value, direction)


def _expected_float(value, direction):
    f = _float32_of(value)
    if direction == "down":
        if float(f) > value:
            f = np.nextafter(f, np.float32(-np.inf))
        if math.isinf(f) and f > 0:  # past the range: the largest finite
            f = np.float32(FLT_MAX)
        return float(f)
    if float(f) < value:
        f = np.nextafter(f, np.float32(np.inf))
    if math.isinf(f) and f < 0:
        f = np.float32(-FLT_MAX)
    return float(f)


@pytest.fixture(scope="module")
def rounded(spark):
    rows = spark.createDataFrame([(float(v),) for v in VALUES], "v DOUBLE")
    out = rows.selectExpr(
        "v",
        f"{_sql._outward_float('v', 'down')} AS lo",
        f"{_sql._outward_float('v', 'up')} AS hi",
        f"typeof({_sql._outward_float('v', 'down')}) AS t",
    )
    return [r.asDict() for r in out.collect()]


def test_every_bound_rounds_to_the_next_float32_outward(rounded):
    assert len(rounded) == len(VALUES)
    for r in rounded:
        v = r["v"]
        assert r["t"] == "float"
        assert r["lo"] == _expected(v, "down"), (v, "down")
        assert r["hi"] == _expected(v, "up"), (v, "up")


def test_the_float_covering_contains_the_geometry(rounded):
    for r in rounded:
        if abs(r["v"]) <= FLT_MAX:
            assert r["lo"] <= r["v"] <= r["hi"], r
            # tight: no more than one float32 step beyond the value
            assert r["hi"] == r["lo"] or np.nextafter(
                np.float32(r["lo"]), np.float32(np.inf)
            ) >= np.float32(r["hi"])


def test_a_bound_float32_cannot_represent_is_widened_not_rounded_in(rounded):
    by = {r["v"]: r for r in rounded}
    # 16777217 = 2^24 + 1 is the first integer float32 cannot hold: its neighbours are 2^24 and 2^24 + 2
    assert (by[16777217.0]["lo"], by[16777217.0]["hi"]) == (16777216.0, 16777218.0)
    # 0.1 as a double lies between two float32 values; nearest rounding lands on one of them, outward takes both
    lo, hi = by[0.1]["lo"], by[0.1]["hi"]
    assert lo < 0.1 < hi and struct.unpack("<f", struct.pack("<f", 0.1))[0] in (lo, hi)
    # an exact bound stays put
    assert (by[2.0]["lo"], by[2.0]["hi"]) == (2.0, 2.0) and (
        by[-0.5]["lo"],
        by[-0.5]["hi"],
    ) == (-0.5, -0.5)


def test_null_stays_null(spark):
    row = spark.sql(
        f"SELECT {_sql._outward_float('CAST(NULL AS DOUBLE)', 'down')} AS lo, "
        f"{_sql._outward_float('CAST(NULL AS DOUBLE)', 'up')} AS hi"
    ).collect()[0]
    assert (row.lo, row.hi) == (None, None)


def test_bbox_struct_uses_it_for_float_fields_only():
    fields = (
        ("xmin", "xmin", "FLOAT"),
        ("ymin", "ymin", "DOUBLE"),
        ("xmax", "xmax", "FLOAT"),
        ("zmin", None, "FLOAT"),
    )
    text = _sql.bbox_struct("`g`", fields, "`c`")
    # no lambda: Spark folds the repeated deterministic st_xmin(g) (a plan check on Databricks, Task 20)
    assert "transform(" not in text and "x ->" not in text
    assert text.count("st_xmin(`g`)") > 2 and text.count("st_xmax(`g`)") > 2
    assert (
        "'ymin', CAST(st_ymin(`g`) AS DOUBLE)" in text
        and "'zmin', CAST(`c`.`zmin` AS FLOAT)" in text
    )
    assert "AS FLOAT" not in _sql.bbox_struct("`g`")
