"""L3 UDFs for gbx_tile_id / gbx_tile_zxy / gbx_tiles_time_token.

int64 stays exact: pyarrow in and out (``arrow_udf``, PySpark 4.1+), else an exact row UDF. Never a pandas UDF: pandas
turns a BIGINT column with a NULL into float64, so ids past 2**53 round.

A NULL argument, or one outside the tile pyramid (zoom beyond 31, a column or row beyond 2^z - 1, an id past the last
tile), answers NULL on every row, in the same batch as valid rows.
"""

# Before the pyspark imports: one clear error when PySpark is missing.
from databricks.labs.gbx import _pyspark  # noqa: F401

# isort: split

import datetime as dt

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

from databricks.labs.gbx.tiles import _hilbert as H

ZXY = StructType(
    [
        StructField("z", IntegerType()),
        StructField("x", IntegerType()),
        StructField("y", IntegerType()),
    ]
)


def _ints(arr: pa.Array):
    """(int64 values, valid mask) of an Arrow column. The null bitmap gives the mask and nulls are filled before the cast,
    so no row passes through a float. A non-integral or non-finite float is not valid; an all-NULL column is all invalid,
    and so is a column of any other type (text, decimal, bool, date): the row form answers NULL for those too.
    """
    if isinstance(arr, pa.ChunkedArray):
        arr = arr.combine_chunks()
    valid = np.asarray(arr.is_valid().to_numpy(zero_copy_only=False), dtype=bool)
    if pa.types.is_null(arr.type):
        return np.zeros(len(arr), dtype=np.int64), valid
    if pa.types.is_floating(arr.type):
        f = pc.fill_null(arr, 0).to_numpy(zero_copy_only=False).astype("float64")
        whole = np.isfinite(f) & (f == np.floor(f)) & (np.abs(f) < 2.0**63)
        return np.where(whole, f, 0.0).astype(np.int64), valid & whole
    if not pa.types.is_integer(arr.type):
        return np.zeros(len(arr), dtype=np.int64), np.zeros(len(arr), dtype=bool)
    vals = pc.fill_null(arr, 0).cast(pa.int64()).to_numpy(zero_copy_only=False)
    return vals, valid


def _tile_id_arrow(z: pa.Array, x: pa.Array, y: pa.Array) -> pa.Array:
    (zv, zm), (xv, xm), (yv, ym) = _ints(z), _ints(x), _ints(y)
    ids, ok = H.tile_id_vec(zv, xv, yv, zm & xm & ym)
    return pa.array(ids, type=pa.int64(), mask=~ok)


def _tile_zxy_arrow(tid: pa.Array) -> pa.Array:
    tv, tm = _ints(tid)
    z, x, y, ok = H.tile_zxy_vec(tv, tm)
    return pa.StructArray.from_arrays(
        [pa.array(z, pa.int32()), pa.array(x, pa.int32()), pa.array(y, pa.int32())],
        names=["z", "x", "y"],
        mask=pa.array(~ok),
    )


def _build():
    arrow_udf = getattr(
        F, "arrow_udf", None
    )  # PySpark 4.1+: pyarrow in / out, no pandas hop
    if arrow_udf is not None:
        return arrow_udf(LongType())(_tile_id_arrow), arrow_udf(ZXY)(_tile_zxy_arrow)
    return (
        # useArrow=False: with spark.sql.execution.pythonUDF.arrow.enabled the values would go through pandas
        F.udf(lambda z, x, y: H.tile_id(z, x, y), LongType(), useArrow=False),
        F.udf(lambda t: H.tile_zxy(t), ZXY, useArrow=False),
    )


tile_id_udf, tile_zxy_udf = _build()


def _time_token(value, period, zone):
    """L3 of gbx_tiles_time_token: a TIMESTAMP_NTZ value (naive wall clock) cut to the period's unit.

    The token rule is ``tiles._time.token``, the one the series writers use; a refusal is its message with this
    function's name in front. ``zone`` has no default here on purpose: a SQL call that leaves it out goes through the
    session wrapper (``zone`` ``'UTC'``), and that wrapper also types ``value`` as TIMESTAMP_NTZ, so Spark casts a
    TIMESTAMP to a wall clock exactly as at the SQL level (a bare UDF would read it in the worker's own zone). The row
    says so with ``needs_sql_function``: a session that cannot create SQL functions does not select this level.
    A year outside 1 to 9999 is refused by Python's own conversion of the value before this function runs.
    """
    from databricks.labs.gbx.tiles import _time as T
    from databricks.labs.gbx.tiles.errors import TileTableError

    if value is None or period is None:
        return None
    z = "UTC" if zone is None else zone
    if z not in ("UTC", "local"):
        raise ValueError(
            f"gbx_tiles_time_token: zone must be UTC or local, not {z!r}. Fix: pass UTC or local, the root's time.zone"
        )
    if isinstance(value, dt.date) and not isinstance(value, dt.datetime):
        value = dt.datetime(value.year, value.month, value.day)
    try:
        return T.token(
            value.replace(tzinfo=dt.timezone.utc) if z == "UTC" else value, period
        )
    except TileTableError as exc:
        raise ValueError(f"gbx_tiles_time_token: {exc}") from None


time_token_udf = F.udf(_time_token, StringType(), useArrow=False)
