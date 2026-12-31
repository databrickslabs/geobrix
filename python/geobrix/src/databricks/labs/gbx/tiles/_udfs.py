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
    """The row form of gbx_tiles_time_token: a TIMESTAMP_NTZ value (naive wall clock) cut to the period's unit.

    The token rule is ``tiles._time.token``, the one the series writers use; a refusal is its message with this
    function's name in front. ``zone`` has no default here on purpose: a SQL call that leaves it out goes through the
    session wrapper (``zone`` ``'UTC'``), and that wrapper also types ``value`` as TIMESTAMP_NTZ, so Spark casts a
    TIMESTAMP to a wall clock exactly as at the SQL level. A bare row UDF cannot tell a TIMESTAMP from a TIMESTAMP_NTZ
    (PySpark 4.0 hands both over as a naive datetime), so a session with no SQL functions has no name for it
    (``needs_sql_wrapper``). A year outside 1 to 9999 is refused by Python's own conversion before this function runs.

    A NULL ``value`` or a NULL ``period`` gives NULL, as at the SQL level. A NULL period is never taken as the value's
    finest unit (``tiles._time.token(v, None)``): that unit changes from row to row in an irregular series, so the tokens
    would differ in length; pass the root's ``time.unit`` word instead.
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


def _time_token_arrow(value, period, *zone):
    """The Arrow form (PySpark 4.1+): the batch keeps its column types, so a TIMESTAMP is told from a TIMESTAMP_NTZ.

    A TIMESTAMP is read as the UTC wall clock of its instant (Arrow stores the instant, so the cast to a naive timestamp
    drops the zone and keeps UTC): exact in every session time zone, the two instants of a repeated hour apart. A
    TIMESTAMP_NTZ and a DATE are taken as they stand. ``zone`` may be left out of the call (no wrapper stands in front).
    """
    import pyarrow as pa

    if pa.types.is_timestamp(value.type) and value.type.tz is not None:
        value = value.cast(pa.timestamp(value.type.unit))
    values, periods = value.to_pylist(), period.to_pylist()
    zones = zone[0].to_pylist() if zone else [None] * len(values)
    return pa.array(
        [_time_token(v, p, z) for v, p, z in zip(values, periods, zones)],
        type=pa.string(),
    )


class _TimeTokenUdf:
    """The UDF of gbx_tiles_time_token, in the form the session needs.

    It reads as the row form (``func``, ``returnType``, ``evalType``, and a call builds the row UDF's Column), which is
    exact for a TIMESTAMP_NTZ or DATE value. A registrar asks for :meth:`for_session`. Behind the SQL wrapper the row
    form serves, because the wrapper types ``value`` TIMESTAMP_NTZ and Spark casts a TIMESTAMP to a wall clock.
    Where SQL functions cannot be created (Spark Connect on Serverless) the UDF stands under the SQL name alone, so it
    must see the type of ``value``: PySpark 4.1 and later hand an Arrow UDF a TIMESTAMP with its zone, which the row
    form cannot (PySpark 4.0 gives it a naive datetime for both). There ``for_session`` is the Arrow form when the
    client and the server have it, and ``needs_sql_wrapper`` says when they do not.
    """

    def __init__(self):
        self._row = F.udf(_time_token, StringType(), useArrow=False)
        arrow_udf = getattr(F, "arrow_udf", None)
        self._arrow = (
            None if arrow_udf is None else arrow_udf(_time_token_arrow, StringType())
        )

    def for_session(self, spark):
        """The UDF *spark* runs: the row form behind a SQL wrapper, else the Arrow form. With no SQL function and no Arrow
        UDF on the server (PySpark 4.0, or the capability off) it refuses: the row form would read a TIMESTAMP wrongly.
        """
        from databricks.labs.gbx.manager import capabilities

        if capabilities._sql_functions(spark):
            return self._row
        if self._arrow is None or not capabilities.has(spark, "arrow_scalar_udf"):
            raise RuntimeError(
                "gbx_tiles_time_token cannot see the type of a TIMESTAMP here, and this session cannot create a SQL function "
                "to type it. Fix: call databricks.labs.gbx.tiles.functions.tiles_time_token in Python, "
                "or use the Unity Catalog function created by gbx.uc.install"
            )
        return self._arrow

    def __call__(self, *cols):
        return self._row(*cols)

    def __getattr__(self, name):
        row = self.__dict__.get("_row")
        if row is None or name.startswith("__"):
            raise AttributeError(name)
        return getattr(row, name)


time_token_udf = _TimeTokenUdf()
#: True when the client has no Arrow UDF (PySpark 4.0): the row form is right only behind the SQL wrapper that types its argument.
NEEDS_SQL_WRAPPER = time_token_udf._arrow is None


def needs_sql_wrapper(caps) -> bool:
    """The manifest's ``needs_sql_function`` for gbx_tiles_time_token: True unless the client has the Arrow UDF and the
    session runs it (``Capabilities.arrow_scalar_udf``: a server of Spark 4.1 or later, with the capability on). Where it
    is True and no SQL function can be created the name is not registered, and the manager line says why and names the
    Fix; :meth:`_TimeTokenUdf.for_session` makes the same check.
    """
    return NEEDS_SQL_WRAPPER or not caps.arrow_scalar_udf
