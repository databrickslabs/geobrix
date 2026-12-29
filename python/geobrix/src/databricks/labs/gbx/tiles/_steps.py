"""The Spark side of tile-series steps: the kind of a time column, a tz-free distinct of its values, a filter of
selected steps, and the selection a ``time=`` argument asks for.

TIMESTAMP values travel as ``unix_micros`` (tz-free), TIMESTAMP_NTZ and DATE values as they stand, so no session time
zone changes a step or its token.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, List, Optional

from databricks.labs.gbx.tiles import _contract as C
from databricks.labs.gbx.tiles import _time as T


def _q(name: str) -> str:
    """``name`` as a quoted SQL identifier (a local copy: ``_write`` imports this module, so it cannot import ``_write``)."""
    return "`" + name.replace("`", "``") + "`"


@dataclass
class Selection:
    series: bool
    kind: Optional[str]
    values: List[Any]
    filter: Any  # a Column, or None for every row
    period: Optional[str]
    unit: Optional[str]


def column_kind(spark, table: str, info: Dict[str, Any]) -> Optional[str]:
    """The series kind of the table's time column (``utc``, ``local``, ``date``), or None: no time column, or a key type
    with no series."""
    col = info["time_col"]
    if col is None:
        return None
    return C.series_kind(spark.table(table).schema[col].dataType)


def distinct(frame, col: str, kind: str) -> List[Any]:
    """The distinct non-NULL values of ``col``, ascending and tz-free: a TIMESTAMP as an aware UTC ``datetime`` (through
    ``unix_micros``, so the session time zone plays no part), a TIMESTAMP_NTZ or a DATE as it stands.
    """
    from pyspark.sql import functions as F

    c = F.col(_q(col))
    if kind == "utc":
        rows = frame.select(F.unix_micros(c).alias("us")).distinct().collect()
        return sorted(
            T.from_micros(r["us"], "utc") for r in rows if r["us"] is not None
        )
    rows = frame.select(c.alias("v")).distinct().collect()
    return sorted(r["v"] for r in rows if r["v"] is not None)


def _lit(kind: str, value):
    from pyspark.sql import functions as F

    if kind == "utc":
        return F.lit(T.micros(value))
    if kind == "local":
        return F.lit(T.iso(value)).cast("timestamp_ntz")
    return F.lit(value)


def _key(col: str, kind: str):
    from pyspark.sql import functions as F

    c = F.col(_q(col))
    return F.unix_micros(c) if kind == "utc" else c


def match(col: str, kind: str, values) -> Any:
    """The filter of the rows whose ``col`` is one of ``values``."""
    return _key(col, kind).isin([_lit(kind, v) for v in values])


def range_filter(col: str, kind: str, lo, hi) -> Any:
    """The filter of the rows whose ``col`` lies in ``[lo, hi]`` (None for an open end)."""
    key = _key(col, kind)
    if lo is not None and hi is not None:
        return key.between(_lit(kind, lo), _lit(kind, hi))
    return key >= _lit(kind, lo) if lo is not None else key <= _lit(kind, hi)


def gbx_time(value, kind: str, info: Dict[str, Any]) -> Dict[str, Any]:
    """The ``gbx:time`` block of one step: its value, its token (the table's period, else its unit) and the period."""
    period = info.get("time_period")
    unit = info.get("time_unit")
    return {
        "value": T.iso(value),
        "token": T.token(value, period or unit),
        "period": period,
    }


def selection(
    spark, table: str, info: Dict[str, Any], time: Any, where=()
) -> Selection:
    """What ``time=`` picks from the table: one slice (a scalar) or a series (a list, a range tuple, "all", "latest").
    The series forms exist for a DATE, TIMESTAMP or TIMESTAMP_NTZ time column only; any other key keeps the equality slice.

    A period the table recorded is carried as data: only a DECLARED one is checked against the values (an inferred
    period is a fact about the values, so it is never held against them).

    ``where`` is a tuple of filters (a tileset's) the series steps are listed under: a tileset's own steps.
    """
    col = info["time_col"]
    kind = column_kind(spark, table, info)
    if kind is None:
        # a key type with no series (string, integer, ...): an equality slice on whatever was given, exactly as before
        # series types existed (so a string key whose value is literally "all" is the slice "all")
        from pyspark.sql import functions as F

        if isinstance(time, (list, tuple)):
            dtype = spark.table(table).schema[col].dataType.simpleString()
            raise C._refuse(
                f"time={time!r} is a list or a range, and the time column '{col}' is {dtype}, which has no series",
                "cast the time column to DATE, TIMESTAMP or TIMESTAMP_NTZ (an integer year: make_date(year, 1, 1)), "
                "or pass one value",
            )
        return Selection(False, None, [time], F.col(_q(col)) == F.lit(time), None, None)
    if not T.is_series(time):
        value = T.coerce(time, kind)
        return Selection(
            False,
            kind,
            [value],
            match(col, kind, [value]),
            info.get("time_period"),
            info.get("time_unit"),
        )
    frame = spark.table(table)
    for cond in where:  # the tileset's rows only: its own steps
        frame = frame.where(cond)
    values = T.select(distinct(frame, col, kind), time)
    if isinstance(time, str) and time == "all":
        flt = None
    elif isinstance(time, tuple):
        flt = range_filter(col, kind, values[0], values[-1])
    else:
        flt = match(col, kind, values)
    declared = (
        info.get("time_period")
        if info.get("time_period_source") == "declared"
        else None
    )
    block = T.time_block(values, declared)
    period = info.get("time_period") or block["period"]
    return Selection(
        True, kind, values, flt, period, info.get("time_unit") or block["unit"]
    )
