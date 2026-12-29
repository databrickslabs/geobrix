"""MVT property coercion (no pyspark): shared by the Spark-free MVT encoder and the Spark schemas."""

import datetime as _dt
from typing import Any, Dict

# Python native types that map to a native MVT Value; everything else -> str().
_NATIVE = (bool, int, float, str)


def _native(value: Any) -> Any:
    if isinstance(value, _NATIVE):
        return value
    if isinstance(value, _dt.date):  # datetime.datetime is a subclass of date
        from databricks.labs.gbx.tiles._time import epoch_ms

        return epoch_ms(value)
    return str(value)


def to_native_props(attrs: Any) -> Dict[str, Any]:
    """Coerce an attrs mapping/Row into a dict of MVT-native property values.

    bool/int/float/str pass through (mapbox-vector-tile picks the matching MVT
    Value field); a date or datetime becomes epoch milliseconds (an int64 a client
    can filter on; a naive or DATE value is read as UTC wall clock); any other type
    (bytes, list, dict) is str()-ified; None values are dropped (no field emitted),
    matching the heavy writer.
    """
    if attrs is None:
        return {}
    items = attrs.asDict().items() if hasattr(attrs, "asDict") else attrs.items()
    out: Dict[str, Any] = {}
    for k, v in items:
        if v is None:
            continue
        out[str(k)] = _native(v)
    return out


def _session_zone() -> Any:
    """The session time zone a worker task carries (``TaskContext`` local property), or None off a task or unset."""
    try:
        from pyspark import TaskContext

        tc = TaskContext.get()
        name = None if tc is None else tc.getLocalProperty("spark.sql.session.timeZone")
        if name:
            import zoneinfo

            return zoneinfo.ZoneInfo(name)
    except (
        Exception
    ):  # noqa: BLE001 - an unknown zone name or no pyspark: read the worker's own zone
        pass
    return None


def timestamps_as_instants(attrs: Any, names: Any) -> Dict[str, Any]:
    """*attrs* as a dict whose TIMESTAMP fields *names* are aware datetimes.

    A TIMESTAMP reaches a Python worker as a naive wall clock, in one of two zones by transport. The pickled UDTF
    hands a ``datetime`` in the worker process's own zone (``fromtimestamp``). The Arrow (pandas) transport hands a
    pandas ``Timestamp`` in the session time zone. The instant is that wall clock read in that zone. TIMESTAMP_NTZ
    and DATE fields are left as they are.
    """
    if attrs is None:
        return {}
    items = attrs.asDict() if hasattr(attrs, "asDict") else dict(attrs)
    zone = None
    looked = False
    for k in names:
        v = items.get(k)
        if v is None:
            continue
        from_pandas = hasattr(v, "to_pydatetime")
        if from_pandas:
            v = v.to_pydatetime()
        if isinstance(v, _dt.datetime) and v.tzinfo is None:
            if from_pandas:
                if not looked:
                    zone, looked = _session_zone(), True
                if zone is not None:
                    v = v.replace(tzinfo=zone)
            items[k] = v.astimezone(_dt.timezone.utc)
    return items
