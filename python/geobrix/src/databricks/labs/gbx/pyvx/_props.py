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
