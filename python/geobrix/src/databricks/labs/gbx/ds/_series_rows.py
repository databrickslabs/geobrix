"""The time value of a series writer's row as a ``tiles._time`` value (UTC aware, naive wall clock, or a date), and the
column check both series writers share.

How a Python data-source writer receives a TIMESTAMP was pinned by ``test_probe_time_values_in_writer_rows``: a naive
``datetime`` of the PROCESS's local clock (PySpark converts with ``fromtimestamp``), never the session wall clock, so
``astimezone()`` recovers the instant whatever ``spark.sql.session.timeZone`` is. TIMESTAMP_NTZ arrives as a naive wall
clock and DATE as a date.
"""

import datetime as dt

UTC = dt.timezone.utc


def row_value(value, kind: str):
    if value is None:
        return None
    if kind == "utc":
        return value.astimezone(UTC)
    if kind == "local":
        return (
            value
            if isinstance(value, dt.datetime)
            else dt.datetime(value.year, value.month, value.day)
        )
    return value.date() if isinstance(value, dt.datetime) else value


def series_columns(writer: str, schema, time_col: str):
    """``((z, x, y, bytes, time) column indexes, series kind)`` of a series write's input; refuses another shape or a time
    column that is not DATE, TIMESTAMP or TIMESTAMP_NTZ. ``writer`` names the format in the message.
    """
    from databricks.labs.gbx.tiles._contract import series_kind

    names = [f.name for f in schema.fields]
    want = ["z", "x", "y", "bytes", time_col]
    lower = [n.lower() for n in names]
    if sorted(lower) != sorted(n.lower() for n in want):
        raise ValueError(
            f"{writer}: a series write takes columns z, x, y, bytes and the timeCol '{time_col}'; got {names}. "
            f"Fix: select exactly z, x, y, bytes and {time_col}"
        )
    idx = tuple(lower.index(n.lower()) for n in want)
    dtype = schema.fields[idx[4]].dataType
    kind = series_kind(dtype)
    if kind is None:
        raise ValueError(
            f"{writer}: timeCol '{time_col}' is {dtype.simpleString()}; a series needs DATE, TIMESTAMP or TIMESTAMP_NTZ. "
            f"Fix: cast it; an integer year: make_date({time_col}, 1, 1)"
        )
    return idx, kind


SERIES_OPTIONS = {"period": "period", "timeformat": "timeFormat", "retain": "retain"}


def series_options_given(options) -> list:
    """The series-only options (``period``, ``timeFormat``, ``retain``) in ``options``; both writers refuse them without
    ``timeCol``."""
    return sorted(
        {SERIES_OPTIONS[k.lower()] for k in options if k.lower() in SERIES_OPTIONS}
    )


def metadata_option(writer: str, opts) -> dict:
    """The ``metadata`` option (a JSON object: ``name``, ``description``, ``attribution``, ``vector_layers``...)."""
    import json

    try:
        doc = json.loads(opts["metadata"]) if opts.get("metadata") else {}
    except ValueError as exc:
        raise ValueError(
            f"{writer}: metadata is not JSON ({type(exc).__name__}). Fix: pass a JSON object"
        ) from exc
    if not isinstance(doc, dict):
        raise ValueError(
            f"{writer}: metadata is not a JSON object. Fix: pass a JSON object"
        )
    return doc


def choice(writer: str, option: str, value: str, allowed) -> str:
    """``value`` lower-cased when it is one of ``allowed``; else a refusal naming the accepted values."""
    v = str(value).lower()
    if v not in allowed:
        raise ValueError(
            f"{writer}: {option} {value!r} is not supported. Fix: use one of {', '.join(sorted(allowed))}"
        )
    return v
