"""MVT property coercion (no pyspark): shared by the Spark-free MVT encoder and the Spark schemas."""

import datetime as _dt
import re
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


# Java's ``ZoneId.SHORT_IDS``, which Spark's ``DateTimeUtils.getZoneId`` passes to ``ZoneId.of``: three are fixed offsets.
_SHORT_IDS = {
    "ACT": "Australia/Darwin",
    "AET": "Australia/Sydney",
    "AGT": "America/Argentina/Buenos_Aires",
    "ART": "Africa/Cairo",
    "AST": "America/Anchorage",
    "BET": "America/Sao_Paulo",
    "BST": "Asia/Dhaka",
    "CAT": "Africa/Harare",
    "CNT": "America/St_Johns",
    "CST": "America/Chicago",
    "CTT": "Asia/Shanghai",
    "EAT": "Africa/Addis_Ababa",
    "ECT": "Europe/Paris",
    "IET": "America/Indiana/Indianapolis",
    "IST": "Asia/Kolkata",
    "JST": "Asia/Tokyo",
    "MIT": "Pacific/Apia",
    "NET": "Asia/Yerevan",
    "NST": "Pacific/Auckland",
    "PLT": "Asia/Karachi",
    "PNT": "America/Phoenix",
    "PRT": "America/Puerto_Rico",
    "PST": "America/Los_Angeles",
    "SST": "Pacific/Guadalcanal",
    "VST": "Asia/Ho_Chi_Minh",
    "EST": "-05:00",
    "MST": "-07:00",
    "HST": "-10:00",
}
# An offset zone ID as Spark takes it (probed on Spark 4.0): ``Z``; ``(+|-)H``, ``HH``, ``H:mm``, ``HH:mm``,
# ``HH:mm:ss`` (a one-digit minute too, as ``+01:5``); ``(+|-)HHmm``, ``HHmmss``; each with an optional ``UTC``, ``GMT``
# or ``UT`` prefix; the bare prefix; at most 18 hours.
_OFFSET_ID = re.compile(
    r"^(?:UTC|GMT|UT)?(?:(?P<z>Z)?|(?P<sign>[+-])(?:(?P<h>\d{1,2})(?::(?P<m>\d{1,2})(?::(?P<s>\d{1,2}))?)?"
    r"|(?P<ch>\d{2})(?P<cm>\d{2})(?P<cs>\d{2})?))$"
)


def zone_from_id(name: str) -> Any:
    """The ``tzinfo`` of the session time zone ID *name*, in every form Spark accepts: a region (``America/New_York``),
    a short ID (``PST``), an offset (``+01:00``, ``-08``, ``UTC+01:00``, ``GMT+1``) or ``Z``/``UTC``/``GMT``/``UT``.
    Raises ``ValueError`` (with a Fix) for an ID this reader cannot place.
    """
    short = _SHORT_IDS.get(name, name)
    m = _OFFSET_ID.match(short)
    if m:
        if m.group("sign") is None:
            return _dt.timezone.utc
        hh, mm, ss = (
            m.group("h") or m.group("ch"),
            m.group("m") or m.group("cm"),
            m.group("s") or m.group("cs"),
        )
        secs = int(hh) * 3600 + int(mm or 0) * 60 + int(ss or 0)
        if secs <= 18 * 3600:
            sign = -1 if m.group("sign") == "-" else 1
            return _dt.timezone(_dt.timedelta(seconds=sign * secs))
    else:
        try:
            import zoneinfo

            return zoneinfo.ZoneInfo(short)
        except (zoneinfo.ZoneInfoNotFoundError, ValueError, OSError):
            pass
    raise ValueError(
        f"cannot read the session time zone {name!r}, so a TIMESTAMP cannot be placed on the timeline. "
        "Fix: set spark.sql.session.timeZone to a region such as America/New_York or an offset such as +01:00, "
        "or pass unix_millis(t)"
    )


def _session_zone() -> Any:
    """The session time zone a worker task carries (``TaskContext`` local property) as a ``tzinfo``; None off a task
    or when the session sets none (the zone is then the JVM's default, read as the worker's own zone).
    A zone that is set but cannot be read raises, it is never replaced by the worker zone.
    """
    from pyspark import TaskContext

    tc = TaskContext.get()
    name = None if tc is None else tc.getLocalProperty("spark.sql.session.timeZone")
    return zone_from_id(name) if name else None


def timestamps_as_instants(attrs: Any, names: Any) -> Dict[str, Any]:
    """*attrs* as a dict whose TIMESTAMP fields *names* are aware datetimes (the pickled UDTF's rows).

    A TIMESTAMP reaches a pickled Python worker as a naive ``datetime`` in the worker process's own zone, built by
    ``fromtimestamp``, which also sets ``fold`` for the second pass of a repeated hour. So the instant is exact, in any
    zone and for both passes of the hour a clock goes back. TIMESTAMP_NTZ and DATE fields are left as they are.
    """
    if attrs is None:
        return {}
    items = attrs.asDict() if hasattr(attrs, "asDict") else dict(attrs)
    for k in names:
        v = items.get(k)
        if isinstance(v, _dt.datetime) and v.tzinfo is None:
            items[k] = v.astimezone(_dt.timezone.utc)
    return items


def _is_time(v: Any) -> bool:
    """A DATE-TIME value of a pandas row: a ``Timestamp`` or a ``datetime`` (a plain ``date`` is a DATE)."""
    return hasattr(v, "to_pydatetime") or isinstance(v, _dt.datetime)


def _json_time(text: Any) -> Any:
    """The time a ``to_json`` string holds, or None when it is not an ISO 8601 time.

    ``2026-11-01T01:30:00.000000-04:00`` (a TIMESTAMP: an offset ends it, ``Z`` for none) is an aware datetime, the
    exact instant; ``2026-03-08T07:00:00.000000`` (a TIMESTAMP_NTZ) is a naive one, read as a UTC wall clock.
    """
    if not isinstance(text, str):
        return None
    try:
        return _dt.datetime.fromisoformat(text)
    except ValueError:
        return None


def _times_from_json(
    items: Dict[str, Any], keys: Any, attrs_json: Any, fn: str
) -> None:
    """Replace the time values *keys* of *items* with epoch milliseconds read from *attrs_json* (``to_json(attrs)``).

    The pandas row holds a naive wall clock, which does not say which instant it was (a TIMESTAMP is shown in the
    session zone, which shows the hour a clock goes back twice, and a TIMESTAMP_NTZ looks the same). The JSON text
    carries it: a TIMESTAMP ends in its offset, a TIMESTAMP_NTZ has none.
    """
    import json

    from databricks.labs.gbx.tiles._time import epoch_ms

    try:
        doc = json.loads(attrs_json)
    except (TypeError, ValueError):
        doc = None
    if not isinstance(doc, dict):
        raise ValueError(
            f"{fn}: attrs_json is not the JSON object of attrs. "
            "Fix: pass to_json(attrs) as the 4th argument (the Python API does it for you)"
        )
    for k in keys:
        v = items[k]
        if v != v:  # a pandas NaT: a NULL time, no property
            items[k] = None
            continue
        when = _json_time(doc.get(k))
        if when is None:
            raise ValueError(
                f"{fn}: the time property {k!r} is {doc.get(k)!r} in attrs_json, not an ISO 8601 time. "
                "Fix: pass to_json(attrs) as the 4th argument, with the default time formats, or pass unix_millis(t)"
            )
        items[k] = epoch_ms(when)


def _local_time(naive: _dt.datetime, zone: Any) -> int:
    """The epoch milliseconds of the wall clock *naive* read in *zone* (None: the worker's own zone), as Spark reads a
    local time: a wall clock the zone shows twice (the fall-back hour) takes the EARLIER offset, one it skips (the
    spring-forward gap) moves forward by the gap. Nothing is refused."""
    from databricks.labs.gbx.tiles._time import epoch_ms

    aware = (
        naive.replace(tzinfo=zone, fold=0)
        if zone is not None
        else naive.replace(fold=0).astimezone()
    )
    return epoch_ms(aware)


def aggregate_times(
    attrs: Any, attrs_json: Any = None, fn: str = "gbx_st_asmvt"
) -> Any:
    """The attrs of one ``gbx_st_asmvt`` feature with its times read as epoch milliseconds (an aggregate's pandas path).

    With *attrs_json* (``to_json(attrs)``) a time is the exact value the JSON holds, in any session zone and in the
    hour a clock goes back: a TIMESTAMP is its instant, a TIMESTAMP_NTZ a UTC wall clock.

    Without it a TIMESTAMP and a TIMESTAMP_NTZ both arrive as a naive wall clock, and which pass of a repeated hour a
    wall clock was is lost. Every such time is read in the session time zone as Spark reads a local time (the earlier
    offset of a repeated hour, a TIMESTAMP_NTZ in the session zone too, as ``CAST(ntz AS TIMESTAMP)`` does). In a UTC
    session that is exact. The session zone is a task property; where a session sets none, the worker's own zone is
    the JVM default, which is the same zone.
    """
    if attrs is None:
        return attrs
    items = attrs.asDict() if hasattr(attrs, "asDict") else dict(attrs)
    keys = [k for k, v in items.items() if _is_time(v)]
    if not keys:
        return items
    if isinstance(attrs_json, str):
        _times_from_json(items, keys, attrs_json, fn)
        return items
    zone = _session_zone()
    for k in keys:
        v = items[k]
        if v != v:  # a pandas NaT: a NULL time, no property
            items[k] = None
        elif getattr(v, "tzinfo", None) is None:
            items[k] = _local_time(
                v.to_pydatetime() if hasattr(v, "to_pydatetime") else v, zone
            )
    return items
