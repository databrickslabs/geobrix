"""MVT property coercion (no pyspark): shared by the Spark-free MVT encoder and the Spark schemas."""

import datetime as _dt
import functools
import re
from typing import Any, Dict, Tuple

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


def _zone_name(zone: Any) -> str:
    return "the worker's own zone" if zone is None else getattr(zone, "key", str(zone))


def _offset(naive: _dt.datetime, zone: Any) -> Tuple[Any, bool]:
    """``(the UTC offset of the wall clock *naive* in *zone*, whether that wall clock is shown twice)``.

    *zone* None is the worker's own zone. ``fold=0`` and ``fold=1`` give different offsets for a wall clock the zone
    shows twice (the fall-back hour) and also for one it skips (the spring-forward gap), which is reported as twice
    too. No TIMESTAMP is in a gap, because the engine made its wall clock from a real instant.
    """
    if zone is None:
        a = naive.replace(fold=0).astimezone().utcoffset()
        b = naive.replace(fold=1).astimezone().utcoffset()
    else:
        a = naive.replace(tzinfo=zone, fold=0).utcoffset()
        b = naive.replace(tzinfo=zone, fold=1).utcoffset()
    return a, a != b


def _instant(naive: _dt.datetime, zone: Any) -> _dt.datetime:
    aware = naive.replace(tzinfo=zone) if zone is not None else naive.astimezone()
    return aware.astimezone(_dt.timezone.utc)


def _twice(fn: str, k: str, v: _dt.datetime, zone: Any, session: bool) -> str:
    """The refusal of a wall clock its zone shows twice. A session zone can be changed to UTC; the worker's own zone
    cannot, so only ``unix_millis(t)`` helps there."""
    fix = (
        "use a UTC session or pass unix_millis(t)" if session else "pass unix_millis(t)"
    )
    return (
        f"{fn}: the TIMESTAMP {k!r} is {v.isoformat(sep=' ')}, a wall clock that {_zone_name(zone)} shows "
        f"twice, so its instant is lost on this path. Fix: {fix}"
    )


def timestamp_field_names(attr_types: Any, keys: Any, fn: str = "gbx_st_asmvt") -> Any:
    """The top-level TIMESTAMP (not TIMESTAMP_NTZ) fields of a ``typeof(attrs)`` string, read against the field names
    *keys* of the data (in field order); None when the text is not a struct type of those fields.

    Spark prints a name as it is, unquoted: ``struct<a:b:timestamp,c,d:int>`` is a field ``a:b`` and a field ``c,d``.
    The text alone cannot be split, so it is matched against the known names: each field starts at ``,<name>:``. Every
    way the names fit the text is tried. When two fits disagree on which fields are TIMESTAMP the names are
    ambiguous and the call is refused, never guessed.
    """
    if not isinstance(attr_types, str):
        return None
    return _fit_names(attr_types.strip(), tuple(str(k) for k in keys), fn)


@functools.lru_cache(maxsize=256)
def _fit_names(text: str, names: Tuple[str, ...], fn: str) -> Any:
    if not (text.lower().startswith("struct<") and text.endswith(">")):
        return None
    body = text[7:-1]
    if not names:
        return ()

    @functools.lru_cache(maxsize=None)
    def fits(i: int, pos: int) -> frozenset:
        head = names[i] + ":"
        if not body.startswith(head, pos):
            return frozenset()
        start = pos + len(head)
        mine = (names[i],)
        if i == len(names) - 1:
            kind = body[start:]
            return (
                frozenset({mine if kind.lower() == "timestamp" else ()})
                if kind
                else frozenset()
            )
        sep = "," + names[i + 1] + ":"
        out = set()
        j = body.find(sep, start + 1)
        while j != -1:
            own = mine if body[start:j].lower() == "timestamp" else ()
            out.update(own + rest for rest in fits(i + 1, j + 1))
            j = body.find(sep, j + 1)
        return frozenset(out)

    found = fits(0, 0)
    if not found:
        return None
    if len(found) > 1:
        raise ValueError(
            f"{fn}: the type of attrs ({text}) fits its field names in more than one way, because a name holds "
            "':' or ',' or repeats a nested name, so a TIMESTAMP cannot be told from the text. "
            "Fix: rename the field, or pass unix_millis(t) in the struct"
        )
    return next(iter(found))


def timestamps_as_instants(
    attrs: Any, names: Any, fn: str = "gbx_st_asmvt_pyramid", fold_kept: bool = True
) -> Dict[str, Any]:
    """*attrs* as a dict whose TIMESTAMP fields *names* are aware datetimes.

    A TIMESTAMP reaches a Python worker as a naive wall clock, in one of two zones by transport. The pickled UDTF
    hands a ``datetime`` in the worker process's own zone (``fromtimestamp``, which also sets ``fold``). The Arrow
    transport hands a pandas ``Timestamp`` in the session time zone (Spark 4.0, or 4.1+ with the legacy pandas
    conversion), or a plain ``datetime`` in the worker zone with ``fold`` always 0 (Spark 4.2); *fold_kept* is False
    there. Where the instant is lost, that is, a wall clock the zone shows twice (the fall-back hour), the value is
    refused. TIMESTAMP_NTZ and DATE fields are left as they are.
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
                _, twice = _offset(v, zone)
                if twice:
                    raise ValueError(_twice(fn, k, v, zone, True))
                items[k] = _instant(v, zone)
            else:
                # a pickled value is built by ``fromtimestamp``, which sets ``fold`` for the second pass of a repeated
                # hour, so ``astimezone`` reads both passes exactly and nothing is lost (checked end to end)
                if not fold_kept and _offset(v, None)[1]:
                    raise ValueError(_twice(fn, k, v, None, False))
                items[k] = v.astimezone(_dt.timezone.utc)
    return items


def aggregate_times(attrs: Any, attr_types: Any, fn: str = "gbx_st_asmvt") -> Any:
    """The attrs of one ``gbx_st_asmvt`` feature with its times read exactly (an aggregate's pandas path).

    With *attr_types* (``typeof(attrs)``), a TIMESTAMP field is the session-zone wall clock read as an instant, a
    TIMESTAMP_NTZ one is a UTC wall clock. Without it the two cannot be told apart: a naive time whose wall clock
    is UTC in the session zone is the same instant either way, and any other is refused.
    """
    if attrs is None:
        return attrs
    items = attrs.asDict() if hasattr(attrs, "asDict") else dict(attrs)
    names = timestamp_field_names(attr_types, items.keys(), fn)
    if names is not None:
        return timestamps_as_instants(items, names, fn)
    zone = None
    looked = False
    for k, v in items.items():
        if not (hasattr(v, "to_pydatetime") or isinstance(v, _dt.datetime)):
            continue
        if getattr(v, "tzinfo", None) is not None:
            continue
        naive = v.to_pydatetime() if hasattr(v, "to_pydatetime") else v
        if not looked:
            zone, looked = _session_zone(), True
        offset, twice = _offset(naive, zone)
        if twice or offset.total_seconds() != 0:
            where = (
                "the worker's own time zone"
                if zone is None
                else f"the session time zone ({_zone_name(zone)})"
            )
            raise ValueError(
                f"{fn}: the time property {k!r} arrived without its type, and {where} is not UTC, so a TIMESTAMP "
                "and a TIMESTAMP_NTZ cannot be told apart. "
                "Fix: pass typeof(attrs) as the 4th argument (the Python API does it for you), or use a UTC session"
            )
    return items
