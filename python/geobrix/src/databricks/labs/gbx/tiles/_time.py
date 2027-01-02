"""The time rules of a tile series: path tokens, ISO 8601 periods, step selection and the rolling window.

Pure Python: no Spark, no I/O. Every surface that names a time step calls this module, so a token is the same whichever
writer, export, viewer or SQL function computes it (``gbx_tiles_time_token`` is pinned to :func:`token` by a parity
test).

A value has one of three kinds, after its column type:

* ``utc``: a TIMESTAMP, an aware ``datetime``. Tokens are cut in UTC and end in ``Z`` below a day.
* ``local``: a TIMESTAMP_NTZ, a naive ``datetime``, taken as it stands. No ``Z``.
* ``date``: a DATE, taken as it stands.

RUST-REVISIT: no candidate for the writers: their work is per distinct time value (at most tens of thousands per
series), never per row or per tile. ``gbx_tiles_time_token`` does touch every row of a table, so it has a measured row
in section 7 of the Rust register: its SQL kernel (L0, the session default) runs 1.8-2.2x faster than its Python UDF
(L3), over 1M rows locally. A Rust token would have to beat the SQL kernel, which has no Python boundary: no candidate.
"""

from __future__ import annotations

import calendar
import datetime as dt
import re
from dataclasses import dataclass
from typing import Any, Iterable, List, Optional, Sequence, Tuple, Union

from databricks.labs.gbx.tiles.errors import TileTableError

UTC = dt.timezone.utc
_EPOCH = dt.datetime(1970, 1, 1, tzinfo=UTC)
_EPOCH_DATE = dt.date(1970, 1, 1)
_DAY_US = 86_400_000_000
_SIZES = (
    ("day", _DAY_US),
    ("hour", 3_600_000_000),
    ("minute", 60_000_000),
    ("second", 1_000_000),
    ("millisecond", 1_000),
)
UNITS = (
    "year",
    "month",
    "day",
    "hour",
    "minute",
    "second",
    "millisecond",
    "microsecond",
)
SERIES_WORDS = ("all", "latest")
# ASCII digits only, at most 7 a number: no real period is longer, and a bound keeps the microsecond sum of the SQL
# level (`gbx_tiles_time_token`) inside a BIGINT. Both levels refuse the same periods.
_PERIOD = re.compile(
    r"^P(?:([0-9]{1,7})Y)?(?:([0-9]{1,7})M)?(?:([0-9]{1,7})W)?(?:([0-9]{1,7})D)?"
    r"(?:T(?:([0-9]{1,7})H)?(?:([0-9]{1,7})M)?(?:([0-9]{1,7})(?:[.]([0-9]{1,6}))?S)?)?$"
)

Value = Union[dt.date, dt.datetime]


def _refuse(what: str, fix: str) -> TileTableError:
    return TileTableError(f"{what}. Fix: {fix}")


@dataclass(frozen=True)
class Period:
    """An ISO 8601 duration: calendar months, or exact microseconds (never both)."""

    months: int = 0
    micros: int = 0

    @property
    def unit(self) -> str:
        """The finest unit a token of this period keeps."""
        if self.months:
            return "year" if self.months % 12 == 0 else "month"
        for unit, size in _SIZES:
            if self.micros % size == 0:
                return unit
        return "microsecond"

    def iso(self) -> str:
        if self.months:
            return (
                f"P{self.months // 12}Y"
                if self.months % 12 == 0
                else f"P{self.months}M"
            )
        days, rest = divmod(self.micros, _DAY_US)
        hours, rest = divmod(rest, 3_600_000_000)
        minutes, rest = divmod(rest, 60_000_000)
        seconds, frac = divmod(rest, 1_000_000)
        clock = ""
        if hours:
            clock += f"{hours}H"
        if minutes:
            clock += f"{minutes}M"
        if frac:
            clock += (f"{seconds}.{frac:06d}".rstrip("0")) + "S"
        elif seconds:
            clock += f"{seconds}S"
        return (f"P{days}D" if days else "P") + (f"T{clock}" if clock else "")


def _iso_core(text: Any, noun: str, fix: str) -> Tuple[int, int]:
    """The one reader of ISO 8601 duration text: ``(months, micros)``, years counted as 12 months.

    Both :func:`parse_period` and :func:`parse_duration` read through here, so a text is valid for one only because of
    what that one then refuses (a zero period, calendar months in a duration), never because the grammar differs.
    ``noun`` and ``fix`` word the refusal of text that is not a duration at all.
    """
    s = text.strip() if isinstance(text, str) else ""
    m = _PERIOD.match(s)
    if m is None or s in ("P", "PT") or s.endswith("T"):
        raise _refuse(f"{noun} {text!r} is not an ISO 8601 duration", fix)
    y, mo, w, d, h, mi, sec, frac = m.groups()

    def n(g: Optional[str]) -> int:
        return int(g) if g else 0

    micros = (
        (n(w) * 7 + n(d)) * 86_400 + n(h) * 3_600 + n(mi) * 60 + n(sec)
    ) * 1_000_000
    micros += int(frac.ljust(6, "0")) if frac else 0
    return n(y) * 12 + n(mo), micros


def parse_period(text: Any) -> Period:
    """An ISO 8601 duration (``PT1S`` ... ``P1Y``, ``P1W``, ``PT0.25S``) as a :class:`Period`."""
    if isinstance(text, Period):
        return text
    months, micros = _iso_core(
        text,
        "period",
        "pass one such as PT1H, P1D, P1M or P1Y, with numbers of up to 7 digits",
    )
    if months and micros:
        raise _refuse(
            f"period {text!r} mixes calendar months with days or time",
            "use months and years alone (P1M, P1Y) or days and time alone (P1D, PT6H)",
        )
    if not months and not micros:
        raise _refuse(
            f"period {text!r} is zero", "pass a period above zero, for example PT1H"
        )
    return Period(months, micros)


def parse_duration(value: Any) -> int:
    """An exact duration in microseconds, for a lead (forecast hour) axis.

    ISO 8601 text (``PT0S``, ``PT6H``, ``P1D``), a ``datetime.timedelta`` or a :class:`Period` without months. Zero is
    allowed (the f000 lead); calendar years and months are not, as they have no fixed length. The text grammar is
    :func:`parse_period`'s.
    """
    if isinstance(value, dt.timedelta):
        us = (value.days * 86_400 + value.seconds) * 1_000_000 + value.microseconds
        if us < 0:
            raise _refuse(
                f"duration {value!r} is negative", "pass a duration of zero or more"
            )
        return us
    if isinstance(value, Period):
        if value.months:
            raise _refuse(
                f"duration {value.iso()} is in calendar months",
                "pass days or hours, such as P30D or PT720H",
            )
        return value.micros
    months, micros = _iso_core(
        value,
        "duration",
        "pass one such as PT0S, PT6H or P1D, or a datetime.timedelta",
    )
    if months:
        raise _refuse(
            f"duration {value!r} is in calendar years or months",
            "pass days or hours, such as P30D or PT720H",
        )
    return micros


def duration_iso(micros: int) -> str:
    """ISO 8601 text of a duration in microseconds: ``PT0S`` for zero (``Period.iso`` has no zero), else ``Period``'s form."""
    us = int(micros)
    if us < 0:
        raise _refuse(
            f"duration of {us} microseconds is negative",
            "pass a duration of zero or more",
        )
    return "PT0S" if us == 0 else Period(micros=us).iso()


def _unit_of(period: Any) -> str:
    if isinstance(period, str) and period in UNITS:
        return period
    return parse_period(period).unit


def kind_of(value: Any) -> str:
    if isinstance(value, dt.datetime):
        return "utc" if value.tzinfo is not None else "local"
    if isinstance(value, dt.date):
        return "date"
    raise _refuse(
        f"{value!r} is not a date or a timestamp",
        "use a DATE, TIMESTAMP or TIMESTAMP_NTZ time column",
    )


def kinds(values: Iterable[Any]) -> str:
    """The one kind of ``values``; refuses a mix (TIMESTAMP and TIMESTAMP_NTZ do not mix in one series)."""
    found = {kind_of(v) for v in values}
    if len(found) > 1:
        raise _refuse(
            f"the time values mix {', '.join(sorted(found))} (TIMESTAMP is utc, TIMESTAMP_NTZ is local)",
            "cast the time column to one type: TIMESTAMP and TIMESTAMP_NTZ do not mix in one series",
        )
    return found.pop() if found else "utc"


def zone_of(kind: str) -> str:
    return "UTC" if kind == "utc" else "local"


def _wall(value: Value) -> dt.datetime:
    """The naive wall clock of ``value``: UTC for an aware value, as it stands otherwise."""
    if isinstance(value, dt.datetime):
        return (
            value.astimezone(UTC).replace(tzinfo=None)
            if value.tzinfo is not None
            else value
        )
    return dt.datetime(value.year, value.month, value.day)


def micros(value: Value) -> int:
    """Microseconds since 1970-01-01 on the value's own clock (UTC; a naive or DATE value is read as UTC wall clock)."""
    if isinstance(value, dt.datetime):
        delta = _wall(value).replace(tzinfo=UTC) - _EPOCH
        return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds
    return (value - _EPOCH_DATE).days * _DAY_US


def from_micros(us: int, kind: str) -> Value:
    """The value of kind ``kind`` at ``us`` microseconds since 1970-01-01 (the inverse of :func:`micros`)."""
    value = _EPOCH + dt.timedelta(microseconds=int(us))
    if kind == "utc":
        return value
    if kind == "local":
        return value.replace(tzinfo=None)
    return value.date()


def _finest(value: Value) -> str:
    w = _wall(value)
    if w.microsecond:
        return "millisecond" if w.microsecond % 1000 == 0 else "microsecond"
    for unit, part in (("second", w.second), ("minute", w.minute), ("hour", w.hour)):
        if part:
            return unit
    if w.day != 1:
        return "day"
    return "month" if w.month != 1 else "year"


def _cut(w: dt.datetime, unit: str, utc: bool) -> str:
    i = UNITS.index(unit)
    out = f"{w.year:04d}"
    if i >= 1:
        out += f"{w.month:02d}"
    if i >= 2:
        out += f"{w.day:02d}"
    if i >= 3:
        out += f"T{w.hour:02d}"
    if i >= 4:
        out += f"{w.minute:02d}"
    if i >= 5:
        out += f"{w.second:02d}"
    if i == 6:
        out += f".{w.microsecond // 1000:03d}"
    if i == 7:
        out += f".{w.microsecond:06d}"
    if i >= 3 and utc:
        out += "Z"
    return out


def token(
    value: Value,
    period: Any = None,
    fmt: Optional[str] = None,
    *,
    unit: Optional[str] = None,
) -> str:
    """The path token of one step: ISO 8601 basic cut to the period (UTC for an aware value), or ``fmt`` (strftime)."""
    kind = kind_of(value)
    w = _wall(value)
    if fmt is not None:
        out = w.strftime(fmt)
    else:
        u = unit or (_unit_of(period) if period is not None else _finest(value))
        out = _cut(w, u, utc=kind == "utc")
    if not out or "/" in out or "\\" in out or out.startswith("."):
        raise _refuse(
            f"the token {out!r} of {iso(value)} cannot name a file",
            "use a timeFormat with no '/' or '\\' and no leading '.', for example %Y%m%dT%H",
        )
    return out


def _series_unit(values: Sequence[Value], period: Any) -> str:
    if period is not None:
        return _unit_of(period)
    return max((_finest(v) for v in values), key=UNITS.index, default="year")


def same_token_error(
    tok: str, a: Value, b: Value, fmt: Optional[str]
) -> TileTableError:
    """The refusal for two steps that cut to one token (the writers share it with :func:`tokens`)."""
    if fmt is not None:
        return _refuse(
            f"timeFormat {fmt!r} gives the token {tok!r} to both {iso(a)} and {iso(b)}",
            "use a timeFormat that keeps every step apart, for example %Y%m%dT%H",
        )
    return _refuse(
        f"{iso(a)} and {iso(b)} cut to the same token {tok!r}",
        "one mosaic per step: date_trunc the time column to the period, then combine each step's tiles "
        "(mint_vrt or one VRT per step) before the pyramid",
    )


def tokens(
    values: Iterable[Value], period: Any = None, fmt: Optional[str] = None
) -> List[str]:
    """The tokens of a series, in the order of ``values``: one unit for every step; two values with one token are refused."""
    vals = list(values)
    kinds(vals)
    unit = _series_unit(vals, period)
    out = [token(v, None, fmt, unit=unit) for v in vals]
    seen: dict = {}
    for v, t in zip(vals, out):
        if t in seen and micros(seen[t]) != micros(v):
            raise same_token_error(t, seen[t], v, fmt)
        seen[t] = v
    return out


#: The test each unit finer than a period's unit must pass for a value to sit on the period.
_ZERO = {
    "month": lambda w: w.month == 1,
    "day": lambda w: w.day == 1,
    "hour": lambda w: w.hour == 0,
    "minute": lambda w: w.minute == 0,
    "second": lambda w: w.second == 0,
    "millisecond": lambda w: w.microsecond // 1000 == 0,
    "microsecond": lambda w: w.microsecond % 1000 == 0,
}


def on_period(value: Value, period: Any) -> bool:
    """Whether cutting ``value`` to the period's unit loses nothing (12:05 does not sit on P1D)."""
    i = UNITS.index(_unit_of(period))
    w = _wall(value)
    return all(_ZERO[u](w) for u in UNITS[i + 1 :])


def check_on_period(values: Iterable[Value], period: Any) -> None:
    """Refuse a value that does not sit on a declared period, and a sub-day period on DATE values."""
    unit = _unit_of(period)
    vals = list(values)
    if vals and kinds(vals) == "date" and UNITS.index(unit) > UNITS.index("day"):
        raise _refuse(
            f"a DATE column takes a period of whole days or more, not {period}",
            "pass P1D or longer, or cast the time column to TIMESTAMP",
        )
    for v in vals:
        if not on_period(v, period):
            raise _refuse(
                f"{iso(v)} does not sit on the period {period}",
                f"date_trunc('{unit.upper()}', <time column>) before the write",
            )


def _calendar_period(vals: Sequence[Value]) -> Optional[Period]:
    """A month or year period when the values share a time of day and a day of month (clamped at month ends)."""
    walls = [_wall(v) for v in vals]
    us = [micros(v) for v in vals]
    if min(b - a for a, b in zip(us, us[1:])) < 28 * _DAY_US:
        return None
    if len({w.time() for w in walls}) != 1:
        return None
    anchor = max(w.day for w in walls)
    if any(
        w.day != min(anchor, calendar.monthrange(w.year, w.month)[1]) for w in walls
    ):
        return None
    idx = [w.year * 12 + w.month - 1 for w in walls]
    gaps = [b - a for a, b in zip(idx, idx[1:])]
    g = min(gaps)
    if g <= 0 or any(x % g for x in gaps):
        return None
    return Period(months=g)


def infer_period(values: Iterable[Value]) -> Optional[Period]:
    """The period of a series: the smallest gap when every gap is a multiple of it (months and years by the calendar),
    else None (irregular)."""
    vals = sorted({micros(v): v for v in values}.values(), key=micros)
    if len(vals) < 2:
        return None
    kinds(vals)
    cal = _calendar_period(vals)
    if cal is not None:
        return cal
    us = [micros(v) for v in vals]
    gaps = [b - a for a, b in zip(us, us[1:])]
    g = min(gaps)
    return Period(micros=g) if all(x % g == 0 for x in gaps) else None


def is_series(time: Any) -> bool:
    """Whether ``time=`` asks for a series (a list, a range tuple, "all" or "latest") rather than one slice."""
    return (isinstance(time, str) and time in SERIES_WORDS) or isinstance(
        time, (list, tuple)
    )


def from_iso(text: str) -> Value:
    """The value :func:`iso` wrote: ``...Z`` aware UTC, a date-time naive, a date a DATE."""
    if "T" in text or " " in text:
        return dt.datetime.fromisoformat(text)
    return dt.date.fromisoformat(text)


def coerce(value: Any, kind: str) -> Value:
    """``value`` (a date, a datetime or ISO 8601 text) as a value of a series of kind ``kind``."""
    v = value
    if isinstance(v, str):
        try:
            v = from_iso(v)
        except ValueError as exc:
            raise _refuse(
                f"{value!r} is not an ISO 8601 date or time",
                "pass a date, a datetime or text such as 2026-06-01T12:00:00Z",
            ) from exc
    if isinstance(v, dt.datetime):
        if kind == "utc":
            return v.astimezone(UTC) if v.tzinfo is not None else v.replace(tzinfo=UTC)
        if kind == "local":
            if v.tzinfo is not None:
                raise _refuse(
                    f"{value!r} has a time zone and the series is TIMESTAMP_NTZ (local)",
                    "pass the wall-clock value without a zone",
                )
            return v
        if v.tzinfo is None and v.time() == dt.time(0):
            return v.date()
        raise _refuse(
            f"{value!r} is not a date and the series is a DATE series",
            "pass a date, for example 2026-06-01",
        )
    if isinstance(v, dt.date):
        if kind == "utc":
            return dt.datetime(v.year, v.month, v.day, tzinfo=UTC)
        if kind == "local":
            return dt.datetime(v.year, v.month, v.day)
        return v
    raise _refuse(
        f"{value!r} is not a date or a time", "pass a date, a datetime or ISO 8601 text"
    )


def _sorted(values: Iterable[Value]) -> List[Value]:
    return sorted({micros(v): v for v in values}.values(), key=micros)


def select(values: Iterable[Value], time: Any) -> List[Value]:
    """The steps ``time=`` picks from ``values``: one value, a list, "all", "latest", or a range ``(start, end)``
    inclusive on both ends (None for an open end). Ascending."""
    vals = _sorted(values)
    if not vals:
        raise _refuse(
            "the table holds no time steps", "write tiles with a time column first"
        )
    kind = kinds(vals)
    span = f"its steps run from {iso(vals[0])} to {iso(vals[-1])}"
    if isinstance(time, str) and time == "all":
        return vals
    if isinstance(time, str) and time == "latest":
        return vals[-1:]
    if isinstance(time, tuple):
        if len(time) != 2:
            raise _refuse(
                f"a range is (start, end); got {len(time)} values",
                "pass (start, end) with None for an open end, or a list of steps",
            )
        lo, hi = (None if t is None else micros(coerce(t, kind)) for t in time)
        out = [
            v
            for v in vals
            if (lo is None or micros(v) >= lo) and (hi is None or micros(v) <= hi)
        ]
        if not out:
            raise _refuse(
                f"no step lies in {time!r}",
                f"pick a range inside the table's steps: {span}",
            )
        return out
    have = {micros(v): v for v in vals}
    out = []
    for t in time if isinstance(time, list) else [time]:
        k = micros(coerce(t, kind))
        if k not in have:
            raise _refuse(
                f"the table has no step {t!r}",
                f"pick one of its steps ({span}), time='latest' or a range",
            )
        out.append(have[k])
    return _sorted(out)


def _minus(value: Value, p: Period) -> int:
    """``micros(value - p)``, months taken on the calendar with the day clamped to the month's end."""
    if p.micros:
        return micros(value) - p.micros
    w = _wall(value)
    y, m0 = divmod(w.year * 12 + w.month - 1 - p.months, 12)
    d = min(w.day, calendar.monthrange(y, m0 + 1)[1])
    return micros(w.replace(year=y, month=m0 + 1, day=d))


def retain(values: Iterable[Value], window: Any) -> Tuple[List[Value], List[Value]]:
    """``(keep, drop)``: a duration keeps the steps strictly after ``latest - duration``; a count keeps the last N;
    ``"all"`` or None keeps every step. Measured from the latest step, never the wall clock.
    """
    vals = _sorted(values)
    if not vals or window is None or (isinstance(window, str) and window == "all"):
        return vals, []
    if isinstance(window, bool) or isinstance(window, float):
        raise _refuse(
            f"retain={window!r} is not a duration or a count",
            "pass a duration such as 'P3D' or a count such as 72",
        )
    if isinstance(window, int) or (isinstance(window, str) and window.isdigit()):
        n = int(window)
        if n < 1:
            raise _refuse(
                f"retain={window!r} keeps no step",
                "pass a count of 1 or more, or 'all'",
            )
        return vals[-n:], vals[:-n]
    cutoff = _minus(vals[-1], parse_period(window))
    return [v for v in vals if micros(v) > cutoff], [
        v for v in vals if micros(v) <= cutoff
    ]


def epoch_ms(value: Value) -> int:
    """Milliseconds since 1970-01-01T00:00Z, floored (the vector tile time property)."""
    return micros(value) // 1000


def iso(value: Value) -> str:
    """ISO 8601 extended: ``2026-06-01T00:00:00Z`` (TIMESTAMP), ``2026-06-01T00:00:00`` (TIMESTAMP_NTZ), ``2026-06-01``."""
    kind = kind_of(value)
    if kind == "date":
        return value.isoformat()
    w = _wall(value)
    text = w.isoformat(timespec="microseconds" if w.microsecond else "seconds")
    return text + "Z" if kind == "utc" else text


def time_block(
    values: Iterable[Value], period: Any = None, fmt: Optional[str] = None
) -> dict:
    """The ``time`` block of a series root: ascending ``values`` and ``tokens``, the latest as ``default``, the period
    (declared, else inferred; None when irregular), the token ``unit`` and the ``zone``.
    """
    vals = _sorted(values)
    kind = kinds(vals)
    if period is not None:
        p = parse_period(period)
        check_on_period(vals, p)
    else:
        p = infer_period(vals)
    toks = tokens(vals, p, fmt)
    return {
        "values": [iso(v) for v in vals],
        "tokens": toks,
        "default": toks[-1],
        "period": p.iso() if p is not None else None,
        "unit": _series_unit(vals, p),
        "zone": zone_of(kind),
    }
