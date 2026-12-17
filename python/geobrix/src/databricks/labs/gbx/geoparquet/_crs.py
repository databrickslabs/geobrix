"""Parquet / GeoParquet CRS text -> the column's SRID, CRS-text column and findings (design table 4.4).

GeoBrix parses the forms ``core.crs`` refuses (absent, ``''``, ``srid:<n>``, ``projjson:<key>``, the three OGC codes)
itself (host check H2); every other text goes through ``core.crs`` and is identified STRICTLY (``parquet_srid_of``:
100 % confidence). "Accepted" is the runtime's answer (``caps``), never a version table. A full definition (PROJJSON,
WKT2, a ``projjson:<key>`` target) is kept verbatim as ``crs_text``, also beside an exact SRID (Decision 4); a code
Databricks refuses keeps its code text.
"""

import numbers
import re
from dataclasses import dataclass
from typing import Mapping, Optional, Tuple

from databricks.labs.gbx.geoparquet._findings import Finding

STATE_ABSENT = "absent"  # no crs field (logical type) or no crs key (geo): OGC:CRS84
STATE_NULL = "null"  # geo crs null (1.1: unknown)
STATE_VALUE = "value"

_SRID_FORM = re.compile(r"^srid:([0-9]{1,9})$", re.I)
_OGC_FORM = re.compile(r"^OGC:(CRS84|CRS83|CRS27)$", re.I)
# the prefix in any case; the key as written
_PROJJSON_KEY = re.compile(r"^projjson:(.+)$", re.I)
# no CRS text is kept for a refused srid:<n>, so its Fix names source_crs, which keeps one
_SRID_REFUSED_FIX = "Pass source_crs='EPSG:<n>' to keep the CRS text, then to_crs='EPSG:<m>' to transform"
_DIGITS = re.compile(r"^[0-9]{1,18}$")
_WKT = re.compile(r"^[A-Za-z][A-Za-z0-9_]*\s*\[")
_OGC_SRIDS = {"CRS84": 4326, "CRS83": 4269, "CRS27": 4267}
_TO_CRS_FORMS = "an int SRID, 'EPSG:<n>', 'ESRI:<n>' or 'OGC:CRS84|CRS83|CRS27'"


class CrsError(ValueError):
    """A CRS value GeoBrix cannot use; the message says what to pass instead."""


@dataclass(frozen=True)
class ColumnCrs:
    srid: int
    kind: str  # "default" | "unknown" | "srid" | "auth" | "full"
    crs_text: Optional[str]  # the <g>_srid_proj text; None = no such column
    meta_crs: Optional[str]  # the field-metadata "crs": the text as written
    identified: bool  # the SRID names the CRS exactly
    findings: Tuple[Finding, ...] = ()


def _ok(column: str, shown: str, srid: int) -> Finding:
    return Finding("info", "crs", f"column {column}: {shown} -> GEOMETRY({srid})")


def _empty(column: str, what: str) -> Finding:
    return Finding(
        "warn",
        "crs",
        f"column {column}: CRS is {what}; loads as SRID 0",
        "Pass source_crs='EPSG:<n>'",
    )


def _unidentified(column: str, why: str, fix: Optional[str] = None) -> Finding:
    # the default Fix names the CRS-text column, so it is for the cases that keep a CRS text
    return Finding(
        "warn",
        "crs_identify",
        f"column {column}: {why}; st_* functions see SRID 0",
        fix
        or f"Pass to_crs='EPSG:<n>', or keep {column}_srid_proj for GeoBrix functions",
    )


def _strict_srid(text: str) -> Optional[int]:
    from databricks.labs.gbx.core import crs as core_crs

    try:
        return core_crs.parquet_srid_of(core_crs.resolve_crs(text))
    # core.crs and rasterio's CRSError are ValueErrors: a CRS PROJ cannot parse has no Databricks SRID. Anything else is
    # a bug and propagates.
    except ValueError:
        return None


def _label(text: str) -> str:
    return "PROJJSON" if text.lstrip().startswith("{") else "WKT"


def _full(column, shown, full, caps, label) -> ColumnCrs:
    from databricks.labs.gbx.core.crs import parquet_crs_code

    found = [
        Finding(
            "warn",
            "crs",
            f"column {column}: {label} CRS; Spark alone does not read it as a geometry CRS",
            "Use gbx_geoparquet_read",
        )
    ]
    srid = _strict_srid(full)
    if srid is not None and caps.geometry_ok(srid):
        found.append(
            Finding(
                "info",
                "crs_identify",
                f"column {column}: {label} is {parquet_crs_code(srid)} exactly -> GEOMETRY({srid})",
            )
        )
        return ColumnCrs(srid, "full", full, shown, True, tuple(found))
    if srid is not None:
        why = f"{label} is {parquet_crs_code(srid)} exactly, but this runtime refuses GEOMETRY({srid})"
    else:
        why = "CRS not identified"
    found.append(_unidentified(column, why))
    return ColumnCrs(0, "full", full, shown, False, tuple(found))


def _code(column, t, srid, caps, kind) -> ColumnCrs:
    if srid is not None and caps.geometry_ok(srid):
        return ColumnCrs(srid, kind, None, t, True, (_ok(column, t, srid),))
    why = (
        f"{t}: this runtime refuses GEOMETRY({srid})"
        if srid
        else f"{t} is a CRS Databricks has no SRID for"
    )
    return ColumnCrs(0, kind, t, t, False, (_unidentified(column, why),))


def decide_crs(column, state, text, *, key_values, caps) -> ColumnCrs:
    """The CRS decision for ``column`` (table 4.4). ``state`` is STATE_ABSENT, STATE_NULL or STATE_VALUE.
    Raises CrsError for a ``projjson:<key>`` that names no key of ``key_values``."""
    if state == STATE_ABSENT:
        return ColumnCrs(
            4326,
            "default",
            None,
            "OGC:CRS84",
            True,
            (_ok(column, "CRS absent (OGC:CRS84)", 4326),),
        )
    if state == STATE_NULL:
        return ColumnCrs(
            0, "unknown", None, None, False, (_empty(column, "null (unknown)"),)
        )
    t = (text or "").strip()
    if not t:
        return ColumnCrs(0, "unknown", None, text, False, (_empty(column, "empty"),))
    m = _SRID_FORM.match(t)
    if m:
        n = int(m.group(1))
        if n == 0 or caps.geometry_ok(n):
            return ColumnCrs(n, "srid", None, t, True, (_ok(column, t, n),))
        return ColumnCrs(
            0,
            "srid",
            None,
            t,
            False,
            (
                _unidentified(
                    column, f"{t}: this runtime refuses it", _SRID_REFUSED_FIX
                ),
            ),
        )
    m = _OGC_FORM.match(t)
    if m:
        return _code(column, t, _OGC_SRIDS[m.group(1).upper()], caps, "auth")
    m = _PROJJSON_KEY.match(t)
    if m:
        full = key_values.get(m.group(1))
        if not full:
            raise CrsError(
                f"column {column}: {t} names no file key. "
                "Fix: repair the file metadata, or pass source_crs='EPSG:<n>'"
            )
        return _full(column, t, full, caps, f"{t} (PROJJSON)")
    if t.startswith("{") or _WKT.match(t):
        return _full(column, t, t, caps, _label(t))
    return _code(
        column, t, _strict_srid(t), caps, "auth"
    )  # AUTHORITY:CODE, or a text PROJ cannot classify


def source_crs_text(value) -> str:
    """A ``source_crs`` value as CRS text: an int SRID becomes ``EPSG:<n>`` / ``ESRI:<n>``; text stays as given."""
    if isinstance(value, bool) or value is None:
        raise CrsError(
            f"source_crs={value!r} is no CRS. Fix: pass an int SRID, 'EPSG:<n>' or the CRS text"
        )
    # a number as text is an SRID, as parse_uc_crs reads it
    if isinstance(value, str) and _DIGITS.match(value.strip()):
        value = int(value.strip())
    if isinstance(value, numbers.Integral):
        from databricks.labs.gbx.core.crs import parse_uc_crs

        try:
            return parse_uc_crs(int(value), fn="gbx_geoparquet_read").code
        except ValueError:
            raise CrsError(
                f"source_crs={value!r} is no EPSG or ESRI code. Fix: pass 'EPSG:<n>', 'ESRI:<n>' or the CRS text"
            ) from None
    if isinstance(value, str) and value.strip():
        return value.strip()
    raise CrsError(
        f"source_crs={value!r} is no CRS. Fix: pass an int SRID, 'EPSG:<n>' or the CRS text"
    )


def column_source_crs(source_crs, column: str) -> Optional[str]:
    """The ``source_crs`` text for ``column``: one value for every column, or a dict of column -> value."""
    if source_crs is None:
        return None
    if isinstance(source_crs, Mapping):
        v = source_crs.get(column)
        return None if v is None else source_crs_text(v)
    return source_crs_text(source_crs)


@dataclass(frozen=True)
class TargetCrs:
    srid: int
    code: str  # what the field metadata "crs" says after the transform


def parse_to_crs(value, caps) -> TargetCrs:
    """A ``to_crs`` value: only forms a Databricks type carries. Raises CrsError with a Fix for anything else, and
    when this runtime refuses ``GEOMETRY(n)``."""
    from databricks.labs.gbx.core.crs import parquet_srid_of, parse_uc_crs, resolve_crs

    if isinstance(value, str) and (
        value.strip().startswith("{") or _WKT.match(value.strip())
    ):
        raise CrsError(
            "to_crs needs an int SRID: the output column type carries one. "
            f"Fix: pass {_TO_CRS_FORMS}; keep the CRS text with source_crs instead"
        )
    m = _OGC_FORM.match(value.strip()) if isinstance(value, str) else None
    if m:
        target = TargetCrs(_OGC_SRIDS[m.group(1).upper()], "OGC:" + m.group(1).upper())
    else:
        try:
            uc = parse_uc_crs(value, fn="gbx_geoparquet_read")
        except ValueError:
            raise CrsError(
                f"to_crs takes {_TO_CRS_FORMS}; got {value!r}. Fix: pass one of those forms"
            ) from None
        if uc.authority == "ESRI" and parquet_srid_of(resolve_crs(uc.code)) is None:
            raise CrsError(
                f"to_crs takes {_TO_CRS_FORMS}; {uc.code} shares its number with an EPSG code. "
                "Fix: pass the EPSG code of the CRS"
            )
        target = TargetCrs(uc.srid, uc.code)
    if not caps.geometry_ok(target.srid):
        raise CrsError(
            f"to_crs={value!r}: this runtime refuses GEOMETRY({target.srid}). Fix: pass another CRS"
        )
    return target
