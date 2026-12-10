"""Shared, shapely-only geometry-input parsing for all GeoBrix light tiers.

This module is the single source of truth for decoding geometry inputs across
the pyrx / pyvx / pygx light tiers. It depends ONLY on ``shapely`` (already a
light-tier dependency), so any light tier can import it without pulling in
another tier's dependencies (e.g. importing this from pyrx must NOT drag in
pyvx's MVT/heavy deps).

Accepted encodings mirror the heavyweight tier, which accepts BINARY|STRING for
geometry inputs: WKB / EWKB ``bytes`` and WKT / EWKT ``str``. A native GEOMETRY or GEOGRAPHY value is accepted too, in
every form it reaches Python in: a ``pyspark.sql.types.Geometry`` / ``Geography`` object (a row UDF), the
``{srid, wkb}`` struct as a ``dict`` or ``Row`` (a row of an Arrow batch), or a :class:`NativeGeom` (what the Arrow
transport builds from the struct's two child arrays, without parsing the geometry). A GEOGRAPHY is read as a geometry
that carries its SRID (4326).
"""

import re
from collections.abc import Mapping
from typing import Any, Optional, Tuple

import shapely
from shapely import from_wkb, from_wkt, set_srid
from shapely.geometry.base import BaseGeometry

# A WKT numeric ordinate: decimal, exponent, or the non-finite tokens a 3D writer emits
# for a missing Z (NaN / inf, optionally signed).
_WKT_NUM_RE = re.compile(
    r"[-+]?(?:\d+\.?\d*|\.\d+)(?:[eE][-+]?\d+)?" r"|[-+]?nan" r"|[-+]?inf(?:inity)?",
    re.IGNORECASE,
)

# A ``Z`` / ``M`` / ``ZM`` dimensionality tag standing as its own token, e.g. the ``Z`` in
# ``POINT Z (...)`` or in ``POINT Z EMPTY``. Matched with word boundaries so the ``M`` in
# ``MULTIPOINT`` or the ``Z`` inside a name is never touched.
_WKT_DIMTAG_RE = re.compile(r"\s+\b(?:ZM|Z|M)\b", re.IGNORECASE)

# The ``EMPTY`` keyword. An empty component carries no ordinates to pad, so its
# dimensionality can only be restored by re-tagging it explicitly.
_WKT_EMPTY_RE = re.compile(r"\bEMPTY\b", re.IGNORECASE)


def wkt_pad_z(wkt: str) -> str:
    """Rewrite a WKT/EWKT body to uniform 3D: every coordinate gets exactly 3 ordinates.

    ONLY meaningful for a body GEOS has already refused to parse. A WKT whose parts
    disagree about dimensionality (``GEOMETRYCOLLECTION Z (POINT Z (11 42 5), POINT
    (12 43))``) is rejected outright — ``Cannot mix dimensionality in a geometry`` — so
    there is no geometry object to normalize and the text must be made uniform first.

    PRECONDITION: call this only on WKT that failed to parse (see :func:`parse_geom`, its
    sole caller). Applied to clean 2D WKT it would pad ``POINT (11 42)`` to
    ``POINT (11 42 NaN)``, turning a 2D geometry 3D — so it must never become an
    unconditional pre-parse step. :func:`parse_geom` enforces this by trying a plain parse
    first and only falling back here.

    Padding UP to 3D (missing Z -> the ``NaN`` token) rather than stripping down to 2D
    reproduces the heavyweight tier exactly: JTS reads that same WKT into a uniformly-3D
    geometry carrying ``NaN`` for the absent Z, which is why heavy's ``st_setcrs`` returns
    ``POINT Z (12 43 NaN)``. ``NaN`` is the ABSENCE of a Z — the marker JTS and shapely
    both already use internally — not a fabricated elevation; nothing invents a 0.

    Two structural rules make this work for every WKT shape rather than the flat
    ``GEOMETRYCOLLECTION Z (POINT Z, POINT)`` case only:

    1. **Strip every dimensionality tag first, then let the writer re-derive it.** Editing
       ordinates while leaving the original tags in place produces contradictions that
       GEOS rejects just as hard as the input did — a truncated ``POINT ZM (1 2 3)``, or a
       nested ``GEOMETRYCOLLECTION`` whose coordinates gained a Z but whose tag did not.
       With all tags removed, a uniform 3-ordinate body parses and shapely re-emits the
       correct ``Z`` tags at every nesting level.
    2. **A chunk with fewer than 2 numbers is a keyword, not a coordinate.** An ``EMPTY``
       component has no ordinates to pad, so it is re-tagged ``Z EMPTY`` explicitly —
       otherwise it would come back 2D inside an otherwise-3D collection and the encoded
       bytes would differ from heavy's. A bare top-level ``GEOMETRYCOLLECTION EMPTY``
       stays 2D, matching heavy (there is nothing to be 3D about).

    **M is dropped**, matching heavy: JTS is XYZ-only, so heavy reads ``POINT ZM (1 2 3 4)``
    as ``POINT Z (1 2 3)`` and the measure is gone. Keeping M here would make the tiers
    disagree, and M is out of scope for this family (as it is for ``st_legacyaswkb``).
    """
    out = []
    for chunk in re.split(r"([(),])", wkt):
        if chunk in "(),":
            out.append(chunk)
            continue
        nums = _WKT_NUM_RE.findall(chunk)
        if len(nums) < 2:
            # Keyword chunk (POINT, GEOMETRYCOLLECTION, EMPTY, ...): drop any dim tag so
            # the writer re-derives it from the now-uniform ordinates, then re-assert Z on
            # an EMPTY component, which has no ordinates to derive it from.
            out.append(_WKT_EMPTY_RE.sub("Z EMPTY", _WKT_DIMTAG_RE.sub("", chunk)))
            continue
        # Coordinate chunk: exactly 3 ordinates (M truncated, missing Z -> NaN).
        ordinates = nums[:3] + ["NaN"] * max(0, 3 - len(nums))
        out.append(" " + " ".join(ordinates) + " ")
    return "".join(out)


def is_mixed_dimension(wkt: str) -> bool:
    """True when WKT text mixes dimensionalities, the only text :func:`wkt_pad_z` may repair.

    Mixed means coordinates with different ordinate counts (``LINESTRING Z (15 51 5, 16 52)``)
    or an ``EMPTY`` component beside tagged ones, which has no ordinates to count. Text whose
    coordinates all agree but contradict the tag (``POINT Z (1 2)``) is malformed, not mixed.
    The heavyweight reader applies the same test, so both levels refuse the same text.
    """
    counts = set()
    for chunk in re.split(r"[(),]", wkt):
        n = len(_WKT_NUM_RE.findall(chunk))
        if n >= 2:
            counts.add(n)
    return len(counts) > 1 or (bool(counts) and bool(_WKT_EMPTY_RE.search(wkt)))


def _from_wkt_mixed_dim(text: str) -> BaseGeometry:
    """``from_wkt``, reading mixed-dimensionality text (a Z on one vertex only) as uniform 3D.

    The Z values that exist are kept and the missing ones are ``NaN``; nothing is filled with 0
    and no real Z is dropped. Malformed text that is not mixed (``POINT Z (1 2)``) and text
    that is still unreadable raise the original error.
    """
    try:
        return from_wkt(text)
    except Exception as exc:  # noqa: BLE001 — GEOSException and friends
        if not is_mixed_dimension(text):
            raise
        padded = wkt_pad_z(text)
        if padded == text:
            raise
        try:
            return from_wkt(padded)
        except Exception:  # noqa: BLE001
            raise exc from None


class NativeGeom:
    """One native GEOMETRY / GEOGRAPHY value as it arrives in an Arrow batch: the ``wkb`` and the ``srid`` of the
    struct ``{srid, wkb}``, nothing parsed. :func:`parse_geom` reads it; a function that needs no geometry object
    never builds one."""

    __slots__ = ("wkb", "srid")

    def __init__(self, wkb: Optional[bytes], srid: int = 0):
        self.wkb, self.srid = wkb, srid

    def __repr__(self) -> str:
        n = None if self.wkb is None else len(self.wkb)
        return f"NativeGeom(srid={self.srid}, wkb=<{n} bytes>)"

    def __eq__(self, other) -> bool:
        return (
            isinstance(other, NativeGeom)
            and self.srid == other.srid
            and self.wkb == other.wkb
        )

    def __hash__(self) -> int:
        return hash((self.wkb, self.srid))


_NATIVE_FIELDS = frozenset(("srid", "wkb"))


def native_value(x: Any) -> Optional[Tuple[Optional[bytes], int]]:
    """``(wkb, srid)`` of a native spatial value in any form it reaches Python in, else None (not a native value).

    The forms: a :class:`NativeGeom`; a ``pyspark.sql.types.Geometry`` / ``Geography`` (has ``getBytes()`` and
    ``getSrid()``; the WKB carries no SRID, ``getSrid()`` is it); the struct ``{srid, wkb}`` as a ``dict`` or a ``Row``.
    """
    if isinstance(x, NativeGeom):
        return x.wkb, int(x.srid or 0)
    get_wkb, get_srid = getattr(x, "getBytes", None), getattr(x, "getSrid", None)
    if callable(get_wkb) and callable(get_srid):
        return bytes(get_wkb()), int(get_srid())
    fields = None
    if isinstance(x, Mapping):
        fields = x
    elif hasattr(x, "asDict"):  # a pyspark Row
        fields = x.asDict()
    if fields is not None and set(fields) == _NATIVE_FIELDS:
        wkb = fields["wkb"]
        return (
            None if wkb is None else bytes(wkb),
            int(fields["srid"] or 0),
        )
    return None


def geometry_value_as_ewkb(x: Any) -> Any:
    """A native GEOMETRY / GEOGRAPHY value (see :func:`native_value`) as EWKB bytes, its SRID kept; anything else is
    returned as it is.

    Measured on Serverless env 6: a GEOMETRY column passed to a Python UDF arrives as a ``Geometry`` whose WKB carries no
    SRID and whose ``getSrid()`` is the SRID, the same as the Unity Catalog handlers receive it.
    """
    native = native_value(x)
    if native is None:
        return x
    wkb, srid = native
    if wkb is None:
        return None
    g = from_wkb(wkb)
    return shapely.to_wkb(set_srid(g, srid) if srid else g, include_srid=True)


def _parse_native(native: Tuple[Optional[bytes], int]) -> Optional[BaseGeometry]:
    wkb, srid = native
    if wkb is None:
        return None
    g = from_wkb(wkb)
    return set_srid(g, srid) if srid else g


def parse_geom(x: Any) -> Optional[BaseGeometry]:
    """Parse a geometry from WKB/EWKB bytes or WKT/EWKT text. None -> None.

    - ``bytes``/``bytearray`` -> ``from_wkb`` (handles WKB and EWKB).
    - ``str`` -> strip an optional ``SRID=...;`` / ``srid=...;`` EWKT prefix and
      apply ``set_srid``, then ``from_wkt``. Mixed-dimensionality text (``LINESTRING Z
      (15 51 5, 16 52)``) is read as 3D with the missing Z as ``NaN``, the same as the
      heavyweight tier's reader.
    - a native GEOMETRY / GEOGRAPHY value (``Geometry`` / ``Geography`` object, ``{srid, wkb}`` dict or ``Row``,
      :class:`NativeGeom`) -> ``from_wkb`` of its ``wkb`` with its SRID set (an SRID of 0 sets none).
    - shapely geometry -> passthrough.
    - ``None`` / empty string -> ``None``.
    """
    if x is None:
        return None
    if isinstance(x, BaseGeometry):
        return x
    if isinstance(x, (bytes, bytearray, memoryview)):
        return from_wkb(bytes(x))  # handles WKB and EWKB
    if not isinstance(x, str):
        native = native_value(x)
        if native is not None:
            return _parse_native(native)
    s = str(x).strip()
    if not s:
        return None
    if s[:5].upper() == "SRID=":
        srid_part, _, wkt_part = s.partition(";")
        geom = _from_wkt_mixed_dim(wkt_part)
        try:
            return set_srid(geom, int(srid_part[5:]))
        except ValueError:
            return geom
    return _from_wkt_mixed_dim(s)


# --- the Arrow batch form: a native column is a struct {srid, wkb}; its two child arrays are read, no row at a time ---


def is_native_struct_type(atype) -> bool:
    """True for the Arrow type a native GEOMETRY / GEOGRAPHY column has in a batch: ``struct<srid: int, wkb: binary>``
    (the field order and the NOT NULL flags do not matter)."""
    import pyarrow as pa

    if not pa.types.is_struct(atype) or atype.num_fields != 2:
        return False
    fields = {atype.field(i).name: atype.field(i).type for i in range(2)}
    return (
        set(fields) == _NATIVE_FIELDS
        and pa.types.is_integer(fields["srid"])
        and (
            pa.types.is_binary(fields["wkb"]) or pa.types.is_large_binary(fields["wkb"])
        )
    )


def _native_children(arr):
    """``(wkb, srid)`` child arrays of a native struct array, with the struct's own NULLs applied to both."""
    parts = dict(zip((f.name for f in arr.type), arr.flatten()))
    return parts["wkb"], parts["srid"]


def native_struct_values(arr) -> list:
    """The rows of a native struct array as :class:`NativeGeom` (None for a NULL row): the ``wkb`` and ``srid`` child
    arrays are read in bulk, and no geometry is parsed."""
    wkb, srid = _native_children(arr)
    wkbs, srids = wkb.to_pylist(), srid.to_pylist()
    return [None if w is None else NativeGeom(w, s or 0) for w, s in zip(wkbs, srids)]


def parse_geom_array(arr):
    """The geometries of an Arrow array as a numpy object array of shapely geometries (None for a NULL row), the batch
    form of :func:`parse_geom`.

    A native struct array (``{srid, wkb}``) and a BINARY array are decoded with one ``shapely.from_wkb`` call over the
    ``wkb`` child (or the array) and one ``shapely.set_srid`` call over the ``srid`` child: no Python loop over the
    rows. Any other array (WKT text, a list) is read row by row through :func:`parse_geom`.
    """
    import numpy as np
    import pyarrow as pa

    if isinstance(arr, pa.ChunkedArray):
        arr = arr.combine_chunks()
    if is_native_struct_type(arr.type):
        wkb, srid = _native_children(arr)
        geoms = shapely.from_wkb(wkb.to_numpy(zero_copy_only=False))
        codes = srid.fill_null(0).to_numpy(zero_copy_only=False).astype("int64")
        return shapely.set_srid(geoms, codes) if codes.any() else geoms
    if pa.types.is_binary(arr.type) or pa.types.is_large_binary(arr.type):
        return shapely.from_wkb(arr.to_numpy(zero_copy_only=False))
    out = np.empty(len(arr), dtype=object)
    for i, v in enumerate(arr.to_pylist()):
        out[i] = parse_geom(v)
    return out


def geom_to_wkb(x: Any) -> Optional[bytes]:
    """Decode any accepted geometry encoding to WKB ``bytes``. None -> None.

    - WKB/EWKB ``bytes``/``bytearray`` -> returned as-is (already WKB).
    - a native GEOMETRY / GEOGRAPHY value -> EWKB, its SRID kept (:func:`geometry_value_as_ewkb`).
    - WKT/EWKT ``str`` -> parsed via :func:`parse_geom` then ``to_wkb``.
    - shapely geometry -> ``to_wkb``.

    The returned WKB bytes are what the pyrx core ops (``edit.clip_to_geom``,
    ``ops_core.sample``, ``features.rasterize_geom``) consume.
    """
    if x is None:
        return None
    if isinstance(x, (bytes, bytearray)):
        return bytes(x)  # already WKB / EWKB
    if not isinstance(x, (str, BaseGeometry)) and native_value(x) is not None:
        return geometry_value_as_ewkb(x)
    geom = parse_geom(x)
    if geom is None:
        return None
    return shapely.to_wkb(geom)


def jvm_rect(x0: float, y0: float, x1: float, y1: float) -> BaseGeometry:
    """The rectangle (x0,y0)-(x1,y1) with the JVM grid cell's ring: south-west corner first, counter-clockwise,
    closed. shapely's ``box`` starts at the south-east corner, so its WKB and WKT differ from the JVM's.
    """
    return shapely.Polygon([(x0, y0), (x1, y0), (x1, y1), (x0, y1), (x0, y0)])
