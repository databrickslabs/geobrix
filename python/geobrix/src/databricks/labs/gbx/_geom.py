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


class GeometryInputError(TypeError, ValueError):
    """A value that is no geometry in any form this library reads. It is a ``TypeError`` (the value's type is wrong) and
    a ``ValueError`` (a caller that refuses unreadable geometry text catches that one, as it did for the parse error
    that text gave)."""


def _unreadable(x: Any) -> GeometryInputError:
    return GeometryInputError(
        f"cannot read a geometry from a value of type {type(x).__name__}: a geometry input takes WKB or EWKB bytes, "
        "WKT or EWKT text, or a native GEOMETRY or GEOGRAPHY value. "
        "Fix: pass one of those, for example the GEOMETRY column itself, st_geomfromwkt(...) or st_asewkb(...)."
    )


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
    A SRID that is 0 or negative means none, except for a ``Geography`` object, which is always 4326 (a GEOGRAPHY has no
    other SRID, so one that arrives without it gets the default).
    """
    if isinstance(x, NativeGeom):
        return x.wkb, max(int(x.srid or 0), 0)
    get_wkb, get_srid = getattr(x, "getBytes", None), getattr(x, "getSrid", None)
    if callable(get_wkb) and callable(get_srid):
        srid = max(int(get_srid() or 0), 0)
        if not srid and type(x).__name__ == "Geography":
            srid = GEOGRAPHY_SRID
        return bytes(get_wkb()), srid
    fields = None
    if isinstance(x, Mapping):
        fields = x
    elif hasattr(x, "asDict"):  # a pyspark Row
        fields = x.asDict()
    if fields is not None and set(fields) == _NATIVE_FIELDS:
        wkb = fields["wkb"]
        return (
            None if wkb is None else bytes(wkb),
            max(int(fields["srid"] or 0), 0),
        )
    return None


# --- native WKB -> EWKB: the SRID goes into the header; the geometry is not parsed ---

GEOGRAPHY_SRID = 4326
_SRID_FLAG, _Z_FLAG, _M_FLAG = 0x20000000, 0x80000000, 0x40000000
_ISO_MAX_SIMPLE = 3  # point, linestring, polygon: no nested header, so the top-level type word is the whole change


def _ewkb_by_parsing(wkb: bytes, srid: int) -> bytes:
    g = from_wkb(wkb)
    return shapely.to_wkb(
        set_srid(g, srid),
        include_srid=True,
        output_dimension=2 + bool(shapely.has_z(g)) + bool(shapely.has_m(g)),
    )


def ewkb_from_wkb(wkb: bytes, srid: int) -> bytes:
    """EWKB of ``wkb`` (a native value's WKB, which carries no SRID) with ``srid``: the 0x20000000 flag is set in the type
    word (read in the byte order of the first byte) and the 4-byte SRID follows it, so nothing is parsed. An SRID of 0 or
    less means no SRID: the WKB is returned as it is.

    Byte-equal to ``shapely.to_wkb(set_srid(from_wkb(wkb), srid), include_srid=True)``. A native WKB holds an ISO type word
    for a Z geometry (1001 for a point): that is rewritten as the extended Z flag, which needs no more than the top-level
    word for a point, line or polygon. A collection (its members carry their own headers), an M or ZM geometry, bytes with
    the SRID flag already set, and bytes too short or with a bad byte-order byte take the parsing route instead.
    """
    wkb = bytes(wkb)
    if not srid or srid < 0:
        return wkb
    if len(wkb) < 5 or wkb[0] > 1:
        return _ewkb_by_parsing(wkb, srid)
    order = "little" if wkb[0] else "big"
    word = int.from_bytes(wkb[1:5], order)
    if word & (_SRID_FLAG | _M_FLAG):
        return _ewkb_by_parsing(wkb, srid)
    low = word & 0x1FFFFFFF
    if low >= 1000:  # ISO: thousands say the dimension (1 = Z)
        if low // 1000 != 1 or low % 1000 > _ISO_MAX_SIMPLE:
            return _ewkb_by_parsing(wkb, srid)
        word = (low % 1000) | _Z_FLAG
    return (
        wkb[:1]
        + (word | _SRID_FLAG).to_bytes(4, order)
        + int(srid).to_bytes(4, order)
        + wkb[5:]
    )


def geometry_value_as_ewkb(x: Any) -> Any:
    """A native GEOMETRY / GEOGRAPHY value (see :func:`native_value`) as EWKB bytes, its SRID kept; anything else is
    returned as it is. The EWKB is built by :func:`ewkb_from_wkb`, with no geometry parsed.

    Measured on Serverless env 6: a GEOMETRY column passed to a Python UDF arrives as a ``Geometry`` whose WKB carries no
    SRID and whose ``getSrid()`` is the SRID, the same as the Unity Catalog handlers receive it.
    """
    native = native_value(x)
    if native is None:
        return x
    wkb, srid = native
    if wkb is None:
        return None
    return ewkb_from_wkb(wkb, srid)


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
    - any other value -> :class:`GeometryInputError`, which names the forms accepted and ends in a Fix.
    """
    if x is None:
        return None
    if isinstance(x, BaseGeometry):
        return x
    if isinstance(x, (bytes, bytearray, memoryview)):
        return from_wkb(bytes(x))  # handles WKB and EWKB
    if not isinstance(x, str):
        native = native_value(x)
        if native is None:
            raise _unreadable(x)
        return _parse_native(native)
    s = x.strip()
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


def is_native_list_type(atype) -> bool:
    """True for the Arrow type of an ``ARRAY<GEOMETRY>`` / ``ARRAY<GEOGRAPHY>`` column: a list of native structs."""
    import pyarrow as pa

    return (
        pa.types.is_list(atype) or pa.types.is_large_list(atype)
    ) and is_native_struct_type(atype.value_type)


def native_list_values(arr) -> list:
    """The rows of an array-of-native column as lists of :class:`NativeGeom` (None for a NULL array or element). The
    elements of every array are read together from the flattened ``wkb`` and ``srid`` child arrays, then cut by the
    array lengths: no geometry object is built per element."""
    import pyarrow.compute as pc

    flat = native_struct_values(
        arr.flatten()
    )  # the elements of the visible, non-NULL arrays, in order
    out, pos = [], 0
    for n in pc.list_value_length(arr).to_pylist():  # None for a NULL array
        if n is None:
            out.append(None)
        else:
            out.append(flat[pos : pos + n])
            pos += n
    return out


def ewkb_array(wkb, srid):
    """The EWKB of a binary array of native WKB, one SRID per row (an integer array; a NULL SRID is 0): the batch form of
    :func:`ewkb_from_wkb`, byte-equal to it row by row. Returns a ``pyarrow`` binary array (NULL where ``wkb`` is NULL).

    The type words of all rows are read and rewritten as numpy arrays over the array's buffers, and every row is copied
    to its place in the output by one gather: no geometry is parsed and there is no Python loop over the rows. A row that
    :func:`ewkb_from_wkb` sends to the parsing route (a collection or an M geometry in ISO form, bytes too short) is
    built by that function, one by one, which is the rare case.
    """
    import numpy as np
    import pyarrow as pa
    import pyarrow.compute as pc

    if isinstance(wkb, pa.ChunkedArray):
        wkb = wkb.combine_chunks()
    if isinstance(srid, pa.ChunkedArray):
        srid = srid.combine_chunks()
    if not pa.types.is_binary(wkb.type):
        wkb = wkb.cast(pa.binary())
    n = len(wkb)
    if n == 0:
        return pa.array([], pa.binary())
    valid = pc.is_valid(wkb).to_numpy(zero_copy_only=False)
    ids = srid.fill_null(0).to_numpy(zero_copy_only=False).astype("int64")
    bufs = wkb.buffers()
    offs = np.frombuffer(bufs[1], dtype=np.int32)[
        wkb.offset : wkb.offset + n + 1
    ].astype("int64")
    data = (
        np.frombuffer(bufs[2], dtype=np.uint8)
        if bufs[2] is not None
        else np.zeros(0, np.uint8)
    )
    starts, lens = offs[:-1], offs[1:] - offs[:-1]
    # the rows that get an SRID, and of those the ones a splice can serve
    want = valid & (ids > 0)
    head = want & (lens >= 5)
    first = np.where(head, starts, 0)
    bo = data[first] if len(data) else np.zeros(n, np.uint8)
    b = [
        data[first + k].astype("int64") if len(data) else np.zeros(n, "int64")
        for k in range(1, 5)
    ]
    little = bo == 1
    word = np.where(
        little,
        b[0] | b[1] << 8 | b[2] << 16 | b[3] << 24,
        b[3] | b[2] << 8 | b[1] << 16 | b[0] << 24,
    )
    low = word & 0x1FFFFFFF
    iso = low >= 1000
    simple_iso = iso & (low // 1000 == 1) & (low % 1000 <= _ISO_MAX_SIMPLE)
    splice = (
        head & (bo <= 1) & ((word & (_SRID_FLAG | _M_FLAG)) == 0) & (~iso | simple_iso)
    )
    new_word = np.where(iso, (low % 1000) | _Z_FLAG, word) | _SRID_FLAG
    slow = np.flatnonzero(want & ~splice)  # parsed one by one
    slow_bytes = {int(i): ewkb_from_wkb(wkb[int(i)].as_py(), int(ids[i])) for i in slow}
    out_lens = np.where(splice, lens + 4, lens)
    for i, v in slow_bytes.items():
        out_lens[i] = len(v)
    out_lens = np.where(valid, out_lens, 0)
    out_offs = np.concatenate(([0], np.cumsum(out_lens)))
    out = np.zeros(int(out_offs[-1]), np.uint8)

    def gather(
        dst, src, length
    ):  # out[dst : dst+length] = data[src : src+length], for each row at once
        total = int(length.sum())
        if not total:
            return
        within = np.arange(total) - np.repeat(np.cumsum(length) - length, length)
        out[np.repeat(dst, length) + within] = data[np.repeat(src, length) + within]

    keep = np.flatnonzero(valid & ~splice)
    keep = (
        np.array([i for i in keep if int(i) not in slow_bytes], dtype="int64")
        if slow_bytes
        else keep
    )
    gather(out_offs[keep], starts[keep], lens[keep])  # no SRID to add: the row as it is
    sp = np.flatnonzero(splice)
    if len(sp):
        o, order_little = out_offs[sp], little[sp]
        out[o] = bo[sp]
        for k in range(4):
            shift_l, shift_b = 8 * k, 8 * (3 - k)
            out[o + 1 + k] = (
                np.where(order_little, new_word[sp] >> shift_l, new_word[sp] >> shift_b)
                & 0xFF
            )
            out[o + 5 + k] = (
                np.where(order_little, ids[sp] >> shift_l, ids[sp] >> shift_b) & 0xFF
            )
        gather(o + 9, starts[sp] + 5, lens[sp] - 5)
    for i, v in slow_bytes.items():
        out[out_offs[i] : out_offs[i + 1]] = np.frombuffer(v, dtype=np.uint8)
    mask = pa.array(valid)
    return pa.Array.from_buffers(
        pa.binary(),
        n,
        [mask.buffers()[1], pa.py_buffer(out_offs.astype(np.int32)), pa.py_buffer(out)],
    )


def _iso_low(low: int, z: bool, m: bool) -> int:
    """The ISO type code of a simple geometry from its base type and Z / M flags (1001 Z, 2001 M, 3001 ZM)."""
    return low + (3000 if z and m else 2000 if m else 1000 if z else 0)


def split_ewkb(wkb: bytes):
    """``(srid, wkb)`` of one EWKB (or WKB): the SRID its header carries (0 when it has none) and the geometry as WKB with
    no SRID in it, the form a native value holds. The inverse of :func:`ewkb_from_wkb`: the SRID flag and the 4-byte SRID
    leave the header (read in the byte order of the first byte) and an extended Z or M flag becomes the ISO type code (1001
    for a Z point, 2001 for M, 3001 for ZM), so a point, line or polygon is not parsed. A multi-geometry or collection with
    Z or M (its members carry their own type words), and bytes too short or with a bad byte-order byte, take the parsing
    route (shapely): the rare case.
    """
    wkb = bytes(wkb)
    if len(wkb) < 5 or wkb[0] > 1:
        return _split_by_parsing(wkb)
    order = "little" if wkb[0] else "big"
    word = int.from_bytes(wkb[1:5], order)
    flagged = bool(word & _SRID_FLAG)
    low = word & 0x1FFFFFFF
    z, m = bool(word & _Z_FLAG), bool(word & _M_FLAG)
    if (flagged and len(wkb) < 9) or (flagged and low >= 1000):
        return _split_by_parsing(wkb)
    if low >= 1000 or not (flagged or z or m):
        return (
            0,
            wkb,
        )  # an ISO word already, or plain 2D without an SRID: nothing to change
    if (z or m) and not 1 <= low <= _ISO_MAX_SIMPLE:
        return _split_by_parsing(wkb)
    srid = int.from_bytes(wkb[5:9], order) if flagged else 0
    new = _iso_low(low, z, m)
    return srid, wkb[:1] + new.to_bytes(4, order) + wkb[9 if flagged else 5 :]


def _split_by_parsing(wkb: bytes):
    g = from_wkb(wkb)
    out = shapely.to_wkb(
        set_srid(g, 0),
        flavor="iso",
        output_dimension=2 + bool(shapely.has_z(g)) + bool(shapely.has_m(g)),
    )
    return int(shapely.get_srid(g)), out


def split_ewkb_array(arr):
    """``(srid, wkb, flagged)`` of a binary array of EWKB / WKB: the batch form of :func:`split_ewkb`, equal to it row by
    row. ``srid`` is an ``int64`` numpy array (0 where the header has none and for a NULL row), ``wkb`` a ``pyarrow``
    binary array (NULL where ``arr`` is NULL) holding each geometry with no SRID in its header, and ``flagged`` a boolean
    numpy array: the rows that carried an SRID.

    The type words and SRIDs are read with numpy at five bytes a row. The 4 SRID bytes are cut out by a ``pyarrow.compute``
    kernel (``binary_replace_slice``, C++), unflagged rows passed through by ``if_else``; the type words that change (the
    SRID flag cleared, Z and M as ISO codes) are then patched in place in the result's buffer, 4 bytes a row. No geometry
    is parsed and no per-byte index array is built, so the extra memory is a few times the batch, not an array of
    int64 per data byte. The rows :func:`split_ewkb` sends to the parsing route are built by it one by one.
    """
    import numpy as np
    import pyarrow as pa
    import pyarrow.compute as pc

    if isinstance(arr, pa.ChunkedArray):
        arr = arr.combine_chunks()
    if not pa.types.is_binary(arr.type):
        arr = arr.cast(pa.binary())
    n = len(arr)
    if n == 0:
        return np.zeros(0, "int64"), pa.array([], pa.binary()), np.zeros(0, bool)
    valid = pc.is_valid(arr).to_numpy(zero_copy_only=False)
    bufs = arr.buffers()
    offs = np.frombuffer(bufs[1], dtype=np.int32)[arr.offset : arr.offset + n + 1].astype("int64")  # fmt: skip
    data = np.frombuffer(bufs[2], dtype=np.uint8) if bufs[2] is not None else np.zeros(0, np.uint8)  # fmt: skip
    starts, lens = offs[:-1], offs[1:] - offs[:-1]
    has_head = valid & (lens >= 5)
    first = np.where(has_head, starts, 0)
    bo = data[first] if len(data) else np.zeros(n, np.uint8)
    little = bo == 1
    b = [data[first + k].astype("int64") if len(data) else np.zeros(n, "int64") for k in range(1, 5)]  # fmt: skip
    word = np.where(
        little,
        b[0] | b[1] << 8 | b[2] << 16 | b[3] << 24,
        b[3] | b[2] << 8 | b[1] << 16 | b[0] << 24,
    )
    low = word & 0x1FFFFFFF
    flag = (word & _SRID_FLAG) != 0
    z, m = (word & _Z_FLAG) != 0, (word & _M_FLAG) != 0
    head_ok = has_head & (bo <= 1)
    iso = low >= 1000
    simple = (low >= 1) & (low <= _ISO_MAX_SIMPLE)
    slow = valid & (
        ~head_ok | (flag & (lens < 9)) | (flag & iso) | ((z | m) & ~iso & ~simple)
    )
    fast = valid & ~slow
    flagged = fast & flag
    rewrite = (
        fast & ~iso & (flag | z | m)
    )  # the type word changes (the SRID flag, or a Z / M flag as an ISO code)
    new_word = low + np.where(z & m, 3000, np.where(m, 2000, np.where(z, 1000, 0)))
    srid = np.zeros(n, "int64")
    fl = np.flatnonzero(flagged)
    if len(fl):
        sb = [data[starts[fl] + 5 + k].astype("int64") for k in range(4)]
        srid[fl] = np.where(
            little[fl],
            sb[0] | sb[1] << 8 | sb[2] << 16 | sb[3] << 24,
            sb[3] | sb[2] << 8 | sb[1] << 16 | sb[0] << 24,
        )
    slow_out = {}
    for i in np.flatnonzero(slow):
        s, wkb = split_ewkb(arr[int(i)].as_py())
        slow_out[int(i)] = wkb
        srid[i] = s
    flagged = flagged | np.isin(np.arange(n), list(slow_out)) & (srid != 0)
    # the 4 SRID bytes out of the flagged rows: a C++ kernel over the whole array, the other rows passed through
    cut = pc.if_else(
        pa.array(flagged & fast),
        pc.binary_replace_slice(arr, 5, 9, b""),
        arr,
    )
    if slow_out:  # the parsed rows: their bytes are the ones split_ewkb made
        rows = cut.to_pylist()
        for i, wkb in slow_out.items():
            rows[i] = wkb
        cut = pa.array(rows, pa.binary())
    cut = cut.cast(pa.binary()) if cut.type != pa.binary() else cut
    # the type words that change, in place (4 bytes a row), at the offsets of the result
    cbufs = cut.buffers()
    coffs = np.frombuffer(cbufs[1], dtype=np.int32)[cut.offset : cut.offset + n + 1].astype("int64")  # fmt: skip
    rw = np.flatnonzero(rewrite)
    if len(rw):
        cdata = cbufs[2]
        out = np.frombuffer(cdata, dtype=np.uint8)
        if not out.flags.writeable:
            out = out.copy()
        o = coffs[rw]
        for k in range(4):
            out[o + 1 + k] = (np.where(little[rw], new_word[rw] >> (8 * k), new_word[rw] >> (8 * (3 - k))) & 0xFF)  # fmt: skip
        cut = pa.Array.from_buffers(
            pa.binary(), n, [cbufs[0], pa.py_buffer(coffs.astype(np.int32)), pa.py_buffer(out)], cut.null_count  # fmt: skip
        )
    return srid, cut, flagged


def native_struct_ewkb(arr):
    """The EWKB of every row of a native struct array (see :func:`ewkb_array`): the ``wkb`` and ``srid`` child arrays."""
    wkb, srid = _native_children(arr)
    return ewkb_array(wkb, srid)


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
    if isinstance(x, (bytes, bytearray, memoryview)):
        return bytes(x)  # already WKB / EWKB
    if not isinstance(x, (str, BaseGeometry)) and native_value(x) is not None:
        return geometry_value_as_ewkb(x)
    geom = parse_geom(x)
    if geom is None:
        return None
    return shapely.to_wkb(geom)


def write_ewkb(
    g: BaseGeometry,
    srid: Optional[int] = None,
    *,
    include_srid: bool = True,
    output_dimension: int = 3,
) -> bytes:
    """The one writer of a kernel's geometry result: ``g`` as EWKB, with ``srid`` stamped on it first when one is given
    and positive. ``include_srid=False`` writes plain WKB (the grid cells, which carry no SRID in ``wkb`` mode: a native
    session adds the SRID the manifest's ``geometry_srid`` rule declares, see ``_native_out``). The copies of this
    helper that each module kept (``_finish``) and the bespoke ``to_wkb`` calls all come here, so what a kernel writes is
    decided in one place.
    """
    if srid:
        g = set_srid(g, srid)
    return shapely.to_wkb(
        g, include_srid=include_srid, output_dimension=output_dimension
    )


def jvm_rect(x0: float, y0: float, x1: float, y1: float) -> BaseGeometry:
    """The rectangle (x0,y0)-(x1,y1) with the JVM grid cell's ring: south-west corner first, counter-clockwise,
    closed. shapely's ``box`` starts at the south-east corner, so its WKB and WKT differ from the JVM's.
    """
    return shapely.Polygon([(x0, y0), (x1, y0), (x1, y1), (x0, y1), (x0, y0)])
