"""The output side of the native geometry mode: what a geometry-returning function registers as when the session is in
``geometry="native"`` mode.

A kernel returns EWKB (or plain WKB) in both modes; nothing about the kernels changes. At registration a function whose
manifest row carries a ``geometry_srid`` rule is adapted here, so its result is ``GEOMETRY(ANY)`` with the right SRID:

- a scalar or aggregate UDF becomes an ``arrow_udf`` whose result is the Arrow struct ``{srid: int32, wkb: binary}`` with NON-NULL
  fields and the ``wkb`` metadata ``{"geometry": "true", "srid": "-1"}`` (the one recipe every runtime accepts). The
  EWKB is split into the two child arrays by :func:`databricks.labs.gbx._geom.split_ewkb_array`, in numpy over the
  Arrow buffers: no geometry is parsed and no ``Geometry`` object is built. A struct or array result keeps its other
  fields; only the geometry fields become the struct (``geometry(any)``).
- a table function (UDTF) has no Arrow form for a geometry column (its rows are converted by PySpark one at a time, and
  that conversion takes a ``Geometry`` object only), so it yields ``Geometry.fromWKB(wkb, srid)``.
- the JVM level is wrapped in SQL (``geometry_sql``): ``st_geomfromewkb(<jvm expression>)``.

The SRID comes from the row's ``geometry_srid`` rule (``manifest.Function.geometry_srid``):

``input``      the SRID of the input (a geometry's, or a raster's), which the kernel writes into the EWKB (a raster kernel
               does it when the adapter asks, see :func:`stamping`); 0 when the input has none.
``target``     the SRID of the CRS the call asked for. The kernel writes it; a result that has none (the CRS has no
               integer code) is refused with a Fix to register with ``geometry="wkb"``.
``fixed:<n>``  always ``n`` (BNG cells 27700, quadbin cells 4326), whatever the kernel wrote.
``grid``       the ``srid`` field of the ``grid`` argument (the custom grid spec) when the kernel wrote none.
``arg:<p>``    the SRID that the argument ``p`` carries, when the kernel wrote none: the ``srid`` field of a struct (the legacy
               Mosaic geometry), an integer SRID argument, the SRID of a geometry, or of the first geometry of an array.
``format``     not a geometry: the function states its format in its name (``*_aswkb``, ``*_aswkt``) and is the same
               in both modes.
"""

from __future__ import annotations

import contextlib
import contextvars
import inspect
import struct
from dataclasses import dataclass
from typing import Optional, Tuple

# True while a native-mode adapter runs a kernel: a kernel that knows an SRID it does not write in ``wkb`` mode (a raster
# kernel writes plain WKB in the raster's CRS) writes it as EWKB. ``wkb`` mode never sets it, so those bytes stay as they were.
_STAMP = contextvars.ContextVar("gbx_native_stamp_srid", default=False)


def stamping() -> bool:
    """True when the kernel running now is called by a native-mode adapter, which asks it to stamp the SRID it knows."""
    return _STAMP.get()


@contextlib.contextmanager
def stamp():
    token = _STAMP.set(True)
    try:
        yield
    finally:
        _STAMP.reset(token)


def stamped_rows(call):
    """The rows of ``call()`` (a UDTF handler method: a generator, or a function that returns a list) with :func:`stamp`
    on while the method runs: the call itself, and each step of a generator it returns.
    """
    with stamp():
        out = call()
    return stamped_iter(out or ())


def stamped_iter(it):
    """``it`` (a UDTF's rows) produced with :func:`stamp` on for each step, and off between the steps."""
    it = iter(it)
    while True:
        with stamp():
            try:
                row = next(it)
            except StopIteration:
                return
        yield row


NO_SRID_FIX = 'Fix: register with geometry="wkb" to keep a CRS without an SRID.'
NAN_Z_FIX = 'Fix: give every vertex a Z, drop Z first with st_force2d, or register with geometry="wkb" to keep partial Z.'
RULE_KINDS = ("input", "target", "fixed", "grid", "arg", "format")

# the metadata the runtime needs on the struct's `wkb` field for GEOMETRY(ANY) (Databricks runtimes read it)
WKB_FIELD_METADATA = {"geometry": "true", "srid": "-1"}


class NativeOutputError(ValueError):
    """The result of a function cannot be returned as a native GEOMETRY."""


@dataclass(frozen=True)
class Plan:
    """How one geometry-returning function is adapted: its rule and which result fields hold geometry."""

    sql_name: str
    kind: str  # one of RULE_KINDS
    srid: int = 0  # fixed:<n>
    arg: str = ""  # grid / arg:<p>: the parameter whose `srid` field gives the SRID
    arg_pos: int = -1  # its position among the function's parameters
    fields: Tuple[
        str, ...
    ] = ()  # geometry fields of a struct / array result; () is the whole value

    @property
    def native(self) -> bool:
        return self.kind != "format"


def parse_rule(text: str) -> Tuple[str, int, str]:
    """``(kind, srid, arg)`` of a ``geometry_srid`` value; raises ``ValueError`` naming the values that exist."""
    if text in ("input", "target", "grid", "format"):
        return text, 0, "grid" if text == "grid" else ""
    head, sep, tail = text.partition(":")
    if head == "fixed" and sep and tail.isdigit() and int(tail) > 0:
        return "fixed", int(tail), ""
    if head == "arg" and sep and tail.isidentifier():
        return "arg", 0, tail
    raise ValueError(
        f"geometry_srid {text!r} is not one of input, target, fixed:<n>, grid, arg:<param>, format"
    )


def plan_for(fn) -> Optional[Plan]:
    """The adapter plan of manifest function ``fn``, or None when it returns no geometry (or states its format)."""
    rule = getattr(fn, "geometry_srid", None)
    if rule is None:
        return None
    kind, srid, arg = parse_rule(rule)
    if kind == "format":
        return None
    pos = -1
    if arg:
        names = [p.name for p in fn.params]
        pos = names.index(arg) if arg in names else -1
    return Plan(
        fn.sql_name, kind, srid, arg, pos, tuple(getattr(fn, "geometry_fields", ()))
    )


# --------------------------------------------------------------------------------------------- types


def native_types_available() -> bool:
    """True when this PySpark has the GEOMETRY type (4.2 and Databricks runtimes from DBR 17.3)."""
    from pyspark.sql import types as T

    return hasattr(T, "GeometryType")


def require_native_types() -> None:
    if not native_types_available():
        raise NativeOutputError(
            "geometry='native' returns GEOMETRY, which this PySpark does not have (it comes with PySpark 4.2 and "
            'Databricks Runtime 17.3 and later). Fix: register with geometry="wkb", or run on a runtime that has it.'
        )


def geometry_type():
    from pyspark.sql import types as T

    return T.GeometryType("ANY")


_LEAVES = {
    "binary": "BinaryType",
    "string": "StringType",
    "int": "IntegerType",
    "integer": "IntegerType",
    "bigint": "LongType",
    "long": "LongType",
    "double": "DoubleType",
    "float": "FloatType",
    "boolean": "BooleanType",
    "short": "ShortType",
    "smallint": "ShortType",
    "byte": "ByteType",
    "tinyint": "ByteType",
}


def _split_top(text: str, sep: str = ","):
    parts, depth, cur = [], 0, []
    for ch in text:
        if ch in "<(":
            depth += 1
        elif ch in ">)":
            depth -= 1
        if ch == sep and depth == 0:
            parts.append("".join(cur))
            cur = []
        else:
            cur.append(ch)
    if cur:
        parts.append("".join(cur))
    return [p.strip() for p in parts if p.strip()]


def _field_of(text: str):
    """``name: type`` / ``name:type`` / ``name type`` (a field of a struct), with an optional ``NOT NULL`` tail."""
    from pyspark.sql import types as T

    nullable = True
    low = text.lower()
    if low.endswith(" not null"):
        nullable, text = False, text[: -len(" not null")].strip()
    colon = text.find(":")
    space = text.find(" ")
    cut = colon if colon != -1 and (space == -1 or colon < space) else space
    name, typ = text[:cut].strip().strip("`"), text[cut + 1 :].strip()
    return T.StructField(name, parse_type(typ), nullable)


def parse_type(text: str):
    """A DDL type (``binary``, ``array<struct<cell:bigint,geom:binary>>``) or a DDL struct body (``cellid: string, chip:
    binary``) as a pyspark ``DataType``, with no session (``_parse_datatype_string`` needs a JVM). A type this reader
    does not know goes to pyspark's own parser."""
    from pyspark.sql import types as T

    t = text.strip()
    low = t.lower()
    if low in _LEAVES:
        return getattr(T, _LEAVES[low])()
    if low.startswith("array<") and t.endswith(">"):
        return T.ArrayType(parse_type(t[6:-1]))
    if low.startswith("struct<") and t.endswith(">"):
        return T.StructType([_field_of(p) for p in _split_top(t[7:-1])])
    if ":" in t.split("<")[0] or (
        " " in t.split("<")[0] and not low.startswith(("decimal", "map<"))
    ):
        return T.StructType([_field_of(p) for p in _split_top(t)])
    from pyspark.sql.types import _parse_datatype_string

    return _parse_datatype_string(t)


def as_datatype(x):
    """``x`` (a ``DataType`` or a DDL string) as a ``DataType``.

    A Spark Connect client keeps a return type given as a DDL string in an ``UnparsedDataType``, which is a ``DataType`` with no
    fields: its text is parsed here.
    """
    from pyspark.sql import types as T

    text = getattr(x, "data_type_string", None)
    if isinstance(text, str):
        return parse_type(text)
    return x if isinstance(x, T.DataType) else parse_type(str(x))


def native_type(dtype, fields: Tuple[str, ...]):
    """``dtype`` with its geometry fields (by name; the whole value when ``fields`` is empty) typed ``GEOMETRY(ANY)``."""
    from pyspark.sql import types as T

    if not fields:
        return geometry_type()
    if isinstance(dtype, T.StructType):
        return T.StructType(
            [
                T.StructField(
                    f.name,
                    (
                        geometry_type()
                        if f.name in fields and isinstance(f.dataType, T.BinaryType)
                        else native_type(f.dataType, fields)
                    ),
                    f.nullable,
                    f.metadata,
                )
                for f in dtype.fields
            ]
        )
    if isinstance(dtype, T.ArrayType):
        return T.ArrayType(native_type(dtype.elementType, fields), dtype.containsNull)
    return dtype


# --------------------------------------------------------------------------------------------- arrays


def _struct_type(srid_meta: str = "-1"):
    """The Arrow type of a native column: NON-NULL ``srid`` and ``wkb`` fields, the metadata on ``wkb``. ``srid_meta`` is the
    SRID the column's type declares (``"-1"`` for ``GEOMETRY(ANY)``, the layer's SRID for a ``GEOMETRY(<n>)`` column).
    """
    import pyarrow as pa

    return pa.struct(
        [
            pa.field("srid", pa.int32(), nullable=False),
            pa.field(
                "wkb",
                pa.binary(),
                nullable=False,
                metadata={**WKB_FIELD_METADATA, "srid": srid_meta},
            ),
        ]
    )


def srid_of_value(v) -> int:
    """The SRID a function argument carries (0 when none): an integer; a struct (or native value) with an ``srid``; WKB,
    EWKB or EWKT text; a geometry; or the first member of an array that has one."""
    from databricks.labs.gbx import _geom

    if v is None or isinstance(v, bool):
        return 0
    if isinstance(v, int):
        return max(int(v), 0)
    if isinstance(v, (list, tuple)) and not hasattr(v, "asDict"):
        for m in v:
            s = srid_of_value(m)
            if s:
                return s
        return 0
    if isinstance(v, str):
        head = v.lstrip()[:5].upper()
        if head == "SRID=":
            try:
                return max(int(v.lstrip()[5:].partition(";")[0]), 0)
            except ValueError:
                return 0
        return 0
    if isinstance(v, (bytes, bytearray, memoryview)):
        return int(_geom.split_ewkb(bytes(v))[0]) if len(v) >= 5 else 0
    native = _geom.native_value(v)
    if native is not None:
        return native[1]
    fields = v.asDict() if hasattr(v, "asDict") else v if isinstance(v, dict) else None
    if fields is not None:
        return max(int(fields.get("srid") or 0), 0)
    return 0


def _column_srids(col):
    """The SRID of each row of an Arrow column (0 where NULL, none or not positive): an integer column is the SRID; a
    binary column is EWKB (its header); a struct with an ``srid`` field (a grid spec, a native geometry) gives it; a list
    gives its first member that has one."""
    import numpy as np
    import pyarrow as pa
    import pyarrow.compute as pc

    if isinstance(col, pa.ChunkedArray):
        col = col.combine_chunks()
    n = len(col)
    t = col.type
    if pa.types.is_integer(t):
        return np.maximum(
            col.fill_null(0).to_numpy(zero_copy_only=False).astype("int64"), 0
        )
    if pa.types.is_binary(t) or pa.types.is_large_binary(t):
        from databricks.labs.gbx._geom import split_ewkb_array

        return split_ewkb_array(col)[0]
    if pa.types.is_struct(t) and t.get_field_index("srid") >= 0:
        s = col.field("srid")
        s = pc.if_else(
            pc.is_valid(col), s, pa.scalar(None, s.type)
        )  # a NULL struct has no SRID
        return np.maximum(
            s.fill_null(0).to_numpy(zero_copy_only=False).astype("int64"), 0
        )
    if pa.types.is_list(t) or pa.types.is_large_list(t):
        lengths = pc.list_value_length(col).fill_null(0).to_numpy(zero_copy_only=False)
        members = _column_srids(
            col.flatten()
        )  # the members of the visible, non-NULL lists, in order
        rows = np.repeat(np.arange(n), lengths)
        hit = members > 0
        out = np.zeros(n, "int64")
        out[rows[hit][::-1]] = members[hit][
            ::-1
        ]  # the last write wins: the first member that has an SRID
        return out
    return np.zeros(n, "int64")


def _arg_srids(cols, plan: Plan, n: int):
    """The per-row SRID of the argument a ``grid`` / ``arg:<p>`` rule reads (0 where NULL or not positive)."""
    import numpy as np

    if plan.arg_pos < 0 or plan.arg_pos >= len(cols):
        return np.zeros(n, "int64")
    return _column_srids(cols[plan.arg_pos])


def no_srid_text(sql_name: str) -> str:
    """The refusal text for a result whose CRS has no integer SRID. The JVM level raises the same words
    (``NativeOutputException.noSrid``), so a native session says the same at either level.
    """
    return (
        f"{sql_name}: the result has a CRS with no integer SRID, which a native GEOMETRY cannot carry. "
        + NO_SRID_FIX
    )


def refusal(plan: Plan) -> NativeOutputError:
    return NativeOutputError(no_srid_text(plan.sql_name))


def raster_stamp_srid(crs, sql_name: str) -> Optional[int]:
    """The SRID a native-mode raster kernel stamps on a geometry in the raster's CRS: its integer authority code. None for a raster
    with no CRS at all (the geometry keeps SRID 0). A CRS with no integer code is refused with a Fix to register with
    ``geometry="wkb"``: a native GEOMETRY cannot carry it, and GeoBrix does not drop a CRS to make a call pass.
    """
    if crs is None or not crs:
        return None
    from databricks.labs.gbx.core.crs import authority_srid_of

    srid = authority_srid_of(crs)
    if srid is None:
        raise NativeOutputError(no_srid_text(sql_name))
    return srid


def nan_z_refusal(plan: Plan) -> NativeOutputError:
    return NativeOutputError(
        f"{plan.sql_name}: a vertex has no Z (its Z is NaN), and a native GEOMETRY cannot hold NaN. "
        + NAN_Z_FIX
    )


def _z_type_words(wkb):
    """Indexes of the rows of a binary array of WKB (no SRID in it) whose type word says Z or ZM: ISO 1000-1999 or 3000-3999
    (``split_ewkb_array`` writes ISO codes). Five bytes a row, read with numpy; 2D rows cost nothing more.
    """
    import numpy as np

    n = len(wkb)
    bufs = wkb.buffers()
    if n == 0 or bufs[2] is None:
        return np.zeros(0, "int64")
    offs = np.frombuffer(bufs[1], dtype=np.int32)[
        wkb.offset : wkb.offset + n + 1
    ].astype("int64")
    data = np.frombuffer(bufs[2], dtype=np.uint8)
    if (
        len(data) < 5
    ):  # no row has a type word; the padding lets the reads below stay in range
        data = np.concatenate([data, np.zeros(5, np.uint8)])
    starts, lens = offs[:-1], offs[1:] - offs[:-1]
    ok = (lens >= 5) & (data[np.where(lens >= 5, starts, 0)] <= 1)
    first = np.where(ok, starts, 0)
    little = data[first] == 1
    b = [data[first + k].astype("int64") for k in range(1, 5)]
    word = np.where(
        little,
        b[0] | b[1] << 8 | b[2] << 16 | b[3] << 24,
        b[3] | b[2] << 8 | b[1] << 16 | b[0] << 24,
    )
    kind = (word & 0x1FFFFFFF) // 1000
    return np.flatnonzero(ok & ((kind == 1) | (kind == 3)))


def has_nan_z(wkb) -> bool:
    """True when a row of a binary array of WKB has a NaN Z (a vertex with no Z in a geometry that has one). Only the rows whose
    type word says Z are parsed (GEOS, in C, in one call) and their Z ordinates tested; a row of another dimension costs five
    bytes of numpy, an unreadable Z row is left to the engine."""
    import numpy as np
    import pyarrow as pa
    import shapely

    z_rows = _z_type_words(wkb)
    if not len(z_rows):
        return False
    blobs = wkb.take(pa.array(z_rows)).to_pylist()
    try:
        geoms = shapely.from_wkb(np.array(blobs, dtype=object))
    except (
        Exception
    ):  # noqa: BLE001 - one unreadable row: look at each, skip what does not parse
        geoms = [_safe_from_wkb(b) for b in blobs]
        geoms = np.array([g for g in geoms if g is not None], dtype=object)
    if not len(geoms):
        return False
    coords = shapely.get_coordinates(geoms, include_z=True)
    return bool(len(coords)) and bool(np.isnan(coords[:, 2]).any())


def _safe_from_wkb(blob):
    import shapely

    try:
        return shapely.from_wkb(blob)
    except Exception:  # noqa: BLE001
        return None


class _NotSimple(Exception):
    """A WKB the offset reader does not walk (a collection, a short or odd buffer): the shapely route takes it."""


_HEAD = {
    True: struct.Struct("<BI"),
    False: struct.Struct(">BI"),
}  # byte-order byte, type word
_U32 = {True: struct.Struct("<I"), False: struct.Struct(">I")}
_XYZ = {True: struct.Struct("<ddd"), False: struct.Struct(">ddd")}
_F8 = {True: "<f8", False: ">f8"}


def _walk_nan_z(wkb: bytes, off: int):
    """``(found, end)`` for the geometry whose header is at ``off``: whether it holds a vertex with a NaN Z, and where it ends.
    Walks Point, LineString, Polygon and their Multi* by their counts; stops at the first NaN. A Point with NaN x and y is
    an empty point and has no vertex."""
    import numpy as np

    little = wkb[off] == 1
    low = _HEAD[little].unpack_from(wkb, off)[1] & 0x1FFFFFFF
    base, kind = low % 1000, low // 1000
    dim = 3 if kind in (1, 2) else 4 if kind == 3 else 2
    z_at = 2 if kind in (1, 3) else -1  # the Z ordinate of a vertex, when it has one
    off += 5
    if base == 1:
        if z_at < 0:
            return False, off + 8 * dim
        x, y, z = _XYZ[little].unpack_from(wkb, off)
        return (z != z and not (x != x and y != y)), off + 8 * dim
    if base == 2 or base == 3:
        u32 = _U32[little].unpack_from
        rings = 1
        if base == 3:
            rings = u32(wkb, off)[0]
            off += 4
        for _ in range(rings):
            n = u32(wkb, off)[0]
            off += 4
            if z_at >= 0 and n:
                vals = np.frombuffer(wkb, dtype=_F8[little], count=n * dim, offset=off)
                if np.isnan(vals[z_at::dim]).any():
                    return True, off
            off += 8 * dim * n
        return False, off
    if base in (4, 5, 6):
        n = _U32[little].unpack_from(wkb, off)[0]
        off += 4
        for _ in range(n):
            found, off = _walk_nan_z(wkb, off)
            if found:
                return True, off
        return False, off
    raise _NotSimple()


def wkb_has_nan_z(wkb: bytes) -> bool:
    """:func:`has_nan_z` for ONE geometry (a table function's row): the type word is read first, so a 2D geometry returns
    at once; a Z Point, LineString, Polygon or Multi* of them is walked by its counts and only its Z ordinates are read
    (no parse); anything else, or a buffer the walk does not fit, goes to shapely."""
    if len(wkb) < 5 or wkb[0] > 1:
        return False
    if (_HEAD[wkb[0] == 1].unpack_from(wkb)[1] & 0x1FFFFFFF) // 1000 not in (1, 3):
        return False
    try:
        return _walk_nan_z(wkb, 0)[0]
    except (_NotSimple, ValueError, IndexError, struct.error):
        import numpy as np
        import shapely

        g = _safe_from_wkb(wkb)
        if g is None:
            return False
        coords = shapely.get_coordinates(g, include_z=True)
        return bool(len(coords)) and bool(np.isnan(coords[:, 2]).any())


def geometry_struct(arr, plan: Plan, cols=(), srid_meta: str = "-1"):
    """The native column (Arrow ``struct<srid, wkb>``) of a binary array of EWKB / WKB: the SRID goes to the ``srid``
    child by the rule of ``plan``, the geometry (no SRID in its header) to ``wkb``. A NULL row is a NULL struct.
    ``srid_meta`` goes into the ``wkb`` field's metadata (see :func:`_struct_type`).
    """
    import numpy as np
    import pyarrow as pa
    import pyarrow.compute as pc

    from databricks.labs.gbx._geom import split_ewkb_array

    if isinstance(arr, pa.ChunkedArray):
        arr = arr.combine_chunks()
    n = len(arr)
    srid, wkb, flagged = split_ewkb_array(arr)
    valid = pc.is_valid(wkb).to_numpy(zero_copy_only=False) if n else np.zeros(0, bool)
    if has_nan_z(wkb):
        raise nan_z_refusal(plan)
    if plan.kind == "fixed":
        srid = np.where(valid, plan.srid, 0)
    elif plan.kind == "target":
        if bool((valid & ~flagged).any()):
            raise refusal(plan)
    elif plan.kind in ("grid", "arg"):
        srid = np.where(flagged, srid, _arg_srids(cols, plan, n))
    # the child arrays have no NULLs (the fields are NOT NULL): a NULL row is empty bytes under a NULL struct
    offs = np.frombuffer(wkb.buffers()[1], dtype=np.int32)[
        wkb.offset : wkb.offset + n + 1
    ]
    data = wkb.buffers()[2]
    solid = pa.Array.from_buffers(
        pa.binary(), n, [None, pa.py_buffer(offs.copy()), data]
    )
    st = _struct_type(srid_meta)
    return pa.StructArray.from_arrays(
        [pa.array(srid.astype("int32")), solid],
        fields=[st.field(0), st.field(1)],
        mask=pa.array(~valid),
    )


def reader_arrow_type(srid: int):
    """The Arrow type of the geometry column of a reader whose layer is ``GEOMETRY(<srid>)``: the native struct, with the
    SRID of the type in the metadata of ``wkb`` (a Python data source must return exactly this shape for a native column).
    """
    return _struct_type(str(srid))


def reader_column(wkb, srid: int):
    """The column of a ``GEOMETRY(<srid>)`` reader from a binary array of WKB (OGC or ISO, the form GDAL gives): every row
    carries ``srid``, a NULL row is a NULL struct. The batch work of :func:`geometry_struct`: no geometry is parsed and no
    ``Geometry`` object is built. A vertex with no Z (NaN) is refused, as in a function result, with the reader's Fix.
    """
    try:
        return geometry_struct(
            wkb, Plan("a native read", "fixed", srid), srid_meta=str(srid)
        )
    except NativeOutputError as e:
        raise NativeOutputError(
            str(e).split(" Fix:")[0]
            + ' Fix: read with .option("geometry", "wkb") to keep partial Z.'
        ) from None


def adapt_array(arr, dtype, plan: Plan, cols=()):
    """``arr`` (the Arrow array a function returns, of the pyspark type ``dtype``) with its geometry fields native."""
    import numpy as np
    import pyarrow as pa
    import pyarrow.compute as pc
    from pyspark.sql import types as T

    if not plan.fields:
        return geometry_struct(arr, plan, cols)
    if isinstance(arr, pa.ChunkedArray):
        arr = arr.combine_chunks()
    if isinstance(dtype, T.StructType):
        kids, fields = [], []
        for i, f in enumerate(dtype.fields):
            child = arr.field(i)
            if (
                arr.null_count
            ):  # a NULL struct's children hold arbitrary values (b"" for a binary): they are NULL here
                child = pc.if_else(pc.is_valid(arr), child, pa.scalar(None, child.type))
            if f.name in plan.fields and isinstance(f.dataType, T.BinaryType):
                child = geometry_struct(child, plan, cols)
                field = pa.field(f.name, child.type, nullable=True)
            else:
                child = adapt_array(child, f.dataType, plan, cols)
                field = pa.field(f.name, child.type, nullable=True)
            kids.append(child)
            fields.append(field)
        return pa.StructArray.from_arrays(
            kids, fields=fields, mask=pc.is_null(arr) if arr.null_count else None
        )
    if isinstance(dtype, T.ArrayType):
        lengths = pc.list_value_length(arr).fill_null(0).to_numpy(zero_copy_only=False)
        offsets = np.concatenate(([0], np.cumsum(lengths))).astype("int32")
        values = adapt_array(arr.flatten(), dtype.elementType, plan, cols)
        return pa.ListArray.from_arrays(
            pa.array(offsets),
            values,
            mask=pc.is_null(arr) if arr.null_count else None,
        )
    return arr


# --------------------------------------------------------------------------------------------- Geometry objects


# RUST-REVISIT: a table function builds one `Geometry` per output row here (gbx_rst_polygonize: native 1.31x-1.36x the wkb time, Performance page, native boundary).
# A table function has no Arrow form for a geometry column yet: batch first where one appears, then measure again; see the
# rust-revisit register, section 7 ("generator row path").
def geometry_object(ewkb, plan: Plan, arg_srid: int = 0):
    """``Geometry.fromWKB(wkb, srid)`` of one EWKB under the rule of ``plan`` (None for None): the row form, for a table
    function, which has no Arrow form for a geometry column."""
    if ewkb is None:
        return None
    from pyspark.sql.types import Geometry

    from databricks.labs.gbx._geom import split_ewkb

    srid, wkb = split_ewkb(ewkb)
    if wkb_has_nan_z(bytes(wkb)):
        raise nan_z_refusal(plan)
    flagged = srid != 0
    if plan.kind == "fixed":
        srid = plan.srid
    elif plan.kind == "target" and not flagged:
        raise refusal(plan)
    elif plan.kind in ("grid", "arg") and not flagged:
        srid = arg_srid
    return Geometry.fromWKB(bytes(wkb), int(srid))


def _row_value(value, dtype, plan: Plan, arg_srid: int = 0):
    """A row result (bytes, a dict or Row of fields, a list) with its geometry fields as ``Geometry`` objects."""
    from pyspark.sql import types as T

    if value is None:
        return None
    if not plan.fields:
        return geometry_object(value, plan, arg_srid)
    if isinstance(dtype, T.StructType):
        d = value.asDict() if hasattr(value, "asDict") else dict(value)
        return {
            f.name: (
                geometry_object(d.get(f.name), plan, arg_srid)
                if f.name in plan.fields and isinstance(f.dataType, T.BinaryType)
                else _row_value(d.get(f.name), f.dataType, plan, arg_srid)
            )
            for f in dtype.fields
        }
    if isinstance(dtype, T.ArrayType):
        return [_row_value(v, dtype.elementType, plan, arg_srid) for v in value]
    return value


# --------------------------------------------------------------------------------------------- UDF / UDTF adapters


def _eval_types():
    from pyspark.util import PythonEvalType as P

    return {
        k: getattr(P, k, None)
        for k in (
            "SQL_BATCHED_UDF",
            "SQL_ARROW_BATCHED_UDF",
            "SQL_SCALAR_PANDAS_UDF",
            "SQL_GROUPED_AGG_PANDAS_UDF",
            "SQL_SCALAR_ARROW_UDF",
            "SQL_GROUPED_AGG_ARROW_UDF",
            "SQL_TABLE_UDF",
            "SQL_ARROW_TABLE_UDF",
        )
    }


def _pandas_arg(col):
    """One Arrow argument as a pandas scalar UDF receives it: a struct as a DataFrame of its fields, a native geometry
    as a Series of ``NativeGeom``, anything else ``to_pandas()``."""
    import pandas as pd
    import pyarrow as pa

    from databricks.labs import gbx as _g  # noqa: F401
    from databricks.labs.gbx import _geom

    if isinstance(col, pa.ChunkedArray):
        col = col.combine_chunks()
    if _geom.is_native_struct_type(col.type):
        return pd.Series(_geom.native_struct_values(col), dtype=object)
    if pa.types.is_struct(col.type):
        return pd.DataFrame(
            {
                col.type.field(i).name: col.field(i).to_pandas()
                for i in range(col.type.num_fields)
            }
        )
    return col.to_pandas()


def _pandas_result(out, dtype):
    """The Arrow array of a pandas UDF's result (a Series) in the pyspark type ``dtype``."""
    from databricks.labs.gbx._transport import _output_converter

    return _output_converter(dtype)(list(out))


def _call_arrow_udf(batch, new_type, agg: bool):
    import warnings

    from pyspark.sql.functions import arrow_udf

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        if agg:
            from pyspark.sql.pandas.functions import ArrowUDFType

            return arrow_udf(batch, new_type, ArrowUDFType.GROUPED_AGG)
        return arrow_udf(batch, new_type)


def adapt_udf(f, plan: Plan, return_type=None):
    """The native-mode UDF of ``f`` (a pyspark UDF object, or a plain function with its ``return_type``): an ``arrow_udf``
    that returns the native struct. The body is the one the function had: a row function runs once per row on the
    exact values (``_transport._arrow_batch``), a pandas UDF on pandas arguments, an Arrow UDF on the Arrow arguments;
    only its result is adapted (:func:`adapt_array`). Raises ``NativeOutputError`` where the runtime cannot do it.
    """
    require_native_types()
    from databricks.labs.gbx import _transport

    if not _transport.has_arrow_udf():
        raise NativeOutputError(
            f"{plan.sql_name}: geometry='native' returns its geometry from an Arrow UDF, which this PySpark lacks. "
            'Fix: register with geometry="wkb", or run on PySpark 4.2 or later or a Databricks runtime.'
        )
    ev = _eval_types()
    func = getattr(f, "func", f)
    kind = getattr(f, "evalType", ev["SQL_BATCHED_UDF"])
    dtype = as_datatype(
        getattr(f, "returnType", None) if return_type is None else return_type
    )
    new_type = native_type(dtype, plan.fields)
    deterministic = getattr(f, "deterministic", True)
    agg = kind in (ev["SQL_GROUPED_AGG_PANDAS_UDF"], ev["SQL_GROUPED_AGG_ARROW_UDF"])

    if kind in (ev["SQL_BATCHED_UDF"], ev["SQL_ARROW_BATCHED_UDF"]):
        inner = _transport._arrow_batch(func, dtype)

        def batch(*cols):
            with stamp():
                out = inner(*cols)
            return adapt_array(out, dtype, plan, cols)

    elif kind == ev["SQL_SCALAR_ARROW_UDF"]:

        def batch(*cols):
            with stamp():
                out = func(*cols)
            return adapt_array(out, dtype, plan, cols)

    elif kind == ev["SQL_SCALAR_PANDAS_UDF"]:

        def batch(*cols):
            with stamp():
                out = func(*[_pandas_arg(c) for c in cols])
            return adapt_array(_pandas_result(out, dtype), dtype, plan, cols)

    elif agg:

        def batch(*cols):
            with stamp():
                value = func(*[_pandas_arg(c) for c in cols])
            one = adapt_array(_pandas_result([value], dtype), dtype, plan, cols)
            # an Arrow aggregate returns a pyarrow Scalar: its type is kept (a dict would be inferred as nullable int64 fields, which
            # DBR 17.3 cannot cast to the declared non-null struct)
            return one[0]

    else:
        raise NativeOutputError(
            f"{plan.sql_name}: no native-mode form for a UDF of eval type {kind}. "
            'Fix: register with geometry="wkb".'
        )
    for attr in ("__module__", "__name__", "__qualname__", "__doc__"):
        try:
            setattr(batch, attr, getattr(func, attr))
        except (AttributeError, TypeError):
            pass
    out = _call_arrow_udf(batch, new_type, agg)
    return out if deterministic else out.asNondeterministic()


def _udtf_row_type(f, plan: Plan):
    """``(the table function's new row type, its names, the positions of its geometry columns)``."""
    from pyspark.sql import types as T

    raw = getattr(f, "_returnType", None)
    row_type = as_datatype(raw if raw is not None else f.returnType)
    names = [fl.name for fl in row_type.fields]
    gi = {names.index(n) for n in plan.fields if n in names} if plan.fields else {0}
    fields = [
        T.StructField(
            fl.name,
            geometry_type() if i in gi else fl.dataType,
            fl.nullable,
            fl.metadata,
        )
        for i, fl in enumerate(row_type.fields)
    ]
    return T.StructType(fields), names, gi


def _udtf_arg_srid(plan: Plan, params, args, kwargs) -> int:
    """The SRID of the argument a ``grid`` / ``arg:<p>`` rule reads, in this call of a handler's ``eval``."""
    if plan.kind not in ("grid", "arg") or not plan.arg:
        return 0
    # the manifest's parameter position: the handler may name its parameters otherwise (``points`` for ``points_array``)
    if 0 <= plan.arg_pos < len(args):
        return srid_of_value(args[plan.arg_pos])
    if 0 <= plan.arg_pos < len(params) and params[plan.arg_pos] in kwargs:
        return srid_of_value(kwargs[params[plan.arg_pos]])
    return 0


def _udtf_converter(plan: Plan, names, gi):
    """``row, srid -> row`` with the geometry columns as ``Geometry`` objects."""

    def convert(row, srid):
        if row is None:
            return None
        if isinstance(row, dict):
            return {
                k: (geometry_object(v, plan, srid) if names.index(k) in gi else v)
                for k, v in row.items()
            }
        return tuple(
            geometry_object(v, plan, srid) if i in gi else v for i, v in enumerate(row)
        )

    return convert


def _udtf_methods(cls, plan: Plan, names, gi) -> dict:
    """The ``eval`` (and ``terminate``, when the handler has one) of the native-mode handler: each calls the original
    inside :func:`stamp` and yields its rows with the geometry columns converted."""
    convert = _udtf_converter(plan, names, gi)
    original = getattr(cls, "eval", None)
    try:
        params = list(inspect.signature(original).parameters)[1:]
    except (TypeError, ValueError):
        params = []

    def eval_(self, *args, **kwargs):
        srid = _udtf_arg_srid(plan, params, args, kwargs)
        for row in stamped_rows(lambda: cls.eval(self, *args, **kwargs)):
            yield convert(row, srid)

    sig = getattr(original, "__signature__", None)
    if sig is not None:
        eval_.__signature__ = sig
    elif params or original is not None:
        try:
            eval_.__signature__ = inspect.signature(original)
        except (TypeError, ValueError):
            pass
    methods = {"__module__": cls.__module__, "eval": eval_}
    if hasattr(cls, "terminate"):
        # the rows a handler yields at the end of a partition are geometry rows too; an argument's SRID is not known there
        if plan.kind in ("grid", "arg"):
            raise NativeOutputError(
                f"{plan.sql_name}: a table function that yields rows from terminate() takes its SRID from an argument "
                'the end of a partition no longer has. Fix: register with geometry="wkb".'
            )

        def terminate_(self):
            for row in stamped_rows(lambda: cls.terminate(self)):
                yield convert(row, 0)

        methods["terminate"] = terminate_
    return methods


def adapt_udtf(f, plan: Plan):
    """The native-mode table function of the UDTF ``f``: the same handler class, its geometry columns yielded as
    ``Geometry`` objects (a UDTF row crosses to Arrow one value at a time, and PySpark takes a ``Geometry`` there).
    """
    require_native_types()
    from pyspark.sql.functions import udtf

    new_type, names, gi = _udtf_row_type(f, plan)
    cls = f.func
    handler = type(cls.__name__, (cls,), _udtf_methods(cls, plan, names, gi))
    use_arrow = getattr(f, "evalType", None) == _eval_types()["SQL_ARROW_TABLE_UDF"]
    return udtf(handler, returnType=new_type, useArrow=use_arrow)


# --------------------------------------------------------------------------------------------- the registrar


class _AdaptingUdf:
    def __init__(self, target, plan: Plan):
        self._target, self._plan = target, plan

    def register(self, name, f, *args, **kwargs):
        rt = args[0] if args else kwargs.pop("returnType", None)
        adapted = adapt_udf(f, self._plan, rt)
        return self._target.register(name, adapted)

    def __getattr__(self, name):
        return getattr(self._target, name)


class _AdaptingUdtf:
    def __init__(self, target, plan: Plan):
        self._target, self._plan = target, plan

    def register(self, name, f, *args, **kwargs):
        return self._target.register(name, adapt_udtf(f, self._plan), *args, **kwargs)

    def __getattr__(self, name):
        return getattr(self._target, name)


class _AdaptingSession:
    """A registrar's session whose UDF and UDTF registrations are adapted to ``plan`` (a native-mode geometry result)."""

    def __init__(self, reg, plan: Plan):
        self._reg, self._plan = reg, plan

    @property
    def udf(self):
        return _AdaptingUdf(self._reg.udf, self._plan)

    @property
    def udtf(self):
        return _AdaptingUdtf(self._reg.udtf, self._plan)

    def __getattr__(self, name):
        return getattr(self._reg, name)


def native_plan(spark, fn) -> Optional[Plan]:
    """The plan of ``fn`` when this session is in native mode and the function returns a geometry, else None."""
    from databricks.labs.gbx import _api

    if _api.geometry_mode(spark) != "native":
        return None
    return plan_for(fn)


def registrar(spark, reg, fn):
    """``reg`` (a ``_gdal_policy.carrying_session``) as a registrar of ``fn``: in native mode, a geometry-returning
    function's UDF and UDTF go through :func:`adapt_udf` / :func:`adapt_udtf` first; otherwise ``reg`` itself.
    """
    plan = native_plan(spark, fn)
    return reg if plan is None else _AdaptingSession(reg, plan)


# --------------------------------------------------------------------------------------------- SQL (the JVM level)


def sql_return_type(fn, spark=None) -> str:
    """The SQL type text a wrapper of ``fn`` declares as its return type: the manifest's session type, and in native
    mode (``spark`` in that mode, or ``spark=True``) the geometry as ``GEOMETRY(ANY)``.
    """
    from databricks.labs.gbx.manifest import sql_type

    plan = None
    if spark is True:
        plan = plan_for(fn)
    elif spark is not None:
        plan = native_plan(spark, fn)
    if plan is None:
        return sql_type(fn.returns_session)
    return _native_sql_type(sql_type(fn.returns_session), plan)


def _native_sql_type(text: str, plan: Plan) -> str:
    if not plan.fields:
        return "GEOMETRY(ANY)"
    out = text
    for name in plan.fields:
        out = out.replace(f"{name}:binary", f"{name}:geometry(any)")
    return out


def srid_arg_sql(fn, plan: Plan) -> Optional[str]:
    """The SQL text of the SRID of a `grid` / `arg:<p>` result, ``<p>.srid``, when the argument is a struct with an `srid` field (a
    custom grid, a legacy Mosaic geometry); None for any other rule or argument (it needs the Python level).
    """
    if plan.kind not in ("grid", "arg") or plan.arg_pos < 0:
        return None
    session = fn.params[plan.arg_pos].session[0].lower().replace(" ", "")
    if not (session.startswith("struct<") and "srid:" in session):
        return None
    return f"{plan.arg}.srid"


def geometry_sql(
    expr: str, plan: Plan, returns: str, srid_sql: Optional[str] = None
) -> str:
    """SQL text that turns ``expr`` (a JVM function's EWKB result, of SQL type ``returns``) into its native form: the
    geometry (or each geometry field of a struct, or of the structs of an array) as ``st_geomfromewkb(...)``, with the
    SRID of a ``fixed`` rule set on it. ``srid_sql`` (:func:`srid_arg_sql`) is the SRID of a `grid` / `arg:<p>` rule, which the
    JVM writes into no bytes: it is set when positive, and a result with none keeps SRID 0, as the Python level writes it.
    """

    def wrap(e: str) -> str:
        g = f"st_geomfromewkb({e})"
        if plan.kind == "fixed":
            return f"st_setsrid({g}, {plan.srid})"
        if srid_sql is not None:
            return f"IF(COALESCE({srid_sql}, 0) > 0, st_setsrid({g}, {srid_sql}), {g})"
        return g

    if not plan.fields:
        return wrap(expr)
    low = returns.lower()

    def struct_of(var: str) -> str:
        body = _split_top(returns[returns.index("struct<") + 7 : returns.rindex(">")])
        parts = []
        for part in body:
            name = part.split(":", 1)[0].strip()
            ref = f"{var}.{name}"
            parts.append(f"'{name}', {wrap(ref) if name in plan.fields else ref}")
        return f"named_struct({', '.join(parts)})"

    if low.startswith("array<struct<"):
        return (
            f"transform({expr}, gbx_e -> IF(gbx_e IS NULL, NULL, {struct_of('gbx_e')}))"
        )
    return f"transform(array({expr}), gbx_r -> IF(gbx_r IS NULL, NULL, {struct_of('gbx_r')}))[0]"
