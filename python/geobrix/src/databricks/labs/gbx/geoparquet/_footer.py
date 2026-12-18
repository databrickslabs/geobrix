"""A pure-Python Thrift compact codec for the Parquet footer (``FileMetaData``): decode, edit, encode.

Promoted from the geo-formats probe (``thrift_compact.py``), which round-tripped every probe fixture byte for byte. It
needs no pyarrow, so it reads the GEOMETRY / GEOGRAPHY logical types on any runtime (pyarrow < 21 does not know them).
Field ids follow apache/parquet-format ``parquet.thrift`` 2.11+: LogicalType 17 GEOMETRY, 18 GEOGRAPHY;
ColumnMetaData 17 geospatial_statistics. A decode never trusts its input: any malformed footer raises FooterError.
"""

import struct as _struct
from typing import Dict, Optional, Tuple

MAGIC = b"PAR1"
MAGIC_ENCRYPTED = b"PARE"
LOGICAL_GEOMETRY = 17
LOGICAL_GEOGRAPHY = 18
PHYS = {
    0: "BOOLEAN",
    1: "INT32",
    2: "INT64",
    3: "INT96",
    4: "FLOAT",
    5: "DOUBLE",
    6: "BYTE_ARRAY",
    7: "FIXED_LEN_BYTE_ARRAY",
}
CODEC = {
    0: "UNCOMPRESSED",
    1: "SNAPPY",
    2: "GZIP",
    3: "LZO",
    4: "BROTLI",
    5: "LZ4",
    6: "ZSTD",
    7: "LZ4_RAW",
}
EDGE_ALG = {0: "SPHERICAL", 1: "VINCENTY", 2: "THOMAS", 3: "ANDOYER", 4: "KARNEY"}
GEO_TYPE = {
    1: "Point",
    2: "LineString",
    3: "Polygon",
    4: "MultiPoint",
    5: "MultiLineString",
    6: "MultiPolygon",
    7: "GeometryCollection",
}


class FooterError(ValueError):
    """A file whose footer GeoBrix cannot read; the message names the file and the reason."""


class TStruct:
    __slots__ = ("fields",)

    def __init__(self, fields):
        self.fields = fields  # list of [fid, ttype, value]; bool fields use ttype 1

    def get(self, fid, default=None):
        for f in self.fields:
            if f[0] == fid:
                return f[2]
        return default

    def set(self, fid, ttype, value):
        for f in self.fields:
            if f[0] == fid:
                f[1], f[2] = ttype, value
                return
        self.fields.append([fid, ttype, value])
        self.fields.sort(key=lambda x: x[0])

    def drop(self, fid):
        self.fields = [f for f in self.fields if f[0] != fid]


class TList:
    __slots__ = ("etype", "items")

    def __init__(self, etype, items):
        self.etype, self.items = etype, items


class TMap:
    __slots__ = ("ktype", "vtype", "items")

    def __init__(self, ktype, vtype, items):
        self.ktype, self.vtype, self.items = ktype, vtype, items


def _varint(b, i):
    r = s = 0
    while True:
        x = b[i]
        i += 1
        r |= (x & 0x7F) << s
        if not x & 0x80:
            return r, i
        s += 7
        # A 64-bit varint has at most 10 bytes; a longer run is no footer, and would grow r without bound.
        if s > 63:
            raise ValueError("a varint longer than 10 bytes")


def _zz(n):
    return (n >> 1) ^ -(n & 1)


def _read_val(b, i, t):
    # Exact round trip for the FileMetaData shapes (no bool lists, in-range integers). A bool list element is read as
    # b == 1 and written as 1 or 2, so a 0 byte for false (some Thrift writers) re-encodes as 2; the decoded value is right.
    if t in (1, 2):  # bool as a container element: one byte, 1 = true
        return b[i] == 1, i + 1
    if t == 3:
        return _struct.unpack_from("<b", b, i)[0], i + 1
    if t in (4, 5, 6):
        v, i = _varint(b, i)
        return _zz(v), i
    if t == 7:
        return _struct.unpack_from("<d", b, i)[0], i + 8
    if t == 8:
        n, i = _varint(b, i)
        if i + n > len(b):
            raise IndexError("binary runs past the footer")
        return bytes(b[i : i + n]), i + n
    if t in (9, 10):
        h = b[i]
        i += 1
        n, et = h >> 4, h & 0xF
        if n == 15:
            n, i = _varint(b, i)
        items = []
        for _ in range(n):
            v, i = _read_val(b, i, et)
            items.append(v)
        return TList(et, items), i
    if t == 11:
        n, i = _varint(b, i)
        if n == 0:
            return TMap(0, 0, []), i
        h = b[i]
        i += 1
        kt, vt = h >> 4, h & 0xF
        items = []
        for _ in range(n):
            k, i = _read_val(b, i, kt)
            v, i = _read_val(b, i, vt)
            items.append((k, v))
        return TMap(kt, vt, items), i
    if t == 12:
        return _read_struct(b, i)
    raise ValueError("unknown compact type %r at %d" % (t, i))


def _read_struct(b, i):
    fields, last = [], 0
    while True:
        h = b[i]
        i += 1
        if h == 0:
            return TStruct(fields), i
        d, t = h >> 4, h & 0xF
        if d == 0:
            fid, i = _varint(b, i)
            fid = _zz(fid)
        else:
            fid = last + d
        last = fid
        if t in (1, 2):
            fields.append([fid, 1, t == 1])
        else:
            v, i = _read_val(b, i, t)
            fields.append([fid, t, v])


def _w_varint(out, n):
    while True:
        if n & ~0x7F:
            out.append((n & 0x7F) | 0x80)
            n >>= 7
        else:
            out.append(n)
            return


def _w_zz(out, n, bits=64):
    _w_varint(out, ((n << 1) ^ (n >> (bits - 1))) & ((1 << bits) - 1))


def _write_val(out, t, v):
    if t in (1, 2):
        out.append(1 if v else 2)
    elif t == 3:
        out += _struct.pack("<b", v)
    elif t in (4, 5, 6):
        _w_zz(out, v, {4: 16, 5: 32, 6: 64}[t])
    elif t == 7:
        out += _struct.pack("<d", v)
    elif t == 8:
        if isinstance(v, str):
            v = v.encode("utf-8")
        _w_varint(out, len(v))
        out += v
    elif t in (9, 10):
        n = len(v.items)
        if n < 15:
            out.append((n << 4) | v.etype)
        else:
            out.append(0xF0 | v.etype)
            _w_varint(out, n)
        for x in v.items:
            _write_val(out, v.etype, x)
    elif t == 11:
        _w_varint(out, len(v.items))
        if v.items:
            out.append((v.ktype << 4) | v.vtype)
            for k, x in v.items:
                _write_val(out, v.ktype, k)
                _write_val(out, v.vtype, x)
    elif t == 12:
        _write_struct(out, v)
    else:
        raise ValueError("unknown type %r" % t)


def _write_struct(out, s):
    last = 0
    for fid, t, v in s.fields:
        wt = (1 if v else 2) if t == 1 else t
        d = fid - last
        if 0 < d <= 15:
            out.append((d << 4) | wt)
        else:
            out.append(wt)
            _w_zz(out, fid, 16)
        last = fid
        if t != 1:
            _write_val(out, t, v)
    out.append(0)


def footer_length(tail8: bytes, label: str = "file") -> int:
    """The footer length the last 8 bytes of a Parquet file give. Raises FooterError for another magic."""
    if len(tail8) != 8:
        raise FooterError(
            f"{label}: not a Parquet footer (the file is shorter than 8 bytes)"
        )
    if tail8[4:] == MAGIC_ENCRYPTED:
        raise FooterError(
            f"{label}: not a Parquet footer GeoBrix reads (an encrypted footer, magic PARE)"
        )
    if tail8[4:] != MAGIC:
        raise FooterError(
            f"{label}: not a Parquet footer (the file does not end with the magic PAR1)"
        )
    return _struct.unpack("<I", tail8[:4])[0]


def decode_footer(data: bytes, label: str = "file") -> TStruct:
    """The FileMetaData struct of the footer bytes ``data``. Raises FooterError when they do not decode."""
    try:
        fmd, end = _read_struct(data, 0)
    except (IndexError, ValueError, RecursionError, _struct.error) as e:
        raise FooterError(
            f"{label}: not a Parquet footer ({type(e).__name__}: {e})"
        ) from None
    if end != len(data) or not isinstance(fmd.get(2), TList):
        raise FooterError(
            f"{label}: not a Parquet footer (the bytes are no FileMetaData)"
        )
    return fmd


def encode_footer(fmd: TStruct) -> bytes:
    out = bytearray()
    _write_struct(out, fmd)
    return bytes(out)


def split_file(data: bytes) -> Tuple[bytes, TStruct]:
    """(body, FileMetaData) of a whole Parquet file held in memory (tests and fixture generation)."""
    if data[:4] != MAGIC:
        raise FooterError("not a Parquet file (it does not start with the magic PAR1)")
    n = footer_length(data[-8:])
    return data[: -8 - n], decode_footer(data[-8 - n : -8])


def join_file(body: bytes, fmd: TStruct) -> bytes:
    footer = encode_footer(fmd)
    return bytes(body) + footer + _struct.pack("<I", len(footer)) + MAGIC


def _text(v) -> Optional[str]:
    if v is None:
        return None
    return v.decode("utf-8", errors="replace") if isinstance(v, bytes) else str(v)


def key_values(fmd: TStruct) -> Dict[str, Optional[str]]:
    """The footer's key-value metadata, keys and values as text (a value may be absent: None)."""
    kv = fmd.get(5)
    return {_text(k.get(1)): _text(k.get(2)) for k in (kv.items if kv else [])}


def set_key_value(fmd: TStruct, key: str, value: str) -> None:
    """Add (or replace) one key-value entry."""
    kv = fmd.get(5)
    if kv is None:
        kv = TList(12, [])
        fmd.set(5, 9, kv)
    kv.items = [k for k in kv.items if _text(k.get(1)) != key] + [
        TStruct([[1, 8, key.encode("utf-8")], [2, 8, value.encode("utf-8")]])
    ]


def _skip_subtree(items, i: int) -> int:
    """The index just past the schema element at ``i`` and all its descendants (the list is depth first; a group's
    ``num_children`` (field 5) counts its direct children)."""
    pending = 1
    while pending and i < len(items):
        pending += (items[i].get(5) or 0) - 1
        i += 1
    return i


def _schema_element(fmd: TStruct, column: str) -> TStruct:
    """The top-level (direct child of the root) schema element named ``column``; a same-named nested field is skipped."""
    items = fmd.get(2).items
    if items:
        i, end = 1, len(items)
        for _ in range(items[0].get(5) or 0):
            if i >= end:
                break
            if _text(items[i].get(4)) == column:
                return items[i]
            i = _skip_subtree(items, i)
    raise FooterError(f"no column {column!r} in the footer")


def set_geo_logical(
    fmd,
    column: str,
    kind: str,
    crs: Optional[str] = None,
    algorithm: Optional[int] = None,
) -> None:
    """Replace ``column``'s LogicalType with GEOMETRY / GEOGRAPHY (``kind`` 'geometry' or 'geography'). ``crs=None``
    leaves the crs field absent; ``algorithm=None`` leaves the GEOGRAPHY algorithm absent.
    """
    se = _schema_element(fmd, column)
    inner = []
    if crs is not None:
        inner.append([1, 8, crs.encode("utf-8")])
    if kind == "geography" and algorithm is not None:
        inner.append([2, 5, int(algorithm)])
    fid = LOGICAL_GEOMETRY if kind == "geometry" else LOGICAL_GEOGRAPHY
    se.set(10, 12, TStruct([[fid, 12, TStruct(inner)]]))


def set_geography_algorithm(fmd: TStruct, column: str, algorithm: int) -> None:
    """Set the edge algorithm of a GEOGRAPHY column (EDGE_ALG); its crs stays as it is."""
    se = _schema_element(fmd, column)
    lt = se.get(10)
    if lt is None or not lt.fields or lt.fields[0][0] != LOGICAL_GEOGRAPHY:
        raise FooterError(f"column {column!r} is not a GEOGRAPHY column")
    lt.fields[0][2].set(2, 5, int(algorithm))
