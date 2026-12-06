"""The Python UDFs of the GeoParquet path: plain functions, and their Spark registration (names ``gbx__gpq_*``).

- GeoArrow, the GeoParquet 1.1 native encodings (separated x / y [/ z] coordinates), to ISO WKB (risk R6).
- A transform from a CRS Databricks has no SRID for (an unidentified PROJJSON, an IGNF code), through
  ``core.crs.get_transformer`` and ``shapely.transform``: Z is kept and never invented, M is refused with a Fix.

Both run per Arrow batch (``geoarrow_batch``, ``transform_batch``: pyarrow arrays in and out), as an ``arrow_udf`` where
the client has one (pyspark 4.1+: DBR 18 and later, Serverless) and as a pandas UDF over the same body for the transform
on pyspark 4.0. The GeoArrow decode on 4.0 keeps the row function ``geoarrow_to_wkb`` (nested structs reach a pandas UDF
as a mix of Rows, dicts and DataFrames). The row functions stay as the readable reference and the fallback of a batch
with a shape the vectorised build cannot take. These are internal helpers the reader registers per read; they are not
manifest functions. Spark Connect safe: registration is ``spark.udf.register``.
"""

import hashlib
import math
from typing import Optional


class _Refusal(ValueError):
    """A coordinate the decode refuses for good (M, or a NULL): the batch path re-raises it rather than retry by row."""


_NULL_COORDINATE = "a GeoArrow coordinate is NULL"


def _xy(c):
    if c is None:
        raise _Refusal(_NULL_COORDINATE)
    if hasattr(c, "asDict"):
        c = c.asDict()
    if isinstance(c, dict):
        if c.get("m") is not None:
            raise _Refusal("GeoArrow M coordinates are not supported")
        if c.get("x") is None or c.get("y") is None:
            raise _Refusal(_NULL_COORDINATE)
        z = c.get("z")
        return (
            (float(c["x"]), float(c["y"]))
            if z is None
            else (float(c["x"]), float(c["y"]), float(z))
        )
    vals = tuple(float(v) for v in c)
    if len(vals) not in (2, 3):
        raise ValueError("GeoArrow M coordinates are not supported")
    return vals


def _ring(seq):
    return [_xy(c) for c in seq]


def _point(c):
    import shapely

    xy = _xy(c)
    return shapely.Point() if any(math.isnan(v) for v in xy) else shapely.Point(xy)


def _polygon(rings):
    import shapely

    rings = [_ring(r) for r in rings]
    return shapely.Polygon(rings[0], rings[1:]) if rings else shapely.Polygon()


def geoarrow_to_wkb(encoding: str, value) -> Optional[bytes]:
    """ISO little-endian WKB of one GeoArrow value (a Row, dict, tuple or nested list of them); None for NULL."""
    if value is None:
        return None
    import shapely

    builders = {
        "point": _point,
        "linestring": lambda v: shapely.LineString(_ring(v)),
        "polygon": _polygon,
        "multipoint": lambda v: shapely.MultiPoint([_xy(c) for c in v]),
        "multilinestring": lambda v: shapely.MultiLineString(
            [_ring(line) for line in v]
        ),
        "multipolygon": lambda v: shapely.MultiPolygon([_polygon(p) for p in v]),
    }
    try:
        build = builders[encoding.lower()]
    except KeyError:
        raise ValueError(
            f"GeoArrow encoding {encoding!r} is not one GeoParquet 1.1 defines"
        ) from None
    return shapely.to_wkb(build(value), flavor="iso", byte_order=1)


_M_FIX = "Fix: write the file without M values, or load without to_crs"


def _refuse_m() -> ValueError:
    return ValueError(f"M coordinates are not supported by to_crs. {_M_FIX}")


def _transform_apply(tr):
    import numpy as np

    def _apply(c):
        n = len(c)
        # pyproj reads a one-element array as a scalar (a NumPy deprecation): pad to two and keep the first
        c = np.repeat(c, 2, axis=0) if n == 1 else c
        if c.shape[1] == 3:
            x, y, z = tr.transform(c[:, 0], c[:, 1], c[:, 2])
            return np.column_stack([x, y, z])[:n]
        x, y = tr.transform(c[:, 0], c[:, 1])
        return np.column_stack([x, y])[:n]

    return _apply


def _transform_geoms(geoms, src_text: str, dst_srid: int):
    """The shapely geometries (None allowed) in the CRS ``src_text``, as ISO WKB in ``dst_srid``: one transformer, one
    vectorised transform. Z is kept, M is refused."""
    import numpy as np
    import shapely

    from databricks.labs.gbx.core.crs import get_transformer

    if bool(np.any(shapely.has_m(geoms))):
        raise _refuse_m()
    tr = get_transformer(src_text, int(dst_srid))
    moved = shapely.transform(geoms, _transform_apply(tr), include_z=None)
    return shapely.to_wkb(moved, flavor="iso", byte_order=1)


def transform_wkb(wkb, src_text: str, dst_srid: int) -> Optional[bytes]:
    """``wkb`` (any WKB) from the CRS text ``src_text`` to SRID ``dst_srid``, as ISO WKB; None for NULL. One value;
    the UDFs call ``transform_batch``."""
    if wkb is None:
        return None
    import shapely

    return _transform_geoms(shapely.from_wkb(bytes(wkb)), src_text, dst_srid)


def _array(arr):
    """A pyarrow Array from an Array or a ChunkedArray."""
    return arr.combine_chunks() if hasattr(arr, "combine_chunks") else arr


def transform_batch(arr, src_text: str, dst_srid: int):
    """A pyarrow binary Array of WKB (NULLs allowed) from the CRS ``src_text`` to ``dst_srid``, as ISO WKB: the
    transformer is built once per batch, then one vectorised parse, transform and encode.
    """
    import numpy as np
    import pyarrow as pa
    import shapely

    arr = _array(arr)
    values = np.asarray(arr.to_numpy(zero_copy_only=False), dtype=object)
    out = _transform_geoms(shapely.from_wkb(values), src_text, dst_srid)
    return pa.array(out, pa.binary())


# ---- GeoArrow, per batch -----------------------------------------------------------------------------------------
# encoding -> (shapely type name, list levels around the coordinate struct, the WKT of an empty value)
_GEOARROW = {
    "point": ("POINT", 0, "POINT EMPTY"),
    "linestring": ("LINESTRING", 1, "LINESTRING EMPTY"),
    "polygon": ("POLYGON", 2, "POLYGON EMPTY"),
    "multipoint": ("MULTIPOINT", 1, "MULTIPOINT EMPTY"),
    "multilinestring": ("MULTILINESTRING", 2, "MULTILINESTRING EMPTY"),
    "multipolygon": ("MULTIPOLYGON", 3, "MULTIPOLYGON EMPTY"),
}


def _coords(struct):
    """The (n, 2) or (n, 3) float array of a coordinate struct Array; M is refused."""
    import numpy as np

    names = [f.name for f in struct.type]
    if "m" in names and struct.field("m").null_count < len(struct):
        raise _Refusal("GeoArrow M coordinates are not supported")
    if struct.null_count or any(struct.field(n).null_count for n in ("x", "y")):
        raise _Refusal(_NULL_COORDINATE)
    cols = [
        struct.field(n).fill_null(float("nan"))
        for n in ("x", "y") + (("z",) if "z" in names else ())
    ]
    return np.column_stack(
        [np.asarray(c.to_numpy(zero_copy_only=False), dtype=float) for c in cols]
    )


def _levels(arr, depth):
    """(the coordinate struct Array, the offsets of each list level from the outermost, the outer lengths) of a nested
    list Array: a NULL list is a list of length 0, and ``flatten`` already skips whatever a NULL list backs.
    """
    import numpy as np
    import pyarrow.compute as pc

    offsets, lengths_outer, cur = [], None, arr
    for level in range(depth):
        lengths = np.asarray(
            pc.list_value_length(cur).fill_null(0).to_numpy(zero_copy_only=False),
            dtype=np.int64,
        )
        if level == 0:
            lengths_outer = lengths
        offsets.append(np.concatenate([[0], np.cumsum(lengths)]))
        cur = cur.flatten()
    return cur, offsets, lengths_outer


def _ragged(encoding, arr):
    """The shapely geometries of the non-NULL, non-empty rows of ``arr`` (dense), in order, and a mask of those rows."""
    import numpy as np
    import pyarrow.compute as pc
    import shapely

    kind, depth, _ = _GEOARROW[encoding]
    if depth == 0:
        keep = np.asarray(pc.is_valid(arr).to_numpy(zero_copy_only=False), dtype=bool)
        return shapely.points(_coords(arr.filter(pc.is_valid(arr)))), keep
    leaf, offsets, outer = _levels(arr, depth)
    keep = outer > 0
    # the empty outer rows own no inner values, so dropping them from the outer offsets keeps every other offset valid
    offsets[0] = np.concatenate([[0], np.cumsum(outer[keep])])
    given = offsets[0] if depth == 1 else tuple(reversed(offsets))
    return (
        shapely.from_ragged_array(
            getattr(shapely.GeometryType, kind), _coords(leaf), given
        ),
        keep,
    )


def geoarrow_batch(encoding: str, arr):
    """A pyarrow binary Array of ISO little-endian WKB from a GeoArrow Array (the coordinate struct, nested in lists per
    encoding): one vectorised build per batch. NULL stays NULL, an empty list is the empty geometry. A batch shape the
    vectorised build cannot take (an empty ring inside a polygon) is decoded row by row; a NULL coordinate or an M
    coordinate is refused, as the row function refuses it.
    """
    import numpy as np
    import pyarrow as pa
    import shapely

    enc = encoding.lower()
    if enc not in _GEOARROW:
        raise ValueError(
            f"GeoArrow encoding {encoding!r} is not one GeoParquet 1.1 defines"
        )
    arr = _array(arr)
    try:
        geoms, keep = _ragged(enc, arr)
    except _Refusal:
        raise
    except (ValueError, TypeError, shapely.errors.ShapelyError):
        return _geoarrow_rows(enc, arr)
    out = np.full(len(arr), None, dtype=object)
    empty = shapely.to_wkb(
        shapely.from_wkt(_GEOARROW[enc][2]), flavor="iso", byte_order=1
    )
    if _GEOARROW[enc][1]:
        not_null = np.asarray(arr.is_valid().to_numpy(zero_copy_only=False), dtype=bool)
        out[not_null & ~keep] = empty
    out[keep] = shapely.to_wkb(geoms, flavor="iso", byte_order=1)
    return pa.array(out, pa.binary())


def _geoarrow_rows(encoding, arr):
    import pyarrow as pa

    return pa.array(
        [geoarrow_to_wkb(encoding, v) for v in arr.to_pylist()], pa.binary()
    )


def geoarrow_name(encoding: str) -> str:
    return f"gbx__gpq_geoarrow_{encoding.lower()}"


def transform_name(src_text: str, dst_srid: int) -> str:
    key = hashlib.sha1(f"{src_text}|{int(dst_srid)}".encode("utf-8")).hexdigest()[:12]
    return f"gbx__gpq_tx_{key}"


def _arrow_udf_available(spark) -> bool:
    """The session's own decision for Arrow batches: a client with ``arrow_udf`` AND a server on Spark 4.1+, unless
    ``GBX_CAP_ARROW_TILE_TRANSPORT`` switches it off (the tile registrars read the same capability).
    """
    from databricks.labs.gbx.manager import capabilities

    return capabilities.has(spark, "arrow_tile_transport")


def register_geoarrow(spark, encoding: str) -> str:
    from pyspark.sql import functions as F
    from pyspark.sql.types import BinaryType

    enc, name = encoding.lower(), geoarrow_name(encoding)
    if _arrow_udf_available(spark):
        udf = F.arrow_udf(lambda a: geoarrow_batch(enc, a), BinaryType())
    else:
        # pyspark 4.0: nested struct inputs reach a pandas UDF in mixed shapes, so the row function stays; not
        # Arrow-optimized, so they arrive as Rows
        udf = F.udf(lambda v: geoarrow_to_wkb(enc, v), BinaryType(), useArrow=False)
    spark.udf.register(name, udf)
    return name


def register_transform(spark, src_text: str, dst_srid: int) -> str:
    from pyspark.sql import functions as F
    from pyspark.sql.types import BinaryType

    name, dst = transform_name(src_text, dst_srid), int(dst_srid)
    if _arrow_udf_available(spark):
        udf = F.arrow_udf(lambda a: transform_batch(a, src_text, dst), BinaryType())
    else:
        udf = F.pandas_udf(_pandas_transform(src_text, dst), BinaryType())
    spark.udf.register(name, udf)
    return name


def _pandas_transform(src_text: str, dst: int):
    import pandas as pd

    def run(s: pd.Series) -> pd.Series:
        import pyarrow as pa

        arr = pa.array([None if v is None else bytes(v) for v in s], pa.binary())
        return pd.Series(transform_batch(arr, src_text, dst).to_pylist(), dtype=object)

    return run
