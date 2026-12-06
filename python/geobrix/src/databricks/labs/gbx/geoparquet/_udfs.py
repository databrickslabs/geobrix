"""The Python UDFs of the GeoParquet path: plain functions, and their Spark registration (names ``gbx__gpq_*``).

- GeoArrow, the GeoParquet 1.1 native encodings (separated x / y [/ z] coordinates), to ISO WKB (risk R6).
- A transform from a CRS Databricks has no SRID for (an unidentified PROJJSON, an IGNF code), through
  ``core.crs.get_transformer`` and ``shapely.transform``: Z is kept and never invented, M is refused.
These are internal helpers the reader registers per read; they are not manifest functions. Spark Connect safe:
registration is ``spark.udf.register``.
"""

import hashlib
import math
from typing import Optional


def _xy(c):
    if c is None:
        raise ValueError("a GeoArrow coordinate is NULL")
    if hasattr(c, "asDict"):
        c = c.asDict()
    if isinstance(c, dict):
        if c.get("m") is not None:
            raise ValueError("GeoArrow M coordinates are not supported")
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


def transform_wkb(wkb, src_text: str, dst_srid: int) -> Optional[bytes]:
    """``wkb`` (any WKB) from the CRS text ``src_text`` to SRID ``dst_srid``, as ISO WKB; None for NULL."""
    if wkb is None:
        return None
    import numpy as np
    import shapely

    from databricks.labs.gbx.core.crs import get_transformer

    tr = get_transformer(src_text, int(dst_srid))

    def _apply(c):
        if c.shape[1] == 3:
            x, y, z = tr.transform(c[:, 0], c[:, 1], c[:, 2])
            return np.column_stack([x, y, z])
        x, y = tr.transform(c[:, 0], c[:, 1])
        return np.column_stack([x, y])

    g = shapely.from_wkb(bytes(wkb))
    return shapely.to_wkb(
        shapely.transform(g, _apply, include_z=None), flavor="iso", byte_order=1
    )


def geoarrow_name(encoding: str) -> str:
    return f"gbx__gpq_geoarrow_{encoding.lower()}"


def transform_name(src_text: str, dst_srid: int) -> str:
    key = hashlib.sha1(f"{src_text}|{int(dst_srid)}".encode("utf-8")).hexdigest()[:12]
    return f"gbx__gpq_tx_{key}"


def _binary_udf(fn, *, arrow: bool):
    from pyspark.sql import functions as F
    from pyspark.sql.types import BinaryType

    return F.udf(fn, BinaryType(), useArrow=arrow)


def register_geoarrow(spark, encoding: str) -> str:
    enc, name = encoding.lower(), geoarrow_name(encoding)
    # Not Arrow-optimized: nested struct inputs then arrive as Rows on every runtime.
    spark.udf.register(
        name, _binary_udf(lambda v: geoarrow_to_wkb(enc, v), arrow=False)
    )
    return name


def register_transform(spark, src_text: str, dst_srid: int) -> str:
    name, dst = transform_name(src_text, dst_srid), int(dst_srid)
    spark.udf.register(
        name, _binary_udf(lambda b: transform_wkb(b, src_text, dst), arrow=True)
    )
    return name
