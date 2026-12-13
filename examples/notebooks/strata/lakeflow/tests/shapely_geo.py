"""A stand-in for `ProductGeo` that runs on open-source Spark.

Geometry stays WKB (BINARY), the SRID travels in the `srid` column, and each method is a shapely or pyproj function with the
meaning of the Databricks `st_*` function it stands for. The transforms in `transformations/` then run on the host.
"""

import sys

import numpy as np
import pandas as pd
import shapely
from pyproj import Transformer
from pyspark import cloudpickle
from pyspark.sql import functions as F
from pyspark.sql.types import BinaryType, BooleanType, DoubleType, IntegerType

# The Python workers cannot import this test module: ship its functions by value.
cloudpickle.register_pickle_by_value(sys.modules[__name__])

_TRANSFORMERS = {}


def _label(srid):
    return f"ESRI:{srid}" if srid >= 100000 else f"EPSG:{srid}"


def _transformer(srid):
    if srid not in _TRANSFORMERS:
        _TRANSFORMERS[srid] = Transformer.from_crs(_label(srid), "EPSG:4326", always_xy=True)
    return _TRANSFORMERS[srid]


def _wkb(fn):
    return lambda b: None if b is None else fn(shapely.from_wkb(b))


@F.udf(IntegerType())
def _npoints(b):
    return None if b is None else int(shapely.get_num_coordinates(shapely.from_wkb(b)))


@F.udf(IntegerType())
def _numgeometries(b):
    return None if b is None else int(shapely.get_num_geometries(shapely.from_wkb(b)))


@F.udf(IntegerType())
def _nrings(b):
    if b is None:
        return None
    g = shapely.from_wkb(b)
    polys = list(g.geoms) if hasattr(g, "geoms") else [g]
    return sum(1 + len(p.interiors) for p in polys if p.geom_type == "Polygon")


@F.udf(BooleanType())
def _isvalid(b):
    return None if b is None else bool(shapely.is_valid(shapely.from_wkb(b)))


@F.udf(BinaryType())
def _makevalid(b):
    return None if b is None else shapely.to_wkb(shapely.make_valid(shapely.from_wkb(b)))


@F.udf(BinaryType())
def _to_wgs84(b, srid):
    if b is None:
        return None
    if int(srid) == 4326:
        return b
    t = _transformer(int(srid))
    return shapely.to_wkb(shapely.transform(shapely.from_wkb(b), lambda xy: _stack(t, xy)))


def _stack(t, xy):
    x, y = t.transform(xy[:, 0], xy[:, 1])
    return np.column_stack([x, y])


@F.udf(BinaryType())
def _point(x, y):
    if x is None or y is None:  # st_point of a null coordinate is null
        return None
    return shapely.to_wkb(shapely.Point(x, y))


@F.udf(DoubleType())
def _x(b):
    return None if b is None else float(shapely.from_wkb(b).x)


@F.udf(DoubleType())
def _y(b):
    return None if b is None else float(shapely.from_wkb(b).y)


@F.udf(BinaryType())
def _centroid(b):
    return None if b is None else shapely.to_wkb(shapely.from_wkb(b).centroid)


@F.udf(BinaryType())
def _union_list(items):
    geoms = [shapely.from_wkb(b) for b in items or [] if b is not None]
    return shapely.to_wkb(shapely.union_all(geoms)) if geoms else None


_BASIN = shapely.box(-104.9, 30.6, -102.8, 32.9)


@F.udf(BooleanType())
def _in_basin(b, srid):
    if b is None:
        return None
    g = shapely.from_wkb(b)
    if int(srid) != 4326:
        t = _transformer(int(srid))
        g = shapely.transform(g, lambda xy: _stack(t, xy))
    return bool(shapely.intersects(g, _BASIN))


@F.udf(DoubleType())
def _area_acres(b, srid):
    if b is None:
        return None
    g = shapely.from_wkb(b)
    key = ("area", int(srid))
    if key not in _TRANSFORMERS:
        _TRANSFORMERS[key] = Transformer.from_crs(_label(int(srid)), "EPSG:5070", always_xy=True)
    t = _TRANSFORMERS[key]
    return float(shapely.transform(g, lambda xy: _stack(t, xy)).area / 4046.8564224)


@F.udf(DoubleType())
def _bound(b, i):
    return None if b is None else float(shapely.from_wkb(b).bounds[i])


class ShapelyGeo:
    name = "shapely"

    def from_wkb(self, wkb, srid):
        return wkb

    def from_native(self, geometry):
        return F.call_function("st_asbinary", geometry)

    def npoints(self, g):
        return _npoints(g)

    def numgeometries(self, g):
        return _numgeometries(g)

    def nrings(self, g):
        return _nrings(g)

    def isvalid(self, g):
        return _isvalid(g)

    def makevalid(self, g):
        return _makevalid(g)

    def to_wgs84(self, g, srid):
        return _to_wgs84(g, srid)

    def union_agg(self, g):
        return _union_list(F.collect_list(g))

    def in_basin(self, g, srid):
        return _in_basin(g, srid)

    def area_acres(self, g, srid):
        return _area_acres(g, srid)

    def bbox_wkt_agg(self, g):
        x0, y0 = F.min(_bound(g, F.lit(0))), F.min(_bound(g, F.lit(1)))
        x1, y1 = F.max(_bound(g, F.lit(2))), F.max(_bound(g, F.lit(3)))
        ring = F.format_string("%s %s,%s %s,%s %s,%s %s,%s %s", x0, y0, x1, y0, x1, y1, x0, y1, x0, y0)
        return F.concat(F.lit("POLYGON(("), ring, F.lit("))"))

    def point(self, x, y, srid):
        return _point(x, y)

    def x(self, g):
        return _x(g)

    def y(self, g):
        return _y(g)

    def centroid(self, g):
        return _centroid(g)

    def xmin(self, g):
        return _bound(g, F.lit(0))

    def ymin(self, g):
        return _bound(g, F.lit(1))

    def xmax(self, g):
        return _bound(g, F.lit(2))

    def ymax(self, g):
        return _bound(g, F.lit(3))


SHAPELY = ShapelyGeo()
