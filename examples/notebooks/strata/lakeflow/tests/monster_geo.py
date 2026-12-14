"""A stand-in for `MonsterGeo` that runs on open-source Spark: shapely, and h3 for the tessellation.

Geometry is WKB (BINARY), as in `shapely_geo.py`. `simplify` is Douglas-Peucker that preserves topology (GEOS, as `gbx_st_simplifypreservetopology`: no ring is dropped).
The validity test gets its invalid geometry from a stand-in of its own (test_monster.py). `tessellate` covers a polygon with the cells whose
centre is inside it and the ring of cells around them, and clips each border cell: the result of `h3_tessellateaswkb`, for a small
polygon.
"""

import sys

import h3
import shapely
from pyspark import cloudpickle
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, BinaryType, BooleanType, DoubleType, LongType, StructField, StructType
from shapely_geo import ShapelyGeo

cloudpickle.register_pickle_by_value(sys.modules[__name__])


@F.udf(BinaryType())
def _simplify(b, tol):
    return None if b is None else shapely.to_wkb(shapely.simplify(shapely.from_wkb(b), tol, preserve_topology=True))


@F.udf(DoubleType())
def _bound(b, i):
    return None if b is None else float(shapely.from_wkb(b).bounds[i])


@F.udf(BinaryType())
def _box(w, s, e, n):
    return shapely.to_wkb(shapely.box(w, s, e, n))


@F.udf(BinaryType())
def _intersection(a, b):
    if a is None or b is None:
        return None
    out = shapely.intersection(shapely.from_wkb(a), shapely.from_wkb(b))
    return None if out.is_empty else shapely.to_wkb(out)


@F.udf(BinaryType())
def _polygonal(b):
    if b is None:
        return None
    g = shapely.from_wkb(b)
    if g.geom_type != "GeometryCollection":
        return b
    polys = [p for p in g.geoms if p.geom_type in ("Polygon", "MultiPolygon")]
    return shapely.to_wkb(shapely.union_all(polys)) if polys else None


@F.udf(LongType())
def _h3_cell(lon, lat, res):
    return None if lon is None or lat is None else h3.str_to_int(h3.latlng_to_cell(lat, lon, res))


@F.udf(BinaryType())
def _h3_boundary(cell):
    if cell is None:
        return None
    return shapely.to_wkb(shapely.Polygon([(lng, lat) for lat, lng in h3.cell_to_boundary(h3.int_to_str(cell))]))


_CHIPS = ArrayType(StructType([StructField("cellid", LongType()), StructField("core", BooleanType()), StructField("chip", BinaryType())]))


@F.udf(_CHIPS)
def _tessellate(b, res):
    if b is None:
        return None
    geom = shapely.from_wkb(b)
    polys = list(geom.geoms) if hasattr(geom, "geoms") else [geom]
    cells = set()
    for p in polys:
        for c in h3.geo_to_cells(p.__geo_interface__, res):
            cells.update(h3.grid_disk(c, 1))
    out = []
    for c in sorted(cells):
        ring = [(lng, lat) for lat, lng in h3.cell_to_boundary(c)]
        cell = shapely.Polygon(ring)
        if cell.within(geom):
            out.append((h3.str_to_int(c), True, shapely.to_wkb(cell)))
            continue
        chip = shapely.intersection(cell, geom)
        if not chip.is_empty and chip.area > 0:
            out.append((h3.str_to_int(c), False, shapely.to_wkb(chip)))
    return out


class MonsterShapely(ShapelyGeo):
    name = "shapely"

    def simplify(self, g, tolerance):
        return _simplify(g, F.lit(tolerance))

    def to_wkb(self, g):
        return g

    def to_ewkb(self, g):
        return g

    def from_ewkb(self, b):
        return b

    def xmin(self, g):
        return _bound(g, F.lit(0))

    def ymin(self, g):
        return _bound(g, F.lit(1))

    def xmax(self, g):
        return _bound(g, F.lit(2))

    def ymax(self, g):
        return _bound(g, F.lit(3))

    def box(self, west, south, east, north):
        return _box(west, south, east, north)

    def intersection(self, a, b):
        return _intersection(a, b)

    def polygonal(self, name):
        return _polygonal(F.col(name))

    def h3_cell(self, lon, lat, resolution):
        return _h3_cell(lon, lat, F.lit(resolution))

    def h3_boundary(self, cell):
        return _h3_boundary(cell)

    def tessellate(self, wkb, resolution):
        return _tessellate(wkb, F.lit(resolution))


MONSTER_SHAPELY = MonsterShapely()
