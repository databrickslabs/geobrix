"""The spatial functions the Strata pipeline calls, in one place.

The pipeline runs on Databricks, so it calls the product `st_*` functions. A host test cannot: open-source Spark has five of
them. Every transform therefore takes a `geo` object that builds each spatial column expression, and `PRODUCT` is the one the
pipeline passes. A test passes a stand-in with the same methods (tests/shapely_geo.py), so the logic is tested on the host and
the product functions are checked by the dev run.

A reader gives geometry as WKB with its SRID in a sibling column: `Shape` and `Shape_srid` from a File Geodatabase, `geom_0`
and `geom_0_srid` from a Shapefile or GeoJSON file. `with_geometry` turns that pair into `geom_src` (the geometry in its
source CRS) and `srid` (an int), whatever the reader called them.
"""

from pyspark.sql import Column
from pyspark.sql import functions as F
from pyspark.sql.types import BinaryType

GEOM = "geom_src"  # the geometry in its source CRS
SRID = "srid"  # its SRID, an int
WGS84 = 4326
# The Delaware Basin window, (minx, miny, maxx, maxy) in WGS 84 lon/lat: the same box as `land/sources.py` `BASIN_BBOX` (a test pins that).
BASIN_BBOX = (-104.9, 30.6, -102.8, 32.9)
BASIN_WKT = "POLYGON((-104.9 30.6, -102.8 30.6, -102.8 32.9, -104.9 32.9, -104.9 30.6))"
ACRE_M2 = 4046.8564224  # square metres in an acre
EQUAL_AREA = 5070  # NAD83 / Conus Albers: the CRS an area is measured in


class ProductGeo:
    """The Databricks `st_*` functions, built as column expressions."""

    name = "product"

    def from_wkb(self, wkb: Column, srid: Column) -> Column:
        return F.call_function("st_geomfromwkb", wkb, srid)

    def from_native(self, geometry: Column) -> Column:
        """A GEOMETRY column as it is: it already is the source geometry."""
        return geometry

    def npoints(self, g: Column) -> Column:
        return F.call_function("st_npoints", g)

    def numgeometries(self, g: Column) -> Column:
        return F.call_function("st_numgeometries", g)

    def nrings(self, g: Column) -> Column:
        return F.call_function("st_nrings", g)

    def isvalid(self, g: Column) -> Column:
        return F.call_function("st_isvalid", g)

    def makevalid(self, g: Column) -> Column:
        return F.call_function("st_makevalid", g)

    def to_wgs84(self, g: Column, srid: Column) -> Column:
        """`st_transform` reads the source CRS from the geometry, so `srid` is not needed here."""
        return F.call_function("st_transform", g, F.lit(WGS84))

    def union_agg(self, g: Column) -> Column:
        return F.call_function("st_union_agg", g)

    def in_basin(self, g: Column, srid: Column) -> Column:
        """True when the geometry (in its source CRS) meets the basin window. `st_transform` reads the source CRS from the geometry."""
        window = F.call_function("st_setsrid", F.call_function("try_to_geometry", F.lit(BASIN_WKT)), F.lit(WGS84))
        return F.call_function("st_intersects", F.call_function("st_transform", g, F.lit(WGS84)), window)

    def area_acres(self, g: Column, srid: Column = None) -> Column:
        """The area of a geometry in its source CRS, in acres, measured on the equal-area CRS EPSG:5070 (`srid` is read from the geometry here)."""
        return F.call_function("st_area", F.call_function("st_transform", g, F.lit(EQUAL_AREA))) / F.lit(ACRE_M2)

    def bbox_wkt_agg(self, g: Column) -> Column:
        return F.call_function("st_astext", F.call_function("st_envelope_agg", g))

    def point(self, x: Column, y: Column, srid: int) -> Column:
        return F.call_function("st_setsrid", F.call_function("st_point", x, y), F.lit(srid))

    def x(self, g: Column) -> Column:
        return F.call_function("st_x", g)

    def y(self, g: Column) -> Column:
        return F.call_function("st_y", g)

    def centroid(self, g: Column) -> Column:
        return F.call_function("st_centroid", g)

    def xmin(self, g: Column) -> Column:
        return F.call_function("st_xmin", g)

    def ymin(self, g: Column) -> Column:
        return F.call_function("st_ymin", g)

    def xmax(self, g: Column) -> Column:
        return F.call_function("st_xmax", g)

    def ymax(self, g: Column) -> Column:
        return F.call_function("st_ymax", g)


PRODUCT = ProductGeo()


def geometry_columns(df):
    """`(geometry, srid, proj)` column names of a reader's output: the BINARY column with a `<name>_srid` sibling."""
    names = df.columns
    for field in df.schema.fields:
        if isinstance(field.dataType, BinaryType) and f"{field.name}_srid" in names:
            proj = f"{field.name}_srid_proj"
            return field.name, f"{field.name}_srid", proj if proj in names else None
    raise ValueError(f"no geometry column with a `_srid` sibling in {names}")


def with_geometry(df, geo=PRODUCT):
    """`df` with `geom_src` and `srid` in place of the reader's geometry, SRID and projection columns."""
    if GEOM in df.columns:
        return df
    g, s, proj = geometry_columns(df)
    out = df.withColumn(SRID, F.col(s).cast("int")).withColumn(GEOM, geo.from_wkb(F.col(g), F.col(SRID)))
    return out.drop(*[c for c in (g, s, proj) if c])


def feature_hash(df, prefix):
    """A stable id for a feature that has no key of its own: the prefix and the hash of its geometry bytes."""
    g, _, _ = geometry_columns(df)
    return F.concat(F.lit(prefix), F.lower(F.hex(F.xxhash64(F.col(g)))))


def crs_label(srid: Column) -> Column:
    """`EPSG:<n>`, or `ESRI:<n>` for an ESRI code (53xxx and 102xxx, as USA Contiguous Albers is 102039)."""
    esri = (srid >= 53000) & (srid <= 54999) | (srid >= 100000)
    return F.when(esri, F.concat(F.lit("ESRI:"), srid.cast("string"))).otherwise(F.concat(F.lit("EPSG:"), srid.cast("string")))


SRC_INVALID = "_source_invalid"  # 1 for a source feature that is not a valid geometry, counted before any repair or dissolve


def invalid_flag(geo, g=None):
    """1 for a geometry that is not valid (`st_isvalid`), else 0. A missing geometry is not invalid: it is left out of silver."""
    g = F.col(GEOM) if g is None else g
    return F.when(~geo.isvalid(g), 1).otherwise(0)


def has_geometry(geo, g=None):
    """True for a geometry with at least one point: not NULL and not empty (`st_npoints` counts non-empty points)."""
    g = F.col(GEOM) if g is None else g
    return F.coalesce(geo.npoints(g) > 0, F.lit(False))


def source_columns(df):
    """The lineage columns a bronze table carries (`_source_path`, `_source_hash`, ...), in df order."""
    return [c for c in df.columns if c.startswith("_source")]


def shift_distance_m(spark, lon, lat, src, geo=PRODUCT):
    """How far, in metres, a point given as lon/lat in the CRS `src` moves when it is transformed to WGS 84.

    For NAD83 (4269) the answer is under a metre: the two datums agree. For NAD27 (4267) the transform applies a datum shift,
    and the point moves tens of metres. The distance is the great-circle distance between the two lon/lat pairs.
    """
    import math

    row = (
        spark.range(1)
        .select(geo.to_wgs84(geo.point(F.lit(float(lon)), F.lit(float(lat)), src), F.lit(src)).alias("g"))
        .select(geo.x(F.col("g")).alias("x"), geo.y(F.col("g")).alias("y"))
        .collect()[0]
    )
    p1, p2 = math.radians(lat), math.radians(row.y)
    a = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(math.radians(row.x - lon) / 2) ** 2
    return 2 * 6371008.8 * math.asin(math.sqrt(a))
