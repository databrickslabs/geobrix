"""The monster polygons: triage, subdivide, H3 chips and the level-of-detail bands.

Not a pipeline source: the `tiles` task of the job imports it (`tiles/tiles_task.py`), so the pipeline globs do not list it.
Every function takes a `geo` object that builds the spatial column expressions, as in `_geo.py`: `MONSTER` is the Databricks
`st_*` and `h3_*` functions plus `gbx_st_subdivide`, and a host test passes a stand-in (tests/monster_geo.py).

A frame here has `asset_id`, `feature_id` and `geom` (GEOMETRY(4326) on Databricks).

- `triage` keeps the rows with more than `MONSTER_VERTICES` vertices (the hero polygon: the BLM surface of New Mexico).
- `monster_parts` splits each with `gbx_st_subdivide` into parts of at most `PART_VERTICES` vertices.
- `monster_chips` fills each part with H3 cells (`h3_tessellateaswkb`): a core cell and the chips of the border cells.
- `lod_bands` gives every geometry four bands, by `st_simplify` tolerance, one for each run of zoom levels.
- `cells` cuts a geometry along the XYZ grid of one zoom level, so a pyramid of tiles clips a part, not the whole.
"""

from _geo import ProductGeo
from pyspark.sql import Column
from pyspark.sql import functions as F

MONSTER_VERTICES = 50_000  # a geometry with more vertices than this is a monster
PART_VERTICES = 256  # the most vertices of a part
CHIP_RESOLUTION = 8  # the H3 resolution of the chips (cells of about 0.74 square km)
WGS84 = 4326

MIN_ZOOM, MAX_ZOOM = 5, 15
BANDS = (0, 1, 2, 3)
# A band covers a run of zoom levels. Its tolerance is in degrees (st_simplify); band 3 is the original geometry.
BAND_ZOOMS = {0: (5, 7), 1: (8, 10), 2: (11, 13), 3: (14, 15)}
BAND_TOLERANCE = {0: 0.01, 1: 0.001, 2: 0.0001, 3: None}

# A pyramid clips the geometry once for each tile in its box, so a geometry with this many vertices is cut into cells of
# `CELL_ZOOM` first and each cell gets its own pyramid: 4 ms for each of the 390,000 tiles of the hero at z14 and z15 is 26 min.
# Each piece reaches a tile buffer past its cell (`tile_margin`) and keeps only the tiles of its cell (`owned`), so no outline shows at a cut.
CELL_ZOOM = 7


def band_for_zoom(z: int) -> int:
    """The level-of-detail band that draws zoom level `z` (z 5-7: 0, 8-10: 1, 11-13: 2, 14 and up: 3)."""
    for band, (lo, hi) in BAND_ZOOMS.items():
        if z <= hi:
            return band
    return BANDS[-1]


def zooms_of_band(band: int, lo: int = MIN_ZOOM, hi: int = MAX_ZOOM):
    """The zoom levels of a band, kept inside `lo..hi`."""
    a, b = BAND_ZOOMS[band]
    return list(range(max(a, lo), min(b, hi) + 1))


class MonsterGeo(ProductGeo):
    """The product functions this module adds to `ProductGeo`: simplify, EWKB, bounds, cut, tessellate."""

    name = "product"

    def simplify(self, g: Column, tolerance: float) -> Column:
        return F.call_function("st_simplify", g, F.lit(tolerance))

    def to_wkb(self, g: Column) -> Column:
        return F.call_function("st_asbinary", g)

    def to_ewkb(self, g: Column) -> Column:
        """EWKB keeps the SRID, which `gbx_st_subdivide` carries to each part."""
        return F.call_function("st_asewkb", g)

    def from_ewkb(self, b: Column) -> Column:
        """The part as GEOMETRY(4326): a part that comes back with no SRID is set to it (a Delta table refuses SRID -1)."""
        return F.call_function("st_setsrid", F.call_function("st_geomfromewkb", b), F.lit(WGS84))

    def xmin(self, g: Column) -> Column:
        return F.call_function("st_xmin", g)

    def ymin(self, g: Column) -> Column:
        return F.call_function("st_ymin", g)

    def xmax(self, g: Column) -> Column:
        return F.call_function("st_xmax", g)

    def ymax(self, g: Column) -> Column:
        return F.call_function("st_ymax", g)

    def box(self, west: Column, south: Column, east: Column, north: Column) -> Column:
        wkt = F.format_string("POLYGON((%s %s,%s %s,%s %s,%s %s,%s %s))", west, south, east, south, east, north, west, north, west, south)
        return F.call_function("st_setsrid", F.call_function("st_geomfromwkt", wkt), F.lit(WGS84))

    def intersection(self, a: Column, b: Column) -> Column:
        return F.call_function("st_intersection", a, b)

    def polygonal(self, name: str) -> Column:
        """The column `name` with a geometry collection (a polygon and a line where the polygon only touches the box) cut down
        to its polygons: `st_collectionextract` is not a product function, so the parts are picked and joined by hand."""
        g = f"`{name}`"
        parts = f"filter(transform(sequence(1, st_numgeometries({g})), i -> st_geometryn({g}, i)), p -> st_dimension(p) = 2)"
        union = f"aggregate({parts}, CAST(NULL AS GEOMETRY(ANY)), (acc, p) -> CASE WHEN acc IS NULL THEN p ELSE st_union(acc, p) END)"
        return F.expr(f"CASE WHEN st_geometrytype({g}) = 'ST_GeometryCollection' THEN {union} ELSE {g} END")

    def tessellate(self, wkb: Column, resolution: int) -> Column:
        """`ARRAY<STRUCT<cellid BIGINT, core BOOLEAN, chip BINARY>>`: the cells that cover the geometry, with their chips."""
        return F.call_function("h3_tessellateaswkb", wkb, F.lit(resolution))


MONSTER = MonsterGeo()


def triage(df, threshold: int = MONSTER_VERTICES, geo=MONSTER):
    """The rows of `df` whose `geom` has more than `threshold` vertices, with their count as `vertices`."""
    return df.withColumn("vertices", geo.npoints(F.col("geom"))).where(F.col("vertices") > threshold)


def monster_parts(df, max_vertices: int = PART_VERTICES, geo=MONSTER):
    """`(asset_id, feature_id, part, geom)`: each row of `df` cut by `gbx_st_subdivide` into parts of at most `max_vertices`.

    `part` counts from 1 for each feature. A part keeps the SRID of the geometry.
    """
    from databricks.labs.gbx.vectorx import functions as vx

    src = df.select("asset_id", "feature_id", geo.to_ewkb(F.col("geom")).alias("ewkb"))
    cut = vx.st_subdivide(src, "ewkb", max_vertices)
    return cut.select("asset_id", "feature_id", "part", geo.from_ewkb(F.col("geom")).alias("geom"))


def monster_chips(parts, resolution: int = CHIP_RESOLUTION, geo=MONSTER, partitions=None):
    """`(asset_id, feature_id, cell, core, chip)`: the H3 cells that cover each part, with the part's chip in each.

    A core cell lies wholly inside the part and its chip is the cell. A border cell holds the part clipped to the cell, so
    a cell on a cut between two parts has one row for each part. Test a point against the chip, not the cell.
    `partitions` spreads the parts over that many tasks (the parts of one feature arrive in one).
    """
    if partitions:
        parts = parts.repartition(partitions, "feature_id", "part")
    tess = F.explode(geo.tessellate(geo.to_wkb(F.col("geom")), resolution)).alias("c")
    exploded = parts.select("asset_id", "feature_id", tess)
    return exploded.select(
        "asset_id",
        "feature_id",
        F.col("c.cellid").alias("cell"),
        F.col("c.core").alias("core"),
        geo.from_wkb(F.col("c.chip"), F.lit(WGS84)).alias("chip"),
    )


def lod_bands(df, bands=BANDS, geo=MONSTER):
    """`(asset_id, feature_id, band, geom)`: every row of `df` once for each band.

    A band simplifies with `st_simplify` at its tolerance, then repairs with `st_makevalid` where the result is not valid
    (Douglas-Peucker can cross a ring over itself). Band 3 is the geometry as it is. A geometry that the tolerance
    reduces to nothing has no row in that band.
    """
    out = None
    for band in bands:
        tol = BAND_TOLERANCE[band]
        if tol is None:
            part = df.select("asset_id", "feature_id", F.lit(band).alias("band"), F.col("geom"))
        else:
            s = df.select("asset_id", "feature_id", geo.simplify(F.col("geom"), tol).alias("s"))
            fixed = F.when(geo.isvalid(F.col("s")), F.col("s")).otherwise(geo.makevalid(F.col("s")))
            part = (
                s.where(F.col("s").isNotNull())
                .select("asset_id", "feature_id", F.lit(band).alias("band"), fixed.alias("geom"))
                .where(geo.npoints(F.col("geom")) > 0)
            )
        out = part if out is None else out.unionByName(part)
    return out


def _tile_x(lon: Column, n: int) -> Column:
    return F.floor((lon + 180.0) / 360.0 * n).cast("int")


def _tile_y(lat: Column, n: int) -> Column:
    """The XYZ row of a latitude (Web Mercator, row 0 is the north)."""
    merc = F.asinh(F.tan(F.radians(lat)))
    return F.floor((F.lit(1.0) - merc / F.lit(3.141592653589793)) / 2.0 * n).cast("int")


def _lon_of(x: Column, n: int) -> Column:
    return x / F.lit(float(n)) * 360.0 - 180.0


def _lat_of(y: Column, n: int) -> Column:
    return F.degrees(F.atan(F.sinh(F.lit(3.141592653589793) * (F.lit(1.0) - 2.0 * y / F.lit(float(n))))))


def band_report(df, bands=BANDS, geo=MONSTER):
    """`[(band, rows, repaired, dropped)]`: for each band, the rows of `df`, those whose simplified geometry was not valid and
    needed `st_makevalid`, and those the tolerance reduced to nothing. Band 3 is the original: `repaired` counts the invalid rows."""
    out = []
    for band in bands:
        tol = BAND_TOLERANCE[band]
        g = F.col("geom") if tol is None else geo.simplify(F.col("geom"), tol)
        s = df.select(g.alias("s"))
        gone = F.col("s").isNull() | ~(geo.npoints(F.col("s")) > 0)
        row = s.agg(
            F.count("*").alias("rows"),
            F.sum(F.when(~gone & ~geo.isvalid(F.col("s")), 1).otherwise(0)).alias("repaired"),
            F.sum(F.when(gone, 1).otherwise(0)).alias("dropped"),
        ).collect()[0]
        out.append((band, row.rows, row.repaired or 0, row.dropped or 0))
    return out


def tile_margin(zoom: int, buffer: int = 64, extent: int = 4096) -> float:
    """The width in degrees of the buffer a tile of `zoom` keeps beyond its edge, a little over (the pyramid's clip box)."""
    return 360.0 / 2**zoom * buffer / extent * 1.05


def cells(df, zoom: int = CELL_ZOOM, geo=MONSTER, margin: float = 0.0):
    """`df` with `geom` cut along the XYZ grid of `zoom`: one row for each tile cell the geometry touches, `geom` the piece.

    The other columns are kept, and `cell_x`, `cell_y` name the cell. A piece that is empty has no row. With `margin` 0 the
    pieces do not overlap and their union is the geometry. With a `margin` in degrees each piece runs that far past the edge
    of its cell, so a tile at the edge keeps the geometry it would clip into its buffer (see `owned`).
    """
    n = 2**zoom
    g = F.col("geom")
    x0, x1 = _tile_x(geo.xmin(g), n), _tile_x(geo.xmax(g), n)
    y0, y1 = _tile_y(geo.ymax(g), n), _tile_y(geo.ymin(g), n)
    last = F.lit(n - 1)
    grid = (
        df.withColumn("_xs", F.sequence(F.greatest(x0, F.lit(0)), F.least(x1, last)))
        .withColumn("_ys", F.sequence(F.greatest(y0, F.lit(0)), F.least(y1, last)))
        .withColumn("cell_x", F.explode("_xs"))
        .withColumn("cell_y", F.explode("_ys"))
    )
    m = F.lit(float(margin))
    west, east = _lon_of(F.col("cell_x"), n) - m, _lon_of(F.col("cell_x") + 1, n) + m
    north, south = _lat_of(F.col("cell_y"), n) + m, _lat_of(F.col("cell_y") + 1, n) - m
    piece = geo.intersection(g, geo.box(west, south, east, north))
    # a polygon that only touches the box gives a collection of its part inside and a line: keep the polygons
    cut = grid.withColumn("_raw", piece).withColumn("_piece", geo.polygonal("_raw")).where(F.col("_piece").isNotNull() & (geo.npoints(F.col("_piece")) > 0))
    keep = [c for c in df.columns if c != "geom"]
    return cut.select(*keep, F.col("_piece").alias("geom"), "cell_x", "cell_y")


def owned(df, zoom: int = CELL_ZOOM):
    """The tile rows (`z`, `x`, `y`) of `df` that lie in the cell their piece came from (`cell_x`, `cell_y` at `zoom`).

    A piece with a margin also makes tiles of the next cell; those belong to the next cell's own piece. Rows with no cell
    (a geometry that was not cut) are kept. Only for tiles of `zoom` or finer.
    """
    shift = F.col("z") - F.lit(zoom)
    size = F.pow(F.lit(2.0), shift)  # the tiles of a cell along one side
    inside = (F.floor(F.col("x") / size) == F.col("cell_x")) & (F.floor(F.col("y") / size) == F.col("cell_y"))
    return df.where(F.col("cell_x").isNull() | inside)
