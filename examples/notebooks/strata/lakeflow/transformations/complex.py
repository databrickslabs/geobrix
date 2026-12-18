"""The complex polygons: triage, subdivide, H3 chips and the level-of-detail bands.

Not a pipeline source: the `tiles` task of the job imports it (`tiles/tiles_task.py`), so the pipeline globs do not list it.
Every function takes a `geo` object that builds the spatial column expressions, as in `_geo.py`: `COMPLEX` is the Databricks
`st_*` and `h3_*` functions plus `gbx_st_subdivide`, and a host test passes a stand-in (tests/complex_geo.py).

A frame here has `asset_id`, `feature_id` and `geom` (GEOMETRY(4326) on Databricks).

- `triage` keeps the rows with more than `COMPLEX_VERTICES` vertices (the hero polygon: the BLM surface of New Mexico).
- `complex_parts` splits each with `gbx_st_subdivide` into parts of at most `PART_VERTICES` vertices.
- `complex_chips` fills each part with H3 cells (`h3_tessellateaswkb`): a core cell and the chips of the border cells.
- `lod_bands` gives every geometry four bands, by simplify tolerance, one for each run of zoom levels. A band's tolerance is half a
  css pixel at the top zoom of its run (`BAND_TOLERANCE`), and the simplify keeps every ring (`gbx_st_simplifypreservetopology`).
- `band_report` checks each band against the original: the Hausdorff distance, at most one pixel at the band's top zoom.
- `cells` cuts a geometry along the XYZ grid of one zoom level, so a pyramid of tiles clips a part, not the whole.
"""

import math
from collections import namedtuple

from _geo import ProductGeo
from pyspark.sql import Column
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

# Triage, layer by layer: the largest geometry of each layer
# in vertices (dev run of 2026-12-15).
#   Federal land, New Mexico     229,791  the BLM surface
#                                 42,387  the other 64 of 65
#   Watershed boundaries           27,940
#   Federal land, Texas             1,848
#   Roads, rails and waterways      1,734
#   New Mexico state trust land       317
#   Natural gas pipelines             311
#   School Fund minerals, Texas       123
#   School Fund land, Texas            46
#   University Lands sections          11
# Only the BLM surface is over the line below: 1,028 parts of at
# most 256 vertices, which give 113,024 H3 chips. The settings below
# are fixed for this example, the same for every dataset.
COMPLEX_VERTICES = 50_000  # more vertices than this: a complex polygon
# Fixed for this example: 50,000 vertices marks a geometry as
# complex. It sits between the largest geometry left whole (42,387)
# and the BLM surface (229,791), so only the BLM surface crosses it.
PART_VERTICES = 256  # the most vertices of a part
# 256 is the default of gbx_st_subdivide, which has the contract
# of PostGIS ST_Subdivide.
CHIP_RESOLUTION = 8  # the H3 resolution of the chips
# Fixed for this example: res 8 cells are about 0.74 square km.
# The band tolerances below are half a css pixel at each band's
# top zoom (SIMPLIFY_PX).
# Warehouse, one cold run: the 1,028 parts filled with H3 cells in
# 23.4 s; the whole polygon was cancelled after more than 400 s.
WGS84 = 4326

MIN_ZOOM, MAX_ZOOM = 5, 15
BANDS = (0, 1, 2, 3)
# A band covers a run of zoom levels. Band 3 is the original geometry.
BAND_ZOOMS = {0: (5, 7), 1: (8, 10), 2: (11, 13), 3: (14, 15)}

# The simplify tolerance of a band is derived from its top zoom, not set in degrees. The rule: a band's edge is at most `LOD_PX`
# css pixels (Hausdorff distance) from the true one at the zoom where the band is drawn largest (its top zoom; `band_report`
# checks it). A MapLibre vector source draws a tile in 512 css pixels, so one pixel is 360 / (512 * 2^z) degrees of longitude at
# zoom z. A degree of latitude is longer on the screen than a degree of longitude by 1 / cos(latitude), so a pixel north-south is
# that times cos(latitude); the basin is at about 32N (the TX/NM line), and a distance in degrees, in any direction, is measured
# against the north-south pixel, the smaller. At z7: 360 / (512 * 128) * cos(32 deg) = 0.004658 degrees.
# The simplify tolerance is `SIMPLIFY_PX` = half of that pixel: Douglas-Peucker keeps a vertex within the tolerance of the line,
# but a ring it cannot drop (the minimum is a triangle) collapses to its three corners, which can lie up to twice the tolerance
# from the true ring. Measured on the hero's source: a tolerance of 1 px gave 1.86 px at z7; half a pixel gives 0.91.
TILE_PX = 512
LOD_PX = 1.0
SIMPLIFY_PX = 0.5
LOD_LATITUDE = 32.0


def px_degrees(zoom: int, latitude: float = LOD_LATITUDE, tile_px: int = TILE_PX) -> float:
    """One css pixel at `zoom`, in degrees, north-south at `latitude` (the shorter side): 360 / (tile_px * 2^zoom) * cos(latitude)."""
    return 360.0 / (tile_px * 2**zoom) * math.cos(math.radians(latitude))


def band_top_zoom(band: int) -> int:
    """The zoom at which a band draws largest: the last zoom of its run."""
    return BAND_ZOOMS[band][1]


def band_tolerance(band: int, px: float = SIMPLIFY_PX):
    """The simplify tolerance of `band` in degrees: `px` pixels at its top zoom; None for band 3 (the original)."""
    return None if band == BANDS[-1] else px * px_degrees(band_top_zoom(band))


BAND_TOLERANCE = {b: band_tolerance(b) for b in BANDS}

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


class ComplexGeo(ProductGeo):
    """The product functions this module adds to `ProductGeo`: simplify, EWKB, bounds, cut, tessellate."""

    name = "product"

    def simplify(self, g: Column, tolerance: float) -> Column:
        """Douglas-Peucker that keeps every ring: `gbx_st_simplifypreservetopology` (GEOS TopologyPreservingSimplifier).

        The product `st_simplify` is the non-preserving form (its documentation says it can split a polygon or collapse a
        small one to nothing), which drops the holes and islands smaller than the tolerance and turns a stair-step into a
        diagonal. The GeoBrix function takes and gives WKB, so the geometry goes through EWKB, as for `gbx_st_subdivide`.
        """
        return self.from_ewkb(F.call_function("gbx_st_simplifypreservetopology", self.to_ewkb(g), F.lit(tolerance)))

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

    def h3_cell(self, lon: Column, lat: Column, resolution: int) -> Column:
        """The H3 cell (BIGINT) of a point at `resolution`: the product `h3_longlatash3`."""
        return F.call_function("h3_longlatash3", lon, lat, F.lit(resolution))

    def h3_boundary(self, cell: Column) -> Column:
        """The hexagon of an H3 cell as GEOMETRY(4326): the product `h3_boundaryaswkb`."""
        return self.from_wkb(F.call_function("h3_boundaryaswkb", cell), F.lit(WGS84))

    def tessellate(self, wkb: Column, resolution: int) -> Column:
        """`ARRAY<STRUCT<cellid BIGINT, core BOOLEAN, chip BINARY>>`: the cells that cover the geometry, with their chips."""
        return F.call_function("h3_tessellateaswkb", wkb, F.lit(resolution))


COMPLEX = ComplexGeo()


def triage(df, threshold: int = COMPLEX_VERTICES, geo=COMPLEX):
    """The rows of `df` whose `geom` has more than `threshold` vertices, with their count as `vertices`."""
    return df.withColumn("vertices", geo.npoints(F.col("geom"))).where(F.col("vertices") > threshold)


def complex_parts(df, max_vertices: int = PART_VERTICES, geo=COMPLEX):
    """`(asset_id, feature_id, part, geom)`: each row of `df` cut by `gbx_st_subdivide` into parts of at most `max_vertices`.

    `part` counts from 1 for each feature. A part keeps the SRID of the geometry.
    """
    from databricks.labs.gbx.vectorx import functions as vx

    src = df.select("asset_id", "feature_id", geo.to_ewkb(F.col("geom")).alias("ewkb"))
    cut = vx.st_subdivide(src, "ewkb", max_vertices)
    return cut.select("asset_id", "feature_id", "part", geo.from_ewkb(F.col("geom")).alias("geom"))


def complex_chips(parts, resolution: int = CHIP_RESOLUTION, geo=COMPLEX, partitions=None):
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


def _band_geometry(s: Column, geo) -> Column:
    """The simplified geometry `s`, repaired with `st_makevalid` where it is not valid."""
    return F.when(geo.isvalid(s), s).otherwise(geo.makevalid(s))


def lod_bands(df, bands=BANDS, geo=COMPLEX):
    """`(asset_id, feature_id, band, geom)`: every row of `df` once for each band.

    A band simplifies at its tolerance (`BAND_TOLERANCE`: half a pixel at the top zoom of the band) with the topology-preserving
    simplify, which keeps every ring, then repairs with `st_makevalid` where the result is not valid. Band 3 is the geometry as it is.
    A geometry that the simplify reduces to nothing has no row in that band.
    """
    out = None
    for band in bands:
        tol = BAND_TOLERANCE[band]
        if tol is None:
            part = df.select("asset_id", "feature_id", F.lit(band).alias("band"), F.col("geom"))
        else:
            s = df.select("asset_id", "feature_id", geo.simplify(F.col("geom"), tol).alias("s"))
            part = (
                s.where(F.col("s").isNotNull())
                .select("asset_id", "feature_id", F.lit(band).alias("band"), _band_geometry(F.col("s"), geo).alias("geom"))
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


def hausdorff_fn():
    """The Python function behind `hausdorff_udf`: `(a, b)` WKB to the Hausdorff distance, in degrees, between the outlines.

    The outline of a polygon is its rings, of a line the line itself. Both directions are measured at the vertices, each against
    the segments of the other outline (an STRtree, so 230,000 vertices take a moment): that is the discrete Hausdorff distance of
    `shapely.hausdorff_distance`. A ring that is in `a` and not in `b` (dropped) puts its vertices far from `b`, so it counts.
    `b` is None or empty (the whole feature is gone): the diagonal of the box of `a`. `a` None or empty: None.

    Everything is defined inside, so a Spark worker gets it with the pickle and does not need this module.
    """

    def hausdorff(a, b):
        import numpy as np
        import shapely

        def outline(g):
            lines = []
            for part in shapely.get_parts(g):
                if part.geom_type == "Polygon":
                    lines += [part.exterior, *part.interiors]
                elif part.geom_type in ("LineString", "LinearRing"):
                    lines.append(part)
            return lines

        def vertices(lines):
            return np.concatenate([shapely.get_coordinates(x) for x in lines]) if lines else np.empty((0, 2))

        def segments(lines):
            out = []
            for x in lines:
                c = shapely.get_coordinates(x)
                if len(c) > 1:
                    out.append(shapely.linestrings(np.stack([c[:-1], c[1:]], axis=1)))
            return np.concatenate(out) if out else np.empty(0, dtype=object)

        def directed(from_lines, to_lines):
            pts, segs = vertices(from_lines), segments(to_lines)
            if not len(pts) or not len(segs):
                return 0.0
            _, dist = shapely.STRtree(segs).query_nearest(shapely.points(pts), return_distance=True, all_matches=False)
            return float(dist.max()) if len(dist) else 0.0

        if a is None:
            return None
        ga = shapely.from_wkb(bytes(a))
        if ga.is_empty:
            return None
        gb = None if b is None else shapely.from_wkb(bytes(b))
        if gb is None or gb.is_empty:
            x0, y0, x1, y1 = ga.bounds
            return float(math.hypot(x1 - x0, y1 - y0))
        la, lb = outline(ga), outline(gb)
        return max(directed(la, lb), directed(lb, la))

    return hausdorff


def hausdorff_udf():
    """A Spark UDF `(wkb, wkb) -> double` of `hausdorff_fn`."""
    return F.udf(hausdorff_fn(), DoubleType())


BandReport = namedtuple("BandReport", "band rows repaired dropped hausdorff_px worst")


def band_report(df, bands=BANDS, geo=COMPLEX):
    """`[BandReport(band, rows, repaired, dropped, hausdorff_px, worst)]`, one for each band.

    `rows` is the rows of `df`; `repaired` those whose simplified geometry was not valid and needed `st_makevalid`; `dropped` those
    the simplify reduced to nothing. `hausdorff_px` is the largest Hausdorff distance from the band's geometry (as `lod_bands`
    makes it) to the original, in pixels at the top zoom of the band (`px_degrees`), and `worst` the `feature_id` that has it.
    Band 3 is the original: 0 pixels, and `repaired` counts the invalid rows.
    """
    haus = hausdorff_udf()
    out = []
    for band in bands:
        tol = BAND_TOLERANCE[band]
        g = F.col("geom") if tol is None else geo.simplify(F.col("geom"), tol)
        s = df.select("feature_id", F.col("geom").alias("orig"), g.alias("s"))
        gone = F.col("s").isNull() | ~(geo.npoints(F.col("s")) > 0)
        fixed = _band_geometry(F.col("s"), geo)
        t = s.select(
            "feature_id",
            gone.alias("gone"),
            (~gone & ~geo.isvalid(F.col("s"))).alias("bad"),
            (F.lit(0.0) if tol is None else haus(geo.to_wkb(F.col("orig")), geo.to_wkb(fixed))).alias("d"),
        )
        row = t.agg(
            F.count("*").alias("rows"),
            F.sum(F.col("bad").cast("int")).alias("repaired"),
            F.sum(F.col("gone").cast("int")).alias("dropped"),
            F.max("d").alias("d"),
            F.max_by("feature_id", "d").alias("worst"),
        ).collect()[0]
        px = (row.d or 0.0) / px_degrees(band_top_zoom(band))
        out.append(BandReport(band, row.rows, row.repaired or 0, row.dropped or 0, px, row.worst))
    return out


def lod_violations(report, limit: float = LOD_PX):
    """The bands of a `band_report` whose geometry lies more than `limit` pixels from the original, as messages (empty when none do)."""
    return [
        f"band {r.band} lies {r.hausdorff_px:.2f} px from the original at z{band_top_zoom(r.band)} (limit {limit:g} px, feature {r.worst}); "
        f"its tolerance is {BAND_TOLERANCE[r.band]} degrees"
        for r in report
        if r.hausdorff_px > limit * (1 + 1e-6)
    ]


def tile_margin(zoom: int, buffer: int = 64, extent: int = 4096) -> float:
    """The width in degrees of the buffer a tile of `zoom` keeps beyond its edge, a little over (the pyramid's clip box)."""
    return 360.0 / 2**zoom * buffer / extent * 1.05


def cells(df, zoom: int = CELL_ZOOM, geo=COMPLEX, margin: float = 0.0):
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
