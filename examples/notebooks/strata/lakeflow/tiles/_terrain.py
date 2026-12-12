"""Terrain from the 3DEP DEM for the 3D map: terrain-RGB tiles.

Pure frame builders and checks over GeoBrix functions, so a host test runs them; `terrain_task.py` runs them on Databricks.

Terrain tiles (`terrain`): one tileset of PNG terrain-RGB tiles (`encoding="terrain-rgb"`, the `mapbox` encoding of a map
client), in its own tile table `tiles_terrain`: a GeoBrix tile table holds one kind of tile, and a table of terrain tiles is not
one of imagery tiles even when both are PNG. The zooms:

| zooms | covers | why |
|---|---|---|
| 8-11 | the whole basin | a fly-in from the basin to a lease never loses the terrain |
| 12-14 | each preset lease and 10 km around it | a pitched, rotated camera over the escarpment sees the ground 10 km out |

z14 is the last zoom: a 10 m DEM has a pixel about 10 m wide, and a z14 tile pixel is 8.1 m at this latitude (256 px over 2.07 km),
so z14 already draws a little finer than the data. A zoom above it would only enlarge pixels.
"""

import math
from collections import namedtuple

from pyspark.sql import functions as F
from tiles._raster import TERRAIN_ENCODING, TERRAIN_TABLE, Job  # noqa: F401 (TERRAIN_TABLE is re-exported)

ENCODING = TERRAIN_ENCODING
TERRAIN_TILESET = "terrain"
BASIN_ZOOMS = (8, 11)
LEASE_ZOOMS = (12, 14)
LEASE_MARGIN_M = 10_000.0
PARENT_ZOOM = 11  # a job renders the tiles of one z11 tile, from the window of that tile
LOW_RES_M = 100.0  # the pixel size the low zooms read the whole DEM at (an overview): the whole DEM at 100 m is 20 MB
TILE_SIZE = 256
DEM_CRS = "EPSG:26913"
ATTRIBUTION = "USGS 3D Elevation Program"


# --- the area of the detailed zooms -------------------------------------------------------------------------------------------


def lease_zone(aoi_wkts, margin_m=LEASE_MARGIN_M, crs=DEM_CRS):
    """The detailed-zoom area of each lease: the lease's box in `crs` grown by `margin_m` on every side, as a polygon in EPSG:4326.

    A square margin, not a round one: a pitched, rotated camera sees a box of ground, and a box makes whole tiles.
    """
    import pyproj
    from shapely import wkt as shp_wkt
    from shapely.geometry import box
    from shapely.ops import transform as shp_transform

    to_utm = pyproj.Transformer.from_crs("EPSG:4326", crs, always_xy=True).transform
    to_ll = pyproj.Transformer.from_crs(crs, "EPSG:4326", always_xy=True).transform
    out = []
    for w in aoi_wkts:
        minx, miny, maxx, maxy = shp_transform(to_utm, shp_wkt.loads(w)).bounds
        out.append(shp_transform(to_ll, box(minx - margin_m, miny - margin_m, maxx + margin_m, maxy + margin_m)))
    return out


def tile_keys(zone_polys, zmin, zmax):
    """The `(z, x, y)` of every web tile of the zooms `zmin` to `zmax` that meets a polygon (EPSG:4326) of `zone_polys`."""
    import morecantile
    from shapely.geometry import box

    tms = morecantile.tms.get("WebMercatorQuad")
    keys = set()
    for poly in zone_polys:
        for z in range(zmin, zmax + 1):
            for t in tms.tiles(*poly.bounds, [z]):
                if box(*tms.bounds(t)).intersects(poly):
                    keys.add((t.z, t.x, t.y))
    return keys


def pixel_m(z, lat=32.0, size=TILE_SIZE):
    """The width of a pixel of a web tile of zoom `z` at latitude `lat`, in metres."""
    return 40075016.686 * math.cos(math.radians(lat)) / (size * 2**z)


def window_job(path, parent, z, buffer_zoom=14):
    """The job of zoom `z` for the tile `parent` (a morecantile Tile): its window plus a margin of one z14 tile, and the parent as owner.

    The window is read at the pixel size of the zoom (`gbx_rst_fromfile` takes the coarsest overview of the DEM that is still as fine as
    that), so a z11 tile reads the 40 m overview and not the 10 m pixels it would throw away; from z13 down to the DEM's own 10 m it is full size.
    """
    import morecantile
    from shapely.geometry import box

    tms = morecantile.tms.get("WebMercatorQuad")
    t = tms.bounds(morecantile.Tile(0, 0, buffer_zoom))
    margin = max(t.right - t.left, t.top - t.bottom)
    b = tms.bounds(parent)
    geom = box(b.left - margin, b.bottom - margin, b.right + margin, b.top + margin).wkt
    return Job(path, z, z, geom, float(round(pixel_m(z), 3)), (parent.z, parent.x, parent.y))


def zoom_jobs(path, z, bounds_4326, zone_polys):
    """The jobs that render zoom `z`.

    Zooms below the parent zoom read the whole DEM at `LOW_RES_M` (one job, from an overview). From the parent zoom up, a
    job reads the window of one parent tile (z11) and keeps its own tiles: every parent tile of the basin for z11, and the
    parent tiles that meet a lease zone for z12 and above (the tiles outside the zone are then dropped by `zone_filter`).
    """
    import morecantile
    from shapely.geometry import box

    if z < PARENT_ZOOM:
        return [Job(path, z, z, None, float(LOW_RES_M), None)]
    tms = morecantile.tms.get("WebMercatorQuad")
    parents = list(tms.tiles(*bounds_4326, [PARENT_ZOOM]))
    if z > PARENT_ZOOM:
        parents = [t for t in parents if any(box(*tms.bounds(t)).intersects(p) for p in zone_polys)]
    return [window_job(path, t, z) for t in parents]


def terrain_frame(spark, jobs, zone_keys, encoding=ENCODING, fmt="PNG", size=TILE_SIZE, resampling="bilinear"):
    """`(z, x, y, bytes)` of the terrain tiles of the jobs, with the tiles above the basin zooms cut to the lease zones.

    A job is a row and the rows are spread by a column (the only way to get a task for each on Serverless). A window is opened
    as a virtual tile, so only its blocks are read. `zone_keys` is the set of `(z, x, y)` the detailed zooms keep.
    """
    from databricks.labs.gbx.rasterx import functions as rx

    jobs = [j if isinstance(j, Job) else Job(*j) for j in jobs]
    schema = "job string, path string, geom string, zmin int, zmax int, pz int, px int, py int"
    parts = []
    for res in sorted({j.res for j in jobs}, key=lambda r: (r is not None, r or 0.0)):
        rows = [(f"{i}", j.path, j.geom, int(j.zmin), int(j.zmax), *(j.owner if j.owner else (None, None, None))) for i, j in enumerate(jobs) if j.res == res]
        df = spark.createDataFrame(rows, schema).repartition(len(rows), "job")
        df = df.withColumn("tile", rx.rst_fromfile(F.col("path"), None, F.col("geom"), "EPSG:4326", res))
        out = rx.rst_terrainpyramid(df, "tile", "zmin", "zmax", encoding, fmt, size, resampling)
        parts.append(out.where(F.expr("pz IS NULL OR (z >= pz AND shiftright(x, z - pz) = px AND shiftright(y, z - pz) = py)")).select("z", "x", "y", "bytes"))
    frame = parts[0]
    for p in parts[1:]:
        frame = frame.unionByName(p)
    return zone_filter(spark, frame, zone_keys)


def zone_filter(spark, frame, zone_keys, first_zone_zoom=LEASE_ZOOMS[0]):
    """`frame` with the tiles from `first_zone_zoom` up kept only where `(z, x, y)` is in `zone_keys`; lower zooms stay whole."""
    if not zone_keys:
        return frame.where(F.col("z") < first_zone_zoom)
    keys = spark.createDataFrame(sorted(zone_keys), "z int, x int, y int")
    return frame.where(F.col("z") < first_zone_zoom).unionByName(frame.where(F.col("z") >= first_zone_zoom).join(keys, ["z", "x", "y"], "left_semi"))


def write_terrain(spark, frame, table, first, tileset=TERRAIN_TILESET, metadata=None):
    """Append `frame` (`z`, `x`, `y`, `bytes`) to the terrain tile table as the tileset; `first` replaces what the tileset had.

    A new table is created. In an existing one the tileset's old tiles are deleted first (an `append` refuses a key that exists).
    """
    import re

    from databricks.labs.gbx.tiles.functions import gbx_tiles_write

    if not re.fullmatch(r"[a-z0-9_]+", tileset):
        raise ValueError(f"tileset {tileset!r} is not a plain name. Fix: use lower-case letters, digits and underscores.")
    df = frame.withColumn("tileset", F.lit(tileset))
    exists = spark.catalog.tableExists(table)
    if first and exists:
        spark.sql(f"DELETE FROM {table} WHERE tileset = '{tileset}'")
    mode = "append" if exists else "overwrite"
    return gbx_tiles_write(df, table, mode=mode, tileset_col="tileset", payload_col="bytes", tile_type="png", metadata=metadata, encoding=ENCODING)


# --- the checks ----------------------------------------------------------------------------------------------------------------

# Terrain-RGB packs a height in 0.1 m steps, so a decoded height is within 0.05 m of the height that was encoded. On top of that
# the tile pixel is a bilinear warp of the DEM, which GDAL works out with an approximate transformer (0.125 px): a few mm on
# the ground of the leases. 0.1 m is two half-steps; the dev run's largest difference of 96 points was 0.057 m (median 0.027 m).
# A point that disagrees by more than this is a defect, not noise.
HEIGHT_TOLERANCE_M = 0.1
# A tile of a zoom coarser than the DEM is an average of a patch of it: its mean agrees with the DEM's mean over the same ground
# to within this many metres (sampling a patch with a grid is not averaging it; the dev run's largest difference of 12 tiles was 0.15 m).
COARSE_MEAN_TOLERANCE_M = 0.5
DECODE_MIN_SHARE = 0.99  # of the sampled pixels within HEIGHT_TOLERANCE_M


def tile_pixel_centres(z, x, y, size, picks):
    """EPSG:3857 `(x, y)` of the centres of the pixels `picks` (a list of `(col, row)`) of web tile `(z, x, y)` of `size` pixels."""
    import morecantile

    b = morecantile.tms.get("WebMercatorQuad").xy_bounds(morecantile.Tile(x, y, z))
    step = (b.right - b.left) / size
    return [(b.left + (c + 0.5) * step, b.top - (r + 0.5) * step) for c, r in picks]


def _read_points(path, points, crs, overview_level, mode):
    """The DEM value at each `(x, y)` of `points` (in `crs`): `bilinear` between the four pixel centres around it, or the `nearest` pixel's.

    `overview_level` opens an overview of the file (0 is the first, factor 2) so a set traced from an overview is read from it. Read
    with rasterio and numpy, so it shares nothing with the GeoBrix function it checks. A point with a NoData pixel around it gives NaN.
    """
    import numpy as np
    import pyproj
    import rasterio
    from rasterio.windows import Window

    out = []
    with rasterio.open(path, **({} if overview_level is None else {"overview_level": overview_level})) as d:
        tr = pyproj.Transformer.from_crs(crs, d.crs, always_xy=True).transform
        nodata = d.nodata
        for px, py in points:
            x, y = tr(px, py)
            col, row = (~d.transform) * (x, y)
            if mode == "nearest":
                c0, r0, n = int(math.floor(col)), int(math.floor(row)), 1
            else:
                c0, r0, n = int(math.floor(col - 0.5)), int(math.floor(row - 0.5)), 2
            a = d.read(1, window=Window(c0, r0, n, n), boundless=True, fill_value=nodata if nodata is not None else np.nan).astype("float64")
            bad = (a == nodata) if nodata is not None else np.isnan(a)
            if bad.any():
                out.append(float("nan"))
            elif mode == "nearest":
                out.append(float(a[0, 0]))
            else:
                fx, fy = (col - 0.5) - c0, (row - 0.5) - r0
                out.append(float(a[0, 0] * (1 - fx) * (1 - fy) + a[0, 1] * fx * (1 - fy) + a[1, 0] * (1 - fx) * fy + a[1, 1] * fx * fy))
    return out


def dem_bilinear(path, points, crs="EPSG:3857", overview_level=None):
    """The DEM height at each `(x, y)` of `points` (in `crs`), by bilinear interpolation between the four pixel centres around it."""
    return _read_points(path, points, crs, overview_level, "bilinear")


def dem_nearest(path, points, crs="EPSG:4326", overview_level=None):
    """The height of the DEM pixel that holds each `(x, y)` of `points` (in `crs`)."""
    return _read_points(path, points, crs, overview_level, "nearest")


def compare_heights(decoded, truth, tolerance=HEIGHT_TOLERANCE_M, min_share=DECODE_MIN_SHARE):
    """`(ok, report)`: whether at least `min_share` of the decoded heights are within `tolerance` of `truth`.

    A pair with a NaN on either side is not counted. The report has the count, the share within the tolerance, the median and
    the largest absolute difference. Pure, so a test can hand it heights that must fail.
    """
    import numpy as np

    d, t = np.asarray(decoded, dtype="float64"), np.asarray(truth, dtype="float64")
    keep = ~(np.isnan(d) | np.isnan(t))
    diff = np.abs(d[keep] - t[keep])
    if diff.size == 0:
        return False, {"n": 0, "share": 0.0, "median": float("nan"), "max": float("nan")}
    share = float((diff <= tolerance).mean())
    return share >= min_share, {"n": int(diff.size), "share": share, "median": float(np.median(diff)), "max": float(diff.max())}


def expected_terrain_keys(bounds_4326, outline, zone_polys):
    """`{z: set((z, x, y))}`: the tiles the terrain tileset has, that meet the DEM's outline (basin zooms) or also a lease zone."""
    import morecantile
    from shapely.geometry import box

    tms = morecantile.tms.get("WebMercatorQuad")
    out = {}
    for z in range(BASIN_ZOOMS[0], LEASE_ZOOMS[1] + 1):
        keys = {(t.z, t.x, t.y) for t in tms.tiles(*bounds_4326, [z]) if box(*tms.bounds(t)).intersects(outline)}
        if z >= LEASE_ZOOMS[0]:
            zone = tile_keys(zone_polys, z, z)
            keys &= zone
        out[z] = keys
    return out


def _dem_tile_values(path, z, x, y, max_side=1500):
    """The valid DEM heights over the ground of web tile `(z, x, y)`, as a 1-D array: read decimated (the COG's overviews, averaged),
    masked to the tile, NoData left out. Read with rasterio and numpy, so it shares nothing with the GeoBrix render it checks."""
    import morecantile
    import numpy as np
    import pyproj
    import rasterio
    from rasterio.enums import Resampling
    from rasterio.features import geometry_mask
    from rasterio.windows import Window
    from shapely.geometry import box
    from shapely.ops import transform as shp_transform

    b = morecantile.tms.get("WebMercatorQuad").xy_bounds(morecantile.Tile(x, y, z))
    with rasterio.open(path) as d:
        tr = pyproj.Transformer.from_crs("EPSG:3857", d.crs, always_xy=True).transform
        poly = shp_transform(tr, box(b.left, b.bottom, b.right, b.top).segmentize((b.right - b.left) / 16))
        minx, miny, maxx, maxy = poly.bounds
        c0, r0 = ~d.transform * (minx, maxy)
        c1, r1 = ~d.transform * (maxx, miny)
        c0, r0, c1, r1 = int(max(0, math.floor(c0))), int(max(0, math.floor(r0))), int(min(d.width, math.ceil(c1))), int(min(d.height, math.ceil(r1)))
        w, h = c1 - c0, r1 - r0
        if w <= 0 or h <= 0:
            return np.zeros(0)
        scale = max(1.0, max(w, h) / max_side)
        ow, oh = max(1, int(w / scale)), max(1, int(h / scale))
        a = d.read(1, window=Window(c0, r0, w, h), out_shape=(oh, ow), resampling=Resampling.average).astype("float64")
        tf = d.transform * rasterio.Affine.translation(c0, r0) * rasterio.Affine.scale(w / ow, h / oh)
        inside = geometry_mask([poly], out_shape=a.shape, transform=tf, invert=True)
        ok = inside & ~np.isnan(a)
        if d.nodata is not None:
            ok &= a != d.nodata
        return a[ok]


def dem_tile_mean(path, z, x, y, max_side=1500):
    """The mean DEM height over the ground of web tile `(z, x, y)` (see `_dem_tile_values`)."""
    return float(_dem_tile_values(path, z, x, y, max_side).mean())


def dem_tile_has_height(path, z, x, y):
    """Whether the DEM has a valid height anywhere in web tile `(z, x, y)`: a tile with none is empty, and has no row in a tile table."""
    return bool(_dem_tile_values(path, z, x, y).size)

