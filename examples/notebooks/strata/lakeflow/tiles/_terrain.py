"""Terrain from the 3DEP DEM for the 3D map: terrain-RGB tiles, a viewshed, contours and bands, and the area products.

Pure frame builders and checks over GeoBrix functions, so a host test runs them; `terrain_task.py` runs them on Databricks.

Viewshed (`viewshed`): what a proposed pad can be seen from, by `gbx_rst_viewshed` on the DEM. See `PAD`.

Terrain tiles (`terrain`): one tileset of PNG terrain-RGB tiles (`encoding="terrain-rgb"`, the `mapbox` encoding of a map
client), in its own tile table `tiles_terrain`: a GeoBrix tile table holds one kind of tile, and a table of terrain tiles is not
one of imagery tiles even when both are PNG. The zooms:

| zooms | covers | why |
|---|---|---|
| 8-11 | the whole basin | a fly-in from the basin to a lease never loses the terrain |
| 12-14 | each preset lease and 10 km around it | a pitched, rotated camera over the escarpment lease sees the ground 10 km out |

z14 is the last zoom: a 10 m DEM has a pixel about 10 m wide, and a z14 tile pixel is 8.1 m at this latitude (256 px over 2.07 km),
so z14 already draws a little finer than the data. A zoom above it would only enlarge pixels.
"""

import math
from collections import namedtuple

from pyspark.sql import functions as F
from tiles._raster import TERRAIN_ENCODING, TERRAIN_TABLE, Job, retried  # noqa: F401 (TERRAIN_TABLE is re-exported)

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
        # a window with an owner renders only the tiles under it (its margin's tiles are the neighbours' own); one with none, every tile
        out = rx.rst_terrainpyramid(df, "tile", "zmin", "zmax", encoding, fmt, size, resampling, None, None, "pz", "px", "py")
        parts.append(out.select("z", "x", "y", "bytes"))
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
        retried(lambda: spark.sql(f"DELETE FROM {table} WHERE tileset = '{tileset}'"), f"the delete of {tileset}")
    mode = "append" if exists else "overwrite"
    return gbx_tiles_write(df, table, mode=mode, tileset_col="tileset", payload_col="bytes", tile_type="png", metadata=metadata, encoding=ENCODING)


# --- the checks ----------------------------------------------------------------------------------------------------------------

# Terrain-RGB packs a height in 0.1 m steps, so a decoded height is within 0.05 m of the height that was encoded. On top of that
# the tile pixel is a bilinear warp of the DEM, which GDAL works out with an approximate transformer (0.125 px): a few mm on
# the ground of the leases. 0.1 m is two half-steps: a point that disagrees by more than this is a defect, not noise.
HEIGHT_TOLERANCE_M = 0.1
# A tile of a zoom coarser than the DEM is an average of a patch of it: its mean agrees with the DEM's mean over the same ground
# to within this many metres (sampling a patch with a grid is not averaging it).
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


# --- the viewshed ----------------------------------------------------------------------------------------------------------------

# One proposed pad on the escarpment lease. It stands on the upper bench north of the river bend (854 m), where the mean grade over 130 m
# is 3.4% (gentle enough for a pad), 131 m from a lease road and more than 300 m from any existing well or tank, so it is off every
# existing pad. Of the 60 points of the lease that meet those rules which were tried, it is one of the three with the widest view (31% of
# the 10 km window), and the breaks and the river banks close it in places, so the viewshed is a pattern, not a blob, and a point
# behind a ridge exists.
PAD = {"pad_id": "escarpment_pad_1", "aoi_name": "escarpment", "lon": -103.8507, "lat": 31.9011}
# 10 m: the tallest thing that stands on a producing pad, a flare stack or a tank battery (a drilling rig mast is 40 m or more and
# sees further, so 10 m is the cautious end for "what can see this pad"). The viewer is 1.6 m above the ground: a person or a vehicle.
OBSERVER_HEIGHT_M = 10.0
TARGET_HEIGHT_M = 1.6
OBSERVER_CONTROL_HEIGHT_M = 2.0  # a lower structure: the check that the height changes the viewshed
RADIUS_KM = 10.0  # the same 10 km as the margin of the terrain tiles: the viewshed lies inside the terrain a camera can see
# The control points of the check. The ridge point is 2 km north-north-west of the pad, behind a rise of the breaks that stands 18 m
# above the line of sight; the clear point is 1.5 km east on the flat of the bench, with the line of sight clear all the way.
RIDGE_POINT = (-103.85415, 31.9189)
CLEAR_POINT = (-103.83511, 31.89861)
VIEWSHED_TILESET = "viewshed"
VIEWSHED_ZOOMS = (8, 14)
VIEWSHED_RGB = (94, 129, 255)  # one colour: blue-violet (the slope overlay is coral)
VIEWSHED_ALPHA = 150
AREA_TOLERANCE = 0.001  # the polygons trace the pixel edges, so their area is the pixels' to within float rounding: 0.1%
RIDGE_MARGIN_M = 10.0  # the ridge point must be hidden by at least this much terrain above the line of sight


def pad_wkt(pad=PAD):
    return f"POINT({pad['lon']} {pad['lat']})"


def pad_window_wkt(pad=PAD, radius_km=RADIUS_KM, crs=DEM_CRS, pixels=2):
    """The window of the DEM the viewshed reads: the pad's `radius_km` square plus `pixels` of 10 m, as a polygon in EPSG:4326."""
    import pyproj
    from shapely.geometry import box
    from shapely.ops import transform as shp_transform

    to_utm = pyproj.Transformer.from_crs("EPSG:4326", crs, always_xy=True).transform
    to_ll = pyproj.Transformer.from_crs(crs, "EPSG:4326", always_xy=True).transform
    x, y = to_utm(pad["lon"], pad["lat"])
    r = radius_km * 1000.0 + pixels * 10.0
    return shp_transform(to_ll, box(x - r, y - r, x + r, y + r)).wkt


def viewshed_color_table(rgb=VIEWSHED_RGB, alpha=VIEWSHED_ALPHA):
    """The `gdaldem` colour table of the viewshed overlay for `gbx_rst_color_relief`: 255 (visible) is one colour, 0 and NoData are clear.

    The colour of a clear pixel is the same, so the resampling of a low zoom does not fringe."""
    c = " ".join(str(v) for v in rgb)
    return "\n".join([f"nv {c} 0", f"0 {c} 0", f"254 {c} 0", f"255 {c} {alpha}"])


def dem_window_values(path, xs, ys):
    """Bilinear DEM heights at UTM points `xs`, `ys` (arrays, the DEM's CRS), read as one window with rasterio and numpy."""
    import numpy as np
    import rasterio
    from rasterio.windows import Window

    with rasterio.open(path) as d:
        cols, rows = (~d.transform) * (np.asarray(xs), np.asarray(ys))
        c0, r0 = int(np.floor(cols.min() - 0.5)), int(np.floor(rows.min() - 0.5))
        c1, r1 = int(np.floor(cols.max() - 0.5)) + 2, int(np.floor(rows.max() - 0.5)) + 2
        a = d.read(1, window=Window(c0, r0, c1 - c0 + 1, r1 - r0 + 1), boundless=True, fill_value=np.nan).astype("float64")
        if d.nodata is not None:
            a[a == d.nodata] = np.nan
    fc, fr = cols - 0.5 - c0, rows - 0.5 - r0
    ic, ir = np.floor(fc).astype(int), np.floor(fr).astype(int)
    wx, wy = fc - ic, fr - ir
    return a[ir, ic] * (1 - wx) * (1 - wy) + a[ir, ic + 1] * wx * (1 - wy) + a[ir + 1, ic] * (1 - wx) * wy + a[ir + 1, ic + 1] * wx * wy


EARTH_RADIUS_M = 6378137.0
CURVATURE_COEFF = 0.85714  # GDAL's viewshed: ground at distance d from the observer is lowered by CURVATURE_COEFF * d^2 / (2 R)


def line_of_sight_margin(path, observer, target, observer_height, target_height, step_m=5.0, crs=DEM_CRS):
    """How far the terrain between an observer and a target rises above (positive) or stays below (negative) the straight line of sight, in metres.

    `observer` and `target` are `(lon, lat)`; the heights are above the ground. The line runs from the observer's eyes to the target's
    top, and the terrain is the DEM sampled every `step_m` between them. Plain numpy and rasterio, nothing shared with GDAL's viewshed
    that it checks. The ground at distance d from the observer is lowered by `CURVATURE_COEFF * d^2 / (2 R)`, the correction GDAL's
    viewshed applies (0.42 m at 2.5 km, 0.15 m at 1.5 km), so the two methods judge the same ground. The largest margin along the line
    is returned.
    """
    import numpy as np
    import pyproj

    to_utm = pyproj.Transformer.from_crs("EPSG:4326", crs, always_xy=True).transform
    (x0, y0), (x1, y1) = to_utm(*observer), to_utm(*target)
    n = max(3, int(math.hypot(x1 - x0, y1 - y0) / step_m))
    t = np.linspace(0.0, 1.0, n + 1)
    z = dem_window_values(path, x0 + (x1 - x0) * t, y0 + (y1 - y0) * t)
    dist = math.hypot(x1 - x0, y1 - y0) * t
    z = z - CURVATURE_COEFF * dist**2 / (2 * EARTH_RADIUS_M)
    line = (z[0] + observer_height) + ((z[-1] + target_height) - (z[0] + observer_height)) * t
    return float(np.nanmax((z - line)[1:-1]))


def areas_agree(raster_acres, polygon_acres, tolerance=AREA_TOLERANCE):
    """`(ok, relative difference)`: the polygons' area against the raster's visible area. Zero visible area on either side is not agreement."""
    if raster_acres <= 0 or polygon_acres <= 0:
        return False, float("inf")
    diff = abs(polygon_acres - raster_acres) / raster_acres
    return diff <= tolerance, diff


# --- contours and isobands --------------------------------------------------------------------------------------------------------

# Two detail levels, as two sets of the same tables:
#
# | scope | area | read at | contours | isobands |
# |---|---|---|---|---|
# | `lease` | each preset lease and 10 km around it (the terrain zone) | 10 m | every 10 m | every 50 m, 800 to 2000 m |
# | `basin` | the whole DEM, in 40 km cells | 40 m (contours), 80 m (isobands) | every 50 m | every 200 m, 600 to 2800 m |
#
# The read size is an overview of the DEM COG (`gbx_rst_fromfile` reads the coarsest overview that is still as fine as asked), so a
# basin cell is 1,000 pixels square (contours) or 500 (isobands): far under the 64 MiB a Serverless task decodes.
LEASE_RES_M = 10.0
BASIN_CONTOUR_RES_M = 40.0
BASIN_ISOBAND_RES_M = 80.0
BASIN_CELL_M = 40_000.0  # the cells are laid on the DEM's own grid, from its top-left corner, so each is a whole number of pixels of every overview
LEASE_CONTOUR_INTERVAL_M = 10.0
BASIN_CONTOUR_INTERVAL_M = 50.0
INDEX_EVERY = 5  # every 5th contour is a major (index) contour: 50 m of the 10 m set, 250 m of the 50 m set
LEASE_BREAKS = tuple(float(v) for v in range(800, 2001, 50))
BASIN_BREAKS = tuple(float(v) for v in range(600, 2801, 200))
CONTOURS_TILESET = "contours"
VERTEX_SAMPLE = 300  # contour lines sampled by the check of each set
VERTEX_TOLERANCE_M = 0.5  # an interior vertex lies on a cell edge, where the DEM's bilinear surface is the line's level to within rounding

# A window of the DEM to trace: the area it belongs to, the scope (`lease` or `basin`), the DEM file, the window polygon (WKT) with its CRS,
# and the pixel size to read it at.
# `clip` is `"x0,y0,x1,y1"`, the cell's own box in the DEM's CRS: the contour lines of a window are cut to it (None: not cut).
Cell = namedtuple("Cell", "area scope path geom crs res clip", defaults=(None,))

# The MVT layers of the `contours` tileset. `bands`: (first zoom, last zoom, st_simplify tolerance in degrees). A tolerance is half
# a pixel of the band's lowest zoom or less: 0.002 degrees is 190 m (a z9 pixel is 260 m), 0.0006 is 55 m (z11: 65 m), 0.0001 is 9 m (z14: 8 m).
MvtLayer = namedtuple("MvtLayer", "name table scope interval bands kind")
MVT_LAYERS = (
    MvtLayer("contour_50m", "contours", "basin", BASIN_CONTOUR_INTERVAL_M, ((8, 9, 0.002), (10, 11, 0.0006), (12, 14, 0.0001)), "line"),
    MvtLayer("contour_10m", "contours", "lease", LEASE_CONTOUR_INTERVAL_M, ((12, 13, 0.0001), (14, 14, 0.00004)), "line"),
    MvtLayer("isoband_200m", "isobands", "basin", 200.0, ((8, 9, 0.002), (10, 11, 0.0006), (12, 14, 0.0001)), "polygon"),
    MvtLayer("isoband_50m", "isobands", "lease", 50.0, ((12, 13, 0.0001), (14, 14, 0.00004)), "polygon"),
)


def dem_grid(path):
    """`(left, top, width, height, res)` of the DEM file: its top-left corner in its CRS, its size in pixels and its pixel size."""
    import rasterio

    with rasterio.open(path) as d:
        return d.bounds.left, d.bounds.top, d.width, d.height, abs(d.transform.a)


def basin_cells(path, cell_m=BASIN_CELL_M, overlap_m=0.0):
    """`[(col, row, wkt)]`: the cells of `cell_m` metres that tile the DEM from its top-left corner, each grown by `overlap_m` on every side.

    The polygons are in the DEM's CRS. A cell starts and ends on a pixel edge of the DEM and of every overview of it (the cell size is a
    multiple of 80 m), so neighbours meet exactly; the overlap, one pixel of the overview that is read, lets a contour line cross the join.
    """
    from shapely.geometry import box

    left, top, w, h, res = dem_grid(path)
    right, bottom = left + w * res, top - h * res
    out = []
    nx, ny = int(math.ceil((right - left) / cell_m)), int(math.ceil((top - bottom) / cell_m))
    for j in range(ny):
        for i in range(nx):
            x0, y1 = left + i * cell_m, top - j * cell_m
            out.append((i, j, box(max(left, x0 - overlap_m), max(bottom, y1 - cell_m - overlap_m), min(right, x0 + cell_m + overlap_m), min(top, y1 + overlap_m)).wkt))
    return out


def _box_text(wkt):
    from shapely import wkt as shp_wkt

    return ",".join(repr(float(v)) for v in shp_wkt.loads(wkt).bounds)


def contour_cells(path, zones, cell_m=BASIN_CELL_M):
    """The windows the contours are traced in: one for each lease zone at 10 m, and the basin's cells at 40 m.

    A basin cell is traced with one pixel of overlap, so a line can cross a join, and its lines are then cut to the cell's own
    box, which the cells share with no overlap: each stretch of a line is in one cell only. `zones` is `{area: polygon in EPSG:4326}`.
    """
    cells = [Cell(area, "lease", path, poly.wkt, "EPSG:4326", LEASE_RES_M) for area, poly in zones.items()]
    grown = basin_cells(path, cell_m=cell_m, overlap_m=BASIN_CONTOUR_RES_M)
    own = {(i, j): wkt for i, j, wkt in basin_cells(path, cell_m=cell_m)}
    cells += [Cell(f"basin_{i}_{j}", "basin", path, wkt, DEM_CRS, BASIN_CONTOUR_RES_M, _box_text(own[(i, j)])) for i, j, wkt in grown]
    return cells


def isoband_cells(path, zones):
    """The windows the isobands are traced in: one for each lease zone at 10 m, and the basin's cells at 80 m (no overlap: polygons tile)."""
    cells = [Cell(area, "lease", path, poly.wkt, "EPSG:4326", LEASE_RES_M) for area, poly in zones.items()]
    cells += [Cell(f"basin_{i}_{j}", "basin", path, wkt, DEM_CRS, BASIN_ISOBAND_RES_M) for i, j, wkt in basin_cells(path)]
    return cells


def _cells_frame(spark, cells, make):
    """Union of `make(df, crs, res)` over the cells grouped by window CRS and read size; each cell is a row, spread by a column."""
    from databricks.labs.gbx.rasterx import functions as rx

    out = None
    for crs, res in sorted({(c.crs, c.res) for c in cells}):
        rows = [(f"{c.area}", c.scope, c.path, c.geom, c.clip) for c in cells if (c.crs, c.res) == (crs, res)]
        df = spark.createDataFrame(rows, "area string, scope string, path string, geom string, clip string").repartition(len(rows), "area")
        df = df.withColumn("tile", rx.rst_fromfile(F.col("path"), None, F.col("geom"), crs, res))
        part = make(df)
        out = part if out is None else out.unionByName(part)
    return out


def clip_lines_udf():
    """A pandas UDF `(line WKB, "x0,y0,x1,y1" or NULL) -> array<WKB>`: the line cut to the box (`shapely.clip_by_rect`), as the
    line strings of the stretches inside it; a line with no box is kept whole."""
    import types

    import pandas as pd
    from pyspark.sql.functions import pandas_udf
    from pyspark.sql.types import ArrayType, BinaryType

    # a worker has no `tiles` module: ship the function's code with its own imports, not a reference to this module
    clip_one = types.FunctionType(clip_line.__code__, {"__builtins__": __builtins__}, "clip_line")

    @pandas_udf(ArrayType(BinaryType()))
    def clip(wkb: pd.Series, box: pd.Series) -> pd.Series:
        return pd.Series([clip_one(b, w) for b, w in zip(wkb, box)])

    return clip


def clip_line(wkb, box):
    """`[WKB]` of the stretches of the line `wkb` inside `box` (`"x0,y0,x1,y1"`; None keeps the line whole). Pure shapely."""
    import shapely

    if wkb is None:
        return []  # a cell that gave no line (its marker row): nothing to cut
    if box is None:
        return [bytes(wkb)]
    x0, y0, x1, y1 = (float(v) for v in box.split(","))
    cut = shapely.clip_by_rect(shapely.from_wkb(bytes(wkb)), x0, y0, x1, y1)
    parts = list(getattr(cut, "geoms", [cut]))
    return [bytes(shapely.to_wkb(g)) for g in parts if g.geom_type == "LineString" and g.length > 0]


def inside_box(bounds, box, tolerance=0.5):
    """Whether `bounds` (minx, miny, maxx, maxy) lies inside `box` (x0, y0, x1, y1), to within `tolerance` (the 4326 round trip)."""
    return bounds[0] >= box[0] - tolerance and bounds[1] >= box[1] - tolerance and bounds[2] <= box[2] + tolerance and bounds[3] <= box[3] + tolerance


def join_strips(boxes, width):
    """`[(x0, y0, x1, y1)]`: the strip of `width` metres on each side of every join between two cells of `boxes` (`{area: (x0, y0, x1, y1)}`)."""
    out = []
    items = list(boxes.items())
    for i, (_, a) in enumerate(items):
        for _, b in items[i + 1 :]:
            if abs(a[2] - b[0]) < 1e-6 or abs(b[2] - a[0]) < 1e-6:  # side by side: a vertical join
                lo, hi = max(a[1], b[1]), min(a[3], b[3])
                if hi > lo:
                    x = a[2] if abs(a[2] - b[0]) < 1e-6 else a[0]
                    out.append((x - width, lo, x + width, hi))
            if abs(a[3] - b[1]) < 1e-6 or abs(b[3] - a[1]) < 1e-6:  # one above the other: a horizontal join
                lo, hi = max(a[0], b[0]), min(a[2], b[2])
                if hi > lo:
                    y = a[3] if abs(a[3] - b[1]) < 1e-6 else a[1]
                    out.append((lo, y - width, hi, y + width))
    return out


def stretch_overlap_m(pieces):
    """The total length, in metres, in which stretches of different cells of the same height lie on one another.

    `pieces` is `[(area, elev, shapely line in the DEM's CRS)]`. Two cells that both draw a stretch give a length here; cells that
    meet at a join give none (they share a point). Pure shapely."""
    import shapely
    from shapely.strtree import STRtree

    total = 0.0
    by_elev = {}
    for k, (area, elev, g) in enumerate(pieces):
        by_elev.setdefault(elev, []).append((area, g))
    for items in by_elev.values():
        tree = STRtree([g for _, g in items])
        for i, (area, g) in enumerate(items):
            for j in tree.query(g):
                if j > i and items[j][0] != area:
                    total += shapely.intersection(g, items[j][1]).length
    return total


def lost_reason(tile, result):
    """A column: why a cell gave no result, or NULL when it gave one (an empty array is a result: no line crosses). A NULL tile is a
    window GDAL could not read (a missing path, an unreadable block), an error tile carries its own reason, and a NULL result from a
    tile that is there is a trace that failed (the engine logs the reason once per worker, which a Serverless job does not show)."""
    return F.when(result.isNull(), F.when(tile.isNull(), F.lit("the window read gave no tile (a path or a block GDAL could not read)")).when(tile["raster"].isNull(), F.concat(F.lit("the window read gave an error tile: "), F.coalesce(tile["metadata"].getItem("last_error"), F.lit("no reason")))).otherwise(F.lit("the trace gave NULL for a tile that was read")))


def lost_cells(rows):
    """`[(area, reason)]` of the cells of `rows` (from `contour_rows` or `isoband_rows`) that gave no result: a cell whose read or trace failed
    is NULL, and the explode that follows would drop it, so the rows carry it as a marker (`lost`) and the writer fails on it."""
    return sorted((r.area, r.lost) for r in rows.where(F.col("lost").isNotNull()).select("area", "lost").distinct().collect())


def settle_cells(spark, rows, scratch):
    """The rows of `contour_rows` or `isoband_rows` made whole: written once to the table `scratch`, then read back without the marker. Raises
    (a Fix) when any cell gave no result, so a cell that failed is never a gap in the output. The caller drops `scratch` when it is done."""
    spark.sql(f"DROP TABLE IF EXISTS {scratch}")
    rows.write.mode("overwrite").saveAsTable(scratch)
    table = spark.table(scratch)
    lost = lost_cells(table)
    if lost:
        shown = "; ".join(f"{a}: {why}" for a, why in lost[:5])
        raise RuntimeError(f"{len(lost)} cell(s) gave no result and would be a gap in the output ({shown}). Fix: read the worker log of the run for the reason, check the DEM file is readable, and rerun")
    return table.where(F.col("lost").isNull() & F.col("geom_wkb").isNotNull()).drop("lost")


def contour_rows(spark, cells):
    """`(area, scope, interval_m, elev_m, geom_wkb, lost)`: the contour lines of every cell, by `gbx_rst_contour` (WKB in the DEM's CRS).

    A cell with a `clip` box has its lines cut to it, each stretch a row, so a line that crosses a join of two cells is in each
    cell for its own part only. A cell that gave no result at all (its read or its trace failed) is one row with `lost` set to the reason
    and no geometry: `settle_cells` fails on it. A cell with no line is no row.
    """
    from databricks.labs.gbx.rasterx import functions as rx

    def make(df):
        interval = F.when(F.col("scope") == "lease", F.lit(LEASE_CONTOUR_INTERVAL_M)).otherwise(F.lit(BASIN_CONTOUR_INTERVAL_M))
        lines = rx.rst_contour(F.col("tile"), F.array().cast("array<double>"), interval, F.lit(0.0))
        traced = df.select("area", "scope", "clip", interval.alias("interval_m"), "tile", lines.alias("ls"))  # one call: the reason reads its column
        one = traced.select("area", "scope", "clip", "interval_m", lost_reason(F.col("tile"), F.col("ls")).alias("lost"), F.explode_outer("ls").alias("l"))
        cut = one.select("area", "scope", "interval_m", "lost", F.col("l.value").alias("elev_m"), F.explode_outer(clip_lines_udf()(F.col("l.geom_wkb"), F.col("clip"))).alias("geom_wkb"))
        return cut.where(F.col("geom_wkb").isNotNull() | F.col("lost").isNotNull())

    return _cells_frame(spark, cells, make)


def isoband_rows(spark, cells):
    """`(area, scope, band, lower_m, upper_m, geom_wkb, lost)`: the polygons of each elevation band of every cell, by `gbx_rst_isoband`. A cell that
    gave no result is one row with `lost` set (see `contour_rows`)."""
    from databricks.labs.gbx.rasterx import functions as rx

    def make(df):
        out = None
        for name, breaks in (("lease", LEASE_BREAKS), ("basin", BASIN_BREAKS)):
            sub = df.where(F.col("scope") == name)
            bands = rx.rst_isoband(F.col("tile"), F.array(*[F.lit(b) for b in breaks]))
            traced = sub.select("area", "scope", "tile", bands.alias("bs"))
            part = traced.select("area", "scope", lost_reason(F.col("tile"), F.col("bs")).alias("lost"), F.explode_outer("bs").alias("b")).select(
                "area", "scope", F.col("b.band").alias("band"), F.col("b.lower").alias("lower_m"), F.col("b.upper").alias("upper_m"), F.col("b.geom_wkb").alias("geom_wkb"), "lost"
            )
            part = part.where(F.col("geom_wkb").isNotNull() | F.col("lost").isNotNull())
            out = part if out is None else out.unionByName(part)
        return out

    return _cells_frame(spark, cells, make)


def is_major(elev, interval, every=INDEX_EVERY):
    """Whether a contour of height `elev` is an index contour: every `every`-th line of the set."""
    return abs(elev / (interval * every) - round(elev / (interval * every))) < 1e-9


def levels_between(lo, hi, interval):
    """The multiples of `interval` strictly between `lo` and `hi`: the levels a contour of a window with that range can have."""
    first = math.floor(lo / interval) + 1
    last = math.ceil(hi / interval) - 1
    return [k * interval for k in range(first, last + 1)]


def empty_cells(cells, counts, ranges):
    """`[(area, lo, hi)]`: the cells that gave no contour line though the DEM there crosses a level.

    `counts` is `{area: lines}`, `ranges` `{area: (lo, hi) or None}` (None: no height in the window). A cell whose heights span less than one interval has no line, and is
    right to; one that crosses a level and has none lost its lines (a call that gives NULL for a window it could not trace)."""
    return [
        (c.area, *ranges[c.area])
        for c in cells
        if c.scope == "basin" and not counts.get(c.area) and ranges.get(c.area) and levels_between(*ranges[c.area], BASIN_CONTOUR_INTERVAL_M)
    ]


def levels_check(levels, interval, dem_min, dem_max, slack=1):
    """`(ok, why)`: the contour heights of a set are a run of multiples of `interval` that fills the DEM's range.

    Every height is a multiple of the interval, none is missing between the lowest and the highest, and the run starts and ends within
    `slack` intervals of the first multiple above `dem_min` and the last below `dem_max` (the window the DEM range was read over can
    differ from the one that was traced by a pixel at its edge).
    """
    lv = sorted({float(v) for v in levels})
    if not lv:
        return False, "no contour levels"
    off = [v for v in lv if abs(v / interval - round(v / interval)) > 1e-9]
    if off:
        return False, f"{len(off)} levels are not multiples of {interval:g}, for example {off[0]:g}"
    steps = {round(b - a, 6) for a, b in zip(lv, lv[1:])}
    if steps - {float(interval)}:
        return False, f"a level is missing: steps {sorted(steps)}"
    first, last = math.ceil(dem_min / interval) * interval, math.floor(dem_max / interval) * interval
    if abs(lv[0] - first) > slack * interval or abs(lv[-1] - last) > slack * interval:
        return False, f"levels run {lv[0]:g} to {lv[-1]:g}, the DEM gives {first:g} to {last:g}"
    return True, f"{len(lv)} levels, {lv[0]:g} to {lv[-1]:g} every {interval:g}, the DEM gives {first:g} to {last:g}"


def dem_min_max(path, geom_wkt, crs, res):
    """The DEM's lowest and highest height over a window (a WKT polygon and its CRS; None for the whole file), read at `res` m: rasterio,
    nothing from GeoBrix."""
    import numpy as np
    import pyproj
    import rasterio
    from rasterio.windows import from_bounds
    from shapely import wkt as shp_wkt
    from shapely.ops import transform as shp_transform

    with rasterio.open(path) as d:
        if geom_wkt is None:
            win = rasterio.windows.Window(0, 0, d.width, d.height)
        else:
            g = shp_wkt.loads(geom_wkt)
            if crs != str(d.crs) and crs != f"EPSG:{d.crs.to_epsg()}":
                g = shp_transform(pyproj.Transformer.from_crs(crs, d.crs, always_xy=True).transform, g)
            win = from_bounds(*g.bounds, d.transform).round_offsets().round_lengths().intersection(rasterio.windows.Window(0, 0, d.width, d.height))
        factor = max(1, int(round(res / abs(d.transform.a))))
        a = d.read(1, window=win, out_shape=(max(1, int(win.height / factor)), max(1, int(win.width / factor))), resampling=rasterio.enums.Resampling.nearest)
        a = a[a != d.nodata] if d.nodata is not None else a
        return (float(a.min()), float(a.max())) if a.size else None  # None: the window holds no height


def sample_vertices(wkbs, per_line=2, seed=11, part="interior"):
    """`[(lon, lat)]`: up to `per_line` vertices from each line of `wkbs` (WKB, EPSG:4326), chosen by a seeded draw. Pure shapely.

    `part` is `interior` (any vertex but the two ends of a line) or `ends` (the first and the last). A contour runs to the edge of its
    window, half a pixel past the outermost pixel centres, so its two ends lie where the DEM has no centre to interpolate between.
    """
    import random

    import shapely

    rng = random.Random(seed)
    out = []
    for b in wkbs:
        coords = list(shapely.from_wkb(bytes(b)).coords)
        pool = list(range(1, len(coords) - 1)) if part == "interior" else sorted({0, len(coords) - 1})
        for k in rng.sample(pool, min(per_line, len(pool))):
            out.append((coords[k][0], coords[k][1]))
    return out


def vertex_check(elevations, heights, interval, min_share=0.999, p99_max=None):
    """`(ok, report)`: the DEM height at each sampled vertex against the level of its line; each must be within half an `interval`.

    At least `min_share` of the vertices (those with a DEM value) must be, and, with `p99_max`, 99% of them within that many metres
    (a vertex of a contour lies on a cell edge, where the DEM's bilinear surface is the level to within rounding). The report has the
    count, the share, the median, the 99th percentile and the largest difference. Pure, so a test can hand it vertices that must fail.
    """
    import numpy as np

    e, h = np.asarray(elevations, dtype="float64"), np.asarray(heights, dtype="float64")
    keep = ~(np.isnan(e) | np.isnan(h))
    diff = np.abs(h[keep] - e[keep])
    if diff.size == 0:
        return False, {"n": 0, "share": 0.0, "median": float("nan"), "p99": float("nan"), "max": float("nan")}
    share = float((diff <= interval / 2.0).mean())
    ok = share >= min_share and (p99_max is None or float(np.quantile(diff, 0.99)) <= p99_max)
    return ok, {"n": int(diff.size), "share": share, "median": float(np.median(diff)), "p99": float(np.quantile(diff, 0.99)), "max": float(diff.max())}


def band_check(lowers, uppers, heights, slack=0.0, min_share=0.999):
    """`(ok, report)`: the DEM height at a point inside each isoband polygon lies in `[lower - slack, upper + slack)` of its band."""
    import numpy as np

    lo, up, h = np.asarray(lowers, dtype="float64"), np.asarray(uppers, dtype="float64"), np.asarray(heights, dtype="float64")
    keep = ~np.isnan(h)
    inside = (h[keep] >= lo[keep] - slack) & (h[keep] < up[keep] + slack)
    n = int(keep.sum())
    share = float(inside.mean()) if n else 0.0
    return n > 0 and share >= min_share, {"n": n, "share": share}


def mvt_features(frame, layer, wkb_col="geom_wkb"):
    """`(geom_wkb, attrs)` of the rows of a table for one MVT layer: the tile properties as a struct (`elev`, `interval`, `major` for a
    contour; `lower`, `upper`, `band` for an isoband)."""
    if layer.kind == "line":
        major = F.when(F.abs(F.col("elev_m") / (layer.interval * INDEX_EVERY) - F.round(F.col("elev_m") / (layer.interval * INDEX_EVERY))) < 1e-9, 1).otherwise(0)
        attrs = F.struct(F.col("elev_m").cast("int").alias("elev"), F.lit(int(layer.interval)).alias("interval"), major.alias("major"))
    else:
        attrs = F.struct(F.col("lower_m").cast("int").alias("lower"), F.col("upper_m").cast("int").alias("upper"), F.col("band").cast("int").alias("band"))
    return frame.select(F.col(wkb_col), attrs.alias("attrs"))


def vector_layers_metadata():
    """The `vector_layers` list of the TileJSON and PMTiles metadata of the `contours` tileset."""
    out = []
    for layer in MVT_LAYERS:
        fields = {"elev": "Number", "interval": "Number", "major": "Number"} if layer.kind == "line" else {"lower": "Number", "upper": "Number", "band": "Number"}
        out.append({"id": layer.name, "fields": fields, "minzoom": layer.bands[0][0], "maxzoom": layer.bands[-1][1]})
    return out


def band_area_acres(path, zone_wkt, breaks, crs="EPSG:4326"):
    """The area in acres of the DEM pixels over a window whose height is in `[breaks[0], breaks[-1])`: what the isoband patches must cover."""
    import numpy as np
    import pyproj
    import rasterio
    from rasterio.windows import Window, from_bounds
    from shapely import wkt as shp_wkt
    from shapely.ops import transform as shp_transform

    with rasterio.open(path) as d:
        g = shp_transform(pyproj.Transformer.from_crs(crs, d.crs, always_xy=True).transform, shp_wkt.loads(zone_wkt))
        win = from_bounds(*g.bounds, d.transform).round_offsets().round_lengths().intersection(Window(0, 0, d.width, d.height))
        a = d.read(1, window=win)
        valid = (a >= breaks[0]) & (a < breaks[-1])
        if d.nodata is not None:
            valid &= a != d.nodata
        return float(valid.sum() * abs(d.transform.a * d.transform.e) / 4046.8564224)


# --- the area products ---------------------------------------------------------------------------------------------------------

# For each preset lease, one COG of the newest NAIP flight and one of the DEM, clipped to the lease, in a managed Volume of the schema:
# /Volumes/<catalog>/<schema>/products/<aoi_name>/naip.tif and dem.tif. A governed raster product that leaves the lakehouse as a file.
PRODUCTS_VOLUME = "products"
PRODUCT_CHUNK_PX = 2048  # a chunk of NAIP is 2,048 pixels square, 4 bands: 16 MB, far under the 64 MiB a Serverless task decodes
COVER_TOLERANCE_M = 1.0  # the COG's bounds may stop this far inside the lease (a pixel is 0.6 m for NAIP, 10 m for the DEM: all-touched keeps the edge pixels)
FILLED_MIN_SHARE = 0.98  # of the pixels inside the lease must hold data


def raster_facts(path):
    """What a product file says about itself: `{crs, res, width, height, bounds, bbox_wkb}` (bounds in the file's CRS, the box in EPSG:4326)."""
    import rasterio
    import shapely
    from databricks.labs.gbx.core.crs import crs_to_canonical
    from rasterio.warp import transform_bounds

    with rasterio.open(path) as d:
        w, s, e, n = transform_bounds(d.crs, "EPSG:4326", *d.bounds, densify_pts=21)
        return {
            "crs": crs_to_canonical(d.crs), "res": (abs(d.res[0]), abs(d.res[1])), "width": d.width, "height": d.height,
            "bounds": tuple(d.bounds), "bbox_wkb": bytes(shapely.to_wkb(shapely.box(w, s, e, n))), "count": d.count,
        }


def naip_choice(files, lease_wkt):
    """`(year, files, note)`: the newest vintage that has NAIP over the lease, and the files of it that cover it.

    `files` are paths in a year folder (`.../naip/<year>/x.tif`). A file counts when it meets the lease in more than a line. Files of
    one flight can differ in pixel size (0.6 m and 0.3 m files side by side), and a mosaic needs one: the pixel size that covers the
    most of the lease is kept, and the note names it and what was left out.
    """
    import rasterio
    from pathlib import Path

    import pyproj
    from shapely import wkt as shp_wkt
    from shapely.geometry import box
    from shapely.ops import transform as shp_transform

    lease = shp_wkt.loads(lease_wkt)
    by_year = {}
    for f in files:
        try:
            year = int(Path(f).parent.name)
        except ValueError:
            continue
        with rasterio.open(f) as d:
            foot = shp_transform(pyproj.Transformer.from_crs(d.crs, "EPSG:4326", always_xy=True).transform, box(*d.bounds))
            share = foot.intersection(lease).area / lease.area
            if share > 1e-6:
                by_year.setdefault(year, []).append((f, share, round(abs(d.res[0]), 3)))
    if not by_year:
        return None, [], "no NAIP file meets the lease"
    year = max(by_year)
    groups = {}
    for f, share, res in by_year[year]:
        groups.setdefault(res, []).append((f, share))
    res = max(groups, key=lambda r: sum(s for _, s in groups[r]))
    kept = [f for f, _ in groups[res]]
    left = sum(len(v) for r, v in groups.items() if r != res)
    note = f"{year} flight, {len(kept)} file(s) at {res:g} m" + (f"; {left} file(s) at another pixel size left out" if left else "")
    return year, sorted(kept), note


def chunk_windows(path, aoi_wkt, crs, chunk_px=PRODUCT_CHUNK_PX):
    """`[(row, col, wkt)]`: windows of at most `chunk_px` pixels, on the pixel grid of the raster `path`, that cover the box of the AOI.

    `aoi_wkt` is in `crs`; the windows are polygons in the raster's own CRS. They meet on pixel edges, so the pieces join with no overlap.
    """
    import pyproj
    import rasterio
    from rasterio.windows import Window, bounds as win_bounds, from_bounds
    from shapely import wkt as shp_wkt
    from shapely.geometry import box
    from shapely.ops import transform as shp_transform

    with rasterio.open(path) as d:
        g = shp_transform(pyproj.Transformer.from_crs(crs, d.crs, always_xy=True).transform, shp_wkt.loads(aoi_wkt))
        win = from_bounds(*g.bounds, d.transform)
        c0, r0 = max(0, int(math.floor(win.col_off))), max(0, int(math.floor(win.row_off)))
        c1, r1 = min(d.width, int(math.ceil(win.col_off + win.width))), min(d.height, int(math.ceil(win.row_off + win.height)))
        out = []
        for ri, r in enumerate(range(r0, r1, chunk_px)):
            for ci, c in enumerate(range(c0, c1, chunk_px)):
                w = Window(c, r, min(chunk_px, c1 - c), min(chunk_px, r1 - r))
                out.append((ri, ci, box(*win_bounds(w, d.transform)).wkt))
    return out


def cog_errors(path):
    """The errors of GDAL's COG validator for `path` (empty for a valid COG); raises `OsgeoUnavailable` where GDAL's bindings are missing."""
    from databricks.labs.gbx import _osgeo

    validator = _osgeo.utils("samples.validate_cloud_optimized_geotiff", "the COG check", same_libgdal=False)
    _warnings, errors, _details = validator.validate(str(path), full_check=True)
    return list(errors)


def product_check(path, lease_wkt, crs, res, tolerance_m=COVER_TOLERANCE_M, min_filled=FILLED_MIN_SHARE):
    """`(problems, facts)`: what is wrong with a product file, as a list of sentences (empty when it is right).

    It must validate as a COG, say the CRS and pixel size that were stated, cover the lease with its bounds (to within `tolerance_m`),
    and hold data (not NoData, not zero in every band) in at least `min_filled` of the pixels inside the lease.
    """
    import numpy as np
    import pyproj
    import rasterio
    from rasterio.features import geometry_mask
    from rasterio.windows import Window, from_bounds
    from shapely import wkt as shp_wkt
    from shapely.geometry import box
    from shapely.ops import transform as shp_transform

    problems = []
    facts = raster_facts(path)
    errs = cog_errors(path)
    if errs:
        problems.append(f"not a valid COG: {errs[:3]}")
    if facts["crs"] != crs:
        problems.append(f"CRS is {facts['crs']}, stated {crs}")
    if abs(facts["res"][0] - res) > 1e-6 or abs(facts["res"][1] - res) > 1e-6:
        problems.append(f"pixel size is {facts['res']}, stated {res}")
    with rasterio.open(path) as d:
        lease = shp_transform(pyproj.Transformer.from_crs("EPSG:4326", d.crs, always_xy=True).transform, shp_wkt.loads(lease_wkt))
        if not box(*d.bounds).buffer(tolerance_m).contains(lease):
            problems.append(f"bounds {tuple(round(b, 1) for b in d.bounds)} do not cover the lease {tuple(round(b, 1) for b in lease.bounds)}")
        try:
            win = from_bounds(*lease.bounds, d.transform).round_offsets().round_lengths().intersection(Window(0, 0, d.width, d.height))
        except rasterio.errors.WindowError:
            problems.append("no pixel of the file lies in the lease")
            facts["filled"] = 0.0
            return problems, facts
        scale = max(1.0, max(win.width, win.height) / 2000.0)
        shape = (max(1, int(win.height / scale)), max(1, int(win.width / scale)))
        a = d.read(window=win, out_shape=shape, resampling=rasterio.enums.Resampling.nearest).astype("float64")
        inside = geometry_mask([lease], out_shape=shape, transform=d.window_transform(win) * rasterio.Affine.scale(win.width / shape[1], win.height / shape[0]), invert=True)
        has = ~np.all(a == (d.nodata if d.nodata is not None else 0), axis=0) if d.nodata is not None else ~np.all(a == 0, axis=0)
        if d.nodata is not None:
            has &= ~np.isnan(a).any(axis=0)
        share = float(has[inside].mean()) if inside.any() else 0.0
        facts["filled"] = share
        if share < min_filled:
            problems.append(f"only {share:.1%} of the pixels inside the lease hold data (need {min_filled:.0%})")
    return problems, facts


# --- the text of the GeoBrix call that made each output ------------------------------------------------------------------------------


class Raw(str):
    """SQL text that is already text (a nested call, a name): `lit` leaves it as it is."""


def lit(v):
    """A Python value as SQL text: None is NULL, a string is quoted, a bool is true or false, a list is `array(...)`."""
    if isinstance(v, Raw):
        return str(v)
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, str):
        return "'" + v.replace("'", "''").replace("\n", "\\n") + "'"
    if isinstance(v, (list, tuple)):
        return "array(" + ", ".join(lit(x) for x in v) + ")"
    return repr(v)


def call(name, *args):
    """The SQL text of `name(args)`, an argument that is a `Raw` (a nested call) as it is and any other value as `lit` gives it."""
    return Raw(f"{name}({', '.join(lit(a) for a in args)})")


def window_placeholder(what):
    return Raw(f"<{what}>")


def terrain_call(dem_path):
    """The call that renders the terrain tiles: the DEM window of each job is the one of its z11 tile, read at the pixel size of the zoom."""
    src = call("gbx_rst_fromfile", dem_path, None, window_placeholder("window of the z11 tile"), "EPSG:4326", window_placeholder("pixel size of the zoom, m"))
    pyramid = call("gbx_rst_terrainpyramid", src, window_placeholder("first zoom"), window_placeholder("last zoom"), ENCODING, "PNG", TILE_SIZE, "bilinear")
    return f"{pyramid} -> gbx_tiles_write(..., tile_type='png', encoding={lit(ENCODING)}) -> gbx_tiles_to_pmtiles(...)"


def viewshed_call(dem_path, pad=None):
    pad = pad or PAD
    src = call("gbx_rst_fromfile", dem_path, None, pad_window_wkt(pad), "EPSG:4326", 10.0)
    return call("gbx_rst_viewshed", src, pad_wkt(pad), OBSERVER_HEIGHT_M, TARGET_HEIGHT_M, RADIUS_KM * 1000.0, "EPSG:4326")


def viewshed_tiles_call(viewshed_path):
    src = call("gbx_rst_color_relief", call("gbx_rst_fromfile", viewshed_path), viewshed_color_table())
    return f"{call('gbx_rst_xyzpyramid', src, VIEWSHED_ZOOMS[0], VIEWSHED_ZOOMS[1], 'PNG', 256, 'bilinear', 'auto')} -> gbx_tiles_write(..., tile_type='png')"


def viewshed_area_call(viewshed_path):
    poly = call("gbx_rst_polygonize", call("gbx_rst_fromfile", viewshed_path), 1, 4)
    return f"{poly} WHERE value = 255 -> st_transform(st_makevalid(st_geomfromwkb(geom_wkb, 26913)), 4326), area by st_area(st_transform(g, 5070))"


def contours_call(dem_path):
    out = []
    for scope, crs, res, interval in (("lease", "EPSG:4326", LEASE_RES_M, LEASE_CONTOUR_INTERVAL_M), ("basin", DEM_CRS, BASIN_CONTOUR_RES_M, BASIN_CONTOUR_INTERVAL_M)):
        src = call("gbx_rst_fromfile", dem_path, None, window_placeholder(f"{scope} window"), crs, res)
        out.append(f"{scope}: {call('gbx_rst_contour', src, Raw('array()'), interval, 0.0)}")
    return "; ".join(out) + " -> st_transform(st_makevalid(st_geomfromwkb(geom_wkb, 26913)), 4326)"


def isobands_call(dem_path):
    out = []
    for scope, crs, res, breaks in (("lease", "EPSG:4326", LEASE_RES_M, LEASE_BREAKS), ("basin", DEM_CRS, BASIN_ISOBAND_RES_M, BASIN_BREAKS)):
        src = call("gbx_rst_fromfile", dem_path, None, window_placeholder(f"{scope} window"), crs, res)
        out.append(f"{scope}: {call('gbx_rst_isoband', src, list(breaks))}")
    return "; ".join(out) + " -> st_transform(st_makevalid(st_geomfromwkb(geom_wkb, 26913)), 4326)"


def contours_tiles_call():
    out = []
    for layer in MVT_LAYERS:
        for zmin, zmax, tol in layer.bands:
            geom = f"st_asbinary(st_simplify(geom, {tol:g}))" if layer.kind == "line" else f"st_asbinary(st_makevalid(st_simplify(geom, {tol:g})))"
            out.append(call("gbx_st_asmvt_pyramid", Raw(geom), Raw("attrs"), zmin, zmax, layer.name, 4096))
    return "; ".join(out) + " -> gbx_tiles_write(..., tile_compression='gzip')"


def dem_product_call(dem_path, lease_wkt):
    src = call("gbx_rst_fromfile", dem_path, None, lease_wkt, "EPSG:4326", LEASE_RES_M)
    return call("gbx_rst_cog_convert", call("gbx_rst_clip", src, lease_wkt, True, "EPSG:4326"))


def naip_product_call(files, lease_wkt, vrt="<vrt of the files>"):
    src = call("gbx_rst_fromfile", vrt, None, window_placeholder("chunk window"), DEM_CRS, None)
    clip = call("gbx_rst_clip", src, lease_wkt, True, "EPSG:4326")
    return f"mint_vrt({lit(list(files))}) -> each chunk of {PRODUCT_CHUNK_PX} pixels: {clip} -> gtiff_gbx -> mint_vrt -> prepare_cog(blocksize=512, compress='auto')"


def naip_source_facts(files):
    """`(crs, pixel size)` the NAIP files agree on: what the product must say, read from the sources and not from the product."""
    facts = {(f["crs"], round(f["res"][0], 6)) for f in (raster_facts(p) for p in files)}
    if len(facts) != 1:
        raise ValueError(f"the NAIP files differ in CRS or pixel size: {sorted(facts)}. Fix: keep the files of one pixel size and CRS (naip_choice does).")
    return facts.pop()


def products_problems(rows, leases, expected):
    """`[(aoi, kind, problems, facts)]` for each product file in `rows` (dicts with `aoi_name`, `kind`, `path`, `bytes`).

    `leases` is `{aoi_name: lease WKT}` and `expected` is `{(aoi_name, kind): (crs, pixel size)}`: the CRS and pixel size the product was
    asked for, taken from its sources and not from the product, so a file made at the wrong pixel size or in the wrong CRS fails. A
    product with no expectation, or a size that differs from the table's, is a problem too.
    """
    import os

    out = []
    for r in rows:
        want = expected.get((r["aoi_name"], r["kind"]))
        if want is None:
            out.append((r["aoi_name"], r["kind"], ["no stated CRS and pixel size to check it against"], {}))
            continue
        problems, facts = product_check(r["path"], leases[r["aoi_name"]], want[0], want[1])
        if os.path.getsize(r["path"]) != r["bytes"]:
            problems.append("the size differs from the table's")
        out.append((r["aoi_name"], r["kind"], problems, facts))
    return out
