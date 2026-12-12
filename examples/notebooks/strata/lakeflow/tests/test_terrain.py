"""Terrain for the 3D map: the terrain-RGB tiles, and the checks that read them back.

Every raster here is synthetic and small: a tilted plane (so a decoded height has one right answer at every point) and a
bumpy surface, in UTM zone 13N.
"""

from pathlib import Path

import numpy as np
import rasterio
from rasterio.crs import CRS
from rasterio.transform import from_origin
from rasterio.warp import transform_bounds
from shapely.geometry import box

import pytest

pytestmark = pytest.mark.filterwarnings("ignore")

UTM13 = CRS.from_epsg(26913)  # the DEM's CRS in the bundle
X0, Y0 = 500000.0, 3540000.0  # near -105 / 32
NODATA = -9999.0


def write_dem(path, z, x0=X0, y0=Y0, res=10.0):
    with rasterio.open(
        path, "w", driver="GTiff", height=z.shape[0], width=z.shape[1], count=1, dtype="float32", crs=UTM13,
        transform=from_origin(x0, y0, res, res), nodata=NODATA, tiled=True, blockxsize=256, blockysize=256,
    ) as d:
        d.write(z.astype("float32"), 1)
    return str(path)


def plane(h=600, w=600, gx=0.12, gy=0.05, res=10.0, base=1200.0):
    j, i = np.meshgrid(np.arange(w), np.arange(h))
    return (base + gx * res * j - gy * res * i).astype("float32")


def bumpy(h=600, w=600, seed=4):
    rng = np.random.default_rng(seed)
    j, i = np.meshgrid(np.arange(w), np.arange(h))
    return (1200 + 0.1 * 10 * j + 30 * np.sin(i / 23.0) + 20 * np.cos(j / 31.0) + rng.normal(0, 0.2, (h, w))).astype("float32")


@pytest.fixture(scope="module")
def tt(spark):
    """The GeoBrix functions the terrain tiles and their checks call, on the local session."""
    from databricks.labs.gbx import register

    register(spark, only=["gbx_rst_fromfile", "gbx_rst_terrainpyramid", "gbx_rst_terraindecode", "gbx_rst_sample", "gbx_rst_stats_partial"])
    from tiles import _terrain as X
    from tiles import terrain_task as K

    return X, K


# --- the plan --------------------------------------------------------------------------------------------------------------


def test_the_lease_zone_is_the_lease_box_grown_by_ten_km_on_every_side(tt):
    X, _ = tt
    from land.sources import ESCARPMENT_AOI_WKT
    import pyproj
    from shapely import wkt
    from shapely.ops import transform

    (zone,) = X.lease_zone([ESCARPMENT_AOI_WKT])
    to_utm = pyproj.Transformer.from_crs("EPSG:4326", "EPSG:26913", always_xy=True).transform
    lease, grown = transform(to_utm, wkt.loads(ESCARPMENT_AOI_WKT)).bounds, transform(to_utm, zone).bounds
    assert [round(g - l) for g, l in zip(grown, lease)] == [-10000, -10000, 10000, 10000]


def test_the_zoom_plan_reads_the_low_zooms_whole_and_the_high_zooms_by_window(tt):
    X, _ = tt
    from land.sources import BASIN_BBOX, ESCARPMENT_AOI_WKT, HERO_AOI_WKT

    zone = X.lease_zone([HERO_AOI_WKT, ESCARPMENT_AOI_WKT])
    low = X.zoom_jobs("dem.cog", 9, BASIN_BBOX, zone)
    assert len(low) == 1 and low[0].res == X.LOW_RES_M and low[0].geom is None and low[0].owner is None
    basin = X.zoom_jobs("dem.cog", 11, BASIN_BBOX, zone)
    zoned = X.zoom_jobs("dem.cog", 13, BASIN_BBOX, zone)
    assert len(basin) > 100 > len(zoned) >= 2  # every z11 tile of the basin, against the few that meet a lease zone
    assert all(j.owner[0] == X.PARENT_ZOOM and j.zmin == j.zmax for j in basin + zoned)
    assert basin[0].res == pytest.approx(X.pixel_m(11), abs=0.01) and zoned[0].res < basin[0].res  # each zoom reads at its own pixel size
    assert {j.owner for j in zoned} <= {j.owner for j in basin}
    keys = X.tile_keys(zone, 12, 14)
    assert {k[0] for k in keys} == {12, 13, 14} and len(keys) > 100


def test_each_zoom_keeps_the_tiles_of_its_own_area(tt, spark):
    X, _ = tt
    keys = {(12, 5, 5), (13, 10, 10)}
    frame = spark.createDataFrame([(11, 1, 1, b"a"), (12, 5, 5, b"b"), (12, 6, 6, b"c"), (13, 10, 10, b"d"), (14, 1, 1, b"e")], "z int, x int, y int, bytes binary")
    got = sorted((r.z, r.x, r.y) for r in X.zone_filter(spark, frame, keys).collect())
    assert got == [(11, 1, 1), (12, 5, 5), (13, 10, 10)]  # z11 stays whole; z12 and up only inside the keys


# --- the pyramid, the decode, and the checks -------------------------------------------------------------------------------


def lonlat_box(x0, y0, x1, y1):
    return box(*transform_bounds(UTM13, "EPSG:4326", x0, y0, x1, y1))


def test_terrain_tiles_decode_to_the_dem_and_the_comparison_can_fail(tt, spark, tmp_path):
    X, K = tt
    from tiles import _raster as T

    z = bumpy()
    dem = write_dem(tmp_path / "dem.tif", z)
    zone = [lonlat_box(X0, Y0 - 6000, X0 + 6000, Y0)]
    bounds, outline = T.raster_bounds(dem), T.raster_footprint(dem)
    keys = X.tile_keys(zone, 12, 14)
    rows = {}
    for zoom in (12, 13, 14):
        frame = X.terrain_frame(spark, X.zoom_jobs(dem, zoom, bounds, zone), keys)
        rows[zoom] = frame.collect()
    assert all(bytes(r.bytes)[:4] == b"\x89PNG" for rs in rows.values() for r in rs)
    # the tiles are the ones that meet the DEM and the zone: nothing missing, nothing outside
    want = X.expected_terrain_keys(bounds, outline, zone)
    for zoom in (12, 13, 14):
        got = {(r.z, r.x, r.y) for r in rows[zoom]}
        assert want[zoom] - got == set() and got - want[zoom] == set(), zoom
    # sample pixels of the z14 tiles, decode them with the GeoBrix function and compare with the DEM at the same points
    sample = []
    import random

    rng = random.Random(3)
    for r in rows[14][:6]:
        picks = [(rng.randrange(4, 252), rng.randrange(4, 252)) for _ in range(5)]
        sample += [(r.z, r.x, r.y, bytes(r.bytes), mx, my) for mx, my in X.tile_pixel_centres(r.z, r.x, r.y, 256, picks)]
    truth = X.dem_bilinear(dem, [(s[4], s[5]) for s in sample])
    ok, rep = X.compare_heights(K.decoded_heights(spark, sample), truth)
    assert ok, rep
    assert rep["max"] <= X.HEIGHT_TOLERANCE_M
    wrong_ok, wrong = X.compare_heights(K.decoded_heights(spark, sample, "terrarium"), truth)
    assert not wrong_ok and wrong["max"] > 100  # a wrong encoding is caught


def test_a_tile_of_a_coarse_zoom_has_the_dems_mean(tt, spark, tmp_path):
    X, K = tt
    from tiles import _raster as T

    dem = write_dem(tmp_path / "dem.tif", plane(h=2000, w=2000), x0=X0 - 10000, y0=Y0 + 10000)  # 20 km: it holds a whole z12 tile
    bounds = T.raster_bounds(dem)
    zone = [lonlat_box(X0 - 10000, Y0 - 10000, X0 + 10000, Y0 + 10000)]
    frame = X.terrain_frame(spark, X.zoom_jobs(dem, 12, bounds, zone), X.tile_keys(zone, 12, 12))
    rows = frame.collect()
    assert rows
    import morecantile

    tms = morecantile.tms.get("WebMercatorQuad")
    outline = T.raster_footprint(dem)
    r = next(r for r in rows if box(*tms.bounds(morecantile.Tile(r.x, r.y, r.z))).within(outline))
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as F

    df = spark.createDataFrame([(r.z, r.x, r.y, bytes(r.bytes))], "z int, x int, y int, png binary")
    s = df.select(rx.rst_stats_partial(rx.rst_terraindecode(F.col("png"), F.col("z"), F.col("x"), F.col("y")))[0].alias("s")).collect()[0].s
    assert abs(s["sum"] / s["count"] - X.dem_tile_mean(dem, r.z, r.x, r.y)) < X.COARSE_MEAN_TOLERANCE_M


def test_compare_heights_passes_close_heights_and_fails_a_shifted_or_empty_set(tt):
    X, _ = tt
    truth = np.linspace(1000, 1100, 200)
    assert X.compare_heights(truth + 0.04, truth)[0]
    ok, rep = X.compare_heights(truth + 0.4, truth)
    assert not ok and rep["share"] == 0.0 and rep["max"] == pytest.approx(0.4)
    bumped = truth.copy()
    bumped[:5] += 10  # 2.5% of the points far off: more than the 1% the check allows
    assert not X.compare_heights(bumped, truth)[0]
    assert not X.compare_heights([float("nan")] * 3, truth[:3])[0]  # nothing to compare is not a pass


def test_the_dem_read_is_exact_on_a_plane(tt, tmp_path):
    X, _ = tt
    z = plane()
    dem = write_dem(tmp_path / "dem.tif", z)
    x, y = X0 + 1234.5, Y0 - 2345.6
    want = 1200.0 + 0.12 * (x - X0 - 5.0) - 0.05 * (y - (Y0 - 3000.0)) * 0 + (-0.05) * (-(y - Y0) - 5.0)
    import pyproj

    to3857 = pyproj.Transformer.from_crs("EPSG:26913", "EPSG:3857", always_xy=True).transform
    got = X.dem_bilinear(dem, [to3857(x, y)])[0]
    assert got == pytest.approx(want, abs=1e-3)


def test_the_check_reports_its_own_help_text(tt):
    _, K = tt
    assert K.TERRAIN_CALL.startswith("gbx_rst_terrainpyramid(") and "terrain-rgb" in K.TERRAIN_CALL
    assert Path(K.__file__).name == "terrain_task.py"


def test_the_tiles_view_lists_the_terrain_table_as_png_with_its_encoding():
    from tiles import _raster as T

    sql = T.tiles_view_sql("c", "s", ["tiles_mvt", "tiles_png", "tiles_terrain"])
    assert "'png' AS tile_type, 'terrain-rgb' AS encoding FROM `c`.`s`.tiles_terrain" in sql
    assert "'png' AS tile_type, CAST(NULL AS STRING) AS encoding FROM `c`.`s`.tiles_png" in sql
    assert "'mvt' AS tile_type, CAST(NULL AS STRING) AS encoding FROM `c`.`s`.tiles_mvt" in sql

