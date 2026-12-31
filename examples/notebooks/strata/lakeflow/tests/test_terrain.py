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


def test_a_terrain_window_renders_the_tiles_under_its_parent_and_none_of_its_margin(tt, spark, tmp_path):
    X, K = tt
    from tiles import _raster as T

    dem = write_dem(tmp_path / "dem.tif", plane(h=2000, w=2000), x0=X0 - 10000, y0=Y0 + 10000)  # 20 km: several z11 parents
    bounds = T.raster_bounds(dem)
    zone = [lonlat_box(X0 - 10000, Y0 - 10000, X0 + 10000, Y0 + 10000)]
    keys = X.tile_keys(zone, 13, 13)
    jobs = X.zoom_jobs(dem, 13, bounds, zone)
    assert len(jobs) >= 2
    for job in jobs[:3]:
        rows = X.terrain_frame(spark, [job], keys).collect()
        pz, px, py = job.owner
        assert rows and all((r.x >> (r.z - pz), r.y >> (r.z - pz)) == (px, py) for r in rows), job.owner  # nothing of the margin
        assert len({(r.z, r.x, r.y) for r in rows}) == len(rows)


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


def test_the_call_texts_are_built_from_what_the_code_passes(tt, monkeypatch):
    X, _ = tt
    text = str(X.viewshed_call("/V/dem_10m.cog"))
    assert text.startswith("gbx_rst_viewshed(gbx_rst_fromfile('/V/dem_10m.cog', NULL, 'POLYGON") and "'GTiff'" not in text  # no driver is passed: NULL
    assert "'POINT(-103.8507 31.9011)', 10.0, 1.6, 10000.0, 'EPSG:4326')" in text
    monkeypatch.setattr(X, "OBSERVER_HEIGHT_M", 12.5)
    assert "'POINT(-103.8507 31.9011)', 12.5, 1.6, 10000.0" in str(X.viewshed_call("/V/dem_10m.cog"))  # the text follows the constant
    assert "'terrain-rgb', 'PNG', 256, 'bilinear')" in str(X.terrain_call("/V/dem_10m.cog")) and "gbx_tiles_write" in X.terrain_call("/V/dem_10m.cog")
    tiles = X.viewshed_tiles_call("/V/vs.tif")
    assert "gbx_rst_xyzpyramid(gbx_rst_color_relief(gbx_rst_fromfile('/V/vs.tif'), 'nv 94 129 255 0\\n0" in tiles and "8, 14, 'PNG', 256, 'bilinear', 'auto')" in tiles
    assert "gbx_rst_polygonize(gbx_rst_fromfile('/V/vs.tif'), 1, 4)" in X.viewshed_area_call("/V/vs.tif") and "st_transform(g, 5070)" in X.viewshed_area_call("/V/vs.tif")
    c = X.contours_call("/V/dem.cog")
    assert "gbx_rst_contour(gbx_rst_fromfile('/V/dem.cog', NULL, <lease window>, 'EPSG:4326', 10.0), array(), 10.0, 0.0)" in c and "'EPSG:26913', 40.0), array(), 50.0, 0.0)" in c
    assert "array(800.0, 850.0," in X.isobands_call("/V/dem.cog") and "array(600.0, 800.0," in X.isobands_call("/V/dem.cog")
    mvt = X.contours_tiles_call()
    assert "gbx_st_asmvt_pyramid(st_asbinary(st_simplify(geom, 0.002)), attrs, 8, 9, 'contour_50m', 4096)" in mvt and "st_makevalid(st_simplify(geom, 0.0001))" in mvt
    assert X.lit("it's") == "'it''s'" and X.lit(None) == "NULL" and X.lit(True) == "true" and X.lit([1.0, 2.0]) == "array(1.0, 2.0)"
    assert str(X.dem_product_call("/V/dem.cog", "POLYGON((0 0, 1 0, 1 1, 0 0))")).startswith("gbx_rst_cog_convert(gbx_rst_clip(gbx_rst_fromfile('/V/dem.cog', NULL, 'POLYGON")


def test_the_tiles_view_lists_the_terrain_table_as_png_with_its_encoding():
    from tiles import _raster as T

    sql = T.tiles_view_sql("c", "s", ["tiles_mvt", "tiles_png", "tiles_terrain"])
    assert "'png' AS tile_type, 'terrain-rgb' AS encoding FROM `c`.`s`.tiles_terrain" in sql
    assert "'png' AS tile_type, CAST(NULL AS STRING) AS encoding FROM `c`.`s`.tiles_png" in sql
    assert "'mvt' AS tile_type, CAST(NULL AS STRING) AS encoding FROM `c`.`s`.tiles_mvt" in sql


def test_the_tiles_view_lists_the_scale_tables_and_names_each_timelapse_year():
    from tiles import _raster as T

    sql = T.tiles_view_sql("c", "s", list(T.VIEW_TABLES))
    assert "SELECT tileset, tile_id, z, x, y, tile, 'mvt' AS tile_type, CAST(NULL AS STRING) AS encoding FROM `c`.`s`.scale_tiles_mvt" in sql
    assert "'png' AS tile_type, 'terrain-rgb' AS encoding FROM `c`.`s`.scale_tiles_terrain" in sql
    assert "'webp' AS tile_type, CAST(NULL AS STRING) AS encoding FROM `c`.`s`.scale_tiles_naip" in sql
    # the timelapse table holds one tileset for every vintage (a DATE): the view names each slice as its archive is named, by the year
    assert "SELECT concat(tileset, '_', CAST(year(vintage) AS STRING)) AS tileset, tile_id, z, x, y, tile, 'webp' AS tile_type" in sql
    assert sql.count("UNION ALL") == len(T.VIEW_TABLES) - 1
    # a staging table of a scale writer is never a tile table
    assert not any("_p1" in t or "_render" in t for t in T.VIEW_TABLES)


def test_publish_tiles_view_reads_only_the_tables_that_exist():
    from tiles import _raster as T

    class Catalog:
        def tableExists(self, name):
            return name.rsplit(".", 1)[1] in ("tiles_mvt", "scale_tiles_mvt", "scale_tiles_timelapse")

    class Spark:
        catalog = Catalog()
        ran = []

        def sql(self, text):
            self.ran.append(text)

    spark = Spark()
    assert T.publish_tiles_view(spark, "c", "s") == ["tiles_mvt", "scale_tiles_mvt", "scale_tiles_timelapse"]
    assert spark.ran[0].count("UNION ALL") == 2 and "tiles_png" not in spark.ran[0]


# --- the viewshed ----------------------------------------------------------------------------------------------------------------


def wall_dem(h=400, w=400, wall_col=250, wall_height=40.0):
    """Flat ground at 1000 m with a wall across it, a ridge that runs north-south at column `wall_col`."""
    z = np.full((h, w), 1000.0, dtype="float32")
    z[:, wall_col : wall_col + 3] += wall_height
    return z


def lonlat_of(x, y):
    import pyproj

    return pyproj.Transformer.from_crs("EPSG:26913", "EPSG:4326", always_xy=True).transform(x, y)


def test_the_pad_is_on_the_escarpment_lease_and_its_check_points_are_within_the_radius(tt):
    X, _ = tt
    import pyproj
    from land.sources import ESCARPMENT_AOI_WKT
    from shapely import wkt
    from shapely.geometry import Point
    from shapely.ops import transform

    lease = wkt.loads(ESCARPMENT_AOI_WKT)
    assert lease.contains(Point(X.PAD["lon"], X.PAD["lat"]))
    to_utm = pyproj.Transformer.from_crs("EPSG:4326", "EPSG:26913", always_xy=True).transform
    pad = transform(to_utm, Point(X.PAD["lon"], X.PAD["lat"]))
    for p in (X.RIDGE_POINT, X.CLEAR_POINT):
        assert 500 < pad.distance(transform(to_utm, Point(*p))) < X.RADIUS_KM * 1000
    assert (X.OBSERVER_HEIGHT_M, X.TARGET_HEIGHT_M, X.RADIUS_KM) == (10.0, 1.6, 10.0)


def test_the_viewshed_window_is_the_radius_square_around_the_pad(tt):
    X, _ = tt
    import pyproj
    from shapely import wkt
    from shapely.ops import transform

    w = transform(pyproj.Transformer.from_crs("EPSG:4326", "EPSG:26913", always_xy=True).transform, wkt.loads(X.pad_window_wkt())).bounds
    assert w[2] - w[0] == pytest.approx(20040, abs=5) and w[3] - w[1] == pytest.approx(20040, abs=5)


def test_the_viewshed_colour_table_has_one_colour_and_is_clear_below_255(tt):
    X, _ = tt
    lines = X.viewshed_color_table().splitlines()
    colours = {tuple(ln.split()[1:4]) for ln in lines}
    assert colours == {("94", "129", "255")}  # one colour, so a pixel that is clear has no other fringe
    assert [ln.split()[-1] for ln in lines] == ["0", "0", "0", "150"]


def test_the_line_of_sight_is_blocked_behind_a_wall_and_clear_in_front_of_it(tt, tmp_path):
    X, _ = tt
    dem = write_dem(tmp_path / "wall.tif", wall_dem())
    obs = lonlat_of(X0 + 1000, Y0 - 2000)
    behind = lonlat_of(X0 + 3600, Y0 - 2000)  # beyond the wall at column 250 (x = 2500 m)
    before = lonlat_of(X0 + 2000, Y0 - 2000)
    assert X.line_of_sight_margin(dem, obs, behind, 10.0, 1.6) == pytest.approx(1040.0 - (1010.0 + (1001.6 - 1010.0) * (1500 / 2600)), abs=1.0)  # the wall against the line at its distance
    assert X.line_of_sight_margin(dem, obs, before, 10.0, 1.6) < -1.0


def test_the_line_of_sight_lowers_the_ground_by_gdals_curvature(tt, tmp_path):
    X, _ = tt
    dem = write_dem(tmp_path / "flat.tif", np.full((600, 600), 1000.0, dtype="float32"))
    obs, tgt = lonlat_of(X0 + 500, Y0 - 3000), lonlat_of(X0 + 5500, Y0 - 3000)
    d = 5000.0
    t = np.linspace(0, 1, 1001)
    s_ = d * t
    k, r = X.CURVATURE_COEFF, X.EARTH_RADIUS_M
    line = 1010.0 + ((1001.6 - k * d**2 / (2 * r)) - 1010.0) * t
    want = float(np.max((1000.0 - k * s_**2 / (2 * r) - line)[1:-1]))
    assert X.line_of_sight_margin(dem, obs, tgt, 10.0, 1.6) == pytest.approx(want, abs=0.05)
    assert X.CURVATURE_COEFF * 2500.0**2 / (2 * X.EARTH_RADIUS_M) == pytest.approx(0.42, abs=0.01)  # the figure the docstring gives at 2.5 km


def test_the_area_check_passes_equal_areas_and_fails_a_gap_or_an_empty_side(tt):
    X, _ = tt
    assert X.areas_agree(8446.01, 8446.01)[0]
    assert X.areas_agree(8446.01, 8446.01 * 1.0005)[0]
    ok, diff = X.areas_agree(8446.01, 8446.01 * 0.99)
    assert not ok and diff == pytest.approx(0.01, rel=1e-3)
    assert not X.areas_agree(0.0, 5.0)[0] and not X.areas_agree(5.0, 0.0)[0]


def _gbx_viewshed_available():
    try:
        from databricks.labs.gbx import _osgeo

        _osgeo.bindings("test")
        return True
    except ImportError:
        return False


needs_osgeo = pytest.mark.skipif(not _gbx_viewshed_available(), reason="gbx_rst_viewshed and gbx_rst_polygonize need GDAL's osgeo from the env wheel (the Docker run with GBX_NATIVE_ROOT has it)")


@needs_osgeo
def test_gbx_viewshed_polygons_equal_the_visible_pixels_and_agree_with_the_line_of_sight(tt, spark, tmp_path):
    X, K = tt
    from databricks.labs.gbx import register
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as F

    register(spark, only=["gbx_rst_fromfile", "gbx_rst_viewshed", "gbx_rst_polygonize", "gbx_rst_stats_partial", "gbx_rst_sample"])
    dem = write_dem(tmp_path / "wall.tif", wall_dem())
    lon, lat = lonlat_of(X0 + 1000, Y0 - 2000)
    tile = spark.range(1).select(rx.rst_viewshed(rx.rst_fromfile(F.lit(dem)), F.lit(f"POINT({lon} {lat})"), F.lit(10.0), F.lit(1.6), F.lit(3000.0), F.lit("EPSG:4326")).alias("vs")).collect()[0].vs
    vs_path = K.write_tif(bytes(tile["raster"]), str(tmp_path / "out" / "vs.tif"))
    with rasterio.open(vs_path) as d:
        a = d.read(1)
        assert set(np.unique(a)) == {0, 255}
        res = d.res
    visible = int((a == 255).sum())
    df = spark.range(1).select(rx.rst_fromfile(F.lit(vs_path)).alias("vs"))
    polys = rx.rst_polygonize(df, "vs", 1, 4).where(F.col("value") == 255).select("geom_wkb").collect()
    import shapely

    area = sum(shapely.from_wkb(bytes(r.geom_wkb)).area for r in polys)
    ok, diff = X.areas_agree(visible * res[0] * res[1], area, 1e-9)
    assert ok, diff
    # the pad sees itself and everything in front of the wall, and nothing behind it
    at = lambda xy: spark.range(1).select(rx.rst_sample(rx.rst_fromfile(F.lit(vs_path)), F.lit("POINT(%f %f)" % lonlat_of(*xy)), F.lit("EPSG:4326"))[0].alias("v")).collect()[0].v  # noqa: E731
    assert at((X0 + 1000, Y0 - 2000)) == 255 and at((X0 + 2000, Y0 - 2000)) == 255 and at((X0 + 2800, Y0 - 2000)) == 0


# --- contours and isobands -------------------------------------------------------------------------------------------------------


def test_levels_pass_a_full_run_and_fail_a_gap_an_off_multiple_or_a_short_range(tt):
    X, _ = tt
    ok, why = X.levels_check([1200, 1210, 1220, 1230, 1240], 10, 1195.3, 1244.9)
    assert ok, why
    assert not X.levels_check([1200, 1210, 1230, 1240], 10, 1195.3, 1244.9)[0]  # 1220 is missing
    assert not X.levels_check([1200, 1205, 1210], 10, 1195.3, 1244.9)[0]  # not a multiple of 10
    assert not X.levels_check([1200, 1210, 1220], 10, 1195.3, 1244.9)[0]  # the run stops two levels short of the DEM's top
    assert not X.levels_check([], 10, 0, 100)[0]


def test_vertices_pass_within_half_an_interval_and_fail_when_the_levels_move(tt):
    X, _ = tt
    elev = np.array([1200.0, 1210.0, 1220.0, 1230.0] * 50)
    near = elev + np.array([0.1, -0.2, 3.0, -4.9] * 50)
    assert X.vertex_check(elev, near, 10.0)[0]
    far = elev + 6.0  # beyond half an interval of 10
    ok, rep = X.vertex_check(elev, far, 10.0)
    assert not ok and rep["share"] == 0.0
    assert not X.vertex_check(elev, np.full(elev.shape, np.nan), 10.0)[0]  # no DEM value is not a pass
    # inside half an interval everywhere, but not on the line: the 99th percentile holds a vertex to the line's own height
    ok, rep = X.vertex_check(elev, elev + 3.0, 10.0, p99_max=0.5)
    assert not ok and rep["p99"] == pytest.approx(3.0) and X.vertex_check(elev, elev + 3.0, 10.0)[0]
    assert X.band_check([100, 200], [200, 300], [150.0, 250.0])[0] and not X.band_check([100, 200], [200, 300], [250.0, 150.0])[0]


def test_index_contours_are_every_fifth_line(tt):
    X, _ = tt
    assert X.is_major(1250.0, 10.0) and X.is_major(1200.0, 10.0) and not X.is_major(1210.0, 10.0)
    assert X.is_major(1250.0, 50.0) and not X.is_major(1300.0, 50.0)  # 250 m for the 50 m set


def test_basin_cells_tile_the_dem_from_its_corner_and_meet_on_pixel_edges(tt, tmp_path):
    X, _ = tt
    from shapely import wkt

    dem = write_dem(tmp_path / "dem.tif", np.zeros((300, 450), dtype="float32"), res=100.0)  # 45 km by 30 km at 100 m, from (X0, Y0)
    cells = X.basin_cells(dem, cell_m=20000.0)
    assert [(i, j) for i, j, _ in cells] == [(0, 0), (1, 0), (2, 0), (0, 1), (1, 1)] + [(2, 1)]
    boxes = {(i, j): wkt.loads(w).bounds for i, j, w in cells}
    assert boxes[(0, 0)] == (X0, Y0 - 20000.0, X0 + 20000.0, Y0)
    assert boxes[(2, 1)] == (X0 + 40000.0, Y0 - 30000.0, X0 + 45000.0, Y0 - 20000.0)  # the last cells stop at the DEM's edge
    grown = {(i, j): wkt.loads(w).bounds for i, j, w in X.basin_cells(dem, cell_m=20000.0, overlap_m=100.0)}
    assert grown[(1, 0)][0] == X0 + 20000.0 - 100.0 and grown[(0, 0)][0] == X0  # a join overlaps by a pixel; the DEM's own edge does not grow
    assert sum(wkt.loads(w).area for _, _, w in cells) == pytest.approx(45000.0 * 30000.0)


def test_the_sampled_vertices_are_vertices_of_the_lines(tt):
    X, _ = tt
    import shapely

    line = shapely.LineString([(-104.6, 31.6), (-104.59, 31.61), (-104.58, 31.6)])
    inner = X.sample_vertices([shapely.to_wkb(line)] * 3, per_line=2)
    assert inner == [(-104.59, 31.61)] * 3  # one interior vertex of a three-vertex line
    ends = X.sample_vertices([shapely.to_wkb(line)] * 3, per_line=2, part="ends")
    assert len(ends) == 6 and set(ends) == {(-104.6, 31.6), (-104.58, 31.6)}


def cone_dem(h=300, w=300, res=10.0):
    j, i = np.meshgrid(np.arange(w), np.arange(h))
    r = np.hypot(i - h / 2, j - w / 2) * res
    return (1000.0 + 300.0 - 0.2 * r).astype("float32")  # a cone: 1300 m at the centre, falling 0.2 m for each metre out


def test_mvt_features_name_the_properties_of_a_contour_and_a_band(tt, spark):
    X, _ = tt
    lines = spark.createDataFrame([(1250.0, b"x"), (1210.0, b"y")], "elev_m double, geom_wkb binary")
    rows = X.mvt_features(lines, X.MVT_LAYERS[1]).collect()  # contour_10m
    assert [(r.attrs.elev, r.attrs.interval, r.attrs.major) for r in rows] == [(1250, 10, 1), (1210, 10, 0)]
    bands = spark.createDataFrame([(800.0, 1000.0, 0, b"x")], "lower_m double, upper_m double, band int, geom_wkb binary")
    r = X.mvt_features(bands, X.MVT_LAYERS[2]).collect()[0]  # isoband_200m
    assert (r.attrs.lower, r.attrs.upper, r.attrs.band) == (800, 1000, 0)
    assert {m["id"] for m in X.vector_layers_metadata()} == {"contour_50m", "contour_10m", "isoband_200m", "isoband_50m"}


@needs_osgeo
def test_gbx_contours_and_bands_of_a_cone_agree_with_the_dem(tt, spark, tmp_path):
    X, K = tt
    from databricks.labs.gbx import register
    from pyspark.sql import functions as F

    register(spark, only=["gbx_rst_fromfile", "gbx_rst_contour", "gbx_rst_isoband"])
    dem = write_dem(tmp_path / "cone.tif", cone_dem())
    zone = lonlat_box(X0, Y0 - 3000, X0 + 3000, Y0)
    cells = [X.Cell("cone", "lease", dem, zone.wkt, "EPSG:4326", 10.0)]
    lines = X.contour_rows(spark, cells).collect()
    levels = sorted({r.elev_m for r in lines})
    lo, hi = X.dem_min_max(dem, zone.wkt, "EPSG:4326", 10.0)
    ok, why = X.levels_check(levels, 10.0, lo, hi)
    assert ok, why
    assert {r.interval_m for r in lines} == {10.0} and all(r.scope == "lease" for r in lines)
    import shapely

    # every line of the cone is a closed ring at its height: the vertices read back from the DEM within a centimetre of the level
    pts, elev = [], []
    for r in lines[:40]:
        g = shapely.from_wkb(bytes(r.geom_wkb))
        for x, y in list(g.coords)[:3]:
            lon, lat = lonlat_of(x, y)
            pts.append((lon, lat))
            elev.append(r.elev_m)
    heights = X.dem_bilinear(dem, pts, crs="EPSG:4326")
    ok, rep = X.vertex_check(elev, heights, 10.0)
    assert ok and rep["max"] < 0.05, rep
    assert not X.vertex_check([e + 10.0 for e in elev], heights, 10.0)[0]
    bands = X.isoband_rows(spark, cells).collect()
    assert {r.band for r in bands} and all(r.lower_m < r.upper_m for r in bands)
    x_area = sum(shapely.from_wkb(bytes(r.geom_wkb)).area for r in bands) / 4046.8564224
    want = X.band_area_acres(dem, zone.wkt, X.LEASE_BREAKS)
    assert abs(x_area - want) <= 0.01 * want, (x_area, want)


@needs_osgeo
def test_a_cell_that_gave_no_result_is_a_marker_the_writer_fails_on_never_a_gap(tt, spark, tmp_path):
    """A cell whose window cannot be read is NULL for the call, and the explode after it drops a NULL: the rows carry it as a `lost` marker with
    its reason, `settle_cells` fails on it, and a cell with no line (flat) is no marker. The same for the bands."""
    X, K = tt
    from databricks.labs.gbx import register

    register(spark, only=["gbx_rst_fromfile", "gbx_rst_contour", "gbx_rst_isoband"])
    dem = write_dem(tmp_path / "cone.tif", cone_dem())
    zone = lonlat_box(X0, Y0 - 3000, X0 + 3000, Y0)
    flat = write_dem(tmp_path / "flat.tif", np.full((300, 300), 1203.0, dtype="float32"))
    good = X.Cell("good", "lease", dem, zone.wkt, "EPSG:4326", 10.0)
    gone = X.Cell("gone", "lease", str(tmp_path / "missing.tif"), zone.wkt, "EPSG:4326", 10.0)
    level = X.Cell("level", "lease", flat, zone.wkt, "EPSG:4326", 10.0)
    for make in (X.contour_rows, X.isoband_rows):
        rows = make(spark, [good, gone, level])
        lost = X.lost_cells(rows)
        assert [a for a, _ in lost] == ["gone"], lost
        assert "no tile" in lost[0][1] and "GDAL" in lost[0][1], lost
        assert rows.where("area = 'good' and geom_wkb is not null").count() > 0
    table = "terrain_settle_probe"
    try:
        with pytest.raises(RuntimeError, match="gone: the window read gave no tile.*Fix:"):
            X.settle_cells(spark, X.contour_rows(spark, [good, gone]), table)
        whole = X.settle_cells(spark, X.contour_rows(spark, [good, level]), table)
        assert whole.columns == ["area", "scope", "interval_m", "elev_m", "geom_wkb"] and whole.count() > 0
        assert {r.area for r in whole.select("area").distinct().collect()} == {"good"}  # the flat cell has no line, and is no gap
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


# --- the area products -----------------------------------------------------------------------------------------------------------


def write_naip(path, x0, y0, w, h, res=0.6, value=120, count=4):
    path.parent.mkdir(parents=True, exist_ok=True)
    a = np.full((count, h, w), value, dtype="uint8")
    a[3] = 200  # the near-infrared band
    a[0] += (np.arange(w)[None, :] % 50).astype("uint8")  # something to see
    with rasterio.open(path, "w", driver="GTiff", height=h, width=w, count=count, dtype="uint8", crs=UTM13, transform=from_origin(x0, y0, res, res), tiled=True, blockxsize=256, blockysize=256) as d:
        d.write(a)
    return str(path)


def synthetic_lease(tmp_path):
    """Two NAIP files side by side (2024) and one older (2022), and a lease polygon over the seam, in EPSG:4326."""
    root = tmp_path / "naip"
    a24 = write_naip(root / "2024" / "a.tif", X0, Y0, 3000, 3000)
    b24 = write_naip(root / "2024" / "b.tif", X0 + 1800, Y0, 3000, 3000)  # adjoins a: 1,800 m from its left edge
    a22 = write_naip(root / "2022" / "a.tif", X0, Y0, 3000, 3000, value=80)
    far = write_naip(root / "2024" / "far.tif", X0 + 20000, Y0, 500, 500)  # 20 km east: not over the lease
    lease = lonlat_box(X0 + 1200, Y0 - 1000, X0 + 2400, Y0 - 300)  # 1,200 m by 700 m across the seam
    return [a24, b24, a22, far], lease


def test_the_newest_flight_over_the_lease_is_chosen_and_a_far_file_is_left_out(tt, tmp_path):
    X, _ = tt
    files, lease = synthetic_lease(tmp_path)
    year, kept, note = X.naip_choice(files, lease.wkt)
    assert year == 2024 and [Path(f).name for f in kept] == ["a.tif", "b.tif"] and "2024 flight, 2 file(s) at 0.6 m" in note
    assert X.naip_choice(files[2:3], lease.wkt)[0] == 2022  # only the old flight: it is what there is
    assert X.naip_choice(files[3:], lease.wkt)[0] is None  # nothing over the lease


def test_files_of_two_pixel_sizes_keep_the_size_that_covers_more_of_the_lease(tt, tmp_path):
    X, _ = tt
    root = tmp_path / "naip" / "2024"
    coarse = write_naip(root / "c.tif", X0, Y0, 3000, 3000)  # 0.6 m, over the whole lease
    fine = write_naip(root / "f.tif", X0 + 2300, Y0, 3000, 5000, res=0.3)  # 0.3 m, over a corner of it
    lease = lonlat_box(X0 + 1200, Y0 - 1000, X0 + 2400, Y0 - 300)
    year, kept, note = X.naip_choice([coarse, fine], lease.wkt)
    assert [Path(f).name for f in kept] == ["c.tif"] and "1 file(s) at another pixel size left out" in note


def test_chunks_cover_the_lease_box_on_the_pixel_grid_and_meet_on_pixel_edges(tt, tmp_path):
    X, _ = tt
    from shapely import wkt

    files, lease = synthetic_lease(tmp_path)
    from databricks.labs.gbx.ds._mosaic import mint_vrt

    vrt = mint_vrt(files[:2], out=str(tmp_path / "n.vrt"))
    chunks = X.chunk_windows(vrt, lease.wkt, "EPSG:4326", chunk_px=500)
    boxes = [wkt.loads(w) for _, _, w in chunks]
    import pyproj
    from shapely.ops import transform, unary_union

    union = unary_union(boxes)
    box_utm = transform(pyproj.Transformer.from_crs("EPSG:4326", "EPSG:26913", always_xy=True).transform, lease)
    assert union.contains(box(*box_utm.bounds)) and len(chunks) > 1
    assert sum(b.area for b in boxes) == pytest.approx(union.area, rel=1e-9)  # no overlap
    for b in boxes:  # every edge on a 0.6 m pixel edge of the raster, counted from its corner
        assert all(abs(((v - (X0 if i % 2 == 0 else Y0)) / 0.6) - round((v - (X0 if i % 2 == 0 else Y0)) / 0.6)) < 1e-6 for i, v in enumerate(b.bounds))


@pytest.fixture()
def products(tt, spark, tmp_path, monkeypatch):
    X, K = tt
    from databricks.labs.gbx import register

    register(spark, only=["gbx_rst_fromfile", "gbx_rst_clip", "gbx_rst_cog_convert"])
    root = tmp_path / "vol"
    (root / "cogs").mkdir(parents=True)
    monkeypatch.setattr(K, "products_root", lambda c: str(root / "products"))
    monkeypatch.setattr(K, "dirs", lambda c: {"raw": str(root / "raw"), "cogs": str(root / "cogs"), "tiles": str(root / "tiles")})
    return X, K, root


@needs_osgeo
def test_the_dem_product_is_a_cog_that_covers_the_lease(products, spark, tmp_path):
    X, K, root = products
    z = bumpy(h=800, w=800)
    dem = write_dem(root / "cogs" / "dem_10m.cog", z)
    lease = lonlat_box(X0 + 1500, Y0 - 3500, X0 + 3500, Y0 - 1500)
    out = K.dem_product(spark, {}, "lease", lease.wkt)
    assert out.endswith("/products/lease/dem.tif")
    problems, facts = X.product_check(out, lease.wkt, "EPSG:26913", 10.0)
    assert problems == [] and facts["res"] == (10.0, 10.0) and facts["filled"] > 0.99
    with rasterio.open(out) as d, rasterio.open(dem) as s:  # the heights are the DEM's
        win = rasterio.windows.from_bounds(*d.bounds, s.transform).round_offsets().round_lengths()
        a, b = d.read(1), s.read(1, window=win)
        both = (a != d.nodata) & (b != s.nodata)
        assert np.array_equal(a[both], b[both])


@needs_osgeo
def test_the_naip_product_is_a_cog_made_of_chunks_that_covers_the_lease(products, spark, tmp_path):
    X, K, root = products
    files, lease = synthetic_lease(tmp_path)
    _, kept, _ = X.naip_choice(files, lease.wkt)
    import unittest.mock as mock

    with mock.patch.object(X, "PRODUCT_CHUNK_PX", 600):
        out = K.naip_product(spark, {}, "lease", lease.wkt, kept)
    assert out.endswith("/products/lease/naip.tif")
    problems, facts = X.product_check(out, lease.wkt, "EPSG:26913", 0.6)
    assert problems == [] and facts["count"] == 4 and facts["filled"] > 0.99
    assert not (root / "products" / ".work_lease").exists()  # the scratch is gone


@needs_osgeo
def test_a_product_with_the_wrong_pixel_size_crs_or_lease_fails_the_check(tt, tmp_path):
    X, _ = tt
    files, lease = synthetic_lease(tmp_path)
    ok_file = files[0]
    problems, _ = X.product_check(ok_file, lease.wkt, "EPSG:26913", 0.3)  # wrong stated pixel size
    assert any("pixel size" in p for p in problems)
    problems, _ = X.product_check(ok_file, lonlat_box(X0 + 9000, Y0 - 9000, X0 + 9500, Y0 - 8500).wkt, "EPSG:26913", 0.6)  # a lease it does not cover
    assert any("do not cover" in p for p in problems)
    problems, _ = X.product_check(ok_file, lease.wkt, "EPSG:32613", 0.6)  # wrong stated CRS
    assert any("CRS" in p for p in problems)


@needs_osgeo
def test_the_validator_rejects_a_striped_geotiff_and_the_check_names_it(tt, tmp_path):
    X, _ = tt
    path = tmp_path / "striped.tif"
    a = np.full((2000, 2000), 7, dtype="uint8")
    with rasterio.open(path, "w", driver="GTiff", height=2000, width=2000, count=1, dtype="uint8", crs=UTM13, transform=from_origin(X0, Y0, 0.6, 0.6), tiled=False) as d:
        d.write(a, 1)  # untiled, no overviews: not a Cloud Optimized GeoTIFF
    assert X.cog_errors(str(path))  # GDAL's validator refuses it
    lease = lonlat_box(X0 + 100, Y0 - 800, X0 + 700, Y0 - 200)
    problems, _ = X.product_check(str(path), lease.wkt, "EPSG:26913", 0.6)
    assert any(p.startswith("not a valid COG") for p in problems)


@needs_osgeo
def test_the_product_check_compares_with_the_sources_not_the_file(products, spark, tmp_path):
    X, K, root = products
    z = bumpy(h=800, w=800)
    src = write_dem(root / "cogs" / "dem_10m.cog", z)
    lease = lonlat_box(X0 + 1500, Y0 - 3500, X0 + 3500, Y0 - 1500)
    out = K.dem_product(spark, {}, "lease", lease.wkt)
    rows = [{"aoi_name": "lease", "kind": "dem", "path": out, "bytes": Path(out).stat().st_size}]
    facts = X.raster_facts(src)
    right = {("lease", "dem"): (facts["crs"], 10.0)}
    assert X.products_problems(rows, {"lease": lease.wkt}, right)[0][2] == []
    for wrong in ((facts["crs"], 5.0), ("EPSG:32613", 10.0)):  # a product asked for at another pixel size or in another CRS
        problems = X.products_problems(rows, {"lease": lease.wkt}, {("lease", "dem"): wrong})[0][2]
        assert problems and any("pixel size" in p or "CRS" in p for p in problems)
    assert X.products_problems(rows, {"lease": lease.wkt}, {})[0][2]  # nothing to check against is a problem, not a pass
    assert X.naip_source_facts(synthetic_lease(tmp_path)[0][:2]) == ("EPSG:26913", 0.6)
    with pytest.raises(ValueError, match="differ"):
        X.naip_source_facts([write_naip(tmp_path / "x" / "a.tif", X0, Y0, 300, 300), write_naip(tmp_path / "x" / "b.tif", X0, Y0, 300, 300, res=0.3)])


@needs_osgeo
def test_a_taller_structure_is_seen_from_more_ground(tt, spark, tmp_path):
    X, K = tt
    from databricks.labs.gbx import register

    register(spark, only=["gbx_rst_fromfile", "gbx_rst_viewshed", "gbx_rst_stats_partial"])
    dem = write_dem(tmp_path / "wall.tif", wall_dem(h=400, w=400, wall_height=40.0))
    lon, lat = lonlat_of(X0 + 1000, Y0 - 2000)
    pad = {"pad_id": "t", "aoi_name": "t", "lon": lon, "lat": lat}
    low, tall = K.visible_pixels_at(spark, dem, 2.0, pad), K.visible_pixels_at(spark, dem, 200.0, pad)
    assert tall > low  # from 200 m the ground behind a 40 m wall comes into view, as it does not from 2 m


def test_a_line_is_cut_to_its_cells_box_and_a_line_with_no_box_is_kept(tt):
    X, _ = tt
    import shapely

    line = shapely.to_wkb(shapely.LineString([(0, 0), (10, 0), (10, 10), (20, 10)]))
    assert X.clip_line(line, None) == [bytes(line)]
    pieces = X.clip_line(line, "0.0,-1.0,10.5,11.0")  # the box ends 0.5 past the turn: the rest of the line is out
    assert [shapely.from_wkb(b).length for b in pieces] == [pytest.approx(20.5)]
    two = X.clip_line(shapely.to_wkb(shapely.LineString([(0, 0), (30, 0), (30, 5), (0, 5)])), "10.0,-1.0,20.0,6.0")
    assert sorted(shapely.from_wkb(b).length for b in two) == [pytest.approx(10.0), pytest.approx(10.0)]  # in at the bottom, in at the top
    assert X.clip_line(line, "100.0,100.0,200.0,200.0") == []  # wholly outside


@needs_osgeo
def test_contours_across_a_cell_join_are_in_one_cell_only(tt, spark, tmp_path):
    X, _ = tt
    import shapely
    from databricks.labs.gbx import register

    register(spark, only=["gbx_rst_fromfile", "gbx_rst_contour"])
    dem = write_dem(tmp_path / "cone.tif", cone_dem(h=400, w=400))  # 4 km square
    cells = X.contour_cells(dem, {}, cell_m=2000.0)  # a 2 x 2 grid of cells, traced with an overlap of one pixel
    assert len(cells) == 4 and all(c.clip for c in cells)
    boxes = {c.area: [float(v) for v in c.clip.split(",")] for c in cells}
    whole = X.Cell("one", "basin", dem, shapely.box(X0, Y0 - 4000, X0 + 4000, Y0).wkt, "EPSG:26913", 40.0)
    single = X.contour_rows(spark, [whole]).collect()
    cut = X.contour_rows(spark, cells).collect()
    uncut = X.contour_rows(spark, [c._replace(clip=None) for c in cells]).collect()

    def length(rows):
        return sum(shapely.from_wkb(bytes(r.geom_wkb)).length for r in rows)

    assert {r.elev_m for r in cut} == {r.elev_m for r in single}
    assert length(cut) == pytest.approx(length(single), rel=0.005)  # no stretch counted twice
    assert length(uncut) > length(single) * 1.01  # without the cut the overlap strips are drawn by both cells: the test can fail
    for r in cut:  # every stretch lies in its own cell
        x0, y0, x1, y1 = boxes[r.area]
        bx0, by0, bx1, by1 = shapely.from_wkb(bytes(r.geom_wkb)).bounds
        assert bx0 >= x0 - 1e-6 and by0 >= y0 - 1e-6 and bx1 <= x1 + 1e-6 and by1 <= y1 + 1e-6
    # the pieces of a line that crosses a join meet at the join: cut features end on a cell box edge
    assert len(cut) > len(single)


def test_join_strips_and_the_overlap_of_two_cells_are_measured(tt):
    X, _ = tt
    import shapely

    boxes = {"a": (0.0, 0.0, 100.0, 100.0), "b": (100.0, 0.0, 200.0, 100.0), "c": (0.0, -100.0, 100.0, 0.0)}
    strips = X.join_strips(boxes, 10.0)
    assert (90.0, 0.0, 110.0, 100.0) in strips and (0.0, -10.0, 100.0, 10.0) in strips and len(strips) == 2  # a|b and c under a; b and c only touch at a corner
    line = shapely.LineString([(80, 50), (120, 50)])
    twice = [("a", 1250.0, line), ("b", 1250.0, shapely.LineString([(95, 50), (120, 50)]))]  # both cells draw 95 to 100... and past it
    assert X.stretch_overlap_m(twice) == pytest.approx(25.0)
    cut = [("a", 1250.0, shapely.LineString([(80, 50), (100, 50)])), ("b", 1250.0, shapely.LineString([(100, 50), (120, 50)]))]
    assert X.stretch_overlap_m(cut) == 0.0  # pieces that meet at the join share a point, not a stretch
    assert X.stretch_overlap_m([("a", 1250.0, line), ("b", 1300.0, line)]) == 0.0  # another height is another line


@needs_osgeo
def test_the_join_check_sees_the_uncut_trace_and_passes_the_cut_one(tt, spark, tmp_path):
    X, _ = tt
    import shapely
    from databricks.labs.gbx import register

    register(spark, only=["gbx_rst_fromfile", "gbx_rst_contour"])
    dem = write_dem(tmp_path / "cone.tif", cone_dem(h=400, w=400))
    cells = X.contour_cells(dem, {}, cell_m=2000.0)
    boxes = {c.area: tuple(float(v) for v in c.clip.split(",")) for c in cells}
    strips = X.join_strips(boxes, 2 * X.BASIN_CONTOUR_RES_M)
    assert len(strips) == 4

    def pieces(cs):
        out = []
        for r in X.contour_rows(spark, cs).collect():
            g = shapely.from_wkb(bytes(r.geom_wkb))
            if any(g.intersects(shapely.box(*sb)) for sb in strips):
                out.append((r.area, r.elev_m, g))
        return out

    cut, uncut = pieces(cells), pieces([c._replace(clip=None) for c in cells])
    assert cut and X.stretch_overlap_m(cut) < 1.0 and all(X.inside_box(g.bounds, boxes[a]) for a, _, g in cut)
    assert X.stretch_overlap_m(uncut) > 100.0  # the overlap strips of the uncut trace are drawn by both cells: the check can fail
    assert not all(X.inside_box(g.bounds, boxes[a]) for a, _, g in uncut)


def test_a_cell_that_crosses_a_level_but_has_no_line_is_found_and_a_flat_cell_is_not(tt):
    X, _ = tt
    cells = [X.Cell("a", "basin", "d", "g", "EPSG:26913", 40.0), X.Cell("b", "basin", "d", "g", "EPSG:26913", 40.0), X.Cell("c", "basin", "d", "g", "EPSG:26913", 40.0), X.Cell("lease", "lease", "d", "g", "EPSG:4326", 10.0)]
    ranges = {"a": (801.0, 903.0), "b": (810.0, 840.0), "c": (803.0, 1203.0)}
    assert X.levels_between(801.0, 903.0, 50.0) == [850.0, 900.0] and X.levels_between(810.0, 840.0, 50.0) == []
    assert X.levels_between(800.0, 900.0, 50.0) == [850.0]  # a level the range only reaches is not crossed
    assert X.empty_cells(cells, {"c": 40}, ranges) == [("a", 801.0, 903.0)]  # a has levels and no line; b is flat; c has lines
    assert X.empty_cells(cells, {"a": 3, "c": 40}, ranges) == []
    assert X.empty_cells(cells, {"c": 40}, {**ranges, "a": None}) == []  # a window with no height has no line, and is right to
