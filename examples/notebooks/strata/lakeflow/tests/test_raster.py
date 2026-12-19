"""Rasters: the terrain derived from the DEM, the NLCD window, the FILE rows, the AOI statistics and the raster tiles.

Slope is a percent grade (rise over run times 100). Every raster here is synthetic and tiny: a plane of a known grade, a
100 x 100 slope tile with half its pixels at 15% and half at 5%, a land-cover tile of known classes.
"""

import os
import zipfile
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import rasterio
import raster as R
import terrain_oracle as O
from rasterio.crs import CRS
from rasterio.transform import from_origin
from rasterio.warp import transform_bounds
from shapely.geometry import Polygon, box

import pytest
from pyspark.sql import functions as F

pytestmark = pytest.mark.filterwarnings("ignore")

LAKEFLOW = Path(__file__).resolve().parent.parent

UTM13 = CRS.from_epsg(32613)  # the synthetic rasters: zone 13N, the central meridian at x = 500000
X0, Y0 = 500000.0, 3540000.0


def write_tif(path, array, transform, crs=UTM13, nodata=None, dtype=None, **kw):
    array = np.asarray(array)
    if array.ndim == 2:
        array = array[None]
    with rasterio.open(
        path, "w", driver="GTiff", height=array.shape[1], width=array.shape[2], count=array.shape[0],
        dtype=dtype or array.dtype, crs=crs, transform=transform, nodata=nodata, tiled=True, blockxsize=256, blockysize=256, **kw
    ) as d:
        d.write(array.astype(dtype or array.dtype))
    return str(path)


def lonlat_polygon(x0, y0, x1, y1, crs=UTM13):
    """A UTM rectangle as a lon/lat polygon (the AOI of a test)."""
    from rasterio.warp import transform

    xs, ys = transform(crs, "EPSG:4326", [x0, x1, x1, x0], [y0, y0, y1, y1])
    return Polygon(zip(xs, ys))


# --- the terrain ---------------------------------------------------------------------------------------------------------


def ramp(h=40, w=40, grade=0.15, res=10.0, axis="x"):
    j, i = np.meshgrid(np.arange(w), np.arange(h))
    return (grade * res * (j if axis == "x" else i)).astype("float32") + 1000.0


def test_slope_of_a_plane_is_its_grade_in_percent():
    z = ramp(grade=0.15)
    s = O.horn_slope_pct(z, 10.0, 10.0)
    assert np.allclose(s[1:-1, 1:-1], 15.0, atol=1e-3)
    assert np.allclose(O.horn_slope_pct(ramp(grade=0.05, axis="y"), 10.0, 10.0)[1:-1, 1:-1], 5.0, atol=1e-3)


def test_slope_edges_and_the_neighbours_of_nodata_are_nodata():
    z = ramp()
    z[20, 20] = R.NODATA
    s = O.horn_slope_pct(z, 10.0, 10.0)
    assert (s[0] == R.NODATA).all() and (s[:, -1] == R.NODATA).all()
    assert (s[19:22, 19:22] == R.NODATA).all()
    assert s[18, 18] == pytest.approx(15.0, abs=1e-3)


def test_hillshade_of_flat_ground_is_the_sine_of_the_sun_altitude():
    flat = np.full((10, 10), 500.0, dtype="float32")
    hs = O.horn_hillshade(flat, 10.0, 10.0, altitude=45.0)
    assert hs.dtype == np.uint8
    assert (hs[1:-1, 1:-1] == int(1 + 254 * np.sin(np.radians(45)))).all()
    assert (hs[0] == 0).all()


def test_hillshade_is_brighter_facing_the_sun():
    # azimuth 315 is the north-west: ground that rises to the south-east faces the sun, and ground that rises to the north-west does not
    j, i = np.meshgrid(np.arange(30), np.arange(30))
    toward = ((j + i) * 2.0).astype("float32") + 500.0
    away = (-(j + i) * 2.0).astype("float32") + 500.0
    a = O.horn_hillshade(toward, 10.0, 10.0)[15, 15]
    b = O.horn_hillshade(away, 10.0, 10.0)[15, 15]
    assert a > b


def test_the_oracle_overlay_is_coral_from_ten_percent_and_clear_below():
    s = np.array([[5.0, 9.99, 10.0, 15.0, 40.0, O.NODATA]], dtype="float32")
    rgba = O.slope_overlay_rgba(s)
    assert rgba.shape == (4, 1, 6) and rgba.dtype == np.uint8
    assert list(rgba[3, 0]) == [0, 0, 110, 180, 236, 0]  # 10 itself is coral: one comparison, >=, in SQL, overlay and check
    assert list(rgba[:3, 0, 3]) == list(R.CORAL)


def test_the_colour_table_steps_at_the_threshold_and_names_nodata():
    lines = R.slope_color_table().splitlines()
    coral = "255 138 115"
    assert lines[0] == f"nv {coral} 0" and lines[1] == f"0 {coral} 0"
    assert lines[2] == f"9.99999 {coral} 0" and lines[3] == f"10 {coral} 110"
    assert lines[-1] == f"100 {coral} 236"
    values = [float(x.split()[0]) for x in lines[1:]]
    assert values == sorted(values)  # gdaldem takes them in order


def _gbx_terrain_available():
    try:
        from databricks.labs.gbx import _osgeo

        _osgeo.bindings("test")
        return True
    except ImportError:
        return False


needs_osgeo = pytest.mark.skipif(not _gbx_terrain_available(), reason="gbx_rst_slope and gbx_rst_hillshade need GDAL's osgeo from the env wheel (the Docker run with GBX_NATIVE_ROOT has it)")


@needs_osgeo
def test_geobrix_warps_two_geographic_tiles_onto_one_metric_grid_with_no_seam(spark, tmp_path):
    # a plane that rises 0.15 m per metre eastward, cut into two pieces in EPSG:4269 (degrees) that overlap by four pixels
    from databricks.labs.gbx.ds._mosaic import mint_vrt

    lon0, lat1, d = -105.0, 32.05, 1 / 3600 * 3
    w = 60
    cols = np.arange(2 * w)
    x_m = (cols - w) * d * 111320 * np.cos(np.radians(32.0))
    z = np.tile((1000 + 0.15 * x_m).astype("float32"), (60, 1))
    left = write_tif(tmp_path / "a.tif", z[:, :w + 2], from_origin(lon0 - w * d, lat1, d, d), crs="EPSG:4269", nodata=-999999.0)
    right = write_tif(tmp_path / "b.tif", z[:, w - 2:], from_origin(lon0 - 2 * d, lat1, d, d), crs="EPSG:4269", nodata=-999999.0)
    vrt = mint_vrt([left, right], out=str(tmp_path / "dem.vrt"))
    bounds = (lon0 - 40 * d, lat1 - 50 * d, lon0 + 40 * d, lat1 - 5 * d)
    out = R.grid_warp(spark, vrt, bounds, str(tmp_path / "cogs"), "dem", str(tmp_path / "s"), str(tmp_path / "w"), 10.0, resampling="bilinear", as_float=True, chunk=64)
    transform, width, height = R._grid(bounds, R.UTM, 10.0)
    with rasterio.open(out) as m:
        assert m.crs.to_epsg() == 26913 and m.res == (10.0, 10.0) and m.nodata == R.NODATA and m.dtypes[0] == "float32"
        assert (m.width, m.height) == (width, height) and m.transform.c == transform.c and m.transform.f == transform.f
        a = m.read(1)
    inside = a[10:-10, 10:-10]
    assert (inside != R.NODATA).all()  # the seam of the two files, and of the 64-pixel chunks, is filled
    s = O.horn_slope_pct(a, 10.0, 10.0)[10:-10, 10:-10]
    assert np.median(s) == pytest.approx(15.0, abs=1.0)
    assert np.abs(s - 15.0).max() < 1.5  # no step at a chunk edge


def _dem(tmp_path, h=300, w=330, seed=3):
    rng = np.random.default_rng(seed)
    j, i = np.meshgrid(np.arange(w), np.arange(h))
    z = (1000 + 0.12 * 10.0 * j + 40 * np.sin(i / 17.0) + rng.normal(0, 0.3, (h, w))).astype("float32")
    return z, write_tif(tmp_path / "dem.tif", z, from_origin(X0, Y0, 10, 10), nodata=O.NODATA)


def _tiles_back(spark, tmp_path, dem, op, name="t", tile=128, overlap=10):
    out = R.terrain_tiles(spark, dem, str(tmp_path / f"{name}_tiles"), name, op, tile=tile, overlap=overlap, partitions=4)
    scratch = tmp_path / "scratch"
    scratch.mkdir(exist_ok=True)
    return out, R.mosaic_to_cog(out, str(tmp_path / "cogs"), name, str(scratch))


def test_overlapping_tiles_written_and_joined_give_back_the_dem(spark, tmp_path):
    """The plumbing, with no terrain function: cut with overlap, write each tile, join with the VRT, make the COG."""
    z, dem = _dem(tmp_path)
    paths, cog = _tiles_back(spark, tmp_path, dem, lambda c: c)
    assert len(paths) > 6  # the 330 x 300 DEM is cut into 128-pixel tiles that overlap
    with rasterio.open(cog) as d:
        assert d.crs.to_epsg() == 32613 and d.profile["tiled"] and d.profile["blockxsize"] == 512
        assert np.array_equal(d.read(1), z)


def test_the_reader_cuts_the_same_overlapping_tiles_and_a_part_keeps_only_its_rows(spark, tmp_path):
    """`by_reader=True` (the raster_gbx reader's tileSize grid, virtual tiles) writes the tiles `gbx_rst_tooverlappingtiles` writes, pixel for
    pixel; `keep` leaves out the tiles of other rows."""
    z, dem = _dem(tmp_path)
    cut = R.terrain_tiles(spark, dem, str(tmp_path / "cut"), "t", lambda c: c, tile=128, overlap=10, partitions=4)
    read = R.terrain_tiles(spark, dem, str(tmp_path / "read"), "t", lambda c: c, tile=128, overlap=10, partitions=4, by_reader=True)
    assert [os.path.basename(p) for p in cut] == [os.path.basename(p) for p in read] and len(cut) > 6
    for a, b in zip(cut, read):
        with rasterio.open(a) as x, rasterio.open(b) as y:
            assert x.transform == y.transform and np.array_equal(x.read(1), y.read(1))
    from pyspark.sql import functions as F

    part = R.terrain_tiles(spark, dem, str(tmp_path / "part"), "t", lambda c: c, tile=128, overlap=10, partitions=4, by_reader=True,
                           keep=lambda r, c: r < F.lit(100))  # fmt: skip
    assert [os.path.basename(p) for p in part] == [os.path.basename(p) for p in cut if "_r00000_" in os.path.basename(p)]
    # the same part named by its windows of the grid
    first_row = [w for w in R.grid_windows(330, 300, tile=128, overlap=10) if w[1] == 0]
    by_window = R.terrain_tiles(spark, dem, str(tmp_path / "win"), "t", lambda c: c, tile=128, overlap=10, partitions=4, by_reader=True, windows=first_row)
    assert [os.path.basename(p) for p in by_window] == [os.path.basename(p) for p in part]


@needs_osgeo
def test_gbx_slope_on_overlapping_tiles_equals_the_oracle_with_no_seam(spark, tmp_path):
    z, dem = _dem(tmp_path)
    from databricks.labs.gbx.rasterx import functions as rx

    paths, cog = _tiles_back(spark, tmp_path, dem, lambda c: rx.rst_slope(c, "percent", 1.0, 1.0), name="slope")
    want = O.horn_slope_pct(z, 10.0, 10.0)
    with rasterio.open(cog) as d:
        got = d.read(1)
    assert got.shape == want.shape and d.nodata == O.NODATA
    # the tile seams (every 128 - 2 * 11 pixels) have values: only the outer edge of the whole DEM is NoData
    assert (got[1:-1, 1:-1] != O.NODATA).all()
    assert np.allclose(got[1:-1, 1:-1], want[1:-1, 1:-1], atol=5e-3)
    inner = want[1:-1, 1:-1]
    assert (got[1:-1, 1:-1] >= 10).sum() == (inner >= 10).sum()  # the area of a grade of 10 or more


@needs_osgeo
def test_gbx_hillshade_on_overlapping_tiles_matches_the_oracle(spark, tmp_path):
    z, dem = _dem(tmp_path)
    from databricks.labs.gbx.rasterx import functions as rx

    paths, cog = _tiles_back(spark, tmp_path, dem, lambda c: rx.rst_hillshade(c, 315.0, 45.0, 1.0, 1.0, 1.0), name="hill")
    want = O.horn_hillshade(z, 10.0, 10.0)
    with rasterio.open(cog) as d:
        got = d.read(1).astype("float64")
    a, b = got[1:-1, 1:-1], want[1:-1, 1:-1].astype("float64")
    assert abs(a.mean() - b.mean()) < 1.0 and np.abs(a - b).max() <= 2


def test_pointwise_tiles_need_no_overlap(spark, tmp_path):
    """The overlay is cut with no overlap (a colour is a pointwise function): the tiles join with no gap or repeat."""
    z, dem = _dem(tmp_path)
    paths, cog = _tiles_back(spark, tmp_path, dem, lambda c: c, name="p", overlap=0)
    with rasterio.open(cog) as d:
        assert np.array_equal(d.read(1), z)


@needs_osgeo
def test_gbx_color_relief_on_slope_tiles_equals_the_oracle_overlay(spark, tmp_path):
    rng = np.random.default_rng(5)
    slope = rng.uniform(0, 30, (300, 330)).astype("float32")
    slope[:5, :5] = 10.0  # a grade of exactly 10 is coral
    slope[10, :4] = [9.9995, 9.99, 10.0, 10.5]
    slope[20, :3] = O.NODATA
    path = write_tif(tmp_path / "slope.tif", slope, from_origin(X0, Y0, 10, 10), nodata=O.NODATA)
    from databricks.labs.gbx.rasterx import functions as rx

    table = R.slope_color_table()
    paths, cog = _tiles_back(spark, tmp_path, path, lambda c: rx.rst_color_relief(c, table), name="overlay", overlap=0)
    want = O.slope_overlay_rgba(slope)
    with rasterio.open(cog) as d:
        got = d.read()
    assert got.shape == want.shape
    assert ((got[3] > 0) == (want[3] > 0)).all()  # the same pixels are coral: the one comparison, >=
    on = want[3] > 0
    assert (got[:3][:, on] == np.array(R.CORAL)[:, None]).all()
    assert np.abs(got[3].astype(int) - want[3].astype(int)).max() <= 2


# --- NLCD ----------------------------------------------------------------------------------------------------------------

# Albers equal-area on WGS 84 with no authority code: how the 30 m land cover is published
AEA_WGS84 = (
    'PROJCS["AEA        WGS84",GEOGCS["WGS 84",DATUM["WGS_1984",SPHEROID["WGS 84",6378137,298.257223563]],PRIMEM["Greenwich",0],'
    'UNIT["degree",0.0174532925199433]],PROJECTION["Albers_Conic_Equal_Area"],PARAMETER["latitude_of_center",23],'
    'PARAMETER["longitude_of_center",-96],PARAMETER["standard_parallel_1",29.5],PARAMETER["standard_parallel_2",45.5],'
    'PARAMETER["false_easting",0],PARAMETER["false_northing",0],UNIT["metre",1]]'
)


def nlcd_zip(tmp_path):
    classes = np.full((400, 400), 41, dtype="uint8")  # forest everywhere
    classes[100:110, 50:70] = 22  # developed
    classes[150:160, 100:120] = 31  # barren
    inner = tmp_path / "Annual_NLCD_LndCov_2025_CU_C1V2.tif"
    # about (-103.7, 32.0) in this Albers
    from rasterio.warp import transform as tf

    ox, oy = tf("EPSG:4326", CRS.from_wkt(AEA_WGS84), [-104.0], [32.3])
    t = from_origin(ox[0], oy[0], 30, 30)
    write_tif(inner, classes, t, crs=CRS.from_wkt(AEA_WGS84), nodata=250)
    z = tmp_path / "nlcd.zip"
    with zipfile.ZipFile(z, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.write(inner, inner.name)
    return str(z), inner.name, classes


@needs_osgeo
def test_nlcd_window_is_cut_through_vsizip_by_geobrix_and_keeps_its_classes(spark, tmp_path):
    z, inner, classes = nlcd_zip(tmp_path)
    info = R.window_nlcd(spark, z, inner, (-103.99, 32.20, -103.92, 32.29), str(tmp_path / "cogs"), "nlcd", str(tmp_path / "s"), str(tmp_path / "w"))
    with rasterio.open(info["path"]) as d:
        a = d.read(1)
        assert d.crs.to_epsg() == 5070
        assert set(np.unique(a)) <= {22, 31, 41, 250, 0}
        assert 22 in a and 31 in a and 41 in a
        assert d.res == (30.0, 30.0)
    assert a.shape[0] < classes.shape[0]  # a window, not the whole tile
    assert info["source_srid"] is None and "no authority code" in info["note"]
    assert info["target"] == "EPSG:5070"
    declared, srid, note = R.nlcd_crs(z, inner)  # from the header alone, the same words
    assert srid is None and note == info["note"] and declared == info["source_crs"]


# --- the FILE rows -------------------------------------------------------------------------------------------------------


def test_raster_row_has_the_columns_of_the_rasters_table(tmp_path):
    p = write_tif(tmp_path / "image_tx_20240908.tif", np.ones((50, 50), "uint8"), from_origin(X0, Y0, 0.6, 0.6))
    row = R.raster_row(p, "naip", vintage="2024")
    assert set(row) >= {"name", "kind", "vintage", "path", "footprint_wkb", "crs", "res_m"}
    assert row["name"] == "image_tx_20240908" and row["kind"] == "naip" and row["vintage"] == "2024"
    assert row["crs"] == "EPSG:32613" and row["res_m"] == pytest.approx(0.6)
    import shapely

    fp = shapely.from_wkb(row["footprint_wkb"])
    assert -105.1 < fp.bounds[0] < fp.bounds[2] < -104.9 and fp.is_valid


def test_vintage_comes_from_the_folder_name():
    assert R.vintage_of("/Volumes/c/s/data/raw/naip/2024/image_tx.tif") == "2024"
    assert R.vintage_of("/x/y/dem.tif") is None


def test_the_rasters_table_is_documented_column_by_column():
    cols = [c for c, _ in R.RASTERS_COLUMNS]
    assert cols[:7] == ["name", "kind", "vintage", "file", "footprint", "crs", "res_m"]
    assert all(text for _, text in R.RASTERS_COLUMNS)


# --- the AOI statistics --------------------------------------------------------------------------------------------------


@pytest.fixture(scope="module", autouse=True)
def gbx_functions(spark):
    """The GeoBrix SQL functions on the local session (the shared `spark` fixture registers the readers only)."""
    from databricks.labs.gbx import register

    register(spark, only=["gbx_rst_fromfile", "gbx_rst_histogram", "gbx_rst_stats_partial", "gbx_rst_pixelwidth", "gbx_rst_pixelheight", "gbx_rst_xyzpyramid"])


@pytest.fixture(scope="module")
def synthetic_slope(tmp_path_factory, spark):
    """100 x 100 slope tile (half 15%, half 5%, 10 m, EPSG:32613), a 30 m land-cover tile and a DEM over the same square."""
    d = tmp_path_factory.mktemp("stats")
    slope = np.full((100, 100), 5.0, dtype="float32")
    slope[:, :50] = 15.0
    sp = write_tif(d / "slope.tif", slope, from_origin(X0, Y0, 10, 10), nodata=R.NODATA)
    # land cover on a 30 m grid over the same square: 33 x 33 pixels; 12 developed (class 22), 5 barren (31), the rest forest
    nl = np.full((34, 34), 41, dtype="uint8")
    nl[2, 2:14] = 22
    nl[10, 4:9] = 31
    nl_path = write_tif(d / "nlcd.tif", nl, from_origin(X0, Y0 + 10, 30, 30), nodata=250)
    dem = (1000 + np.arange(100)[None, :] * 1.5 * np.ones((100, 1))).astype("float32")
    dp = write_tif(d / "dem.tif", dem, from_origin(X0, Y0, 10, 10), nodata=R.NODATA)
    foot = box(*transform_bounds(UTM13, "EPSG:4326", X0, Y0 - 1000, X0 + 1000, Y0))
    rows = [("slope", sp, 10.0), ("nlcd", nl_path, 30.0), ("dem", dp, 10.0)]
    # the AOI: x from 100 m to 900 m, y from 100 m to 900 m: 400 m of 15% and 400 m of 5%
    aoi = lonlat_polygon(X0 + 100, Y0 - 900, X0 + 900, Y0 - 100)
    return SimpleNamespace(rows=rows, footprint=foot, aoi_wkt=aoi.wkt, area_acres=800 * 800 / R.ACRE_M2, paths=SimpleNamespace(slope=sp, nlcd=nl_path, dem=dp), nlcd=nl)


def rasters_table(spark, synth, name="rasters_t", kinds=("slope", "nlcd", "dem")):
    import shapely
    from pyspark.sql import functions as F

    data = [(k, p, r, bytes(shapely.to_wkb(synth.footprint))) for k, p, r in synth.rows if k in kinds]
    df = spark.createDataFrame(data, "kind string, file string, res_m double, wkb binary")
    df.select("kind", "file", "res_m", F.expr("st_geomfromwkb(wkb, 4326)").alias("footprint")).createOrReplaceTempView(name)
    return name


def run_stats(spark, synth, wkt=None, kinds=("slope", "nlcd", "dem")):
    table = rasters_table(spark, synth, kinds=kinds)
    return {r.metric: r for r in R.aoi_raster_stats(spark, wkt or synth.aoi_wkt, table).collect()}


def test_slope_gt_10pct_acres_is_half_the_aoi(spark, synthetic_slope):
    stats = dict((r.metric, r.value) for r in R.aoi_raster_stats(spark, synthetic_slope.aoi_wkt, rasters_table(spark, synthetic_slope)).collect())
    half = synthetic_slope.area_acres / 2
    assert abs(stats["slope_gt_10pct_acres"] - half) / half < 0.02


def test_mean_slope_is_ten_percent_and_the_metric_names_and_units(spark, synthetic_slope):
    rows = run_stats(spark, synthetic_slope)
    assert rows["mean_slope_pct"].value == pytest.approx(10.0, abs=0.3) and rows["mean_slope_pct"].unit == "pct"
    assert rows["slope_gt_10pct_acres"].unit == "acre" and rows["disturbed_acres"].unit == "acre"
    assert [m for m in rows][:3] == ["slope_gt_10pct_acres", "disturbed_acres", "mean_slope_pct"]


def test_disturbed_acres_count_developed_and_barren_classes_only(spark, synthetic_slope):
    rows = run_stats(spark, synthetic_slope)
    # the AOI covers land-cover pixels whose centres are inside it: count them from the array
    nl = synthetic_slope.nlcd
    xs = X0 + 15 + 30 * np.arange(nl.shape[1])
    ys = Y0 + 10 - 15 - 30 * np.arange(nl.shape[0])
    inx = (xs > X0 + 100) & (xs < X0 + 900)
    iny = (ys > Y0 - 900) & (ys < Y0 - 100)
    sub = nl[np.ix_(iny, inx)]
    expect = np.isin(sub, R.DISTURBED_CLASSES).sum() * 900 / R.ACRE_M2
    assert expect > 0
    assert rows["disturbed_acres"].value == pytest.approx(expect, rel=0.02)


def test_elevation_metrics_follow_the_three_the_app_reads(spark, synthetic_slope):
    rows = run_stats(spark, synthetic_slope)
    assert {"min_elevation_m", "max_elevation_m", "mean_elevation_m"} <= set(rows)
    assert rows["min_elevation_m"].value < rows["mean_elevation_m"].value < rows["max_elevation_m"].value


def test_aoi_outside_rasters_gives_zeros(spark, synthetic_slope):
    stats = run_stats(spark, synthetic_slope, "POLYGON((0 0,0 1,1 1,1 0,0 0))")
    assert stats["slope_gt_10pct_acres"].value == 0 and stats["disturbed_acres"].value == 0 and stats["mean_slope_pct"].value == 0


def test_a_missing_land_cover_raster_gives_zero_disturbance_not_an_error(spark, synthetic_slope):
    stats = run_stats(spark, synthetic_slope, kinds=("slope", "dem"))
    assert stats["disturbed_acres"].value == 0 and stats["slope_gt_10pct_acres"].value > 0


def test_a_large_aoi_reads_a_coarser_window_instead_of_failing(spark, synthetic_slope):
    # the read resolution is the native one for a small AOI and coarser for a big one (the window cap); the formula is pure
    assert R.read_resolution(10.0, 640_000.0) == 10.0
    assert R.read_resolution(10.0, 1e11) > 10.0
    assert (R.read_resolution(10.0, 1e11) ** 2) * R.WINDOW_PIXELS >= 1e11 * 0.99


def test_a_grade_past_the_last_histogram_bucket_still_counts_as_ten_or_more(spark, tmp_path):
    """Buckets are one percent wide up to 1000: the pixels of a grade of 10 or more are the valid ones less the lower buckets."""
    slope = np.full((100, 100), 5.0, dtype="float32")
    slope[:, :25] = 15.0
    slope[:, 25:50] = 2500.0  # a near-vertical face: outside the histogram, still over 10
    path = write_tif(tmp_path / "steep.tif", slope, from_origin(X0, Y0, 10, 10), nodata=O.NODATA)
    import shapely
    from pyspark.sql import functions as F

    foot = box(*transform_bounds(UTM13, "EPSG:4326", X0, Y0 - 1000, X0 + 1000, Y0))
    df = spark.createDataFrame([("slope", path, 10.0, bytes(shapely.to_wkb(foot)))], "kind string, file string, res_m double, wkb binary")
    df.select("kind", "file", "res_m", F.expr("st_geomfromwkb(wkb, 4326)").alias("footprint")).createOrReplaceTempView("steep_t")
    aoi = lonlat_polygon(X0 + 100, Y0 - 900, X0 + 900, Y0 - 100)
    got = {r.metric: r.value for r in R.aoi_raster_stats(spark, aoi.wkt, "steep_t").collect()}
    # across x 100..900 m: 150 m of 15%, 250 m of 2500% and 400 m of 5%, so 400 m of the 800 m width is a grade of 10 or more
    assert got["slope_gt_10pct_acres"] == pytest.approx(400 * 800 / R.ACRE_M2, rel=0.02)


def test_the_sql_file_has_no_placeholder_left_after_the_uc_fill():
    ddl = R.aoi_function_ddl("cat", "strata", "cat.gbx")
    assert "{{" not in ddl and "}}" not in ddl
    assert "CREATE OR REPLACE FUNCTION `cat`.`strata`.aoi_raster_stats(" in ddl
    assert "RETURNS TABLE (metric STRING, value DOUBLE, unit STRING)" in ddl
    assert "`cat`.`gbx`.gbx_rst_fromfile" in ddl and "st_geomfromwkt(aoi_wkt, 4326)" in ddl


def test_the_values_at_points_function_has_plain_parameters_and_reads_each_group_once():
    """`raster_values_at_points` is the function the Genie space attaches in place of the GeoBrix raster functions, whose FILE and GEOMETRY
    parameters stop Genie's chat mode from writing any SQL: its parameters are a string, one JSON string of (id, lon, lat) objects and a boolean (an array of structs gives Genie an internal error)."""
    ddl = R.values_function_ddl("cat", "strata", "cat.gbx")
    assert "{{" not in ddl and "}}" not in ddl
    assert "CREATE OR REPLACE FUNCTION `cat`.`strata`.raster_values_at_points(" in ddl
    assert "points STRING COMMENT" in ddl and "from_json(points, 'ARRAY<STRUCT<id: STRING, lon: DOUBLE, lat: DOUBLE>>')" in ddl and "exact BOOLEAN DEFAULT FALSE" in ddl
    assert "RETURNS TABLE (id STRING, value DOUBLE, read_pixel_m DOUBLE)" in ddl
    # the GeoBrix functions of the GeoBrix schema, one read and one sample call for each group of points; the window is inside the raster
    assert ddl.count("`cat`.`gbx`.gbx_rst_fromfile(") == 1 and ddl.count("`cat`.`gbx`.gbx_rst_samplepoints(") == 1
    assert "st_intersection(b.bx, r.footprint)" in ddl and "FROM `cat`.`strata`.rasters r" in ddl.replace("JOIN", "FROM")
    # the pixel size is the one rule of every function that reads a window (8 million pixels), over the box that is read
    assert R.read_res_sql(res="res_m", area="area_m2") in ddl and "st_area(st_transform(st_envelope(wx), 5070))" in ddl
    assert ddl.count(R.read_res_sql(res="res_m", area="area_m2")) == 1 and "'EPSG:4326', px)" in ddl  # sized once, the read uses that size
    # exact reads cell by cell (0.2 degree), not exact reads one group
    assert "CASE WHEN exact THEN floor(lon / 0.2) END" in ddl and "CASE WHEN exact THEN floor(lat / 0.2) END" in ddl
    # the points never travel as separate arrays: the ids, longitudes and latitudes cannot drift apart
    assert "collect_list(struct(id, lon, lat))" in ddl and "pts[pos].id" in ddl


# --- the tiles -----------------------------------------------------------------------------------------------------------


def test_the_tilesets_and_their_tables():
    from tiles import _raster as T

    by = {t.name: t for t in T.TILESETS}
    assert (by["naip"].zmin, by["naip"].zmax, by["naip"].fmt, by["naip"].table) == (12, 17, "WEBP", "tiles_webp")
    assert all(t.zmin < t.parent <= t.zmax for t in T.TILESETS)
    assert (by["hillshade"].zmin, by["hillshade"].zmax, by["hillshade"].fmt, by["hillshade"].table) == (8, 14, "WEBP", "tiles_webp")
    assert (by["slope"].zmin, by["slope"].zmax, by["slope"].fmt, by["slope"].table) == (8, 14, "PNG", "tiles_png")  # alpha must be exact
    assert T.TABLE_OF_TYPE == {"mvt": "tiles_mvt", "png": "tiles_png", "webp": "tiles_webp"}


def test_expected_tile_count_matches_a_rendered_pyramid(spark, tmp_path):
    from pyspark.sql import functions as F
    from tiles import _raster as T

    rgba = np.zeros((4, 256, 256), dtype="uint8")
    rgba[0], rgba[1], rgba[2], rgba[3] = 255, 138, 115, 200
    # a patch of about 2 km in zone 13 near -105 / 32
    path = write_tif(tmp_path / "overlay.tif", rgba, from_origin(500000, 3540000, 8, 8))
    frame = T.pyramid_frame(spark, [(path, 10, 14)], fmt="PNG")
    rows = frame.collect()
    # the same pyramid in shards: the tiles of each parent from its own window, and the zooms above it from the whole raster
    jobs = T.shard_jobs(path, T.raster_bounds(path), 10, 14, parent=12, low_res=64.0)
    assert sum(1 for j in jobs if j.owner) >= 1 and any(j.owner is None for j in jobs)
    sharded = T.pyramid_frame(spark, jobs, fmt="PNG").collect()
    assert sorted((r.z, r.x, r.y) for r in sharded) == sorted((r.z, r.x, r.y) for r in rows)
    assert len({(r.z, r.x, r.y) for r in sharded}) == len(sharded)  # no tile twice
    with rasterio.open(path) as d:
        bounds = transform_bounds(d.crs, "EPSG:4326", *d.bounds)
    got = {z: sum(1 for r in rows if r.z == z) for z in range(10, 15)}
    assert got == {z: T.expected_tiles(bounds, z) for z in range(10, 15)}
    outline = T.raster_footprint(path)
    assert all(T.expected_tiles(bounds, z, outline) <= T.expected_tiles(bounds, z) for z in range(10, 15))
    assert sum(1 for r in sharded if r.z == 14) >= T.expected_tiles(bounds, 14, outline) * 0.995
    assert all(bytes(r.bytes)[:4] == b"\x89PNG" for r in rows)
    import io

    from PIL import Image

    im = Image.open(io.BytesIO(bytes(rows[-1].bytes)))
    assert im.mode == "RGBA"


def test_a_pixel_of_a_zoom_is_its_ground_width_in_the_units_of_the_raster(tmp_path):
    from tiles import _raster as T

    utm = write_tif(tmp_path / "utm.tif", np.zeros((16, 16), "uint8"), from_origin(X0, Y0, 8, 8))
    deg = write_tif(tmp_path / "deg.tif", np.zeros((16, 16), "uint8"), from_origin(-105.0, 32.0, 0.001, 0.001), crs=CRS.from_epsg(4326))
    # z16 at 32 N: 40075016.686 * cos(32 N) / (256 * 2^16) = 2.026 m
    assert T.pixel_res(utm, 16) == pytest.approx(2.026, abs=0.01)
    assert T.pixel_res(deg, 16) == pytest.approx(2.026 / 111319.49, rel=0.01)
    assert T.pixel_res(utm, 15) == pytest.approx(2 * T.pixel_res(utm, 16), rel=1e-9)


def test_a_read_zoom_sets_the_read_resolution_of_the_parent_windows_only(tmp_path):
    from tiles import _raster as T

    path = write_tif(tmp_path / "p.tif", np.zeros((256, 256), "uint8"), from_origin(X0, Y0, 8, 8))
    own = T.shard_jobs(path, T.raster_bounds(path), 10, 14, parent=12, low_res=64.0)
    fine = T.shard_jobs(path, T.raster_bounds(path), 10, 14, parent=12, low_res=64.0, read_zoom=14)
    assert {j.res for j in own if j.owner} == {None} and [j.res for j in fine if j.owner] == [pytest.approx(T.pixel_res(path, 14))] * len([j for j in fine if j.owner])
    assert [j.res for j in fine if not j.owner] == [64.0]  # the low job reads at the low resolution it was given
    assert [(j.geom, j.owner) for j in own] == [(j.geom, j.owner) for j in fine]


def test_a_window_with_an_owner_renders_the_tiles_under_it_and_none_of_its_margin(spark, tmp_path):
    from tiles import _raster as T

    # 6 km of raster is some 3 z14 tiles a side; a window of a z14 parent with a margin of a z15 tile meets 9 z14 tiles of it
    rgba = np.full((4, 512, 512), 200, dtype="uint8")
    path = write_tif(tmp_path / "o.tif", rgba, from_origin(500000, 3540000, 12, 12))
    jobs = [j for j in T.shard_jobs(path, T.raster_bounds(path), 14, 15, parent=14, low_res=64.0, buffer_zoom=15) if j.owner]
    assert len(jobs) >= 4
    for job in jobs[:3]:
        rows = T.pyramid_frame(spark, [job], fmt="PNG").collect()
        pz, px, py = job.owner
        assert {r.z for r in rows} <= {14, 15}
        assert rows and all((r.x >> (r.z - pz), r.y >> (r.z - pz)) == (px, py) for r in rows), job.owner  # nothing of the margin
        assert len(rows) == len({(r.z, r.x, r.y) for r in rows})


def test_a_low_job_per_tile_renders_the_tiles_under_its_owner_and_together_the_one_low_jobs_tiles(spark, tmp_path, monkeypatch):
    from tiles import _raster as T

    rgba = np.full((4, 700, 700), 200, dtype="uint8")
    path = write_tif(tmp_path / "low.tif", rgba, from_origin(500000, 3540000, 40, 40))  # 28 km: a few z12 tiles
    bounds = T.raster_bounds(path)
    one = [j for j in T.shard_jobs(path, bounds, 11, 15, parent=14, low_res=320.0) if j.zmax == 13]
    assert len(one) == 1 and one[0].owner is None
    want = {(r.z, r.x, r.y) for r in T.pyramid_frame(spark, one, fmt="PNG").collect()}
    monkeypatch.setattr(T, "LOW_JOB_MAX_BYTES", 1)
    per_tile = [j for j in T.shard_jobs(path, bounds, 11, 15, parent=14, low_res=320.0) if j.zmax == 13]
    assert len(per_tile) > 1 and all(j.owner and j.owner[0] == 11 for j in per_tile)
    got = set()
    for job in per_tile:
        rows = T.pyramid_frame(spark, [job], fmt="PNG").collect()
        pz, px, py = job.owner
        assert rows and {r.z for r in rows} <= {11, 12, 13}
        assert all((r.x >> (r.z - pz), r.y >> (r.z - pz)) == (px, py) for r in rows), job.owner  # nothing of the margin
        keys = {(r.z, r.x, r.y) for r in rows}
        assert not got & keys  # a tile once
        got |= keys
    assert got == want


def test_slope_tiles_are_coral_from_ten_percent_and_clear_below(spark, tmp_path):
    from tiles import _raster as T

    slope = np.full((256, 256), 5.0, dtype="float32")
    slope[:, 128:] = 15.0
    out = write_tif(tmp_path / "overlay.tif", O.slope_overlay_rgba(slope), from_origin(500000, 3540000, 8, 8))
    jobs = T.shard_jobs(out, T.raster_bounds(out), 14, 14, parent=14, low_res=64.0)
    frame = T.pyramid_frame(spark, jobs, fmt="PNG")
    import io

    from PIL import Image

    alphas = {}
    for r in frame.collect():
        a = np.asarray(Image.open(io.BytesIO(bytes(r.bytes))).convert("RGBA"))
        alphas[(r.x, r.y)] = a
    allpx = np.concatenate([a.reshape(-1, 4) for a in alphas.values()])
    visible = allpx[allpx[:, 3] > 0]
    assert len(visible) > 0 and (allpx[:, 3] == 0).any()
    assert abs(int(visible[:, 0].mean()) - R.CORAL[0]) <= 2 and abs(int(visible[:, 1].mean()) - R.CORAL[1]) <= 2


# --- the AOI presets -----------------------------------------------------------------------------------------------------


def test_the_escarpment_aoi_is_a_lease_sized_valid_polygon_inside_the_basin():
    import shapely
    from land.sources import BASIN_BBOX, ESCARPMENT_AOI_WKT, HERO_AOI_WKT, LOVING_COUNTY_BBOX

    esc, hero = shapely.from_wkt(ESCARPMENT_AOI_WKT), shapely.from_wkt(HERO_AOI_WKT)
    assert esc.is_valid and esc.geom_type == "Polygon"
    assert box(*BASIN_BBOX).contains(esc)  # inside the DEM, slope and land-cover windows
    assert not esc.intersects(hero) and box(*LOVING_COUNTY_BBOX).contains(esc)  # Loving County, 10 km south of the hero: the 1 m terrain of the scale tier covers both
    assert R.aoi_acres(ESCARPMENT_AOI_WKT) == pytest.approx(R.aoi_acres(HERO_AOI_WKT), rel=0.15)  # lease-sized, as the hero is
    assert 3000 < R.aoi_acres(HERO_AOI_WKT) < 4500


def test_the_preset_table_has_one_row_per_area_and_metric_and_is_documented():
    from land.sources import ESCARPMENT_AOI_WKT, HERO_AOI_WKT

    sql = R.preset_sql("c.s.aoi_raster_stats_preset", "c.s.aoi_raster_stats", {"hero": HERO_AOI_WKT, "escarpment": ESCARPMENT_AOI_WKT})
    assert sql.startswith("CREATE OR REPLACE TABLE c.s.aoi_raster_stats_preset AS")
    assert "SELECT 'hero' AS aoi_name, metric, value, unit FROM c.s.aoi_raster_stats('POLYGON" in sql and "'escarpment'" in sql
    assert list(R.PRESET_COLUMNS) == ["aoi_name", "metric", "value", "unit"]


# --- the task's own rules ------------------------------------------------------------------------------------------------


def test_naip_with_no_year_folder_is_refused_with_a_fix(tmp_path):
    from tiles import raster_task as task

    (tmp_path / "naip" / "2024").mkdir(parents=True)
    (tmp_path / "naip" / "2024" / "a.tif").write_bytes(b"x")
    assert list(task.naip_files(str(tmp_path))) == ["2024"]
    (tmp_path / "naip" / "loose.tif").write_bytes(b"x")
    with pytest.raises(RuntimeError, match="not in a year folder.*Fix:"):
        task.naip_files(str(tmp_path))


def test_the_task_installs_every_geobrix_function_its_two_sql_functions_call():
    """A SQL function is checked when it is made: on a workspace where the serving task has not run yet, `raster_values_at_points` is refused
    unless `gbx_rst_samplepoints` is in the GeoBrix schema, so the raster task installs it with the functions of `aoi_raster_stats`."""
    import re

    from tiles import raster_task as task

    called = set(re.findall(r"gbx_rst_\w+", R.aoi_function_ddl("cat", "sch", "cat.sch_gbx") + R.values_function_ddl("cat", "sch", "cat.sch_gbx")))
    # the names in the comments are not calls: keep the ones that are followed by a parenthesis in the statements
    ddl = R.aoi_function_ddl("cat", "sch", "cat.sch_gbx") + R.values_function_ddl("cat", "sch", "cat.sch_gbx")
    called = {n for n in called if re.search(rf"{n}\(", ddl)}
    assert {"gbx_rst_fromfile", "gbx_rst_samplepoints"} <= called
    assert called <= set(task.UC_FUNCTIONS), sorted(called - set(task.UC_FUNCTIONS))


def test_the_serving_step_makes_both_functions_and_proves_the_wrapper_with_the_points_as_one_json_string(monkeypatch):
    """The step the bundle's raster task runs makes `aoi_raster_stats` and `raster_values_at_points`, then calls the wrapper once: the points go in
    as the JSON string the wrapper takes (an array of structs cast to text is not JSON, the wrapper read no point, and the task failed)."""
    import json
    import re

    from tiles import raster_task as task

    seen = []

    def on_warehouse(warehouse_id, statement, limit_s=900):
        seen.append(statement)
        if "raster_values_at_points('dem'" in statement:
            return [["a", "921.4", "10.0"], ["b", "930.0", "10.0"]]
        if ".aoi_raster_stats(" in statement:
            return [["slope_gt_10pct_acres", "3.95", "acre"]]
        return []

    monkeypatch.setattr(task, "on_warehouse", on_warehouse)
    monkeypatch.setattr(task, "presets", lambda c, warehouse_id: seen.append("PRESETS"))
    task.install_uc({"catalog": "cat", "schema": "sch"}, "/Volumes/x/geobrix.whl", "wh", gbx_schema="cat.sch_gbx")
    made = [s for s in seen if "CREATE OR REPLACE FUNCTION" in s]
    assert [re.search(r"FUNCTION `cat`.`sch`.(\w+)", m).group(1) for m in made] == ["aoi_raster_stats", "raster_values_at_points"]
    call = next(s for s in seen if "raster_values_at_points('dem'" in s)
    points = call.split("'dem', '", 1)[1].rsplit("', true)", 1)[0]
    assert [p["id"] for p in json.loads(points)] == ["a", "b"] and "named_struct" not in call and "array(" not in call
    assert seen.index(call) > seen.index(made[1]) and seen[-1] == "PRESETS"
    with pytest.raises(RuntimeError, match="raster_values_at_points gave"):
        monkeypatch.setattr(task, "on_warehouse", lambda w, s, limit_s=900: [] if "raster_values_at_points('dem'" in s else [["m", "1", "u"]])
        task.install_uc({"catalog": "cat", "schema": "sch"}, "/Volumes/x/geobrix.whl", "wh", gbx_schema="cat.sch_gbx")


def test_the_serving_step_skips_the_functions_when_unity_catalog_lacks_gbx_rst_fromfile_and_does_not_crash(monkeypatch, capsys):
    """Where `gbx_rst_fromfile` is not in the schema the two creates are refused. The step
    says so once for each function, skips the calls and the presets that need them, and finishes."""
    from tiles import raster_task as task

    seen = []

    def on_warehouse(warehouse_id, statement, limit_s=900):
        seen.append(statement)
        if "CREATE OR REPLACE FUNCTION" in statement:
            raise RuntimeError(
                f"statement failed on warehouse {warehouse_id}: [UNRESOLVED_ROUTINE] Cannot resolve routine `cat`.`sch_gbx`.`gbx_rst_fromfile` on search path [..]. "
                f"SQLSTATE: 42883. Statement: {statement[:200]}"
            )
        return []

    monkeypatch.setattr(task, "on_warehouse", on_warehouse)
    monkeypatch.setattr(task, "presets", lambda c, warehouse_id: seen.append("PRESETS"))
    task.install_uc({"catalog": "cat", "schema": "sch"}, "/Volumes/x/geobrix.whl", "wh", gbx_schema="cat.sch_gbx")
    out = capsys.readouterr().out.splitlines()
    skipped = [x for x in out if x.startswith("SKIPPED cat.sch.")]
    assert [x.split(":")[0] for x in skipped[:2]] == ["SKIPPED cat.sch.aoi_raster_stats", "SKIPPED cat.sch.raster_values_at_points"]
    assert all("gbx_rst_fromfile" in x and "2026.48" in x and "Known limitations" in x for x in skipped[:2]) and "PRESETS" not in seen
    assert not any(s.startswith("SELECT") and "gbx_rst_fromfile(CAST(NULL" not in s for s in seen)  # no call of a function that is not there
    # any other refusal still stops the step
    monkeypatch.setattr(task, "on_warehouse", lambda w, s, limit_s=900: (_ for _ in ()).throw(RuntimeError("statement failed: [PARSE_SYNTAX_ERROR] x. Statement: y")))
    with pytest.raises(RuntimeError, match="PARSE_SYNTAX_ERROR"):
        task.install_uc({"catalog": "cat", "schema": "sch"}, "/Volumes/x/geobrix.whl", "wh", gbx_schema="cat.sch_gbx")


def test_a_warehouse_on_2026_49_refuses_gbx_rst_fromfile_and_the_step_skips_what_needs_it(monkeypatch, capsys):
    """Databricks SQL 2026.49 and later refuse the create of `gbx_rst_fromfile`, and a call of it: the install skips it with one line, the probe says it
    cannot be called, and the step skips both functions, the calls and the presets, and finishes. Any other error of a create still stops it."""
    from tiles import raster_task as task

    refusal = "[FILE_ACCESS_IN_CATALOG_OBJECT.READ] File access in the view or function `cat`.`sch_gbx`.`gbx__fromfile_window` is limited to reading BLOBs."
    seen = []

    def on_warehouse(warehouse_id, statement, limit_s=900):
        seen.append(statement)
        if "fromfile" in statement.split("(", 1)[0] or "gbx_rst_fromfile(CAST(NULL" in statement:
            raise RuntimeError(f"statement failed on warehouse {warehouse_id}: {refusal} SQLSTATE: 0A000. Statement: {statement[:200]}")
        return []

    monkeypatch.setattr(task, "on_warehouse", on_warehouse)
    monkeypatch.setattr(task, "presets", lambda c, warehouse_id: seen.append("PRESETS"))
    task.install_uc({"catalog": "cat", "schema": "sch"}, "/Volumes/c/s/v/geobrix.whl", "wh")  # no exception
    out = capsys.readouterr().out.splitlines()
    created = [s for s in seen if s.startswith("CREATE OR REPLACE FUNCTION")]
    assert any("gbx_rst_stats_partial" in s for s in created)  # every other function was installed
    skipped = [x for x in out if x.startswith("SKIPPED ")]
    assert [x.split(":")[0] for x in skipped[:3]] == ["SKIPPED gbx_rst_fromfile", "SKIPPED cat.sch.aoi_raster_stats", "SKIPPED cat.sch.raster_values_at_points"]
    assert all("2026.48" in x and "Known limitations" in x for x in skipped[:3])
    assert not any(s.startswith("SELECT") and "aoi_raster_stats(" in s for s in seen) and "PRESETS" not in seen
    # any other error of the install still stops the step
    monkeypatch.setattr(task, "on_warehouse", lambda w, s, limit_s=900: (_ for _ in ()).throw(RuntimeError("statement failed: [PARSE_SYNTAX_ERROR] x. Statement: y")))
    with pytest.raises(RuntimeError, match="PARSE_SYNTAX_ERROR"):
        task.install_uc({"catalog": "cat", "schema": "sch"}, "/Volumes/c/s/v/geobrix.whl", "wh")


def test_the_check_step_leaves_out_the_preset_comparison_when_the_table_was_never_made(monkeypatch, capsys):
    from tiles import raster_task as task

    def missing(warehouse_id, statement, limit_s=900):
        raise RuntimeError(f"statement failed on warehouse {warehouse_id}: [TABLE_OR_VIEW_NOT_FOUND] The table `cat`.`sch`.`aoi_raster_stats_preset` cannot be found. Statement: {statement[:80]}")

    class Spark:
        def sql(self, q):
            row = {f"{w}_{k}": {"count": 100.0, "sum": 500.0} for w in ("prod", "mine") for k in ("slope", "hill")}
            return SimpleNamespace(collect=lambda: [row])

    monkeypatch.setattr(task, "on_warehouse", missing)
    task.check(Spark(), {"catalog": "cat", "schema": "sch", "volume": "v"}, "wh")  # no exception
    assert "SKIPPED cat.sch.aoi_raster_stats_preset" in capsys.readouterr().out
    monkeypatch.setattr(task, "on_warehouse", lambda w, s, limit_s=900: (_ for _ in ()).throw(RuntimeError("statement failed: [PARSE_SYNTAX_ERROR] x. Statement: y")))
    with pytest.raises(RuntimeError, match="PARSE_SYNTAX_ERROR"):
        task.check(Spark(), {"catalog": "cat", "schema": "sch", "volume": "v"}, "wh")


def test_the_check_tolerance_is_one_percent_with_a_floor_for_a_few_pixels():
    from tiles import raster_task as task

    task.close("a mean", 1.339, 1.34)  # within 1%
    task.close("a few pixels", 0.60, 0.62, floor=0.0247)  # 0.02 acres apart is under one pixel
    with pytest.raises(RuntimeError, match="not within 1%"):
        task.close("a mean", 1.2, 1.34)
    with pytest.raises(RuntimeError, match="not within 1%"):
        task.close("an area", 900.0, 904.68 * 1.02)


def test_the_tiles_that_meet_a_raster_are_listed_by_zoom(tmp_path):
    from tiles import _raster as T

    path = write_tif(tmp_path / "x.tif", np.zeros((64, 64), "uint8"), from_origin(500000, 3540000, 100, 100))
    bounds, outline = T.raster_bounds(path), T.raster_footprint(path)
    for z in (10, 12):
        got = T.expected_tile_set(bounds, z, outline)
        assert len(got) == T.expected_tiles(bounds, z, outline) and all(t[0] == z for t in got)


def test_one_tileset_from_two_windows_renders_both_and_the_count_check_sees_each(spark, tmp_path):
    """The naip tileset is drawn from two pictures (the pad window and the escarpment lease): every tile of each is rendered once,
    the count check passes, and it fails when the tiles of one window are missing."""
    from tiles import _raster as T
    from tiles import raster_task as task

    rgb = np.full((3, 256, 256), 120, dtype="uint8")
    near = write_tif(tmp_path / "near.tif", rgb, from_origin(500000, 3540000, 8, 8))
    far = write_tif(tmp_path / "far.tif", rgb, from_origin(560000, 3500000, 8, 8))  # about 70 km away: no shared tile
    ts = T.Tileset("two", "PNG", "unused", 12, 14, "test", 13, 64.0)
    jobs = [j for p in (near, far) for j in T.shard_jobs(p, T.raster_bounds(p), ts.zmin, ts.zmax, ts.parent, ts.low_res)]
    frame = T.pyramid_frame(spark, jobs, fmt="PNG").withColumn("tileset", F.lit("two"))
    rows = frame.collect()
    assert len({(r.z, r.x, r.y) for r in rows}) == len(rows)
    for p in (near, far):  # each window has its own tiles
        assert T.expected_tile_set(T.raster_bounds(p), 14, T.raster_footprint(p)) <= {(r.z, r.x, r.y) for r in rows}
    frame.createOrReplaceTempView("two_tiles")
    task.check_counts(spark, "two_tiles", "two", [near, far], ts)
    xs = sorted({r.x for r in rows if r.z == 14})
    frame.where((F.col("z") < 14) | (F.col("x") < xs[len(xs) // 2])).createOrReplaceTempView("two_tiles_cut")
    with pytest.raises(RuntimeError, match="z14: .* tiles missing"):
        task.check_counts(spark, "two_tiles_cut", "two", [near, far], ts)


def test_two_windows_of_a_tileset_that_would_render_one_tile_are_refused(tmp_path):
    from tiles import _raster as T

    a = write_tif(tmp_path / "a.tif", np.zeros((64, 64), "uint8"), from_origin(500000, 3540000, 8, 8))
    b = write_tif(tmp_path / "b.tif", np.zeros((64, 64), "uint8"), from_origin(500200, 3540000, 8, 8))  # overlaps a
    src = [(T.raster_bounds(p), T.raster_footprint(p)) for p in (a, b)]
    with pytest.raises(ValueError, match="render .* of the same zoom 12 tiles.*Fix:"):
        T.coverage(src, 12)
    want, in_box = T.coverage(src[:1], 12)
    assert want == T.expected_tile_set(src[0][0], 12, src[0][1]) and in_box >= len(want)


def test_the_naip_tileset_is_drawn_from_the_pad_window_and_the_escarpment_pictures():
    from tiles import raster_task as task

    made = {"_naip_picture": {"path": "/v/cogs/naip_2024_rgb.cog"}, "_naip_picture_escarpment": {"path": "/v/cogs/naip_2024_rgb_escarpment.cog"}}
    assert task.sources_of("naip", made, "/v/cogs") == ["/v/cogs/naip_2024_rgb.cog", "/v/cogs/naip_2024_rgb_escarpment.cog"]
    assert task.sources_of("slope", made, "/v/cogs") == ["/v/cogs/slope_overlay_10m.cog"]


def test_the_escarpment_picture_reads_the_newest_flight_the_change_act_landed(tmp_path):
    from tiles import raster_task as task

    for year in ("2012", "2024"):
        (tmp_path / "naip_change" / "escarpment" / year).mkdir(parents=True)
        (tmp_path / "naip_change" / "escarpment" / year / f"m_{year}.tif").write_bytes(b"x")
    year, files = task.escarpment_naip(str(tmp_path))
    assert year == "2024" and [os.path.basename(f) for f in files] == ["m_2024.tif"]
    with pytest.raises(RuntimeError, match="no NAIP file under .*escarpment.*Fix: run the land task for the naip_change source"):
        task.escarpment_naip(str(tmp_path / "nothing"))


def test_a_transparent_png_for_a_tile_outside_the_raster_is_not_a_webp_tile(spark):
    from PIL import Image
    from tiles import _raster as T

    def encode(fmt):
        import io

        buf = io.BytesIO()
        Image.new("RGBA", (8, 8), (0, 0, 0, 0)).save(buf, fmt)
        return buf.getvalue()

    df = spark.createDataFrame([(1, encode("PNG")), (2, encode("WEBP"))], "z int, bytes binary")
    assert [r.z for r in T.only_format(df, "WEBP").collect()] == [2]
    assert [r.z for r in T.only_format(df, "PNG").collect()] == [1]


def test_the_window_pixel_size_follows_the_box_of_the_area_not_its_area():
    """A bowtie or a long diagonal has half the area of its box: the read is the box, so the box sets the pixel size."""
    ddl = R.aoi_function_ddl("c", "s", "c.g")
    assert "st_area(st_transform(st_envelope(st_makevalid(st_geomfromwkt(aoi_wkt, 4326))), 5070))" in ddl and R.read_res_sql() in ddl
    bowtie = "POLYGON((-103.5 31.5, -103.0 32.0, -103.0 31.5, -103.5 32.0, -103.5 31.5))"
    import pyproj
    import shapely
    from shapely.ops import transform as shp_transform

    to_albers = pyproj.Transformer.from_crs("EPSG:4326", R.ALBERS, always_xy=True).transform
    g = shapely.from_wkt(bowtie)
    box_m2 = shp_transform(to_albers, shapely.envelope(g)).area
    assert box_m2 / R.read_resolution(10.0, box_m2) ** 2 <= R.WINDOW_PIXELS * 1.0001


def test_the_read_size_is_a_power_of_two_of_the_native_one_so_that_an_overview_serves_it():
    """A request for a size between two overviews is served from the finer one: 18 m would decode the 10 m level, 27 M pixels."""
    assert R.read_resolution(10.0, 640_000.0) == 10.0
    for area_km2 in (800, 1313, 2626, 10_000, 100_000):
        res = R.read_resolution(10.0, area_km2 * 1e6)
        assert res in (10.0, 20.0, 40.0, 80.0, 160.0, 320.0, 640.0)
        assert area_km2 * 1e6 / res**2 <= R.WINDOW_PIXELS * 1.0001
    assert R.read_resolution(10.0, 2626e6) == 20.0 and R.read_resolution(30.0, 2626e6) == 30.0
    sql = (LAKEFLOW / "serving" / "sql" / "aoi_raster_stats.sql").read_text()
    # the three reads share one expression with wells_on_slope (serving/_gold.py), made by `read_res_sql`
    assert sql.count("{{read_res}}") == 3 and "greatest(r.res_m" not in sql
    assert R.read_res_sql() == "r.res_m * power(2.0, ceil(log2(greatest(1.0, sqrt(aoi.area_m2 / 8000000.0) / r.res_m))))"


@needs_osgeo
def test_a_warp_with_a_chunk_that_gives_no_tile_fails_and_names_the_warp(spark, tmp_path):
    # a source that covers only the west half of the grid: the chunks over the east half read nothing and give no tile
    d = 1 / 3600 * 3
    z = np.full((60, 40), 1000.0, dtype="float32")
    src = write_tif(tmp_path / "west.tif", z, from_origin(-105.0, 32.05, d, d), crs="EPSG:4269", nodata=-999999.0)
    bounds = (-105.0 + d, 32.05 - 55 * d, -105.0 + 120 * d, 32.05 - d)
    with pytest.raises(RuntimeError, match=r"dem warp chunks were not written"):
        R.grid_warp(spark, src, bounds, str(tmp_path / "cogs"), "dem", str(tmp_path / "s"), str(tmp_path / "w"), 10.0, as_float=True, chunk=64)


# --- the ground around a stream gauge, precomputed ---------------------------------------------------------------------------


def test_the_gauge_circle_is_a_2_km_circle_in_metres_around_the_point():
    import pyproj
    import shapely
    from shapely.ops import transform as shp_transform

    wkt = R.gauge_circle_wkt(-103.84, 31.87)
    to_albers = pyproj.Transformer.from_crs("EPSG:4326", R.ALBERS, always_xy=True).transform
    circle = shp_transform(to_albers, shapely.from_wkt(wkt))
    centre = shp_transform(to_albers, shapely.Point(-103.84, 31.87))
    assert circle.area == pytest.approx(np.pi * 2000.0**2, rel=0.01)
    assert circle.centroid.distance(centre) < 1.0
    assert R.gauge_circle_wkt(-103.84, 31.87, 300.0) != wkt


def test_the_ground_stats_of_a_gauge_are_the_six_metrics_of_its_circle(spark, synthetic_slope):
    """A gauge on the line where the slope changes from 15% to 5%: half its circle is steep. One far away is outside every raster: six zeros."""
    sys_path = str(LAKEFLOW / "serving")
    import sys as _sys

    _sys.path.insert(0, sys_path)
    import serving_task as T

    from rasterio.warp import transform

    lon, lat = transform(UTM13, "EPSG:4326", [X0 + 500], [Y0 - 500])
    table = rasters_table(spark, synthetic_slope)
    rows = T.gauge_stats_rows(spark, [("g-near", lon[0], lat[0]), ("g-far", -110.0, 40.0)], table, radius_m=300.0, workers=2)
    near = {m: (v, u) for g, m, v, u in rows if g == "g-near"}
    far = {m: v for g, m, v, u in rows if g == "g-far"}
    assert sorted(near) == sorted(far) == ["disturbed_acres", "max_elevation_m", "mean_elevation_m", "mean_slope_pct", "min_elevation_m", "slope_gt_10pct_acres"]
    half_circle_acres = np.pi * 300.0**2 / 2 / R.ACRE_M2
    assert near["slope_gt_10pct_acres"][0] == pytest.approx(half_circle_acres, rel=0.1) and near["slope_gt_10pct_acres"][1] == "acre"
    assert 5.0 < near["mean_slope_pct"][0] < 15.0 and near["mean_slope_pct"][1] == "pct"
    assert all(v == 0.0 for v in far.values())
