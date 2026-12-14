"""The relief and remote-sensing layers: the plan and the call text (host), and the GeoBrix chains against the numpy oracle on
synthetic rasters (the container, where GeoBrix's GDAL engine runs).

The oracle is `tiles/_relief_oracle.py`. Each chain test also shows its comparison can fail: the single-sun hillshade, an RGB
band order and a shifted NDVI are told apart from the right answer.
"""

import io
import json
import math
from pathlib import Path

import numpy as np
import rasterio
import raster as R
from rasterio.crs import CRS
from rasterio.transform import from_origin

import pytest
from pyspark.sql import functions as F
from tiles import _relief as RL
from tiles import _relief_oracle as O

pytestmark = pytest.mark.filterwarnings("ignore")

UTM13 = CRS.from_epsg(26913)
X0, Y0 = 536000.0, 3497000.0  # about Lease B


def write_tif(path, array, transform, nodata=None, dtype=None):
    array = np.asarray(array)
    if array.ndim == 2:
        array = array[None]
    with rasterio.open(path, "w", driver="GTiff", height=array.shape[1], width=array.shape[2], count=array.shape[0], dtype=dtype or array.dtype,
                       crs=UTM13, transform=transform, nodata=nodata, tiled=True, blockxsize=256, blockysize=256) as d:
        d.write(array.astype(dtype or array.dtype))
    return str(path)


def hills(h=300, w=330, res=1.0):
    """A DEM in metres with relief of every orientation: two crossing ridges and a cone, 1400-1560 m (Lease B's range)."""
    y, x = np.mgrid[0:h, 0:w].astype("float64") * res
    z = 1450.0 + 25.0 * np.sin(x / 31.0) * np.cos(y / 23.0) + 0.08 * x + 0.05 * y
    z += 40.0 * np.exp(-(((x - 160) / 60.0) ** 2 + ((y - 140) / 50.0) ** 2))
    return z.astype("float32")


# --- host: the plan, the tables, the call text ---------------------------------------------------------------------------------


def test_the_layers_and_their_zooms():
    names = [lay.name for lay in RL.LAYERS]
    assert names == ["relief", "relief_basin", "relief_naip", "cir_2012", "cir_2024", "ndvi_2012", "ndvi_2024", "lrm", "lrm_naip"]
    assert (RL.BY_NAME["relief"].zmin, RL.BY_NAME["relief"].zmax) == (8, 16)
    assert RL.BY_NAME["relief_basin"].zmax <= 12  # the basin version is the coarse one
    for n in names[2:7]:
        assert (RL.BY_NAME[n].zmin, RL.BY_NAME[n].zmax) == (10, 16)
    assert (RL.BY_NAME["lrm"].zmin, RL.BY_NAME["lrm"].zmax) == (RL.BY_NAME["lrm_naip"].zmin, RL.BY_NAME["lrm_naip"].zmax) == (14, 17)
    assert {lay.table for lay in RL.LAYERS} == {"tiles_webp"}


def test_the_colour_tables_are_ordered_opaque_and_clear_on_nodata():
    for table, stops in ((RL.hypso_table(), RL.HYPSO_STOPS), (RL.ndvi_table(), RL.NDVI_STOPS)):
        lines = table.splitlines()
        assert lines[0] == "nv 0 0 0 0"
        values = [float(x.split()[0]) for x in lines[1:]]
        assert values == sorted(values) and len(values) == len(stops)
        assert all(x.split()[-1] == "255" for x in lines[1:])
    assert RL.NDVI_STOPS[0][0] == -1.0 and RL.NDVI_STOPS[-1][0] == 1.0


def test_the_blend_keeps_flat_ground_and_darkens_shadow_to_the_lift():
    a, k = RL.blend_coefficients(RL.LIFT_RELIEF)
    assert math.isclose(a + k * RL.FLAT, 1.0)
    assert math.isclose(a / (a + k * RL.FLAT), RL.LIFT_RELIEF * 255.0 / (RL.LIFT_RELIEF * 255.0 + (1 - RL.LIFT_RELIEF) * RL.FLAT))
    env = json.loads(RL.blend_expression(RL.LIFT_RELIEF, 2))
    assert env["A_band"] == 2 and env["B_index"] == 1 and "max(1, min(255" in env["calc"]


def test_the_percentiles_of_a_histogram():
    counts = [0] * 256
    for v in range(100, 200):
        counts[v] = 10
    assert RL.percentiles_of(counts, 2, 98) == (101.0, 197.0)
    with pytest.raises(ValueError, match="no valid pixel"):
        RL.percentiles_of([0] * 256)
    assert RL.percentiles_of([0] * 50 + [5] + [0] * 205) == (50.0, 51.0)  # a flat band still gives a stretch


def test_the_call_text_names_the_variant_and_every_step():
    t = RL.relief_call("/Volumes/c/s/v/cogs/relief/dem1m_escarpment.vrt")
    assert "gbx_rst_hillshade(<1024-pixel tile of" in t and "'multidirectional'" in t and "NULL, NULL" in t
    assert t.count("gbx_rst_mapalgebra(") == 3 and "gbx_rst_color_relief(" in t and "set-type --output-data-type=Byte" in t
    d = RL.drape_call("dem.vrt", "naip_2024_rgb_escarpment.cog")
    assert "gbx_rst_align_to(gbx_rst_fromfile('naip_2024_rgb_escarpment.cog', NULL, gbx_rst_boundingbox(" in d
    c = RL.cir_call("<vrt>", {4: (120.0, 170.0), 1: (100.0, 180.0), 2: (95.0, 160.0)})
    assert c.index('"A_band": 4') < c.index('"A_band": 1') < c.index('"A_band": 2') and "2nd and 98th percentiles" in c
    assert "gbx_rst_ndvi(" in RL.ndvi_call("<vrt>") and ", 1, 4)" in RL.ndvi_call("<vrt>")
    assert "'WEBP', 256" in RL.tiles_tail(RL.BY_NAME["relief"])


def test_the_tiles_of_a_lease_and_the_pixels_inside_it():
    from land.sources import ESCARPMENT_AOI_WKT

    tiles = RL.lease_tiles(ESCARPMENT_AOI_WKT, 14)
    assert 2 <= len(tiles) <= 9
    inside = RL.pixels_inside(tiles[0], ESCARPMENT_AOI_WKT)
    assert inside.shape == (256, 256) and 0 < inside.sum() < 256 * 256


def _webp(rgba):
    from PIL import Image

    buf = io.BytesIO()
    Image.fromarray(rgba, "RGBA").save(buf, "WEBP", lossless=True)
    return buf.getvalue()


def test_an_empty_or_missing_tile_inside_the_lease_is_named_and_a_full_one_passes():
    from land.sources import ESCARPMENT_AOI_WKT

    t = RL.lease_tiles(ESCARPMENT_AOI_WKT, 15)[0]
    full = np.full((256, 256, 4), 200, dtype="uint8")
    full[..., 3] = 255
    empty = full.copy()
    empty[..., 3] = 0
    assert RL.empty_in_lease(_webp(full), t, ESCARPMENT_AOI_WKT) is None
    assert "opaque" in RL.empty_in_lease(_webp(empty), t, ESCARPMENT_AOI_WKT)
    assert RL.empty_in_lease(None, t, ESCARPMENT_AOI_WKT) == "missing"
    far = (15, 0, 0)  # a tile far from the lease has no pixel inside it: never empty there
    assert RL.empty_in_lease(None, far, ESCARPMENT_AOI_WKT) is None


def test_the_oracle_band_order_tells_cir_from_rgb():
    rng = np.random.default_rng(3)
    src = rng.uniform(50, 200, (500, 4))
    cir = src[:, [3, 0, 1]] * 1.3 - 20  # a linear stretch keeps the correlation
    assert [b for b, _ in O.best_band(cir, src)] == [4, 1, 2]
    assert [b for b, _ in O.best_band(src[:, :3], src)] == [1, 2, 3]


def test_the_oracle_band_order_names_a_flat_band_and_takes_no_nan():
    rng = np.random.default_rng(3)
    src = rng.uniform(50, 200, (500, 4))
    cir = src[:, [3, 0, 1]] * 1.3 - 20
    cir[:, 0] = 255.0  # the near-infrared read as alpha by a warp: 255 at every point
    assert O.flat_bands(cir) == [1] and O.flat_bands(src) == []
    order = O.best_band(cir, src)
    assert order[0][0] is None and np.isnan(order[0][1]) and [b for b, _ in order[1:]] == [1, 2]


def test_the_cir_order_is_told_by_value_where_the_near_infrared_follows_the_red():
    """Desert ground: the near-infrared is the red less a little, r 0.97, so one noisy pixel can make the red correlate
    best with the near-infrared channel. The stretched values tell them apart."""
    rng = np.random.default_rng(5)
    red = rng.uniform(120, 220, 2000)
    nir = 0.8 * red + 10 + rng.normal(0, 4, 2000)
    green = 0.85 * red - 5 + rng.normal(0, 4, 2000)
    src = np.stack([red, green, 0.7 * red, nir], axis=1)
    stretch = {4: (116.0, 203.0), 1: (98.0, 222.0), 2: (88.0, 202.0)}
    cir = np.stack([O.stretch_of(nir, *stretch[4]), O.stretch_of(red, *stretch[1]), O.stretch_of(green, *stretch[2])], axis=1)
    noisy = cir + rng.normal(0, 3, cir.shape)
    order = O.band_by_value(noisy, src, stretch, (4, 1, 2))
    assert [b for b, _ in order] == [4, 1, 2] and max(e for _, e in order) < 4
    assert O.channel_error(noisy[:, 0], red, stretch[4]) > 3 * order[0][1]  # the control: red in the red channel is far off
    swapped = np.stack([O.stretch_of(red, *stretch[4]), noisy[:, 1], noisy[:, 2]], axis=1)
    assert O.band_by_value(swapped, src, stretch, (4, 1, 2))[0][0] == 1  # a layer with red in its red channel is found out


def test_a_finer_flight_is_sampled_on_the_layers_grid_as_the_average_of_its_pixels(tmp_path):
    from tiles import relief_task as RT

    fine = (np.arange(4 * 4 * 8).reshape(1, 8, 16) % 50 + 10).astype("float32")  # 0.5 m, 16 x 8
    path = write_tif(tmp_path / "fine.tif", fine, from_origin(X0, Y0, 0.5, 0.5))
    like = write_tif(tmp_path / "like.tif", np.ones((1, 4, 8), "float32"), from_origin(X0, Y0, 1.0, 1.0))
    pts = [(X0 + 0.5 + i, Y0 - 0.5 - j) for j in range(4) for i in range(8)]  # the 1 m pixel centres
    got = RT._sample_on_grid(path, pts, like)[:, 0]
    want = fine[0].reshape(4, 2, 8, 2).mean(axis=(1, 3)).ravel()
    assert np.allclose(got, want, atol=0.01)
    assert np.allclose(RT._sample_on_grid(like, pts, like)[:, 0], 1.0)  # a source on the grid is sampled as it is


def _alpha_naip(path, res, h=96, w=128):
    """A 4-band file whose fourth band is declared alpha, as a NAIP file declares its near-infrared."""
    y, x = np.mgrid[0:h, 0:w]
    bands = np.stack([40 * b + (x * (b + 1) + y * (5 - b)) % 37 for b in (1, 2, 3, 4)]).astype("uint8")
    with rasterio.open(path, "w", driver="GTiff", height=h, width=w, count=4, dtype="uint8", crs=UTM13, transform=from_origin(X0, Y0, res, res),
                       nodata=0, photometric="RGB", ALPHA="YES") as d:
        d.write(bands)
    return str(path), bands


def test_a_naip_vrt_declares_its_near_infrared_a_data_band(tmp_path):
    from databricks.labs.gbx.ds._mosaic import mint_vrt
    from rasterio.enums import ColorInterp

    path, _ = _alpha_naip(tmp_path / "image_nm_m_0000000_ne_13_030_20240101.tif", 0.5)
    vrt = mint_vrt([path], out=str(tmp_path / "f.vrt"))
    with rasterio.open(vrt) as s:
        assert s.colorinterp[3] == ColorInterp.alpha  # what the file declares
    assert R.nir_band_as_data(vrt) == vrt
    with rasterio.open(vrt) as s:
        assert s.colorinterp[3] == ColorInterp.undefined and s.colorinterp[:3] == (ColorInterp.red, ColorInterp.green, ColorInterp.blue)


def test_the_oracle_multidirectional_hillshade_differs_from_one_sun():
    z = hills(80, 80).astype("float64")
    multi, one = O.hillshade_multi(z, 1.0, 1.0, 35.0), O.hillshade_one(z, 1.0, 1.0, 315.0, 35.0)
    assert multi.shape == (78, 78)
    assert not O.within(multi - one, 1.0, 0.99)[0]
    flat = O.hillshade_multi(np.full((5, 5), 7.0), 1.0, 1.0, 35.0)
    assert np.allclose(flat, 1 + 254 * math.sin(math.radians(35.0)))


def _year_file(root, sub, year, name):
    p = root / sub / str(year)
    p.mkdir(parents=True, exist_ok=True)
    f = p / name
    f.write_bytes(b"")
    return str(f)


def test_naip_vintages_need_both_years_in_both_windows(tmp_path):
    from tiles import relief_task as RT

    _year_file(tmp_path, "naip_change/pad_window", 2012, "a_2012.tif")
    _year_file(tmp_path, "naip", 2022, "b_2022.tif")
    _year_file(tmp_path, "naip", 2024, "b_2024.tif")
    _year_file(tmp_path, "naip_change/escarpment", 2012, "c_2012.tif")
    with pytest.raises(RuntimeError, match="lease_b has the vintages \\[2012\\]"):
        RT.naip_vintages(str(tmp_path))
    _year_file(tmp_path, "naip_change/escarpment", 2024, "c_2024.tif")
    v = RT.naip_vintages(str(tmp_path))
    assert sorted(v["lease_a"]) == [2012, 2024] and sorted(v["lease_b"]) == [2012, 2024]  # Lease A's newest is naip's latest, not 2022
    assert v["lease_a"][2024][0].endswith("b_2024.tif")


def test_windows_in_keeps_the_tiles_that_meet_the_box(tmp_path):
    from tiles import relief_task as RT

    path = write_tif(tmp_path / "big.tif", np.zeros((3000, 3000), dtype="float32"), from_origin(X0, Y0, 1.0, 1.0))
    all_w = R.grid_windows(3000, 3000)
    keep = RT.windows_in(path, (X0, Y0 - 1000.0, X0 + 1000.0, Y0))
    assert 0 < len(keep) < len(all_w) and all(c < 1000 and r < 1000 for c, r, _, _ in keep)


# --- container: the GeoBrix chains against the oracle -----------------------------------------------------------------------


def _gbx_engine_available():
    try:
        from databricks.labs.gbx import _osgeo

        _osgeo.bindings("test")
        return True
    except ImportError:
        return False


needs_osgeo = pytest.mark.skipif(not _gbx_engine_available(), reason="gbx_rst_hillshade, gbx_rst_mapalgebra and gbx_rst_color_relief need GDAL's osgeo from the env wheel (the Docker run with GBX_NATIVE_ROOT has it)")


def _through_tiles(spark, tmp_path, src, op, name, overlap=R.TERRAIN_OVERLAP_PCT, tile=128):
    """`op` on overlapping tiles of `src`, joined and made a COG: the task's own path (`terrain_tiles`, `mosaic_to_cog`)."""
    from databricks.labs.gbx import register

    register(spark)
    paths = R.terrain_tiles(spark, src, str(tmp_path / f"t_{name}"), name, op, tile=tile, overlap=overlap, partitions=4)
    return R.mosaic_to_cog(paths, str(tmp_path / "cogs"), name, str(tmp_path))


@needs_osgeo
def test_gbx_multidirectional_hillshade_matches_the_oracle_and_not_one_sun(spark, tmp_path):
    z = hills()
    dem = write_tif(tmp_path / "dem.tif", z, from_origin(X0, Y0, 1.0, 1.0), nodata=-9999.0)
    cog = _through_tiles(spark, tmp_path, dem, RL.hillshade_col, "hs")
    with rasterio.open(cog) as d:
        got = d.read(1).astype("float64")[1:-1, 1:-1]
    want = O.hillshade_multi(z.astype("float64"), 1.0, 1.0, RL.ALTITUDE, RL.Z_FACTOR)
    one = O.hillshade_one(z.astype("float64"), 1.0, 1.0, RL.AZIMUTH, RL.ALTITUDE, RL.Z_FACTOR)
    assert O.within(got - want, 1.0, 0.99)[0] and np.abs(got - want).max() <= 2
    assert not O.within(got - one, 1.0, 0.99)[0]


@needs_osgeo
def test_gbx_relief_is_the_colour_of_the_height_times_the_shade(spark, tmp_path):
    z = hills()
    dem = write_tif(tmp_path / "dem.tif", z, from_origin(X0, Y0, 1.0, 1.0), nodata=-9999.0)
    cog = _through_tiles(spark, tmp_path, dem, RL.relief_op, "relief")
    with rasterio.open(cog) as d:
        got = d.read().astype("float64").transpose(1, 2, 0)[1:-1, 1:-1]
        assert d.count == 3 and d.dtypes[0] == "uint8"
    a, k = RL.blend_coefficients(RL.LIFT_RELIEF)
    z64 = z.astype("float64")
    want = O.relief_of(O.colour_of(z64[1:-1, 1:-1], RL.HYPSO_STOPS), O.hillshade_multi(z64, 1.0, 1.0, RL.ALTITUDE, RL.Z_FACTOR), a, k)
    assert O.within(got - want, 3.0, 0.99)[0]
    # the colour alone (no shade) is not the relief: the comparison sees the hillshade
    assert not O.within(got - O.colour_of(z64[1:-1, 1:-1], RL.HYPSO_STOPS), 3.0, 0.99)[0]


@needs_osgeo
def test_gbx_drape_is_the_picture_times_the_shade_on_the_dem_grid(spark, tmp_path):
    z = hills(200, 220)
    dem = write_tif(tmp_path / "dem.tif", z, from_origin(X0, Y0, 1.0, 1.0), nodata=-9999.0)
    pic = np.zeros((3, 340, 370), dtype="uint8")  # a 0.6 m picture over the DEM, one colour
    pic[0], pic[1], pic[2] = 180, 150, 120
    picture = write_tif(tmp_path / "pic.tif", pic, from_origin(X0, Y0, 0.6, 0.6), nodata=0)
    cog = _through_tiles(spark, tmp_path, dem, RL.drape_op(picture, 1.0), "drape")
    with rasterio.open(cog) as d:
        got = d.read().astype("float64").transpose(1, 2, 0)[2:-2, 2:-2]
    a, k = RL.blend_coefficients(RL.LIFT_NAIP)
    shade = O.hillshade_multi(z.astype("float64"), 1.0, 1.0, RL.ALTITUDE, RL.Z_FACTOR)[1:-1, 1:-1]
    want = O.relief_of(np.broadcast_to(np.array([180.0, 150.0, 120.0]), shade.shape + (3,)), shade, a, k)
    assert O.within(got - want, 2.0, 0.99)[0]


def _naip(tmp_path, res=1.0, h=96, w=128):
    """A synthetic 4-band NAIP flight in a year folder: band b holds 40 * b plus a pattern of its own, so each band is told apart."""
    y, x = np.mgrid[0:h, 0:w]
    bands = np.stack([40 * b + (x * (b + 1) + y * (5 - b)) % 37 for b in (1, 2, 3, 4)]).astype("uint8")
    folder = tmp_path / "naip" / "2024"
    folder.mkdir(parents=True, exist_ok=True)
    return write_tif(folder / "image_tx_m_0000000_ne_13_060_20240101.tif", bands, from_origin(X0, Y0, res, res), nodata=0), bands


def _bbox(h, w, res=1.0):
    from rasterio.warp import transform_bounds

    return transform_bounds(UTM13, "EPSG:4326", X0, Y0 - h * res, X0 + w * res, Y0)


@needs_osgeo
def test_gbx_cir_puts_bands_4_1_2_in_red_green_blue_with_the_stretch(spark, tmp_path):
    from databricks.labs.gbx import register

    register(spark)
    path, bands = _naip(tmp_path)
    stretch = {4: (0.0, 255.0), 1: (0.0, 255.0), 2: (0.0, 255.0)}
    out = R.naip_picture(spark, [path], _bbox(96, 128), str(tmp_path / "cogs"), "cir", str(tmp_path), str(tmp_path / "w"), res=1.0, make=RL.cir_op(stretch))
    with rasterio.open(out) as d, rasterio.open(path) as s:
        got = d.read()
        src = s.read(window=rasterio.windows.from_bounds(*d.bounds, s.transform).round_offsets().round_lengths(), boundless=True)
    m = got.min(axis=0) > 0
    assert (got[0][m] == src[3][m]).all() and (got[1][m] == src[0][m]).all() and (got[2][m] == src[1][m]).all()
    assert not (got[0][m] == src[0][m]).all()  # red is not band 1: the order is checked, not assumed
    # a stretch moves the values linearly onto 1-255
    out2 = R.naip_picture(spark, [path], _bbox(96, 128), str(tmp_path / "cogs"), "cir2", str(tmp_path), str(tmp_path / "w2"), res=1.0, make=RL.cir_op({4: (160.0, 196.0), 1: (40.0, 76.0), 2: (80.0, 116.0)}))
    with rasterio.open(out2) as d:
        g2 = d.read().astype("float64")
    want_r = np.clip((src[3].astype("float64") - 160.0) * 255.0 / 36.0, 1, 255)
    assert np.abs(g2[0][m] - want_r[m]).max() <= 1.0


@needs_osgeo
def test_gbx_cir_of_a_finer_flight_keeps_the_near_infrared_its_files_declare_alpha(spark, tmp_path):
    """A 0.5 m flight resampled to the 1 m picture: GDAL's warp would take a band declared alpha as the mask and write 255."""
    from databricks.labs.gbx import register

    register(spark)
    folder = tmp_path / "naip" / "2024"
    folder.mkdir(parents=True)
    path, bands = _alpha_naip(folder / "image_nm_m_0000000_ne_13_030_20240101.tif", 0.5, h=192, w=256)
    stretch = {4: (0.0, 255.0), 1: (0.0, 255.0), 2: (0.0, 255.0)}
    out = R.naip_picture(spark, [path], _bbox(96, 128), str(tmp_path / "cogs"), "cir", str(tmp_path), str(tmp_path / "w"), res=1.0, make=RL.cir_op(stretch))
    with rasterio.open(out) as d:
        got = d.read().astype("float64")
    m = got.min(axis=0) > 0
    nir = bands[3].astype("float64").reshape(96, 2, 128, 2).mean(axis=(1, 3))  # the 2 x 2 average of the near-infrared
    assert np.ptp(got[0][m]) > 0 and np.abs(got[0][m] - nir[m]).max() <= 1.0


@needs_osgeo
def test_gbx_ndvi_layer_is_the_ramp_colour_of_the_ndvi(spark, tmp_path):
    from databricks.labs.gbx import register

    register(spark)
    path, bands = _naip(tmp_path)
    out = R.naip_picture(spark, [path], _bbox(96, 128), str(tmp_path / "cogs"), "ndvi", str(tmp_path), str(tmp_path / "w"), res=1.0, make=RL.ndvi_op)
    with rasterio.open(out) as d, rasterio.open(path) as s:
        got = d.read().astype("float64")
        src = s.read(window=rasterio.windows.from_bounds(*d.bounds, s.transform).round_offsets().round_lengths(), boundless=True)
        assert d.count == 4
    nd = O.ndvi_of(src[0], src[3])
    assert np.nanmin(nd) >= -1.0 and np.nanmax(nd) <= 1.0
    want = O.colour_of(nd, RL.NDVI_STOPS).transpose(2, 0, 1)
    m = got[3] == 255
    assert m.mean() > 0.95 and np.abs(got[:3][:, m] - want[:, m]).max() <= 2.0
    shifted = O.colour_of(nd + 0.1, RL.NDVI_STOPS).transpose(2, 0, 1)
    assert np.abs(got[:3][:, m] - shifted[:, m]).max() > 2.0  # a wrong NDVI would be seen


@needs_osgeo
def test_the_relief_check_passes_on_the_task_outputs_and_fails_on_a_relief_with_no_shade(spark, tmp_path, monkeypatch):
    """`check_relief` on a synthetic 1 m DEM under Lease B and the relief COG the task makes from it; then on a COG of the
    colour alone, which it must refuse."""
    from databricks.labs.gbx.ds._mosaic import mint_vrt
    from land.sources import ESCARPMENT_AOI_WKT
    from tiles import relief_task as RT

    x0, y0, x1, y1 = RL.utm_box(ESCARPMENT_AOI_WKT)
    cx, cy = round((x0 + x1) / 2), round((y0 + y1) / 2)
    left, top = cx - 600.0, cy + 600.0
    z = hills(1200, 1200)
    out = tmp_path / "relief"
    out.mkdir()
    dem = write_tif(tmp_path / "dem1m.tif", z, from_origin(left, top, 1.0, 1.0), nodata=-9999.0)
    mint_vrt([dem], out=str(out / "dem1m_escarpment.vrt"))
    monkeypatch.setattr(RT, "dirs", lambda c: {"raw": str(tmp_path), "cogs": str(tmp_path), "out": str(out), "tiles": str(tmp_path)})
    from databricks.labs.gbx import register

    register(spark)
    paths = R.terrain_tiles(spark, str(out / "dem1m_escarpment.vrt"), str(tmp_path / "t_relief"), "relief", RL.relief_op, tile=256, partitions=4)
    R.mosaic_to_cog(paths, str(out), RT.cog_name("relief"), str(tmp_path))
    RT.check_relief(spark, {})
    from databricks.labs.gbx.rasterx import functions as rx

    paths = R.terrain_tiles(spark, str(out / "dem1m_escarpment.vrt"), str(tmp_path / "t_flat"), "flat", lambda c: rx.rst_color_relief(c, F.lit(RL.hypso_table())), tile=256, partitions=4)
    R.mosaic_to_cog(paths, str(out), RT.cog_name("relief"), str(tmp_path))
    with pytest.raises(RuntimeError, match="the relief COG matches the oracle"):
        RT.check_relief(spark, {})


@needs_osgeo
def test_gbx_local_relief_joins_with_no_seam_and_matches_the_oracle(spark, tmp_path, monkeypatch):
    """The task's local relief on a synthetic 1 m DEM under Lease A: a gentle dune field (the long waves the smooth takes away)
    with a raised pad and a cut road. The tiles of `core_tiles` join exactly as one tile would make it, and the result matches the
    oracle; `check_lrm` passes on it."""
    from databricks.labs.gbx import register
    from databricks.labs.gbx.ds._mosaic import mint_vrt
    from land.sources import HERO_AOI_WKT
    from tiles import relief_task as RT

    register(spark)
    x0, y0, x1, y1 = RL.utm_box(HERO_AOI_WKT)
    cx, cy = round((x0 + x1) / 2), round((y0 + y1) / 2)
    n = 1400
    left, top = cx - n / 2, cy + n / 2
    y, x = np.mgrid[0:n, 0:n].astype("float64")
    z = 910.0 + 3.0 * np.sin(x / 70.0) * np.cos(y / 55.0) + 0.002 * x  # dunes and a slope: no micro-relief
    z[600:700, 500:620] += 0.6  # a pad, 0.6 m up
    z[:, 900:906] -= 0.4  # a road cut
    out = tmp_path / "relief"
    out.mkdir()
    dem = write_tif(tmp_path / "dem1m.tif", z.astype("float32"), from_origin(left, top, 1.0, 1.0), nodata=-9999.0)
    vrt = mint_vrt([dem], out=str(out / "dem1m_lease_a.vrt"))
    monkeypatch.setattr(RT, "dirs", lambda c: {"raw": str(tmp_path), "cogs": str(tmp_path), "out": str(out), "tiles": str(tmp_path)})
    smooth = R.grid_warp(spark, vrt, RL.bbox_4326((left + 50, top - n + 50, left + n - 50, top - 50)), str(out), "lrm_smooth_30m", str(tmp_path), str(tmp_path / "w"),
                         RL.LRM_SMOOTH_M, resampling="average", as_float=True, chunk=16)
    from databricks.labs.gbx.pyrx.core.tiling import plan_grid_windows

    monkeypatch.setattr(R, "grid_windows", lambda w, h, tile=256, overlap=R.TERRAIN_OVERLAP_PCT: list(plan_grid_windows(w, h, 256, 256, overlap)))
    wins = R.grid_windows(n, n)
    paths = RT.core_tiles(spark, vrt, str(tmp_path / "t"), "lrm", lambda p, r: RL.lrm_ops(p, smooth, r)[0], wins, 90.0, partitions=4)
    cog = R.mosaic_to_cog(paths, str(out), RT.cog_name("lrm"), str(tmp_path))
    with rasterio.open(cog) as d:
        got = d.read([1, 2, 3]).astype("float64").transpose(1, 2, 0)
    with rasterio.open(smooth) as s:
        st = s.transform
    lrm = O.lrm_of(z, from_origin(left, top, 1.0, 1.0), st, RL.LRM_SMOOTH_M)
    inside, outside, middle = lrm[610:690, 500:505], lrm[610:690, 494:499], lrm[630:670, 540:580]
    road, dune = lrm[300:1100, 901:905], lrm[200:1200, 200:400]
    # the waves go; the pad is a flat plate (near 0 in its middle, as a 30 m smooth sees a 100 m pad) with a sharp rim, the road a line
    assert np.nanmean(inside) > 0.2 and np.nanmean(outside) < -0.1 and abs(np.nanmean(middle)) < 0.2
    assert np.nanmean(road) < -0.2 and np.nanmax(np.abs(dune)) < 0.3  # a 3 m dune leaves under a tenth of itself
    shade = O.hillshade_multi(z, 1.0, 1.0, RL.ALTITUDE, RL.Z_FACTOR)
    a, k = RL.blend_coefficients(RL.LRM_LIFT)
    want = O.relief_of(O.colour_of(lrm[1:-1, 1:-1], RL.LRM_STOPS), shade, a, k)
    g = got[1:-1, 1:-1]
    m = np.isfinite(lrm[1:-1, 1:-1]) & (g.min(axis=-1) > 0)
    assert m.mean() > 0.8
    assert O.within(g[m] - want[m], 4.0, 0.98)[0]
    # the seams: the columns either side of every tile join hold no jump the oracle does not have
    cols = sorted({w[0] for w in wins})[1:]
    for c0 in cols:
        jump = np.abs(g[:, c0 - 2] - g[:, c0 - 1]).mean()
        assert jump < 6.0, (c0, jump)
    RT.check_lrm(spark, {})


def test_a_raster_too_big_for_one_low_job_gets_one_per_tile_of_the_first_zoom():
    """The escarpment's NAIP picture (23 km at 0.6 m) read whole at the 8 m of the low zooms decodes the 4.8 m overview, over the
    read cap: `shard_jobs` cuts the low zooms into one job per z12 tile, each owning its tiles. The pad window stays one job."""
    from tiles import _raster as T

    big = (-104.73, 31.505, -104.49, 31.71)
    small = (-103.895, 31.955, -103.785, 32.045)
    assert T.low_bytes(big, 8.0) > T.LOW_JOB_MAX_BYTES > T.low_bytes(small, 8.0)
    jobs = T.shard_jobs("p", big, 12, 17, 15, 8.0)
    low = [j for j in jobs if j.zmax == 14]
    assert len(low) > 1 and all(j.owner and j.owner[0] == 12 and j.res == 8.0 and j.geom for j in low)
    assert len({j.owner for j in low}) == len(low)
    one = [j for j in T.shard_jobs("p", small, 12, 17, 15, 8.0) if j.zmax == 14]
    assert len(one) == 1 and one[0].owner is None and one[0].geom is None
