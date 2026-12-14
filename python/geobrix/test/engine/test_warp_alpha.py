"""A band declared alpha is warped as data by every GDAL warp function, as gbx_rst_align_to warps it.

A NAIP file (and so every file the NAIP downloader lands) declares its fourth band, the near-infrared, as alpha. GDAL's warp
takes a band declared alpha as the mask of the others and writes 255 wherever a pixel is valid, so a resampled NAIP tile
lost its near-infrared. A band declared alpha that holds values (more than 0 and 255) is now warped as data and declared
alpha again on the output. One that holds only 0 and 255 is a mask, and GDAL's warp keeps using it as one: a true RGBA
tile keeps its transparent pixels transparent, and the colour under them stays out of its neighbours'.
"""

import numpy as np
import pytest

from databricks.labs.gbx import manifest
from databricks.labs.gbx.engine import run

M = manifest.load().functions
CALLS = [
    ("gbx_rst_resample_to_res", {"x_res": 1.0, "y_res": 1.0, "algorithm": "average"}),
    (
        "gbx_rst_resample_to_size",
        {"width_px": 32, "height_px": 24, "algorithm": "average"},
    ),
    ("gbx_rst_resample", {"factor": 0.5, "algorithm": "average"}),
    ("gbx_rst_transform", {"srid": 4326}),
    ("gbx_rst_transformcrs", {"target_crs": "EPSG:4326"}),
    ("gbx_rst_to_webmercator", {"resampling": "bilinear"}),
]


@pytest.fixture
def engine():
    why = run.unavailable_reason()
    if why:
        pytest.skip(why)
    return run


def _four_band(alpha):
    """A 64 x 48 Byte tile at 0.5 m in UTM 13N whose fourth band is declared alpha; `alpha` is that band's pixels."""
    from rasterio.io import MemoryFile
    from rasterio.transform import from_origin

    y, x = np.mgrid[0:48, 0:64]
    bands = np.stack(
        [40 * b + (x * (b + 1) + y * (5 - b)) % 37 for b in (1, 2, 3)] + [alpha]
    ).astype("uint8")
    with MemoryFile() as mf:
        with mf.open(driver="GTiff", width=64, height=48, count=4, dtype="uint8", crs="EPSG:26913",
                     transform=from_origin(600000.0, 3540000.0, 0.5, 0.5), photometric="RGB", ALPHA="YES") as d:  # fmt: skip
            d.write(bands)
        return mf.read(), bands


def _open(raster):
    from rasterio.io import MemoryFile

    return MemoryFile(bytes(raster))


@pytest.mark.parametrize("fn,values", CALLS, ids=[c[0] for c in CALLS])
def test_a_near_infrared_band_declared_alpha_keeps_its_values(engine, fn, values):
    from rasterio.enums import ColorInterp

    y, x = np.mgrid[0:48, 0:64]
    nir = (
        30 + (x * 7 + y * 3) % 170
    )  # 30-199: a band of values, as NAIP's near-infrared is
    raw, _ = _four_band(nir)
    res = engine.run(M[fn], [raw], values)
    assert res.error is None, res.error
    assert bytes(res.raster) != raw  # warped, not handed back
    with _open(res.raster) as mf, mf.open() as ds:
        got = ds.read(4)
        valid = ds.read(1) > 0  # the pixels the warp reached
        assert (
            ds.colorinterp[3] == ColorInterp.alpha
        )  # still declared alpha, as the input was
    assert valid.any() and got[valid].min() < 255 and np.ptp(got[valid]) > 50
    assert abs(float(got[valid].mean()) - float(nir.mean())) < 20


def _rgba(alpha):
    """A 64 x 48 RGBA tile at 0.5 m whose colour is 200 where `alpha` is opaque and black (0) under its transparent pixels."""
    from rasterio.io import MemoryFile
    from rasterio.transform import from_origin

    rgb = np.where(alpha > 0, 200, 0).astype("uint8")
    with MemoryFile() as mf:
        with mf.open(driver="GTiff", width=64, height=48, count=4, dtype="uint8", crs="EPSG:26913",
                     transform=from_origin(600000.0, 3540000.0, 0.5, 0.5), photometric="RGB", ALPHA="YES") as d:  # fmt: skip
            d.write(np.stack([rgb, rgb, rgb, alpha]))
        return mf.read()


@pytest.mark.parametrize("fn,values", CALLS[:3], ids=[c[0] for c in CALLS[:3]])
def test_a_true_rgba_mask_still_masks_and_its_colour_edges_do_not_darken(
    engine, fn, values
):
    from rasterio.enums import ColorInterp

    alpha = np.full((48, 64), 255, dtype="uint8")
    alpha[:, :33] = 0  # transparent to column 33: an output pixel straddles the edge
    res = engine.run(M[fn], [_rgba(alpha)], values)
    assert res.error is None, res.error
    with _open(res.raster) as mf, mf.open() as ds:
        assert ds.colorinterp[3] == ColorInterp.alpha
        rgb, a, mask = ds.read([1, 2, 3]), ds.read(4), ds.dataset_mask()
    assert (a[:, :16] == 0).all() and (
        mask[:, :16] == 0
    ).all()  # the transparent half stays transparent
    seen = a > 0
    assert (
        seen.any() and (rgb[:, seen] >= 190).all()
    )  # no black from under the transparent pixels blends in


def test_an_alpha_band_of_soft_values_is_warped_as_data(engine):
    """An alpha band that holds more than 0 and 255 (a soft edge) is not a mask: it is warped as a band of values."""
    alpha = np.full((48, 64), 255, dtype="uint8")
    alpha[:, :32] = 0
    alpha[:, 32:36] = 128
    raw, _ = _four_band(alpha)
    res = engine.run(
        M["gbx_rst_resample_to_res"],
        [raw],
        {"x_res": 1.0, "y_res": 1.0, "algorithm": "average"},
    )
    assert res.error is None, res.error
    with _open(res.raster) as mf, mf.open() as ds:
        a = ds.read(4)
    assert (
        (a[:, 16:18] == 128).all()
        and (a[:, :16] == 0).all()
        and (a[:, 18:] == 255).all()
    )


def test_the_relabelling_vrt_keeps_the_sources_overviews(engine, tmp_path):
    from osgeo import gdal

    y, x = np.mgrid[0:48, 0:64]
    raw, _ = _four_band(30 + (x * 7 + y * 3) % 170)
    path = str(tmp_path / "naip.tif")
    with open(path, "wb") as f:
        f.write(raw)
    ds = gdal.Open(path, gdal.GA_Update)
    ds.BuildOverviews("AVERAGE", [2, 4])
    ds = None
    props = [run._props(gdal, "t", path, False, run.virtual_drivers())]
    assert props[0].alpha_bands == (4,)
    tokens = ["--input=" + path, "--input-format=GTiff", "--output=/vsimem/o.tif"]
    shown = {}
    tokens, names, bands = run._alpha_as_data(
        gdal, M["gbx_rst_resample"], tokens, [path], props, str(tmp_path), shown
    )
    assert bands == [4] and names[0].endswith(".vrt") and "--input-format=VRT" in tokens
    v = gdal.Open(names[0])
    assert v.GetRasterBand(4).GetColorInterpretation() == gdal.GCI_Undefined
    assert (
        v.GetRasterBand(1).GetOverviewCount() == 2
    )  # a shrink is still served from the file's overviews
    v = None


def test_a_tile_whose_header_declares_no_alpha_is_not_opened_again(engine):
    from osgeo import gdal

    from databricks.labs.gbx.engine import argv

    props = [
        argv.RasterProps(64, 48, 3, "Byte")
    ]  # the header the engine read: no alpha band
    tokens = ["--input=/no/such/file.tif", "--output=/vsimem/o.tif"]
    # the file is never opened: a missing one raises nothing
    assert run._alpha_as_data(
        gdal,
        M["gbx_rst_resample"],
        tokens,
        ["/no/such/file.tif"],
        props,
        "/vsimem/x",
        {},
    ) == (tokens, ["/no/such/file.tif"], [])


def test_a_tile_with_no_alpha_band_is_warped_as_before(engine):
    from rasterio.enums import ColorInterp
    from rasterio.io import MemoryFile
    from rasterio.transform import from_origin

    z = (np.arange(64 * 48).reshape(48, 64) % 200 + 1).astype("uint8")
    with MemoryFile() as mf:
        with mf.open(
            driver="GTiff",
            width=64,
            height=48,
            count=1,
            dtype="uint8",
            crs="EPSG:26913",
            transform=from_origin(600000.0, 3540000.0, 0.5, 0.5),
        ) as d:
            d.write(z, 1)
        raw = mf.read()
    res = engine.run(
        M["gbx_rst_resample_to_res"],
        [raw],
        {"x_res": 1.0, "y_res": 1.0, "algorithm": "average"},
    )
    with _open(res.raster) as mf, mf.open() as ds:
        assert ds.count == 1 and ds.colorinterp[0] != ColorInterp.alpha
        assert abs(float(ds.read(1).mean()) - float(z.mean())) < 2


def test_a_file_read_by_its_path_keeps_its_near_infrared_and_is_not_changed(
    engine, tmp_path
):
    y, x = np.mgrid[0:48, 0:64]
    nir = 30 + (x * 7 + y * 3) % 170
    raw, _ = _four_band(nir)
    path = tmp_path / "naip.tif"
    path.write_bytes(raw)
    res = engine.run(
        M["gbx_rst_resample_to_res"],
        [run.PathSource(str(path))],
        {"x_res": 1.0, "y_res": 1.0, "algorithm": "average"},
    )
    assert res.error is None, res.error
    with _open(res.raster) as mf, mf.open() as ds:
        got = ds.read(4)
    assert got.min() < 255 and abs(float(got.mean()) - float(nir.mean())) < 20
    assert path.read_bytes() == raw  # the file is read, never written


def test_a_command_that_reprojects_keeps_the_near_infrared(engine):
    y, x = np.mgrid[0:48, 0:64]
    nir = 30 + (x * 7 + y * 3) % 170
    raw, _ = _four_band(nir)
    res = engine.run(
        M["gbx_rst_gdal"],
        [raw],
        {"command": "reproject --resolution=1,1 --resampling=average"},
    )
    assert res.error is None, res.error
    with _open(res.raster) as mf, mf.open() as ds:
        got = ds.read(4)
    assert got.min() < 255 and abs(float(got.mean()) - float(nir.mean())) < 20
