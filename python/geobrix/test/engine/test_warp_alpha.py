"""A band declared alpha is warped as data by every GDAL warp function, as gbx_rst_align_to warps it.

A NAIP file (and so every file the NAIP downloader lands) declares its fourth band, the near-infrared, as alpha. GDAL's warp
takes a band declared alpha as the mask of the others and writes 255 wherever a pixel is valid, so a resampled NAIP tile
lost its near-infrared. The warp functions now warp that band as data and declare it alpha again on the output. A true
RGBA tile keeps its transparent pixels transparent; at the edge of a transparent area its alpha is interpolated.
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


def test_a_true_rgba_tile_keeps_its_transparent_pixels_transparent(engine):
    from rasterio.enums import ColorInterp

    alpha = np.full((48, 64), 255, dtype="uint8")
    alpha[:, :32] = 0  # the left half is transparent
    raw, _ = _four_band(alpha)
    res = engine.run(
        M["gbx_rst_resample_to_res"],
        [raw],
        {"x_res": 1.0, "y_res": 1.0, "algorithm": "average"},
    )
    assert res.error is None, res.error
    with _open(res.raster) as mf, mf.open() as ds:
        assert ds.colorinterp[3] == ColorInterp.alpha
        a = ds.read(4)
        mask = ds.dataset_mask()
    assert (a[:, :15] == 0).all() and (
        a[:, 17:] == 255
    ).all()  # interpolated only across the edge column
    assert (mask[:, :15] == 0).all() and (
        mask[:, 17:] == 255
    ).all()  # and the alpha still masks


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
