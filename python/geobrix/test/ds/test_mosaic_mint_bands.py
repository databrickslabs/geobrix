"""mint_vrt ``bands``: a mosaic of the source bands taken, in the order given.

A four-band scene mosaicked as red, green and blue is a three-band VRT: a read decodes three bands and no band select
follows. Pure Python (no Spark, no JAR).

Run (in Docker):
    bash scripts/commands/gbx-test-python.sh --path python/geobrix/test/ds/test_mosaic_mint_bands.py
"""

from __future__ import annotations

import re
from test._volume_safe import open_raster

import numpy as np
import pytest
import rasterio
from rasterio.enums import ColorInterp, Resampling
from rasterio.transform import from_origin

from databricks.labs.gbx.ds._mosaic import mint_vrt

SIZE = 256


def _scene(path, col, row, count=4, seed=0, nodata=0.0, levels=(2, 4)):
    """A four-band byte scene (red, green, blue, near-infrared) whose band b is b * 20 + noise of 0 to 9."""
    rng = np.random.default_rng(seed + col * 7 + row * 13)
    data = np.stack(
        [(b + 1) * 20 + rng.integers(1, 10, (SIZE, SIZE)) for b in range(count)]
    ).astype("uint8")
    prof = dict(
        driver="GTiff", width=SIZE, height=SIZE, count=count, dtype="uint8", crs="EPSG:32613", nodata=nodata,
        transform=from_origin(500000.0 + col * SIZE, 4000000.0 - row * SIZE, 1.0, 1.0), tiled=True, blockxsize=128, blockysize=128,
    )  # fmt: skip
    with open_raster(str(path), "w", **prof) as ds:
        ds.write(data)
        ds.colorinterp = [
            ColorInterp.red,
            ColorInterp.green,
            ColorInterp.blue,
            ColorInterp.undefined,
        ][:count]
        if levels:
            ds.build_overviews(list(levels), Resampling.average)
    return str(path), data


@pytest.fixture
def scenes(tmp_path):
    paths, arrays = [], []
    for i, (c, r) in enumerate(((0, 0), (1, 0))):
        p, d = _scene(tmp_path / f"s{i}.tif", c, r, seed=i)
        paths.append(p)
        arrays.append(d)
    return paths, arrays


def test_the_bands_taken_are_the_bands_of_the_mosaic_in_order(scenes):
    paths, arrays = scenes
    vrt = mint_vrt(paths, bands=[1, 2, 3])
    with rasterio.open(vrt) as ds:
        assert ds.count == 3 and (ds.width, ds.height) == (2 * SIZE, SIZE)
        got = ds.read()
    assert np.array_equal(got[:, :, :SIZE], arrays[0][:3]) and np.array_equal(
        got[:, :, SIZE:], arrays[1][:3]
    )
    swapped = mint_vrt(paths, bands=[3, 1])
    with rasterio.open(swapped) as ds:
        assert ds.count == 2
        b = ds.read()
    assert np.array_equal(b[0, :, :SIZE], arrays[0][2]) and np.array_equal(
        b[1, :, :SIZE], arrays[0][0]
    )


def test_no_bands_is_the_vrt_it_always_was(scenes):
    paths, _ = scenes
    assert open(mint_vrt(paths)).read().replace(paths[0], "P0") == open(
        mint_vrt(paths, bands=None)
    ).read().replace(paths[0], "P0")
    with rasterio.open(mint_vrt(paths)) as ds:
        assert ds.count == 4
    # all the bands, named, is the same pixels as none named
    with rasterio.open(mint_vrt(paths)) as a, rasterio.open(
        mint_vrt(paths, bands=[1, 2, 3, 4])
    ) as b:
        assert np.array_equal(a.read(), b.read())


def test_each_band_keeps_its_source_nodata_and_colour_and_the_overview_list(scenes):
    paths, _ = scenes
    vrt = mint_vrt(paths, bands=[1, 2, 3])
    xml = open(vrt).read()
    assert len(re.findall(r"<VRTRasterBand", xml)) == 3 and xml.count(
        "<ComplexSource>"
    ) == 3 * len(paths)
    assert "<SourceBand>4</SourceBand>" not in xml
    with rasterio.open(vrt) as ds:
        assert ds.nodatavals == (0.0, 0.0, 0.0)
        assert list(ds.colorinterp) == [
            ColorInterp.red,
            ColorInterp.green,
            ColorInterp.blue,
        ]
        assert ds.overviews(1) == [2, 4]
    with rasterio.open(mint_vrt(paths, bands=[4])) as ds:
        assert ds.count == 1 and ds.colorinterp[0] != ColorInterp.red


def test_a_read_of_three_bands_decodes_a_quarter_less_than_four(scenes):
    paths, arrays = scenes
    with rasterio.open(mint_vrt(paths, bands=[1, 2, 3])) as ds3, rasterio.open(
        mint_vrt(paths)
    ) as ds4:
        assert (
            ds3.read(window=((0, 64), (0, 64))).nbytes * 4
            == ds4.read(window=((0, 64), (0, 64))).nbytes * 3
        )


def test_the_nodata_override_and_a_mixed_grid_work_with_bands(scenes, tmp_path):
    paths, arrays = scenes
    with rasterio.open(mint_vrt(paths, bands=[1, 2, 3], nodata=1.0)) as ds:
        assert ds.nodatavals == (1.0, 1.0, 1.0)
    from rasterio.crs import CRS

    # a source on a half-metre grid is warped, and still has four bands

    half = tmp_path / "half.tif"
    prof = dict(driver="GTiff", width=2 * SIZE, height=2 * SIZE, count=4, dtype="uint8", crs=CRS.from_epsg(32613), nodata=0.0,
                transform=from_origin(500000.0 + 2 * SIZE, 4000000.0, 0.5, 0.5))  # fmt: skip
    with open_raster(str(half), "w", **prof) as ds:
        ds.write(np.full((4, 2 * SIZE, 2 * SIZE), 90, "uint8"))
    vrt = mint_vrt([paths[0], str(half)], bands=[1, 2, 3])
    with rasterio.open(vrt) as ds:
        assert ds.count == 3 and ds.res == (0.5, 0.5)


def test_bands_that_are_not_band_numbers_or_not_held_raise_with_a_fix(scenes, tmp_path):
    paths, _ = scenes
    for bad in ([], [0], [-1], [1.5], ["1"], [True], 3, "123"):
        with pytest.raises(
            ValueError, match=r"bands.*Fix: pass the 1-based source bands"
        ):
            mint_vrt(paths, bands=bad)
    with pytest.raises(
        ValueError, match=r"name band 5.*Fix: take only the bands every source has"
    ):
        mint_vrt(paths, bands=[1, 5])
    three, _ = _scene(tmp_path / "three.tif", 2, 0, count=3)
    with pytest.raises(
        ValueError, match=r"name band 4.*Fix: take only the bands every source has"
    ):
        mint_vrt([paths[0], three], bands=[1, 4])
    assert mint_vrt([paths[0], three], bands=[1, 3])  # the bands both have


def test_the_mask_band_of_a_mosaic_is_judged_over_the_bands_taken(tmp_path):
    """One source has a mask band of its own, one has per-band NoData: the mask union takes each band taken, not band 1."""
    from rasterio.io import MemoryFile

    from databricks.labs.gbx.ds.cog_writer import _build_mosaic_vrt

    masked = tmp_path / "masked.tif"
    prof = dict(
        driver="GTiff",
        width=64,
        height=64,
        count=3,
        dtype="uint8",
        crs="EPSG:32613",
        transform=from_origin(500000.0, 4000000.0, 1.0, 1.0),
    )
    with rasterio.Env(GDAL_TIFF_INTERNAL_MASK=True), MemoryFile() as mf:
        with mf.open(**prof) as dst:
            dst.write(np.full((3, 64, 64), 50, "uint8"))
            dst.write_mask(np.full((64, 64), 255, "uint8"))
        masked.write_bytes(mf.read())
    plain, _ = _scene(tmp_path / "plain.tif", 1, 0, count=3)
    out = tmp_path / "out"
    out.mkdir()
    xml = open(
        _build_mosaic_vrt(
            [str(masked), plain], str(out), vrt_paths="absolute", bands=[2, 3]
        )
    ).read()
    mask = xml[xml.index("<MaskBand>") :]
    assert (
        "<SourceBand>mask,2</SourceBand>" in mask
        and "<SourceBand>mask,3</SourceBand>" in mask
    )
    assert "mask,1" not in mask
    with rasterio.open(out / "mosaic.vrt") as ds:
        assert ds.count == 2
        assert (
            ds.read_masks(1)[:64, :64].min() == 255
        )  # the masked source is valid all over
