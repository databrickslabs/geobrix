"""The Standard tier stacks on the 20 m grid of B11: 10 m bands are averaged onto it, SCL stays nearest, and a 10 m
grid (ref B04) is exactly what it was."""

import numpy as np
import pytest

rasterio = pytest.importorskip("rasterio")
from land.scenes import _resampling, stack_scene  # noqa: E402
from rasterio.enums import Resampling  # noqa: E402
from rasterio.transform import from_origin  # noqa: E402

CRS = "EPSG:32614"
N20 = 320  # the 20 m grid is 320 x 320; the 10 m grid 640 x 640


def _tif(path, data, res):
    profile = dict(
        driver="GTiff",
        width=data.shape[1],
        height=data.shape[0],
        count=1,
        dtype=data.dtype.name,
        crs=CRS,
        transform=from_origin(500000.0, 4000000.0, res, res),
        nodata=0,
    )
    with rasterio.open(path, "w", **profile) as dst:
        dst.write(data, 1)
    return str(path)


def _scene(tmp_path, pattern):
    """`pattern(base20)` makes each 10 m band from a 20 m array: constant per 2 x 2 for 'blocks', else noisy."""
    rng = np.random.default_rng(7)
    paths, expected = {}, {}
    for k, b in enumerate(("B02", "B03", "B04", "B08")):
        base = rng.integers(100, 4000, size=(N20, N20)).astype("uint16")
        data10 = pattern(base, rng)
        paths[b] = _tif(tmp_path / f"{b}.tif", data10, 10.0)
        expected[b] = (base, data10)
    for b in ("B11", "B12"):
        data = rng.integers(100, 4000, size=(N20, N20)).astype("uint16")
        paths[b] = _tif(tmp_path / f"{b}.tif", data, 20.0)
        expected[b] = data
    scl = rng.choice([4, 5, 6, 7, 8, 3], size=(N20, N20)).astype("uint8")
    paths["SCL"] = _tif(tmp_path / "SCL.tif", scl, 20.0)
    expected["SCL"] = scl
    return paths, expected


def _blocks(base, rng):  # constant per 2 x 2
    return np.kron(base, np.ones((2, 2), dtype="uint16"))


def test_ref_b11_gives_a_20m_grid_and_the_mean_of_each_2x2_for_a_10m_band(tmp_path):
    paths, exp = _scene(tmp_path, _blocks)
    out = stack_scene(paths, str(tmp_path / "s20.tif"), ref="B11", mask_scl=False)
    with rasterio.open(out) as ds:
        assert (ds.width, ds.height) == (N20, N20)
        assert ds.res == (20.0, 20.0) and ds.count == 7
        for i, b in enumerate(("B02", "B03", "B04", "B08"), start=1):
            assert (
                ds.read(i) == exp[b][0]
            ).all(), b  # the mean of a constant 2 x 2 is that constant
        assert (ds.read(5) == exp["B11"]).all() and (ds.read(6) == exp["B12"]).all()
        assert (
            ds.read(7) == exp["SCL"]
        ).all()  # SCL: nearest, so the classes come through unchanged
        assert ds.overviews(1) == [2, 4, 8, 16]


def test_a_10m_band_is_averaged_not_sampled(tmp_path):
    def noisy(base, rng):
        return rng.integers(100, 4000, size=(2 * N20, 2 * N20)).astype("uint16")

    paths, exp = _scene(tmp_path, noisy)
    out = stack_scene(paths, str(tmp_path / "s20.tif"), ref="B11", mask_scl=False)
    with rasterio.open(out) as ds:
        b04 = exp["B04"][1].astype("float64")
        mean = b04.reshape(N20, 2, N20, 2).mean(axis=(1, 3))
        got = ds.read(3).astype("float64")
        assert np.abs(got - mean).max() <= 1.0  # the mean, rounded
        sample = b04[::2, ::2]
        assert np.abs(got - sample).max() > 100  # and not every other pixel


def test_the_resampling_rule():
    assert _resampling(True, 10.0, 20.0) is Resampling.nearest  # a class band
    assert _resampling(True, 20.0, 10.0) is Resampling.nearest
    assert _resampling(False, 10.0, 20.0) is Resampling.average  # finer than the grid
    assert _resampling(False, 20.0, 10.0) is Resampling.bilinear  # coarser: as before
    assert _resampling(False, 10.0, 10.0) is Resampling.bilinear  # the same: as before
