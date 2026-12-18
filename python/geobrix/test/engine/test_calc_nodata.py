"""`gbx_rst_mapalgebra`: a pixel is NoData where any band of any input is NoData, named by the expression or not.

GDAL's `raster calc --propagate-nodata` propagates the NoData of the bands the expression names; the engine masks the
output for the others after GDAL runs (`run._mask_unnamed`). A band with no NoData value cannot be NoData (an infinity or a
NaN in it is data); a band whose NoData is NaN is NoData where it holds NaN.

The engine rows skip where `osgeo` is not rasterio's GDAL (the payload's, in the dev container).
"""

import numpy as np
import pytest

from databricks.labs.gbx import manifest
from databricks.labs.gbx.engine import argv, run

CALC = manifest.load().functions["gbx_rst_mapalgebra"]


def test_the_unnamed_bands_are_every_band_the_expression_leaves_out():
    names = ["/x/a.tif", "/x/b.tif"]
    tokens = ["--input=A=/x/a.tif", "--input=B=/x/b.tif", "--calc=A[1] * 2"]
    assert argv.unnamed_bands(tokens, names, [1, 1]) == {1: [1]}
    tokens = [
        "--input=A=/x/a.tif",
        "--input=B=/x/a.tif",
        "--calc=(A[4]-B[3])/(A[4]+B[3])",
    ]
    assert argv.unnamed_bands(tokens, names[:1], [4]) == {0: [1, 2]}
    # an input no variable reads (its letter rebound to another input) is all unnamed
    tokens = ["--input=A=/x/b.tif", "--input=B=/x/b.tif", "--calc=A[1]"]
    assert argv.unnamed_bands(tokens, names, [2, 1]) == {0: [1, 2]}
    assert (
        argv.unnamed_bands(["--input=A=/x/a.tif", "--calc=A[1] + A[2]"], names[:1], [2])
        == {}
    )


@pytest.fixture
def engine():
    why = run.unavailable_reason()
    if why:
        pytest.skip(why)
    return run


def _tile(z, nodata, dtype="float32", px=30.0):
    from databricks.labs.gbx.bench import oracles

    return oracles._gtiff(
        np.asarray(z, "float64"),
        "EPSG:32615",
        nodata=nodata,
        origin=(400000.0, 4600000.0),
        px=px,
        dtype=dtype,
    )


def _out(res):
    from rasterio.io import MemoryFile

    assert res.error is None, res.error
    with MemoryFile(bytes(res.raster)) as mf, mf.open() as ds:
        return ds.read(1), ds.nodata


A = np.arange(1, 17, dtype="float64").reshape(1, 4, 4)


def test_nodata_of_an_unnamed_input_is_nodata_in_the_output(engine):
    b = np.full((1, 4, 4), 5.0)
    b[0, 2, 3] = 65535
    out, nd = _out(
        run.run(
            CALC,
            [_tile(A, 255, "uint16"), _tile(b, 65535, "uint16")],
            {"expression": "A"},
        )
    )
    assert (
        nd == -9999
        and out[2, 3] == -9999
        and out[0, 0] == 1
        and (out != -9999).sum() == 15
    )


def test_a_nan_nodata_band_masks_and_an_infinity_without_nodata_is_data(engine):
    b = A.copy()
    b[0, 1, 1], b[0, 0, 0] = np.nan, np.inf
    out, _ = _out(
        run.run(CALC, [_tile(A, np.nan), _tile(b, np.nan)], {"expression": "A"})
    )
    assert (
        out[1, 1] == -9999 and out[0, 0] == 1
    )  # NaN is the NoData there; an infinity is not
    out, _ = _out(run.run(CALC, [_tile(A, None), _tile(b, None)], {"expression": "A"}))
    assert (
        out.tolist() == A[0].tolist()
    )  # no NoData: the NaN and the infinity are data, and A is untouched


def test_unnamed_bands_of_one_tile_mask_and_named_ones_are_unchanged(engine):
    z = np.stack([A[0], A[0] + 1, A[0] + 2, A[0] + 3])
    z[1, 0, 1] = -9999  # band 2, which the expression does not name
    env = '{"calc": "A + B", "A_index": 0, "B_index": 0, "A_band": 4, "B_band": 3}'
    out, _ = _out(run.run(CALC, [_tile(z, -9999.0)], {"expression": env}))
    want = z[3] + z[2]
    assert out[0, 1] == -9999 and np.array_equal(out[out != -9999], want[out != -9999])


def test_inputs_of_two_sizes_are_masked_on_the_output_grid(engine):
    b = np.ones((1, 8, 8))
    b[0, 0, 0] = -9999
    out, _ = _out(
        run.run(
            CALC, [_tile(A, -9999.0), _tile(b, -9999.0, px=15.0)], {"expression": "A"}
        )
    )
    assert out.shape == (8, 8) and out[0, 0] == -9999 and (out == -9999).sum() == 1


@pytest.mark.parametrize("bands", [126, 224])
def test_a_many_band_tile_is_masked_where_an_unnamed_band_is_nodata(engine, bands):
    z = (
        np.random.default_rng(1)
        .integers(1, 1000, size=(bands, 64, 64))
        .astype("float64")
    )
    z[bands - 1, 3, 3] = -9999
    out, _ = _out(run.run(CALC, [_tile(z, -9999.0)], {"expression": "A"}))
    assert out[3, 3] == -9999 and (out == -9999).sum() == 1 and out[0, 0] == z[0, 0, 0]


def test_the_unnamed_band_reads_stay_inside_the_budget(engine, tmp_path, monkeypatch):
    """400 float64 bands, a 1 MiB budget: every read of the unnamed bands holds at most the mask's share of it, and the
    NoData of the last band still reaches the output."""
    from types import SimpleNamespace

    import rasterio
    from rasterio.transform import from_origin

    w = h = 64
    z = np.random.default_rng(2).random((400, h, w))
    z[399, 5, 7] = -9999.0
    src = str(tmp_path / "stack.tif")
    with rasterio.open(
        src,
        "w",
        driver="GTiff",
        width=w,
        height=h,
        count=400,
        dtype="float64",
        nodata=-9999.0,
        crs="EPSG:32615",
        transform=from_origin(0, 0, 1, 1),
    ) as d:
        d.write(z)
    out = str(tmp_path / "out.tif")
    with rasterio.open(
        out,
        "w",
        driver="GTiff",
        width=w,
        height=h,
        count=1,
        dtype="float32",
        nodata=-9999.0,
        crs="EPSG:32615",
        transform=from_origin(0, 0, 1, 1),
    ) as d:
        d.write(z[:1].astype("float32"))
    sizes = []
    real = run._read_bands

    def spy(*a, **k):
        arr = real(*a, **k)
        sizes.append(arr.nbytes)
        return arr

    monkeypatch.setattr(run, "_read_bands", spy)
    budget = 1 << 20
    run._mask_unnamed(
        run._gdal(),
        CALC,
        ["--input=A=" + src, "--calc=A[1]"],
        [src],
        [SimpleNamespace(bands=400)],
        out,
        budget,
    )
    block = budget // run._MASK_BAND_SHARE
    assert sizes and max(sizes) <= block, (max(sizes), block)
    assert sum(sizes) == 399 * w * h * 8  # every unnamed band read once
    with rasterio.open(out) as d:
        a = d.read(1)
    assert a[5, 7] == -9999.0 and (a == -9999.0).sum() == 1
