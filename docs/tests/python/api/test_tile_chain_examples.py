"""Execute the tile_chain doc example: the blocks it returns are those of the same Column calls."""

import sys
from pathlib import Path

import numpy as np
import pytest

sys.path.insert(0, str(Path(__file__).parent))

import tile_chain_examples as ex  # noqa: E402


@pytest.fixture(scope="module")
def tiles(spark, tmp_path_factory):
    import rasterio
    from rasterio.transform import from_origin

    from databricks.labs.gbx.pyrx.core.virtual_tile import V2_TILE_SCHEMA

    path = str(tmp_path_factory.mktemp("tile_chain") / "scene.tif")
    data = np.random.default_rng(3).integers(1, 255, size=(4, 64, 128), dtype="uint8")
    with rasterio.open(path, "w", driver="GTiff", width=128, height=64, count=4, dtype="uint8", crs="EPSG:32633",
                       transform=from_origin(500000.0, 5000000.0, 10.0, 10.0)) as dst:  # fmt: skip
        dst.write(data)
    rows = [
        (i, {"cellid": 0, "raster": None, "path": path, "path_mode": None,
             "window": {"col_off": 64 * i, "row_off": 0, "width": 64, "height": 64},
             "clip_polygon": None, "clip_crs": None, "crs": None, "metadata": {}})  # fmt: skip
        for i in range(2)
    ]
    return spark.createDataFrame(rows, f"id INT, tile {V2_TILE_SCHEMA.simpleString()}")


def _pixels(tile):
    from rasterio.io import MemoryFile

    with MemoryFile(bytes(tile["raster"])) as mf, mf.open() as ds:
        return ds.read(1, masked=True).filled(np.nan)


def test_tile_chain_example(spark, tiles):
    from databricks.labs.gbx import register
    from databricks.labs.gbx.rasterx import functions as rx

    register(spark, only=["gbx_rst_initnodata", "gbx_rst_ndvi", "gbx_rst_resample_to_res"])
    out = {r["id"]: r for r in ex.tile_chain_example(spark, tiles).collect()}
    assert sorted(out) == [0, 1]
    ndvi = rx.rst_ndvi(rx.rst_initnodata("tile"), 1, 4)
    want = {
        r["id"]: r
        for r in tiles.select(
            "id",
            rx.rst_resample_to_res(ndvi, 40.0, 40.0, "average").alias("ndvi_mean"),
            rx.rst_resample_to_res(ndvi, 40.0, 40.0, "max").alias("ndvi_max"),
        ).collect()
    }
    for i in (0, 1):
        for col in ("ndvi_mean", "ndvi_max"):
            got = _pixels(out[i][col])
            assert got.shape == (16, 16)
            np.testing.assert_array_equal(got, _pixels(want[i][col]))
