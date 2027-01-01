"""mint_vrt ``resampling="sum"``: a warning where GDAL's ``sum`` kernel can undercount.

GDAL's ``sum`` warp kernel undercounts a destination cell whose edge lies exactly on a source cell edge, when the warp
changes the CRS (GDAL 3.13 and earlier, and 3.14 for pixels that do not map to exact rectangles;
OSGeo/gdal#15413). ``mint_vrt`` warns once per call in that case only: a warp inside one CRS is exact, and the other resamplings are not affected. Pure Python (no Spark, no JAR).

Run (in Docker):
    bash scripts/commands/gbx-test-python.sh --path python/geobrix/test/ds/test_mosaic_sum_warning.py
"""

from __future__ import annotations

import warnings
from test._volume_safe import open_raster

import numpy as np
import pytest
from rasterio.transform import from_origin

from databricks.labs.gbx.ds._mosaic import mint_vrt


def _tile(path, left, top, res=0.01, size=32):
    data = np.ones((size, size), dtype="float32")
    with open_raster(
        str(path),
        "w",
        driver="GTiff",
        width=size,
        height=size,
        count=1,
        dtype="float32",
        crs="EPSG:4326",
        transform=from_origin(left, top, res, res),
        nodata=-9999.0,
    ) as ds:
        ds.write(data, 1)
    return str(path)


@pytest.fixture
def tiles(tmp_path):
    return [
        _tile(tmp_path / "a.tif", 10.0, 50.0),
        _tile(tmp_path / "b.tif", 10.32, 50.0),
        _tile(tmp_path / "c.tif", 10.0, 49.68),
    ]


def _sum_warnings(caught):
    return [w for w in caught if "sum" in str(w.message) and w.category is UserWarning]


def test_sum_through_a_crs_change_warns_once_per_call(tiles):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        mint_vrt(tiles, crs="EPSG:3857", resampling="sum")
    found = _sum_warnings(caught)
    assert len(found) == 1  # three members warp, one warning
    text = str(found[0].message)
    assert "undercount" in text and "same CRS" in text and "average" in text
    assert "15413" in text


def test_sum_in_the_same_crs_does_not_warn(tiles):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        mint_vrt(tiles, crs="EPSG:4326", resolution=0.02, resampling="sum")
    assert _sum_warnings(caught) == []


def test_average_through_a_crs_change_does_not_warn(tiles):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        mint_vrt(tiles, crs="EPSG:3857", resampling="average")
    assert _sum_warnings(caught) == []
    assert [w for w in caught if "undercount" in str(w.message)] == []
