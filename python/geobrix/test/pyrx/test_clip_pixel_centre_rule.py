"""The clip keeps a pixel when its centre is inside the cut, and GDAL's scanline rule settles a centre on an edge.

A centre exactly on a HORIZONTAL edge is kept by both polygons that share the edge. A centre on a VERTICAL edge is kept
by one of them. A cut on a pixel edge holds no centre. The tests pin this through ``edit.clip_to_geom``, the clip's own
path, so a split zone's counts are known: they add up unless a cut runs along a row of pixel centres.
"""

import numpy as np
import pytest
import rasterio
from rasterio.io import MemoryFile
from rasterio.transform import from_origin
from shapely.geometry import box

from databricks.labs.gbx.pyrx.core import edit

NODATA = -9999.0


@pytest.fixture(scope="module")
def raster(tmp_path_factory):
    """4 x 4 pixels of size 1 with the origin at (0, 4): the centres are at .5, 1.5, 2.5, 3.5 on both axes."""
    path = tmp_path_factory.mktemp("centre_rule") / "grid.tif"
    data = np.arange(1, 17, dtype="float32").reshape(1, 4, 4)
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=4,
        height=4,
        count=1,
        dtype="float32",
        crs="EPSG:32618",
        transform=from_origin(0, 4, 1, 1),
        nodata=NODATA,
    ) as dst:
        dst.write(data)
    with rasterio.open(path) as src:
        yield src


def _kept(src, cut):
    """The number of pixels the clip keeps for ``cut``."""
    out = edit.clip_to_geom(src, cut, all_touched=False, nodata=NODATA)
    if out is None:
        return 0
    with MemoryFile(out) as mf, mf.open() as ds:
        return int((ds.read(1) != NODATA).sum())


def test_the_whole_raster_keeps_sixteen_pixels(raster):
    assert _kept(raster, box(0, 0, 4, 4)) == 16


def test_a_horizontal_cut_through_a_row_of_centres_keeps_that_row_in_both_parts(raster):
    """y = 1.5 is the centre row of the third pixel row: the bottom part keeps 8 pixels, the top part 12."""
    bottom, top = box(0, 0, 4, 1.5), box(0, 1.5, 4, 4)
    assert (_kept(raster, bottom), _kept(raster, top)) == (8, 12)
    assert (
        _kept(raster, bottom) + _kept(raster, top)
        == 20
        > _kept(raster, box(0, 0, 4, 4))
    )


def test_a_vertical_cut_through_a_column_of_centres_keeps_that_column_once(raster):
    """x = 1.5 is the centre column of the second pixel column."""
    left, right = box(0, 0, 1.5, 4), box(1.5, 0, 4, 4)
    assert _kept(raster, left) + _kept(raster, right) == 16


def test_a_cut_on_a_pixel_edge_keeps_every_pixel_once(raster):
    horizontal = (box(0, 0, 4, 2), box(0, 2, 4, 4))
    vertical = (box(0, 0, 2, 4), box(2, 0, 4, 4))
    for first, second in (horizontal, vertical):
        assert _kept(raster, first) + _kept(raster, second) == 16
