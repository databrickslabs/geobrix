"""rescale='auto' on a source that gives no statistics: a damaged file and an all-NoData band.

A truncated GeoTIFF opens but cannot be read, so its statistics fail; an all-NoData band has no valid pixel. The
contract of the web-tile functions holds for both: a tile is a transparent image, and a pyramid gives no rows for
the damaged source and the transparent tiles for the blank one. A bad argument and any other error still raise.
"""

import io

import numpy as np
import pytest
from PIL import Image

from databricks.labs.gbx.bench import oracles
from databricks.labs.gbx.pyrx import functions as fx
from databricks.labs.gbx.pyrx.core import xyz

ZXY = (10, 511, 340)


def _truncated():
    return oracles._build("tile_dem_truncated", "/unused")


def _blank():
    return oracles._build("tile_dem_all_nodata", "/unused")


def _alpha(png):
    return np.asarray(Image.open(io.BytesIO(png)).convert("RGBA"))[..., 3]


def _udtf():
    return getattr(fx._RstXyzPyramidUDTF, "_f", fx._RstXyzPyramidUDTF)


@pytest.mark.parametrize(
    "source", [_truncated, _blank], ids=["truncated", "all_nodata"]
)
def test_tilexyz_is_a_transparent_image_when_auto_has_no_statistics(source):
    png = fx._tilexyz_udf.func(source(), *ZXY, "PNG", 64)
    assert png[:4] == b"\x89PNG" and _alpha(png).shape == (64, 64)
    assert _alpha(png).max() == 0


def test_xyzpyramid_has_no_rows_for_a_truncated_source():
    assert list(_udtf()._cls().eval(_truncated(), 10, 11, "PNG", 64)) == []


def test_xyzpyramid_gives_transparent_tiles_for_an_all_nodata_source():
    from rasterio.io import MemoryFile

    tile = _blank()
    rows = list(_udtf()._cls().eval(tile, 10, 11, "PNG", 64))
    with MemoryFile(bytes(tile["raster"])) as mf, mf.open() as ds:
        want = xyz.intersecting_tiles(ds, 10, 11)
    assert [(z, x, y) for z, x, y, _ in rows] == want and want
    assert all(_alpha(b).max() == 0 and _alpha(b).shape == (64, 64) for *_, b in rows)


def test_xyzpyramid_still_renders_the_truncated_source_with_an_explicit_rescale():
    # no statistics are read for rescale='none': each tile is rendered, and one that fails is transparent as before
    rows = list(_udtf()._cls().eval(_truncated(), 10, 11, "PNG", 64, None, "none"))
    assert len(rows) == 5


def test_a_bad_rescale_and_a_failure_that_is_not_gdals_still_raise(monkeypatch):
    with pytest.raises(ValueError, match="rescale"):
        fx._tilexyz_udf.func(_blank(), *ZXY, "PNG", 64, "bilinear", "bogus")
    with pytest.raises(ValueError, match="rescale"):
        list(_udtf()._cls().eval(_blank(), 10, 11, "PNG", 64, None, "bogus"))

    def broken(*_a, **_k):
        raise RuntimeError("statistics failed")

    monkeypatch.setattr(xyz, "_resolve_in_range", broken)
    with pytest.raises(RuntimeError, match="statistics failed"):
        fx._tilexyz_udf.func(_blank(), *ZXY, "PNG", 64)
    with pytest.raises(RuntimeError, match="statistics failed"):
        list(_udtf()._cls().eval(_blank(), 10, 11, "PNG", 64))
