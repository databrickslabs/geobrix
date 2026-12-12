"""A raster decoded over the read cap is refused by the web-tile functions, not rendered as nothing.

A virtual tile is gated where its window is decoded. `rst_xyzpyramid` used to take the refusal for a damaged source
and give no rows, and `rst_tilexyz` a transparent image, so a raster too big for the task looked like an empty one. The
refusal now reaches the caller with its Fix; a damaged source still gives no rows and a window under the cap still renders.
"""

from test._volume_safe import open_raster

import numpy as np
import pytest
from rasterio.transform import from_origin

from databricks.labs.gbx import _gdal_policy
from databricks.labs.gbx.pyrx import functions as fx
from databricks.labs.gbx.pyrx.core.budget import WindowOverReadCap
from databricks.labs.gbx.pyrx.core.virtual_tile import VirtualTile

SIDE = 256  # 256 x 256 uint8 x 3 bands = 192 KiB decoded


def _write(path):
    prof = dict(
        driver="GTiff",
        width=SIDE,
        height=SIDE,
        count=3,
        dtype="uint8",
        crs="EPSG:32613",
        transform=from_origin(500000.0, 3540000.0, 10.0, 10.0),
        tiled=True,
        blockxsize=64,
        blockysize=64,
    )
    with open_raster(path, "w", **prof) as ds:
        ds.write(np.full((3, SIDE, SIDE), 120, dtype="uint8"))
    return str(path)


def _tile(path, window=None):
    return VirtualTile(cellid=1, path=path, window=window or (0, 0, SIDE, SIDE))


def _pyramid(tile):
    udtf = getattr(fx._RstXyzPyramidUDTF, "_f", fx._RstXyzPyramidUDTF)
    return list(udtf._cls().eval(tile, 10, 11, "PNG", 64))


def test_a_pyramid_of_a_virtual_tile_over_the_cap_is_refused_with_its_fix(tmp_path):
    tile = _tile(_write(tmp_path / "big.tif"))
    with _gdal_policy.carried(None, 10_000), pytest.raises(WindowOverReadCap) as err:
        _pyramid(tile)
    text = str(err.value)
    assert (
        text.startswith("gbx_rst_xyzpyramid:")
        and "over this compute's read cap" in text
    )
    assert "gbx_rst_retile" in text and "gbx_rst_fromfile" in text


def test_a_single_tile_over_the_cap_is_refused_not_transparent(tmp_path):
    tile = _tile(_write(tmp_path / "big.tif"))
    with (
        _gdal_policy.carried(None, 10_000),
        pytest.raises(WindowOverReadCap, match="gbx_rst_tilexyz"),
    ):
        fx._tilexyz_udf.func(tile, 10, 0, 0, "PNG", 64)


def test_a_window_under_the_cap_renders_its_tiles(tmp_path):
    path = _write(tmp_path / "big.tif")
    with _gdal_policy.carried(
        None, 20_000
    ):  # a 64 x 64 x 3 window is 12 KiB; the whole file is not
        rows = _pyramid(_tile(path, window=(0, 0, 64, 64)))
    assert rows and all(bytes(b)[:4] == b"\x89PNG" for *_, b in rows)


def test_the_same_pyramid_over_the_whole_file_renders_when_the_cap_allows_it(tmp_path):
    path = _write(tmp_path / "big.tif")
    with _gdal_policy.carried(None, 10_000_000):
        assert _pyramid(_tile(path))


def test_a_materialized_tile_over_the_cap_is_refused_the_same_way(tmp_path):
    raw = open(_write(tmp_path / "big.tif"), "rb").read()
    tile = {"cellid": 1, "raster": raw, "metadata": {}}
    with (
        _gdal_policy.carried(None, 10_000),
        pytest.raises(WindowOverReadCap, match="gbx_rst_xyzpyramid"),
    ):
        _pyramid(tile)


def _terrain_pyramid(tile):
    udtf = getattr(fx._RstTerrainPyramidUDTF, "_f", fx._RstTerrainPyramidUDTF)
    return list(udtf._cls().eval(tile, 10, 11))


def test_the_terrain_functions_refuse_a_dem_over_the_cap_with_a_fix_that_fits(tmp_path):
    """They warned and gave NULL or no rows, with a Fix that told the caller to check the tile."""
    tile = _tile(_write(tmp_path / "big.tif"))
    with _gdal_policy.carried(None, 10_000):
        with pytest.raises(WindowOverReadCap, match="gbx_rst_terrainxyz") as one:
            fx._terrainxyz_udf.func(tile, 10, 0, 0)
        with pytest.raises(WindowOverReadCap, match="gbx_rst_terrainpyramid") as many:
            _terrain_pyramid(tile)
    for err in (one, many):
        assert "gbx_rst_retile" in str(err.value) and "gbx_rst_fromfile" in str(
            err.value
        )
        assert "gbx_rst_isvalid" not in str(err.value)


def test_a_dem_window_under_the_cap_still_renders_terrain_tiles(tmp_path):
    path = _write(tmp_path / "big.tif")
    with _gdal_policy.carried(None, 20_000):
        assert _terrain_pyramid(_tile(path, window=(0, 0, 64, 64))) is not None


def test_a_damaged_source_still_gives_no_rows():
    """Only the cap is refused: a truncated file is still an empty pyramid (the same case is tested in test_xyz_unreadable_source)."""
    from databricks.labs.gbx.bench import oracles

    damaged = oracles._build("tile_dem_truncated", "/unused")
    udtf = getattr(fx._RstXyzPyramidUDTF, "_f", fx._RstXyzPyramidUDTF)
    assert list(udtf._cls().eval(damaged, 10, 11, "PNG", 64)) == []
