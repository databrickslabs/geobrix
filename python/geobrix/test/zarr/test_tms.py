"""Tile matrix levels from morecantile; the honest max zoom; offsets and chunk-to-tile."""

import numpy as np
import pytest

morecantile = pytest.importorskip("morecantile")

from databricks.labs.gbx.zarr import _tms  # noqa: E402

ERA5 = (
    0.25,
    0.0,
    -100.0,
    0.0,
    -0.25,
    35.0,
)  # 0.25 deg, 100W-75W, 15N-35N: 80 x 100 cells
HRRR_LCC = "+proj=lcc +lat_0=38.5 +lon_0=-97.5 +lat_1=38.5 +lat_2=38.5 +x_0=0 +y_0=0 +R=6371229 +units=m +no_defs"


def test_era5_quarter_degree_is_z3_in_mercator_and_z2_in_crs84():
    assert _tms.source_zoom("WebMercatorQuad", "EPSG:4326", ERA5, (80, 100)) == 3
    assert _tms.source_zoom("WorldCRS84Quad", "EPSG:4326", ERA5, (80, 100)) == 2


def test_hrrr_3km_lambert_is_z6():
    t = (3000.0, 0.0, -2_697_520.0, 0.0, -3000.0, 1_587_306.0)
    assert _tms.source_zoom("WebMercatorQuad", HRRR_LCC, t, (1059, 1799)) == 6


def test_levels_match_morecantile_and_are_tile_aligned():
    levels = _tms.tile_levels("WebMercatorQuad", "EPSG:4326", ERA5, (80, 100))
    assert [lv.name for lv in levels] == ["3", "2", "1", "0"]
    tms = morecantile.tms.get("WebMercatorQuad")
    z3 = levels[0]
    tiles = list(tms.tiles(-100.0, 15.0, -75.0, 35.0, [3]))
    assert (z3.x0, z3.x1) == (min(t.x for t in tiles), max(t.x for t in tiles))
    assert (z3.y0, z3.y1) == (min(t.y for t in tiles), max(t.y for t in tiles))
    assert z3.shape == ((z3.y1 - z3.y0 + 1) * 256, (z3.x1 - z3.x0 + 1) * 256)
    ul = tms.xy_bounds(morecantile.Tile(z3.x0, z3.y0, 3))
    assert z3.transform[2] == pytest.approx(ul.left) and z3.transform[
        5
    ] == pytest.approx(ul.top)
    assert z3.cell == pytest.approx(tms.matrix(3).cellSize)
    assert levels[-1].shape == (256, 256)


def test_min_and_max_zoom():
    levels = _tms.tile_levels(
        "WebMercatorQuad", "EPSG:4326", ERA5, (80, 100), min_zoom=2, max_zoom=2
    )
    assert [lv.name for lv in levels] == ["2"]
    with pytest.raises(
        ValueError, match="at most 3, the zoom of the source resolution"
    ):
        _tms.tile_levels("WebMercatorQuad", "EPSG:4326", ERA5, (80, 100), max_zoom=4)


def test_gbx_tms_attribute_and_chunk_tile():
    levels = _tms.tile_levels("WebMercatorQuad", "EPSG:4326", ERA5, (80, 100))
    attr = _tms.gbx_tms_attr("WebMercatorQuad", levels)
    assert attr["id"] == "WebMercatorQuad" and attr["tile_size"] == 256
    assert (
        attr["uri"]
        == "http://www.opengis.net/def/tilematrixset/OGC/1.0/WebMercatorQuad"
    )
    z3 = levels[0]
    assert attr["levels"]["3"] == {"x0": z3.x0, "y0": z3.y0, "x1": z3.x1, "y1": z3.y1}
    assert _tms.chunk_tile(z3, 1, 2) == (3, z3.x0 + 2, z3.y0 + 1)


def test_level_coords_are_cell_centres():
    z3 = _tms.tile_levels("WebMercatorQuad", "EPSG:4326", ERA5, (80, 100))[0]
    y, x = _tms.level_coords(z3)
    assert (
        x[0] == pytest.approx(z3.transform[2] + z3.cell / 2) and y.size == z3.shape[0]
    )
    assert np.all(np.diff(y) < 0)


def test_native_levels_halve_until_one_chunk():
    levels = _tms.native_levels("EPSG:4326", ERA5, (721, 1440))
    assert [lv.shape for lv in levels] == [
        (721, 1440),
        (361, 720),
        (181, 360),
        (91, 180),
    ]
    assert levels[1].cell == pytest.approx(0.5) and levels[0].z is None
    assert [
        lv.name for lv in _tms.native_levels("EPSG:4326", ERA5, (721, 1440), levels=2)
    ] == ["0", "1"]


def test_unknown_tms_is_refused():
    with pytest.raises(
        ValueError, match="'GoogleMapsCompatible'.*Fix:.*WebMercatorQuad"
    ):
        _tms.tms_of("GoogleMapsCompatible")
