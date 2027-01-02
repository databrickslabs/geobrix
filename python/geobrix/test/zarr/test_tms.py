"""Tile matrix levels from morecantile; the honest max zoom; offsets and chunk-to-tile."""

import numpy as np
import pytest

morecantile = pytest.importorskip("morecantile")

from test.zarr import _helpers as H  # noqa: E402

from databricks.labs.gbx.zarr import _tms  # noqa: E402
from databricks.labs.gbx.zarr.errors import ZarrUnsupported  # noqa: E402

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
        ValueError,
        match="at most 3, the first zoom whose cell is no coarser than the source resolution",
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


GLOBAL_ERA5 = (
    0.25,
    0.0,
    -180.125,
    0.0,
    -0.25,
    90.125,
)  # cell-centred 721 x 1440, edges half a cell past the poles


def test_global_era5_poles_do_not_collapse_the_zoom():
    assert (
        _tms.source_zoom("WebMercatorQuad", "EPSG:4326", GLOBAL_ERA5, (721, 1440)) == 3
    )
    assert (
        _tms.source_zoom(
            "WebMercatorQuad",
            "EPSG:4326",
            (0.25, 0.0, -180.0, 0.0, -0.25, 90.0),
            (720, 1440),
        )
        == 3
    )
    assert (
        _tms.source_zoom(
            "WebMercatorQuad",
            "EPSG:4326",
            (0.25, 0.0, -180.0, 0.0, -0.25, 89.75),
            (719, 1440),
        )
        == 3
    )
    # CRS84 has no pole clip, so it is unaffected
    assert (
        _tms.source_zoom("WorldCRS84Quad", "EPSG:4326", GLOBAL_ERA5, (721, 1440)) == 2
    )
    levels = _tms.tile_levels("WebMercatorQuad", "EPSG:4326", GLOBAL_ERA5, (721, 1440))
    assert [lv.name for lv in levels] == ["3", "2", "1", "0"]
    assert (levels[0].x0, levels[0].x1, levels[0].y0, levels[0].y1) == (0, 7, 0, 7)


@pytest.mark.parametrize("x0, nx", [(0.0, 1440), (170.0, 100)])
def test_longitude_beyond_180_is_refused_not_truncated(x0, nx):
    t = (0.25, 0.0, x0, 0.0, -0.25, 35.0)
    for fn in (_tms.source_zoom, _tms.tile_levels):
        with pytest.raises(
            ZarrUnsupported, match="Fix: pass longitudes from -180 to 360"
        ):
            fn("WebMercatorQuad", "EPSG:4326", t, (80, nx))
    with pytest.raises(ZarrUnsupported, match="Fix: pass longitudes from -180 to 360"):
        _tms.tile_levels("WorldCRS84Quad", "EPSG:4326", t, (80, nx))
    with pytest.raises(ZarrUnsupported, match="Fix: pass longitudes from -180 to 360"):
        _tms.tile_levels(
            "WebMercatorQuad",
            "EPSG:4326",
            (0.25, 0.0, -200.0, 0.0, -0.25, 35.0),
            (80, 100),
        )


@pytest.mark.parametrize(
    "bad",
    [(0.25, 0.05, -100.0, 0.0, -0.25, 35.0), (0.25, 0.0, -100.0, 0.05, -0.25, 35.0)],
)
def test_rotated_or_skewed_transform_is_refused(bad):
    for call in (
        lambda: _tms.source_zoom("WebMercatorQuad", "EPSG:4326", bad, (80, 100)),
        lambda: _tms.tile_levels("WebMercatorQuad", "EPSG:4326", bad, (80, 100)),
        lambda: _tms.native_levels("EPSG:4326", bad, (80, 100)),
    ):
        with pytest.raises(
            ValueError,
            match="axis-aligned.*Fix: pass an axis-aligned grid, or resample first",
        ):
            call()


def test_polar_source_outside_mercator_is_refused():
    polar = (0.25, 0.0, -100.0, 0.0, -0.25, 90.0)
    for call in (
        lambda: _tms.source_zoom("WebMercatorQuad", "EPSG:4326", polar, (4, 100)),
        lambda: _tms.tile_levels("WebMercatorQuad", "EPSG:4326", polar, (4, 100)),
    ):
        with pytest.raises(ZarrUnsupported, match="Fix: .*WorldCRS84Quad"):
            call()
    # the same source is fine in CRS84
    assert [
        lv.name
        for lv in _tms.tile_levels("WorldCRS84Quad", "EPSG:4326", polar, (4, 100))
    ][-1] == "0"


def test_south_up_source_gives_the_same_levels_as_north_up():
    south_up = (0.25, 0.0, -100.0, 0.0, 0.25, 15.0)
    north_up = _tms.tile_levels("WebMercatorQuad", "EPSG:4326", ERA5, (80, 100))
    assert (
        _tms.tile_levels("WebMercatorQuad", "EPSG:4326", south_up, (80, 100))
        == north_up
    )


def test_single_cell_source_gives_one_tile_per_level():
    levels = _tms.tile_levels(
        "WebMercatorQuad", "EPSG:4326", (0.25, 0.0, -100.0, 0.0, -0.25, 35.0), (1, 1)
    )
    assert all(lv.shape == (256, 256) for lv in levels) and levels[-1].name == "0"
    native = _tms.native_levels("EPSG:4326", ERA5, (1, 1))
    assert [lv.shape for lv in native] == [(1, 1)]


def test_native_levels_keep_a_near_match_source_crs():
    from databricks.labs.gbx.core.crs import crs_equal

    rd = (10.0, 0.0, 155000.0, 0.0, -10.0, 463000.0)
    for lv in _tms.native_levels(H.RD_NEAR, rd, (600, 600)):
        assert crs_equal(lv.crs, H.RD_NEAR) and not crs_equal(lv.crs, "EPSG:28992")
        assert not str(lv.crs).startswith("EPSG:")
    # a CRS an EPSG code names exactly keeps its code
    assert {lv.crs for lv in _tms.native_levels("EPSG:4326", ERA5, (80, 100))} == {
        "EPSG:4326"
    }


def test_native_levels_odd_shapes_round_up():
    assert [lv.shape for lv in _tms.native_levels("EPSG:4326", ERA5, (257, 257))] == [
        (257, 257),
        (129, 129),
    ]
    assert [lv.shape for lv in _tms.native_levels("EPSG:4326", ERA5, (513, 3))] == [
        (513, 3),
        (257, 2),
        (129, 1),
    ]


def test_chunk_tile_on_a_native_level_is_refused():
    lv = _tms.native_levels("EPSG:4326", ERA5, (721, 1440))[0]
    with pytest.raises(ValueError, match="native.*Fix:"):
        _tms.chunk_tile(lv, 0, 0)


@pytest.mark.parametrize("levels", [0, -1])
def test_native_levels_count_must_be_positive(levels):
    with pytest.raises(ValueError, match="levels.*Fix:"):
        _tms.native_levels("EPSG:4326", ERA5, (721, 1440), levels=levels)


@pytest.mark.parametrize("shape", [(0, 0), (0, 5), (5, 0)])
def test_zero_size_shape_is_refused(shape):
    with pytest.raises(ValueError, match="shape.*Fix:"):
        _tms.native_levels("EPSG:4326", ERA5, shape)
    with pytest.raises(ValueError, match="shape.*Fix:"):
        _tms.tile_levels("WebMercatorQuad", "EPSG:4326", ERA5, shape)


def _band(overhang_cells, cell=0.25, rows=80, cols=1440):
    """A global-width band whose west edge overhangs -180 by ``overhang_cells`` cells."""
    return (cell, 0.0, -180.0 - overhang_cells * cell, 0.0, -cell, 35.0), (rows, cols)


def test_longitude_overhang_is_bounded_at_half_a_cell():
    for tms, z in (("WebMercatorQuad", 3), ("WorldCRS84Quad", 2)):
        t, shape = _band(0.5)
        assert _tms.source_zoom(tms, "EPSG:4326", t, shape) == z
        assert _tms.tile_levels(tms, "EPSG:4326", t, shape)[0].name == str(z)
        assert _tms.source_zoom(tms, "EPSG:4326", *_band(0.0)) == z
    for overhang in (0.6, 1.0):
        t, shape = _band(overhang)
        with pytest.raises(
            ZarrUnsupported, match="Fix: pass longitudes from -180 to 360"
        ):
            _tms.source_zoom("WebMercatorQuad", "EPSG:4326", t, shape)
        with pytest.raises(
            ZarrUnsupported, match="Fix: pass longitudes from -180 to 360"
        ):
            _tms.tile_levels("WebMercatorQuad", "EPSG:4326", t, shape)
    t, shape = (1.0, 0.0, -181.0, 0.0, -1.0, 35.0), (40, 360)
    with pytest.raises(ZarrUnsupported, match="Fix: pass longitudes from -180 to 360"):
        _tms.source_zoom("WebMercatorQuad", "EPSG:4326", t, shape)


@pytest.mark.parametrize("x0", [180.0, 190.0, -181.0])
def test_source_wholly_beyond_180_is_refused(x0):
    t = (0.25, 0.0, x0, 0.0, -0.25, 35.0)
    for fn in (_tms.source_zoom, _tms.tile_levels):
        with pytest.raises(
            ZarrUnsupported, match="Fix: pass longitudes from -180 to 360"
        ):
            fn("WebMercatorQuad", "EPSG:4326", t, (80, 1))


POLE_BOX = (
    1000.0,
    0.0,
    -50_000.0,
    0.0,
    -1000.0,
    50_000.0,
)  # 100 x 100 km at 1 km cells over the north pole


def test_projected_source_wholly_polar_is_refused_by_source_zoom():
    with pytest.raises(ZarrUnsupported, match="Fix: .*WorldCRS84Quad"):
        _tms.source_zoom("WebMercatorQuad", "EPSG:3413", POLE_BOX, (100, 100))


def test_polar_projected_box_in_crs84_is_sized_by_its_own_cell():
    # 1 km is 0.009 deg of latitude, so z7 (cell 0.0055 deg; z6 is 0.011), not GDAL's degenerate z0
    assert _tms.source_zoom("WorldCRS84Quad", "EPSG:3413", POLE_BOX, (100, 100)) == 7
    levels = _tms.tile_levels("WorldCRS84Quad", "EPSG:3413", POLE_BOX, (100, 100))
    assert levels[0].name == "7" and len(levels) == 8


@pytest.mark.parametrize(
    "transform, shape",
    [
        ((0.1, 0.0, -180.0, 0.0, -0.1, 90.0), (1800, 3600)),  # edge-aligned
        ((0.1, 0.0, -180.05, 0.0, -0.1, 90.05), (1800, 3600)),  # centres start at -180
        ((0.1, 0.0, -180.05, 0.0, -0.1, 90.05), (1801, 3601)),  # centres at both ends
    ],
)
def test_global_tenth_degree_grid_in_crs84_is_z3(transform, shape):
    # z3 cell 0.0879 deg <= 0.1 deg; GDAL's suggestion for the identity warp is 0.0447 deg (z4) near the poles
    assert _tms.source_zoom("WorldCRS84Quad", "EPSG:4326", transform, shape) == 3
    assert (
        _tms.tile_levels("WorldCRS84Quad", "EPSG:4326", transform, shape)[0].name == "3"
    )


def test_degree_grids_in_crs84_keep_their_zooms():
    assert (
        _tms.source_zoom(
            "WorldCRS84Quad",
            "EPSG:4326",
            (0.25, 0.0, -180.0, 0.0, -0.25, 90.0),
            (720, 1440),
        )
        == 2
    )
    assert (
        _tms.source_zoom(
            "WorldCRS84Quad",
            "EPSG:4326",
            (1.0, 0.0, -180.0, 0.0, -1.0, 90.0),
            (180, 360),
        )
        == 0
    )


def _polar_box(lat, cell, half):
    from databricks.labs.gbx.core.crs import get_transformer

    cx, cy = get_transformer("EPSG:4326", "EPSG:3413").transform(-40.0, lat)
    return (cell, 0.0, cx - half, 0.0, -cell, cy + half), (2 * half // cell,) * 2


@pytest.mark.parametrize(
    "lat, cell, half, z",
    [
        (81.0, 1000, 50_000, 5),
        (83.5, 1000, 50_000, 4),
        (83.5, 4000, 200_000, 2),
        (76.0, 1000, 50_000, 5),
    ],
)
def test_high_latitude_projected_boxes_keep_gdals_zoom_in_crs84(lat, cell, half, z):
    # GDAL's suggestion is sound short of the pole; the own-cell fallback must not re-zoom these
    t, shape = _polar_box(lat, cell, half)
    assert _tms.source_zoom("WorldCRS84Quad", "EPSG:3413", t, shape) == z


@pytest.mark.parametrize("crs", ["EPSG:3413", "EPSG:3031"])
@pytest.mark.parametrize(
    "cell, half, z",
    [
        (1000, 50_000, 7),  # 1 km is 0.0090 deg: z7 cell 0.0055, z6 0.0110
        (100, 50_000, 10),  # 100 m is 0.00090 deg: z10 cell 0.00069, z9 0.00137
        (100, 5000, 10),
        (1000, 500_000, 7),
        (10_000, 500_000, 3),  # 10 km is 0.0898 deg: z3 cell 0.0879, z2 0.1758
        (5000, 2_000_000, 4),  # 5 km is 0.0449 deg: z4 cell 0.0439, z3 0.0879
    ],
)
def test_pole_boxes_in_crs84_are_sized_by_their_own_cell_at_either_pole(
    crs, cell, half, z
):
    # GDAL's suggestion for a box around either pole is z0-z2; the south mirrors the north
    t = (float(cell), 0.0, -float(half), 0.0, -float(cell), float(half))
    assert _tms.source_zoom("WorldCRS84Quad", crs, t, (2 * half // cell,) * 2) == z


def _edge_box(crs, edge_lat, cell=1000.0, km=200):
    """A km x km box whose polar-most edge lies at |edge_lat| on the meridian that runs straight from the pole."""
    from databricks.labs.gbx.core.crs import get_transformer

    north = crs == "EPSG:3413"
    lon = (
        -45.0 if north else 0.0
    )  # the projections' straight-down / straight-up meridians
    _, y = get_transformer("EPSG:4326", crs).transform(
        lon, edge_lat if north else -edge_lat
    )
    n = int(km * 1000 // cell)
    top = (
        y if y < 0 else y + n * cell
    )  # the pole lies above the box (3413) or below it (3031)
    return (cell, 0.0, -n * cell / 2, 0.0, -cell, top), (n, n)


@pytest.mark.parametrize("crs", ["EPSG:3413", "EPSG:3031"])
@pytest.mark.parametrize(
    "edge_lat, z",
    [
        (88.9, 2),  # GDAL's own zoom (0.203 deg)
        (
            89.1,
            3,
        ),  # one tenth of the way from GDAL's 0.227 deg to the own cell's 0.0090 deg
        (89.5, 4),
        (89.9, 6),
    ],
)
def test_zoom_near_the_pole_moves_smoothly_to_the_own_cell(crs, edge_lat, z):
    # no step at 89 degrees: the zoom climbs a level or two per few tenths of a degree up to the pole box's z7
    t, shape = _edge_box(crs, edge_lat)
    assert _tms.source_zoom("WorldCRS84Quad", crs, t, shape) == z


def test_own_cell_is_the_same_north_and_south():
    from databricks.labs.gbx.core.crs import resolve_crs

    src = resolve_crs("EPSG:3031")
    t = (1000.0, 0.0, 0.0, 0.0, -1000.0, 0.0)
    for tms in ("WebMercatorQuad", "WorldCRS84Quad"):
        assert _tms._own_cell(tms, src, t, -60.0) == pytest.approx(
            _tms._own_cell(tms, src, t, 60.0)
        )
