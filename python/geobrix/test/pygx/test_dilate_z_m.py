"""A polygon with Z or M gives the same k-ring and k-loop cells as the same polygon in 2D.

``_dilate._boundary_cells`` unpacked each vertex as ``(x, y)`` and raised ``ValueError: too many values to unpack`` for a Z or M vertex, so
``gbx_bng_geomkring`` / ``geomkloop`` (and the custom-grid ones) failed on such a polygon at the Python level. A grid sees x and y only.
"""

import struct

import pytest

from databricks.labs.gbx.pygx import _bng, _custom

_XY = [
    (530000.0, 180000.0),
    (532500.0, 180000.0),
    (532500.0, 181500.0),
    (530000.0, 181500.0),
    (530000.0, 180000.0),
]
_EXTRA = {
    0: (),
    1000: (5.0,),
    2000: (5.0,),
    3000: (5.0, 1.0),
}  # the Z, the M, or both of every vertex
_DIMS = {0: 2, 1000: 3, 2000: 3, 3000: 4}


def _polygon(cls):
    """A shapely polygon of the class: 0 (XY), 1000 (Z), 2000 (M) or 3000 (ZM), read from ISO little-endian WKB."""
    import shapely

    return shapely.from_wkb(_wkb(cls))


def _wkb(cls):
    out = struct.pack("<BIII", 1, 3 + cls, 1, len(_XY))
    for x, y in _XY:
        out += struct.pack(f"<{_DIMS[cls]}d", x, y, *_EXTRA[cls])
    return out


CLASSES = [1000, 2000, 3000]
IDS = ["z", "m", "zm"]
GRID = _custom.CustomGridConf(0, 1_000_000, 0, 1_000_000, 2, 1000, 1000, 27700)


@pytest.mark.parametrize("cls", CLASSES, ids=IDS)
@pytest.mark.parametrize(
    "fn", [_bng.geometry_k_ring, _bng.geometry_k_loop], ids=["geomkring", "geomkloop"]
)
def test_bng_cells_of_a_z_or_m_polygon_are_those_of_its_2d_polygon(fn, cls):
    flat = fn(_polygon(0), 3, 1)
    assert flat, "the 2D polygon has cells"
    assert fn(_polygon(cls), 3, 1) == flat


@pytest.mark.parametrize("cls", CLASSES, ids=IDS)
@pytest.mark.parametrize(
    "fn",
    [_custom.geometry_k_ring, _custom.geometry_k_loop],
    ids=["geomkring", "geomkloop"],
)
def test_custom_grid_cells_of_a_z_or_m_polygon_are_those_of_its_2d_polygon(fn, cls):
    flat = fn(GRID, _polygon(0), 0, 1)
    assert flat, "the 2D polygon has cells"
    assert fn(GRID, _polygon(cls), 0, 1) == flat


@pytest.mark.parametrize("cls", CLASSES, ids=IDS)
def test_the_boundary_cells_of_a_z_or_m_ring_are_those_of_its_2d_ring(cls):
    from databricks.labs.gbx.pygx import _dilate

    def cells(geom):
        return _dilate._boundary_cells(
            [geom.exterior], lambda x, y: (round(x / 1000), round(y / 1000)), 1000.0
        )

    assert cells(_polygon(cls)) == cells(_polygon(0))
