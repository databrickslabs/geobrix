"""The NaN-Z test of the native output adapter: the table-function row form (`wkb_has_nan_z`, one geometry, an offset walk
over the WKB) agrees with the batch form (`has_nan_z`, shapely) and with a plain shapely reading, on every simple type and byte
order, and is cheap on the rows that are hot (2D rows return at once; a Z row is walked, not parsed).
"""

import random
import time

import numpy as np
import pyarrow as pa
import pytest
import shapely

from databricks.labs.gbx import _native_out

NAN = float("nan")


def _truth(g) -> bool:
    if not shapely.has_z(g):
        return False
    coords = shapely.get_coordinates(g, include_z=True)
    return bool(len(coords)) and bool(np.isnan(coords[:, 2]).any())


def _random_geometries(seed=7, n=300):
    rng = random.Random(seed)

    def coords(m):
        return [
            (rng.random(), rng.random(), NAN if rng.random() < 0.3 else rng.random())
            for _ in range(m)
        ]

    def ring():
        c = coords(4)
        return c + [c[0]]

    makers = [
        lambda: shapely.Point(coords(1)[0]),
        lambda: shapely.LineString(coords(5)),
        lambda: shapely.Polygon(ring()),
        lambda: shapely.Polygon(ring(), holes=[ring()]),
        lambda: shapely.MultiPoint(coords(3)),
        lambda: shapely.MultiLineString([coords(3), coords(4)]),
        lambda: shapely.MultiPolygon(
            [shapely.Polygon(ring()), shapely.Polygon(ring())]
        ),
        lambda: shapely.GeometryCollection(
            [shapely.Point(coords(1)[0]), shapely.LineString(coords(3))]
        ),
    ]
    out = [rng.choice(makers)() for _ in range(n)]
    out += [
        shapely.Point(),
        shapely.from_wkt("POINT Z EMPTY"),
        shapely.Point(1, 2),
        shapely.LineString([(0, 0), (1, 1)]),
        shapely.from_wkt("LINESTRING ZM (0 0 1 9, 1 1 NaN 9)"),
        shapely.from_wkt("LINESTRING ZM (0 0 1 NaN, 1 1 2 9)"),
        shapely.from_wkt("LINESTRING M (0 0 1, 1 1 2)"),
        shapely.from_wkt("MULTIPOINT Z ((15 51 5), (16 52 NaN))"),
    ]
    return out


@pytest.mark.parametrize("byte_order", [0, 1])
def test_the_row_form_agrees_with_the_batch_form_and_with_shapely(byte_order):
    for g in _random_geometries():
        dim = 4 if shapely.has_z(g) else 2
        w = shapely.to_wkb(g, flavor="iso", byte_order=byte_order, output_dimension=dim)
        want = _truth(g)
        assert _native_out.wkb_has_nan_z(w) is want, g.wkt[:80]
        assert _native_out.has_nan_z(pa.array([w], pa.binary())) is want, g.wkt[:80]


def test_a_buffer_the_walk_does_not_fit_is_left_to_shapely_and_never_raises():
    assert _native_out.wkb_has_nan_z(b"") is False
    assert (
        _native_out.wkb_has_nan_z(b"\x01\xe9\x03\x00\x00") is False
    )  # a Z point header, no body: no parse, no NaN
    assert (
        _native_out.wkb_has_nan_z(b"\x07\x01\x00\x00\x00") is False
    )  # a byte-order byte that is neither
    partial = shapely.to_wkb(
        shapely.from_wkt("LINESTRING Z (0 0 1, 1 1 NaN)"), flavor="iso"
    )
    assert _native_out.wkb_has_nan_z(partial[:-3]) is False  # truncated


def test_infinite_z_is_not_nan():
    inf_pair = shapely.from_wkt("LINESTRING Z (0 0 1, 1 1 2)")
    wkb = bytearray(shapely.to_wkb(inf_pair, flavor="iso"))
    import struct

    struct.pack_into("<d", wkb, 5 + 4 + 16, float("inf"))
    struct.pack_into("<d", wkb, 5 + 4 + 24 + 16, float("-inf"))
    assert _native_out.wkb_has_nan_z(bytes(wkb)) is False


def test_the_row_form_is_cheap_on_a_2d_row_and_a_z_row():
    """Generous bounds (10x headroom over a quiet machine): the form used to cost about 28 us a row for any geometry."""

    def per_row(g, n=20000):
        w = shapely.to_wkb(g, flavor="iso")
        t = time.perf_counter()
        for _ in range(n):
            _native_out.wkb_has_nan_z(w)
        return (time.perf_counter() - t) / n * 1e6

    assert per_row(shapely.Point(1, 2)) < 3.0
    assert per_row(shapely.Point(1, 2, 3)) < 8.0
    assert (
        per_row(shapely.Polygon([(i, i % 7, 1.0) for i in range(49)] + [(0, 0, 1.0)]))
        < 20.0
    )
