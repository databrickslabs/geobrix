"""The NaN-Z test of the native output adapter: the table-function row form (`wkb_has_nan_z`, one geometry, an offset walk
over the WKB) agrees with the batch form (`has_nan_z`, shapely) and with a plain shapely reading, on every simple type and byte
order, and is cheap on the rows that are hot, as a structure and not as a time (a 2D row returns at the type word; a simple Z row is
walked, never parsed by shapely).
"""

import random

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


def _forbid_shapely(monkeypatch):
    """Any shapely parse (or coordinate read) raises: a row that is walked by its offsets never reaches shapely."""

    def boom(*_a, **_k):
        raise AssertionError("the row form parsed the geometry with shapely")

    monkeypatch.setattr(shapely, "from_wkb", boom)
    monkeypatch.setattr(shapely, "get_coordinates", boom)


def test_the_row_form_returns_at_the_type_word_on_a_2d_row(monkeypatch):
    """The cost claim, structurally: a 2D row (the hot case) reads the type word and returns; no walk, no parse."""
    walked = []
    monkeypatch.setattr(
        _native_out, "_walk_nan_z", lambda *a, **k: walked.append(a) or (False, 0)
    )
    _forbid_shapely(monkeypatch)
    for g in (
        shapely.Point(1, 2),
        shapely.LineString([(0, 0), (1, 1)]),
        shapely.Polygon([(0, 0), (1, 0), (1, 1), (0, 0)]),
        shapely.MultiPoint([(0, 0), (1, 1)]),
    ):
        for order in (0, 1):
            w = shapely.to_wkb(g, flavor="iso", byte_order=order)
            assert _native_out.wkb_has_nan_z(w) is False
    assert not walked


def test_the_row_form_walks_a_simple_z_row_without_a_shapely_parse(monkeypatch):
    """A Z Point, LineString, Polygon or Multi* is walked by its counts: the Z ordinates are read, shapely is never called."""
    walked = []
    real = _native_out._walk_nan_z

    def spy(*a, **k):
        walked.append(a)
        return real(*a, **k)

    monkeypatch.setattr(_native_out, "_walk_nan_z", spy)
    _forbid_shapely(monkeypatch)
    ring = [(i, i % 7, 1.0) for i in range(49)] + [(0, 0, 1.0)]
    nan_ring = ring[:10] + [(5, 5, NAN)] + ring[11:]
    clean = [
        shapely.Point(1, 2, 3),
        shapely.LineString([(0, 0, 1), (1, 1, 2)]),
        shapely.Polygon(ring),
        shapely.MultiPoint([(0, 0, 1), (1, 1, 2)]),
    ]
    dirty = [
        shapely.Point(1, 2, NAN),
        shapely.LineString([(0, 0, 1), (1, 1, NAN)]),
        shapely.Polygon(nan_ring),
        shapely.MultiPoint([(0, 0, 1), (1, 1, NAN)]),
    ]
    for g in clean:
        assert _native_out.wkb_has_nan_z(shapely.to_wkb(g, flavor="iso")) is False
    for g in dirty:
        assert _native_out.wkb_has_nan_z(shapely.to_wkb(g, flavor="iso")) is True
    assert len(walked) >= len(clean) + len(dirty)  # a Multi* walks its members too
