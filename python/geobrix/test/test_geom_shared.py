"""Unit tests for the shared, shapely-only gbx._geom module.

Covers parse_geom and geom_to_wkb across all four accepted geometry encodings
(WKB / EWKB / WKT / EWKT) plus the shapely-passthrough and None paths.
"""

import pytest

shapely = pytest.importorskip("shapely")
from shapely import get_srid, set_srid, to_wkb  # noqa: E402
from shapely.geometry import Point, box  # noqa: E402

from databricks.labs.gbx._geom import geom_to_wkb, parse_geom  # noqa: E402


# --- parse_geom -------------------------------------------------------------
@pytest.mark.parametrize(
    "text,zs",
    [
        ("LINESTRING Z (15 51 5, 16 52)", [5.0, None]),
        ("MULTIPOINT Z ((15 51 5), (16 52))", [5.0, None]),
        ("SRID=4326;LINESTRING ZM (15 51 5 99, 16 52)", [5.0, None]),
    ],
)
def test_parse_geom_mixed_dimension_text_keeps_the_z_it_has_and_marks_the_rest_nan(
    text, zs
):
    # never a fill of 0, never a dropped real Z
    g = parse_geom(text)
    got = shapely.get_coordinates(g, include_z=True)[:, 2]
    assert [None if z != z else z for z in got] == zs
    assert get_srid(g) == (4326 if text.startswith("SRID") else 0)


def test_parse_geom_plain_2d_text_stays_2d_and_garbage_still_raises():
    assert not parse_geom("LINESTRING (15 51, 16 52)").has_z
    with pytest.raises(Exception):
        parse_geom("LINESTRING Z (15 51 5, oops)")


@pytest.mark.parametrize(
    "text", ["POINT Z (1 2)", "LINESTRING Z (1 2, 3 4)", "POINT ZM (1 2 3)"]
)
def test_parse_geom_refuses_a_dim_tag_that_contradicts_its_ordinates(text):
    # malformed, not mixed: reading it as 3D with a NaN Z would invent a geometry
    with pytest.raises(Exception):
        parse_geom(text)


def test_parse_geom_wkb_point():
    g = parse_geom(to_wkb(Point(1, 2)))
    assert g.geom_type == "Point"
    assert (g.x, g.y) == (1.0, 2.0)


def test_parse_geom_wkt_point():
    g = parse_geom("POINT (3 4)")
    assert (g.x, g.y) == (3.0, 4.0)


def test_parse_geom_ewkt_srid():
    g = parse_geom("SRID=4326;POINT(1 2)")
    assert get_srid(g) == 4326
    assert (g.x, g.y) == (1.0, 2.0)


def test_parse_geom_ewkb_srid_roundtrip():
    ewkb = to_wkb(set_srid(Point(5, 6), 4326), include_srid=True)
    g = parse_geom(ewkb)
    assert get_srid(g) == 4326


def test_parse_geom_shapely_passthrough():
    pt = Point(7, 8)
    assert parse_geom(pt) is pt


def test_parse_geom_none_and_empty():
    assert parse_geom(None) is None
    assert parse_geom("") is None
    assert parse_geom("   ") is None


# --- geom_to_wkb ------------------------------------------------------------
def test_geom_to_wkb_none():
    assert geom_to_wkb(None) is None


def test_geom_to_wkb_four_encodings_equivalent():
    """WKB / EWKB / WKT / EWKT of the SAME geometry decode to equivalent WKB."""
    poly = box(10.5, 49.0, 11.5, 49.5)
    wkb = to_wkb(poly)
    ewkb = to_wkb(set_srid(poly, 4326), include_srid=True)
    wkt = poly.wkt
    ewkt = f"SRID=4326;{poly.wkt}"

    out = {
        "wkb": geom_to_wkb(wkb),
        "ewkb": geom_to_wkb(ewkb),
        "wkt": geom_to_wkb(wkt),
        "ewkt": geom_to_wkb(ewkt),
    }
    for k, v in out.items():
        assert isinstance(v, bytes), f"{k} did not produce bytes"
        # The decoded 2D geometry must be equal regardless of input encoding.
        assert shapely.from_wkb(v).equals(poly), f"{k} geometry differs"


def test_geom_to_wkb_bytes_passthrough_identity():
    # WKB bytes pass through unchanged (no regression / re-encode).
    wkb = to_wkb(Point(1, 2))
    assert geom_to_wkb(wkb) == wkb


def test_geom_to_wkb_shapely_input():
    pt = Point(3, 4)
    assert shapely.from_wkb(geom_to_wkb(pt)).equals(pt)


# --- native WKB -> EWKB: the SRID goes into the header, nothing is parsed -----------------------------------------
# A native GEOMETRY / GEOGRAPHY value holds WKB with no SRID (ISO type words for Z) and its SRID beside it.
# `ewkb_from_wkb` (one value) and `ewkb_array` (an Arrow array) must give the bytes shapely writes for the same geometry.
def _ewkb_sample():
    import shapely as s

    return {
        "point": s.Point(1, 2),
        "line": s.LineString([(0, 0), (1, 1), (2, 0)]),
        "polygon with a hole": s.Polygon(
            [(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)],
            [[(2, 2), (4, 2), (4, 4), (2, 2)]],
        ),
        "multipoint": s.MultiPoint([(1, 2), (3, 4)]),
        "multilinestring": s.MultiLineString([[(0, 0), (1, 1)], [(2, 2), (3, 3)]]),
        "multipolygon": s.MultiPolygon([s.box(0, 0, 1, 1), s.box(2, 2, 3, 3)]),
        "collection": s.GeometryCollection(
            [s.Point(1, 2), s.LineString([(0, 0), (1, 1)])]
        ),
        "empty point": s.from_wkt("POINT EMPTY"),
        "empty polygon": s.from_wkt("POLYGON EMPTY"),
        "empty collection": s.from_wkt("GEOMETRYCOLLECTION EMPTY"),
        "point z": s.Point(1, 2, 3),
        "line z": s.LineString([(0, 0, 1), (1, 1, 2)]),
        "polygon z": s.Polygon([(0, 0, 1), (1, 0, 2), (1, 1, 3), (0, 0, 1)]),
        "multipoint z": s.MultiPoint([(1, 2, 3), (4, 5, 6)]),
        "collection z": s.GeometryCollection([s.Point(1, 2, 3)]),
    }


def _expected_ewkb(g, srid):
    """What shapely writes for ``g`` with ``srid`` (little endian)."""
    return to_wkb(set_srid(g, srid), include_srid=True)


@pytest.mark.parametrize("flavor", ["extended", "iso"])
@pytest.mark.parametrize("srid", [4326, 3857, 27700])
@pytest.mark.parametrize("name", list(_ewkb_sample()))
def test_ewkb_from_wkb_is_byte_equal_to_shapely(name, srid, flavor):
    from databricks.labs.gbx._geom import ewkb_from_wkb

    g = _ewkb_sample()[name]
    wkb = to_wkb(g, flavor=flavor)  # the "iso" flavor is what a native Z value holds
    assert ewkb_from_wkb(wkb, srid) == _expected_ewkb(g, srid)


@pytest.mark.parametrize(
    "name",
    [n for n in _ewkb_sample() if n not in ("multipoint z", "collection z")],
)
def test_ewkb_from_wkb_splices_a_big_endian_header(name):
    from databricks.labs.gbx._geom import ewkb_from_wkb

    g = _ewkb_sample()[name]
    for flavor in ("extended", "iso"):
        wkb = to_wkb(g, flavor=flavor, byte_order=0)
        want = to_wkb(set_srid(g, 3857), include_srid=True, byte_order=0)
        assert ewkb_from_wkb(wkb, 3857) == want


def test_ewkb_from_wkb_without_an_srid_is_the_wkb_as_it_is():
    from databricks.labs.gbx._geom import ewkb_from_wkb

    wkb = to_wkb(Point(1, 2, 3), flavor="iso")
    assert ewkb_from_wkb(wkb, 0) == wkb
    assert ewkb_from_wkb(wkb, -1) == wkb
    assert ewkb_from_wkb(memoryview(wkb), 0) == wkb
    # the bytes read the same
    assert shapely.from_wkb(ewkb_from_wkb(wkb, 0)).equals_exact(Point(1, 2, 3), 0)


def test_ewkb_from_wkb_splices_without_parsing(monkeypatch):
    # a point, line, polygon and a plain collection take the splice: the parser is never called
    from databricks.labs.gbx import _geom

    def refuse(*a, **k):
        raise AssertionError("the geometry was parsed")

    monkeypatch.setattr(_geom, "from_wkb", refuse)
    for name in (
        "point",
        "polygon with a hole",
        "multipolygon",
        "collection",
        "point z",
        "polygon z",
    ):
        g = _ewkb_sample()[name]
        flavor = "iso"
        assert _geom.ewkb_from_wkb(to_wkb(g, flavor=flavor), 4326) == _expected_ewkb(
            g, 4326
        )


def test_ewkb_array_is_byte_equal_to_shapely_and_to_the_single_form():
    pa = pytest.importorskip("pyarrow")
    from databricks.labs.gbx._geom import ewkb_array, ewkb_from_wkb

    sample = _ewkb_sample()
    for byte_order in (1, 0):
        for flavor in ("extended", "iso"):
            geoms = list(sample.values())
            wkbs = [to_wkb(g, flavor=flavor, byte_order=byte_order) for g in geoms]
            wkbs += [None, to_wkb(Point(5, 6), byte_order=byte_order)]
            srids = ([4326, 3857, 0, 27700, 4326, None, 3857] * 4)[: len(wkbs)]
            got = ewkb_array(pa.array(wkbs, pa.binary()), pa.array(srids, pa.int32()))
            got = got.to_pylist()
            assert len(got) == len(wkbs)
            for w, s_, out in zip(wkbs, srids, got):
                assert out == (None if w is None else ewkb_from_wkb(w, s_ or 0))
            if byte_order == 1:  # against shapely itself, for every row with an SRID
                for g, s_, out in zip(geoms, srids, got):
                    if s_:
                        assert out == _expected_ewkb(g, s_)


def test_ewkb_array_of_a_slice_and_of_large_binary_and_of_nothing():
    pa = pytest.importorskip("pyarrow")
    from databricks.labs.gbx._geom import ewkb_array

    wkbs = [to_wkb(Point(i, i)) for i in range(6)] + [None]
    srids = pa.array([4326, 4326, 3857, 0, 4326, 4326, 4326], pa.int32())
    whole = ewkb_array(pa.array(wkbs, pa.binary()), srids).to_pylist()
    part = ewkb_array(
        pa.array(wkbs, pa.binary()).slice(2, 4), srids.slice(2, 4)
    ).to_pylist()
    assert part == whole[2:6]
    large = ewkb_array(pa.array(wkbs, pa.large_binary()), srids).to_pylist()
    assert large == whole
    assert (
        ewkb_array(pa.array([], pa.binary()), pa.array([], pa.int32())).to_pylist()
        == []
    )
    assert ewkb_array(
        pa.array([None, None], pa.binary()), pa.array([1, 2], pa.int32())
    ).to_pylist() == [None, None]


def test_native_struct_ewkb_reads_the_child_arrays():
    pa = pytest.importorskip("pyarrow")
    from databricks.labs.gbx._geom import native_struct_ewkb

    arr = pa.array(
        [
            {"srid": 4326, "wkb": to_wkb(Point(1, 2))},
            None,
            {"srid": 0, "wkb": to_wkb(Point(3, 4))},
        ],
        type=pa.struct([("srid", pa.int32()), ("wkb", pa.binary())]),
    )
    got = native_struct_ewkb(arr).to_pylist()
    assert got == [_expected_ewkb(Point(1, 2), 4326), None, to_wkb(Point(3, 4))]
