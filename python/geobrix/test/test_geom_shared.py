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


# --- EWKB -> native: the SRID leaves the header, the geometry is not parsed -------------------------------------
# `split_ewkb` (one value) and `split_ewkb_array` (an Arrow array) are the inverse of `ewkb_from_wkb` / `ewkb_array`: the
# output side of the native mode strips the header with them. A byte-exact round trip EWKB -> (srid, wkb) -> EWKB.
_NO_NESTED_Z = [n for n in _ewkb_sample() if n not in ("multipoint z", "collection z")]


@pytest.mark.parametrize("srid", [4326, 3857, 27700])
@pytest.mark.parametrize("name", list(_ewkb_sample()))
def test_split_ewkb_round_trips_byte_for_byte(name, srid):
    from databricks.labs.gbx._geom import ewkb_from_wkb, split_ewkb

    g = _ewkb_sample()[name]
    ewkb = _expected_ewkb(g, srid)
    got_srid, wkb = split_ewkb(ewkb)
    assert got_srid == srid
    assert ewkb_from_wkb(wkb, got_srid) == ewkb
    # the geometry is the same one, with no SRID in the header (and ISO type words for Z)
    back = shapely.from_wkb(wkb)
    assert (
        shapely.get_srid(back) == 0 and shapely.equals_exact(back, g, 0) or g.is_empty
    )


@pytest.mark.parametrize("name", _NO_NESTED_Z)
def test_split_ewkb_reads_a_big_endian_header(name):
    from databricks.labs.gbx._geom import ewkb_from_wkb, split_ewkb

    g = _ewkb_sample()[name]
    ewkb = to_wkb(set_srid(g, 3857), include_srid=True, byte_order=0)
    srid, wkb = split_ewkb(ewkb)
    assert srid == 3857 and wkb[0] == 0  # the byte order is kept
    assert ewkb_from_wkb(wkb, srid) == ewkb


def test_split_ewkb_without_an_srid_gives_zero_and_the_iso_word_for_z():
    from databricks.labs.gbx._geom import split_ewkb

    plain = to_wkb(Point(1, 2))
    assert split_ewkb(plain) == (0, plain)
    extended_z = to_wkb(Point(1, 2, 3), flavor="extended")  # 0x80000001
    assert split_ewkb(extended_z) == (0, to_wkb(Point(1, 2, 3), flavor="iso"))  # 1001


def test_split_ewkb_array_equals_the_single_form_row_by_row():
    pa = pytest.importorskip("pyarrow")
    from databricks.labs.gbx._geom import split_ewkb, split_ewkb_array

    rows = []
    for byte_order in (1, 0):
        for g in _ewkb_sample().values():
            for srid in (4326, 0, 27700):
                rows.append(
                    to_wkb(set_srid(g, srid), include_srid=True, byte_order=byte_order)
                )
    rows.insert(5, None)
    rows.append(None)
    srid, wkb, flagged = split_ewkb_array(pa.array(rows, pa.binary()))
    assert len(srid) == len(wkb) == len(flagged) == len(rows)
    for i, row in enumerate(rows):
        if row is None:
            assert wkb[i].as_py() is None and srid[i] == 0 and not flagged[i]
            continue
        want_srid, want_wkb = split_ewkb(row)
        assert (int(srid[i]), wkb[i].as_py()) == (want_srid, want_wkb), i
        assert bool(flagged[i]) == (want_srid != 0)


def test_split_ewkb_array_of_a_slice_large_binary_nothing_and_all_null():
    pa = pytest.importorskip("pyarrow")
    from databricks.labs.gbx._geom import split_ewkb_array

    rows = [_expected_ewkb(Point(i, i), 4326) for i in range(6)]
    whole = split_ewkb_array(pa.array(rows, pa.binary()))[1].to_pylist()
    part = split_ewkb_array(pa.array(rows, pa.binary()).slice(2, 3))[1].to_pylist()
    assert part == whole[2:5]
    assert split_ewkb_array(pa.array(rows, pa.large_binary()))[1].to_pylist() == whole
    srid, wkb, fl = split_ewkb_array(pa.array([], pa.binary()))
    assert len(srid) == len(wkb) == len(fl) == 0
    srid, wkb, fl = split_ewkb_array(pa.array([None, None], pa.binary()))
    assert wkb.to_pylist() == [None, None] and not srid.any() and not fl.any()


def test_split_ewkb_array_splits_without_parsing(monkeypatch):
    pa = pytest.importorskip("pyarrow")
    from databricks.labs.gbx import _geom

    def refuse(*a, **k):
        raise AssertionError("the geometry was parsed")

    monkeypatch.setattr(_geom, "from_wkb", refuse)
    names = [
        "point",
        "line",
        "polygon with a hole",
        "multipolygon",
        "collection",
        "empty polygon",
        "point z",
        "polygon z",
    ]
    rows = [_expected_ewkb(_ewkb_sample()[n], 4326) for n in names]
    srid, wkb, _ = _geom.split_ewkb_array(pa.array(rows, pa.binary()))
    assert set(srid.tolist()) == {4326} and len(wkb) == len(names)
    # (a multi-geometry with Z has members with their own type words: it is the parsing route, and the only one)
    assert _geom.split_ewkb(rows[0])[0] == 4326


# --- the one writer of a kernel's geometry result ---------------------------------------------------------------------
def test_write_ewkb_is_what_every_kernel_wrote_before_it_was_one_writer():
    from databricks.labs.gbx._geom import write_ewkb

    for g in _ewkb_sample().values():
        # the four `_finish` copies: the SRID stamped when given, EWKB
        assert write_ewkb(g, 4326) == to_wkb(set_srid(g, 4326), include_srid=True)
        assert write_ewkb(g) == to_wkb(g, include_srid=True) == to_wkb(g)
        assert write_ewkb(g, 0) == to_wkb(g)
        # the grid cells: plain WKB, never an SRID, even for a geometry that carries one
        assert write_ewkb(set_srid(g, 27700), include_srid=False) == to_wkb(g)
        # the CRS functions: the dimension spelled out
        dim = 3 if g.has_z else 2
        assert write_ewkb(set_srid(g, 3857), output_dimension=dim) == to_wkb(
            set_srid(g, 3857), include_srid=True, output_dimension=dim
        )


# --- M and ZM geometries: the type word is an ISO code in the native WKB, as Z is ------------------------------------
def _m_sample():
    return {
        "point m": shapely.from_wkt("POINT M (1 2 3)"),
        "line m": shapely.from_wkt("LINESTRING M (0 0 1, 1 1 2)"),
        "polygon m": shapely.from_wkt("POLYGON M ((0 0 1,1 0 1,1 1 1,0 0 1))"),
        "point zm": shapely.from_wkt("POINT ZM (1 2 3 4)"),
        "line zm": shapely.from_wkt("LINESTRING ZM (0 0 1 2, 1 1 2 3)"),
        "polygon zm": shapely.from_wkt(
            "POLYGON ZM ((0 0 1 2,1 0 1 2,1 1 1 2,0 0 1 2))"
        ),
        "multipoint m": shapely.from_wkt(
            "MULTIPOINT M ((1 2 3), (4 5 6))"
        ),  # members have their own type words
        "multiline zm": shapely.from_wkt("MULTILINESTRING ZM ((0 0 1 2, 1 1 2 3))"),
    }


def _ewkb_m(g, srid, byte_order=1):
    return to_wkb(
        set_srid(g, srid),
        include_srid=bool(srid),
        output_dimension=4,
        byte_order=byte_order,
    )


@pytest.mark.parametrize("srid", [4326, 27700, 0])
@pytest.mark.parametrize("name", list(_m_sample()))
def test_split_ewkb_gives_an_m_or_zm_geometry_its_iso_type_code(name, srid):
    from databricks.labs.gbx._geom import ewkb_from_wkb, split_ewkb

    g = _m_sample()[name]
    ewkb = _ewkb_m(g, srid)
    got_srid, wkb = split_ewkb(ewkb)
    assert got_srid == srid
    assert wkb == to_wkb(g, flavor="iso", output_dimension=4)  # 2001 / 3001 ...
    back = shapely.from_wkb(wkb)
    assert shapely.has_m(back) and shapely.has_z(back) == shapely.has_z(g)
    assert shapely.equals_exact(back, g, 0)
    if srid:  # and back again, byte for byte
        assert ewkb_from_wkb(wkb, srid) == ewkb


@pytest.mark.parametrize("name", ["point m", "line zm", "polygon zm"])
def test_split_ewkb_reads_a_big_endian_m_header(name):
    from databricks.labs.gbx._geom import split_ewkb

    g = _m_sample()[name]
    srid, wkb = split_ewkb(_ewkb_m(g, 3857, byte_order=0))
    assert srid == 3857 and wkb[0] == 0
    assert shapely.equals_exact(shapely.from_wkb(wkb), g, 0)


def test_split_ewkb_array_gives_m_rows_the_same_bytes_as_the_single_form():
    pa = pytest.importorskip("pyarrow")
    from databricks.labs.gbx._geom import split_ewkb, split_ewkb_array

    rows = [
        _ewkb_m(g, s, bo)
        for g in _m_sample().values()
        for s in (4326, 0)
        for bo in (1, 0)
    ]
    rows += [to_wkb(Point(1, 2, 3)), None, to_wkb(Point(5, 6), flavor="iso")]
    srid, wkb, flagged = split_ewkb_array(pa.array(rows, pa.binary()))
    for i, row in enumerate(rows):
        if row is None:
            assert wkb[i].as_py() is None
            continue
        assert (int(srid[i]), wkb[i].as_py()) == split_ewkb(row), i


def test_split_ewkb_array_cuts_the_srid_in_a_compute_kernel_and_keeps_its_memory_small():
    """The strip is one ``pyarrow.compute`` call over the array, and the extra memory is a fraction of the batch (the
    first version built an int64 index array per data byte: 18x the batch)."""
    import tracemalloc

    import numpy as np

    pa = pytest.importorskip("pyarrow")
    pc = pytest.importorskip("pyarrow.compute")
    from databricks.labs.gbx import _geom

    t = np.linspace(0, 2 * np.pi, 20, endpoint=False)
    polys = [
        set_srid(shapely.Polygon(np.column_stack([i + np.cos(t), np.sin(t)])), 4326)
        for i in range(5000)
    ]
    arr = pa.array(to_wkb(polys, include_srid=True), pa.binary())
    batch = arr.buffers()[2].size
    calls = []
    real = pc.binary_replace_slice
    pc.binary_replace_slice = lambda *a, **k: (calls.append(a[1:3]), real(*a, **k))[1]
    try:
        tracemalloc.start()
        srid, wkb, flagged = _geom.split_ewkb_array(arr)
        peak = tracemalloc.get_traced_memory()[1]
        tracemalloc.stop()
    finally:
        pc.binary_replace_slice = real
    assert calls == [(5, 9)] and flagged.all() and set(srid.tolist()) == {4326}
    assert peak < batch  # numpy arrays of O(rows), not of O(bytes)
    assert shapely.equals_exact(shapely.from_wkb(wkb[17].as_py()), polys[17], 0)


def test_geom_to_ewkb_keeps_the_srid_of_text_and_agrees_with_geom_to_wkb_elsewhere():
    from databricks.labs.gbx._geom import geom_to_ewkb, geom_to_wkb

    ewkt = "SRID=3857;POINT (1 2)"
    assert shapely.get_srid(shapely.from_wkb(geom_to_ewkb(ewkt))) == 3857
    assert (
        shapely.get_srid(shapely.from_wkb(geom_to_wkb(ewkt))) == 0
    )  # the older form drops it
    plain = "POINT (1 2)"
    assert geom_to_ewkb(plain) == geom_to_wkb(plain) == to_wkb(Point(1, 2))
    raw = to_wkb(Point(3, 4))
    assert geom_to_ewkb(raw) == raw and geom_to_ewkb(None) is None
    with pytest.raises(ValueError):
        geom_to_ewkb(
            7
        )  # a member that is no geometry at all raises, as geom_to_wkb does


def test_the_array_twins_of_the_coverage_aggregates_keep_the_srid_of_ewkt_members():
    from databricks.labs.gbx.pyvx import _coverage as cov
    from databricks.labs.gbx.pyvx import functions as vx

    a, b = shapely.box(0, 0, 2, 2), shapely.box(1, 1, 3, 3)
    text = [f"SRID=3857;{g.wkt}" for g in (a, b)]
    got = vx._array_coverage(
        text, None, "coverage_invalid_edges_agg", "gbx_st_coverageinvalidedges_array"
    )
    want = cov.coverage_invalid_edges_agg(text, 0.0)
    assert got is not None and want is not None
    assert (
        shapely.get_srid(shapely.from_wkb(got))
        == 3857
        == shapely.get_srid(shapely.from_wkb(want))
    )
