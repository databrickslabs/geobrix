import numpy as np
import pytest
import shapely
from shapely.geometry import LineString, MultiPoint, MultiPolygon, Point, Polygon, box

from databricks.labs.gbx.pyvx import _subdivide as S


def _circle(n, r=1000.0, cx=0.0, cy=0.0):
    t = np.linspace(0, 2 * np.pi, n, endpoint=False)
    return Polygon(np.c_[cx + r * np.cos(t), cy + r * np.sin(t)])


def _check(geom, parts, max_v):
    assert parts, "no parts"
    for p in parts:
        assert not p.is_empty
        assert shapely.get_num_coordinates(p) <= max_v, shapely.get_num_coordinates(p)
    if geom.geom_type in ("Polygon", "MultiPolygon"):
        for i in range(len(parts)):
            for j in range(i + 1, len(parts)):
                assert parts[i].intersection(parts[j]).area == pytest.approx(
                    0.0, abs=1e-9
                )
        u = shapely.union_all(parts)
        assert u.symmetric_difference(geom).area == pytest.approx(
            0.0, abs=1e-6 * geom.area
        )
    else:
        u = shapely.union_all(parts)
        assert u.symmetric_difference(geom).length == pytest.approx(0.0, abs=1e-6)


@pytest.mark.parametrize("max_v", [5, 16, 256])
def test_polygon_invariants(max_v):
    g = _circle(2000)
    _check(g, S.subdivide(g, max_v), max_v)


def test_under_limit_is_one_part():
    g = _circle(100)
    assert len(S.subdivide(g, 256)) == 1


def test_polygon_with_holes():
    outer = _circle(800, 1000)
    holes = [
        _circle(60, 50, cx, cy).exterior.coords
        for cx, cy in [(-300, 0), (300, 0), (0, 400)]
    ]
    g = Polygon(outer.exterior.coords, holes)
    _check(g, S.subdivide(g, 32), 32)


def test_large_polygon_with_holes():  # Review Focus 1
    outer = _circle(100_000, 10_000)
    holes = [
        _circle(500, 80, x, y).exterior.coords
        for x in range(-6000, 6001, 3000)
        for y in range(-6000, 6001, 3000)
    ]
    g = Polygon(outer.exterior.coords, holes)
    parts = S.subdivide(g, 256)
    _check(g, parts, 256)


def test_multipolygon_whole_and_split():
    mp = MultiPolygon([_circle(40, 10, 0, 0), _circle(40, 10, 100, 0)])
    assert len(S.subdivide(mp, 256)) == 1  # within the limit: one part, as PostGIS
    big = MultiPolygon([_circle(600, 10, 0, 0), _circle(600, 10, 100, 0)])
    _check(big, S.subdivide(big, 64), 64)


def test_lines_and_multipoints():
    line = LineString(
        np.c_[np.linspace(0, 1000, 5000), np.sin(np.linspace(0, 50, 5000)) * 10]
    )
    _check(line, S.subdivide(line, 50), 50)
    mpt = MultiPoint(np.random.default_rng(1).uniform(0, 100, (1000, 2)))
    parts = S.subdivide(mpt, 20)
    assert all(shapely.get_num_coordinates(p) <= 20 for p in parts)
    assert sum(shapely.get_num_coordinates(p) for p in parts) == 1000


def test_point_stays_whole():
    assert [p.wkt for p in S.subdivide(Point(1, 2), 5)] == ["POINT (1 2)"]


def test_none_and_empty_give_no_parts():
    assert S.subdivide(None, 256) == []
    assert S.subdivide(Polygon(), 256) == []


def test_no_empty_or_zero_area_parts():  # Review Focus 2
    coords = (
        [(x, 0) for x in range(0, 101)]
        + [(100, y) for y in range(1, 101)]
        + [(x, 100) for x in range(99, -1, -1)]
        + [(0, y) for y in range(99, 0, -1)]
    )
    g = Polygon(
        coords
    )  # axis-aligned square with many collinear vertices; cuts land on vertices
    parts = S.subdivide(g, 8)
    assert all(p.area > 0 for p in parts)
    _check(g, parts, 8)


def test_invalid_input_still_splits():
    bowtie = Polygon([(0, 0), (10, 10), (10, 0), (0, 10), (0, 0)])
    parts = S.subdivide(shapely.segmentize(bowtie, 0.05), 16)
    assert parts and all(shapely.get_num_coordinates(p) <= 16 for p in parts)


def test_grid_size_snaps():
    g = _circle(3000, 1000.123456)
    parts = S.subdivide(g, 64, grid_size=0.01)
    for p in parts:
        xy = shapely.get_coordinates(p)
        assert np.allclose(np.round(xy / 0.01) * 0.01, xy, atol=1e-9)


def test_degenerate_extent_stops():
    g = LineString(
        [(0, 0)] * 2 + [(0, 0)] * 10
    )  # all vertices at one point: the box cannot be halved
    parts = S.subdivide(g, 5)
    assert len(parts) >= 1  # emitted as is; no infinite loop


def test_part_order_deterministic():  # Review Focus 5
    g = _circle(4000)
    a = [p.wkb for p in S.subdivide(g, 32)]
    b = [p.wkb for p in S.subdivide(g, 32)]
    assert a == b


def test_srid_kept_on_every_part():  # Review Focus 3 (kernel keeps SRID on shapely geoms)
    g = shapely.set_srid(_circle(1000), 27700)
    assert all(shapely.get_srid(p) == 27700 for p in S.subdivide(g, 32))


def test_batch_equals_single():
    gs = [_circle(500), None, Polygon(), _circle(2000, 50)]
    many = S.subdivide_many(gs, 64, None)
    assert [[p.wkb for p in ps] for ps in many] == [
        [p.wkb for p in S.subdivide(g, 64)] for g in gs
    ]


@pytest.mark.parametrize(
    "mv,gs,msg",
    [
        (4, None, "max_vertices"),
        (5.5, None, "max_vertices"),
        (256, -1.0, "grid_size"),
        (256, float("nan"), "grid_size"),
    ],
)
def test_check_args_refusals(mv, gs, msg):
    with pytest.raises(ValueError, match=msg) as e:
        S.check_args(mv, gs)
    assert "Fix:" in str(e.value)


def test_check_args_defaults():
    assert S.check_args(None, None) == (256, None)


def test_exact_intersection_fallback_fires(monkeypatch):
    """An invalid rectangle-clip result is recomputed with the exact intersection."""
    g = _circle(600, 100)
    real = shapely.clip_by_rect
    bowtie = Polygon([(0, 0), (10, 10), (10, 0), (0, 10), (0, 0)])
    calls = {"bad": 0}

    def fake_clip(
        geom, xmin, ymin, xmax, ymax
    ):  # clip_by_rect takes one box, so one geometry per call
        if calls["bad"] == 0:
            calls["bad"] = 1
            return bowtie  # one invalid result: the very first clip
        return real(geom, xmin, ymin, xmax, ymax)

    monkeypatch.setattr(S, "clip_by_rect", fake_clip)
    parts = S.subdivide(g, 64)
    assert calls["bad"] == 1
    assert all(p.is_valid for p in parts)
    _check(g, parts, 64)


def test_valid_but_wrong_clip_is_recomputed(monkeypatch):
    """GEOS can return a valid rectangle clip that is the wrong region (an edge on the box edge): the areas must add up."""
    g = _circle(600, 100)
    real = shapely.clip_by_rect
    state = {"n": 0}

    def fake_clip(geom, xmin, ymin, xmax, ymax):
        state["n"] += 1
        if state["n"] == 1:
            return box(xmin, ymin, xmin + 1, ymin + 1)  # valid, non-empty, wrong
        return real(geom, xmin, ymin, xmax, ymax)

    monkeypatch.setattr(S, "clip_by_rect", fake_clip)
    _check(g, S.subdivide(g, 64), 64)
