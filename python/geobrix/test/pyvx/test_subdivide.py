import time

import numpy as np
import pytest
import shapely
from shapely.geometry import (
    LineString,
    MultiLineString,
    MultiPoint,
    MultiPolygon,
    Point,
    Polygon,
    box,
)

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


def _vertices(parts):
    return int(shapely.get_num_coordinates(np.asarray(parts, dtype=object)).sum())


def _over(parts, mv):
    return int(
        (shapely.get_num_coordinates(np.asarray(parts, dtype=object)) > mv).sum()
    )


def _bound(geom, mv):
    """What the per-part rules let one geometry's parts hold: its growth allowance, under the row's ceiling."""
    n = shapely.get_num_coordinates(geom)
    return min(S.part_allowance(n, mv), S.row_ceiling(n))


def _spiky(n, seed=1):
    """A star-shaped ring with a random radius per vertex: every cut crosses many edges."""
    rng = np.random.default_rng(seed)
    t = np.linspace(0, 2 * np.pi, n, endpoint=False)
    r = rng.uniform(10, 1000, n)
    return Polygon(np.c_[r * np.cos(t), r * np.sin(t)])


def _hub_star(k):
    th = np.linspace(0, 2 * np.pi, k, endpoint=False)
    r = np.where(np.arange(k) % 2 == 0, 1000, 10)
    return Polygon(np.c_[r * np.cos(th), r * np.sin(th)])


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


def test_large_polygon_with_holes():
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


def test_no_empty_or_zero_area_parts():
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


def test_part_order_deterministic():
    g = _circle(4000)
    a = [p.wkb for p in S.subdivide(g, 32)]
    b = [p.wkb for p in S.subdivide(g, 32)]
    assert a == b


def test_srid_kept_on_every_part():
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


def _staircase(steps):
    return LineString([p for k in range(steps) for p in [(k, k), (k + 1, k)]])


def _square_wave(teeth):
    pts = [
        p
        for i in range(teeth)
        for p in [(2 * i, 0), (2 * i, 10), (2 * i + 1, 10), (2 * i + 1, 0)]
    ]
    return LineString(pts + [(2 * teeth, 0)])


def _zigzag_y(
    n,
):  # every segment crosses y = 0; the vertices sit on the box's top and bottom edges
    return LineString([(i, 1000 * (-1) ** i) for i in range(n)])


def _zigzag_x(n):
    return LineString([(1000 * (-1) ** i, i) for i in range(n)])


def _sawtooth(n):  # a polygon whose top edge zigzags between y = 0 and y = 1000
    top = [(i, 1000 if i % 2 else 0) for i in range(n - 2, -1, -1)]
    return Polygon([(0, -10), (n - 2, -10)] + top)


def _parts_array(parts):
    arr = np.empty(len(parts), dtype=object)
    arr[:] = parts
    return arr


def _line_overlap(parts):
    arr = _parts_array(parts)
    left, right = shapely.STRtree(arr).query(arr, predicate="intersects")
    return sum(
        shapely.intersection(arr[i], arr[j]).length
        for i, j in zip(left, right)
        if i < j
    )


@pytest.mark.parametrize(
    "line,mv",
    [
        (_staircase(300), 20),
        (_square_wave(2), 5),
        (_square_wave(500), 50),
        (_square_wave(500), 5),
    ],
    ids=["staircase", "wave-5-vertices", "wave-500-teeth", "wave-500-teeth-limit-5"],
)
def test_line_on_the_cut_belongs_to_one_part(line, mv):
    parts = S.subdivide(line, mv)
    assert len(parts) > 1
    assert all(shapely.get_num_coordinates(p) <= mv for p in parts)
    assert sum(p.length for p in parts) == pytest.approx(line.length, rel=1e-9)
    assert _line_overlap(parts) == pytest.approx(0.0, abs=1e-9)
    assert shapely.union_all(parts).symmetric_difference(line).length == pytest.approx(
        0.0, abs=1e-9
    )


@pytest.mark.parametrize(
    "geom,mv",
    [
        (_zigzag_y(500), 50),
        (_zigzag_y(2000), 50),
        (_zigzag_y(5000), 50),
        (_zigzag_x(20_000), 50),
        (_sawtooth(4000), 64),
    ],
    ids=["zigzag-500", "zigzag-2000", "zigzag-5000", "x-zigzag-20000", "sawtooth-4000"],
)
def test_cuts_that_separate_nothing_stay_bounded(geom, mv):
    n = shapely.get_num_coordinates(geom)
    t0 = time.perf_counter()
    parts = S.subdivide(geom, mv)
    assert time.perf_counter() - t0 < 5.0
    assert len(parts) <= 4 * -(-n // mv) + 8
    # a part the guard gave up on is emitted over the limit; there are few of them
    assert sum(shapely.get_num_coordinates(p) > mv for p in parts) <= 2
    if geom.geom_type == "Polygon":
        assert shapely.union_all(parts).symmetric_difference(
            geom
        ).area == pytest.approx(0.0, abs=1e-6 * geom.area)
    else:
        assert sum(p.length for p in parts) == pytest.approx(geom.length, rel=1e-9)


def test_bound_formulas():
    # a part's growth follows the limit: a small limit amplifies more (2 + 64 / max_vertices times what it stands for)
    assert S.growth_factor(256) == pytest.approx(2.25)
    assert S.growth_factor(16) == pytest.approx(6.0)
    assert S.growth_factor(5) == pytest.approx(14.8)
    # a member may grow to 1.5 times that, plus 4,096
    assert S.part_allowance(1000, 256) == pytest.approx(1.5 * 2.25 * 1000 + 4096)
    assert S.part_allowance(1000, 16) == pytest.approx(1.5 * 6.0 * 1000 + 4096)

    # a final cut (every child within the limit) of at most four times the limit is always allowed
    def exceeds(total, worst, mv):
        return S._exceeds(np.array([total]), np.array([worst]), np.array([50.0]), mv)[0]

    assert not exceeds(200, 60, 64)
    assert exceeds(200, 100, 64)  # a child still over the limit: not a final cut
    assert exceeds(300, 60, 64)  # more than four limits in all
    # one absolute ceiling per row, but a huge input may still grow by half
    assert S.row_ceiling(500_000) == S.ROW_VERTEX_CEILING
    assert S.row_ceiling(10_000_000) == 15_000_000


def test_part_allowance_keeps_a_part_bounded(monkeypatch):
    """Parts that keep all their vertices (a line zigzagging across its box) stop at their own allowance."""
    monkeypatch.setattr(S, "GROWTH_FLOOR", 0)
    monkeypatch.setattr(S, "GROWTH_BASE", 4.0)
    monkeypatch.setattr(S, "GROWTH_LIMIT_TERM", 0.0)
    monkeypatch.setattr(S, "PART_GROWTH_SLACK", 1.0)
    monkeypatch.setattr(
        S, "RETRY_WORK_FACTOR", 1e9
    )  # the retries are not what stops this row
    g = LineString([((i % 2) * 1000, (i // 2 % 2) * 1000) for i in range(4000)])
    parts = S.subdivide(g, 50)
    assert 1 < len(parts) <= 8
    assert (
        _vertices(parts) <= 4 * 4000
    )  # checked before a level is accepted: no overshoot
    assert sum(p.length for p in parts) == pytest.approx(g.length, rel=1e-9)


def test_row_ceiling_is_never_passed(monkeypatch):
    """The per-row ceiling stops a large row before its parts hold more than the ceiling in all."""
    monkeypatch.setattr(S, "ROW_VERTEX_CEILING", 30_000)
    g = _spiky(10_000)
    parts = S.subdivide(g, 64)
    assert _vertices(parts) <= 30_000
    assert len(parts) > 1


def test_the_ceiling_never_holds_a_part_within_its_share(monkeypatch):
    """At the ceiling only parts that outgrow their share are held: the circles beside spiky members still meet the limit."""
    whole, circles, hard = _circles_and_hard_members(5)
    n = shapely.get_num_coordinates(whole)
    monkeypatch.setattr(S, "ROW_VERTEX_CEILING", 100_000)  # under 3x the input
    parts = S.subdivide(whole, 64)
    assert _vertices(parts) <= 100_000 < 3 * n
    assert _over(_ordinary(parts, _region(hard)), 64) == 0
    assert sum(p.area for p in parts) == pytest.approx(whole.area, rel=1e-9)


def test_convergence_stop_emits_parts_that_cuts_do_not_shrink(monkeypatch):
    """A level that more than doubles the pending vertices without fewer parts over the limit ends the row."""
    monkeypatch.setattr(S, "CONVERGENCE_GROWTH", 1.2)
    monkeypatch.setattr(
        S, "GROWTH_BASE", 1000.0
    )  # the part allowance does not bind here
    g = _spiky(3000)
    stopped = S.subdivide(g, 64)
    monkeypatch.setattr(S, "CONVERGENCE_GROWTH", 100.0)
    free = S.subdivide(g, 64)
    assert len(stopped) < len(free)
    assert sum(p.area for p in stopped) == pytest.approx(g.area, rel=1e-9)


def test_retries_are_capped_per_part(monkeypatch):
    """A part may spend only its own allowance on retried clips; the parts left are emitted as they are."""
    monkeypatch.setattr(S, "RETRY_WORK_FACTOR", 0)
    monkeypatch.setattr(S, "RETRY_MIN_LIMITS", 0)
    g = _hub_star(600)
    parts = S.subdivide(g, 64)
    assert sum(p.area for p in parts) == pytest.approx(g.area, rel=1e-9)
    assert max(shapely.get_num_coordinates(p) for p in parts) > 64  # no retry could run


def test_part_stalled_on_every_attempt_is_emitted_as_is(monkeypatch):
    """When no axis and no pivot shrinks a part, it comes out whole (over the limit) instead of looping."""
    attempts = []

    def stalled(parts, dim, sb, split_x, mv, gs, how="upper", allow=None):
        attempts.append((bool(split_x[0]), how))
        return (
            np.empty(0, dtype=object),
            np.empty(0, dtype=np.int64),
            np.empty(0, dtype=np.int64),
            np.ones(len(parts), dtype=bool),
        )

    monkeypatch.setattr(S, "_trial", stalled)
    g = _circle(500)
    parts = S.subdivide(g, 32)
    assert [p.wkb for p in parts] == [g.wkb]
    assert len(attempts) == 1 + len(S._RETRIES)  # the first try, then every retry once


def test_z_is_kept_on_every_part():
    """GEOS keeps Z through the rectangle clip, the exact intersection and the grid snap (new vertices interpolate)."""
    t = np.linspace(0, 2 * np.pi, 400, endpoint=False)
    pz = Polygon(np.c_[100 * np.cos(t), 100 * np.sin(t), np.arange(400.0)])
    for parts in (S.subdivide(pz, 32), S.subdivide(pz, 32, grid_size=0.01)):
        assert len(parts) > 1 and all(p.has_z for p in parts)
    z = np.concatenate(
        [shapely.get_coordinates(p, include_z=True)[:, 2] for p in S.subdivide(pz, 32)]
    )
    assert np.isin(np.arange(400.0), z).all()  # every input vertex's Z survives
    zline = LineString(
        [
            (x, y, i)
            for i in range(6)
            for x, y in [(2 * i, 0), (2 * i, 10), (2 * i + 1, 10), (2 * i + 1, 0)]
        ]
    )
    assert all(
        p.has_z for p in S.subdivide(zline, 8)
    )  # the on-the-cut (exact intersection) path as well


def test_grid_size_union_with_cuts_through_edges():
    """Oblique edges are cut at new vertices; the union of the snapped parts is the snapped input."""
    diamond = shapely.segmentize(
        Polygon([(0, 500), (500, 0), (1000, 500), (500, 1000)]), 3.3
    )
    gs = 0.5
    parts = S.subdivide(diamond, 16, grid_size=gs)
    assert len(parts) > 10
    snapped = shapely.set_precision(diamond, gs, mode="valid_output")
    u = shapely.union_all(parts)
    assert u.symmetric_difference(snapped).area <= gs * diamond.length
    for p in parts:
        xy = shapely.get_coordinates(p)
        assert np.allclose(np.round(xy / gs) * gs, xy, atol=1e-9)


def _koch(iterations):
    pts = np.array([(0, 0), (1, 0), (0.5, 3**0.5 / 2)])
    rot = np.array([[0.5, 3**0.5 / 2], [-(3**0.5) / 2, 0.5]])  # -60 degrees
    for _ in range(iterations):
        out = []
        for i in range(len(pts)):
            a, b = pts[i], pts[(i + 1) % len(pts)]
            d = b - a
            out += [a, a + d / 3, a + d / 3 + rot @ (d / 3), a + 2 * d / 3]
        pts = np.array(out)
    return Polygon(pts * 1e5)


@pytest.mark.parametrize(
    "line",
    [
        LineString([(i, 0) for i in range(100)]),
        LineString([(5, i) for i in range(100)]),
        MultiLineString(
            [[(i, 3) for i in range(0, 50)], [(i, 3) for i in range(60, 110)]]
        ),
    ],
    ids=["horizontal", "vertical", "horizontal-multi"],
)
def test_straight_axis_aligned_lines_split(line):
    """A line with no extent on the other axis has no box to clip with; it is split exactly."""
    parts = S.subdivide(line, 10)
    assert all(shapely.get_num_coordinates(p) <= 10 for p in parts)
    assert sum(p.length for p in parts) == pytest.approx(line.length, rel=1e-12)
    assert _line_overlap(parts) == pytest.approx(0.0, abs=1e-9)


def test_retraced_lattice_line_is_split_exactly_and_fast():
    """A line that retraces itself 5,000 times keeps every segment (no overlay merges them) in linear time."""
    g = LineString([((i % 2) * 1000, (i // 2 % 2) * 1000) for i in range(20_000)])
    t0 = time.perf_counter()
    parts = S.subdivide(g, 50)
    assert time.perf_counter() - t0 < 10.0
    assert sum(p.length for p in parts) == pytest.approx(g.length, rel=1e-9)
    assert _vertices(parts) <= _bound(g, 50)


def test_split_line_rules():
    # one segment lying on the cut goes to the high half; one touching the cut stays on its side
    line = LineString([(0, 0), (5, 0), (5, 10), (10, 10), (10, 0)])
    low, high = S._split_line(line, 0, 5.0)
    assert low.wkt == "LINESTRING (0 0, 5 0)"
    assert (
        high.wkt == "LINESTRING (5 0, 5 10, 10 10, 10 0)"
        or high.wkt == "LINESTRING (5 10, 10 10, 10 0)"
    )
    assert low.length + high.length == pytest.approx(line.length)
    # a crossing segment splits on the cut, Z interpolated; a line crossing back and forth gives runs
    zig = LineString([(0, 0, 0), (10, 0, 10), (0, 1, 20), (10, 1, 30)])
    low, high = S._split_line(zig, 0, 5.0)
    assert low.geom_type == "MultiLineString" and len(low.geoms) == 2
    assert shapely.get_coordinates(high, include_z=True)[0].tolist() == [5.0, 0.0, 5.0]
    assert low.has_z and high.has_z
    # a retraced segment stays twice
    twice = LineString([(0, 0), (4, 0), (0, 0)])
    low, high = S._split_line(twice, 0, 10.0)
    assert low.length == pytest.approx(8.0) and high is None


def test_clip_error_falls_back_to_the_exact_intersection(monkeypatch):
    """GEOS can raise from clip_by_rect on a valid part; that part is recomputed, the row never fails."""
    g = _circle(600, 100)
    real = shapely.clip_by_rect
    state = {"n": 0}

    def flaky(geom, xmin, ymin, xmax, ymax):
        state["n"] += 1
        if state["n"] in (1, 2, 5):
            raise shapely.errors.GEOSException(
                "IllegalArgumentException: Invalid number of points in LinearRing found 3"
            )
        return real(geom, xmin, ymin, xmax, ymax)

    monkeypatch.setattr(S, "clip_by_rect", flaky)
    _check(g, S.subdivide(g, 64), 64)


def test_part_is_emitted_as_is_when_the_exact_intersection_fails_too(monkeypatch):
    def broken(*_a, **_k):
        raise shapely.errors.GEOSException("IllegalArgumentException: boom")

    monkeypatch.setattr(S, "clip_by_rect", broken)
    monkeypatch.setattr(
        S, "_exact", lambda parents, *b: np.full(len(parents), None, dtype=object)
    )
    g = _circle(600, 100)
    assert [p.wkb for p in S.subdivide(g, 64)] == [g.wkb]


def test_koch_snowflake_splits():
    """49,153 vertices: clip_by_rect raises on some parts of this valid polygon; the exact path covers them."""
    g = _koch(7)
    assert g.is_valid
    parts = S.subdivide(g, 256)
    assert all(shapely.get_num_coordinates(p) <= 256 for p in parts)
    assert sum(p.area for p in parts) == pytest.approx(g.area, rel=1e-9)


@pytest.mark.parametrize("k", [600, 2000])
def test_hub_and_spoke_star_is_bounded(k):
    """Spokes meeting at one point: every cut duplicates the spokes it crosses, so the row stops at its budget."""
    star = _hub_star(k)
    t0 = time.perf_counter()
    parts = S.subdivide(star, 64)
    assert time.perf_counter() - t0 < 20.0
    assert len(parts) > 1
    assert _vertices(parts) <= _bound(star, 64)
    assert sum(p.area for p in parts) == pytest.approx(star.area, rel=1e-9)


def _run_bounded(geom, mv, seconds, ratio):
    t0 = time.perf_counter()
    parts = S.subdivide(geom, mv)
    assert time.perf_counter() - t0 < seconds
    n = shapely.get_num_coordinates(geom)
    assert _vertices(parts) <= _bound(geom, mv)
    assert _vertices(parts) < ratio * n
    return parts


def test_spiky_polygon_is_bounded():
    """Every cut crosses many spikes, so the parts grow; the row stops at its vertex budget instead."""
    g = _spiky(20_000)
    parts = _run_bounded(g, 256, 10.0, 10)
    assert sum(p.area for p in parts) == pytest.approx(g.area, rel=1e-9)


@pytest.mark.perf
def test_spiky_polygon_100k_is_bounded():
    g = _spiky(100_000)
    parts = _run_bounded(g, 256, 150.0, 10)
    assert sum(p.area for p in parts) == pytest.approx(g.area, rel=1e-9)


@pytest.mark.perf
def test_hub_star_40k_is_bounded():
    g = _hub_star(40_000)
    parts = _run_bounded(g, 64, 90.0, 10)
    assert sum(p.area for p in parts) == pytest.approx(g.area, rel=1e-9)


@pytest.mark.perf
def test_retraced_lattice_line_50k_is_bounded():
    g = LineString([((i % 2) * 1000, (i // 2 % 2) * 1000) for i in range(50_000)])
    parts = _run_bounded(g, 16, 60.0, 10)
    assert sum(p.length for p in parts) == pytest.approx(g.length, rel=1e-9)


def _grid_with_a_spiky_member(side, circle_vertices, spiky_vertices):
    """A MultiPolygon of ``side`` x ``side`` circles with one radially spiky member in place of the middle circle."""
    middle = (side // 2) * side + side // 2
    circles = [
        _circle(circle_vertices, 40.0, (i % side) * 1000.0, (i // side) * 1000.0)
        for i in range(side * side)
        if i != middle
    ]
    spiky = shapely.affinity.scale(_spiky(spiky_vertices), 0.45, 0.45, origin=(0, 0))
    spiky = shapely.affinity.translate(
        spiky, (side // 2) * 1000.0, (side // 2) * 1000.0
    )
    return MultiPolygon(circles + [spiky]), MultiPolygon(circles), spiky


def _ordinary(parts, region):
    return [p for p in parts if not region.intersects(p)]


def _circles_and_hard_members(
    n_hard, n_circles=20, circle_vertices=500, hard_vertices=5000
):
    """A MultiPolygon of circles and radially spiky members on a 7-wide grid, every other cell spiky until there are enough."""
    circles, hard = [], []
    for i in range(n_hard + n_circles):
        x, y = (i % 7) * 1000.0, (i // 7) * 1000.0
        if (i % 2 == 0 and len(hard) < n_hard) or len(circles) >= n_circles:
            s = shapely.affinity.scale(
                _spiky(hard_vertices, seed=100 + i), 0.45, 0.45, origin=(0, 0)
            )
            hard.append(shapely.affinity.translate(s, x, y))
        else:
            circles.append(_circle(circle_vertices, 40.0, x, y))
    return MultiPolygon(circles + hard), MultiPolygon(circles), hard


def _region(hard):
    return shapely.union_all([shapely.box(*h.bounds).buffer(1.0) for h in hard])


def _assert_circles_cut(n_hard, mv):
    """Hard members never take what the circles need: the circles' parts meet the limit, as many as alone."""
    whole, circles, hard = _circles_and_hard_members(n_hard)
    parts = S.subdivide(whole, mv)
    ordinary = _ordinary(parts, _region(hard))
    assert ordinary and _over(ordinary, mv) == 0
    arr = _parts_array(parts)
    circle_area = shapely.area(shapely.intersection(arr, circles))
    over = shapely.get_num_coordinates(arr) > mv
    # a held part of a spiky member may hold a sliver of a circle; nothing more
    assert circle_area[over].sum() <= 1e-3 * circles.area
    alone = S.subdivide(circles, mv)
    assert (circle_area > 0).sum() >= 0.95 * len(alone)
    assert _vertices(parts) <= _bound(whole, mv)
    assert sum(p.area for p in parts) == pytest.approx(whole.area, rel=1e-9)


@pytest.mark.parametrize("mv", [64, 256])
@pytest.mark.parametrize("n_hard", [2, 5])
def test_hard_members_do_not_starve_the_circles(n_hard, mv):
    _assert_circles_cut(n_hard, mv)


@pytest.mark.perf
@pytest.mark.parametrize("mv", [64, 256])
@pytest.mark.parametrize("n_hard", [10, 20])
def test_many_hard_members_do_not_starve_the_circles(n_hard, mv):
    _assert_circles_cut(n_hard, mv)


@pytest.mark.parametrize("mv,parts", [(5, 7998), (16, 1024), (64, 256), (256, 32)])
def test_a_long_sawtooth_is_cut_to_the_limit(mv, parts):
    """8,002 vertices whose parts stall once each: every part pays its retries from its own allowance."""
    g = _sawtooth(8000)
    got = S.subdivide(g, mv)
    assert len(got) == parts and _over(got, mv) == 0
    assert sum(p.area for p in got) == pytest.approx(g.area, rel=1e-9)


@pytest.mark.parametrize("mv", [64, 256])
def test_a_pathological_member_does_not_freeze_the_rest_of_its_row(mv):
    """One spiky member of a MultiPolygon must not stop the cuts of its ordinary members: those meet the limit as alone."""
    whole, circles, spiky = _grid_with_a_spiky_member(6, 300, 6000)
    region = shapely.box(*spiky.bounds).buffer(1.0)
    parts = S.subdivide(whole, mv)
    ordinary = _ordinary(parts, region)
    alone = S.subdivide(circles, mv)
    assert ordinary and all(shapely.get_num_coordinates(p) <= mv for p in ordinary)
    assert len(alone) / 2 <= len(ordinary) <= 2 * len(alone)
    assert _vertices(parts) <= _bound(whole, mv)  # the row stays bounded
    assert sum(p.area for p in parts) == pytest.approx(whole.area, rel=1e-9)


@pytest.mark.perf
@pytest.mark.parametrize("mv", [64, 256])
def test_a_spiky_member_among_100_circles_leaves_the_circles_cut(mv):
    """100 circles of 500 vertices with a 20,000-vertex spiky member: 70k vertices, bounded, the circles cut to the limit."""
    whole, circles, spiky = _grid_with_a_spiky_member(10, 500, 20_000)
    region = shapely.box(*spiky.bounds).buffer(1.0)
    n = shapely.get_num_coordinates(whole)
    t0 = time.perf_counter()
    parts = S.subdivide(whole, mv)
    assert time.perf_counter() - t0 < 60.0
    ordinary = _ordinary(parts, region)
    alone = S.subdivide(circles, mv)
    assert all(shapely.get_num_coordinates(p) <= mv for p in ordinary)
    assert len(alone) / 2 <= len(ordinary) <= 2 * len(alone)
    assert _vertices(parts) <= _bound(whole, mv)
    assert _vertices(parts) < 3 * n
    assert sum(p.area for p in parts) == pytest.approx(whole.area, rel=1e-9)


@pytest.mark.perf
@pytest.mark.parametrize("mv", [64, 256])
def test_a_spiky_peninsula_keeps_the_rest_of_its_polygon_cut(mv):
    """A 10,000-vertex circle joined to an 8,000-vertex spiky star: only parts at the star may stay over the limit."""
    star = shapely.affinity.translate(_spiky(8000, seed=2), 1700.0, 0.0)
    g = shapely.union(_circle(10_000, 1000.0), star)
    parts = S.subdivide(g, mv)
    region = shapely.box(*star.bounds)
    assert all(
        shapely.get_num_coordinates(p) <= mv or region.intersects(p) for p in parts
    )
    assert _vertices(parts) <= _bound(g, mv)
    assert (
        len(parts) > 3 * (-(-10_000 // mv)) // 4
    )  # the circle's side is cut, not frozen


def test_shapes_that_converge_are_not_cut_short():
    """The budget leaves a converging shape alone: every part meets the limit (Koch snowflake, 3,073 and 12,289 vertices)."""
    for it, mv in ((5, 5), (6, 16), (6, 256)):
        g = _koch(it)
        parts = S.subdivide(g, mv)
        assert _over(parts, mv) == 0, (it, mv)
        assert _vertices(parts) <= _bound(g, mv)


def test_non_finite_coordinates_are_refused():
    for wkt in (
        "LINESTRING (0 0, 1 1, 2 2)",
        "POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0))",
    ):
        g = shapely.from_wkt(wkt)
        for bad in (np.nan, np.inf, -np.inf):
            xy = shapely.get_coordinates(g)
            xy[1, 0] = bad
            h = shapely.linestrings(xy) if g.geom_type == "LineString" else Polygon(xy)
            with pytest.raises(ValueError, match="non-finite.*Fix:"):
                S.subdivide(h, 5)
    zxy = np.array([(0, 0, 1.0), (1, 0, np.nan), (1, 1, 1.0), (0, 1, 1.0), (0, 0, 1.0)])
    with pytest.raises(ValueError, match="non-finite.*Fix:"):
        S.subdivide(Polygon(zxy), 5)
    with pytest.raises(ValueError, match="non-finite.*Fix:"):
        S.subdivide_many([box(0, 0, 1, 1), LineString([(0, 0), (np.inf, 1)])], 5)
    # a 2D geometry has no Z to refuse
    assert S.subdivide(box(0, 0, 1, 1), 5)


def test_a_non_finite_m_is_refused():
    blob = S._lines_m(
        np.array([[0.0, 0.0, 1.0], [1.0, 1.0, np.nan]]), np.array([0, 0]), False
    )[0]
    bad = shapely.from_wkb(blob)
    assert shapely.has_m(bad)
    with pytest.raises(ValueError, match="non-finite.*Fix:"):
        S.subdivide(bad, 5)


def test_a_trial_that_cannot_be_taken_is_found_on_the_raw_clip():
    """A cut that leaves both children the whole part, or children over the part's allowance, is doomed before the repair."""
    g = _circle(5000)
    halves = [
        shapely.clip_by_rect(g, -1000, -1000, 0, 1000),
        shapely.clip_by_rect(g, 0, -1000, 1000, 1000),
    ]
    parts = np.array([g], dtype=object)
    cp = np.array([0, 0])
    ok = np.empty(2, dtype=object)
    ok[:] = halves
    assert not S._doomed(parts, 64, ok, cp, np.array([1e9]), 0.9)[0]
    assert S._doomed(parts, 64, ok, cp, np.array([5000.0]), 0.9)[
        0
    ]  # over what the part may grow to
    same = np.empty(2, dtype=object)
    same[:] = [g, g]
    assert S._doomed(parts, 64, same, cp, np.array([1e9]), 0.9)[
        0
    ]  # a cut that separates nothing


def _xyz_lookup(geom):
    out = {}
    for x, y, z in shapely.get_coordinates(geom, include_z=True):
        out.setdefault((x, y), set()).add(
            z
        )  # a self-crossing input can repeat an XY with another Z
    return out


def _assert_input_z_kept(geom, parts, complete=True):
    want = _xyz_lookup(geom)
    seen = set()
    for p in parts:
        for x, y, z in shapely.get_coordinates(p, include_z=True):
            if (x, y) in want:
                seen.add((x, y))
                assert z in want[(x, y)], (x, y, z, want[(x, y)])
    if complete:
        assert seen == set(want)  # every input vertex appears on some part


def _z_rectangle(n_side):
    xs = np.linspace(0, 20, n_side, endpoint=False)
    ring = (
        [(x, 0.0) for x in xs]
        + [(20.0, y) for y in xs]
        + [(20.0 - x, 20.0) for x in xs]
        + [(0.0, 20.0 - y) for y in xs]
    )
    return Polygon([(x, y, float(i)) for i, (x, y) in enumerate(ring)])


def test_z_polygons_keep_the_input_z_at_every_input_vertex():
    """Cuts are exact intersections; an output vertex on an input vertex has that vertex's Z, new vertices interpolate."""
    t = np.linspace(0, 2 * np.pi, 400, endpoint=False)
    circle = Polygon(np.c_[100 * np.cos(t), 100 * np.sin(t), np.arange(400.0)])
    rect = _z_rectangle(100)  # axis-aligned, 400 vertices
    small = Polygon(
        [
            (x, y, z)
            for (x, y), z in zip(shapely.get_coordinates(_z_rectangle(10)), range(40))
        ]
    )
    for g in (circle, rect, small):
        for mv in (8, 32):
            for gs in (None,):
                parts = S.subdivide(g, mv, gs)
                assert len(parts) > 1 and all(p.has_z for p in parts)
                _assert_input_z_kept(g, parts)
    tiny = shapely.from_wkt("POLYGON Z ((0 0 1, 2 0 2, 2 2 3, 1 2 4, 0 2 5, 0 0 1))")
    parts = S.subdivide(tiny, 5)
    assert all(p.has_z for p in parts)
    _assert_input_z_kept(tiny, parts)


def test_an_invalid_polygon_with_z_still_splits():
    ring = shapely.from_wkt(
        "POLYGON Z ((0 0 1, 10 10 2, 10 0 3, 0 10 4, 0 0 1))"
    ).exterior.coords
    pts = [
        tuple(np.array(a) + (np.array(b) - np.array(a)) * t)
        for a, b in zip(list(ring)[:-1], list(ring)[1:])
        for t in np.linspace(0, 1, 50, endpoint=False)
    ] + [tuple(ring[0])]
    bowtie = Polygon(pts)
    assert not bowtie.is_valid
    parts = S.subdivide(bowtie, 20)
    assert len(parts) > 1 and all(p.has_z for p in parts)
    _assert_input_z_kept(
        bowtie, parts, complete=False
    )  # the clip may drop a vertex on a cut of an invalid ring


def test_z_lines_keep_the_input_z_at_every_input_vertex():
    zline = LineString([(i % 7 * 3.0, i * 1.0, i * 10.0) for i in range(120)])
    parts = S.subdivide(zline, 8)
    assert len(parts) > 1
    _assert_input_z_kept(zline, parts)


def _wkt_cases_m():
    return [
        "LINESTRING M (%s)" % ", ".join(f"{i} {i % 5} {i * 2}" for i in range(60)),
        "MULTIPOINT M (%s)" % ", ".join(f"({i} {i % 7} {i * 3})" for i in range(60)),
        "LINESTRING ZM (%s)" % ", ".join(f"{i} {i % 5} {i} {i * 2}" for i in range(60)),
        "MULTILINESTRING M ((%s), (%s))"
        % (
            ", ".join(f"{i} {i % 5} {i}" for i in range(30)),
            ", ".join(f"{i} {3 + i % 4} {100 + i}" for i in range(30)),
        ),
    ]


@pytest.mark.parametrize(
    "wkt", _wkt_cases_m(), ids=["line-m", "points-m", "line-zm", "multiline-m"]
)
def test_m_is_kept_on_lines_and_points_when_split(wkt):
    g = shapely.from_wkt(wkt)
    parts = S.subdivide(g, 10)
    assert len(parts) > 1
    assert all(shapely.has_m(p) for p in parts)
    z = bool(shapely.has_z(g))
    assert all(bool(shapely.has_z(p)) == z for p in parts)
    want = {
        (x, y): m
        for x, y, m in shapely.get_coordinates(g, include_z=z, include_m=True)[
            :, [0, 1, -1]
        ]
    }
    seen = {}
    for p in parts:
        cols = shapely.get_coordinates(p, include_z=z, include_m=True)
        for row in cols:
            seen[(row[0], row[1])] = row[-1]
    for k, m in want.items():
        assert seen[k] == m  # every input vertex keeps its M
    # cut vertices interpolate: the lengths add up as before
    assert sum(shapely.length(p) for p in parts) == pytest.approx(
        shapely.length(g), rel=1e-9
    )


def test_m_polygons_lose_m_when_split():
    t = np.linspace(0, 2 * np.pi, 60, endpoint=False)
    ring = ", ".join(
        f"{100 * np.cos(a)} {100 * np.sin(a)} {i}" for i, a in enumerate(t)
    )
    first = f"{100 * np.cos(t[0])} {100 * np.sin(t[0])} 0"
    g = shapely.from_wkt(f"POLYGON M (({ring}, {first}))")
    assert shapely.has_m(g)
    assert all(not shapely.has_m(p) for p in S.subdivide(g, 10))
    assert shapely.has_m(
        S.subdivide(g, 100)[0]
    )  # under the limit it comes back as it is


def test_input_vertices_counts_only_the_input_vertices_a_part_holds():
    """The lookup counts a part's vertices that are input vertices of its own unit: cut vertices, another unit's
    vertices, keys past the last stored key and an empty key set all count nothing."""
    square = Polygon([(0, 0), (10, 0), (10, 10), (0, 10)])
    keys = np.unique(S._vertex_keys(np.array([0]), np.array([square]))[0])
    half = shapely.clip_by_rect(
        square, 0, 0, 5, 10
    )  # (0 0), (5 0), (5 10), (0 10): two input, two cut vertices
    far = Polygon(
        [(1e9, 1e9), (1e9 + 1, 1e9), (1e9, 1e9 + 1)]
    )  # keys past every stored key: the clipped slot
    got = S._input_vertices(np.array([half, square, far]), np.array([0, 0, 0]), keys)
    assert got.tolist() == [3.0, 5.0, 0.0]  # a closed ring repeats its first vertex
    other = S._input_vertices(
        np.array([square]), np.array([1]), keys
    )  # same XY, another unit
    assert other.tolist() == [0.0]
    assert S._input_vertices(np.array([square]), np.array([0]), keys[:0]).tolist() == [
        0.0
    ]
