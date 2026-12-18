"""gbx_st_simplifypreservetopology returns a valid geometry.

At a coarse tolerance the simplified shell of a polygon can pass through one of its
holes (GEOS "Hole lies outside shell"). Both levels (the Python kernel and the Unity
Catalog handler over it) must return a valid geometry with the shell-minus-holes area.
"""

import pytest
import shapely

from databricks.labs.gbx.pyvx import _cleaning

# A valid polygon whose hole sits just outside the triangle its shell simplifies to.
HOLED = (
    "POLYGON ((7.5 1.2, -12.45 -0.2, 1.25 -10.7, 7 -5.75, 7 -5.15, 7.5 1.2), "
    "(6.85 -5.8, 7 -5.6, 6.65 -6, 6.85 -5.8))"
)
TOLERANCE = 30.0
SHELL_TRIANGLE = "POLYGON ((7.5 1.2, -12.45 -0.2, 1.25 -10.7, 7.5 1.2))"


def _wkb(wkt, srid=0):
    g = shapely.from_wkt(wkt)
    if srid:
        g = shapely.set_srid(g, srid)
    return shapely.to_wkb(g, include_srid=bool(srid))


def test_the_input_is_valid_and_plain_simplify_breaks_it():
    g = shapely.from_wkt(HOLED)
    assert g.is_valid
    assert not shapely.simplify(g, TOLERANCE, preserve_topology=True).is_valid


def test_kernel_result_is_valid_and_keeps_the_shell():
    out = shapely.from_wkb(
        _cleaning.st_simplifypreservetopology(_wkb(HOLED), TOLERANCE)
    )
    assert out.is_valid, shapely.is_valid_reason(out)
    assert shapely.normalize(out).equals_exact(
        shapely.normalize(shapely.from_wkt(SHELL_TRIANGLE)), 1e-9
    )


def test_a_hole_that_survives_is_not_filled():
    # A tolerance too small to move the shell: the hole stays a hole.
    out = shapely.from_wkb(_cleaning.st_simplifypreservetopology(_wkb(HOLED), 0.01))
    assert out.is_valid
    assert len(out.interiors) == 1


def test_an_already_valid_result_is_untouched():
    g = "POLYGON((0 0, 0 5, 0.001 8, 0 10, 10 10, 10 0, 0 0))"
    out = shapely.from_wkb(_cleaning.st_simplifypreservetopology(_wkb(g), 1.0))
    assert out.equals_exact(
        shapely.from_wkt("POLYGON((0 0, 0 10, 10 10, 10 0, 0 0))"), 1e-9
    )


def test_srid_is_kept_on_a_repaired_result():
    out = _cleaning.st_simplifypreservetopology(_wkb(HOLED, 4326), TOLERANCE)
    g = shapely.from_wkb(out)
    assert shapely.get_srid(g) == 4326 and g.is_valid


def test_unity_catalog_handler_returns_the_same_valid_geometry(monkeypatch):
    from databricks.labs.gbx.bench.oracles import UcGeometry
    from databricks.labs.gbx.uc import handlers

    monkeypatch.setattr(handlers, "_geometry_type", lambda: UcGeometry)
    out = handlers.st_simplifypreservetopology(UcGeometry(_wkb(HOLED), 4326), TOLERANCE)
    assert out.srid == 4326
    g = shapely.from_wkb(out.wkb)
    assert g.is_valid
    assert shapely.normalize(g).equals_exact(
        shapely.normalize(shapely.from_wkt(SHELL_TRIANGLE)), 1e-9
    )


def test_an_invalid_input_comes_back_valid_with_the_area_its_rings_define():
    # (wkt, area): a bowtie is two triangles of 0.25; a hole across the shell edge is cut out
    # where it overlaps the shell (the 2 x 2 part inside), so 100 - 4.
    cases = [
        ("POLYGON((0 0, 1 1, 1 0, 0 1, 0 0))", 0.5),
        ("POLYGON((0 0, 10 0, 10 10, 0 10, 0 0), (8 4, 14 4, 14 6, 8 6, 8 4))", 96.0),
    ]
    for wkt, area in cases:
        out = shapely.from_wkb(_cleaning.st_simplifypreservetopology(_wkb(wkt), 0.5))
        assert out.is_valid, (wkt, shapely.is_valid_reason(out))
        assert out.area == pytest.approx(area), (wkt, out.area)


def test_noisy_polygons_with_holes_stay_valid_at_every_tolerance():
    import numpy as np

    rng = np.random.default_rng(3)

    def blob(cx, cy, r, n, jit, snap=0.25):
        ang = np.sort(rng.uniform(0, 2 * np.pi, n))
        rr = r * (1 + jit * rng.uniform(-1, 1, n))
        return [
            (
                round((cx + a * np.cos(t)) / snap) * snap,
                round((cy + a * np.sin(t)) / snap) * snap,
            )
            for a, t in zip(rr, ang)
        ]

    for _ in range(400):
        holes = []
        for _h in range(int(rng.integers(1, 6))):
            a, d = rng.uniform(0, 2 * np.pi), rng.uniform(0.2, 0.95) * 10
            holes.append(
                blob(
                    d * np.cos(a),
                    d * np.sin(a),
                    rng.uniform(0.5, 3),
                    int(rng.integers(6, 30)),
                    0.5,
                )
            )
        poly = shapely.Polygon(blob(0, 0, 10, int(rng.integers(20, 100)), 0.3), holes)
        for tol in (0.3, 3.0, 30.0):
            out = shapely.from_wkb(
                _cleaning.st_simplifypreservetopology(shapely.to_wkb(poly), tol)
            )
            assert out.is_valid, (poly.wkt, tol, shapely.is_valid_reason(out))
