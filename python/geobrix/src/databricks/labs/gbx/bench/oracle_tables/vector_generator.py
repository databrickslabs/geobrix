"""Oracle table for the vector fan-outs (triangulation, elevation grids, MVT pyramid): inputs -> expected, run at every
level by test_family_cross_tier.py.

Expected values come from the fixtures' definitions or an independent library, never from the function under test.
The surface is the plane z = 2x + y + 1 sampled at the four corners of a 10 m square and its centre, so the
triangulation is the four triangles that meet in the centre (a Delaunay triangulation of a square with its centre is
unique) and every interpolated Z is the plane's. The conforming and snap rows take their triangles from JTS 1.20, the
reference algorithm (see `_tin_rows`); their elevation rows keep every point and break line on the plane, so the Z is
the plane's whatever the triangles. The MVT tiles come from `mercantile`, the layer from `mapbox_vector_tile`.
"""

import math

import mercantile
import shapely
from shapely import wkb as _wkb
from shapely.geometry import LineString, Point, Polygon

from databricks.labs.gbx.bench.oracle_tables import _tin_rows as R
from databricks.labs.gbx.bench.oracles import Case

TRI, EBB, EGM, PYR, SUB, GJP = (
    "gbx_st_triangulate",
    "gbx_st_interpolateelevationbbox",
    "gbx_st_interpolateelevationgeom",
    "gbx_st_asmvt_pyramid",
    "gbx_st_subdivide",
    "gbx_st_asgeojson_pyramid",
)


def _z(x: float, y: float) -> float:
    """The plane the surface lies on."""
    return 2.0 * x + y + 1.0


_XY = [(0.0, 0.0), (10.0, 0.0), (10.0, 10.0), (0.0, 10.0), (5.0, 5.0)]
SQUARE_WKT = [f"POINT Z ({x} {y} {_z(x, y)})" for x, y in _XY]
SQUARE_WKB = [_wkb.dumps(Point(x, y, _z(x, y))) for x, y in _XY]
# The four corners go round the centre: each triangle is two neighbouring corners and the centre.
A, B, C, D, M = _XY
SQUARE_TRIANGLES = [(A, B, M), (B, C, M), (C, D, M), (D, A, M)]

# A kite: P3 and P4 are 2 m apart across the line P1-P2 (10 m), so the Delaunay edge is P3-P4. A break line along
# P1-P2 forces the other diagonal.
KITE = ["POINT Z (0 0 0)", "POINT Z (10 0 0)", "POINT Z (5 1 0)", "POINT Z (5 -1 0)"]
P1, P2, P3, P4 = (0.0, 0.0), (10.0, 0.0), (5.0, 1.0), (5.0, -1.0)
KITE_FREE = [(P1, P3, P4), (P2, P3, P4)]
KITE_FORCED = [(P1, P2, P3), (P1, P2, P4)]
LINE_P1P2 = ["LINESTRING (0 0, 10 0)"]
F = "NONENCROACHING"

# Cell centres of a 2 x 2 grid over (0, 0)-(10, 10): 2.5 and 7.5 on both axes.
CENTRES = [(x, y, _z(x, y)) for x in (2.5, 7.5) for y in (2.5, 7.5)]
# ... and of a 4 x 4 grid: 1.25, 3.75, 6.25 and 8.75.
CENTRES_4 = [
    (x, y, _z(x, y)) for x in (1.25, 3.75, 6.25, 8.75) for y in (1.25, 3.75, 6.25, 8.75)
]
# Two break lines, as one multi-line, from the square's east corners to x = 20, on the plane.
MULTILINE_EAST = f"MULTILINESTRING Z ((10 0 {_z(10, 0)}, 20 0 {_z(20, 0)}), (10 10 {_z(10, 10)}, 20 10 {_z(20, 10)}))"
# Cell centres of a 4 x 2 grid over (0, 0)-(20, 10).
CENTRES_EAST = [(x, y, _z(x, y)) for x in (2.5, 7.5, 12.5, 17.5) for y in (2.5, 7.5)]
M = "MIDPOINT"
SQUARE_BL = ([R.line(R.SQUARE_LINE)], R.points(R.SQUARE))

# A feature at 100 E, 45 N is far from every tile seam of zoom 0 and 1 (the tiles keep a 64 px overhang), so it is in
# one tile of each.
PYR_POINT = "POINT (100 45)"
PYR_TILES = [(z, *tuple(mercantile.tile(100.0, 45.0, z))[:2]) for z in (0, 1)]
ATTRS = {"name": "a", "id": 7}

# A 2000-vertex polygon (a wavy ring, so no cut lands on a vertex) in British National Grid metres, a 1000-vertex line
# with Z, and a small square: the shapes of the subdivision rows.
_N = 2000
RING = Polygon(
    [
        (
            530000.0 + r * math.cos(2 * math.pi * i / _N),
            180000.0 + r * math.sin(2 * math.pi * i / _N),
        )
        for i in range(_N)
        for r in [500.0 + 40.0 * ((i % 7) - 3)]
    ]
)
RING_WKT = RING.wkt
RING_EWKB = _wkb.dumps(shapely.set_srid(RING, 27700), include_srid=True)
RING_EWKT = "SRID=27700;" + RING_WKT
_LINE = LineString(
    [(i * 1.0, 100.0 * ((i % 5) - 2), float(i % 11)) for i in range(1000)]
)
LINE_WKT = _LINE.wkt
SMALL_SQUARE = "POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0))"
# The same square with a vertex every 2 units: 20 vertices, so a limit of 8 splits it.
EDGED_SQUARE = (
    "POLYGON ((0 0, 2 0, 4 0, 6 0, 8 0, 10 0, 10 2, 10 4, 10 6, 10 8, 10 10, 8 10, 6 10, 4 10, 2 10, 0 10, "
    "0 8, 0 6, 0 4, 0 2, 0 0))"
)

# The edged square moved 0.004 off the 0.01 grid on both axes: snapping to 0.01 moves a vertex by at most 0.005 on an axis.
OFFGRID_SQUARE = (
    "POLYGON (("
    + ", ".join(
        f"{x + 0.004:.3f} {y + 0.004:.3f}"
        for x, y in [(0, 0), (2, 0), (4, 0), (6, 0), (8, 0), (10, 0)]
        + [(10, 2), (10, 4), (10, 6), (10, 8), (10, 10)]
        + [(8, 10), (6, 10), (4, 10), (2, 10), (0, 10)]
        + [(0, 8), (0, 6), (0, 4), (0, 2), (0, 0)]
    )
    + "))"
)
UNREADABLE = b"\x01\x02\x03 not a geometry"

VECTOR_GENERATOR = (
    # ---------------------------------------------------------------------------------------------- triangulate
    Case(
        "tri_square_centre",
        TRI,
        (SQUARE_WKT, [], 0.0, 0.0, F),
        "triangles",
        SQUARE_TRIANGLES,
    ),
    Case(
        "tri_square_centre_bin",
        TRI,
        (SQUARE_WKB, [], 0.0, 0.0, F),
        "triangles",
        SQUARE_TRIANGLES,
    ),
    Case("tri_kite_free", TRI, (KITE, [], 0.0, 0.0, F), "triangles", KITE_FREE),
    Case(
        "tri_kite_forced", TRI, (KITE, LINE_P1P2, 0.0, 0.0, F), "triangles", KITE_FORCED
    ),
    Case(
        "tri_mode_constrained",
        TRI,
        (KITE, [], 0.0, 0.0, F, "constrained"),
        "triangles",
        KITE_FREE,
    ),
    Case("tri_null_points", TRI, (None, [], 0.0, 0.0, F), "no_rows"),
    Case("tri_empty_points", TRI, ([], [], 0.0, 0.0, F), "no_rows"),
    Case("tri_null_tolerance", TRI, (SQUARE_WKT, [], None, 0.0, F), "no_rows"),
    # The constrained mode cannot make two crossing break lines both edges: it raises with a Fix on every level.
    Case(
        "tri_constrained_crossing_lines",
        TRI,
        (
            SQUARE_WKT,
            ["LINESTRING (1 3, 9 6)", "LINESTRING (1 6, 9 3)"],
            0.0,
            0.0,
            F,
            "constrained",
        ),
        "raises",
        "Fix: split the break lines where they cross",
    ),
    # A NULL mode gives no rows, as any NULL argument does; a mode left out is 'constrained'.
    Case("tri_null_mode", TRI, (KITE, [], 0.0, 0.0, F, None), "no_rows"),
    Case(
        "tri_bad_mode", TRI, (KITE, [], 0.0, 0.0, F, "sideways"), "raises", "sideways"
    ),
    # A MULTIPOINT as one element of the array is flattened into its member points.
    Case(
        "tri_multipoint_element",
        TRI,
        (
            [
                "MULTIPOINT Z ("
                + ", ".join(f"({x} {y} {_z(x, y)})" for x, y in _XY)
                + ")"
            ],
            [],
            0.0,
            0.0,
            F,
        ),
        "triangles",
        SQUARE_TRIANGLES,
        ("session",),
    ),
    # ---------------------------------------------------------------------------------------------- conforming mode
    # No break line: the conforming triangulation is the Delaunay one.
    Case(
        "tri_conforming_no_lines",
        TRI,
        (KITE, [], 0.0, 0.0, M, "conforming"),
        "triangles",
        KITE_FREE,
    ),
    # The 2D break line P1-P2 has both kite points inside its circle: one extra point at (5, 0) splits it.
    Case(
        "tri_kite_conforming",
        TRI,
        (KITE, LINE_P1P2, 0.0, 0.0, F, "conforming"),
        "triangles_exact",
        R.KITE_CONFORMING,
    ),
    # The same input, both split rules: NONENCROACHING projects the centre onto the line, MIDPOINT halves the segment
    # until no half's circle holds the centre.
    Case(
        "tri_square_bl_conforming",
        TRI,
        (SQUARE_BL[1], SQUARE_BL[0], 0.0, 0.0, F, "conforming"),
        "triangles_exact",
        R.SQUARE_BL_NON,
    ),
    Case(
        "tri_square_bl_conforming_midpoint",
        TRI,
        (SQUARE_BL[1], SQUARE_BL[0], 0.0, 0.0, M, "conforming"),
        "triangles_exact",
        R.SQUARE_BL_MID,
    ),
    # A grid: four points on every cell's circle, so the triangles are JTS's choice among the ties.
    Case(
        "tri_grid_conforming",
        TRI,
        (R.points(R.GRID), [R.line(R.GRID_LINE)], 0.0, 0.0, F, "conforming"),
        "triangles_exact",
        R.GRID_CONFORMING,
    ),
    # The same grid in the constrained mode: JTS's Delaunay triangulation (its choice among the ties), then the
    # recovery of the break line; on every level.
    Case(
        "tri_grid_constrained",
        TRI,
        (R.points(R.GRID), [R.line(R.GRID_LINE)], 0.0, 0.0, F, "constrained"),
        "triangles_exact",
        R.GRID_CONSTRAINED,
    ),
    Case(
        "tri_grid_constrained_no_lines",
        TRI,
        (R.points(R.GRID), [], 0.0, 0.0, F, "constrained"),
        "triangles_exact",
        R.GRID_DELAUNAY,
    ),
    # A break line through grid sites is the chain of edges between them.
    Case(
        "tri_grid_diagonal_constrained",
        TRI,
        (R.points(R.GRID), [R.line(R.GRID_DIAGONAL)], 0.0, 0.0, F, "constrained"),
        "triangles_exact",
        R.GRID_DIAGONAL_CONSTRAINED,
    ),
    # Sites on which JTS cannot locate a point: the constrained mode raises with a Fix on every level, in all three
    # TIN functions.
    Case(
        "tri_constrained_locate_failure_raises",
        TRI,
        (R.points(R.NEAR_LINE), [], 0.0, 0.0, F, "constrained"),
        "raises",
        "merge close sites with a merge_tolerance above 0",
    ),
    Case(
        "elevbbox_constrained_locate_failure_raises",
        EBB,
        (
            R.points(R.NEAR_LINE),
            [],
            0.0,
            0.0,
            F,
            0.0,
            -20.0,
            25.0,
            1.0,
            2,
            2,
            0,
            "constrained",
        ),
        "raises",
        "merge close sites with a merge_tolerance above 0",
    ),
    Case(
        "elevgeom_constrained_locate_failure_raises",
        EGM,
        (
            R.points(R.NEAR_LINE),
            [],
            0.0,
            0.0,
            F,
            "POINT (0 1)",
            2,
            2,
            12.5,
            -10.5,
            "constrained",
        ),
        "raises",
        "merge close sites with a merge_tolerance above 0",
    ),
    # A thin hull triangle whose circle holds a vertex of JTS's frame: still the Delaunay triangles, in both modes.
    *(
        Case(
            f"tri_thin_hull_triangle_{mode}",
            TRI,
            (R.points(R.THIN_HULL), [], 0.0, 0.0, F, mode),
            "triangles_exact",
            R.THIN_HULL_DELAUNAY,
        )
        for mode in ("constrained", "conforming")
    ),
    Case(
        "tri_crossing_lines_conforming_raises",
        TRI,
        (R.points(R.BOX), [R.line(c) for c in R.CROSSING], 0.0, 0.0, F, "conforming"),
        "raises",
        "split crossing break lines where they cross",
    ),
    Case(
        "elevbbox_conforming_no_lines",
        EBB,
        (SQUARE_WKT, [], 0.0, 0.0, F, 0.0, 0.0, 10.0, 10.0, 2, 2, 0, "conforming"),
        "elev_points",
        CENTRES,
    ),
    # Every extra point takes the Z of its break line, so the surface is the plane at every cell.
    Case(
        "elevbbox_conforming_midpoint_plane",
        EBB,
        (
            SQUARE_BL[1],
            SQUARE_BL[0],
            0.0,
            0.0,
            M,
            0.0,
            0.0,
            10.0,
            10.0,
            4,
            4,
            0,
            "conforming",
        ),
        "elev_points",
        CENTRES_4,
    ),
    Case(
        "elevgeom_conforming_plane",
        EGM,
        (
            SQUARE_BL[1],
            SQUARE_BL[0],
            0.0,
            0.0,
            F,
            "POINT (0 10)",
            4,
            4,
            2.5,
            -2.5,
            "conforming",
        ),
        "elev_points",
        CENTRES_4,
    ),
    # The mode word is taken in any case: the kite with its break line gives each mode's own triangles.
    Case(
        "tri_mode_any_case_conforming",
        TRI,
        (KITE, LINE_P1P2, 0.0, 0.0, F, "CONFORMING"),
        "triangles_exact",
        R.KITE_CONFORMING,
    ),
    Case(
        "tri_mode_any_case_constrained",
        TRI,
        (KITE, LINE_P1P2, 0.0, 0.0, F, "Constrained"),
        "triangles",
        KITE_FORCED,
    ),
    # ---------------------------------------------------------------------------------------------- snap_tolerance
    # A point within snap_tolerance of a break line moves onto the nearest one BEFORE either mode triangulates.
    *(
        Case(
            f"tri_snap_no_zero_area_{mode}",
            TRI,
            (R.points(R.SLIVER), [R.line(R.SLIVER_LINE)], 0.0, 0.05, F, mode),
            "triangles_exact",
            want,
        )
        for mode, want in (
            ("constrained", R.SLIVER_CONSTRAINED),
            ("conforming", R.SLIVER_CONFORMING),
        )
    ),
    *(
        Case(
            f"tri_snap_horizontal_vertical_{mode}",
            TRI,
            (R.points(R.HV), [R.line(ln) for ln in R.HV_LINES], 0.0, 0.05, F, mode),
            "triangles_exact",
            want,
        )
        for mode, want in (
            ("constrained", R.HV_CONSTRAINED),
            ("conforming", R.HV_CONFORMING),
        )
    ),
    Case(
        "tri_snap_nearest_line_and_one_spot",
        TRI,
        (
            R.points(R.NEAR),
            [R.line(ln) for ln in R.NEAR_LINES],
            0.001,
            0.05,
            F,
            "conforming",
        ),
        "triangles_exact",
        R.NEAR_CONFORMING,
    ),
    Case(
        "tri_snap_exact_tie_first_line",
        TRI,
        (
            R.points(R.TIE),
            [R.line(ln) for ln in R.TIE_LINES],
            0.0,
            0.05,
            F,
            "conforming",
        ),
        "triangles_exact",
        R.TIE_CONFORMING,
    ),
    Case(
        "tri_snap_merges_into_line_end",
        TRI,
        (R.points(R.END), [R.line(R.END_LINE)], 0.001, 0.05, F, "constrained"),
        "triangles_exact",
        R.END_CONSTRAINED,
    ),
    *(
        Case(
            f"elevbbox_snap_plane_{mode}",
            EBB,
            (
                R.points(R.SNAP_SQUARE),
                SQUARE_BL[0],
                0.0,
                0.05,
                M,
                0.0,
                0.0,
                10.0,
                10.0,
                4,
                4,
                0,
                mode,
            ),
            "elev_points",
            CENTRES_4,
        )
        for mode in ("constrained", "conforming")
    ),
    # ---------------------------------------------------------------------------------------------- bbox grid
    Case(
        "elevbbox_plane",
        EBB,
        (SQUARE_WKT, [], 0.0, 0.0, F, 0.0, 0.0, 10.0, 10.0, 2, 2, 0),
        "elev_points",
        CENTRES,
    ),
    Case(
        "elevbbox_plane_bin",
        EBB,
        (SQUARE_WKB, [], 0.0, 0.0, F, 0.0, 0.0, 10.0, 10.0, 2, 2, 27700),
        "elev_points",
        CENTRES,
    ),
    # A multi-line break line adds each of its lines. Its two lines carry the hull from the square out to x = 20, so
    # every cell of the 4 x 2 grid has a row (without them half of it is outside, as in the row below).
    *(
        Case(
            f"elevbbox_multiline_breakline_{mode}",
            EBB,
            (
                SQUARE_WKT,
                [MULTILINE_EAST],
                0.0,
                0.0,
                F,
                0.0,
                0.0,
                20.0,
                10.0,
                4,
                2,
                0,
                mode,
            ),
            "elev_points",
            CENTRES_EAST,
        )
        for mode in ("constrained", "conforming")
    ),
    # Half of the grid is outside the hull of the points: those cells give no row.
    Case(
        "elevbbox_outside_hull",
        EBB,
        (SQUARE_WKT, [], 0.0, 0.0, F, 0.0, 0.0, 20.0, 10.0, 4, 2, 0),
        "elev_points",
        CENTRES,
    ),
    Case(
        "elevbbox_null_points",
        EBB,
        (None, [], 0.0, 0.0, F, 0.0, 0.0, 10.0, 10.0, 2, 2, 0),
        "no_rows",
    ),
    Case(
        "elevbbox_null_extent",
        EBB,
        (SQUARE_WKT, [], 0.0, 0.0, F, None, 0.0, 10.0, 10.0, 2, 2, 0),
        "no_rows",
    ),
    Case(
        "elevbbox_null_mode",
        EBB,
        (SQUARE_WKT, [], 0.0, 0.0, F, 0.0, 0.0, 10.0, 10.0, 2, 2, 0, None),
        "no_rows",
    ),
    Case(
        "elevbbox_bad_mode",
        EBB,
        (SQUARE_WKT, [], 0.0, 0.0, F, 0.0, 0.0, 10.0, 10.0, 2, 2, 0, "sideways"),
        "raises",
        "sideways",
    ),
    # ---------------------------------------------------------------------------------------------- origin grid
    # The origin is the north-west corner; a negative cell height steps south.
    Case(
        "elevgeom_plane",
        EGM,
        (SQUARE_WKT, [], 0.0, 0.0, F, "POINT (0 10)", 2, 2, 5.0, -5.0),
        "elev_points",
        CENTRES,
    ),
    Case(
        "elevgeom_origin_bin",
        EGM,
        (SQUARE_WKT, [], 0.0, 0.0, F, _wkb.dumps(Point(0.0, 10.0)), 2, 2, 5.0, -5.0),
        "elev_points",
        CENTRES,
        ("session",),  # UC takes a GEOMETRY origin, not WKB bytes
    ),
    Case(
        "elevgeom_origin_ewkt",
        EGM,
        (SQUARE_WKT, [], 0.0, 0.0, F, "SRID=27700;POINT (0 10)", 2, 2, 5.0, -5.0),
        "elev_points",
        CENTRES,
    ),
    Case(
        "elevgeom_null_origin",
        EGM,
        (SQUARE_WKT, [], 0.0, 0.0, F, None, 2, 2, 5.0, -5.0),
        "no_rows",
    ),
    Case(
        "elevgeom_null_points",
        EGM,
        (None, [], 0.0, 0.0, F, "POINT (0 10)", 2, 2, 5.0, -5.0),
        "no_rows",
    ),
    Case(
        "elevgeom_null_mode",
        EGM,
        (SQUARE_WKT, [], 0.0, 0.0, F, "POINT (0 10)", 2, 2, 5.0, -5.0, None),
        "no_rows",
    ),
    # ---------------------------------------------------------------------------------------------- Unity Catalog only
    # A grid whose rows could not fit the array cap is refused from its cell count before the surface is built (the
    # price: a grid with cells outside the hull is refused too, as the estimate counts every cell).
    Case(
        "uc_elevbbox_grid_over_cap_refused",
        EBB,
        (SQUARE_WKT, [], 0.0, 0.0, F, 0.0, 0.0, 10.0, 10.0, 2000, 1000, 0),
        "raises",
        "upper estimate",
        ("uc",),
    ),
    Case(
        "uc_elevgeom_grid_over_cap_refused",
        EGM,
        (SQUARE_WKT, [], 0.0, 0.0, F, "POINT (0 10)", 2000, 1000, 0.005, -0.01),
        "raises",
        "upper estimate",
        ("uc",),
    ),
    # ---------------------------------------------------------------------------------------------- subdivide
    Case(
        "sub_edged_square_limit_8",
        SUB,
        (EDGED_SQUARE, 8),
        "parts_invariants",
        {"whole": EDGED_SQUARE, "min_parts": 2, "max_vertices": 8},
    ),
    Case(
        "sub_ring_default_limit",
        SUB,
        (RING_WKT,),
        "parts_invariants",
        {"whole": RING_WKT, "min_parts": 8, "max_vertices": 256},
    ),
    Case(
        "sub_ring_limit_100",
        SUB,
        (RING_WKT, 100),
        "parts_invariants",
        {"whole": RING_WKT, "min_parts": 20, "max_vertices": 100},
    ),
    Case(
        "sub_ring_null_limit_is_256",
        SUB,
        (RING_WKT, None, None),
        "parts_invariants",
        {"whole": RING_WKT, "min_parts": 8, "max_vertices": 256},
    ),
    Case(
        "sub_ring_ewkb_srid_kept",
        SUB,
        (RING_EWKB, 256),
        "parts_invariants",
        {"whole": RING_WKT, "min_parts": 8, "max_vertices": 256, "srid": 27700},
    ),
    Case(
        "sub_ring_ewkt_srid_kept",
        SUB,
        (RING_EWKT, 256),
        "parts_invariants",
        {"whole": RING_WKT, "min_parts": 8, "max_vertices": 256, "srid": 27700},
    ),
    Case(
        "sub_ring_grid_size",
        SUB,
        (RING_WKT, 256, 0.0),
        "parts_invariants",
        {"whole": RING_WKT, "min_parts": 8, "max_vertices": 256},
    ),
    # A positive grid: every part vertex lands on the 0.01 grid, though the input's do not, and the parts rebuild the
    # whole as the grid snaps it (judged at the default tolerance, so a lost sliver cannot pass).
    Case(
        "sub_grid_size_snaps_parts",
        SUB,
        (OFFGRID_SQUARE, 8, 0.01),
        "parts_invariants",
        {
            "whole": OFFGRID_SQUARE,
            "min_parts": 2,
            "max_vertices": 8,
            "grid": 0.01,
        },
    ),
    Case(
        "sub_line_keeps_z",
        SUB,
        (LINE_WKT, 100),
        "parts_invariants",
        {"whole": LINE_WKT, "min_parts": 10, "max_vertices": 100, "z": True},
    ),
    Case(
        "sub_under_limit_one_part",
        SUB,
        (SMALL_SQUARE, 256),
        "parts_invariants",
        {"whole": SMALL_SQUARE, "count": 1},
    ),
    Case(
        "sub_point_one_part",
        SUB,
        ("POINT (3 4)", 8),
        "parts_invariants",
        {"whole": "POINT (3 4)", "count": 1},
    ),
    Case("sub_null_geom", SUB, (None, 256), "no_rows"),
    Case("sub_empty_geom", SUB, ("POLYGON EMPTY", 256), "no_rows"),
    # an unreadable geometry raises on every level (only a NULL or empty one gives no rows)
    Case(
        "sub_unreadable_geom_raises",
        SUB,
        (UNREADABLE, 256),
        "raises",
        ("WKB", "ParseException", "GEOSException"),  # GEOS words it by version
    ),
    Case(
        "sub_limit_below_five",
        SUB,
        (RING_WKT, 4),
        "raises",
        "max_vertices",
    ),
    Case(
        "sub_negative_grid_size",
        SUB,
        (RING_WKT, 256, -1.0),
        "raises",
        "grid_size",
    ),
    # a bad literal raises even for a NULL geometry, as for the other generators
    Case("sub_bad_limit_null_geom", SUB, (None, 4), "raises", "max_vertices"),
    # ---------------------------------------------------------------------------------------------- MVT pyramid
    Case(
        "pyramid_point_z0_1",
        PYR,
        (PYR_POINT, ATTRS, 0, 1),
        "mvt_tiles",
        {"tiles": PYR_TILES, "layer": "layer", "props": {"name": "a", "id": 7}},
    ),
    Case(
        "pyramid_layer_named",
        PYR,
        (PYR_POINT, ATTRS, 0, 0, "roads", 4096),
        "mvt_tiles",
        {"tiles": PYR_TILES[:1], "layer": "roads", "props": {"name": "a", "id": 7}},
    ),
    Case(
        "pyramid_point_bin",
        PYR,
        (_wkb.dumps(Point(100.0, 45.0)), ATTRS, 0, 1),
        "mvt_tiles",
        {"tiles": PYR_TILES, "layer": "layer", "props": {"name": "a", "id": 7}},
        ("session",),  # UC takes a GEOMETRY, not WKB bytes
    ),
    # NULL attributes are a feature with no properties; in Python the NULL is the STRUCT cast, CAST(NULL AS struct<>).
    Case(
        "pyramid_null_attrs",
        PYR,
        (PYR_POINT, None, 0, 1),
        "mvt_tiles",
        {"tiles": PYR_TILES, "layer": "layer", "props": {}},
    ),
    Case("pyramid_null_geom", PYR, (None, ATTRS, 0, 1), "no_rows"),
    Case("pyramid_null_zoom", PYR, (PYR_POINT, ATTRS, None, 1), "no_rows"),
    Case("pyramid_zoom_order", PYR, (PYR_POINT, ATTRS, 2, 1), "raises", "max_z"),
    Case("pyramid_zoom_over_max", PYR, (PYR_POINT, ATTRS, 0, 21), "raises", "21"),
    # ------------------------------------------------------------------------------------------ GeoJSON pyramid
    Case(
        "geojson_pyramid_point_z0_1",
        GJP,
        (PYR_POINT, ATTRS, 0, 1),
        "geojson_tiles",
        {
            "tiles": PYR_TILES,
            "props": {"name": "a", "id": 7},
            "coords": {0: [100.0, 45.0], 1: [100.0, 45.0]},
        },
    ),
    Case(
        "geojson_pyramid_zoom_cap", GJP, (PYR_POINT, ATTRS, 0, 21), "raises", "MAX_ZOOM"
    ),
    Case("geojson_pyramid_null_geom", GJP, (None, ATTRS, 0, 1), "no_rows"),
    Case("geojson_pyramid_null_zoom", GJP, (PYR_POINT, ATTRS, None, 1), "no_rows"),
    Case(
        "geojson_pyramid_zoom_order",
        GJP,
        (PYR_POINT, ATTRS, 2, 1),
        "raises",
        "max_z",
    ),
)
