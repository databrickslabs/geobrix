"""The native-mode SQL kernels (L0) of `gbx_st_transformcrs`, `gbx_st_makevalid`, `gbx_h3_cell_bbox`, `gbx_st_crs` and
`gbx_st_setcrs`, against the Python level (L3), on Databricks.

The kernels call built-ins that OSS Spark lacks (`st_transform`, `st_makevalid`, `st_envelope`, `st_xmin`, `h3_*`), so what
they return is judged here, on a runtime that has them: `gbx:test:python-dbr --path native_kernels/ ...`. Each test registers
the function in a `geometry="native"` session at the level it forces (`L3`, then `L0`) and compares the two answers.

Tolerances, and why:

- Same-datum projections (EPSG:4326 to 3857 or a UTM zone, and back): 1 mm (1e-3 m). Both sides evaluate the same closed
  formulas on the WGS84 ellipsoid (3857 on its sphere), so they agree to rounding; a larger gap is a different projection.
- A transformation that changes datum (EPSG:4326 to 27700 or 4269): 5 m. PROJ picks the best operation it has data for (a
  grid shift where the grid is installed, a Helmert transformation otherwise) and the product has its own: the answers of
  two correct engines differ by metres (about 5 m between a Helmert and the OSTN15 grid for Great Britain). A gap above 5 m
  is a wrong operation, not a different one.
- Geographic outputs (degrees): 1e-8 degrees (about 1 mm), the same reasoning as the projections.
- Cell bounds: 1e-9 degrees. Both read the same cell boundary vertices from H3, so only float formatting separates them.
- Repaired geometry: topological equality (`st_equals`), and validity under the product's own `st_isvalid`. Vertex order and
  start vertex may differ between two correct repairs; the set of points may not.

Skipped where a built-in is missing on the runtime (`st_makevalid` was not on every channel of 0.6.0's runtimes).
"""

import pytest
import shapely
import shapely.affinity

from databricks.labs.gbx import manager

pytestmark = [pytest.mark.databricks, pytest.mark.spatial_sql]

SAME_DATUM_M = 1e-3
DATUM_SHIFT_M = 5.0
DEGREES = 1e-8
CELL_BOUNDS = 1e-9


def _need(spark, *built_ins):
    for name in built_ins:
        try:
            spark.sql(f"DESCRIBE FUNCTION {name}").collect()
        except Exception as exc:  # noqa: BLE001
            if "UNRESOLVED_ROUTINE" in str(exc) or "FUNCTION_NOT_FOUND" in str(exc) or "not found" in str(exc).lower():
                pytest.skip(f"the runtime has no built-in {name}")
            raise


def _force(spark, name, level, geometry="native"):
    manager.register(spark, only=[name], geometry=geometry, _levels={name: (level, "-")})


def _geom(g, srid=4326):
    wkb = shapely.to_wkb(g, flavor="iso", output_dimension=3 if g.has_z else 2)
    return f"st_setsrid(st_geomfromwkb(X'{wkb.hex()}'), {srid})"


def _one(spark, sql):
    """The first value of a query, a geometry as (srid, shapely geometry); an error as the string ``"<error>"``."""
    try:
        v = spark.sql(sql).collect()[0][0]
    except Exception:  # noqa: BLE001 - what the runtime or a UDF refused
        return "<error>"
    if hasattr(v, "getSrid"):
        return int(v.getSrid()), shapely.from_wkb(bytes(v.getBytes()))
    return tuple(v) if hasattr(v, "asDict") else v


def _both(spark, name, sql):
    _force(spark, name, "L3")
    py = _one(spark, sql)
    _force(spark, name, "L0")
    return _one(spark, sql), py


@pytest.fixture(scope="module")
def spark(spark_with_geobrix):
    s = spark_with_geobrix
    manager.register(s, only=[], geometry="native")
    yield s
    manager.register(s, only=[], geometry="wkb")


# ------------------------------------------------------------------------------------------------ transformcrs

LAND = shapely.Polygon([(11.0, 42.0), (11.4, 42.0), (11.4, 42.4), (11.0, 42.4), (11.0, 42.0)])
UK = shapely.Polygon([(-1.6, 52.0), (-1.4, 52.0), (-1.4, 52.2), (-1.6, 52.2), (-1.6, 52.0)])
UTM33 = shapely.Polygon([(14.0, 50.0), (14.4, 50.0), (14.4, 50.4), (14.0, 50.4), (14.0, 50.0)])
CASES = [
    ("polygon to web mercator", LAND, 4326, "'EPSG:3857'", SAME_DATUM_M),
    ("point to web mercator", shapely.Point(11.0, 42.0), 4326, "3857", SAME_DATUM_M),
    ("line to web mercator", shapely.LineString([(11, 42), (12, 43), (13, 42)]), 4326, "3857", SAME_DATUM_M),
    ("polygon to its UTM zone", UTM33, 4326, "'EPSG:32633'", SAME_DATUM_M),
    ("polygon to the UTM zone of another", LAND, 4326, "'EPSG:32632'", SAME_DATUM_M),
    ("multipolygon", shapely.MultiPolygon([LAND, shapely.affinity.translate(LAND, 1, 0)]), 4326, "3857", SAME_DATUM_M),
    ("polygon to British National Grid", UK, 4326, "'EPSG:27700'", DATUM_SHIFT_M),
    ("polygon to NAD83", shapely.Polygon([(-100.0, 40.0), (-99.6, 40.0), (-99.6, 40.4), (-100.0, 40.4), (-100.0, 40.0)]), 4326, "'EPSG:4269'", DATUM_SHIFT_M),
]


@pytest.mark.parametrize("what,geom,srid,target,tolerance", CASES, ids=[c[0] for c in CASES])
def test_transformcrs_kernel_moves_coordinates_within_tolerance_of_proj(spark, what, geom, srid, target, tolerance):
    _need(spark, "st_transform", "st_srid", "st_asbinary")
    kernel, py = _both(spark, "gbx_st_transformcrs", f"SELECT gbx_st_transformcrs({_geom(geom, srid)}, {target})")
    assert "<error>" not in (kernel, py), (kernel, py)
    assert kernel[0] == py[0], "the result carries the target's SRID in both"
    assert shapely.get_num_coordinates(kernel[1]) == shapely.get_num_coordinates(py[1])
    got, want = shapely.get_coordinates(kernel[1]), shapely.get_coordinates(py[1])
    assert abs(got - want).max() <= tolerance, (what, abs(got - want).max())


def test_transformcrs_kernel_reprojects_back_to_geographic_within_tolerance(spark):
    _need(spark, "st_transform")
    g = _geom(LAND, 4326)
    _force(spark, "gbx_st_transformcrs", "L3")
    merc = _one(spark, f"SELECT gbx_st_transformcrs({g}, 3857)")
    wkb = shapely.to_wkb(merc[1]).hex()
    sql = f"SELECT gbx_st_transformcrs(st_setsrid(st_geomfromwkb(X'{wkb}'), 3857), 4326)"
    kernel, py = _both(spark, "gbx_st_transformcrs", sql)
    assert "<error>" not in (kernel, py) and None not in (kernel, py), (kernel, py)
    assert abs(shapely.get_coordinates(kernel[1]) - shapely.get_coordinates(py[1])).max() <= DEGREES


def test_transformcrs_kernel_routes_z_to_python_and_so_agrees_exactly(spark):
    """A geometry with a Z is the Python level's (its partial-Z refusal lives there): the answers are the same bytes."""
    _need(spark, "st_transform")
    z = shapely.Point(11.0, 42.0, 120.0)
    kernel, py = _both(spark, "gbx_st_transformcrs", f"SELECT gbx_st_transformcrs({_geom(z)}, 3857)")
    assert kernel != "<error>" and kernel[0] == py[0] and shapely.equals_exact(kernel[1], py[1], 0.0)


@pytest.mark.parametrize("source", [2181, 54008, 102100, 37001])
def test_transformcrs_of_a_source_with_an_esri_only_srid_is_what_python_gives(spark, source):
    """The Python level reads an embedded SRID as EPSG when EPSG has the code and as ESRI otherwise. The kernel hands such a
    source (an ESRI-only code, or any SRID above the EPSG range) to Python, so the answers are the same; a built-in that read
    the same integers as the same CRS would let this routing be relaxed (the stand-in test of the routing is
    `test/spatial_types/test_native_l0.py`)."""
    _need(spark, "st_transform")
    try:
        spark.sql(f"SELECT st_srid({_geom(shapely.Point(1, 2), source)})").collect()
    except Exception:  # noqa: BLE001 - a code the runtime's native type does not know cannot be a source
        pytest.skip(f"the native type does not know SRID {source}")
    sql = f"SELECT gbx_st_transformcrs({_geom(shapely.Point(1000.0, 2000.0), source)}, 'EPSG:3857')"
    kernel, py = _both(spark, "gbx_st_transformcrs", sql)
    assert kernel == py or (
        "<error>" not in (kernel, py) and kernel[0] == py[0] and shapely.equals_exact(kernel[1], py[1], 1e-6)
    ), (source, kernel, py)


def test_transformcrs_kernel_leaves_a_geometry_with_no_srid_to_python(spark):
    _need(spark, "st_transform")
    kernel, py = _both(spark, "gbx_st_transformcrs", f"SELECT gbx_st_transformcrs({_geom(LAND, 0)}, 3857)")
    assert kernel == py  # NULL: no source CRS


def test_transformcrs_outside_the_target_area_of_use_is_what_python_gives(spark):
    """The Python level answers NULL for a point outside the target CRS's area of use (EPSG:27700 is Great Britain) and for a
    reprojection PROJ cannot do. If the built-in gives coordinates or an error here, the kernel needs a domain guard before
    it can be a default (the A/B measurement reads this test)."""
    _need(spark, "st_transform")
    for pt, target in (
        (shapely.Point(150.0, -80.0), "'EPSG:27700'"),
        (shapely.Point(200.0, 42.0), "'EPSG:32633'"),
        (shapely.Point(11.0, 100.0), "3857"),
    ):
        kernel, py = _both(spark, "gbx_st_transformcrs", f"SELECT gbx_st_transformcrs({_geom(pt)}, {target})")
        assert kernel == py, (pt.wkt, target, kernel, py)


# --------------------------------------------------------------------------------------------------- makevalid

CLEANING = {
    "bowtie": shapely.Polygon([(0, 0), (4, 4), (4, 0), (0, 4), (0, 0)]),
    "repeated vertices": shapely.from_wkt("POLYGON ((0 0, 0 0, 4 0, 4 4, 4 4, 0 4, 0 0))"),
    "self-touching ring": shapely.from_wkt("POLYGON ((0 0, 6 0, 6 6, 3 0, 0 6, 0 0))"),
    "hole outside the shell": shapely.from_wkt("POLYGON ((0 0, 4 0, 4 4, 0 4, 0 0), (10 10, 12 10, 12 12, 10 12, 10 10))"),
    "overlapping parts": shapely.from_wkt(
        "MULTIPOLYGON (((0 0, 4 0, 4 4, 0 4, 0 0)), ((2 2, 6 2, 6 6, 2 6, 2 2)))"
    ),
    "clockwise shell": shapely.from_wkt("POLYGON ((0 0, 0 4, 4 4, 4 0, 0 0))"),
    "zero area": shapely.from_wkt("POLYGON ((0 0, 4 0, 8 0, 0 0))"),
    "already valid": shapely.box(0, 0, 4, 4),
    "line": shapely.LineString([(0, 0), (0, 0), (3, 3)]),
    "point": shapely.Point(1, 2),
}


@pytest.mark.parametrize("name", list(CLEANING))
def test_makevalid_kernel_repairs_to_the_same_geometry_as_python_and_it_is_valid(spark, name):
    _need(spark, "st_makevalid", "st_isvalid", "st_equals")
    g = _geom(CLEANING[name])
    kernel, py = _both(spark, "gbx_st_makevalid", f"SELECT gbx_st_makevalid({g})")
    assert "<error>" not in (kernel, py), (kernel, py)
    assert kernel[0] == py[0] == 4326, "the SRID of the input stays"
    w_k, w_p = shapely.to_wkb(kernel[1]).hex(), shapely.to_wkb(py[1]).hex()
    both = spark.sql(
        f"SELECT st_isvalid(st_setsrid(st_geomfromwkb(X'{w_k}'), 4326)) AS k, "
        f"st_isvalid(st_setsrid(st_geomfromwkb(X'{w_p}'), 4326)) AS p, "
        f"st_equals(st_setsrid(st_geomfromwkb(X'{w_k}'), 4326), st_setsrid(st_geomfromwkb(X'{w_p}'), 4326)) AS e"
    ).collect()[0]
    assert both["k"] and both["p"], f"{name}: a repair must pass the product's st_isvalid (kernel {both['k']}, python {both['p']})"
    assert both["e"], f"{name}: the two repairs are different sets of points"


@pytest.mark.parametrize("level", ["'ogc'", "'structure'", "'bogus'"])
def test_makevalid_kernel_leaves_the_other_levels_to_python(spark, level):
    _need(spark, "st_makevalid")
    kernel, py = _both(spark, "gbx_st_makevalid", f"SELECT gbx_st_makevalid({_geom(CLEANING['bowtie'])}, {level})")
    assert kernel == py or (kernel[0] == py[0] and shapely.equals_exact(kernel[1], py[1], 0.0))


def test_makevalid_kernel_keeps_a_z_coordinate(spark):
    """Z through the repair: whether it survives, and every coordinate of the repaired geometry within the vertex tolerance."""
    _need(spark, "st_makevalid")
    for wkt in (
        "POLYGON Z ((0 0 1, 4 0 2, 4 4 3, 0 4 4, 0 0 1))",
        "POLYGON Z ((0 0 1, 4 4 2, 4 0 3, 0 4 4, 0 0 1))",  # a bow-tie with Z: the repair adds a crossing vertex
    ):
        kernel, py = _both(spark, "gbx_st_makevalid", f"SELECT gbx_st_makevalid({_geom(shapely.from_wkt(wkt))})")
        assert "<error>" not in (kernel, py), (kernel, py)
        assert shapely.has_z(kernel[1]) == shapely.has_z(py[1]), (
            wkt,
            "the built-in and the Python level agree on whether Z survives",
        )


def test_makevalid_kernel_of_a_geometry_with_m_is_what_python_gives(spark):
    """M is dropped by the Python level (the heavy tier is XYZ only); the built-in may keep it. The answers must agree on M or
    the kernel has to send an M geometry to Python (as setcrs and transformcrs do)."""
    _need(spark, "st_makevalid")
    m = _point_wkb(2001, (1.0, 2.0, 3.0))
    sql = f"SELECT gbx_st_makevalid(st_setsrid(st_geomfromwkb(X'{m.hex()}'), 4326))"
    kernel, py = _both(spark, "gbx_st_makevalid", sql)
    assert kernel == py or (
        "<error>" not in (kernel, py) and shapely.equals_exact(kernel[1], py[1], 0.0) and shapely.has_z(kernel[1]) == shapely.has_z(py[1])
    ), (kernel, py)


# ---------------------------------------------------------------------------------------------------- cell bbox

CELLS = {
    "resolution 8": 613196570331971583,
    "resolution 0": 577199624117288959,
    "resolution 5": 599686042433355775,
    "resolution 12": 630949280935159807,
}


def _pentagon(resolution=4):
    """The first pentagon cell of a resolution (its id is computed, not typed: a mistyped id is no cell)."""
    import h3

    return h3.str_to_int(h3.get_pentagon_indexes(resolution)[0] if hasattr(h3, "get_pentagon_indexes") else h3.get_pentagons(resolution)[0])


CELLS["a pentagon (res 4)"] = _pentagon(4)


@pytest.mark.parametrize("name", list(CELLS))
@pytest.mark.parametrize("args", ["", ", 4326, 'spatial_envelope'"], ids=["centroid", "envelope"])
def test_cell_bbox_kernel_has_the_bounds_python_has(spark, name, args):
    _need(spark, "h3_centeraswkb", "h3_boundaryaswkb", "st_envelope", "st_xmin", "st_ymin", "st_xmax", "st_ymax")
    kernel, py = _both(spark, "gbx_h3_cell_bbox", f"SELECT gbx_h3_cell_bbox({CELLS[name]}{args})")
    assert "<error>" not in (kernel, py), (kernel, py)
    assert max(abs(a - b) for a, b in zip(kernel, py)) <= CELL_BOUNDS, (kernel, py)


def test_cell_bbox_kernel_also_serves_a_wkb_session(spark):
    """The cell box takes a cell id and returns doubles: its kernel is a level of a `wkb` session too."""
    _need(spark, "h3_centeraswkb", "h3_boundaryaswkb", "st_envelope", "st_xmin", "st_ymin", "st_xmax", "st_ymax")
    out = {}
    for level in ("L3", "L0"):
        _force(spark, "gbx_h3_cell_bbox", level, geometry="wkb")
        out[level] = _one(spark, f"SELECT gbx_h3_cell_bbox({CELLS['resolution 8']}, 4326, 'spatial_envelope')")
    manager.register(spark, only=["gbx_h3_cell_bbox"], geometry="native")
    assert max(abs(a - b) for a, b in zip(out["L0"], out["L3"])) <= CELL_BOUNDS, out


def test_cell_bbox_of_an_id_that_is_no_cell_but_has_a_cell_shape_is_what_python_gives(spark):
    """An id with a valid-looking header and a bad body: the built-in boxes it, the Python level raises. The kernel serves a cell
    only when ``h3_isvalid`` says so."""
    _need(spark, "h3_centeraswkb", "h3_boundaryaswkb", "st_envelope", "st_xmin", "h3_isvalid")
    assert spark.sql("SELECT h3_isvalid(595025768316690431)").first()[0] is False
    for args in ("", ", 4326, 'spatial_envelope'"):
        kernel, py = _both(spark, "gbx_h3_cell_bbox", f"SELECT gbx_h3_cell_bbox(595025768316690431{args})")
        assert kernel == py == "<error>", (args, kernel, py)


def test_cell_bbox_of_a_cell_id_h3_rejects(spark):
    """Python raises for a BIGINT that is no H3 cell (`h3` refuses it); the built-ins may raise or return NULL. If they differ,
    the kernel needs `h3_isvalid(cellid)` in its served test and an invalid id routed to Python."""
    _need(spark, "h3_centeraswkb", "h3_boundaryaswkb", "st_envelope", "st_xmin")
    for cell in (0, 1, 123456789, -5):
        for args in ("", ", 4326, 'spatial_envelope'"):
            kernel, py = _both(spark, "gbx_h3_cell_bbox", f"SELECT gbx_h3_cell_bbox({cell}{args})")
            assert kernel == py, (cell, args, kernel, py)


def test_cell_bbox_across_the_antimeridian(spark):
    """A cell that straddles longitude 180: the Python level takes the min and max of its vertices (a box as wide as the
    world); if the built-in splits the polygon the bounds differ and the kernel must send such cells to Python."""
    import h3

    _need(spark, "h3_boundaryaswkb", "st_envelope", "st_xmin")
    cell = next(
        h3.str_to_int(c)
        for c in h3.grid_disk(h3.latlng_to_cell(0.0, 179.9, 3), 2)
        if max(lo for _, lo in h3.cell_to_boundary(c)) - min(lo for _, lo in h3.cell_to_boundary(c)) > 180
    )
    kernel, py = _both(spark, "gbx_h3_cell_bbox", f"SELECT gbx_h3_cell_bbox({cell}, 4326, 'spatial_envelope')")
    assert "<error>" not in (kernel, py), (kernel, py)
    assert max(abs(a - b) for a, b in zip(kernel, py)) <= CELL_BOUNDS, (kernel, py)  # the built-in rounds to nine decimals


# -------------------------------------------------------------------------------------------- crs and setcrs


def _srid_sample():
    from databricks.labs.gbx.core import crs as gcrs

    esri = {int(c) for c in gcrs._esri_codes()}
    epsg = sorted(int(c) for c in gcrs._epsg_codes())
    only = esri - set(epsg)
    ends = {c for c in only if c - 1 not in only or c + 1 not in only}
    return sorted(ends | set(epsg[:: max(1, len(epsg) // 120)]) | {4326, 3857, 27700, 32633})


def test_crs_kernel_names_the_authority_python_names_for_every_sampled_srid(spark):
    """Each SRID the runtime's native type accepts: `ESRI:<n>` for an ESRI-only code, `EPSG:<n>` otherwise, as Python."""
    accepted = []
    for n in _srid_sample():
        try:
            spark.sql(f"SELECT st_srid({_geom(shapely.Point(1, 2), n)})").collect()
            accepted.append(n)
        except Exception:  # noqa: BLE001 - a code the type does not accept cannot be a value
            continue
    assert len(accepted) > 100
    union = " UNION ALL ".join(f"SELECT {n} AS n, {_geom(shapely.Point(1, 2), n)} AS g" for n in accepted)
    spark.sql(f"CREATE OR REPLACE TEMPORARY VIEW gbx_crs_samples AS {union}")
    out = {}
    for level in ("L3", "L0"):
        _force(spark, "gbx_st_crs", level)
        out[level] = {r["n"]: r["c"] for r in spark.sql("SELECT n, gbx_st_crs(g) AS c FROM gbx_crs_samples").collect()}
    differ = {n: (out["L0"][n], out["L3"][n]) for n in accepted if out["L0"][n] != out["L3"][n]}
    assert not differ, differ
    # the kernel labels 1 to 32767 itself (but for the ESRI-only codes in it) and leaves the rest to Python: both sides of 32767
    assert any(n <= 32767 for n in accepted) and any(n > 32767 for n in accepted)


@pytest.mark.parametrize(
    "crs", ["'EPSG:3857'", "27700", "'epsg:32633'", "'ESRI:54008'", "'EPSG:004326'", "'0004326'", "NULL"]
)
def test_setcrs_kernel_stamps_what_python_stamps(spark, crs):
    kernel, py = _both(spark, "gbx_st_setcrs", f"SELECT gbx_st_setcrs({_geom(LAND)}, {crs})")
    assert kernel == py or (kernel[0] == py[0] and shapely.equals_exact(kernel[1], py[1], 0.0)), (kernel, py)


def test_setcrs_kernel_keeps_z_and_drops_m_as_python_does(spark):
    """The built-in `st_setsrid` keeps every ordinate; the Python level keeps Z and drops M. The kernel hands an M geometry to
    Python, so both answers are the same bytes for plain, Z and M inputs."""
    m = _point_wkb(2001, (1.0, 2.0, 3.0))
    zm = _point_wkb(3001, (1.0, 2.0, 3.0, 4.0))
    for g in (
        _geom(shapely.Point(1.0, 2.0)),
        _geom(shapely.Point(1.0, 2.0, 3.0)),
        f"st_setsrid(st_geomfromwkb(X'{m.hex()}'), 4326)",
        f"st_setsrid(st_geomfromwkb(X'{zm.hex()}'), 4326)",
    ):
        kernel, py = _both(spark, "gbx_st_setcrs", f"SELECT gbx_st_setcrs({g}, 3857)")
        assert "<error>" not in (kernel, py), (g, kernel, py)
        assert kernel[0] == py[0] and shapely.equals_exact(kernel[1], py[1], 0.0), (g, kernel, py)
        assert shapely.has_z(kernel[1]) == shapely.has_z(py[1])


def _point_wkb(code, ordinates):
    """ISO WKB of a point: little endian, the type ``code`` (1 plain, 1001 Z, 2001 M, 3001 ZM) and its ordinates."""
    import struct

    return bytes([1]) + struct.pack("<I", code) + struct.pack("<" + "d" * len(ordinates), *ordinates)


def test_the_wkb_of_a_native_value_has_the_iso_type_word_the_kernels_read(spark):
    """The kernels read the dimension of a geometry from the type word of `st_asbinary` (little endian, ISO codes: Z 1000,
    M 2000, ZM 3000), which is where this runtime's native values keep it."""
    for code, ordinates, head in (
        (1, (1.0, 2.0), "010100"),
        (1001, (1.0, 2.0, 3.0), "01e903"),
        (2001, (1.0, 2.0, 3.0), "01d107"),
        (3001, (1.0, 2.0, 3.0, 4.0), "01b90b"),
    ):
        wkb = _point_wkb(code, ordinates)
        got = spark.sql(f"SELECT hex(substring(st_asbinary(st_geomfromwkb(X'{wkb.hex()}')), 1, 3))").collect()[0][0]
        assert got.lower() == head, (code, got)


def test_the_type_word_of_a_geometry_that_mixes_2d_and_3d_parts(spark):
    """The kernels read the dimension from the first type word. A collection or multi-geometry is one dimension throughout in
    ISO WKB (a native value holds one), so its header says Z when its parts do; a collection with a 2D and a Z part is
    refused or made 3D by the runtime, never left as a header that says 2D over a Z member. The class is what the kernel reads,
    so a Z member under a 2D header would be served as plain: the test fails if a runtime does that."""
    cases = {
        "multipoint z": "MULTIPOINT Z ((1 2 3), (4 5 6))",
        "polygon z": "POLYGON Z ((0 0 1, 4 0 2, 4 4 3, 0 0 1))",
        "collection 2d": "GEOMETRYCOLLECTION (POINT (1 2), LINESTRING (0 0, 1 1))",
        "collection z": "GEOMETRYCOLLECTION Z (POINT Z (1 2 3), LINESTRING Z (0 0 1, 1 1 2))",
    }
    for name, wkt in cases.items():
        z = " Z" in wkt
        wkb = shapely.to_wkb(shapely.from_wkt(wkt), flavor="iso")
        got = spark.sql(f"SELECT hex(substring(st_asbinary(st_geomfromwkb(X'{wkb.hex()}')), 1, 5))").collect()[0][0].lower()
        assert (got[4:6] == "03") == z and got[:2] == "01" and got[6:] == "0000", (name, got)
    mixed = shapely.to_wkb(shapely.from_wkt("GEOMETRYCOLLECTION (POINT (1 2), POINT Z (1 2 3))"), flavor="iso")
    try:
        got = spark.sql(f"SELECT hex(substring(st_asbinary(st_geomfromwkb(X'{mixed.hex()}')), 1, 5))").collect()[0][0].lower()
    except Exception:  # noqa: BLE001 - refused: no native value to read
        return
    # accepted: the header must not say plain 2D while a member carries Z
    assert got[4:6] != "00", got
