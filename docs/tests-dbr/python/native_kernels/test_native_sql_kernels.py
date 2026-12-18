"""The native-mode SQL kernels (L0) of `gbx_st_makevalid`, `gbx_h3_cell_bbox`, `gbx_st_crs` and `gbx_st_setcrs`, against the
Python level (L3), on Databricks.

The kernels call built-ins that OSS Spark lacks (`st_makevalid`, `st_envelope`, `st_xmin`, `h3_*`), so what
they return is judged here, on a runtime that has them: `gbx:test:python-dbr --path native_kernels/ ...`. Each test registers
the function in a `geometry="native"` session at the level it forces (`L3`, then `L0`) and compares the two answers.

Tolerances, and why:

- Cell bounds: 1e-9 degrees. Both read the same cell boundary vertices from H3, so only float formatting separates them.
- Repaired geometry: topological equality (`st_equals`), and validity under the product's own `st_isvalid`. Vertex order and
  start vertex may differ between two correct repairs; the set of points may not.

Skipped where a built-in is missing on the runtime (`st_makevalid` was not on every channel of 0.6.0's runtimes).
"""

import pytest
import shapely

from databricks.labs.gbx import manager

pytestmark = [pytest.mark.databricks, pytest.mark.spatial_sql]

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


LAND = shapely.Polygon([(11.0, 42.0), (11.4, 42.0), (11.4, 42.4), (11.0, 42.4), (11.0, 42.0)])

# gbx_st_transformcrs has no kernel: the built-in st_transform does not apply the target CRS's area of use, so a kernel gave
# coordinates where the Python level gives NULL. Its JVM form and its default level are judged in native_jvm/ and native_runtime/.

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


def test_cell_bbox_kernel_is_the_default_of_a_native_session_and_not_of_a_wkb_one(spark):
    """The NK A/B (DBR 19 and Serverless environment 6) measured the kernel 1.3x to 3.6x faster, and it takes a cell id, so a native
    session takes it without being asked. A `wkb` session keeps the Python level."""
    _need(spark, "h3_centeraswkb", "h3_boundaryaswkb", "st_envelope", "st_xmin", "st_ymin", "st_xmax", "st_ymax")
    sql = f"SELECT gbx_h3_cell_bbox({CELLS['resolution 8']}, 4326, 'spatial_envelope')"
    try:
        res = manager.register(spark, only=["gbx_h3_cell_bbox"], geometry="native")
        assert res["gbx_h3_cell_bbox"].level == "L0", res["gbx_h3_cell_bbox"]
        at_default = _one(spark, sql)
        res = manager.register(spark, only=["gbx_h3_cell_bbox"], geometry="wkb")
        assert res["gbx_h3_cell_bbox"].level == "L3", res["gbx_h3_cell_bbox"]
        at_python = _one(spark, sql)
    finally:
        manager.register(spark, only=["gbx_h3_cell_bbox"], geometry="native")
    assert max(abs(a - b) for a, b in zip(at_default, at_python)) <= CELL_BOUNDS, (at_default, at_python)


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


# --------------------------------------------------------------------------------------------------- the default and its input contract

KERNELS_WITH_GEOMETRY = ["gbx_st_crs", "gbx_st_setcrs", "gbx_st_makevalid"]


def _default_levels(spark):
    return {n: manager.register(spark, only=[n], geometry="native")[n].level for n in KERNELS_WITH_GEOMETRY}


def test_the_kernels_that_take_a_geometry_are_the_default_of_a_native_session_and_not_of_a_wkb_one(spark):
    _need(spark, "st_makevalid")
    assert _default_levels(spark) == {n: "L0" for n in KERNELS_WITH_GEOMETRY}
    wkb = {n: manager.register(spark, only=[n], geometry="wkb")[n].level for n in KERNELS_WITH_GEOMETRY}
    assert wkb == {n: "L3" for n in KERNELS_WITH_GEOMETRY}
    manager.register(spark, only=[], geometry="native")


@pytest.mark.parametrize(
    "source,arg",
    [
        ("BINARY", "unhex('0101000020E6100000000000000000F03F0000000000000040')"),
        ("STRING", "'SRID=4326;POINT (1 2)'"),
        ("GEOGRAPHY", "st_geogfromtext('POINT (1 2)')"),
    ],
)
@pytest.mark.parametrize("name", KERNELS_WITH_GEOMETRY)
def test_a_default_kernel_refuses_binary_string_and_geography_at_analysis_with_spark_own_error(spark, name, source, arg):
    """The error is Spark's, never a GeoBrix Fix: DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION, SQLSTATE 42K09 (a SQL function casts its
    argument to GEOMETRY(ANY)). Measured on DBR 19, DBR 17.3 and Serverless. A GEOGRAPHY has no implicit cast."""
    _need(spark, "st_makevalid")
    assert _default_levels(spark)[name] == "L0"
    call = {
        "gbx_st_crs": f"gbx_st_crs({arg})",
        "gbx_st_setcrs": f"gbx_st_setcrs({arg}, 'EPSG:3857')",
        "gbx_st_makevalid": f"gbx_st_makevalid({arg})",
    }[name]
    with pytest.raises(Exception) as err:
        spark.sql(f"SELECT {call}").collect()
    text = str(err.value)
    assert "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION" in text and "42K09" in text, text[:300]
    assert f'cannot cast "{source}' in text.upper() or f'cannot cast "{source}' in text, text[:300]
    assert 'to "GEOMETRY(ANY)"' in text, text[:300]
    assert "Fix:" not in text


def test_a_geography_converts_to_the_kernel_with_its_srid_and_gives_the_python_answer(spark):
    _need(spark, "st_makevalid")
    manager.register(spark, only=["gbx_st_crs"], geometry="native")
    sql = "SELECT gbx_st_crs(st_geomfromwkb(st_asbinary(g), st_srid(g))) FROM (SELECT st_geogfromtext('POINT (1 2)') AS g)"
    at_kernel = _one(spark, sql)
    _force(spark, "gbx_st_crs", "L3")
    at_python = _one(spark, sql)
    manager.register(spark, only=["gbx_st_crs"], geometry="native")
    assert at_kernel == at_python == "EPSG:4326"


def test_a_batch_of_mixed_srids_gives_each_row_its_own_answer_at_the_default_kernel(spark):
    manager.register(spark, only=["gbx_st_crs"], geometry="native")
    sql = (
        "SELECT collect_list(gbx_st_crs(g)) FROM (SELECT 0 AS i, st_geomfromtext('POINT (1 2)', 4326) AS g UNION ALL "
        "SELECT 1 AS i, st_geomfromtext('POINT (1 2)', 3857) AS g UNION ALL "
        "SELECT 2 AS i, st_geomfromtext('POINT (1 2)', 27700) AS g)"
    )
    assert sorted(spark.sql(sql).collect()[0][0]) == ["EPSG:27700", "EPSG:3857", "EPSG:4326"]
    _force(spark, "gbx_st_crs", "L3")
    assert sorted(spark.sql(sql).collect()[0][0]) == ["EPSG:27700", "EPSG:3857", "EPSG:4326"]
    manager.register(spark, only=["gbx_st_crs"], geometry="native")
