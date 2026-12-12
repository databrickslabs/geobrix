"""The native JVM forms, against the Python level (L3), on Databricks.

In a `geometry="native"` session the JVM function of a geometry scalar sits behind a builder that takes every geometry form: a GEOMETRY
or GEOGRAPHY reaches the JVM as `st_asewkb(<geometry>)`, a BINARY or STRING as it is, and a geometry result comes back through
`st_geomfromewkb`, with the SRID the function's rule gives. The builder is no SQL function, so `explode(gbx_bng_polyfill(...))` is
legal. OSS PySpark 4.2 has neither `st_asewkb` nor `st_geomfromewkb`, so the answers are judged here, on a runtime that has them and
the JAR: `gbx:test:python-dbr --path native_jvm/test_native_jvm_forms.py ...`.

Each test registers the name in a native session at the level it forces (`L3`, then `L1`) and compares the two answers. The JVM
form is a default level only where the A/B measurement (`NK`, `gbx:bench:cluster --levels NK`) found it at least 1.2x faster and the
function takes no geometry; the rest are forced.

Tolerances, and why:

- Cell ids, cell arrays, strings: equal. Both levels run the same grid arithmetic on the same coordinates.
- A geometry result (a chip, a centroid, a box): the same SRID, and the same geometry after `shapely.normalize` within 1e-6 of a
  coordinate (JTS and GEOS may start a ring at another vertex; the set of points may not differ).
- `gbx_st_transformcrs`: 1e-3 m for a same-datum projection, 5 m where the datum changes (the JVM and the Python level each pick
  the PROJ operation they have data for; the same reasoning as `native_kernels`).

The JVM form must give the same answer as the Python level, so there is no known difference to pin:

- A result CRS with no integer SRID, an ESRI-only CRS or a code outside the range the SQL kernel serves: the wrapper sends the row to
  the Python level (`native_serves`), which refuses it with its Fix, or returns the ESRI code, exactly as the level does alone.
- The JVM form takes every geometry form, as the Python level does: a GEOMETRY, a GEOGRAPHY, WKB, EWKB, WKT and EWKT. The tests
  for this pin the contract. Only the three SQL kernels take a GEOMETRY alone (`native_kernels`).
- A resolution as `3`, `'3'`, `'1km'` or `'100m'`: the form passes it on as written and the JVM function reads index digits and
  size names as the Python level does.
- A raster with no CRS: both JVM companions return the box in the raster's own coordinates with no SRID, as the Python level does.
- A geometry with Z or M: the form answers as the Python level does; the rows where the JVM would differ (the chips of a tessellation)
  are the Python level's (`native_serves`). The CRS transform needs no such routing: the JVM keeps Z, drops M and reprojects a 3D
  pair as the Python level does, and a literal EPSG target leaves no Python node in the plan.
- The vertices of a box start where the Python level starts them, so the EWKB bytes are equal, not just the polygons.

Skipped where the JAR is not on the session or a built-in is missing.
"""

import io
import re

import pytest
import shapely
import shapely.affinity

from databricks.labs.gbx import manager
from databricks.labs.gbx.manager import capabilities

pytestmark = [pytest.mark.databricks, pytest.mark.spatial_sql]

SAME_DATUM_M = 1e-3
DATUM_SHIFT_M = 5.0
COORD = 1e-6
BNG = 27700
GRID = "gbx_custom_grid(0, 1000000, 0, 1000000, 2, 1000, 1000, 27700)"

# a polygon of 2.5 km by 1.5 km in Great Britain, a hole-free one, and a multipolygon of two, in EPSG:27700
POLY = shapely.box(530000.0, 180000.0, 532500.0, 181500.0)
MULTI = shapely.MultiPolygon([POLY, shapely.affinity.translate(POLY, 5000.0, 3000.0)])
LINE = shapely.LineString([(530000, 180000), (533000, 182000), (536000, 180500)])
POINT = shapely.Point(530500.0, 180500.0)


def _need(spark, *built_ins):
    for name in built_ins:
        try:
            spark.sql(f"DESCRIBE FUNCTION {name}").collect()
        except Exception as exc:  # noqa: BLE001
            if "UNRESOLVED_ROUTINE" in str(exc) or "FUNCTION_NOT_FOUND" in str(exc) or "not found" in str(exc).lower():
                pytest.skip(f"the runtime has no built-in {name}")
            raise


def _force(spark, name, level):
    """The public way to ask for a level: `register_family(level=...)` in a native session."""
    manager.register_family(spark, ("gbx_",), only=[name], level=level, geometry="native")


def _geom(g, srid=BNG):
    wkb = shapely.to_wkb(g, flavor="iso", output_dimension=3 if g.has_z else 2)
    return f"st_setsrid(st_geomfromwkb(X'{wkb.hex()}'), {srid})"


def _norm(v):
    """A value of a result in a comparable form: a geometry as (srid, normalized shapely geometry), rows and arrays recursively."""
    if hasattr(v, "getSrid"):
        return int(v.getSrid()), shapely.normalize(shapely.from_wkb(bytes(v.getBytes())))
    if hasattr(v, "asDict"):
        return tuple(_norm(x) for x in v)
    if isinstance(v, (list, tuple)):
        return [_norm(x) for x in v]
    return v


def _one(spark, sql):
    try:
        return _norm(spark.sql(sql).collect()[0][0])
    except Exception as exc:  # noqa: BLE001 - what the runtime or a UDF refused
        return f"<error: {type(exc).__name__}: {str(exc)[:3000]}>"


def _same(a, b, tolerance=COORD):
    if isinstance(a, tuple) and len(a) == 2 and isinstance(a[1], shapely.Geometry):
        return (
            isinstance(b, tuple)
            and a[0] == b[0]
            and shapely.equals_exact(a[1], b[1], tolerance)
        )
    if isinstance(a, (list, tuple)):
        return isinstance(b, (list, tuple)) and len(a) == len(b) and all(_same(x, y, tolerance) for x, y in zip(a, b))
    return a == b


def _both(spark, name, sql):
    """(the JVM form's answer, the Python level's answer) of one query."""
    _force(spark, name, "L3")
    py = _one(spark, sql)
    _force(spark, name, "L1")
    return _one(spark, sql), py


@pytest.fixture(scope="module")
def spark(spark_with_geobrix):
    s = spark_with_geobrix
    caps = capabilities.detect(s, True)
    if caps.jar is None:
        pytest.skip(f"no geobrix JAR on this session ({caps.jar_reason})")
    _need(s, "st_asewkb", "st_geomfromewkb", "st_geomfromwkb", "st_setsrid", "st_srid")
    # the custom-grid helper the SQL of these tests calls: registered here, not left to whichever module ran before
    manager.register(s, only=["gbx_custom_grid"], geometry="native")
    yield s
    manager.register(s, only=[], geometry="wkb")


def _ok(kernel, py):
    assert not (isinstance(kernel, str) and kernel.startswith("<error")), kernel
    assert not (isinstance(py, str) and py.startswith("<error")), py


# ------------------------------------------------------------------------------------------------ the BNG scalars


@pytest.mark.parametrize("srid", [BNG, 0], ids=["srid 27700", "no srid"])
@pytest.mark.parametrize("res", [3, 4])
@pytest.mark.parametrize("geom", [POLY, MULTI, LINE], ids=["polygon", "multipolygon", "line"])
@pytest.mark.parametrize("name,args", [("gbx_bng_polyfill", ""), ("gbx_bng_geomkring", ", 1"), ("gbx_bng_geomkloop", ", 1")])
def test_a_bng_array_of_a_geometry_is_what_python_gives(spark, name, args, geom, res, srid):
    jvm, py = _both(spark, name, f"SELECT array_sort({name}({_geom(geom, srid)}, {res}{args}))")
    _ok(jvm, py)
    assert jvm == py, (name, jvm[:5], py[:5])


@pytest.mark.parametrize("res", [3, 4, 5])
def test_pointascell_is_what_python_gives(spark, res):
    jvm, py = _both(spark, "gbx_bng_pointascell", f"SELECT gbx_bng_pointascell({_geom(POINT)}, {res})")
    _ok(jvm, py)
    assert jvm == py


@pytest.mark.parametrize("keep_core", ["true", "false"])
@pytest.mark.parametrize("geom", [POLY, MULTI], ids=["polygon", "multipolygon"])
def test_tessellate_gives_the_same_cells_and_chips_with_srid_27700(spark, geom, keep_core):
    jvm, py = _both(
        spark,
        "gbx_bng_tessellate",
        f"SELECT array_sort(gbx_bng_tessellate({_geom(geom)}, 3, {keep_core}), (a, b) -> IF(a.cellid < b.cellid, -1, 1))",
    )
    _ok(jvm, py)
    assert len(jvm) == len(py)
    for a, b in zip(jvm, py):
        assert a[0] == b[0] and a[1] == b[1], "the cell id and the core flag"
        if a[2] is None or b[2] is None:
            assert a[2] is b[2], "a core cell with no chip is NULL in both"
        else:
            assert a[2][0] == b[2][0] == BNG, "a chip carries the grid's SRID in both"
            assert _same(a[2], b[2]), (a[0], a[2][1].wkt, b[2][1].wkt)


def test_a_null_geometry_is_null_in_the_jvm_form(spark):
    for name, args in (("gbx_bng_polyfill", ", 3"), ("gbx_bng_pointascell", ", 3"), ("gbx_bng_tessellate", ", 3")):
        jvm, py = _both(spark, name, f"SELECT {name}(CAST(NULL AS GEOMETRY(ANY)){args})")
        assert jvm is None and py is None, (name, jvm, py)


@pytest.mark.parametrize("res", ["3", "'3'", "'1km'", "'100m'", "-3", "'-3'"])
@pytest.mark.parametrize(
    "call",
    [
        "array_sort(gbx_bng_polyfill({g}, {r}))",
        "array_sort(gbx_bng_geomkring({g}, {r}, 1))",
        "array_sort(gbx_bng_geomkloop({g}, {r}, 1))",
        "gbx_bng_pointascell({p}, {r})",
        "array_sort(transform(gbx_bng_tessellate({g}, {r}, true), c -> c.cellid))",
    ],
)
def test_every_resolution_form_the_python_level_takes_works_in_the_jvm_form(spark, call, res):
    """The form passes the resolution on as written: an INT as an INT, a size name as text."""
    name = call.split("gbx_bng_")[1].split("(")[0]
    jvm, py = _both(spark, f"gbx_bng_{name}", "SELECT " + call.format(g=_geom(POLY), p=_geom(POINT), r=res))
    _ok(jvm, py)
    assert jvm == py, (call, res)


@pytest.mark.parametrize("res", ["0", "'0'", "1", "'1'"])
@pytest.mark.parametrize(
    "call",
    [
        "array_sort(gbx_custom_polyfill({g}, {grid}, {r}))",
        "array_sort(gbx_custom_geomkring({g}, {grid}, {r}, 1))",
        "gbx_custom_pointascell({p}, {grid}, {r})",
    ],
)
def test_every_custom_grid_resolution_form_works_in_the_jvm_form(spark, call, res):
    name = call.split("gbx_custom_")[1].split("(")[0]
    sql = "SELECT " + call.format(g=_geom(POLY), p=_geom(POINT), grid=GRID, r=res)
    jvm, py = _both(spark, f"gbx_custom_{name}", sql)
    _ok(jvm, py)
    assert jvm == py, (call, res)


# ---------------------------------------------------------------------------------------------- the custom-grid scalars


@pytest.mark.parametrize("geom", [POLY, LINE], ids=["polygon", "line"])
@pytest.mark.parametrize("name,args", [("gbx_custom_polyfill", ""), ("gbx_custom_geomkring", ", 1"), ("gbx_custom_geomkloop", ", 1")])
def test_a_custom_grid_array_of_a_geometry_is_what_python_gives(spark, name, args, geom):
    jvm, py = _both(spark, name, f"SELECT array_sort({name}({_geom(geom)}, {GRID}, 0{args}))")
    _ok(jvm, py)
    assert jvm == py


def test_custom_pointascell_is_what_python_gives(spark):
    jvm, py = _both(spark, "gbx_custom_pointascell", f"SELECT gbx_custom_pointascell({_geom(POINT)}, {GRID}, 0)")
    _ok(jvm, py)
    assert jvm == py


@pytest.mark.parametrize("srid", [27700, 4326, 0])
def test_custom_centroid_has_the_srid_of_the_grid_and_the_centre_of_the_cell(spark, srid):
    """The SRID is the `srid` field of the grid argument (set in SQL: the JVM writes none); 0 leaves it unset."""
    grid = f"gbx_custom_grid(0, 1000000, 0, 1000000, 2, 1000, 1000, {srid})"
    pt = f"gbx_custom_pointascell({_geom(POINT)}, {grid}, 0)"
    jvm, py = _both(spark, "gbx_custom_centroid", f"SELECT gbx_custom_centroid({pt}, {grid})")
    _ok(jvm, py)
    assert jvm[0] == py[0] == max(srid, 0)
    assert _same(jvm, py)


# --------------------------------------------------------------------------------------------------- legacy and CRS


def test_legacyaswkb_is_binary_wkb_in_a_native_session_and_both_levels_give_the_same_bytes(spark):
    """Like every `*_aswkb` it states its format: BINARY WKB with no SRID in either mode, at the JVM level and the Python level."""
    for srid in (0, 27700, 4326):
        struct = (
            f"named_struct('typeId', 5, 'srid', {srid}, "
            "'boundaries', array(array(array(0D, 0D), array(10D, 0D), array(10D, 10D), array(0D, 10D), array(0D, 0D))), "
            "'holes', array(array(array(array(2D, 2D), array(4D, 2D), array(4D, 4D), array(2D, 4D), array(2D, 2D)))))"
        )
        sql = f"SELECT gbx_st_legacyaswkb({struct})"
        jvm, py = _both(spark, "gbx_st_legacyaswkb", sql)
        _ok(jvm, py)
        assert isinstance(jvm, (bytes, bytearray)) and bytes(jvm) == bytes(py), srid
        assert shapely.get_srid(shapely.from_wkb(bytes(jvm))) == 0
        assert spark.sql(sql).schema[0].dataType.simpleString() == "binary"


WGS = shapely.Polygon([(11.0, 42.0), (11.4, 42.0), (11.4, 42.4), (11.0, 42.4), (11.0, 42.0)])
CASES = [
    ("to web mercator", WGS, 4326, "'EPSG:3857'", SAME_DATUM_M),
    ("to web mercator by number", WGS, 4326, "'3857'", SAME_DATUM_M),
    ("to UTM", shapely.affinity.translate(WGS, 3.0, 8.0), 4326, "'EPSG:32633'", SAME_DATUM_M),  # inside the zone's area of use (12 to 18 E)
    ("to British National Grid", shapely.affinity.translate(WGS, -12.5, 10.0), 4326, "'EPSG:27700'", DATUM_SHIFT_M),
    # EPSG:4269's area of use lists its west bound (167.65) east of its east bound (-40.73): it crosses the antimeridian
    ("to NAD83, whose area of use crosses the antimeridian", shapely.box(-100.0, 40.0, -99.6, 40.4), 4326, "'EPSG:4269'", 1e-4),
]


@pytest.mark.parametrize("what,geom,srid,target,tolerance", CASES, ids=[c[0] for c in CASES])
def test_transformcrs_moves_coordinates_within_tolerance_and_carries_the_target_srid(spark, what, geom, srid, target, tolerance):
    _need(spark, "st_transform")
    jvm, py = _both(spark, "gbx_st_transformcrs", f"SELECT gbx_st_transformcrs({_geom(geom, srid)}, {target})")
    _ok(jvm, py)
    assert jvm[0] == py[0], "the SRID of the target"
    assert shapely.get_num_coordinates(jvm[1]) == shapely.get_num_coordinates(py[1])
    assert abs(shapely.get_coordinates(jvm[1]) - shapely.get_coordinates(py[1])).max() <= tolerance


@pytest.mark.parametrize(
    "point,target",
    [("POINT (150 -80)", "'EPSG:27700'"), ("POINT (200 42)", "'EPSG:32633'"), ("POINT (11 100)", "3857")],
)
def test_transformcrs_outside_the_target_area_of_use_is_null_in_the_jvm_form_as_at_the_python_level(spark, point, target):
    """The Python level answers NULL for a point outside the target's area of use. The JVM form must answer the same: a level that
    answers differently is wrong."""
    sql = f"SELECT gbx_st_transformcrs(st_geomfromtext('{point}', 4326), {target})"
    jvm, py = _both(spark, "gbx_st_transformcrs", sql)
    assert py is None, py
    assert jvm is None, jvm


def test_transformcrs_with_a_source_crs_takes_the_three_argument_form(spark):
    """A geometry with no SRID needs `source_crs`; with it the JVM function's three-argument form runs, without it NULL."""
    g = _geom(WGS, 0)
    jvm, py = _both(spark, "gbx_st_transformcrs", f"SELECT gbx_st_transformcrs({g}, 'EPSG:3857', 'EPSG:4326')")
    _ok(jvm, py)
    assert jvm[0] == py[0] and abs(shapely.get_coordinates(jvm[1]) - shapely.get_coordinates(py[1])).max() <= SAME_DATUM_M
    jvm, py = _both(spark, "gbx_st_transformcrs", f"SELECT gbx_st_transformcrs({g}, 'EPSG:3857')")
    assert jvm is None and py is None, "no source CRS anywhere: NULL on both levels"


@pytest.mark.parametrize(
    "g,target",
    [
        (shapely.box(-100.0, 40.0, -99.6, 40.4), "'EPSG:4269'"),
        (shapely.box(-150.0, 61.0, -149.6, 61.4), "'EPSG:4269'"),
        (shapely.box(170.0, 50.0, 170.4, 50.4), "'EPSG:4269'"),
    ],
    ids=["Kansas and Nebraska", "Alaska", "east of the date line"],
)
def test_transformcrs_inside_an_area_of_use_that_crosses_the_antimeridian_returns_coordinates_at_both_levels(spark, g, target):
    """NAD83 lists its west bound east of its east bound. The JVM check read that as an empty box and answered NULL for every row."""
    jvm, py = _both(spark, "gbx_st_transformcrs", f"SELECT gbx_st_transformcrs({_geom(g, 4326)}, {target})")
    _ok(jvm, py)
    assert jvm is not None and py is not None, (jvm, py)
    assert jvm[0] == py[0] == 4269
    assert shapely.get_num_coordinates(jvm[1]) == shapely.get_num_coordinates(py[1])
    assert abs(shapely.get_coordinates(jvm[1]) - shapely.get_coordinates(py[1])).max() <= 1e-4


def test_transformcrs_between_the_two_bounds_of_an_area_that_crosses_the_antimeridian_is_null_at_both_levels(spark):
    """A longitude east of the east bound (-40.73) and west of the west bound (167.65) is outside NAD83's area."""
    sql = "SELECT gbx_st_transformcrs(st_geomfromtext('POINT (100 40)', 4326), 'EPSG:4269')"
    jvm, py = _both(spark, "gbx_st_transformcrs", sql)
    assert jvm is None and py is None, (jvm, py)


@pytest.mark.parametrize(
    "target",
    [
        "'+proj=tmerc +lat_0=0 +lon_0=11 +k=0.9996 +x_0=500000 +y_0=0 +datum=WGS84 +units=m +no_defs'",
        "'OGC:CRS84'",
    ],
    ids=["proj string", "authority with no integer code"],
)
def test_transformcrs_to_a_crs_with_no_integer_srid_is_refused_as_the_python_level_refuses_it(spark, target):
    """The Python level refuses a result with no integer SRID in a native session (a Fix to register with geometry='wkb'). The form
    sends such a target to it, so the refusal is the same one, with the same Fix."""
    jvm, py = _both(spark, "gbx_st_transformcrs", f"SELECT gbx_st_transformcrs({_geom(shapely.Point(11.0, 42.0), 4326)}, {target})")
    assert isinstance(py, str) and py.startswith("<error"), "the Python level refuses: " + str(py)
    assert isinstance(jvm, str) and jvm.startswith("<error") and "wkb" in jvm and "wkb" in py, jvm


@pytest.mark.parametrize("target", ["'ESRI:54008'", "54008", "'EPSG:900913'", "'EPSG:102100'", "40000"])
def test_transformcrs_to_an_esri_or_unserved_code_is_what_python_gives(spark, target):
    """An ESRI-only code, or a code outside the range the kernel serves, is the Python level's: the answer is its answer, an ESRI
    code in the SRID included."""
    sql = f"SELECT gbx_st_transformcrs({_geom(shapely.Point(11.0, 42.0), 4326)}, {target})"
    jvm, py = _both(spark, "gbx_st_transformcrs", sql)
    assert jvm == py or (not isinstance(jvm, str) and jvm[0] == py[0] and _same(jvm, py, SAME_DATUM_M)), (target, jvm, py)


# ------------------------------------------------------------------------------------------------------ Z and M


def _iso(kind, cls, coords):
    """A little-endian ISO WKB polygon (kind 3, `coords` a list of rings) or point (kind 1) of class 0, 1000 (Z), 2000 (M), 3000 (ZM)."""
    import struct

    dims = {0: 2, 1000: 3, 2000: 3, 3000: 4}[cls]
    out = struct.pack("<BI", 1, kind + cls)
    if kind == 1:
        return out + struct.pack(f"<{dims}d", *coords)
    out += struct.pack("<I", len(coords))
    for ring in coords:
        out += struct.pack("<I", len(ring))
        for pt in ring:
            out += struct.pack(f"<{dims}d", *pt)
    return out


def _ring(cls):
    extra = {0: (), 1000: (5.0,), 2000: (5.0,), 3000: (5.0, 1.0)}[cls]
    return [
        (x, y) + extra
        for x, y in ((530000.0, 180000.0), (532500.0, 180000.0), (532500.0, 181500.0), (530000.0, 181500.0), (530000.0, 180000.0))
    ]


def _native(spark, kind, cls):
    """A native GEOMETRY value of that dimension, or a skip where the runtime's GEOMETRY cannot hold it."""
    coords = [_ring(cls)] if kind == 3 else (530500.0, 180500.0) + {0: (), 1000: (9.0,), 2000: (9.0,), 3000: (9.0, 1.0)}[cls]
    expr = f"st_setsrid(st_geomfromwkb(X'{_iso(kind, cls, coords).hex()}'), {BNG})"
    try:
        spark.sql(f"SELECT {expr}").collect()
    except Exception as exc:  # noqa: BLE001
        pytest.skip(f"this runtime's GEOMETRY cannot be made from a class {cls} WKB: {str(exc)[:120]}")
    return expr


@pytest.mark.parametrize("cls", [1000, 2000, 3000], ids=["z", "m", "zm"])
@pytest.mark.parametrize(
    "call",
    [
        "array_sort(gbx_bng_polyfill({g}, 3))",
        "array_sort(gbx_bng_geomkring({g}, 3, 1))",
        "array_sort(gbx_bng_geomkloop({g}, 3, 1))",
        "gbx_bng_pointascell({p}, 3)",
        "array_sort(transform(gbx_bng_tessellate({g}, 3, true), c -> struct(c.cellid, c.core, st_asewkb(c.chip))))",
        "array_sort(gbx_custom_polyfill({g}, " + GRID + ", 0))",
        "array_sort(gbx_custom_geomkring({g}, " + GRID + ", 0, 1))",
        "gbx_custom_pointascell({p}, " + GRID + ", 0)",
    ],
)
def test_a_geometry_with_z_or_m_gives_the_python_levels_answer(spark, call, cls):
    name = "gbx_" + call.split("gbx_")[1].split("(")[0]
    sql = "SELECT " + call.format(g=_native(spark, 3, cls), p=_native(spark, 1, cls))
    jvm, py = _both(spark, name, sql)
    assert jvm == py or (not isinstance(jvm, str) and not isinstance(py, str) and _same(jvm, py)), (name, cls, jvm, py)


@pytest.mark.parametrize("cls", [0, 1000, 2000, 3000], ids=["xy", "z", "m", "zm"])
def test_transformcrs_of_a_geometry_with_z_or_m_is_the_python_levels(spark, cls):
    """The JVM form answers every dimension itself (no routing): it keeps a Z, drops an M and gives the Python level's coordinates."""
    sql = f"SELECT gbx_st_transformcrs({_native(spark, 3, cls)}, 'EPSG:3857', 'EPSG:27700')"
    jvm, py = _both(spark, "gbx_st_transformcrs", sql)
    _ok(jvm, py)
    assert jvm == py or (not isinstance(jvm, str) and not isinstance(py, str) and _same(jvm, py, SAME_DATUM_M)), (cls, jvm, py)


def _lonlat(spark, cls, srid):
    """A native GEOMETRY polygon in degrees of the class (0, 1000, 2000, 3000), or a skip where the runtime cannot make it."""
    extra = {0: (), 1000: (100.0,), 2000: (1.0,), 3000: (100.0, 1.0)}[cls]
    ring = [(x, y) + extra for x, y in ((13.0, 47.0), (15.0, 47.0), (15.0, 48.0), (13.0, 48.0), (13.0, 47.0))]
    expr = f"st_setsrid(st_geomfromwkb(X'{_iso(3, cls, [ring]).hex()}'), {srid})"
    try:
        spark.sql(f"SELECT {expr}").collect()
    except Exception as exc:  # noqa: BLE001
        pytest.skip(f"this runtime's GEOMETRY cannot be made from a class {cls} WKB: {str(exc)[:120]}")
    return expr


@pytest.mark.parametrize("cls", [0, 1000, 2000, 3000], ids=["xy", "z", "m", "zm"])
@pytest.mark.parametrize(
    "source,target,tolerance",
    [
        (4326, "'EPSG:32633'", SAME_DATUM_M),  # 2D CRS to 2D CRS
        (4326, "'EPSG:4978'", SAME_DATUM_M),  # to a geocentric CRS: Z moves X and Y
        (4979, "'EPSG:4978'", SAME_DATUM_M),  # 3D to 3D
        (4979, "'EPSG:32633'", SAME_DATUM_M),
    ],
)
def test_transformcrs_over_a_3d_pair_is_the_python_levels_for_each_dimension(spark, cls, source, target, tolerance):
    sql = f"SELECT gbx_st_transformcrs({_lonlat(spark, cls, source)}, {target})"
    jvm, py = _both(spark, "gbx_st_transformcrs", sql)
    _ok(jvm, py)
    assert jvm == py or (not isinstance(jvm, str) and not isinstance(py, str) and jvm[0] == py[0] and _same(jvm, py, tolerance)), (
        cls,
        source,
        target,
        jvm,
        py,
    )


def _plan(spark, sql):
    """The optimized logical plan text of a query."""
    text = "\n".join(r[0] for r in spark.sql("EXPLAIN EXTENDED " + sql).collect())
    return text.split("== Optimized Logical Plan ==")[1].split("== Physical Plan ==")[0]


_PYTHON_NODE = ("ArrowEvalPython", "BatchEvalPython", "PythonUDF", "gbx__l3_st_transformcrs")


def test_transformcrs_with_a_literal_epsg_target_runs_no_python_node_and_parses_once(spark):
    """The routing of the form folds away for a literal EPSG target: no CASE and no Python node in the plan, one geometry built per row."""
    _force(spark, "gbx_st_transformcrs", "L1")
    plan = _plan(spark, "SELECT gbx_st_transformcrs(st_setsrid(st_point(CAST(id AS DOUBLE), 47.0), 4326), 'EPSG:32633') AS g FROM range(10)")
    assert not any(n in plan for n in _PYTHON_NODE), plan
    assert "CASE WHEN" not in plan.upper(), plan
    assert len(re.findall(r"(?i)st_?point", plan)) == 1, plan


def test_transformcrs_with_a_target_column_keeps_its_routing_and_still_parses_once(spark):
    _force(spark, "gbx_st_transformcrs", "L1")
    plan = _plan(
        spark,
        "SELECT gbx_st_transformcrs(st_setsrid(st_point(CAST(id AS DOUBLE), 47.0), 4326), CONCAT('EPSG:', CAST(32633 + id AS STRING))) AS g FROM range(10)",
    )
    assert any(n in plan for n in _PYTHON_NODE), plan
    assert len(re.findall(r"(?i)st_?point", plan)) == 1, plan


def test_transformcrs_in_a_wkb_session_runs_the_jvm_with_no_python_node_and_gives_the_python_levels_z_and_m(spark):
    """In `wkb` mode the JVM function is the default level: BINARY in, BINARY out, no routing, no Python node."""
    import shapely

    manager.register(spark, only=["gbx_st_transformcrs"], geometry="wkb")
    plan = _plan(spark, "SELECT gbx_st_transformcrs(st_asbinary(st_setsrid(st_point(CAST(id AS DOUBLE), 47.0), 4326)), 'EPSG:32633') AS g FROM range(10)")
    assert not any(n in plan for n in _PYTHON_NODE), plan
    for cls in (1000, 2000, 3000):
        ring = [(x, y) + {1000: (5.0,), 2000: (5.0,), 3000: (5.0, 1.0)}[cls] for x, y in ((13.0, 47.0), (15.0, 47.0), (15.0, 48.0), (13.0, 47.0))]
        iso = _iso(3, cls, [ring])
        sql = f"SELECT gbx_st_transformcrs(X'{iso.hex()}', 'EPSG:32633', 'EPSG:4326') AS g"
        out = {}
        for level in ("L3", "L1"):
            manager.register_family(spark, ("gbx_",), only=["gbx_st_transformcrs"], level=level, geometry="wkb")
            out[level] = bytes(spark.sql(sql).collect()[0][0])
        a, b = (shapely.from_wkb(out[k]) for k in ("L1", "L3"))
        assert a.has_z == b.has_z and shapely.equals_exact(a, b, SAME_DATUM_M), (cls, a.wkt, b.wkt)


def test_tessellate_keeps_its_dimension_guard_and_so_its_python_node_in_the_plan(spark):
    """The chips of a tessellation keep a Z or M only at the Python level, so the form still routes on the geometry's dimension: the
    plan holds the Python node, which Spark runs for every row (its argument is NULL for a row the JVM answers), and the geometry
    is built once."""
    _force(spark, "gbx_bng_tessellate", "L1")
    plan = _plan(
        spark,
        "SELECT gbx_bng_tessellate(st_setsrid(st_point(CAST(id AS DOUBLE) + 530000.0, 180000.0), 27700), 3, true) AS c FROM range(10)",
    )
    assert any(n in plan for n in ("ArrowEvalPython", "BatchEvalPython", "PythonUDF", "gbx__l3_bng_tessellate")), plan
    assert len(re.findall(r"(?i)st_?point", plan)) == 1, plan


def test_transformcrs_of_a_source_srid_that_is_esri_only_is_the_python_levels(spark):
    """The embedded SRID reaches the JVM in the EWKB header; the JVM reads it as the Python level does (EPSG where EPSG has the code,
    else ESRI). 54008 and 102100 are ESRI-only codes."""
    for source in (54008, 102100):
        sql = f"SELECT gbx_st_transformcrs({_geom(shapely.Point(1000000.0, 2000000.0), source)}, 'EPSG:3857')"
        jvm, py = _both(spark, "gbx_st_transformcrs", sql)
        assert jvm == py or (not isinstance(jvm, str) and not isinstance(py, str) and _same(jvm, py, SAME_DATUM_M)), (source, jvm, py)


@pytest.mark.parametrize("cls", [0, 1000])
def test_legacyaswkb_keeps_z_as_the_python_level_does(spark, cls):
    pts = [(0.0, 0.0), (10.0, 0.0), (10.0, 10.0), (0.0, 10.0), (0.0, 0.0)]
    if cls:
        pts = [(x, y, 5.0 + (i % 4)) for i, (x, y) in enumerate(pts)]
    ring = "array(" + ", ".join("array(" + ", ".join(f"{v}D" for v in p) + ")" for p in pts) + ")"
    struct = f"named_struct('typeId', 5, 'srid', 27700, 'boundaries', array({ring}), 'holes', array(array()))"
    jvm, py = _both(spark, "gbx_st_legacyaswkb", f"SELECT gbx_st_legacyaswkb({struct})")
    _ok(jvm, py)
    assert bytes(jvm) == bytes(py)


# ------------------------------------------------------------------------------------------------------ chips at the default level

BOX_A = shapely.box(530000.0, 180000.0, 532500.0, 181500.0)
BOX_B = shapely.box(531000.0, 180500.0, 533500.0, 182000.0)


def _force_default_level(spark, name):
    """The level a native session registers for `name` with no level forced."""
    return manager.register(spark, only=[name], geometry="native")[name].level


def _chip_pairs(spark):
    """A table of the chips two overlapping polygons share, as `gbx_bng_tessellate` makes them in a native session: a struct whose `chip`
    is a GEOMETRY."""
    a, b = _geom(BOX_A), _geom(BOX_B)
    manager.register(spark, only=["gbx_bng_tessellate"], geometry="native", _levels={"gbx_bng_tessellate": ("L3", "-")})
    spark.sql(
        f"CREATE OR REPLACE TEMPORARY VIEW gbx_chip_pairs AS "
        f"SELECT a.cellid AS cellid, named_struct('cellid', a.cellid, 'core', a.core, 'chip', a.chip) AS l, "
        f"named_struct('cellid', b.cellid, 'core', b.core, 'chip', b.chip) AS r FROM "
        f"(SELECT inline(gbx_bng_tessellate({a}, 3, true))) a JOIN (SELECT inline(gbx_bng_tessellate({b}, 3, true))) b "
        f"ON a.cellid = b.cellid"
    )


def _chip_rows(value):
    """The rows of `collect_list(struct(cellid, f(l, r)))` as comparable tuples: (cell, core, srid, normalized chip geometry)."""
    out = []
    for cell, r in value:
        chip = r[2]
        out.append((cell, r[0], r[1], None if chip is None else (chip[0], shapely.to_wkb(chip[1]))))
    return out


@pytest.mark.parametrize("name", ["gbx_bng_cellunion", "gbx_bng_cellintersection"])
def test_a_native_chip_chain_is_the_jvm_form_by_default_and_the_python_level_when_forced_and_both_equal_wkb_mode(spark, name):
    """tessellate, then the chip function. The native default is the JVM form (2.9x to 4.1x), which takes GEOMETRY chips; the Python
    level takes a chip in any form and is used when forced. Each answers as the wkb-mode function does on the same chips."""
    _chip_pairs(spark)
    sql = f"SELECT array_sort(collect_list(struct(cellid, {name}(l, r))), (x, y) -> IF(x.cellid < y.cellid, -1, IF(x.cellid > y.cellid, 1, 0))) FROM gbx_chip_pairs"
    res = manager.register(spark, only=[name], geometry="native")
    assert res[name].level == "L1", "the native default is the JVM form on dedicated compute with the JAR"
    default = _one(spark, sql)
    _force(spark, name, "L3")
    forced = _one(spark, sql)
    for what in (default, forced):
        assert not (isinstance(what, str) and what.startswith("<error")), what
    assert len(default) == len(forced) > 0
    assert _chip_rows(default) == _chip_rows(forced)
    # the wkb-mode function on the same chips (bytes in the chip field)
    manager.register(spark, only=["gbx_bng_tessellate", name], geometry="wkb")
    a, b = _geom(BOX_A), _geom(BOX_B)
    wkb_chain = (
        f"SELECT array_sort(collect_list(struct(x.cellid, {name}("
        "named_struct('cellid', x.cellid, 'core', x.acore, 'chip', x.achip), "
        "named_struct('cellid', x.cellid, 'core', x.bcore, 'chip', x.bchip)))), "
        "(p, q) -> IF(p.cellid < q.cellid, -1, IF(p.cellid > q.cellid, 1, 0))) FROM "
        "(SELECT a.cellid AS cellid, a.core AS acore, a.chip AS achip, b.core AS bcore, b.chip AS bchip FROM "
        f"(SELECT inline(gbx_bng_tessellate(st_asbinary({a}), 3, true))) a JOIN "
        f"(SELECT inline(gbx_bng_tessellate(st_asbinary({b}), 3, true))) b ON a.cellid = b.cellid) x"
    )
    reference = {cell: r for cell, r in spark.sql(wkb_chain).collect()[0][0]}
    got = {cell: (core, chip) for cell, _, core, chip in _chip_rows(default)}
    assert set(got) == set(reference), "the same cells"
    for cell, (core, chip) in got.items():
        want_core, want_chip = reference[cell][1], reference[cell][2]
        assert core == want_core, cell
        if want_chip is None:
            assert chip is None, cell
        else:
            assert chip[0] == BNG, "the grid's SRID on a native chip"
            assert shapely.equals_exact(
                shapely.normalize(shapely.from_wkb(chip[1])),
                shapely.normalize(shapely.from_wkb(bytes(want_chip))),
                COORD,
            ), cell


def test_a_binary_chip_works_in_a_native_session_at_both_levels_and_gives_the_native_chips_answer(spark):
    """A native session reading a table a wkb-mode session wrote passes BINARY chips. The JVM default takes them as it is (a chip with
    a GEOMETRY field goes through `st_asewkb`), so both levels give the answer they give for native chips."""
    _chip_pairs(spark)
    manager.register(spark, only=["gbx_bng_cellunion"], geometry="native")
    assert _force_default_level(spark, "gbx_bng_cellunion") == "L1"
    native = "SELECT array_sort(collect_list(struct(cellid, gbx_bng_cellunion(l, r))), (x, y) -> IF(x.cellid < y.cellid, -1, IF(x.cellid > y.cellid, 1, 0))) FROM gbx_chip_pairs"
    binary = (
        "SELECT array_sort(collect_list(struct(cellid, gbx_bng_cellunion("
        "named_struct('cellid', l.cellid, 'core', l.core, 'chip', st_asbinary(l.chip)), "
        "named_struct('cellid', r.cellid, 'core', r.core, 'chip', st_asbinary(r.chip))))), "
        "(x, y) -> IF(x.cellid < y.cellid, -1, IF(x.cellid > y.cellid, 1, 0))) FROM gbx_chip_pairs"
    )
    want = _one(spark, native)
    at_jvm = _one(spark, binary)
    _force(spark, "gbx_bng_cellunion", "L3")
    at_python = _one(spark, binary)
    manager.register(spark, only=["gbx_bng_cellunion"], geometry="native")  # the default again: the JVM form
    for got in (at_jvm, at_python):
        assert not (isinstance(got, str) and got.startswith("<error")), got
        assert _chip_rows(got) == _chip_rows(want)


def test_the_chip_twins_run_in_python_on_native_chips(spark):
    """`_agg` (a SQL function cannot wrap an aggregate) and `_array` have no JVM level: a native session runs them at the Python level."""
    _chip_pairs(spark)
    res = manager.register(spark, only=["gbx_bng_cellunion_agg", "gbx_bng_cellunion_array", "gbx_bng_cellintersection_array"], geometry="native")
    assert {c.level for c in res.values()} == {"L3"}
    out = spark.sql("SELECT gbx_bng_cellunion_array(array(l, r)) AS u FROM gbx_chip_pairs LIMIT 1").collect()[0]["u"]
    assert out is not None and out.getSrid() == BNG  # the union is one native geometry
    agg = spark.sql("SELECT cellid, gbx_bng_cellunion_agg(l) AS u FROM gbx_chip_pairs GROUP BY cellid LIMIT 1").collect()[0]
    assert agg["u"] is not None


# ------------------------------------------------------------------------------------------------------- the contract


SOURCES = {
    "GEOMETRY": lambda g, srid: _geom(g, srid),
    "BINARY WKB": lambda g, srid: f"X'{shapely.to_wkb(g, flavor='iso').hex()}'",
    "BINARY EWKB": lambda g, srid: f"st_asewkb({_geom(g, srid)})",
    "STRING WKT": lambda g, srid: f"'{g.wkt}'",
    "STRING EWKT": lambda g, srid: f"'SRID={srid};{g.wkt}'",
}


@pytest.mark.parametrize("source", list(SOURCES))
@pytest.mark.parametrize(
    "name,call",
    [
        ("gbx_bng_polyfill", "array_sort(gbx_bng_polyfill({g}, 3))"),
        ("gbx_bng_pointascell", "gbx_bng_pointascell({g}, 3)"),
        ("gbx_bng_tessellate", "array_sort(transform(gbx_bng_tessellate({g}, 3, true), c -> c.cellid))"),
        ("gbx_custom_polyfill", "array_sort(gbx_custom_polyfill({g}, " + GRID + ", 0))"),
    ],
)
def test_a_jvm_form_takes_every_geometry_form_and_gives_the_answer_the_geometry_gives(spark, name, call, source):
    """The JVM default takes a GEOMETRY, WKB, EWKB, WKT and EWKT, as the Python level does: the form wraps a GEOMETRY for the JVM and
    passes a BINARY or STRING as it is. Each form gives the cells the GEOMETRY gives, at the JVM level and at the Python level."""
    g = POINT if name == "gbx_bng_pointascell" else POLY
    reference, _ = _both(spark, name, "SELECT " + call.format(g=SOURCES["GEOMETRY"](g, BNG)))
    _ok(reference, reference)
    jvm, py = _both(spark, name, "SELECT " + call.format(g=SOURCES[source](g, BNG)))
    _ok(jvm, py)
    assert jvm == py == reference, (source, jvm[:5], py[:5], reference[:5])


def test_transformcrs_takes_a_geography_and_every_other_form_and_gives_the_geometrys_answer(spark):
    _need(spark, "st_geogfromtext", "st_transform")
    point = shapely.Point(11.0, 42.0)
    sources = {
        "GEOMETRY": _geom(point, 4326),
        "GEOGRAPHY": "st_geogfromtext('POINT (11 42)')",
        "BINARY EWKB": f"st_asewkb({_geom(point, 4326)})",
        "STRING EWKT": "'SRID=4326;POINT (11 42)'",
    }
    reference, _ = _both(spark, "gbx_st_transformcrs", f"SELECT gbx_st_transformcrs({sources['GEOMETRY']}, 'EPSG:3857')")
    _ok(reference, reference)
    for label, arg in sources.items():
        jvm, py = _both(spark, "gbx_st_transformcrs", f"SELECT gbx_st_transformcrs({arg}, 'EPSG:3857')")
        _ok(jvm, py)
        for got in (jvm, py):
            assert got[0] == 3857 and _same(got, reference, SAME_DATUM_M), (label, got, reference)
    # a plain WKB or WKT has no SRID: the source CRS names it, as at the Python level
    for label, arg in (("BINARY WKB", f"X'{shapely.to_wkb(point, flavor='iso').hex()}'"), ("STRING WKT", "'POINT (11 42)'")):
        jvm, py = _both(spark, "gbx_st_transformcrs", f"SELECT gbx_st_transformcrs({arg}, 'EPSG:3857', 'EPSG:4326')")
        _ok(jvm, py)
        for got in (jvm, py):
            assert got[0] == 3857 and _same(got, reference, SAME_DATUM_M), (label, got, reference)
        jvm, py = _both(spark, "gbx_st_transformcrs", f"SELECT gbx_st_transformcrs({arg}, 'EPSG:3857')")
        assert jvm is None and py is None, (label, "no source CRS anywhere: NULL at both levels")


# ------------------------------------------------------------------------------------ the array results in a generator

EXPLODED = [
    ("gbx_bng_polyfill", "gbx_bng_polyfill({g}, 3)"),
    ("gbx_bng_geomkring", "gbx_bng_geomkring({g}, 3, 1)"),
    ("gbx_bng_geomkloop", "gbx_bng_geomkloop({g}, 3, 1)"),
    ("gbx_bng_tessellate", "gbx_bng_tessellate({g}, 3, true)"),
    ("gbx_custom_polyfill", "gbx_custom_polyfill({g}, " + GRID + ", 0)"),
    ("gbx_custom_geomkring", "gbx_custom_geomkring({g}, " + GRID + ", 0, 1)"),
    ("gbx_custom_geomkloop", "gbx_custom_geomkloop({g}, " + GRID + ", 0, 1)"),
]


def _rows(spark, sql):
    """The first column of every row of `sql`, comparable and in cell order."""
    try:
        out = [_norm(r[0]) for r in spark.sql(sql).collect()]
    except Exception as exc:  # noqa: BLE001
        return f"<error: {type(exc).__name__}: {str(exc)[:3000]}>"
    return sorted(out, key=lambda v: repr(v[0] if isinstance(v, tuple) else v))


@pytest.mark.parametrize("name,call", EXPLODED, ids=[e[0] for e in EXPLODED])
def test_an_array_result_explodes_at_the_jvm_default_as_it_does_at_the_python_level(spark, name, call):
    """The canonical `explode(gbx_bng_polyfill(g, r))` and `LATERAL VIEW explode(...)`. The JVM form is a builder, not a SQL function,
    so Spark accepts it in a generator (a SQL function there is `UNSUPPORTED_SQL_UDF_USAGE`). Every array-returning JVM default."""
    g = _geom(POLY)
    spark.sql(f"CREATE OR REPLACE TEMPORARY VIEW gbx_explode_shapes AS SELECT {g} AS g")
    shapes = {
        "select": f"SELECT explode({call.format(g=g)}) AS c",
        "lateral view": "SELECT t.c FROM gbx_explode_shapes LATERAL VIEW explode(" + call.format(g="g") + ") t AS c",
    }
    answers = {}
    for level in ("L1", "L3"):
        res = manager.register_family(spark, ("gbx_",), only=[name], level=level, geometry="native")
        assert res[name].level == level
        for label, sql in shapes.items():
            answers[level, label] = _rows(spark, sql)
            assert not isinstance(answers[level, label], str), (level, label, answers[level, label])
    manager.register(spark, only=[name], geometry="native")
    reference = answers["L3", "select"]
    assert reference, "the polygon has cells"
    for key, rows in answers.items():
        assert len(rows) == len(reference) and _same(rows, reference), key


@pytest.mark.parametrize("name,call", EXPLODED, ids=[e[0] for e in EXPLODED])
def test_an_array_result_of_a_column_explodes_per_row_at_the_jvm_default(spark, name, call):
    """The same through a table: `explode` over a column gives the rows of every input row."""
    spark.sql(
        f"CREATE OR REPLACE TEMPORARY VIEW gbx_explode_rows AS SELECT 1 AS id, {_geom(POLY)} AS g UNION ALL SELECT 2 AS id, {_geom(MULTI)} AS g"
    )
    res = manager.register(spark, only=[name], geometry="native")
    assert res[name].level == "L1"
    sql = "SELECT id, " + ("explode(" + call.format(g="g") + ") AS c") + " FROM gbx_explode_rows"
    rows = spark.sql(sql).collect()
    by_id = {}
    for r in rows:
        by_id.setdefault(r["id"], []).append(r["c"])
    assert set(by_id) == {1, 2} and all(by_id.values()), {k: len(v) for k, v in by_id.items()}


MEASURED_JVM_DEFAULTS = [
    "gbx_bng_pointascell",
    "gbx_bng_polyfill",
    "gbx_bng_geomkring",
    "gbx_bng_geomkloop",
    "gbx_bng_tessellate",
    "gbx_bng_cellunion",
    "gbx_bng_cellintersection",
    "gbx_custom_pointascell",
    "gbx_custom_polyfill",
    "gbx_custom_geomkring",
    "gbx_custom_geomkloop",
    "gbx_st_transformcrs",
    "gbx_rst_boundingbox",
    "gbx_custom_centroid",
]


def test_a_native_session_takes_the_jvm_form_by_default_where_it_was_measured_faster(spark):
    """The NK A/B on DBR 19 with the JAR: 12 forms that take a geometry or a chip (2.3x to 17x), the custom-grid centroid (8x to 33x)
    and the raster box (1.26x and 1.35x). The wkb-mode JVM default of `gbx_st_legacyaswkb` and `gbx_bng_centroid` stays."""
    for name in MEASURED_JVM_DEFAULTS + ["gbx_st_legacyaswkb", "gbx_bng_centroid"]:
        res = manager.register(spark, only=[name], geometry="native")
        assert res[name].level == "L1", (name, res[name])


def test_a_wkb_session_keeps_the_jvm_level_it_always_had_and_takes_wkb(spark):
    wkb = shapely.to_wkb(POLY).hex()
    res = manager.register(spark, only=["gbx_bng_polyfill"], geometry="wkb")
    assert res["gbx_bng_polyfill"].level == "L1"
    assert spark.sql(f"SELECT size(gbx_bng_polyfill(X'{wkb}', 3))").collect()[0][0] > 0
    manager.register(spark, only=[], geometry="native")


# ------------------------------------------------------------------------------------------------------ the raster box


def _tile_bytes(crs, west=500000.0, north=5500000.0, step=100.0, size=10, transform=None):
    """A GeoTIFF of `size` x `size` pixels in `crs` (a string rasterio reads, or None), as bytes; `transform` (an Affine) replaces the
    north-up one made from `west`, `north` and `step`."""
    import numpy as np
    import rasterio
    from rasterio.transform import from_origin

    buf = io.BytesIO()
    with rasterio.MemoryFile() as mem:
        kw = dict(driver="GTiff", height=size, width=size, count=1, dtype="uint8", transform=transform or from_origin(west, north, step, step))
        if crs is not None:
            kw["crs"] = crs
        with mem.open(**kw) as dst:
            dst.write(np.ones((1, size, size), dtype="uint8"))
        buf.write(mem.read())
    return buf.getvalue()


BOX_CASES = [
    ("EPSG:32633", 500000.0, 5500000.0, 100.0, 32633),
    ("EPSG:4326", 10.0, 50.0, 0.1, 4326),
    ("EPSG:27700", 530000.0, 180000.0, 100.0, 27700),
    ("ESRI:54008", -1000000.0, 5000000.0, 1000.0, 54008),
]


@pytest.mark.parametrize("crs,west,north,step,srid", BOX_CASES, ids=[c[0] for c in BOX_CASES])
def test_boundingbox_has_the_srid_of_the_raster(spark, crs, west, north, step, srid):
    """The JVM function writes plain WKB in the raster's CRS; the native companion writes EWKB with the raster's authority code
    (EPSG, or ESRI where the CRS is an ESRI one), which is what the Python level reads (`authority_srid_of`)."""
    data = _tile_bytes(crs, west, north, step)
    hexed = data.hex()
    sql = f"SELECT gbx_rst_boundingbox(gbx_rst_fromcontent(X'{hexed}', 'GTiff'))"
    manager.register(spark, only=["gbx_rst_fromcontent"], geometry="native")
    jvm, py = _both(spark, "gbx_rst_boundingbox", sql)
    _ok(jvm, py)
    assert jvm[0] == py[0] == srid, (crs, jvm[0], py[0])
    assert _same(jvm, py)


def test_boundingbox_of_a_raster_with_no_crs_is_the_box_with_srid_0_at_both_levels(spark):
    """No CRS: the Python level gives the box in the raster's coordinates with SRID 0, and so does the native companion. (The plain
    companion of a wkb session answers NULL, as it always has; the next test holds its bytes.)"""
    data = _tile_bytes(None, 10.0, 50.0, 0.1)
    sql = f"SELECT gbx_rst_boundingbox(gbx_rst_fromcontent(X'{data.hex()}', 'GTiff'))"
    manager.register(spark, only=["gbx_rst_fromcontent"], geometry="native")
    jvm, py = _both(spark, "gbx_rst_boundingbox", sql)
    _ok(jvm, py)
    assert jvm[0] == py[0] == 0
    assert _same(jvm, py)


CUSTOM_CRS = "+proj=tmerc +lat_0=0 +lon_0=3 +k=1 +x_0=0 +y_0=0 +ellps=GRS80 +units=m"
NO_SRID_TEXT = (
    "gbx_rst_boundingbox: the result has a CRS with no integer SRID, which a native GEOMETRY cannot carry. "
    'Fix: register with geometry="wkb" to keep a CRS without an SRID.'
)


def test_boundingbox_of_a_raster_whose_crs_has_no_integer_srid_is_refused_with_one_text_at_both_levels(spark):
    """A native GEOMETRY cannot carry a CRS with no EPSG or ESRI code, and GeoBrix does not drop it: the JVM companion raises the
    Python level's text word for word. A wkb session keeps the plain WKB it always gave."""
    sql = f"SELECT gbx_rst_boundingbox(gbx_rst_fromcontent(X'{_tile_bytes(CUSTOM_CRS, 1000.0, 2000.0, 10.0).hex()}', 'GTiff'))"
    manager.register(spark, only=["gbx_rst_fromcontent"], geometry="native")
    for level in ("L3", "L1"):
        _force(spark, "gbx_rst_boundingbox", level)
        with pytest.raises(Exception) as err:
            spark.sql(sql).collect()
        assert NO_SRID_TEXT in str(err.value), (level, str(err.value)[:600])
    manager.register(spark, only=["gbx_rst_fromcontent", "gbx_rst_boundingbox"], geometry="wkb")
    plain = spark.sql(sql).collect()[0][0]
    assert plain is not None and shapely.get_srid(shapely.from_wkb(bytes(plain))) == 0
    manager.register(spark, only=["gbx_rst_boundingbox"], geometry="native")


def test_a_batch_of_mixed_srids_gives_each_row_its_own_answer_at_the_default_jvm_form(spark):
    """The SRID is read per row: one batch holds a WGS84 and a web mercator point."""
    sql = (
        "SELECT collect_list(st_srid(gbx_st_transformcrs(g, 'EPSG:27700'))) AS srids, "
        "collect_list(st_asbinary(gbx_st_transformcrs(g, 'EPSG:27700'))) AS wkbs FROM ("
        "SELECT 0 AS i, st_geomfromtext('POINT (-0.1276 51.5072)', 4326) AS g UNION ALL "
        "SELECT 1 AS i, st_geomfromtext('POINT (-14204 6711542)', 3857) AS g)"
    )
    assert _force_default_level(spark, "gbx_st_transformcrs") == "L1"
    jvm = spark.sql(sql).collect()[0]
    _force(spark, "gbx_st_transformcrs", "L3")
    py = spark.sql(sql).collect()[0]
    manager.register(spark, only=["gbx_st_transformcrs"], geometry="native")
    assert list(jvm["srids"]) == list(py["srids"]) == [27700, 27700]
    for a, b in zip(jvm["wkbs"], py["wkbs"]):
        assert shapely.equals_exact(shapely.from_wkb(bytes(a)), shapely.from_wkb(bytes(b)), 1e-3)


ORIENTATIONS = {
    "north-up": (100, 0, 500000, 0, -100, 5500000),
    "south-up": (100, 0, 500000, 0, 100, 5499000),
    "east-west-flipped": (-100, 0, 501000, 0, -100, 5500000),
    "flipped-both-ways": (-100, 0, 501000, 0, 100, 5499000),
    "rotated": (100, 20, 500000, 30, -100, 5500000),
}


@pytest.mark.parametrize("crs", ["EPSG:32633", "ESRI:54008", None], ids=["epsg", "esri", "no-crs"])
@pytest.mark.parametrize("coeffs", list(ORIENTATIONS.values()), ids=list(ORIENTATIONS))
def test_boundingbox_writes_one_canonical_ring_at_every_level_for_every_orientation(spark, crs, coeffs):
    """The normalized box, from the lower right corner, counter-clockwise, whether the raster is north-up, south-up, flipped, rotated or
    has no CRS: the JVM's bytes are the Python level's, in a native session (EWKB) and in a wkb session (plain WKB)."""
    from rasterio.transform import Affine

    data = _tile_bytes(crs, transform=Affine(*coeffs))
    inner = f"gbx_rst_fromcontent(X'{data.hex()}', 'GTiff')"
    manager.register(spark, only=["gbx_rst_fromcontent"], geometry="native")
    jvm, py = _both(spark, "gbx_rst_boundingbox", f"SELECT st_asewkb(gbx_rst_boundingbox({inner}))")
    _ok(jvm, py)
    assert bytes(jvm) == bytes(py), (crs, coeffs, bytes(jvm).hex(), bytes(py).hex())
    # a wkb session: the plain companion against the Python level, no SRID flag
    plain = {}
    for level in ("L3", "L1"):
        manager.register(spark, only=["gbx_rst_fromcontent", "gbx_rst_boundingbox"], geometry="wkb", _levels={"gbx_rst_boundingbox": (level, "-")})
        plain[level] = bytes(spark.sql(f"SELECT gbx_rst_boundingbox({inner})").collect()[0][0])
    manager.register(spark, only=["gbx_rst_boundingbox"], geometry="native")
    assert plain["L1"] == plain["L3"] and plain["L1"][4] & 0x20 == 0, "plain WKB: the same bytes at both levels, no SRID flag"


# ------------------------------------------------------------------------------------- calls that sit together in one query

# A polygon whose edges lie 250 m inside the 1 km cells, so a metre or two of CRS-transform difference does not move a cell.
MID = shapely.box(530250.0, 180250.0, 532750.0, 181750.0)


def _force_all(spark, names, level):
    for name in names:
        _force(spark, name, level)


def test_a_nested_call_gives_what_the_calls_one_after_the_other_give(spark):
    """`gbx_bng_polyfill(gbx_st_transformcrs(g, 'EPSG:27700'), 3)`: the inner builder's GEOMETRY result is the outer one's argument.
    JVM form over JVM form, Python over Python and the default all give the cells of the two statements run in turn."""
    _need(spark, "st_transform")
    names = ["gbx_bng_polyfill", "gbx_st_transformcrs"]
    g = f"st_transform({_geom(MID)}, 4326)"
    nested = f"SELECT array_sort(gbx_bng_polyfill(gbx_st_transformcrs({g}, 'EPSG:27700'), 3))"
    two_steps = f"SELECT array_sort(gbx_bng_polyfill(t, 3)) FROM (SELECT gbx_st_transformcrs({g}, 'EPSG:27700') AS t)"
    answers = {}
    for level in ("L1", "L3"):
        _force_all(spark, names, level)
        answers[level] = _one(spark, nested), _one(spark, two_steps)
        for got in answers[level]:
            assert not (isinstance(got, str) and got.startswith("<error")), (level, got)
    manager.register(spark, only=names, geometry="native")
    assert all(manager.register(spark, only=[n], geometry="native")[n].level == "L1" for n in names)
    default = _one(spark, nested)
    reference = answers["L3"][1]
    assert reference, "the polygon has cells"
    for got in (*answers["L1"], answers["L3"][0], default):
        assert got == reference


def test_one_function_twice_in_a_query_gives_each_call_its_own_answer(spark):
    """Two calls of one builder, with other arguments, in a select list, as the two sides of one expression and under two explodes."""
    name = "gbx_bng_polyfill"
    big, small = _geom(POLY), _geom(shapely.box(530000.0, 180000.0, 531000.0, 181000.0))
    manager.register(spark, only=[name], geometry="native")
    assert manager.register(spark, only=[name], geometry="native")[name].level == "L1"
    alone_big = _one(spark, f"SELECT array_sort({name}({big}, 3))")
    alone_small = _one(spark, f"SELECT array_sort({name}({small}, 4))")
    assert alone_big and alone_small and alone_big != alone_small
    both = spark.sql(f"SELECT array_sort({name}({big}, 3)), array_sort({name}({small}, 4))").collect()[0]
    assert [list(both[0]), list(both[1])] == [alone_big, alone_small]
    union = spark.sql(f"SELECT size(array_union({name}({big}, 3), {name}({small}, 4)))").collect()[0][0]
    assert union == len(set(alone_big) | set(alone_small))
    exploded = spark.sql(
        f"SELECT explode({name}({big}, 3)) AS c UNION ALL SELECT explode({name}({small}, 4)) AS c"
    ).count()
    assert exploded == len(alone_big) + len(alone_small)


@pytest.mark.parametrize("name,call", [("gbx_bng_polyfill", "array_sort(gbx_bng_polyfill({g}, 4))"), ("gbx_bng_pointascell", "gbx_bng_pointascell({g}, 4)")])
def test_a_geography_argument_to_a_bng_function_gives_the_answer_the_geometry_gives(spark, name, call):
    _need(spark, "st_geogfromtext", "st_geomfromtext")
    wkt = "POINT (-0.12 51.5)" if name == "gbx_bng_pointascell" else "POLYGON ((-0.13 51.50, -0.11 51.50, -0.11 51.51, -0.13 51.51, -0.13 51.50))"
    reference, py_ref = _both(spark, name, "SELECT " + call.format(g=f"st_geomfromtext('{wkt}', 4326)"))
    _ok(reference, py_ref)
    # a cell is found for a longitude and a latitude (the CRS is read); polyfill reads coordinates as BNG metres, so a geographic polygon
    # fills no cell, and the check there is that a GEOGRAPHY is accepted and answers as the GEOMETRY does
    assert reference or name == "gbx_bng_polyfill"
    jvm, py = _both(spark, name, "SELECT " + call.format(g=f"st_geogfromtext('{wkt}')"))
    _ok(jvm, py)
    assert jvm == py == reference == py_ref


def test_a_chip_with_a_geography_field_goes_to_a_chip_function_at_both_levels_alike(spark):
    """A chip whose geometry field is a GEOGRAPHY reaches the JVM as the EWKB the conversion gives (the SRID kept) and reaches the Python
    level as it is: both give the same chips. (The coordinates are those of the 27700 chips read as longitude and latitude: the
    check is that the type is accepted and handled alike, not a geographic answer.)"""
    _need(spark, "st_geogfromwkb", "st_transform")
    _chip_pairs(spark)
    spark.sql(
        "CREATE OR REPLACE TEMPORARY VIEW gbx_geog_chips AS SELECT cellid, "
        "named_struct('cellid', l.cellid, 'core', l.core, 'chip', st_geogfromwkb(st_asbinary(st_transform(l.chip, 4326)))) AS l, "
        "named_struct('cellid', r.cellid, 'core', r.core, 'chip', st_geogfromwkb(st_asbinary(st_transform(r.chip, 4326)))) AS r "
        "FROM gbx_chip_pairs WHERE l.chip IS NOT NULL AND r.chip IS NOT NULL"
    )
    sql = (
        "SELECT array_sort(collect_list(struct(cellid, gbx_bng_cellintersection(l, r))), "
        "(x, y) -> IF(x.cellid < y.cellid, -1, IF(x.cellid > y.cellid, 1, 0))) FROM gbx_geog_chips"
    )
    assert spark.sql("SELECT count(*) FROM gbx_geog_chips").collect()[0][0] > 0
    res = manager.register(spark, only=["gbx_bng_cellintersection"], geometry="native")
    assert res["gbx_bng_cellintersection"].level == "L1"
    at_jvm = _one(spark, sql)
    _force(spark, "gbx_bng_cellintersection", "L3")
    at_python = _one(spark, sql)
    manager.register(spark, only=["gbx_bng_cellintersection"], geometry="native")
    for got in (at_jvm, at_python):
        assert not (isinstance(got, str) and got.startswith("<error")), got
    assert len(at_jvm) == len(at_python) > 0
    assert _chip_rows(at_jvm) == _chip_rows(at_python)


# ------------------------------------------------------------------------------- an argument is evaluated once


def test_a_non_deterministic_argument_is_evaluated_once_per_row_at_the_jvm_default(spark):
    """A SQL function bound each argument once. The builder puts an argument into several places of the form (the condition that routes a
    row, each JVM call), so a non-deterministic one is bound once and read by reference. `gbx_st_transformcrs` reads its target CRS in
    the routing condition and in two JVM calls; the count of draws of the CRS must be the count of rows."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType

    _need(spark, "st_transform", "st_point", "st_setsrid")
    draws = spark.sparkContext.accumulator(0)

    def draw():
        draws.add(1)
        return "EPSG:27700"

    spark.udf.register("gbx_test_target", F.udf(draw, StringType()).asNondeterministic())
    manager.register(spark, only=["gbx_st_transformcrs"], geometry="native")
    assert manager.register(spark, only=["gbx_st_transformcrs"], geometry="native")["gbx_st_transformcrs"].level == "L1"
    rows = 40
    g = "st_setsrid(st_point(-0.12, 51.5), 4326)"
    got = spark.sql(f"SELECT gbx_st_transformcrs({g}, gbx_test_target()) AS t FROM range({rows})").collect()
    assert len(got) == rows and all(r["t"] is not None and r["t"].getSrid() == BNG for r in got)
    assert draws.value == rows, f"the target CRS was drawn {draws.value} times for {rows} rows"
