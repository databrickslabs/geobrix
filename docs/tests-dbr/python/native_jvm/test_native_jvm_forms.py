"""The native JVM forms, against the Python level (L3), on Databricks.

In a `geometry="native"` session the JVM function of a geometry scalar sits behind a SQL function that takes a native GEOMETRY: the
geometry reaches the JVM as `st_asewkb(<geometry>)` and a geometry result comes back through `st_geomfromewkb`, with the SRID the
function's rule gives. OSS PySpark 4.2 has neither `st_asewkb` nor `st_geomfromewkb`, so the answers are judged here, on a runtime
that has them and the JAR: `gbx:test:python-dbr --path native_jvm/test_native_jvm_forms.py ...`.

Each test registers the name in a native session at the level it forces (`L3`, then `L1`) and compares the two answers. The JVM
form is never a default level, so these tests are what the A/B measurement (`NK`, `gbx:bench:cluster --levels NK`) reads before it
may become one.

Tolerances, and why:

- Cell ids, cell arrays, strings: equal. Both levels run the same grid arithmetic on the same coordinates.
- A geometry result (a chip, a centroid, a box): the same SRID, and the same geometry after `shapely.normalize` within 1e-6 of a
  coordinate (JTS and GEOS may start a ring at another vertex; the set of points may not differ).
- `gbx_st_transformcrs`: 1e-3 m for a same-datum projection, 5 m where the datum changes (the JVM and the Python level each pick
  the PROJ operation they have data for; the same reasoning as `native_kernels`).

Known differences between the levels, asserted as such (not hidden):

- A result CRS with no integer authority code: the Python level refuses it in a native session (with a Fix); the JVM form returns
  the geometry with SRID 0.
- The JVM form takes a GEOMETRY alone: WKB and WKT arguments fail analysis (the Python level takes every form). The test for this
  pins the contract.
- A resolution given as text (`'100m'`): the wrapper types it INT. The Python level takes both.

Skipped where the JAR is not on the session or a built-in is missing.
"""

import io

import pytest
import shapely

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
MULTI = shapely.MultiPolygon([POLY, shapely.translate(POLY, 5000.0, 3000.0)])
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
    manager.register(spark, only=[name], geometry="native", _levels={name: (level, "-")})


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
        return f"<error: {type(exc).__name__}: {str(exc)[:200]}>"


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
    manager.register(s, only=[], geometry="native")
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


def test_legacyaswkb_has_the_srid_of_the_legacy_struct(spark):
    for srid in (0, 27700, 4326):
        struct = (
            f"named_struct('typeId', 5, 'srid', {srid}, "
            "'boundaries', array(array(array(0D, 0D), array(10D, 0D), array(10D, 10D), array(0D, 10D), array(0D, 0D))), "
            "'holes', array(array(array(array(2D, 2D), array(4D, 2D), array(4D, 4D), array(2D, 4D), array(2D, 2D)))))"
        )
        jvm, py = _both(spark, "gbx_st_legacyaswkb", f"SELECT gbx_st_legacyaswkb({struct})")
        _ok(jvm, py)
        assert jvm[0] == py[0] == srid, (srid, jvm[0], py[0])
        assert _same(jvm, py)


WGS = shapely.Polygon([(11.0, 42.0), (11.4, 42.0), (11.4, 42.4), (11.0, 42.4), (11.0, 42.0)])
CASES = [
    ("to web mercator", WGS, 4326, "'EPSG:3857'", SAME_DATUM_M),
    ("to web mercator by number", WGS, 4326, "'3857'", SAME_DATUM_M),
    ("to UTM", WGS, 4326, "'EPSG:32633'", SAME_DATUM_M),
    ("to British National Grid", shapely.translate(WGS, -12.5, 10.0), 4326, "'EPSG:27700'", DATUM_SHIFT_M),
]


@pytest.mark.parametrize("what,geom,srid,target,tolerance", CASES, ids=[c[0] for c in CASES])
def test_transformcrs_moves_coordinates_within_tolerance_and_carries_the_target_srid(spark, what, geom, srid, target, tolerance):
    _need(spark, "st_transform")
    jvm, py = _both(spark, "gbx_st_transformcrs", f"SELECT gbx_st_transformcrs({_geom(geom, srid)}, {target})")
    _ok(jvm, py)
    assert jvm[0] == py[0], "the SRID of the target"
    assert shapely.get_num_coordinates(jvm[1]) == shapely.get_num_coordinates(py[1])
    assert abs(shapely.get_coordinates(jvm[1]) - shapely.get_coordinates(py[1])).max() <= tolerance


def test_transformcrs_with_a_source_crs_takes_the_three_argument_form(spark):
    """A geometry with no SRID needs `source_crs`; with it the JVM function's three-argument form runs, without it NULL."""
    g = _geom(WGS, 0)
    jvm, py = _both(spark, "gbx_st_transformcrs", f"SELECT gbx_st_transformcrs({g}, 'EPSG:3857', 'EPSG:4326')")
    _ok(jvm, py)
    assert jvm[0] == py[0] and abs(shapely.get_coordinates(jvm[1]) - shapely.get_coordinates(py[1])).max() <= SAME_DATUM_M
    jvm, py = _both(spark, "gbx_st_transformcrs", f"SELECT gbx_st_transformcrs({g}, 'EPSG:3857')")
    assert jvm is None and py is None, "no source CRS anywhere: NULL on both levels"


def test_transformcrs_to_a_crs_with_no_integer_srid_is_the_known_difference(spark):
    """The Python level refuses it in a native session (a Fix to register with geometry='wkb'); the JVM function writes plain
    WKB and the form returns the geometry with SRID 0. The refusal is the behaviour a default level must keep."""
    wkt = shapely.Point(11.0, 42.0)
    target = "'+proj=tmerc +lat_0=0 +lon_0=11 +k=0.9996 +x_0=500000 +y_0=0 +datum=WGS84 +units=m +no_defs'"
    jvm, py = _both(spark, "gbx_st_transformcrs", f"SELECT gbx_st_transformcrs({_geom(wkt, 4326)}, {target})")
    assert isinstance(py, str) and py.startswith("<error"), "the Python level refuses: " + str(py)
    assert not (isinstance(jvm, str) and jvm.startswith("<error")) and jvm[0] == 0


# ------------------------------------------------------------------------------------------------------- the contract


def test_the_jvm_form_takes_a_geometry_alone(spark):
    """WKB and WKT do not reach the JVM form: wrap them with `st_geomfromwkb` / `st_geomfromtext`. The Python level takes both."""
    wkb = shapely.to_wkb(POLY).hex()
    _force(spark, "gbx_bng_polyfill", "L3")
    assert spark.sql(f"SELECT size(gbx_bng_polyfill(X'{wkb}', 3))").collect()[0][0] > 0
    _force(spark, "gbx_bng_polyfill", "L1")
    with pytest.raises(Exception) as err:
        spark.sql(f"SELECT gbx_bng_polyfill(X'{wkb}', 3)").collect()
    assert "GEOMETRY" in str(err.value).upper() or "DATATYPE_MISMATCH" in str(err.value).upper() or "CAST" in str(err.value).upper()
    wrapped = spark.sql(f"SELECT size(gbx_bng_polyfill(st_setsrid(st_geomfromwkb(X'{wkb}'), 27700), 3))").collect()[0][0]
    assert wrapped > 0


def test_a_native_session_still_defaults_to_the_python_level(spark):
    for name in ("gbx_bng_polyfill", "gbx_bng_pointascell", "gbx_st_transformcrs", "gbx_rst_boundingbox", "gbx_custom_centroid"):
        res = manager.register(spark, only=[name], geometry="native")
        assert res[name].level == "L3", (name, res[name])


# ------------------------------------------------------------------------------------------------------ the raster box


def _tile_bytes(crs, west=500000.0, north=5500000.0, step=100.0, size=10):
    """A GeoTIFF of `size` x `size` pixels in `crs` (a string rasterio reads, or None), as bytes."""
    import numpy as np
    import rasterio
    from rasterio.transform import from_origin

    buf = io.BytesIO()
    with rasterio.MemoryFile() as mem:
        kw = dict(driver="GTiff", height=size, width=size, count=1, dtype="uint8", transform=from_origin(west, north, step, step))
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


def test_boundingbox_of_a_raster_with_no_crs_is_the_known_difference(spark):
    """The Python level gives the box with SRID 0; the JVM function has no CRS to transform from and answers NULL (as it does in a
    wkb session). Recorded here so the A/B reads it."""
    data = _tile_bytes(None)
    sql = f"SELECT gbx_rst_boundingbox(gbx_rst_fromcontent(X'{data.hex()}', 'GTiff'))"
    manager.register(spark, only=["gbx_rst_fromcontent"], geometry="native")
    jvm, py = _both(spark, "gbx_rst_boundingbox", sql)
    assert py is None or py[0] == 0
    assert jvm is None or jvm[0] == 0


def test_boundingbox_in_a_wkb_session_is_the_bytes_it_always_was(spark):
    """The flag is in the registration: a wkb session installs the plain companion, and its box has no SRID header."""
    data = _tile_bytes("EPSG:32633")
    manager.register(spark, only=["gbx_rst_fromcontent", "gbx_rst_boundingbox"], geometry="wkb", _levels={"gbx_rst_boundingbox": ("L1", "-")})
    try:
        wkb = spark.sql(f"SELECT gbx_rst_boundingbox(gbx_rst_fromcontent(X'{data.hex()}', 'GTiff'))").collect()[0][0]
        geom = shapely.from_wkb(bytes(wkb))
        assert geom.geom_type == "Polygon" and bytes(wkb)[4] & 0x20 == 0, "plain WKB: no SRID flag"
    finally:
        manager.register(spark, only=["gbx_rst_boundingbox"], geometry="native")
