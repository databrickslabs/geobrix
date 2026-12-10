"""The ``geometry=`` mode of ``register`` and the functions that take a native GEOMETRY / GEOGRAPHY, on a real session.

Needs PySpark 4.2 with ``spark.sql.geospatial.enabled=true`` (the ``native_spark`` fixture): it skips on PySpark 4.0 and
runs with ``gbx:test:pyrx --native``. Each function is called with a native value and with the same geometry as EWKB
bytes; the two answers are equal.
"""

import pytest

pytest.importorskip("shapely")
_types = pytest.importorskip("pyspark.sql.types")
if not hasattr(_types, "GeometryType"):
    pytest.skip("PySpark has no GEOMETRY type (needs 4.2)", allow_module_level=True)

import shapely  # noqa: E402

import databricks.labs.gbx as gbx  # noqa: E402
from databricks.labs.gbx import _api, manager  # noqa: E402
from databricks.labs.gbx.manager import levels  # noqa: E402

pytestmark = pytest.mark.native

POLY = shapely.Polygon([(11, 42), (11.4, 42), (11.4, 42.4), (11, 42.4), (11, 42)])
BOWTIE = shapely.Polygon([(0, 0), (4, 4), (4, 0), (0, 4), (0, 0)])  # self-intersecting
ROUND = shapely.Point(11.0, 42.0).buffer(0.5)  # many vertices, so a subdivide has parts
EWKB_ROUND = shapely.to_wkb(shapely.set_srid(ROUND, 4326), include_srid=True)
EWKB_POLY = shapely.to_wkb(shapely.set_srid(POLY, 4326), include_srid=True)
EWKB_BOWTIE = shapely.to_wkb(shapely.set_srid(BOWTIE, 4326), include_srid=True)


def _native(wkb: bytes, srid: int = 4326) -> str:
    """SQL text of a native GEOMETRY from plain WKB bytes and an SRID."""
    return f"st_setsrid(st_geomfromwkb(X'{wkb.hex()}'), {srid})"


def _both(spark, call, geoms):
    """The result of ``call`` (a format string over ``{g0}``, ``{g1}``...) with native geometries, and with the same
    geometries as EWKB bytes. ``geoms`` are (EWKB, plain WKB, SRID) triples."""
    native = {f"g{i}": _native(w, s) for i, (_, w, s) in enumerate(geoms)}
    binary = {f"g{i}": f"X'{e.hex()}'" for i, (e, _, _) in enumerate(geoms)}
    out = []
    for args in (native, binary):
        rows = spark.sql(f"SELECT {call.format(**args)} AS r").collect()
        out.append([r["r"] for r in rows])
    return out


def _g(geom, srid=4326):
    return (
        shapely.to_wkb(shapely.set_srid(geom, srid), include_srid=True),
        shapely.to_wkb(geom),
        srid,
    )


@pytest.fixture(scope="module")
def spark(native_spark):
    gbx.register(
        native_spark,
        geometry="native",
        only=[
            "gbx_st_crs",
            "gbx_st_makevalid",
            "gbx_st_setcrs",
            "gbx_st_split",
            "gbx_st_subdivide",
            "gbx_st_coverageisvalid",
            "gbx_st_asmvt",
            "gbx_st_triangulate",
            "gbx_h3_geomkring",
            "gbx_h3_geomkringexplode",
            "gbx_quadbin_polyfill",
            "gbx_bng_pointascell",
            "gbx_rst_clip",
            "gbx_rst_fromfile",
            "gbx_rst_sample",
        ],
    )
    return native_spark


# ---------------------------------------------------------------------------------------------------------------------
# The mode
# ---------------------------------------------------------------------------------------------------------------------


def test_the_default_mode_is_wkb(native_spark):
    assert _api.geometry_mode(native_spark) in (
        "wkb",
        "native",
    )  # the module fixture sets it
    from pyspark.sql import SparkSession

    other = SparkSession.builder.getOrCreate().newSession()
    assert _api.geometry_mode(other) == "wkb"


def test_a_native_value_goes_to_a_scalar_and_keeps_its_srid(spark):
    native, binary = _both(spark, "gbx_st_crs({g0})", [_g(POLY)])
    assert native == binary == ["EPSG:4326"]
    native, binary = _both(spark, "gbx_st_crs({g0})", [_g(POLY, 3857)])
    assert native == binary == ["EPSG:3857"]


def test_a_native_value_goes_to_a_geometry_returning_scalar(spark):
    native, binary = _both(
        spark,
        "gbx_st_makevalid({g0})",
        [(EWKB_BOWTIE, shapely.to_wkb(BOWTIE), 4326)],
    )
    assert native == binary
    assert shapely.from_wkb(bytes(native[0])).is_valid
    assert shapely.get_srid(shapely.from_wkb(bytes(native[0]))) == 4326


def test_two_native_arguments_in_one_call(spark):
    blade = shapely.LineString([(11.2, 41), (11.2, 43)])
    native, binary = _both(spark, "gbx_st_split({g0}, {g1})", [_g(POLY), _g(blade)])
    assert native == binary and native[0] is not None


def test_a_native_value_goes_to_a_grid_function(spark):
    native, binary = _both(spark, "gbx_h3_geomkring({g0}, 5, 1)", [_g(POLY)])
    assert native == binary and len(native[0]) > 0
    native, binary = _both(spark, "gbx_quadbin_polyfill({g0}, 8)", [_g(POLY)])
    assert native == binary and len(native[0]) > 0


def test_a_native_value_goes_to_a_bng_function(spark):
    point = shapely.Point(530000.0, 180000.0)
    native, binary = _both(spark, "gbx_bng_pointascell({g0}, 3)", [_g(point, 0)])
    assert native == binary and native[0]


def test_a_native_value_goes_to_a_table_function(spark):
    for call in (
        "SELECT * FROM LATERAL gbx_st_subdivide({g}, 8)",
        "SELECT * FROM LATERAL gbx_h3_geomkringexplode({g}, 5, 1)",
    ):
        got = []
        for g in (_native(shapely.to_wkb(ROUND)), f"X'{EWKB_ROUND.hex()}'"):
            got.append(sorted(tuple(r) for r in spark.sql(call.format(g=g)).collect()))
        assert got[0] == got[1] and len(got[0]) > 0, call


def test_a_native_column_goes_to_an_aggregate(spark):
    sql = "SELECT gbx_st_coverageisvalid(g) AS r FROM (SELECT {a} AS g UNION ALL SELECT {b} AS g)"
    far = shapely.box(20, 20, 21, 21)
    native = spark.sql(
        sql.format(a=_native(shapely.to_wkb(POLY)), b=_native(shapely.to_wkb(far)))
    ).collect()
    binary = spark.sql(
        sql.format(a=f"X'{EWKB_POLY.hex()}'", b=f"X'{_g(far)[0].hex()}'")
    ).collect()
    assert native == binary and native[0]["r"] is True


def test_a_native_column_goes_to_a_vector_tile_aggregate(spark):
    sql = (
        "SELECT gbx_st_asmvt(g, named_struct('a', 1), 'l') AS r FROM (SELECT {a} AS g)"
    )
    tile = shapely.box(0, 0, 4096, 4096)
    native = spark.sql(sql.format(a=_native(shapely.to_wkb(tile), 0))).collect()
    binary = spark.sql(sql.format(a=f"X'{shapely.to_wkb(tile).hex()}'")).collect()
    assert native == binary and len(native[0]["r"]) > 0


def test_native_arrays_go_to_the_tin_generator(spark):
    pts = [
        shapely.Point(x, y, z)
        for x, y, z in [(0, 0, 1), (4, 0, 2), (0, 4, 3), (4, 4, 4)]
    ]
    native = ", ".join(_native(shapely.to_wkb(p, flavor="iso"), 0) for p in pts)
    binary = ", ".join(f"X'{shapely.to_wkb(p).hex()}'" for p in pts)
    call = "SELECT count(*) AS n FROM LATERAL gbx_st_triangulate(array({a}), array(), 0.0, 0.0, 'NONENCROACHING')"
    got = [spark.sql(call.format(a=a)).collect()[0]["n"] for a in (native, binary)]
    assert got[0] == got[1] and got[0] > 0


@pytest.fixture
def tile_df(spark, tmp_path):
    import numpy as np
    import rasterio
    from rasterio.transform import from_origin

    path = str(tmp_path / "t.tif")
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        height=100,
        width=100,
        count=1,
        dtype="uint8",
        crs="EPSG:4326",
        transform=from_origin(10.0, 43.0, 0.05, 0.05),
    ) as dst:
        dst.write((np.arange(10000, dtype="uint8").reshape(1, 100, 100)))
    spark.sql(f"SELECT gbx_rst_fromfile('{path}') AS tile").createOrReplaceTempView(
        "native_tiles"
    )
    return path


def test_a_native_value_goes_to_a_tile_function(spark, tile_df):
    for call in (
        "gbx_rst_sample(tile, {g}, NULL)",
        "length(gbx_rst_clip(tile, {g}, true).raster)",
    ):
        pt = shapely.Point(11.1, 42.2)
        got = []
        for g in (_native(shapely.to_wkb(pt)), f"X'{_g(pt)[0].hex()}'"):
            got.append(
                spark.sql(
                    f"SELECT {call.format(g=g)} AS r FROM native_tiles"
                ).collect()[0]["r"]
            )
        assert got[0] == got[1] and got[0] is not None, call


def test_a_native_value_goes_to_a_cutline_of_a_file_read(spark, tile_df):
    box = shapely.box(10.5, 42.0, 11.5, 42.5)
    got = []
    for g in (_native(shapely.to_wkb(box)), f"X'{_g(box)[0].hex()}'"):
        got.append(
            spark.sql(
                f"SELECT length(gbx_rst_fromfile('{tile_df}', 'GTiff', {g}).raster) AS r"
            ).collect()[0]["r"]
        )
    assert got[0] == got[1] and got[0] > 0


# ---------------------------------------------------------------------------------------------------------------------
# The mode switch (Review Focus 3)
# ---------------------------------------------------------------------------------------------------------------------


def test_mode_switch_reregisters(native_spark, monkeypatch):
    """Registering a session in the other mode registers again the names the mode changes, and no others."""
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate().newSession()
    installed = []
    real = manager._install

    def spy(spark_, fn, choice, caps, forced, lines):
        installed.append((fn.sql_name, _api.geometry_mode(spark_)))
        return real(spark_, fn, choice, caps, forced, lines)

    monkeypatch.setattr(manager, "_install", spy)
    names = ["gbx_st_makevalid", "gbx_st_crs", "gbx_bng_eastnorthasbng"]
    manager.register(spark, only=names, geometry="wkb")
    assert sorted(installed) == sorted((n, "wkb") for n in names)
    installed.clear()

    # native: the geometry names come again, in the new mode; the name that takes no geometry does not
    manager.register(spark, only=["gbx_st_makevalid"], geometry="native")
    assert _api.geometry_mode(spark) == "native"
    assert sorted(installed) == [
        ("gbx_st_crs", "native"),
        ("gbx_st_makevalid", "native"),
    ]
    installed.clear()

    # a lazy first call of the Python API registers in the session's mode
    _api.ensure(spark, "gbx_st_wrapx")
    assert installed == [("gbx_st_wrapx", "native")]
    installed.clear()

    # and back
    manager.register(spark, only=["gbx_st_crs"], geometry="wkb")
    assert _api.geometry_mode(spark) == "wkb"
    assert sorted(n for n, _ in installed) == [
        "gbx_st_crs",
        "gbx_st_makevalid",
        "gbx_st_wrapx",
    ]
    assert {m for _, m in installed} == {"wkb"}


def test_the_lazy_ensure_path_honours_the_mode(native_spark, monkeypatch):
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate().newSession()
    seen = []
    real = levels.select

    def spy(fn, caps, override=None, prefer=None, geometry="wkb"):
        seen.append((fn.sql_name, geometry))
        return real(fn, caps, override, prefer, geometry=geometry)

    monkeypatch.setattr(levels, "select", spy)
    _api.ensure(spark, "gbx_st_snap")
    manager.register(spark, only=["gbx_st_crs"], geometry="native")
    _api.ensure(spark, "gbx_st_wrapx")
    assert ("gbx_st_snap", "wkb") in seen and ("gbx_st_wrapx", "native") in seen
