"""The ``geometry=`` mode of ``register`` and the functions that take a native GEOMETRY / GEOGRAPHY, on a real session.

Needs PySpark 4.2 with ``spark.sql.geospatial.enabled=true`` (the ``native_spark`` fixture): it skips on PySpark 4.0 and
runs with ``gbx:test:pyrx --spatial-types``. Each function is called with a native value and with the same geometry as EWKB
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

pytestmark = pytest.mark.spatial_types

# The three kernels that are the native default take a GEOMETRY alone. These tests are about the Python level, which takes every
# form, so they register those names at it (a forced level); the kernels are `test_native_l0.py`'s.
KERNEL_NAMES = ("gbx_st_crs", "gbx_st_setcrs", "gbx_st_makevalid")
PYTHON_LEVEL = {n: ("L3", "-") for n in KERNEL_NAMES}

POLY = shapely.Polygon([(11, 42), (11.4, 42), (11.4, 42.4), (11, 42.4), (11, 42)])
BOWTIE = shapely.Polygon([(0, 0), (4, 4), (4, 0), (0, 4), (0, 0)])  # self-intersecting
ROUND = shapely.Point(11.0, 42.0).buffer(0.5)  # many vertices, so a subdivide has parts
EWKB_ROUND = shapely.to_wkb(shapely.set_srid(ROUND, 4326), include_srid=True)
EWKB_POLY = shapely.to_wkb(shapely.set_srid(POLY, 4326), include_srid=True)
EWKB_BOWTIE = shapely.to_wkb(shapely.set_srid(BOWTIE, 4326), include_srid=True)


def _b(value):
    """A geometry result as EWKB bytes: bytes as they are, a native ``Geometry`` as its WKB with its SRID (a native session
    returns GEOMETRY from a function that returned BINARY in ``wkb`` mode)."""
    if value is None or isinstance(value, (bytes, bytearray, memoryview)):
        return None if value is None else bytes(value)
    from databricks.labs.gbx import _geom

    return _geom.ewkb_from_wkb(value.getBytes(), value.getSrid())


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
    session = (
        native_spark.newSession()
    )  # its own mode and functions: the shared session is left as it is
    session.conf.set("spark.sql.geospatial.enabled", "true")
    gbx.register(
        session,
        geometry="native",
        only=[
            "gbx_st_crs",
            "gbx_st_makevalid",
            "gbx_st_setcrs",
            "gbx_st_split",
            "gbx_st_subdivide",
            "gbx_st_coverageisvalid",
            "gbx_st_asmvt",
            "gbx_st_asmvt_array",
            "gbx_st_coverageisvalid_array",
            "gbx_st_coverageinvalidedges_array",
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
    manager.register(
        session, only=list(KERNEL_NAMES), geometry="native", _levels=PYTHON_LEVEL
    )
    return session


# ---------------------------------------------------------------------------------------------------------------------
# The mode
# ---------------------------------------------------------------------------------------------------------------------


def test_the_default_mode_is_wkb(spark, native_spark):
    assert _api.geometry_mode(spark) == "native"  # the module fixture asked for it
    assert _api.geometry_mode(native_spark.newSession()) == "wkb"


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
    assert shapely.from_wkb(_b(native[0])).is_valid
    assert shapely.get_srid(shapely.from_wkb(_b(native[0]))) == 4326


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
    assert native == binary
    # the point of the grid (530000, 180000) at resolution 3 is a cell of the 100 km square TQ
    assert native[0].startswith("TQ")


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
    from databricks.labs.gbx.pyvx import _mvt

    want = _mvt.encode_layer(
        [{"geometry": shapely.to_wkb(tile), "properties": {"a": 1}}], "l"
    )
    assert native == binary and _b(native[0]["r"]) == want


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


# ---------------------------------------------------------------------------------------------------------------------
# Mixed forms in one call, GEOGRAPHY, a native NULL (Review Focus 1)
# ---------------------------------------------------------------------------------------------------------------------

BLADE = shapely.LineString([(11.2, 41), (11.2, 43)])
BOX2 = shapely.box(20, 20, 22, 22)
BLADE2 = shapely.LineString([(21, 19), (21, 23)])


def _ewkb(geom, srid=4326):
    return shapely.to_wkb(shapely.set_srid(geom, srid), include_srid=True)


def test_one_call_mixes_native_wkb_and_wkt_arguments_across_rows(spark):
    """A column has one type, so the forms mix across the arguments of a call: a native geometry with an EWKB blade, the
    same geometry with a WKT blade, and the call over EWKB and WKT alone. Three rows: two geometries and a native NULL.
    """
    parts = []
    for i, (p, b) in enumerate([(POLY, BLADE), (BOX2, BLADE2)]):
        parts.append(
            f"SELECT {i} AS id, {_native(shapely.to_wkb(p))} AS g, X'{_ewkb(p).hex()}' AS ge, "
            f"X'{_ewkb(b).hex()}' AS e, '{b.wkt}' AS w"
        )
    parts.append(
        f"SELECT 2 AS id, CAST(NULL AS GEOMETRY(4326)) AS g, CAST(NULL AS BINARY) AS ge, "
        f"X'{_ewkb(BLADE).hex()}' AS e, '{BLADE.wkt}' AS w"
    )
    spark.sql(" UNION ALL ".join(parts)).createOrReplaceTempView("mixed_forms")
    rows = spark.sql(
        "SELECT id, gbx_st_split(g, e) AS native_ewkb, gbx_st_split(g, w) AS native_wkt, "
        "gbx_st_split(ge, w) AS ewkb_wkt FROM mixed_forms ORDER BY id"
    ).collect()
    assert [r["id"] for r in rows] == [0, 1, 2]
    for r in rows[:2]:
        assert r["native_ewkb"] == r["native_wkt"] == r["ewkb_wkt"]
    # the values: each geometry is cut in two by its blade, and the SRID is kept
    for r, (p, b) in zip(rows, [(POLY, BLADE), (BOX2, BLADE2)]):
        got = shapely.from_wkb(_b(r["native_ewkb"]))
        assert shapely.get_srid(got) == 4326 and len(got.geoms) == 2
        want = shapely.ops.split(p, b)
        assert got.equals(want)
    # the native NULL is NULL, whatever the other argument is
    assert (
        rows[2]["native_ewkb"] is None
        and rows[2]["native_wkt"] is None
        and rows[2]["ewkb_wkt"] is None
    )


def test_a_native_srid_other_than_4326_is_kept_in_a_mixed_call(spark):
    got = spark.sql(
        f"SELECT gbx_st_split({_native(shapely.to_wkb(POLY), 3857)}, '{BLADE.wkt}') AS r, "
        f"gbx_st_crs({_native(shapely.to_wkb(POLY), 3857)}) AS crs"
    ).collect()[0]
    assert got["crs"] == "EPSG:3857"
    assert shapely.get_srid(shapely.from_wkb(_b(got["r"]))) == 3857


def test_a_geography_value_and_a_native_null_go_to_a_function(spark):
    spark.sql(
        f"SELECT 0 AS id, st_geogfromwkb(X'{shapely.to_wkb(POLY).hex()}') AS g "
        "UNION ALL SELECT 1 AS id, CAST(NULL AS GEOGRAPHY(4326)) AS g"
    ).createOrReplaceTempView("geog_rows")
    rows = spark.sql(
        "SELECT id, gbx_st_crs(g) AS crs, gbx_st_makevalid(g) AS valid FROM geog_rows ORDER BY id"
    ).collect()
    assert rows[0]["crs"] == "EPSG:4326"
    made = shapely.from_wkb(_b(rows[0]["valid"]))
    assert shapely.get_srid(made) == 4326 and made.equals_exact(POLY, 0)
    assert rows[1]["crs"] is None and rows[1]["valid"] is None
    # the same function over the same value as EWKB gives the same answer
    same = spark.sql(f"SELECT gbx_st_makevalid(X'{_ewkb(POLY).hex()}') AS v").collect()[
        0
    ]["v"]
    assert _b(same) == _b(rows[0]["valid"])


# ---------------------------------------------------------------------------------------------------------------------
# The three array twins take native values
# ---------------------------------------------------------------------------------------------------------------------

CLEAN = [shapely.box(0, 0, 1, 1), shapely.box(1, 0, 2, 1)]
OVERLAP = [shapely.box(0, 0, 1, 1), shapely.box(0.5, 0, 1.5, 1)]


def _arrays(polys, extra=""):
    native = ", ".join(_native(shapely.to_wkb(p)) for p in polys)
    ewkb = ", ".join(f"X'{_ewkb(p).hex()}'" for p in polys)
    return f"array({native}{extra})", f"array({ewkb})"


def test_the_coverage_validity_array_twin_takes_native_values(spark):
    for polys, want in ((CLEAN, True), (OVERLAP, False)):
        native, ewkb = _arrays(polys)
        got = [
            spark.sql(f"SELECT gbx_st_coverageisvalid_array({a}) AS r").collect()[0][
                "r"
            ]
            for a in (native, ewkb)
        ]
        assert got == [want, want]
    # a native NULL element is skipped, as a NULL binary element is
    native, _ = _arrays(CLEAN, extra=", CAST(NULL AS GEOMETRY(4326))")
    got = spark.sql(f"SELECT gbx_st_coverageisvalid_array({native}) AS r").collect()
    assert got[0]["r"] is True


def test_the_invalid_edges_array_twin_takes_native_values(spark):
    got = {}
    for label, polys in (("clean", CLEAN), ("overlap", OVERLAP)):
        native, ewkb = _arrays(polys)
        a, b = (
            spark.sql(f"SELECT gbx_st_coverageinvalidedges_array({x}) AS r").collect()[
                0
            ]["r"]
            for x in (native, ewkb)
        )
        assert _b(a) == _b(b), label
        got[label] = shapely.from_wkb(_b(a))
    assert got["clean"].is_empty
    # the overlap is the strip x in [0.5, 1], whose boundary edges are the invalid ones
    assert not got["overlap"].is_empty and got["overlap"].length > 0


def test_the_vector_tile_array_twin_takes_native_values(spark):
    from databricks.labs.gbx.pyvx import _mvt

    tile = shapely.box(0, 0, 4096, 4096)
    feature = shapely.box(100, 100, 900, 900)
    native = (
        f"array(named_struct('geom', {_native(shapely.to_wkb(feature), 0)}, 'attrs', '{{\"a\": 1}}'), "
        f"named_struct('geom', CAST(NULL AS GEOMETRY(0)), 'attrs', CAST(NULL AS STRING)))"
    )
    ewkb = f"array(named_struct('geom', X'{shapely.to_wkb(feature).hex()}', 'attrs', '{{\"a\": 1}}'))"
    got = [
        spark.sql(f"SELECT gbx_st_asmvt_array({a}, 'l') AS r").collect()[0]["r"]
        for a in (native, ewkb)
    ]
    want = _mvt.encode_layer(
        [{"geometry": shapely.to_wkb(feature), "properties": {"a": 1}}], "l"
    )
    assert _b(got[0]) == _b(got[1]) == want
    del tile


# ---------------------------------------------------------------------------------------------------------------------
# The mode switch changes what a session answers, and a failed switch changes nothing (Review Focus 3)
# ---------------------------------------------------------------------------------------------------------------------


def _fresh(native_spark):
    session = native_spark.newSession()
    session.conf.set("spark.sql.geospatial.enabled", "true")
    return session


def _crs_and_valid(session, srid=4326):
    """gbx_st_crs and gbx_st_makevalid over a native value and over the same geometry as EWKB."""
    out = {}
    for label, g in (
        ("native", _native(shapely.to_wkb(BOWTIE), srid)),
        ("ewkb", f"X'{_ewkb(BOWTIE, srid).hex()}'"),
    ):
        row = session.sql(
            f"SELECT gbx_st_crs({g}) AS crs, gbx_st_makevalid({g}) AS v"
        ).collect()[0]
        out[label] = (row["crs"], _b(row["v"]))
    return out


def test_a_session_answers_the_same_after_native_wkb_native(native_spark):
    session = _fresh(native_spark)
    names = ["gbx_st_crs", "gbx_st_makevalid"]
    for mode in ("native", "wkb", "native"):
        manager.register(session, only=names, geometry=mode, _levels=PYTHON_LEVEL)
        assert _api.geometry_mode(session) == mode
        got = _crs_and_valid(session)
        assert got["native"] == got["ewkb"], mode
        crs, blob = got["native"]
        made = shapely.from_wkb(blob)
        assert crs == "EPSG:4326" and shapely.get_srid(made) == 4326, mode
        assert made.is_valid and made.equals(shapely.make_valid(BOWTIE)), mode
        assert _api.chosen(session)["gbx_st_makevalid"][0] == "L3"


def test_native_mode_registers_viewshed_with_a_geometry_typed_wrapper(native_spark):
    """The FILE-reference wrapper of ``gbx_rst_viewshed`` on a real session: its observer is a GEOMETRY and reaches the light
    UDF as the native struct, with its SRID, and a NULL observer stays NULL. (Its tile result type is swapped for a string
    here, so a private UDF can stand for the GDAL engine, which this venv has not.)"""
    from databricks.labs.gbx import _geom, manifest
    from databricks.labs.gbx.manager import sqlwrap

    session = _fresh(native_spark)
    fn = manifest.load().functions["gbx_rst_viewshed"]
    seen = []

    def private(tile, file_ref, observer, *rest):
        seen.append(observer)
        if observer is None:
            return None
        g = _geom.parse_geom(observer)
        return f"{g.wkt}|{shapely.get_srid(g)}|{file_ref}"

    session.udf.register("probe_viewshed_private", private, "string")
    ddl = sqlwrap.file_ref_wrapper(
        fn, "probe_viewshed_private", "'FILE-REF'", native=True
    )
    assert "observer_geom GEOMETRY(ANY)" in ddl
    tile_type = manifest.sql_type(fn.returns_session)
    session.sql(
        ddl.replace("gbx_rst_viewshed", "probe_viewshed").replace(
            f"RETURNS {tile_type}", "RETURNS STRING"
        )
    )
    tile = f"CAST(NULL AS {manifest.TILE_SQL})"
    # a tile is required: a NULL tile gives NULL in the engine's own wrapper, but this one passes it on
    got = session.sql(
        f"SELECT probe_viewshed({tile}, {_native(shapely.to_wkb(shapely.Point(1, 2)), 4326)}) AS a, "
        f"probe_viewshed({tile}, CAST(NULL AS GEOMETRY(4326))) AS b"
    ).collect()[0]
    assert got["a"] == "POINT (1 2)|4326|FILE-REF"
    assert got["b"] is None
    # a typed wrapper takes a GEOMETRY and refuses a BINARY observer (the stated limit of this one function)
    with pytest.raises(Exception, match="(?i)cast|mismatch|BINARY"):
        session.sql(
            f"SELECT probe_viewshed({tile}, X'{shapely.to_wkb(shapely.Point(1, 2)).hex()}')"
        ).collect()


def test_a_failed_register_leaves_a_real_session_in_its_mode(native_spark, monkeypatch):
    session = _fresh(native_spark)
    manager.register(session, only=["gbx_st_crs", "gbx_st_makevalid"], geometry="wkb")
    before = dict(_api.chosen(session))
    log = []
    real = manager._install_one

    def flaky(spark_, caps, fn, choice, forced):
        log.append((fn.sql_name, _api.geometry_mode(spark_)))
        if fn.sql_name == "gbx_st_crs" and _api.geometry_mode(spark_) == "native":
            raise RuntimeError("injected failure")
        return real(spark_, caps, fn, choice, forced)

    first_time = (
        "gbx_st_explainvalidity"  # registered for the first time by the call that fails
    )
    probe = f"SELECT {first_time}(X'{_ewkb(BOWTIE).hex()}') AS r"
    with pytest.raises(Exception, match="(?i)UNRESOLVED_ROUTINE|cannot be resolved"):
        session.sql(probe).collect()
    monkeypatch.setattr(manager, "_install_one", flaky)
    with pytest.raises(RuntimeError, match="injected failure"):
        manager.register(
            session, only=["gbx_st_makevalid", first_time], geometry="native"
        )
    assert _api.geometry_mode(session) == "wkb"
    assert dict(_api.chosen(session)) == before
    # the name the failed call registered for the first time is gone, as it was before the call
    assert (first_time, "native") in log
    with pytest.raises(Exception, match="(?i)UNRESOLVED_ROUTINE|cannot be resolved"):
        session.sql(probe).collect()
    assert ("gbx_st_makevalid", "wkb") in log[-2:] and ("gbx_st_crs", "wkb") in log[-2:]
    # and the session still answers, for a native value and for EWKB
    got = _crs_and_valid(session)
    assert got["native"] == got["ewkb"] and got["native"][0] == "EPSG:4326"
