"""What native spatial types mode does on a real runtime, beyond the page's examples (gbx:test:python-dbr).

OSS PySpark 4.2 lacks Delta, the product ``st_*`` functions, the FILE type, EPSG:27700 and the ESRI codes in a Python
worker, so these cases run only here. Each test states the runtime fact it checks. A measurement that is a fact about the
runtime (not a pass or fail of GeoBrix) is recorded with ``NATIVE-8A-RECORD {json}`` on the pytest output.

Scratch: a schema in ``GBX_GPQ_TEST_CATALOG`` (default ``geospatial_docs``) with one Volume, dropped at the end.
"""

import json
import os
import shutil
import uuid
from pathlib import Path

import pytest
import shapely
import shapely.affinity

pytestmark = [pytest.mark.databricks, pytest.mark.spatial_sql]

ON_CLUSTER = os.environ.get("GBX_DBR_CLUSTER") == "1"
CATALOG = os.environ.get("GBX_GPQ_TEST_CATALOG", "geospatial_docs")
SAMPLES = "/Volumes/geospatial_docs/geobrix/data"
EWKB_LINE_Z_NAN = (
    "0102000080020000000000000000002E400000000000804940000000000000144000000000000030400000000000004A40000000000000F87F"
)
BOX = shapely.box(530000.0, 180000.0, 532500.0, 181500.0)


# ------------------------------------------------------------------------------------------------------ fixtures


@pytest.fixture
def rec(request):
    reporter = request.config.pluginmanager.getplugin("terminalreporter")

    def record(name, payload):
        line = "NATIVE-8A-RECORD " + json.dumps({"case": name, **payload}, default=str)
        print(line)
        if reporter is not None:
            reporter.write_line(line)

    return record


def _need_native_types():
    from pyspark.sql import types as T

    if not hasattr(T, "GeometryType"):
        if ON_CLUSTER:
            pytest.fail("this runtime has no GEOMETRY type")
        pytest.skip("this PySpark has no GEOMETRY type")


@pytest.fixture(scope="module")
def spark(spark_with_geobrix):
    return spark_with_geobrix


@pytest.fixture(scope="module")
def native(spark):
    """The session in native mode (every function and source registered), the default mode back at the end."""
    _need_native_types()
    from databricks.labs.gbx import _api, register

    try:
        spark.sql("SELECT st_geomfromtext('POINT (0 0)')").collect()
    except Exception as err:  # noqa: BLE001
        if ON_CLUSTER:
            raise
        pytest.skip(f"the product ST functions are not available here: {err}")
    register(spark, geometry="native")
    assert _api.geometry_mode(spark) == "native"
    yield spark
    register(spark, geometry="wkb")


@pytest.fixture(scope="module")
def scratch(spark):
    """A schema with one Volume for this module; ``scratch.volume`` is its path, ``scratch.fqn`` its schema name."""
    schema = "gbx_native8a_" + uuid.uuid4().hex[:8]
    spark.sql(f"CREATE SCHEMA {CATALOG}.{schema}")
    spark.sql(f"CREATE VOLUME {CATALOG}.{schema}.v")

    class Scratch:
        fqn = f"{CATALOG}.{schema}"
        volume = f"/Volumes/{CATALOG}/{schema}/v"

    try:
        yield Scratch
    finally:
        spark.sql(f"DROP SCHEMA IF EXISTS {CATALOG}.{schema} CASCADE")


def _hex(g, srid=None):
    return shapely.to_wkb(g, flavor="iso").hex()


def _geom_sql(g, srid):
    return f"st_setsrid(st_geomfromwkb(X'{_hex(g)}'), {srid})"


def _one(spark, sql):
    return spark.sql(sql).collect()[0]


# ------------------------------------------------- 27700, the ESRI codes and the other SRIDs as input values (the L3 path)

# EPSG:27700 (BNG), the two ESRI codes the product accepts as SRIDs, Web Mercator, WGS 84, a UTM zone
INPUT_SRIDS = [27700, 102100, 54009, 3857, 4326, 32633]


def _points_of(srid):
    """A polygon whose coordinates are plausible in the CRS (every SRID here takes any finite coordinate)."""
    return shapely.box(1000.0, 2000.0, 1500.0, 2400.0) if srid not in (4326,) else shapely.box(10.0, 40.0, 10.5, 40.4)


@pytest.mark.parametrize("srid", INPUT_SRIDS)
def test_a_geometry_of_any_srid_is_a_python_level_input_and_keeps_its_srid(native, srid):
    """A GEOMETRY(srid) value reaches the Python level (a scalar, and a table function) and comes back with its SRID."""
    g = _points_of(srid)
    scalar = _one(
        native,
        f"SELECT typeof(r) AS t, st_srid(r) AS s, st_asbinary(r) AS b "
        f"FROM (SELECT gbx_st_reduceprecision({_geom_sql(g, srid)}, 0.001) AS r)",
    )
    assert scalar["s"] == srid and scalar["t"].startswith("geometry"), scalar
    assert shapely.from_wkb(bytes(scalar["b"])).equals(g)
    parts = native.sql(
        f"SELECT st_srid(s.geom) AS s, typeof(s.geom) AS t FROM (SELECT {_geom_sql(g, srid)} AS g) q, "
        f"LATERAL gbx_st_subdivide(q.g, 5) s"
    ).collect()
    assert parts and {r["s"] for r in parts} == {srid}, parts


@pytest.mark.parametrize("srid", INPUT_SRIDS)
def test_a_native_column_of_any_srid_goes_through_a_function_per_row(native, srid, scratch):
    """The same value as a table column (a stored GEOMETRY(srid) column, read per row)."""
    g = _points_of(srid)
    table = f"{scratch.fqn}.col_{srid}"
    native.sql(f"CREATE OR REPLACE TABLE {table} AS SELECT 1 AS id, {_geom_sql(g, srid)} AS g")
    out = _one(native, f"SELECT st_srid(gbx_st_makevalid(g)) AS s, st_srid(g) AS s0 FROM {table}")
    assert out["s"] == out["s0"] == srid


def test_transformcrs_from_and_to_27700_at_the_default_level(native):
    """A 27700 input moves to 4326 and back at the default level, with the target's SRID each time and the coordinates it began with."""
    sql = (
        f"SELECT st_srid(a) AS s1, st_srid(b) AS s2, st_asbinary(b) AS wkb FROM (SELECT a, gbx_st_transformcrs(a, 'EPSG:27700') AS b FROM "
        f"(SELECT gbx_st_transformcrs({_geom_sql(BOX, 27700)}, 'EPSG:4326') AS a))"
    )
    row = _one(native, sql)
    assert (row["s1"], row["s2"]) == (4326, 27700)
    assert shapely.equals_exact(shapely.from_wkb(bytes(row["wkb"])), BOX, 1e-3)


@pytest.mark.parametrize("srid", [27700, 102100, 54009])
def test_a_crs_text_of_an_epsg_or_esri_srid_names_it(native, srid):
    """The CRS of a value with a 27700 or ESRI SRID is named as the Python level names it, and setcrs stamps it back."""
    g = _points_of(srid)
    crs = _one(native, f"SELECT gbx_st_crs({_geom_sql(g, srid)}) AS c")["c"]
    assert crs is not None and str(srid) in crs, crs
    stamped = _one(native, f"SELECT st_srid(gbx_st_setcrs(st_geomfromwkb(X'{_hex(g)}', 4326), '{crs}')) AS s")["s"]
    assert stamped == srid


# ----------------------------------------------------------------------------- the whole oracle of areas of use and Z


OUTSIDE = [("POINT (150 -80)", "'EPSG:27700'"), ("POINT (200 42)", "'EPSG:32633'"), ("POINT (11 100)", "3857")]


def test_transformcrs_is_null_outside_the_target_area_of_use_where_the_built_in_is_not(native, rec):
    """The Python level (the default) answers NULL for a point outside the target's area of use. The built-in ``st_transform`` does
    not apply it, which is why the function has no SQL kernel. Inside the area, and for a CRS whose area crosses the antimeridian
    (NAD83), the default level returns coordinates, at the JVM level as at the Python level."""
    seen = {}
    for wkt, target in OUTSIDE:
        got = _one(native, f"SELECT st_astext(gbx_st_transformcrs(st_geomfromtext('{wkt}', 4326), {target})) AS t")["t"]
        assert got is None, (wkt, target, got)
        try:
            code = target.strip("'").replace("EPSG:", "")
            seen[f"{wkt} -> {target} built-in"] = _one(native, f"SELECT st_astext(st_transform(st_geomfromtext('{wkt}', 4326), {code})) AS t")["t"]
        except Exception as e:  # noqa: BLE001
            seen[f"{wkt} -> {target} built-in"] = f"<{type(e).__name__}>"
    for g, target in (
        (shapely.box(-100.0, 40.0, -99.6, 40.4), "'EPSG:4269'"),
        (shapely.box(-150.0, 61.0, -149.6, 61.4), "'EPSG:4269'"),
        (shapely.box(14.0, 50.0, 14.4, 50.4), "'EPSG:32633'"),
        (shapely.box(-1.6, 52.0, -1.4, 52.2), "'EPSG:27700'"),
    ):
        got = _one(native, f"SELECT st_astext(gbx_st_transformcrs({_geom_sql(g, 4326)}, {target})) AS t")["t"]
        assert got is not None, (g.wkt, target)
    rec("area_of_use_null", {"outside_the_area": seen})


def test_whether_a_native_geometry_accepts_nan_z_is_recorded(native, rec):
    """Does ``GEOMETRY`` hold a vertex whose Z is NaN? GeoBrix refuses it today. The value is
    ISO WKB (type 1002, LINESTRING Z), the form a native value has; the page's EWKB hex is GeoBrix's own input to ``shiftlongitude``, which takes WKB at the Python level."""
    import struct

    iso = struct.pack("<BIIdddddd", 1, 1002, 2, 15.0, 51.0, 5.0, 16.0, 52.0, float("nan"))
    outcome = {}
    try:
        row = _one(native, f"SELECT st_srid(g) AS s, hex(st_asbinary(g)) AS h FROM (SELECT st_geomfromwkb(X'{iso.hex()}', 32633) AS g)")
        outcome["st_geomfromwkb"] = {"accepted": True, "srid": row["s"], "wkb": row["h"]}
    except Exception as e:  # noqa: BLE001
        outcome["st_geomfromwkb"] = {"accepted": False, "error": str(e).split("JVM stacktrace")[0][:300]}
    try:
        from pyspark.sql.types import Geometry

        g = Geometry.fromWKB(iso, 32633)
        outcome["Geometry.fromWKB"] = {"accepted": True, "bytes": bytes(g.getBytes()).hex()}
        n = native.createDataFrame([(g,)], "g geometry(32633)").selectExpr("st_srid(g) AS s").collect()
        outcome["createDataFrame"] = {"accepted": True, "rows": len(n)}
    except Exception as e:  # noqa: BLE001
        outcome["Geometry.fromWKB / createDataFrame"] = {"accepted": False, "error": f"{type(e).__name__}: {str(e).split('JVM stacktrace')[0][:300]}"}
    try:
        row = _one(native, f"SELECT st_z(st_pointn(g, 2)) AS z FROM (SELECT st_geomfromwkb(X'{iso.hex()}', 32633) AS g)")
        outcome["st_z of the NaN vertex"] = {"z": str(row["z"])}
    except Exception as e:  # noqa: BLE001
        outcome["st_z of the NaN vertex"] = {"error": str(e).split("JVM stacktrace")[0][:200]}
    rec("nan_z", outcome)
    # GeoBrix's own refusal stands whatever the runtime does: the Fix text is the page's
    with pytest.raises(Exception) as err:
        native.sql(f"SELECT gbx_st_shiftlongitude(unhex('{EWKB_LINE_Z_NAN}'))").collect()
    assert "Fix: give every vertex a Z" in str(err.value)


def test_st_makevalid_availability_per_channel_is_recorded(native, rec):
    import pyspark.sql.functions as F

    out = {}
    try:
        native.sql("DESCRIBE FUNCTION st_makevalid").collect()
        out["sql_describe"] = True
    except Exception as e:  # noqa: BLE001
        out["sql_describe"] = f"<{type(e).__name__}>"
    try:
        out["sql_call"] = _one(native, "SELECT st_astext(st_makevalid(st_geomfromtext('POLYGON ((0 0, 2 2, 2 0, 0 2, 0 0))', 4326))) AS t")["t"]
    except Exception as e:  # noqa: BLE001
        out["sql_call"] = f"<{type(e).__name__}: {str(e)[:120]}>"
    out["pyspark_function"] = hasattr(F, "st_makevalid")
    try:
        native.range(1).select(F.expr("st_makevalid(st_geomfromtext('POINT (1 2)', 4326))")).collect()
        out["dataframe_expr"] = True
    except Exception as e:  # noqa: BLE001
        out["dataframe_expr"] = f"<{type(e).__name__}>"
    # the GeoBrix function over the same input, at the default level and with the kernel forced
    from databricks.labs.gbx import manager

    gb = {}
    for level in (None, "L0", "L3"):
        try:
            if level:
                manager.register_family(native, ("gbx_st_",), only=["gbx_st_makevalid"], level=level, geometry="native")
            else:
                manager.register(native, only=["gbx_st_makevalid"], geometry="native")
        except Exception as e:  # noqa: BLE001 - a runtime without the built-in cannot force the kernel
            gb[level or "default"] = f"<cannot register: {str(e)[:120]}>"
            continue
        try:
            gb[level or "default"] = _one(
                native, "SELECT st_astext(gbx_st_makevalid(st_geomfromtext('POLYGON ((0 0, 2 2, 2 0, 0 2, 0 0))', 4326))) AS t"
            )["t"]
        except Exception as e:  # noqa: BLE001
            gb[level or "default"] = f"<{type(e).__name__}: {str(e)[:120]}>"
    manager.register(native, only=["gbx_st_makevalid"], geometry="native")
    out["gbx_st_makevalid"] = gb
    out["spark_connect"] = type(native).__module__
    rec("st_makevalid_channels", out)
    assert gb["default"] and not str(gb["default"]).startswith("<"), gb
    assert gb["L3"] and not str(gb["L3"]).startswith("<"), gb


# ----------------------------------------------------------------------------------- struct and array geometry fields


def _chips(spark, wkt="POLYGON ((530000 180000, 532500 180000, 532500 181500, 530000 181500, 530000 180000))", res=3):
    # keep_core_geom true: a core chip then holds its cell's geometry (false leaves it NULL)
    return spark.sql(
        f"SELECT explode(gbx_bng_tessellate(st_geomfromtext('{wkt}', 27700), {res}, true)) AS chip"
    )


def test_a_chip_struct_holds_a_geometry_any_field_and_an_array_of_them_goes_in(native):
    df = _chips(native)
    chip = df.schema["chip"].dataType
    assert type(chip["chip"].dataType).__name__ == "GeometryType", chip
    assert df.count() > 0
    row = _one(native, "SELECT typeof(chip.chip) AS t, st_srid(chip.chip) AS s FROM (SELECT explode(gbx_bng_tessellate("
                       "st_geomfromtext('POLYGON ((530000 180000, 532500 180000, 532500 181500, 530000 181500, 530000 180000))', 27700), 3, true)) AS chip) LIMIT 1")
    assert row["s"] == 27700 and row["t"].startswith("geometry")
    # the _array twin takes an array of chips of one cell, with geometry(any) fields
    _chips(native).createOrReplaceTempView("chips8a")
    arr = native.sql(
        "SELECT chip.cellid AS c, st_srid(gbx_bng_cellunion_array(collect_list(chip))) AS s FROM chips8a GROUP BY chip.cellid"
    ).collect()
    assert arr and {r["s"] for r in arr} == {27700}


def test_the_runtime_refuses_to_order_chips_that_hold_a_geometry_and_sorting_by_cell_id_works(native, rec):
    """Limits note of the docs: ``array_sort(chips)``, ``sort_array(chips)`` and ``ORDER BY chip`` order a struct by all its fields,
    and the runtime refuses an order on a GEOMETRY (INVALID_ORDERING_TYPE). Sort by ``cellid`` with a comparator instead."""
    _chips(native).createOrReplaceTempView("chips8a")
    seen = {}
    for label, sql in (
        ("array_sort(arr)", "SELECT array_sort(collect_list(chip)) FROM chips8a"),
        ("sort_array(arr)", "SELECT sort_array(collect_list(chip)) FROM chips8a"),
        ("ORDER BY struct", "SELECT chip FROM chips8a ORDER BY chip"),
    ):
        try:
            native.sql(sql).collect()
            seen[label] = "accepted"
        except Exception as e:  # noqa: BLE001
            seen[label] = "INVALID_ORDERING_TYPE" if "INVALID_ORDERING_TYPE" in str(e) else f"<{type(e).__name__}>"
    rec("order_chips_with_geometry", seen)
    assert set(seen.values()) == {"INVALID_ORDERING_TYPE"}, seen
    rows = native.sql(
        "SELECT array_sort(collect_list(chip), (a, b) -> IF(a.cellid < b.cellid, -1, IF(a.cellid > b.cellid, 1, 0))) AS s FROM chips8a"
    ).collect()[0]["s"]
    ids = [r["cellid"] for r in rows]
    assert ids == sorted(ids) and len(ids) > 1
    by_id = [r["chip"].cellid for r in native.sql("SELECT chip FROM chips8a ORDER BY chip.cellid").collect()]
    assert by_id == sorted(by_id)


def test_the_grouped_aggregate_runs_over_native_chips(native):
    """GROUPED_AGG arrow_udf (the _agg functions) and the native result, per cell (a union is of the chips of one cell)."""
    _chips(native).createOrReplaceTempView("chips8a")
    for fn in ("gbx_bng_cellunion_agg", "gbx_bng_cellintersection_agg"):
        got = native.sql(
            f"SELECT chip.cellid AS c, typeof({fn}(chip)) AS t, st_srid({fn}(chip)) AS s FROM chips8a GROUP BY chip.cellid"
        ).collect()
        assert got and {r["s"] for r in got} == {27700}, (fn, got[:3])
        assert all(r["t"].startswith("geometry") for r in got), (fn, got[:3])


def test_a_pairwise_chip_chain_at_the_default_level_equals_wkb_mode(native):
    """tessellate -> cellunion at the default level: the same cells and the same union area as wkb mode with BINARY chips."""
    from databricks.labs.gbx import register

    poly = "POLYGON ((530000 180000, 532500 180000, 532500 181500, 530000 181500, 530000 180000))"
    nat = _one(
        native,
        f"SELECT sum(st_area(gbx_bng_cellunion(a.chip, b.chip).chip)) AS area FROM "
        f"(SELECT explode(gbx_bng_tessellate(st_geomfromtext('{poly}', 27700), 3, true)) AS chip) a, "
        f"(SELECT explode(gbx_bng_tessellate(st_geomfromtext('{poly}', 27700), 3, true)) AS chip) b WHERE a.chip.cellid = b.chip.cellid",
    )["area"]
    register(native, only=["gbx_bng_tessellate", "gbx_bng_cellunion"], geometry="wkb")
    try:
        wk = _one(
            native,
            f"SELECT sum(st_area(st_geomfromwkb(gbx_bng_cellunion(a.chip, b.chip).chip))) AS area FROM "
            f"(SELECT explode(gbx_bng_tessellate(st_asbinary(st_geomfromtext('{poly}', 27700)), 3, true)) AS chip) a, "
            f"(SELECT explode(gbx_bng_tessellate(st_asbinary(st_geomfromtext('{poly}', 27700)), 3, true)) AS chip) b WHERE a.chip.cellid = b.chip.cellid",
        )["area"]
    finally:
        register(native, only=["gbx_bng_tessellate", "gbx_bng_cellunion"], geometry="native")
    assert abs(nat - wk) < 1e-6 * max(1.0, abs(wk)), (nat, wk)


# The array-returning functions whose native default is a JVM form where the JAR is there, and the Python level elsewhere
# (Serverless): `explode` over each must work at whichever level the session has.
ARRAY_DEFAULTS = [
    ("gbx_bng_polyfill", "gbx_bng_polyfill({g}, 3)"),
    ("gbx_bng_geomkring", "gbx_bng_geomkring({g}, 3, 1)"),
    ("gbx_bng_geomkloop", "gbx_bng_geomkloop({g}, 3, 1)"),
    ("gbx_bng_tessellate", "gbx_bng_tessellate({g}, 3, true)"),
    ("gbx_custom_polyfill", "gbx_custom_polyfill({g}, gbx_custom_grid(0, 1000000, 0, 1000000, 2, 1000, 1000, 27700), 0)"),
    ("gbx_custom_geomkring", "gbx_custom_geomkring({g}, gbx_custom_grid(0, 1000000, 0, 1000000, 2, 1000, 1000, 27700), 0, 1)"),
    ("gbx_custom_geomkloop", "gbx_custom_geomkloop({g}, gbx_custom_grid(0, 1000000, 0, 1000000, 2, 1000, 1000, 27700), 0, 1)"),
]


@pytest.mark.parametrize("name,call", ARRAY_DEFAULTS, ids=[a[0] for a in ARRAY_DEFAULTS])
def test_explode_and_lateral_view_of_every_array_result_work_at_the_default_level(native, name, call, rec):
    """`SELECT explode(gbx_bng_polyfill(g, 3))` is the canonical way to read the cells. Spark refuses a SQL function inside a generator
    (UNSUPPORTED_SQL_UDF_USAGE), so a native JVM form must not be one: it is a builder under the SQL name. On compute with no JAR the
    default is the Python level, which also explodes. Both give one row per cell."""
    from databricks.labs.gbx import _api

    level = _api.chosen(native)[name][0]
    g = _geom_sql(BOX, 27700)
    native.sql(f"CREATE OR REPLACE TEMPORARY VIEW gbx_rt_explode AS SELECT {g} AS g")
    counts = {}
    for label, sql in (
        ("select", f"SELECT explode({call.format(g=g)}) AS c"),
        ("lateral view", "SELECT t.c FROM gbx_rt_explode LATERAL VIEW explode(" + call.format(g="g") + ") t AS c"),
    ):
        counts[label] = native.sql(sql).count()
    sized = _one(native, f"SELECT size({call.format(g=g)}) AS n")["n"]
    rec("explode_of_array_defaults", {"function": name, "level": level, "rows": counts, "size": sized})
    assert counts["select"] == counts["lateral view"] == sized > 0, (name, level, counts, sized)


FORMS = {
    "GEOMETRY": lambda: _geom_sql(BOX, 27700),
    "BINARY WKB": lambda: f"X'{shapely.to_wkb(BOX, flavor='iso').hex()}'",
    "STRING WKT": lambda: f"'{BOX.wkt}'",
}


@pytest.mark.parametrize("form", list(FORMS))
def test_a_jvm_default_takes_a_geometry_binary_or_string_at_any_level(native, form):
    """The JVM forms (and the Python level behind them where there is no JAR) take every geometry form. Each form gives the cells the
    GEOMETRY gives."""
    reference = _one(native, f"SELECT array_sort(gbx_bng_polyfill({FORMS['GEOMETRY']()}, 3)) AS c")["c"]
    got = _one(native, f"SELECT array_sort(gbx_bng_polyfill({FORMS[form]()}, 3)) AS c")["c"]
    assert got == reference and got


def test_a_jvm_default_takes_a_geography_at_any_level_and_the_kernels_refuse_every_form_but_a_geometry(native):
    """GEOGRAPHY goes to a JVM form (or the Python level) too; a SQL kernel takes a GEOMETRY alone, and Spark refuses the rest at
    analysis with DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION (SQLSTATE 42K09: cannot cast "<type>" to "GEOMETRY(ANY)")."""
    from databricks.labs.gbx import _api

    out = _one(native, "SELECT gbx_st_transformcrs(st_geogfromtext('POINT (11 42)'), 'EPSG:3857') AS g")["g"]
    assert out is not None and out.getSrid() == 3857
    assert _api.chosen(native)["gbx_st_crs"][0] == "L0"
    for source, arg in (
        ("BINARY", "unhex('0101000020E6100000000000000000F03F0000000000000040')"),
        ("STRING", "'SRID=4326;POINT (1 2)'"),
        ("GEOGRAPHY", "st_geogfromtext('POINT (1 2)')"),
    ):
        for call in (f"gbx_st_crs({arg})", f"gbx_st_setcrs({arg}, 'EPSG:3857')"):
            with pytest.raises(Exception) as err:
                native.sql(f"SELECT {call}").collect()
            text = str(err.value)
            assert "CAST_WITHOUT_SUGGESTION" in text and "42K09" in text, (call, text[:400])
            assert f'cannot cast "{source}' in text and 'to "GEOMETRY(ANY)"' in text, (call, text[:400])
            assert "Fix:" not in text
    # gbx_st_makevalid: a SQL kernel where the runtime has st_makevalid, the Python level (which takes every form) where it does not
    level = _api.chosen(native)["gbx_st_makevalid"][0]
    if level == "L0":
        with pytest.raises(Exception, match="CAST_WITHOUT_SUGGESTION"):
            native.sql("SELECT gbx_st_makevalid(unhex('0101000020E6100000000000000000F03F0000000000000040'))").collect()
    else:
        assert level == "L3", level
        assert _one(native, "SELECT gbx_st_makevalid(unhex('0101000020E6100000000000000000F03F0000000000000040')) AS g")["g"] is not None


def test_a_user_struct_and_array_of_geometry_any_go_through_a_native_function(native):
    """A frame with struct<g: geometry(any)> and array<geometry(any)> columns: the fields keep their SRIDs."""
    row = _one(
        native,
        "SELECT st_srid(s.g) AS a, st_srid(arr[0]) AS b, st_srid(arr[1]) AS c FROM (SELECT named_struct('g', st_geomfromtext('POINT (1 2)', 27700)) AS s, "
        "array(st_geomfromtext('POINT (1 2)', 4326), st_geomfromtext('POINT (3 4)', 3857)) AS arr)",
    )
    assert (row["a"], row["b"], row["c"]) == (27700, 4326, 3857)
    arr = _one(
        native,
        "SELECT gbx_st_coverageisvalid_array(transform(array(st_geomfromtext('POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))', 4326), "
        "st_geomfromtext('POLYGON ((1 0, 2 0, 2 1, 1 1, 1 0))', 4326)), x -> x), 0.0) AS v",
    )
    assert arr["v"] is True


def test_a_function_is_registered_as_a_connect_udf_and_runs_native(native, rec):
    """The session registers each native UDF with ``spark.udf.register`` (Connect or classic): one name works at once."""
    from databricks.labs.gbx import manager
    from databricks.labs.gbx.manager import capabilities

    rec("session", {"connect": capabilities.is_connect(native), "spark": native.version, "arrow_udf": bool(capabilities.has(native, "arrow_tile_transport"))})
    out = manager.register(native, only=["gbx_st_reduceprecision", "gbx_st_removerepeatedpoints"], geometry="native")
    row = _one(native, f"SELECT st_srid(gbx_st_removerepeatedpoints({_geom_sql(BOX, 27700)}, 0.0)) AS s")
    assert row["s"] == 27700, out


# ------------------------------------------------------------------------------------------------ the native readers

LAYERS = {
    "gpkg_gbx": ("gpkg/util_wastewater_discharge.gpkg", "GPKG"),
    "geojson_gbx": ("geojson/NYC_Taxi_Zones.geojson", "GeoJSON"),
    "shapefile_gbx": ("shapefile/map.shp", "Shapefile"),
    "file_gdb_gbx": ("gdb/bridges.gdb.zip", "FileGDB"),
}


@pytest.mark.parametrize("fmt", list(LAYERS))
def test_a_native_reader_gives_the_wkb_readers_values_with_one_geometry_srid(native, fmt):
    from databricks.labs.gbx import manager

    manager.register_sources(native)
    rel, _ = LAYERS[fmt]
    path = f"{SAMPLES}/{rel}"
    if not os.path.exists(path):
        pytest.skip(f"the sample {path} is not on this workspace")
    nat = native.read.format(fmt).option("geometry", "native").load(path)
    wkb = native.read.format(fmt).option("geometry", "wkb").load(path)
    g = [f.name for f in nat.schema.fields if type(f.dataType).__name__ == "GeometryType"]
    assert len(g) == 1, nat.schema
    name = g[0]
    srid = nat.schema[name].dataType.srid
    assert srid >= 0 and f"{name}_srid" not in nat.columns
    assert nat.count() == wkb.count()
    want = int(wkb.select(f"{name}_srid").first()[0])
    assert want == srid, (want, srid)
    a = nat.selectExpr(f"hex(st_asbinary({name})) AS h", f"st_srid({name}) AS s").orderBy("h").limit(50).collect()
    b = wkb.selectExpr(f"hex({name}) AS h").orderBy("h").limit(50).collect()
    assert [r["h"] for r in a] == [r["h"] for r in b] and {r["s"] for r in a} == {srid}


def _write_layer(path, driver, crs, geoms):
    import numpy as np
    import pyogrio

    pyogrio.raw.write(
        path,
        geometry=np.array([shapely.to_wkb(g) for g in geoms], dtype=object),
        field_data=[np.arange(len(geoms), dtype="int64")],
        fields=np.array(["n"], dtype=object),
        geometry_type="Point",
        crs=crs,
        driver=driver,
    )


GEN = [
    ("gpkg_gbx", "GPKG", "g.gpkg", "EPSG:27700", 27700),
    ("geojson_gbx", "GeoJSON", "g.geojson", "EPSG:27700", 27700),
    ("shapefile_gbx", "ESRI Shapefile", "g.shp", "EPSG:27700", 27700),
    ("shapefile_gbx", "ESRI Shapefile", "e.shp", "ESRI:54009", 54009),
    ("shapefile_gbx", "ESRI Shapefile", "w.shp", "ESRI:102100", 102100),
    ("gpkg_gbx", "GPKG", "e.gpkg", "ESRI:54009", 54009),
]


@pytest.mark.parametrize("fmt,driver,name,crs,srid", GEN, ids=[f"{g[0]}-{g[3]}" for g in GEN])
def test_a_layer_in_27700_or_an_esri_crs_reads_native_with_that_srid(native, scratch, fmt, driver, name, crs, srid):
    """EPSG:27700 and the ESRI codes in a Python data source worker (OSS PySpark 4.2 refuses them there)."""
    from databricks.labs.gbx import manager
    from pyproj import CRS

    manager.register_sources(native)
    d = f"{scratch.volume}/readers/{fmt}_{srid}_{uuid.uuid4().hex[:6]}"
    os.makedirs(d, exist_ok=True)
    local = f"/tmp/{uuid.uuid4().hex[:8]}_{name}"
    _write_layer(local, driver, CRS(crs).to_wkt() if crs.startswith("ESRI") else crs, [shapely.Point(1000 + i, 2000 + i) for i in range(3)])
    shutil.copyfile(local, f"{d}/{name}")
    for ext in (".prj", ".dbf", ".shx", ".cpg"):
        if os.path.exists(local[:-4] + ext):
            shutil.copyfile(local[:-4] + ext, f"{d}/{name[:-4]}{ext}")
    df = native.read.format(fmt).option("geometry", "native").load(f"{d}/{name}")
    g = [f.name for f in df.schema.fields if type(f.dataType).__name__ == "GeometryType"][0]
    got = df.schema[g].dataType.srid
    # GDAL identifies the ESRI WKT of Web Mercator (ESRI:102100) as EPSG:3857, the same CRS: the layer then reads 3857
    assert got == srid or (srid == 102100 and got == 3857), (srid, got)
    assert df.count() == 3
    assert {r[0] for r in df.selectExpr(f"st_srid({g})").collect()} == {got}
    # the same file read as WKB names the same SRID
    wkb = native.read.format(fmt).option("geometry", "wkb").load(f"{d}/{name}")
    assert int(wkb.select(f"{g}_srid").first()[0]) == got


def test_a_vector_source_registered_twice_reads_in_the_new_mode(native, scratch, rec):
    """What a mode change does: the data source names are registered again in one session (Connect or classic)."""
    from databricks.labs.gbx import _api, manager, register

    d = f"{scratch.volume}/twice"
    os.makedirs(d, exist_ok=True)
    local = f"/tmp/{uuid.uuid4().hex[:8]}_t.gpkg"
    _write_layer(local, "GPKG", "EPSG:4326", [shapely.Point(1, 2), shapely.Point(3, 4)])
    shutil.copyfile(local, f"{d}/t.gpkg")
    path = f"{d}/t.gpkg"

    def kind(df):
        name = next(f.name for f in df.schema.fields if f.name.startswith("geom") and not f.name.endswith(("_srid", "_srid_proj")))
        return type(df.schema[name].dataType).__name__

    seen = []
    try:
        for mode in ("wkb", "native", "wkb", "native"):
            register(native, only=["gbx_st_crs"], geometry=mode)  # a mode change registers the sources again
            manager.register_sources(native, only=["gpkg_gbx"])  # and an explicit register of the one name
            assert _api.geometry_mode(native) == mode
            df = native.read.format("gpkg_gbx").load(path)
            seen.append((mode, kind(df)))
            assert kind(df) == ("GeometryType" if mode == "native" else "BinaryType"), seen
            assert df.count() == 2
    finally:
        register(native, geometry="native")  # the module's mode, whatever happened above
    rec("register_twice", {"sequence": seen})


# ------------------------------------------------------------------------------- Delta: fix_srid, file skipping, 19.17


def _delta_frame(spark, srid, n=6, text_after=False, null_row=False):
    rows = []
    for i in range(n):
        wkt = f"POINT ({1000 + i} {2000 + i})" if srid != 4326 else f"POINT ({10 + i * 0.1} {40 + i * 0.1})"
        rows.append(f"SELECT {i} AS id, 'road' AS kind, gbx_st_makevalid(st_geomfromtext('{wkt}', {srid})) AS geom" + (", 'x' AS t" if text_after else ""))
    if null_row:
        rows.append("SELECT 99 AS id, 'none' AS kind, CAST(NULL AS GEOMETRY(ANY)) AS geom" + (", 'x' AS t" if text_after else ""))
    return spark.sql(" UNION ALL ".join(rows))


@pytest.mark.parametrize("srid", [4326, 27700, 102100, 54009, 3857])
def test_fix_srid_stores_a_function_result_in_a_delta_table_as_geometry_n(native, scratch, srid, rec):
    from databricks.labs.gbx.vectorx.helpers import fix_srid

    df = _delta_frame(native, srid)
    assert df.schema["geom"].dataType.srid < 0  # GEOMETRY(ANY)
    table = f"{scratch.fqn}.fix_{srid}"
    fix_srid(df, "geom").write.format("delta").mode("overwrite").saveAsTable(table)
    back = native.table(table)
    assert back.schema["geom"].dataType.srid == srid and back.count() == 6
    detail = native.sql(f"DESCRIBE DETAIL {table}").first()
    assert "delta" == detail["format"]
    rec(f"fix_srid_delta_{srid}", {"dbr": os.environ.get("DATABRICKS_RUNTIME_VERSION"), "ok": True, "files": detail["numFiles"]})


def test_the_19_17_delta_write_error_on_the_native_path_is_rechecked(native, scratch, rec):
    """The failure DBR 19.17 shows for a GEOMETRY(27700) column, a text column after it and a NULL geometry row
    (``ST_DIFFERENT_SRID_VALUES`` in Delta's statistics). Each variant goes through ``fix_srid`` first. Plain variants must
    write; a variant that fails with the known condition is a runtime fault, recorded, never a pass of GeoBrix."""
    from databricks.labs.gbx.vectorx.helpers import fix_srid

    results = {}
    variants = {
        "plain": dict(text_after=False, null_row=False),
        "text_after": dict(text_after=True, null_row=False),
        "null_row": dict(text_after=False, null_row=True),
        "text_after_and_null_row": dict(text_after=True, null_row=True),
    }
    for label, kw in variants.items():
        table = f"{scratch.fqn}.d1917_{label}"
        try:
            fix_srid(_delta_frame(native, 27700, **kw), "geom").write.format("delta").mode("overwrite").saveAsTable(table)
            results[label] = {"ok": True, "rows": native.table(table).count()}
        except Exception as e:  # noqa: BLE001
            text = str(e)
            cond = next((c for c in ("ST_DIFFERENT_SRID_VALUES", "DELTA_", "TASK_WRITE_FAILED") if c in text), type(e).__name__)
            results[label] = {"ok": False, "condition": cond, "error": text.splitlines()[0][:200]}
    rec("delta_write_recheck", {"dbr": os.environ.get("DATABRICKS_RUNTIME_VERSION"), "spark": native.version, "variants": results})
    assert results["plain"]["ok"], results["plain"]
    for label, r in results.items():
        assert r["ok"] or r["condition"] == "ST_DIFFERENT_SRID_VALUES", (label, r)  # any other failure is a defect


def test_delta_file_skipping_on_a_geometry_n_column_returns_the_right_rows(native, scratch, rec):
    """A correctness smoke only: an ``st_intersects`` filter over a multi-file Delta table with a GEOMETRY(n) column gives the
    rows the same filter gives on the WKB column (the measured pruning is on the Performance page, Native spatial types)."""
    from databricks.labs.gbx.vectorx.helpers import fix_srid

    n = 4000
    df = native.range(n).selectExpr(
        "id", "gbx_st_makevalid(st_geomfromtext(concat('POINT (', cast(id % 100 AS string), ' ', cast(floor(id / 100) AS string), ')'), 27700)) AS geom"
    ).repartitionByRange(8, "id")
    table = f"{scratch.fqn}.skip"
    fix_srid(df, "geom").write.format("delta").mode("overwrite").saveAsTable(table)
    detail = native.sql(f"DESCRIBE DETAIL {table}").first()
    assert detail["numFiles"] > 1
    q = "st_geomfromtext('POLYGON ((10 5, 20 5, 20 15, 10 15, 10 5))', 27700)"
    got = _one(native, f"SELECT count(*) AS c FROM {table} WHERE st_intersects(geom, {q})")["c"]
    want = sum(1 for i in range(n) if 10 <= i % 100 <= 20 and 5 <= i // 100 <= 15)
    assert got == want
    wkb = _one(native, f"SELECT count(*) AS c FROM {table} WHERE st_intersects(st_geomfromwkb(st_asbinary(geom), 27700), {q})")["c"]
    assert wkb == want
    plan = "\n".join(r[0] for r in native.sql(f"EXPLAIN FORMATTED SELECT count(*) FROM {table} WHERE st_intersects(geom, {q})").collect())
    rec("delta_skipping_smoke", {"files": detail["numFiles"], "rows": got, "plan_mentions_data_filters": "DataFilters" in plan or "PushedFilters" in plan})


# ----------------------------------------------------------------------------------------------- GeoParquet equality


def test_geoparquet_of_a_native_frame_equals_the_file_of_the_wkb_frame(native, scratch, rec):
    from databricks.labs.gbx import manager
    from databricks.labs.gbx.geoparquet import gbx_geoparquet_write

    manager.register_sources(native)
    path = f"{SAMPLES}/gpkg/util_wastewater_discharge.gpkg"
    if not os.path.exists(path):
        pytest.skip(f"the sample {path} is not on this workspace")
    nat = native.read.format("gpkg_gbx").option("geometry", "native").load(path).limit(200)
    wkb = native.read.format("gpkg_gbx").option("geometry", "wkb").load(path).limit(200)
    out_n, out_w = f"{scratch.volume}/gpq_native", f"{scratch.volume}/gpq_wkb"
    rn = gbx_geoparquet_write(native, nat, out_n, mode="overwrite")
    rw = gbx_geoparquet_write(native, wkb, out_w, mode="overwrite")
    assert rn["version"] == rw["version"] and rn["rows"] == rw["rows"]
    import sys

    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "formats"))
    from _helpers import logical_types

    assert logical_types(out_n) == logical_types(out_w)
    a = native.read.parquet(out_n)
    b = native.read.parquet(out_w)
    assert a.schema.simpleString() == b.schema.simpleString()
    g = [f.name for f in a.schema.fields if type(f.dataType).__name__ == "GeometryType"][0]
    ha = sorted(r[0] for r in a.selectExpr(f"hex(st_asbinary({g}))").collect())
    hb = sorted(r[0] for r in b.selectExpr(f"hex(st_asbinary({g}))").collect())
    assert ha == hb
    rec("geoparquet_native_vs_wkb", {"logical": {k: list(v) for k, v in logical_types(out_n).items()}, "rows": rn["rows"]})


# -------------------------------------------------------------------- the GDAL engine rows and the FILE viewshed


def _dem(path, srid=32633, size=64):
    import numpy as np
    import rasterio
    from rasterio.transform import from_origin

    yy, xx = np.mgrid[0:size, 0:size]
    data = (100 + 30 * np.sin(xx / 6.0) * np.cos(yy / 7.0)).astype("float32")
    with rasterio.open(path, "w", driver="GTiff", height=size, width=size, count=1, dtype="float32",
                       crs=f"EPSG:{srid}", transform=from_origin(500000.0, 4500640.0, 10.0, 10.0)) as dst:
        dst.write(data, 1)


@pytest.fixture(scope="module")
def dem(native, scratch):
    from databricks.labs.gbx import manager

    manager.register(native, only=["gbx_rst_fromcontent", "gbx_rst_viewshed", "gbx_rst_contour", "gbx_rst_polygonize"], geometry="native")
    manager.register_sources(native, only=["gtiff_gbx"])
    d = f"{scratch.volume}/dem"
    os.makedirs(d, exist_ok=True)
    local = f"/tmp/{uuid.uuid4().hex[:8]}_dem.tif"
    _dem(local)
    shutil.copyfile(local, f"{d}/dem.tif")
    return d


def test_contour_rows_are_native_geometries_with_the_raster_srid(native, dem):
    native.read.format("binaryFile").load(f"{dem}/dem.tif").selectExpr("gbx_rst_fromcontent(content, 'GTiff') AS tile").createOrReplaceTempView("dem_bytes")
    rows = native.sql("SELECT c.geom_wkb AS g, c.value AS v FROM (SELECT explode(gbx_rst_contour(tile, array(), 10.0D, 0.0D, 'elev')) AS c FROM dem_bytes)").collect()
    assert rows
    kinds = {type(r["g"]).__name__ for r in rows}
    assert kinds <= {"Geometry"}, kinds
    assert {r["g"].getSrid() for r in rows} == {32633}


def test_polygonize_rows_are_native_geometries_with_the_raster_srid(native, dem):
    native.read.format("binaryFile").load(f"{dem}/dem.tif").selectExpr("gbx_rst_fromcontent(content, 'GTiff') AS tile").createOrReplaceTempView("dem_bytes")
    rows = native.sql("SELECT p.geom_wkb AS g FROM dem_bytes, LATERAL gbx_rst_polygonize(tile, 1, 8) p LIMIT 20").collect()
    assert rows and {r["g"].getSrid() for r in rows} == {32633}


def test_a_viewshed_of_a_file_tile_takes_a_native_observer(native, dem, rec):
    """A virtual tile (a path, no bytes) with a GEOMETRY observer in native mode: the FILE reference is minted in the wrapper."""
    from databricks.labs.gbx import register
    from databricks.labs.gbx.ds import file_gbx

    supported = file_gbx.file_supported(native)
    rec("file_type", {"file_supported": bool(supported)})
    if not supported:
        pytest.skip("this runtime has no FILE type here (file_supported() is False)")
    native.read.format("gtiff_gbx").load(f"{dem}/dem.tif").createOrReplaceTempView("dem_tiles")
    obs = "st_geomfromtext('POINT (500320 4500320)', 32633)"
    nat = _one(native, f"SELECT gbx_rst_avg(gbx_rst_viewshed(tile, {obs}, 10.0D, 1.6D, 500.0D))[0] AS m FROM dem_tiles")["m"]
    assert nat is not None and 0.0 <= nat <= 255.0
    # the wkb session gives the same raster from the same observer as EWKB
    register(native, only=["gbx_rst_viewshed"], geometry="wkb")
    try:
        wk = _one(native, f"SELECT gbx_rst_avg(gbx_rst_viewshed(tile, st_asewkb({obs}), 10.0D, 1.6D, 500.0D))[0] AS m FROM dem_tiles")["m"]
    finally:
        register(native, only=["gbx_rst_viewshed"], geometry="native")
    assert nat == wk, (nat, wk)


# ----------------------------------------------------------------------------------------------------- probes (recorded)


def test_probe_a_pentagon_cell_bbox_at_the_python_level(native, rec):
    """Why the Python level answers an error for a pentagon cell the kernel boxes: the text it raises, recorded."""
    from databricks.labs.gbx import manager

    out = {}
    for level in ("L3", "L0"):
        try:
            manager.register_family(native, ("gbx_h3_",), only=["gbx_h3_cell_bbox"], level=level, geometry="native")
            out[level] = str(_one(native, "SELECT to_json(gbx_h3_cell_bbox(595025768316690431))")[0])
        except Exception as e:  # noqa: BLE001
            out[level] = f"<{type(e).__name__}: {str(e)[:1500]}>"
    try:
        out["h3_isvalid"] = _one(native, "SELECT h3_isvalid(595025768316690431), h3_ispentagon(595025768316690431)").asDict()
    except Exception as e:  # noqa: BLE001
        out["h3_isvalid"] = f"<{type(e).__name__}>"
    manager.register(native, only=["gbx_h3_cell_bbox"], geometry="native")
    rec("pentagon_bbox", out)
