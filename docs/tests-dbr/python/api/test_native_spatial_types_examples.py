"""Runs the examples of docs/docs/api/native-spatial-types.mdx that need GEOMETRY and GEOGRAPHY, on Databricks.

The module registers the session in native mode, runs each example, and puts the session back in the default mode.
It skips where the runtime has no GEOMETRY type (open-source PySpark before 4.2), and fails there on a cluster run
(``GBX_DBR_CLUSTER=1``). The forced JVM form needs the JAR on dedicated compute and skips without it.
``GBX_DBR_SCRATCH_SCHEMA`` names the schema where the storing example makes (and drops) its table; the default is ``default``.
"""

import importlib.util
import os
import sys
import uuid
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
import native_spatial_types_examples as ex  # noqa: E402

# the examples that run in the default mode too: the same file name, so load it under its own module name
_spec = importlib.util.spec_from_file_location(
    "docker_native_spatial_types_examples",
    Path(__file__).resolve().parents[3] / "tests" / "python" / "api" / "native_spatial_types_examples.py",
)
docker_ex = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(docker_ex)

pytestmark = [pytest.mark.databricks, pytest.mark.spatial_sql]

ON_CLUSTER = os.environ.get("GBX_DBR_CLUSTER") == "1"
SCHEMA = os.environ.get("GBX_DBR_SCRATCH_SCHEMA", "default")
NO_SRID_FIX = 'Fix: register with geometry="wkb" to keep a CRS without an SRID.'
NAN_Z_FIX = (
    "Fix: give every vertex a Z, drop Z first with st_force2d, "
    'or register with geometry="wkb" to keep partial Z.'
)


def _need_native_types():
    from pyspark.sql import types as T

    if not hasattr(T, "GeometryType"):
        if ON_CLUSTER:
            pytest.fail("this runtime has no GEOMETRY type")
        pytest.skip("this PySpark has no GEOMETRY type")


@pytest.fixture(scope="module")
def native(spark):
    """A session in native mode, registered by the page's own example; the default mode comes back at the end."""
    _need_native_types()
    from databricks.labs.gbx import register

    try:
        spark.sql("SELECT st_geomfromtext('POINT (0 0)')").collect()
    except Exception as err:  # noqa: BLE001
        if ON_CLUSTER:
            raise
        pytest.skip(f"the product ST functions are not available here: {err}")
    ns = {"spark": spark}
    exec(ex.REGISTER_NATIVE_PYTHON, ns)  # noqa: S102 - the page's own example
    from databricks.labs.gbx import _api

    assert _api.geometry_mode(spark) == "native"
    yield spark
    ns["register"](spark, geometry="wkb")
    assert _api.geometry_mode(spark) == "wkb"


def _one(spark, sql):
    return spark.sql(sql).collect()[0]


def test_register_goes_back_to_the_default_mode(spark):
    _need_native_types()
    from databricks.labs.gbx import _api, register

    ns = {"spark": spark, "register": register}
    register(spark, only=["gbx_st_crs"], geometry="native")
    exec(ex.REGISTER_WKB_PYTHON, ns)  # noqa: S102
    assert _api.geometry_mode(spark) == "wkb"


def test_the_python_level_takes_every_form_in_the_default_mode(spark):
    """The default mode takes every form of a geometry under one name (the page's first example)."""
    _need_native_types()
    from databricks.labs.gbx import _api, register

    register(spark, only=["gbx_st_crs"], geometry="wkb")
    assert _api.geometry_mode(spark) == "wkb"
    row = _one(spark, docker_ex.INPUT_FORMS_SQL)
    assert (row["ewkt"], row["ewkb"], row["wkt"], row["wkb"]) == ("EPSG:4326", "EPSG:4326", None, None)


def test_a_native_default_takes_a_geometry_and_the_other_forms_convert_first(native):
    from databricks.labs.gbx import _api

    assert _api.chosen(native)["gbx_st_crs"][0] == "L0"  # the default of a native session: a SQL kernel
    row = _one(native, ex.NATIVE_INPUT_FORMS_SQL)
    assert row["geometry"] == "EPSG:3857"
    assert row["from_wkb"] == row["from_wkt"] == row["from_geography"] == "EPSG:4326"


@pytest.mark.parametrize(
    "sql,source",
    [
        (ex.WKB_REFUSED_SQL, "BINARY"),
        (ex.WKT_REFUSED_SQL, "STRING"),
        (ex.GEOGRAPHY_REFUSED_SQL, "GEOGRAPHY"),
    ],
    ids=["wkb", "wkt", "geography"],
)
def test_wkb_wkt_and_geography_are_refused_by_spark_at_analysis_with_the_type_mismatch(native, sql, source):
    """The error is Spark's, not a GeoBrix Fix: DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION, SQLSTATE 42K09 (a SQL function casts its
    argument to GEOMETRY(ANY)). There is no implicit cast from GEOGRAPHY. Measured on DBR 19, DBR 17.3 and Serverless."""
    with pytest.raises(Exception) as err:
        native.sql(sql).collect()
    text = str(err.value)
    assert "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION" in text and "42K09" in text, text[:300]
    assert f'cannot cast "{source}' in text, text[:300]
    assert 'to "GEOMETRY(ANY)"' in text, text[:300]
    assert "Fix:" not in text


def test_a_geography_converts_with_its_own_srid_or_a_cast_to_the_same_srid(native):
    row = _one(
        native,
        """SELECT gbx_st_crs(CAST(g AS GEOMETRY(4326))) AS by_cast,
                  gbx_st_crs(st_geomfromwkb(st_asbinary(g), st_srid(g))) AS by_srid
           FROM (SELECT st_geogfromtext('POINT (1 2)') AS g)""",
    )
    assert row["by_cast"] == row["by_srid"] == "EPSG:4326"


def test_a_result_is_geometry_any_with_the_srid_of_its_input(native):
    row = _one(native, ex.OUTPUT_TYPE_SQL)
    assert row["type"].lower().startswith("geometry")
    assert row["srid"] == 3857


def test_each_rule_sets_the_srid_the_page_says(native):
    row = _one(native, ex.SRID_RULES_SQL)
    assert row["input_rule"] == 4326
    assert row["target_rule"] == 27700
    assert row["bng_cell"] == 27700
    assert row["quadbin_cell"] == 4326
    assert row["grid_cell"] == 27700


def test_a_name_that_states_its_format_keeps_it(native):
    row = _one(native, ex.FORMAT_NAMES_SQL)
    assert row["aswkb"].lower() == "binary"
    assert row["aswkt"].lower().split(" collate ")[0] == "string"  # a runtime may name the collation: "string collate utf8_binary"


def test_a_geography_comes_back_a_geometry_and_st_geogfromwkb_goes_back(native):
    row = _one(native, ex.GEOGRAPHY_ROUND_TRIP_SQL)
    assert row["result_type"].lower().startswith("geometry")
    assert row["srid"] == 4326
    assert row["geography"] is not None
    assert native.sql(ex.GEOGRAPHY_ROUND_TRIP_SQL).schema["geography"].dataType.simpleString().lower().startswith("geography")


def test_a_crs_with_no_srid_is_refused_with_its_fix(native):
    with pytest.raises(Exception) as err:
        native.sql(ex.NO_SRID_SQL).collect()
    assert NO_SRID_FIX in str(err.value)
    assert docker_ex.FIX_TEXTS["no_srid"] == NO_SRID_FIX


def test_a_vertex_with_no_z_is_refused_with_its_fix(native):
    with pytest.raises(Exception) as err:
        native.sql(ex.NAN_Z_SQL).collect()
    assert NAN_Z_FIX in str(err.value)
    assert docker_ex.FIX_TEXTS["nan_z"] == NAN_Z_FIX


def test_fix_srid_gives_a_stored_column_its_fixed_type(native):
    df = native.sql("SELECT gbx_st_makevalid(st_geomfromtext('POINT (1 2)', 4326)) AS geom")
    assert df.schema["geom"].dataType.srid < 0  # GEOMETRY(ANY)
    table = f"{SCHEMA}.gbx_native_fix_srid_{uuid.uuid4().hex[:8]}"
    try:
        exec(ex.FIX_SRID_PYTHON, {"spark": native, "df": df, "table": table})  # noqa: S102
        assert native.table(table).schema["geom"].dataType.srid == 4326
        assert native.table(table).count() == 1
    finally:
        native.sql(f"DROP TABLE IF EXISTS {table}")


def test_fix_srid_refuses_two_srids_srid_zero_a_missing_geometry_and_a_wrong_column(native):
    from databricks.labs.gbx.vectorx.helpers import fix_srid

    with pytest.raises(ValueError) as err:
        fix_srid(native.sql(ex.MIXED_SRID_SQL), "geom")
    assert "3857" in str(err.value) and "4326" in str(err.value)
    assert str(err.value).endswith(docker_ex.FIX_TEXTS["fix_srid_mixed"].replace("<col>", "geom"))

    zero = native.sql("SELECT gbx_st_makevalid(st_geomfromtext('POINT (1 2)')) AS geom")
    with pytest.raises(ValueError) as err:
        fix_srid(zero, "geom")
    assert str(err.value).endswith(docker_ex.FIX_TEXTS["fix_srid_zero"].replace("<col>", "geom"))

    # a layer with no CRS reads as GEOMETRY(0): a fixed type, with no CRS to store
    fixed_zero = native.sql("SELECT st_geomfromtext('POINT (1 2)') AS geom")
    assert fixed_zero.schema["geom"].dataType.srid == 0
    with pytest.raises(ValueError) as err:
        fix_srid(fixed_zero, "geom")
    assert str(err.value).endswith(docker_ex.FIX_TEXTS["fix_srid_zero"].replace("<col>", "geom"))

    empty = native.sql("SELECT gbx_st_makevalid(st_geomfromtext('POINT (1 2)', 4326)) AS geom WHERE false")
    with pytest.raises(ValueError) as err:
        fix_srid(empty, "geom")
    assert str(err.value).endswith(docker_ex.FIX_TEXTS["fix_srid_null"].replace("<col>", "geom"))

    with pytest.raises(ValueError, match="not a GEOMETRY"):
        fix_srid(native.sql("SELECT 1 AS geom"), "geom")


def test_a_native_read_has_one_fixed_geometry_column(native):
    sample_nyc_subway_shp = _sample_shp()
    from databricks.labs.gbx import manager

    manager.register_sources(native, only=["shapefile_gbx"])
    ns = {"spark": native, "path": sample_nyc_subway_shp}
    exec(ex.READ_NATIVE_PYTHON, ns)  # noqa: S102
    df = ns["df"]
    assert "geom_0_srid" not in df.columns and "geom_0_srid_proj" not in df.columns
    srid = df.schema["geom_0"].dataType.srid
    assert srid >= 0
    wkb = native.read.format("shapefile_gbx").option("geometry", "wkb").load(sample_nyc_subway_shp)
    assert int(wkb.select("geom_0_srid").first()[0]) == srid
    assert df.count() == wkb.count()


@pytest.fixture(scope="module")
def volume(spark):
    """A Volume the cluster's executors share with the driver (a writer's task writes there; a driver's local temp dir is not shared)."""
    catalog = os.environ.get("GBX_GPQ_TEST_CATALOG", "geospatial_docs")
    schema = "gbx_native_ex_" + uuid.uuid4().hex[:8]
    spark.sql(f"CREATE SCHEMA {catalog}.{schema}")
    spark.sql(f"CREATE VOLUME {catalog}.{schema}.v")
    try:
        yield Path(f"/Volumes/{catalog}/{schema}/v")
    finally:
        spark.sql(f"DROP SCHEMA IF EXISTS {catalog}.{schema} CASCADE")


def test_a_native_column_is_a_writer_input_and_the_layer_keeps_its_srid(native, volume):
    tmp_path = volume
    sample_nyc_subway_shp = _sample_shp()
    from databricks.labs.gbx import manager

    manager.register_sources(native, only=["shapefile_gbx", "gpkg_gbx"])
    df = native.read.format("shapefile_gbx").option("geometry", "native").load(sample_nyc_subway_shp)
    out_path = str(tmp_path / "subway.gpkg")
    exec(ex.WRITE_NATIVE_PYTHON, {"spark": native, "df": df, "out_path": out_path})  # noqa: S102
    back = native.read.format("gpkg_gbx").option("geometry", "wkb").load(out_path)
    assert back.count() == df.count()
    # the written layer names its geometry column by its own rule ("geom"); the SRID column follows it
    geom = next(f.name for f in back.schema.fields if f.name.startswith("geom") and not f.name.endswith(("_srid", "_srid_proj")))
    assert int(back.select(f"{geom}_srid").first()[0]) == df.schema["geom_0"].dataType.srid


def _sample_shp():
    path = "/Volumes/geospatial_docs/geobrix/data/shapefile/map.shp"
    if not os.path.exists(path):
        pytest.skip(f"the sample {path} is not on this workspace")
    return path


def _wkb_hex(spark, sql):
    return [bytes(r[0]).hex() for r in spark.sql(sql).collect()]


def test_the_python_level_can_be_forced_to_take_every_form_and_the_default_comes_back(native):
    ns = {"spark": native}
    with pytest.raises(Exception, match="DATATYPE_MISMATCH"):
        native.sql(ex.WKB_REFUSED_SQL).collect()
    exec(ex.FORCE_L3_PYTHON, ns)  # noqa: S102
    assert ns["levels"]["gbx_st_crs"].level == "L3"
    assert _one(native, ex.FORCE_L3_SQL)["crs"] == "EPSG:4326"
    exec(ex.DEFAULT_LEVEL_PYTHON, ns)  # noqa: S102
    from databricks.labs.gbx import _api

    assert _api.chosen(native)["gbx_st_crs"][0] == "L0"
    with pytest.raises(Exception, match="DATATYPE_MISMATCH"):
        native.sql(ex.WKB_REFUSED_SQL).collect()


def test_the_built_in_sql_kernel_of_makevalid_gives_the_python_answer(native):
    bowtie = "st_geomfromtext('POLYGON ((0 0, 2 2, 2 0, 0 2, 0 0))', 4326)"
    query = f"SELECT st_asbinary(gbx_st_makevalid({bowtie}))"
    try:
        native.sql("DESCRIBE FUNCTION st_makevalid").collect()
    except Exception as err:  # noqa: BLE001
        pytest.skip(f"the runtime has no built-in st_makevalid: {str(err)[:80]}")
    from databricks.labs.gbx import _api, register
    from databricks.labs.gbx.manager import register_family

    register(native, only=["gbx_st_makevalid"])
    assert _api.chosen(native)["gbx_st_makevalid"][0] == "L0"
    at_default = _wkb_hex(native, query)
    register_family(native, ("gbx_st_",), only=["gbx_st_makevalid"], level="L3", geometry="native")
    at_python = _wkb_hex(native, query)
    register(native, only=["gbx_st_makevalid"])
    equal = native.sql(
        f"SELECT st_equals(st_geomfromwkb(X'{at_default[0]}'), st_geomfromwkb(X'{at_python[0]}'))"
    ).first()[0]
    assert equal is True


def test_the_jvm_form_is_the_default_on_dedicated_compute_and_gives_the_python_answer(native):
    from databricks.labs.gbx import _api, register
    from databricks.labs.gbx.manager import capabilities, register_family

    if capabilities.is_connect(native):
        pytest.skip("the JVM level cannot be installed from a Spark Connect session (Serverless): it needs dedicated compute")
    levels = register(native, only=["gbx_bng_polyfill"])
    if levels["gbx_bng_polyfill"].level != "L1":
        if ON_CLUSTER:
            pytest.fail(f"no JVM level on this cluster: {levels['gbx_bng_polyfill'].reasons}")
        pytest.skip(f"no JVM level here: {levels['gbx_bng_polyfill'].reasons}")
    import shapely

    square = shapely.box(530000, 180000, 531500, 181500)
    native.createDataFrame([(bytes(shapely.to_wkb(square)),)], ["wkb"]).createOrReplaceTempView("shapes")
    try:
        # the JVM form takes the BINARY as it is, and a GEOMETRY made from it, and gives the cells the Python level gives
        at_jvm = sorted(_one(native, "SELECT gbx_bng_polyfill(wkb, 3) AS cells FROM shapes")["cells"])
        at_jvm_geometry = sorted(
            _one(native, "SELECT gbx_bng_polyfill(st_geomfromwkb(wkb, 27700), 3) AS cells FROM shapes")["cells"]
        )
        exploded = sorted(r[0] for r in native.sql("SELECT explode(gbx_bng_polyfill(wkb, 3)) FROM shapes").collect())
        register_family(native, ("gbx_bng_",), only=["gbx_bng_polyfill"], level="L3", geometry="native")
        assert _api.chosen(native)["gbx_bng_polyfill"][0] == "L3"
        at_python = sorted(_one(native, "SELECT gbx_bng_polyfill(wkb, 3) AS cells FROM shapes")["cells"])
    finally:
        register(native, only=["gbx_bng_polyfill"])
        native.catalog.dropTempView("shapes")
    assert at_jvm == at_jvm_geometry == exploded == at_python and at_jvm
