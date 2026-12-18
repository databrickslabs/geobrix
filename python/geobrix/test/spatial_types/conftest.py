"""Fixtures of the native-spatial-types tests (``-m spatial_types``): a local Spark session with the geospatial types on.

The types exist from PySpark 4.2 (``pyspark.sql.types.GeometryType``), and the SQL functions that build and read them
need ``spark.sql.geospatial.enabled=true``. The host venv is PySpark 4.0, so a test module of this kind skips there
(a module-level ``pytest.skip`` at its top); ``gbx:test:pyrx --spatial-types`` runs them in the PySpark 4.2 venv.

(``test/native`` is another thing: the native-payload tests, for the GDAL and loader natives.)
"""

import dataclasses

import pytest


@pytest.fixture(scope="module", autouse=True)
def _python_level():
    """A known level state for every test module of this dir, whatever ran before it.

    These tests are about the Python level (the JVM takes BINARY and STRING only). ``test/manager``'s ``spark`` fixture starts
    a session with the staged JAR (when one is built), and a module of this dir that then shares that session's JVM (its
    ``newSession()`` sees the same classpath) would register its functions at the JVM level and fail on the JAR's expressions,
    or not, by the order the files run in. For the length of each module the capability probe reports no usable JAR, so
    ``register`` picks the Python level; no session is stopped or changed, and the probes are forgotten again at the end of the
    module, so a test of another dir that runs later probes the JAR as it is. With no JAR in the JVM the probe is unchanged.
    """
    from databricks.labs.gbx.manager import capabilities

    real = capabilities._detect_uncached

    def python_level(spark, need_jvm):
        caps = real(spark, need_jvm)
        if caps.jar is None:
            return caps
        why = "the spatial_types tests run at the Python level"
        return dataclasses.replace(
            caps, jar=None, jar_reason=why, gdal_reason=why, jvm_gdal=""
        )

    capabilities._detect_uncached = python_level
    capabilities._CACHE.clear()  # a probe an earlier dir cached (it found the JAR) must not answer here
    try:
        yield
    finally:
        capabilities._detect_uncached = real
        capabilities._CACHE.clear()


@pytest.fixture(scope="session")
def native_spark():
    types = pytest.importorskip("pyspark.sql.types")
    if not hasattr(types, "GeometryType"):
        pytest.skip("PySpark has no GEOMETRY type (needs 4.2 or later)")
    from pyspark.sql import SparkSession

    # a session another fixture of this process made is shared, never stopped by this one
    shared = (
        SparkSession.getActiveSession()
        or getattr(SparkSession, "_instantiatedSession", None)
    ) is not None
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("spatial-types-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.geospatial.enabled", "true")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.conf.set("spark.sql.geospatial.enabled", "true")
    yield spark
    if not shared:
        spark.stop()
