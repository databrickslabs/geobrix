"""Fixtures of the native-spatial-types tests (``-m spatial_types``): a local Spark session with the geospatial types on.

The types exist from PySpark 4.2 (``pyspark.sql.types.GeometryType``), and the SQL functions that build and read them
need ``spark.sql.geospatial.enabled=true``. The host venv is PySpark 4.0, so a test module of this kind skips there
(a module-level ``pytest.skip`` at its top); ``gbx:test:pyrx --spatial-types`` runs them in the PySpark 4.2 venv.

(``test/native`` is another thing: the native-payload tests, for the GDAL and loader natives.)
"""

import pytest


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
