"""Fixtures of the GeoParquet and lakehouse-format doc tests, on Databricks (gbx:test:python-dbr).

Each session makes its own schema in GBX_GPQ_TEST_CATALOG (default geospatial_docs), with one Volume. It copies the
fixture files there and drops the schema at the end, tables and files included. The tests run on DBR 18, DBR 19 and
Serverless environment 6. An expectation that differs by runtime branches on the measured capability or on Spark's
version (DBR 19 and environment 6 run Spark 4.2).
"""

import os
import sys
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _helpers import copy_tree  # noqa: E402

FIXTURES = Path(__file__).resolve().parent / "fixtures"


@pytest.fixture(scope="session")
def gpq(spark_with_geobrix):
    from databricks.labs.gbx.geoparquet._caps import caps_for

    spark = spark_with_geobrix
    catalog = os.environ.get("GBX_GPQ_TEST_CATALOG", "geospatial_docs")
    schema = "gbx_gpq_doc_" + uuid.uuid4().hex[:8]
    spark.sql(f"CREATE SCHEMA {catalog}.{schema}")
    try:
        spark.sql(f"CREATE VOLUME {catalog}.{schema}.v")
        volume = f"/Volumes/{catalog}/{schema}/v"
        copy_tree(FIXTURES, volume + "/fixtures")
        copy_tree(FIXTURES / "folders" / "al_epsg27700", volume + "/raw/roads_epsg")
        copy_tree(FIXTURES / "folders" / "al_projjson27700", volume + "/raw/roads_projjson")
        yield SimpleNamespace(spark=spark, catalog=catalog, schema=schema, volume=volume,
                              fixtures=volume + "/fixtures", caps=caps_for(spark))  # fmt: skip
    finally:
        spark.sql(f"DROP SCHEMA IF EXISTS {catalog}.{schema} CASCADE")
