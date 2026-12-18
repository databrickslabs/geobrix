"""Fixtures of the GeoParquet suites: the Parquet fixture files and a local Spark session.

The fixture files are small Parquet files with GEOMETRY / GEOGRAPHY logical types or a GeoParquet `geo` key, written
once (probe passes 1-3, and fixtures/make_extra.py) so every run reads identical bytes. Local Spark 4.0 cannot read a
logical-type footer and has no st_* functions: those tests stop at the plan, or use the stand-ins of
databricks.labs.gbx.bench.product_stand_ins on 1.x WKB files. Databricks runs the rest (docs/tests-dbr/python/formats).
"""

import json
import logging
import os
import sys
from pathlib import Path

import pytest

FIXTURES = Path(__file__).resolve().parent / "fixtures"

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


@pytest.fixture(scope="session")
def fixtures_dir() -> Path:
    return FIXTURES


@pytest.fixture(scope="session")
def expected() -> dict:
    return json.loads((FIXTURES / "expected.json").read_text())


@pytest.fixture(scope="module")
def spark():
    logging.getLogger("py4j").setLevel(logging.ERROR)
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]")
        .appName("gbx-geoparquet-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
