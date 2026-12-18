"""Fixtures of the GeoParquet and lakehouse-format doc tests, on Databricks (gbx:test:python-dbr).

Each session makes its own schema in GBX_GPQ_TEST_CATALOG (default geospatial_docs), with one Volume. It copies the
fixture files there and drops the schema at the end, tables and files included. The tests run on DBR 18, DBR 19 and
Serverless environment 6. An expectation that differs by runtime branches on the measured capability or on Spark's
version (DBR 19 and environment 6 run Spark 4.2).
"""

import importlib.metadata
import os
import sys
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _helpers import copy_tree, is_connect  # noqa: E402
from _records import DEFAULT_RESULTS_DIR, Recorder, runtime_tag  # noqa: E402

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


def pytest_configure(config):
    config.addinivalue_line("markers", "smoke: the GeoParquet smoke subset for DBR 17.3 and Serverless environment 5")
    config.addinivalue_line("markers", "pipeline: creates a Lakeflow pipeline in the workspace; run on its own")
    config.addinivalue_line("markers", "tiles: the tile-table doc examples and end-to-end suite")
    config.addinivalue_line("markers", "terrain: the terrain tile doc examples and end-to-end suite")
    config.addinivalue_line("markers", "terrain_perf: terrain pyramid against the imagery pyramid (run on Serverless)")


def _version(name: str) -> str:
    try:
        return importlib.metadata.version(name)
    except importlib.metadata.PackageNotFoundError:
        return "missing"


def _photon(spark) -> dict:
    """Whether Photon runs the plan, read from a plan (an EXPLAIN is a read: no conf is set)."""
    try:
        text = "\n".join(r[0] for r in spark.sql(
            "EXPLAIN FORMATTED SELECT sum(id) FROM range(100000) GROUP BY id % 7").collect())  # fmt: skip
        return {"photon_in_plan": "Photon" in text}
    except Exception as e:  # a runtime that refuses EXPLAIN here: report, never fail the run
        return {"photon_in_plan": f"unknown: {type(e).__name__}"}


def runtime_info(spark, caps) -> dict:
    import pyspark

    try:
        from databricks.labs.gbx.manager import capabilities

        arrow_udf = bool(capabilities.has(spark, "arrow_tile_transport"))
    except Exception as e:  # reported, not fatal
        arrow_udf = f"unknown: {type(e).__name__}"
    return {
        "dbr": os.environ.get("DATABRICKS_RUNTIME_VERSION", "unknown"), "pyspark": pyspark.__version__,
        "python": sys.version.split()[0], "connect": is_connect(spark), "spark_version_informational": caps.spark_version,
        "geometry_27700": caps.geometry_ok(27700), "geography_4326": caps.geography_ok(4326),
        "geography_4269": caps.geography_ok(4269), "arrow_udf": arrow_udf,
        "pyarrow": _version("pyarrow"), "shapely": _version("shapely"), "pyproj": _version("pyproj"),
        "geobrix": _version("geobrix"), **_photon(spark),
    }  # fmt: skip


@pytest.fixture(scope="session")
def rec(request, gpq):
    """``rec(id, value, ok=True)`` records a measurement; ``with rec.timed(id):`` times a block. The records go to
    ``<results dir>/<runtime tag>-<suite>.json`` on a Volume that outlives the schema this session drops."""
    import pyspark

    reporter = request.config.pluginmanager.get_plugin("terminalreporter")
    emit = (lambda line: reporter.write_line(line)) if reporter is not None else print  # noqa: E731
    markexpr = request.config.getoption("markexpr", "") or ""
    r = Recorder(os.environ.get("GBX_GPQ_RESULTS_DIR", DEFAULT_RESULTS_DIR), runtime_tag(pyspark_version=pyspark.__version__),
                 markexpr, runtime_info(gpq.spark, gpq.caps), emit)  # fmt: skip
    r("runtime", r.info)
    yield r
    r.flush()
    emit("GPQ-RESULTS " + ", ".join(r.written))


@pytest.fixture(scope="session")
def built(gpq):
    """The driver-built files of _gpq_files.build_all, on the session's Volume."""
    from _gpq_files import build_all

    return build_all(gpq.volume + "/built", FIXTURES)
