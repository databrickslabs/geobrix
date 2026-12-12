"""Put the lakeflow/ directory (the parent of tests/) on sys.path so that `from verify import probes` resolves
when pytest runs from the repo root or from inside lakeflow/."""

import sys
from pathlib import Path

_LAKEFLOW_DIR = Path(__file__).resolve().parent.parent
if str(_LAKEFLOW_DIR) not in sys.path:
    sys.path.insert(0, str(_LAKEFLOW_DIR))
# The pipeline puts its own folder on the path, so its modules import each other by bare name (`from _geo import ...`).
_TRANSFORMATIONS = str(_LAKEFLOW_DIR / "transformations")
if _TRANSFORMATIONS not in sys.path:
    sys.path.insert(0, _TRANSFORMATIONS)


import pytest  # noqa: E402


@pytest.fixture(autouse=True)
def _no_volume_waits(monkeypatch):
    """The validators and the task wait on a slow Volume; a test file that is not there should not wait."""
    from land import sources

    monkeypatch.setattr(sources, "READ_WAIT", 0.0)


def pytest_configure(config):
    config.addinivalue_line("markers", "spatial_types: needs PySpark 4.2 with the GEOMETRY type (.venv-spatial)")


@pytest.fixture(scope="session")
def spark():
    """A local Spark with the geospatial types on and the GeoBrix readers registered."""
    import os

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]")
        .appName("strata-lakeflow-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.geospatial.enabled", "true")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    from databricks.labs.gbx import manager

    manager.register_sources(session, only=["file_gdb_gbx", "shapefile_gbx", "geojson_gbx"])
    yield session
    session.stop()


@pytest.fixture(scope="session")
def fixtures(tmp_path_factory):
    sys.path.insert(0, str(_LAKEFLOW_DIR / "tests" / "fixtures"))
    from make_fixtures import make_all

    return make_all(tmp_path_factory.mktemp("strata_fixtures"))
