"""Puts the series folder on sys.path so the tests import the `chicago` package the way a notebook does."""
import sys
from pathlib import Path

NBDIR = Path(__file__).resolve().parent.parent
if str(NBDIR) not in sys.path:
    sys.path.insert(0, str(NBDIR))


import pytest  # noqa: E402


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    """A local Spark session (the dev container's); these tests need no cluster and no network."""
    from pyspark.sql import SparkSession

    s = (SparkSession.builder.master("local[1]").appName("chicago-tests")
         .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1").getOrCreate())
    yield s
    s.stop()
