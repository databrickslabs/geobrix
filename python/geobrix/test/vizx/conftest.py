"""The cube viewer reads Zarr stores through the zarr suite's local Delta session."""

from test.zarr.conftest import (  # noqa: F401  (the fixture, re-exported to this directory)
    spark_delta,
)

import pytest


def pytest_collection_modifyitems(config, items):
    """Mark a vizx test that runs on the Delta session ``delta``, so the root conftest puts the Delta jars
    on the JVM classpath before the session starts (as it does for every test in test/zarr).
    """
    for item in items:
        if "spark_delta" in item.fixturenames:
            item.add_marker(pytest.mark.delta)
