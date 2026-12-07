"""Fixtures for the tile-table suites: ONE local Delta session for the whole directory.

``delta_session`` stops any live session that lacks the Delta extension, so two sessions in one package would stop
each other. Every Spark test here asks for ``spark`` (or ``spark_delta``), which are the same session, and carries
``pytestmark = pytest.mark.delta`` so the root conftest puts the Delta jars on the classpath.
"""

import pytest

from ..zarr.conftest import delta_session


@pytest.fixture(scope="package")
def spark_delta(tmp_path_factory):
    """The local Delta session (the recipe of test/zarr/conftest.py), one for the directory."""
    from test._provided_spark import cover, wanted

    session = delta_session(tmp_path_factory.mktemp("delta_wh"))
    if wanted():
        cover(session)
    yield session
    session.stop()


@pytest.fixture(scope="package")
def spark(spark_delta):
    """The same session as ``spark_delta``."""
    return spark_delta
