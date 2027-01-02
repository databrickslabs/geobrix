"""Clip-safe AOI windowing for raster reads: ``pyrx.core._window``, re-exported for the readers that import it here.

It lives in the light core so the Unity Catalog handlers, which run where PySpark is not installed, can use it
without importing this package (whose ``__init__`` needs PySpark).
"""

from databricks.labs.gbx.pyrx.core._window import (  # noqa: F401
    window_for_bbox,
    window_for_geom,
)
