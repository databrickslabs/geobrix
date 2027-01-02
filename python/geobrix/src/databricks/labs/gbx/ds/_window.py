"""Clip-safe AOI windowing for raster reads: ``pyrx.core._window``, re-exported for the readers that import it here.

It lives in the light core so the Unity Catalog handlers can use it
without importing this package (whose ``__init__`` needs PySpark), and stay importable in any Python environment.
"""

from databricks.labs.gbx.pyrx.core._window import (  # noqa: F401
    window_for_bbox,
    window_for_geom,
)
