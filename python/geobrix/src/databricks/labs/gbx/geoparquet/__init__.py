"""GeoBrix GeoParquet: read, evaluate and write GeoParquet 1.0, 1.1 and 2.0 (Python level, no JAR).

Public names are imported lazily (PEP 562): importing ``databricks.labs.gbx.geoparquet`` imports no PySpark, pyarrow or
shapely; importing a name loads only the module that defines it.
"""

import importlib

_FUNCTIONS = "databricks.labs.gbx.geoparquet.functions"
_ERRORS = "databricks.labs.gbx.geoparquet.errors"
# public name -> (module, attribute)
_EXPORTS = {
    "gbx_geoparquet_read": (_FUNCTIONS, "gbx_geoparquet_read"),
    "reader": (_FUNCTIONS, "reader"),
    "GeoParquetReader": (_FUNCTIONS, "GeoParquetReader"),
    "gbx_geoparquet_evaluate": (_FUNCTIONS, "gbx_geoparquet_evaluate"),
    "gbx_geoparquet_write": (_FUNCTIONS, "gbx_geoparquet_write"),
    "GeoParquetError": (_ERRORS, "GeoParquetError"),
    "GeoParquetWarning": (_ERRORS, "GeoParquetWarning"),
}

__all__ = list(_EXPORTS)


def __getattr__(name):
    try:
        module, attr = _EXPORTS[name]
    except KeyError:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}") from None
    value = getattr(importlib.import_module(module), attr)
    globals()[name] = value
    return value


def __dir__():
    return sorted({*globals(), *_EXPORTS})
