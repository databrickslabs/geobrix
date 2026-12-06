"""GeoBrix GeoParquet: read, evaluate and write GeoParquet 1.0, 1.1 and 2.0 (Python level, no JAR).

Public names are imported lazily (PEP 562): importing ``databricks.labs.gbx.geoparquet`` imports no PySpark, pyarrow or
shapely; importing a name loads only the module that defines it.
"""

import importlib

# public name -> (module, attribute). The public-API task fills it.
_EXPORTS: dict = {}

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
    return sorted([*globals(), *_EXPORTS])
