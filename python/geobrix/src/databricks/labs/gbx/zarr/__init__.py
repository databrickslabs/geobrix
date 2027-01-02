"""GeoBrix transactional, versioned Zarr stores (light tier, no JAR).

Public names are imported lazily (PEP 562): importing ``databricks.labs.gbx.zarr``
never imports ``zarr``, ``numcodecs``, ``tensorstore``, ``obstore`` or PySpark.
Importing a name (``from databricks.labs.gbx.zarr import ZarrWriteConflict``) loads
only the module that defines it. Install the stack with the env6 wheel's ``[zarr]`` extra on
DBR 19 and Serverless environment 6 (``"geobrix[zarr] @ <the +env6 wheel>"``). The plain
wheel's ``geobrix[zarr_dbr19]`` is the same pins for the development loop.
"""

import importlib

# public name -> (module, attribute). Later tasks add their functions here.
_EXPORTS = {
    "ZarrError": ("databricks.labs.gbx.zarr.errors", "ZarrError"),
    "ZarrWriteConflict": ("databricks.labs.gbx.zarr.errors", "ZarrWriteConflict"),
    "ZarrStoreDrift": ("databricks.labs.gbx.zarr.errors", "ZarrStoreDrift"),
    "ZarrReadOnly": ("databricks.labs.gbx.zarr.errors", "ZarrReadOnly"),
    "ZarrGridMismatch": ("databricks.labs.gbx.zarr.errors", "ZarrGridMismatch"),
    "ZarrVersionUnavailable": (
        "databricks.labs.gbx.zarr.errors",
        "ZarrVersionUnavailable",
    ),
    "ZarrAccessUnavailable": (
        "databricks.labs.gbx.zarr.errors",
        "ZarrAccessUnavailable",
    ),
    "ZarrUnsupported": ("databricks.labs.gbx.zarr.errors", "ZarrUnsupported"),
    "ZarrOwnershipError": ("databricks.labs.gbx.zarr.errors", "ZarrOwnershipError"),
    "gbx_zarr_register": ("databricks.labs.gbx.zarr.functions", "gbx_zarr_register"),
    "gbx_zarr_read": ("databricks.labs.gbx.zarr.functions", "gbx_zarr_read"),
    "gbx_zarr_sample": ("databricks.labs.gbx.zarr.functions", "gbx_zarr_sample"),
    "gbx_zarr_zonal_stats": (
        "databricks.labs.gbx.zarr.functions",
        "gbx_zarr_zonal_stats",
    ),
    "gbx_zarr_sample_lines": (
        "databricks.labs.gbx.zarr.functions",
        "gbx_zarr_sample_lines",
    ),
    "gbx_zarr_sync": ("databricks.labs.gbx.zarr.functions", "gbx_zarr_sync"),
    "gbx_zarr_write": ("databricks.labs.gbx.zarr.functions", "gbx_zarr_write"),
    "gbx_zarr_optimize": ("databricks.labs.gbx.zarr.functions", "gbx_zarr_optimize"),
    "gbx_zarr_vacuum": ("databricks.labs.gbx.zarr.functions", "gbx_zarr_vacuum"),
    "gbx_zarr_tag": ("databricks.labs.gbx.zarr.functions", "gbx_zarr_tag"),
    "gbx_zarr_untag": ("databricks.labs.gbx.zarr.functions", "gbx_zarr_untag"),
    "gbx_zarr_history": ("databricks.labs.gbx.zarr.functions", "gbx_zarr_history"),
    "gbx_zarr_restore": ("databricks.labs.gbx.zarr.functions", "gbx_zarr_restore"),
    "gbx_zarr_export": ("databricks.labs.gbx.zarr.functions", "gbx_zarr_export"),
    "gbx_zarr_pyramid": ("databricks.labs.gbx.zarr.functions", "gbx_zarr_pyramid"),
    "BLOCKS_SCHEMA": ("databricks.labs.gbx.zarr.functions", "BLOCKS_SCHEMA"),
    "CURRENT_BUILD_SQL": ("databricks.labs.gbx.zarr._catalog", "CURRENT_BUILD_SQL"),
    "CURRENT_BUILD_PORTABLE_SQL": (
        "databricks.labs.gbx.zarr._catalog",
        "CURRENT_BUILD_PORTABLE_SQL",
    ),
    "block_to_numpy": ("databricks.labs.gbx.zarr.functions", "block_to_numpy"),
    "block_to_xarray": ("databricks.labs.gbx.zarr.functions", "block_to_xarray"),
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
