"""The Zarr data-cube end-to-end suite's inputs: a synthetic Gulf-coast cube and the recipe builders of the doc tests.

The cube is the size of the Hurricane Ida example (80 x 100 cells of 0.25 degrees), so the build costs what a real
one does, with ``t2m`` as its variable so the SQL recipes of ``docs/tests/python/api/zarr_cube_sql_examples.py`` read
its tables unchanged. That file is the doc-test twin: the notebook runner packs it beside this one.
"""

import importlib.util
import re
from pathlib import Path

import numpy as np

_TWIN = Path(__file__).resolve().parents[3] / "tests" / "python" / "api" / "zarr_cube_sql_examples.py"
_spec = importlib.util.spec_from_file_location("zarr_cube_sql_examples", _TWIN)
recipes = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(recipes)

START = np.datetime64("2021-08-26T00:00:00", "ns")
NY, NX, LON0 = 80, 100, -105.0  # 15 to 35 north, 105 to 80 west: the wells, lines and fields of the recipes lie inside


def axes():
    return 34.875 - 0.25 * np.arange(NY), LON0 + 0.125 + 0.25 * np.arange(NX)


def step(k):
    """The 2 m temperature of hour ``k``: smooth in space, a little warmer each hour. The same whenever it is made."""
    lat, lon = axes()
    base = 285.0 + 10.0 * np.outer(np.sin(np.radians(lat)), np.cos(np.radians(lon)))
    return (base + 0.5 * k).astype("f4")


def dataset(start, hours):
    """``hours`` hourly steps of the cube from step ``start``, as an ``xarray.Dataset`` that ``gbx_zarr_write`` takes."""
    import xarray as xr

    lat, lon = axes()
    data = np.stack([step(k) for k in range(start, start + hours)])
    time = START + np.arange(start, start + hours).astype("timedelta64[h]")
    return xr.Dataset(
        {"t2m": (("time", "latitude", "longitude"), data)},
        coords={"time": time, "latitude": lat, "longitude": lon},
    )


def write_store(spark, table, root, hours):
    """gbx_zarr_write: the cube's first ``hours`` hours as a managed store."""
    from databricks.labs.gbx.zarr import gbx_zarr_write

    return gbx_zarr_write(
        dataset(0, hours),
        table,
        root=root,
        spark=spark,
        chunks={"time": 1, "latitude": 40, "longitude": 50},
        shards={"time": 4, "latitude": 80, "longitude": 100},
    )


def append_hours(spark, table, start, hours):
    """gbx_zarr_write(mode="append"): ``hours`` more hours, from step ``start``."""
    from databricks.labs.gbx.zarr import gbx_zarr_write

    return gbx_zarr_write(dataset(start, hours), table, mode="append", append_dim="time", spark=spark)


KEEP_PREFIX = "gbx_zarr_e2e_"


def keep_schema(name):
    """The schema a kept run uses, checked before any SQL runs: the e2e drops it with CASCADE, so it must be its own."""
    if name is None:
        return None
    if not re.fullmatch(KEEP_PREFIX + r"[a-z0-9_]+", name):
        raise ValueError(
            f"GBX_ZARR_E2E_KEEP={name!r} is not a schema this suite may drop: its name must start with {KEEP_PREFIX!r} "
            f"and hold only lower-case letters, digits and underscores, because a kept run drops it with CASCADE. "
            f"Fix: pass a name such as {KEEP_PREFIX}keep1."
        )
    return name
