"""TDD: verify that light UDF factories embed registered PROJ grid dirs in their closures."""

import pytest
from pyspark.sql.types import IntegerType

from databricks.labs.gbx.core import proj_grids
from databricks.labs.gbx.pyrx import _udf


@pytest.fixture(autouse=True)
def _clear():
    proj_grids.set_registered_dirs([], replace=True)
    yield
    proj_grids.set_registered_dirs([], replace=True)


def _closure_consts(fn):
    # pandas_udf/udf wrap the inner function; reach the wrapped callable's constants. A transparent wrapper
    # (functools.wraps: the tile UDFs' ``_plain``) is looked through, link by link, down to the function written.
    inner = getattr(fn, "func", None) or getattr(fn, "__wrapped__", None) or fn
    consts = set()
    while inner is not None:
        code = getattr(inner, "__code__", None)
        if code:
            consts |= set(c for c in code.co_consts if isinstance(c, tuple))
        # closure freevars
        for cell in getattr(inner, "__closure__", None) or ():
            try:
                v = cell.cell_contents
            except ValueError:
                continue
            if isinstance(v, tuple):
                consts.add(v)
        inner = getattr(inner, "__wrapped__", None)
    return consts


# ---------------------------------------------------------------------------
# _udf.py pandas_udf/scalar_udf factories
# ---------------------------------------------------------------------------


def test_factory_captures_registered_dirs(
    spark,
):  # noqa: ARG001 — activates SparkSession
    proj_grids.set_registered_dirs(["/Volumes/a/grids"])
    udf = _udf.tile_scalar_udf(core_fn=lambda ds: 1, return_type=IntegerType())
    assert ("/Volumes/a/grids",) in _closure_consts(udf)


def test_factory_captures_empty_when_none_registered(spark):  # noqa: ARG001
    udf = _udf.tile_scalar_udf(core_fn=lambda ds: 1, return_type=IntegerType())
    assert () in _closure_consts(udf)


# ---------------------------------------------------------------------------
# Fix: pyrx functions.py raster CRS-transform / clip factory UDFs
# ---------------------------------------------------------------------------


def test_transformcrs_sql_factory_captures_dirs(spark):
    """_build_transformcrs_sql_udf captures registered dirs into the UDF closure."""
    proj_grids.set_registered_dirs(["/Volumes/proj/grids"])
    from databricks.labs.gbx.pyrx import functions as prx

    _grid_dirs = tuple(proj_grids.get_registered_dirs())
    udf = prx._build_transformcrs_sql_udf(_grid_dirs)
    assert ("/Volumes/proj/grids",) in _closure_consts(udf)


def test_transformcrs_column_api_factory_captures_dirs(spark):
    """_build_uf_transformcrs (used by rst_transformcrs per-call) captures dirs."""
    proj_grids.set_registered_dirs(["/Volumes/proj/grids"])
    from databricks.labs.gbx.pyrx import functions as prx

    _grid_dirs = tuple(proj_grids.get_registered_dirs())
    udf = prx._build_uf_transformcrs(_grid_dirs)
    assert ("/Volumes/proj/grids",) in _closure_consts(udf)


def test_transformcrs_factories_empty_when_none_registered(spark):
    """Both transformcrs factories capture empty tuple when no dirs registered."""
    from databricks.labs.gbx.pyrx import functions as prx

    sql_udf = prx._build_transformcrs_sql_udf(())
    col_udf = prx._build_uf_transformcrs(())
    assert () in _closure_consts(sql_udf)
    assert () in _closure_consts(col_udf)


def test_a_pickled_tile_udf_hands_the_dirs_to_the_worker_function(spark, monkeypatch):
    """The function a worker unpickles still calls the transform with the dirs captured on the driver: the proof the
    closure test above stands for, run through a pickle round trip (as Spark ships the UDF).
    """
    from pyspark import cloudpickle

    from databricks.labs.gbx.pyrx import functions as prx

    # patched before the pickle: a function pickled by value takes the module globals it names as they are then
    monkeypatch.setattr(prx, "_tile_is_empty", lambda tile: False)
    monkeypatch.setattr(
        prx,
        "_transformcrs_tile",
        lambda tile, crs, grid_dirs=None: ("transformed with", grid_dirs),
    )

    def shipped(grid_dirs):
        udf = prx._build_transformcrs_sql_udf(grid_dirs)
        return cloudpickle.loads(cloudpickle.dumps(udf.func))

    proj_grids.set_registered_dirs(["/Volumes/proj/grids"])
    worker_fn = shipped(tuple(proj_grids.get_registered_dirs()))
    assert worker_fn({"raster": b"x"}, "EPSG:4326") == (
        "transformed with",
        ("/Volumes/proj/grids",),
    )
    # with none registered, the worker gets the empty tuple
    assert shipped(())({"raster": b"x"}, "EPSG:4326") == ("transformed with", ())
