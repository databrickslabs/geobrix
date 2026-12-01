"""
Tests for the "Run a function once after a shuffle" examples (grid_run_once_sql.py).

Each form returns the same rows. The plain form evaluates the function twice (an inferred ``size(...) > 0`` filter is
pushed below the shuffle); the OUTER form and the struct form evaluate it once. The count is that of the Python UDF
nodes of the function in the physical plan, which is what the user can read with EXPLAIN.
"""

import sys
from pathlib import Path

import pytest

_API_DIR = Path(__file__).parent
sys.path.insert(0, str(_API_DIR))
sys.path.insert(0, str(_API_DIR.parent))

try:
    from . import grid_run_once_sql as ex
except (ModuleNotFoundError, ImportError):
    import grid_run_once_sql as ex


@pytest.fixture(scope="module")
def rasters_view(spark):
    from databricks.labs import gbx
    from pyspark.sql import functions as F

    from _fixtures import multiband_tile_df  # noqa: PLC0415

    gbx.register(spark)
    # one scan under the repartition: a union of two scans would take the pushed filter once for each
    multiband_tile_df(spark).select(F.lit("a").alias("path"), "tile").createOrReplaceTempView(
        "rasters"
    )
    yield
    spark.catalog.dropTempView("rasters")


def _rows(spark, sql):
    return sorted(tuple(r) for r in spark.sql(sql).collect())


def _evaluations(spark, sql):
    plan = "\n".join(r[0] for r in spark.sql("EXPLAIN " + sql).collect())
    return sum(
        1
        for line in plan.splitlines()
        if "EvalPython" in line and "rastertogrid_partial" in line
    )


def test_the_three_forms_return_the_same_rows(spark, rasters_view):
    plain = _rows(spark, ex.run_once_plain_sql_example())
    assert plain  # the case is not vacuous
    assert _rows(spark, ex.run_once_cte_sql_example()) == plain
    assert _rows(spark, ex.run_once_direct_sql_example()) == plain
    assert _rows(spark, ex.run_once_outer_sql_example()) == plain
    assert _rows(spark, ex.run_once_struct_sql_example()) == plain


def test_the_plain_form_evaluates_the_function_twice(spark, rasters_view):
    assert _evaluations(spark, ex.run_once_plain_sql_example()) == 2


def test_the_outer_form_evaluates_the_function_once(spark, rasters_view):
    assert _evaluations(spark, ex.run_once_outer_sql_example()) == 1


def test_the_struct_form_evaluates_the_function_once(spark, rasters_view):
    assert _evaluations(spark, ex.run_once_struct_sql_example()) == 1


def test_a_cte_holding_the_call_evaluates_it_twice(spark, rasters_view):
    assert _evaluations(spark, ex.run_once_cte_sql_example()) == 2


def test_a_call_written_directly_inside_inline_evaluates_once(spark, rasters_view):
    # Spark 4.0: no filter is inferred on the call itself, so nothing is pushed below the shuffle
    assert _evaluations(spark, ex.run_once_direct_sql_example()) == 1


def test_a_view_holding_the_call_evaluates_it_twice(spark, rasters_view):
    spark.sql(
        "CREATE OR REPLACE TEMP VIEW cells_view AS "
        "SELECT gbx_rst_h3_rastertogrid_partial(tile, 7) AS cells "
        "FROM (SELECT /*+ REPARTITION(64, path) */ path, tile FROM rasters)"
    )
    sql = "SELECT c.band, c.cellid, c.count FROM cells_view LATERAL VIEW inline(cells) c"
    assert _evaluations(spark, sql) == 2
