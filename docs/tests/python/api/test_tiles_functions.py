"""
Tests for the tile-id examples (`tiles_functions_sql.py`, `tiles_functions_python.py`).

Every example runs against the registered functions and meets its check; every example has a non-empty
`*_output` constant.
"""

import pytest

from . import tiles_functions_python as py_examples
from . import tiles_functions_sql as sql_examples

Z14 = (14, 8185, 5449)
Z14_ID = 129743575  # pmtiles.tile.zxy_to_tileid(14, 8185, 5449)


@pytest.fixture(autouse=True)
def _tile_functions(spark):
    from databricks.labs.gbx import manager as gbx_manager

    gbx_manager.register_family(spark, ("gbx_tile_", "gbx_tiles_time_token"), level="L3")


def test_tile_id_sql_example(spark):
    row = spark.sql(sql_examples.tile_id_sql_example()).collect()[0]
    assert row["tile_id"] == Z14_ID


def test_tile_zxy_sql_example(spark):
    row = spark.sql(sql_examples.tile_zxy_sql_example()).collect()[0]
    assert (row["zxy"].z, row["zxy"].x, row["zxy"].y) == Z14


def test_tile_id_python_example(spark):
    assert py_examples.tile_id_python_example(spark) == Z14_ID


def test_tile_zxy_python_example(spark):
    got = py_examples.tile_zxy_python_example(spark)
    assert (got.z, got.x, got.y) == Z14


def test_tiles_time_token_sql_example(spark):
    rows = spark.sql(sql_examples.tiles_time_token_sql_example()).collect()
    assert [r["token"] for r in rows] == ["20260601T12Z", "20260601T12Z"]


def test_tiles_time_token_python_example(spark):
    assert py_examples.tiles_time_token_python_example(spark) == "20260601T12Z"


def test_every_example_has_an_output():
    for mod, suffix in ((sql_examples, "sql"), (py_examples, "python")):
        names = [n for n in dir(mod) if n.endswith(f"_{suffix}_example")]
        assert sorted(names) == [
            f"tile_id_{suffix}_example",
            f"tile_zxy_{suffix}_example",
            f"tiles_time_token_{suffix}_example",
        ]
        for name in names:
            out = getattr(mod, f"{name}_output", None)
            assert isinstance(out, str) and out.strip(), f"empty output constant: {name}"
