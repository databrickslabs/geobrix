import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

from chicago.tables import twin_name, with_twins


def _hex(c):
    """A local stand-in for the product's h3_h3tostring (the Spark of the dev container has no H3 functions)."""
    return F.lower(F.hex(F.col(c)))


@pytest.fixture(scope="module")
def df(spark):
    schema = StructType([
        StructField("site_id", StringType()),
        StructField("site_h3_cellid", LongType()),
        StructField("h3_r15", LongType()),
        StructField("spot_h3_15", LongType()),
        StructField("count", LongType()),
        StructField("note_cellid_text", StringType()),
    ])
    return spark.createDataFrame([("a", 255, 16, 17, 4, "x")], schema)


def test_twin_names():
    assert twin_name("site_h3_cellid") == "site_h3"
    assert twin_name("cellid") == "h3"
    assert twin_name("h3_r15") == "h3_r15_str"
    assert twin_name("spot_h3_15") == "spot_h3_15_str"
    assert twin_name("count") is None


def test_with_twins_adds_site_h3_beside_bigint_cellid(df):
    out = with_twins(df, to_string=_hex)
    cols = out.columns
    assert cols.index("site_h3") == cols.index("site_h3_cellid") + 1
    assert dict(out.dtypes)["site_h3"] == "string"
    assert out.select("site_h3").first()[0] == "ff"


def test_with_twins_covers_h3_named_bigints(df):
    out = with_twins(df, to_string=_hex)
    assert dict(out.dtypes)["h3_r15_str"] == "string"
    assert dict(out.dtypes)["spot_h3_15_str"] == "string"
    assert "count_str" not in out.columns


def test_with_twins_leaves_a_string_column_alone(df):
    out = with_twins(df, to_string=_hex)
    assert "note_cellid_text_str" not in out.columns
    assert dict(out.dtypes)["note_cellid_text"] == "string"
    assert len(out.columns) == len(df.columns) + 3


def test_with_twins_is_idempotent(df):
    once = with_twins(df, to_string=_hex)
    assert with_twins(once, to_string=_hex).columns == once.columns


# ---- persist: create, skip when it exists, force and rewrite, columns changed ----------------------------------------
# The default twin function is the product's h3_h3tostring, which the Spark of the dev container does not have, so these
# tests swap it for a local stand-in; the product function itself first runs on Databricks.


@pytest.fixture
def local_twin(monkeypatch):
    from chicago import tables

    monkeypatch.setattr(tables, "_product_h3_to_string", _hex)


def _frame(spark, rows):
    schema = StructType([StructField("site_id", StringType()), StructField("site_h3_cellid", LongType())])
    return spark.createDataFrame(rows, schema)


def test_persist_creates_the_table_with_twins(spark, local_twin):
    from chicago.tables import persist

    name = "persist_create"
    spark.sql(f"DROP TABLE IF EXISTS {name}")
    out = persist(spark, _frame(spark, [("a", 255), ("b", 4095)]), name)
    assert out.columns == ["site_id", "site_h3_cellid", "site_h3"]
    assert sorted(r["site_h3"] for r in spark.table(name).collect()) == ["ff", "fff"]


def test_persist_skips_a_table_that_exists_and_force_writes_it_again(spark, local_twin, capsys):
    from chicago.tables import persist

    name = "persist_skip"
    spark.sql(f"DROP TABLE IF EXISTS {name}")
    persist(spark, _frame(spark, [("a", 1)]), name)
    again = persist(spark, _frame(spark, [("a", 1), ("b", 2)]), name)
    assert again.count() == 1  # the table that exists is read back, not rewritten
    assert "exists (skip" in capsys.readouterr().out
    forced = persist(spark, _frame(spark, [("a", 1), ("b", 2)]), name, force=True)
    assert forced.count() == 2


def test_persist_rewrite_and_changed_columns_write_again(spark, local_twin, capsys):
    from chicago.tables import persist

    name = "persist_rewrite"
    spark.sql(f"DROP TABLE IF EXISTS {name}")
    persist(spark, _frame(spark, [("a", 1)]), name)
    assert persist(spark, _frame(spark, [("a", 1), ("b", 2)]), name, rewrite=True).count() == 2
    changed = persist(spark, _frame(spark, [("c", 3)]).withColumn("extra", F.lit(1)), name)
    assert "columns changed" in capsys.readouterr().out
    assert changed.columns == ["site_id", "site_h3_cellid", "site_h3", "extra"] and changed.count() == 1


def test_default_twin_function_is_the_product_h3_to_string():
    from chicago.tables import _product_h3_to_string

    assert "h3_h3tostring(`site_h3_cellid`)" in str(_product_h3_to_string("site_h3_cellid"))


def test_persist_where_creates_the_table_from_its_ddl_and_replaces_only_the_rows_that_match():
    from unittest.mock import MagicMock

    from pyspark.sql.types import DoubleType

    from chicago.tables import persist_where

    spark, df = MagicMock(), MagicMock()
    spark.catalog.tableExists.return_value = False
    spark.table.return_value.schema = StructType([StructField("run_id", StringType()), StructField("shock", StringType()), StructField("x", DoubleType())])
    persist_where(spark, df, "sim_x", where="shock = 'none'", ddl="run_id STRING, shock STRING, x DOUBLE")
    spark.sql.assert_called_once_with("CREATE TABLE IF NOT EXISTS sim_x (run_id STRING, shock STRING, x DOUBLE) USING DELTA")
    cols = df.select.call_args.args
    assert [str(c).split("AS ")[-1].strip("`'>") for c in cols] == ["run_id", "shock", "x"]      # the table's order and its types
    w = df.select.return_value.write
    w.format.assert_called_once_with("delta")
    w.format.return_value.mode.assert_called_once_with("overwrite")
    w.format.return_value.mode.return_value.option.assert_called_once_with("replaceWhere", "shock = 'none'")
    w.format.return_value.mode.return_value.option.return_value.saveAsTable.assert_called_once_with("sim_x")
    spark.catalog.tableExists.return_value = True
    spark.sql.reset_mock()
    persist_where(spark, df, "sim_x", where="shock = 'none'", ddl="run_id STRING")
    spark.sql.assert_not_called()                       # an existing table is not created again
