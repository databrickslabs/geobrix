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
