"""Smoke test of the local Spark Connect tier (see spark_connect_local in conftest.py)."""


def test_a_local_connect_session_runs_a_dataframe_op(spark_connect_local):
    from pyspark.sql.connect.session import SparkSession as ConnectSession

    assert isinstance(
        spark_connect_local, ConnectSession
    )  # a Connect client, not classic
    rows = spark_connect_local.range(5).selectExpr("id * 2 AS d").collect()
    assert [r.d for r in rows] == [0, 2, 4, 6, 8]


def test_a_multi_batch_arrow_table_keeps_every_row_through_connect(spark_connect_local):
    """Spark 4.0.0's Connect server reads only the first record batch of a local relation
    and drops the rest silently (SPARK-53342, fixed in 4.0.1 and 4.1.0)."""
    import pyarrow as pa

    from databricks.labs.gbx.core._arrow import to_spark_df

    table = pa.Table.from_batches(
        [
            pa.record_batch({"k": pa.array([2 * i, 2 * i + 1], pa.int64())})
            for i in range(3)
        ]
    )
    assert len(table.to_batches()) == 3
    for schema in (None, "k BIGINT"):
        df = to_spark_df(spark_connect_local, table, schema)
        assert df.count() == 6
        assert sorted(r["k"] for r in df.collect()) == list(range(6))
