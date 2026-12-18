"""one_task_per_row: every scene gets a task of its own (hash partitioning of 25 ids does not)."""

import pytest
from land.fanout import one_task_per_row


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    pyspark_sql = pytest.importorskip("pyspark.sql")
    session = (
        pyspark_sql.SparkSession.builder.master("local[2]")
        .appName("fanout")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("wh")))
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.mark.parametrize("n", [1, 7, 25])
def test_each_row_lands_in_its_own_partition(spark, n):
    from pyspark.sql import functions as F

    df = spark.range(n).withColumnRenamed("id", "idx")  # JVM only: no Python worker
    parts = one_task_per_row(df, n).select(F.spark_partition_id().alias("p"))
    assert parts.distinct().count() == n


def test_a_hash_repartition_of_the_same_ids_collides(spark):
    """The reason for the range partitioning: 25 ids hashed into 25 partitions share partitions."""
    from pyspark.sql import functions as F

    df = spark.range(25).withColumnRenamed("id", "idx")
    parts = df.repartition(25, "idx").select(F.spark_partition_id().alias("p"))
    assert parts.distinct().count() < 25
