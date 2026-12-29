"""
Python examples for the tile functions (`tile_id`, `tile_zxy`, `tiles_time_token`).

Each `<name>_python_example(spark)` returns the value the docs show next to `<name>_python_example_output`, and
`test_tiles_functions.py` runs it.
"""


from pyspark.sql import functions as f  # noqa: E402


def tile_id_python_example(spark):
    """The PMTiles tile id of an XYZ tile (a zoom 14 tile over London)."""
    from databricks.labs.gbx.tiles import functions as tx  # noqa: PLC0415

    df = spark.createDataFrame([(14, 8185, 5449)], "z INT, x INT, y INT")
    result = df.select(tx.tile_id("z", "x", "y").alias("tile_id")).first()
    return result["tile_id"]


tile_id_python_example_output = """
+---------+
|tile_id  |
+---------+
|129743575|
+---------+
"""


def tile_zxy_python_example(spark):
    """The zoom, column and row of a PMTiles tile id."""
    from databricks.labs.gbx.tiles import functions as tx  # noqa: PLC0415

    df = spark.createDataFrame([(129743575,)], "tile_id BIGINT")
    result = df.select(tx.tile_zxy("tile_id").alias("zxy")).first()
    return result["zxy"]


tile_zxy_python_example_output = """
+----------------+
|zxy             |
+----------------+
|{14, 8185, 5449}|
+----------------+
"""


def tiles_time_token_python_example(spark):
    """The path token of the hourly step that holds a time (a TIMESTAMP_NTZ column)."""
    from databricks.labs.gbx.tiles import functions as tx  # noqa: PLC0415

    df = spark.sql("SELECT TIMESTAMP_NTZ'2026-06-01 12:05:00' AS t")
    result = df.select(tx.tiles_time_token("t", f.lit("PT1H")).alias("token")).first()
    return result["token"]


tiles_time_token_python_example_output = """
+------------+
|token       |
+------------+
|20260601T12Z|
+------------+
"""
