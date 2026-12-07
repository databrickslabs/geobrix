"""
Python examples for the tile-id functions (`tile_id`, `tile_zxy`).

Each `<name>_python_example(spark)` returns the value the docs show next to `<name>_python_example_output`, and
`test_tiles_functions.py` runs it.
"""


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
