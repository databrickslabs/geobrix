"""
SQL examples for the tile-id functions (`gbx_tile_id`, `gbx_tile_zxy`).

These examples are exercised by `test_tiles_functions.py` so they stay green against the registered functions.
"""


def tile_id_sql_example():
    """The PMTiles tile id of an XYZ tile (a zoom 14 tile over London)."""
    return """
-- Zoom 14, column 8185, row 5449 (XYZ, from the north)
SELECT gbx_tile_id(14, 8185, 5449) AS tile_id;
"""


def tile_zxy_sql_example():
    """The zoom, column and row of a PMTiles tile id."""
    return """
-- The inverse of gbx_tile_id: a BIGINT tile id back to a struct of z, x and y
SELECT gbx_tile_zxy(129743575) AS zxy;
"""


# =============================================================================
# EXAMPLE OUTPUT (show-type result for docs, same style as the other API pages)
# =============================================================================

tile_id_sql_example_output = """
+---------+
|tile_id  |
+---------+
|129743575|
+---------+
"""

tile_zxy_sql_example_output = """
+----------------+
|zxy             |
+----------------+
|{14, 8185, 5449}|
+----------------+
"""
