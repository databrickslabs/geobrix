"""
SQL examples for the tile functions (`gbx_tile_id`, `gbx_tile_zxy`, `gbx_tiles_time_token`).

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


def tiles_time_token_sql_example():
    """The path token of the hourly step that holds a time, for a TIMESTAMP_NTZ value and for a TIMESTAMP column."""
    return """
-- A TIMESTAMP_NTZ value, cut to the hour (UTC token): the archive or folder name of that step
SELECT gbx_tiles_time_token(TIMESTAMP_NTZ'2026-06-01 12:05:00', 'PT1H') AS token
UNION ALL
-- A TIMESTAMP column: pass its UTC wall clock, which holds in any session time zone
SELECT gbx_tiles_time_token(
  timestampadd(MICROSECOND, unix_micros(t), TIMESTAMP_NTZ'1970-01-01 00:00:00'), 'PT1H')
FROM VALUES (TIMESTAMP'2026-06-01 12:05:00Z') AS v(t);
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

tiles_time_token_sql_example_output = """
+------------+
|token       |
+------------+
|20260601T12Z|
|20260601T12Z|
+------------+
"""
