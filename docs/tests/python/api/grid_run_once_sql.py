"""
SQL examples for "Run a function once after a shuffle" in docs/docs/api/grid-raster-tessellation.mdx.

Single source of truth for that section. Every form assumes a view ``rasters`` with the columns ``path`` and ``tile``,
and, but for the direct form, holds the call in a subquery, CTE or view that ``LATERAL VIEW inline`` reads by its
column (the shapes that run the call twice).
"""


def run_once_outer_sql_example():
    """LATERAL VIEW OUTER inline, then drop the NULL row it adds for a tile with no cell."""
    return """
SELECT c.band, c.cellid, c.count
FROM (
  SELECT gbx_rst_h3_rastertogrid_partial(tile, 7) AS cells
  FROM (SELECT /*+ REPARTITION(64, path) */ path, tile FROM rasters)
) r
LATERAL VIEW OUTER inline(r.cells) c
WHERE c.cellid IS NOT NULL
"""


run_once_outer_sql_example_output = """
+----+------------------+-----+
|band|cellid            |count|
+----+------------------+-----+
|1   |608693241318998015|1.0  |
|1   |608693241319260159|2.0  |
+----+------------------+-----+
(one row per band and cell; the function runs once per tile)
"""


def run_once_struct_sql_example():
    """Wrap the call in a struct, then inline the struct's field."""
    return """
SELECT c.band, c.cellid, c.count
FROM (
  SELECT struct(gbx_rst_h3_rastertogrid_partial(tile, 7) AS cells) AS w
  FROM (SELECT /*+ REPARTITION(64, path) */ path, tile FROM rasters)
) r
LATERAL VIEW inline(r.w.cells) c
"""


run_once_struct_sql_example_output = """
+----+------------------+-----+
|band|cellid            |count|
+----+------------------+-----+
|1   |608693241318998015|1.0  |
|1   |608693241319260159|2.0  |
+----+------------------+-----+
(the same rows; the function runs once per tile)
"""


def run_once_plain_sql_example():
    """The form that runs the function twice: kept for the test that counts the evaluations."""
    return """
SELECT c.band, c.cellid, c.count
FROM (
  SELECT gbx_rst_h3_rastertogrid_partial(tile, 7) AS cells
  FROM (SELECT /*+ REPARTITION(64, path) */ path, tile FROM rasters)
) r
LATERAL VIEW inline(r.cells) c
"""


def run_once_cte_sql_example():
    """The call held in a CTE: it runs twice, like the subquery form."""
    return """
WITH r AS (
  SELECT gbx_rst_h3_rastertogrid_partial(tile, 7) AS cells
  FROM (SELECT /*+ REPARTITION(64, path) */ path, tile FROM rasters)
)
SELECT c.band, c.cellid, c.count
FROM r
LATERAL VIEW inline(r.cells) c
"""


def run_once_direct_sql_example():
    """The call written directly inside inline: it runs once, with no OUTER and no filter."""
    return """
SELECT c.band, c.cellid, c.count
FROM (SELECT /*+ REPARTITION(64, path) */ path, tile FROM rasters) r
LATERAL VIEW inline(gbx_rst_h3_rastertogrid_partial(r.tile, 7)) c
"""
