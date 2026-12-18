"""Executable examples for docs/docs/api/subdivide-geometries.mdx (the ones that run without Databricks product functions).

test_subdivide_geometries_examples.py runs each one. The page shows the SQL constants and the body of each function.
Names that stand for yours: ``spark`` (the session), ``features`` (a table with the key ``geo_id`` and the geometry
``geom``), ``zones`` (the same shape, polygons in the raster's CRS) and ``dem`` (a view of DEM tiles in the column ``tile``),
``aligned_dem`` (the same, for a raster whose origin is a multiple of its pixel size).
The recipes that call product ``h3_*`` and ``st_*`` functions are in docs/tests-dbr/python/api/subdivide_geometries_dbr_examples.py.
"""

# Write the key once, when you create the table, and keep it as a column.
# The numbering is a single-partition step, done once. Order by a column that is unique, so a rerun gives the same numbers.
STORED_KEY_SQL = """CREATE OR REPLACE TABLE features AS
SELECT row_number() OVER (ORDER BY code) AS geo_id, code, name, geom
FROM raw_features"""

# One row per part, each tied to the key of its source geometry.
SUBDIVIDE_SQL = """SELECT f.geo_id, s.part, s.geom
FROM features f, LATERAL gbx_st_subdivide(f.geom, 256) s"""

# A check on a small raster: every part is clipped against every tile. Retile first for a large raster.
# The statistics of each part, merged back to one row per zone and band.
# The count and the sum add, the mean is their ratio, and the extremes take the least and the greatest.
ZONAL_SQL = """WITH parts AS (
  SELECT z.geo_id, s.geom
  FROM zones z, LATERAL gbx_st_subdivide(z.geom, 100) s
),
per_part AS (
  SELECT p.geo_id, gbx_rst_stats_partial(gbx_rst_clip(d.tile, p.geom, false)) AS stats
  FROM parts p CROSS JOIN dem d
)
SELECT geo_id, band,
       sum(count) AS count,
       sum(sum) AS sum,
       sum(sum) / sum(count) AS mean,
       min(min) AS min,
       max(max) AS max
FROM (SELECT geo_id, inline(stats) FROM per_part)
GROUP BY geo_id, band
ORDER BY geo_id, band"""

# The same statistics from the unsplit zone, to compare with.
ZONAL_UNSPLIT_SQL = """WITH whole AS (
  SELECT z.geo_id, gbx_rst_stats_partial(gbx_rst_clip(d.tile, z.geom, false)) AS stats
  FROM zones z CROSS JOIN dem d
)
SELECT geo_id, band, count, sum, sum / count AS mean, min, max
FROM (SELECT geo_id, inline(stats) FROM whole)
ORDER BY geo_id, band"""

# The pixel size passed as grid_size puts every cut on a pixel edge, so each pixel counts once.
# The raster's origin must be a multiple of its pixel size (here 1). The zone is snapped to the same grid.
ZONAL_GRID_SQL = """WITH parts AS (
  SELECT z.geo_id, s.geom
  FROM zones z, LATERAL gbx_st_subdivide(z.geom, 20, 1.0) s
),
per_part AS (
  SELECT p.geo_id, gbx_rst_stats_partial(gbx_rst_clip(d.tile, p.geom, false)) AS stats
  FROM parts p CROSS JOIN aligned_dem d
)
SELECT geo_id, band, sum(count) AS count, sum(sum) AS sum
FROM (SELECT geo_id, inline(stats) FROM per_part)
GROUP BY geo_id, band
ORDER BY geo_id, band"""

# Repair an invalid geometry first. A readable invalid geometry is still split, but its parts stay invalid.
VALID_FIRST_SQL = """SELECT f.geo_id, s.part, s.geom
FROM features f, LATERAL gbx_st_subdivide(gbx_st_makevalid(f.geom), 256) s"""


def subdivide_python(spark):
    """Subdivide a DataFrame of features and keep the key (Python)."""
    from databricks.labs.gbx.vectorx import functions as vx  # noqa: PLC0415

    # The parts come back as `part` and `geom`. Rename the input column first, so the names do not clash.
    features = spark.table("features").withColumnRenamed("geom", "source_geom")
    parts = vx.st_subdivide(features, "source_geom", 256).select("geo_id", "part", "geom")
    return parts
