"""SQL recipes for Zarr data-cube tables -- single source of truth.

A SQL warehouse cannot read a Zarr store. It reads tables.
A notebook or a job makes them: the Zarr sampling functions return DataFrames, and one line of Spark saves each.
This file holds the five recipes that read those tables and the pyramid catalog query.
It also holds the Python that builds the small tables the recipes read from the sample cube.
The sample cube is synthetic: ``time`` 48 hourly steps x ``latitude`` 181 x ``longitude`` 360, variable ``t2m``.

Every recipe has a ``{table}`` placeholder for the table it reads.
``test_zarr_cube_sql_examples.py`` runs each one on Spark and checks one value against numpy.
``tests-dbr/.../test_zarr_cube_e2e.py`` runs them again on Databricks.

Names that stand for what is yours when you run an example:

- ``spark``: the Spark session (a notebook has one);
- ``cube``: the path of the Zarr store, or the name of its manifest table;
- ``table``: the Unity Catalog name of the table an example writes.
"""

# The pyramid catalog: one current row per name. The same text runs on a SQL warehouse.
from databricks.labs.gbx.zarr._catalog import CURRENT_BUILD_SQL  # noqa: F401

# --- the recipes ------------------------------------------------------------------------------

WELLS_BELOW_FREEZING_SQL = """
WITH cold AS (
  SELECT well_id, time, t2m < 263.15 AS below FROM {table}
), runs AS (
  SELECT well_id, time, below,
         row_number() OVER (PARTITION BY well_id ORDER BY time)
       - row_number() OVER (PARTITION BY well_id, below ORDER BY time) AS grp
  FROM cold
)
SELECT well_id, min(time) AS start_time, max(time) AS end_time, count(*) AS hours
FROM runs WHERE below
GROUP BY well_id, grp
HAVING count(*) >= 6
ORDER BY well_id, start_time
"""

PIPELINE_EXPOSURE_SQL = """
SELECT line_id, time, SUM(t2m * length_m) / SUM(length_m) AS t2m_mean_along_line
FROM {table} GROUP BY line_id, time ORDER BY line_id, time
"""

FIELD_HEAT_STRESS_SQL = """
SELECT field_id, year(day) AS season, count_if(tmmx_mean > 308.15) AS hot_days
FROM {table} WHERE tmmx_coverage > 0.8
GROUP BY field_id, year(day) ORDER BY field_id, season
"""

LATEST_RUN_PER_VALID_HOUR_SQL = """
SELECT * FROM {table}
QUALIFY row_number() OVER (PARTITION BY asset_id, valid_time ORDER BY init_time DESC) = 1
"""

STEPS_TO_TOKENS_SQL = """
SELECT asset_id, time, gbx_tiles_time_token(CAST(time AS TIMESTAMP_NTZ), 'PT1H') AS step_token, t2m
FROM {table}
"""

# The assets of the examples: wells, pipelines and fields in Texas, as longitude and latitude.
WELLS = [
    (1, -100.5, 31.5),
    (2, -99.5, 30.5),
    (3, -98.5, 29.5),
    (4, -97.5, 32.5),
    (5, -96.5, 31.5),
    (6, -99.0, 32.0),
    (7, -98.0, 30.0),
    (8, -97.0, 30.5),
]
PIPELINES = [
    (1, "LINESTRING(-101 31, -99.2 31.6, -97.4 31.8)"),
    (2, "LINESTRING(-100 30, -98.3 30.4, -96.6 29.7)"),
]
FIELDS = [
    (1, "POLYGON((-100.5 30.5, -98.5 30.5, -98.5 32.5, -100.5 32.5, -100.5 30.5))"),
    (2, "POLYGON((-98 29, -96 29, -96 31, -98 31, -98 29))"),
    (3, "POLYGON((-99 32.5, -97 32.5, -97 34, -99 34, -99 32.5))"),
]


# --- the tables the recipes read --------------------------------------------------------------


def build_well_table(spark, cube, table, id_col="well_id", sel=None):
    """gbx_zarr_sample: the 2 m temperature at each well for every hour, saved as a table."""
    from databricks.labs.gbx.zarr import gbx_zarr_sample

    wells = spark.createDataFrame(
        [(i, f"POINT({lon} {lat})") for i, lon, lat in WELLS], f"{id_col} INT, geom STRING"
    )
    series = gbx_zarr_sample(spark, wells, cube, variables=["t2m"], sel=sel)
    series.write.clusterBy(id_col, "time").saveAsTable(table)  # liquid clustering: asset, then time
    return spark.table(table)


def build_line_table(spark, cube, table, sel=None):
    """gbx_zarr_sample_lines: the 2 m temperature along each pipeline, one row per cell and hour."""
    from databricks.labs.gbx.zarr import gbx_zarr_sample_lines

    lines = spark.createDataFrame(PIPELINES, "line_id INT, geom STRING")
    exposure = gbx_zarr_sample_lines(spark, lines, cube, at="cells", variables=["t2m"], sel=sel)
    exposure.write.clusterBy("line_id", "time").saveAsTable(table)
    return spark.table(table)


def build_field_table(spark, cube, table, sel=None):
    """gbx_zarr_zonal_stats: one row per field and day, named as a daily cube names its columns.

    The day's value is the highest hourly mean of the field, as ``tmmx`` is a daily maximum.
    The day's coverage is the lowest hourly coverage.
    """
    from pyspark.sql import functions as F

    from databricks.labs.gbx.zarr import gbx_zarr_zonal_stats

    fields = spark.createDataFrame(FIELDS, "field_id INT, geom STRING")
    stats = gbx_zarr_zonal_stats(spark, fields, cube, variables=["t2m"], sel=sel)
    daily = (
        stats.groupBy("field_id", F.to_date("time").alias("day"))
        .agg(F.max("t2m_mean").alias("tmmx_mean"), F.min("t2m_coverage").alias("tmmx_coverage"))
        .select("field_id", "day", "tmmx_mean", "tmmx_coverage")
    )
    daily.write.clusterBy("field_id", "day").saveAsTable(table)
    return spark.table(table)


def build_forecast_table(spark, forecast, table):
    """gbx_zarr_sample with valid_time=True: every run's forecast at each well, saved as a table."""
    from databricks.labs.gbx.zarr import gbx_zarr_sample

    wells = spark.createDataFrame(
        [(i, f"POINT({lon} {lat})") for i, lon, lat in WELLS], "asset_id INT, geom STRING"
    )
    runs = gbx_zarr_sample(spark, wells, forecast, variables=["t2m"], valid_time=True)
    runs.write.clusterBy("asset_id", "valid_time").saveAsTable(table)
    return spark.table(table)


def build_token_table(spark, wells_table, table):
    """The well hours under the column name ``asset_id``, which the token recipe keys on."""
    spark.table(wells_table).withColumnRenamed("well_id", "asset_id").write.clusterBy(
        "asset_id", "time"
    ).saveAsTable(table)
    return spark.table(table)


def write_forecast_store(path, runs=4, leads=5):
    """A small forecast cube: ``runs`` forecasts six hours apart, each with ``leads`` lead times six hours apart.

    The value of ``t2m`` is 280 + 0.5 * run + 0.1 * lead step, so a cell says which run gave it.
    """
    import numpy as np
    import zarr

    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    axes = {
        "init_time": (np.arange(runs) * 6, {"units": "hours since 2024-09-24T00:00:00", "standard_name": "forecast_reference_time"}),
        "lead_time": (np.arange(leads) * 6, {"units": "hours", "standard_name": "forecast_period"}),
    }
    for name, (values, attrs) in axes.items():
        a = g.create_array(name, shape=values.shape, chunks=values.shape, dtype="i8", dimension_names=(name,), attributes=attrs)
        a[:] = values
    lat, lon = np.arange(34.0, 27.0, -1.0), np.arange(-102.0, -95.0, 1.0)
    for name, values, units in (("latitude", lat, "degrees_north"), ("longitude", lon, "degrees_east")):
        a = g.create_array(name, shape=values.shape, chunks=values.shape, dtype="f8", dimension_names=(name,), attributes={"units": units})
        a[:] = values
    t2m = g.create_array(
        "t2m",
        shape=(runs, leads, lat.size, lon.size),
        chunks=(1, leads, lat.size, lon.size),
        dtype="f4",
        dimension_names=("init_time", "lead_time", "latitude", "longitude"),
    )
    step = 280.0 + 0.5 * np.arange(runs)[:, None] + 0.1 * np.arange(leads)[None, :]
    t2m[:] = (step[:, :, None, None] * np.ones((1, 1, lat.size, lon.size))).astype("f4")
    return str(path)
