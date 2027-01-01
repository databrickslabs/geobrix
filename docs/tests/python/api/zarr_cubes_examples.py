"""Zarr data-cube examples -- single source of truth.

Code shown on docs/docs/api/zarr-pyramids.mdx, docs/docs/api/zarr-sampling.mdx and the new sections of
docs/docs/api/zarr-functions.mdx is imported from here. Every function runs for real in
test_zarr_cubes_examples.py, on the sample ERA5-like cube: ``time`` 48 hourly steps x ``latitude`` 181 x
``longitude`` 360 (0 to 359), variables ``t2m``, ``u10``, ``v10`` and ``msl``. The page shows each
function's body: the ``def`` line, the docstring and the closing ``return`` are not shown.

Names that stand for what is yours when you run an example:

- ``spark``: the Spark session (a notebook has one);
- ``cube``: the path of the sample Zarr store;
- ``store``: a Volume path for a plain Zarr store the examples write;
- ``pyramid``: a Volume path for a pyramid;
- ``catalog``: the Unity Catalog name of the pyramid catalog table;
- ``forecast``: the path of a small forecast cube (a run time and a lead time);
- ``snapshot``: a Volume path for a zip snapshot.

The ``*_output`` constants are what the examples print. The tests compare them with a real run, so they
cannot drift.
"""

SETUP = """# The sample cube, and the places the examples write to.
cube = "/Volumes/main/geobrix_samples/geobrix-examples/global/era5-weather/era5_like_v3.zarr"
store = "/Volumes/main/cubes/stores/era5_t2m.zarr"
pyramid = "/Volumes/main/cubes/maps/era5_t2m"
catalog = "main.cubes.zarr_pyramids"
forecast = "/Volumes/main/cubes/stores/forecast.zarr"
snapshot = "/Volumes/main/cubes/snapshots/era5_t2m.zip"
"""

# The catalog's current build of each name, as a SQL warehouse runs it (CURRENT_BUILD_SQL with the table filled in).
CURRENT_BUILD_QUERY = """SELECT * FROM main.cubes.zarr_pyramids
QUALIFY row_number() OVER (PARTITION BY name ORDER BY built_at DESC, time_steps DESC, path DESC) = 1"""

# Governance of the catalog: grants, a tag, and a row filter over labels with a mapping table.
# Run with the names changed on a SQL warehouse and on Serverless (environment 4): the filter showed each tier to its
# group only. Not run: the GRANT USE CATALOG line, Serverless environment 6 and DBR 19 dedicated compute.
CATALOG_GOVERNANCE_SQL = """-- Who may read the catalog at all: the catalog, the schema, then the table.
GRANT USE CATALOG ON CATALOG main TO `weather-readers`;
GRANT USE SCHEMA ON SCHEMA main.cubes TO `weather-readers`;
GRANT SELECT ON TABLE main.cubes.zarr_pyramids TO `weather-readers`;
ALTER TABLE main.cubes.zarr_pyramids SET TAGS ('gbx_catalog' = 'pyramids');

-- Which group may see which tier: one row per group and tier.
CREATE TABLE main.cubes.tier_access (tier STRING, grp STRING);
INSERT INTO main.cubes.tier_access VALUES ('public', 'weather-readers'), ('gold', 'weather-gold');

-- A row is visible to members of a group mapped to its tier.
CREATE OR REPLACE FUNCTION main.cubes.tier_filter(labels MAP<STRING, STRING>)
RETURNS BOOLEAN
RETURN EXISTS (
  SELECT 1 FROM main.cubes.tier_access a
  WHERE a.tier = labels['tier'] AND is_account_group_member(a.grp)
);
ALTER TABLE main.cubes.zarr_pyramids SET ROW FILTER main.cubes.tier_filter ON (labels);

-- The files keep Volume privileges: one Volume per tier.
GRANT READ VOLUME ON VOLUME main.cubes.maps_public TO `weather-readers`;
GRANT READ VOLUME ON VOLUME main.cubes.maps_gold TO `weather-gold`;"""

# What the examples print. The tests compare these with a real run.
WRITE_A_GEOZARR_STORE_output = """
EPSG:4326
[1.0, 0.0, -0.5, 0.0, -1.0, 90.5]
[181, 360]
"""
WRITE_FOR_WEB_MAPS_output = """
chunks (1, 181, 256)
"""
BUILD_A_PYRAMID_output = """
{'1': [512, 512], '0': [256, 256]} 6
"""
READ_A_LEVEL_output = """
+---+---+---+
|  z|  x|  y|
+---+---+---+
|  1|  0|  0|
|  1|  0|  1|
|  1|  1|  0|
|  1|  1|  1|
+---+---+---+
"""
READ_A_BOX_output = """
[355.0, 356.0, 357.0, 358.0, 359.0, 0.0, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0]
"""
READ_A_BOX_WITH_THE_DATASOURCE_output = """
176 cells
"""
READ_BY_VALID_TIME_output = """
+-------------------+-----------------------------------+-------------------+
|init_time          |lead_time                          |valid_time         |
+-------------------+-----------------------------------+-------------------+
|2024-09-24 00:00:00|INTERVAL '1 00:00:00' DAY TO SECOND|2024-09-25 00:00:00|
|2024-09-24 06:00:00|INTERVAL '0 18:00:00' DAY TO SECOND|2024-09-25 00:00:00|
|2024-09-24 12:00:00|INTERVAL '0 12:00:00' DAY TO SECOND|2024-09-25 00:00:00|
|2024-09-24 18:00:00|INTERVAL '0 06:00:00' DAY TO SECOND|2024-09-25 00:00:00|
+-------------------+-----------------------------------+-------------------+
"""
APPEND_TO_THE_PYRAMID_output = """
6 new steps, 12 in all
"""
SAMPLE_BILINEAR_output = """
301.75 301.875
"""
SAMPLE_AT_OWN_TIME_output = """
+-------------------+-------------------+-------+
|obs_time           |time               |t2m    |
+-------------------+-------------------+-------+
|2023-01-01 06:00:00|2023-01-01 06:00:00|303.0  |
|2023-01-01 06:30:00|2023-01-01 06:30:00|303.125|
|2023-01-01 07:15:00|2023-01-01 07:15:00|303.25 |
+-------------------+-------------------+-------+
"""
SAMPLE_ALONG_A_LINE_output = """
+-------+-----+--------+
|line_id|   km|t2m_mean|
+-------+-----+--------+
|      1|260.2|   302.0|
+-------+-----+--------+
"""
ZONAL_STATS_output = """
+-------+-----+------------------+-------+-------+------------+
|zone_id|cells|          t2m_mean|t2m_min|t2m_max|t2m_coverage|
+-------+-----+------------------+-------+-------+------------+
|      1|   20|301.90649508098926| 301.75| 302.25|         1.0|
+-------+-----+------------------+-------+-------+------------+
"""
DRAW_THE_CUBE_output = """
[vizx] t2m level 0, 12 of 12 frames 2.0MB = 2.0MB ≤ 6MB → embedding inline
"""
EXPORT_A_SNAPSHOT_output = """
25 entries
['0', '1'] (12, 512, 512)
"""


# --- GeoZarr metadata and the web layout -------------------------------------------------


def write_a_geozarr_store(spark, cube, store):
    """gbx_zarr_write(transactional=False): a plain store whose arrays carry GeoZarr attributes."""
    import json
    from pathlib import Path

    from databricks.labs.gbx.zarr import gbx_zarr_read, gbx_zarr_write

    first = gbx_zarr_read(
        spark,
        cube,
        variables=["t2m", "time", "latitude", "longitude"],
        sel={"time": slice("2023-01-01T00:00", "2023-01-01T05:00")},
    )
    gbx_zarr_write(first, store, transactional=False)
    attrs = json.loads((Path(store) / "t2m" / "zarr.json").read_text())["attributes"]
    print(attrs["proj:code"])
    print(attrs["spatial:transform"])
    print(attrs["spatial:shape"])


def write_for_web_maps(spark, cube, store):
    """chunks="web": 256 x 256 cells and one step per chunk, so one chunk is one web map tile."""
    import zarr

    from databricks.labs.gbx.zarr import gbx_zarr_read, gbx_zarr_write

    hours = gbx_zarr_read(
        spark,
        cube,
        variables=["t2m", "time", "latitude", "longitude"],
        sel={"time": slice("2023-01-01T00:00", "2023-01-01T05:00")},
    )
    gbx_zarr_write(hours, store, transactional=False, chunks="web")
    print("chunks", zarr.open_array(f"{store}/t2m", mode="r").chunks)


# --- pyramids ----------------------------------------------------------------------------


def build_a_pyramid(spark, store, pyramid, catalog):
    """gbx_zarr_pyramid: a Web Mercator pyramid of the plain store, listed in a catalog table."""
    from databricks.labs.gbx.zarr import gbx_zarr_pyramid

    built = gbx_zarr_pyramid(
        spark,
        store,
        pyramid,
        variables=["t2m"],
        catalog_table=catalog,
        name="era5-t2m",
        labels={"tier": "public"},
    )
    print(built["levels"], built["steps_written"])
    return built


def read_a_level(spark, pyramid):
    """gbx_zarr_read(level=...): one zoom level of the pyramid, as web map tiles keyed by z, x and y."""
    from databricks.labs.gbx.zarr import gbx_zarr_read

    tiles = gbx_zarr_read(
        spark,
        pyramid,
        level=1,
        variables=["t2m"],
        sel={"time": "2023-01-01T00:00"},
        output="tiles",
    )
    tiles.select("z", "x", "y").orderBy("x", "y").show()
    return tiles


def read_a_box(spark, cube):
    """gbx_zarr_read(bbox=...): the cells of a box in longitude and latitude, here across the 0 meridian."""
    from databricks.labs.gbx.zarr import gbx_zarr_read

    cells = gbx_zarr_read(
        spark,
        cube,
        variables=["t2m"],
        sel={"time": "2023-01-01T06:00"},
        bbox=(-5.0, 45.0, 10.0, 55.0),  # west, south, east, north in EPSG:4326
        output="table",
    )
    longitudes = [r["longitude"] for r in cells.select("longitude").distinct().collect()]
    print(sorted(longitudes, key=lambda x: (x < 180, x)))
    return cells


def read_a_box_with_the_datasource(spark, cube):
    """The zarr_gbx options bbox and output: the same box through spark.read."""
    from databricks.labs import gbx

    gbx.register(spark)
    cells = (
        spark.read.format("zarr_gbx")
        .option("variables", "t2m")
        .option("sel", '{"time": "2023-01-01T06:00"}')
        .option("bbox", "-5,45,10,55")
        .option("output", "table")
        .load(cube)
    )
    print(cells.count(), "cells")
    return cells


def read_by_valid_time(spark, forecast):
    """valid_time: every run's forecast for one valid hour, with the valid time as a column."""
    from databricks.labs.gbx.zarr import gbx_zarr_read

    hour = gbx_zarr_read(
        spark,
        forecast,
        variables=["t2m"],
        sel={"valid_time": "2024-09-25T00:00"},
        valid_time=True,
        output="table",
    )
    hour.select("init_time", "lead_time", "valid_time").distinct().orderBy("init_time").show(truncate=False)
    return hour


def append_to_the_pyramid(spark, cube, store, pyramid, catalog):
    """mode="append": six more hours in the source store, then the same hours in every level of the pyramid."""
    from databricks.labs.gbx.zarr import gbx_zarr_pyramid, gbx_zarr_read, gbx_zarr_write

    later = gbx_zarr_read(
        spark,
        cube,
        variables=["t2m", "time"],
        sel={"time": slice("2023-01-01T06:00", "2023-01-01T11:00")},
    )
    gbx_zarr_write(later, store, mode="append", transactional=False)
    added = gbx_zarr_pyramid(spark, store, pyramid, mode="append", catalog_table=catalog)
    print(f"{added['steps_written']} new steps, {added['catalog_row']['time_steps']} in all")
    return added


def current_build(spark, catalog):
    """The current build of each pyramid name, read from the catalog table."""
    from databricks.labs.gbx.zarr import CURRENT_BUILD_PORTABLE_SQL

    current = spark.sql(CURRENT_BUILD_PORTABLE_SQL.format(table=catalog))
    current.select("name", "mode", "time_steps", "labels").show(truncate=False)
    return current


def draw_the_cube(spark, pyramid):
    """zarr_cube_layer: the pyramid on a notebook map, with a time slider and the value under the cursor."""
    from databricks.labs.gbx.vizx import plot_interactive, zarr_cube_layer

    layer = zarr_cube_layer(pyramid, "t2m", spark=spark)
    page = plot_interactive(layer)  # in a notebook this draws the map
    return page


def export_a_snapshot(spark, pyramid, snapshot):
    """gbx_zarr_export(method="zip"): the pyramid as one zip file, opened again with zarr's ZipStore."""
    import zarr

    from databricks.labs.gbx.zarr import gbx_zarr_export

    made = gbx_zarr_export(spark, pyramid, snapshot, method="zip")
    print(made["entries"], "entries")
    group = zarr.open_group(zarr.storage.ZipStore(snapshot, mode="r"), mode="r")
    print(sorted(group.group_keys()), group["1/t2m"].shape)
    return made


# --- sampling at assets -----------------------------------------------------------------


def sample_bilinear(spark, cube):
    """gbx_zarr_sample(method="bilinear"): a point between cell centres, blended from the four around it."""
    from databricks.labs.gbx.zarr import gbx_zarr_sample

    points = spark.createDataFrame([("POINT(2.5 48.5)",)], ["geom"])
    hour = {"time": "2023-01-01T06:00"}
    nearest = gbx_zarr_sample(spark, points, cube, variables=["t2m"], sel=hour)
    blended = gbx_zarr_sample(spark, points, cube, variables=["t2m"], sel=hour, method="bilinear")
    print(nearest.first()["t2m"], round(blended.first()["t2m"], 3))
    return blended


def sample_at_own_time(spark, cube):
    """at_cols: each row of a track is read at its own time, blended between the hours either side."""
    from databricks.labs.gbx.zarr import gbx_zarr_sample

    track = spark.sql(
        """SELECT * FROM VALUES
             (1, 'POINT(-30 40)', TIMESTAMP'2023-01-01 06:00:00'),
             (1, 'POINT(-29 40)', TIMESTAMP'2023-01-01 06:30:00'),
             (1, 'POINT(-28 41)', TIMESTAMP'2023-01-01 07:15:00')
           AS t(ship_id, geom, obs_time)"""
    )
    fixes = gbx_zarr_sample(
        spark,
        track,
        cube,
        variables=["t2m"],
        at_cols={"time": "obs_time"},
        at_method="linear",
    )
    fixes.select("obs_time", "time", "t2m").orderBy("obs_time").show(truncate=False)
    return fixes


def sample_along_a_line(spark, cube):
    """gbx_zarr_sample_lines: one sample per cell a line crosses, and its length-weighted mean in SQL."""
    from databricks.labs.gbx.zarr import gbx_zarr_sample_lines

    lines = spark.createDataFrame([(1, "LINESTRING(0.2 48.2, 3.7 48.2)")], ["line_id", "geom"])
    samples = gbx_zarr_sample_lines(
        spark, lines, cube, variables=["t2m"], sel={"time": "2023-01-01T06:00"}
    )
    samples.createOrReplaceTempView("samples")
    spark.sql(
        "SELECT line_id, round(SUM(length_m) / 1000, 1) AS km, "
        "round(SUM(t2m * length_m) / SUM(length_m), 3) AS t2m_mean FROM samples GROUP BY line_id"
    ).show()
    return samples


def zonal_stats(spark, cube):
    """gbx_zarr_zonal_stats: the mean, min, max and coverage of a polygon, for one hour."""
    from databricks.labs.gbx.zarr import gbx_zarr_zonal_stats

    zones = spark.createDataFrame(
        [(1, "POLYGON((1.2 47.2, 4.8 47.2, 4.8 49.8, 1.2 49.8, 1.2 47.2))")], ["zone_id", "geom"]
    )
    stats = gbx_zarr_zonal_stats(
        spark, zones, cube, variables=["t2m"], sel={"time": "2023-01-01T06:00"}
    )
    stats.select("zone_id", "cells", "t2m_mean", "t2m_min", "t2m_max", "t2m_coverage").show()
    return stats


# --- attrs: a forecast cube from a table of cells ---------------------------------------


def write_a_forecast_from_cells(spark, forecast):
    """attrs: say which columns are the run time and the lead, so valid_time reads the cube."""
    from databricks.labs.gbx.zarr import gbx_zarr_read, gbx_zarr_write

    import datetime as dt

    runs = [dt.datetime(2024, 9, 24, 0), dt.datetime(2024, 9, 24, 6)]
    rows = [
        (run, lead, lat, lon, 280.0 + 0.5 * i + lead / 60)  # run i is warmer by 0.5 K
        for i, run in enumerate(runs)
        for lead in (0, 6, 12)  # hours after the run
        for lat in (30.0, 29.0)
        for lon in (-90.0, -89.0)
    ]
    cells = spark.createDataFrame(rows, "init_time TIMESTAMP, lead_time INT, latitude DOUBLE, longitude DOUBLE, t2m DOUBLE")
    gbx_zarr_write(
        cells,
        forecast,
        transactional=False,
        dim_cols={"init_time": "init_time", "lead_time": "lead_time", "latitude": "latitude", "longitude": "longitude"},
        attrs={
            "init_time": {"standard_name": "forecast_reference_time"},
            "lead_time": {"units": "hours", "standard_name": "forecast_period"},
        },
    )
    hour = gbx_zarr_read(
        spark, forecast, sel={"valid_time": "2024-09-24T12:00"}, valid_time=True, output="table"
    )
    hour.select("init_time", "lead_time", "valid_time", "t2m").distinct().orderBy("init_time").show(truncate=False)
    return hour
