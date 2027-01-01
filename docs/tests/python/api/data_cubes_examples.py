"""Data Cubes landing page examples -- single source of truth.

Code shown on docs/docs/data-cubes.mdx is imported from here. Every function runs for real in
test_data_cubes_examples.py. The page shows each function's body: the ``def`` line, the docstring and the
closing ``return`` are not shown.

The page tells the cube story in a few steps: bring data in, read it, sample it, publish it as a pyramid, and ask
SQL about it. The topic pages hold the detail. These examples are one call for each step.

Names that stand for what is yours when you run an example:

- ``spark``: the Spark session (a notebook has one);
- ``cube``: the path of the sample Zarr store (48 hourly steps of made-up weather on a one-degree global grid);
- ``netcdf_file``: a NetCDF file with a time dimension, such as the forecast file of the NetCDF reader page;
- ``grib_dir``: a folder of GRIB2 files with one message each, one time step in each;
- ``grib_messages_dir``: a folder of GRIB2 files with two messages each, one time step in each;
- ``netcdf_store``, ``grib_store``, ``messages_store``: Volume paths for the plain Zarr stores the examples write;
- ``existing``: the path of a Zarr store another tool wrote;
- ``table``: the Unity Catalog name of the manifest table of a registered store;
- ``pyramid``: a Volume path for a pyramid;
- ``catalog``: the Unity Catalog name of the pyramid catalog table.

The ``*_output`` constants are what the examples print. The tests compare them with a real run, so they cannot drift.
"""

SETUP = """# The sample cube, and the places the examples read and write.
cube = "/Volumes/main/geobrix_samples/geobrix-examples/global/era5-weather/era5_like_v3.zarr"
netcdf_file = "/Volumes/main/geobrix_samples/geobrix-examples/global/ecmwf-forecast/forecast_cut.nc"
grib_dir = "/Volumes/main/cubes/grib/t2m"
grib_messages_dir = "/Volumes/main/cubes/grib/messages"
netcdf_store = "/Volumes/main/cubes/stores/forecast_nc.zarr"
grib_store = "/Volumes/main/cubes/stores/forecast_grib.zarr"
messages_store = "/Volumes/main/cubes/stores/forecast_messages.zarr"
existing = "/Volumes/main/cubes/stores/era5_like.zarr"
table = "main.cubes.era5_like"
pyramid = "/Volumes/main/cubes/maps/era5_t2m"
catalog = "main.cubes.zarr_pyramids"
"""

# The catalog's current build of each name. The same text is on the pyramids page; a test keeps them equal.
CATALOG_QUERY = """SELECT name, time_steps, labels, path
FROM main.cubes.zarr_pyramids
QUALIFY row_number() OVER (PARTITION BY name ORDER BY built_at DESC, time_steps DESC, path DESC) = 1"""

# Each asset hour keyed to the step of a tile series or a pyramid. The same recipe is on the sampling page.
TIME_TOKEN_QUERY = """SELECT asset_id, time,
       gbx_tiles_time_token(CAST(time AS TIMESTAMP_NTZ), 'PT1H') AS step_token, t2m
FROM main.cubes.well_hours"""

# What the examples print. The tests compare these with a real run.
INGEST_NETCDF_output = """
(9, 41, 41)
"""
INGEST_GRIB_output = """
(3, 6, 12)
"""
INGEST_GRIB_MESSAGES_output = """
t2m (3, 6, 12)
u10 (3, 6, 12)
"""
REGISTER_AN_EXISTING_STORE_output = """
registered as version 1, tagged reviewed
"""
READ_AN_AREA_output = """
176 cells in the box
"""
READ_A_LEVEL_output = """
4 tiles of level 1
"""
SAMPLE_A_POINT_output = """
301.875 from version 2
"""
BUILD_A_PYRAMID_output = """
2 levels, 6 steps, built from tag reviewed
"""


# --- 2. ingest ---------------------------------------------------------------------------


def ingest_netcdf(spark, netcdf_file, netcdf_store):
    """netcdf_gbx reads one tile for each step, with its time as a column. gbx_zarr_write makes the store."""
    import zarr
    from databricks.labs import gbx
    from databricks.labs.gbx.zarr import gbx_zarr_write

    gbx.register(spark)
    steps = (
        spark.read.format("netcdf_gbx")
        .option("variable", "t2m")
        .option("timeDim", "time")  # adds the `time` column
        .load(netcdf_file)
    )
    gbx_zarr_write(
        steps,
        netcdf_store,
        transactional=False,
        dim_cols={"time": "time"},
        variables="t2m",
    )
    print(zarr.open_array(f"{netcdf_store}/t2m", mode="r").shape)


def ingest_grib(spark, grib_dir, grib_store):
    """raster_gbx reads a GRIB2 file as a tile. The GRIB key GRIB_VALID_TIME gives each tile its time."""
    import zarr
    from databricks.labs import gbx
    from databricks.labs.gbx.rasterx import functions as rx
    from databricks.labs.gbx.zarr import gbx_zarr_write
    from pyspark.sql import functions as F

    gbx.register(spark)
    files = spark.read.format("raster_gbx").load(grib_dir)
    valid = rx.rst_bandmetadata("tile", F.lit(1))[
        "GRIB_VALID_TIME"
    ]  # seconds since 1970, as text
    steps = files.select("tile", F.timestamp_seconds(valid.cast("long")).alias("time"))
    gbx_zarr_write(
        steps,
        grib_store,
        transactional=False,
        dim_cols={"time": "time"},
        variables="t2m",
    )
    print(zarr.open_array(f"{grib_store}/t2m", mode="r").shape)


def ingest_grib_messages(spark, grib_messages_dir, messages_store):
    """A file with many messages: read each band's GRIB keys, then split the bands into tiles, then write."""
    import zarr
    from databricks.labs import gbx
    from databricks.labs.gbx.rasterx import functions as rx
    from databricks.labs.gbx.zarr import gbx_zarr_write
    from pyspark.sql import functions as F

    gbx.register(spark)
    messages = ["t2m", "u10"]  # the variable of each message, in the order of the file
    fields = [
        "cellid",
        "raster",
        "path",
        "path_mode",
        "window",
        "clip_polygon",
        "clip_crs",
        "crs",
    ]
    files = spark.read.format("raster_gbx").load(grib_messages_dir)
    keys = F.array(
        *[rx.rst_bandmetadata("tile", F.lit(b)) for b in range(1, len(messages) + 1)]
    )
    bands = rx.rst_separatebands(
        files.select("tile", keys.alias("keys")), "tile"
    )  # one row for each message
    band = F.col("metadata")["band"].cast(
        "int"
    )  # 1 for the first message, 2 for the second
    variable = F.element_at(F.array(*[F.lit(m) for m in messages]), band)
    valid = F.element_at("keys", band)["GRIB_VALID_TIME"].cast(
        "long"
    )  # the keys read before the split
    tile = F.struct(
        *fields,
        F.map_concat("metadata", F.create_map(F.lit("zarr_array"), variable)).alias(
            "metadata"
        ),
    )  # the split's columns make a tile again, and the tile says which array it belongs to
    steps = bands.select(tile.alias("tile"), F.timestamp_seconds(valid).alias("time"))
    gbx_zarr_write(
        steps, messages_store, transactional=False, dim_cols={"time": "time"}
    )
    for name in messages:
        print(name, zarr.open_array(f"{messages_store}/{name}", mode="r").shape)


def register_an_existing_store(spark, existing, table):
    """gbx_zarr_register: a table over a store another tool wrote. Nothing is copied. A tag names the version."""
    from databricks.labs.gbx.zarr import gbx_zarr_register, gbx_zarr_tag

    version = gbx_zarr_register(spark, existing, table)
    gbx_zarr_tag(spark, table, "reviewed")
    print(f"registered as version {version}, tagged reviewed")


# --- 3. analyze --------------------------------------------------------------------------


def read_an_area(spark, table):
    """The cells of a box of the cube, as a table with one row for each cell."""
    from databricks.labs.gbx.zarr import gbx_zarr_read

    cells = gbx_zarr_read(
        spark,
        table,
        variables=["t2m"],
        sel={"time": "2023-01-01T06:00"},
        bbox=(-5.0, 45.0, 10.0, 55.0),  # west, south, east, north in EPSG:4326
        output="table",
    )
    print(cells.count(), "cells in the box")
    return cells


def sample_a_point(spark, table):
    """gbx_zarr_sample: the value at a point, with the version of the store it read."""
    from databricks.labs.gbx.zarr import gbx_zarr_sample

    points = spark.createDataFrame([("POINT(2.5 48.5)",)], ["geom"])
    hour = gbx_zarr_sample(
        spark,
        points,
        table,
        variables=["t2m"],
        sel={"time": "2023-01-01T06:00"},
        method="bilinear",
        version_as_of="tag:reviewed",  # read the tagged version, whatever has been written since
        version_col="zarr_version",
    ).first()
    print(f"{hour['t2m']} from version {hour['zarr_version']}")


# --- 6. publish --------------------------------------------------------------------------


def build_a_pyramid(spark, table, pyramid, catalog):
    """gbx_zarr_pyramid: a Web Mercator pyramid of the tagged version, listed in the catalog table."""
    from databricks.labs.gbx.zarr import gbx_zarr_pyramid

    built = gbx_zarr_pyramid(
        spark,
        table,
        pyramid,
        variables=["t2m"],
        sel={"time": slice("2023-01-01T00:00", "2023-01-01T05:00")},
        version_as_of="tag:reviewed",  # the pyramid records the tag it was built from
        catalog_table=catalog,
        name="era5-t2m",
    )
    print(
        f"{len(built['levels'])} levels, {built['steps_written']} steps, built from tag reviewed"
    )


def read_a_level(spark, pyramid):
    """One zoom level of the pyramid as web map tiles, one tile for each chunk."""
    from databricks.labs.gbx.zarr import gbx_zarr_read

    tiles = gbx_zarr_read(
        spark,
        pyramid,
        level=1,
        variables=["t2m"],
        sel={"time": "2023-01-01T00:00"},
        output="tiles",
    )
    print(tiles.count(), "tiles of level 1")
    return tiles
