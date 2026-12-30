"""netcdf_gbx (lightweight) Reader Examples — single source of truth.

Code shown in docs/docs/readers/netcdf.mdx is imported from here. Pure-Python
DataSource V2 reader; no JAR (registered by databricks.labs.gbx.register). Two modes:
raster (CF regular grid -> the shared (source, tile) schema) and vector
(DSG points, or any 2-D field incl. swath -> one point per cell).
"""

REGISTER = """# Register the lightweight DataSources (once per session)
from databricks.labs.gbx import register
register(spark)"""

READ_RASTER = """# Raster mode (default): a CF regular lat/lon grid -> (source, tile).
# e.g. ERA5 2m-temperature on a regular grid.
df = (spark.read.format("netcdf_gbx")
      .option("variable", "t2m")
      .load("/Volumes/main/geobrix_samples/netcdf/era5_sample.nc"))
df.show()"""

READ_RASTER_BBOX = """# Cut the grid to an area of interest on read (minx,miny,maxx,maxy).
# bboxCrs is the CRS of the bbox; without it, the bbox is in the grid's CRS.
df = (spark.read.format("netcdf_gbx")
      .option("variable", "t2m")
      .option("bbox", "10.2,49.6,11.2,50.1")
      .option("bboxCrs", "EPSG:4326")
      .load("/Volumes/main/geobrix_samples/netcdf/era5_sample.nc"))
# The tile is the standard tile: the gbx_rst_* functions take it as it is.
df.selectExpr("gbx_rst_width(tile) AS w", "gbx_rst_height(tile) AS h").show()"""

# A file with a time dimension: a real forecast, nine steps three hours apart, as t2m, u100 and v100 over 0 to 10 degrees east and 45 to 55 degrees north
MULTI_DIM_SETUP = """# A CF NetCDF file with a time dimension: t2m has the dimensions (time, latitude, longitude)
path = "/Volumes/main/geobrix_samples/geobrix-examples/global/ecmwf-forecast/forecast_cut.nc"
"""

READ_DIM_INDEX = """# Read the slice at time index 2: one row.
df = (
    spark.read.format("netcdf_gbx")
    .option("variable", "t2m")
    .option("dimIndex", "time=2")
    .load(path)
)
df.select("source", "tile.metadata.sliceDims").show(truncate=False)"""

READ_FANOUT = """# Emit one row per time step: nine steps, nine rows.
df = (
    spark.read.format("netcdf_gbx")
    .option("variable", "t2m")
    .option("fanout", "time")
    .load(path)
)
df.count()"""

READ_BAND_DIM = """# Stack the nine time steps as the bands of one tile, over an area of interest.
df = (
    spark.read.format("netcdf_gbx")
    .option("variable", "t2m")
    .option("bandDim", "time")
    .option("bbox", "2,47,8,53")
    .option("bboxCrs", "EPSG:4326")
    .load(path)
)
df.selectExpr("gbx_rst_numbands(tile) AS bands").show()"""

READ_VECTOR = """# Vector mode: swath / point NetCDF -> one point per cell (lossless,
# no regridding). e.g. Sentinel-5P TROPOMI CH4 (netCDF-4 swath); the quality
# flag rides along as its own column so you filter downstream.
df = (spark.read.format("netcdf_gbx")
      .option("mode", "vector")
      .option("group", "/PRODUCT")
      .option("variables", "methane_mixing_ratio_bias_corrected,qa_value")
      .load("/Volumes/main/geobrix_samples/netcdf/s5p_ch4_sample.nc"))
# columns: <vars...>, geom_0 (WKB), geom_0_srid, geom_0_srid_proj"""

READ_VECTOR_PROFILE = """# Vector mode reads a CF discrete sampling geometry (featureType "profile"):
# one point per observation. The altitude is the point's Z; the profile id and
# the time, stored once per profile, repeat on each of its observations.
df = (spark.read.format("netcdf_gbx")
      .option("mode", "vector")
      .load("/Volumes/main/geobrix_samples/netcdf/ocean_profiles.nc"))
# columns: profile, temp, time, geom_0 (WKB, POINT Z), geom_0_srid, geom_0_srid_proj"""

READ_VECTOR_TRAJECTORY = """# A trajectory file (featureType "trajectory") gives one point per observation,
# with its trajectory id, time and measurements as columns.
df = (spark.read.format("netcdf_gbx")
      .option("mode", "vector")
      .load("/Volumes/main/geobrix_samples/netcdf/ship_tracks.nc"))
# columns: trajectory, temp, time, geom_0 (WKB, POINT), geom_0_srid, geom_0_srid_proj"""


def _register(spark):
    from databricks.labs import gbx

    gbx.register(spark)


def read_raster(spark, path):
    """Verify READ_RASTER: raster mode yields the (source, tile) schema."""
    _register(spark)
    df = spark.read.format("netcdf_gbx").option("variable", "t2m").load(path)
    assert [f.name for f in df.schema.fields] == ["source", "tile"]
    assert df.collect()[0]["tile"]["cellid"] == -1
    return df


def read_raster_bbox(spark, path):
    """Verify READ_RASTER_BBOX: bbox cuts the 4 x 3 grid to 3 x 2 on read; gbx_rst_* take the tile."""
    _register(spark)
    df = (spark.read.format("netcdf_gbx").option("variable", "t2m")
          .option("bbox", "10.2,49.6,11.2,50.1").option("bboxCrs", "EPSG:4326").load(path))
    row = df.selectExpr("gbx_rst_width(tile) AS w", "gbx_rst_height(tile) AS h").first()
    assert (row["w"], row["h"]) == (3, 2)
    return df


def read_vector(spark, path, variables, group=None):
    """Verify READ_VECTOR: vector mode yields attrs + geom_0 (WKB) + srid cols."""
    _register(spark)
    reader = (
        spark.read.format("netcdf_gbx")
        .option("mode", "vector")
        .option("variables", variables)
    )
    if group:
        reader = reader.option("group", group)
    df = reader.load(path)
    assert "geom_0" in df.columns and "geom_0_srid" in df.columns
    assert df.count() >= 1
    return df


def read_vector_profile(spark, path):
    """Verify READ_VECTOR_PROFILE: one 3D point per observation, the profile's id and time repeated on it."""
    import shapely

    _register(spark)
    df = spark.read.format("netcdf_gbx").option("mode", "vector").load(path)
    assert set(df.columns) == {"profile", "temp", "time", "geom_0", "geom_0_srid", "geom_0_srid_proj"}
    rows = df.collect()
    assert len(rows) == 9
    assert all(shapely.from_wkb(bytes(r["geom_0"])).has_z for r in rows)
    assert {r["profile"] for r in rows} == {101, 102, 103}
    return df


def read_vector_trajectory(spark, path):
    """Verify READ_VECTOR_TRAJECTORY: one 2D point per observation with the trajectory id and the time."""
    import shapely

    _register(spark)
    df = spark.read.format("netcdf_gbx").option("mode", "vector").load(path)
    assert set(df.columns) == {"trajectory", "temp", "time", "geom_0", "geom_0_srid", "geom_0_srid_proj"}
    rows = df.collect()
    assert len(rows) == 6
    assert not any(shapely.from_wkb(bytes(r["geom_0"])).has_z for r in rows)
    assert {r["trajectory"] for r in rows} == {7, 8}
    return df
