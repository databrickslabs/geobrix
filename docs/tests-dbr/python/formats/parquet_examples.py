"""Parquet and GeoParquet examples -- single source of truth for docs/docs/formats/parquet.mdx.
test_parquet_examples.py runs every one on Databricks. ``spark`` is the session; paths are Volume folders."""

READ_FILES_SQL = """
SELECT * FROM read_files('/Volumes/main/geo/raw/roads_epsg/', format => 'parquet')
"""


def native_read(spark, path):
    # crs EPSG:27700 in the files: Spark returns GEOMETRY(27700) with no GeoBrix code
    return spark.read.parquet(path)


def native_write(df, out):
    # Parquet with the GEOMETRY logical type, but no GeoParquet geo key
    df.write.mode("overwrite").parquet(out)


def geobrix_round_trip(spark, roads, out):
    from databricks.labs.gbx.geoparquet import gbx_geoparquet_read, gbx_geoparquet_write

    df = gbx_geoparquet_read(spark, roads)  # PROJJSON CRS: Spark alone refuses these files
    gbx_geoparquet_write(spark, df, out, mode="overwrite")  # GeoParquet 2.0, EPSG:27700
    return spark.read.parquet(out)  # Spark now reads them alone
