"""GeoParquet reader examples -- single source of truth for docs/docs/readers/geoparquet.mdx and
docs/docs/api/geoparquet-functions.mdx. test_geoparquet_read_examples.py runs every function on Databricks.

The page shows each function's body. Names that stand for yours: ``spark`` (the session), ``roads`` (a Volume
folder of GeoParquet part files, SETUP), ``path`` (one file) and ``table`` / ``landing`` / ``checkpoint`` (a table
name, a landing folder and a checkpoint folder). ``READ_DEFAULT_output`` is what ``read_default`` prints; the test
compares it with a real run.
"""

SETUP = """# A Volume folder of GeoParquet part files whose CRS is PROJJSON (Databricks alone refuses it)
roads = "/Volumes/main/geo/raw/roads_projjson/"
"""

READ_DEFAULT_output = """
id int
kind string
g geometry(27700)
g_srid_proj string
"""


def read_default(spark, roads):
    from databricks.labs.gbx.geoparquet import gbx_geoparquet_read

    df = gbx_geoparquet_read(spark, roads)
    for name, dtype in df.dtypes:
        print(name, dtype)
    return df


def read_to_4326(spark, roads):
    from databricks.labs.gbx.geoparquet import gbx_geoparquet_read

    # transform on load; the output column carries the SRID, so g_srid_proj is not added
    return gbx_geoparquet_read(spark, roads, to_crs="EPSG:4326")


def read_with_options(spark, path):
    from databricks.labs.gbx.geoparquet import reader

    return reader(spark).option("dropCrsCol", "true").option("dropBbox", "true").load(path)


def read_with_source_crs(spark, path):
    from databricks.labs.gbx.geoparquet import gbx_geoparquet_read

    # the file's crs is empty: declare it (the reader checks nothing against the coordinates)
    return gbx_geoparquet_read(spark, path, source_crs="EPSG:4326")


def read_source_crs_by_column(spark, path):
    from databricks.labs.gbx.geoparquet import reader

    # a JSON object maps each column to its CRS; the file's crs is empty
    return reader(spark).option("sourceCrs", '{"g": "EPSG:4326"}').load(path)


def read_geography(spark, path):
    from databricks.labs.gbx.geoparquet import gbx_geoparquet_read

    return gbx_geoparquet_read(spark, path, as_geography=True)


def evaluate_first(spark, roads):
    from databricks.labs.gbx.geoparquet import gbx_geoparquet_evaluate

    report = gbx_geoparquet_evaluate(spark, roads)
    report.show(truncate=False)
    return report


def stream_folder(spark, landing, checkpoint, table):
    from databricks.labs.gbx.geoparquet import gbx_geoparquet_read

    sdf = gbx_geoparquet_read(spark, landing, stream=True, schema_location=checkpoint + "/schema", drop_crs_col=True)
    query = sdf.writeStream.option("checkpointLocation", checkpoint).trigger(availableNow=True).toTable(table)
    query.awaitTermination()
    return query
