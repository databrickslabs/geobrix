"""GeoParquet writer examples -- single source of truth for docs/docs/writers/geoparquet.mdx and
docs/docs/api/geoparquet-functions.mdx. test_geoparquet_write_examples.py runs every function on Databricks.

Names that stand for yours: ``spark``, ``table`` (a Unity Catalog table with a GEOMETRY column), ``df`` (a DataFrame
with one) and ``out`` (a Volume folder to write).
"""


def write_table(spark, table, out):
    from databricks.labs.gbx.geoparquet import gbx_geoparquet_write

    result = gbx_geoparquet_write(spark, table, out, mode="overwrite")
    print(result["version"], result["files"], result["rows"])
    return result


def write_version_11(spark, df, out):
    from databricks.labs.gbx.geoparquet import gbx_geoparquet_write

    return gbx_geoparquet_write(spark, df, out, version="1.1", mode="overwrite")


def write_arcgis(spark, df, out):
    from databricks.labs.gbx.geoparquet import gbx_geoparquet_write

    # Snappy, EPSG:4326, GeoParquet 1.1, no covering column; one geometry type per folder
    return gbx_geoparquet_write(spark, df, out, profile="arcgis", mode="overwrite")


def evaluate_arcgis(spark, out):
    from databricks.labs.gbx.geoparquet import gbx_geoparquet_evaluate

    # one row per ArcGIS limit the files break; none when they fit
    report = gbx_geoparquet_evaluate(spark, out, target="arcgis")
    report.where("check LIKE 'arcgis_%'").show(truncate=False)
    return report


def write_sorted_by_cell(spark, table, out):
    import databricks.labs.gbx as gbx
    from databricks.labs.gbx.geoparquet import gbx_geoparquet_write
    from pyspark.sql import functions as F

    gbx.register(spark)  # registers gbx_quadbin_pointascell
    point = "st_pointonsurface(geometry)"  # the table's GEOMETRY(4326) column is geometry
    df = spark.table(table).withColumn(
        "cell", F.expr(f"gbx_quadbin_pointascell(st_x({point}), st_y({point}), 12)")
    )
    return gbx_geoparquet_write(spark, df, out, sort_col="cell", mode="overwrite")


def write_time_travel(spark, table, out):
    from databricks.labs.gbx.geoparquet import gbx_geoparquet_write

    return gbx_geoparquet_write(spark, table, out, version_as_of=0, mode="overwrite")
