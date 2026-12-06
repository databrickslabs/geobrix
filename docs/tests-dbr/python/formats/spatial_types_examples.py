"""Databricks spatial types and Parquet: the examples on docs/docs/formats/spatial-types-and-parquet.mdx.

Single source of truth: the page shows each function's body, and test_spatial_types_parquet.py runs every one on
Databricks (DBR 18, DBR 19 and Serverless environment 6). ``spark`` is the session; ``path`` / ``out`` are Volume paths;
``table`` is a Unity Catalog table name you can create.
"""


def read_authority_code(spark, path):
    """A GEOMETRY column whose crs is <authority>:<code> opens with Spark alone."""
    df = spark.read.parquet(path)  # the file's crs is EPSG:27700
    print(df.schema["g"].dataType.simpleString())  # geometry(27700)
    return df


def read_full_text(spark, path):
    """A PROJJSON, WKT2, projjson:<key>, empty or IGNF crs stops Spark alone."""
    try:
        spark.read.parquet(path).schema
    except Exception as e:  # [ST_INVALID_CRS_VALUE]
        print("refused:", type(e).__name__)
        return e
    return None


def read_with_user_schema(spark, path):
    """A user schema opens every crs form. Spark checks nothing against the file."""
    return spark.read.schema("id INT, kind STRING, g GEOMETRY(27700)").parquet(path)


def geography_srids(spark):
    """GEOGRAPHY takes 4326 on every runtime; 4269 and 4267 on DBR 19 and Serverless environments 5 and 6."""
    for srid in (4326, 4269, 4267, 27700):
        try:
            spark.sql(f"SELECT typeof(CAST(NULL AS GEOGRAPHY({srid})))").collect()
            print(srid, "accepted")
        except Exception:
            print(srid, "refused")


def write_side(spark, out):
    """Spark writes the Parquet GEOMETRY / GEOGRAPHY logical types and their crs itself."""
    spark.sql(
        "SELECT st_geomfromwkt('POINT (1 2)', 4326) AS g4326, st_geomfromwkt('POINT (1 2)', 27700) AS g27700, "
        "st_geomfromwkt('POINT (1 2)') AS g0, st_geogfromwkt('POINT (1 2)') AS geog"
    ).coalesce(1).write.mode("overwrite").parquet(out)


def geometry_any_refused(spark, out):
    """A column of mixed SRIDs is GEOMETRY(ANY): Parquet, Delta and Iceberg refuse it."""
    df = spark.sql(
        "SELECT st_geomfromwkt('POINT (1 2)', 4326) AS g UNION ALL SELECT st_geomfromwkt('POINT (1 2)', 3857) AS g"
    )
    try:
        df.write.mode("overwrite").parquet(out)
    except Exception as e:  # [UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE]
        print("refused:", type(e).__name__)
        return e
    return None


def geometry_any_refused_in_tables(spark, delta_table, iceberg_table):
    """Delta and Iceberg refuse a GEOMETRY(ANY) column when you create the table."""
    errors = []
    for ddl in (
        f"CREATE TABLE {delta_table} (id INT, g GEOMETRY(ANY))",
        f"CREATE TABLE {iceberg_table} (id INT, g GEOMETRY(ANY)) USING ICEBERG TBLPROPERTIES ('format-version' = '3')",
    ):
        try:
            spark.sql(ddl)
        except Exception as e:  # [DELTA_GEOSPATIAL_SRID_NOT_SUPPORTED]
            print("refused:", type(e).__name__)
            errors.append(e)
    return errors


def delta_feature(spark, table):
    """A GEOMETRY column turns on the Delta geospatial table feature."""
    spark.sql(f"CREATE OR REPLACE TABLE {table} (id INT, g GEOMETRY(4326))")
    d = spark.sql(f"DESCRIBE DETAIL {table}").select("minReaderVersion", "minWriterVersion").first()
    print(d.minReaderVersion, d.minWriterVersion)  # 3 7
    return d


def iceberg_v3(spark, table):
    """A managed Iceberg table with a GEOMETRY column must be format version 3."""
    spark.sql(f"CREATE OR REPLACE TABLE {table} (id INT, g GEOMETRY(4326)) USING ICEBERG "
              "TBLPROPERTIES ('format-version' = '3')")  # fmt: skip


def field_metadata(spark, table):
    """Field metadata on a geometry column survives a table write; a function such as st_buffer drops it."""
    from pyspark.sql import functions as F

    df = spark.sql("SELECT 1 AS id, st_geomfromwkt('POINT (1 2)', 4326) AS g")
    df = df.select("id", F.col("g").alias("g", metadata={"geoparquet": {"edges": "planar"}}))
    df.write.mode("overwrite").saveAsTable(table)
    kept = spark.table(table).schema["g"].metadata
    dropped = spark.table(table).selectExpr("st_buffer(g, 1.0) AS g").schema["g"].metadata
    print(kept, dropped)
    return kept, dropped
