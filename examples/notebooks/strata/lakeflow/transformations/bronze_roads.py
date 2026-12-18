"""Bronze for the Overture roads: the GeoParquet file read directly, with the lineage columns of the other bronze tables.

Databricks reads a Parquet column as GEOMETRY when the file declares the Parquet geometry type. An Overture file is GeoParquet
instead: a BINARY column and a `geo` entry in the footer, so Spark returns bytes (checked on Serverless environment 6 and a
SQL warehouse). `gbx_geoparquet_read` reads the footer and gives a GEOMETRY(4326) column.

`declare_ingest` has no GeoParquet reader, so this table has no `_file_versions` or `_current`: the lineage comes from the
land inventory row of the file (`_source_path`, `_source_mtime`, `_source_hash`, `_source_size`). A row that is not a
readable, valid geometry goes to `bronze_overture_roads_bad_records`, with the columns of the `declare_ingest` tables, and
leaves the bronze table.
"""

from _bronze import fq
from _config import cfg, paths
from databricks.labs.gbx.geoparquet import gbx_geoparquet_read
from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SOURCE = "overture_roads"
FILE = "overture_roads.parquet"
LINEAGE = ["_source_path", "_source_mtime", "_source_hash", "_source_size"]


def read_roads(spark, c):
    """Every segment with its geometry as GEOMETRY(4326) and the lineage of the file."""
    path = f"{paths(spark)['raw_dir']}/{SOURCE}/{FILE}"
    inv = (
        spark.read.table(fq(c, "inventory"))
        .where(F.col("source") == SOURCE)
        .select(
            F.lit(path).alias("_source_path"),
            F.col("fetched_at").alias("_source_mtime"),
            F.col("sha256").alias("_source_hash"),
            F.col("bytes").alias("_source_size"),
        )
    )
    return gbx_geoparquet_read(spark, path).crossJoin(F.broadcast(inv))


def usable(df):
    return df.where(F.col("geometry").isNotNull() & F.call_function("st_isvalid", F.col("geometry")))


@dp.materialized_view(
    name="bronze_overture_roads",
    comment="Overture road, rail and water segments of the basin, as GEOMETRY(4326), with the lineage of the GeoParquet file.",
)
def bronze_overture_roads():
    spark = SparkSession.getActiveSession()
    return usable(read_roads(spark, cfg(spark)))


@dp.materialized_view(
    name="bronze_overture_roads_bad_records",
    comment="Segments of the Overture roads file that were set aside: no geometry, or a geometry that is not valid.",
)
def bronze_overture_roads_bad_records():
    spark = SparkSession.getActiveSession()
    df = read_roads(spark, cfg(spark))
    bad = df.where(F.col("geometry").isNull() | ~F.call_function("st_isvalid", F.col("geometry")))
    return bad.select(
        *LINEAGE,
        F.concat(F.lit("id="), F.col("id")).alias("record_index"),
        F.when(F.col("geometry").isNull(), "UnreadableGeometry").otherwise("InvalidGeometry").alias("error_class"),
        F.when(F.col("geometry").isNull(), "The segment has no geometry.")
        .otherwise("The geometry is not a valid geometry (st_isvalid).")
        .alias("error_message"),
        F.to_json(F.struct("id", "subtype", "class")).alias("raw"),
        F.current_timestamp().alias("quarantined_at"),
    )
