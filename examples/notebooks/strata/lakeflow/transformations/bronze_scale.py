"""Bronze for the Overture types of the scale tier: each GeoParquet file read directly, as `bronze_roads.py` reads the basin's roads.

At `strata.scale` = `hero` nothing is declared here. At a scale tier each landed type (building, segment, place, infrastructure, connector, water;
see `_scale.OVERTURE`) is one materialized view, `bronze_scale_overture_<type>`, with its geometry as GEOMETRY(4326) (`gbx_geoparquet_read`
reads the `geo` footer) and the lineage of the file. A row that is not a readable, valid geometry goes to `<table>_bad_records`, with the
columns of the `declare_ingest` tables.

The file is not in the land inventory (the scale job lands it), so the lineage is the file's own: its path, size and modification time.
`_source_hash` is NULL: a 2.6 GB file is not read a second time to hash it.
"""

import os

from _config import cfg, paths, scale_of
from _scale import OVERTURE, is_scale, overture_bronze, overture_file
from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

LINEAGE = ["_source_path", "_source_mtime", "_source_hash", "_source_size"]


def read_overture(spark, type_):
    """Every feature of the type, GEOMETRY(4326), with the lineage of the file."""
    from datetime import datetime, timezone

    from databricks.labs.gbx.geoparquet import gbx_geoparquet_read

    path = f"{paths(spark)['raw_dir']}/{overture_file(type_)}"
    st = os.stat(path)
    return gbx_geoparquet_read(spark, path).select(
        "*",
        F.lit(path).alias("_source_path"),
        F.lit(datetime.fromtimestamp(st.st_mtime, timezone.utc)).cast("timestamp").alias("_source_mtime"),
        F.lit(None).cast("string").alias("_source_hash"),
        F.lit(int(st.st_size)).cast("bigint").alias("_source_size"),
    )


def _valid():
    return F.col("geometry").isNotNull() & F.call_function("st_isvalid", F.col("geometry"))


def _declare(type_):
    table = overture_bronze(type_)

    @dp.materialized_view(
        name=table,
        comment=f"Overture {type_} features of Texas and New Mexico (by state box), as GEOMETRY(4326), with the lineage of the GeoParquet file. Scale tier.",
    )
    def _rows():
        return read_overture(SparkSession.getActiveSession(), type_).where(_valid())

    @dp.materialized_view(
        name=f"{table}_bad_records",
        comment=f"Overture {type_} features that were set aside: no geometry, or a geometry that is not valid. Scale tier.",
    )
    def _bad():
        df = read_overture(SparkSession.getActiveSession(), type_)
        bad = df.where(~F.coalesce(_valid(), F.lit(False)))
        return bad.select(
            *LINEAGE,
            F.concat(F.lit("id="), F.col("id")).alias("record_index"),
            F.when(F.col("geometry").isNull(), "UnreadableGeometry").otherwise("InvalidGeometry").alias("error_class"),
            F.when(F.col("geometry").isNull(), "The feature has no geometry.")
            .otherwise("The geometry is not a valid geometry (st_isvalid).")
            .alias("error_message"),
            F.to_json(F.struct("id")).alias("raw"),
            F.current_timestamp().alias("quarantined_at"),
        )


_spark = SparkSession.getActiveSession()
if _spark is not None and is_scale(scale_of(_spark)):
    cfg(_spark)  # fail at graph time on a bad configuration, not inside a flow
    for _type in OVERTURE:
        _declare(_type)
