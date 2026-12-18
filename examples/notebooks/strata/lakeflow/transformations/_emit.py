"""The EMIT methane plumes: the bronze rows of the `CH4PLMMETA` files and the silver geometry. Pure frame builders, so a host test runs them.

The land task stages the plume complexes of NASA EMIT L2B (`raw/emit/`): for each, a COG of the enhancement and a `CH4PLMMETA` GeoJSON with
the outline and JPL's rate estimate. `EmitDownloader.read_plumes` reads each GeoJSON on its own (the files do not share one schema: a plume
with no wind match stores its numbers as the text "NA") and gives typed columns. Without the files (no Earthdata secret, so no EMIT) the
tables are empty with the same columns, and everything downstream runs on no rows.
"""

import os

from _geo import GEOM, PRODUCT, has_geometry
from pyspark.sql import functions as F

SOURCE = "emit"
LINEAGE = ["_source_path", "_source_mtime", "_source_hash", "_source_size"]
PLUME_DDL = (
    "plume_id STRING, utc_observed STRING, orbit STRING, dcid STRING, max_conc_ppmm DOUBLE, lat_max DOUBLE, lon_max DOUBLE, "
    "wind_speed_ms DOUBLE, wind_speed_std_ms DOUBLE, wind_speed_source STRING, emission_rate_kg_hr DOUBLE, "
    "emission_rate_uncert_kg_hr DOUBLE, fetch_length_m DOUBLE, plume_geom BINARY"
)
LINEAGE_DDL = "_source_path STRING, _source_mtime TIMESTAMP, _source_hash STRING, _source_size BIGINT"


def has_meta_files(folder):
    """True when `folder` holds a `CH4PLMMETA` file. A folder that is missing or empty is False, answered by one directory entry scan: no
    GeoBrix listing, no Spark read, so building the pipeline graph with no EMIT does no more than this."""
    try:
        with os.scandir(folder) as it:
            return any("CH4PLMMETA" in e.name and e.name.endswith(".json") for e in it)
    except OSError:  # no folder (or a Volume that cannot be listed): EMIT was not landed
        return False


def bronze_plumes(spark, folder, inventory):
    """One row for each plume complex of the `CH4PLMMETA` files in `folder`, with the lineage of the land inventory row `inventory`
    (a DataFrame of the `emit` row, or None). No file gives an empty frame of the same columns."""
    if not has_meta_files(folder):
        return spark.createDataFrame([], f"{PLUME_DDL}, {LINEAGE_DDL}")
    from databricks.labs.gbx import manager
    from databricks.labs.gbx.sample import EmitDownloader

    # a pipeline session has registered only what `declare_ingest` registered: the GeoJSON reader is named here
    manager.register_sources(spark, only=["geojson_gbx"])
    plumes = EmitDownloader().read_plumes(folder, spark)
    lineage = F.broadcast(
        inventory.select(
            F.lit(folder).alias("_source_path"),
            F.col("fetched_at").alias("_source_mtime"),
            F.col("sha256").alias("_source_hash"),
            F.col("bytes").alias("_source_size"),
        )
    )
    return plumes.crossJoin(lineage)


def silver_plumes(bronze, geo=PRODUCT):
    """The plumes as GEOMETRY(4326), repaired, with a key (`emit_id`, the scene and the plume, since a plume id counts from 1 in each scene)
    and the observation time."""
    emit_id = F.concat_ws("_", F.coalesce(F.col("dcid"), F.lit("na")), F.col("plume_id"))
    d = bronze.withColumn(GEOM, geo.from_wkb(F.col("plume_geom"), F.lit(4326)))
    return d.where(has_geometry(geo)).select(
        emit_id.alias("emit_id"),
        "plume_id",
        F.expr("try_to_timestamp(utc_observed)").alias("observed_at"),
        "orbit",
        "dcid",
        "max_conc_ppmm",
        "lat_max",
        "lon_max",
        "wind_speed_ms",
        "wind_speed_source",
        "emission_rate_kg_hr",
        "emission_rate_uncert_kg_hr",
        "fetch_length_m",
        geo.makevalid(F.col(GEOM)).alias("geom"),
    )
