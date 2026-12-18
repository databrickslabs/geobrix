"""The `assets` registry: one row for each vector source, from the prepared bronze rows (see `_stats.py`)."""

from functools import reduce

from _bronze import current, versions
from _config import cfg
from _operators import operator_by_api
from _prep import (
    PUBLIC_LAND_SOURCES,
    prep_emit_plumes,
    prep_federal_land,
    prep_pipelines,
    prep_roads,
    prep_watersheds,
    prep_wells_nm,
    prep_wells_tx,
)
from _stats import TABLE_COMMENT, registry_rows, schema_ddl
from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BLM_FIX = "BLM surface repaired and dissolved into feature blm_surface_nm (st_makevalid, st_union_agg)"


@dp.materialized_view(name="assets", comment=TABLE_COMMENT, schema=schema_ddl())
def assets():
    spark = SparkSession.getActiveSession()
    c = cfg(spark)

    def bronze(table):
        return current(spark, c, table)

    ops = operator_by_api(
        spark.read.table("bronze_rrc_wellbore"), spark.read.table("bronze_rrc_operators"), spark.read.table("bronze_rrc_permits")
    )
    hu = [bronze(f"bronze_wbd_hu{n}") for n in (4, 8, 12)]
    rows = [
        registry_rows(
            prep_watersheds(*hu), "strata.watersheds", "FileGDB",
            fixes=["Pecos basin only (HUC 1306, 1307)"], versions=versions(spark, c, "bronze_wbd_hu12"),
        ),
        registry_rows(
            prep_federal_land(bronze("bronze_padus_nm")), "strata.federal_land", "FileGDB",
            fixes=["federal land only", BLM_FIX], versions=versions(spark, c, "bronze_padus_nm"),
        ),
        registry_rows(
            prep_wells_tx(bronze("bronze_wells_tx"), operators=ops), "strata.wells_tx", "GeoJSON",
            fixes=["operator named from the RRC wellbore, drilling permit and P-5 files, by API"], null_columns=("operator",),
            versions=versions(spark, c, "bronze_wells_tx"),
        ),
        registry_rows(
            prep_wells_nm(bronze("bronze_wells_nm")), "strata.wells_nm", "Shapefile", null_columns=("operator",),
            versions=versions(spark, c, "bronze_wells_nm"),
        ),
        registry_rows(prep_pipelines(bronze("bronze_pipelines")), "strata.pipelines", "GeoJSON", versions=versions(spark, c, "bronze_pipelines")),
        registry_rows(prep_roads(spark.read.table("bronze_overture_roads")), "strata.roads", "GeoParquet", source_crs="OGC:CRS84"),
        # no EMIT landed (no Earthdata secret): the table is empty and there is no row
        registry_rows(prep_emit_plumes(spark.read.table("bronze_emit_plumes")), "strata.emit_plumes", "GeoJSON", source_crs="EPSG:4326",
                      fixes=["plume outlines of the EMIT CH4PLMMETA files, one feature for each plume complex"]).where(F.col("rows") > 0),
    ]  # fmt: skip
    rows += [
        registry_rows(src.prep(bronze(src.bronze)), src.asset_id, src.fmt, fixes=list(src.fixes), versions=versions(spark, c, src.bronze))
        for src in PUBLIC_LAND_SOURCES
    ]
    return reduce(lambda a, b: a.unionByName(b), rows)
