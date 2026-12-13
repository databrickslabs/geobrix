"""The `assets` registry: one row for each vector source, from the prepared bronze rows (see `_stats.py`)."""

from functools import reduce

from _bronze import current, versions
from _config import cfg
from _operators import operator_by_api
from _prep import (
    prep_federal_land,
    prep_nm_trust,
    prep_pipelines,
    prep_roads,
    prep_tx_psf,
    prep_ul_sections,
    prep_watersheds,
    prep_wells_nm,
    prep_wells_tx,
)
from _stats import TABLE_COMMENT, registry_rows, schema_ddl
from pyspark import pipelines as dp
from pyspark.sql import SparkSession

BLM_FIX = "BLM surface repaired and dissolved into feature blm_surface_nm (st_makevalid, st_union_agg)"
NM_TRUST_FIX = "trust surface (OwnCode 0 and 2) in the basin window, dissolved by township, range and beneficiary (st_makevalid, st_union_agg)"
PSF_FIX = "only the tracts whose surface the State owns (LandType 01-05, 12-14, 17-20); the Relinquishment Act, free royalty, surface-sold and hard-mineral tracts are left out"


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
            prep_nm_trust(bronze("bronze_nmslo_trust")), "strata.nm_trust", "Shapefile",
            fixes=[NM_TRUST_FIX], versions=versions(spark, c, "bronze_nmslo_trust"),
        ),
        registry_rows(
            prep_tx_psf(bronze("bronze_glo_psf")), "strata.tx_psf", "GeoJSON",
            fixes=[PSF_FIX, "acres measured from the geometry (EPSG:5070)"], versions=versions(spark, c, "bronze_glo_psf"),
        ),
        registry_rows(
            prep_ul_sections(bronze("bronze_ul_sections")), "strata.ul_sections", "GeoJSON",
            fixes=["acres measured from the geometry (EPSG:5070)"], versions=versions(spark, c, "bronze_ul_sections"),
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
    ]  # fmt: skip
    return reduce(lambda a, b: a.unionByName(b), rows)
