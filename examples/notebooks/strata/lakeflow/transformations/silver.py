"""Silver: each layer as GEOMETRY(4326), repaired. Read the field mapping of `wells` in `_prep.py`.

The geometry of each source is built in its own CRS, moved with the product `st_transform` (EPSG:4269 and 3857 and the USGS
Albers ESRI:102039 are all accepted) and repaired with `st_makevalid`.
"""

from _bronze import current
from _config import cfg
from _prep import harmonise_wells, prep_federal_land, prep_pipelines, prep_roads, prep_watersheds, to_silver
from pyspark import pipelines as dp
from pyspark.sql import SparkSession


def _spark():
    spark = SparkSession.getActiveSession()
    return spark, cfg(spark)


@dp.materialized_view(
    name="silver_watersheds",
    comment="Pecos basin watersheds (USGS WBD HUC 1306 and 1307) at HU4, HU8 and HU12, as GEOMETRY(4326).",
)
def silver_watersheds():
    spark, c = _spark()
    return to_silver(prep_watersheds(*[current(spark, c, f"bronze_wbd_hu{n}") for n in (4, 8, 12)]))


@dp.materialized_view(
    name="silver_federal_land",
    comment=(
        "Federally managed PAD-US fee land in New Mexico as GEOMETRY(4326). The BLM surface is dissolved into one multipolygon, "
        "feature blm_surface_nm: the largest geometry in the layer."
    ),
)
def silver_federal_land():
    spark, c = _spark()
    return to_silver(prep_federal_land(current(spark, c, "bronze_padus_nm")))


@dp.materialized_view(
    name="silver_pipelines",
    comment="Natural gas interstate and intrastate pipelines of the basin (EIA, via the Esri federal data service), as GEOMETRY(4326).",
)
def silver_pipelines():
    spark, c = _spark()
    return to_silver(prep_pipelines(current(spark, c, "bronze_pipelines")))


@dp.materialized_view(
    name="silver_roads",
    comment="Overture road, rail and water segments of the basin, repaired, as GEOMETRY(4326).",
)
def silver_roads():
    spark, c = _spark()
    return to_silver(prep_roads(spark.read.table("bronze_overture_roads")))


@dp.materialized_view(
    name="wells",
    comment=(
        "Oil and gas wells of Texas (RRC) and New Mexico (OCD) in one schema, as GEOMETRY(4326). status is a common vocabulary; "
        "status_raw and well_type keep the regulator's own words. Texas has no operator or spud date in this layer."
    ),
)
def wells():
    spark, c = _spark()
    return harmonise_wells(current(spark, c, "bronze_wells_tx"), current(spark, c, "bronze_wells_nm"))
