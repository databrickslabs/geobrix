"""Silver: each layer as GEOMETRY(4326), repaired. Read the field mapping of `wells` in `_prep.py`.

The geometry of each source is built in its own CRS, moved with the product `st_transform` (EPSG:4269 and 3857 and the USGS
Albers ESRI:102039 are all accepted) and repaired with `st_makevalid`.
"""

from _bronze import current, fq
from _config import cfg, paths
from _operators import operator_by_api, p5_rows, permit_rows, wellbore_rows
from _prep import (
    harmonise_wells,
    prep_federal_land,
    prep_pipelines,
    prep_roads,
    prep_watersheds,
    PUBLIC_LAND_SOURCES,
    public_land,
    to_silver,
)
from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def _spark():
    spark = SparkSession.getActiveSession()
    return spark, cfg(spark)


def _lines(spark, c, source, glob):
    """The text lines of a source's file, with the lineage columns of the other bronze tables from its inventory row."""
    inv = (
        spark.read.table(fq(c, "inventory"))
        .where(F.col("source") == source)
        .select(
            F.col("path").alias("_source_path"),
            F.col("fetched_at").alias("_source_mtime"),
            F.col("sha256").alias("_source_hash"),
            F.col("bytes").alias("_source_size"),
        )
    )
    text = spark.read.option("pathGlobFilter", glob).text(f"{paths(spark)['raw_dir']}/{source}")
    return text.crossJoin(F.broadcast(inv))


# The two Texas operator files are plain text, which `declare_ingest` does not read: like the Overture roads, their bronze
# tables are views of the pipeline, with the lineage of the inventory row.
@dp.materialized_view(
    name="bronze_rrc_wellbore",
    comment=(
        "The Texas Railroad Commission wellbore file (Wellbore Query Data) as published, one row for each wellbore record: the API, "
        "the lease, the operator number and name and the status. The file has no header row."
    ),
)
def bronze_rrc_wellbore():
    spark, c = _spark()
    return wellbore_rows(_lines(spark, c, "rrc_wellbore", "*.csv"))


@dp.materialized_view(
    name="bronze_rrc_operators",
    comment="The operator number and name of each organization in the Texas Railroad Commission P-5 organization file.",
)
def bronze_rrc_operators():
    spark, c = _spark()
    return p5_rows(_lines(spark, c, "rrc_p5", "*.gz"))


@dp.materialized_view(
    name="bronze_rrc_permits",
    comment=(
        "The Texas Railroad Commission drilling permit master and trailer, as published: the W-1 application records (status number, "
        "amendment sequence, operator number and name) and the permit records (status number and API number)."
    ),
)
def bronze_rrc_permits():
    spark, c = _spark()
    return permit_rows(_lines(spark, c, "rrc_permits", "*.gz"))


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
    name="silver_public_land",
    comment=(
        "Public and trust land of the basin as GEOMETRY(4326), one table for every owner: the federal land of silver_federal_land (BLM, with its "
        "surface dissolved into feature blm_surface_nm, and other federal agencies), the Texas federal land of the basin, the New Mexico State "
        "Land Office trust surface (NM State Trust), the Texas General Land Office Permanent School Fund tracts whose surface the State owns "
        "(TX PSF (GLO)) and those whose surface was sold and whose minerals the State kept (TX PSF minerals (surface sold): mineral estate, "
        "not surface), and the University Lands sections (University Lands). owner_class says which; acres are the published ones for the "
        "federal and New Mexico rows and measured on the ground (EPSG:5070) for the Texas trust and University Lands ones."
    ),
)
def silver_public_land():
    spark, c = _spark()
    return public_land(spark.read.table("silver_federal_land"), [src.prep(current(spark, c, src.bronze)) for src in PUBLIC_LAND_SOURCES])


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
        "status_raw and well_type keep the regulator's own words. The Texas operator is the RRC wellbore operator by API number, named "
        "as filed in the P-5 organization file; it is NULL for a Texas location with no API. Texas has no spud date in this layer."
    ),
)
def wells():
    spark, c = _spark()
    ops = operator_by_api(
        spark.read.table("bronze_rrc_wellbore"), spark.read.table("bronze_rrc_operators"), spark.read.table("bronze_rrc_permits")
    )
    return harmonise_wells(current(spark, c, "bronze_wells_tx"), current(spark, c, "bronze_wells_nm"), operators=ops)
