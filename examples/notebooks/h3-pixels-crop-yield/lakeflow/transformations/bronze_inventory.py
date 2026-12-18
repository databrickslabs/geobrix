"""Bronze: one Auto Loader inventory per raster source, and the reference tables over what `land` staged.

Each `inv_<source>` streaming table has one row per staged file and never reads the file: `path`, the `season` and
`collect_date` its name says (the same rules as the ledger's season backfill, `_downloads.season_column`), `size` and
`modificationTime`. A season staged later is the only new work. The reference tables are materialized views over `land`'s
files: `csb_fields_raw` (the CSB polys of Iowa), `nass_county_yield` (the filtered NASS county yields) and
`iowa_counties` (the Census shapes of Iowa). `register_gbx` runs inside each dataset function, never at import.
"""
import os

from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from _config import cfg, raw_dir, register_gbx, schema_loc
from _downloads import (CSB_ZIP_URL, INVENTORY_SOURCES, NASS_DDL, collect_date_column, counties_paths, nass_paths, season_column)

# `h3_dataset_measures` and `h3_field_scores_otf` cannot be reset (their flows run once), so what they read cannot be either:
# a reset of an upstream table would leave them without their sources. The inventories and the CSB polys are such tables.
NO_RESET = {"pipelines.reset.allowed": "false"}


def _inventory(source):
    spark = SparkSession.getActiveSession()
    c = cfg(spark)
    folder, glob = INVENTORY_SOURCES[source]
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "binaryFile")
        .option("cloudFiles.schemaLocation", f"{schema_loc(c)}/{source}")
        .option("pathGlobFilter", glob)
        .load(f"{raw_dir(c)}/{folder}")
        .select(
            F.col("path"),
            season_column(source).alias("season"),
            collect_date_column(source).alias("collect_date"),
            F.col("length").alias("size"),
            F.col("modificationTime"),
        )
    )


@dp.table(table_properties=NO_RESET, name="inv_stage4", comment="Staged Stage IV daily precipitation files (one row per file, no content)")
def inv_stage4():
    return _inventory("stage4")


@dp.table(table_properties=NO_RESET, name="inv_gridmet", comment="Staged gridMET files: wind, maximum temperature, vapour pressure deficit (one row per file)")
def inv_gridmet():
    return _inventory("gridmet")


@dp.table(table_properties=NO_RESET, name="inv_grace", comment="Staged GRACE-DA weekly files (one row per file, no content)")
def inv_grace():
    return _inventory("grace")


@dp.table(table_properties=NO_RESET, name="inv_hls", comment="Staged HLS red, NIR and Fmask files (one row per file, no content)")
def inv_hls():
    return _inventory("hls")


@dp.table(table_properties=NO_RESET, name="inv_normals", comment="Staged 2006-2020 precipitation normals (one row per file, no content)")
def inv_normals():
    return _inventory("normals")


@dp.materialized_view(table_properties=NO_RESET, name="csb_fields_raw", comment="The Crop Sequence Boundaries polys of Iowa, as land staged them")
def csb_fields_raw():
    from databricks.labs.gbx.sample import CsbDownloader

    spark = SparkSession.getActiveSession()
    register_gbx(spark)
    return CsbDownloader(href=CSB_ZIP_URL).read(spark, f"{raw_dir(cfg(spark))}/csb", "19")


@dp.materialized_view(name="nass_county_yield", comment="NASS county corn-for-grain yields of Iowa (bu/acre), as land filtered them")
@dp.expect_or_fail("an Iowa county code", "county_fips RLIKE '^19[0-9]{3}$'")
@dp.expect_or_fail("a positive yield", "yield_bu_ac > 0")
def nass_county_yield():
    spark = SparkSession.getActiveSession()
    _, parquet, _ = nass_paths(f"{raw_dir(cfg(spark))}/nass")
    # land stages the file for a full-Iowa run only; a demo run has none, and the view is empty
    return spark.read.parquet(parquet) if os.path.isdir(parquet) else spark.createDataFrame([], NASS_DDL)


@dp.materialized_view(name="iowa_counties", comment="The 99 Iowa county shapes (Census 2023 cartographic boundaries), EPSG:4326")
@dp.expect_or_fail("an Iowa county code", "county_fips RLIKE '^19[0-9]{3}$'")
@dp.expect_or_fail("a valid shape", "geom IS NOT NULL AND st_isvalid(geom)")
def iowa_counties():
    spark = SparkSession.getActiveSession()
    register_gbx(spark)
    _, shapes = counties_paths(raw_dir(cfg(spark)))
    if not os.path.isfile(shapes):  # land stages it for a full-Iowa run only
        # The empty view's geom must be the type the populated branch gives: GEOMETRY(4326) from st_transform of a set SRID.
        # The Census shapes are NAD83 (4269), so the empty branch transforms from it too.
        return spark.range(0).selectExpr("CAST(NULL AS STRING) AS county_fips", "CAST(NULL AS STRING) AS county_name",
                                         "st_transform(st_setsrid(st_geomfromwkb(CAST(NULL AS BINARY)), 4269), 4326) AS geom")
    return (spark.read.format("shapefile_gbx").load(shapes).where("STATEFP = '19'")
            .selectExpr("GEOID AS county_fips", "NAME AS county_name",
                        "st_transform(st_setsrid(st_geomfromwkb(geom_0), geom_0_srid), 4326) AS geom")
            .orderBy("county_fips"))
