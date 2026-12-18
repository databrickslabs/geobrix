"""Silver of the scale tier: each statewide layer cleaned and typed, as GEOMETRY(4326), with the bins the screening joins on (see `_scale.py`).

Declared at a scale tier only (`strata.scale` = `core`). The screening (`serving/scale_screening.sql`), the change product's nearest well
(`tiles/scale_change.py`) and the Genie space read these tables. Each one has expectations: a row that fails one is kept and counted in
the pipeline's event log (the dataset's data quality tab), so the counts stay the counts of the sources.
"""

from functools import reduce

from _bronze import current, versions
from _config import cfg, scale_of
from _operators import operator_by_api
from _prep import prep_wells_nm, prep_wells_tx
from _scale import (
    OVERTURE,
    RASTERS,
    harmonise_scale_wells,
    is_scale,
    nm_columns,
    overture_bronze,
    prep_leases_blm,
    prep_leases_glo,
    prep_overture,
    prep_pipelines_eia,
    prep_pipelines_rrc,
    prep_surveys,
    raster_headers,
    silver_lines,
    silver_overture,
)
from _stats import TABLE_COMMENT, registry_rows, schema_ddl
from pyspark import pipelines as dp
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

# the box of Texas and New Mexico together: a feature outside it is not one of the two states' (the sources are read by state box)
IN_BOX = "x BETWEEN -109.1 AND -93.5 AND y BETWEEN 25.8 AND 37.1"
BOUNDS_IN_BOX = "xmax >= -109.1 AND xmin <= -93.5 AND ymax >= 25.8 AND ymin <= 37.1"
STATUSES = "('Active', 'Permitted', 'Shut-in', 'Plugged', 'Dry Hole', 'Cancelled', 'Unknown')"


def _expect(rules):
    """`dp.expect_all(rules)` where the pipeline API has it (Databricks); a host test's open-source Spark has none, and gets no-op."""
    fn = getattr(dp, "expect_all", None)
    return fn(rules) if fn is not None else (lambda f: f)


def _spark():
    spark = SparkSession.getActiveSession()
    return spark, cfg(spark)


def _operators(spark):
    return operator_by_api(
        spark.read.table("bronze_rrc_wellbore"), spark.read.table("bronze_rrc_operators"), spark.read.table("bronze_rrc_permits")
    )


def _union(frames):
    return reduce(lambda a, b: a.unionByName(b), frames)


def declare():
    @dp.materialized_view(
        name="silver_scale_wells",
        comment=(
            "Every oil and gas well of Texas (RRC, in five longitude bands, each well once by UNIQID) and New Mexico (OCD), in the schema of "
            "wells: status in the common vocabulary, the Texas operator named by API from the RRC files. GEOMETRY(4326); x and y are the "
            "position. Scale tier."
        ),
    )
    @_expect({"has an id": "well_id IS NOT NULL", "status in the vocabulary": f"status IN {STATUSES}", "in Texas or New Mexico": IN_BOX})
    def silver_scale_wells():
        spark, c = _spark()
        return harmonise_scale_wells(current(spark, c, "bronze_scale_wells_tx"), current(spark, c, "bronze_scale_wells_nm"), operators=_operators(spark))

    @dp.materialized_view(
        name="silver_scale_pipelines",
        comment=(
            "Texas pipelines (RRC layer 13 in five bands and layer 14, each line once by layer and geometry) and the EIA natural gas "
            "pipelines: operator, commodity, status, system and diameter. GEOMETRY(4326), with the bounds. Scale tier."
        ),
    )
    @_expect({"valid geometry": "st_isvalid(geom)", "near Texas or New Mexico": BOUNDS_IN_BOX})
    def silver_scale_pipelines():
        spark, c = _spark()
        rrc = prep_pipelines_rrc(current(spark, c, "bronze_scale_pipelines_rrc"))
        eia = prep_pipelines_eia(current(spark, c, "bronze_scale_pipelines_eia"))
        return silver_lines(rrc.unionByName(eia))

    @dp.materialized_view(
        name="silver_scale_leases",
        comment=(
            "Federal (BLM MLRS, the Texas and New Mexico boxes, each lease once) and Texas state (GLO) oil and gas leases: lease number, "
            "disposition, stated acres, producing, effective date. Public minerals only. GEOMETRY(4326), with the bounds. Scale tier."
        ),
    )
    @_expect({"valid geometry": "st_isvalid(geom)", "acres stated or none": "lease_acres IS NULL OR lease_acres > 0", "near Texas or New Mexico": BOUNDS_IN_BOX})
    def silver_scale_leases():
        spark, c = _spark()
        blm = prep_leases_blm(current(spark, c, "bronze_scale_leases_blm"))
        glo = prep_leases_glo(current(spark, c, "bronze_scale_leases_glo"))
        return silver_lines(blm.unionByName(glo))

    @dp.materialized_view(
        name="silver_scale_surveys",
        comment="The RRC survey abstracts of Texas (the land grid, not leases): abstract, survey, block and section. GEOMETRY(4326), with the bounds. Scale tier.",
    )
    @_expect({"valid geometry": "st_isvalid(geom)", "has an abstract": "survey IS NOT NULL OR abstract_number IS NOT NULL"})
    def silver_scale_surveys():
        spark, c = _spark()
        return silver_lines(prep_surveys(current(spark, c, "bronze_scale_surveys")))

    for type_, (table, kind) in OVERTURE.items():
        _declare_overture(type_, table, kind)

    @dp.materialized_view(
        name="silver_scale_rasters",
        comment=(
            "The NAIP (2012 and 2024) and 3DEP 1 m files of the scale tier, one row for each file as landed: vintage, footprint "
            "(GEOMETRY(4326)), CRS, pixel size and dimensions, read from the header, and its Volume path. Scale tier. The FILE "
            "references of these files are in scale_rasters (a pipeline cannot write a FILE column)."
        ),
    )
    @_expect({"header read": "error IS NULL", "has a footprint": "footprint IS NOT NULL", "pixel size": "res_m > 0"})
    def silver_scale_rasters():
        spark, _ = _spark()
        listing = _union([spark.read.table(t) for t, _, _ in RASTERS])
        # a file landed again is listed again: its newest listing is the one
        newest = Window.partitionBy("path").orderBy(F.col("modified_at").desc(), F.col("listed_at").desc())
        latest = listing.withColumn("_rn", F.row_number().over(newest)).where("_rn = 1").drop("_rn")
        latest = latest.withColumn("path", F.regexp_replace("path", r"^(dbfs|file):", ""))  # the FUSE path GDAL opens
        heads = raster_headers(latest.repartition(32, "path"))
        out = heads.join(latest.select("path", "bytes", "modified_at"), "path")
        return out.select(
            "name",
            "kind",
            "vintage",
            F.call_function("st_geomfromwkb", F.col("footprint_wkb"), F.lit(4326)).alias("footprint"),
            "crs",
            "res_m",
            "width",
            "height",
            "bands",
            "bytes",
            "modified_at",
            "path",
            "error",
        )

    @dp.materialized_view(name="assets_scale", comment=f"The scale tier's registry, the assets columns. {TABLE_COMMENT}", schema=schema_ddl())
    def assets_scale():
        spark, c = _spark()
        tx = current(spark, c, "bronze_scale_wells_tx")
        rows = [
            registry_rows(prep_wells_tx(tx.dropDuplicates(["UNIQID"]), operators=_operators(spark)), "scale.wells_tx", "GeoJSON",
                          fixes=["five longitude bands, each well once by UNIQID", "operator named from the RRC wellbore, drilling permit and P-5 files, by API"],
                          null_columns=("operator",), versions=versions(spark, c, "bronze_scale_wells_tx")),
            registry_rows(prep_wells_nm(nm_columns(current(spark, c, "bronze_scale_wells_nm"))), "scale.wells_nm", "GeoJSON",
                          null_columns=("operator",), versions=versions(spark, c, "bronze_scale_wells_nm")),
            registry_rows(prep_pipelines_rrc(current(spark, c, "bronze_scale_pipelines_rrc")), "scale.pipelines_rrc", "GeoJSON",
                          fixes=["layer 13 in five bands and layer 14"], versions=versions(spark, c, "bronze_scale_pipelines_rrc")),
            registry_rows(prep_pipelines_eia(current(spark, c, "bronze_scale_pipelines_eia")), "scale.pipelines_eia", "GeoJSON",
                          versions=versions(spark, c, "bronze_scale_pipelines_eia")),
            registry_rows(prep_leases_blm(current(spark, c, "bronze_scale_leases_blm")), "scale.leases_blm", "GeoJSON",
                          fixes=["the Texas and New Mexico boxes, each lease once"], versions=versions(spark, c, "bronze_scale_leases_blm")),
            registry_rows(prep_leases_glo(current(spark, c, "bronze_scale_leases_glo")), "scale.leases_glo", "GeoJSON",
                          versions=versions(spark, c, "bronze_scale_leases_glo")),
            registry_rows(prep_surveys(current(spark, c, "bronze_scale_surveys")), "scale.surveys", "GeoJSON",
                          versions=versions(spark, c, "bronze_scale_surveys")),
            *[registry_rows(prep_overture(spark.read.table(overture_bronze(t)), t), f"scale.overture_{t}", "GeoParquet", source_crs="OGC:CRS84")
              for t in OVERTURE],
        ]  # fmt: skip
        return _union(rows)


def _declare_overture(type_, table, kind):
    rules = {"valid geometry": "st_isvalid(geom)", "has an id": "id IS NOT NULL"}
    rules["in Texas or New Mexico"] = IN_BOX if kind in ("point", "both") else BOUNDS_IN_BOX

    @dp.materialized_view(
        name=table,
        comment=f"Overture {type_} features of Texas and New Mexico, repaired (st_makevalid), GEOMETRY(4326), with the bins the screening joins on. Scale tier.",
    )
    @_expect(rules)
    def _silver():
        spark = SparkSession.getActiveSession()
        return silver_overture(spark.read.table(overture_bronze(type_)), type_)


_session = SparkSession.getActiveSession()
if _session is not None and is_scale(scale_of(_session)):
    declare()
