"""Bronze and silver of the EMIT methane plumes (`_emit.py`): the plume outlines of `raw/emit/` as GEOMETRY(4326), empty when EMIT was not landed.

Like the Overture roads, the `CH4PLMMETA` files are read by a GeoBrix function and not by `declare_ingest`, which reads one schema for a
folder, and these files do not share one. The lineage columns come from the land inventory row.
"""

from _bronze import fq
from _config import cfg, paths
from _emit import SOURCE, bronze_plumes, silver_plumes
from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


@dp.materialized_view(
    name="bronze_emit_plumes",
    comment=(
        "NASA EMIT L2B methane plume complexes of the basin as published (the CH4PLMMETA GeoJSON of each): the outline as WKB, JPL's "
        "rate estimate and wind, and the lineage of the land inventory row. Empty when no Earthdata secret was set and EMIT was not landed."
    ),
)
def bronze_emit_plumes():
    spark = SparkSession.getActiveSession()
    c = cfg(spark)
    inv = spark.read.table(fq(c, "inventory")).where(F.col("source") == SOURCE)
    return bronze_plumes(spark, f"{paths(spark)['raw_dir']}/{SOURCE}", inv)


@dp.materialized_view(
    name="silver_emit_plumes",
    comment=(
        "EMIT methane plume complexes as GEOMETRY(4326), repaired. emit_id is the scene and the plume (a plume id counts from 1 in each "
        "scene); max_conc_ppmm is the peak enhancement in ppm m; emission_rate_kg_hr is JPL's estimate, NULL where no wind matched."
    ),
)
def silver_emit_plumes():
    return silver_plumes(SparkSession.getActiveSession().read.table("bronze_emit_plumes"))
