"""Reference tables over the files `land` staged: `aois` (the named areas), `wells` and `population_bg`.

Each is a materialized view of a Parquet file, so a run that stages nothing new rebuilds nothing different. The areas are the
focus areas of `_config`, every Texas county, the Texas outline and the fire perimeter (notebooks `01_smokehouse_creek` and
`03_focus_enhanced`). `register_gbx` is not needed here: these flows call no `gbx_*` function.
"""

from _config import (
    FIRE_AOI_ID,
    FIRE_STATE,
    FIRE_YEAR,
    FOCUS_AREAS,
    STATE_AOI_ID,
    block_groups_path,
    cfg,
    counties_path,
    fire_path,
    raw_dir,
    state_path,
    wells_path,
)
from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

AOI_COLUMNS = ["aoi_id", "name", "kind", "geom", "description"]


def _geom(column="geom_wkb"):
    return F.expr(f"st_setsrid(st_geomfromwkb({column}), 4326)")


@dp.materialized_view(
    name="aois",
    comment="Named areas: the fire perimeter, the focus areas, every Texas county and the Texas outline.",
)
def aois():
    from shapely.geometry import box

    spark = SparkSession.getActiveSession()
    raw = raw_dir(cfg(spark))
    focus = spark.createDataFrame(
        [(key, a["name"], "focus", bytearray(box(*a["bbox"]).wkb), a["description"]) for key, a in FOCUS_AREAS.items()],
        "aoi_id string, name string, kind string, geom_wkb binary, description string",
    )
    counties = spark.read.parquet(counties_path(raw)).select(
        F.concat(F.lit("county_"), F.col("geoid")).alias("aoi_id"),
        F.col("name"),
        F.lit("county").alias("kind"),
        F.col("geom_wkb"),
        F.concat(F.col("name"), F.lit(" County, Texas")).alias("description"),
    )
    state = spark.read.parquet(state_path(raw)).select(
        F.lit(STATE_AOI_ID).alias("aoi_id"),
        F.lit("Texas").alias("name"),
        F.lit("state").alias("kind"),
        F.col("geom_wkb"),
        F.lit("State of Texas: the union of its county polygons (TIGER cartographic boundary files)").alias(
            "description"
        ),
    )
    fire = spark.read.parquet(fire_path(raw)).select(
        F.lit(FIRE_AOI_ID).alias("aoi_id"),
        F.lit("Smokehouse Creek fire").alias("name"),
        F.lit("fire").alias("kind"),
        F.col("geom_wkb"),
        F.lit(f"Latest NIFC WFIGS perimeter of the {FIRE_YEAR} Smokehouse Creek fire in {FIRE_STATE}").alias(
            "description"
        ),
    )
    return (
        fire.unionByName(focus)
        .unionByName(counties)
        .unionByName(state)
        .select("aoi_id", "name", "kind", _geom().alias("geom"), "description")
        .select(*AOI_COLUMNS)
    )


@dp.materialized_view(
    name="wells",
    comment=(
        "Texas oil and gas well surface locations from the University Lands (University of Texas System) WellSHL layer. "
        "One row per well record; the layer does not hold every well on record."
    ),
)
def wells():
    spark = SparkSession.getActiveSession()
    raw = raw_dir(cfg(spark))
    return spark.read.parquet(wells_path(raw)).select(
        "api",
        "operator",
        "status",
        "type",
        "spud_date",
        "county",
        F.expr("st_setsrid(st_point(lon, lat), 4326)").alias("geom"),
    )


@dp.materialized_view(
    name="population_bg",
    comment=(
        "Population of each census block group in the counties that meet a focus area: the 2020 census count "
        "(the TIGER2020 block counts summed to block groups) with the block group outline."
    ),
)
def population_bg():
    spark = SparkSession.getActiveSession()
    raw = raw_dir(cfg(spark))
    return spark.read.parquet(block_groups_path(raw)).select("geoid", "population", _geom().alias("geom"))
