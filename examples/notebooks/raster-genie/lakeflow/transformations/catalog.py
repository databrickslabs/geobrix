"""What the `rasters` table holds, as two materialized views: `coverage` (notebook `01_smokehouse_creek`, section 6) and
`index_summary` (notebook `03_focus_enhanced`, section 9).

`rasters` is written by the land task, with its FILE column. Neither view stores that column: `coverage` selects the footprints
and numbers, and `index_summary` reads each scene's file inside its query (`_index.summary_sql`) and keeps only the statistics.
`register_gbx` runs inside the dataset function that calls `gbx_*` functions, never at import.
"""

from _config import MAP_RES_M, cfg, qualified, register_gbx
from _index import summary_sql
from pyspark import pipelines as dp
from pyspark.sql import SparkSession


@dp.materialized_view(
    name="coverage",
    comment=(
        "What raster data we hold: one row per product, tier and area, with the best resolution, date range, "
        "asset count and mean valid percent."
    ),
)
def coverage():
    spark = SparkSession.getActiveSession()
    rasters = qualified(cfg(spark), "rasters")
    return spark.sql(
        f"""
        SELECT r.product, r.tier, a.aoi_id, a.name AS aoi_name, a.kind AS aoi_kind,
               min(r.resolution_m) AS best_resolution_m,
               min(r.acquired_date) AS first_date,
               max(r.acquired_date) AS last_date,
               count(*) AS assets,
               round(avg(r.valid_pct), 1) AS mean_valid_pct
        FROM {rasters} r
        JOIN aois a ON st_intersects(r.footprint, a.geom)
        GROUP BY r.product, r.tier, a.aoi_id, a.name, a.kind
        """
    )


@dp.materialized_view(
    name="index_summary",
    comment=(
        "Per scene, focus area and index: the mean and the 10th and 90th percentiles of NDVI, SAVI and NBR over the focus area, "
        "computed from the Enhanced Sentinel-2 COGs at the map resolution. SAVI is taken on reflectance with a soil factor of 0.5. "
        "Percentiles count only values in the index range: -1 to 1, and -1.5 to 1.5 for SAVI."
    ),
)
def index_summary():
    spark = SparkSession.getActiveSession()
    register_gbx(spark)
    return spark.sql(summary_sql(qualified(cfg(spark), "rasters"), map_res_m=MAP_RES_M))
