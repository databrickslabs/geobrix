"""The `index_summary` query: the mean and the 10th and 90th percentiles of NDVI, SAVI and NBR over each focus area, per Enhanced
scene (notebook `03_focus_enhanced`, section 9, with `land/stats.py`).

The notebook reads each scene in a batch and takes the percentiles in Python (`stats.percentile_from_buckets`). A materialized
view cannot collect, so the same walk over the histogram buckets is written in SQL (`percentile_sql`). A host test runs it
against `stats.percentile_from_buckets`. The FILE column of `rasters` is read inside the query and never stored: each row holds
numbers only.
"""

SAVI_L = 0.5  # the soil factor of the soil-adjusted index
REFLECTANCE_SCALE = 10000.0  # the master COGs hold reflectance times this
# `gbx_rst_savi` adds its soil factor to the scaled sum, so it gets L x scale; its output is the reflectance SAVI divided by k.
SAVI_L_SCALED = SAVI_L * REFLECTANCE_SCALE
SAVI_K = (1.0 + SAVI_L) / (1.0 + SAVI_L_SCALED)
# Per index: histogram buckets, lower and upper bound of the output, and the factor from output to index.
# NDVI and NBR run from -1 to 1 in 200 buckets; SAVI from -(1 + L) to 1 + L on reflectance in 300, so every bucket is 0.01 wide.
HIST = {
    "ndvi": (200, -1.0, 1.0, 1.0),
    "savi": (300, -(1.0 + SAVI_L) / SAVI_K, (1.0 + SAVI_L) / SAVI_K, SAVI_K),
    "nbr": (200, -1.0, 1.0, 1.0),
}
# One scene to a task, as far as the count allows: a range partitioning by the scene id (land/fanout.py's rule: a hash of a few dozen
# ids lands two scenes in one task, and Serverless keeps a repartition by a column).
INDEX_TASKS = 64


def percentile_sql(counts, q, lo, hi, total=None):
    """The SQL expression of the `q` quantile of `counts` (an `array<double>` expression) binned into equal buckets across
    `[lo, hi]` (SQL expressions): the walk of `stats.percentile_from_buckets`. NULL when the counts sum to nothing."""
    total = total or f"aggregate({counts}, CAST(0 AS DOUBLE), (a, x) -> a + x)"
    target = f"({q} * {total})"
    step = (
        f"(acc, i) -> CASE WHEN acc.val IS NULL AND {counts}[i] > 0 AND acc.seen + {counts}[i] >= {target} "
        f"THEN named_struct('seen', acc.seen + {counts}[i], "
        f"'val', {lo} + (i + ({target} - acc.seen) / {counts}[i]) * (({hi} - {lo}) / size({counts}))) "
        f"ELSE named_struct('seen', acc.seen + {counts}[i], 'val', acc.val) END"
    )
    return (
        f"CASE WHEN {total} > 0 THEN aggregate(sequence(0, size({counts}) - 1), "
        f"named_struct('seen', CAST(0 AS DOUBLE), 'val', CAST(NULL AS DOUBLE)), {step}, acc -> coalesce(acc.val, {hi})) END"
    )


def summary_sql(rasters, aois="aois", map_res_m=80.0, tasks=INDEX_TASKS):
    """The query: one row per Enhanced Sentinel-2 scene of a focus area and index, with the columns of the notebook table."""
    n_ndvi, lo_ndvi, hi_ndvi, k_ndvi = HIST["ndvi"]
    n_savi, lo_savi, hi_savi, k_savi = HIST["savi"]
    n_nbr, lo_nbr, hi_nbr, k_nbr = HIST["nbr"]

    def measures(name, n, lo, hi):
        """The four raster values of one index, one plain column each."""
        return (
            f"gbx_rst_avg({name})[0] AS {name}_avg, "
            f"gbx_rst_histogram({name}, {n}, {lo!r}, {hi!r}, false)['band_1'] AS {name}_hist, "
            f"gbx_rst_pixelcount({name})[0] AS {name}_px, "
            f"CAST(gbx_rst_width({name}) AS BIGINT) * gbx_rst_height({name}) AS {name}_total"
        )

    def unpivot(name, lo, hi, k):
        """One row of the stack: the index name, its plain columns, and its scale and bounds as literals."""
        return (
            f"'{name}', {name}_avg, {name}_hist, {name}_px, {name}_total, "
            f"CAST({k!r} AS DOUBLE), CAST({lo!r} AS DOUBLE), CAST({hi!r} AS DOUBLE)"
        )

    counts = "counts_d"
    return f"""
WITH work AS (
  SELECT /*+ REPARTITION_BY_RANGE({tasks}, asset_id) */
         r.asset_id, r.aoi_id, r.acquired_date, r.bands, r.file, st_asbinary(a.geom) AS focus_wkb,
         100.0 * st_area(st_intersection(r.footprint, a.geom)) / st_area(a.geom) AS focus_cover
  FROM {rasters} r JOIN {aois} a ON a.aoi_id = r.aoi_id AND a.kind = 'focus'
  WHERE r.product = 's2_l2a' AND r.tier = 'enhanced'
),
reads AS (
  SELECT asset_id, aoi_id, acquired_date, focus_cover,
         array_position(bands, 'B04') AS red, array_position(bands, 'B08') AS nir, array_position(bands, 'B12') AS swir,
         gbx_rst_fromfile(file, 'GTiff', focus_wkb, 'EPSG:4326', {map_res_m!r}) AS tile
  FROM work
),
indexed AS (
  SELECT asset_id, aoi_id, acquired_date, focus_cover,
         gbx_rst_ndvi(tile, red, nir) AS ndvi, gbx_rst_savi(tile, red, nir, {SAVI_L_SCALED!r}) AS savi,
         gbx_rst_nbr(tile, nir, swir) AS nbr
  FROM reads
),
measured AS (
  -- every raster value is computed here, one plain column each: Spark refuses a SQL function inside the stack() generator
  SELECT asset_id, aoi_id, acquired_date, focus_cover,
         {measures("ndvi", n_ndvi, lo_ndvi, hi_ndvi)},
         {measures("savi", n_savi, lo_savi, hi_savi)},
         {measures("nbr", n_nbr, lo_nbr, hi_nbr)}
  FROM indexed
),
unpivoted AS (
  SELECT asset_id, aoi_id, acquired_date, focus_cover,
         stack(3,
           {unpivot("ndvi", lo_ndvi, hi_ndvi, k_ndvi)},
           {unpivot("savi", lo_savi, hi_savi, k_savi)},
           {unpivot("nbr", lo_nbr, hi_nbr, k_nbr)}
         ) AS (index_name, mean, counts, valid_px, total_px, k, lo, hi)
  FROM measured
),
bucketed AS (
  SELECT *, transform(counts, x -> CAST(x AS DOUBLE)) AS {counts} FROM unpivoted
)
SELECT asset_id, aoi_id, CAST(acquired_date AS DATE) AS date, index_name AS `index`,
       round(if(isnan(mean), CAST(NULL AS DOUBLE), mean) * k, 4) AS mean,
       round({percentile_sql(counts, 0.10, "lo", "hi")} * k, 4) AS p10,
       round({percentile_sql(counts, 0.90, "lo", "hi")} * k, 4) AS p90,
       CASE WHEN total_px > 0 THEN round(100.0 * valid_px / total_px, 1) END AS valid_pct,
       round(focus_cover, 1) AS focus_cover_pct
FROM bucketed
"""
