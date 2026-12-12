-- Slope and disturbance over a preset AOI, read from the table aoi_raster_stats_preset (worked out once by the pipeline), so it answers at once.
-- Slope is a percent grade. The three statistics the step shows, in the order it shows them; any other metric of the table is left out.
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
--   aoi_name       STRING  the preset area: hero or escarpment
SELECT aoi_name, metric, value, unit
FROM IDENTIFIER(:strata_schema || '.aoi_raster_stats_preset')
WHERE aoi_name = :aoi_name
  AND metric IN ('slope_gt_10pct_acres', 'disturbed_acres', 'mean_slope_pct')
ORDER BY CASE metric
  WHEN 'slope_gt_10pct_acres' THEN 0
  WHEN 'disturbed_acres' THEN 1
  ELSE 2
END
