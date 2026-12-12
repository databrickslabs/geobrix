-- Slope and disturbance over the hero AOI, from the aoi_raster_stats SQL function. Slope is a percent grade.
-- The three statistics the step shows, in the order it shows them; any other metric the function returns is left out.
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
--   aoi_wkt        STRING  the AOI polygon, WKT in EPSG:4326
SELECT metric, value, unit
FROM IDENTIFIER(:strata_schema || '.aoi_raster_stats')(:aoi_wkt)
WHERE metric IN ('slope_gt_10pct_acres', 'disturbed_acres', 'mean_slope_pct')
ORDER BY CASE metric
  WHEN 'slope_gt_10pct_acres' THEN 0
  WHEN 'disturbed_acres' THEN 1
  ELSE 2
END
