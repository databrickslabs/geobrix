-- Raster statistics over the hero AOI: elevation, slope and area, from the aoi_raster_stats SQL function.
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
--   aoi_wkt        STRING  the AOI polygon, WKT in EPSG:4326
SELECT metric, value, unit
FROM IDENTIFIER(:strata_schema || '.aoi_raster_stats')(:aoi_wkt)
