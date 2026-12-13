-- What the map's tooltip says about a change polygon that the tile does not carry: the two flights it lies between and the metres to the
-- nearest well. The tile carries the same id. Every column but the geometry (the tiles hold that); one row per polygon.
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
SELECT id, acres, ndvi_drop, first_year, last_year, nearest_well_m, has_well_100m, is_pad, window_name
FROM IDENTIFIER(:strata_schema || '.change_polygons')
ORDER BY id
