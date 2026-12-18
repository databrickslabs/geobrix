-- What the tooltip of an AOI-S change polygon says that the tile does not carry: the two flights it lies between and the metres to the nearest well. The tile
-- carries the same id, and the acres, the pad flag and the well flag.
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
SELECT id, first_year, last_year, nearest_well_m
FROM IDENTIFIER(:strata_schema || '.scale_change_polygons')
ORDER BY id
