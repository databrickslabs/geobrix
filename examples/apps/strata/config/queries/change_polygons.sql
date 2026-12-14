-- What the map's tooltip says about a change polygon that the tile does not carry: the two flights it lies between and the metres to the
-- nearest well. The tile carries the same id. The columns the tooltip reads, no geometry (the tiles hold that); one row per polygon, both leases'.
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
SELECT id, acres, first_year, last_year, nearest_well_m, has_well_100m, is_pad
FROM IDENTIFIER(:strata_schema || '.change_polygons')
ORDER BY id
