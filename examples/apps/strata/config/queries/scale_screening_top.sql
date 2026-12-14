-- The ten best cells of Loving and Ward (AOI-S), best first: the UC table function `scale_screened`. The area and the count are fixed here, so the query
-- takes no area from the client.
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
SELECT cell_id, county, state, west, south, east, north, classes_hit, wells, wells_active, wells_permitted, buildings, storage_tanks, pipeline_km, roads_km, powerline_km, blm_leases, glo_leases, rank
FROM IDENTIFIER(:strata_schema || '.scale_screened')('aoi_s', 10)
ORDER BY rank
