-- The line 1 km from the outline of the strongest plume, as GeoJSON (the metres of UTM zone 13N, back to lon/lat).
-- optional-table: emit_plumes
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
SELECT emit_id, st_asgeojson(st_transform(st_buffer(st_transform(geometry, 26913), 1000), 4326)) AS ring
FROM IDENTIFIER(:strata_schema || '.emit_plumes')
ORDER BY max_conc_ppmm DESC
LIMIT 1
