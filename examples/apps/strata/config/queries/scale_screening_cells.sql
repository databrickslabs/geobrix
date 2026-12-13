-- Every screened cell of the basin footprint (one row for each 0.04 degree square) with the counts the map colours and the tooltip says. A cell's id is
-- c<i>_<j> and its box is i and j times the cell size in `scale_screening_run.cell_deg`, so no geometry is carried. Lengths are rounded to the kilometre.
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
SELECT i, j, county, state, classes_hit, wells, wells_active, buildings, storage_tanks, round(pipeline_km) AS pipeline_km, round(roads_km) AS roads_km
FROM IDENTIFIER(:strata_schema || '.scale_screening')
ORDER BY i, j
