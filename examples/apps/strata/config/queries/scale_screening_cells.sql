-- Every screened cell of the basin footprint (one row for each 0.04 degree square) with the counts the map colours, the tooltip says and the eight classes of asset are read from (`classes_hit` is one point for each). A cell's id is
-- c<i>_<j> and its box is i and j times the cell size in `scale_screening_run.cell_deg`, so no geometry is carried. Lengths are rounded up to the kilometre, so a cell with any road, pipeline or power line never reads 0 (the classes are read from them).
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
SELECT i, j, county, state, classes_hit, wells_active, wells_permitted, buildings, storage_tanks, CAST(ceil(pipeline_km) AS INT) AS pipeline_km,
       CAST(ceil(roads_km) AS INT) AS roads_km, CAST(ceil(powerline_km) AS INT) AS powerline_km, blm_leases + glo_leases AS leases
FROM IDENTIFIER(:strata_schema || '.scale_screening')
ORDER BY i, j
