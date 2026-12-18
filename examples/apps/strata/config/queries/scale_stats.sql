-- How much data each governed object holds: one row per table, volume or tile archive the demo uses (bytes, rows, files, and the pixels of a raster and the tiles of a tile archive where the table counts them).
-- Precomputed by the scale_stats step of the serving job; plain columns, so Lakehouse//RT can read it too. All columns are selected: a
-- column the job adds shows up in the app without a change here.
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
SELECT *
FROM IDENTIFIER(:strata_schema || '.scale_stats')
