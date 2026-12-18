-- The new disturbance of each preset lease since the older NAIP flight: acres, new pads, and the pads with no well record within 100 m. One row per lease.
-- Precomputed by the change task of the tiles job; plain columns, so Lakehouse//RT can read it too. All columns are selected.
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
SELECT *
FROM IDENTIFIER(:strata_schema || '.change_summary')
