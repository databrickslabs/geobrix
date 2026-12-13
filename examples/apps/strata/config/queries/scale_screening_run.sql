-- The last basin screening run: how many areas, over how much input, in how many seconds, on which warehouse. One row.
-- Written by the scale_screening task; plain columns, so Lakehouse//RT can read it too. All columns are selected.
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
SELECT *
FROM IDENTIFIER(:strata_schema || '.scale_screening_run')
