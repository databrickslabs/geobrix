-- The biggest single run of each pipeline step: its input, rows and time, and its cost where the billing table had a record (NULL where it had none).
-- Precomputed by the scale_stats step of the serving job; plain columns, so Lakehouse//RT can read it too. All columns are selected: a
-- column the job adds shows up in the app without a change here.
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
SELECT *
FROM IDENTIFIER(:strata_schema || '.bigger_runs')
