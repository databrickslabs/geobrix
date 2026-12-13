-- What the demo's jobs and pipelines have been billed, from the billing tables: one line for each job, each pipeline, the scale tag and a
-- total. Precomputed by the scale_stats step of the serving job; plain columns, so Lakehouse//RT can read it too. All columns are
-- selected: a column the job adds shows up in the app without a change here.
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
SELECT *
FROM IDENTIFIER(:strata_schema || '.scale_cost')
