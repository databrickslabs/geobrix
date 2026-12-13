-- The totals of scale_stats per act and asset class, and an `all` row for each act and for everything.
-- Precomputed by the scale_stats step of the serving job; plain columns, so Lakehouse//RT can read it too. All columns are selected: a
-- column the job adds shows up in the app without a change here.
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
SELECT *
FROM IDENTIFIER(:strata_schema || '.scale_summary')
