-- The biggest single run of each pipeline step: its input, rows and time, and the cost where the billing table was readable (NULL, with
-- a reason, where it was not).
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
SELECT
  step,
  input_bytes,
  `rows`,
  seconds,
  dbu,
  cost_usd,
  cost_reason
FROM IDENTIFIER(:strata_schema || '.bigger_runs')
ORDER BY seconds DESC
