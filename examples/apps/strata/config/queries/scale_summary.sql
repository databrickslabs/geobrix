-- The totals of scale_stats per act and asset class: what is "in play" in an act.
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
SELECT
  act,
  asset_class,
  bytes,
  `rows`,
  files,
  objects
FROM IDENTIFIER(:strata_schema || '.scale_summary')
ORDER BY act, bytes DESC
