-- How much data each governed object holds: one row per table, volume or tile archive the demo uses. Precomputed by the scale_stats step
-- of the serving job (plain columns, so Lakehouse//RT can read it too).
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
SELECT
  act,
  asset_class,
  object,
  kind,
  bytes,
  `rows`,
  files,
  measured_at
FROM IDENTIFIER(:strata_schema || '.scale_stats')
ORDER BY asset_class, bytes DESC
