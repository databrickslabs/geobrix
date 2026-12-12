-- The asset registry: one row per vector source, with its format, CRS and vertex statistics.
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
SELECT
  asset_id,
  layer,
  format,
  source_crs,
  source_srid,
  `rows`,
  vertices_p50,
  vertices_p95,
  vertices_max,
  parts_max,
  invalid_rows,
  fixes,
  version,
  refreshed_at
FROM IDENTIFIER(:strata_schema || '.assets')
ORDER BY vertices_max DESC
