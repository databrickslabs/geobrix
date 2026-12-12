-- The five newest readings as they landed in telemetry_raw, with two paths into the VARIANT payload. The producer writes
-- ingested_at; a row without one is ordered by ts.
-- The colon reaches into the payload and ::type reads the value as that type; there is no schema to define first.
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
-- strata:snippet payload-paths
SELECT
  gauge_id,
  ingested_at,
  payload,
  payload:value::double AS value,
  payload:site_name::string AS site
FROM IDENTIFIER(:strata_schema || '.telemetry_raw')
ORDER BY coalesce(ingested_at, ts) DESC
LIMIT 5
-- strata:end
