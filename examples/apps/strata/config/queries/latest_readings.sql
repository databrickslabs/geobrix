-- The newest reading of every gauge that has one in the last hour, straight from the Zerobus table, so a dot lights
-- when its record lands and not when the pipeline next runs. `ts` is the time the producer sent the record.
-- The app asks every 2 s in the telemetry act, on the SQL warehouse (the payload is a VARIANT), through its own route:
-- the analytics route caches a result for an hour. This query reads telemetry_raw alone, so the dots show whether or not
-- the pipeline has built gauges_latest. The trend is a second query (gauges_latest_dots), and the app merges the two.
-- The schema comes from the server, not from the request.
WITH newest AS (
  SELECT
    gauge_id,
    max(ts) AS ts,
    max_by(payload:value::double, ts) AS value,
    max_by(payload:lon::double, ts) AS lon,
    max_by(payload:lat::double, ts) AS lat,
    max_by(payload:site_name::string, ts) AS site_name
  FROM IDENTIFIER(:strata_schema || '.telemetry_raw')
  WHERE ts >= current_timestamp() - INTERVAL 1 HOUR
  GROUP BY gauge_id
)
SELECT gauge_id, ts, value, lon, lat, site_name
FROM newest
