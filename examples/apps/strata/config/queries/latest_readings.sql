-- The newest reading of every gauge that has one in the last hour, straight from the Zerobus table, so a dot lights
-- when its record lands and not when the pipeline next runs. `ts` is the time the producer sent the record.
-- The app asks every 2 s in the telemetry act, on the SQL warehouse (the payload is a VARIANT), through its own route:
-- the analytics route caches a result for an hour. `trend` comes from the serving table and is null until the
-- pipeline has seen the gauge. The schema comes from the server, not from the request.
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
SELECT n.gauge_id, n.ts, n.value, g.trend, n.lon, n.lat, n.site_name
FROM newest n
LEFT JOIN IDENTIFIER(:strata_schema || '.gauges_latest') g ON g.gauge_id = n.gauge_id
