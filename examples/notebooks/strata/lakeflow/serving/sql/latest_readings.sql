-- latest_readings(aoi_wkt): the newest reading of each stream gauge inside an area, from the telemetry pipeline's `gauges_latest`.
-- A Unity Catalog SQL table function. A lookup over a small table, so Lakehouse//RT runs it. A NULL or empty area gives every gauge.
CREATE OR REPLACE FUNCTION {{function}}(
  aoi_wkt STRING COMMENT 'The area as WKT in EPSG:4326, longitude first. NULL or empty for every gauge.'
)
RETURNS TABLE (gauge_id STRING, ts TIMESTAMP, value DOUBLE, trend STRING, lon DOUBLE, lat DOUBLE)
COMMENT 'The newest reading of each stream gauge inside an area of interest: gauge_id, ts (when the reading was sent), value, trend (rising, falling or flat over the last 24 hours of gauge time; NULL with fewer than two readings) and the gauge position. aoi_wkt is a WKT polygon in EPSG:4326; NULL or empty returns every gauge. A WKT that does not parse returns no rows. Runs on Lakehouse//RT. Example: SELECT * FROM latest_readings(''POLYGON((-104.4 32.0, -104.0 32.0, -104.0 32.5, -104.4 32.5, -104.4 32.0))'')'
RETURN
SELECT g.gauge_id, g.ts, g.value, g.trend, {{st_x}}(g.geom) AS lon, {{st_y}}(g.geom) AS lat
FROM {{gauges}} g
WHERE latest_readings.aoi_wkt IS NULL OR trim(latest_readings.aoi_wkt) = ''
   OR {{st_intersects}}(g.geom, {{aoi_geom}})
ORDER BY g.gauge_id
