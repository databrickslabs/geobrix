-- The newest reading of every gauge from the pipeline's serving table: the dots of the basin and agent steps, which
-- show with no replay running. The app asks for it every 15 s, through its own route (the analytics route caches a
-- result for an hour). The schema comes from the server, not from the request.
SELECT
  gauge_id,
  ts,
  value,
  trend,
  st_x(geom) AS lon,
  st_y(geom) AS lat
FROM IDENTIFIER(:strata_schema || '.gauges_latest')
