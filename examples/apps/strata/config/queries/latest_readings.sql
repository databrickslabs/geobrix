-- The newest reading of every gauge, for the live dots on the map. The app asks for it every 2 seconds, on Lakehouse//RT,
-- through its own route: the analytics route caches a result, and a live dot must not be an hour old.
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
SELECT
  gauge_id,
  ts,
  value,
  trend,
  st_x(geom) AS lon,
  st_y(geom) AS lat
FROM IDENTIFIER(:strata_schema || '.gauges_latest')
