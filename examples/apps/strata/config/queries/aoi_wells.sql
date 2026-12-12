-- The wells inside the AOI, for the points deck.gl draws over the tiles.
-- The WKT carries no SRID, so it is given: wells.geom is 4326 and st_intersects refuses two different SRIDs.
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
--   aoi_wkt        STRING  the AOI polygon, WKT in EPSG:4326
SELECT
  well_id,
  operator,
  state,
  status,
  year(spud_date) AS spud_year,
  st_x(geom) AS lon,
  st_y(geom) AS lat
FROM IDENTIFIER(:strata_schema || '.wells')
WHERE st_intersects(geom, st_geomfromwkt(:aoi_wkt, 4326))
LIMIT 5000
