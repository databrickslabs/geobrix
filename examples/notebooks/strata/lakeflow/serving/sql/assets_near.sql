-- assets_near(lon, lat, radius_m): the wells within a distance of a point, nearest first. A Unity Catalog SQL table function.
-- It is a lookup, so Lakehouse//RT runs it: H3 cells first (the cells within reach of the point, from the clustered `wells_h3`
-- table), then the exact distance on the sphere for the wells in those cells. No buffer, no simplification, no tessellation.
-- Cells are resolution 9 (edge about 174 m, centres about 301 m apart). The ring is wide enough that every cell the circle
-- touches is in it: a cell at ring k has its centre at least 261 m * k from the middle cell's centre, and the circle can reach a
-- cell whose centre is up to the radius plus 2 edges (350 m) away, so k = ceil((radius + 400) / 250).
CREATE OR REPLACE FUNCTION {{function}}(
  lon DOUBLE COMMENT 'Longitude of the point, EPSG:4326',
  lat DOUBLE COMMENT 'Latitude of the point, EPSG:4326',
  radius_m DOUBLE COMMENT 'Search radius in metres. Values above 15000 are read as 15000.'
)
RETURNS TABLE (asset_class STRING, asset_id STRING, state STRING, operator STRING, status STRING, well_type STRING, lon DOUBLE, lat DOUBLE, distance_m DOUBLE)
COMMENT 'The assets within radius_m metres of a point, nearest first, at most 500. Today the assets are wells (asset_class well) from Texas and New Mexico, with state, operator, status and well_type. distance_m is the distance on the sphere in metres. A NULL point or radius gives no rows. Runs on Lakehouse//RT: H3 cells narrow the search, then st_distancesphere decides. Example: SELECT * FROM assets_near(-103.65, 31.98, 500)'
RETURN
WITH p AS (
  SELECT {{st_point}}(assets_near.lon, assets_near.lat, 4326) AS pt,
         {{h3_longlatash3}}(assets_near.lon, assets_near.lat, 9) AS cell,
         least(greatest(assets_near.radius_m, 0.0), 15000.0) AS r_m
),
cells AS (
  SELECT explode({{h3_kring}}(cell, CAST(ceil((r_m + 400.0) / 250.0) AS INT))) AS c FROM p
),
near AS (
  SELECT w.well_id, w.state, w.operator, w.status, w.well_type, w.geom, {{st_distancesphere}}(w.geom, p.pt) AS distance_m, p.r_m
  FROM {{wells_h3}} w JOIN cells ON w.h3 = cells.c CROSS JOIN p
)
SELECT 'well' AS asset_class, well_id AS asset_id, state, operator, status, well_type,
       {{st_x}}(geom) AS lon, {{st_y}}(geom) AS lat, distance_m
FROM near
WHERE distance_m <= r_m
ORDER BY distance_m
LIMIT 500
