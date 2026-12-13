-- scale_screening: every lease-sized cell of the basin footprint, screened against the scale tier's vectors in one statement.
-- `serving/scale_screening.py` fills the double-brace names (product functions and tables for a SQL warehouse, stand-ins for a host
-- test) and runs it as one CREATE OR REPLACE TABLE on the warehouse, timed.
--
-- The cells: a grid of {{step}} degrees (0.04: about 3.8 by 4.4 km, the size of the hero lease) over the seven counties of `scale_aoi`.
-- A cell is kept when it meets a county, and belongs to the county that holds its centre (else the first by name that it meets).
--
-- How it joins (no geometry test where a number does):
--   points (wells, buildings, tanks, places): the cell is `floor(x / step), floor(y / step)` of the point, an equi-join;
--   lines and polygons (pipelines, roads, power lines, leases, survey abstracts): the bounds of the feature give the cells it can
--   meet (clipped to the footprint), an equi-join, then `st_intersects` and the clipped length or area on the equal-area CRS 5070.
--   Overlapping leases are dissolved in each cell before the area is measured, so no ground counts twice.
WITH
counties AS (
  SELECT name, state, in_aoi_s, xmin, ymin, xmax, ymax, geom FROM {{aoi}} WHERE kind = 'county'
),
ext AS (
  SELECT CAST(floor(min(xmin) / {{step}}) AS INT) AS i0, CAST(floor(max(xmax) / {{step}}) AS INT) AS i1,
         CAST(floor(min(ymin) / {{step}}) AS INT) AS j0, CAST(floor(max(ymax) / {{step}}) AS INT) AS j1
  FROM counties
),
grid AS (
  SELECT i, j, {{st_geomfromtext}}(concat(
           'POLYGON((', CAST(round(i * {{step}}, 6) AS STRING), ' ', CAST(round(j * {{step}}, 6) AS STRING), ', ',
           CAST(round((i + 1) * {{step}}, 6) AS STRING), ' ', CAST(round(j * {{step}}, 6) AS STRING), ', ',
           CAST(round((i + 1) * {{step}}, 6) AS STRING), ' ', CAST(round((j + 1) * {{step}}, 6) AS STRING), ', ',
           CAST(round(i * {{step}}, 6) AS STRING), ' ', CAST(round((j + 1) * {{step}}, 6) AS STRING), ', ',
           CAST(round(i * {{step}}, 6) AS STRING), ' ', CAST(round(j * {{step}}, 6) AS STRING), '))'), 4326) AS g
  FROM ext
  LATERAL VIEW explode(sequence(i0, i1)) a AS i
  LATERAL VIEW explode(sequence(j0, j1)) b AS j
),
cell_county AS (
  SELECT g.i, g.j,
         max(struct(
           CASE WHEN {{st_contains}}(c.geom, {{st_point}}((g.i + 0.5) * {{step}}, (g.j + 0.5) * {{step}}, 4326)) THEN 1 ELSE 0 END AS holds,
           c.name AS name, c.state AS state, c.in_aoi_s AS in_aoi_s)) AS c
  FROM grid g JOIN counties c
    ON g.i BETWEEN CAST(floor(c.xmin / {{step}}) AS INT) AND CAST(floor(c.xmax / {{step}}) AS INT)
   AND g.j BETWEEN CAST(floor(c.ymin / {{step}}) AS INT) AND CAST(floor(c.ymax / {{step}}) AS INT)
  WHERE {{st_intersects}}(g.g, c.geom)
  GROUP BY g.i, g.j
),
cells AS (
  SELECT cc.i, cc.j, cc.c.name AS county, cc.c.state AS state, cc.c.in_aoi_s AS in_aoi_s, g.g
  FROM cell_county cc JOIN grid g ON g.i = cc.i AND g.j = cc.j
),
-- points: binned by arithmetic
w AS (
  SELECT CAST(floor(x / {{step}}) AS INT) AS i, CAST(floor(y / {{step}}) AS INT) AS j, count(*) AS wells,
         count_if(status = 'Active') AS wells_active, count_if(status = 'Permitted') AS wells_permitted,
         count_if(status = 'Plugged') AS wells_plugged, count_if(state = 'TX') AS wells_tx, count_if(state = 'NM') AS wells_nm
  FROM {{wells}} CROSS JOIN ext
  WHERE floor(x / {{step}}) BETWEEN ext.i0 AND ext.i1 AND floor(y / {{step}}) BETWEEN ext.j0 AND ext.j1
  GROUP BY 1, 2
),
b AS (
  SELECT CAST(floor(x / {{step}}) AS INT) AS i, CAST(floor(y / {{step}}) AS INT) AS j, count(*) AS buildings
  FROM {{buildings}} CROSS JOIN ext
  WHERE floor(x / {{step}}) BETWEEN ext.i0 AND ext.i1 AND floor(y / {{step}}) BETWEEN ext.j0 AND ext.j1
  GROUP BY 1, 2
),
t AS (
  SELECT CAST(floor(x / {{step}}) AS INT) AS i, CAST(floor(y / {{step}}) AS INT) AS j, count(*) AS storage_tanks
  FROM {{infrastructure}} CROSS JOIN ext
  WHERE class = 'storage_tank' AND floor(x / {{step}}) BETWEEN ext.i0 AND ext.i1 AND floor(y / {{step}}) BETWEEN ext.j0 AND ext.j1
  GROUP BY 1, 2
),
pc AS (
  SELECT CAST(floor(x / {{step}}) AS INT) AS i, CAST(floor(y / {{step}}) AS INT) AS j, count(*) AS places
  FROM {{places}} CROSS JOIN ext
  WHERE floor(x / {{step}}) BETWEEN ext.i0 AND ext.i1 AND floor(y / {{step}}) BETWEEN ext.j0 AND ext.j1
  GROUP BY 1, 2
),
-- lines and polygons: each feature in the cells its bounds cover, inside the footprint's cells
lines AS (
  SELECT 'pipeline' AS layer, feature_id, geom, xmin, ymin, xmax, ymax FROM {{pipelines}}
  UNION ALL SELECT 'road', id, geom, xmin, ymin, xmax, ymax FROM {{roads}} WHERE subtype = 'road'
  UNION ALL SELECT 'power', id, geom, xmin, ymin, xmax, ymax FROM {{infrastructure}} WHERE class IN ('power_line', 'minor_line')
  -- a lease whose polygon is over ten times the acres it states is a placeholder shape (two federal leases of 640 acres carry the whole of
  -- Pecos County, 3 million acres): it is left out, so it does not paint every cell of a county as leased
  UNION ALL SELECT 'lease_' || lower(source), feature_id, geom, xmin, ymin, xmax, ymax FROM {{leases}}
    WHERE NOT coalesce(lease_acres > 0 AND {{st_area}}({{st_transform}}(geom, 5070)) / 4046.8564224 > 10 * lease_acres, false)
  UNION ALL SELECT 'survey', feature_id, geom, xmin, ymin, xmax, ymax FROM {{surveys}}
),
binned AS (
  SELECT l.layer, l.feature_id, l.geom, i, j
  FROM lines l CROSS JOIN ext
  LATERAL VIEW explode(sequence(greatest(CAST(floor(l.xmin / {{step}}) AS INT), ext.i0),
                                greatest(greatest(CAST(floor(l.xmin / {{step}}) AS INT), ext.i0), least(CAST(floor(l.xmax / {{step}}) AS INT), ext.i1)))) a AS i
  LATERAL VIEW explode(sequence(greatest(CAST(floor(l.ymin / {{step}}) AS INT), ext.j0),
                                greatest(greatest(CAST(floor(l.ymin / {{step}}) AS INT), ext.j0), least(CAST(floor(l.ymax / {{step}}) AS INT), ext.j1)))) b AS j
  WHERE l.xmax >= ext.i0 * {{step}} AND l.xmin <= (ext.i1 + 1) * {{step}} AND l.ymax >= ext.j0 * {{step}} AND l.ymin <= (ext.j1 + 1) * {{step}}
),
hits AS (
  SELECT e.layer, e.feature_id, e.i, e.j, {{st_intersection}}(e.geom, c.g) AS piece
  FROM binned e JOIN cells c ON c.i = e.i AND c.j = e.j
  WHERE {{st_intersects}}(e.geom, c.g)
),
line_n AS (
  SELECT i, j,
         coalesce(sum(CASE WHEN layer = 'pipeline' THEN {{st_length}}({{st_transform}}(piece, 5070)) END), 0.0) / 1000.0 AS pipeline_km,
         count(DISTINCT CASE WHEN layer = 'pipeline' THEN feature_id END) AS pipelines,
         coalesce(sum(CASE WHEN layer = 'road' THEN {{st_length}}({{st_transform}}(piece, 5070)) END), 0.0) / 1000.0 AS roads_km,
         coalesce(sum(CASE WHEN layer = 'power' THEN {{st_length}}({{st_transform}}(piece, 5070)) END), 0.0) / 1000.0 AS powerline_km,
         count(DISTINCT CASE WHEN layer = 'lease_blm' THEN feature_id END) AS blm_leases,
         count(DISTINCT CASE WHEN layer = 'lease_glo' THEN feature_id END) AS glo_leases,
         count(DISTINCT CASE WHEN layer = 'survey' THEN feature_id END) AS survey_abstracts
  FROM hits
  GROUP BY i, j
),
lease_area AS (
  SELECT i, j,
         coalesce(max(CASE WHEN layer = 'lease_blm' THEN a END), 0.0) AS blm_lease_acres,
         coalesce(max(CASE WHEN layer = 'lease_glo' THEN a END), 0.0) AS glo_lease_acres
  FROM (
    SELECT i, j, layer, {{st_area}}({{st_transform}}({{st_union_agg}}(piece), 5070)) / 4046.8564224 AS a
    FROM hits WHERE layer IN ('lease_blm', 'lease_glo')
    GROUP BY i, j, layer
  )
  GROUP BY i, j
),
scored AS (
  SELECT c.i, c.j, c.county, c.state, c.in_aoi_s, c.g,
         coalesce(w.wells, 0) AS wells, coalesce(w.wells_active, 0) AS wells_active, coalesce(w.wells_permitted, 0) AS wells_permitted,
         coalesce(w.wells_plugged, 0) AS wells_plugged, coalesce(w.wells_tx, 0) AS wells_tx, coalesce(w.wells_nm, 0) AS wells_nm,
         coalesce(b.buildings, 0) AS buildings, coalesce(t.storage_tanks, 0) AS storage_tanks, coalesce(pc.places, 0) AS places,
         coalesce(n.pipelines, 0) AS pipelines, coalesce(n.pipeline_km, 0.0) AS pipeline_km, coalesce(n.roads_km, 0.0) AS roads_km,
         coalesce(n.powerline_km, 0.0) AS powerline_km, coalesce(n.blm_leases, 0) AS blm_leases, coalesce(n.glo_leases, 0) AS glo_leases,
         coalesce(n.survey_abstracts, 0) AS survey_abstracts,
         coalesce(la.blm_lease_acres, 0.0) AS blm_lease_acres, coalesce(la.glo_lease_acres, 0.0) AS glo_lease_acres
  FROM cells c
  LEFT JOIN w ON w.i = c.i AND w.j = c.j
  LEFT JOIN b ON b.i = c.i AND b.j = c.j
  LEFT JOIN t ON t.i = c.i AND t.j = c.j
  LEFT JOIN pc ON pc.i = c.i AND pc.j = c.j
  LEFT JOIN line_n n ON n.i = c.i AND n.j = c.j
  LEFT JOIN lease_area la ON la.i = c.i AND la.j = c.j
),
classed AS (
  SELECT *,
         CAST(wells_active > 0 AS INT) + CAST(wells_permitted > 0 AS INT) + CAST(pipelines > 0 AS INT) + CAST(storage_tanks > 0 AS INT)
           + CAST(powerline_km > 0 AS INT) + CAST(buildings > 0 AS INT) + CAST(roads_km > 0 AS INT) + CAST(blm_leases + glo_leases > 0 AS INT)
           AS classes_hit
  FROM scored
)
SELECT concat('c', CAST(i AS STRING), '_', CAST(j AS STRING)) AS cell_id, i, j,
       round(i * {{step}}, 6) AS west, round(j * {{step}}, 6) AS south, round((i + 1) * {{step}}, 6) AS east, round((j + 1) * {{step}}, 6) AS north,
       county, state, in_aoi_s, {{st_area}}({{st_transform}}(g, 5070)) / 1e6 AS area_km2,
       wells, wells_active, wells_permitted, wells_plugged, wells_tx, wells_nm, buildings, storage_tanks, places,
       pipelines, pipeline_km, roads_km, powerline_km, blm_leases, glo_leases, survey_abstracts, blm_lease_acres, glo_lease_acres, classes_hit,
       CAST(row_number() OVER (ORDER BY classes_hit DESC, wells_active DESC, pipeline_km DESC, i, j) AS INT) AS rank_footprint,
       CAST(CASE WHEN in_aoi_s THEN row_number() OVER (PARTITION BY in_aoi_s ORDER BY classes_hit DESC, wells_active DESC, pipeline_km DESC, i, j) END AS INT) AS rank_aoi_s,
       {{st_astext}}(g) AS cell_wkt
FROM classed
