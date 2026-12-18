-- lease_candidates: the lease-sized boxes of a search window, ranked by how many Strata asset classes each one hits.
--
-- The hero lease is chosen from the data: the box where wells of both states, pipelines, federal land, watersheds and gauges
-- meet, inside the imagery that is already staged. `lease_candidates.py` runs this file against a SQL warehouse; the named
-- parameters are the search window (:west :south :east :north, degrees), the grid step (:step) and the staged imagery
-- window (:naip_west :naip_south :naip_east :naip_north), which marks each box `in_naip`.
--
-- Each box is a square of 0.03, 0.04 or 0.05 degrees a side on the grid. The counts use the same rules as `screen_aoi`:
-- wells and pipelines by `st_intersects`, pipeline km and federal acres on the equal-area CRS 5070, federal land dissolved so
-- overlapping features count once, watersheds at HU12 and the gauges that sit in those watersheds.
WITH
sizes AS (SELECT explode(array(0.03D, 0.04D, 0.05D)) AS side),
boxes AS (
  SELECT side, lon0, lat0,
         st_geomfromtext(concat('POLYGON((', lon0, ' ', lat0, ', ', lon0 + side, ' ', lat0, ', ', lon0 + side, ' ', lat0 + side, ', ',
                                lon0, ' ', lat0 + side, ', ', lon0, ' ', lat0, '))'), 4326) AS g
  FROM (
    SELECT s.side, round(:west + a.i * :step, 5) AS lon0, round(:south + b.j * :step, 5) AS lat0
    FROM sizes s
    LATERAL VIEW explode(sequence(0, CAST(floor((:east - :west - s.side) / :step + 1e-9) AS INT))) a AS i
    LATERAL VIEW explode(sequence(0, CAST(floor((:north - :south - s.side) / :step + 1e-9) AS INT))) b AS j
  )
),
win AS (
  SELECT st_geomfromtext(concat('POLYGON((', :west, ' ', :south, ', ', :east, ' ', :south, ', ', :east, ' ', :north, ', ',
                                :west, ' ', :north, ', ', :west, ' ', :south, '))'), 4326) AS g
),
w AS (
  SELECT state, st_x(geom) AS x, st_y(geom) AS y FROM wells, win WHERE st_intersects(geom, win.g)
),
pl AS (SELECT p.geom, p.operator FROM silver_pipelines p, win WHERE st_intersects(p.geom, win.g)),
fed AS (
  -- clip each feature to the window once, so the huge dissolved BLM polygon is not intersected 500 times
  SELECT f.feature_id, st_intersection(f.geom, win.g) AS geom FROM silver_federal_land f, win WHERE st_intersects(f.geom, win.g)
),
ws AS (SELECT s.huc, s.geom FROM silver_watersheds s, win WHERE s.huc_level = 12 AND st_intersects(s.geom, win.g)),
gauges AS (SELECT gauge_id, geom FROM gauges_latest),
wells_n AS (
  SELECT b.side, b.lon0, b.lat0, count_if(w.state = 'TX') AS wells_tx, count_if(w.state = 'NM') AS wells_nm
  FROM boxes b LEFT JOIN w ON w.x BETWEEN b.lon0 AND b.lon0 + b.side AND w.y BETWEEN b.lat0 AND b.lat0 + b.side
  GROUP BY b.side, b.lon0, b.lat0
),
pipes_n AS (
  SELECT b.side, b.lon0, b.lat0, count(p.geom) AS pipelines,
         coalesce(sum(st_length(st_transform(st_intersection(p.geom, b.g), 5070))), 0.0) / 1000.0 AS pipeline_km
  FROM boxes b LEFT JOIN pl p ON st_intersects(p.geom, b.g)
  GROUP BY b.side, b.lon0, b.lat0
),
fed_n AS (
  SELECT side, lon0, lat0, coalesce(st_area(st_transform(st_union_agg(c), 5070)), 0.0) / 4046.8564224 AS federal_acres
  FROM (
    SELECT b.side, b.lon0, b.lat0, st_intersection(f.geom, b.g) AS c
    FROM boxes b LEFT JOIN fed f ON st_intersects(f.geom, b.g)
  )
  GROUP BY side, lon0, lat0
),
ws_n AS (
  SELECT b.side, b.lon0, b.lat0, count(DISTINCT s.huc) AS watersheds, count(DISTINCT gg.gauge_id) AS gauges
  FROM boxes b
  LEFT JOIN ws s ON st_intersects(s.geom, b.g)
  LEFT JOIN gauges gg ON s.huc IS NOT NULL AND st_intersects(s.geom, gg.geom)
  GROUP BY b.side, b.lon0, b.lat0
),
chg_n AS (
  SELECT b.side, b.lon0, b.lat0, count(c.id) AS new_pads
  FROM boxes b LEFT JOIN change_polygons c ON c.is_pad AND st_intersects(c.geometry, b.g)
  GROUP BY b.side, b.lon0, b.lat0
),
scored AS (
  SELECT b.side, b.lon0, b.lat0, round(b.lon0 + b.side, 5) AS lon1, round(b.lat0 + b.side, 5) AS lat1,
         b.lon0 >= :naip_west AND b.lat0 >= :naip_south AND b.lon0 + b.side <= :naip_east AND b.lat0 + b.side <= :naip_north AS in_naip,
         w.wells_tx, w.wells_nm, p.pipelines, round(p.pipeline_km, 2) AS pipeline_km, round(f.federal_acres, 1) AS federal_acres,
         round(100.0 * f.federal_acres / (st_area(st_transform(b.g, 5070)) / 4046.8564224), 1) AS federal_pct,
         s.watersheds, s.gauges, c.new_pads,
         CAST(w.wells_tx > 0 AS INT) + CAST(w.wells_nm > 0 AS INT) + CAST(p.pipelines > 0 AS INT) + CAST(f.federal_acres > 0 AS INT)
           + CAST(s.watersheds > 0 AS INT) + CAST(s.gauges > 0 AS INT) AS classes_hit
  FROM boxes b
  JOIN wells_n w USING (side, lon0, lat0) JOIN pipes_n p USING (side, lon0, lat0) JOIN fed_n f USING (side, lon0, lat0)
  JOIN ws_n s USING (side, lon0, lat0) JOIN chg_n c USING (side, lon0, lat0)
)
SELECT side, lon0 AS west, lat0 AS south, lon1 AS east, lat1 AS north, in_naip, classes_hit, wells_tx, wells_nm,
       pipelines, pipeline_km, federal_acres, federal_pct, watersheds, gauges, new_pads
FROM scored
ORDER BY classes_hit DESC, in_naip DESC, least(wells_tx, wells_nm) DESC, pipeline_km DESC, side, west, south
