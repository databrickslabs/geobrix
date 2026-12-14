-- screen_aoi(aoi_wkt, aoi_name): the screening report of an area of interest, one row for each metric.
-- A Unity Catalog SQL table function. `serving/_gold.py` fills the double-brace names (`function_ddl` for Unity Catalog,
-- `host_body` for a host test) and the serving task creates it, on a SQL warehouse. It is not served on Lakehouse//RT: it
-- tessellates the area, buffers nothing, but joins several tables and calls the raster statistics function.
--
-- How it joins:
--   wells, pipelines, roads, watersheds and gauges: `st_intersects` against the area, then exact lengths and counts.
--   the federal land the pipeline cut into H3 cells (the monster polygon): the area is tessellated to the same cells, the two
--   are joined on the cell id, and only a cell that is an edge cell of both gets an `st_intersection`. A cell that is whole in
--   the area counts as the chip's area, a cell that is whole in the land counts as the area's piece. Features that overlap
--   (a designation laid over an owner) are dissolved before the area is measured, so no ground counts twice.
--   the raster metrics: the precomputed rows of `aoi_raster_stats_preset` when `aoi_name` names one, or when `aoi_name` is NULL and
--   the area is one of the preset polygons (`st_equals`), else `aoi_raster_stats`.
-- An area that is NULL, not valid WKT, outside the data or without an area gives every count and length as 0, never an error.
-- A bowtie or a ring that crosses itself is repaired with `st_makevalid` first.
CREATE OR REPLACE FUNCTION {{function}}(
  aoi_wkt STRING COMMENT 'The area of interest as WKT in EPSG:4326, longitude first. A polygon or multipolygon. A ring that crosses itself is repaired.',
  aoi_name STRING DEFAULT NULL COMMENT 'hero or escarpment when aoi_wkt is that preset area: its raster metrics are then read from a table and the call returns at once. NULL for any other area; a NULL name with the exact polygon of a preset is read as that preset.'
)
RETURNS TABLE (metric STRING, value DOUBLE, unit STRING, detail STRING)
COMMENT 'Screens an area of interest across the Strata asset classes, one row for each metric: wells_total, wells_tx, wells_nm and wells by status (Active, Permitted, Shut-in, Plugged, Dry Hole, Cancelled, Unknown, with the Texas and New Mexico split in detail), pipeline_km, federal_land_pct (percent of the area on federal land), roads_km, watersheds_hu12 (HUC-12 watersheds the area touches, named in detail), gauges_in_watersheds and gauges_falling (stream gauges inside those watersheds whose trend is falling, named in detail), public_land_pct (percent of the area on public and trust surface: federal land and the state and university trust land, split by owner in detail, with the share on State mineral estate under private surface noted apart), and the raster metrics slope_gt_10pct_acres, disturbed_acres, mean_slope_pct, min_elevation_m, max_elevation_m and mean_elevation_m. The area is repaired with st_makevalid. An area outside the data, an empty one or invalid WKT gives 0 for every metric. aoi_wkt is a WKT polygon in EPSG:4326. The two preset areas (hero and escarpment) skip the live raster read (about 15 s warm, 30 to 55 s cold): pass aoi_name, or the exact preset polygon. Example: SELECT * FROM screen_aoi(''POLYGON((-103.86 31.98, -103.82 31.98, -103.82 32.02, -103.86 32.02, -103.86 31.98))'', ''hero'')'
RETURN
WITH aoi AS (
  SELECT g, coalesce({{st_area}}({{st_transform}}(g, 5070)), 0.0) AS area_m2
  FROM (SELECT {{aoi_geom}} AS g)
),
-- wells
w AS (
  SELECT w.state, w.status
  FROM {{wells}} w CROSS JOIN aoi
  WHERE {{st_intersects}}(w.geom, aoi.g)
),
vocab AS (
  SELECT * FROM VALUES ('Active'), ('Permitted'), ('Shut-in'), ('Plugged'), ('Dry Hole'), ('Cancelled'), ('Unknown') AS v(status)
),
by_status AS (
  SELECT v.status, count(w.state) AS n, count_if(w.state = 'TX') AS n_tx, count_if(w.state = 'NM') AS n_nm
  FROM vocab v LEFT JOIN w ON w.status = v.status
  GROUP BY v.status
),
well_total AS (
  SELECT count(*) AS n, count_if(state = 'TX') AS n_tx, count_if(state = 'NM') AS n_nm FROM w
),
-- pipelines and roads: the length of each line inside the area, in metres on an equal-area CRS
pl AS (
  SELECT p.operator, {{st_length}}({{st_transform}}({{st_intersection}}(p.geom, aoi.g), 5070)) AS len_m
  FROM {{pipelines}} p CROSS JOIN aoi
  WHERE {{st_intersects}}(p.geom, aoi.g)
),
pl_ops AS (
  SELECT coalesce(array_join(slice(sort_array(collect_set(operator)), 1, 5), ', '), '') AS ops FROM pl WHERE operator IS NOT NULL
),
rd AS (
  SELECT {{st_length}}({{st_transform}}({{st_intersection}}(r.geom, aoi.g), 5070)) AS len_m
  FROM {{roads}} r CROSS JOIN aoi
  WHERE {{st_intersects}}(r.geom, aoi.g)
),
-- federal land: the features that were cut into cells are joined through the cells, the rest directly
cut AS (
  SELECT DISTINCT feature_id FROM {{chips}}
),
fed_whole AS (
  -- the whole features, dissolved: two overlapping features count once
  SELECT {{st_union_agg}}(p.geom) AS g
  FROM (
    SELECT {{st_intersection}}(f.geom, aoi.g) AS geom
    FROM {{federal}} f CROSS JOIN aoi
    -- an anti join, not NOT IN (one NULL id would empty it) and not a correlated NOT EXISTS (a function parameter cannot sit in one)
    LEFT ANTI JOIN cut ON cut.feature_id = f.feature_id
    WHERE {{st_intersects}}(f.geom, aoi.g)
  ) p
),
aoi_cells AS (
  SELECT c.cellid AS cell, c.core AS aoi_core, {{st_geomfromwkb}}(c.chip, 4326) AS piece
  FROM (
    SELECT explode({{h3_tessellateaswkb}}(CASE WHEN aoi.area_m2 > 0 THEN {{st_asbinary}}(aoi.g) END, 8)) AS c FROM aoi
  )
),
fed_cell_pieces AS (
  SELECT ac.cell,
         CASE WHEN ac.aoi_core THEN m.chip
              WHEN m.core THEN ac.piece
              ELSE {{st_intersection}}(ac.piece, m.chip)
         END AS geom
  FROM aoi_cells ac JOIN {{chips}} m ON m.cell = ac.cell
  WHERE ac.aoi_core OR m.core OR {{st_intersects}}(ac.piece, m.chip)
),
-- the dissolved whole features as one row (a NULL geometry when there are none)
fed_whole_one AS (
  SELECT (SELECT g FROM fed_whole) AS g
),
fed_cut AS (
  -- the cut features, dissolved in each cell (cells do not overlap, so the cells add up), less what the whole features already cover
  SELECT sum({{st_area}}({{st_transform}}(CASE WHEN w.g IS NULL THEN u.g ELSE {{st_difference}}(u.g, w.g) END, 5070))) AS m2
  FROM (SELECT cell, {{st_union_agg}}(geom) AS g FROM fed_cell_pieces GROUP BY cell) u
  CROSS JOIN fed_whole_one w
),
-- the other public land: the state and university trust land (New Mexico State Trust, Texas Permanent School Fund and University Lands) and
-- the Texas federal land (the New Mexico federal land is in the cells and features above). Small features, no cells.
-- Each class is dissolved on its own, so overlapping features of a class count once; the classes do not overlap each other.
-- The mineral estate of the Texas Permanent School Fund (surface sold) is not public surface: it is measured apart and is not in public_land_pct.
trust AS (
  SELECT CASE WHEN p.asset_id = 'strata.padus_tx' THEN 'TX federal' ELSE p.owner_class END AS owner_class, {{st_intersection}}(p.geom, aoi.g) AS geom
  FROM {{public_land}} p CROSS JOIN aoi
  WHERE (p.owner_class IN ('NM State Trust', 'TX PSF (GLO)', 'University Lands', 'TX PSF minerals (surface sold)') OR p.asset_id = 'strata.padus_tx')
    AND {{st_intersects}}(p.geom, aoi.g)
),
trust_area AS (
  SELECT c.owner_class, {{st_area}}({{st_transform}}(c.g, 5070)) AS m2
  FROM (SELECT owner_class, {{st_union_agg}}(geom) AS g FROM trust GROUP BY owner_class) c
),
trust_class AS (
  SELECT e.owner_class, coalesce(t.m2, 0.0) AS m2
  FROM (SELECT * FROM VALUES ('NM State Trust'), ('TX federal'), ('TX PSF (GLO)'), ('University Lands'), ('TX PSF minerals (surface sold)') AS e(owner_class)) e
  LEFT JOIN trust_area t ON t.owner_class = e.owner_class
),
-- the share of the area on each class, flat (a join with aoi, not a scalar subquery: a function parameter cannot sit inside one that aggregates)
trust_share AS (
  SELECT c.owner_class, c.m2, least(100.0, 100.0 * coalesce(try_divide(c.m2, a.area_m2), 0.0)) AS pct
  FROM trust_class c CROSS JOIN aoi a
),
trust_totals AS (
  SELECT
    coalesce(sum(CASE WHEN owner_class <> 'TX PSF minerals (surface sold)' THEN m2 END), 0.0) AS trust_m2,
    -- the share of each surface class, as text, in the order of the class names
    coalesce(array_join(sort_array(collect_list(CASE WHEN owner_class <> 'TX PSF minerals (surface sold)' THEN concat(owner_class, ' ', format_string('%.2f', pct), '%') END)), ', '), '') AS trust_detail,
    -- the mineral estate of the State under private surface (Texas): its share of the area, not part of the public land share
    coalesce(max(CASE WHEN owner_class = 'TX PSF minerals (surface sold)' THEN pct END), 0.0) AS minerals_pct
  FROM trust_share
),
-- watersheds and the gauges in them
ws AS (
  SELECT s.huc, s.name, s.geom
  FROM {{watersheds}} s CROSS JOIN aoi
  WHERE s.huc_level = 12 AND {{st_intersects}}(s.geom, aoi.g)
),
gauges AS (
  SELECT DISTINCT gl.gauge_id, gl.trend
  FROM {{gauges}} gl JOIN ws ON {{st_intersects}}(ws.geom, gl.geom)
),
-- the raster metrics: a table for a preset area, the function for any other (a NULL area makes the function return at once)
preset_rows AS (
  SELECT p.metric, p.value, p.unit FROM {{preset}} p WHERE p.aoi_name = {{preset_name}}
),
live_rows AS (
  SELECT r.metric, r.value, r.unit
  FROM {{raster_stats}}(
    CASE WHEN {{preset_name}} IN ({{preset_names}}) OR coalesce({{st_area}}({{st_transform}}({{aoi_geom}}, 5070)), 0.0) = 0 THEN NULL
         ELSE screen_aoi.aoi_wkt END
  ) r
  WHERE {{preset_name}} IS NULL OR {{preset_name}} NOT IN ({{preset_names}})
),
raster_found AS (
  SELECT metric, value, unit, 'precomputed for ' || {{preset_name}} AS detail FROM preset_rows
  UNION ALL
  SELECT metric, value, unit, 'read from the rasters now' AS detail FROM live_rows
),
-- every raster metric is a row: one that has no statistics (a preset whose table rows are missing) is an explicit 0
raster AS (
  SELECT e.metric, coalesce(f.value, 0.0) AS value, coalesce(f.unit, e.unit) AS unit, coalesce(f.detail, 'no statistics for this area') AS detail
  FROM (
    SELECT * FROM VALUES ('slope_gt_10pct_acres', 'acre'), ('disturbed_acres', 'acre'), ('mean_slope_pct', 'pct'),
                         ('min_elevation_m', 'm'), ('max_elevation_m', 'm'), ('mean_elevation_m', 'm') AS e(metric, unit)
  ) e LEFT JOIN raster_found f ON f.metric = e.metric
),
m AS (
  SELECT
    (SELECT area_m2 FROM aoi) AS area_m2,
    coalesce((SELECT {{st_area}}({{st_transform}}(g, 5070)) FROM fed_whole_one), 0.0) + coalesce((SELECT m2 FROM fed_cut), 0.0) AS fed_m2,
    coalesce((SELECT sum(len_m) FROM pl), 0.0) AS pipe_m,
    coalesce((SELECT sum(len_m) FROM rd), 0.0) AS road_m
)
SELECT metric, value, unit, detail FROM (
  SELECT 1 AS seq, 'wells_total' AS metric, CAST(n AS DOUBLE) AS value, 'wells' AS unit,
         '' AS detail FROM well_total
  UNION ALL SELECT 2, 'wells_tx', CAST(n_tx AS DOUBLE), 'wells', '' FROM well_total
  UNION ALL SELECT 3, 'wells_nm', CAST(n_nm AS DOUBLE), 'wells', '' FROM well_total
  UNION ALL SELECT 10 + array_position(array('Active', 'Permitted', 'Shut-in', 'Plugged', 'Dry Hole', 'Cancelled', 'Unknown'), status),
                   'wells_' || lower(replace(replace(status, '-', '_'), ' ', '_')) AS metric, CAST(n AS DOUBLE), 'wells',
                   'TX ' || n_tx || ', NM ' || n_nm FROM by_status
  UNION ALL SELECT 20, 'pipeline_km', CAST(pipe_m / 1000.0 AS DOUBLE), 'km',
                   (SELECT ops FROM pl_ops) FROM m
  UNION ALL SELECT 21, 'federal_land_pct', CAST(least(100.0, 100.0 * coalesce(try_divide(fed_m2, area_m2), 0.0)) AS DOUBLE), 'pct', '' FROM m
  UNION ALL SELECT 22, 'roads_km', CAST(road_m / 1000.0 AS DOUBLE), 'km', '' FROM m
  UNION ALL SELECT 23, 'watersheds_hu12', CAST(count(*) AS DOUBLE), 'watersheds',
                   coalesce(array_join(slice(sort_array(collect_list(concat(name, ' (', huc, ')'))), 1, 8), ', '), '') FROM ws
  UNION ALL SELECT 24, 'gauges_in_watersheds', CAST(count(*) AS DOUBLE), 'gauges', '' FROM gauges
  UNION ALL SELECT 25, 'gauges_falling', CAST(count_if(trend = 'falling') AS DOUBLE), 'gauges',
                   coalesce(array_join(slice(sort_array(collect_list(CASE WHEN trend = 'falling' THEN gauge_id END)), 1, 10), ', '), '') FROM gauges
  UNION ALL SELECT 26, 'public_land_pct', CAST(least(100.0, 100.0 * coalesce(try_divide(m.fed_m2 + t.trust_m2, m.area_m2), 0.0)) AS DOUBLE), 'pct',
                   concat('Federal ', format_string('%.2f', least(100.0, 100.0 * coalesce(try_divide(m.fed_m2, m.area_m2), 0.0))), '%, ', t.trust_detail,
                          '; minerals only (surface sold, not in this share) TX PSF ', format_string('%.2f', t.minerals_pct), '%') FROM m CROSS JOIN trust_totals t
  UNION ALL SELECT 30 + coalesce(array_position(array('slope_gt_10pct_acres', 'disturbed_acres', 'mean_slope_pct', 'min_elevation_m', 'max_elevation_m', 'mean_elevation_m'), metric), 99),
                   metric, CAST(value AS DOUBLE), unit, detail FROM raster
)
ORDER BY seq
