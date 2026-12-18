-- wells_on_slope(aoi_wkt, min_slope_pct): the wells inside an area whose ground slope is at least a grade, with the HUC-12
-- watershed each sits in and how many gauges of that watershed are falling. A Unity Catalog SQL table function, run on a SQL
-- warehouse (it reads the slope raster through a FILE column). The slope is read as a window of the area (`gbx_rst_fromfile`) at
-- the size `read_res_sql` gives (the box of the area, in powers of two of the raster's own size, so the window stays under 8 million
-- pixels) and sampled at every well of the area in one call of `gbx_rst_samplepoints`. A small area (a lease) reads the raster's
-- own 10 m pixels, the size `wells_slope` holds; a wide one reads an overview, so its slopes can differ from `wells_slope` there.
-- This is the table behind the question "wells on slopes over 10% inside watersheds whose gauges are falling".
CREATE OR REPLACE FUNCTION {{function}}(
  aoi_wkt STRING COMMENT 'The area of interest as WKT in EPSG:4326, longitude first',
  min_slope_pct DOUBLE DEFAULT 10.0 COMMENT 'The least slope, as a percent grade (rise over run times 100). Default 10.'
)
RETURNS TABLE (well_id STRING, state STRING, operator STRING, status STRING, lon DOUBLE, lat DOUBLE, slope_pct DOUBLE, huc12 STRING, watershed STRING, gauges_falling INT)
COMMENT 'The wells inside an area of interest whose ground slope is at least min_slope_pct percent (default 10), with their slope_pct, the HUC-12 watershed they sit in (huc12 and watershed) and gauges_falling, the number of stream gauges in that watershed whose trend is falling. Filter gauges_falling > 0 for wells in watersheds whose gauges are falling. A well on the line between two watersheds appears once for each. An area outside the slope raster or without wells gives no rows. Runs on a SQL warehouse; the slope read takes about 10 to 30 s. aoi_wkt is a WKT polygon in EPSG:4326. Example: SELECT * FROM wells_on_slope(''POLYGON((-104.62 31.58, -104.58 31.58, -104.58 31.615, -104.62 31.615, -104.62 31.58))'', 10)'
RETURN
WITH aoi AS (
  -- poly_m2 is the area of the polygon (0 for a point, a line or an empty area); area_m2 is its bounding box, which is what is read
  SELECT g, coalesce({{st_area}}({{st_transform}}(g, 5070)), 0.0) AS poly_m2, coalesce({{box_area_m2}}, 0.0) AS area_m2
  FROM (SELECT {{aoi_geom}} AS g)
),
-- one slope raster: the finest, so that two registered rasters cannot give a well two slopes
slope_tile AS (
  SELECT {{gbx}}gbx_rst_fromfile(r.file, 'GTiff', aoi.g, 'EPSG:4326', {{read_res}}) AS t
  FROM (SELECT * FROM {{rasters}} WHERE kind = 'slope' ORDER BY res_m, name LIMIT 1) r CROSS JOIN aoi
  WHERE aoi.poly_m2 > 0 AND {{st_intersects}}(r.footprint, aoi.g)
),
wells_in AS (
  SELECT w.well_id, w.state, w.operator, w.status, w.geom
  FROM {{wells}} w CROSS JOIN aoi
  WHERE {{st_intersects}}(w.geom, aoi.g)
),
-- the wells of the area as one array, sampled in one call: the window is decoded once, not once for each well
pts AS (
  SELECT collect_list(named_struct('well_id', well_id, 'state', state, 'operator', operator, 'status', status, 'geom', geom)) AS w
  FROM wells_in
),
vals AS (
  SELECT p.w, {{gbx}}gbx_rst_samplepoints(s.t, transform(p.w, x -> x.geom), 'EPSG:4326') AS v
  FROM pts p CROSS JOIN slope_tile s
),
sampled AS (
  SELECT z.w.well_id AS well_id, z.w.state AS state, z.w.operator AS operator, z.w.status AS status, z.w.geom AS geom,
         try_element_at(z.v, 1) AS slope_pct
  FROM vals LATERAL VIEW inline(arrays_zip(vals.w, vals.v)) z AS w, v
),
steep AS (
  SELECT * FROM sampled WHERE slope_pct >= wells_on_slope.min_slope_pct
),
ws AS (
  SELECT s.huc, s.name, s.geom
  FROM {{watersheds}} s CROSS JOIN aoi
  WHERE s.huc_level = 12 AND {{st_intersects}}(s.geom, aoi.g)
),
falling AS (
  SELECT ws.huc, count(DISTINCT g.gauge_id) AS n
  FROM ws JOIN {{gauges}} g ON {{st_intersects}}(ws.geom, g.geom) AND g.trend = 'falling'
  GROUP BY ws.huc
),
-- the watershed of each well of the area, from wells_in (not from the sampled wells): the sampled wells are then read once, by the
-- final SELECT, so Spark calls gbx_rst_samplepoints once per query (a CTE read twice is inlined and computed twice)
well_ws AS (
  SELECT wi.well_id, ws.huc, ws.name
  FROM wells_in wi CROSS JOIN ws
  WHERE {{st_intersects}}(ws.geom, wi.geom)
),
-- the rows sorted as one array (steepest first, then by well id), not by ORDER BY: a global sort samples its input in a job of its
-- own, which would call gbx_rst_samplepoints a second time
picked AS (
  SELECT named_struct(
           'k', -CAST(st.slope_pct AS DOUBLE), 'id', st.well_id, 'huc', x.huc,
           'well_id', st.well_id, 'state', st.state, 'operator', st.operator, 'status', st.status,
           'lon', {{st_x}}(st.geom), 'lat', {{st_y}}(st.geom), 'slope_pct', CAST(st.slope_pct AS DOUBLE),
           'huc12', x.huc, 'watershed', x.name, 'gauges_falling', CAST(coalesce(f.n, 0) AS INT)) AS r
  FROM steep st
  LEFT JOIN well_ws x ON x.well_id = st.well_id
  LEFT JOIN falling f ON f.huc = x.huc
)
SELECT o.well_id, o.state, o.operator, o.status, o.lon, o.lat, o.slope_pct, o.huc12, o.watershed, o.gauges_falling
FROM (SELECT array_sort(collect_list(r)) AS a FROM picked) LATERAL VIEW inline(a) o
