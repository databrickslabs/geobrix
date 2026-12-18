-- raster_values_at_points(raster_kind, points, exact): the value of a raster at each of an array of points, from the `rasters` table.
-- A Unity Catalog SQL table function over the GeoBrix UC functions, with plain parameter types only: the Genie space attaches this
-- function and not `gbx_rst_fromfile` / `gbx_rst_samplepoints`, whose FILE and GEOMETRY parameters Genie cannot plan with.
-- The points are one JSON array of (id, lon, lat) objects, so the ids, the longitudes and the latitudes cannot drift apart (separate collect_list calls do not keep one order). It is a string because Genie's chat mode fails with an internal error when an attached function takes an array of structs. The raster is the file of `raster_kind` whose footprint meets the box of the points. With exact false the points are one group: one
-- read over their box (cut to the raster's footprint, so the window lies inside the raster), at the raster's own pixel size, or at the next power of two times it when the box would hold more than 8 million
-- pixels (a read over 64 MiB is refused; a size between two overviews is served from the finer one), and one sample call. With exact true
-- the points are grouped by 0.2-degree cell and each cell is read over the box of its own points the same way, which is the raster's own
-- pixel size for a cell of any size that matters: one read for each cell that holds a point, so it is for a shortlist, not for all wells.
-- `transformations/raster.py` fills the double-brace names (`values_function_ddl`) and the raster_tiles task creates it.
CREATE OR REPLACE FUNCTION {{function}}(
  raster_kind STRING COMMENT 'The raster kind: dem (elevation, m), slope (percent grade), nlcd (land cover class) or naip (aerial image)',
  points STRING COMMENT 'The points as one JSON array: to_json(collect_list(struct(<key> AS id, <lon> AS lon, <lat> AS lat))), longitude and latitude in EPSG:4326',
  exact BOOLEAN DEFAULT FALSE COMMENT 'false: one fast read over the box of all the points, coarser when the box is large. true: the raster''s own pixel size, read cell by cell (0.2 degrees), for a short list of points'
)
RETURNS TABLE (id STRING, value DOUBLE, read_pixel_m DOUBLE)
COMMENT 'The value of a raster at each of an array of points. raster_kind is dem (elevation in m), slope (percent grade), nlcd (land cover class) or naip. points is one JSON string of an array of id, lon and lat objects (EPSG:4326): to_json(collect_list(struct(well_id AS id, st_x(geom) AS lon, st_y(geom) AS lat))). Returns one row for each point: its id, value (the raster value there, NULL for a point outside the raster) and read_pixel_m (the pixel size in metres the raster was read at). The raster is read inside the function, so call it once with all the points in the one array, never once for each point or each row (build the one string in a scalar subquery, not a literal). With exact false (the default) it is one fast read over the box of the points, at a coarser pixel size when the box is large: use it over many points to shortlist, never to report a value. With exact true it reads the raster''s own pixel size cell by cell, about a second for each 0.2-degree cell that holds a point: use it for a short list of points (30 or fewer), to get their exact values. A point that no raster of that kind covers has a NULL value, or no row at all when its whole group (with exact true, its 0.2-degree cell) is outside the raster. Example: SELECT * FROM raster_values_at_points(''dem'', ''[{"id":"a","lon":-103.84,"lat":31.90}]'', true)'
RETURN
WITH p AS (
  SELECT e.id, e.lon, e.lat FROM (SELECT explode(from_json(points, 'ARRAY<STRUCT<id: STRING, lon: DOUBLE, lat: DOUBLE>>')) AS e WHERE points IS NOT NULL)
),
g AS (
  SELECT CASE WHEN exact THEN floor(lon / 0.2) END AS cx, CASE WHEN exact THEN floor(lat / 0.2) END AS cy,
         collect_list(struct(id, lon, lat)) AS pts,
         min(lon) - 0.01 AS x0, max(lon) + 0.01 AS x1, min(lat) - 0.01 AS y0, max(lat) + 0.01 AS y1
  FROM p GROUP BY 1, 2
),
b AS (
  SELECT g.*, st_geomfromtext(concat('POLYGON((', x0, ' ', y0, ',', x1, ' ', y0, ',', x1, ' ', y1, ',', x0, ' ', y1, ',', x0, ' ', y0, '))'), 4326) AS bx
  FROM g
),
f AS (
  SELECT b.pts, b.cx, b.cy, r.file, r.res_m, st_envelope(st_intersection(b.bx, r.footprint)) AS wx,
         row_number() OVER (PARTITION BY b.cx, b.cy ORDER BY r.res_m, r.vintage DESC NULLS LAST) AS rk
  FROM b JOIN {{rasters}} r ON r.kind = raster_kind AND st_intersects(r.footprint, b.bx)
),
a AS (
  SELECT pts, file, res_m, wx, {{box_area_m2}} AS area_m2 FROM f WHERE rk = 1
),
s AS (
  SELECT pts, file, wx, {{read_res}} AS px FROM a
),
t AS (
  SELECT pts, px, {{gbx}}gbx_rst_fromfile(file, 'GTiff', wx, 'EPSG:4326', px) AS tile FROM s
),
v AS (
  SELECT pts, px,
         {{gbx}}gbx_rst_samplepoints(tile, transform(pts, q -> st_setsrid(st_point(q.lon, q.lat), 4326)), 'EPSG:4326') AS vals
  FROM t
)
SELECT pts[pos].id AS id, val[0] AS value, px AS read_pixel_m
FROM v LATERAL VIEW posexplode(vals) x AS pos, val
