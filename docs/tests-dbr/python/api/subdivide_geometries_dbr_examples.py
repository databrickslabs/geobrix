"""Examples for docs/docs/api/subdivide-geometries.mdx that call product ``h3_*`` and ``st_*`` functions.

test_subdivide_geometries_dbr_examples.py runs each one on Databricks. The page shows each SQL constant.
Names that stand for yours: ``features`` (a table with the key ``geo_id`` and the geometry ``geom``, lon/lat polygons),
``parts`` (the subdivided table, made as PARTS_SQL shows) and ``dem`` (a view of DEM tiles in the column ``tile``).
"""

# The table of parts, with the key of each one. The geometry column is a product GEOMETRY, so it goes in as EWKB.
PARTS_SQL = """CREATE OR REPLACE TEMP VIEW parts AS
SELECT f.geo_id, s.part, s.geom
FROM features f, LATERAL gbx_st_subdivide(st_asewkb(f.geom), 256) s"""

# H3 cells for each source geometry. h3_polyfillash3 takes WKB or text, not a GEOMETRY or EWKB:
# st_geomfromewkb makes the part a GEOMETRY and st_asbinary turns it into WKB.
# A cell centre on a cut can come from two parts, so DISTINCT.
H3_SQL = """SELECT DISTINCT geo_id, cell
FROM (
  SELECT geo_id, explode(h3_polyfillash3(st_asbinary(st_geomfromewkb(geom)), 9)) AS cell
  FROM parts
)"""

# The same cells from the unsplit geometry, to compare with.
H3_UNSPLIT_SQL = """SELECT geo_id, explode(h3_polyfillash3(st_asbinary(geom), 9)) AS cell
FROM features"""

# Rebuild one geometry per key from its parts.
REBUILD_SQL = """SELECT geo_id, st_union_agg(st_geomfromewkb(geom)) AS geom
FROM parts
GROUP BY geo_id"""

# The most vertices in any part of each key, and the vertices of all its parts against the input's.
# The parts hold more vertices than the input: each cut adds some where it crosses an edge.
CHECK_SQL = """SELECT p.geo_id,
       count(*) AS parts,
       max(st_npoints(st_geomfromewkb(p.geom))) AS most_vertices,
       sum(st_npoints(st_geomfromewkb(p.geom))) AS part_vertices,
       max(st_npoints(f.geom)) AS input_vertices
FROM parts p JOIN features f ON p.geo_id = f.geo_id
GROUP BY p.geo_id"""

# One row per piece of a split. gbx_st_split returns a collection; st_dump lists its members.
# Compute the collection in a subquery, as Spark refuses a SQL function placed directly under posexplode.
SPLIT_EXPLODE_SQL = """WITH split AS (
  SELECT st_geomfromwkb(gbx_st_split(geom, blade)) AS pieces
  FROM (SELECT 'POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0))' AS geom, 'LINESTRING (5 -1, 5 11)' AS blade)
)
SELECT posexplode(st_dump(pieces)) FROM split"""

# A raster as tiles, with the bounding box of each. Make the table once.
TILES_SQL = """CREATE OR REPLACE TABLE dem_tiles AS
WITH retiled AS (
  SELECT struct(r.*) AS tile FROM dem d, LATERAL gbx_rst_retile(d.tile, 512, 512) r
),
boxed AS (
  SELECT tile, st_geomfromwkb(gbx_rst_boundingbox(tile)) AS box FROM retiled
)
SELECT tile, st_xmin(box) AS xmin, st_ymin(box) AS ymin, st_xmax(box) AS xmax, st_ymax(box) AS ymax
FROM boxed"""

# Statistics per zone: each part joins only the tiles its own bounding box touches, and clips those with its few vertices.
# The count and the sum add, the mean is their ratio, and the extremes take the least and the greatest.
ZONAL_TILES_SQL = """WITH parts AS (
  SELECT f.geo_id, s.geom AS part,
         st_xmin(st_geomfromewkb(s.geom)) AS xmin, st_ymin(st_geomfromewkb(s.geom)) AS ymin,
         st_xmax(st_geomfromewkb(s.geom)) AS xmax, st_ymax(st_geomfromewkb(s.geom)) AS ymax
  FROM features f, LATERAL gbx_st_subdivide(st_asewkb(f.geom), 256) s
),
per_pair AS (
  SELECT p.geo_id, gbx_rst_stats_partial(gbx_rst_clip(t.tile, p.part, false)) AS stats
  FROM parts p JOIN dem_tiles t
    ON t.xmax >= p.xmin AND t.xmin <= p.xmax AND t.ymax >= p.ymin AND t.ymin <= p.ymax
)
SELECT geo_id, band, sum(count) AS count, sum(sum) AS sum, sum(sum) / sum(count) AS mean, min(min) AS min, max(max) AS max
FROM (SELECT geo_id, inline(stats) FROM per_pair)
GROUP BY geo_id, band
ORDER BY geo_id, band"""

# The same statistics from the unsplit zone, to compare with: every tile the zone's bounding box touches is clipped with all its vertices.
ZONAL_TILES_UNSPLIT_SQL = """WITH boxes AS (
  SELECT geo_id, st_asewkb(geom) AS zone,
         st_xmin(geom) AS xmin, st_ymin(geom) AS ymin, st_xmax(geom) AS xmax, st_ymax(geom) AS ymax
  FROM features
),
per_pair AS (
  SELECT b.geo_id, gbx_rst_stats_partial(gbx_rst_clip(t.tile, b.zone, false)) AS stats
  FROM boxes b JOIN dem_tiles t
    ON t.xmax >= b.xmin AND t.xmin <= b.xmax AND t.ymax >= b.ymin AND t.ymin <= b.ymax
)
SELECT geo_id, band, sum(count) AS count, sum(sum) AS sum, sum(sum) / sum(count) AS mean, min(min) AS min, max(max) AS max
FROM (SELECT geo_id, inline(stats) FROM per_pair)
GROUP BY geo_id, band
ORDER BY geo_id, band"""
