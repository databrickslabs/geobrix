"""Examples for docs/docs/api/subdivide-geometries.mdx that call product ``h3_*`` and ``st_*`` functions.

test_subdivide_geometries_dbr_examples.py runs each one on Databricks. The page shows each SQL constant.
Names that stand for yours: ``features`` (a table with the key ``geo_id`` and the geometry ``geom``, lon/lat polygons)
and ``parts`` (the subdivided table, made as PARTS_SQL shows).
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

# The most vertices in any part of each key.
CHECK_SQL = """SELECT geo_id, count(*) AS parts, max(st_npoints(st_geomfromewkb(geom))) AS most_vertices
FROM parts
GROUP BY geo_id"""

# One row per piece of a split. gbx_st_split returns a collection; st_dump lists its members.
# Compute the collection in a subquery, as Spark refuses a SQL function placed directly under posexplode.
SPLIT_EXPLODE_SQL = """WITH split AS (
  SELECT st_geomfromwkb(gbx_st_split(geom, blade)) AS pieces
  FROM (SELECT 'POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0))' AS geom, 'LINESTRING (5 -1, 5 11)' AS blade)
)
SELECT posexplode(st_dump(pieces)) FROM split"""
