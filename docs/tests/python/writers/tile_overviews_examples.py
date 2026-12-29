"""Overview examples: the single source of truth for the "Overviews from children" sections of
docs/docs/writers/tile-tables.mdx and docs/docs/writers/terrain-tiles.mdx, and for the build-overviews entry of
docs/docs/api/tiles-functions.mdx. test_tile_overviews_examples.py runs every function in Docker.

The pages show each function's body. Names that stand for yours: ``spark`` (the session), ``rasters`` and ``dem``
(views of GeoTIFF tiles, SETUP), ``table`` (the tile table), ``archive`` (a ``.pmtiles`` file on a Volume).
"""

SETUP = """# A view of imagery: one row per GeoTIFF, the tile in the column `tile`
spark.read.format("gtiff_gbx").load("/Volumes/main/geo/imagery").createOrReplaceTempView("rasters")
# The tile table to write, and a PMTiles file on a Volume
table = "main.geo.imagery_tiles"
archive = "/Volumes/main/geo/exports/imagery.pmtiles"
"""

TERRAIN_SETUP = """# A view of DEM tiles: one row per GeoTIFF, the tile in the column `tile`
spark.read.format("gtiff_gbx").load("/Volumes/main/geo/dem").createOrReplaceTempView("dem")
# The tile table to write
table = "main.geo.terrain_tiles"
"""

# One level of overviews as SQL: group the tiles of zoom 6 by their parent. Change `WHERE z = 6` for each next level.
# The SELECT sits in a subquery: a SQL warehouse refuses an INSERT over a grouped Unity Catalog function call (NESTED_AGGREGATE_FUNCTION)
LEVEL_SQL = """INSERT INTO main.geo.imagery_tiles (tile_id, z, x, y, tile)
SELECT * FROM (
  SELECT gbx_tile_id(z - 1, shiftright(x, 1), shiftright(y, 1)), z - 1, shiftright(x, 1), shiftright(y, 1),
         gbx_rst_tileparent(collect_list(struct(x, y, tile AS bytes)))
  FROM main.geo.imagery_tiles
  WHERE z = 6
  GROUP BY z, shiftright(x, 1), shiftright(y, 1)
)
"""

# The same level on a SQL warehouse: the Unity Catalog functions carry the catalog and schema. Change `WHERE z = 6` for each next level
WAREHOUSE_LEVEL_SQL = """INSERT INTO main.geo.imagery_tiles (tile_id, z, x, y, tile)
SELECT * FROM (
  SELECT main.geo.gbx_tile_id(z - 1, shiftright(x, 1), shiftright(y, 1)), z - 1, shiftright(x, 1), shiftright(y, 1),
         main.geo.gbx_rst_tileparent(collect_list(struct(x, y, tile AS bytes)))
  FROM main.geo.imagery_tiles
  WHERE z = 6
  GROUP BY z, shiftright(x, 1), shiftright(y, 1)
)
"""

# Every level in one statement on a SQL warehouse: a SQL script that runs the level statement once for each zoom.
# WITH RECURSIVE cannot do this, because it refuses an aggregate over its own rows
WAREHOUSE_ALL_LEVELS_SQL = """BEGIN
  DECLARE lvl INT DEFAULT 6;
  WHILE lvl > 4 DO
    INSERT INTO main.geo.imagery_tiles (tile_id, z, x, y, tile)
    SELECT * FROM (
      SELECT main.geo.gbx_tile_id(z - 1, shiftright(x, 1), shiftright(y, 1)), z - 1, shiftright(x, 1), shiftright(y, 1),
             main.geo.gbx_rst_tileparent(collect_list(struct(x, y, tile AS bytes)))
      FROM main.geo.imagery_tiles
      WHERE z = lvl
      GROUP BY z, shiftright(x, 1), shiftright(y, 1)
    );
    SET lvl = lvl - 1;
  END WHILE;
END
"""

# One level of a terrain table as SQL: pass the table's encoding, or each parent averages colour bytes into wrong heights
TERRAIN_LEVEL_SQL = """INSERT INTO main.geo.terrain_tiles (tile_id, z, x, y, tile)
SELECT * FROM (
  SELECT gbx_tile_id(z - 1, shiftright(x, 1), shiftright(y, 1)), z - 1, shiftright(x, 1), shiftright(y, 1),
         gbx_rst_tileparent(collect_list(struct(x, y, tile AS bytes)), 'average', 'terrain-rgb')
  FROM main.geo.terrain_tiles
  WHERE z = 8
  GROUP BY z, shiftright(x, 1), shiftright(y, 1)
)
"""

# The same terrain level on a SQL warehouse: the Unity Catalog functions carry the catalog and schema
WAREHOUSE_TERRAIN_LEVEL_SQL = """INSERT INTO main.geo.terrain_tiles (tile_id, z, x, y, tile)
SELECT * FROM (
  SELECT main.geo.gbx_tile_id(z - 1, shiftright(x, 1), shiftright(y, 1)), z - 1, shiftright(x, 1), shiftright(y, 1),
         main.geo.gbx_rst_tileparent(collect_list(struct(x, y, tile AS bytes)), 'average', 'terrain-rgb')
  FROM main.geo.terrain_tiles
  WHERE z = 8
  GROUP BY z, shiftright(x, 1), shiftright(y, 1)
)
"""

# The tiles per zoom after build_overviews: the finest zoom 6, then the levels 5 and 4 built from it
build_overviews_output = """
+---+-----+
|  z|tiles|
+---+-----+
|  4|    1|
|  5|    2|
|  6|    6|
+---+-----+
(zoom levels 4 to 6 only; zoom 0 to 3 are not built)
"""

extend_overviews_output = """
+---+-----+
|  z|tiles|
+---+-----+
|  2|    1|
|  3|    1|
|  4|    1|
|  5|    2|
|  6|    6|
+---+-----+
(zoom levels 2 to 6 only)
"""


def render_finest_zoom(spark, table):
    from databricks.labs.gbx import register
    from databricks.labs.gbx.tiles.functions import gbx_tiles_write

    register(spark, only=["gbx_rst_xyzpyramid"])
    # Render the finest zoom only (6 to 6): one row per web tile, as PNG bytes
    finest = spark.sql(
        "SELECT t.z, t.x, t.y, t.bytes FROM rasters, LATERAL gbx_rst_xyzpyramid(tile, 6, 6) t"
    )
    gbx_tiles_write(finest, table, metadata={"name": "imagery"})
    return table


def build_overviews(spark, table):
    from databricks.labs.gbx.tiles.functions import gbx_tiles_build_overviews

    # Build zoom 5 and zoom 4 from the tiles of zoom 6, one level at a time
    gbx_tiles_build_overviews(spark, table, min_z=4)
    spark.sql(f"SELECT z, count(*) AS tiles FROM {table} GROUP BY z ORDER BY z").show()
    return table


def extend_overviews(spark, table):
    from databricks.labs.gbx.tiles.functions import gbx_tiles_build_overviews

    # The same settings with a lower min_z continue from the coarsest level built
    gbx_tiles_build_overviews(spark, table, min_z=2)
    spark.sql(f"SELECT z, count(*) AS tiles FROM {table} GROUP BY z ORDER BY z").show()
    return table


def rebuild_overviews(spark, table):
    from databricks.labs.gbx.tiles.functions import gbx_tiles_build_overviews

    # New settings need replace=True: it deletes every level below zoom 6, then builds them again
    gbx_tiles_build_overviews(spark, table, min_z=4, resampling="nearest", replace=True)
    return table


def overviews_of_a_frame(spark, archive):
    from databricks.labs.gbx import register
    from databricks.labs.gbx.tiles.functions import gbx_tiles_build_overviews

    register(spark)
    tiles = spark.sql(
        "SELECT t.z, t.x, t.y, t.bytes FROM rasters, LATERAL gbx_rst_xyzpyramid(tile, 6, 6) t"
    )
    # The frame comes back with zoom 6 and the new levels 5 and 4, and no table is written
    pyramid = gbx_tiles_build_overviews(spark, tiles, min_z=4)
    pyramid.write.format("pmtiles_gbx").mode("overwrite").option("shardZoom", "0").save(archive)
    return archive


def overviews_in_sql(spark, table):
    from databricks.labs.gbx import register

    register(spark, only=["gbx_tile_id", "gbx_rst_tileparent"])
    # One statement for each level, finest first: the next level reads the rows this one wrote
    spark.sql(LEVEL_SQL)
    return table


def render_finest_terrain_zoom(spark, table):
    from databricks.labs.gbx import register
    from databricks.labs.gbx.tiles.functions import gbx_tiles_write

    register(spark, only=["gbx_rst_terrainpyramid"])
    # Render the finest zoom only (8 to 8), and record the encoding in the table
    finest = spark.sql(
        "SELECT t.z, t.x, t.y, t.bytes FROM dem, LATERAL gbx_rst_terrainpyramid(tile, 8, 8, 'terrain-rgb') t"
    )
    gbx_tiles_write(finest, table, encoding="terrain-rgb", metadata={"name": "terrain"})
    return table


def build_terrain_overviews(spark, table):
    from databricks.labs.gbx.tiles.functions import gbx_tiles_build_overviews

    # The table's encoding is used, so each parent averages heights, not colour bytes.
    # A missing quadrant of a parent takes nodata_height (0 m by default).
    gbx_tiles_build_overviews(spark, table, min_z=6)
    return table


def terrain_overviews_in_sql(spark, table):
    from databricks.labs.gbx import register

    register(spark, only=["gbx_tile_id", "gbx_rst_tileparent"])
    # The encoding is the third argument: SQL does not read it from the table
    spark.sql(TERRAIN_LEVEL_SQL)
    return table
