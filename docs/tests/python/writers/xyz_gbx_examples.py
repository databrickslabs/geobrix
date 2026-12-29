"""XYZ folder examples: the single source of truth for docs/docs/writers/xyz-folder.mdx and the
``gbx_tiles_to_folder`` entry of docs/docs/api/tiles-functions.mdx. test_xyz_gbx_examples.py runs every function in
Docker.

The pages show each function's body. Names that stand for yours: ``spark`` (the session), ``rasters`` (a view of
GeoTIFF tiles, SETUP), ``tiles`` (a frame of ``z``, ``x``, ``y`` and ``bytes``), ``folder`` (a folder on a Volume)
and ``table`` (a tile table).
"""

SETUP = """# A view of imagery: one row per GeoTIFF, the tile in the column `tile`
spark.read.format("gtiff_gbx").load("/Volumes/main/geo/imagery").createOrReplaceTempView("rasters")
# The tile table to export, and the folder to write on a Volume
table = "main.geo.imagery_tiles"
folder = "/Volumes/main/geo/exports/imagery_xyz"
"""

# What a folder holds after write_folder: the tile files, the marker the writer adds last, and the catalog
folder_listing = """imagery_xyz/
  .gbx-xyz.json
  tilejson.json
  5/16/11.png
  5/17/11.png
  6/32/22.png
  6/32/23.png
  ...
"""


def tile_frame(spark):
    from databricks.labs.gbx import register

    register(spark, only=["gbx_rst_xyzpyramid"])
    # One row per web tile for zoom 5 and 6: z, x, y and the PNG bytes
    tiles = spark.sql(
        "SELECT t.z, t.x, t.y, t.bytes FROM rasters, LATERAL gbx_rst_xyzpyramid(tile, 5, 6) t"
    )
    return tiles


def write_folder(spark, tiles, folder):
    from databricks.labs.gbx import register

    register(spark)
    # mode is required: Spark refuses a write with no mode. A tilejson.json goes beside the tiles.
    (
        tiles.write.format("xyz_gbx")
        .mode("append")
        .option("catalog", "tilejson")
        .save(folder)
    )
    return folder


def write_tms(spark, tiles, folder):
    from databricks.labs.gbx import register

    register(spark)
    # A TMS client counts rows from the south: the y of each file name is flipped
    tiles.write.format("xyz_gbx").mode("append").option("scheme", "tms").save(folder)
    return folder


def rerun(spark, tiles, folder):
    from databricks.labs.gbx import register

    register(spark)
    # The same write again is safe: a raster tile with the same bytes is skipped
    tiles.write.format("xyz_gbx").mode("append").save(folder)
    return folder


def overwrite(spark, tiles, folder):
    from databricks.labs.gbx import register

    register(spark)
    # overwrite clears a folder this writer made, then writes: use it to change a tile or to repair a stopped write
    tiles.write.format("xyz_gbx").mode("overwrite").save(folder)
    return folder


def mvt_folder(spark, tiles, folder):
    from databricks.labs.gbx import register

    register(spark)
    # MVT tiles are written as .pbf files. tileCompression=gzip compresses each one.
    (
        tiles.write.format("xyz_gbx")
        .mode("append")
        .option("tileCompression", "gzip")
        .save(folder)
    )
    return folder


def table_to_folder(spark, table, folder):
    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_folder

    # One slice of a tile table becomes a folder; the default mode is append
    gbx_tiles_to_folder(spark, table, folder, catalog="tilejson")
    return folder
