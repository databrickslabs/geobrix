"""Terrain tile examples -- single source of truth for docs/docs/writers/terrain-tiles.mdx and the terrain
sections of docs/docs/api/raster-functions.mdx. test_terrain_tiles_examples.py runs every function on Databricks.

The page shows each function's body. Names that stand for yours: ``spark`` (the session), ``dem`` (a view of DEM
tiles, SETUP), ``table`` (the tile table to write) and ``archive`` (a ``.pmtiles`` file on a Volume).
"""

SETUP = """# A view of DEM tiles: one row per GeoTIFF, the tile in the column `tile`
spark.read.format("gtiff_gbx").load("/Volumes/main/geo/dem").createOrReplaceTempView("dem")
# The tile table to write, and a PMTiles file on a Volume
table = "main.geo.terrain_tiles"
archive = "/Volumes/main/geo/exports/terrain.pmtiles"
"""

# The DEM the tests build: one degree, lon 7 to 8 and lat 46 to 47 (EPSG:4326), a hill in the middle.
# Web tile 8/133/90 lies inside it; zooms 6 to 8 give 6 tiles.
DEM_BOUNDS = (7.0, 46.0, 8.0, 47.0)
TILE = (8, 133, 90)

# One tile as SQL: the arguments after the tile address are optional
RENDER_SQL = """SELECT gbx_rst_terrainxyz(tile, 8, 133, 90) AS png
FROM dem
"""

# The options: 'terrarium' encoding, lossless WEBP, 512 pixels, and a DEM in feet turned into metres
RENDER_OPTIONS_SQL = """SELECT gbx_rst_terrainxyz(tile, 8, 133, 90, 'terrarium', 'WEBP', 512, 'bilinear', 0.0, 0.3048) AS webp
FROM dem
"""

# A pyramid as SQL: one row per tile that holds a height, for zoom 6 to 8
PYRAMID_SQL = """SELECT t.z, t.x, t.y, t.bytes
FROM dem, LATERAL gbx_rst_terrainpyramid(tile, 6, 8, 'terrain-rgb') t
"""


def render_tile(spark):
    from databricks.labs.gbx import register

    register(spark, only=["gbx_rst_terrainxyz"])
    # A tile with no height gives NULL, never a transparent image
    png = spark.sql(RENDER_SQL).first().png
    return png


def render_options(spark):
    from databricks.labs.gbx import register

    register(spark, only=["gbx_rst_terrainxyz"])
    webp = spark.sql(RENDER_OPTIONS_SQL).first().webp
    return webp


def write_terrain_tiles(spark, table):
    from databricks.labs.gbx import register
    from databricks.labs.gbx.tiles.functions import gbx_tiles_write

    register(spark, only=["gbx_rst_terrainpyramid"])
    # One row per tile: z, x, y and the image bytes
    tiles = spark.sql(PYRAMID_SQL)
    # encoding= records how the heights are packed, so a client can read the table's TileJSON
    gbx_tiles_write(tiles, table, encoding="terrain-rgb", metadata={"name": "terrain"})
    return table


def write_terrarium_tiles(spark, table):
    from databricks.labs.gbx import register
    from databricks.labs.gbx.tiles.functions import gbx_tiles_write

    register(spark, only=["gbx_rst_terrainpyramid"])
    # The pyramid and the table take the same encoding. WEBP is lossless
    tiles = spark.sql(
        "SELECT t.z, t.x, t.y, t.bytes FROM dem, LATERAL gbx_rst_terrainpyramid(tile, 6, 8, 'terrarium', 'WEBP') t"
    )
    gbx_tiles_write(tiles, table, encoding="terrarium")
    return table


def tilejson(spark, table):
    from databricks.labs.gbx.tiles.functions import gbx_tiles_tilejson

    doc = gbx_tiles_tilejson(spark, table, tiles_url="https://tiles.example.com/terrain/{z}/{x}/{y}.png")
    # "mapbox" for terrain-rgb, "terrarium" for terrarium: the names a client uses
    print(doc["encoding"])
    return doc


def to_pmtiles(spark, table, archive):
    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_pmtiles

    # The archive metadata carries the same encoding
    gbx_tiles_to_pmtiles(spark, table, archive)
    return archive


def decode_tile_table(spark, table):
    from databricks.labs.gbx import register

    register(spark, only=["gbx_rst_terraindecode", "gbx_rst_max"])
    # Each terrain tile becomes a one-band Float32 tile of heights in metres, in EPSG:3857
    heights = spark.sql(
        f"SELECT z, x, y, gbx_rst_terraindecode(tile, z, x, y, 'terrain-rgb') AS heights FROM {table} WHERE z = 8"
    )
    heights.createOrReplaceTempView("decoded")
    # A tile function cannot sit inside an aggregate: take each tile's maximum first, then the largest
    top = spark.sql("SELECT max(m) AS top FROM (SELECT gbx_rst_max(heights)[0] AS m FROM decoded)").first().top
    return top


def decode_archive(spark, archive):
    from databricks.labs.gbx import register

    register(spark, only=["gbx_rst_terraindecode", "gbx_rst_max"])
    # An archive of terrain tiles: read it, then decode. Name the encoding the archive uses.
    tiles = spark.read.format("pmtiles_gbx").option("source", "archive").load(archive)
    tiles.where("z = 8").createOrReplaceTempView("archive_tiles")
    # Take each tile's maximum first, then the largest: a tile function cannot sit inside an aggregate
    top = spark.sql(
        "SELECT max(m) AS top FROM (SELECT gbx_rst_max(gbx_rst_terraindecode(bytes, z, x, y, 'terrain-rgb'))[0] AS m "
        "FROM archive_tiles)"
    ).first().top
    return top
