"""Tile table examples -- single source of truth for docs/docs/writers/tile-tables.mdx and
docs/docs/api/tiles-functions.mdx. test_tile_tables_examples.py runs every function on Databricks.

The page shows each function's body. Names that stand for yours: ``spark`` (the session), ``roads`` (a table of
line features, SETUP), ``table`` (the tile table to write) and ``archive`` (a ``.pmtiles`` file on a Volume).
"""

SETUP = """# A table of line features: a name and the geometry as WKT in EPSG:4326
roads = "main.geo.roads"
# The tile table to write, and a PMTiles file on a Volume
table = "main.geo.roads_tiles"
archive = "/Volumes/main/geo/exports/roads.pmtiles"
"""

# The roads the tests load into ``roads``: two lines through the same tiles.
ROADS = [
    ("A1", "LINESTRING (-0.15 51.45, -0.10 51.50)"),
    ("A2", "LINESTRING (-0.30 51.55, -0.05 51.52)"),
]

# Two statements: the first computes the id, the second filters by it (a filter that calls the function scans the table)
WAREHOUSE_ID_SQL = """SELECT main.geo.gbx_tile_id(:z, :x, :y) AS tile_id
"""

WAREHOUSE_LOOKUP_SQL = """SELECT tile
FROM main.geo.roads_tiles
WHERE tile_id = :tile_id
"""


def write_pyramid(spark, roads, table):
    from databricks.labs.gbx import register
    from databricks.labs.gbx.tiles.functions import gbx_tiles_write

    register(spark, only=["gbx_st_asmvt_pyramid"])
    # One row per road and tile, for zoom 0 to 6. The tile table merges the roads of a tile.
    tiles = spark.sql(f"""
        SELECT t.z, t.x, t.y, t.mvt_bytes
        FROM {roads} r, LATERAL gbx_st_asmvt_pyramid(r.wkt, named_struct('name', r.name), 0, 6, 'roads') t
    """)
    gbx_tiles_write(tiles, table, payload_col="mvt_bytes", metadata={"name": "roads"})
    return table


def write_time_slices(spark, roads, table):
    from databricks.labs.gbx import register
    from databricks.labs.gbx.tiles.functions import gbx_tiles_write

    register(spark, only=["gbx_st_asmvt_pyramid"])
    pyramid = spark.sql(f"""
        SELECT t.z, t.x, t.y, t.mvt_bytes
        FROM {roads} r, LATERAL gbx_st_asmvt_pyramid(r.wkt, named_struct('name', r.name), 0, 6, 'roads') t
    """)
    # The same pyramid for two dates: the key of a tile is now (day, tile_id)
    days = spark.sql("SELECT explode(array(DATE'2026-01-01', DATE'2026-02-01')) AS day")
    gbx_tiles_write(pyramid.crossJoin(days), table, time_col="day", payload_col="mvt_bytes")
    return table


def write_tilesets(spark, roads, table):
    from databricks.labs.gbx import register
    from databricks.labs.gbx.tiles.functions import gbx_tiles_write

    register(spark, only=["gbx_st_asmvt_pyramid"])
    pyramid = spark.sql(f"""
        SELECT t.z, t.x, t.y, t.mvt_bytes
        FROM {roads} r, LATERAL gbx_st_asmvt_pyramid(r.wkt, named_struct('name', r.name), 0, 6, 'roads') t
    """)
    # Two tile sets in one table: the key of a tile is now (tileset, tile_id)
    sets = spark.sql("SELECT explode(array('roads', 'roads_draft')) AS tileset")
    gbx_tiles_write(pyramid.crossJoin(sets), table, tileset_col="tileset", payload_col="mvt_bytes")
    return table


def set_metadata(spark, table):
    from databricks.labs.gbx.tiles.functions import gbx_tiles_set_metadata, gbx_tiles_tilejson

    # Correct one tileset's name and attribution without rendering a tile; the other tileset keeps its own
    gbx_tiles_set_metadata(spark, table, {"name": "Roads (draft)", "attribution": "OpenStreetMap contributors"}, tileset="roads_draft")
    doc = gbx_tiles_tilejson(spark, table, tileset="roads_draft")
    print(doc["name"], "|", doc["attribution"])
    return doc


def merge_refresh(spark, roads, table):
    from databricks.labs.gbx import register
    from databricks.labs.gbx.tiles.functions import gbx_tiles_write

    register(spark, only=["gbx_st_asmvt_pyramid"])
    spark.sql(f"INSERT INTO {roads} VALUES ('A3', 'LINESTRING (2.30 48.85, 2.35 48.86)')")
    # A merge replaces each tile of the frame as a whole, so rebuild from every road
    tiles = spark.sql(f"""
        SELECT t.z, t.x, t.y, t.mvt_bytes
        FROM {roads} r, LATERAL gbx_st_asmvt_pyramid(r.wkt, named_struct('name', r.name), 0, 6, 'roads') t
    """)
    gbx_tiles_write(tiles, table, mode="merge", payload_col="mvt_bytes")
    return table


def lookup_tile(spark, table):
    from databricks.labs.gbx import register

    register(spark, only=["gbx_tile_id"])
    # Compute the id first, in its own statement ...
    tile_id = spark.sql("SELECT gbx_tile_id(:z, :x, :y) AS tile_id", args={"z": 6, "x": 31, "y": 21}).first().tile_id
    # ... then filter by the value: the filter holds no function call, so the table can skip files
    row = spark.sql(f"SELECT tile FROM {table} WHERE tile_id = :tile_id", args={"tile_id": tile_id}).first()
    # No row means an empty tile
    tile = None if row is None else bytes(row.tile)
    return tile


def lookup_tile_by_id(spark, table):
    from pmtiles.tile import zxy_to_tileid

    # A server computes the id itself and queries by the id: no Python call in the query
    z, x, y = 6, 31, 21
    tile_id = zxy_to_tileid(z, x, y)
    row = spark.sql(f"SELECT tile FROM {table} WHERE tile_id = :tile_id", args={"tile_id": tile_id}).first()
    return None if row is None else bytes(row.tile)


def lookup_tms_tile(spark, table):
    from pmtiles.tile import zxy_to_tileid

    # A TMS client counts rows from the south: flip y, compute the id, then query by the id
    z, x, y_tms = 6, 31, 42
    y = 2**z - 1 - y_tms
    row = spark.sql(f"SELECT tile FROM {table} WHERE tile_id = :tile_id", args={"tile_id": zxy_to_tileid(z, x, y)}).first()
    return None if row is None else bytes(row.tile)


def lookup_time_slice(spark, table):
    from pmtiles.tile import zxy_to_tileid

    # Filter by the time value and by the id, both computed before the query
    tile_id = zxy_to_tileid(6, 31, 21)
    row = spark.sql(
        f"SELECT tile FROM {table} WHERE day = DATE'2026-01-01' AND tile_id = :tile_id", args={"tile_id": tile_id}
    ).first()
    return None if row is None else bytes(row.tile)


def tilejson(spark, table):
    from databricks.labs.gbx.tiles.functions import gbx_tiles_tilejson

    doc = gbx_tiles_tilejson(spark, table, tiles_url="https://tiles.example.com/roads/{z}/{x}/{y}.pbf")
    print(sorted(doc))
    return doc


def to_pmtiles(spark, table, archive):
    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_pmtiles

    # One archive file, tiles in tile-id order; the table's type, zoom range and bounds go in the header
    gbx_tiles_to_pmtiles(spark, table, archive)
    return archive


def to_pmtiles_one_slice(spark, table, archive):
    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_pmtiles

    # An archive holds one slice: name the date of a time-keyed table
    gbx_tiles_to_pmtiles(spark, table, archive, time="2026-01-01")
    return archive


def from_pmtiles(spark, archive, table):
    from databricks.labs.gbx.tiles.functions import gbx_tiles_from_pmtiles

    # The header gives the tile type and compression; the archive's metadata becomes the table's
    gbx_tiles_from_pmtiles(spark, archive, table)
    return table


def from_pmtiles_one_slice(spark, archive, table):
    import datetime

    from databricks.labs.gbx.tiles.functions import gbx_tiles_from_pmtiles

    # An archive holds one slice: name the key column and the value of this archive, as the exported slice's date
    gbx_tiles_from_pmtiles(
        spark, archive, table, time=datetime.date(2026, 1, 1), time_col="day", mode="merge"
    )
    return table
