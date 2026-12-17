"""Lakehouse table examples -- single source of truth for docs/docs/formats/delta-lake.mdx and iceberg.mdx.
test_lakehouse_examples.py runs every function on Databricks.

The page shows each function's body. Names that stand for yours: ``spark`` (the session), ``table`` (a Unity
Catalog table name such as ``main.geo.roads_serving``), ``source`` (a table with an ``id``, a ``name`` and a
``geometry`` GEOMETRY(4326) column), ``wkt`` (the search box as WKT in EPSG:4326) and ``out`` (a Volume folder).
"""


def create_serving_table(spark, table):
    # A geometry column cannot be a clustering key: cluster by a geohash of one point of each feature
    spark.sql(f"""
        CREATE OR REPLACE TABLE {table} (
          id BIGINT NOT NULL, geohash STRING NOT NULL, geometry GEOMETRY(4326),
          xmin DOUBLE, ymin DOUBLE, xmax DOUBLE, ymax DOUBLE, name STRING
        ) CLUSTER BY (geohash)""")


def load_serving_table(spark, table, source):
    # Databricks built-in functions only. A row with no point has no geohash, and geohash is NOT NULL: skipped
    spark.sql(f"""
        INSERT INTO {table}
        SELECT id, geohash, geometry, st_xmin(geometry), st_ymin(geometry), st_xmax(geometry), st_ymax(geometry), name
        FROM (SELECT *, st_geohash(st_pointonsurface(geometry), 6) AS geohash FROM {source})
        WHERE geohash IS NOT NULL""")


def query_box(spark, table, bounds):
    x0, y0, x1, y1 = bounds
    wkt = f"POLYGON(({x0} {y0}, {x1} {y0}, {x1} {y1}, {x0} {y1}, {x0} {y0}))"
    # The bbox columns let Delta skip files by their statistics; the exact test follows
    return spark.sql(f"""
        SELECT id, name FROM {table}
        WHERE xmax >= {x0} AND xmin <= {x1} AND ymax >= {y0} AND ymin <= {y1}
          AND st_intersects(geometry, st_geomfromwkt('{wkt}', 4326))""")


def h3_cell(spark, source):
    # h3_longlatash3(longitude, latitude, resolution) is a Databricks function: no registration
    return spark.sql(f"""
        SELECT id, h3_longlatash3(st_x(p), st_y(p), 9) AS cell
        FROM (SELECT id, st_pointonsurface(geometry) AS p FROM {source})""")


def bng_cell(spark, source):
    import databricks.labs.gbx as gbx

    gbx.register(spark)  # registers gbx_bng_pointascell
    # geom is WKB or WKT in EPSG:27700: transform the point, then write it as WKB
    return spark.sql(f"""
        SELECT id, gbx_bng_pointascell(st_asbinary(st_transform(p, 27700)), '1km') AS cell
        FROM (SELECT id, st_pointonsurface(geometry) AS p FROM {source})""")


def time_travel_export(spark, table, out):
    from databricks.labs.gbx.geoparquet import gbx_geoparquet_write

    # Write version 0 of the table as GeoParquet, whatever the table holds now
    return gbx_geoparquet_write(spark, table, out, version_as_of=0, mode="overwrite")


def create_iceberg_table(spark, table):
    # Managed Iceberg with a geometry column needs format version 3
    spark.sql(f"""
        CREATE OR REPLACE TABLE {table} (id BIGINT, geohash STRING, geometry GEOMETRY(4326))
        USING ICEBERG CLUSTER BY (geohash) TBLPROPERTIES ('format-version' = '3')""")
