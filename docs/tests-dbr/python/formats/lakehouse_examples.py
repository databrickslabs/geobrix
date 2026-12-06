"""Lakehouse table examples -- single source of truth for docs/docs/formats/delta-lake.mdx and iceberg.mdx.
test_lakehouse_examples.py runs every function on Databricks.

The page shows each function's body. Names that stand for yours: ``spark`` (the session), ``table`` (a Unity
Catalog table name such as ``main.geo.roads_serving``), ``source`` (a table with an ``id``, a ``name`` and a
``geometry`` GEOMETRY(4326) column), ``wkt`` (the search box as WKT in EPSG:4326) and ``out`` (a Volume folder).
"""


def create_serving_table(spark, table):
    # A geometry column cannot be a clustering key: cluster by a grid cell instead
    spark.sql(f"""
        CREATE OR REPLACE TABLE {table} (
          id BIGINT NOT NULL, cell BIGINT NOT NULL, geometry GEOMETRY(4326),
          xmin DOUBLE, ymin DOUBLE, xmax DOUBLE, ymax DOUBLE, name STRING
        ) CLUSTER BY (cell)""")


def load_serving_table(spark, table, source):
    import databricks.labs.gbx as gbx

    gbx.register(spark)  # registers gbx_quadbin_pointascell
    # A row with no point has no cell, and cell is NOT NULL: the filter skips such rows
    spark.sql(f"""
        INSERT INTO {table}
        SELECT id, cell, geometry, st_xmin(geometry), st_ymin(geometry), st_xmax(geometry), st_ymax(geometry), name
        FROM (SELECT *, gbx_quadbin_pointascell(st_x(p), st_y(p), 12) AS cell
              FROM (SELECT *, st_pointonsurface(geometry) AS p FROM {source}))
        WHERE cell IS NOT NULL""")


def query_box(spark, table, wkt):
    import databricks.labs.gbx as gbx

    gbx.register(spark)  # registers gbx_quadbin_polyfill; once per session is enough
    # Cells first (fast, uses the clustering), then the exact test
    return spark.sql(f"""
        WITH cells AS (SELECT explode(gbx_quadbin_polyfill('{wkt}', 12)) AS cell)
        SELECT DISTINCT r.id, r.name
        FROM {table} r JOIN cells USING (cell)
        WHERE st_intersects(r.geometry, st_geomfromwkt('{wkt}', 4326))""")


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
        CREATE OR REPLACE TABLE {table} (id BIGINT, cell BIGINT, geometry GEOMETRY(4326))
        USING ICEBERG CLUSTER BY (cell) TBLPROPERTIES ('format-version' = '3')""")
