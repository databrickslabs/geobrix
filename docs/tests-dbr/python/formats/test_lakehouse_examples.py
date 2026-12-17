"""Runs every example of docs/docs/formats/delta-lake.mdx and iceberg.mdx on Databricks."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import lakehouse_examples as ex  # noqa: E402

BOUNDS = (-0.2, 51.4, 0.0, 51.6)  # x0, y0, x1, y1


def _source(gpq, short="roads_4326"):
    name = f"{gpq.catalog}.{gpq.schema}.{short}"
    gpq.spark.sql(
        f"CREATE OR REPLACE TABLE {name} AS SELECT id, name, st_geomfromwkt(w, 4326) AS geometry FROM VALUES "
        "(1, 'in', 'LINESTRING (-0.15 51.45, -0.10 51.50)'), (2, 'out', 'LINESTRING (2.30 48.85, 2.35 48.86)') "
        "t(id, name, w)"
    )
    return name


def test_serving_table_clusters_by_bbox(gpq):
    table = f"{gpq.catalog}.{gpq.schema}.roads_serving"
    ex.create_serving_table(gpq.spark, table)
    source = _source(gpq)
    gpq.spark.sql(f"INSERT INTO {source} VALUES (3, 'none', NULL)")  # no geometry, so no extent: skipped
    ex.load_serving_table(gpq.spark, table, source)
    detail = gpq.spark.sql(f"DESCRIBE DETAIL {table}").first()
    assert list(detail.clusteringColumns) == ["xmin", "ymin", "xmax", "ymax"]
    assert gpq.spark.table(table).count() == 2
    assert [r.name for r in ex.query_box(gpq.spark, table, BOUNDS).collect()] == ["in"]
    # The Lakebase section's key layout: a synced table's primary key (id) must be NOT NULL.
    nullable = {f.name: f.nullable for f in gpq.spark.table(table).schema.fields}
    assert nullable["id"] is False


def test_other_grid_keys(gpq):
    point = f"{gpq.catalog}.{gpq.schema}.london_point"
    gpq.spark.sql(
        f"CREATE OR REPLACE TABLE {point} AS "
        "SELECT 1 AS id, st_geomfromwkt('POINT (-0.1276 51.5072)', 4326) AS geometry"
    )
    assert ex.h3_cell(gpq.spark, point).first().cell == 617439388698673151
    bng = ex.bng_cell(gpq.spark, point).first().cell
    assert isinstance(bng, str) and bng.startswith("TQ")  # London lies in the TQ 100 km square


def test_time_travel_export(gpq):
    table = _source(gpq, "roads_history")
    gpq.spark.sql(f"DELETE FROM {table} WHERE id = 2")
    assert gpq.spark.table(table).count() == 1
    result = ex.time_travel_export(gpq.spark, table, gpq.volume + "/out/roads_v0")
    assert result["rows"] == 2


def test_iceberg_table(gpq):
    table = f"{gpq.catalog}.{gpq.schema}.roads_ice"
    ex.create_iceberg_table(gpq.spark, table)
    props = {r.key: r.value for r in gpq.spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
    assert props.get("format-version") == "3"
    gpq.spark.sql(f"INSERT INTO {table} SELECT 1, -0.12, 51.5, -0.12, 51.5, st_geomfromwkt('POINT (-0.12 51.5)', 4326)")
    t = gpq.spark.table(table)
    assert t.count() == 1
    assert t.schema["geometry"].dataType.simpleString() == "geometry(4326)"
    assert list(gpq.spark.sql(f"DESCRIBE DETAIL {table}").first().clusteringColumns) == ["xmin", "ymin", "xmax", "ymax"]
