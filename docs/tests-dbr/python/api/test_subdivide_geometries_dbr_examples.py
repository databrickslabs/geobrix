"""Runs the product-function examples of docs/docs/api/subdivide-geometries.mdx on Databricks.

The H3 cells of the parts equal the cells of the unsplit geometry, and the parts rebuild the geometry.
"""

import math
import os
import sys
from pathlib import Path

import pytest
import shapely

sys.path.insert(0, str(Path(__file__).parent))
import subdivide_geometries_dbr_examples as ex  # noqa: E402

pytestmark = pytest.mark.subdivide

SRID = 4326


def _wavy_circle(cx, cy, radius, vertices):
    """A lon/lat ring whose radius waves, so every vertex matters to the shape."""
    points = []
    for i in range(vertices):
        angle = 2 * math.pi * i / vertices
        r = radius * (1 + 0.15 * math.sin(7 * angle))
        points.append((cx + r * math.cos(angle), cy + r * math.sin(angle)))
    return shapely.Polygon(points)


FEATURES = {
    1: _wavy_circle(-0.12, 51.5, 0.05, 700),  # London, a few km across
    2: _wavy_circle(-2.24, 53.48, 0.04, 500),  # Manchester
}


@pytest.fixture(scope="module")
def setup(spark):
    from databricks.labs.gbx import register  # noqa: PLC0415

    try:
        spark.sql("SELECT st_geomfromtext('POINT (0 0)')").collect()
    except Exception as err:  # noqa: BLE001
        if os.environ.get("GBX_DBR_CLUSTER") == "1":
            raise  # on a cluster the product functions must exist: a missing one is a failure
        pytest.skip(f"Databricks product ST functions are not available here: {err}")
    register(spark, only=["gbx_st_subdivide"])
    rows = [(k, shapely.to_wkb(g, hex=False, include_srid=False)) for k, g in FEATURES.items()]
    spark.createDataFrame(rows, ["geo_id", "wkb"]).createOrReplaceTempView("features_wkb")
    spark.sql(f"CREATE OR REPLACE TEMP VIEW features AS SELECT geo_id, st_geomfromwkb(wkb, {SRID}) AS geom FROM features_wkb")
    spark.sql(ex.PARTS_SQL)
    return spark


def test_parts_are_numbered_and_within_the_limit(setup):
    rows = {r["geo_id"]: r for r in setup.sql(ex.CHECK_SQL).collect()}
    assert set(rows) == {1, 2}
    for row in rows.values():
        assert row["parts"] > 1
        assert row["most_vertices"] <= 256
        assert row["input_vertices"] <= row["part_vertices"] < 3 * row["input_vertices"]


def test_h3_cells_of_the_parts_equal_the_cells_of_the_unsplit_geometry(setup):
    from_parts = {(r["geo_id"], r["cell"]) for r in setup.sql(ex.H3_SQL).collect()}
    unsplit = {(r["geo_id"], r["cell"]) for r in setup.sql(ex.H3_UNSPLIT_SQL).collect()}
    assert len(unsplit) > 50
    assert from_parts == unsplit


def test_the_parts_rebuild_the_geometry(setup):
    rebuilt = {r["geo_id"]: shapely.from_wkb(bytes(r["wkb"])) for r in setup.sql(
        f"SELECT geo_id, st_asbinary(geom) AS wkb FROM ({ex.REBUILD_SQL})").collect()}
    assert set(rebuilt) == set(FEATURES)
    for geo_id, original in FEATURES.items():
        assert rebuilt[geo_id].symmetric_difference(original).area < 1e-9 * original.area


def test_a_split_explodes_to_one_row_per_piece(setup):
    from databricks.labs.gbx import register  # noqa: PLC0415

    register(setup, only=["gbx_st_split"])
    setup.sql(ex.SPLIT_EXPLODE_SQL).createOrReplaceTempView("split_pieces")
    rows = setup.sql("SELECT pos, st_asbinary(col) AS wkb FROM split_pieces ORDER BY pos").collect()
    assert [r["pos"] for r in rows] == [0, 1]
    pieces = [shapely.from_wkb(bytes(r["wkb"])) for r in rows]
    assert all(not p.is_empty for p in pieces), "both pieces hold area"
    assert sum(p.area for p in pieces) == pytest.approx(100.0), "the pieces add up to the input square"
    assert [p.area for p in pieces] == pytest.approx([50.0, 50.0])
