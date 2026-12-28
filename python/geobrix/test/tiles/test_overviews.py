"""gbx_tiles_build_overviews: coarser zooms of a tile table built from their children."""

import io
import json

import numpy as np
import pytest
from PIL import Image

from databricks.labs.gbx.tiles.errors import TileTableError
from databricks.labs.gbx.tiles.functions import (
    gbx_tiles_build_overviews,
    gbx_tiles_tilejson,
    gbx_tiles_write,
)

pytestmark = pytest.mark.delta


def png(v, s=4):
    buf = io.BytesIO()
    Image.fromarray(np.full((s, s, 4), (v, v, v, 255), dtype=np.uint8), "RGBA").save(
        buf, "PNG"
    )
    return buf.getvalue()


def level(z, xs, ys, v=100):
    return [(z, x, y, png(v)) for x in xs for y in ys]


@pytest.fixture
def table(spark, tmp_path):
    import databricks.labs.gbx as gbx

    gbx.register(spark)
    name = f"tiles_ov_{tmp_path.name[-8:]}".replace("-", "_")
    rows = level(4, range(4, 8), range(4, 8))  # 16 tiles at z4 -> 4 at z3 -> 1 at z2
    gbx_tiles_write(
        spark.createDataFrame(rows, "z INT, x INT, y INT, bytes BINARY"), name
    )
    yield name
    spark.sql(f"DROP TABLE IF EXISTS {name}")


def counts(spark, table):
    return {
        r.z: r.n
        for r in spark.sql(f"SELECT z, count(*) n FROM {table} GROUP BY z").collect()
    }


def props(spark, table):
    return {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}


def test_builds_each_level_from_the_one_below(spark, table):
    assert gbx_tiles_build_overviews(spark, table, 2) == table
    assert counts(spark, table) == {4: 16, 3: 4, 2: 1}
    p = props(spark, table)
    assert p["gbx.tiles.minzoom"] == "2"
    rec = json.loads(p["gbx.tiles.overviews"])
    assert (rec["from_z"], rec["built_to"], rec["resampling"]) == (4, 2, "average")


def test_overviews_property_is_not_tilejson_metadata(spark, table):
    gbx_tiles_build_overviews(spark, table, 2)
    assert "overviews" not in gbx_tiles_tilejson(spark, table)


def test_bounds_stay_the_finest_coverage(spark, table):
    before = props(spark, table)["gbx.tiles.bounds"]
    gbx_tiles_build_overviews(spark, table, 2)
    assert props(spark, table)["gbx.tiles.bounds"] == before


def test_builds_down_to_zoom_zero(spark, table):
    gbx_tiles_build_overviews(spark, table, 0)
    assert counts(spark, table)[0] == 1
    assert spark.sql(f"SELECT x, y FROM {table} WHERE z = 0").first() == (0, 0)


def test_rerun_is_a_noop(spark, table):
    gbx_tiles_build_overviews(spark, table, 2)
    version = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first().version
    gbx_tiles_build_overviews(spark, table, 2)
    assert spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first().version == version


def test_resume_continues_from_coarsest_built(spark, table):
    gbx_tiles_build_overviews(spark, table, 3)
    gbx_tiles_build_overviews(spark, table, 1)
    assert counts(spark, table) == {4: 16, 3: 4, 2: 1, 1: 1}


def test_refuses_levels_it_did_not_build(spark, table):
    gbx_tiles_write(
        spark.createDataFrame(level(3, [2], [2]), "z INT, x INT, y INT, bytes BINARY"),
        table,
        mode="merge",
    )
    with pytest.raises(TileTableError, match="replace=True"):
        gbx_tiles_build_overviews(spark, table, 2)


def test_replace_rebuilds_every_level_below(spark, table):
    gbx_tiles_write(
        spark.createDataFrame(level(1, [0], [0]), "z INT, x INT, y INT, bytes BINARY"),
        table,
        mode="merge",
    )
    gbx_tiles_build_overviews(spark, table, 2, replace=True)
    assert counts(spark, table) == {4: 16, 3: 4, 2: 1}  # z1 removed: no mixed pyramid


def test_refuses_another_resampling(spark, table):
    gbx_tiles_build_overviews(spark, table, 3)
    with pytest.raises(TileTableError, match="nearest"):
        gbx_tiles_build_overviews(spark, table, 2, resampling="nearest")


def test_refuses_bad_zoom_range(spark, table):
    with pytest.raises(TileTableError, match="min_z"):
        gbx_tiles_build_overviews(spark, table, 4)


def test_refuses_vector_tiles(spark, tmp_path):
    import mapbox_vector_tile

    name = f"tiles_mvt_{tmp_path.name[-8:]}".replace("-", "_")
    mvt = mapbox_vector_tile.encode(
        [{"name": "l", "features": [{"geometry": "POINT(1 1)", "properties": {}}]}]
    )
    gbx_tiles_write(
        spark.createDataFrame([(1, 0, 0, mvt)], "z INT, x INT, y INT, bytes BINARY"),
        name,
    )
    try:
        with pytest.raises(TileTableError, match="gbx_st_asmvt_pyramid"):
            gbx_tiles_build_overviews(spark, name, 0)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_groups_per_tileset(spark, tmp_path):
    name = f"tiles_ts_{tmp_path.name[-8:]}".replace("-", "_")
    rows = [("a",) + r for r in level(2, [0, 1], [0, 1])] + [
        ("b",) + r for r in level(2, [2, 3], [2, 3], 50)
    ]
    df = spark.createDataFrame(rows, "ts STRING, z INT, x INT, y INT, bytes BINARY")
    gbx_tiles_write(df, name, tileset_col="ts")
    try:
        gbx_tiles_build_overviews(spark, name, 1)
        got = sorted(
            tuple(r)
            for r in spark.sql(f"SELECT ts, x, y FROM {name} WHERE z = 1").collect()
        )
        assert got == [("a", 0, 0), ("b", 1, 1)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_dataframe_form_equals_table_form(spark, table):
    df = spark.createDataFrame(
        level(4, range(4, 8), range(4, 8)), "z INT, x INT, y INT, bytes BINARY"
    )
    out = gbx_tiles_build_overviews(spark, df, 2, from_z=4)
    gbx_tiles_build_overviews(spark, table, 2)
    a = sorted((r.z, r.x, r.y, bytes(r.bytes)) for r in out.collect())
    b = sorted((r.z, r.x, r.y, bytes(r.tile)) for r in spark.table(table).collect())
    assert a == b


def test_terrain_table_keeps_its_encoding(spark, tmp_path):
    import databricks.labs.gbx as gbx

    gbx.register(spark)
    name = f"tiles_dem_{tmp_path.name[-8:]}".replace("-", "_")
    buf = io.BytesIO()
    Image.fromarray(
        np.full((4, 4, 4), (1, 134, 160, 255), dtype=np.uint8), "RGBA"
    ).save(buf, "PNG")
    rows = [(2, x, y, buf.getvalue()) for x in (0, 1) for y in (0, 1)]
    gbx_tiles_write(
        spark.createDataFrame(rows, "z INT, x INT, y INT, bytes BINARY"),
        name,
        encoding="terrain-rgb",
    )
    try:
        gbx_tiles_build_overviews(spark, name, 1)
        assert counts(spark, name) == {2: 4, 1: 1}
        assert props(spark, name)["gbx.tiles.encoding"] == "terrain-rgb"
        assert (
            json.loads(props(spark, name)["gbx.tiles.overviews"])["encoding"]
            == "terrain-rgb"
        )
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
