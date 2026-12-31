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


def _agg_parents(frame, keys=(), payload="tile", resampling="average"):
    """One parent level of ``frame`` with the SQL aggregate ``gbx_rst_tileparent_agg``: the reference the build matches."""
    from pyspark.sql import functions as F

    from databricks.labs.gbx.rasterx import functions as rx

    keys = list(keys)
    return frame.groupBy(
        *keys,
        (F.col("z") - 1).alias("pz"),
        F.shiftrightunsigned("x", 1).alias("px"),
        F.shiftrightunsigned("y", 1).alias("py"),
    ).agg(
        rx.rst_tileparent_agg("z", "x", "y", payload, F.lit(resampling)).alias("p")
    ).select(*keys, F.col("pz").alias("z"), F.col("px").alias("x"), F.col("py").alias("y"), F.col("p").alias(payload))  # fmt: skip


def _merge_parents_of(spark, table, z):
    """Merge the parents of level z by hand, as a run that stopped before its record update would have."""
    level = spark.table(table).where(f"z = {z}").select("z", "x", "y", "tile")
    gbx_tiles_write(_agg_parents(level), table, mode="merge")


def _set_record(spark, table, **rec):
    base = {
        "resampling": "average",
        "encoding": None,
        "nodata_height": 0.0,
        "background": None,
    }
    value = json.dumps({**base, **rec}).replace("'", "''")
    spark.sql(
        f"ALTER TABLE {table} SET TBLPROPERTIES ('gbx.tiles.overviews' = '{value}')"
    )


def test_resume_after_a_stop_between_a_merge_and_its_record(spark, table):
    gbx_tiles_build_overviews(spark, table, 3)
    _merge_parents_of(spark, table, 3)  # z2 committed; the record still says built_to=3
    _set_record(spark, table, from_z=4, built_to=3, building=2)
    gbx_tiles_build_overviews(spark, table, 1)
    assert counts(spark, table) == {4: 16, 3: 4, 2: 1, 1: 1}
    rec = json.loads(props(spark, table)["gbx.tiles.overviews"])
    assert (rec["built_to"], "building" in rec) == (1, False)


def test_resume_after_a_stop_in_the_first_level(spark, table):
    _merge_parents_of(
        spark, table, 4
    )  # z3 committed; no record was updated past the first one
    _set_record(spark, table, from_z=4, built_to=4, building=3)
    gbx_tiles_build_overviews(spark, table, 2)
    assert counts(spark, table) == {4: 16, 3: 4, 2: 1}


def test_a_level_beside_the_one_being_built_is_still_foreign(spark, table):
    gbx_tiles_write(
        spark.createDataFrame(level(3, [2], [2]), "z INT, x INT, y INT, bytes BINARY"),
        table,
        mode="merge",
    )
    _set_record(spark, table, from_z=4, built_to=4, building=2)
    with pytest.raises(TileTableError, match="replace=True"):
        gbx_tiles_build_overviews(spark, table, 2)


def test_refuses_another_from_z_naming_both(spark, table):
    gbx_tiles_build_overviews(spark, table, 2)
    gbx_tiles_write(
        spark.createDataFrame(level(5, [8], [8]), "z INT, x INT, y INT, bytes BINARY"),
        table,
        mode="merge",
    )
    with pytest.raises(
        TileTableError, match=r'"from_z": 4.*"from_z": 5.*Fix: pass from_z=4 to extend'
    ) as e:
        gbx_tiles_build_overviews(spark, table, 2)
    assert "replace=True to rebuild from 5" in str(e.value)


def test_refuses_avif_tiles_with_a_raster_fix(spark, table):
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('gbx.tiles.tile_type' = 'avif')")
    with pytest.raises(
        TileTableError, match="Fix: write the tiles as PNG, WebP or JPEG"
    ):
        gbx_tiles_build_overviews(spark, table, 2)


def test_refuses_an_empty_table_and_an_empty_frame(spark, table):
    spark.sql(f"DELETE FROM {table}")
    with pytest.raises(TileTableError, match="Fix: write tiles"):
        gbx_tiles_build_overviews(spark, table, 2)
    empty = spark.createDataFrame([], "z INT, x INT, y INT, bytes BINARY")
    with pytest.raises(TileTableError, match="Fix: pass a frame with tiles"):
        gbx_tiles_build_overviews(spark, empty, 0)


@pytest.mark.parametrize("bad", ["not json", "[1]", '{"from_z": 4}'])
def test_refuses_a_malformed_record(spark, table, bad):
    spark.sql(
        f"ALTER TABLE {table} SET TBLPROPERTIES ('gbx.tiles.overviews' = '{bad}')"
    )
    with pytest.raises(TileTableError, match="malformed.*Fix: pass replace=True"):
        gbx_tiles_build_overviews(spark, table, 2)


def test_background_case_is_one_setting(spark, table):
    gbx_tiles_build_overviews(spark, table, 3, background="#FFFFFF")
    gbx_tiles_build_overviews(spark, table, 2, background="#ffffff")
    assert (
        json.loads(props(spark, table)["gbx.tiles.overviews"])["background"]
        == "#ffffff"
    )


@pytest.mark.parametrize("kind", ["STRING", "DATE", "TIMESTAMP"])
def test_groups_per_time_slice(spark, tmp_path, kind):
    """The time key goes through the pandas stage and back with its type and value."""
    name = f"tiles_tm_{tmp_path.name[-8:]}".replace("-", "_")
    rows = [("2024-01-01",) + r for r in level(2, [0, 1], [0, 1])] + [
        ("2024-02-01",) + r for r in level(2, [2, 3], [2, 3], 50)
    ]
    df = spark.createDataFrame(rows, "d STRING, z INT, x INT, y INT, bytes BINARY")
    df = df.withColumn("d", df["d"].cast(kind))
    gbx_tiles_write(df, name, time_col="d")
    try:
        gbx_tiles_build_overviews(spark, name, 0)
        assert dict(spark.table(name).dtypes)["d"] == kind.lower()
        got = sorted(
            tuple(r)
            for r in spark.sql(
                f"SELECT CAST(d AS STRING) d, z, x, y FROM {name} WHERE z < 2"
            ).collect()
        )
        want = [("2024-01-01", 0, 0, 0), ("2024-01-01", 1, 0, 0)]
        want += [("2024-02-01", 0, 0, 0), ("2024-02-01", 1, 1, 1)]
        if kind == "TIMESTAMP":
            want = [(w[0] + " 00:00:00",) + w[1:] for w in want]
        assert got == sorted(want)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_overwrite_of_the_same_shape_removes_the_record(spark, table):
    gbx_tiles_build_overviews(spark, table, 2)
    assert "gbx.tiles.overviews" in props(spark, table)
    gbx_tiles_write(
        spark.createDataFrame(
            level(4, range(4, 8), range(4, 8)), "z INT, x INT, y INT, bytes BINARY"
        ),
        table,
    )
    assert "gbx.tiles.overviews" not in props(spark, table)
    gbx_tiles_build_overviews(spark, table, 2)
    assert counts(spark, table) == {4: 16, 3: 4, 2: 1}


def test_overwrite_with_another_key_shape_leaves_no_record(spark, table):
    gbx_tiles_build_overviews(spark, table, 2)
    rows = [("2024-01-01",) + r for r in level(4, range(4, 8), range(4, 8))]
    df = spark.createDataFrame(rows, "d STRING, z INT, x INT, y INT, bytes BINARY")
    gbx_tiles_write(df, table, time_col="d")
    assert "gbx.tiles.overviews" not in props(spark, table)


BAD_SETTINGS = [
    ({"background": "red"}, "not a #rrggbb colour"),
    ({"background": "#12345g"}, "not a #rrggbb colour"),
    ({"resampling": "cubic"}, "unknown resampling"),
    ({"nodata_height": -5.0}, "nodata_height applies to terrain"),
]


@pytest.mark.parametrize("kwargs, message", BAD_SETTINGS)
def test_a_bad_setting_is_refused_before_anything_is_written(
    spark, table, kwargs, message
):
    """The driver refuses it: no record, no new row and no new table version, so nothing needs replace=True."""
    version = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first().version
    with pytest.raises(TileTableError, match=message) as refused:
        gbx_tiles_build_overviews(spark, table, 2, **kwargs)
    assert "Fix:" in str(refused.value)
    assert "gbx.tiles.overviews" not in props(spark, table)
    assert counts(spark, table) == {4: 16}
    assert spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first().version == version
    gbx_tiles_build_overviews(
        spark, table, 2
    )  # the corrected call runs, with no replace
    assert counts(spark, table) == {4: 16, 3: 4, 2: 1}


def test_a_terrain_table_refuses_mode_and_background_up_front(spark, tmp_path):
    import databricks.labs.gbx as gbx

    gbx.register(spark)
    name = f"tiles_dem_bad_{tmp_path.name[-8:]}".replace("-", "_")
    rows = [(2, x, y, png(1)) for x in (0, 1) for y in (0, 1)]
    gbx_tiles_write(
        spark.createDataFrame(rows, "z INT, x INT, y INT, bytes BINARY"),
        name,
        encoding="terrain-rgb",
    )
    try:
        for kwargs, message in [
            ({"resampling": "mode"}, "mode resampling is for categorical"),
            ({"background": "#000000"}, "leave background unset"),
        ]:
            with pytest.raises(TileTableError, match=message) as refused:
                gbx_tiles_build_overviews(spark, name, 1, **kwargs)
            assert "Fix:" in str(refused.value)
        assert "gbx.tiles.overviews" not in props(spark, name)
        assert counts(spark, name) == {2: 4}
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize("kwargs, message", BAD_SETTINGS[:3])
def test_the_frame_form_refuses_a_bad_setting_up_front(spark, table, kwargs, message):
    frame = spark.table(table).selectExpr("z", "x", "y", "tile AS bytes")
    with pytest.raises(TileTableError, match=message) as refused:
        gbx_tiles_build_overviews(spark, frame, 2, **kwargs)
    assert "Fix:" in str(refused.value)


# --- one write for the small levels, one record a write ---------------------------------------------------------------


def _rows(spark, table):
    return sorted(
        (r.z, r.x, r.y, bytes(r.tile))
        for r in spark.table(table).select("z", "x", "y", "tile").collect()
    )


def _versions(spark, table):
    return spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first().version


def _record_of(spark, table):
    return json.loads(props(spark, table)["gbx.tiles.overviews"])


@pytest.fixture
def per_level(monkeypatch):
    """Every level its own write, as for levels larger than TAIL_TILES."""
    from databricks.labs.gbx.tiles import _overviews

    monkeypatch.setattr(_overviews, "TAIL_TILES", 0)


@pytest.fixture
def twin(spark, tmp_path):
    """A second table holding the same finest level as ``table``."""
    name = f"tiles_tw_{tmp_path.name[-8:]}".replace("-", "_")
    rows = level(4, range(4, 8), range(4, 8))
    gbx_tiles_write(
        spark.createDataFrame(rows, "z INT, x INT, y INT, bytes BINARY"), name
    )
    yield name
    spark.sql(f"DROP TABLE IF EXISTS {name}")


def _varied(spark, name):
    """16 tiles at z4 with different values, so a parent built from the wrong children shows in its bytes."""
    rows = [
        (4, x, y, png(10 + 13 * x + 7 * y)) for x in range(4, 8) for y in range(4, 8)
    ]
    gbx_tiles_write(
        spark.createDataFrame(rows, "z INT, x INT, y INT, bytes BINARY"),
        name,
        mode="overwrite",
    )


@pytest.mark.parametrize("tail", [1, 4, 20_000])
def test_one_write_for_small_levels_gives_the_rows_of_one_write_a_level(
    spark, table, twin, monkeypatch, tail
):
    """tail 1: z4 and z3 alone, then z2 builds z1 and z0 in one write; 4: z3 builds the rest; 20,000: z4 builds all."""
    from databricks.labs.gbx.tiles import _overviews

    _varied(spark, table)
    _varied(spark, twin)
    monkeypatch.setattr(_overviews, "TAIL_TILES", 0)
    gbx_tiles_build_overviews(spark, table, 0)
    monkeypatch.setattr(_overviews, "TAIL_TILES", tail)
    gbx_tiles_build_overviews(spark, twin, 0)
    assert _rows(spark, twin) == _rows(spark, table)
    assert counts(spark, twin) == {4: 16, 3: 4, 2: 1, 1: 1, 0: 1}
    assert _record_of(spark, twin) == _record_of(spark, table)
    assert props(spark, twin)["gbx.tiles.minzoom"] == "0"


def test_one_write_a_level_and_one_record_a_write(spark, table, per_level):
    """Three levels one write each: one record before each write, one at the end (it was two records a level)."""
    before = _versions(spark, table)
    gbx_tiles_build_overviews(spark, table, 1)
    assert counts(spark, table) == {4: 16, 3: 4, 2: 1, 1: 1}
    # a write is two commits (the merge, then the zoom range and bounds); a record is one
    assert _versions(spark, table) - before <= 3 * 3 + 1


def test_small_levels_take_one_write_and_two_records(spark, table):
    before = _versions(spark, table)
    gbx_tiles_build_overviews(spark, table, 1)
    assert counts(spark, table) == {4: 16, 3: 4, 2: 1, 1: 1}
    assert _versions(spark, table) - before <= 4


class _Stop(Exception):
    pass


def _stop_write(monkeypatch, after_commit: bool, on_call: int = 1):
    """Stop the ``on_call``-th write of a build, before it commits or just after."""
    from databricks.labs.gbx.tiles import functions

    real, calls = functions.gbx_tiles_write, []

    def write(*args, **kwargs):
        calls.append(1)
        if len(calls) == on_call:
            if after_commit:
                real(*args, **kwargs)
            raise _Stop()
        return real(*args, **kwargs)

    monkeypatch.setattr(functions, "gbx_tiles_write", write)
    return lambda: monkeypatch.setattr(functions, "gbx_tiles_write", real)


@pytest.mark.parametrize("after_commit", [False, True])
def test_a_stop_in_the_one_write_of_small_levels_resumes(
    spark, table, twin, monkeypatch, after_commit
):
    _varied(spark, table)
    _varied(spark, twin)
    gbx_tiles_build_overviews(spark, twin, 0)
    restore = _stop_write(monkeypatch, after_commit)
    with pytest.raises(_Stop):
        gbx_tiles_build_overviews(spark, table, 0)
    rec = _record_of(spark, table)
    assert (rec["built_to"], rec["building"], rec["building_to"]) == (4, 3, 0)
    assert counts(spark, table) == (
        {4: 16, 3: 4, 2: 1, 1: 1, 0: 1} if after_commit else {4: 16}
    )
    restore()
    gbx_tiles_build_overviews(spark, table, 0)
    assert _rows(spark, table) == _rows(spark, twin)
    rec = _record_of(spark, table)
    assert (rec["built_to"], "building" in rec, "building_to" in rec) == (
        0,
        False,
        False,
    )
    version = _versions(spark, table)
    gbx_tiles_build_overviews(spark, table, 0)  # and a rerun is a no-op
    assert _versions(spark, table) == version


def test_a_resume_to_a_higher_min_z_drops_the_stopped_writes_lower_levels(
    spark, table, monkeypatch
):
    restore = _stop_write(monkeypatch, after_commit=True)
    with pytest.raises(_Stop):
        gbx_tiles_build_overviews(spark, table, 0)
    restore()
    gbx_tiles_build_overviews(spark, table, 2)
    assert counts(spark, table) == {4: 16, 3: 4, 2: 1}
    assert _record_of(spark, table)["built_to"] == 2
    gbx_tiles_build_overviews(
        spark, table, 0
    )  # the dropped levels are not foreign to a later call
    assert counts(spark, table) == {4: 16, 3: 4, 2: 1, 1: 1, 0: 1}


@pytest.mark.parametrize(
    "on_call, after_commit, recorded",
    [
        (2, False, (3, 2)),  # stopped in the second write, before it committed
        (
            2,
            True,
            (3, 2),
        ),  # stopped after the second write committed, before the next record
        (
            3,
            True,
            (2, 1),
        ),  # stopped after the last write committed, before the final record
    ],
)
def test_a_stop_between_records_of_one_write_a_level_resumes(
    spark, table, twin, monkeypatch, per_level, on_call, after_commit, recorded
):
    _varied(spark, table)
    _varied(spark, twin)
    gbx_tiles_build_overviews(spark, twin, 1)
    restore = _stop_write(monkeypatch, after_commit, on_call)
    with pytest.raises(_Stop):
        gbx_tiles_build_overviews(spark, table, 1)
    rec = _record_of(spark, table)
    assert (rec["built_to"], rec["building"], "building_to" in rec) == (
        *recorded,
        False,
    )
    restore()
    gbx_tiles_build_overviews(spark, table, 1)
    assert _rows(spark, table) == _rows(spark, twin)
    assert "building" not in _record_of(spark, table)


def test_a_stop_at_a_record_resumes(spark, table, twin, monkeypatch, per_level):
    """The record before the second write fails: the first write committed, the record still names it."""
    from databricks.labs.gbx.tiles import _overviews

    _varied(spark, table)
    _varied(spark, twin)
    gbx_tiles_build_overviews(spark, twin, 1)
    real, calls = _overviews._record, []

    def record(*args):
        calls.append(1)
        if len(calls) == 2:
            raise _Stop()
        return real(*args)

    monkeypatch.setattr(_overviews, "_record", record)
    with pytest.raises(_Stop):
        gbx_tiles_build_overviews(spark, table, 1)
    monkeypatch.setattr(_overviews, "_record", real)
    assert (_record_of(spark, table)["built_to"], counts(spark, table)[3]) == (4, 4)
    gbx_tiles_build_overviews(spark, table, 1)
    assert _rows(spark, table) == _rows(spark, twin)


def test_a_level_below_a_stopped_write_is_still_foreign(spark, table):
    gbx_tiles_write(
        spark.createDataFrame(level(1, [0], [0]), "z INT, x INT, y INT, bytes BINARY"),
        table,
        mode="merge",
    )
    _set_record(spark, table, from_z=4, built_to=4, building=3, building_to=2)
    with pytest.raises(TileTableError, match=r"zoom levels \[1\]"):
        gbx_tiles_build_overviews(spark, table, 0)


@pytest.mark.parametrize("stage_levels", [1, 4])
def test_each_level_of_a_pass_is_one_stage_of_one_line(
    spark, table, monkeypatch, capsys, stage_levels
):
    """A pass is a line of grouped stages, each read once: one stage per STAGE_LEVELS levels, and no level twice."""
    from databricks.labs.gbx.tiles import _overviews

    monkeypatch.setattr(_overviews, "STAGE_LEVELS", stage_levels)
    s = _overviews._settings("average", None, 0.0, None)
    lvl = spark.table(table).select("z", "x", "y", "tile")
    frame = _overviews._chain(lvl, [], "tile", s, 4, 0, tiles=16)
    frame.write.format("noop").mode("overwrite").save()
    frame.explain()  # the physical plan, printed by classic and Connect sessions alike
    plan = capsys.readouterr().out
    assert plan.count("FlatMapGroupsInPandas") == -(-4 // stage_levels), plan
    assert sorted((r.z, r.x, r.y) for r in frame.collect()) == sorted(
        (r.z, r.x, r.y) for r in _expected_keys(4, 0)
    )


def _expected_keys(top, low):
    from types import SimpleNamespace

    keys, cur = [], {(x, y) for x in range(4, 8) for y in range(4, 8)}
    for z in range(top, low, -1):
        cur = {(x >> 1, y >> 1) for x, y in cur}
        keys += [SimpleNamespace(z=z - 1, x=x, y=y) for x, y in cur]
    return keys


@pytest.mark.parametrize(
    "stage_levels, tail", [(1, 20_000), (2, 20_000), (4, 0), (4, 20_000)]
)
def test_the_build_gives_the_bytes_of_the_sql_aggregate(
    spark, tmp_path, monkeypatch, stage_levels, tail
):
    """Every level, of two tilesets, against gbx_rst_tileparent_agg applied one level at a time."""
    from databricks.labs.gbx.tiles import _overviews

    name = f"tiles_ag_{tmp_path.name[-8:]}".replace("-", "_")
    rows = [
        ("a", 5, x, y, png(10 + 13 * x + 7 * y))
        for x in range(8, 16)
        for y in range(8, 16)
        if (x + y) % 5
    ]
    rows += [
        ("b", 5, x, y, png(200 - 9 * x)) for x in range(20, 24) for y in range(20, 24)
    ]
    df = spark.createDataFrame(rows, "ts STRING, z INT, x INT, y INT, bytes BINARY")
    gbx_tiles_write(df, name, tileset_col="ts")
    try:
        monkeypatch.setattr(_overviews, "STAGE_LEVELS", stage_levels)
        monkeypatch.setattr(_overviews, "TAIL_TILES", tail)
        gbx_tiles_build_overviews(spark, name, 0)
        got = sorted(
            (r.ts, r.z, r.x, r.y, bytes(r.tile))
            for r in spark.table(name).where("z < 5").collect()
        )
        cur, want = (
            spark.table(name).where("z = 5").select("ts", "z", "x", "y", "tile"),
            [],
        )
        for _ in range(5):
            cur = _agg_parents(cur, ["ts"])
            want += [(r.ts, r.z, r.x, r.y, bytes(r.tile)) for r in cur.collect()]
            cur = spark.createDataFrame(cur.collect(), cur.schema)
        assert got == sorted(want)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_a_resume_writes_a_stopped_multi_level_write_again_in_one_write(
    spark, table, twin, monkeypatch
):
    """Even when the threshold would now write one level at a time, so no level of it is left out of the record."""
    from databricks.labs.gbx.tiles import _overviews

    _varied(spark, table)
    _varied(spark, twin)
    gbx_tiles_build_overviews(spark, twin, 0)
    restore = _stop_write(monkeypatch, after_commit=True)
    with pytest.raises(_Stop):
        gbx_tiles_build_overviews(spark, table, 0)
    restore()
    monkeypatch.setattr(_overviews, "TAIL_TILES", 0)
    restore = _stop_write(monkeypatch, after_commit=True)
    with pytest.raises(_Stop):
        gbx_tiles_build_overviews(spark, table, 0)
    rec = _record_of(spark, table)
    assert (rec["built_to"], rec["building"], rec["building_to"]) == (4, 3, 0)
    restore()
    gbx_tiles_build_overviews(spark, table, 0)
    assert _rows(spark, table) == _rows(spark, twin)


# --- bounds of a stage group, and more stop points ---------------------------------------------------------------------


@pytest.mark.parametrize("stage_levels", [1, 4])
def test_a_stage_group_holds_at_most_four_to_the_stage_levels_tiles(
    spark, monkeypatch, stage_levels
):
    """At a stage's top zoom and at a zoom that only passes through alike, so no Python call holds more."""
    from pyspark.sql import functions as F

    from databricks.labs.gbx.tiles import _overviews

    monkeypatch.setattr(_overviews, "STAGE_LEVELS", stage_levels)
    side = 64  # 4,096 tiles a zoom, at z6 and z5 (as a stage of top 5 sees the z6 rows it passes through)
    frame = (
        spark.range(side * side)
        .select(
            F.lit("a").alias("ts"),
            (F.col("id") % side).cast("int").alias("x"),
            (F.col("id") / side).cast("int").alias("y"),
        )
        .crossJoin(spark.createDataFrame([(5,), (6,)], "z INT"))
    )
    staged, by = _overviews._stage_groups(frame, ["ts"])
    sizes = [r[0] for r in staged.groupBy(*by).count().select("count").collect()]
    assert max(sizes) == 4**stage_levels
    assert sum(sizes) == 2 * side * side

    calls = []
    real = _overviews._stage_groups

    def counted(*args):
        calls.append(1)
        return real(*args)

    monkeypatch.setattr(_overviews, "_stage_groups", counted)
    s = _overviews._settings("average", None, 0.0, None)
    lvl = spark.createDataFrame(
        level(4, range(4, 8), range(4, 8)), "z INT, x INT, y INT, tile BINARY"
    )
    _overviews._chain(lvl, [], "tile", s, 4, 0, tiles=16)
    assert len(calls) == -(-4 // stage_levels)  # every stage groups its rows this way


def test_a_replace_that_stops_before_its_delete_is_refused_without_replace(
    spark, table, monkeypatch
):
    """The record goes before the delete: the levels left are not taken as built by a call without replace."""
    gbx_tiles_build_overviews(spark, table, 2)
    real = type(spark).sql

    def sql(self, query, *args, **kwargs):
        if query.startswith(f"DELETE FROM {table}"):
            raise _Stop()
        return real(self, query, *args, **kwargs)

    # on the class, undone as the block ends: a patch of the shared session's own attribute would leave that attribute
    # behind (monkeypatch puts the bound method back on the instance), hiding a later test's patch of the class
    with monkeypatch.context() as m:
        m.setattr(type(spark), "sql", sql)
        with pytest.raises(_Stop):
            gbx_tiles_build_overviews(spark, table, 2, replace=True)
    assert "gbx.tiles.overviews" not in props(spark, table)
    assert counts(spark, table) == {4: 16, 3: 4, 2: 1}
    with pytest.raises(TileTableError, match=r"zoom levels \[2, 3\]"):
        gbx_tiles_build_overviews(spark, table, 2)
    gbx_tiles_build_overviews(spark, table, 2, replace=True)
    assert counts(spark, table) == {4: 16, 3: 4, 2: 1}


def test_a_stop_after_the_stale_delete_and_before_the_record_resumes(
    spark, table, twin, monkeypatch
):
    """A stopped write of z3 to z0, then a call to min_z 2 that stops after it drops z1 and z0."""
    from databricks.labs.gbx.tiles import _overviews

    _varied(spark, table)
    _varied(spark, twin)
    gbx_tiles_build_overviews(spark, twin, 2)
    restore = _stop_write(monkeypatch, after_commit=True)
    with pytest.raises(_Stop):
        gbx_tiles_build_overviews(spark, table, 0)
    restore()
    real = _overviews._record

    def record(*args):
        raise _Stop()

    monkeypatch.setattr(_overviews, "_record", record)
    with pytest.raises(_Stop):
        gbx_tiles_build_overviews(spark, table, 2)
    monkeypatch.setattr(_overviews, "_record", real)
    assert counts(spark, table) == {4: 16, 3: 4, 2: 1}
    rec = _record_of(spark, table)
    assert (rec["built_to"], rec["building"], rec["building_to"]) == (4, 3, 0)
    gbx_tiles_build_overviews(spark, table, 2)
    assert _rows(spark, table) == _rows(spark, twin)
    assert _record_of(spark, table)["built_to"] == 2


@pytest.mark.parametrize("after_commit", [False, True])
def test_a_resume_to_a_lower_min_z_after_a_stopped_write_of_small_levels(
    spark, table, twin, monkeypatch, after_commit
):
    _varied(spark, table)
    _varied(spark, twin)
    gbx_tiles_build_overviews(spark, twin, 0)
    restore = _stop_write(monkeypatch, after_commit)
    with pytest.raises(_Stop):
        gbx_tiles_build_overviews(spark, table, 2)
    restore()
    rec = _record_of(spark, table)
    assert (rec["built_to"], rec["building"], rec["building_to"]) == (4, 3, 2)
    gbx_tiles_build_overviews(spark, table, 0)
    assert _rows(spark, table) == _rows(spark, twin)
    assert _record_of(spark, table)["built_to"] == 0


# --- a changed from_z level, a malformed record under replace, a tile table as the frame -------------------------------


def _merge(spark, table, rows):
    gbx_tiles_write(
        spark.createDataFrame(rows, "z INT, x INT, y INT, bytes BINARY"),
        table,
        mode="merge",
    )


STALE = "changed after the overviews were built.*Fix: pass replace=True to rebuild from the changed level"


def test_a_rerun_after_tiles_are_added_at_from_z_is_refused(spark, table):
    gbx_tiles_build_overviews(spark, table, 2)
    _merge(spark, table, level(4, [8], [8]))
    with pytest.raises(TileTableError, match=STALE):
        gbx_tiles_build_overviews(spark, table, 2)
    gbx_tiles_build_overviews(spark, table, 2, replace=True)
    assert counts(spark, table) == {4: 17, 3: 5, 2: 2}
    version = _versions(spark, table)
    gbx_tiles_build_overviews(
        spark, table, 2
    )  # the rebuilt record matches: a no-op again
    assert _versions(spark, table) == version


def test_a_rerun_after_tiles_change_in_place_at_from_z_is_refused(spark, table):
    gbx_tiles_build_overviews(spark, table, 2)
    _merge(spark, table, [(4, 4, 4, png(200))])  # same key, other bytes
    with pytest.raises(TileTableError, match=STALE):
        gbx_tiles_build_overviews(spark, table, 2)


def test_an_unchanged_rerun_records_a_fingerprint_and_stays_a_noop(spark, table):
    gbx_tiles_build_overviews(spark, table, 2)
    fp = _record_of(spark, table)["fingerprint"]
    assert fp["tiles"] == 16 and fp["hash"].lstrip("-").isdigit()
    version = _versions(spark, table)
    gbx_tiles_build_overviews(spark, table, 2)
    assert _versions(spark, table) == version


def test_a_record_with_no_fingerprint_is_not_checked(spark, table):
    """A record of an earlier build has no fingerprint: the rerun is not refused (a changed level is unknown)."""
    gbx_tiles_build_overviews(spark, table, 2)
    _set_record(spark, table, from_z=4, built_to=2)
    _merge(spark, table, level(4, [8], [8]))
    version = _versions(spark, table)
    gbx_tiles_build_overviews(spark, table, 2)
    assert _versions(spark, table) == version
    gbx_tiles_build_overviews(
        spark, table, 1
    )  # a resume writes the fingerprint with its records
    assert _record_of(spark, table)["fingerprint"]["tiles"] == 17


@pytest.mark.parametrize("bad", ["not json", "[1]", '{"from_z": 4}'])
def test_replace_rebuilds_over_a_malformed_record(spark, table, bad):
    spark.sql(
        f"ALTER TABLE {table} SET TBLPROPERTIES ('gbx.tiles.overviews' = '{bad}')"
    )
    gbx_tiles_build_overviews(spark, table, 2, replace=True)
    assert counts(spark, table) == {4: 16, 3: 4, 2: 1}
    assert _record_of(spark, table)["built_to"] == 2


def test_the_frame_form_of_a_tile_table_equals_the_table_form(spark, table, twin):
    """``spark.table(t)`` has tile_id: it is no group key, and each output row gets the tile_id of its z, x and y."""
    _varied(spark, table)
    _varied(spark, twin)
    out = gbx_tiles_build_overviews(spark, spark.table(twin), 2)
    gbx_tiles_build_overviews(spark, table, 2)
    assert out.columns == spark.table(table).columns
    a = sorted((r.tile_id, r.z, r.x, r.y, bytes(r.tile)) for r in out.collect())
    b = sorted(
        (r.tile_id, r.z, r.x, r.y, bytes(r.tile)) for r in spark.table(table).collect()
    )
    assert a == b
