"""Executes the overview examples of the tile-table and terrain-tile pages (Docker only).

A tile table is a Delta table, so the session is the local Delta one from ``zarr_delta.py``. Each test builds the
GeoTIFF and the table it needs, runs the page's function and asserts what the page says it does.
"""

import re
import sys
import uuid
from pathlib import Path

import numpy as np
import pytest

sys.path.insert(0, str(Path(__file__).parent))
sys.path.insert(0, str(Path(__file__).parent.parent))

import tile_overviews_examples as ex  # noqa: E402
import tile_pyramid_fixtures as fx  # noqa: E402
from zarr_delta import spark  # noqa: E402,F401

pytestmark = pytest.mark.delta_session  # runs after the tests that use the shared session

from databricks.labs.gbx.tiles.errors import TileTableError  # noqa: E402
from databricks.labs.gbx.tiles.functions import (  # noqa: E402
    gbx_tiles_build_overviews,
    gbx_tiles_tilejson,
)


@pytest.fixture
def table(spark):
    name = f"ovr_{uuid.uuid4().hex[:8]}"
    yield name
    spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.fixture
def rasters(spark, tmp_path):
    fx.imagery_tif(tmp_path / "imagery")
    fx.view_of(spark, tmp_path / "imagery", "rasters")
    return tmp_path


@pytest.fixture
def dem(spark, tmp_path):
    fx.dem_tif(tmp_path / "dem")
    fx.view_of(spark, tmp_path / "dem", "dem")
    return tmp_path


def per_zoom(spark, table):
    return {r.z: r.tiles for r in spark.sql(f"SELECT z, count(*) AS tiles FROM {table} GROUP BY z").collect()}


def shown(capsys):
    return capsys.readouterr().out.strip()


def ascii_table(output):
    """The lines of the ASCII table in an output (the note lines after it are left out)."""
    return [ln for ln in output.strip().splitlines() if ln[:1] in "+|"]


def table_of(output):
    """The ``z -> tiles`` pairs of an ASCII table."""
    return {int(z): int(n) for z, n in re.findall(r"^\|\s*(\d+)\|\s*(\d+)\|", output, re.M)}


def props(spark, table):
    return {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}


def test_render_finest_zoom_writes_only_zoom_6(spark, rasters, table):
    assert ex.render_finest_zoom(spark, table) == table
    assert per_zoom(spark, table) == {6: 6}


def test_build_overviews_prints_the_levels_of_its_output(spark, rasters, table, capsys):
    ex.render_finest_zoom(spark, table)
    capsys.readouterr()
    assert ex.build_overviews(spark, table) == table
    out = shown(capsys)
    assert ascii_table(out) == ascii_table(ex.build_overviews_output)  # the page shows what the call prints
    assert table_of(out) == per_zoom(spark, table)
    assert sorted(per_zoom(spark, table)) == [4, 5, 6]  # three levels, not a pyramid down to zoom 0
    p = props(spark, table)
    assert p["gbx.tiles.minzoom"] == "4" and p["gbx.tiles.maxzoom"] == "6"


def test_extend_overviews_continues_from_the_coarsest_level(spark, rasters, table, capsys):
    ex.render_finest_zoom(spark, table)
    ex.build_overviews(spark, table)
    capsys.readouterr()
    ex.extend_overviews(spark, table)
    out = shown(capsys)
    assert ascii_table(out) == ascii_table(ex.extend_overviews_output)
    assert table_of(out) == per_zoom(spark, table)


def test_other_settings_are_refused_until_replace(spark, rasters, table):
    ex.render_finest_zoom(spark, table)
    ex.build_overviews(spark, table)
    before = spark.table(table).where("z = 5").orderBy("x", "y").collect()
    with pytest.raises(TileTableError, match="Fix: .*replace=True"):
        gbx_tiles_build_overviews(spark, table, min_z=4, resampling="nearest")
    assert spark.table(table).where("z = 5").orderBy("x", "y").collect() == before  # the refusal changed nothing
    assert ex.rebuild_overviews(spark, table) == table
    assert sorted(per_zoom(spark, table)) == [4, 5, 6]
    assert spark.table(table).where("z = 5").orderBy("x", "y").collect() != before  # nearest, not average
    assert '"resampling": "nearest"' in props(spark, table)["gbx.tiles.overviews"]


def test_a_bad_setting_is_refused_before_anything_is_written(spark, rasters, table):
    """The page: the driver refuses it, stores no record and builds no level, so the corrected call needs no replace."""
    ex.render_finest_zoom(spark, table)
    for kwargs in ({"background": "red"}, {"resampling": "cubic"}):
        with pytest.raises(TileTableError, match="Fix:"):
            gbx_tiles_build_overviews(spark, table, min_z=4, **kwargs)
    assert per_zoom(spark, table) == {6: 6}
    assert "gbx.tiles.overviews" not in props(spark, table)
    gbx_tiles_build_overviews(spark, table, min_z=4, background="#ffffff")  # no replace=True
    assert sorted(per_zoom(spark, table)) == [4, 5, 6]


def test_the_frame_form_feeds_the_pmtiles_writer(spark, rasters, tmp_path):
    from pmtiles.reader import MmapSource, Reader

    archive = str(tmp_path / "out" / "imagery.pmtiles")
    (tmp_path / "out").mkdir()
    assert ex.overviews_of_a_frame(spark, archive) == archive
    with open(archive, "rb") as fh:
        reader = Reader(MmapSource(fh))
        header = reader.header()
        assert (header["min_zoom"], header["max_zoom"]) == (4, 6)
        assert reader.get(4, 8, 5) is not None and reader.get(6, 32, 22) is not None


def test_the_sql_level_equals_the_function_level(spark, rasters, table, monkeypatch):
    """One INSERT builds zoom 5 with the same bytes as gbx_tiles_build_overviews."""
    ex.render_finest_zoom(spark, table)
    reference = f"{table}_ref"
    try:
        ex.render_finest_zoom(spark, reference)
        gbx_tiles_build_overviews(spark, reference, min_z=5)
        monkeypatch.setattr(ex, "LEVEL_SQL", ex.LEVEL_SQL.replace("main.geo.imagery_tiles", table))
        assert ex.overviews_in_sql(spark, table) == table
        mine = {(r.x, r.y): (r.tile_id, bytes(r.tile)) for r in spark.table(table).where("z = 5").collect()}
        theirs = {(r.x, r.y): (r.tile_id, bytes(r.tile)) for r in spark.table(reference).where("z = 5").collect()}
        assert mine == theirs and len(mine) == 2
        # the INSERT writes rows only: the table properties keep the zoom range of the finest level
        p = props(spark, table)
        assert p["gbx.tiles.minzoom"] == "6" and "gbx.tiles.overviews" not in p
        assert gbx_tiles_tilejson(spark, table)["minzoom"] == 6  # the page says the TileJSON keeps this range
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {reference}")


def test_the_warehouse_statement_differs_only_in_the_function_names():
    """The warehouse form is the session form with the catalog and schema in front of each function."""
    session = ex.LEVEL_SQL.replace("gbx_tile_id", "main.geo.gbx_tile_id").replace(
        "gbx_rst_tileparent", "main.geo.gbx_rst_tileparent"
    )
    assert session == ex.WAREHOUSE_LEVEL_SQL


def test_the_warehouse_script_runs_the_warehouse_statement_for_each_level():
    """The script is the warehouse statement with `WHERE z = lvl`, run while lvl is above 4 (zoom 6 down to 5)."""
    level = " ".join(ex.WAREHOUSE_LEVEL_SQL.replace("WHERE z = 6", "WHERE z = lvl").split())
    script = " ".join(ex.WAREHOUSE_ALL_LEVELS_SQL.split())
    assert level.replace(")  ", ") ").rstrip() + ";" in script
    assert "DECLARE lvl INT DEFAULT 6" in script and "WHILE lvl > 4 DO" in script and "SET lvl = lvl - 1" in script


def test_a_second_insert_adds_the_level_again(spark, rasters, table, monkeypatch):
    """The INSERT does not check the key: run each level once (the page says so)."""
    ex.render_finest_zoom(spark, table)
    monkeypatch.setattr(ex, "LEVEL_SQL", ex.LEVEL_SQL.replace("main.geo.imagery_tiles", table))
    ex.overviews_in_sql(spark, table)
    ex.overviews_in_sql(spark, table)
    assert per_zoom(spark, table)[5] == 4


def test_terrain_overviews_average_heights(spark, dem, table):
    from databricks.labs.gbx.pyrx.core import terrain

    assert ex.render_finest_terrain_zoom(spark, table) == table
    finest = per_zoom(spark, table)
    assert list(finest) == [8]
    assert ex.build_terrain_overviews(spark, table) == table
    assert sorted(per_zoom(spark, table)) == [6, 7, 8]
    p = props(spark, table)
    assert p["gbx.tiles.encoding"] == "terrain-rgb" and p["gbx.tiles.minzoom"] == "6"

    def heights(row):
        return terrain.decode(terrain.read_image(bytes(row.tile)), "terrain-rgb")

    # a parent whose four children all exist is the mean of the 2 x 2 blocks of their heights
    tiles = {(r.z, r.x, r.y): r for r in spark.table(table).collect()}
    for (z, x, y), parent in tiles.items():
        if z != 7:
            continue
        kids = [tiles.get((8, 2 * x + dx, 2 * y + dy)) for dy in (0, 1) for dx in (0, 1)]
        if any(k is None for k in kids):
            continue
        h = [heights(k) for k in kids]
        canvas = np.block([[h[0], h[1]], [h[2], h[3]]])
        mean = canvas.reshape(256, 2, 256, 2).mean(axis=(1, 3))
        assert np.abs(heights(parent) - mean).max() <= 0.05 + 1e-6  # half a step of terrain-rgb (0.1 m)
        return
    pytest.fail("no zoom 7 tile had four children")


def test_the_sql_runs_once_for_each_level_with_the_zoom_changed(spark, rasters, table, monkeypatch):
    """The page: change `WHERE z = 6` to the next zoom and run it again, from the finest level down."""
    ex.render_finest_zoom(spark, table)
    register_sql = ex.LEVEL_SQL.replace("main.geo.imagery_tiles", table)
    assert "WHERE z = 6" in register_sql
    for z in (6, 5):
        monkeypatch.setattr(ex, "LEVEL_SQL", register_sql.replace("WHERE z = 6", f"WHERE z = {z}"))
        ex.overviews_in_sql(spark, table)
    assert per_zoom(spark, table) == {6: 6, 5: 2, 4: 1}


def test_the_terrain_sql_level_passes_the_encoding_and_equals_the_function_level(spark, dem, table, monkeypatch):
    """The terrain statement gives the bytes of gbx_tiles_build_overviews; without the encoding the bytes differ."""
    ex.render_finest_terrain_zoom(spark, table)
    reference = f"{table}_ref"
    try:
        ex.render_finest_terrain_zoom(spark, reference)
        gbx_tiles_build_overviews(spark, reference, min_z=7)
        statement = ex.TERRAIN_LEVEL_SQL.replace("main.geo.terrain_tiles", table)
        assert "'average', 'terrain-rgb')" in statement
        monkeypatch.setattr(ex, "TERRAIN_LEVEL_SQL", statement)
        assert ex.terrain_overviews_in_sql(spark, table) == table
        mine = {(r.x, r.y): (r.tile_id, bytes(r.tile)) for r in spark.table(table).where("z = 7").collect()}
        theirs = {(r.x, r.y): (r.tile_id, bytes(r.tile)) for r in spark.table(reference).where("z = 7").collect()}
        assert mine == theirs and mine
        # the same statement with no encoding averages the colour bytes: other tiles, and no error
        spark.sql(f"DELETE FROM {table} WHERE z = 7")
        monkeypatch.setattr(ex, "TERRAIN_LEVEL_SQL", statement.replace(", 'average', 'terrain-rgb')", ")"))
        ex.terrain_overviews_in_sql(spark, table)
        rgb = {(r.x, r.y): bytes(r.tile) for r in spark.table(table).where("z = 7").collect()}
        assert rgb.keys() == theirs.keys() and any(rgb[k] != theirs[k][1] for k in rgb)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {reference}")


def test_the_warehouse_terrain_statement_differs_only_in_the_function_names():
    session = ex.TERRAIN_LEVEL_SQL.replace("gbx_tile_id", "main.geo.gbx_tile_id").replace(
        "gbx_rst_tileparent", "main.geo.gbx_rst_tileparent"
    )
    assert session == ex.WAREHOUSE_TERRAIN_LEVEL_SQL
