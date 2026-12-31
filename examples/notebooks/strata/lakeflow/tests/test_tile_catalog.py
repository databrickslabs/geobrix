"""The tile catalog the app and the view `tiles` share: every tileset the app serves is in a table the view reads, with the tile type its table says."""

import json
import pathlib
import re

CATALOG = json.loads((pathlib.Path(__file__).resolve().parents[4] / "apps" / "strata" / "config" / "tile_catalog.json").read_text())["tilesets"]


def test_every_tileset_of_the_catalog_is_in_a_table_the_view_reads_with_that_tables_type():
    from tiles import _raster as T

    for name, c in CATALOG.items():
        assert c["table"] in T.VIEW_TABLES, f"{name}: table {c['table']} is not read by the view tiles. Fix: add it to VIEW_TABLES."
        part = T.view_part("c", "s", c["table"])
        assert f"'{c['type']}' AS tile_type" in part, f"{name}: the catalog says {c['type']}, the view says {part}"


def test_every_table_the_view_reads_holds_a_tileset_of_the_catalog_or_is_empty_by_design():
    from tiles import _raster as T

    held = {c["table"] for c in CATALOG.values()}
    assert set(T.VIEW_TABLES) - held == set(), "a table in the view that no tileset of the catalog lives in"


def test_the_timelapse_years_are_every_two_years_in_the_table_of_the_writer():
    from tiles import scale_timelapse as TL

    years = sorted(int(m.group(1)) for n in CATALOG if (m := re.fullmatch(r"naip_lease_a_(\d{4})", n)))
    assert years == list(range(2012, 2025, 2))
    assert all(CATALOG[f"naip_lease_a_{y}"]["table"] == TL.TABLE for y in years)


def test_the_scale_writers_write_the_tables_the_catalog_names():
    from tiles import scale_change, scale_naip_tiles, scale_terrain

    assert CATALOG[scale_change.TILESET]["table"] == scale_change.TILE_TABLE
    assert CATALOG[scale_naip_tiles.TILESET]["table"] == scale_naip_tiles.TABLE
    assert CATALOG[scale_terrain.TERRAIN_TILESET]["table"] == scale_terrain.TERRAIN_TABLE
    assert CATALOG[scale_terrain.SLOPE_TILESET]["table"] == scale_terrain.PNG_TABLE


def test_every_task_that_writes_a_tile_archive_rebuilds_the_tiles_view():
    """A task that writes tiles and an archive ends by rebuilding the view `tiles`, so no table the view reads is missing from it after a run."""
    folder = pathlib.Path(__file__).resolve().parents[1] / "tiles"
    writers = [p for p in sorted(folder.glob("*.py")) if "gbx_tiles_to_pmtiles(" in p.read_text() and p.name != "_terrain.py"]
    assert {p.name for p in writers} >= {"raster_task.py", "emit_task.py", "terrain_task.py", "change_task.py", "tiles_task.py", "relief_task.py", "scale_change.py", "scale_naip_tiles.py", "scale_terrain.py", "scale_timelapse.py"}
    for p in writers:
        assert "publish_tiles_view(" in p.read_text(), f"{p.name} writes tiles and does not call publish_tiles_view. Fix: end its publish step with T.publish_tiles_view(spark, c['catalog'], c['schema'])."


def test_a_time_keyed_entry_names_the_slice_the_view_names():
    """The app reads the timelapse's table by tileset and DATE; the view names each slice `<tileset>_<year>`: the two must say the same name."""
    from tiles import _raster as T

    keyed = {n: c for n, c in CATALOG.items() if "time_col" in c}
    assert len(keyed) == 7
    for name, c in keyed.items():
        assert f"{c['tileset']}_{c['token']}" == name and c["time"] == f"{c['token']}-01-01"
        assert c["time_col"] == T.SCALE_TABLES[c["table"]][2]
    assert {c["table"] for n, c in CATALOG.items() if T.SCALE_TABLES.get(c["table"], (0, 0, None))[2]} == {c["table"] for c in keyed.values()}


def test_the_app_is_granted_every_table_it_reads_a_tile_from():
    """The app reads each tileset from its own table, not through the view (whose owner's rights do not carry to a table): every table of the catalog is granted."""
    from serving import serving_task as ST
    from serving import _serving as S

    granted = set(S.READ_TABLES) | set(ST.TILE_BASE_TABLES)
    assert {c["table"] for c in CATALOG.values()} <= granted
