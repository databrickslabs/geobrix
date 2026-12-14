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
    assert CATALOG[scale_naip_tiles.TILESET]["table"] == scale_naip_tiles.TABLE and CATALOG[scale_naip_tiles.TILESET]["archive"] is False
    assert CATALOG[scale_terrain.TERRAIN_TILESET]["table"] == scale_terrain.TERRAIN_TABLE
    assert CATALOG[scale_terrain.SLOPE_TILESET]["table"] == scale_terrain.PNG_TABLE
