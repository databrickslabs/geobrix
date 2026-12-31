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


def _tile_paths():
    """`apps/strata/scripts/tile_paths.py` (pure Python, the paths of the series the cut and the schema scripts share), loaded by path."""
    import importlib.util

    path = pathlib.Path(__file__).resolve().parents[4] / "apps" / "strata" / "scripts" / "tile_paths.py"
    spec = importlib.util.spec_from_file_location("tile_paths", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_a_flight_is_read_from_its_step_in_the_series_and_every_other_tileset_from_its_own_archive():
    tp = _tile_paths()
    assert tp.archive_rel(CATALOG, "naip_lease_a_2012") == "naip_lease_a/2012.pmtiles"
    assert tp.archive_rel(CATALOG, "naip_lease_a_2024") == "naip_lease_a/2024.pmtiles"
    assert tp.archive_rel(CATALOG, "slope") == "slope.pmtiles"
    assert tp.archive_rel(CATALOG, "not_in_the_catalog") == "not_in_the_catalog.pmtiles"
    # the same path the server reads (`stepPath` in server/tiles/pmtilesVolume.ts): the series folder and the token
    for name, c in CATALOG.items():
        if "time_col" in c:
            assert tp.archive_rel(CATALOG, name) == f"{c['tileset']}/{c['token']}.pmtiles"


def test_the_schema_script_drops_the_flat_archives_a_series_replaced_by_the_rule_of_the_stats_task():
    """`scale_stats` marks a flat per-year archive `legacy_archive` when a series step holds its tileset: the schema script leaves the same ones out."""
    from serving import scale_stats as X

    tp = _tile_paths()
    names = ["naip_lease_a/2012.pmtiles", "naip_lease_a/2014.pmtiles", "naip_lease_a_2012.pmtiles", "naip_lease_a_2014.pmtiles", "naip_lease_a_2016.pmtiles",
             "slope.pmtiles", "naip.pmtiles", "naip_2012.pmtiles"]
    kept = tp.without_legacy(names)
    assert kept == ["naip_lease_a/2012.pmtiles", "naip_lease_a/2014.pmtiles", "naip_lease_a_2016.pmtiles", "slope.pmtiles", "naip.pmtiles", "naip_2012.pmtiles"]
    # the same verdict as the stats task's rule on the same objects
    stats = [X.row(("raster",), "tiles", f"tiles/{n}", "archive", 1, None, 1, 1, "x", None, 0) for n in names]
    X.decide_counts(stats, {})
    assert {r["object"].removeprefix("tiles/") for r in stats if r["rule"] == "legacy_archive"} == set(names) - set(kept)


def test_the_path_cases_the_server_also_reads_give_the_same_archive_path():
    """`config/tile_path_cases.json` is read by this test and by `pmtiles.series.test.ts` (`stepPath`): one case table pins both rules."""
    tp = _tile_paths()
    cases = json.loads((pathlib.Path(__file__).resolve().parents[4] / "apps" / "strata" / "config" / "tile_path_cases.json").read_text())
    assert len(cases["cases"]) >= 6
    for c in cases["cases"]:
        assert tp.archive_rel(cases["catalog"], c["name"]) == c["rel"], c
