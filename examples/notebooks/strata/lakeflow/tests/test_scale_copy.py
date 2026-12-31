"""The SQL of the scale-table copy (setup/scale_copy.py): what it reads on the source and makes on the target. No workspace."""

import pytest
from setup import scale_copy as sc

COLS = [("id", "bigint"), ("name", "string"), ("geom", "geometry(4326)")]


def test_the_source_read_takes_a_geometry_as_wkb_in_column_order():
    sql = sc.export_select("cat.strata", "scale_change_polygons", COLS)
    assert sql == "SELECT `id`, `name`, st_asbinary(`geom`) AS `geom` FROM cat.strata.scale_change_polygons"


def test_the_load_makes_the_geometry_again_with_the_columns_srid_and_marks_the_table():
    path = sc.parquet_path("cat.strata.data", "scale_change_polygons")
    assert path == "/Volumes/cat/strata/data/scale_copy/scale_change_polygons.parquet"
    sql = sc.load_sql("tcat.strata", "scale_change_polygons", COLS + [("g26913", "geometry(26913)")], path, "scat.strata", comment="it's a table")
    assert sql.startswith("CREATE OR REPLACE TABLE tcat.strata.scale_change_polygons COMMENT 'it''s a table' TBLPROPERTIES ('strata.scale_copy_from' = 'scat.strata') AS\n")
    assert "st_geomfromwkb(`geom`, 4326) AS `geom`" in sql and "st_geomfromwkb(`g26913`, 26913) AS `g26913`" in sql
    assert "`id`, `name`," in sql and f"read_files('{path}', format => 'parquet')" in sql


def test_a_geometry_type_without_an_srid_is_4326():
    assert sc.srid_of("geometry(any)") == 4326 and sc.srid_of("GEOMETRY(3857)") == 3857 and sc.srid_of("geometry") == 4326


def test_the_checksum_is_the_same_text_on_both_sides_and_hashes_a_geometry_as_wkb():
    a = sc.checksum_select("scat.strata", "t", COLS)
    b = sc.checksum_select("tcat.strata", "t", COLS)
    assert a.replace("scat", "X") == b.replace("tcat", "X")
    assert "xxhash64(`id`, `name`, st_asbinary(`geom`))" in a and a.startswith("SELECT count(*) AS n,")


def test_the_copy_never_replaces_a_table_it_did_not_make():
    assert sc.mark_show("tcat.strata", "scale_screening") == "SHOW TBLPROPERTIES tcat.strata.scale_screening ('strata.scale_copy_from')"
    assert "table_name = 'scale_screening'" in sc.exists_select("tcat.strata", "scale_screening")
    assert sc.has_mark([["strata.scale_copy_from", "scat.strata"]])
    assert not sc.has_mark([["Table tcat.strata.scale_screening does not have property: strata.scale_copy_from"]]) and not sc.has_mark([])


def test_the_tables_are_the_ones_the_apps_scale_queries_and_grants_read():
    from pathlib import Path

    from serving import serving_task

    assert set(sc.TABLES) - {"scale_screening_aoi"} <= set(serving_task.SCALE_TABLES)
    assert sc.FUNCTION in serving_task.SCALE_FUNCTIONS
    app = Path(__file__).resolve().parents[4] / "apps" / "strata" / "config" / "queries"
    text = " ".join(p.read_text() for p in app.glob("scale_*.sql"))
    for t in ("scale_aoi", "scale_change_summary", "scale_change_polygons", "scale_screening"):
        assert t in text, t


def test_the_steps_are_checked_and_a_schema_needs_both_parts():
    base = ["--from-profile", "a", "--from-schema", "c.s", "--from-warehouse", "w", "--to-profile", "b", "--to-schema", "c2.s", "--to-warehouse", "w2", "--to-volume", "c2.s.v"]
    assert sc.parse_args(base).steps == ["export", "load", "function", "check"]
    with pytest.raises(SystemExit):
        sc.parse_args(base + ["--steps", "load,nope"])
    with pytest.raises(SystemExit):
        sc.parse_args([*base[:3], "justone", *base[4:]])


def test_the_stats_tables_are_a_group_of_their_own_and_replace_a_target_table_only_by_name():
    base = ["--from-profile", "a", "--from-schema", "c.s", "--from-warehouse", "w", "--to-profile", "b", "--to-schema", "c2.s", "--to-warehouse", "w2", "--to-volume", "c2.s.v"]
    assert sc.parse_args(base).tables == sc.TABLES  # the default never touches the stats tables
    ns = sc.parse_args(base + ["--tables", "stats", "--replace", "scale_stats,bigger_runs"])
    assert ns.tables == ("scale_stats", "scale_summary", "bigger_runs", "scale_cost") and ns.replace == {"scale_stats", "bigger_runs"}
    with pytest.raises(SystemExit):
        sc.parse_args(base + ["--tables", "stats", "--replace", "scale_screening"])  # a table the group does not copy
    with pytest.raises(SystemExit):
        sc.parse_args(base + ["--tables", "nope"])


def test_the_scale_stats_task_reads_the_same_mark_and_skips_a_copied_table():
    from serving import scale_stats

    assert scale_stats.COPY_MARK == sc.MARK
    assert set(sc.STATS_TABLES) == {scale_stats.STATS_TABLE, scale_stats.SUMMARY_TABLE, scale_stats.RUNS_TABLE, scale_stats.COST_TABLE}
    assert scale_stats.skip_message({}) is None
    msg = scale_stats.skip_message({"scale_stats": "scat.strata", "scale_summary": "scat.strata"})
    assert msg.startswith("SKIP scale_stats: scale_stats, scale_summary were copied from scat.strata by setup/scale_copy.py") and "Fix:" in msg

    class Row(tuple):
        pass

    class Spark:
        def __init__(self, props):
            self.props = props

        def sql(self, statement):
            table = statement.split()[-1].split(".")[-1]
            if table not in self.props:
                raise RuntimeError("TABLE_OR_VIEW_NOT_FOUND")
            rows = [Row(("delta.minReaderVersion", "1"))] + ([Row((sc.MARK, self.props[table]))] if self.props[table] else [])
            return type("R", (), {"collect": lambda self_: rows})()

    spark = Spark({"scale_stats": "scat.strata", "scale_summary": None, "bigger_runs": "scat.strata"})  # cost is not there at all
    assert scale_stats.copied_tables(spark, "tcat.strata") == {"scale_stats": "scat.strata", "bigger_runs": "scat.strata"}


def test_the_scale_archives_are_the_tile_catalog_tilesets_whose_table_is_a_scale_one():
    import json

    cat = json.loads(open(sc.TILE_CATALOG).read())
    names = sc.scale_archives(cat)
    assert {"naip_aoi_s", "change_aoi_s", "slope_aoi_s", "terrain_aoi_s", "naip_lease_a_2012", "naip_lease_a_2024"} <= set(names)
    assert not {"naip", "vector_basin", "cir_2012", "emit_ch4"} & set(names)  # hero tilesets are built where the talk runs
    assert sc.volume_file("c.s.v", "naip_aoi_s") == "/Volumes/c/s/v/tiles/naip_aoi_s.pmtiles"
    base = ["--from-profile", "a", "--from-schema", "c.s", "--from-warehouse", "w", "--to-profile", "b", "--to-schema", "c2.s", "--to-warehouse", "w2", "--to-volume", "c2.s.v"]
    with pytest.raises(SystemExit):
        sc.parse_args(base + ["--steps", "archives"])  # no --from-volume
    assert sc.parse_args(base + ["--steps", "archives", "--from-volume", "c.s.v", "--archive-names", "naip_aoi_s"]).archive_names == ["naip_aoi_s"]


class _Vol:
    """One side of the copy: an in-memory Volume with the three Files API calls the archives step makes."""

    def __init__(self, files=None):
        self.files = dict(files or {})
        self.dirs = []
        outer = self

        class Files:
            def download(self, path):
                import io

                if path not in outer.files:
                    raise FileNotFoundError(path)
                return type("R", (), {"contents": io.BytesIO(outer.files[path])})()

            def upload(self, path, fh, overwrite=False):
                outer.files[path] = fh.read()

            def create_directory(self, path):
                outer.dirs.append(path)

        self.w = type("W", (), {"files": Files()})()


ROOT = b'{"time": {"tokens": ["2012", "2014"], "unit": "year"}}'


def _catalog():
    import json

    return json.loads(open(sc.TILE_CATALOG).read())


def test_the_timelapse_is_one_series_unit_and_every_other_archive_a_flat_one():
    flat, series = sc.archive_units(_catalog())
    assert series == ["naip_lease_a"] and not any(n.startswith("naip_lease_a_") for n in flat)
    assert {"naip_aoi_s", "change_aoi_s", "slope_aoi_s", "terrain_aoi_s"} <= set(flat)
    # naming a flight or the series chooses the series; naming a flat tileset chooses it alone
    assert sc.archive_units(_catalog(), ["naip_lease_a_2012"]) == ([], ["naip_lease_a"])
    assert sc.archive_units(_catalog(), ["naip_lease_a", "naip_aoi_s"]) == (["naip_aoi_s"], ["naip_lease_a"])
    with pytest.raises(SystemExit, match="Fix"):
        sc.archive_units(_catalog(), ["nothing"])


def test_a_series_is_its_steps_then_its_root_and_a_token_that_is_no_token_is_refused():
    assert sc.series_files(ROOT.decode()) == ["2012.pmtiles", "2014.pmtiles", "series.json"]
    for bad in ('{"time": {"tokens": ["../x"]}}', '{"time": {"tokens": []}}', "{}", "not json"):
        with pytest.raises(SystemExit, match="Fix"):
            sc.series_files(bad)


def test_the_series_folder_is_copied_with_its_root_last_and_each_file_checked(tmp_path):
    src = _Vol({"/Volumes/c/s/v/tiles/naip_lease_a/series.json": ROOT, "/Volumes/c/s/v/tiles/naip_lease_a/2012.pmtiles": b"a" * 10, "/Volumes/c/s/v/tiles/naip_lease_a/2014.pmtiles": b"b" * 7})
    dst = _Vol()
    assert sc.copy_series(src, dst, "c.s.v", "d.t.w", "naip_lease_a", str(tmp_path)) == []
    assert list(dst.files) == ["/Volumes/d/t/w/tiles/naip_lease_a/2012.pmtiles", "/Volumes/d/t/w/tiles/naip_lease_a/2014.pmtiles", "/Volumes/d/t/w/tiles/naip_lease_a/series.json"]
    assert dst.files["/Volumes/d/t/w/tiles/naip_lease_a/series.json"] == ROOT and dst.dirs == ["/Volumes/d/t/w/tiles/naip_lease_a"]


def test_a_step_the_source_root_names_and_the_source_lacks_fails_before_the_target_changes(tmp_path):
    src = _Vol({"/Volumes/c/s/v/tiles/naip_lease_a/series.json": ROOT, "/Volumes/c/s/v/tiles/naip_lease_a/2012.pmtiles": b"a"})
    dst = _Vol()
    with pytest.raises(SystemExit, match="Fix"):
        sc.copy_series(src, dst, "c.s.v", "d.t.w", "naip_lease_a", str(tmp_path))
    assert not any(k.endswith("series.json") for k in dst.files)  # the root is not there before its steps


def test_a_step_that_fails_its_check_stops_the_copy_before_the_root_and_before_the_steps_after_it(tmp_path):
    files = {f"/Volumes/c/s/v/tiles/naip_lease_a/{n}": b for n, b in (("series.json", ROOT), ("2012.pmtiles", b"a" * 10), ("2014.pmtiles", b"b" * 7))}
    src, dst = _Vol(files), _Vol()
    real = dst.w.files.upload

    def corrupt_upload(path, fh, overwrite=False):
        real(path, fh, overwrite)
        if path.endswith("2012.pmtiles"):
            dst.files[path] = dst.files[path][:-1]  # a byte lost on the way

    dst.w.files.upload = corrupt_upload
    with pytest.raises(SystemExit, match="Fix"):
        sc.copy_series(src, dst, "c.s.v", "d.t.w", "naip_lease_a", str(tmp_path))
    assert not any(k.endswith("series.json") for k in dst.files)  # no root over a bad step
    assert not any(k.endswith("2014.pmtiles") for k in dst.files)  # and no later step is copied


def test_a_tile_table_keeps_its_clustering_and_its_tile_properties_and_the_mark_comes_first():
    rows = [
        ["clusteringColumns", '[["tileset"],["tile_id"]]'],
        ["delta.enableChangeDataFeed", "true"],
        ["delta.minReaderVersion", "3"],
        ["gbx.tiles.minzoom", "8"],
        ["gbx.tiles.ts.naip_aoi_s.name", "naip_aoi_s"],
        ["io.unitycatalog.tableId", "x"],
    ]
    keep, cluster = sc.tile_properties(rows)
    assert cluster == ["tileset", "tile_id"]
    assert keep == {"delta.enableChangeDataFeed": "true", "gbx.tiles.minzoom": "8", "gbx.tiles.ts.naip_aoi_s.name": "naip_aoi_s"}
    cols = [("tileset", "string"), ("tile_id", "bigint"), ("tile", "binary")]
    sql = sc.load_sql("tcat.strata", "scale_tiles_naip", cols, "/Volumes/c/s/v/scale_copy/scale_tiles_naip.parquet", "scat.strata", cluster_by=cluster, properties=keep)
    assert sql.startswith("CREATE OR REPLACE TABLE tcat.strata.scale_tiles_naip CLUSTER BY (`tileset`, `tile_id`) TBLPROPERTIES ('strata.scale_copy_from' = 'scat.strata', ")
    assert "'gbx.tiles.minzoom' = '8'" in sql and "st_geomfromwkb" not in sql
    # the tile bytes are in the checksum
    assert "xxhash64(`tileset`, `tile_id`, `tile`)" in sc.checksum_select("tcat.strata", "scale_tiles_naip", cols)


def test_the_tile_tables_are_the_scale_tables_the_view_reads_and_a_list_of_names_selects_some():
    from tiles import _raster as T

    assert set(sc.TILE_TABLES) == set(T.SCALE_TABLES)
    base = ["--from-profile", "a", "--from-schema", "c.s", "--from-warehouse", "w", "--to-profile", "b", "--to-schema", "c2.s", "--to-warehouse", "w2", "--to-volume", "c2.s.v"]
    assert sc.parse_args(base + ["--tables", "tiles"]).tables == sc.TILE_TABLES
    assert sc.parse_args(base + ["--tables", "scale_tiles_naip,scale_tiles_mvt"]).tables == ("scale_tiles_naip", "scale_tiles_mvt")
    with pytest.raises(SystemExit):
        sc.parse_args(base + ["--tables", "scale_tiles_naip,tiles_webp"])  # a hero table is built where the talk runs
