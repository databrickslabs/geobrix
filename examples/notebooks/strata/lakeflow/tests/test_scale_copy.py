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
    assert "property_key = 'strata.scale_copy_from'" in sc.mark_select("tcat.strata", "scale_screening")
    assert "t.table_name = 'scale_screening'" in sc.mark_select("tcat.strata", "scale_screening")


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
