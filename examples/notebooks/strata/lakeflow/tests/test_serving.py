"""The serving task: names, comments, tags, grants, the Lakebase statements and the create-or-reuse of the project and catalog.

The workspace calls are faked. The task's pure parts (`serving/_serving.py`) and its `Lakebase`, `grants` and `measure` run on the host.
"""

import re
import sys
import types
from pathlib import Path

import pytest

LAKEFLOW = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(LAKEFLOW / "serving"))
import _serving as S  # noqa: E402
import serving_task as T  # noqa: E402
from pyspark import cloudpickle  # noqa: E402

# the Python workers cannot import the task module: ship its functions by value
cloudpickle.register_pickle_by_value(T)

C = {"catalog": "cat", "schema": "sch", "volume": "vol"}
APP_ID = "11111111-2222-4333-8444-555555555555"
APP_TS = LAKEFLOW.parents[2] / "apps" / "strata" / "server" / "routes" / "lakebase.ts"


# --- gold tables ----------------------------------------------------------------------------------------------------------


def test_the_h3_wells_table_is_clustered_by_cell():
    name, ddl = S.table_ddl(C)[0]
    assert name == "wells_h3" and "CLUSTER BY (h3)" in ddl and "h3_longlatash3(st_x(geom), st_y(geom), 9)" in ddl


def test_the_proximity_tables_are_gold_tables_with_a_comment_that_says_when_to_use_them():
    ddl = dict(S.table_ddl(C))
    assert {S.WELLS_PROXIMITY, S.PIPELINE_CORRIDOR} <= set(ddl) and list(ddl)[:4] == ["wells_h3", "wells_proximity", "pipeline_corridor_1km", "wells_public_land"]
    for name in (S.WELLS_PROXIMITY, S.PIPELINE_CORRIDOR):
        assert name in S.READ_TABLES and S.TAGS[name] == "vector"
        text, cols = S.COMMENTS[name]
        assert "Use " in text and "query time" in text, name
        assert all(cols.values()), name
    assert set(S.COMMENTS["wells_proximity"][1]) == {"well_id", "status", "state", "nearest_pipeline_m", "nearest_road_m"}
    assert set(S.COMMENTS["pipeline_corridor_1km"][1]) == {"corridor_id", "geom", "area_km2"}


def test_wells_public_land_is_one_spatial_join_of_the_wells_and_the_public_land_with_the_owner():
    ddl = dict(S.table_ddl(C))
    sql = ddl[S.WELLS_PUBLIC_LAND]
    assert "FROM cat.sch.wells w JOIN cat.sch.silver_public_land p ON st_intersects(p.geom, w.geom)" in sql and "GROUP BY" not in sql
    assert "SELECT w.well_id, w.status, w.state, p.feature_id, p.owner_class, p.owner_name" in sql
    assert S.WELLS_PUBLIC_LAND in S.READ_TABLES and S.TAGS[S.WELLS_PUBLIC_LAND] == "vector"
    text, cols = S.COMMENTS[S.WELLS_PUBLIC_LAND]
    assert "DISTINCT well_id" in text and "no spatial join to silver_public_land" in text and set(cols) == {"well_id", "status", "state", "feature_id", "owner_class", "owner_name"}
    assert all(cols.values())


def test_wells_proximity_measures_in_5070_with_a_spatial_prefilter_and_never_leaves_a_well_without_its_nearest_line():
    sql = dict(S.table_ddl(C))["wells_proximity"]
    steps = len(S.PROXIMITY_MARGINS)
    # each layer: one spatial join on a buffer in degrees for each margin, a well settled by it leaves the search, and every line for what is left
    for key, lines in (("p", "pl"), ("r", "rd")):
        for i, m in enumerate(S.PROXIMITY_MARGINS, 1):
            assert f"st_buffer(s.geom, {m})" in sql and f"{key}{i} AS" in sql and f"LEFT ANTI JOIN {key}{i} ON" in sql
        assert f"CROSS JOIN {lines} s" not in sql and f"{key}_r{steps} s CROSS JOIN {lines} l" in sql
        assert f"coalesce({', '.join(f'{key}{i}.d' for i in range(1, steps + 2))})" in sql
    assert "st_transform(geom, 5070)" in sql and "st_distance(s.g, l.g)" in sql
    assert "FROM cat.sch.silver_roads WHERE subtype = 'road'" in sql, "roads only, not rail or water"
    assert "FROM cat.sch.silver_pipelines" in sql and "FROM cat.sch.wells WHERE geom IS NOT NULL" in sql
    assert "SELECT w.well_id, w.status, w.state, " in sql and "AS nearest_pipeline_m" in sql and "AS nearest_road_m" in sql
    assert "GROUP BY geom" not in sql


def test_a_margin_keeps_only_the_distances_it_is_sure_of():
    """A buffer of m degrees holds every line within m * 88000 m (a degree of longitude at 37 N, the north edge of the data), so a result farther than
    that may have missed a nearer line, and the well goes on to the next margin: the table holds the exact nearest line, not the nearest of those found."""
    sql = dict(S.table_ddl(C))["wells_proximity"]
    assert S.LON_M_PER_DEG <= 111320 * 0.7986  # cos(37 N) = 0.7986: a degree of longitude is never shorter than 88.9 km up to 37 N
    for m in S.PROXIMITY_MARGINS:
        assert f"WHERE d <= {round(m * S.LON_M_PER_DEG)}" in sql
    assert list(S.PROXIMITY_MARGINS) == sorted(S.PROXIMITY_MARGINS)


def test_the_corridor_is_one_dissolved_buffer_cut_into_polygons_that_do_not_overlap():
    sql = dict(S.table_ddl(C))["pipeline_corridor_1km"]
    assert "st_buffer(st_transform(geom, 5070), 1000)" in sql and "st_union_agg(" in sql, "one union, so no row overlaps another"
    assert "st_intersection(u.g, cells.box)" in sql and "sequence(x0, x1)" in sql and "sequence(y0, y1)" in sql
    assert "SELECT corridor_id, geom, CAST(st_area(st_transform(geom, 5070)) / 1e6 AS DOUBLE) AS area_km2" in sql
    assert "GROUP BY" not in sql, "no geometry is grouped"
    assert "st_buffer(st_transform(geom, 5070), 2500)" in S.corridor_sql("cat.sch", 2500)


def test_each_synced_table_has_a_wkb_source_with_its_key():
    ddl = dict(S.table_ddl(C))
    for synced, meta in S.LAKEBASE_SOURCES.items():
        sql = ddl[meta["source"]]
        assert "st_asbinary(geom) AS wkb" in sql and meta["key"] in sql
        assert "GEOMETRY" not in sql.upper().replace("ST_ASBINARY(GEOM)", ""), "a synced table cannot hold GEOMETRY"
    assert set(S.LAKEBASE_SOURCES) == {"wells_sync", "federal_land_sync", "aoi_watersheds_sync"}


# --- comments and tags -----------------------------------------------------------------------------------------------------


def test_comments_are_written_only_where_there_is_none():
    tables = {"wells": "Has one", "wells_h3": None, "lod_roads": "x"}
    columns = {"wells": {"well_id": None, "api": "kept", "state": ""}, "wells_h3": {"h3": None}, "lod_roads": {"band": None}}
    out = S.comment_statements(C, tables, columns)
    assert "COMMENT ON COLUMN cat.sch.wells.`well_id` IS 'Stable id: TX-<RRC unique id> or NM-<OCD global id>'" in out
    assert not any("`api`" in s for s in out), "a comment that is there stays"
    assert any(s.startswith("COMMENT ON TABLE cat.sch.wells_h3") for s in out)
    assert not any(s.startswith("COMMENT ON TABLE cat.sch.wells ") for s in out)
    assert any("lod_roads.`band`" in s for s in out)


def test_a_table_that_is_not_there_gets_no_statement():
    assert S.comment_statements(C, {}, {}) == []


def test_comments_survive_an_apostrophe():
    out = S.comment_statements(C, {"wells": None}, {"wells": {"status": None, "source": None, "operator": None}})
    assert all(s.count("'") % 2 == 0 or "\\'" in s for s in out)
    assert S.q("it's") == "'it\\'s'"


def test_every_function_table_has_comments_for_each_column_it_uses():
    """The tables the screening, the lookups and the Genie space read must have comments for the columns they name."""
    for table, cols in {
        "wells": ["well_id", "state", "status", "operator", "geom"],
        "silver_watersheds": ["huc_level", "huc", "name", "geom"],
        "gauges_latest": ["trend", "geom"],
        "complex_chips": ["cell", "core", "chip"],
    }.items():
        assert set(cols) <= set(S.COMMENTS[table][1]), table


def test_the_tag_key_has_no_dot():
    assert "." not in S.TAG_KEY and "=" not in S.TAG_KEY, "Unity Catalog refuses a dot or an equals sign in a tag key"
    assert set(S.TAGS.values()) == {"vector", "raster", "telemetry", "semi_structured"}


def test_tags_follow_the_kind_of_table():
    out = S.tag_statements(C, {"wells": "MATERIALIZED_VIEW", "tiles_mvt": "MANAGED", "gauges_latest": "MATERIALIZED_VIEW", "telemetry_raw": "MANAGED", "rasters": "MANAGED"})
    assert "ALTER MATERIALIZED VIEW cat.sch.wells SET TAGS ('strata_asset_class' = 'vector')" in out
    assert "ALTER TABLE cat.sch.tiles_mvt SET TAGS ('strata_asset_class' = 'vector')" in out
    assert "ALTER MATERIALIZED VIEW cat.sch.gauges_latest SET TAGS ('strata_asset_class' = 'telemetry')" in out
    assert "ALTER TABLE cat.sch.telemetry_raw SET TAGS ('strata_asset_class' = 'semi_structured')" in out
    assert "ALTER TABLE cat.sch.rasters SET TAGS ('strata_asset_class' = 'raster')" in out
    assert len(out) == 5


# --- grants -----------------------------------------------------------------------------------------------------------------


def test_the_grants_name_every_table_and_function_the_app_uses():
    gs = dict((w, s) for w, s in S.grant_statements(C, APP_ID, "cat.sch_gbx"))
    for t in ("tiles", "assets", "wells", "gauges_latest", "wells_h3", "rasters", "aoi_raster_stats_preset"):
        assert gs[f"table cat.sch.{t}"] == f"GRANT SELECT ON TABLE cat.sch.{t} TO `{APP_ID}`"
    for f in ("screen_aoi", "assets_near", "latest_readings", "tile"):
        assert gs[f"function cat.sch.{f}"] == f"GRANT EXECUTE ON FUNCTION cat.sch.{f} TO `{APP_ID}`"
    # screen_aoi calls aoi_raster_stats, which calls the GeoBrix functions: the caller needs EXECUTE on each
    assert gs["schema-execute cat.sch_gbx"] == f"GRANT EXECUTE ON SCHEMA cat.sch_gbx TO `{APP_ID}`"
    assert list(gs)[0] == "catalog cat" and "schema cat.sch" in gs and "schema cat.sch_gbx" in gs


def test_the_genie_gbx_functions_are_granted_by_name_and_to_the_space_users():
    gs = dict(S.grant_statements(C, APP_ID, "cat.sch_gbx"))
    for f in ("gbx_rst_fromfile", "gbx_rst_samplepoints"):
        assert gs[f"function cat.sch_gbx.{f}"] == f"GRANT EXECUTE ON FUNCTION cat.sch_gbx.{f} TO `{APP_ID}`"
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "genie"))
    import _space

    assert S.GENIE_GBX_FUNCTIONS == _space.GBX_FUNCTIONS  # the functions the space's raster wrapper calls are the ones the grants open
    # the space attaches the wrapper of the Strata schema: the app's principal runs it too
    assert "raster_values_at_points" in S.FUNCTIONS and gs["function cat.sch.raster_values_at_points"] == f"GRANT EXECUTE ON FUNCTION cat.sch.raster_values_at_points TO `{APP_ID}`"
    assert "raster_values_at_points" in _space.FUNCTIONS
    stmts = S.space_user_statements("cat.sch_gbx", ["me@example.com", "account users"])
    sql = [st for _, st in stmts]
    assert "GRANT USE SCHEMA ON SCHEMA cat.sch_gbx TO `me@example.com`" in sql
    assert "GRANT EXECUTE ON SCHEMA cat.sch_gbx TO `account users`" in sql
    assert "GRANT EXECUTE ON FUNCTION cat.sch_gbx.gbx_rst_samplepoints TO `me@example.com`" in sql and len(stmts) == 2 * 4
    assert all(re.match(r"GRANT (USE SCHEMA|EXECUTE) ON ", st) for st in sql) and S.space_user_statements("cat.g", []) == []
    for bad in ("", "x`; DROP TABLE t; --", "a'b", "me@example.com\n"):
        with pytest.raises(ValueError):
            S.space_user_statements("cat.g", [bad])


def test_the_rt_tables_and_functions_are_among_the_grants():
    granted = {w.split(" ", 1)[1].split(".")[-1] for w, _ in S.grant_statements(C, APP_ID, "cat.g")}
    assert set(S.RT_TABLES) <= granted and set(S.RT_FUNCTIONS) <= granted


def test_a_grant_to_something_that_is_not_an_application_id_is_refused():
    for bad in ("", None, "me@example.com", "x`; DROP TABLE t; --", APP_ID + "0", "11111111-2222-4333-8444"):
        with pytest.raises(ValueError):
            S.grant_statements(C, bad, "cat.g")
        with pytest.raises(ValueError):
            S.pg_grants(bad)


def test_no_grant_is_broader_than_select_or_execute():
    for what, st in S.grant_statements(C, APP_ID, "cat.g"):
        assert re.match(r"GRANT (SELECT|EXECUTE|USE CATALOG|USE SCHEMA) ON ", st), st
        assert "ALL PRIVILEGES" not in st and " WITH GRANT OPTION" not in st


def test_securables_lists_what_must_exist():
    n = S.securables(C, "cat.sch_gbx")
    assert "cat.sch.wells" in n["table"] and "cat.sch.screen_aoi" in n["function"] and "cat.sch_gbx.gbx_rst_sample" in n["function"]


class FakeSql:
    """A stand-in for `Engine`: answers the information_schema and SHOW GRANTS queries from a catalog it holds."""

    def __init__(self, tables=(), functions=(), granted=True):
        self.tables, self.functions, self.granted, self.log = set(tables), set(functions), granted, []

    def run(self, statement, params=None, limit_s=0):
        self.log.append(statement)
        if "information_schema.tables" in statement:
            sch = re.search(r"table_schema = '(\w+)'", statement).group(1)
            return [{"n": t.split(".")[-1]} for t in self.tables if t.split(".")[1] == sch], 1.0
        if "information_schema.routines" in statement:
            sch = re.search(r"routine_schema = '(\w+)'", statement).group(1)
            return [{"n": f.split(".")[-1]} for f in self.functions if f.split(".")[1] == sch], 1.0
        if statement.startswith("SHOW GRANTS"):
            want = "SELECT" if " ON TABLE " in statement else "EXECUTE"
            return ([{"ActionType": want}] if self.granted else []), 1.0
        return [], 1.0


def world():
    n = S.securables(C, "cat.sch_gbx")
    return FakeSql(n["table"], n["function"])


def test_grants_run_when_everything_exists_and_are_checked():
    sql = world()
    T.grants(sql, None, S, C, APP_ID, "cat.sch_gbx", log=lambda m: None)
    ran = [s for s in sql.log if s.startswith("GRANT")]
    assert len(ran) == len(S.grant_statements(C, APP_ID, "cat.sch_gbx"))
    assert any(s.startswith("SHOW GRANTS") for s in sql.log)


WHEEL = "/Volumes/cat/geobrix/sample-data/geobrix/0.6.1/env6/geobrix-0.6.1+env6-py3-none-any.whl"


def test_the_wheel_volume_is_read_from_the_wheel_path():
    assert T.wheel_volume(WHEEL) == ("cat", "geobrix", "sample-data")
    assert T.wheel_volume("") is None and T.wheel_volume("/tmp/x.whl") is None


def test_grants_with_a_wheel_path_grant_read_volume_on_its_volume_and_check_it():
    class Vol(FakeSql):
        def run(self, statement, params=None, limit_s=0):
            if " ON VOLUME " in statement and statement.startswith("SHOW GRANTS"):
                self.log.append(statement)
                return ([{"ActionType": "READ VOLUME"}] if self.granted else []), 1.0
            return super().run(statement, params, limit_s)

    n = S.securables(C, "cat.sch_gbx")
    sql = Vol(n["table"], n["function"])
    T.grants(sql, None, S, C, APP_ID, "cat.sch_gbx", log=lambda m: None, gbx_wheel=WHEEL)
    assert f"GRANT READ VOLUME ON VOLUME cat.geobrix.`sample-data` TO `{APP_ID}`" in sql.log
    assert any(s.startswith("SHOW GRANTS") and "ON VOLUME cat.geobrix.`sample-data`" in s for s in sql.log)
    sql = Vol(n["table"], n["function"])
    sql.granted = False
    with pytest.raises(RuntimeError, match="does not hold"):
        T.grants(sql, None, S, C, APP_ID, "cat.sch_gbx", log=lambda m: None, gbx_wheel=WHEEL)


def test_the_scale_tables_are_granted_when_they_exist_and_left_alone_when_they_do_not():
    n = S.securables(C, "cat.sch_gbx")
    sql = FakeSql([*n["table"], "cat.sch.scale_stats", "cat.sch.bigger_runs"], n["function"])
    T.grants(sql, None, S, C, APP_ID, "cat.sch_gbx", log=lambda m: None)
    ran = [s for s in sql.log if s.startswith("GRANT SELECT ON TABLE cat.sch.s") or "bigger_runs" in s and s.startswith("GRANT")]
    assert f"GRANT SELECT ON TABLE cat.sch.scale_stats TO `{APP_ID}`" in sql.log and f"GRANT SELECT ON TABLE cat.sch.bigger_runs TO `{APP_ID}`" in sql.log
    assert not any("scale_summary" in s and s.startswith("GRANT") for s in sql.log) and ran
    assert any(s.startswith("SHOW GRANTS") and "scale_stats" in s for s in sql.log)


def test_the_grants_cover_every_table_and_function_the_app_reads():
    """Each `<schema>.<name>` the app's queries and routes read is granted, always or when the scale tier made it: an object left out
    is a step that fails as the app's service principal (INSUFFICIENT_PERMISSIONS), while it works for the deployer."""
    app = Path(__file__).resolve().parents[4] / "apps" / "strata"
    names = set()
    for f in [*(app / "config" / "queries").glob("*.sql"), *(app / "server").rglob("*.ts")]:
        if "__tests__" in f.parts:
            continue
        names |= set(re.findall(r"schema(?: \|\| '|\})\.([a-z][a-z0-9_]+)", f.read_text()))
    names -= {"tiles"}  # the tile route reads the view through its own query, granted as a table
    granted = set(S.READ_TABLES) | set(S.OPTIONAL_TABLES) | set(S.FUNCTIONS) | set(T.SCALE_TABLES) | set(T.SCALE_FUNCTIONS)
    assert names and names - granted == set(), sorted(names - granted)


# the tables a query reads that the app's service principal is not granted, each with the reason (none today)
NOT_GRANTED = {}


def test_every_table_a_query_file_reads_is_in_the_grant_list():
    """Each table named in `config/queries/*.sql` (`IDENTIFIER(:strata_schema || '.<t>')`, `{{strata_schema}}.<t>`, or a plain `<schema>.<t>`)
    is granted, or is in NOT_GRANTED with a reason. A table left out is a 500 as the app's service principal while the deployer sees it work."""
    queries = LAKEFLOW.parents[2] / "apps" / "strata" / "config" / "queries"
    ref = re.compile(r"strata_schema\s*\|\|\s*'\.([a-z][a-z0-9_]*)|strata_schema\}\}\.([a-z][a-z0-9_]*)|\b(?:FROM|JOIN)\s+(?:[a-z_]+\.)?[a-z_]+\.([a-z][a-z0-9_]+)", re.I)
    names, files = set(), sorted(queries.glob("*.sql"))
    assert len(files) > 20
    for f in files:
        for m in ref.finditer("\n".join(l for l in f.read_text().splitlines() if not l.lstrip().startswith("--"))):
            names.add(next(g for g in m.groups() if g))
    assert {"emit_plumes", "emit_plume_assets", "wells", "scale_summary"} <= names, "the scan reads the forms"
    granted = set(S.READ_TABLES) | set(S.OPTIONAL_TABLES) | set(T.SCALE_TABLES) | set(T.SCALE_FUNCTIONS) | set(S.FUNCTIONS)
    assert not (set(NOT_GRANTED) & granted), "a table is granted or listed as not granted, not both"
    assert names - granted - set(NOT_GRANTED) == set(), sorted(names - granted - set(NOT_GRANTED))
    assert all(NOT_GRANTED.values())


def test_the_optional_tables_of_the_queries_are_the_optional_grants():
    """A query that says `-- optional-table: <t>` reads a table that may not be there: its grant is skipped when absent, so it is in OPTIONAL_TABLES."""
    queries = LAKEFLOW.parents[2] / "apps" / "strata" / "config" / "queries"
    marked = {m for f in queries.glob("*.sql") for m in re.findall(r"^--\s*optional-table:\s*(\w+)\s*$", f.read_text(), re.M)}
    assert marked and marked <= set(S.OPTIONAL_TABLES), sorted(marked - set(S.OPTIONAL_TABLES))
    assert not set(S.OPTIONAL_TABLES) & set(S.READ_TABLES), "an optional table in READ_TABLES would fail the grants where it does not exist"


def test_the_emit_tables_are_granted_when_they_exist_and_skipped_with_a_reason_when_they_do_not():
    n = S.securables(C, "cat.sch_gbx")
    said = []
    sql = FakeSql([*n["table"], "cat.sch.emit_plumes", "cat.sch.emit_plume_assets"], n["function"])
    T.grants(sql, None, S, C, APP_ID, "cat.sch_gbx", log=said.append)
    for t in ("emit_plumes", "emit_plume_assets"):
        assert f"GRANT SELECT ON TABLE cat.sch.{t} TO `{APP_ID}`" in sql.log
        assert any(x.startswith("SHOW GRANTS") and f"ON TABLE cat.sch.{t}" in x for x in sql.log), "and checked"
    assert not any("skipped" in m and "emit_" in m for m in said)
    sql = world()  # EMIT absent (dev): no error, no grant, a printed reason for each
    said.clear()
    T.grants(sql, None, S, C, APP_ID, "cat.sch_gbx", log=said.append)
    assert not any("emit_" in x for x in sql.log if x.startswith(("GRANT", "SHOW GRANTS")))
    for t in ("emit_plumes", "emit_plume_assets"):
        assert any("skipped" in m and f"cat.sch.{t}" in m and "has not run" in m for m in said), said


def test_the_scale_function_and_the_products_volume_are_granted_when_they_exist():
    class Present(FakeSql):
        def run(self, statement, params=None, limit_s=0):
            if "information_schema.volumes" in statement:
                self.log.append(statement)
                return [{"n": "products"}], 1.0
            if statement.startswith("SHOW GRANTS") and " ON VOLUME " in statement:
                self.log.append(statement)
                return [{"ActionType": "READ VOLUME"}], 1.0
            return super().run(statement, params, limit_s)

    n = S.securables(C, "cat.sch_gbx")
    sql = Present(n["table"], [*n["function"], "cat.sch.scale_screened"])
    T.grants(sql, None, S, C, APP_ID, "cat.sch_gbx", log=lambda m: None)
    assert f"GRANT EXECUTE ON FUNCTION cat.sch.scale_screened TO `{APP_ID}`" in sql.log
    assert f"GRANT READ VOLUME ON VOLUME cat.sch.`products` TO `{APP_ID}`" in sql.log
    assert any(x.startswith("SHOW GRANTS") and "ON FUNCTION cat.sch.scale_screened" in x for x in sql.log)
    sql = world()  # neither there: neither granted
    T.grants(sql, None, S, C, APP_ID, "cat.sch_gbx", log=lambda m: None)
    assert not any("scale_screened" in x or "`products`" in x for x in sql.log if x.startswith("GRANT"))


def test_grants_fail_naming_what_is_missing_before_granting_any():
    n = S.securables(C, "cat.sch_gbx")
    sql = FakeSql([t for t in n["table"] if not t.endswith("gauges_latest")], [f for f in n["function"] if not f.endswith("assets_near")])
    with pytest.raises(RuntimeError) as e:
        T.grants(sql, None, S, C, APP_ID, "cat.sch_gbx", log=lambda m: None)
    assert "table cat.sch.gauges_latest" in str(e.value) and "function cat.sch.assets_near" in str(e.value)
    assert not [s for s in sql.log if s.startswith("GRANT")], "nothing is granted when something is missing"


def test_grants_skip_the_functions_that_need_gbx_rst_fromfile_when_they_are_not_there_and_say_so():
    import raster as R

    n = S.securables(C, "cat.sch_gbx")
    sql = FakeSql(n["table"], [f for f in n["function"] if f.split(".")[-1] not in R.FROMFILE_FUNCTIONS])
    said = []
    T.grants(sql, None, S, C, APP_ID, "cat.sch_gbx", log=said.append)
    granted = [x for x in sql.log if x.startswith("GRANT EXECUTE ON FUNCTION")]
    assert granted and not any(f"cat.sch.{f}" in x for x in granted for f in R.FROMFILE_FUNCTIONS)
    assert len([m for m in said if m.startswith("SKIPPED ")]) == len(R.FROMFILE_FUNCTIONS)
    assert all("2026.48" in m and "gbx_rst_fromfile" in m and "Known limitations" in m for m in said if m.startswith("SKIPPED "))


def test_grants_fail_when_the_principal_does_not_hold_them_afterwards():
    sql = world()
    sql.granted = False
    with pytest.raises(RuntimeError, match="does not hold"):
        T.grants(sql, None, S, C, APP_ID, "cat.sch_gbx", log=lambda m: None)


def test_a_failed_use_grant_is_a_note_not_an_error_but_a_failed_table_grant_is():
    class Deny(FakeSql):
        def run(self, statement, params=None, limit_s=0):
            if statement.startswith("GRANT USE"):
                raise RuntimeError("PERMISSION_DENIED")
            if statement.startswith("GRANT SELECT ON TABLE cat.sch.wells TO"):
                raise RuntimeError("PERMISSION_DENIED")
            return super().run(statement, params, limit_s)

    n = S.securables(C, "cat.sch_gbx")
    notes = []
    with pytest.raises(RuntimeError, match="PERMISSION_DENIED"):
        T.grants(Deny(n["table"], n["function"]), None, S, C, APP_ID, "cat.sch_gbx", log=notes.append)
    assert any("skipped" in m for m in notes)


# --- Postgres -------------------------------------------------------------------------------------------------------------------


def test_postgres_statements_are_in_order_and_idempotent():
    st = S.pg_statements()
    assert st[0] == "CREATE EXTENSION IF NOT EXISTS postgis"
    assert all(("IF NOT EXISTS" in s) or s.startswith("CREATE OR REPLACE VIEW") or s.startswith("CREATE EXTENSION") for s in st)
    assert st.index(next(s for s in st if "saved_aoi (" in s)) < st.index(next(s for s in st if "annotation (" in s)), "annotation references saved_aoi"


def test_saved_aoi_is_a_geometry_column_that_takes_polygons_and_multipolygons():
    ddl = next(s for s in S.pg_statements() if "TABLE IF NOT EXISTS public.saved_aoi" in s)
    assert "geometry(Geometry, 4326)" in ddl and "Polygon," not in ddl.replace("MULTIPOLYGON", "")
    for col in ("id serial", "name text", "note text", "created_at timestamptz"):
        assert col in ddl


def test_annotation_has_its_columns():
    ddl = next(s for s in S.pg_statements() if "TABLE IF NOT EXISTS public.annotation" in s)
    for col in ("id serial", "aoi_id int", "text text", "geom geometry(Geometry, 4326)", "created_at timestamptz"):
        assert col in ddl


def test_the_index_expression_is_the_one_the_app_queries():
    """The planner uses an expression index only for the same expression: the app's query and the index must match to the character."""
    idx = next(s for s in S.pg_statements() if "wells_sync_geom_gix" in s)
    expr = re.search(r"USING gist \(\((.*)\)\)", idx).group(1)
    if APP_TS.exists():
        app = APP_TS.read_text()
        assert expr.replace("wkb", "w.${wkb}") in app, "the app's PostGIS count uses a different expression from the index"
        assert re.search(r"INSERT INTO \$\{aoi\} \(name, note, geom\)", app) and "FROM ${table} w, ${aoi} a" in app
    assert "wells_sync" in idx


def test_each_synced_table_gets_a_geometry_view_and_an_index():
    st = "\n".join(S.pg_statements())
    for t in ("wells", "federal_land", "aoi_watersheds"):
        assert f"CREATE OR REPLACE VIEW public.{t}_geo AS" in st and f"{t}_sync_geom_gix" in st
    assert "ST_SetSRID(ST_GeomFromWKB(wkb), 4326) AS geom" in st


def test_postgres_grants_cover_the_tables_the_app_reads_and_writes():
    g = S.pg_grants(APP_ID)
    assert f'GRANT SELECT ON public.wells_sync TO "{APP_ID}"' in g
    assert f'GRANT SELECT, INSERT, UPDATE, DELETE ON public.saved_aoi TO "{APP_ID}"' in g
    assert f'GRANT USAGE, SELECT ON SEQUENCE public.saved_aoi_id_seq TO "{APP_ID}"' in g
    assert g[0].startswith("GRANT USAGE ON SCHEMA public")
    assert set(S.pg_objects()) == set(S.PG_READ) | set(S.PG_WRITE)


class FakeCursor:
    def __init__(self, conn):
        self.conn, self.last = conn, None

    def execute(self, sql, args=None):
        self.conn.log.append((sql, args))
        self.last = (sql, args)

    def fetchone(self):
        sql, args = self.last
        if "pg_roles" in sql:
            return (1,) if self.conn.role_exists else None
        if "to_regclass" in sql:
            return (None,) if args[0].split(".")[-1] in self.conn.absent else ("x",)
        if "has_table_privilege" in sql:
            return (self.conn.has_privilege,)
        return (0,)


class FakeConn:
    def __init__(self, role_exists=True, absent=(), has_privilege=True):
        self.role_exists, self.absent, self.has_privilege, self.log = role_exists, set(absent), has_privilege, []

    def cursor(self):
        return FakeCursor(self)

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def lb_with(conn):
    lb = T.Lakebase(types.SimpleNamespace(), "strata", catalog="sch_lb", log=lambda m: None)
    lb.connect = lambda: conn
    return lb


def test_the_postgres_grant_fails_when_the_app_role_is_not_there():
    with pytest.raises(RuntimeError, match=f"role {APP_ID} does not exist"):
        lb_with(FakeConn(role_exists=False)).grant(S, APP_ID)


def test_the_postgres_grant_fails_naming_a_missing_table_before_any_grant():
    conn = FakeConn(absent=["annotation", "wells_geo"])
    with pytest.raises(RuntimeError) as e:
        lb_with(conn).grant(S, APP_ID)
    assert "annotation" in str(e.value) and "wells_geo" in str(e.value)
    assert not [s for s, _ in conn.log if s.startswith("GRANT")]


def test_the_postgres_grant_runs_and_is_checked():
    conn = FakeConn(absent=["scale_screening_sync", *S.LAKEBASE_TILE_SOURCES])
    lb_with(conn).grant(S, APP_ID)
    assert len([s for s, _ in conn.log if s.startswith("GRANT")]) == len(S.pg_grants(APP_ID))
    conn = FakeConn()  # the scale tier's synced table is there: SELECT on it too
    lb_with(conn).grant(S, APP_ID)
    assert [s for s, _ in conn.log if s.startswith("GRANT")][-len(S.PG_READ_IF_PRESENT) :] == [f'GRANT SELECT ON public.{t} TO "{APP_ID}"' for t in S.PG_READ_IF_PRESENT]
    with pytest.raises(RuntimeError, match="still cannot"):
        lb_with(FakeConn(has_privilege=False)).grant(S, APP_ID)


# --- project and catalog: create or reuse ----------------------------------------------------------------------------------------


class NotFound(Exception):
    pass


class Op:
    def __init__(self, log, what):
        self.log, self.what = log, what

    def wait(self):
        self.log.append(f"wait {self.what}")


class Obj(types.SimpleNamespace):
    pass


class FakePostgres:
    def __init__(self, projects=(), synced=(), update_state="COMPLETED"):
        self.projects, self.synced, self.log, self.update_state = set(projects), dict.fromkeys(synced, "SYNCED_TABLE_ONLINE_NO_PENDING_UPDATE"), [], update_state
        self.lakebase_catalogs = {}
        self.cu = (0.5, 1.0)
        self.keys = {}  # synced table -> its primary key columns, when the test says them

    def get_project(self, name):
        if name.split("/")[-1] not in self.projects:
            raise NotFound(name)
        return Obj(status=Obj(default_branch="projects/strata/branches/production"))

    def create_project(self, project, project_id):
        self.log.append(f"create_project {project_id} {project.spec.display_name}")
        self.projects.add(project_id)
        return Op(self.log, "project")

    def list_databases(self, parent):
        return [Obj(name=f"{parent}/databases/db", status=Obj(postgres_database="databricks_postgres"))]

    def list_endpoints(self, parent):
        # a read replica listed first: the task must pick the read-write endpoint
        return [
            Obj(name=f"{parent}/endpoints/replica", status=Obj(endpoint_type="EndpointType.ENDPOINT_TYPE_READ_ONLY", hosts=Obj(host="replica.example"))),
            Obj(name=f"{parent}/endpoints/primary", status=Obj(endpoint_type="EndpointType.ENDPOINT_TYPE_READ_WRITE", hosts=Obj(host="host.example"), autoscaling_limit_min_cu=self.cu[0], autoscaling_limit_max_cu=self.cu[1])),
        ]

    def update_endpoint(self, name, endpoint, update_mask):
        self.log.append(f"update_endpoint {name} {endpoint.spec.autoscaling_limit_min_cu}-{endpoint.spec.autoscaling_limit_max_cu} {update_mask.field_mask}")
        return Op(self.log, "endpoint")

    def get_catalog(self, name):
        key = name.split("/")[-1]
        if key not in self.lakebase_catalogs:
            raise NotFound(name)
        branch, database = self.lakebase_catalogs[key]
        return Obj(status=Obj(branch=branch, postgres_database=database))

    def create_catalog(self, catalog, catalog_id):
        self.log.append(f"create_catalog {catalog_id} {catalog.spec.postgres_database} {catalog.spec.branch}")
        return Op(self.log, "catalog")

    def get_synced_table(self, name):
        key = name.split(".")[-1]
        if key not in self.synced:
            raise NotFound(name)
        spec = Obj(primary_key_columns=self.keys[key]) if key in self.keys else None
        return Obj(spec=spec, status=Obj(pipeline_id="pipe-1", detailed_state=self.synced[key]))

    def delete_synced_table(self, name):
        key = name.split(".")[-1]
        self.log.append(f"delete_synced {key} {name}")
        del self.synced[key]
        self.keys.pop(key, None)
        return Op(self.log, "delete")

    def create_synced_table(self, table, synced_table_id):
        key = synced_table_id.split(".")[-1]
        self.keys[key] = list(table.spec.primary_key_columns)
        self.log.append(f"create_synced {key} existing={table.spec.existing_pipeline_id} new={table.spec.new_pipeline_spec is not None} src={table.spec.source_table_full_name} pk={table.spec.primary_key_columns}")
        self.synced[key] = "SYNCED_TABLE_ONLINE_NO_PENDING_UPDATE"


class FakeWorkspace:
    def __init__(self, projects=(), catalogs=(), synced=(), update_state="COMPLETED", other_catalogs=(), tables=None):
        """`catalogs` are Lakebase catalogs over the default branch; `other_catalogs` are Unity Catalog catalogs that are not Lakebase ones."""
        self.postgres = FakePostgres(projects, synced)
        for name in catalogs:
            self.postgres.lakebase_catalogs[name] = ("projects/strata/branches/production", "databricks_postgres")
        self.catalog_names = set(catalogs) | set(other_catalogs)
        self.update_state = update_state
        self.updates = []
        outer = self

        class Catalogs:
            def get(self, name):
                if name not in outer.catalog_names:
                    raise NotFound(name)
                return Obj(name=name)

        class Pipelines:
            def start_update(self, pipeline_id):
                outer.updates.append(pipeline_id)
                return Obj(update_id="u1")

            def get_update(self, pipeline_id, update_id):
                return Obj(update=Obj(state=Obj(value=outer.update_state)))

        class Tables:
            def exists(self, full_name):
                return Obj(table_exists=tables is None or full_name.rsplit(".", 1)[1] in tables)

        self.catalogs, self.pipelines, self.tables = Catalogs(), Pipelines(), Tables()


@pytest.fixture()
def sdk_models(monkeypatch):
    """The SDK is not in the host environment: put model classes that keep their keyword arguments where the task imports them from."""

    class Model(types.SimpleNamespace):
        pass

    def make(*names):
        return {n: type(n, (Model,), {}) for n in names}

    models = make("Project", "ProjectSpec", "Catalog", "CatalogCatalogSpec", "NewPipelineSpec", "SyncedTable", "SyncedTableSyncedTableSpec", "Endpoint", "EndpointSpec", "FieldMask")
    policy = types.SimpleNamespace(SNAPSHOT="SNAPSHOT")
    module = types.ModuleType("databricks.sdk.service.postgres")
    for n, cls in models.items():
        setattr(module, n, cls)
    setattr(module, "SyncedTableSyncedTableSpecSyncedTableSchedulingPolicy", policy)
    setattr(module, "EndpointType", types.SimpleNamespace(ENDPOINT_TYPE_READ_WRITE="READ_WRITE"))
    # a spec is built with keyword arguments and read back with attributes that may not have been given
    for cls in models.values():
        cls.__getattr__ = lambda self, name: None
    for name, mod in (("databricks.sdk", types.ModuleType("databricks.sdk")), ("databricks.sdk.service", types.ModuleType("databricks.sdk.service")), ("databricks.sdk.service.postgres", module)):
        monkeypatch.setitem(sys.modules, name, mod)
    return models


def test_a_missing_project_is_created_and_a_present_one_is_reused(sdk_models):
    logs = []
    w = FakeWorkspace()
    lb = T.Lakebase(w, "strata", log=logs.append)
    lb.ensure_project()
    assert w.postgres.log == ["create_project strata strata", "wait project"] and "created" in logs[-1] and lb.branch == "projects/strata/branches/production"
    logs.clear()
    w2 = FakeWorkspace(projects=["strata"])
    lb2 = T.Lakebase(w2, "strata", log=logs.append)
    lb2.ensure_project()
    assert w2.postgres.log == [] and "reused" in logs[-1]


def test_a_missing_catalog_is_created_over_the_branch_and_a_present_one_is_reused(sdk_models):
    logs = []
    w = FakeWorkspace(projects=["strata"])
    lb = T.Lakebase(w, "strata", catalog="sch_lb", log=logs.append)
    lb.ensure_project()
    lb.resolve()
    lb.ensure_catalog()
    assert w.postgres.log == ["create_catalog sch_lb databricks_postgres projects/strata/branches/production", "wait catalog"] and "created" in logs[-1]
    w2 = FakeWorkspace(projects=["strata"], catalogs=["sch_lb"])
    lb2 = T.Lakebase(w2, "strata", catalog="sch_lb", log=logs.append)
    lb2.ensure_project()
    lb2.resolve()
    lb2.ensure_catalog()
    assert w2.postgres.log == [] and "reused" in logs[-1]


def test_the_branch_and_database_can_be_named_and_a_wrong_one_is_an_error(sdk_models):
    w = FakeWorkspace(projects=["strata"])
    lb = T.Lakebase(w, "strata", branch="projects/strata/branches/dev", database="projects/strata/branches/dev/databases/db", log=lambda m: None)
    lb.resolve()
    assert lb.endpoint == "projects/strata/branches/dev/endpoints/primary"
    bad = T.Lakebase(w, "strata", branch="projects/strata/branches/dev", database="nope", log=lambda m: None)
    with pytest.raises(RuntimeError, match="not on the branch"):
        bad.resolve()


def test_the_catalog_name_defaults_to_the_schema_with_lb():
    assert S.lakebase_catalog_name(C) == "sch_lb" and S.lakebase_catalog_name(C, "mine") == "mine"


def test_synced_tables_are_made_when_missing_share_one_pipeline_and_are_updated_once(sdk_models):
    logs = []
    w = FakeWorkspace(projects=["strata"])
    lb = T.Lakebase(w, "strata", catalog="sch_lb", log=logs.append)
    lb.ensure_project()
    lb.resolve()
    lb.ensure_synced(S, C, timeout_s=5)
    made = [x for x in w.postgres.log if x.startswith("create_synced")]
    assert len(made) == 3 and "new=True" in made[0] and all("existing=pipe-1" in x for x in made[1:])
    assert "src=cat.sch.wells_wkb pk=['well_id']" in made[0]
    assert w.updates == ["pipe-1"], "one snapshot update loads the three tables"


def test_synced_tables_that_are_there_are_reused_and_resynced(sdk_models):
    logs = []
    w = FakeWorkspace(projects=["strata"], synced=list(S.LAKEBASE_SOURCES))
    lb = T.Lakebase(w, "strata", catalog="sch_lb", log=logs.append)
    lb.ensure_project()
    lb.resolve()
    lb.ensure_synced(S, C, timeout_s=5)
    assert not [x for x in w.postgres.log if x.startswith("create_synced")] and w.updates == ["pipe-1"]
    assert sum("synced table" in m and "reused" in m for m in logs) == 3


def test_a_failed_sync_update_is_an_error(sdk_models):
    w = FakeWorkspace(projects=["strata"], synced=list(S.LAKEBASE_SOURCES), update_state="FAILED")
    lb = T.Lakebase(w, "strata", catalog="sch_lb", log=lambda m: None)
    lb.ensure_project()
    lb.resolve()
    with pytest.raises(RuntimeError, match="ended FAILED"):
        lb.ensure_synced(S, C, timeout_s=5)


def test_a_table_that_is_not_online_after_the_update_is_an_error(sdk_models):
    w = FakeWorkspace(projects=["strata"], synced=list(S.LAKEBASE_SOURCES))
    w.postgres.synced["wells_sync"] = "SYNCED_TABLE_OFFLINE"
    lb = T.Lakebase(w, "strata", catalog="sch_lb", log=lambda m: None)
    lb.ensure_project()
    lb.resolve()
    with pytest.raises(RuntimeError, match="wells_sync is .*OFFLINE"):
        lb.ensure_synced(S, C, timeout_s=5)


def test_an_error_that_is_not_a_404_is_not_taken_for_a_missing_project():
    class Boom(Exception):
        pass

    class W:
        class postgres:  # noqa: N801
            @staticmethod
            def get_project(name):
                raise Boom("permission denied")

    with pytest.raises(Boom):
        T.Lakebase(W, "strata", log=lambda m: None).ensure_project()


# --- measure ----------------------------------------------------------------------------------------------------------------------


class FakeEngine:
    def __init__(self, ms):
        self.ms, self.calls = ms, []

    def run(self, statement, params=None, limit_s=0):
        self.calls.append(statement)
        return [{"x": 1}] * 3, self.ms


def test_the_p50_is_the_median_of_the_warm_runs():
    seen = iter([100, 1, 2, 3, 4, 5])
    out = T.timed(lambda: next(seen) and 7, 5)
    assert len(out) == 5 and all(n == 7 for _, n in out)


def test_measure_covers_each_engine_and_calls_each_function_the_app_calls(monkeypatch):
    sql, rt = FakeEngine(10), FakeEngine(1)
    monkeypatch.setattr(T, "a_vector_tile", lambda eng, s: {"tile_id": 5, "z": 13, "x": 1, "y": 2})
    rows = T.measure(sql, rt, None, S, C, runs=3)
    calls = [r[1] for r in rows]
    assert any(c.startswith("screen_aoi(hero") for c in calls) and any(c.startswith("screen_aoi(drawn") for c in calls) and any(c.startswith("assets_near") for c in calls)
    assert any(c.startswith("tile(") for c in calls) and any(c.startswith("latest_readings") for c in calls) and any(c.startswith("tiles view") for c in calls)
    assert {r[0] for r in rows} == {"DBSQL", "RT"}
    # 1 warm-up and 3 runs of each
    assert len(sql.calls) == 2 * 4 and len(rt.calls) == 5 * 4
    assert all(r[2] >= 0 for r in rows)


def test_the_screening_calls_of_measure_use_the_same_signature_as_the_app():
    src = Path(T.__file__).read_text()
    assert "screen_aoi('{HERO}', 'hero')" in src and "assets_near(-103.65, 31.98, 500)" in src


# --- a step name that is not one is refused -------------------------------------------------------------------------------------------


def test_the_steps_and_their_defaults():
    assert set(T.DEFAULT_STEPS) <= set(T.STEPS) and "measure" not in T.DEFAULT_STEPS and "grants" not in T.DEFAULT_STEPS


# --- check: the live checks, against a fake workspace ------------------------------------------------------------------------------------


class CheckEngine:
    """Answers the statements of `check` the way the workspace does: text from a classic warehouse, numbers from RT."""

    def __init__(self, realtime=False, tile_bytes=522, near=("A", "B"), fed=0.1546, steep=12.5, hero_wells=1990, basin_hucs=("H1",), stored=12.5, preset=3.95,
                 prox=(100, 100, 100, 100, 100), prox_off=0, corridor_wells=100, overlaps=0, steep_hucs=("H1",), blm_plain=22828, skipped=(), refuse_fromfile=False):
        self.refuse_fromfile = refuse_fromfile  # a warehouse on Databricks SQL 2026.49 or later: the functions are there, the call is refused
        self.skipped = skipped  # the functions of the schema that were not created (the gbx_rst_fromfile limitation)
        self.realtime, self.tile_bytes, self.near, self.fed, self.preset = realtime, tile_bytes, near, fed, preset
        self.steep, self.hero_wells, self.basin_hucs, self.stored = steep, hero_wells, basin_hucs, stored
        self.prox, self.prox_off, self.corridor_wells, self.overlaps, self.steep_hucs, self.blm_plain = prox, prox_off, corridor_wells, overlaps, steep_hucs, blm_plain

    def val(self, v):
        return v if self.realtime else str(v)

    def run(self, statement, params=None, limit_s=0):
        v = self.val
        if "gbx_rst_fromfile(CAST(NULL AS FILE))" in statement:  # the probe: what a warehouse on Databricks SQL 2026.48 answers
            if self.refuse_fromfile:
                raise RuntimeError(f"statement failed on wh: [FILE_ACCESS_IN_CATALOG_OBJECT.READ] File access in the view or function `cat`.`sch_gbx`.`gbx_rst_fromfile` is limited to reading BLOBs. Statement: {statement}")
            return [{"ok": True}], 1.0
        if "information_schema.routines" in statement:
            return [{"n": f} for f in S.FUNCTIONS if f not in self.skipped], 1.0
        if "information_schema.tables" in statement:
            return [{"n": t} for t in S.READ_TABLES if not (t in S.FROMFILE_TABLES and "aoi_raster_stats" in self.skipped)], 1.0
        if statement.startswith("SELECT DISTINCT w.huc FROM cat.sch.silver_watersheds"):
            return [{"huc": h} for h in self.steep_hucs], 1.0
        if "FROM cat.sch.wells_proximity" in statement and "count(DISTINCT well_id)" in statement:
            return [dict(zip(("wells", "rows", "ids", "pipe", "road"), (v(x) for x in self.prox)))], 1.0
        if "CROSS JOIN l" in statement:
            return [{"n": v(40), "off": v(self.prox_off)}], 1.0
        if "nearest_pipeline_m <= 1000" in statement:
            return [{"n": v(100)}], 1.0
        if "JOIN cat.sch.pipeline_corridor_1km c ON" in statement:
            return [{"n": v(self.corridor_wells)}], 1.0
        if "FROM cat.sch.wells_public_land WHERE owner_name = 'BLM'" in statement:
            return [{"n": v(22828)}], 1.0
        if "JOIN cat.sch.silver_public_land p ON st_intersects(p.geom, w.geom) WHERE p.owner_name = 'BLM'" in statement:
            return [{"n": v(self.blm_plain)}], 1.0
        if "FROM cat.sch.pipeline_corridor_1km a JOIN" in statement:
            return [{"n": v(self.overlaps)}], 1.0
        if "screen_aoi(" in statement:
            if "POLYGON((10 10" in statement:
                names = ["wells_total", "wells_tx", "wells_nm", "federal_land_pct"]
                return [{"metric": m, "value": v(0.0), "unit": "x", "detail": ""} for m in names], 1.0
            rows = {"wells_total": 1990.0, "wells_tx": 835.0, "wells_nm": 1155.0, "federal_land_pct": self.fed, "public_land_pct": self.fed, "slope_gt_10pct_acres": 3.95}
            return [{"metric": m, "value": v(x), "unit": "x", "detail": "precomputed for hero" if "'hero'" in statement else ""} for m, x in rows.items()], 1.0
        if "FROM cat.sch.aoi_raster_stats_preset WHERE aoi_name = 'hero'" in statement:
            return [{"value": v(self.preset)}], 1.0
        if "gbx_rst_sample(" in statement:
            # the per-well oracle over the steep box: 120 wells the window holds, one in an edge pixel it masks
            rows = [{"well_id": f"o{i}", "live": v(12.5), "stored": v(self.stored)} for i in range(120)]
            return rows + [{"well_id": "edge", "live": None, "stored": v(3.0)}], 1.0
        if "wells_slope b ON" in statement:
            return [{"well_id": "w1", "live": v(12.5), "stored": v(self.stored)}, {"well_id": "w2", "live": v(30.0), "stored": v(30.0)}], 1.0
        if "wells_on_slope(" in statement:
            if ", 0)" in statement:
                return [{"n": v(self.hero_wells)}], 1.0
            return [{"well_id": "w1", "slope_pct": v(self.steep), "huc12": "H1", "gauges_falling": v(1)}, {"well_id": "w2", "slope_pct": v(30.0), "huc12": "H1", "gauges_falling": v(1)}], 1.0
        if "steep_wells_by_watershed(" in statement:
            return [{"huc12": h, "gauges_falling": v(1), "wells_total": v(9), "wells_steep": v(2), "max_slope_pct": v(30.0)} for h in self.basin_hucs], 1.0
        if "JOIN cat.sch.gauges_latest g" in statement:
            return [{"huc": "H1", "n": v(1)}], 1.0
        if "FROM cat.sch.wells WHERE st_intersects" in statement:
            return [{"n": v(1990)}], 1.0
        if "silver_public_land" in statement or "silver_federal_land" in statement:
            return [{"pct": v(0.1546)}], 1.0
        if "assets_near" in statement:
            return [{"asset_id": a} for a in self.near], 1.0
        if "st_distancesphere" in statement:
            return [{"well_id": "A"}, {"well_id": "B"}], 1.0
        if "FROM cat.sch.tiles_mvt" in statement:
            return [{"tile_id": v(5), "z": v(13), "x": v(1), "y": v(2)}], 1.0
        if "length(" in statement:
            return [{"n": v(self.tile_bytes)}], 1.0
        raise AssertionError(statement)


def test_check_passes_when_the_engines_agree(capsys):
    T.check(CheckEngine(), CheckEngine(realtime=True), None, S, C)
    out = capsys.readouterr().out
    assert out.count("CHECK ok") == 22 and "FAIL" not in out


@pytest.mark.parametrize(
    "bad, what",
    [
        ({"prox": (100, 99, 99, 99, 99)}, "wells_proximity has one row with both distances"),
        ({"prox": (100, 100, 100, 100, 90)}, "wells_proximity has one row with both distances"),
        ({"prox_off": 3}, "of 40 wells of the hero area equals the distance to every line"),
        ({"corridor_wells": 60}, "the wells in pipeline_corridor_1km"),
        ({"overlaps": 1}, "no two polygons of pipeline_corridor_1km overlap"),
        ({"blm_plain": 22827}, "wells_public_land holds the 22827 active wells on BLM land"),
    ],
)
def test_check_fails_naming_the_proximity_check_that_does_not_hold(bad, what):
    with pytest.raises(SystemExit) as e:
        T.check(CheckEngine(**bad), CheckEngine(realtime=True), None, S, C)
    assert what in str(e.value)


def test_check_compares_the_hero_screening_with_the_stored_preset_row_not_a_fixed_number():
    # the lease moved once and a written-in 0.62 acres failed the check: the stored row is the oracle
    T.check(CheckEngine(preset=3.95), CheckEngine(realtime=True), None, S, C)
    with pytest.raises(SystemExit) as e:
        T.check(CheckEngine(preset=0.62), CheckEngine(realtime=True), None, S, C)
    assert "the hero area reads its preset raster rows" in str(e.value)


def test_check_compares_the_tile_bytes_of_a_text_answer_with_a_numeric_one():
    """The classic warehouse gives '522' and RT gives 522: they are the same tile."""
    T.check(CheckEngine(tile_bytes=522), CheckEngine(realtime=True, tile_bytes=522), None, S, C)


def test_check_fails_naming_each_check_that_does_not_hold(capsys):
    with pytest.raises(SystemExit) as e:
        T.check(CheckEngine(), CheckEngine(realtime=True, near=("A", "B", "C")), None, S, C)
    assert "assets_near" in str(e.value) and "1 checks failed" in str(e.value)
    with pytest.raises(SystemExit) as e:
        T.check(CheckEngine(fed=50.0), CheckEngine(realtime=True), None, S, C)
    assert "federal_land_pct" in str(e.value)


def test_the_drawn_area_of_the_measurement_is_not_a_preset():
    """A preset polygon is read from a table, so the 'drawn' call must be another polygon to measure the live raster read."""
    from shapely import wkt

    import _gold as G

    drawn = wkt.loads(T.DRAWN)
    for polygon in G.PRESETS.values():
        assert not drawn.equals(wkt.loads(polygon))
    assert 10e6 < __import__("gold_geo").to_5070(drawn).area < 20e6


def test_measurements_are_saved_as_a_commented_table():
    sql = FakeEngine(1)
    T.save_measurements(sql, S, C, [("RT", "tile('x')", 10.0, 9.0, 12.0, 1)])
    assert sql.calls[0].startswith("CREATE OR REPLACE TABLE cat.sch.engine_latency AS SELECT * FROM VALUES ('RT', 'tile(\\'x\\')', 10.0")
    assert "RTAS" not in sql.calls[0] and "STRING COMMENT" not in sql.calls[0], "a schema cannot be given in a replace-table-as-select"
    assert any(c.startswith("COMMENT ON TABLE cat.sch.engine_latency") for c in sql.calls) and sum(c.startswith("COMMENT ON COLUMN") for c in sql.calls) == 6


# --- the project and the catalog: what a step that only reads may do ----------------------------------------------------------------------


def lakebase_ns(**kw):
    ns = dict(lakebase_project="strata", lakebase_branch="", lakebase_database="", lakebase_catalog="")
    ns.update(kw)
    return types.SimpleNamespace(**ns)


def test_attach_uses_the_project_that_is_there_and_makes_nothing(sdk_models):
    w = FakeWorkspace(projects=["strata"])
    lb = T._attach(w, lakebase_ns(), S, C)
    assert lb.branch == "projects/strata/branches/production" and lb.endpoint.endswith("/endpoints/primary") and lb.host == "host.example"
    assert w.postgres.log == [], "a step that only reads makes no project, catalog or table"


def test_attach_to_a_project_that_does_not_exist_fails_naming_the_variable_and_makes_nothing(sdk_models):
    w = FakeWorkspace(projects=["strata"])
    with pytest.raises(RuntimeError) as e:
        T._attach(w, lakebase_ns(lakebase_project="strat"), S, C)  # a typo
    assert "projects/strat does not exist" in str(e.value) and "lakebase_project" in str(e.value) and "Fix:" in str(e.value)
    assert w.postgres.log == [] and w.postgres.projects == {"strata"}, "nothing was created for the typo"


def test_the_setup_step_makes_the_project_the_catalog_and_the_tables_and_a_second_run_reuses_them(sdk_models, monkeypatch):
    ran = []
    monkeypatch.setattr(T.Lakebase, "setup_postgres", lambda self, S_: ran.append("postgres"))
    w = FakeWorkspace(tables=[])  # a workspace with no tile table: only the three WKB copies are synced
    lb = T.lakebase(w, lakebase_ns(), S, C, log=lambda m: None)
    assert w.postgres.projects == {"strata"} and "create_project strata strata" in w.postgres.log
    assert any(x.startswith("create_catalog sch_lb") for x in w.postgres.log) and sum(x.startswith("create_synced") for x in w.postgres.log) == 3
    assert lb.catalog == "sch_lb" and ran == ["postgres"]
    again = FakeWorkspace(projects=["strata"], catalogs=["sch_lb"], synced=list(S.LAKEBASE_SOURCES), tables=[])
    T.lakebase(again, lakebase_ns(), S, C, log=lambda m: None)
    assert not [x for x in again.postgres.log if x.startswith(("create_project", "create_catalog", "create_synced"))]
    assert ran == ["postgres", "postgres"], "the views and indexes are made again on every run: a sync can drop them"


def test_the_endpoint_is_the_read_write_one_even_when_a_replica_is_listed_first(sdk_models):
    lb = T.Lakebase(FakeWorkspace(projects=["strata"]), "strata", log=lambda m: None)
    lb.ensure_project()
    lb.resolve()
    assert lb.endpoint.endswith("/endpoints/primary") and lb.host == "host.example"


def test_a_branch_with_only_a_read_replica_is_an_error(sdk_models):
    w = FakeWorkspace(projects=["strata"])
    w.postgres.list_endpoints = lambda parent: [Obj(name=f"{parent}/endpoints/r", status=Obj(endpoint_type="EndpointType.ENDPOINT_TYPE_READ_ONLY", hosts=Obj(host="r")))]
    lb = T.Lakebase(w, "strata", log=lambda m: None)
    lb.ensure_project()
    with pytest.raises(RuntimeError, match="no read-write endpoint"):
        lb.resolve()


def test_a_catalog_that_points_at_another_branch_or_database_is_not_reused(sdk_models):
    w = FakeWorkspace(projects=["strata"], catalogs=["sch_lb"])
    w.postgres.lakebase_catalogs["sch_lb"] = ("projects/other/branches/production", "databricks_postgres")
    lb = T.Lakebase(w, "strata", catalog="sch_lb", log=lambda m: None)
    lb.ensure_project()
    lb.resolve()
    with pytest.raises(RuntimeError) as e:
        lb.ensure_catalog()
    assert "projects/other/branches/production" in str(e.value) and "lakebase_catalog" in str(e.value)
    w.postgres.lakebase_catalogs["sch_lb"] = ("projects/strata/branches/production", "another_db")
    with pytest.raises(RuntimeError, match="another_db"):
        lb.ensure_catalog()
    assert not [x for x in w.postgres.log if x.startswith("create_catalog")]


def test_a_catalog_of_that_name_that_is_not_a_lakebase_catalog_is_not_taken_over(sdk_models):
    w = FakeWorkspace(projects=["strata"], other_catalogs=["sch_lb"])
    lb = T.Lakebase(w, "strata", catalog="sch_lb", log=lambda m: None)
    lb.ensure_project()
    lb.resolve()
    with pytest.raises(RuntimeError, match="is not a Lakebase catalog"):
        lb.ensure_catalog()
    assert w.postgres.log == []


# --- the grant step checks the Postgres side before it grants anything in Unity Catalog ---------------------------------------------


class Grantee:
    """A Lakebase stand-in for `grants()`: records the order of its calls; the role may be missing."""

    def __init__(self, order, role_exists=True):
        self.order, self.role_exists = order, role_exists

    def verify_grant_targets(self, S_, role):
        self.order.append("verify postgres")
        if not self.role_exists:
            raise RuntimeError(f"the Postgres role {role} does not exist")

    def grant(self, S_, role):
        self.order.append("grant postgres")


class OrderedSql(FakeSql):
    def __init__(self, order, *a, **k):
        super().__init__(*a, **k)
        self.order = order

    def run(self, statement, params=None, limit_s=0):
        if statement.startswith("GRANT"):
            self.order.append("grant unity catalog")
        return super().run(statement, params, limit_s)


def test_a_missing_postgres_role_stops_the_grant_before_any_unity_catalog_grant():
    n = S.securables(C, "cat.sch_gbx")
    order = []
    sql = OrderedSql(order, n["table"], n["function"])
    with pytest.raises(RuntimeError, match="role .* does not exist"):
        T.grants(sql, Grantee(order, role_exists=False), S, C, APP_ID, "cat.sch_gbx", log=lambda m: None)
    assert order == ["verify postgres"], "nothing was granted"
    assert not [s for s in sql.log if s.startswith("GRANT")]


def test_the_grant_checks_postgres_first_then_grants_in_unity_catalog_then_in_postgres():
    n = S.securables(C, "cat.sch_gbx")
    order = []
    T.grants(OrderedSql(order, n["table"], n["function"]), Grantee(order), S, C, APP_ID, "cat.sch_gbx", log=lambda m: None)
    assert order[0] == "verify postgres" and order[-1] == "grant postgres" and "grant unity catalog" in order[1:-1]


def test_a_service_principal_that_is_not_an_application_id_runs_nothing():
    n = S.securables(C, "cat.sch_gbx")
    sql = FakeSql(n["table"], n["function"])
    with pytest.raises(ValueError):
        T.grants(sql, None, S, C, "not-a-uuid", "cat.sch_gbx", log=lambda m: None)
    assert sql.log == []


# --- the geometry views and indexes a sync can drop ----------------------------------------------------------------------------------


class IndexConn(FakeConn):
    def __init__(self, indexes=(), views=()):
        super().__init__()
        self.indexes, self.views = set(indexes), set(views)


class IndexCursor(FakeCursor):
    def fetchone(self):
        sql, args = self.last
        if "pg_indexes" in sql:
            return (1,) if args[-1] in self.conn.indexes else None  # (schema, index name)
        if "to_regclass" in sql:
            return ("x",) if args[0].split(".")[-1] in self.conn.views else (None,)
        return super().fetchone()


IndexConn.cursor = lambda self: IndexCursor(self)
ALL_INDEXES = ["wells_sync_geom_gix", "federal_land_sync_geom_gix", "aoi_watersheds_sync_geom_gix"]
ALL_VIEWS = ["wells_geo", "federal_land_geo", "aoi_watersheds_geo"]


def test_the_geometry_objects_are_reported_missing_when_a_sync_dropped_an_index():
    assert lb_with(IndexConn(ALL_INDEXES, ALL_VIEWS)).missing_geometry_objects() == []
    got = lb_with(IndexConn(ALL_INDEXES[1:], ALL_VIEWS[:2])).missing_geometry_objects()
    assert got == ["index wells_sync_geom_gix", "view aoi_watersheds_geo"]


def test_the_names_the_check_looks_for_are_the_ones_the_statements_create():
    made = " ".join(S.pg_statements())
    for name in ALL_INDEXES + ALL_VIEWS:
        assert name in made, name


def test_postgres_setup_is_idempotent_and_runs_the_geometry_statements_again():
    conn = FakeConn()
    lb = lb_with(conn)
    lb.setup_postgres(S)
    lb.setup_postgres(S)
    ran = [sql for sql, _ in conn.log]
    assert ran.count("CREATE EXTENSION IF NOT EXISTS postgis") == 2
    assert sum("wells_sync_geom_gix" in x for x in ran) == 2
    assert all("IF NOT EXISTS" in x or x.startswith(("CREATE OR REPLACE VIEW", "SELECT")) for x in ran)


def test_check_fails_when_wells_on_slope_returns_a_well_under_the_floor():
    with pytest.raises(SystemExit) as e:
        T.check(CheckEngine(steep=9.99), CheckEngine(realtime=True), None, S, C)
    assert "none under the floor" in str(e.value) and "1 checks failed" in str(e.value)


def test_check_fails_when_the_hero_area_loses_wells_in_wells_on_slope():
    with pytest.raises(SystemExit) as e:
        T.check(CheckEngine(hero_wells=1989), CheckEngine(realtime=True), None, S, C)
    assert "wells_on_slope(hero, 0)" in str(e.value)


def test_check_fails_when_the_basin_wide_list_is_not_the_watersheds_with_a_falling_gauge_and_a_steep_well():
    with pytest.raises(SystemExit) as e:
        T.check(CheckEngine(basin_hucs=("H1", "H2")), CheckEngine(realtime=True), None, S, C)
    assert "steep_wells_by_watershed lists the watersheds with a falling gauge and a steep well" in str(e.value)
    with pytest.raises(SystemExit):
        T.check(CheckEngine(basin_hucs=("H1",), steep_hucs=("H1", "H3")), CheckEngine(realtime=True), None, S, C)


class IndexlessLakebase:
    def missing_geometry_objects(self):
        return ["index wells_sync_geom_gix"]

    def connect(self):
        raise RuntimeError("stop after the index check")


def test_check_fails_naming_an_index_that_a_sync_dropped(capsys):
    with pytest.raises(RuntimeError, match="stop after"):
        T.check(CheckEngine(), CheckEngine(realtime=True), IndexlessLakebase(), S, C)
    out = capsys.readouterr().out
    assert "CHECK FAIL the Postgres geometry views and expression indexes are in place, missing ['index wells_sync_geom_gix']" in out
    assert "run the lakebase step" in out


def test_check_fails_when_the_stored_slope_differs_from_the_raster_read():
    with pytest.raises(SystemExit) as e:
        T.check(CheckEngine(stored=11.0), CheckEngine(realtime=True), None, S, C)
    assert "wells_slope holds the slope wells_on_slope reads" in str(e.value)
    assert "wells_slope equals gbx_rst_sample of each well at the raster's own resolution" in str(e.value)


def test_check_reads_the_per_well_oracle_at_full_resolution_through_the_gbx_schema(capsys):
    """The oracle reads the window with no resolution (full resolution, the 10 m wells_slope holds) through the GeoBrix schema,
    and calls gbx_rst_sample once per well."""
    seen = []

    class Spy(CheckEngine):
        def run(self, statement, params=None, limit_s=0):
            if "gbx_rst_sample(" in statement:
                seen.append(statement)
            return super().run(statement, params, limit_s)

    T.check(Spy(), CheckEngine(realtime=True), None, S, C, "cat.gbx")
    (q,) = seen
    assert "cat.gbx.gbx_rst_fromfile(r.file, 'GTiff', box.g, 'EPSG:4326')" in q and "cat.gbx.gbx_rst_sample(t.t, w.geom" in q
    assert "CHECK ok   wells_slope equals gbx_rst_sample of each well" in capsys.readouterr().out


# --- wells_slope: the slope at each well -------------------------------------------------------------------------------------------------------


def slope_raster(tmp_path, name="slope.tif", nodata_at=None):
    """A 40 x 40 slope raster in UTM 13N at 10 m whose value is its column number, so the grade at a point is known."""
    import numpy as np
    import rasterio
    from rasterio.crs import CRS
    from rasterio.transform import from_origin

    data = np.tile(np.arange(40, dtype="float32"), (40, 1))
    if nodata_at:
        data[nodata_at] = -9999.0
    tf = from_origin(500000.0, 3540000.0, 10.0, 10.0)
    path = str(tmp_path / name)
    with rasterio.open(path, "w", driver="GTiff", height=40, width=40, count=1, dtype="float32", crs=CRS.from_epsg(32613), transform=tf, nodata=-9999.0) as d:
        d.write(data, 1)
    return path, tf


def lonlat_of_pixel(tf, row, col):
    import pyproj

    x, y = tf * (col + 0.5, row + 0.5)
    lon, lat = pyproj.Transformer.from_crs("EPSG:32613", "EPSG:4326", always_xy=True).transform(x, y)
    return lon, lat


def wells_frame(spark, points):
    rows = [(f"w{i}", x, y) for i, (x, y) in enumerate(points)]
    return spark.createDataFrame(rows, "well_id string, lon double, lat double")


@pytest.fixture(scope="module")
def gbx_spark(spark):
    """The test session with the GeoBrix SQL functions registered, as the wells_slope step registers them on its job session."""
    from databricks.labs import gbx

    gbx.register(spark)
    return spark


def test_the_slope_frame_gives_each_well_its_slope_across_cells(gbx_spark, tmp_path):
    path, tf = slope_raster(tmp_path, nodata_at=(5, 7))
    inside = [lonlat_of_pixel(tf, r, c) for r, c in [(1, 2), (20, 30), (39, 0), (10, 10), (5, 7)]]
    # cells of 0.002 degrees (about 200 m): the wells fall in several groups, each one call of gbx_rst_samplepoints
    frame = T.well_slope_frame(wells_frame(gbx_spark, inside + [(-110.0, 40.0)]), path, cell_deg=0.002)
    got = {r.well_id: r.slope_pct for r in frame.collect()}
    assert got == {"w0": 2.0, "w1": 30.0, "w2": 0.0, "w3": 10.0, "w4": None, "w5": None}, "the column number is the grade; NoData and a well outside the file are NULL"
    assert frame.columns == ["well_id", "slope_pct"]


def test_the_slope_frame_keeps_every_well_once(gbx_spark, tmp_path):
    path, tf = slope_raster(tmp_path)
    pts = [lonlat_of_pixel(tf, r, c) for r in range(0, 40, 3) for c in range(0, 40, 3)]
    got = sorted(r.well_id for r in T.well_slope_frame(wells_frame(gbx_spark, pts), path).collect())
    assert got == sorted(f"w{i}" for i in range(len(pts)))


def test_the_slope_frame_equals_gbx_rst_sample_well_for_well(gbx_spark, tmp_path):
    """The grouped call gives each well what one gbx_rst_sample call per well gives (the equality the check step proves on the
    workspace)."""
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as F

    path, tf = slope_raster(tmp_path, nodata_at=(12, 25))
    pts = [lonlat_of_pixel(tf, r, c) for r in range(0, 40, 4) for c in range(1, 40, 6)] + [(-110.0, 40.0)]
    wells = wells_frame(gbx_spark, pts)
    grouped = {r.well_id: r.slope_pct for r in T.well_slope_frame(wells, path, cell_deg=0.001).collect()}
    tile = rx.rst_fromfile(F.lit(path))
    geom = F.concat(F.lit("POINT("), F.col("lon").cast("string"), F.lit(" "), F.col("lat").cast("string"), F.lit(")"))
    one = {r.well_id: r.v for r in wells.select("well_id", rx.rst_sample(tile, geom, F.lit("EPSG:4326")).getItem(0).alias("v")).collect()}
    assert grouped == one and sum(v is not None for v in one.values()) == len(pts) - 2, "all but the NoData pixel and the well outside"


def test_a_cell_whose_tile_does_not_open_keeps_its_wells_with_a_null_slope(gbx_spark, tmp_path):
    """gbx_rst_samplepoints of a NULL tile is NULL; arrays_zip of it would drop the cell's wells. They stay, each NULL."""
    path, tf = slope_raster(tmp_path)
    pts = [lonlat_of_pixel(tf, r, c) for r, c in [(1, 1), (5, 9), (30, 30)]]
    frame = T.well_slope_frame(wells_frame(gbx_spark, pts), str(tmp_path / "missing.tif"), partitions=2)
    assert {r.well_id: r.slope_pct for r in frame.collect()} == {"w0": None, "w1": None, "w2": None}


@pytest.mark.parametrize("lon,lat", [(float("nan"), 32.0), (-104.0, float("inf")), (None, 32.0)])
def test_a_well_without_finite_coordinates_has_a_null_slope_and_does_not_fail_its_cell(gbx_spark, tmp_path, lon, lat):
    path, tf = slope_raster(tmp_path)
    good = lonlat_of_pixel(tf, 3, 4)
    frame = T.well_slope_frame(wells_frame(gbx_spark, [good, (lon, lat)]), path, cell_deg=10.0)
    assert {r.well_id: r.slope_pct for r in frame.collect()} == {"w0": 4.0, "w1": None}


def test_a_positive_nodata_value_is_null_not_a_slope(gbx_spark, tmp_path):
    """The raster's own NoData decides, whatever its sign: a positive 9999 is NULL, not a 9999 percent grade."""
    import numpy as np
    import rasterio
    from rasterio.crs import CRS
    from rasterio.transform import from_origin

    data = np.tile(np.arange(40, dtype="float32"), (40, 1))
    data[6, 9] = 9999.0
    tf = from_origin(500000.0, 3540000.0, 10.0, 10.0)
    path = str(tmp_path / "pos_nodata.tif")
    with rasterio.open(path, "w", driver="GTiff", height=40, width=40, count=1, dtype="float32", crs=CRS.from_epsg(32613), transform=tf, nodata=9999.0) as d:
        d.write(data, 1)
    frame = T.well_slope_frame(wells_frame(gbx_spark, [lonlat_of_pixel(tf, 6, 9), lonlat_of_pixel(tf, 6, 10)]), path)
    assert {r.well_id: r.slope_pct for r in frame.collect()} == {"w0": None, "w1": 10.0}


class FakeTerrainSql:
    def __init__(self, rows):
        self.rows = rows

    def run(self, statement, params=None, limit_s=0):
        assert "kind = 'slope'" in statement and "cat.sch.rasters" in statement
        return self.rows, 1.0


def test_wells_slope_without_a_slope_raster_says_which_task_to_run(spark):
    with pytest.raises(SystemExit, match="raster_tiles"):
        T.wells_slope(FakeTerrainSql([]), spark, S, C)


def test_the_wells_slope_step_is_a_default_step_that_follows_the_gold_tables_and_precedes_the_functions():
    steps = list(T.DEFAULT_STEPS)
    assert steps.index("gold") < steps.index("wells_slope") < steps.index("functions")
    assert "wells_slope" in S.READ_TABLES and S.TAGS["wells_slope"] == "vector" and "wells_slope" in S.COMMENTS


# --- the Lakebase objects in a schema of a standard catalog (bundle variable lakebase_schema) ------------------------------


def test_with_no_schema_the_postgres_objects_stay_in_public():
    assert S.pg_schema_of("") == "public"
    st = S.pg_statements()
    assert not any(s.startswith("CREATE SCHEMA") for s in st) and any("public.saved_aoi" in s for s in st)
    assert S.pg_grants(APP_ID)[0] == f'GRANT USAGE ON SCHEMA public TO "{APP_ID}"'


def test_with_a_schema_every_postgres_object_and_grant_is_in_it():
    st = S.pg_statements("strata_lb")
    assert "CREATE SCHEMA IF NOT EXISTS strata_lb" in st and st.index("CREATE SCHEMA IF NOT EXISTS strata_lb") < next(i for i, s in enumerate(st) if "saved_aoi (" in s)
    assert not any("public." in s for s in st)
    for obj in ("strata_lb.saved_aoi", "strata_lb.annotation", "strata_lb.wells_geo", "strata_lb.wells_sync USING gist"):
        assert any(obj in s for s in st), obj
    g = S.pg_grants(APP_ID, "strata_lb")
    assert g[0] == f'GRANT USAGE ON SCHEMA strata_lb TO "{APP_ID}"' and not any("public." in x for x in g)
    assert f'GRANT SELECT, INSERT, UPDATE, DELETE ON strata_lb.saved_aoi TO "{APP_ID}"' in g
    assert f'GRANT SELECT, INSERT, UPDATE, DELETE ON strata_lb.annotation TO "{APP_ID}"' in g
    with pytest.raises(ValueError):
        S.pg_schema_of("Bad Name;")


def test_with_a_schema_no_catalog_is_made_the_uc_schema_is_and_the_synced_tables_go_in_it(sdk_models):
    logs, made_schemas = [], []
    w = FakeWorkspace(projects=["strata"], other_catalogs=["geospatial_catalog"])

    class Schemas:
        def get(self, full):
            if full not in made_schemas:
                raise NotFound(full)
            return Obj(full_name=full)

        def create(self, name, catalog_name, comment=None):
            made_schemas.append(f"{catalog_name}.{name}")

    w.schemas = Schemas()
    seen = []
    create = w.postgres.create_synced_table
    w.postgres.create_synced_table = lambda table, synced_table_id: (seen.append(synced_table_id), create(table, synced_table_id))[1]
    lb = T.Lakebase(w, "strata", catalog="geospatial_catalog", log=logs.append, schema="strata_lb")
    lb.ensure_project()
    lb.resolve()
    lb.ensure_catalog()
    lb.ensure_catalog()  # a second run reuses the schema
    assert made_schemas == ["geospatial_catalog.strata_lb"] and "reused" in logs[-1]
    assert not any(x.startswith("create_catalog") for x in w.postgres.log), "a standard catalog: no Lakebase catalog is made"
    lb.ensure_synced(S, C, timeout_s=5)
    assert seen and all(x.startswith("geospatial_catalog.strata_lb.") for x in seen)
    assert lb.pg_schema == "strata_lb"


def test_a_sync_pipeline_that_is_already_running_its_first_update_is_waited_for(sdk_models):
    """A pipeline made with a new synced table starts its own first update; starting another is a conflict, not a failure."""
    logs = []
    w = FakeWorkspace(projects=["strata"])

    class ResourceConflict(Exception):
        pass

    def busy(pipeline_id):
        raise ResourceConflict(f"An active update 'u0' already exists for pipeline '{pipeline_id}'.")

    w.pipelines.start_update = busy
    w.pipelines.get = lambda pipeline_id: Obj(latest_updates=[Obj(state=Obj(value="COMPLETED"))])
    lb = T.Lakebase(w, "strata", catalog="sch_lb", log=logs.append)
    lb.ensure_project()
    lb.resolve()
    lb.ensure_synced(S, C, timeout_s=5)
    assert any("already running" in x for x in logs) and not any("running the pipeline again" in x for x in logs)


def test_a_table_made_after_the_first_update_began_gets_one_more_update(sdk_models):
    """The first update loads only the tables that existed when it began: the others stay offline until the pipeline runs again."""
    logs = []
    w = FakeWorkspace(projects=["strata"])

    class ResourceConflict(Exception):
        pass

    calls = []

    def start(pipeline_id):
        calls.append(pipeline_id)
        if len(calls) == 1:
            raise ResourceConflict("An active update 'u0' already exists")
        for k in list(w.postgres.synced):
            w.postgres.synced[k] = "SYNCED_TABLE_ONLINE_NO_PENDING_UPDATE"
        return Obj(update_id="u2")

    w.pipelines.start_update = start
    w.pipelines.get = lambda pipeline_id: Obj(latest_updates=[Obj(state=Obj(value="COMPLETED"))])
    real_create = w.postgres.create_synced_table

    def create_offline(table, synced_table_id):
        real_create(table, synced_table_id)
        w.postgres.synced[synced_table_id.split(".")[-1]] = "SYNCED_TABLE_OFFLINE"

    w.postgres.create_synced_table = create_offline
    lb = T.Lakebase(w, "strata", catalog="sch_lb", log=logs.append)
    lb.ensure_project()
    lb.resolve()
    lb.ensure_synced(S, C, timeout_s=5)
    assert len(calls) == 2 and any("running the pipeline again" in x for x in logs)


# --- the GeoBrix UC functions follow the deployed wheel ---------------------------------------------------------------------

FN_WHEEL = "/Volumes/c/g/s/strata-new/geobrix-0.6.1+env6-py3-none-any.whl"
DESCRIBE = "Function:      c.s.gbx__x\nType:          SCALAR\nEnvironment Settings: dependencies={deps}\n                      environment_version=6"


def test_a_functions_dependencies_are_read_from_its_description():
    text = DESCRIBE.format(deps='["geobrix @ file:///w.whl", "h3==4.5.0"]')
    assert S.function_dependencies(text) == ["geobrix @ file:///w.whl", "h3==4.5.0"]
    assert S.function_dependencies("Function: c.s.gbx_x\nType: SCALAR") is None  # a SQL wrapper has no environment


def test_a_function_is_stale_when_its_wheel_or_its_mode_is_not_the_deployed_one():
    shared_new = ["geobrix @ file://" + FN_WHEEL, "h3==4.5.0"]
    volume_new = ["--no-index", "--find-links=/Volumes/c/g/s/strata-new/x86_64", "geobrix @ file://" + FN_WHEEL, "h3==4.5.0"]
    old = ["geobrix @ file:///Volumes/c/g/s/strata-old/geobrix-0.6.1+env6-py3-none-any.whl", "h3==4.5.0"]
    envs = {"gbx__a": shared_new, "gbx__b": volume_new, "gbx__c": old, "gbx__d": None}
    assert S.stale_environments(envs, FN_WHEEL, "shared") == ["gbx__b", "gbx__c"]  # volume-mode is not what shared installs; the old wheel is old
    assert S.stale_environments(envs, FN_WHEEL, "volume") == ["gbx__a", "gbx__c"]
    assert S.stale_environments({"gbx__a": volume_new}, FN_WHEEL, "volume") == []


class _FakeSql:
    """The statements the warehouse would get, and the answers for the two queries `install_gbx` makes."""

    def __init__(self, functions, deps_of):
        self.functions, self.deps_of, self.statements = functions, deps_of, []

    def run(self, statement, params=None, limit_s=900):
        self.statements.append(statement)
        if "information_schema.routines" in statement:
            return [{"n": f} for f in self.functions], 1.0
        if statement.startswith("DESCRIBE FUNCTION EXTENDED"):
            name = statement.split(".")[-1]
            deps = self.deps_of.get(name)
            return [{"function_desc": DESCRIBE.format(deps=__import__("json").dumps(deps)) if deps else "Function: x"}], 1.0
        return [], 1.0


def test_serving_installs_the_gbx_functions_again_when_they_are_from_another_wheel_or_mode(monkeypatch, tmp_path, capsys):
    from databricks.labs.gbx import uc

    folder = tmp_path / "strata-new"
    folder.mkdir()
    wheel = str(folder / "geobrix-0.6.1+env6-py3-none-any.whl")
    installed = []
    monkeypatch.setattr(uc, "install", lambda cat, sch, vol, only=None, dry_run=False, deps="shared", **kw: installed.append((vol, tuple(only), deps)) or ["CREATE OR REPLACE FUNCTION x"])
    names = S.GBX_FUNCTIONS + ["gbx__samplepoints_read"]
    shared_now = _FakeSql(names, {"gbx__samplepoints_read": ["geobrix @ file://" + wheel, "h3==4.5.0"]})
    T.install_gbx(shared_now, C, wheel, "cat.sch_gbx", S, "shared")
    assert installed == [] and f"all {len(S.GBX_FUNCTIONS)} are in" in capsys.readouterr().out  # same wheel, same mode: reused
    other_wheel = _FakeSql(names, {"gbx__samplepoints_read": ["geobrix @ file:///Volumes/old/geobrix-0.6.1+env6-py3-none-any.whl", "h3==4.5.0"]})
    T.install_gbx(other_wheel, C, wheel, "cat.sch_gbx", S, "shared")
    assert installed == [(str(folder), tuple(S.GBX_FUNCTIONS), "shared")] and "CREATE OR REPLACE FUNCTION x" in other_wheel.statements
    # the mode comes from the variable, not from what the folder holds: a staged folder with gbx_uc_deps shared still installs shared
    (folder / "wheels.txt").write_text("h3==4.5.0\n")
    installed.clear()
    T.install_gbx(_FakeSql(names, {"gbx__samplepoints_read": ["geobrix @ file://" + wheel, "h3==4.5.0"]}), C, wheel, "cat.sch_gbx", S, "shared")
    assert installed == []
    # volume: functions installed from PyPI are stale and are installed again from the folder
    T.install_gbx(_FakeSql(names, {"gbx__samplepoints_read": ["geobrix @ file://" + wheel, "h3==4.5.0"]}), C, wheel, "cat.sch_gbx", S, "volume")
    assert installed == [(str(folder), tuple(S.GBX_FUNCTIONS), "volume")]


def test_serving_stops_when_the_mode_is_volume_and_the_folder_has_no_staged_wheels(tmp_path):
    folder = tmp_path / "strata-bare"
    folder.mkdir()
    wheel = str(folder / "geobrix-0.6.1+env6-py3-none-any.whl")
    sql = _FakeSql(S.GBX_FUNCTIONS, {})
    with pytest.raises(SystemExit, match="holds no wheels.txt.*Fix: run strata_lf_setup --only uc_deps"):
        T.install_gbx(sql, C, wheel, "cat.sch_gbx", S, "volume")
    assert not any(st.startswith("CREATE") for st in sql.statements)
    with pytest.raises(SystemExit, match="Fix: use shared or volume"):
        T.install_gbx(sql, C, wheel, "cat.sch_gbx", S, "both")


def test_the_serving_task_is_given_the_uc_deps_mode_of_the_bundle():
    text = (LAKEFLOW / "databricks.yml").read_text()
    serving = text[text.index("python_file: ./serving/serving_task.py") :]
    serving = serving[: serving.index("environment_key")]
    assert '"--gbx-uc-deps"' in serving and "${var.gbx_uc_deps}" in serving


# --- the functions step grants EXECUTE again --------------------------------------------------------------------------------


def test_the_functions_step_grants_execute_again_from_the_grant_jobs_own_list(monkeypatch):
    import _gold as G

    monkeypatch.setattr(T, "install_gbx", lambda *a, **k: None)
    sql = _FakeSql(["aoi_raster_stats"], {})
    T.functions(sql, G, S, C, "cat.sch_gbx", "/Volumes/c/g/s/f/geobrix-0.6.1+env6-py3-none-any.whl", "shared", APP_ID)
    ran = [st for st in sql.statements if st.startswith("GRANT")]
    # one EXECUTE for each function of the schema and one on the GeoBrix schema: the same statements the grant job runs, and no table grants
    want = [st for what, st in S.grant_statements(C, APP_ID, "cat.sch_gbx") if what.startswith(("function ", "schema-execute "))]
    assert ran == want and len(ran) == len(S.FUNCTIONS) + 1 + len(S.GENIE_GBX_FUNCTIONS)
    assert all(st.startswith("GRANT EXECUTE") for st in ran) and any("cat.sch_gbx" in st for st in ran)
    # the grants come after every function was replaced: a replace later would drop them
    last_create = max(i for i, st in enumerate(sql.statements) if "CREATE OR REPLACE FUNCTION" in st)
    first_grant = min(i for i, st in enumerate(sql.statements) if st.startswith("GRANT"))
    assert first_grant > last_create


def test_check_leaves_out_the_checks_of_a_skipped_function_with_one_line_each_and_keeps_the_rest(capsys):
    skipped = ("screen_aoi", "wells_on_slope", "aoi_raster_stats", "raster_values_at_points")

    class Spy(CheckEngine):
        def __init__(self, **kw):
            super().__init__(skipped=skipped, **kw)
            self.seen = []

        def run(self, statement, params=None, limit_s=0):
            self.seen.append(statement)
            return super().run(statement, params, limit_s)

    spy = Spy()
    T.check(spy, CheckEngine(realtime=True), None, S, C)  # no exception
    out = capsys.readouterr().out
    lines = [x for x in out.splitlines() if x.startswith("SKIPPED ")]
    assert [x.split(":")[0] for x in lines] == ["SKIPPED cat.sch.screen_aoi", "SKIPPED cat.sch.wells_on_slope"]
    assert all("gbx_rst_fromfile" in x and "2026.48" in x and "Known limitations" in x for x in lines)
    assert not any("screen_aoi(" in st or "wells_on_slope(" in st or "gbx_rst_fromfile(" in st for st in spy.seen)
    assert "CHECK ok   assets_near finds" in out and "CHECK FAIL" not in out  # the checks that need no skipped function still ran
    # and they still fail hard
    with pytest.raises(SystemExit, match="checks failed"):
        T.check(Spy(near=("A", "B", "C")), CheckEngine(realtime=True, near=("A", "B", "C")), None, S, C)


def test_check_leaves_out_the_functions_that_read_a_raster_when_the_warehouse_refuses_gbx_rst_fromfile(capsys):
    """The functions are in the schema, but the warehouse is on Databricks SQL 2026.49 or later: the call is refused, so their checks are left out."""
    import raster as R

    class Spy(CheckEngine):
        def __init__(self, **kw):
            super().__init__(refuse_fromfile=True, **kw)
            self.seen = []

        def run(self, statement, params=None, limit_s=0):
            self.seen.append(statement)
            return super().run(statement, params, limit_s)

    spy = Spy()
    T.check(spy, CheckEngine(realtime=True), None, S, C)  # no exception
    out = capsys.readouterr().out
    assert any(x.startswith("SKIPPED cat.sch.screen_aoi:") and "2026.48" in x for x in out.splitlines())
    assert not any("screen_aoi(" in st or "wells_on_slope(" in st for st in spy.seen)
    assert "CHECK ok   assets_near finds" in out and "CHECK FAIL" not in out
    assert T.fromfile_skipped(spy, S, C) == [f for f in R.FROMFILE_FUNCTIONS if f in S.FUNCTIONS]
    # a failure of the probe that is not the limitation stops the check
    broken = CheckEngine()
    broken.run = lambda statement, params=None, limit_s=0: (_ for _ in ()).throw(RuntimeError("[PARSE_SYNTAX_ERROR] x")) if "CAST(NULL AS FILE)" in statement else CheckEngine.run(broken, statement, params, limit_s)
    with pytest.raises(RuntimeError, match="PARSE_SYNTAX_ERROR"):
        T.fromfile_skipped(broken, S, C)


def test_the_rt_call_of_the_preset_table_is_left_out_when_the_table_is_not_there(capsys):
    class Rt:
        def __init__(self):
            self.seen = []

        def run(self, statement, params=None, limit_s=0):
            self.seen.append(statement)
            return [{"tile_id": 1, "z": 13, "x": 1, "y": 1}], 1.0

    rt = Rt()
    T.rt_check(rt, S, C, "wkt", skip=("aoi_raster_stats_preset",))
    assert not any("aoi_raster_stats_preset" in st for st in rt.seen)
    assert "SKIPPED cat.sch.aoi_raster_stats_preset" in capsys.readouterr().out
    rt2 = Rt()
    T.rt_check(rt2, S, C, "wkt")
    assert any("aoi_raster_stats_preset" in st for st in rt2.seen)


def test_the_grants_skip_the_preset_table_with_the_functions_that_fill_it():
    n = S.securables(C, "cat.sch_gbx")
    gone = {"aoi_raster_stats", "raster_values_at_points", "screen_aoi", "wells_on_slope"}
    sql = FakeSql([t for t in n["table"] if not t.endswith("aoi_raster_stats_preset")], [f for f in n["function"] if f.split(".")[-1] not in gone])
    said = []
    T.grants(sql, None, S, C, APP_ID, "cat.sch_gbx", log=said.append)  # no exception
    assert not any("aoi_raster_stats_preset" in x for x in sql.log if x.startswith("GRANT"))
    assert any(m.startswith("SKIPPED cat.sch.aoi_raster_stats_preset") for m in said)


class _RefusingSql(_FakeSql):
    """A warehouse where `gbx_rst_fromfile` is not a function: a CREATE that calls it is refused, as Unity Catalog words it."""

    def run(self, statement, params=None, limit_s=900):
        if "CREATE OR REPLACE FUNCTION" in statement and ("gbx_rst_fromfile(" in statement or "aoi_raster_stats(" in statement):
            self.statements.append(statement)
            raise RuntimeError(
                "statement failed on wh: [UNRESOLVED_ROUTINE] Cannot resolve routine `cat`.`sch_gbx`.`gbx_rst_fromfile` on search path [..]. "
                f"SQLSTATE: 42883. Statement: {statement[:200]}"
            )
        return super().run(statement, params, limit_s)


def test_the_functions_step_skips_a_function_that_needs_gbx_rst_fromfile_and_goes_on(monkeypatch, capsys):
    import _gold as G
    import raster as R

    monkeypatch.setattr(T, "install_gbx", lambda *a, **k: None)
    sql = _RefusingSql([], {})
    T.functions(sql, G, S, C, "cat.sch_gbx", "/Volumes/c/g/s/f/w.whl", "shared", APP_ID)  # no exception
    out = capsys.readouterr().out
    skipped = [f for f in G.FUNCTIONS if f in R.FROMFILE_FUNCTIONS]
    assert skipped  # the gold functions that read a raster
    for f in skipped:
        line = next(x for x in out.splitlines() if x.startswith(f"SKIPPED cat.sch.{f}:"))
        assert "gbx_rst_fromfile" in line and "2026.48" in line and "Known limitations" in line
    # the others were made, and the grants are for those only
    made = [x for x in out.splitlines() if x.startswith("FUNCTION cat.sch.")]
    assert len(made) == len(G.FUNCTIONS) - len(skipped)
    granted = [st for st in sql.statements if st.startswith("GRANT EXECUTE ON FUNCTION cat.sch.")]
    assert granted and not any(f"cat.sch.{f} " in st for st in granted for f in skipped)


def test_the_functions_step_still_stops_on_an_error_that_is_not_the_limitation(monkeypatch):
    import _gold as G

    class Broken(_FakeSql):
        def run(self, statement, params=None, limit_s=900):
            if "CREATE OR REPLACE FUNCTION" in statement:
                raise RuntimeError("statement failed on wh: [PARSE_SYNTAX_ERROR] Syntax error. Statement: CREATE OR REPLACE FUNCTION cat.sch.screen_aoi")
            return super().run(statement, params, limit_s)

    monkeypatch.setattr(T, "install_gbx", lambda *a, **k: None)
    with pytest.raises(RuntimeError, match="PARSE_SYNTAX_ERROR"):
        T.functions(Broken([], {}), G, S, C, "cat.sch_gbx", "/Volumes/c/g/s/f/w.whl", "shared", None)


def test_the_install_lists_of_the_strata_bundle_are_all_unity_catalog_functions():
    from databricks.labs.gbx import uc

    from tiles import raster_task

    # gbx_rst_fromfile is in every list, and a grant or a check leaves it out where the functions that call it are skipped (`S.gbx_names`)
    for names in (S.GBX_FUNCTIONS, S.GENIE_GBX_FUNCTIONS, raster_task.UC_FUNCTIONS):
        assert "gbx_rst_fromfile" in names
    assert S.gbx_names(S.GBX_FUNCTIONS, skip=["aoi_raster_stats"]) == [f for f in S.GBX_FUNCTIONS if f != "gbx_rst_fromfile"]
    assert S.gbx_names(S.GBX_FUNCTIONS) == S.GBX_FUNCTIONS
    n = S.securables(C, "cat.sch_gbx", skip=["aoi_raster_stats"])["function"]
    assert "cat.sch_gbx.gbx_rst_fromfile" not in n and "cat.sch_gbx.gbx_rst_fromfile" in S.securables(C, "cat.sch_gbx")["function"]
    assert not any("gbx_rst_fromfile" in st for _, st in S.grant_statements(C, APP_ID, "cat.sch_gbx", skip=["aoi_raster_stats"]))
    assert any("gbx_rst_fromfile" in st for _, st in S.grant_statements(C, APP_ID, "cat.sch_gbx"))
    assert not any("gbx_rst_fromfile" in st for _, st in S.space_user_statements("cat.sch_gbx", ["a@b.c"], skip=["aoi_raster_stats"]))
    # every name the serving step installs is one `gbx.uc.install(only=...)` accepts
    uc.install("cat", "sch_gbx", "/Volumes/c/g/s/f", only=list(S.GBX_FUNCTIONS) + raster_task.UC_FUNCTIONS, dry_run=True)


def test_the_functions_step_without_an_app_says_that_nothing_was_granted(monkeypatch, capsys):
    import _gold as G

    monkeypatch.setattr(T, "install_gbx", lambda *a, **k: None)
    sql = _FakeSql(["aoi_raster_stats"], {})
    T.functions(sql, G, S, C, "cat.sch_gbx", "/Volumes/c/g/s/f/w.whl", "shared", None)
    assert not any(st.startswith("GRANT") for st in sql.statements)
    assert "run the serving_grant job" in capsys.readouterr().out


def test_the_serving_task_of_the_job_is_given_the_app_to_grant():
    text = (LAKEFLOW / "databricks.yml").read_text()
    serving = text[text.index("python_file: ./serving/serving_task.py") :]
    serving = serving[: serving.index("environment_key")]
    assert '"--grant-app"' in serving and "${var.app_name}" in serving


# --- the tile tables, synced to Lakebase -------------------------------------------------------------------------------------


def test_the_tile_tables_the_workspace_has_are_synced_in_a_pipeline_of_their_own_and_loaded_once(sdk_models):
    logs = []
    present = ["tiles_mvt", "tiles_png", "tiles_webp", "scale_tiles_timelapse"]
    w = FakeWorkspace(projects=["strata"], tables=present)
    lb = T.Lakebase(w, "strata", catalog="sch_lb", log=logs.append)
    lb.ensure_project()
    lb.resolve()
    made = lb.ensure_synced(S, C, resync=False, timeout_s=5, sources=S.LAKEBASE_TILE_SOURCES, optional=True)
    assert made == ["tiles_mvt_sync", "tiles_png_sync", "tiles_webp_sync", "scale_tiles_timelapse_sync"]
    created = [x for x in w.postgres.log if x.startswith("create_synced")]
    assert len(created) == 4 and "new=True" in created[0] and all("existing=pipe-1" in x for x in created[1:])
    assert "src=cat.sch.tiles_mvt pk=['tileset', 'tile_id']" in created[0]
    assert "src=cat.sch.scale_tiles_timelapse pk=['tileset', 'vintage', 'tile_id']" in created[3]
    assert w.updates == ["pipe-1"]
    # the tables the workspace lacks are skipped, and the log says which and why
    skipped = [m for m in logs if "skipped" in m]
    assert len(skipped) == len(S.LAKEBASE_TILE_SOURCES) - 4 and all("the workspace has no table cat.sch." in m for m in skipped)


def test_a_synced_table_with_another_key_than_the_source_now_has_is_dropped_and_made_again_alone(sdk_models):
    """The timelapse table was keyed (tileset, year, tile_id) and is now (tileset, vintage, tile_id): its synced table cannot be updated, so only that table is replaced."""
    logs = []
    w = FakeWorkspace(projects=["strata"], synced=["tiles_mvt_sync", "scale_tiles_timelapse_sync"], tables=["tiles_mvt", "scale_tiles_timelapse"])
    w.postgres.keys = {"tiles_mvt_sync": ["tileset", "tile_id"], "scale_tiles_timelapse_sync": ["tileset", "year", "tile_id"]}
    lb = T.Lakebase(w, "strata", catalog="sch_lb", log=logs.append)
    lb.ensure_project()
    lb.resolve()
    made = lb.ensure_synced(S, C, resync=False, timeout_s=5, sources=S.LAKEBASE_TILE_SOURCES, optional=True)
    drops = [x for x in w.postgres.log if x.startswith("delete_synced")]
    assert drops == ["delete_synced scale_tiles_timelapse_sync synced_tables/sch_lb.public.scale_tiles_timelapse_sync"]  # that table only; tiles_mvt_sync is untouched
    creates = [x for x in w.postgres.log if x.startswith("create_synced")]
    assert len(creates) == 1 and "src=cat.sch.scale_tiles_timelapse pk=['tileset', 'vintage', 'tile_id']" in creates[0] and "existing=pipe-1" in creates[0]
    assert made[-1] == "scale_tiles_timelapse_sync" and w.updates == ["pipe-1"]  # the new table is loaded by one update
    said = [m for m in logs if "scale_tiles_timelapse_sync" in m and "key" in m]
    assert any("dropped" in m and "year" in m and "vintage" in m for m in said), said


def test_a_synced_table_with_the_key_the_source_has_is_reused_and_one_whose_key_cannot_be_read_is_never_dropped(sdk_models):
    w = FakeWorkspace(projects=["strata"], synced=["scale_tiles_timelapse_sync", "tiles_mvt_sync"], tables=["tiles_mvt", "scale_tiles_timelapse"])
    w.postgres.keys = {"scale_tiles_timelapse_sync": ["tileset", "vintage", "tile_id"]}  # tiles_mvt_sync: the key is not on the object
    lb = T.Lakebase(w, "strata", catalog="sch_lb", log=lambda m: None)
    lb.ensure_project()
    lb.resolve()
    lb.ensure_synced(S, C, resync=False, timeout_s=5, sources=S.LAKEBASE_TILE_SOURCES, optional=True)
    assert not [x for x in w.postgres.log if x.startswith(("delete_synced", "create_synced"))] and w.updates == []


def test_a_key_the_api_lists_in_another_order_or_case_is_the_same_key(sdk_models):
    w = FakeWorkspace(projects=["strata"], synced=["scale_tiles_timelapse_sync"], tables=["scale_tiles_timelapse"])
    w.postgres.keys = {"scale_tiles_timelapse_sync": ["tile_id", "Vintage", "tileset"]}  # the columns of (tileset, vintage, tile_id), listed differently
    lb = T.Lakebase(w, "strata", catalog="sch_lb", log=lambda m: None)
    lb.ensure_project()
    lb.resolve()
    lb.ensure_synced(S, C, resync=False, timeout_s=5, sources=S.LAKEBASE_TILE_SOURCES, optional=True)
    assert not [x for x in w.postgres.log if x.startswith(("delete_synced", "create_synced"))] and w.updates == []


def test_tile_tables_that_are_there_are_not_copied_again(sdk_models):
    w = FakeWorkspace(projects=["strata"], synced=["tiles_mvt_sync"], tables=["tiles_mvt"])
    lb = T.Lakebase(w, "strata", catalog="sch_lb", log=lambda m: None)
    lb.ensure_project()
    lb.resolve()
    lb.ensure_synced(S, C, resync=False, timeout_s=5, sources=S.LAKEBASE_TILE_SOURCES, optional=True)
    assert not [x for x in w.postgres.log if x.startswith("create_synced")]
    assert w.updates == [], "no table was made: no update of the pipeline, so nothing is copied again"


def test_a_workspace_with_no_tile_table_syncs_nothing(sdk_models):
    w = FakeWorkspace(projects=["strata"], tables=[])
    lb = T.Lakebase(w, "strata", catalog="sch_lb", log=lambda m: None)
    lb.ensure_project()
    lb.resolve()
    assert lb.ensure_synced(S, C, resync=False, timeout_s=5, sources=S.LAKEBASE_TILE_SOURCES, optional=True) == []
    assert w.updates == []


def test_every_tile_table_of_the_catalog_is_synced_and_nothing_else():
    import json
    import pathlib

    catalog = json.loads((pathlib.Path(__file__).resolve().parents[4] / "apps" / "strata" / "config" / "tile_catalog.json").read_text())["tilesets"]
    assert {m["source"] for m in S.LAKEBASE_TILE_SOURCES.values()} == {c["table"] for c in catalog.values()}
    for name, m in S.LAKEBASE_TILE_SOURCES.items():
        assert name == f"{m['source']}_sync" and m["keys"][0] == "tileset" and m["keys"][-1] == "tile_id"
    assert [m["keys"] for n, m in S.LAKEBASE_TILE_SOURCES.items() if "vintage" in m["keys"]] == [["tileset", "vintage", "tile_id"]]
    assert set(S.LAKEBASE_TILE_SOURCES) <= set(S.PG_READ_IF_PRESENT)


def test_the_compute_is_raised_to_two_capacity_units_and_never_lowered(sdk_models):
    w = FakeWorkspace(projects=["strata"])
    lb = T.Lakebase(w, "strata", catalog="sch_lb", log=lambda m: None)
    lb.ensure_project()
    lb.resolve()
    lb.ensure_capacity()
    assert [x for x in w.postgres.log if x.startswith("update_endpoint")] == ["update_endpoint projects/strata/branches/production/endpoints/primary 0.5-2.0 ['spec.autoscaling_limit_min_cu', 'spec.autoscaling_limit_max_cu']"]
    big = FakeWorkspace(projects=["strata"])
    big.postgres.cu = (0.5, 4.0)
    lb = T.Lakebase(big, "strata", catalog="sch_lb", log=lambda m: None)
    lb.ensure_project()
    lb.resolve()
    lb.ensure_capacity()
    assert not [x for x in big.postgres.log if x.startswith("update_endpoint")]


# --- gauge_ground_stats: the ground around each gauge, made on the task's own session --------------------------------------------


def test_the_gauge_stats_step_follows_the_wells_slope_step_and_the_app_is_granted_the_table_when_it_exists():
    steps = list(T.DEFAULT_STEPS)
    assert steps.index("wells_slope") < steps.index("gauge_stats") < steps.index("functions")
    n = S.securables(C, "cat.sch_gbx")
    sql = FakeSql([*n["table"], "cat.sch.gauge_ground_stats"], n["function"])
    T.grants(sql, None, S, C, APP_ID, "cat.sch_gbx", log=lambda m: None)
    assert any("GRANT SELECT ON TABLE cat.sch.gauge_ground_stats TO" in str(x) for x in sql.log)


def test_the_gauge_stats_step_skips_with_a_line_where_there_are_no_gauge_readings(monkeypatch):
    said = []
    monkeypatch.setattr(T, "say", said.append)
    T.gauge_ground_stats(FakeSql([], []), None, S, C)
    assert said and "skipped" in said[0] and "gauges_latest" in said[0]
