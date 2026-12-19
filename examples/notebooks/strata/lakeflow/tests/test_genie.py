"""The Genie space of Strata: its tables, functions, instructions and example SQL, and the task that seeds and asks it."""

import re
import sys
import types
from pathlib import Path

import pytest

LAKEFLOW = Path(__file__).resolve().parent.parent
for d in ("genie", "serving"):
    sys.path.insert(0, str(LAKEFLOW / d))
import _gold as GOLD  # noqa: E402
import _space as SP  # noqa: E402
import genie_task as GT  # noqa: E402
import _serving as SERVING  # noqa: E402

S = "cat.sch"


def test_the_preset_areas_are_the_ones_of_the_land_task():
    from land import sources

    assert SP.HERO_AOI_WKT == sources.HERO_AOI_WKT and SP.ESCARPMENT_AOI_WKT == sources.ESCARPMENT_AOI_WKT


def test_the_agent_question_is_asked_for_each_lease_and_for_the_basin():
    assert set(SP.QUESTIONS) == {"hero", "escarpment", "basin"}
    # the lease question has an answer on both leases (nine new pads with no well within 100 m on each): it does not depend on which gauges fall
    assert SP.QUESTIONS["hero"] == "New pads on Lease A: basin floor since 2012 with no well within 100 m, and how far is each from the nearest pipeline?"
    assert SP.QUESTIONS["escarpment"] == "New pads on Lease B: Pecos breaks since 2012 with no well within 100 m, and how far is each from the nearest pipeline?"
    # the basin question is the app's starting question (Q3): static tables only, so a workspace with no telemetry replay still answers it
    assert SP.QUESTIONS["basin"] == "Where has new ground been cleared since 2012 with no well on it yet? Rank the patches by distance to the nearest pipeline."
    assert SP.STEEP_QUESTION == "Which watersheds have wells on slopes over 10% and gauges that are falling?"


def test_the_examples_answer_each_question_with_the_function_made_for_it():
    ex = dict(SP.examples(S))
    assert len(ex) == 7
    hero, esc, basin, steep = ex[SP.QUESTIONS["hero"]], ex[SP.QUESTIONS["escarpment"]], ex[SP.QUESTIONS["basin"]], ex[SP.STEEP_QUESTION]
    for sql, own, other in ((hero, SP.HERO_AOI_WKT, SP.ESCARPMENT_AOI_WKT), (esc, SP.ESCARPMENT_AOI_WKT, SP.HERO_AOI_WKT)):
        assert own in sql and other not in sql
        assert f"{S}.change_polygons" in sql and "is_pad AND NOT has_well_100m" in sql
        assert "st_contains(st_geomfromtext(" in sql and "st_centroid(geometry)" in sql  # the pad is on the lease by its centroid, as change_summary counts it
        assert "ORDER BY nearest_pipeline_m" in sql and "silver_pipelines" not in sql and "st_distance" not in sql  # the distance is a column of the table, measured once
    # the basin question names no lease: every patch with no well on it (not only the pads), ranked on the precomputed distance, no polygon
    assert f"{S}.change_polygons WHERE NOT has_well_100m ORDER BY nearest_pipeline_m" in basin and "is_pad" not in basin and "POLYGON" not in basin
    # the gauge question keeps its basin-wide function
    assert "steep_wells_by_watershed(10)" in steep and "wells_steep > 0" not in steep and "POLYGON" not in steep


def test_every_name_in_an_example_is_a_table_or_function_of_the_space():
    tables, functions = SP.names("cat", "sch")
    known = set(tables) | set(functions)
    for _, sql in SP.examples(S):
        for name in SP.full_names_in(sql):
            assert name in known, name
    for fn in SP.FUNCTIONS:
        assert fn in GOLD.FUNCTIONS or fn in ("aoi_raster_stats", "raster_values_at_points")


def test_every_function_call_in_an_example_has_the_right_number_of_arguments():
    arity = {f: len(GOLD.FUNCTIONS[f][1]) for f in GOLD.FUNCTIONS}
    arity["aoi_raster_stats"] = 1
    arity["raster_values_at_points"] = 3
    for _, sql in SP.examples(S):
        for fn, args in re.findall(rf"{S}\.(\w+)\(((?:[^()']|'[^']*')*)\)", sql):
            if fn in arity:
                n = len([a for a in re.split(r",(?![^()]*\))", args) if a.strip()])
                defaults = sum(" DEFAULT " in line for line in GOLD.sql_file(GOLD.FUNCTIONS[fn][0]).split("RETURNS")[0].splitlines()) if fn in GOLD.FUNCTIONS else 0
                assert arity[fn] - defaults <= n <= arity[fn], (fn, args)


def test_the_instructions_define_each_lease_by_every_name_the_app_uses_for_it():
    text = SP.instructions(S)
    a, b = text.index("- Lease A"), text.index("- Lease B")
    lease_a, lease_b = text[a:b], text[b : text.index("A question that names a lease")]
    for name in ("Lease A", "Lease A: basin floor", "the hero", "'hero'"):
        assert name in lease_a
    for name in ("Lease B", "Lease B: Pecos breaks", "the Pecos breaks", "'escarpment'"):
        assert name in lease_b
    assert SP.HERO_AOI_WKT in lease_a and SP.ESCARPMENT_AOI_WKT in lease_b and SP.ESCARPMENT_AOI_WKT not in lease_a


def test_the_instructions_say_that_a_named_lease_is_used_and_an_unnamed_question_is_basin_wide():
    text = SP.instructions(S)
    assert "must use that lease and no other" in text
    assert "names no lease and no area" in text and "whole basin" in text and "do not restrict it to a lease" in text
    assert '"This AOI" or "the AOI" with no lease named means Lease A, the app\'s default lease.' in text


def test_the_instructions_name_each_function_and_the_rules():
    text = SP.instructions(S)
    for f in SP.FUNCTIONS:
        if f != "aoi_raster_stats":
            assert f"{S}.{f}(" in text, f
    assert "never select the file column" in text and "full name" in text


def test_an_empty_answer_is_an_empty_table_never_a_message_row():
    # a sentinel row ('nothing matched') counts as one row in the app
    text = SP.instructions(S)
    assert "never add a row of your own (no UNION ALL of a message row" in text and "an empty answer is an empty table" in text
    for _, sql in SP.examples(S):
        assert "UNION" not in sql.upper() and "nothing matched" not in sql.lower()


def test_the_space_stays_under_the_genie_instruction_limit():
    tables, functions = SP.names("cat", "sch")
    assert SP.instruction_count(S) == len(functions) + len(SP.examples(S)) + 1 == 15  # the six gold functions, aoi_raster_stats, raster_values_at_points, seven examples, the text
    assert SP.instruction_count(S) <= SP.INSTRUCTION_LIMIT


def test_the_serialized_space_holds_everything():
    from databricks.labs.gbx.genie.space import build_serialized_space

    tables, functions = SP.names("cat", "sch")
    out = build_serialized_space(tables, functions, SP.instructions(S), SP.examples(S))
    text = str(out)
    assert out["version"] == 2
    for t in tables + functions:
        assert t in text
    assert SP.QUESTIONS["hero"] in text


def _parameter_types(ddl):
    """The declared types of the parameters of a `CREATE FUNCTION` statement (the text between its first `(` and the `RETURNS`)."""
    ddl = re.sub(r"^--[^\n]*\n", "", ddl, flags=re.M)
    head = ddl.split("\nRETURNS", 1)[0]
    body = head[head.index("(") + 1 : head.rindex(")")]
    body = re.sub(r"--[^\n]*", "", re.sub(r"COMMENT '(?:[^']|'')*'", "", body))
    return re.findall(r"^\s*\w+\s+([A-Za-z]+(?:<.*>)?)", body, re.M)


def test_the_space_attaches_the_strata_raster_wrapper_and_no_function_with_a_file_or_geometry_parameter():
    tables, functions = SP.names("cat", "sch")
    assert "cat.sch.raster_values_at_points" in functions
    # Genie's chat mode writes no SQL at all (only suggested questions) when an attached function has a FILE or GEOMETRY parameter, the GeoBrix
    # raster functions' kind of parameter, and fails with an internal error for an array of structs (all checked on dev, 2026-12): every function of the space is in the Strata schema and none is a GeoBrix one
    assert all(f.startswith("cat.sch.") for f in functions) and not any("gbx" in f for f in functions)
    import raster as R

    ddls = {f: GOLD.function_ddl(f, "cat", "sch", gbx_schema="cat.sch_gbx") for f in GOLD.FUNCTIONS if f != "tile"}
    ddls["aoi_raster_stats"] = R.aoi_function_ddl("cat", "sch", "cat.sch_gbx")
    ddls["raster_values_at_points"] = R.values_function_ddl("cat", "sch", "cat.sch_gbx")
    for name in SP.FUNCTIONS:
        types_ = _parameter_types(ddls[name])
        assert types_, name
        assert not any(t.upper().startswith(("FILE", "BINARY", "GEOGRAPHY", "STRUCT")) or "GEOMETRY" in t.upper() or "STRUCT" in t.upper() for t in types_), (name, types_)
    assert _parameter_types(ddls["raster_values_at_points"]) == ["STRING", "STRING", "BOOLEAN"]
    # the wrapper calls the GeoBrix functions the grants open; the instructions never name them
    for f in SP.GBX_FUNCTIONS:
        assert f"`cat`.`sch_gbx`.{f}(" in ddls["raster_values_at_points"], f
    assert SERVING.GENIE_GBX_FUNCTIONS == SP.GBX_FUNCTIONS
    assert "gbx_rst_fromfile" not in SP.instructions(S) and "gbx_rst_samplepoints" not in SP.instructions(S)


def test_the_instructions_hold_the_general_rules_for_raster_points_calls_and_distance_joins():
    text = SP.instructions(S)
    # a raster value at points: one call of the wrapper with one array, never a call per row, say how many fall outside
    assert f"call {S}.raster_values_at_points once with all the points in one JSON string" in text and "to_json(collect_list(struct(<key column> AS id" in text
    assert "Never write the points out as a literal, and never build them as separate arrays" in text
    assert "Never call it once for each row of the full set of points" in text and "A point with a NULL value, or with no row in the result, is outside the raster: count those points" in text
    # one aoi_raster_stats call per area, and stop when nothing answers
    assert "Call it once for each area the question asks about" in text and "never for each row of a table, each well, each cell or in a loop" in text
    assert "When no attached table or function answers a question, say what is missing and stop" in text
    # a distance join prefilters, and the centroid is the distance convention of a patch
    assert "first prefilter the pairs with st_intersects(b.geom, st_buffer(a.geom" in text and "Never put st_distance alone in a join predicate" in text
    # the margin covers the distance in longitude too (0.03 degree is 2.8 km at 32 N: roads just under 3 km were missed, 46 wells instead of 41)
    assert "at least 0.0125 degrees for each kilometre" in text and "a margin of 0.04 for 3 km" in text
    # the geometry of a second distance join comes from the table, not from an aggregate (a spatial join lost to any_value took 5 minutes, 19 s when rejoined)
    assert "never carry a geometry through a GROUP BY or an aggregate" in text and "join the ids back to the table for its geometry" in text
    assert "never use a geometry column of the outer query inside a subquery" in text and "LEFT JOIN that table on st_intersects" in text and "For roads use subtype = 'road'" in text
    assert "measured from the centroid of the patch, in metres" in text and "5070" in text
    assert "change_polygons.nearest_pipeline_m is that distance already" in text
    assert "a patch, any new ground" in text.replace("one row for each patch, any new ground", "a patch, any new ground") and "only a question that says pads uses is_pad" in text
    # a ranking shortlists on the coarse read, then reads native only around the shortlist; buffers and boxes are built in EPSG:5070 metres
    assert "only shortlists" in text and "at most 3 times the number asked for (30 for a top 10)" in text and "call it again with exact true" in text
    assert "Rank and report the values of that second call" in text and "Use exact true for 30 points or fewer, never for the full set" in text
    assert "Build every buffer, circle or box around a feature or a point in EPSG:5070 metres" in text and "then st_transform it back to 4326" in text
    # the answer prose quotes query results only
    assert "must come from a query result in this conversation" in text and "never estimate, recount or add up numbers in prose" in text and "(never E)" in text
    # the file column is only passed to the read, never selected
    assert "never select the file column" in text


def test_the_space_reads_the_precomputed_proximity_tables_and_the_instructions_prefer_them_to_a_distance_at_query_time():
    tables, _ = SP.names("cat", "sch")
    assert {"cat.sch.wells_proximity", "cat.sch.pipeline_corridor_1km", "cat.sch.wells_public_land"} <= set(tables)
    assert {"wells_proximity", "pipeline_corridor_1km", "wells_public_land"} <= set(SERVING.READ_TABLES), "granted to the app like the other gold tables"
    text = SP.instructions(S)
    assert "prefer them to computing st_distance, a buffer or a spatial join of the wells at query time" in text
    assert f"{S}.wells_proximity has one row for each well (well_id, status, state, nearest_pipeline_m, nearest_road_m)" in text
    assert "nearest_pipeline_m <= 500" in text and "nearest_road_m > 3000" in text
    assert f"{S}.pipeline_corridor_1km" in text and "st_intersects(<feature>.geom, c.geom)" in text and "never buffer or union the pipelines yourself for 1 km" in text
    # the precomputed tables come before the distance-join rules they spare
    assert f"{S}.wells_public_land has one row for each well on public land with the owner of that land" in text and "COUNT(DISTINCT well_id)" in text
    assert text.index("Precomputed distances, corridors and land") < text.index("Distance joins:")
    # the patches carry their own distance to a pipeline: ranking is ORDER BY on the column, no join to the pipelines, no measuring at query time
    assert f"{S}.change_polygons carries its distances too: nearest_pipeline_m" in text and "ORDER BY nearest_pipeline_m on that table, with no join to" in text
    assert "has_well_100m = false" in text and text.index("nearest_pipeline_m on that table") < text.index("Distance joins:")
    assert "has_well_100m (a well record within 100 m of the patch), nearest_well_m, nearest_pipeline_m" in text and '"no well on it yet" is has_well_100m = false' in text
    # no question-specific SQL: the examples stay the agent questions and the function examples
    assert not any("wells_proximity" in sql or "pipeline_corridor" in sql or "wells_public_land" in sql for _, sql in SP.examples(S))


def test_the_instructions_forbid_grouping_a_geometry_and_say_what_the_steep_function_returns_and_what_the_rasters_table_holds():
    text = SP.instructions(S)
    assert "Never GROUP BY, SELECT DISTINCT or PARTITION BY a geometry column" in text and "join the geometry back from the table afterwards" in text
    # the function lists only the watersheds that have a steep well (asked for in chat mode, the space kept the rows with none): no filter for the caller
    assert "at least one well on a slope of at least min_slope_pct percent" in text and "return its rows as they are" in text and "ALWAYS filter" not in text
    # the rasters table is every kind, not the naip rows
    assert "one row for each raster file of every kind: naip" in text and "never only the naip rows" in text
    for kind in ("dem", "slope", "nlcd"):
        assert kind in text.split("rasters (one row for each raster file of every kind")[1][:600]


def test_the_instructions_keep_the_rows_a_lookup_has_no_match_for():
    # the ten highest wells once dropped the highest (in no watershed) by inner-joining the watershed before the ranking
    text = SP.instructions(S)
    assert "rank or list first and add the attribute with a LEFT JOIN" in text and "never INNER JOIN the lookup, or filter on its columns, before the ranking" in text


def test_the_instructions_say_how_to_compare_areas_in_one_table():
    # a comparison of two leases once wrote Lease A's columns with MAX(CASE ...) and no test of the lease: both leases then showed the largest value of the two
    text = SP.instructions(S)
    assert "return one row for each area (GROUP BY the area name" in text and "unless every one of those expressions also tests the area" in text


def test_the_steep_function_and_the_rasters_table_say_in_their_comments_what_they_hold():
    import raster as R

    comment = GOLD.comment_of("steep_wells_by_watershed")
    assert "Every row has wells_steep of 1 or more, so the result needs no filter" in comment and "not listed" in comment
    assert "WHERE p.wells_steep > 0" in GOLD.sql_file("steep_wells_by_watershed.sql")
    kinds = dict(R.RASTERS_COLUMNS)["kind"]
    assert all(k in kinds for k in ("naip", "dem", "slope", "nlcd")) and "Count every row, all kinds" in kinds
    assert all(k in R.RASTERS_COMMENT for k in ("naip", "dem", "slope", "nlcd")) and "never only naip" in R.RASTERS_COMMENT


def test_the_title_names_the_schema():
    assert SP.title("sch") != SP.title("other") and "Strata" in SP.title("sch")


class FakeClient:
    def __init__(self, spaces):
        self.spaces = spaces
        outer = self

        class Api:
            def do(self, method, path, query=None):
                if path.endswith("/spaces"):
                    return {"spaces": [{"space_id": k, "title": v[0]} for k, v in outer.spaces.items()]}
                return {"parent_path": outer.spaces[path.rsplit("/", 1)[1]][1]}

        self.api_client = Api()
        self.current_user = types.SimpleNamespace(me=lambda: types.SimpleNamespace(user_name="me@example.com"))
        self.made = []
        self.workspace = types.SimpleNamespace(mkdirs=self.made.append)
        # a hero workspace: no table of the scale tier (the preset rows of aoi_raster_stats are there)
        self.tables = types.SimpleNamespace(exists=lambda name: types.SimpleNamespace(table_exists=name.rsplit(".", 1)[1] in SP.RASTER_TABLES))
        self.functions = types.SimpleNamespace(get=lambda name: object())
        # the probe of gbx_rst_fromfile: a warehouse on Databricks SQL 2026.48 answers it, one on 2026.49 or later refuses it (`refuse_fromfile`)
        self.refuse_fromfile = None
        self.statement_execution = types.SimpleNamespace(execute_statement=self._execute)

    def _execute(self, statement, warehouse_id, wait_timeout=None):
        assert "gbx_rst_fromfile(CAST(NULL AS FILE))" in statement
        if self.refuse_fromfile:
            return types.SimpleNamespace(status=types.SimpleNamespace(state="FAILED", error=self.refuse_fromfile), statement_id="s")
        return types.SimpleNamespace(status=types.SimpleNamespace(state="SUCCEEDED", error=None), statement_id="s")


def test_find_space_matches_title_and_folder():
    c = FakeClient({"a": ("T", "/Workspace/Users/me@example.com/geobrix/strata"), "b": ("T", "/Workspace/Users/x/other"), "c": ("U", "/Workspace/Users/me@example.com/geobrix/strata")})
    assert GT.find_space(c, "T", "/Workspace/Users/me@example.com/geobrix/strata") == "a"
    assert GT.find_space(c, "none", "/Workspace/Users/me@example.com/geobrix/strata") is None


def test_two_spaces_of_one_title_in_one_folder_are_an_error():
    c = FakeClient({"a": ("T", "/f"), "b": ("T", "/f")})
    with pytest.raises(RuntimeError, match="2 spaces"):
        GT.find_space(c, "T", "/f")


def test_seed_updates_a_space_that_is_there_and_creates_one_that_is_not(monkeypatch):
    calls = []
    mod = types.ModuleType("databricks.labs.gbx.genie.space")
    mod.build_serialized_space = lambda t, f, x, e: {"tables": t, "functions": f, "text": x, "examples": e}
    mod.apply_space = lambda title, wh, folder, ser, space_id=None, client=None: calls.append((title, wh, folder, space_id)) or (space_id or "new-id")
    monkeypatch.setitem(sys.modules, "databricks.labs.gbx.genie.space", mod)
    ns = types.SimpleNamespace(warehouse_id="wh", gbx_uc_schema="")
    c = {"catalog": "cat", "schema": "sch"}
    folder = "/Workspace/Users/me@example.com/geobrix/strata"
    out = []
    client = FakeClient({})
    assert GT.seed(client, ns, c, SP, say=out.append) == "new-id" and client.made == ["/Users/me@example.com/geobrix/strata"]
    assert calls[-1] == (SP.title("sch"), "wh", folder, None) and "created" in out[0]
    assert GT.seed(FakeClient({"sp1": (SP.title("sch"), folder)}), ns, c, SP, say=out.append) == "sp1"
    assert calls[-1][3] == "sp1" and "updated" in out[-2]


def test_ask_asks_every_question_and_fails_on_an_answer_that_is_not_completed(monkeypatch):
    asked = []

    def ask(space_id, question, client=None):
        asked.append(question)
        return {"status": "COMPLETED", "seconds": 4.5, "sql": ["SELECT 1"], "text": ["None found"], "error": None}

    mod = types.ModuleType("databricks.labs.gbx.genie.agent")
    mod.ask = ask
    monkeypatch.setitem(sys.modules, "databricks.labs.gbx.genie.agent", mod)
    got = GT.ask_all("sid", SP, None, say=lambda m: None)
    assert asked == list(SP.QUESTIONS.values()) and [g[0] for g in got] == ["hero", "escarpment", "basin"] and got[0][2] == "SELECT 1"
    mod.ask = lambda *a, **k: {"status": "FAILED", "seconds": 1, "sql": [], "text": [], "error": "boom"}
    with pytest.raises(RuntimeError, match="did not answer the hero question: boom"):
        GT.ask_all("sid", SP, None, say=lambda m: None)


def test_the_task_steps():
    assert GT.STEPS == ("seed", "ask")


def _seed_with(monkeypatch, tables_there, functions_there=("scale_screened",)):
    """Seeds a space on a workspace where only `tables_there` (names without the schema) and `functions_there` of the scale tier exist; returns what was built and what was said."""
    calls = []
    mod = types.ModuleType("databricks.labs.gbx.genie.space")
    mod.build_serialized_space = lambda t, f, x, e: calls.append((t, f, x, e)) or {}
    mod.apply_space = lambda title, wh, folder, ser, space_id=None, client=None: "sid"
    monkeypatch.setitem(sys.modules, "databricks.labs.gbx.genie.space", mod)
    ns, c = types.SimpleNamespace(warehouse_id="wh", gbx_uc_schema=""), {"catalog": "cat", "schema": "sch"}
    client = FakeClient({})
    client.tables = types.SimpleNamespace(exists=lambda name: types.SimpleNamespace(table_exists=name.rsplit(".", 1)[1] in (*tables_there, *SP.RASTER_TABLES)))
    client.functions = types.SimpleNamespace(get=lambda name: object() if not name.startswith("cat.sch.scale") or name.rsplit(".", 1)[1] in functions_there else (_ for _ in ()).throw(KeyError(name)))
    out = []
    GT.seed(client, ns, c, SP, say=out.append)
    tables, functions, text, examples = calls[-1]
    return tables, functions, text, examples, out


STATEWIDE = ["silver_scale_wells", "silver_scale_pipelines", "silver_scale_leases"]
SCREENING = ["scale_screening", "scale_screening_aoi"]


def _names_resolve(tables, functions, examples):
    for _, sql in examples:  # every name an example reads is a table or a function of the space
        for name in SP.full_names_in(sql):
            assert name in tables or name in functions, name


def test_scale_tier_adds_the_statewide_tables_and_the_screening_when_they_are_there(monkeypatch):
    tables, functions, text, examples, out = _seed_with(monkeypatch, set(STATEWIDE + SCREENING))
    assert {f"cat.sch.{t}" for t in SP.SCALE_TABLES} <= set(tables) and "cat.sch.scale_screened" in functions
    assert "scale_screened(aoi, n)" in text and SP.SCALE_QUESTION in dict(examples) and "scale tier" in out[-2]
    assert "footprint screening" in out[-2] and "silver_scale_* tables" in out[-2]
    _names_resolve(tables, functions, examples)
    assert SP.instruction_count(S, screening=True, statewide=True) == len(functions) + len(examples) + 1 <= SP.INSTRUCTION_LIMIT


def test_a_workspace_with_the_screening_and_none_of_the_statewide_tables_keeps_the_screening(monkeypatch):
    """The screening is what the scale question needs; the silver_scale_* tables are an extra, and so are the lines that name them."""
    tables, functions, text, examples, out = _seed_with(monkeypatch, set(SCREENING))
    hero_tables, hero_functions = SP.names("cat", "sch")
    assert tables == hero_tables + [f"cat.sch.{t}" for t in SCREENING] and functions == hero_functions + ["cat.sch.scale_screened"]
    assert SP.SCALE_QUESTION in dict(examples) and len(examples) == len(SP.examples(S)) + 1
    assert "scale_screened(aoi, n)" in text and "scale_screening_aoi" in text and "silver_scale" not in text
    assert "statewide" not in text.lower()
    assert "footprint screening" in out[-2] and "silver_scale_* tables" not in out[-2]
    _names_resolve(tables, functions, examples)
    assert SP.instruction_count(S, screening=True) == len(functions) + len(examples) + 1 <= SP.INSTRUCTION_LIMIT


def test_a_missing_part_of_the_screening_is_no_screening(monkeypatch):
    """The three objects are made together; with any one missing the question has nothing to read, so the space keeps what it had."""
    for missing in ("scale_screening", "scale_screening_aoi"):
        tables, functions, text, examples, out = _seed_with(monkeypatch, set(STATEWIDE + SCREENING) - {missing})
        assert "cat.sch.scale_screened" not in functions and SP.SCALE_QUESTION not in dict(examples) and "scale_screened" not in text, missing
        assert tables == SP.names("cat", "sch")[0] + [f"cat.sch.{t}" for t in STATEWIDE], missing
        assert "silver_scale_wells" in text and "scale_screening" not in text, missing
        _names_resolve(tables, functions, examples)
    tables, functions, text, examples, out = _seed_with(monkeypatch, set(STATEWIDE + SCREENING), functions_there=())
    assert "cat.sch.scale_screened" not in functions and SP.SCALE_QUESTION not in dict(examples)


def test_a_hero_workspace_keeps_the_hero_space(monkeypatch):
    tables, functions, text, examples, out = _seed_with(monkeypatch, set(), functions_there=())
    assert (tables, functions) == SP.names("cat", "sch") and text == SP.instructions(S) and examples == SP.examples(S)
    assert "scale_screen" not in text and "silver_scale" not in text and "hero tables only" in out[-2]


def test_a_check_that_cannot_run_keeps_the_hero_space(monkeypatch):
    calls = []
    mod = types.ModuleType("databricks.labs.gbx.genie.space")
    mod.build_serialized_space = lambda t, f, x, e: calls.append((t, f, x, e)) or {}
    mod.apply_space = lambda title, wh, folder, ser, space_id=None, client=None: "sid"
    monkeypatch.setitem(sys.modules, "databricks.labs.gbx.genie.space", mod)
    client = FakeClient({})
    client.tables = types.SimpleNamespace(exists=lambda name: (_ for _ in ()).throw(PermissionError("no grant")))
    out = []
    GT.seed(client, types.SimpleNamespace(warehouse_id="wh", gbx_uc_schema=""), {"catalog": "cat", "schema": "sch"}, SP, say=out.append)
    assert calls[-1][0] == SP.names("cat", "sch")[0] and any("check failed" in m for m in out)


def test_the_space_of_a_workspace_with_every_scale_table_is_what_it_was_before_the_tier_was_split(monkeypatch):
    """Dev has every table: its space is the hero space plus the one block of scale text, the five tables in this order, the function and the one example."""
    import hashlib

    tables, functions, text, examples, _ = _seed_with(monkeypatch, set(STATEWIDE + SCREENING))
    hero_tables, hero_functions = SP.names("cat", "sch")
    assert tables == hero_tables + [f"cat.sch.{t}" for t in STATEWIDE + SCREENING]
    assert functions == hero_functions + ["cat.sch.scale_screened"] and len(tables) == 20 and len(functions) == 8
    scale_text = text[len(SP.instructions(S)) :]
    assert text == SP.instructions(S) + scale_text and hashlib.sha256(scale_text.encode()).hexdigest() == "a40f2ccb140c3e049b699682e2c02baf512f896573c410557acb666c3202457b"
    assert examples[:-1] == SP.examples(S) and examples[-1][0] == SP.SCALE_QUESTION and "scale_screened('aoi_s', 10)" in examples[-1][1]


def test_a_workspace_with_the_gauge_table_reads_the_ground_around_a_gauge_from_it(monkeypatch):
    """Where `gauge_ground_stats` is, the space attaches it, says to join it to gauges_latest and not to call aoi_raster_stats for a gauge circle, and the
    example answers the gauge question with that join and the columns the app draws from (gauge_id, ts, latest_value, metric, value, unit)."""
    tables, functions, text, examples, out = _seed_with(monkeypatch, {"gauge_ground_stats"})
    assert "cat.sch.gauge_ground_stats" in tables and SP.GAUGE_QUESTION in dict(examples)
    assert "cat.sch.gauge_ground_stats has one row for each gauge and metric" in text and "do NOT call aoi_raster_stats" in text
    sql = dict(examples)[SP.GAUGE_QUESTION]
    assert "gauge_ground_stats" in sql and "gauges_latest" in sql and "aoi_raster_stats" not in sql and "gbx_" not in sql
    assert "st_buffer(st_transform(geom, 5070), 2000)" in sql  # the circle the map draws is a geometry of the gauge, not a raster read
    for col in ("gauge_id", "l.ts", "latest_value", "l.circle_wkt", "s.metric", "AS value", "s.unit"):
        assert col in sql, col
    assert "gauge_ground_stats" in out[-2]
    _names_resolve(tables, functions, examples)
    assert SP.instruction_count(S, gauges=True) == len(functions) + len(examples) + 1 <= SP.INSTRUCTION_LIMIT


def test_a_workspace_without_the_gauge_table_keeps_the_space_it_had(monkeypatch):
    tables, functions, text, examples, out = _seed_with(monkeypatch, set(), functions_there=())
    assert "gauge_ground_stats" not in " ".join(tables) + text + " ".join(q for q, _ in examples)
    assert SP.GAUGE_QUESTION not in dict(examples)


def test_the_gauge_question_is_the_default_question_of_the_app_dock():
    """The text of the example is the chip text of the app's first question (q1 in explainers.yaml), so Genie finds the example for the question that is asked."""
    explainers = (LAKEFLOW.parents[2] / "apps" / "strata" / "content" / "explainers.yaml").read_text()
    assert f"text: {SP.GAUGE_QUESTION}" in explainers


def _seed_without(monkeypatch, gone_functions, gone_tables=(), refuse=None):
    """Seeds a hero space on a workspace where `gone_functions` and `gone_tables` of the Strata schema are not there; returns what was built and what was said."""
    calls = []
    mod = types.ModuleType("databricks.labs.gbx.genie.space")
    mod.build_serialized_space = lambda t, f, x, e: calls.append((t, f, x, e)) or {}
    mod.apply_space = lambda title, wh, folder, ser, space_id=None, client=None: "sid"
    monkeypatch.setitem(sys.modules, "databricks.labs.gbx.genie.space", mod)
    client = FakeClient({})
    client.refuse_fromfile = refuse
    client.tables = types.SimpleNamespace(exists=lambda name: types.SimpleNamespace(table_exists=name.rsplit(".", 1)[1] in SP.RASTER_TABLES and name.rsplit(".", 1)[1] not in gone_tables))
    client.functions = types.SimpleNamespace(get=lambda name: (_ for _ in ()).throw(KeyError(name)) if name.rsplit(".", 1)[1] in gone_functions else object())
    out = []
    GT.seed(client, types.SimpleNamespace(warehouse_id="wh", gbx_uc_schema=""), {"catalog": "cat", "schema": "sch"}, SP, say=out.append)
    return (*calls[-1], out)


def test_the_space_is_built_without_the_raster_functions_that_were_skipped_and_says_so(monkeypatch):
    gone = SP.RASTER_FUNCTIONS
    tables, functions, text, examples, out = _seed_without(monkeypatch, gone, gone_tables=SP.RASTER_TABLES)  # no exception
    assert not any(f.rsplit(".", 1)[1] in gone for f in functions) and "cat.sch.steep_wells_by_watershed" in functions and "cat.sch.assets_near" in functions
    assert "cat.sch.aoi_raster_stats_preset" not in tables and "cat.sch.rasters" in tables
    for f in gone:
        assert f"- cat.sch.{f}(" not in text
    assert "Raster values at points" not in text and "raster_values_at_points" not in text.replace("aoi_raster_stats_preset", "")
    # the example that calls a skipped function is out; the others stay, and so does each question the task asks
    assert not any("screen_aoi(" in sql for _, sql in examples)
    assert [q for q, _ in examples][:3] == list(SP.QUESTIONS.values())
    skipped = [x for x in out if x.startswith("SKIPPED ")]
    assert len([x for x in skipped if "example" not in x.split(":")[0]]) == len(gone) + 1
    assert any(x.startswith("SKIPPED example 'Screen Lease B") for x in skipped)
    assert all("2026.48" in x or x.startswith("SKIPPED example") for x in skipped)


def test_a_warehouse_that_refuses_gbx_rst_fromfile_builds_the_space_without_the_raster_functions(monkeypatch):
    """The functions are in the schema, but a warehouse on Databricks SQL 2026.49 or later refuses the call: the space is built without them."""
    refusal = "[FILE_ACCESS_IN_CATALOG_OBJECT.READ] File access in the view or function `cat`.`sch_gbx`.`gbx_rst_fromfile` is limited to reading BLOBs."
    tables, functions, text, examples, out = _seed_without(monkeypatch, (), refuse=refusal)  # no exception
    assert not any(f.rsplit(".", 1)[1] in SP.RASTER_FUNCTIONS for f in functions) and "cat.sch.aoi_raster_stats_preset" not in tables
    skipped = [x for x in out if x.startswith("SKIPPED ") and "example" not in x.split(":")[0]]
    assert len(skipped) == len(SP.RASTER_FUNCTIONS) + len(SP.RASTER_TABLES) and all("gbx_rst_fromfile" in x and "2026.48" in x for x in skipped)
    # any other failure of the call stops the step
    with pytest.raises(RuntimeError, match="PARSE_SYNTAX_ERROR"):
        _seed_without(monkeypatch, (), refuse="[PARSE_SYNTAX_ERROR] x")


def test_a_space_with_every_raster_function_is_built_as_before(monkeypatch):
    tables, functions, text, examples, out = _seed_without(monkeypatch, ())
    assert "cat.sch.screen_aoi" in functions and "cat.sch.aoi_raster_stats_preset" in tables and "Raster values at points" in text
    assert not [x for x in out if x.startswith("SKIPPED")]


def test_the_raster_names_of_the_space_are_the_ones_the_serving_steps_skip():
    import raster as R

    assert set(SP.RASTER_FUNCTIONS) == set(R.FROMFILE_FUNCTIONS) <= set(SP.FUNCTIONS)
    assert set(SP.RASTER_TABLES) == set(SERVING.FROMFILE_TABLES) <= set(SP.TABLES)
