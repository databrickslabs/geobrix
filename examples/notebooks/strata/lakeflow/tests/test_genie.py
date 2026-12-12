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

S = "cat.sch"


def test_the_preset_areas_are_the_ones_of_the_land_task():
    from land import sources

    assert SP.HERO_AOI_WKT == sources.HERO_AOI_WKT and SP.ESCARPMENT_AOI_WKT == sources.ESCARPMENT_AOI_WKT


def test_the_question_of_the_talk_is_asked_for_both_areas():
    assert set(SP.QUESTIONS) == {"hero", "escarpment"}
    for q in SP.QUESTIONS.values():
        assert "slopes over 10%" in q and "watersheds whose gauges are falling" in q
    assert SP.AGENT_QUESTION.startswith("Wells in this AOI")


def test_there_are_five_examples_and_the_agent_question_is_among_them_for_both_areas():
    ex = SP.examples(S)
    assert len(ex) == 5
    qs = [q for q, _ in ex]
    assert SP.QUESTIONS["hero"] in qs and SP.QUESTIONS["escarpment"] in qs
    hero = dict(ex)[SP.QUESTIONS["hero"]]
    assert SP.HERO_AOI_WKT in hero and "wells_on_slope" in hero and "gauges_falling > 0" in hero
    assert SP.ESCARPMENT_AOI_WKT in dict(ex)[SP.QUESTIONS["escarpment"]]


def test_every_name_in_an_example_is_a_table_or_function_of_the_space():
    tables, functions = SP.names("cat", "sch")
    known = set(tables) | set(functions)
    for _, sql in SP.examples(S):
        for name in SP.full_names_in(sql):
            assert name in known, name
    for fn in SP.FUNCTIONS:
        assert fn in GOLD.FUNCTIONS or fn == "aoi_raster_stats"


def test_every_function_call_in_an_example_has_the_right_number_of_arguments():
    arity = {f: len(GOLD.FUNCTIONS[f][1]) for f in GOLD.FUNCTIONS}
    arity["aoi_raster_stats"] = 1
    for _, sql in SP.examples(S):
        for fn, args in re.findall(rf"{S}\.(\w+)\(((?:[^()']|'[^']*')*)\)", sql):
            if fn in arity:
                n = len([a for a in re.split(r",(?![^()]*\))", args) if a.strip()])
                defaults = sum(" DEFAULT " in line for line in GOLD.sql_file(GOLD.FUNCTIONS[fn][0]).split("RETURNS")[0].splitlines()) if fn in GOLD.FUNCTIONS else 0
                assert arity[fn] - defaults <= n <= arity[fn], (fn, args)


def test_the_instructions_tell_the_space_what_this_aoi_is_and_to_use_the_functions():
    text = SP.instructions(S)
    assert SP.HERO_AOI_WKT in text and SP.ESCARPMENT_AOI_WKT in text and '"this AOI"' in text
    for f in ("wells_on_slope", "screen_aoi", "assets_near", "latest_readings"):
        assert f"{S}.{f}(" in text
    assert "never select the file column" in text
    assert "(" in text and "full name" in text


def test_the_space_stays_under_the_genie_instruction_limit():
    tables, functions = SP.names("cat", "sch")
    assert len(functions) + len(SP.examples(S)) + 1 <= 100


def test_the_serialized_space_holds_everything():
    from databricks.labs.gbx.genie.space import build_serialized_space

    tables, functions = SP.names("cat", "sch")
    out = build_serialized_space(tables, functions, SP.instructions(S), SP.examples(S))
    text = str(out)
    assert out["version"] == 2
    for t in tables + functions:
        assert t in text
    assert SP.QUESTIONS["hero"] in text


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


def test_ask_asks_both_questions_and_fails_on_an_answer_that_is_not_completed(monkeypatch):
    asked = []

    def ask(space_id, question, client=None):
        asked.append(question)
        return {"status": "COMPLETED", "seconds": 4.5, "sql": ["SELECT 1"], "text": ["None found"], "error": None}

    mod = types.ModuleType("databricks.labs.gbx.genie.agent")
    mod.ask = ask
    monkeypatch.setitem(sys.modules, "databricks.labs.gbx.genie.agent", mod)
    got = GT.ask_all("sid", SP, None, say=lambda m: None)
    assert asked == list(SP.QUESTIONS.values()) and [g[0] for g in got] == ["hero", "escarpment"] and got[0][2] == "SELECT 1"
    mod.ask = lambda *a, **k: {"status": "FAILED", "seconds": 1, "sql": [], "text": [], "error": "boom"}
    with pytest.raises(RuntimeError, match="did not answer the hero question: boom"):
        GT.ask_all("sid", SP, None, say=lambda m: None)


def test_the_task_steps():
    assert GT.STEPS == ("seed", "ask")
