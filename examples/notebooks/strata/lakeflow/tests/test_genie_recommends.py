"""Genie recommends: the prompt, the vetting rules on recorded Genie answers, where an answer draws, and the pre-show rows and the file."""

import json
import re
import types
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import pytest
import yaml
from verify import genie_recommends as gr
from verify import probes, verify_task

LAKEFLOW = Path(__file__).resolve().parent.parent
FIXTURES = LAKEFLOW / "tests" / "fixtures" / "genie_recommends"
APP = LAKEFLOW.parent.parent.parent / "apps" / "strata"
NOW = lambda: datetime(2026, 12, 16, 12, 0, 0, tzinfo=timezone.utc)  # noqa: E731
CFG = {"catalog": "c", "schema": "s", "volume": "v", "genie_space_id": "space1"}


def fx(tag):
    """A recorded answer of the Genie space (the spike's, trimmed): the spike measured these asks on the dev workspace."""
    return json.loads((FIXTURES / f"{tag}.json").read_text())


def res(cols, rows, sql="SELECT * FROM t", total=None):
    return gr.Result(sql, [(n, t) for n, t in cols], rows, len(rows) if total is None else total, False)


# ------------------------------------------------------------------------------------------------------------------------ the prompt


def test_the_prompt_names_the_layers_and_the_area_and_asks_for_three_specific_questions():
    p = gr.recommend_prompt(["Public and trust land", "roads", "Wells"], "a well pad")
    assert p == (
        "This map shows Public and trust land, roads and Wells over a well pad. "
        "Suggest three specific questions, naming places or numbers, each answerable with one query."
    )
    assert gr.join_titles(["A", "B"]) == "A and B" and gr.join_titles(["A"]) == "A"


def test_no_prompt_says_near():
    for sid, step in gr.RECOMMEND_STEPS.items():
        assert not re.search(r"\bnear\b", gr.recommend_prompt(step["titles"], step["area"]), re.I), sid


def test_the_steps_match_the_app_layers_and_legend_titles():
    acts = yaml.safe_load((APP / "content" / "acts.yaml").read_text())
    layers = {}

    def walk(o):
        if isinstance(o, dict):
            if o.get("id") in gr.RECOMMEND_STEPS and "layers" in o:
                layers[o["id"]] = o["layers"]
            for v in o.values():
                walk(v)
        elif isinstance(o, list):
            for v in o:
                walk(v)

    walk(acts)
    src = (APP / "client" / "src" / "map" / "layers.ts").read_text()
    labels = dict(re.findall(r'^  (\w+): "([^"]+)",$', src.split("export const LAYER_LABELS", 1)[1].split("};", 1)[0], re.M))
    labels["roads"] = re.search(r'ROADS_LEGEND = "([^"]+)"', src).group(1)
    assert len(gr.RECOMMEND_STEPS) == 5
    for sid, step in gr.RECOMMEND_STEPS.items():
        # a step about a lease also draws the lease's contents (LEASE_CONTENTS of layers.ts: its wells, the pipelines, the new ground)
        drawn = set(layers[sid]) | ({"lease_wells", "pipelines", "change"} if sid == "ras-micro" else set())
        assert set(step["layers"]) <= drawn, sid
        assert [labels[k] for k in step["layers"]] == step["titles"], sid


def test_the_validated_questions_are_those_of_the_explainers():
    ex = yaml.safe_load((APP / "content" / "explainers.yaml").read_text())["agent-genie"]
    want = {q["id"]: q["text"] for q in ex["questions"]}
    want["followup"] = ex["followup"]["prompt"]
    assert gr.VALIDATED == want


def test_the_id_shapes_match_every_id_the_app_can_place():
    places = json.loads((APP / "client" / "src" / "map" / "places.json").read_text())
    assert all(gr._PAD.match(i) for i in places["pads"])
    assert all(gr._GAUGE.match(i) for i in places["gauges"])
    assert all(gr._HUC12.match(i) for i in places["huc12"])
    assert places["pads"] and places["gauges"] and places["huc12"]


# ------------------------------------------------------------------------------------------------------------------------ suggestions


def test_suggestions_come_from_the_attachment_as_questions_or_a_list():
    assert len(gr.suggestions_of(fx("tel-replay_A_1"))) == 3
    assert gr.suggestions_of({"message": {"attachments": [{"suggested_questions": ["a?", " b? "]}]}}) == ["a?", "b?"]
    assert gr.suggestions_of(fx("ras-change_B_2")) == []  # the spike's ask with an empty suggested_questions
    assert gr.suggestions_of({}) == []


# ------------------------------------------------------------------------------------------------------------------- before asking


@pytest.mark.parametrize(
    "q,vague",
    [
        ("How many wells are near the New Mexico and Texas line?", True),
        ("Which wells are near a pipeline?", True),
        ("Which wells are near 500 m of the pad?", False),
        ("Which wells sit near the old well pad on the east side, within 500 meters?", True),  # the distance is not within four words of near
        ("Which wells sit near the pad, within 500 meters?", False),
        ("Which wells are near, say, 2 km of a road?", False),
        ("Which wells are within 500 meters of the pad?", False),
        ("Which wells are nearest a pipeline?", False),
    ],
)
def test_near_without_a_distance_is_vague(q, vague):
    assert gr.vague_near(q) is vague


def test_a_long_or_vague_suggestion_is_not_asked():
    assert gr.prefilter("x" * 201) == "too long"
    assert gr.prefilter("Which wells are near the line?") == 'vague "near"'
    assert gr.prefilter("What is the median elevation of the wells of Lease B?") is None


# Pairs from the spike: what the validated questions already ask, and what they do not.
REPEATS = [
    ("How many new pads have been created on Lease A since 2012, and how many of these have no well within 100 meters?", "followup"),
    ("What is the distribution of distances from new pads on Lease A to the nearest pipeline?", "followup"),
    ("What is the distribution of distances from new ground patches on Lease A to the nearest pipeline?", "followup"),
    ("How much new ground disturbance has occurred in Lease A and Lease B since 2012, and how many new well pads have been created?", "followup"),
    ("Which watersheds in the Pecos River basin have stream gauges with falling water levels?", "q5"),
    ("Which HUC-12 watersheds in the Pecos River basin have stream gauges that are currently falling, and how many such gauges are there in each watershed?", "q8"),
    ("What is the latest water level reading and trend for each stream gauge in the Pecos River basin?", "q8"),
    ("What is the total disturbed acreage in Lease B since 2012?", "q2"),
    ("Which stream gauges are falling right now? Give their latest reading and the HUC-12 watershed each one is in.", "q8"),  # the text itself
    ("which   stream gauges are falling RIGHT NOW? give their latest reading and the huc-12 watershed each one is in", "q8"),  # normalised
]
NOT_REPEATS = [
    "Which public or trust land owners have the most wells within their land near the New Mexico and Texas border in the Permian Basin?",
    "How many active wells are there in Loving County within Lease A?",
    "What is the total length of pipelines within Ward County intersecting Lease B?",
    "How many stream gauges are there in each watershed of the Pecos River basin?",
    "What is the total length of roads crossing public and trust land near the well pad on the New Mexico and Texas line in the Permian Basin?",
    "How many wells are located within Lease A, and what are their statuses?",
    "What is the median elevation of the wells of Lease B?",
]


@pytest.mark.parametrize("q,qid", REPEATS)
def test_a_repeat_is_caught_by_text_or_by_meaning(q, qid):
    assert gr.repeat_of(q) == qid
    assert gr.prefilter(q) == f"repeat of {qid}"


@pytest.mark.parametrize("q", NOT_REPEATS)
def test_a_different_question_is_not_a_repeat(q):
    assert gr.repeat_of(q) is None


def test_the_words_of_a_question_join_synonyms_and_drop_places():
    assert gr.content_words("New pads on Lease A") == gr.content_words("new ground patches on lease a")
    assert gr.content_words("falling gauges") == gr.content_words("Declining gauge")
    assert "texas" not in gr.content_words("wells in Texas") and "mexico" not in gr.content_words("New Mexico wells")


# --------------------------------------------------------------------------------------------------------------- the answer of a follow-up

SPIKE_VERDICTS = {
    "reg-zoom_q1": "clarification",
    "reg-zoom_q2": None,  # 21 owners
    "ras-change_q1": None,  # a row; the repeat rule drops it before asking
    "ras-change_q2": None,
    "tel-replay_q1": None,
    "tel-replay_q2": "too many rows",  # 1,044 rows
    "agent-genie_q1": None,  # 82
    "agent-genie_q2": "zero scalar",  # 0.0 km
}


@pytest.mark.parametrize("tag,why", SPIKE_VERDICTS.items())
def test_the_rules_on_the_answers_of_the_spike(tag, why):
    assert gr.vet_answer(fx(tag))[0] == why


def test_the_kept_answers_carry_their_row_count():
    assert gr.vet_answer(fx("reg-zoom_q2"))[1].total == 21
    assert gr.vet_answer(fx("agent-genie_q1"))[1].total == 1
    assert gr.vet_answer(fx("tel-replay_q2"))[1].total == 1044  # the manifest's count, not the 25 rows the fixture keeps


def test_a_text_only_answer_and_a_failed_one_are_dropped():
    text_only = {"status": "COMPLETED", "message": {"attachments": [{"text": {"content": "Which area do you mean?"}}]}}
    assert gr.vet_answer(text_only)[0] == "clarification"
    assert gr.vet_answer({"status": "FAILED", "message": {}})[0] == "error"
    assert gr.vet_answer(None)[0] == "error"
    no_result = {"status": "COMPLETED", "message": {"attachments": [{"query": {"query": "SELECT 1 FROM t"}}]}}
    assert gr.vet_answer(no_result)[0] == "error"


def test_the_row_rules():
    n = [("n", "LONG")]
    assert gr.vet_result(res(n, [])) == "no rows"
    assert gr.vet_result(res(n, [["1"]] * 3, total=501)) == "too many rows"
    assert gr.vet_result(res(n, [["1"]] * 3, total=500)) is None
    cols = [("name", "STRING"), ("count", "LONG"), ("km", "DOUBLE")]
    mostly = [["a", "0", "0.0"], ["b", "0", None], ["c", "0", "0"], ["d", "3", "1.5"]]
    assert gr.vet_result(res(cols, mostly)) == "mostly empty"
    half = mostly[:2] + [["c", "1", "0"], ["d", "3", "1.5"]]
    assert gr.vet_result(res(cols, half)) is None  # exactly half is not "more than half"
    assert gr.vet_result(res(cols, [["a", "0", "0.0"]])) == "zero scalar"
    assert gr.vet_result(res(cols, [["a", "0", "0.1"]])) is None
    assert gr.vet_result(res([("n", "LONG")], [["82"]])) is None  # a scalar above 0 is fine
    assert gr.vet_result(res(cols, [["a", None, None]])) == "empty"
    names = [("name", "STRING")]
    assert gr.vet_result(res(names, [["a"], ["b"], ["c"]])) is None  # a list of names has no numbers to be zero


def test_a_literal_select_is_a_clarification_but_a_text_answer_from_a_table_is_not():
    lit = res([("c", "STRING")], [["Please specify what you mean by the line"]], sql="SELECT 'Please specify' AS c")
    assert gr.is_clarification(lit)
    assert not gr.is_clarification(res([("c", "STRING")], [["BLM"]], sql="SELECT owner AS c FROM wells LIMIT 1"))
    assert not gr.is_clarification(res([("c", "STRING")], [["12"]], sql="SELECT '12' AS c"))
    assert not gr.is_clarification(res([("c", "STRING"), ("d", "LONG")], [["x", "1"]], sql="SELECT 'x', 1"))


# -------------------------------------------------------------------------------------------------------------------------- draws on the map


def geom(wkt):
    return res([("g", "STRING")], [[wkt]])


@pytest.mark.parametrize(
    "r,role",
    [
        (geom("POLYGON((-103.8 31.9, -103.7 31.9, -103.7 32, -103.8 31.9))"), "geometry"),
        (geom("SRID=4326;POINT(-103.8 31.9)"), "geometry"),
        (geom('{"type": "Point", "coordinates": [-103.8, 31.9]}'), "geometry"),
        (geom("POINT(500000 3500000)"), None),  # not lon/lat
        (geom("POINT(abc def)"), None),
        (res([("lon", "DOUBLE"), ("lat", "DOUBLE")], [["-103.8", "31.9"]]), "lonlat"),
        (res([("Longitude", "DOUBLE"), ("Latitude", "DOUBLE")], [["-103.8", "31.9"]]), "lonlat"),
        (res([("lon", "DOUBLE"), ("lat", "DOUBLE")], [["-303.8", "31.9"]]), None),
        (res([("west", "D"), ("south", "D"), ("east", "D"), ("north", "D")], [["-104", "31", "-103", "32"]]), "box"),
        (res([("xmin", "D"), ("ymin", "D"), ("xmax", "D"), ("ymax", "D")], [["-103", "31", "-104", "32"]]), None),  # east < west
        (res([("cell_id", "STRING"), ("n", "LONG")], [["c-2591_798", "4"]]), "cell"),
        (res([("pad", "STRING")], [["chg_hero_0007"]]), "pad"),
        (res([("g", "STRING")], [["USGS-08396500"]]), "gauge"),
        (res([("huc12", "STRING"), ("n", "LONG")], [["130600111001", "1"]]), "huc12"),
        (res([("huc", "STRING")], [["120600111001"]]), None),  # a 12-digit id that is not a HUC-12 of the app
        (res([("area", "STRING")], [["hero"]]), "lease"),
        (res([("area", "STRING")], [["Lease B: Pecos breaks"]]), "lease"),
        (res([("area", "STRING")], [["Lease A"]]), "lease"),
        (res([("owner", "STRING"), ("wells", "LONG")], [["BLM", "57037"], ["USFS", "10"]]), None),
        (res([("n", "LONG")], [["82"]]), None),
        (res([("n", "LONG")], []), None),
    ],
)
def test_the_role_that_places_a_result(r, role):
    assert gr.role_of(r) == role


def test_the_first_statement_that_places_wins():
    count = {"query": {"query": "SELECT count(*) FROM t"}, "_result": {"statement_response": {"manifest": {"schema": {"columns": [{"name": "n", "type_name": "LONG"}]}}, "result": {"data_array": [["3"]]}}}}
    answer = {"status": "COMPLETED", "message": {"attachments": [count, fx("tel-replay_q1")["message"]["attachments"][0]]}}
    assert gr.draws_role(answer) == "huc12"
    assert gr.draws_role(fx("ras-change_q1")) == "lease"  # aoi_name = hero
    assert gr.draws_role(fx("reg-zoom_q2")) is None and gr.draws_role(fx("agent-genie_q1")) is None


def test_the_ones_that_draw_come_first_and_two_are_kept():
    v = [{"question": q, "draws": d} for q, d in (("a", False), ("b", True), ("c", False), ("d", True), ("e", False))]
    assert [x["question"] for x in gr.rank(v)] == ["b", "d"]


# ------------------------------------------------------------------------------------------------------------------------- the pre-show

PROMPTS = {}
for _fn in (gr.recommend_prompt, gr.recommend_alt_prompt, gr.recommend_more_prompt):
    PROMPTS.update({_fn(s["titles"], s["area"], gr.steer_of(s)): sid for sid, s in gr.RECOMMEND_STEPS.items()})


class FakeGenie:
    """The Genie space, replaying recorded answers. `suggest[step]` is a list of suggestion lists, one per recommendation ask; `answers` maps a
    question to the tag of the recorded answer."""

    def __init__(self, suggest, answers, fail=()):
        self.suggest = {k: list(v) for k, v in suggest.items()}
        self.answers, self.fail, self.asked, self.deleted, self.made = answers, set(fail), [], [], []

    def ask(self, content):
        self.asked.append(content)
        cid = f"conv{len(self.asked)}"
        self.made.append(cid)
        if content in PROMPTS:
            sid = PROMPTS[content]
            if sid in self.fail:
                raise TimeoutError("the space is asleep")
            qs = self.suggest[sid].pop(0) if self.suggest[sid] else []  # the later asks of a step give nothing unless the case says so
            body = {"status": "COMPLETED", "seconds": 8.5, "message": {"attachments": [{"suggested_questions": {"questions": qs}}]}}
        else:
            body = dict(fx(self.answers[content]))
        return {**body, "conversation_id": cid}

    def cleanup(self):
        self.deleted += self.made


class MemStore:
    def __init__(self, doc=None):
        self.doc, self.writes = doc, []

    def read(self, path):
        return self.doc

    def write(self, path, doc):
        self.writes.append((path, doc))
        self.doc = doc


OWNERS = "What is the total length of roads on public and trust land at the New Mexico and Texas line?"
CLARIFY = "Which wells are in the strip along the New Mexico and Texas line?"
HUC = "Which HUC-12 watersheds are the largest by area?"
GAUGES = "How many stream gauges are in the Pecos River basin?"
EIGHTY2 = "How many active wells sit inside the Lease A boundary?"
PIPES = "What is the total length of pipelines that cross Lease B?"
ANSWERS = {GAUGES: "agent-genie_q1", OWNERS: "reg-zoom_q2", CLARIFY: "reg-zoom_q1", HUC: "tel-replay_q1", EIGHTY2: "agent-genie_q1", PIPES: "agent-genie_q2",
           "How many wells does each watershed hold?": "tel-replay_q2"}  # fmt: skip


def run(suggest, steps=None, **kw):
    api = kw.pop("api", None) or FakeGenie(suggest, ANSWERS)
    store = kw.pop("store", None) or MemStore()
    sleeps = []
    rows = gr.run_recommends(None, kw.pop("cfg", CFG), steps=steps, api=api, store=store, sleep=sleeps.append, now=NOW, **kw)
    return rows, api, store, sleeps


def asked_questions(api):
    """What was asked of the space apart from the recommendation prompts."""
    return [a for a in api.asked if a not in PROMPTS]


def by_name(rows):
    return {r.name: r for r in rows}


def test_a_step_with_questions_that_pass_is_green_with_the_count_and_the_median_seconds():
    rows, api, store, _ = run({"reg-zoom": [[OWNERS, CLARIFY, "How many new pads are near the line?"]]}, steps=["reg-zoom"])
    r = by_name(rows)["genie_recommends reg-zoom"]
    assert (r.status, r.detail) == ("ok", "kept 1 of 3 (dropped: vague 1, answers 1); 0 draw, p50 22 s")
    assert probes.STATUS_WORD[r.status] == "green"
    entry = store.doc["steps"]["reg-zoom"]
    assert entry["suggested"] == 3 and entry["vetted"] == [{"question": OWNERS, "seconds": 22.4, "rows": 21, "draws": False, "role": None, "demoted": False, "carried": False}]
    assert entry["dropped"] == [{"question": "How many new pads are near the line?", "reason": 'vague "near"'}, {"question": CLARIFY, "reason": "clarification"}]
    assert asked_questions(api) == [OWNERS, CLARIFY]  # the vague one was not asked


def test_the_ones_that_draw_are_listed_first_and_the_line_counts_them():
    rows, _, store, _ = run({"tel-replay": [["How many wells does each watershed hold?", GAUGES, HUC]]}, steps=["tel-replay"])
    assert by_name(rows)["genie_recommends tel-replay"].detail == "kept 2 of 3 (dropped: answers 1); 1 draw, p50 18 s"
    assert [(v["question"], v["role"]) for v in store.doc["steps"]["tel-replay"]["vetted"]] == [(HUC, "huc12"), (GAUGES, None)]
    assert store.doc["steps"]["tel-replay"]["dropped"] == [{"question": "How many wells does each watershed hold?", "reason": "too many rows"}]


def test_a_step_where_none_passed_is_amber_with_the_reasons():
    rows, _, store, _ = run({"agent-genie": [[CLARIFY, PIPES, "How many new pads have been created on Lease A since 2012, with no well within 100 m?"]]}, steps=["agent-genie"])
    r = by_name(rows)["genie_recommends agent-genie"]
    assert (r.status, r.detail) == ("warn", "kept 0 of 3 (dropped: repeats 1, answers 2)")
    assert probes.STATUS_WORD[r.status] == "amber"
    assert store.doc["steps"]["agent-genie"]["vetted"] == []


def test_a_step_the_space_cannot_answer_is_amber_and_keeps_what_the_file_had():
    old = {"version": 1, "generated_at": "x", "space_id": "space1", "steps": {"reg-zoom": {"vetted": ["old"]}}}
    rows, _, store, _ = run({"reg-zoom": [], "ras-change": [[], [], []]}, steps=["reg-zoom", "ras-change"], api=FakeGenie({"reg-zoom": [], "ras-change": [[], [], []]}, ANSWERS, fail=["reg-zoom"]), store=MemStore(old))
    got = by_name(rows)
    assert got["genie_recommends reg-zoom"].detail == "the space could not be asked: TimeoutError: the space is asleep"
    assert got["genie_recommends ras-change"].detail == "Genie returned no suggestions"
    assert all(r.status == "warn" for r in rows)
    assert store.writes == [] and store.doc == old and got["genie_recommends"].status == "warn"


def test_a_step_asks_for_suggestions_up_to_three_times_in_other_words_and_no_more():
    st = gr.RECOMMEND_STEPS["reg-zoom"]
    steer = gr.steer_of(st)
    rows, api, store, _ = run({"reg-zoom": [[OWNERS], [CLARIFY, OWNERS], ["never asked"]]}, steps=["reg-zoom"])
    recs = [a for a in api.asked if a in PROMPTS]
    assert recs == [f(st["titles"], st["area"], steer) for f in (gr.recommend_prompt, gr.recommend_alt_prompt, gr.recommend_more_prompt)]
    assert store.doc["steps"]["reg-zoom"]["suggested"] == 3  # the repeated one is counted once
    rows, api, _, _ = run({"reg-zoom": [[], [], [], ["never asked"]]}, steps=["reg-zoom"])
    assert len([a for a in api.asked if a in PROMPTS]) == 3 and by_name(rows)["genie_recommends reg-zoom"].detail == "Genie returned no suggestions"
    rows, api, _, _ = run({"reg-zoom": [[OWNERS], [CLARIFY]]}, steps=["reg-zoom"])
    assert len([a for a in api.asked if a in PROMPTS]) == 3 and by_name(rows)["genie_recommends reg-zoom"].status == "ok"


def test_the_file_has_the_schema_the_app_reads_and_the_summary_names_it():
    rows, api, store, _ = run({"reg-zoom": [[OWNERS, CLARIFY]]}, steps=["reg-zoom"])
    (path, doc), = store.writes
    assert path == "/Volumes/c/s/v/genie/recommends.json"
    assert set(doc) == {"version", "generated_at", "space_id", "steps"} and doc["version"] == 1
    assert (doc["generated_at"], doc["space_id"]) == ("2026-12-16T12:00:00Z", "space1")
    e = doc["steps"]["reg-zoom"]
    assert set(e) == {"prompt", "layers", "titles", "area", "answers", "asked_at", "suggested", "unasked", "vetted", "dropped", "carried", "carry_asked", "history"}
    assert e["layers"] == ["surface", "roads", "wells"] and e["asked_at"] == "2026-12-16T12:00:00Z" and e["prompt"] == api.asked[0]
    total = round(3 * 8.5 + 22.4 + 16.6)
    assert by_name(rows)["genie_recommends"] == probes.Check("genie_recommends", "ok", f"5 asks, {total} s, written to {path}", "")
    json.dumps(doc)


def test_running_some_steps_keeps_the_others_of_the_same_space_only():
    old = {"version": 1, "generated_at": "x", "space_id": "space1", "steps": {"reg-zoom": {"vetted": ["old"]}, "tel-replay": {"vetted": ["older"]}}}
    _, _, store, _ = run({"tel-replay": [[HUC, GAUGES]]}, steps=["tel-replay"], store=MemStore(old))
    assert store.doc["steps"]["reg-zoom"] == {"vetted": ["old"]} and store.doc["steps"]["tel-replay"]["vetted"][0]["question"] == HUC
    other = dict(old, space_id="another")
    _, _, store, _ = run({"tel-replay": [[HUC, GAUGES]]}, steps=["tel-replay"], store=MemStore(other))
    assert list(store.doc["steps"]) == ["tel-replay"]


def test_a_write_that_fails_is_amber():
    class Broken(MemStore):
        def write(self, path, doc):
            raise OSError("read-only")

    rows, _, _, _ = run({"reg-zoom": [[OWNERS, CLARIFY]]}, steps=["reg-zoom"], store=Broken())
    r = by_name(rows)["genie_recommends"]
    assert r.status == "warn" and "could not write /Volumes/c/s/v/genie/recommends.json: OSError: read-only" in r.detail


def test_the_asks_are_paced_and_the_conversations_it_made_are_deleted():
    rows, api, _, sleeps = run({"reg-zoom": [[OWNERS, CLARIFY]], "tel-replay": [[HUC, GAUGES]]}, steps=["reg-zoom", "tel-replay"])
    assert len(api.asked) == 10 and sleeps == [gr.PAUSE_S] * 9  # a pause before every ask but the first
    assert api.deleted == api.made and len(api.made) == 10
    _, api, _, sleeps = run({"reg-zoom": [[OWNERS, CLARIFY]]}, steps=["reg-zoom"], cfg={**CFG, "genie_keep_conversations": True}, pause_s=0.5)
    assert api.deleted == [] and sleeps == [0.5] * 4


def test_the_default_runs_the_four_steps_or_the_ones_the_config_names():
    suggest = {sid: [[OWNERS, CLARIFY]] for sid in gr.RECOMMEND_STEPS}
    rows, _, _, _ = run(suggest)
    assert [r.name for r in rows] == [f"genie_recommends {s}" for s in gr.RECOMMEND_STEPS] + ["genie_recommends"]
    rows, _, _, _ = run(suggest, cfg={**CFG, "recommend_steps": "tel-replay"})
    assert [r.name for r in rows] == ["genie_recommends tel-replay", "genie_recommends"]


def test_no_row_is_ever_red_even_when_everything_raises():
    class Dead:
        class api_client:  # noqa: N801
            @staticmethod
            def do(*a, **k):
                raise RuntimeError("401 unauthorized\nbody")

    rows = gr.run_recommends(Dead, {**CFG, "genie_space_id": ""}, sleep=lambda s: None)
    assert len(rows) == 6 and all(r.status == "warn" for r in rows)
    assert rows[0].detail == "the space could not be asked: RuntimeError: 401 unauthorized"


# ----------------------------------------------------------------------------------------------------------------------- the REST transport


class FakeRest:
    """`w.api_client.do` over a scripted space: it answers the Genie routes and records every call."""

    def __init__(self, polls=2):
        self.calls, self.polls, self.n = [], polls, 0
        self.api_client = types.SimpleNamespace(do=self.do)

    def do(self, method, path, body=None, query=None):
        self.calls.append((method, path, body))
        if path.endswith("/start-conversation"):
            self.n += 1
            return {"conversation_id": f"c{self.n}", "message_id": f"m{self.n}"}
        if method == "GET" and "/messages/" in path and "/attachments/" not in path:
            polled = sum(1 for m, p, _ in self.calls if m == "GET" and p == path)
            done = polled >= self.polls
            return {"status": "COMPLETED" if done else "ASKING_AI", "attachments": [{"attachment_id": "a1", "query": {"query": "SELECT 1 FROM t"}}] if done else []}
        if "/query-result" in path:
            return {"statement_response": {"manifest": {"schema": {"columns": [{"name": "n", "type_name": "LONG"}]}, "total_row_count": 1}, "result": {"data_array": [["82"]]}}}
        if method == "DELETE":
            if path.endswith("/c2"):
                raise RuntimeError("gone")
            return {}
        raise AssertionError((method, path))


def test_the_rest_transport_starts_polls_reads_the_result_and_deletes_only_its_own_conversations():
    w, sleeps, clock = FakeRest(), [], iter(range(0, 1000, 2))
    g = gr.RestGenie(w, "sp", sleep=sleeps.append, clock=lambda: next(clock))
    a = g.ask("How many?")
    assert a["status"] == "COMPLETED" and a["conversation_id"] == "c1" and sleeps == [gr.POLL_S]
    assert w.calls[0] == ("POST", "/api/2.0/genie/spaces/sp/start-conversation", {"content": "How many?"})
    assert gr.vet_answer(a)[1].total == 1 and a["message"]["attachments"][0]["_result"]["statement_response"]
    assert any(p == "/api/2.0/genie/spaces/sp/conversations/c1/messages/m1/attachments/a1/query-result" for _, p, _ in w.calls)
    g.ask("And?")
    assert g.cleanup() == 1  # c2 raised and is swallowed
    deleted = [p for m, p, _ in w.calls if m == "DELETE"]
    assert deleted == ["/api/2.0/genie/spaces/sp/conversations/c1", "/api/2.0/genie/spaces/sp/conversations/c2"]


def test_the_rest_transport_gives_up_after_the_timeout():
    w = FakeRest(polls=10**9)
    t = iter(range(0, 10**6, 100))
    a = gr.RestGenie(w, "sp", sleep=lambda s: None, clock=lambda: next(t), timeout_s=240).ask("x")
    assert a["status"] == "TIMEOUT" and "240" in a["error"]


def test_the_space_is_found_by_its_title_when_no_id_is_set():
    pages = [{"spaces": [{"space_id": "x", "title": "other"}], "next_page_token": "t"}, {"spaces": [{"space_id": "y", "title": "Strata screening - s"}]}]
    w = types.SimpleNamespace(api_client=types.SimpleNamespace(do=lambda m, p, query=None: pages.pop(0)))
    assert gr.find_space_id(w, {"schema": "s"}) == "y"
    assert gr.find_space_id(w, {"schema": "s", "genie_space_id": "given"}) == "given"
    with pytest.raises(RuntimeError, match="no space"):
        gr.find_space_id(types.SimpleNamespace(api_client=types.SimpleNamespace(do=lambda *a, **k: {})), {"schema": "s"})


def test_the_file_store_writes_atomically_and_reads_nothing_from_a_missing_or_broken_file(tmp_path):
    s, p = gr.FileStore(), str(tmp_path / "genie" / "recommends.json")
    assert s.read(p) is None
    s.write(p, {"version": 1})
    assert s.read(p) == {"version": 1} and [f.name for f in (tmp_path / "genie").iterdir()] == ["recommends.json"]
    Path(p).write_text("{broken")
    assert s.read(p) is None


# ---------------------------------------------------------------------------------------------------------------------------- the task


def test_the_task_steps_default_to_both_in_order_and_an_unknown_one_stops_with_a_fix():
    assert verify_task.parse_steps("") == ["checks", "genie_recommends"]
    assert verify_task.parse_steps("genie_recommends,checks") == ["checks", "genie_recommends"]
    assert verify_task.parse_steps(" genie_recommends ") == ["genie_recommends"]
    with pytest.raises(SystemExit, match=r"unknown steps \['genie'\]. Fix: use checks, genie_recommends"):
        verify_task.parse_steps("genie")
    with pytest.raises(SystemExit, match="Fix: use agent-genie"):
        verify_task.parse_steps("nope", tuple(gr.RECOMMEND_STEPS), "recommend steps")


def test_only_the_steps_asked_for_run(monkeypatch):
    calls = []
    monkeypatch.setattr(probes, "run_preshow", lambda w, s, c: calls.append("checks") or [probes.Check("rt", "ok", "x")])
    monkeypatch.setattr(gr, "run_recommends", lambda w, c: calls.append("genie_recommends") or [probes.Check("genie_recommends", "warn", "y")])
    assert [c.name for c in verify_task.run_preshow_steps(None, None, {}, ["genie_recommends"])] == ["genie_recommends"] and calls == ["genie_recommends"]
    calls.clear()
    assert [c.name for c in verify_task.run_preshow_steps(None, None, {}, ["checks", "genie_recommends"])] == ["rt", "genie_recommends"] and calls == ["checks", "genie_recommends"]
    rows = probes.preshow_rows([probes.Check("genie_recommends", "warn", "none passed: 1 clarification")])
    assert rows.startswith("AMBER") and "Fix:" not in rows


def test_the_probe_runs_the_step(monkeypatch):
    monkeypatch.setattr(gr, "run_recommends", lambda w, c: [probes.Check("genie_recommends", "ok", "z")])
    assert probes.check_genie_recommends(None, None, {})[0].detail == "z"
    assert probes.check_genie_recommends not in probes.PRESHOW_CHECKS


# ------------------------------------------------------------------------------------------------- the figures a step's card already shows


def test_the_figures_table_is_the_apps_answers_file():
    import yaml

    app = Path(__file__).resolve().parents[4] / "apps" / "strata" / "content"
    table = yaml.safe_load((app / "answers.yaml").read_text())
    assert gr.FIGURES == table


def test_the_steps_answers_are_the_apps_and_name_known_figures():
    import yaml

    acts = yaml.safe_load((Path(__file__).resolve().parents[4] / "apps" / "strata" / "content" / "acts.yaml").read_text())["acts"]
    by_id = {s["id"]: s for a in acts for s in a["steps"]}
    for sid, step in gr.RECOMMEND_STEPS.items():
        assert step["answers"] == by_id[sid].get("answers", []), sid
        assert set(step["answers"]) <= set(gr.FIGURES), sid


# The suggestions Genie made for the steps in the spike and on dev: a question for a figure the card shows is dropped, one that goes beyond it is kept and ranked last.
NEW_GROUND = ["new_disturbance_acres", "new_pads", "pads_without_well"]
DROPPED_FOR_CHANGE = [
    "What is the total acreage of new ground disturbed on Lease A since 2012?",
    "How many new pads have been created on Lease A since 2012?",
    "How many new pads on Lease A have no well within 100 m?",
    "What is the total acres of new disturbance on Lease A since the older NAIP flight?",
]
KEPT_FOR_CHANGE = [
    "Which owners hold the most wells on Lease A?",
    "How many active wells are there in Loving County within Lease A?",
    "Which new pads on Lease A are farthest from a pipeline?",
]


@pytest.mark.parametrize("question", DROPPED_FOR_CHANGE)
def test_a_question_for_a_figure_the_change_card_shows_is_dropped(question):
    assert gr.shown_verdict(question, NEW_GROUND) == "drop"
    assert gr.prefilter(question, NEW_GROUND) is not None  # by this rule, or by the repeat of a validated question that comes first


@pytest.mark.parametrize("question", KEPT_FOR_CHANGE)
def test_a_question_that_asks_for_something_else_is_kept_and_none_is_kept_where_nothing_is_shown(question):
    assert gr.shown_verdict(question, NEW_GROUND) in ("keep", "demote")
    assert gr.shown_verdict(DROPPED_FOR_CHANGE[0], []) == "keep"
    assert gr.shown_verdict(DROPPED_FOR_CHANGE[0], None) == "keep"


def test_a_question_that_goes_beyond_the_shown_figure_is_demoted_and_ranked_last():
    beyond = "How many new pads on Lease A are larger than 3 acres, ranked by size?"
    assert gr.shown_verdict(beyond, NEW_GROUND) == "demote"
    ranked = gr.rank(
        [
            {"question": beyond, "draws": True, "demoted": True},
            {"question": "plain", "draws": False, "demoted": False},
            {"question": "plain draws", "draws": True, "demoted": False},
        ]
    )
    assert [v["question"] for v in ranked] == ["plain draws", "plain"]  # the best two: the one that goes beyond the shown figure is last
    assert [v["question"] for v in gr.rank([{"question": beyond, "draws": True, "demoted": True}, {"question": "plain draws", "draws": True, "demoted": False}])] == ["plain draws", beyond]


def test_the_slope_card_shows_slope_acres_and_mean_slope_but_not_a_wells_on_steep_ground_count():
    shown = ["slope_gt_10pct_acres", "disturbed_acres", "mean_slope"]
    assert gr.shown_verdict("How many acres have a slope over 10% on Lease B?", shown) == "drop"
    assert gr.shown_verdict("What is the mean slope of Lease A?", shown) == "drop"
    assert gr.shown_verdict("How many active wells sit on a slope over 10%?", shown) == "keep"


# ----------------------------------------------------------------------------------------------------------- the app's names, not the data's ids

SAMPLES = [
    ("How many wells are within Lease A (hero)?", "How many wells are within Lease A?"),
    ("Compare new pads on Lease B (escarpment) with Lease A (hero).", "Compare new pads on Lease B with Lease A."),
    ("Which cells are within the AOI-S area?", "Which cells are within the Loving and Ward screening area?"),
]


@pytest.mark.parametrize(("dirty", "clean"), SAMPLES)
def test_the_ids_of_the_data_are_rewritten_to_the_apps_names(dirty, clean):
    assert gr.clean_question(dirty) == clean
    assert gr.clean_question(clean) == clean  # and a clean question is left as it is


@pytest.mark.parametrize(
    ("dirty", "clean"),
    [
        ("How many pads are on the hero lease?", "How many pads are on Lease A?"),
        ("Which wells sit on the escarpment lease?", "Which wells sit on Lease B?"),
        ("What is the slope of the hero AOI?", "What is the slope of Lease A?"),
        ("How many acres are in the 'escarpment' lease area?", "How many acres are in Lease B?"),
        ("aoi_s cells with the most asset classes?", "The Loving and Ward screening area cells with the most asset classes?"),
        ("AOI-S: which cells hit the most classes?", "The Loving and Ward screening area: which cells hit the most classes?"),
    ],
)
def test_a_bare_name_is_rewritten_in_a_lease_context_only(dirty, clean):
    assert gr.clean_question(dirty) == clean


@pytest.mark.parametrize(
    "q",
    [
        "Which operator is the hero of the basin, by wells drilled?",
        "How many wells sit on the Capitan escarpment?",
        "What is the hero image of the lease A page?",
        "Which pads sit above the escarpment, in Loving County?",
    ],
)
def test_a_word_outside_a_lease_context_is_not_rewritten(q):
    assert gr.clean_question(q) == q


def test_the_alias_table_is_the_apps_and_names_what_the_app_shows():
    table = json.loads((APP / "content" / "aliases.json").read_text())
    assert gr.ALIASES == table
    # the leases are the prefixes of the app's own labels on its switch (aoi.ts)
    labels = re.findall(r'label: "([^"]+)"', (APP / "client" / "src" / "aoi.ts").read_text())
    for name in table["leases"].values():
        assert any(label.startswith(name + ":") for label in labels), name
    for rule in table["rules"]:
        assert "(?:" in rule["find"] or "(" not in rule["find"].replace("\\(", "").replace("\\)", ""), rule  # no capture groups: the client reads the same table
        assert rule["to"] in [*table["leases"].values(), table["area"]]


def test_the_prompt_names_the_leases_and_the_area_where_the_map_is_about_them():
    lease = gr.recommend_prompt(["Imagery", "New ground"], "Lease A, the basin floor")
    assert lease.endswith("Use these names where they apply: Lease A, Lease B and the Loving and Ward screening area.")
    assert gr.recommend_alt_prompt(["The two leases"], "the Permian Basin").endswith("the Loving and Ward screening area.")
    plain = gr.recommend_prompt(["Wells"], "a well pad")
    assert "Use these names" not in plain


def test_a_suggestion_is_rewritten_before_it_is_asked_and_the_stored_question_is_the_clean_one():
    dirty, clean = "What is the total length of pipelines that cross Lease B (escarpment)?", PIPES
    api = FakeGenie({"agent-genie": [[dirty, EIGHTY2]]}, ANSWERS)
    store = MemStore()
    rows = gr.run_recommends(None, CFG, steps=["agent-genie"], api=api, store=store, sleep=lambda s: None, now=NOW)
    assert asked_questions(api) == [clean, EIGHTY2]  # the clean words were asked, never the dirty ones
    entry = store.doc["steps"]["agent-genie"]
    assert clean in [x["question"] for x in entry["vetted"] + entry["dropped"]]  # whether it passed or not, it is kept in the clean words
    assert dirty not in json.dumps(store.doc)
    assert not any(r.status == "fail" for r in rows)


def test_no_stored_vetted_question_of_the_app_carries_an_id():
    bad = re.compile(r"hero|escarpment|aoi[-_ ]?s\b", re.I)
    doc = json.loads((APP / "fixtures" / "genie" / "recommends.json").read_text())
    qs = [v["question"] for e in doc["steps"].values() for v in e["vetted"]]
    assert qs and not [q for q in qs if bad.search(q)]


# ------------------------------------------------------------------------------------------------------- a question must fit the map it is offered on

CELLS = "Which lease-sized cells in the Loving and Ward screening area have the highest number of active wells and pipeline kilometers?"
# The questions the dev vetting kept before the rules below: (step, question as Genie suggested it, what the screen says, why). `None` is kept.
STORED = [
    ("ras-change", CELLS, None, "names cells, which this map does not show"),
    ("ras-micro", CELLS, None, "names cells, which this map does not show"),
    ("reg-zoom", "How many wells are located on public and trust land within the Lease A area on the Texas-New Mexico line?", None, "names Lease A, which this map does not show"),
    ("reg-zoom", "How many new well pads without wells within 100 meters have been created on public and trust land in the Lease B: Pecos breaks area since 2012?", None, "names Lease B, which this map does not show"),
    ("tel-replay", "What are the newest readings and trends of stream gauges in the Pecos River basin watersheds?", None, "repeat of q8"),
    ("agent-genie", "What is the total disturbed acreage in Lease A since the last NAIP flight?", None, "repeat of q2"),
    ("agent-genie", "What is the total pipeline length in kilometers within the Loving and Ward screening area?", "What is the total pipeline length in kilometers within the Loving and Ward screening area?", None),
]  # fmt: skip


@pytest.mark.parametrize(("sid", "question", "kept", "why"), STORED)
def test_the_questions_the_dev_vetting_kept_are_screened_by_what_the_map_shows(sid, question, kept, why):
    asked, reason = gr.screen(gr.clean_question(question), gr.RECOMMEND_STEPS[sid])
    assert reason == why
    if kept:
        assert asked == kept


def test_each_step_shows_what_its_layers_and_its_lease_say():
    assert {"change", "wells", "pipelines", "imagery", "lease_a"} <= gr.shown_tags(gr.RECOMMEND_STEPS["ras-change"])
    assert "lease_b" not in gr.shown_tags(gr.RECOMMEND_STEPS["ras-change"]) and "screening" not in gr.shown_tags(gr.RECOMMEND_STEPS["ras-change"])
    assert gr.shown_tags(gr.RECOMMEND_STEPS["reg-zoom"]) == {"surface", "roads", "wells"}
    assert gr.shown_tags(gr.RECOMMEND_STEPS["tel-replay"]) == {"watersheds", "gauges"}
    assert gr.shown_tags(gr.RECOMMEND_STEPS["agent-genie"]) == set(gr.SUBJECTS["words"])  # the Genie step is the full menu


@pytest.mark.parametrize(
    ("sid", "question"),
    [
        ("ras-change", "How many new pads on Lease A have no well within 100 m of them?"),
        ("ras-micro", "How many wells are inside Lease A?"),
        ("reg-zoom", "How many wells sit on BLM land?"),
        ("tel-replay", "How many stream gauges are in the Pecos River basin?"),
        ("agent-genie", "Which lease-sized cells in Loving and Ward have the most asset classes?"),
    ],
)
def test_a_question_that_names_what_the_map_shows_fits(sid, question):
    assert gr.off_map(question, gr.RECOMMEND_STEPS[sid]) is None


def test_the_cells_are_asked_only_where_the_screening_is_drawn():
    assert gr.off_map(CELLS, {"layers": ["screening", "pipelines", "wells"]}) is None
    assert gr.off_map(CELLS, gr.RECOMMEND_STEPS["ras-change"]) == "names cells, which this map does not show"
    assert gr.off_map("What is the sky like today?", gr.RECOMMEND_STEPS["reg-zoom"]) == "names nothing this map shows"


def test_a_question_that_asks_for_a_figure_of_a_validated_one_or_names_its_whole_family_is_a_repeat():
    assert gr.meaning_repeat(CELLS) == "q12"  # its figure (the best cells)
    assert gr.meaning_repeat("Which stream gauges fall in a watershed?") == "q8"  # its subjects: the gauges and the watersheds, no more
    assert gr.meaning_repeat("How many acres are disturbed on Lease A?") == "q2"
    assert gr.meaning_repeat("How many wells sit on BLM land?") == "q6"  # the wells and the public land: all of its family
    assert gr.meaning_repeat("What is the median elevation of the wells of Lease B?") is None
    assert gr.meaning_repeat("What is the total pipeline length in the Loving and Ward screening area?") is None


def test_the_validated_tags_and_the_subjects_are_the_apps():
    ex = yaml.safe_load((APP / "content" / "explainers.yaml").read_text())["agent-genie"]["questions"]
    assert gr.VALIDATED_TAGS == {q["id"]: {"label": q["label"], "layers": q.get("layers", []), "requires": q.get("requires", []), "figures": q.get("figures", [])} for q in ex}
    assert gr.SUBJECTS == json.loads((APP / "content" / "subjects.json").read_text())
    layers_ts = (APP / "client" / "src" / "map" / "layers.ts").read_text()
    assert set(gr.LEASE_CONTENTS) == set(re.search(r"LEASE_CONTENTS: readonly string\[\] = \[([^\]]+)\]", layers_ts).group(1).replace('"', "").replace(" ", "").split(","))
    acts = yaml.safe_load((APP / "content" / "acts.yaml").read_text())["acts"]
    steps = {s["id"]: s for a in acts for s in a["steps"]}
    for sid, step in gr.RECOMMEND_STEPS.items():
        assert step.get("lease") == steps[sid].get("lease"), sid
        assert bool(step.get("full")) == (sid == "agent-genie"), sid


def test_the_similarity_words_are_the_apps():
    """The client drops a fresh idea that repeats an offered question with the same word tables (client/src/agent/repeats.ts)."""
    sim = json.loads((APP / "content" / "similarity.json").read_text())
    assert gr._STOP == set(sim["stop"]) and gr._SYNONYMS == sim["synonyms"]
    assert (gr.SIMILAR_CONTAINMENT, gr.SIMILAR_JACCARD, gr.SIMILAR_MIN_SHARED) == (sim["containment"], sim["jaccard"], sim["min_shared"])


@pytest.mark.parametrize(
    ("q", "fixed"),
    [
        ("What is the total disturbed acreage in Lease A since the last NAIP flight?", "What is the total disturbed acreage in Lease A since 2012?"),
        ("How many new pads were cleared in the last five years?", "How many new pads were cleared since 2012?"),
        ("How many new pads have been created since 2012?", "How many new pads have been created since 2012?"),
        ("How many wells were drilled in 1987?", "How many wells were drilled in 1987?"),
    ],
)
def test_a_time_phrase_that_means_nothing_on_the_map_is_since_2012_for_new_ground(q, fixed):
    assert gr.anchor_time(q) == (fixed, None)


def test_a_time_phrase_that_means_nothing_on_the_map_drops_a_question_that_is_not_about_new_ground():
    assert gr.anchor_time("How many wells were added since the last flight?") == (None, "time phrase means nothing on the map")
    assert gr.anchor_time("Which gauges have fallen in the last 3 years?") == (None, "time phrase means nothing on the map")


def test_a_ranking_that_got_one_row_is_suspect_unless_it_asks_for_the_single_one():
    assert gr.suspect_rank(CELLS, 1)
    assert gr.suspect_rank("Which wells have the highest elevation?", 1)
    assert not gr.suspect_rank(CELLS, 6)
    assert not gr.suspect_rank("Which public landowner holds the most acres within 1 km of a pipeline?", 1)  # the one
    assert not gr.suspect_rank("What is the highest well by elevation?", 1)  # no `which`: not a ranking question
    assert not gr.suspect_rank("What is the total pipeline length in kilometers?", 1)
    assert not gr.suspect_rank("How many pads are there?", 1)


def test_a_ranking_with_one_row_is_dropped_after_it_is_asked():
    q = "Which stream gauges are the lowest right now?"
    api = FakeGenie({"tel-replay": [[q, GAUGES]]}, {**ANSWERS, q: "agent-genie_q1"})
    store = MemStore()
    gr.run_recommends(None, CFG, steps=["tel-replay"], api=api, store=store, sleep=lambda s: None, now=NOW)
    entry = store.doc["steps"]["tel-replay"]
    assert {"question": q, "reason": "rank question with 1 row"} in entry["dropped"]
    assert [v["question"] for v in entry["vetted"]] == [GAUGES]


def _entry(*questions):
    return {"vetted": [{"question": q, "seconds": 1.0, "rows": 3, "draws": False, "role": None, "demoted": False} for q in questions], "dropped": []}


def test_one_question_is_in_one_steps_vetted_set_the_step_it_fits_best():
    q = "How many new pads on Lease A are near a well within 100 m of a pipeline?"
    entries = {"agent-genie": _entry(q), "ras-change": _entry(q), "reg-zoom": _entry("How many roads cross public land?")}
    gr.dedupe_across(entries, gr.RECOMMEND_STEPS)
    assert [v["question"] for v in entries["ras-change"]["vetted"]] == [q]  # the step that draws the pads, the wells and the pipelines, and the lease
    assert entries["agent-genie"]["vetted"] == [] and entries["agent-genie"]["dropped"] == [{"question": q, "reason": "better fit on ras-change"}]
    assert len(entries["reg-zoom"]["vetted"]) == 1 and entries["reg-zoom"]["dropped"] == []


def test_a_question_on_two_equal_steps_stays_on_the_specific_one_then_the_earlier():
    q = "How many wells are inside Lease A?"
    entries = {"ras-micro": _entry(q), "ras-change": _entry(q)}
    gr.dedupe_across(entries, gr.RECOMMEND_STEPS)
    assert [len(e["vetted"]) for e in entries.values()] == [1, 0]  # the same fit: the earlier one keeps it
    both = {"agent-genie": _entry(q), "ras-micro": _entry(q)}
    gr.dedupe_across(both, gr.RECOMMEND_STEPS)
    assert [len(e["vetted"]) for e in both.values()] == [0, 1]


def test_the_run_counts_each_step_after_the_questions_are_shared_out():
    q = "How many wells are inside Lease A?"
    vague = "How many new pads are near the line?"  # dropped before it is asked: a step needs two suggestions
    api = FakeGenie({"ras-micro": [[q, vague]], "ras-change": [[q, vague]]}, {**ANSWERS, q: "agent-genie_q1"})
    rows = gr.run_recommends(None, CFG, steps=["ras-micro", "ras-change"], api=api, store=MemStore(), sleep=lambda s: None, now=NOW)
    r = by_name(rows)
    assert r["genie_recommends ras-micro"].status == "ok" and r["genie_recommends ras-change"].status == "warn"
    assert r["genie_recommends ras-change"].detail == "kept 0 of 2 (dropped: vague 1, elsewhere 1)"  # the one that fit went to ras-micro


def test_the_long_labels_of_the_switch_are_the_short_names_and_the_prompts_say_the_short_names():
    assert gr.clean_question("on the Lease B: Pecos breaks area since 2012") == "on Lease B since 2012"
    assert gr.clean_question("Lease A: basin floor has 9 pads") == "Lease A has 9 pads"
    for p in (gr.recommend_prompt(["The two leases"], "the Permian Basin"), gr.recommend_alt_prompt(["The two leases"], "the Permian Basin")):
        names = p.split("Use these names where they apply:")[1]
        assert ":" not in names and "basin floor" not in names and "Pecos breaks" not in names


# --------------------------------------------------------------------------------------------- a steered prompt, more asks, a budget

STEER_RAS_CHANGE = (
    "This map shows Imagery, Older flight and New ground over Lease A, the basin floor. Suggest three specific questions, naming places or numbers, each answerable with one query. "
    "Every question must be about new ground, wells, pipelines and imagery, on Lease A. "
    "Don't suggest these, the app already asks them: New ground, no well yet; Follow-up: farthest pad; Close to a pipeline, far from roads; Ten highest wells. "
    "Don't ask for these, the map shows them: new disturbance acres; new pads; pads without well. "
    'Prefer answers listing mappable places, like "which pads". '
    "Use these names where they apply: Lease A, Lease B and the Loving and Ward screening area."
)  # fmt: skip


def test_the_prompt_tells_genie_what_not_to_suggest_and_what_the_map_is_about():
    step = gr.RECOMMEND_STEPS["ras-change"]
    steer = gr.steer_of(step)
    assert steer["subjects"] == ["new ground", "wells", "pipelines", "imagery"] and steer["lease"] == "Lease A"
    assert steer["shown"] == ["new disturbance acres", "new pads", "pads without well"]
    assert steer["asked"] == ["New ground, no well yet", "Follow-up: farthest pad", "Close to a pipeline, far from roads", "Ten highest wells"]
    p = gr.recommend_prompt(step["titles"], step["area"], steer)
    assert p == STEER_RAS_CHANGE
    assert "Don't suggest these, the app already asks them: " in p and "Don't ask for these, the map shows them: " in p
    assert all(label in p for label in steer["asked"])
    assert "Every question must be about " in p


def test_a_steered_prompt_is_short_and_never_says_near_and_the_genie_step_lists_no_subjects():
    for sid, step in gr.RECOMMEND_STEPS.items():
        steer = gr.steer_of(step)
        for fn in (gr.recommend_prompt, gr.recommend_alt_prompt, gr.recommend_more_prompt):
            p = fn(step["titles"], step["area"], steer)
            assert len(p.split()) <= 120, (sid, len(p.split()))
            assert not re.search(r"\bnear\b", p, re.I), sid
    assert gr.steer_of(gr.RECOMMEND_STEPS["agent-genie"])["subjects"] == []
    assert "Every question must be about" not in gr.recommend_prompt(["x"], "y", gr.steer_of(gr.RECOMMEND_STEPS["agent-genie"]))
    assert len(gr.steer_of(gr.RECOMMEND_STEPS["agent-genie"])["asked"]) == 4  # the first four chips


def test_the_curated_questions_not_to_suggest_are_those_that_fit_the_map_and_are_not_its_cards():
    asked = lambda sid: gr.steer_of(gr.RECOMMEND_STEPS[sid])["asked"]  # noqa: E731
    assert "Best cells in Loving and Ward" not in asked("ras-change")  # needs the screening: not offered on this map
    assert asked("tel-replay") == ["2 km circle at a gauge", "Steep wells, falling gauges", "Falling gauges"]  # those that need no more than the gauges and the watersheds
    assert asked("reg-zoom") == ["Trust land against federal", "Ten highest wells"]
    assert "Close to a pipeline, far from roads" in asked("ras-micro")  # "near" is not said to Genie


def _pool_run(suggest, steps=("ras-change",), answers=None, **kw):
    api = FakeGenie(suggest, {**ANSWERS, **(answers or {})})
    store = MemStore()
    rows = gr.run_recommends(None, CFG, steps=list(steps), api=api, store=store, sleep=lambda s: None, now=NOW, **kw)
    return rows, api, store


GOOD = "How many wells are on Lease A?"
OFF_A = "What is the total disturbed acreage and number of new pads on Lease B since 2012?"
OFF_B = "How many lease-sized cells in Loving and Ward have an active well?"
REPEAT = "New pads on Lease A since 2012 with no well within 100 m, and how far is each from the nearest pipeline?"


def test_the_prompt_is_asked_up_to_three_times_and_the_unique_suggestions_are_pooled():
    # the first ask gives repeats and off-map questions; the second repeats one of them and adds one that fits; the third adds nothing more
    rows, api, store = _pool_run({"ras-change": [[OFF_A, REPEAT], [OFF_A.upper(), OFF_B], [GOOD, "  " + OFF_B + "  "]]}, answers={GOOD: "agent-genie_q1"})
    entry = store.doc["steps"]["ras-change"]
    prompts = [c for c in api.asked if c in PROMPTS]
    assert len(prompts) == 3 and len(set(prompts)) == 3  # the steered wording, then two others
    assert prompts[0].startswith("This map shows") and "different" in prompts[2].lower()
    assert entry["suggested"] == 4  # OFF_A, REPEAT, OFF_B, GOOD: each once, whatever its case and spacing
    assert [v["question"] for v in entry["vetted"]] == [GOOD]
    assert {d["reason"] for d in entry["dropped"]} == {"names Lease B, which this map does not show", "repeat of followup", "names cells, which this map does not show"}


def test_the_asks_stop_when_enough_suggestions_fit_and_the_survivors_are_asked_until_two_are_kept():
    ok = ["How many wells are on Lease A?", "How many pipelines are on Lease A?", "How long are the roads on Lease A?", "How many pads are inside Lease A?"]
    answers = {q: "tel-replay_q1" for q in ok}  # each answer draws on the map
    rows, api, store = _pool_run({"ras-change": [ok[:3] + [OFF_A]]}, answers=answers)  # the fourth is only a suggestion that does not fit
    assert len([c for c in api.asked if c in PROMPTS]) == 1  # three that fit: no need to ask again
    assert api.asked[1:] == ok[:2]  # two kept: the third is left, not asked
    entry = store.doc["steps"]["ras-change"]
    assert len(entry["vetted"]) == 2 and entry["unasked"] == 1
    assert by_name(rows)["genie_recommends ras-change"].detail.startswith("kept 2 of 4 (dropped: off-map 1; not asked 1)")


def test_a_pooled_set_yields_a_fitting_question_the_single_ask_did_not():
    only_first = {"ras-change": [[OFF_A, OFF_B, REPEAT]]}
    rows, api, store = _pool_run(only_first)
    assert store.doc["steps"]["ras-change"]["vetted"] == []
    assert by_name(rows)["genie_recommends ras-change"].status == "warn"
    assert by_name(rows)["genie_recommends ras-change"].detail.startswith("kept 0 of 3 (dropped: repeats 1, off-map 2)")
    pooled = {"ras-change": [[OFF_A, OFF_B, REPEAT], [GOOD], [OFF_A]]}
    rows, api, store = _pool_run(pooled, answers={GOOD: "agent-genie_q1"})
    assert [v["question"] for v in store.doc["steps"]["ras-change"]["vetted"]] == [GOOD]
    assert by_name(rows)["genie_recommends ras-change"].status == "ok"


def test_the_whole_run_is_capped_in_asks_and_in_time():
    suggest = {sid: [[OFF_B, OFF_A, REPEAT]] * 3 for sid in gr.RECOMMEND_STEPS}
    rows, api, _ = _pool_run(suggest, steps=list(gr.RECOMMEND_STEPS), max_calls=10)
    assert len(api.asked) <= 10
    assert all(r.status in ("ok", "warn") for r in rows)
    rows, api, _ = _timed_run(100, steps=list(gr.RECOMMEND_STEPS), max_seconds=250)  # every ask takes 100 s of the fake clock
    assert 0 < len(api.asked) < 15  # the clock ran out: later steps are told so
    assert any("budget" in r.detail for r in rows if r.name != "genie_recommends")


def test_each_step_gets_its_share_of_the_asks():
    suggest = {sid: [[OFF_B, OFF_A, REPEAT]] * 3 for sid in gr.RECOMMEND_STEPS}
    _, api, _ = _pool_run(suggest, steps=list(gr.RECOMMEND_STEPS), max_calls=30)
    per_step = Counter(PROMPTS[c] for c in api.asked if c in PROMPTS)
    assert set(per_step) == set(gr.RECOMMEND_STEPS) and max(per_step.values()) <= 3


# ------------------------------------------------------------------------------------------------------------------------ answers that draw

DRAWS = ["How many wells are on Lease A?", "How many pipelines are on Lease A?", "What is the total length of pipelines on Lease A?", "How many roads cross Lease A?"]


def test_the_prompt_prefers_questions_whose_answer_lists_places_the_map_can_draw():
    draws = {sid: gr.steer_of(step)["draws"] for sid, step in gr.RECOMMEND_STEPS.items()}
    assert draws == {
        "agent-genie": "which lease-sized cells",  # the Genie step shows the cells
        "reg-zoom": "list the wells with their locations",
        "ras-change": "which pads",
        "tel-replay": "which stream gauges",
        "ras-micro": "which pads",
    }
    for sid, step in gr.RECOMMEND_STEPS.items():
        for fn in (gr.recommend_prompt, gr.recommend_alt_prompt, gr.recommend_more_prompt):
            p = fn(step["titles"], step["area"], gr.steer_of(step))
            assert f' Prefer answers listing mappable places, like "{draws[sid]}".' in p, (sid, fn.__name__)
            assert ("lease-sized" in p) == (sid == "agent-genie"), sid  # cells are asked for only where they are drawn
    assert gr.steer_text({"subjects": [], "lease": None, "asked": [], "shown": [], "draws": None}) == " Prefer answers listing mappable places."


def test_a_prompt_over_120_words_leaves_out_the_last_chips_it_names_and_keeps_the_preference():
    titles = ["Imagery", "Hillshade", "slope > 10%", "Wells of the lease", "Pipelines", "New ground"]
    steer = {"subjects": ["new ground", "wells", "pipelines", "slope", "relief and elevation", "imagery"], "lease": None, "draws": "which pads", "shown": ["slope gt 10pct acres", "disturbed acres", "mean slope"],
             "asked": ["New ground, no well yet", "Follow-up: farthest pad", "Close to a pipeline, far from roads", "Ten highest wells"]}  # fmt: skip
    ask = "What are three specific data questions I could ask about it, naming places or numbers, that you can each answer with one query?"
    untrimmed = f"This map shows {gr.join_titles(titles)} over the Permian Basin. {ask}{gr.steer_text(steer)}{gr._names_ask(titles, 'the Permian Basin')}"
    assert len(untrimmed.split()) > 120
    p = gr.recommend_alt_prompt(titles, "the Permian Basin", steer)
    assert len(p.split()) <= 120
    assert "Prefer answers listing mappable places" in p and "the app already asks them: New ground, no well yet" in p and "Ten highest wells" not in p


def test_the_drawing_question_is_ranked_first_and_kept_when_one_passed():
    v = [{"question": q, "draws": d, "demoted": False} for q, d in (("a", False), ("b", False), ("c", True))]
    assert [x["question"] for x in gr.rank(v)] == ["c", "a"]


def test_a_step_whose_first_two_answers_do_not_draw_asks_one_more_for_one_that_does():
    answers = {DRAWS[0]: "agent-genie_q1", DRAWS[1]: "agent-genie_q1", DRAWS[2]: "tel-replay_q1"}  # the third answer lists huc12 watersheds: it draws
    rows, api, store = _pool_run({"ras-change": [DRAWS[:3]]}, answers=answers)
    assert asked_questions(api) == DRAWS[:3]  # two would have been enough, but none of them draws
    entry = store.doc["steps"]["ras-change"]
    assert [v["question"] for v in entry["vetted"]] == [DRAWS[2], DRAWS[0]] and [v["draws"] for v in entry["vetted"]] == [True, False]
    assert "1 draw" in by_name(rows)["genie_recommends ras-change"].detail


def test_the_search_for_a_drawing_answer_is_bounded_and_stops_once_one_draws():
    answers = {q: "agent-genie_q1" for q in DRAWS}  # none draws
    rows, api, store = _pool_run({"ras-change": [DRAWS]}, answers=answers)
    assert len(asked_questions(api)) == 3 and store.doc["steps"]["ras-change"]["unasked"] == 1  # a third is asked, and no more: three are the most kept
    drawing = {DRAWS[0]: "tel-replay_q1", DRAWS[1]: "agent-genie_q1", DRAWS[2]: "agent-genie_q1"}
    rows, api, store = _pool_run({"ras-change": [DRAWS[:3]]}, answers=drawing)
    assert asked_questions(api) == DRAWS[:2]  # the first draws: two are enough


class TimedGenie(FakeGenie):
    """The space, each ask of which takes `cost` seconds of a fake clock."""

    def __init__(self, suggest, answers, clock, cost):
        super().__init__(suggest, answers)
        self.clock, self.cost = clock, cost

    def ask(self, content):
        self.clock[0] += self.cost(content) if callable(self.cost) else self.cost
        return super().ask(content)


def _timed_run(cost, steps=None, **kw):
    now = [0.0]
    suggest = {sid: [[OFF_B, OFF_A, REPEAT]] * 3 for sid in gr.RECOMMEND_STEPS}
    api = TimedGenie(suggest, ANSWERS, now, cost)
    rows = gr.run_recommends(None, CFG, steps=steps, api=api, store=MemStore(), sleep=lambda s: None, now=NOW, clock=lambda: now[0], **kw)
    return rows, api, now


def test_the_genie_step_is_vetted_first_whatever_order_the_steps_are_named_in():
    assert next(iter(gr.RECOMMEND_STEPS)) == "agent-genie"
    for names in (list(gr.RECOMMEND_STEPS), ["reg-zoom", "ras-change", "agent-genie"], ["tel-replay", "agent-genie"]):
        rows, api, _ = _timed_run(1, steps=names)
        assert PROMPTS[api.asked[0]] == "agent-genie", names
        assert [r.name for r in rows][0] == "genie_recommends agent-genie", names
    rows, api, _ = _timed_run(1, steps=["reg-zoom", "tel-replay"])  # no Genie step asked for: the others keep their order
    assert [PROMPTS[api.asked[0]]] == ["reg-zoom"]


def test_the_whole_run_may_take_ten_minutes():
    assert gr.MAX_SECONDS == 600 and "10 min" in gr.BUDGET_SPENT


def test_a_slow_step_cannot_take_the_time_of_the_steps_after_it():
    # every ask takes 130 s of a 600 s run over five steps: a step's share of the time left is about 120 s, so each step gets its first ask and none gets two; the fifth
    # ask would end at 650 s, after the cap, so it is not started and the last step says the budget is spent
    rows, api, now = _timed_run(130, steps=list(gr.RECOMMEND_STEPS))
    per_step = Counter(PROMPTS[c] for c in api.asked if c in PROMPTS)
    assert set(per_step) == set(gr.RECOMMEND_STEPS) - {"ras-micro"} and max(per_step.values()) == 1, per_step
    assert now[0] <= 600
    assert [r.detail for r in rows if r.name == "genie_recommends ras-micro"][0].startswith("the pre-show's budget is spent")


def test_the_time_a_step_does_not_use_goes_to_the_steps_after_it():
    # one step takes 200 s an ask and is stopped after it; the quick steps ask three times, and the one after the slow step has the time it left
    cost = lambda c: 10 if PROMPTS.get(c) != "tel-replay" else 200  # noqa: E731
    rows, api, now = _timed_run(cost, steps=list(gr.RECOMMEND_STEPS))
    per_step = Counter(PROMPTS[c] for c in api.asked if c in PROMPTS)
    assert per_step["tel-replay"] >= 1 and all(per_step[sid] == 3 for sid in gr.RECOMMEND_STEPS if sid != "tel-replay"), per_step


FILES = "Which NAIP imagery files cover Lease A and what are their vintages?"
AERIAL = "Which aerial imagery rasters cover Lease A and what are their vintages and resolutions?"
THIRD = "How many pipelines are on Lease A?"


def test_two_near_identical_questions_of_a_step_keep_the_one_with_more_rows_and_the_next_survivor_is_asked():
    assert gr.same_meaning(AERIAL, FILES) and gr.same_meaning(FILES, AERIAL)  # the same similarity tables as the repeat of a validated question
    assert not gr.same_meaning(FILES, THIRD)
    answers = {FILES: "reg-zoom_q2_six", AERIAL: "reg-zoom_q2", THIRD: "agent-genie_q1"}  # 6 rows, 21 rows, 1 row; none draws
    rows, api, store = _pool_run({"ras-micro": [[FILES, AERIAL, THIRD]]}, steps=["ras-micro"], answers=answers)
    entry = store.doc["steps"]["ras-micro"]
    assert asked_questions(api) == [FILES, AERIAL, THIRD]
    assert [v["question"] for v in entry["vetted"]] == [AERIAL, THIRD]
    assert {"question": FILES, "reason": "repeat of kept question"} in entry["dropped"]
    assert by_name(rows)["genie_recommends ras-micro"].detail.startswith("kept 2 of 3 (dropped: repeats 1)")


def test_of_two_near_identical_questions_the_one_that_draws_is_kept_whatever_the_rows():
    answers = {FILES: "tel-replay_q1", AERIAL: "reg-zoom_q2", THIRD: "agent-genie_q1"}  # FILES draws (4 rows); AERIAL has 21 rows and does not
    rows, api, store = _pool_run({"ras-micro": [[FILES, AERIAL, THIRD]]}, steps=["ras-micro"], answers=answers)
    entry = store.doc["steps"]["ras-micro"]
    assert [v["question"] for v in entry["vetted"]] == [FILES, THIRD] and entry["vetted"][0]["draws"]
    assert {"question": AERIAL, "reason": "repeat of kept question"} in entry["dropped"]
    # a later one that draws replaces an earlier one that does not
    answers = {FILES: "reg-zoom_q2", AERIAL: "tel-replay_q1", THIRD: "agent-genie_q1"}
    _, _, store = _pool_run({"ras-micro": [[FILES, AERIAL, THIRD]]}, steps=["ras-micro"], answers=answers)
    assert [v["question"] for v in store.doc["steps"]["ras-micro"]["vetted"]][0] == AERIAL


def _many(step_ix, n=7):
    """`n` questions that fit any step, each one about wells, gauges and nothing the others repeat."""
    return [f"Which wells and gauges have operator number {step_ix}{i}?" for i in range(n)]


def _floor_run(max_calls=None, steps=None, **kw):
    steps = steps or list(gr.RECOMMEND_STEPS)
    questions = {sid: _many(i) for i, sid in enumerate(steps)}
    answers = {q: "agent-genie_A_1" for qs in questions.values() for q in qs}  # a clarification: every ask is dropped, so a step spends all it may
    now = [0.0]
    api = TimedGenie({sid: [qs] for sid, qs in questions.items()}, {**ANSWERS, **answers}, now, 20)
    extra = {} if max_calls is None else {"max_calls": max_calls}
    rows = gr.run_recommends(None, CFG, steps=steps, api=api, store=MemStore(), sleep=lambda s: None, now=NOW, clock=lambda: now[0], **extra, **kw)
    return rows, api


def test_every_step_has_a_floor_of_four_asks_with_the_genie_step_first():
    assert gr.STEP_FLOOR == 4
    rows, api = _floor_run()
    per_step = Counter()
    sid_of = {q: sid for i, sid in enumerate(gr.RECOMMEND_STEPS) for q in _many(i)}
    for c in api.asked:
        per_step[PROMPTS.get(c) or sid_of[c]] += 1
    assert set(per_step) == set(gr.RECOMMEND_STEPS) and min(per_step.values()) >= gr.STEP_FLOOR and sum(per_step.values()) <= 30, per_step
    assert PROMPTS[api.asked[0]] == "agent-genie"
    assert "floor" not in by_name(rows)["genie_recommends"].detail


def test_a_step_asks_for_suggestions_twice_at_most_and_keeps_two_asks_of_its_floor_for_the_suggestions():
    ok = ["How many wells are on Lease A?", "How many pipelines are on Lease A?"]
    answers = {q: "tel-replay_q1" for q in ok}
    # two suggestions in each of the first asks: the third ask for suggestions is not made, as two of the four asks are for the suggestions
    rows, api, store = _pool_run({"ras-change": [[ok[0]], [ok[1]], ["How long are the roads on Lease A?"]]}, answers=answers, max_calls=4)
    assert len([c for c in api.asked if c in PROMPTS]) == 2 and asked_questions(api) == ok
    assert [v["question"] for v in store.doc["steps"]["ras-change"]["vetted"]] == ok


def test_a_floor_that_does_not_fit_the_cap_is_said_in_the_summary_line_and_no_step_is_skipped_silently():
    rows, api = _floor_run(max_calls=18)  # 5 steps x 4 = 20 asks
    summary = by_name(rows)["genie_recommends"].detail
    assert "floor of 4 asks a step for 5 steps is over the cap of 18" in summary
    assert set(PROMPTS[c] for c in api.asked if c in PROMPTS) == set(gr.RECOMMEND_STEPS)  # every step still asked
    assert all(r.name == "genie_recommends" or r.status in ("ok", "warn") for r in rows)


def test_a_step_with_nothing_kept_on_the_gauges_says_the_dock_shows_the_curated_gauge_questions():
    rows, _, _ = _pool_run({"tel-replay": [["Which stream gauges are falling right now?", "Which stream gauges are falling and in which watershed?"]] * 3}, steps=["tel-replay"])
    assert by_name(rows)["genie_recommends tel-replay"].detail.endswith(" The dock shows the curated gauge questions there.")
    rows, _, _ = _pool_run({"ras-change": [[OFF_B, OFF_A, REPEAT]] * 3})
    assert "curated" not in by_name(rows)["genie_recommends ras-change"].detail


# ---------------------------------------------------------------------------------------------------------------------- accumulating across runs

WELLS, PIPES_Q, NEWDRAW = "How many wells are on Lease A?", "How many pipelines are on Lease A?", "What is the total length of pipelines on Lease A?"
BEFORE = "2026-12-15T12:00:00Z"


def _before(question, rows=3, seconds=5.0, draws=False):
    return {"question": question, "seconds": seconds, "rows": rows, "draws": draws, "role": "huc12" if draws else None, "demoted": False}


def _doc(step, vetted, history=None, asked_at=BEFORE):
    return {"version": 1, "generated_at": asked_at, "space_id": "space1", "steps": {step: {"asked_at": asked_at, "vetted": vetted, **({"history": history} if history is not None else {})}}}


def _acc_run(doc, suggest, answers, steps, **kw):
    store = kw.pop("store", None) or MemStore(doc)
    api = FakeGenie(suggest, {**ANSWERS, **answers})
    rows = gr.run_recommends(None, CFG, steps=steps, api=api, store=store, sleep=lambda s: None, now=NOW, **kw)
    return rows, api, store


def test_a_carried_question_is_asked_first_and_kept_when_it_still_passes_with_its_seconds_and_rows_updated():
    doc = _doc("ras-change", [_before(WELLS)])
    rows, api, store = _acc_run(doc, {"ras-change": [[PIPES_Q]]}, {WELLS: "reg-zoom_q2", PIPES_Q: "reg-zoom_q2_six"}, ["ras-change"])
    assert api.asked[0] == WELLS  # before any ask for suggestions
    entry = store.doc["steps"]["ras-change"]
    assert [(v["question"], v["carried"]) for v in entry["vetted"]] == [(WELLS, True), (PIPES_Q, False)]
    assert (entry["vetted"][0]["seconds"], entry["vetted"][0]["rows"]) == (22.4, 21)
    hist = {h["question"]: h for h in entry["history"]}
    assert hist[WELLS]["pass_count"] == 2 and hist[WELLS]["last_passed"] == "2026-12-16T12:00:00Z" and hist[PIPES_Q]["pass_count"] == 1
    assert "1 carried" in by_name(rows)["genie_recommends ras-change"].detail


def test_a_carried_question_that_now_fails_is_dropped_and_leaves_the_history_after_the_second_failure():
    old = {"question": WELLS, "last_passed": BEFORE, "pass_count": 3, "fails": 0, "seconds": 5.0, "rows": 3, "draws": False, "role": None}
    store = MemStore(_doc("ras-change", [_before(WELLS)], [old]))
    answers = {WELLS: "agent-genie_A_1", PIPES_Q: "reg-zoom_q2"}  # a clarification now
    _, _, store = _acc_run(None, {"ras-change": [[PIPES_Q]]}, answers, ["ras-change"], store=store)
    entry = store.doc["steps"]["ras-change"]
    assert [v["question"] for v in entry["vetted"]] == [PIPES_Q]
    assert {"question": WELLS, "reason": "clarification"} in entry["dropped"]
    assert {h["question"]: h["fails"] for h in entry["history"]}[WELLS] == 1  # one failure: still remembered
    # the second run asks it once more, as it failed once: it fails again and leaves the history
    _, api, store = _acc_run(None, {"ras-change": [[PIPES_Q]]}, answers, ["ras-change"], store=store)
    assert WELLS in api.asked
    assert WELLS not in [h["question"] for h in store.doc["steps"]["ras-change"]["history"]]


def test_a_carried_question_whose_ask_errors_or_times_out_is_not_counted_as_failed():
    class Flaky(FakeGenie):
        def ask(self, content):
            if content == WELLS:
                self.asked.append(content)
                return {"status": "TIMEOUT", "seconds": 45.0, "error": "no answer in 45 s", "message": {}, "conversation_id": "c"}
            return super().ask(content)

    old = {"question": WELLS, "last_passed": BEFORE, "pass_count": 2, "fails": 0, "seconds": 5.0, "rows": 3, "draws": False, "role": None}
    store = MemStore(_doc("ras-change", [_before(WELLS)], [old]))
    api = Flaky({"ras-change": [[PIPES_Q]]}, {**ANSWERS, PIPES_Q: "reg-zoom_q2"})
    gr.run_recommends(None, CFG, steps=["ras-change"], api=api, store=store, sleep=lambda s: None, now=NOW)
    hist = {h["question"]: h for h in store.doc["steps"]["ras-change"]["history"]}
    assert hist[WELLS]["fails"] == 0 and hist[WELLS]["pass_count"] == 2  # the space was slow, the question did not fail


def test_a_new_question_that_draws_beats_a_carried_one_that_does_not_and_the_carried_one_stays_in_the_history():
    doc = _doc("ras-change", [_before(WELLS), _before(PIPES_Q)])
    answers = {WELLS: "reg-zoom_q2", PIPES_Q: "reg-zoom_q2_six", NEWDRAW: "tel-replay_q1"}
    _, api, store = _acc_run(doc, {"ras-change": [[NEWDRAW]]}, answers, ["ras-change"])
    entry = store.doc["steps"]["ras-change"]
    assert [(v["question"], v["draws"], v["carried"]) for v in entry["vetted"]] == [(NEWDRAW, True, False), (WELLS, False, True)]
    assert {h["question"] for h in entry["history"]} == {WELLS, PIPES_Q, NEWDRAW}


def test_a_step_that_keeps_two_with_one_that_draws_looks_for_nothing_new():
    doc = _doc("ras-change", [_before(NEWDRAW, draws=True), _before(WELLS)])
    _, api, store = _acc_run(doc, {"ras-change": [[PIPES_Q]]}, {NEWDRAW: "tel-replay_q1", WELLS: "reg-zoom_q2"}, ["ras-change"])
    assert api.asked == [NEWDRAW, WELLS]
    assert [v["carried"] for v in store.doc["steps"]["ras-change"]["vetted"]] == [True, True]


def test_the_history_holds_the_last_six_distinct_questions_that_passed():
    many = [{"question": f"How many wells have number {i}?", "last_passed": f"2026-12-{10 + i:02d}T00:00:00Z", "pass_count": 1, "fails": 0, "seconds": 1, "rows": 2, "draws": False, "role": None} for i in range(6)]
    doc = _doc("ras-change", [_before(WELLS)], many)
    _, _, store = _acc_run(doc, {"ras-change": [[PIPES_Q]]}, {WELLS: "reg-zoom_q2", PIPES_Q: "reg-zoom_q2_six"}, ["ras-change"])
    hist = store.doc["steps"]["ras-change"]["history"]
    assert len(hist) == 6 and {WELLS, PIPES_Q} <= {h["question"] for h in hist}
    assert [h["last_passed"] for h in hist] == sorted((h["last_passed"] for h in hist), reverse=True)


def test_the_old_file_without_a_history_is_carried_from_its_vetted_set():
    doc = _doc("ras-change", [_before(WELLS)])
    _, _, store = _acc_run(doc, {"ras-change": [[]]}, {WELLS: "reg-zoom_q2"}, ["ras-change"])
    assert [h["question"] for h in store.doc["steps"]["ras-change"]["history"]] == [WELLS]
    assert [v["question"] for v in store.doc["steps"]["ras-change"]["vetted"]] == [WELLS]  # nothing new was suggested: the carried one is the set


def test_the_other_space_or_no_file_carries_nothing():
    doc = {**_doc("ras-change", [_before(WELLS)]), "space_id": "another"}
    _, api, _ = _acc_run(doc, {"ras-change": [[PIPES_Q]]}, {WELLS: "reg-zoom_q2", PIPES_Q: "reg-zoom_q2"}, ["ras-change"])
    assert WELLS not in api.asked


def test_leftover_calls_go_to_the_steps_that_ended_with_unasked_survivors_in_step_order():
    qs = [f"Which wells have operator number {i}?" for i in range(6)]
    answers = {q: "agent-genie_A_1" for q in qs}  # each is dropped when asked
    # reg-zoom is the first step with 5 asks of 10: 1 for suggestions and 4 for the survivors, so 2 of its 6 are left; tel-replay gives nothing, so 4 asks are left over
    rows, api, store = _acc_run(None, {"reg-zoom": [qs], "tel-replay": [[]]}, answers, ["reg-zoom", "tel-replay"], store=MemStore(), max_calls=10)
    assert [q for q in asked_questions(api)] == qs
    assert len(api.asked) <= 10
    entry = store.doc["steps"]["reg-zoom"]
    assert entry["unasked"] == 0 and len(entry["dropped"]) == 6
    assert by_name(rows)["genie_recommends reg-zoom"].detail.startswith("kept 0 of 6")


def test_the_second_pass_stays_inside_the_time_cap():
    qs = [f"Which wells have operator number {i}?" for i in range(6)]
    now = [0.0]
    api = TimedGenie({"reg-zoom": [qs], "tel-replay": [[]]}, {**ANSWERS, **{q: "agent-genie_A_1" for q in qs}}, now, 100)
    gr.run_recommends(None, CFG, steps=["reg-zoom", "tel-replay"], api=api, store=MemStore(), sleep=lambda s: None, now=NOW, clock=lambda: now[0], max_calls=10, max_seconds=450)
    assert len(api.asked) <= 5 and now[0] <= 600


def test_no_ask_is_started_that_would_end_after_the_time_cap_at_the_pace_of_the_asks_so_far():
    # every ask takes 100 s of the fake clock: the run stops at 400 s of 450, where the next ask would end at 500; the second pass obeys the same cap
    for steps in (list(gr.RECOMMEND_STEPS), ["reg-zoom", "tel-replay"]):
        rows, api, now = _timed_run(100, steps=steps, max_seconds=450)
        assert now[0] <= 450 and len(api.asked) >= 3, (steps, now[0])


class TimeoutGenie(TimedGenie):
    """A space that has the timeout of its asks as an attribute (`RestGenie` does), and notes what it was at each ask."""

    timeout_s = gr.TIMEOUT_S

    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self.timeouts = []

    def ask(self, content):
        self.timeouts.append(self.timeout_s)
        return super().ask(content)


def test_an_ask_may_not_run_past_the_share_of_time_its_step_has_or_the_cap():
    now = [0.0]
    suggest = {sid: [[OFF_B, OFF_A, REPEAT]] * 3 for sid in gr.RECOMMEND_STEPS}
    api = TimeoutGenie(suggest, ANSWERS, now, 20)
    gr.run_recommends(None, CFG, steps=list(gr.RECOMMEND_STEPS), api=api, store=MemStore(), sleep=lambda s: None, now=NOW, clock=lambda: now[0], max_seconds=450)
    assert api.timeouts[0] == 90  # the first of five steps: a fifth of 450 s
    assert all(gr.MIN_TIMEOUT_S <= t <= gr.TIMEOUT_S for t in api.timeouts)
    assert gr.RestGenie(None, "sp").timeout_s == gr.TIMEOUT_S


def test_the_line_of_a_step_counts_what_was_dropped_and_why():
    rows, _, _ = _pool_run({"ras-change": [[OFF_B, OFF_A, REPEAT, "How many new pads are near the line?"]] * 3})
    r = by_name(rows)["genie_recommends ras-change"]
    assert r.status == "warn" and r.detail == "kept 0 of 4 (dropped: repeats 1, off-map 2, vague 1)"
