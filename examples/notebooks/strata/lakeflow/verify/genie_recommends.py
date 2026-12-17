"""Vet the questions "Genie recommends" shows on each map step of Strata: the `genie_recommends` part of the pre-show check.

For each map step of `RECOMMEND_STEPS` the pre-show asks the Genie space for suggestions over the step's layers, asks each suggestion once, keeps up
to three that pass the rules below, and writes the result as one JSON file on the data Volume, `<volume>/genie/recommends.json`, which the app server
reads. The feature is optional: the app has a fallback, so nothing here is ever red (`warn` is amber).

The rules, in the order they run on a suggestion:

* Before asking, which saves a 17-30 s call: more than 200 characters is dropped (`too long`); the word "near" with no distance (a number and a unit
  within four words after it) is dropped (`vague "near"`), as Genie answers it with a question back; a repeat of a validated question
  (`VALIDATED`, the questions of the Agent step, by normalised text or by meaning) is dropped (`repeat of q3`).
* The answer: not a clarification, not an error, not empty (`clarification`, `error`, `no rows`); at most 500 rows and not mostly empty
  (`too many rows`, `mostly empty`); not a scalar of 0 (`zero scalar`).
* The kept ones are ranked: those that draw on the map first (the roles of the app's `answerPlaces.ts`), then in the order Genie suggested.

The module uses the standard library only (the pre-show job has no wheel) and never reads the app's files: `VALIDATED`, the places and the layer titles
are copies that `tests/test_genie_recommends.py` checks against the app, so a drift fails there.
"""

import json
import math
import os
import re
import statistics
import time
from collections import Counter, namedtuple
from datetime import datetime, timezone

from verify.probes import Check

VERSION = 1
MAX_KEPT = 3  # per step
MAX_ASKED = 3  # follow-up asks per step
MAX_ROWS = 500
MAX_LENGTH = 200
MIN_SUGGESTIONS = 2  # fewer than this and the recommendation is asked once more
PAUSE_S = 3.0  # between two asks, so the space is not hammered
POLL_S = 1.5
TIMEOUT_S = 240
SPACES = "/api/2.0/genie/spaces"
DONE = ("COMPLETED", "FAILED", "CANCELLED")

# The map steps that get recommendations: step id -> the layer keys of the step (acts.yaml), the titles of their legends (LAYER_LABELS of layers.ts) and
# the area the prompt names. An area never says "near": Genie answers a question that says it with a question back.
RECOMMEND_STEPS = {
    "reg-zoom": {
        "layers": ["surface", "roads", "wells"],
        "titles": ["Public and trust land", "roads", "Wells"],
        "area": "a well pad on the New Mexico and Texas line, in the Permian Basin",
        "answers": ["largest_polygon_vertices"],
    },
    "ras-change": {
        "layers": ["imagery", "naip2012", "change"],
        "titles": ["Imagery", "Older flight", "New ground"],
        "area": "Lease A, the basin floor",
        "answers": ["new_disturbance_acres", "new_pads", "pads_without_well"],
    },
    "tel-replay": {
        "layers": ["watersheds", "gauges"],
        "titles": ["Watersheds", "Gauges"],
        "area": "the Pecos River basin in New Mexico and west Texas",
        "answers": ["gauge_freshness"],
    },
    "ras-micro": {
        "layers": ["imagery", "lease_wells", "pipelines", "change"],
        "titles": ["Imagery", "Wells of the lease", "Pipelines", "New ground"],
        "area": "the Permian Basin",
        "answers": [],
    },
    "agent-genie": {
        "layers": ["relief_basin", "counties", "leases"],
        "titles": ["Shaded relief of the basin", "Loving and Ward counties", "The two leases"],
        "area": "the Permian Basin",
        "answers": [],
    },
}

# The figures a map step already shows in its card (`answers` of acts.yaml), and the words a question uses to ask for each: a copy of content/answers.yaml
# (a group is a list of words that must all be in the question). A test compares this with the file.
FIGURES = {
    "largest_polygon_vertices": [["vertices"], ["largest", "polygon"]],
    "slope_gt_10pct_acres": [["acre", "slope"], ["acre", "10%"]],
    "disturbed_acres": [["acre", "disturbed"], ["acre", "disturbance"]],
    "mean_slope": [["mean", "slope"], ["average", "slope"]],
    "new_disturbance_acres": [["acre", "new ground"], ["acre", "disturb"], ["acre", "cleared"]],
    "new_pads": [["how many", "pad"], ["number of", "pad"], ["count", "pad"]],
    "pads_without_well": [["pad", "no well"], ["pad", "without well"], ["pad", "without a well"], ["new ground", "no well"], ["patch", "no well"]],
    "visible_acres": [["viewshed"], ["acre", "visible"], ["acre", "can see"]],
    "gauge_freshness": [["newest", "reading"], ["freshness"], ["how old", "reading"]],
    "best_cells": [["best", "cell"], ["lease-sized", "cell"], ["cell", "asset class"], ["cell", "classes"]],
    "cells_screened": [["how many", "cells"], ["number of", "cells"]],
}
# Words that make a question more than the figure it names (it compares, ranks, explains or breaks the figure down): it is kept, and ranked last.
BEYOND = re.compile(
    r"\b(rank\w*|compar\w*|farthest|furthest|nearest|closest|distances?|highest|lowest|largest|smallest|biggest|most|least|each|per|top|why|explain\w*|"
    r"average|ratio|percent\w*|share|breakdown|trend\w*|which|where|who|what are|list|order\w*|between|versus|vs)\b",
    re.I,
)

# The questions the Agent step already offers (`agent-genie.questions` and `agent-genie.followup.prompt` of content/explainers.yaml), copied here:
# the dev bundle syncs only its own folder. A test compares this with the file.
VALIDATED = {
    "q1": "Draw a 2 km circle around the falling stream gauge with the lowest latest reading, and tell me how steep, how high and how disturbed the ground around it is.",
    "q2": "Compare Lease A and Lease B side by side: elevation range, mean slope and disturbed acres.",
    "q3": "Where has new ground been cleared since 2012 with no well on it yet? Rank the patches by distance to the nearest pipeline.",
    "q4": "Take the pad farthest from a pipeline, draw a 1 km box around it, and tell me how steep and how disturbed the ground is there.",
    "q5": "Which watersheds have wells on slopes over 10% and a stream gauge that is falling?",
    "q6": "How many active wells sit on Texas University Lands or New Mexico State Trust land, and how does that compare with federal land?",
    "q7": "Which active wells are within 500 m of a pipeline but more than 3 km from any road?",
    "q8": "Which stream gauges are falling right now? Give their latest reading and the HUC-12 watershed each one is in.",
    "q9": "Which public landowner holds the most acres within 1 km of a pipeline, and how many active wells are on that land?",
    "q10": "What are the ten highest active wells by ground elevation, and which watershed is each in?",
    "q11": "Which raster files do we have, what does each one cover, and at what pixel size and CRS?",
    "q12": "Across Loving and Ward counties, which lease-sized cells hit the most asset classes?",
    "followup": "New pads on {lease} since 2012 with no well within 100 m, and how far is each from the nearest pipeline?",
}

# The names the app shows for the ids of its data (`Lease A (hero)`, `aoi_s`): a copy of content/aliases.json, which the client reads too. A test compares this
# with the file.
ALIASES = {
    "note": "The names the app shows for the ids the data uses, so a question Genie suggests reads as the app does. Read by the client (client/src/agent/aliases.ts) and copied into the pre-show vetting (notebooks/strata/lakeflow/verify/genie_recommends.py, ALIASES), which a test keeps equal. A rule's `find` is a case-insensitive regular expression that both Python and JavaScript read, with no capture groups; its match becomes `to`. A bare id is rewritten only beside the word for a lease or an area, so `hero` and `escarpment` stay as they are anywhere else.",
    "leases": {"hero": "Lease A", "escarpment": "Lease B"},
    "area": "the Loving and Ward screening area",
    "rules": [
        {"find": "\\bLease A\\s*\\(\\s*hero\\s*\\)", "to": "Lease A"},
        {"find": "\\bLease B\\s*\\(\\s*escarpment\\s*\\)", "to": "Lease B"},
        {"find": "\\b(?:the\\s+)?(?:[\"']?hero[\"']?\\s+(?:lease|AOI|area)(?:\\s+area)?|lease\\s+[\"']?hero[\"']?)\\b", "to": "Lease A"},
        {"find": "\\b(?:the\\s+)?(?:[\"']?escarpment[\"']?\\s+(?:lease|AOI|area)(?:\\s+area)?|lease\\s+[\"']?escarpment[\"']?)\\b", "to": "Lease B"},
        {"find": "\\b(?:the\\s+)?AOI[-_]S\\b(?:\\s+area)?", "to": "the Loving and Ward screening area"},
    ],
}  # fmt: skip
_RULES = [(re.compile(r["find"], re.I), r["to"]) for r in ALIASES["rules"]]


def clean_question(text):
    """A question in the app's names: `Lease A (hero)` is `Lease A`, `the AOI-S area` is `the Loving and Ward screening area`. A match at the start of the text
    is capitalised (`The Loving and Ward screening area ...`). Nothing else is touched, and a clean question comes back as it was."""
    for rule, to in _RULES:
        text = rule.sub(lambda m, to=to: to[0].upper() + to[1:] if m.start() == 0 else to, text)
    return text


def _names_ask(titles, area):
    """The sentence that tells Genie the app's names, where the map is about the leases or the screening area (so a map of wells is not asked about leases)."""
    if not re.search(r"lease|screening|loving and ward", f"{area} {' '.join(titles)}", re.I):
        return ""
    names = list(ALIASES["leases"].values())
    return f" Use these names where they apply: {', '.join(names[:-1])}, {names[-1]} and {ALIASES['area']}."


# ------------------------------------------------------------------------------------------------------------ the prompt and the suggestions


def join_titles(titles):
    """`A`, `A and B`, `A, B and C`."""
    titles = list(titles)
    return titles[0] if len(titles) == 1 else f"{', '.join(titles[:-1])} and {titles[-1]}"


def recommend_prompt(titles, area):
    return (
        f"This map shows {join_titles(titles)} over {area}. "
        "Suggest three specific questions, naming places or numbers, each answerable with one query." + _names_ask(titles, area)
    )


def recommend_alt_prompt(titles, area):
    """The same ask in other words: Genie suggests nothing to some wordings of it on a map of rasters, and something to this one (the app asks it the same way)."""
    return (
        f"This map shows {join_titles(titles)} over {area}. "
        "What are three specific data questions I could ask about it, naming places or numbers, that you can each answer with one query?" + _names_ask(titles, area)
    )


def attachments_of(answer):
    return ((answer or {}).get("message") or {}).get("attachments") or []


def suggestions_of(answer):
    """The suggested questions of an answer, in order: `suggested_questions` is `{"questions": [...]}` or a list."""
    out = []
    for a in attachments_of(answer):
        s = a.get("suggested_questions")
        qs = s.get("questions") if isinstance(s, dict) else s
        out += [q.strip() for q in (qs or []) if isinstance(q, str) and q.strip()]
    return out


def _norm(text):
    return re.sub(r"[^a-z0-9]+", " ", text.lower()).strip()


# --------------------------------------------------------------------------------------------------------------------- before asking

_UNITS = r"(?:km|kms|kilomet\w*|m|meters?|metres?|mi|miles?|ft|feet|foot|yards?|yd|acres?)"
_DISTANCE = re.compile(rf"\d[\d,.]*\s*{_UNITS}\b", re.I)


def vague_near(question):
    """True when the question says "near" and gives no distance: no number with a unit in the four words after it."""
    for m in re.finditer(r"\bnear\b", question, re.I):
        words = re.findall(r"[\w.,%'-]+", question[m.end() :])[:5]  # four words, and the unit of a number that is the fourth
        if not _DISTANCE.search(" ".join(words)):
            return True
    return False


# Words that carry no meaning for a repeat, and the places every question of the demo names.
_STOP = set(
    "a an the of in on at to for and or is are was were be been it its this that these those with without from by as how what which who whom when where why "
    "do does did have has had there their them they each every any all some many much most more such than then also can could would should will tell me us "
    "show give list whether if into over under per about between across within around near right now one currently exist exists located created long "
    "level levels water stream pecos river basin permian mexico texas county counties loving ward total".split()
)
_SYNONYMS = {
    "patch": "pad", "ground": "pad", "clearing": "pad", "disturbance": "disturb", "disturbed": "disturb", "acreage": "acre",
    "falling": "fall", "declining": "fall", "dropping": "fall", "decreasing": "fall", "far": "distance", "distances": "distance",
    "huc": "watershed", "huc12": "watershed", "hucs": "watershed",
}  # fmt: skip
SIMILAR_CONTAINMENT = 0.6  # the share of the suggestion's words the validated question has...
SIMILAR_JACCARD = 0.45  # ...or the share of the words of both that they have in common
SIMILAR_MIN_SHARED = 3  # either way, at least this many words must be shared


def _stem(word):
    word = _SYNONYMS.get(word, word)
    if word in _SYNONYMS.values():
        return word
    if word.endswith("ies") and len(word) > 4:
        word = word[:-3] + "y"
    elif word.endswith(("ches", "shes", "xes", "sses")):
        word = word[:-2]
    elif word.endswith("s") and not word.endswith(("ss", "us")) and len(word) > 3:
        word = word[:-1]
    for suffix in ("ing", "ed"):
        if word.endswith(suffix) and len(word) - len(suffix) >= 4:
            word = word[: -len(suffix)]
            break
    return _SYNONYMS.get(word, word)


def content_words(text):
    """The words of a question that carry its meaning: lower case, stop words and places out, a light stem, synonyms joined (pad, patch, new ground)."""
    text = re.sub(r"huc[\s-]*\d*", "huc", text.lower())
    text = re.sub(r"new mexico", " ", text)
    words = re.findall(r"[a-z0-9]+", text)
    return {_stem(w) for w in words if w not in _STOP and (len(w) > 1 or w.isdigit())} - {""}


def similarity(a, b):
    """`(shared, containment, jaccard)` of the content words of the question `a` against `b`: containment is the share of `a`'s words that `b` has."""
    wa, wb = content_words(a), content_words(b)
    shared = len(wa & wb)
    return shared, shared / max(1, len(wa)), shared / max(1, len(wa | wb))


def repeat_of(question, validated=None):
    """The id of the validated question this one repeats, by normalised text or by meaning, or None. Of several the closest wins."""
    validated = VALIDATED if validated is None else validated
    best, best_score = None, (0.0, 0.0)
    for qid, text in validated.items():
        if _norm(question) == _norm(text):
            return qid
        shared, containment, jaccard = similarity(question, text)
        if shared >= SIMILAR_MIN_SHARED and (containment >= SIMILAR_CONTAINMENT or jaccard >= SIMILAR_JACCARD) and (containment, jaccard) > best_score:
            best, best_score = qid, (containment, jaccard)
    return best


def figures_in(question, figures=None):
    """The keys of the figures the question asks for: all the words of one group of the figure are in it."""
    text = question.lower()
    return [k for k, groups in (FIGURES if figures is None else figures).items() if any(all(w in text for w in g) for g in groups)]


def shown_verdict(question, answers, figures=None):
    """`keep`, `demote` or `drop` for a step that shows `answers`: a question for a shown figure is dropped, or, when it goes beyond it, kept and ranked last."""
    if not answers or not any(k in answers for k in figures_in(question, figures)):
        return "keep"
    return "demote" if BEYOND.search(question) else "drop"


def prefilter(question, answers=None):
    """Why a suggestion is not asked, or None: `too long`, `vague "near"`, `repeat of q3`, `shows new_pads` (the step's card already shows it)."""
    if len(question) > MAX_LENGTH:
        return "too long"
    if vague_near(question):
        return 'vague "near"'
    qid = repeat_of(question)
    if qid:
        return f"repeat of {qid}"
    if shown_verdict(question, answers) == "drop":
        return "shows " + next(k for k in figures_in(question) if k in answers)
    return None


# -------------------------------------------------------------------------------------------------------------------- reading an answer

Result = namedtuple("Result", "sql columns rows total truncated")  # columns: [(name, type_name)]; rows: lists of text or None
_NUMERIC = {"BYTE", "SHORT", "INT", "INTEGER", "LONG", "BIGINT", "FLOAT", "DOUBLE", "DECIMAL"}
_TEXT = {"STRING", "CHAR", "VARCHAR"}


def results_of(answer):
    """One `Result` per query attachment of the answer (`None` for a statement whose result is missing), in order."""
    out = []
    for a in attachments_of(answer):
        if "query" not in a:
            continue
        sr = (a.get("_result") or {}).get("statement_response")
        if not sr:
            out.append(None)
            continue
        man = sr.get("manifest") or {}
        cols = [(c.get("name", ""), (c.get("type_name") or "").upper()) for c in (man.get("schema") or {}).get("columns", [])]
        rows = (sr.get("result") or {}).get("data_array") or []
        total = man.get("total_row_count")
        out.append(Result((a["query"] or {}).get("query", ""), cols, rows, int(total) if total is not None else len(rows), bool(man.get("truncated"))))
    return out


def _number(v):
    """The float of a value, or None when it is not a number."""
    try:
        x = float(str(v).strip().replace(",", ""))
    except (TypeError, ValueError):
        return None
    return x if math.isfinite(x) else None


def _blank(v):
    return v is None or str(v).strip() == ""


def _zero(v):
    return _blank(v) or _number(v) == 0


def _non_text(r):
    """Indexes of the columns that are not text: the numbers (by type, or by their values when the type is missing)."""
    idx = []
    for i, (_, t) in enumerate(r.columns):
        if t in _NUMERIC or (t not in _TEXT and any(_number(row[i]) is not None for row in r.rows if i < len(row))):
            idx.append(i)
    return idx


def is_clarification(r):
    """One row of one column of text, from a SQL that reads no table (a SELECT of a literal): Genie asking back."""
    sql = re.sub(r"'(?:[^']|'')*'", "''", r.sql)  # the words of the sentence it asks are not a FROM clause
    return len(r.rows) == 1 and len(r.columns) == 1 and len(r.rows[0]) == 1 and _number(r.rows[0][0]) is None and not _blank(r.rows[0][0]) and not re.search(r"\bFROM\b", sql, re.I)


def vet_result(r):
    """The reason a result is dropped (`no rows`, `too many rows`, `mostly empty`, `zero scalar`, `empty`), or None."""
    if r.total == 0 or not r.rows:
        return "no rows"
    if r.total > MAX_ROWS:
        return "too many rows"
    nums = _non_text(r)
    cols = nums or range(len(r.columns))  # a text-only result is empty where every value is
    empty = [all(_zero(row[i]) if nums else _blank(row[i]) for i in cols if i < len(row)) for row in r.rows]
    if len(r.rows) > 1 and sum(empty) > len(r.rows) / 2:
        return "mostly empty"
    if len(r.rows) == 1 and nums and all(_number(r.rows[0][i]) == 0 for i in nums if i < len(r.rows[0])):
        return "zero scalar"
    if len(r.rows) == 1 and empty[0]:
        return "empty"
    return None


def vet_answer(answer):
    """`(reason, result)`: the reason the answer of a follow-up ask is dropped, or None and the result that was kept (the first statement)."""
    if not answer or answer.get("status") != "COMPLETED":
        return "error", None
    results = results_of(answer)
    if not results:
        return "clarification", None  # text only: Genie did not run a query
    r = results[0]
    if r is None:
        return "error", None
    if is_clarification(r):
        return "clarification", r
    why = vet_result(r)
    return why, r


# ------------------------------------------------------------------------------------------------------- where an answer draws on the map
# A Python port of `placesOfResult` of client/src/map/answerPlaces.ts, as far as the role goes: a result draws when one of these roles places a row.
# The ids are known by their shape (the bundle cannot read places.json); tests/test_genie_recommends.py checks every id of places.json against them.

CELL_DEG = 0.04  # cells.ts
_LON, _LAT = ("lon", "lng", "long", "longitude"), ("lat", "latitude")
_BOXES = (("west", "south", "east", "north"), ("xmin", "ymin", "xmax", "ymax"), ("min_lon", "min_lat", "max_lon", "max_lat"))
_GEOMETRY_TYPES = {"GEOMETRY", "GEOGRAPHY"}
_WKT = re.compile(r"^(POINT|MULTIPOINT|LINESTRING|MULTILINESTRING|POLYGON|MULTIPOLYGON)\s*(?:ZM|Z|M)?\s*(\(.*\))\s*$", re.I | re.S)
_GEOJSON = {"Point", "MultiPoint", "LineString", "MultiLineString", "Polygon", "MultiPolygon"}
_PAD, _GAUGE, _HUC12 = re.compile(r"^chg_[a-z0-9_]+_\d+$"), re.compile(r"^USGS-\d+$"), re.compile(r"^13\d{10}$")
_CELL = re.compile(r"^c(-?\d+)_(-?\d+)$")
_LEASES = {"hero", "escarpment", "lease a: basin floor", "lease b: pecos breaks", "lease a", "lease b"}


def _in_range(x, y):
    return x is not None and y is not None and -180 <= x <= 180 and -90 <= y <= 90


def _wkt_points(text):
    """The vertices of a WKT or EWKT text, or None when it is not one of the six simple types or is not well formed."""
    m = _WKT.match(re.sub(r"^SRID=\d+;", "", text.strip(), flags=re.I))
    if not m or not re.fullmatch(r"[\s\d.,()eE+-]+", m.group(2)):
        return None
    depth = 0
    for ch in m.group(2):
        depth += (ch == "(") - (ch == ")")
        if depth < 0:
            return None
    if depth:
        return None
    pts = []
    for chunk in re.split(r"[(),]", m.group(2)):
        if chunk.strip():
            nums = [_number(t) for t in chunk.split()]
            if len(nums) < 2 or None in nums:
                return None
            pts.append((nums[0], nums[1]))
    return pts or None


def _flat(coords):
    if coords and isinstance(coords[0], (int, float)):
        return [(coords[0], coords[1])] if len(coords) >= 2 else []
    return [p for c in coords for p in _flat(c)]


def geometry_points(text):
    """The vertices of a geometry in text (WKT, EWKT or a GeoJSON string), or None."""
    if not isinstance(text, str) or not text.strip():
        return None
    t = text.strip()
    if t.startswith("{"):
        try:
            g = json.loads(t)
        except ValueError:
            return None
        if not (isinstance(g, dict) and g.get("type") in _GEOJSON and isinstance(g.get("coordinates"), list)):
            return None
        pts = _flat(g["coordinates"])
        return pts or None
    return _wkt_points(t)


def _geometry_role(r):
    for i in range(len(r.columns)):
        for row in r.rows:
            pts = geometry_points(row[i]) if i < len(row) else None
            if pts and all(_in_range(x, y) for x, y in pts):
                return "geometry"
    return None


def _col(r, names):
    return next((i for i, (n, _) in enumerate(r.columns) if n.strip().lower() in names), -1)


def _lonlat_role(r):
    x, y = _col(r, _LON), _col(r, _LAT)
    if x < 0 or y < 0:
        return None
    return "lonlat" if any(_in_range(_number(row[x]), _number(row[y])) for row in r.rows) else None


def _box_role(r):
    for names in _BOXES:
        at = [_col(r, (n,)) for n in names]
        if min(at) < 0:
            continue
        for row in r.rows:
            w, s, e, n = (_number(row[i]) for i in at)
            if _in_range(w, s) and _in_range(e, n) and e >= w and n >= s:
                return "box"
    return None


def _cell_role(r):
    for row in r.rows:
        for v in row:
            m = _CELL.match(v.strip()) if isinstance(v, str) else None
            if m and _in_range(int(m[1]) * CELL_DEG, int(m[2]) * CELL_DEG) and _in_range((int(m[1]) + 1) * CELL_DEG, (int(m[2]) + 1) * CELL_DEG):
                return "cell"
    return None


_JOINS = (
    ("pad", lambda v: bool(_PAD.match(v))),
    ("gauge", lambda v: bool(_GAUGE.match(v))),
    ("huc12", lambda v: bool(_HUC12.match(v))),
    ("lease", lambda v: v.lower() in _LEASES),
)


def _join_role(r):
    """The id role whose column has the most rows (the earlier role wins a tie, as in the app)."""
    best, n_best = None, 0
    for role, hit in _JOINS:
        for i in range(len(r.columns)):
            n = sum(1 for row in r.rows if i < len(row) and isinstance(row[i], str) and hit(row[i].strip()))
            if n > n_best:
                best, n_best = role, n
    return best


def role_of(r):
    """The role that places at least one row of a result (`geometry`, `lonlat`, `box`, `cell`, `pad`, `gauge`, `huc12`, `lease`), or None."""
    if r is None or not r.rows:
        return None
    return _geometry_role(r) or _lonlat_role(r) or _box_role(r) or _cell_role(r) or _join_role(r)


def draws_role(answer):
    """The role of the first statement of an answer that places a row, or None."""
    for r in results_of(answer):
        role = role_of(r)
        if role:
            return role
    return None


def rank(vetted):
    """The ones that draw on the map first, then in the order Genie suggested them, those that go beyond a figure the step shows last; at most MAX_KEPT."""
    return sorted(vetted, key=lambda v: (v.get("demoted", False), not v["draws"]))[:MAX_KEPT]


# ---------------------------------------------------------------------------------------------------------------------- the Genie space


class RestGenie:
    """Asks a Genie space through the REST API of the workspace client `w`. Every ask is a new conversation, which it remembers to delete at the end.

    `ask(content)` returns `{"status", "seconds", "conversation_id", "error", "message"}`; `message["attachments"]` are those of the API, and each
    query attachment carries its result as `_result` (the body of the query-result call). Tests replace this class by a fake with the same two methods.
    """

    def __init__(self, w, space_id, sleep=time.sleep, clock=time.monotonic, poll_s=POLL_S, timeout_s=TIMEOUT_S):
        self.w, self.space_id, self.sleep, self.clock, self.poll_s, self.timeout_s = w, space_id, sleep, clock, poll_s, timeout_s
        self.created = []

    def _do(self, method, path, body=None):
        return self.w.api_client.do(method, f"{SPACES}/{self.space_id}{path}", body=body) or {}

    def ask(self, content):
        t0 = self.clock()
        started = self._do("POST", "/start-conversation", {"content": content})
        cid, mid = started.get("conversation_id"), started.get("message_id")
        if cid:
            self.created.append(cid)
        if not (cid and mid):
            return {"status": "FAILED", "seconds": round(self.clock() - t0, 1), "conversation_id": cid, "error": "no conversation was started", "message": {}}
        base = f"/conversations/{cid}/messages/{mid}"
        while True:
            msg = self._do("GET", base)
            status = msg.get("status")
            if status in DONE:
                break
            if self.clock() - t0 > self.timeout_s:
                return {"status": "TIMEOUT", "seconds": round(self.clock() - t0, 1), "conversation_id": cid, "error": f"no answer in {self.timeout_s} s", "message": msg}
            self.sleep(self.poll_s)
        error = None
        if status == "COMPLETED":
            for a in msg.get("attachments") or []:
                if "query" in a and a.get("attachment_id"):
                    try:
                        a["_result"] = self._do("GET", f"{base}/attachments/{a['attachment_id']}/query-result")
                    except Exception as exc:  # noqa: BLE001 - the answer is then an error, not a crash
                        a["_result_error"] = _err(exc)
        else:
            error = str(msg.get("error") or status)
        return {"status": status, "seconds": round(self.clock() - t0, 1), "conversation_id": cid, "error": error, "message": msg}

    def cleanup(self):
        """Delete the conversations this object made, and only those. Best effort: an error is swallowed. Returns how many were deleted."""
        n = 0
        for cid in self.created:
            try:
                self._do("DELETE", f"/conversations/{cid}")
                n += 1
            except Exception:  # noqa: BLE001 - a conversation left behind is harmless
                pass
        self.created = []
        return n


def _err(exc):
    first = (str(exc).splitlines() or [""])[0][:300]
    return f"{type(exc).__name__}: {first}" if first else type(exc).__name__


def find_space_id(w, cfg):
    """The space of `cfg` (`genie_space_id`), else the one called `Strata screening - <schema>`. Raises when there is none."""
    want = cfg.get("genie_space_id")
    if want:
        return want
    title = f"Strata screening - {cfg['schema']}"
    token = None
    while True:
        page = w.api_client.do("GET", SPACES, query={"page_size": 100, **({"page_token": token} if token else {})}) or {}
        for s in page.get("spaces", []):
            if s.get("title") == title:
                return s["space_id"]
        token = page.get("next_page_token")
        if not token:
            raise RuntimeError(f"no space {title!r}")


# ------------------------------------------------------------------------------------------------------------------------ one step


def _iso(now):
    return now().astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def vet_step(api, step_id, step, pace=lambda: None, now=lambda: datetime.now(timezone.utc)):
    """Ask for the suggestions of one step and vet them. Returns `(entry, error, asks, seconds)`.

    `entry` is the record of the step in the JSON file, or None when nothing was learned (an `error` says why: the space could not be asked, or it
    suggested nothing). `pace()` is called before every ask. At most two recommendation asks and MAX_ASKED follow-ups."""
    prompt = recommend_prompt(step["titles"], step["area"])
    asked_at = _iso(now)
    suggestions, asks, seconds = [], 0, 0.0
    alt = recommend_alt_prompt(step["titles"], step["area"])
    for words in (prompt, alt, alt):  # asked again, in other words, while fewer than MIN_SUGGESTIONS come back
        pace()
        try:
            answer = api.ask(words)
        except Exception as exc:  # noqa: BLE001
            return None, f"the space could not be asked: {_err(exc)}", asks, seconds
        asks += 1
        seconds += float(answer.get("seconds") or 0)
        if answer.get("status") != "COMPLETED":
            return None, f"the space could not be asked: {answer.get('error') or answer.get('status')}", asks, seconds
        seen = {_norm(q) for q in suggestions}
        # In the app's names, before anything is checked or asked: what is stored, asked and timed is what the chip will say.
        suggestions += [q for q in map(clean_question, suggestions_of(answer)) if _norm(q) not in seen and not seen.add(_norm(q))]
        if len(suggestions) >= MIN_SUGGESTIONS:
            break
    if not suggestions:
        return None, "Genie returned no suggestions", asks, seconds

    vetted, dropped = [], []
    for q in suggestions[:MAX_ASKED]:
        why = prefilter(q, step.get("answers"))
        if why:
            dropped.append({"question": q, "reason": why})
            continue
        pace()
        try:
            answer = api.ask(q)
        except Exception as exc:  # noqa: BLE001
            dropped.append({"question": q, "reason": "error"})
            asks += 1
            continue
        asks += 1
        seconds += float(answer.get("seconds") or 0)
        why, result = vet_answer(answer)
        if why:
            dropped.append({"question": q, "reason": why})
            continue
        role = draws_role(answer)
        vetted.append(
            {
                "question": q,
                "seconds": round(float(answer.get("seconds") or 0), 1),
                "rows": result.total,
                "draws": role is not None,
                "role": role,
                "demoted": shown_verdict(q, step.get("answers")) == "demote",
            }
        )
    entry = {
        "prompt": prompt,
        "layers": list(step["layers"]),
        "titles": list(step["titles"]),
        "area": step["area"],
        "answers": list(step.get("answers") or []),
        "asked_at": asked_at,
        "suggested": len(suggestions),
        "vetted": rank(vetted),
        "dropped": dropped,
    }
    return entry, None, asks, seconds


def step_check(step_id, entry, error):
    """The pre-show row of a step: green with the count, amber with the reason. Never red."""
    name = f"genie_recommends {step_id}"
    if error:
        return Check(name, "warn", error)
    vetted = entry["vetted"]
    if not vetted:
        why = Counter(d["reason"] for d in entry["dropped"])
        return Check(name, "warn", "none passed: " + ", ".join(f"{n} {r}" for r, n in why.items()))
    p50 = int(statistics.median(v["seconds"] for v in vetted) + 0.5)  # half up
    return Check(name, "ok", f"{len(vetted)} vetted ({sum(v['draws'] for v in vetted)} draw), p50 {p50} s")


# ----------------------------------------------------------------------------------------------------------------------- the file


class FileStore:
    """Reads and writes the JSON file. The write is atomic: a temp file beside it, then a rename (the job sees /Volumes as a FUSE path)."""

    def read(self, path):
        try:
            with open(path, encoding="utf-8") as f:
                return json.load(f)
        except (OSError, ValueError):
            return None

    def write(self, path, doc):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = f"{path}.tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(doc, f, indent=1)
        os.replace(tmp, path)


def recommends_path(cfg):
    return f"/Volumes/{cfg['catalog']}/{cfg['schema']}/{cfg['volume']}/genie/recommends.json"


def merged(old, space_id, steps, now):
    """The document to write: the steps of the earlier file stay unless this run has them, and unless the file is of another space."""
    kept = old.get("steps", {}) if isinstance(old, dict) and old.get("version") == VERSION and old.get("space_id") == space_id else {}
    return {"version": VERSION, "generated_at": _iso(now), "space_id": space_id, "steps": {**kept, **steps}}


# ------------------------------------------------------------------------------------------------------------------------- the check


def run_recommends(w, cfg, steps=None, api=None, store=None, sleep=time.sleep, pause_s=PAUSE_S, now=lambda: datetime.now(timezone.utc), config=None):
    """The pre-show rows of Genie recommends: one per step, then a summary. It never raises and never returns a red row.

    `steps`: the step ids to run (default `cfg["recommend_steps"]`, a comma list, or all of `RECOMMEND_STEPS`). `api` is the Genie space (default:
    `RestGenie` over `w`); `store` reads and writes the file; `sleep` and `pause_s` pace the asks; `config` replaces `RECOMMEND_STEPS`."""
    config = RECOMMEND_STEPS if config is None else config
    if steps is None:
        steps = [s.strip() for s in str(cfg.get("recommend_steps") or "").split(",") if s.strip()] or list(config)
    store = store or FileStore()
    path = recommends_path(cfg)
    rows, entries, asks, seconds = [], {}, 0, 0.0
    try:
        space_id = cfg.get("genie_space_id") or ""
        if api is None:
            space_id = find_space_id(w, cfg)
            api = RestGenie(w, space_id, sleep=sleep)
        started = []

        def pace():
            if started:
                sleep(pause_s)
            started.append(1)

        for sid in steps:
            try:
                entry, error, n, secs = vet_step(api, sid, config[sid], pace=pace, now=now)
            except Exception as exc:  # noqa: BLE001 - one step must not hide the others
                entry, error, n, secs = None, f"the space could not be asked: {_err(exc)}", 0, 0.0
            asks, seconds = asks + n, seconds + secs
            if entry:
                entries[sid] = entry
            rows.append(step_check(sid, entry, error))
        if entries:
            try:
                store.write(path, merged(store.read(path), space_id, entries, now))
                rows.append(Check("genie_recommends", "ok", f"{asks} asks, {int(round(seconds))} s, written to {path}"))
            except Exception as exc:  # noqa: BLE001
                rows.append(Check("genie_recommends", "warn", f"{asks} asks, {int(round(seconds))} s, could not write {path}: {_err(exc)}"))
        else:
            rows.append(Check("genie_recommends", "warn", f"{asks} asks, {int(round(seconds))} s, nothing to write: the app keeps its own suggestions"))
    except Exception as exc:  # noqa: BLE001 - the feature is optional
        why = f"the space could not be asked: {_err(exc)}"
        rows = [Check(f"genie_recommends {sid}", "warn", why) for sid in steps] + [Check("genie_recommends", "warn", f"nothing written: {why}")]
    finally:
        if api is not None and not cfg.get("genie_keep_conversations"):
            api.cleanup()  # best effort: only the conversations the api made
    return rows
