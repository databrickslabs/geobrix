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
* The vetting accumulates: the questions the earlier file kept are asked again first (one ask each) and kept when they still pass every rule, with their seconds
  and rows updated (`carried`); a question that failed once is asked once more and leaves the step's history when it fails again. The `history` of a step (the last
  6 distinct questions that passed, with `last_passed` and `pass_count`) is extra to the file the app reads. Survivors a step had no asks for are asked in a second
  pass with the asks and the time left over.
* The kept ones are ranked: those that draw on the map first (the roles of the app's `answerPlaces.ts`), then in the order Genie suggested. Where none of the first
  two kept draws, up to two more survivors are asked for one that does.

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
MAX_KEPT = 2  # per step: the best two of what passed in the run, carried or new
SEEK_MAX = 3  # while none draws, the survivors are asked until this many have passed (the best MAX_KEPT are kept)
HISTORY_MAX = 6  # the distinct questions a step remembers: those that passed last
HISTORY_FAILS = 2  # a question that fails this many runs in a row leaves the history
MIN_KEPT = 2  # the survivors of a step are asked until this many are kept
STEP_FLOOR = 4  # asks every step may make before the others share what is left: up to 2 recommendation asks and 2 asks of suggestions
DRAW_EXTRA = 2  # asks beyond MIN_KEPT, made while none of the kept questions draws on the map
MAX_PROMPTS = 3  # recommendation asks per step: the steered wording, then two others
ENOUGH = 3  # the recommendation is not asked again once this many suggestions have passed the checks that need no ask
FIRST_STEP = "agent-genie"  # vetted before the others: the budget must reach it
MAX_CALLS = 30  # Genie calls in the whole pre-show vetting...
MAX_SECONDS = 600  # ...and the seconds it may take (10 min)
STEER_ASKED = 4  # the most chips named to Genie as questions the app already asks
MAX_ROWS = 500
MAX_LENGTH = 200
PAUSE_S = 3.0  # between two asks, so the space is not hammered
POLL_S = 1.5
TIMEOUT_S = 240
MIN_TIMEOUT_S = 45  # an ask is given at least this long, whatever time its step has left
SPACES = "/api/2.0/genie/spaces"
DONE = ("COMPLETED", "FAILED", "CANCELLED")

# The map steps that get recommendations, in the order they are vetted: the Genie step first (it is the step the show opens the dock on, and the one the budget
# must reach), then the others. Step id -> the layer keys of the step (acts.yaml), the titles of their legends (LAYER_LABELS of layers.ts) and
# the area the prompt names. An area never says "near": Genie answers a question that says it with a question back.
RECOMMEND_STEPS = {
    "agent-genie": {
        "layers": ["relief_basin", "leases", "wells_dim", "pipelines"],
        "titles": ["Shaded relief of the basin", "The two leases", "Wells of the basin", "Pipelines"],
        "area": "the Permian Basin",
        "answers": [],
        "full": True,  # the Genie step offers every question: it shows everything
    },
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
        "lease": "hero",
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
        "lease": "hero",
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
    "note": "The names the app shows for the ids the data uses, so a question Genie suggests reads as the app does. Read by the client (client/src/agent/aliases.ts) and copied into the pre-show vetting (notebooks/strata/lakeflow/verify/genie_recommends.py, ALIASES), which a test keeps equal. A rule's `find` is a case-insensitive regular expression that both Python and JavaScript read, with no capture groups; its match becomes `to`. A bare id is rewritten only beside the word for a lease or an area, so `hero` and `escarpment` stay as they are anywhere else. The long labels of the switch (`Lease A: basin floor`) are the short names too.",
    "leases": {"hero": "Lease A", "escarpment": "Lease B"},
    "area": "the Loving and Ward screening area",
    "rules": [
        {"find": "\\bLease A\\s*\\(\\s*hero\\s*\\)", "to": "Lease A"},
        {"find": "\\bLease B\\s*\\(\\s*escarpment\\s*\\)", "to": "Lease B"},
        {"find": "\\b(?:the\\s+)?(?:[\"']?hero[\"']?\\s+(?:lease|AOI|area)(?:\\s+area)?|lease\\s+[\"']?hero[\"']?)\\b", "to": "Lease A"},
        {"find": "\\b(?:the\\s+)?(?:[\"']?escarpment[\"']?\\s+(?:lease|AOI|area)(?:\\s+area)?|lease\\s+[\"']?escarpment[\"']?)\\b", "to": "Lease B"},
        {"find": "\\b(?:the\\s+)?AOI[-_]S\\b(?:\\s+area)?", "to": "the Loving and Ward screening area"},
        {"find": "\\b(?:the\\s+)?Lease A\\s*:\\s*basin floor\\b(?:\\s+area)?", "to": "Lease A"},
        {"find": "\\b(?:the\\s+)?Lease B\\s*:\\s*Pecos breaks\\b(?:\\s+area)?", "to": "Lease B"},
    ],
}  # fmt: skip
# What a question is about, by the layer family it names (a copy of content/subjects.json, which the client reads too; a test compares this with the file).
SUBJECTS = {
    "note": "What a question is about, by the layer family it names: the words a question uses for each layer's subject (lower case, matched as substrings, like answers.yaml). A suggested question must name a subject the step shows (or a lease or area it shows), and must not name a place the step does not show. Read by the client (client/src/agent/fit.ts) and copied into the pre-show vetting (notebooks/strata/lakeflow/verify/genie_recommends.py, SUBJECTS), which a test keeps equal. `names` is how a prompt calls each subject. `draws` is, for the subjects whose answers a map can draw, how a prompt asks for a question that lists them (in the order a prompt prefers: the first of the subjects a step shows). `families` is the map of a layer that stands for another in the questions' tags (questions.ts reads it). `only_where_shown` are subjects that are places or kinds of object that a map either draws or does not: a question that names one the map does not draw is off the map. `time.vague` is a case-insensitive regular expression with no capture groups for a time phrase that means nothing on the map; `time.to` replaces it where the question is about new ground, and the question is dropped otherwise.",
    "families": {
        "relief_basin": "relief",
        "relief_aoi_s": "relief",
        "terrain": "relief",
        "hillshade": "relief",
        "slope_aoi_s": "slope",
        "change_aoi_s": "change",
        "imagery_aoi_s": "imagery",
        "naip2012": "imagery",
        "lease_wells": "wells",
        "wells_dim": "wells",
        "pipelines_dim": "pipelines",
        "scale_change": "counties"
    },
    "words": {
        "change": [
            "new ground",
            "new pad",
            "pads",
            "disturb",
            "cleared",
            "clearing",
            "patch"
        ],
        "wells": [
            "well"
        ],
        "pipelines": [
            "pipeline"
        ],
        "roads": [
            "road"
        ],
        "slope": [
            "slope",
            "steep"
        ],
        "relief": [
            "relief",
            "elevation",
            "terrain",
            "hillshade",
            "contour"
        ],
        "imagery": [
            "imagery",
            "aerial",
            "photo",
            "naip",
            "infrared",
            "ndvi",
            "vegetation",
            "true colo",
            "flight"
        ],
        "gauges": [
            "gauge",
            "reading"
        ],
        "watersheds": [
            "watershed",
            "huc"
        ],
        "surface": [
            "public land",
            "public and trust",
            "trust land",
            "blm",
            "federal",
            "landowner",
            "land owner",
            "university lands"
        ],
        "emit": [
            "methane",
            "plume",
            "emit"
        ],
        "viewshed": [
            "viewshed",
            "visible",
            "line of sight"
        ],
        "screening": [
            "cell",
            "asset class"
        ],
        "counties": [
            "loving",
            " ward",
            "county",
            "counties",
            "screening area"
        ],
        "lease_a": [
            "lease a"
        ],
        "lease_b": [
            "lease b"
        ]
    },
    "names": {
        "change": "new ground",
        "wells": "wells",
        "pipelines": "pipelines",
        "roads": "roads",
        "slope": "slope",
        "relief": "relief and elevation",
        "imagery": "imagery",
        "gauges": "stream gauges",
        "watersheds": "watersheds",
        "surface": "public land",
        "emit": "methane plumes",
        "viewshed": "the viewshed",
        "screening": "screened cells",
        "counties": "Loving and Ward counties",
        "lease_a": "Lease A",
        "lease_b": "Lease B"
    },
    "draws": {
        "screening": "which lease-sized cells",
        "change": "which pads",
        "wells": "list the wells with their locations",
        "gauges": "which stream gauges",
        "watersheds": "which watersheds"
    },
    "only_where_shown": [
        "screening",
        "lease_a",
        "lease_b"
    ],
    "leases": {
        "hero": "lease_a",
        "escarpment": "lease_b"
    },
    "time": {
        "vague": "\\b(?:since|after|before|from|until|as of)\\s+(?:the\\s+)?(?:last|latest|previous|prior|most recent|first|earlier|older|newer|recent|current)\\s+(?:[\\w-]+\\s+){0,2}(?:flight|survey|image|imagery|photo|pass|capture|acquisition|update|run|year|period|date|naip)\\b|\\b(?:in|over|during|within)\\s+the\\s+(?:last|past|previous)\\s+(?:\\w+\\s+)?(?:years?|decades?)\\b",
        "to": "since 2012"
    }
}  # fmt: skip

# The chip and the tags of the validated questions (`label`, `layers`, `requires` and `figures` of content/explainers.yaml): a copy, which a test compares with the file.
VALIDATED_TAGS = {
    "q1": {
        "label": "2 km circle at a gauge",
        "layers": [
            "gauges",
            "slope",
            "relief"
        ],
        "requires": [
            "gauges"
        ],
        "figures": [
            "gauge_circle_stats"
        ]
    },
    "q2": {
        "label": "Lease A against Lease B",
        "layers": [
            "leases",
            "relief",
            "slope"
        ],
        "requires": [
            "leases"
        ],
        "figures": [
            "mean_slope",
            "disturbed_acres",
            "elevation_range"
        ]
    },
    "q3": {
        "label": "New ground, no well yet",
        "layers": [
            "change",
            "wells",
            "pipelines"
        ],
        "requires": [
            "change"
        ],
        "figures": [
            "pads_without_well",
            "pad_pipeline_distance"
        ]
    },
    "q4": {
        "label": "Follow-up: farthest pad",
        "layers": [
            "change",
            "pipelines",
            "slope"
        ],
        "requires": [
            "change"
        ],
        "figures": [
            "pad_box_stats"
        ]
    },
    "q5": {
        "label": "Steep wells, falling gauges",
        "layers": [
            "wells",
            "slope",
            "watersheds",
            "gauges"
        ],
        "requires": [
            "gauges",
            "watersheds"
        ],
        "figures": [
            "steep_wells_by_watershed"
        ]
    },
    "q6": {
        "label": "Trust land against federal",
        "layers": [
            "surface",
            "wells"
        ],
        "requires": [
            "surface"
        ],
        "figures": [
            "trust_land_wells"
        ]
    },
    "q7": {
        "label": "Near a pipeline, far from roads",
        "layers": [
            "wells",
            "pipelines",
            "roads"
        ],
        "requires": [
            "wells",
            "pipelines"
        ],
        "figures": [
            "wells_near_pipeline_far_from_roads"
        ]
    },
    "q8": {
        "label": "Falling gauges",
        "layers": [
            "gauges",
            "watersheds"
        ],
        "requires": [
            "gauges"
        ],
        "figures": [
            "falling_gauges"
        ]
    },
    "q9": {
        "label": "Public land by pipelines",
        "layers": [
            "surface",
            "pipelines",
            "wells"
        ],
        "requires": [
            "surface",
            "pipelines"
        ],
        "figures": [
            "public_land_by_pipeline"
        ]
    },
    "q10": {
        "label": "Ten highest wells",
        "layers": [
            "wells",
            "watersheds",
            "relief"
        ],
        "requires": [
            "wells"
        ],
        "figures": [
            "highest_wells"
        ]
    },
    "q11": {
        "label": "Raster files we hold",
        "layers": [
            "imagery",
            "relief",
            "slope"
        ],
        "requires": [
            "imagery"
        ],
        "figures": [
            "raster_registry"
        ]
    },
    "q12": {
        "label": "Best cells in Loving and Ward",
        "layers": [
            "screening",
            "counties"
        ],
        "requires": [
            "screening"
        ],
        "figures": [
            "best_cells"
        ]
    }
}  # fmt: skip
LEASE_CONTENTS = ("lease_wells", "pipelines", "change")  # a step about a lease also draws what the lease holds (LEASE_CONTENTS of layers.ts)
PLACE_TAGS = ("lease_a", "lease_b", "counties")  # what a question names where it is: they are not what it is about
_PLACE_LABELS = {"screening": "cells", "lease_a": "Lease A", "lease_b": "Lease B"}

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


# ------------------------------------------------------------------------------------------------------------ what a map shows, and what a question is about


def tag_of(layer):
    """The family a layer stands for in the questions' tags (the basin's relief is the relief, a lease's wells are the wells)."""
    return SUBJECTS["families"].get(layer, layer)


def subjects_in(text):
    """The tags of the layers a question is about: those with a word in it."""
    t = text.lower()
    return {tag for tag, words in SUBJECTS["words"].items() if any(w in t for w in words)}


def shown_tags(step):
    """What a step shows: the families of the layers it draws, the lease's contents and the lease itself for a step about a lease, both leases where it draws them
    (`leases`). The Genie step is the full menu: everything."""
    if step.get("full"):
        return set(SUBJECTS["words"])
    layers = list(step["layers"])
    lease = step.get("lease")
    if lease:
        layers += [c for c in LEASE_CONTENTS if c not in layers]
    tags = {tag_of(layer) for layer in layers}
    if "leases" in layers:
        tags |= {"lease_a", "lease_b"}
    if lease:
        tags.add(SUBJECTS["leases"][lease])
    return tags


def off_map(question, step):
    """Why a question is not about this map, or None: it names a place or a kind of object the map does not draw (the cells of the screening, a lease it does not
    show), or nothing the map shows."""
    shown, mentioned = shown_tags(step), subjects_in(question)
    off = sorted(t for t in mentioned if t in SUBJECTS["only_where_shown"] and t not in shown)
    if off:
        return f"names {_PLACE_LABELS[off[0]]}, which this map does not show"
    if not mentioned & shown:
        return "names nothing this map shows"
    return None


def meaning_repeat(question):
    """The id of the validated question this one repeats by what it is about, or None: it asks for a figure of that question (`figures`), or it names the
    subjects of that question's table family (exactly its `layers`, at least two, which include all its `requires`). Places are not subjects."""
    asked = set(figures_in(question))
    for qid, t in VALIDATED_TAGS.items():
        if asked & set(t["figures"]):
            return qid
    about = subjects_in(question) - set(PLACE_TAGS)
    for qid, t in VALIDATED_TAGS.items():
        if about == set(t["layers"]) and len(about) >= 2 and set(t["requires"]) <= about:
            return qid
    return None


def anchor_time(question):
    """`(question, None)` with a time phrase that means nothing on the map (since the last flight, in the last five years) made `since 2012` when the question is
    about new ground (the change is 2012 to 2024), else `(None, why)`. A question with a year, or with no time phrase, comes back as it was."""
    vague = re.compile(SUBJECTS["time"]["vague"], re.I)
    if not vague.search(question):
        return question, None
    if "change" in subjects_in(question):
        return vague.sub(SUBJECTS["time"]["to"], question), None
    return None, "time phrase means nothing on the map"


_RANKY = re.compile(r"\b(?:which|top|highest|lowest|rank\w*)\b", re.I)
_SINGLE = re.compile(
    r"\b(?:which|what)\s+(?:is|was)\s+the\b|\b(?:which|what)\s+(?:[\w-]+\s+){1,4}?(?:has|holds|owns|contains|is)\s+the\b|\bthe\s+(?:single|one|only)\b|\btop\s+(?:one|1)\b", re.I
)


def suspect_rank(question, rows):
    """A question that ranks (which, top, highest, lowest) and got one row, when it did not ask for `the` single one: the answer is not a ranking."""
    return rows == 1 and bool(_RANKY.search(question)) and not _SINGLE.search(question)


def _same_question(a, b):
    shared, _, jaccard = similarity(a, b)
    return _norm(a) == _norm(b) or (shared >= SIMILAR_MIN_SHARED and jaccard >= 0.8)


def dedupe_across(entries, config):
    """One question in at most one step's vetted set: the step whose layers it fits best (most of its subjects shown there; the Genie step, which shows all, only
    on a tie in favour of the specific step, then the earlier step). The others keep it as dropped (`better fit on <step>`). `entries` is changed."""
    order = list(entries)
    groups = []
    for sid in order:
        for v in entries[sid]["vetted"]:
            for g in groups:
                if _same_question(v["question"], g[0][1]["question"]):
                    g.append((sid, v))
                    break
            else:
                groups.append([(sid, v)])
    for g in groups:
        if len(g) < 2:
            continue

        def fit(c):
            step = config[c[0]]
            return (len(subjects_in(c[1]["question"]) & shown_tags(step)), not step.get("full"), -order.index(c[0]))

        best = max(g, key=fit)
        for sid, v in g:
            if v is not best[1]:
                entries[sid]["vetted"].remove(v)
                entries[sid]["dropped"].append({"question": v["question"], "reason": f"better fit on {best[0]}"})


# ------------------------------------------------------------------------------------------------------------ the prompt and the suggestions


def join_titles(titles):
    """`A`, `A and B`, `A, B and C`."""
    titles = list(titles)
    return titles[0] if len(titles) == 1 else f"{', '.join(titles[:-1])} and {titles[-1]}"


def _drawn(step):
    """The families of the layers a step draws, a lease's contents included: what a curated question's tags are matched with."""
    layers = list(step["layers"])
    if step.get("lease"):
        layers += [c for c in LEASE_CONTENTS if c not in layers]
    return {tag_of(layer) for layer in layers}


def _no_near(text):
    """Genie answers a question that says `near` with a question back: it is not said to it, even in the name of a chip."""
    return re.sub(r"\bnear\b", lambda m: "close to" if m.group(0)[0] == "n" else "Close to", text, flags=re.I)


def steer_of(step):
    """What the prompt tells Genie about a map: `subjects` (what it must be about, none on the Genie step, which offers everything), `lease` (the name of
    the step's lease), `asked` (the chips of the app that fit the map, as their short labels, at most STEER_ASKED), `shown` (the figures its card shows) and
    `draws` (an example of a question whose answer lists places the map can draw, for the first subject of `SUBJECTS["draws"]` the step shows)."""
    answers = list(step.get("answers") or [])
    full = bool(step.get("full"))
    drawn = _drawn(step)
    asked = []
    for t in VALIDATED_TAGS.values():
        fits = full or all(tag in drawn for tag in (t["requires"] or t["layers"]))
        if fits and not (answers and t["figures"] and all(f in answers for f in t["figures"])):
            asked.append(_no_near(t["label"]))
    shown = shown_tags(step)
    names = SUBJECTS["names"]
    return {
        "subjects": [] if full else [names[tag] for tag in SUBJECTS["words"] if tag in shown and tag not in PLACE_TAGS],
        "lease": names[SUBJECTS["leases"][step["lease"]]] if step.get("lease") else None,
        "asked": asked[:STEER_ASKED],
        "shown": [k.replace("_", " ") for k in answers],
        "draws": next((example for tag, example in SUBJECTS["draws"].items() if tag in shown), None),
    }


def steer_text(steer):
    """The sentences that steer Genie to questions the app does not already ask, and to answers the map can draw (the app's `recommends.ts` says the same words):
    what the questions must be about, the chips it asks already, the figures the map shows, and the preference for answers that list places."""
    if not steer:
        return ""
    out = ""
    if steer["subjects"]:
        out += f" Every question must be about {join_titles(steer['subjects'])}" + (f", on {steer['lease']}" if steer["lease"] else "") + "."
    if steer["asked"]:
        out += " Don't suggest these, the app already asks them: " + "; ".join(steer["asked"]) + "."
    if steer["shown"]:
        out += " Don't ask for these, the map shows them: " + "; ".join(steer["shown"]) + "."
    # The answers the map can draw are those that list places (a name with a location, a pad, a cell), so the ask says to prefer them.
    return out + " Prefer answers listing mappable places" + (f', like "{steer["draws"]}"' if steer.get("draws") else "") + "."


MAX_PROMPT_WORDS = 120  # an ask for ideas is short: the chips it names as questions to leave out give way before the rest


def _within(build, steer):
    """`build(steer)` with the last of the chips it names left out, one at a time, until it is within MAX_PROMPT_WORDS (at least one chip stays)."""
    text = build(steer)
    while steer and len(steer["asked"]) > 1 and len(text.split()) > MAX_PROMPT_WORDS:
        steer = {**steer, "asked": steer["asked"][:-1]}
        text = build(steer)
    return text


def recommend_prompt(titles, area, steer=None):
    return _within(
        lambda st: f"This map shows {join_titles(titles)} over {area}. "
        "Suggest three specific questions, naming places or numbers, each answerable with one query." + steer_text(st) + _names_ask(titles, area),
        steer,
    )


def recommend_alt_prompt(titles, area, steer=None):
    """The same ask in other words: Genie suggests nothing to some wordings of it on a map of rasters, and something to this one (the app asks it the same way)."""
    return _within(
        lambda st: f"This map shows {join_titles(titles)} over {area}. "
        "What are three specific data questions I could ask about it, naming places or numbers, that you can each answer with one query?" + steer_text(st) + _names_ask(titles, area),
        steer,
    )


def recommend_more_prompt(titles, area, steer=None):
    """The third ask: other questions than the two before."""
    return _within(
        lambda st: f"This map shows {join_titles(titles)} over {area}. "
        "Suggest three different questions than before, naming places or numbers, each answerable with one query." + steer_text(st) + _names_ask(titles, area),
        steer,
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


def same_meaning(a, b):
    """Whether two questions repeat each other by their words (the rule of `repeat_of`, read in both directions: the shorter is contained in the longer)."""
    return bool(repeat_of(a, {"b": b}) or repeat_of(b, {"a": a}))


def figures_in(question, figures=None):
    """The keys of the figures the question asks for: all the words of one group of the figure are in it."""
    text = question.lower()
    return [k for k, groups in (FIGURES if figures is None else figures).items() if any(all(w in text for w in g) for g in groups)]


def shown_verdict(question, answers, figures=None):
    """`keep`, `demote` or `drop` for a step that shows `answers`: a question for a shown figure is dropped, or, when it goes beyond it, kept and ranked last."""
    if not answers or not any(k in answers for k in figures_in(question, figures)):
        return "keep"
    return "demote" if BEYOND.search(question) else "drop"


def prefilter(question, answers=None, step=None):
    """Why a suggestion is not asked, or None: `too long`, `vague "near"`, `names Lease A, which this map does not show` (with a `step`), `repeat of q3` (by text,
    by meaning or by figure), `shows new_pads` (the step's card already shows it)."""
    if len(question) > MAX_LENGTH:
        return "too long"
    if vague_near(question):
        return 'vague "near"'
    if step is not None:
        why = off_map(question, step)
        if why:
            return why
    qid = repeat_of(question) or meaning_repeat(question)
    if qid:
        return f"repeat of {qid}"
    if shown_verdict(question, answers) == "drop":
        return "shows " + next(k for k in figures_in(question) if k in answers)
    return None


def screen(question, step):
    """`(question, why)` for a suggestion before it is asked: the question with its time phrase fixed (`since 2012`, for new ground), and why it is not asked, or None."""
    fixed, why = anchor_time(question)  # a time phrase that means nothing on the map is `since 2012` for new ground, else the question is dropped
    if fixed is None:
        return question, why
    return fixed, prefilter(fixed, step.get("answers"), step)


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
    """The ones that draw on the map first, then in the order they passed (carried ones before new ones), those that go beyond a figure the step shows last; at most MAX_KEPT."""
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


BUDGET_SPENT = f"the pre-show's budget is spent ({MAX_CALLS} asks, {MAX_SECONDS // 60} min)"


def _ask_question(api, q, step, pace):
    """Ask `q` once and vet the answer. Returns `(item, reason, seconds)`: the item of the vetted set when it passes every rule on the answer, else the reason it does not."""
    pace()
    try:
        answer = api.ask(q)
    except Exception:  # noqa: BLE001
        return None, "error", 0.0
    seconds = float(answer.get("seconds") or 0)
    why, result = vet_answer(answer)
    if not why and suspect_rank(q, result.total):
        why = "rank question with 1 row"
    if why:
        return None, why, seconds
    role = draws_role(answer)
    return {
        "question": q,
        "seconds": round(seconds, 1),
        "rows": result.total,
        "draws": role is not None,
        "role": role,
        "demoted": shown_verdict(q, step.get("answers")) == "demote",
        "carried": False,
    }, None, seconds


def _add_passed(vetted, dropped, item):
    """Put a question that passed among those that passed. The same question in other words, within the step: the one that draws is kept, else the one with more rows."""
    twin = next((v for v in vetted if same_meaning(item["question"], v["question"])), None)
    if twin is not None:
        if (item["draws"], item["rows"]) <= (twin["draws"], twin["rows"]):
            dropped.append({"question": item["question"], "reason": "repeat of kept question"})
            return
        vetted.remove(twin)
        dropped.append({"question": twin["question"], "reason": "repeat of kept question"})
    vetted.append(item)


def _ask_survivors(api, survivors, step, vetted, dropped, can_ask, pace, tally):
    """Ask the survivors in order until MIN_KEPT have passed; while none that passed draws on the map, up to DRAW_EXTRA more are asked for one that does. Returns those not
    asked. `tally` counts `asks`, `seconds` and `extra`."""
    left = []
    for q in survivors:
        seeking = len(vetted) >= MIN_KEPT and len(vetted) < SEEK_MAX and tally["extra"] < DRAW_EXTRA and not any(v["draws"] for v in vetted)
        if (len(vetted) >= MIN_KEPT and not seeking) or not can_ask():
            left.append(q)
            continue
        tally["extra"] += seeking
        item, why, secs = _ask_question(api, q, step, pace)
        tally["asks"] += 1
        tally["seconds"] += secs
        if why:
            dropped.append({"question": q, "reason": why})
        else:
            _add_passed(vetted, dropped, item)
    return left


def _history_of(prev_history, passed, failed, asked_at):
    """The step's history after a run: the questions that passed (all of them, carried or new) with `last_passed`, `pass_count` and their latest seconds, rows and place;
    a question that failed has one more failure in a row and leaves at HISTORY_FAILS. The last HISTORY_MAX distinct questions that passed are kept."""
    by = {_norm(h["question"]): dict(h) for h in prev_history}
    for v in passed:
        h = by.get(_norm(v["question"]), {"question": v["question"], "pass_count": 0})
        by[_norm(v["question"])] = {**h, "last_passed": asked_at, "pass_count": h.get("pass_count", 0) + 1, "fails": 0, "seconds": v["seconds"], "rows": v["rows"], "draws": v["draws"], "role": v["role"]}
    for q in failed:
        h = by.get(_norm(q))
        if h is not None:
            h["fails"] = h.get("fails", 0) + 1
            if h["fails"] >= HISTORY_FAILS:
                del by[_norm(q)]
    order = sorted(by.values(), key=lambda h: h.get("last_passed") or "", reverse=True)  # stable: this run's, in the order they were ranked, then the older ones
    return order[:HISTORY_MAX]


def _seed_history(prev):
    """The history of a step in the earlier file: its own, else the questions it kept (a file written before the history)."""
    if not prev:
        return []
    if isinstance(prev.get("history"), list):
        return [h for h in prev["history"] if isinstance(h, dict) and h.get("question")]
    return [{"question": v["question"], "last_passed": prev.get("asked_at") or "", "pass_count": 1, "fails": 0, "seconds": v.get("seconds", 0), "rows": v.get("rows", 0), "draws": bool(v.get("draws")), "role": v.get("role")} for v in prev.get("vetted") or [] if isinstance(v, dict) and v.get("question")]


def _finish(entry, state):
    """The fields of the entry that come from what passed so far: the best MAX_KEPT, the history, what was dropped and what is left to ask."""
    ranked = rank(state["vetted"])
    ordered = sorted(state["vetted"], key=lambda v: (v.get("demoted", False), not v["draws"]))
    entry["vetted"] = ranked
    entry["dropped"] = state["dropped"]
    entry["unasked"] = len(state["left"])
    entry["carried"] = sum(1 for v in ranked if v["carried"])
    entry["carry_asked"] = state["carry_asked"]
    entry["history"] = _history_of(state["prev_history"], ordered, state["failed"], entry["asked_at"])


def vet_step(api, step_id, step, pace=lambda: None, now=lambda: datetime.now(timezone.utc), max_calls=None, out_of_time=lambda: False, prev=None, state_out=None):
    """Ask for the suggestions of one step and vet them. Returns `(entry, error, asks, seconds)`.

    `prev` is the step as the earlier file has it: the questions it kept (and those that failed once) are asked first, one ask each, and the ones that still pass every
    rule are kept again with their seconds and rows updated (`carried`). Then, unless the step already holds MIN_KEPT with one that draws, the recommendation is asked up
    to MAX_PROMPTS times (the steered wording, then two others) and the unique suggestions are pooled; the asks stop early once ENOUGH of them pass the checks that need
    no ask. The survivors are then asked, in order, until MIN_KEPT have passed. The stored set is the best MAX_KEPT of what passed in this run, and the history keeps
    the last HISTORY_MAX distinct questions that passed. `max_calls` is the step's share of the asks and `out_of_time()` says the time is spent. `entry` is the record of the
    step in the JSON file, or None when nothing was learned (an `error` says why: the space could not be asked, it suggested nothing, or the budget was spent).
    `state_out`, a dict, is filled with what a second pass needs to ask the survivors that were left. `pace()` is called before every ask."""
    steer = steer_of(step)
    prompt = recommend_prompt(step["titles"], step["area"], steer)
    wordings = (prompt, recommend_alt_prompt(step["titles"], step["area"], steer), recommend_more_prompt(step["titles"], step["area"], steer))
    asked_at = _iso(now)
    prev_history = _seed_history(prev)
    pool, survivors, dropped, dropped_screen = [], [], [], []
    tally = {"asks": 0, "seconds": 0.0, "extra": 0}
    vetted, failed, carry_asked = [], [], 0

    def can_ask():
        return (max_calls is None or tally["asks"] < max_calls) and not out_of_time()

    def screened():
        out, drop, seen = [], [], set()
        for q in pool:
            fixed, why = screen(q, step)
            if why:
                drop.append({"question": fixed, "reason": why})
            elif _norm(fixed) not in seen:
                seen.add(_norm(fixed))
                out.append(fixed)
        return out, drop

    # What the earlier file kept, and what failed once (a second chance), is asked first: it still passes every rule, or it is dropped.
    carry = [v["question"] for v in (prev or {}).get("vetted", []) if isinstance(v, dict) and v.get("question")][:MAX_KEPT]
    carry += [h["question"] for h in prev_history if h.get("fails") and _norm(h["question"]) not in {_norm(c) for c in carry}][:1]
    for q in carry:
        fixed, why = screen(q, step)
        if why:
            dropped.append({"question": q, "reason": why})
            failed.append(q)
            continue
        if not can_ask():
            continue  # not asked: neither kept nor failed
        item, why, secs = _ask_question(api, fixed, step, pace)
        tally["asks"] += 1
        carry_asked += 1
        tally["seconds"] += secs
        if why:
            dropped.append({"question": q, "reason": why})
            if why != "error":  # an ask that errored or timed out says nothing of the question
                failed.append(q)
        else:
            _add_passed(vetted, dropped, {**item, "carried": True})

    satisfied = len(vetted) >= MIN_KEPT and any(v["draws"] for v in vetted)
    # the asks for suggestions leave MIN_KEPT of the step's asks for the suggestions themselves (a floor of 4 is 2 and 2)
    rec_limit = 0 if satisfied else MAX_PROMPTS if max_calls is None else max(1, min(MAX_PROMPTS, max_calls - tally["asks"] - MIN_KEPT))
    for words in wordings[:rec_limit]:
        if not can_ask():
            break
        pace()
        try:
            answer = api.ask(words)
        except Exception as exc:  # noqa: BLE001
            if pool or carry:
                break  # what the earlier asks gave is vetted
            return None, f"the space could not be asked: {_err(exc)}", tally["asks"], tally["seconds"]
        tally["asks"] += 1
        tally["seconds"] += float(answer.get("seconds") or 0)
        if answer.get("status") != "COMPLETED":
            if pool or carry:
                break
            return None, f"the space could not be asked: {answer.get('error') or answer.get('status')}", tally["asks"], tally["seconds"]
        seen = {_norm(q) for q in pool}
        # In the app's names, before anything is checked or asked: what is stored, asked and timed is what the chip will say.
        pool += [q for q in map(clean_question, suggestions_of(answer)) if _norm(q) not in seen and not seen.add(_norm(q))]
        survivors, dropped_screen = screened()
        if len(survivors) >= ENOUGH:
            break
    if not pool and not vetted and not failed:  # nothing was suggested, and nothing of the earlier file was asked: the earlier file stays
        return None, (BUDGET_SPENT if tally["asks"] == 0 else "Genie returned no suggestions"), tally["asks"], tally["seconds"]

    dropped = dropped + dropped_screen
    left = _ask_survivors(api, survivors, step, vetted, dropped, can_ask, pace, tally)
    entry = {
        "prompt": prompt,
        "layers": list(step["layers"]),
        "titles": list(step["titles"]),
        "area": step["area"],
        "answers": list(step.get("answers") or []),
        "asked_at": asked_at,
        "suggested": len(pool),
    }
    state = {"vetted": vetted, "dropped": dropped, "left": left, "failed": failed, "prev_history": prev_history, "extra": tally["extra"], "carry_asked": carry_asked}
    _finish(entry, state)
    if state_out is not None:
        state_out.update(state)
    return entry, None, tally["asks"], tally["seconds"]


def resume_step(api, step, entry, state, pace, max_calls, out_of_time):
    """The second pass: ask the survivors a step had left, with the asks and the time that are left over, and bring its entry up to date. Returns `(asks, seconds)`."""
    if not state["left"] or (len(state["vetted"]) >= MIN_KEPT and any(v["draws"] for v in state["vetted"])):
        return 0, 0.0
    tally = {"asks": 0, "seconds": 0.0, "extra": state["extra"]}
    state["left"] = _ask_survivors(api, state["left"], step, state["vetted"], state["dropped"], lambda: tally["asks"] < max_calls and not out_of_time(), pace, tally)
    state["extra"] = tally["extra"]
    _finish(entry, state)
    return tally["asks"], tally["seconds"]


# What a dropped question's reason says, in a word, for the line of a step.
_DROP_GROUPS = (
    ("repeats", ("repeat of", "shows ")),
    ("off-map", ("names ", "time phrase")),
    ("vague", ("vague", "too long")),
    ("elsewhere", ("better fit",)),
)


def drop_counts(entry):
    """The dropped questions of a step by group: repeats, off-map, vague, elsewhere (kept on another step), and answers (what Genie answered did not do)."""
    counts = Counter()
    for d in entry["dropped"]:
        counts[next((g for g, starts in _DROP_GROUPS if d["reason"].startswith(starts)), "answers")] += 1
    return counts


# What the dock shows where a step has none kept, for the steps whose line says so (the app's curated Suggestions stand in).
NONE_KEPT_NOTES = {"tel-replay": " The dock shows the curated gauge questions there."}


def step_check(step_id, entry, error):
    """The pre-show row of a step: `kept N of M (dropped: repeats r, off-map o, vague v, ...)`, green with a question kept, amber without. Never red."""
    name = f"genie_recommends {step_id}"
    if error:
        return Check(name, "warn", error)
    vetted = entry["vetted"]
    counts = drop_counts(entry)
    groups = [g for g in ("repeats", "off-map", "vague", "answers", "elsewhere") if counts[g]]
    dropped = ", ".join(f"{g} {counts[g]}" for g in groups)
    carried = entry.get("carried", 0)
    rest = "; ".join(x for x in (f"{carried} carried" if carried else "", f"dropped: {dropped}" if dropped else "", f"not asked {entry['unasked']}" if entry.get("unasked") else "") if x)
    line = f"kept {len(vetted)} of {entry['suggested'] + entry.get('carry_asked', 0)}" + (f" ({rest})" if rest else "")
    if not vetted:
        return Check(name, "warn", line + NONE_KEPT_NOTES.get(step_id, ""))
    p50 = int(statistics.median(v["seconds"] for v in vetted) + 0.5)  # half up
    return Check(name, "ok", f"{line}; {sum(v['draws'] for v in vetted)} draw, p50 {p50} s")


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


MIN_ASK_S = 30  # what an ask is expected to take until the asks of the run say otherwise


class _Timed:
    """The Genie space, with the time every ask took on the run's clock. The run does not start an ask that would end after its time cap, and an ask is given no
    longer than the time its step has left (at least MIN_TIMEOUT_S, at most the space's own TIMEOUT_S): a slow answer cannot take the time of the steps after it."""

    def __init__(self, api, clock):
        self.api, self.clock, self.took, self.deadline = api, clock, [], None

    def until(self, deadline):
        """The time (on the run's clock) the asks that follow should be over by."""
        self.deadline = deadline

    def ask(self, content):
        if self.deadline is not None and hasattr(self.api, "timeout_s"):
            self.api.timeout_s = max(MIN_TIMEOUT_S, min(TIMEOUT_S, self.deadline - self.clock()))
        t = self.clock()
        try:
            return self.api.ask(content)
        finally:
            self.took.append(self.clock() - t)

    def expected(self):
        """The seconds the next ask is expected to take: the mean of the asks so far, at least MIN_ASK_S."""
        return max(MIN_ASK_S, sum(self.took) / len(self.took)) if self.took else MIN_ASK_S


def run_recommends(w, cfg, steps=None, api=None, store=None, sleep=time.sleep, pause_s=PAUSE_S, now=lambda: datetime.now(timezone.utc), config=None, max_calls=MAX_CALLS, max_seconds=MAX_SECONDS, clock=time.monotonic):
    """The pre-show rows of Genie recommends: one per step, then a summary. It never raises and never returns a red row.

    `steps`: the step ids to run (default `cfg["recommend_steps"]`, a comma list, or all of `RECOMMEND_STEPS`). `api` is the Genie space (default:
    `RestGenie` over `w`); `store` reads and writes the file; `sleep` and `pause_s` pace the asks; `config` replaces `RECOMMEND_STEPS`. The whole run is held to `max_calls` asks
    and `max_seconds` (read on `clock`): the Genie step is vetted first, each step gets an equal share of the asks and of the time left, and a step that finds the budget spent says so."""
    config = RECOMMEND_STEPS if config is None else config
    if steps is None:
        steps = [s.strip() for s in str(cfg.get("recommend_steps") or "").split(",") if s.strip()] or list(config)
    steps = sorted(steps, key=lambda s: s != FIRST_STEP)  # the Genie step first, the others as named
    store = store or FileStore()
    path = recommends_path(cfg)
    rows, entries, asks, seconds = [], {}, 0, 0.0
    raw_api = api
    try:
        space_id = cfg.get("genie_space_id") or ""
        if api is None:
            space_id = find_space_id(w, cfg)
            api = RestGenie(w, space_id, sleep=sleep)
        raw_api, api = api, _Timed(api, clock)
        started = []

        def pace():
            if started:
                sleep(pause_s)
            started.append(1)

        old = store.read(path)
        earlier = old.get("steps", {}) if isinstance(old, dict) and old.get("version") == VERSION and old.get("space_id") == space_id else {}
        results, states = [], {}
        t0, calls_left = clock(), max_calls

        def out_of_cap():
            return clock() - t0 + api.expected() >= max_seconds  # the next ask would end after the cap

        for i, sid in enumerate(steps):
            try:
                if calls_left <= 0 or out_of_cap():
                    entry, error, n, secs = None, BUDGET_SPENT, 0, 0.0
                else:
                    # each step gets an equal share of the asks and of the time that are left, so a slow step cannot starve the ones after it
                    # every step keeps its floor; what is over the floors is shared equally (with the floors over the cap it is what is left, equally)
                    left = len(steps) - i
                    spare = calls_left - STEP_FLOOR * left
                    share = STEP_FLOOR + spare // left if spare >= 0 else max(1, calls_left // left)
                    started_at = clock()
                    seconds_share = max(0.0, max_seconds - (started_at - t0)) / (len(steps) - i)
                    states[sid] = {}
                    api.until(min(t0 + max_seconds, started_at + seconds_share))
                    entry, error, n, secs = vet_step(
                        api,
                        sid,
                        config[sid],
                        pace=pace,
                        now=now,
                        max_calls=share,
                        out_of_time=lambda started_at=started_at, seconds_share=seconds_share: out_of_cap() or clock() - started_at >= seconds_share,
                        prev=earlier.get(sid) if isinstance(earlier.get(sid), dict) else None,
                        state_out=states[sid],
                    )
            except Exception as exc:  # noqa: BLE001 - one step must not hide the others
                entry, error, n, secs = None, f"the space could not be asked: {_err(exc)}", 0, 0.0
            asks, seconds, calls_left = asks + n, seconds + secs, calls_left - n
            if entry:
                entries[sid] = entry
            results.append((sid, entry, error))
        # The second pass: the asks and the time left over go to the steps that ended with survivors not asked, in step order, until the caps.
        for sid in steps:
            entry = entries.get(sid)
            if not entry or not states.get(sid, {}).get("left"):
                continue
            if calls_left <= 0 or out_of_cap():
                break
            api.until(t0 + max_seconds)
            try:
                n, secs = resume_step(api, config[sid], entry, states[sid], pace, calls_left, out_of_cap)
            except Exception:  # noqa: BLE001 - the first pass stands
                continue
            asks, seconds, calls_left = asks + n, seconds + secs, calls_left - n
        floor_note = f"; the floor of {STEP_FLOOR} asks a step for {len(steps)} steps is over the cap of {max_calls}, so the later steps got what was left" if STEP_FLOOR * len(steps) > max_calls else ""
        dedupe_across(entries, config)  # one question in the vetted set of one step only: the rows count what is left
        rows += [step_check(sid, entry, error) for sid, entry, error in results]
        if entries:
            try:
                store.write(path, merged(store.read(path), space_id, entries, now))
                rows.append(Check("genie_recommends", "ok", f"{asks} asks, {int(round(seconds))} s, written to {path}{floor_note}"))
            except Exception as exc:  # noqa: BLE001
                rows.append(Check("genie_recommends", "warn", f"{asks} asks, {int(round(seconds))} s, could not write {path}: {_err(exc)}{floor_note}"))
        else:
            rows.append(Check("genie_recommends", "warn", f"{asks} asks, {int(round(seconds))} s, nothing to write: the app keeps its own suggestions{floor_note}"))
    except Exception as exc:  # noqa: BLE001 - the feature is optional
        why = f"the space could not be asked: {_err(exc)}"
        rows = [Check(f"genie_recommends {sid}", "warn", why) for sid in steps] + [Check("genie_recommends", "warn", f"nothing written: {why}")]
    finally:
        if raw_api is not None and not cfg.get("genie_keep_conversations"):
            raw_api.cleanup()  # best effort: only the conversations the api made
    return rows
