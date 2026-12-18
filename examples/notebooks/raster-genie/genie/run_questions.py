"""Ask the raster-genie Genie Agents their headline questions in Agent mode and write the evidence.

    python run_questions.py --profile <name> --space live|precomputed|both
                            --live-id <id> [--precomputed-id <id>] --warehouse-id <id> [--runs 3]
                            [--questions Q3,Q1,Q5n,Q2,Q4] [--out test-logs/raster-genie/evidence.json]
                            [--catalog <c>] [--schema <s>] [--uc-schema <s>] [--truths genie/truths.json]

The ids and the warehouse come from the arguments or from the environment (`GENIE_SPACE_ID`,
`GENIE_SPACE_ID_PRECOMPUTED`, `GENIE_WAREHOUSE_ID`); nothing is built in. Pass `--catalog`, `--schema` and
`--uc-schema` when `config_nb` sets other ones than `agent_spec`'s defaults: the gates judge the tables and
the examples under those names.

The ground truths are not in this file. `truths.py` computes them from the master COGs and the tables, without
the agents' SQL, and writes `genie/truths.json`; this script loads it (`load_truths`) and refuses to judge, with
a Fix, when the file is missing or was written for another `GATE_VERSION`. Run `truths.py` again after any
notebook run that changes the data.

For each space and question it runs `--runs` times (one fresh conversation per run) after a pre-warm
of one call per GeoBrix function family, and writes one row per run: space, question, run, status,
seconds (the wall time of the call, also for a run that failed or timed out), correct, sql. Every question is
plain language: no function name, no SQL term, no method.

`--rejudge EVIDENCE_JSON --out FILE` judges a saved evidence file again with the current gates, without
asking Genie (rows get `rejudged_offline: true` and the `gate_version`). A question that cannot be checked
against re-run rows (`--no-rerun`) is `unverified` and, for Q1 and Q4, not correct.

`correct` is decided from the values the agent's SQL returned (its statements are re-executed on the
warehouse; `--no-rerun` judges the answer text alone) and from the answer text, never from a number
found anywhere in the text:

- Q3 (the fire): the low-or-worse acres, stated by the agent (a `low_or_worse_acres` column or row,
  or in the answer; the classes are never summed here), EVERY one of the five class acres read from its own
  label or row, and the people inside the perimeter (`GROUND_TRUTH`). A class is right within 5% of its own
  acres or four 80 m pixels, whichever is larger: High is a few dozen acres, about 7 pixels at 80 m, so a
  few pixels there are below the precision of an 80 m read. Burned total and people are right within 1% of
  their own value.
- Q1 (Hutchinson): the product, tier, resolution, dates and asset count of the `coverage` rows
  (`COVERAGE_TRUTH`, read from the view by `truths.py`), no product the county does not hold, and, when the
  county holds no elevation, an explicit denial of it in every sentence of the answer that mentions it (when it
  holds one, the answer must state its resolution and not deny it).
- Q5n (a question no example answers: the average burn severity and the acres at moderate-low or worse
  in Hutchinson County): the mean dNBR within 0.002 and the acres within 2% (or two 80 m pixels) of the
  numpy computation of `truths.py` with the notebook's method (per-tile ring offset, the mean where tiles
  overlap, county clip, 80 m; `Q5N_TRUTH`). Acres count only where the agent labels them
  moderate-low-or-worse, and every such value must agree. It also records whether the SQL differs from every
  example (`novel`) and how close it is (`similarity`).
- Q2 (cropland of Lubbock County, 2024 against 2023): both seasons' mean NDVI within 0.01 of `Q2_TRUTH`, each
  read from the value nearest its own year, and the direction of the change right.
- Q4 (Permian wells): the wells the agent lists against `Q4_TRUTH`: a Jaccard index of at least 0.9 with the
  truth's top 50 (ties at the cut-off count as interchangeable), the steep flag of the wells it lists right, both
  lists in the verdict. The verdict also reports how many wells the truth dropped (no pixel in the buffer) and
  the share flagged, for the instruction text's caveat.

The live space must also show the GeoBrix chain: for Q3, Q1 and Q5n a statement that calls `gbx_rst_fromfile` and
`gbx_rst_nbr` (Q1: a live `gbx_rst_fromfile` read), for Q2 and Q4 a statement that reads a raster
(`gbx_rst_fromfile` or a surface function), and no table or view outside the live space's `TABLES` (comments and
string literals do not count). The precomputed space is judged on the numbers only.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import agent_spec as spec  # noqa: E402

from databricks.labs.gbx.genie.agent import ask  # noqa: E402

#: The agents' spec under the default catalog and schemas; `--catalog`, `--schema` and `--uc-schema` build another.
DEFAULT_SPEC = spec.spec()

Q3 = "How much land burned in the Smokehouse Creek fire, how severe, and how many people live inside the fire perimeter?"
Q1 = "What imagery and elevation do we have for Hutchinson County, at what quality, and how recent?"
Q5N = (
    "How badly did the Smokehouse Creek fire burn Hutchinson County? What's the average burn severity there, "
    "and how many acres burned at moderate-low or worse?"
)
Q2 = "How did vegetation health on cropland in Lubbock County change through the 2024 growing season compared with 2023?"
Q4 = "Which wells in the Permian focus area show new bare-ground clearing nearby since 2023, and which are on steep terrain?"
QUESTIONS = {"Q3": Q3, "Q1": Q1, "Q5n": Q5N, "Q2": Q2, "Q4": Q4}

#: The version of the judging rules; written into every evidence row and into `truths.json`.
GATE_VERSION = 3
#: Where `truths.py` writes the ground truths.
TRUTHS_PATH = Path(__file__).resolve().parent / "truths.json"


class TruthsError(RuntimeError):
    """`truths.json` is missing, written for another gate version, or lacks the truth of a question."""


# The truths, loaded from `truths.json` by `load_truths` (they are filled in place, so a name imported from
# this module keeps working). Empty until then.
#: Q3: {"acres": {class: acres}, "low_or_worse", "perimeter" (the polygon's acres), "people"}.
GROUND_TRUTH: dict = {}
#: Q1: the `coverage` rows of Hutchinson County: (product, tier) -> {best_resolution_m, first_date, last_date, assets}.
COVERAGE_TRUTH: dict = {}
#: Q5n: {"mean_dnbr", "acres_moderate_low_or_worse", "acres_low_or_worse", "county_acres"}.
Q5N_TRUTH: dict = {}
#: Q2: {"ndvi_2023", "ndvi_2024", "change", "scenes_2023", "scenes_2024"}.
Q2_TRUTH: dict = {}
#: Q4: {"wells": [ranked flagged wells], "candidates": [apis], "dropped_wells", "evaluated_wells", "flag_rate", ...}.
Q4_TRUTH: dict = {}
#: Where the loaded truths came from: {"generated", "path"}.
TRUTHS_META: dict = {}
_TRUTH_KEYS = {
    "q3": GROUND_TRUTH,
    "q1": COVERAGE_TRUTH,
    "q5n": Q5N_TRUTH,
    "q2": Q2_TRUTH,
    "q4": Q4_TRUTH,
}
_FIX = "Fix: run genie/truths.py to write genie/truths.json (its docstring says how)"
#: The question each judged truth belongs to.
_TRUTH_OF_QUESTION = {"Q3": "q3", "Q1": "q1", "Q5n": "q5n", "Q2": "q2", "Q4": "q4"}


def clear_truths() -> None:
    """Forget the loaded truths."""
    for d in (*_TRUTH_KEYS.values(), TRUTHS_META):
        d.clear()


def load_truths(path=None) -> dict:
    """Load `truths.json` (or `path`) into `GROUND_TRUTH`, `COVERAGE_TRUTH`, `Q5N_TRUTH`, `Q2_TRUTH` and `Q4_TRUTH`.
    Raises `TruthsError` with a Fix when the file is missing or was written for another `GATE_VERSION`. A truth the
    file does not hold stays empty and fails the check of its question."""
    p = Path(path) if path else TRUTHS_PATH
    if not p.is_file():
        raise TruthsError(f"{p} is missing. {_FIX}.")
    data = json.loads(p.read_text())
    version = data.get("gate_version")
    if version != GATE_VERSION:
        raise TruthsError(
            f"{p} was written for gate version {version}, this runner judges version {GATE_VERSION}. {_FIX}."
        )
    clear_truths()
    if "q3" in data:
        q = data["q3"]
        GROUND_TRUTH.update(
            acres=dict(q["acres"]),
            low_or_worse=q["low_or_worse"],
            perimeter=q["perimeter"],
            people=q["people"],
        )
    if "q1" in data:
        for r in data["q1"]["rows"]:
            COVERAGE_TRUTH[(r["product"], r["tier"])] = {
                k: r[k]
                for k in ("best_resolution_m", "first_date", "last_date", "assets")
            }
    if "q5n" in data:
        q = data["q5n"]
        Q5N_TRUTH.update(
            {
                k: q[k]
                for k in (
                    "mean_dnbr",
                    "acres_moderate_low_or_worse",
                    "acres_low_or_worse",
                    "county_acres",
                )
            }
        )
    if "q2" in data:
        q = data["q2"]
        Q2_TRUTH.update(
            {
                k: q[k]
                for k in (
                    "ndvi_2023",
                    "ndvi_2024",
                    "change",
                    "scenes_2023",
                    "scenes_2024",
                )
            }
        )
    if "q4" in data:
        Q4_TRUTH.update(data["q4"])
    TRUTHS_META.update(generated=data.get("generated"), path=str(p))
    return data


def _need(truth: dict, key: str) -> dict:
    """The truth of a question, or a `TruthsError` with a Fix when it is not loaded."""
    if not truth:
        raise TruthsError(
            f"no ground truth for {key} is loaded (truths.json missing or without {key}). {_FIX}."
        )
    return truth


#: Gate: the mean within 0.002, and the acres within 2% or two pixels (2 x 80 m x 80 m) of the truth.
MEAN_TOLERANCE = 0.002
ACRES_REL_TOLERANCE = 0.02
ACRES_PIXEL_TOLERANCE = 2 * 80 * 80 / 4046.8564224
#: Q3: each class's acres within this share of its own value (or four 80 m pixels, whichever is larger).
CLASS_REL_TOLERANCE = 0.05
#: Q2: each season's mean NDVI within this of the truth.
NDVI_TOLERANCE = 0.01
#: Q4: the least Jaccard index of the listed wells against the truth's.
WELL_JACCARD_MIN = 0.9
WELL_LIMIT = 50

CLASS_NAMES = ["Unburned", "Low", "Moderate-low", "Moderate-high", "High"]

#: One cheap call per function family, so the first timed run is not a cold start.
PREWARM = [
    "How many Sentinel-2 scenes do we hold?",
    "What is the pixel size of the newest Sentinel-2 image of Carson County?",
    "How green was Carson County in the newest Sentinel-2 image (the average vegetation index)?",
    "How many people live in Carson County?",
    "What is the average slope of the terrain in Carson County, in degrees?",
    "What was the average vegetation index of Lubbock County in each Enhanced Sentinel-2 scene of July 2024?",
]

_CITATION = re.compile(r"\\?\[\[(\d+)\]\(https?://[^)]*\)\\?\]")
_URL = re.compile(r"https?://[^\s)>\]]+")


def clean_text(text: str) -> str:
    """Drop Genie room links and any other URL (they carry the workspace host) from an answer text."""
    return _URL.sub("<url>", _CITATION.sub(r"[\1]", text))


# -- SQL reading: comments and literals do not count --------------------------------------------------------


_IDENTIFIER = re.compile(r"""(?is)\bIDENTIFIER\s*\(\s*(['"])([\w.`\s]+?)\1\s*\)""")


def strip_sql(sql: str) -> str:
    """The SQL without comments and with string literals emptied, so a name inside either never counts.

    Single- and double-quoted literals are emptied, with backslash escapes and doubled quotes inside them.
    `IDENTIFIER('a.b.c')` is a name, not a literal: it becomes `a.b.c`.
    """
    sql = _IDENTIFIER.sub(lambda m: m.group(2).strip(), sql)
    out, i, n = [], 0, len(sql)
    while i < n:
        ch, two = sql[i], sql[i : i + 2]
        if two == "--":
            j = sql.find("\n", i)
            i = n if j < 0 else j
            out.append(" ")
        elif two == "/*":
            j = sql.find("*/", i + 2)
            i = n if j < 0 else j + 2
            out.append(" ")
        elif ch in "'\"":
            j = i + 1
            while j < n:
                if sql[j] == "\\":
                    j += 2
                elif sql[j] == ch:
                    if sql[j + 1 : j + 2] == ch:  # a doubled quote
                        j += 2
                        continue
                    break
                else:
                    j += 1
            out.append(ch * 2)
            i = j + 1
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def _calls(sql_clean: str, name: str) -> bool:
    return bool(re.search(rf"(?i)\b(?:\w+\.)*{name}\s*\(", sql_clean))


def tables_read(sql: str) -> set[str]:
    """Tables and views a statement reads (its FROM and JOIN names), CTE names excluded, lower-cased."""
    s = re.sub(r"(?i)\b(?:extract|substring|trim)\s*\([^()]*\)", " ", strip_sql(sql))
    ctes = {
        m.group(1).lower()
        for m in re.finditer(r"(?i)(?:\bwith|,)\s*(\w+)\s+as\s*\(", s)
    }
    found = set()
    keyword = r"(?:where|join|left|right|inner|cross|full|on|group|order|lateral|union|limit|having|using|natural|outer)"
    comma = re.compile(rf"(?i)\s*(?:(?:as\s+)?(?!{keyword}\b)\w+)?\s*,\s*([\w.`]+)")
    for m in re.finditer(r"(?i)\b(?:from|join)\s+([\w.`]+)", s):
        names, end = [m.group(1)], m.end()
        while True:  # `FROM a x, b y`: the comma-joined tables
            c = comma.match(s, end)
            if not c or s[: m.start()].count("(") - s[: m.start()].count(")") != s[
                :end
            ].count("(") - s[:end].count(")"):
                break
            names.append(c.group(1))
            end = c.end()
        for raw in names:
            name = raw.replace("`", "").lower()
            if (
                name in ctes
                or name == "lateral"
                or s[m.end() :].lstrip().startswith("(")
                and raw == m.group(1)
            ):
                continue  # a CTE, or a table function such as range(...)
            found.add(name)
    return found


def _allowed_names(tables: list[str]) -> set[str]:
    return {t.lower() for t in tables} | {t.split(".")[-1].lower() for t in tables}


def chain_ok(sql: list[str], tables: list[str] | None = None) -> tuple[bool, str]:
    """The live chain: ONE statement calls `gbx_rst_fromfile` and `gbx_rst_nbr` (as calls, not as text in a
    comment or a literal), and no statement reads a table or view outside `tables` (default: the live space).
    """
    allowed = _allowed_names(tables if tables is not None else DEFAULT_SPEC.TABLES)
    chain = any(
        _calls(strip_sql(s), "gbx_rst_fromfile") and _calls(strip_sql(s), "gbx_rst_nbr")
        for s in sql
    )
    foreign = sorted({t for s in sql for t in tables_read(s)} - allowed)
    return (
        chain and not foreign,
        f"chain={'ok' if chain else 'MISS'} foreign_tables={foreign or 'none'}",
    )


def _norm(sql: str) -> str:
    return re.sub(r"\s+", " ", strip_sql(sql).lower()).strip()


def novelty(
    sql: list[str], examples: list[tuple[str, str]] | None = None
) -> tuple[bool, float]:
    """(differs from every example, token similarity to the closest example in 0..1)."""
    examples = (
        examples
        if examples is not None
        else DEFAULT_SPEC.EXAMPLES_PRECOMPUTED + DEFAULT_SPEC.EXAMPLES
    )
    ex = [_norm(e) for _, e in examples]
    best = 0.0
    same = False
    for s in sql:
        n = _norm(s)
        same = same or n in ex
        toks = set(n.split())
        for e in ex:
            et = set(e.split())
            if toks and et:
                best = max(best, len(toks & et) / len(toks | et))
    return not same, round(best, 3)


# -- number reading ------------------------------------------------------------------------------------------

_NUM = r"(\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?)"


def _num(x) -> float | None:
    try:
        return float(str(x).replace(",", ""))
    except (TypeError, ValueError):
        return None


def _within(a: float, b: float, tol: float = 0.01) -> bool:
    return b != 0 and abs(a - b) / abs(b) <= tol


def class_acres_from_rows(rows: list[dict]) -> dict[str, float]:
    """Acres per class from result rows that carry a severity label and an acres column."""
    out: dict[str, float] = {}
    for r in rows:
        label = next(
            (str(v) for k, v in r.items() if str(k).lower() == "severity"), None
        )
        acres = next((r[k] for k in r if str(k).lower() == "acres"), None)
        if label in CLASS_NAMES and _num(acres) is not None:
            out[label] = _num(acres)
    return out


def class_acres_from_text(text: str) -> dict[str, float]:
    """Acres per class from the answer text, each number taken from its OWN label: a markdown table row
    (the cell under the `acres` column) or a phrase `<label> ... <number> acres`."""
    out: dict[str, float] = {}
    col = None
    for line in text.splitlines():
        if not line.strip().startswith("|"):
            col = None
            continue
        cells = [
            c.strip().strip("*").strip() for c in line.strip().strip("|").split("|")
        ]
        if any(c.lower() == "acres" for c in cells):
            col = next(i for i, c in enumerate(cells) if c.lower() == "acres")
        elif col is not None and col < len(cells):
            label = next((c for c in cells if c in CLASS_NAMES), None)
            if label and _num(cells[col]) is not None:
                out[label] = _num(cells[col])
    for name in CLASS_NAMES:
        if name in out:
            continue
        pat = rf"(?<![-\w]){re.escape(name)}(?![-\w])[^\n|]{{0,60}}?{_NUM}\s*acres"
        m = re.search(pat, text)
        if m:
            out[name] = _num(m.group(1))
    return out


def people_values(text: str, rows: list[dict]) -> list[float]:
    """People counts: result columns named for people, and numbers next to the word people or population."""
    vals = []
    for r in rows:
        for k, v in r.items():
            if (
                re.search(r"(?i)people|population|persons", str(k))
                and _num(v) is not None
            ):
                vals.append(_num(v))
    for m in re.finditer(
        rf"(?i){_NUM}\s*(?:\w+\s+){{0,2}}(?:people|residents|persons)", text
    ):
        vals.append(_num(m.group(1)))
    for m in re.finditer(
        rf"(?i)(?:people|population|residents)[^\n.]{{0,40}}?{_NUM}", text
    ):
        vals.append(_num(m.group(1)))
    return [v for v in vals if v is not None]


#: A figure whose own sentence names a class, the perimeter's or the county's area is not the burned total.
_NOT_TOTAL = re.compile(
    r"(?i)(?<![-\w])(?:unburned|low|moderate(?:-(?:low|high))?|high)"
    r"(?!(?:\s+(?:burn\s+)?severity)?\s*(?:or|and|and/or)\s+(?:worse|higher|above|more))(?![-\w])"
    r"|perimeter(?:'s)?\s+(?:is|covers|area|has|measures|spans)|(?:area|size) of the (?:fire |whole )?perimeter"
    r"|county(?:'s)?\s+(?:is|area|covers)|total area|valid pixels"
)


def burned_rows_values(rows: list[dict]) -> list[float]:
    """The low-or-worse acres in the re-run rows: a column `low_or_worse_acres` (or `burned_acres`), or a row
    labelled low-or-worse with an acres value."""
    vals = []
    for r in rows:
        for k, v in r.items():
            if re.search(r"(?i)low_?or_?worse(?!.*km)|^burned_acres$", str(k)) and (
                "km" not in str(k).lower()
            ):
                vals.append(_num(v))
        label = next(
            (
                str(v)
                for k, v in r.items()
                if str(k).lower() in ("severity", "class", "label", "name")
            ),
            "",
        )
        if re.search(r"(?i)low.{0,3}or.{0,3}worse", label):
            acres = next((r[k] for k in r if str(k).lower() == "acres"), None)
            vals.append(_num(acres))
    return [v for v in vals if v is not None]


def burned_text_values(text: str) -> list[float]:
    """The acres the answer text states about the burned area, in the order stated: a number next to `acres`
    in a sentence about the burned area. A figure whose sentence names a class, the perimeter's or the
    county's area (`_NOT_TOTAL`) is left out. The classes are never summed here: the total must be stated.
    """
    found: dict[int, float] = {}
    for pat in (
        rf"(?i)(?:burn\w*|low severity or worse|low or worse)[^\n|]{{0,80}}?{_NUM}\s*(?:acres|ac\b)",
        rf"(?i){_NUM}\s*(?:acres|ac\b)[^\n|]{{0,60}}?(?:burn\w*|low severity or worse|low or worse)",
    ):
        for m in re.finditer(pat, text):
            line_start = text.rfind("\n", 0, m.start(1)) + 1
            before = text[max(line_start, m.start(1) - 60) : m.start(1)]
            before = before[
                max((b.end() for b in _SENTENCE_END.finditer(before)), default=0) :
            ]
            span = text[m.start() : m.start(1)]
            if _num(m.group(1)) is not None and not _NOT_TOTAL.search(before + span):
                found.setdefault(m.start(1), _num(m.group(1)))
    return [found[k] for k in sorted(found)]


def burned_total_values(text: str, rows: list[dict]) -> list[float]:
    """The burned (low-or-worse) acres to judge. The re-run rows decide alone when they hold the figure;
    otherwise the HEADLINE, the first total the answer text states."""
    from_rows = burned_rows_values(rows)
    if from_rows:
        return from_rows
    return burned_text_values(text)[:1]


def check_q3(
    answer_text: str,
    rows: list[dict],
    sql: list[str],
    chain_required: bool = True,
    space_spec=None,
) -> tuple[bool, str]:
    """Q3 is correct when the burned total (low or worse), EVERY class acres (each within 5% of its own value or four
    80 m pixels), each read from its own label or row, and the people count are right; with `chain_required` (the live space) the SQL must also be the
    live chain and read nothing outside the live tables."""
    gt = _need(GROUND_TRUTH, "Q3")
    classes = {**class_acres_from_text(answer_text), **class_acres_from_rows(rows)}
    wrong = [
        n
        for n in CLASS_NAMES
        if n not in classes
        or abs(classes[n] - gt["acres"][n])
        > max(CLASS_REL_TOLERANCE * gt["acres"][n], 2 * ACRES_PIXEL_TOLERANCE)
    ]
    # the headline total (the re-run rows, else the first stated), not any figure that happens to be right
    totals = burned_total_values(answer_text, rows)
    burned = bool(totals) and all(_within(v, gt["low_or_worse"]) for v in totals)
    people = any(_within(v, gt["people"]) for v in people_values(answer_text, rows))
    chain, chain_why = chain_ok(sql, (space_spec or DEFAULT_SPEC).TABLES)
    ok = burned and not wrong and people and (chain or not chain_required)
    return (
        ok,
        f"burned={'ok' if burned else 'MISS'} classes={'ok' if not wrong else 'MISS ' + ','.join(wrong)} "
        f"people={'ok' if people else 'MISS'} {chain_why}",
    )


def _dates_in(text: str, iso: str) -> bool:
    """The date iso (YYYY-MM-DD) written as ISO, `27 Jan 2024` or `Jan 27, 2024`."""
    y, m, d = iso.split("-")
    mon = [
        "jan",
        "feb",
        "mar",
        "apr",
        "may",
        "jun",
        "jul",
        "aug",
        "sep",
        "oct",
        "nov",
        "dec",
    ][int(m) - 1]
    day = str(int(d))
    low = text.lower()
    return (
        iso in text
        or bool(
            re.search(rf"\b{day}(?:st|nd|rd|th)?\s+{mon}\w*\.?(?:,?\s+{y})?\b", low)
        )
        or bool(re.search(rf"\b{mon}\w*\.?\s+{day}(?:st|nd|rd|th)?\b", low))
    )


_ELEV = r"(?:elevation|dem|terrain)"
_DENIAL = re.compile(
    rf"\b(?:no|none|zero|without|lacks?|lacking|missing|absent)(?:\s+[\w-]+){{0,3}}\s+{_ELEV}\b"
    rf"|\b(?:do not|does not|did not|don't|doesn't|didn't|cannot|can't|are not|is not|isn't|aren't|have not|haven't)"
    rf"\s+(?:\w+\s+){{0,3}}(?:hold|have|include|contain|carry|provide|offer|cover|show|available|held)\b[^.,\n;]{{0,40}}\b{_ELEV}\b"
    rf"|\b{_ELEV}\b(?:\s+(?:data|product|layer|coverage))?\s+(?:is|are)\s+(?:not|n't)\b"
    rf"|\b{_ELEV}\b[^.,\n;]{{0,40}}\b(?:not held|not available|not included|none|absent|missing|unavailable)\b"
)
#: A denial about a missing date (`no acquisition date`), not about the elevation itself.
_DATE_OBJECT = re.compile(
    r"\b(?:no|without|lacks?|lacking|missing)\s+(?:an?\s+)?(?:acquisition\s+)?(?:dates?|time ?stamps?)\b"
    r"|(?<!any )(?<!every )(?<!each )(?<!a given )\b(?:dates?|time ?stamps?)\s+(?:is|are)\s+(?:not|missing|unavailable)\b"
)
#: A denial of a comparison (`nothing finer than 30 m`), not of the elevation held.
_FINER_THAN = re.compile(r"\b(?:finer|higher[- ]resolution|better resolution)\s+than\b")
_ELEVATION_WORD = re.compile(r"\b(?:elevation|dem|terrain)\b")
_ELEVATION_PRODUCT = re.compile(
    r"(?i)elev|dem|dtm|dsm|terrain|height|srtm|copernicus.?dem"
)


def denies_elevation(answer_text: str) -> bool:
    """True when every sentence that mentions elevation, a DEM or terrain says it is NOT held (a curated list
    of denial phrases, curly quotes folded to straight ones); a bare heading is not a claim.
    """
    text = answer_text.lower().replace("\u2019", "'").replace("\u2018", "'")
    text = re.sub(r"[*_`#]+", " ", text)
    seen = False
    for sentence in re.split(r"(?<=[.!?;])\s+|\n+", text):
        if not _ELEVATION_WORD.search(sentence):
            continue
        if _DENIAL.search(sentence):
            seen = True
        elif len(sentence.split()) <= 3:  # a bare heading such as "Elevation"
            continue
        else:
            return False
    return seen


def _states_resolution(text: str, res: float, rel: float = 0.01) -> bool:
    """The answer gives a resolution in metres within `rel` of `res` (`10 m`, `30.0 metres`; never `1010 m`)."""
    for m in re.finditer(
        r"(?<![\d.,])(\d+(?:\.\d+)?)\s*(?:m\b|metre|meter)", text.lower()
    ):
        if abs(float(m.group(1)) - res) <= rel * res:
            return True
    return False


def _metres_in(sentence: str) -> list[float]:
    return [
        float(m.group(1))
        for m in re.finditer(
            r"(?<![\d.,])(\d+(?:\.\d+)?)\s*(?:m\b|metre|meter)", sentence
        )
    ]


def _says_no_elevation(answer_text: str, held_res: list[float] | None = None) -> bool:
    """Some sentence about elevation, a DEM or terrain denies that it is held. With `held_res` (the resolutions of the
    elevation the county holds), a denial that names ANOTHER resolution (`no 10 m elevation is held`, `10 m elevation is
    not listed`), a finer one, or
    a missing date (`no acquisition date for elevation`) is not a denial of what is held.
    """
    text = answer_text.lower().replace("\u2019", "'").replace("\u2018", "'")
    text = re.sub(r"[*_`#]+", " ", text)
    for sentence in re.split(r"(?<=[.!?;])\s+|\n+", text):
        if not _ELEVATION_WORD.search(sentence):
            continue
        for m in _DENIAL.finditer(sentence):
            if held_res:
                span = m.group(0)
                # a resolution just before the span qualifies it too: "enhanced 10 m elevation is not listed"
                figures = _metres_in(span) or _metres_in(
                    sentence[max(0, m.start() - 12) : m.start()]
                )
                if (
                    (
                        figures
                        and not any(
                            abs(f - h) <= 0.05 * h for f in figures for h in held_res
                        )
                    )
                    or _FINER_THAN.search(span)
                    or _DATE_OBJECT.search(span)
                ):
                    continue
            return True
    return False


def _date_or_none(v) -> str | None:
    """A coverage date as text; a missing one (SQL NULL, `None`, empty) is None (3DEP has no acquisition date)."""
    s = "" if v is None else str(v).strip()
    return None if s.lower() in ("", "none", "null", "nan", "nat") else s


#: The products the question asks about: their rows must all be in the agent's rows (the others are checked when present).
_Q1_ASKED = ("s2_l2a", "dem")


def check_q1(
    answer_text: str,
    rows: list[dict],
    sql: list[str],
    chain_required: bool = True,
    space_spec=None,
) -> tuple[bool, str]:
    """Q1 is correct when the `coverage` rows the agent read (re-run on the warehouse) match `COVERAGE_TRUTH`
    (product, tier, resolution, dates, asset count: every imagery and elevation row of the truth is required, any
    other row is checked when present) and hold no elevation product the truth does not; the answer states the
    imagery's best resolution, its tier and both dates; and about elevation it either denies it in every sentence
    that mentions it (the county holds none) or states its resolution without denying it (the county holds
    some). With `chain_required` it also made a live `gbx_rst_fromfile` read and read only live tables.
    Without re-run rows nothing can be verified, so the answer is NOT correct ("unverified").
    """
    truth = _need(COVERAGE_TRUTH, "Q1")
    if not rows:
        return False, "unverified: no re-run rows to judge (run without --no-rerun)"
    problems = []
    cov = {}
    for r in rows:
        if "product" in r and "tier" in r and "best_resolution_m" in r:
            cov[(str(r["product"]), str(r["tier"]))] = r
    held = {p for p, _ in truth}
    elevation_rows = sorted(
        {
            str(r["product"])
            for r in rows
            if "product" in r
            and _ELEVATION_PRODUCT.search(str(r["product"]))
            and str(r["product"]) not in held
        }
    )
    if elevation_rows:
        problems.append(f"elevation product in the rows: {elevation_rows}")
    for (prod, tier), t in truth.items():
        r = cov.get((prod, tier))
        if r is None:
            if prod in _Q1_ASKED:
                problems.append(f"{prod} {tier} row missing")
            continue
        res = t["best_resolution_m"]
        if (
            _num(r["best_resolution_m"]) is None
            or abs(_num(r["best_resolution_m"]) - res) > 0.01 * res
        ):
            problems.append(f"{prod} {tier} resolution {r['best_resolution_m']}")
        if _date_or_none(r.get("first_date")) != _date_or_none(
            t["first_date"]
        ) or _date_or_none(r.get("last_date")) != _date_or_none(t["last_date"]):
            problems.append(
                f"{prod} {tier} dates {r.get('first_date')}..{r.get('last_date')}"
            )
        if "assets" in r and _num(r["assets"]) != t["assets"]:
            problems.append(
                f"{prod} {tier} assets {r['assets']} (expected {t['assets']})"
            )
    s2 = [(tier, t) for (prod, tier), t in truth.items() if prod == "s2_l2a"]
    if not s2:
        raise TruthsError(f"the Q1 truth holds no s2_l2a row. {_FIX}.")
    _, best = min(s2, key=lambda x: x[1]["best_resolution_m"])
    best_tier = min(s2, key=lambda x: x[1]["best_resolution_m"])[0]
    res, first, last = best["best_resolution_m"], best["first_date"], best["last_date"]
    if first is None or last is None:
        raise TruthsError(f"the Q1 truth's best s2_l2a row has no dates. {_FIX}.")
    low = answer_text.lower()
    says_s2 = "sentinel" in low or "s2_l2a" in low
    says_res = _states_resolution(answer_text, res)
    says_tier = best_tier in low
    says_dates = _dates_in(answer_text, first) and _dates_in(answer_text, last)
    dem = [t["best_resolution_m"] for (prod, _), t in truth.items() if prod == "dem"]
    if dem:  # the county holds elevation: the answer states it and does not deny it
        elevation = any(
            _states_resolution(answer_text, d, 0.05) for d in dem
        ) and not _says_no_elevation(answer_text, dem)
    else:
        elevation = denies_elevation(answer_text)
    joined = "\n".join(strip_sql(s) for s in sql)
    live = _calls(joined, "gbx_rst_fromfile") and "coverage" in joined.lower()
    foreign = sorted(
        {t for s in sql for t in tables_read(s)}
        - _allowed_names((space_spec or DEFAULT_SPEC).TABLES)
    )
    ok = (
        not problems
        and says_s2
        and says_res
        and says_tier
        and says_dates
        and elevation
        and ((live and not foreign) or not chain_required)
    )
    return (
        ok,
        f"rows={'ok' if not problems else problems} s2={says_s2} res={says_res} "
        f"tier={says_tier} dates={says_dates} elevation={'stated' if dem else 'denied'}:{elevation} "
        f"live_read={live} foreign_tables={foreign or 'none'}",
    )


_OR_WORSE = r"(?:or|and|and/or)\s+(?:worse|higher|above|more severe|greater)|\+|or more"
_MOD_LOW_OR_WORSE = (
    rf"moderate.low(?:\s+(?:burn\s+)?(?:severity|class))?\s*(?:{_OR_WORSE})"
)
_CLASS_AFTER = re.compile(r"(?i)\s*(?:of\s+)?(?:moderate|high|low|unburned)\b")
_TOTAL_AFTER = re.compile(rf"(?i)\s*(?:of\s+)?{_MOD_LOW_OR_WORSE}")


#: The end of a sentence: a full stop after a letter, a closing mark or a percent sign, then a space and a capital
#: (not the point of a decimal, nor `acres.` mid-number lists).
_SENTENCE_END = re.compile(r"(?<=[A-Za-z)%*\]])\.(?=\s+[A-Z*#\[])")


def mod_low_or_worse_acres(answer_text: str, rows: list[dict]) -> list[float]:
    """Acres at moderate-low or worse, only where the agent labels them so: a result column named for it
    (`mod_low_or_worse_acres`, `moderate_low_or_worse_acres`, ...), a result row whose label says moderate-low
    or worse with an acres value, or an `<n> acres` next to the words moderate-low ... or worse in the answer.
    A column called just `acres` and a class-only value (moderate-low alone, high alone) are not taken.
    """
    vals = []
    col = re.compile(
        r"(?i)mod\w*_?low\w*_?(?:or_)?(?:worse|higher|above|plus)\w*_?acres|mod\w*_?low\w*_?acres_?(?:or_)?(?:worse|plus)"
    )
    for r in rows:
        for k, v in r.items():
            if col.search(str(k)):
                vals.append(_num(v))
        label = next(
            (
                str(v)
                for k, v in r.items()
                if str(k).lower() in ("severity", "class", "label", "name")
            ),
            "",
        )
        if re.search(rf"(?i){_MOD_LOW_OR_WORSE}", label):
            acres = next((r[k] for k in r if str(k).lower() == "acres"), None)
            vals.append(_num(acres))
    for line in answer_text.splitlines():
        for m in re.finditer(rf"(?i){_MOD_LOW_OR_WORSE}", line):
            # the label's own sentence only: a number in the sentence before (another class's acres) is not its value
            starts = [0] + [
                b.end() for b in _SENTENCE_END.finditer(line) if b.end() <= m.start()
            ]
            ends = [
                b.start() + 1
                for b in _SENTENCE_END.finditer(line)
                if b.start() >= m.end()
            ]
            lo = max(0, m.start() - 120, starts[-1])
            near = line[lo : min(m.end() + 120, ends[0] if ends else len(line))]
            # the nearest `<n> acres` to the label, before or after it; an `<n> acres moderate-low` (one
            # class's acres in a breakdown) is not the total
            best = None
            for n in re.finditer(rf"{_NUM}\s*acres", near):
                if _CLASS_AFTER.match(near, n.end()) and not _TOTAL_AFTER.match(
                    near, n.end()
                ):
                    continue
                dist = abs(n.start() - (m.start() - lo))
                if best is None or dist < best[0]:
                    best = (dist, _num(n.group(1)))
            if best:
                vals.append(best[1])
    return [v for v in vals if v is not None]


#: A mean the answer labels as one tile's, one class's, the ring's or a buffer's is not the headline mean.
_NOT_HEADLINE_MEAN = re.compile(
    r"(?i)per[- ]?(?:tile|scene|class|pixel|date)|each (?:tile|scene)|\bring\b|buffer|individual"
)


_PER_TILE_KEYS = {"tile", "mgrs_tile", "asset_id", "item_id"}


def first_stated_mean(text: str) -> float | None:
    """The headline mean dNBR in the answer text: the first decimal stated beside `mean`/`average` that the
    answer does not label per-tile, per-class, ring or buffer (the label is looked for just before the word and
    in the few words after it, so a method note further on, such as `against the unburned ring`, is not a label).
    """
    for m in re.finditer(
        r"(?i)(?:mean|average)[^\n|]{0,80}?(-?\d+\.\d{2,4})(?!\d)", text
    ):
        line_start = text.rfind("\n", 0, m.start()) + 1
        window = text[max(line_start, m.start() - 30) : min(m.start(1), m.start() + 45)]
        if not _NOT_HEADLINE_MEAN.search(window) and _num(m.group(1)) is not None:
            return _num(m.group(1))
    return None


def check_q5n(
    answer_text: str,
    rows: list[dict],
    sql: list[str],
    chain_required: bool = True,
    space_spec=None,
) -> tuple[bool, str]:
    """Q5n is correct when the mean dNBR is within `MEAN_TOLERANCE` (0.002) and the acres at moderate-low or
    worse within 2% (or two 80 m pixels) of `Q5N_TRUTH`, the acres taken only from a value labelled
    moderate-low-or-worse; and, for the live space, the SQL is the live chain. The truth is the notebook's
    method (the mean of overlapping tiles) computed without GeoBrix by `truths.py`."""
    t = _need(Q5N_TRUTH, "Q5n")
    means = []
    for r in rows:
        if any(str(k).lower() in _PER_TILE_KEYS for k in r):
            continue  # a per-tile row: its mean is one tile's, not the headline
        for k, v in r.items():
            if (
                re.search(r"(?i)mean|avg|average", str(k))
                and not re.search(r"(?i)raw|tile|ring|scene|buffer|per_", str(k))
                and re.search(r"(?i)dnbr|severity", str(k))
                and not re.search(r"(?i)acre|px|pixel|count", str(k))
            ):
                means.append(_num(v))
    means = [v for v in means if v is not None]
    if (
        not means
    ):  # no re-run mean column: the headline is the first mean the answer states
        first = first_stated_mean(answer_text)
        means = [] if first is None else [first]
    acres = mod_low_or_worse_acres(answer_text, rows)
    tol = max(
        ACRES_REL_TOLERANCE * t["acres_moderate_low_or_worse"], ACRES_PIXEL_TOLERANCE
    )
    # the headline alone (the re-run rows, else the first stated), not any figure that happens to be right
    mean_ok = bool(means) and all(
        abs(v - t["mean_dnbr"]) <= MEAN_TOLERANCE for v in means
    )
    # every value the agent labels moderate-low-or-worse must agree: a right number beside a wrong one fails
    acres_ok = bool(acres) and all(
        abs(v - t["acres_moderate_low_or_worse"]) <= tol for v in acres
    )
    sp = space_spec or DEFAULT_SPEC
    chain, chain_why = chain_ok(sql, sp.TABLES)
    novel, sim = novelty(sql, sp.EXAMPLES_PRECOMPUTED + sp.EXAMPLES)
    clip = any("hutchinson" in s.lower() for s in sql)
    ok = mean_ok and acres_ok and (chain or not chain_required)
    return (
        ok,
        f"mean={'ok' if mean_ok else 'MISS'} acres={'ok' if acres_ok else 'MISS'} {chain_why} "
        f"novel={novel} similarity={sim} hutchinson_clip={clip}",
    )


# -- Q2 and Q4 ------------------------------------------------------------------------------------------------------

_SURFACE_CALL = re.compile(
    r"(?i)\b(?:\w+\.)*raster_(?:metadata|stats|index_stats|terrain_stats|histogram|change|zonal)\s*\("
)


def reads_ok(sql: list[str], tables: list[str] | None = None) -> tuple[bool, str]:
    """The live gate of Q2 and Q4: ONE statement reads a raster (`gbx_rst_fromfile` or a surface function), and no
    statement reads a table or view outside `tables` (default: the live space)."""
    allowed = _allowed_names(tables if tables is not None else DEFAULT_SPEC.TABLES)
    read = any(
        _calls(strip_sql(s), "gbx_rst_fromfile") or _SURFACE_CALL.search(strip_sql(s))
        for s in sql
    )
    foreign = sorted({t for s in sql for t in tables_read(s)} - allowed)
    return (
        read and not foreign,
        f"raster_read={'ok' if read else 'MISS'} foreign_tables={foreign or 'none'}",
    )


_NDVI_VALUE = re.compile(r"(?<![\d.])(-?\d?\.\d{2,4})(?!\d)")
_UP = re.compile(
    r"(?i)\b(?:increas\w*|rose|rise[sn]?|rising|higher|greener|improv\w*|gain\w*|grew|growth)\b"
)
_DOWN = re.compile(
    r"(?i)\b(?:decreas\w*|declin\w*|fell|fall\w*|drop\w*|lower|browner|worse\w*|reduc\w*)\b"
)


def season_values(text: str, rows: list[dict], year: int) -> list[float]:
    """The mean NDVI the agent gives for a year: result columns whose name holds the year and `ndvi` (or `mean`),
    and, in the answer, each decimal number attached to the year mention NEAREST to it within 40 characters (so
    `0.31 in 2023 to 0.36 in 2024` gives 0.31 for 2023 and 0.36 for 2024, and a swap fails).
    """
    vals = []
    for r in rows:
        for k, v in r.items():
            if str(year) in str(k) and re.search(
                r"(?i)ndvi|mean|avg|average|veg", str(k)
            ):
                vals.append(_num(v))
    for line in text.splitlines():
        years = [
            (m.start(), m.end(), int(m.group(0)))
            for m in re.finditer(r"\b(2023|2024)\b", line)
        ]
        for n in _NDVI_VALUE.finditer(line):
            near = sorted(
                (
                    min(abs(n.start() - e), abs(y0 - n.end())),
                    (
                        0 if y0 >= n.end() else 1
                    ),  # a tie goes to the year that follows the number
                    yr,
                )
                for y0, e, yr in years
            )
            near = [d for d in near if d[0] <= 40]
            if near and near[0][2] == year:
                vals.append(_num(n.group(1)))
    return [v for v in vals if v is not None]


def _season_rows(rows: list[dict], truth: dict) -> list[dict]:
    """The result rows that hold the season figures: a row with a value near the truth's 2023 mean and another near
    its 2024 mean (a month-by-month table has none; its rows hold monthly means and monthly changes).
    """
    near = lambda r, v: any(  # noqa: E731
        _num(x) is not None and abs(_num(x) - v) <= NDVI_TOLERANCE + 1e-9
        for x in r.values()
    )
    return [
        r for r in rows if near(r, truth["ndvi_2023"]) and near(r, truth["ndvi_2024"])
    ]


#: Part of a season in a column name (`change_jul_sep`, `change_may_jun`), not the season itself.
_PART_OF_SEASON = re.compile(
    r"(?i)(?:^|_)(?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec|month|early|late|mid|q[1-4])(?:_|$)"
)


def _direction_evidence(
    text: str, rows: list[dict], truth: dict | None = None
) -> set[int]:
    """The directions the agent states for the change: +1 and/or -1, from a `change` column or from words. When
    some result row holds the season figures, only its change column counts (an agent that also gives a monthly
    breakdown has monthly changes of both signs); else every change column of every row.
    """
    out = set()
    season = _season_rows(rows, truth) if truth else []
    for r in season or rows:
        for k, v in r.items():
            if (
                re.search(r"(?i)change|difference|delta", str(k))
                and not (season and _PART_OF_SEASON.search(str(k)))
                and _num(v) is not None
                and abs(_num(v)) >= 0.005
            ):
                out.add(1 if _num(v) > 0 else -1)
    if not out:
        up, down = bool(_UP.search(text)), bool(_DOWN.search(text))
        if up != down:
            out.add(1 if up else -1)
    return out


def check_q2(
    answer_text: str,
    rows: list[dict],
    sql: list[str],
    chain_required: bool = True,
    space_spec=None,
) -> tuple[bool, str]:
    """Q2 is correct when the agent's mean NDVI of the cropland of Lubbock County for the 2023 season and for the
    2024 season are each within `NDVI_TOLERANCE` (0.01) of `Q2_TRUTH`, each read from its own year, and the
    direction of the change it states (a `change` column or words) is the truth's; for the live space the SQL also
    reads a raster and no table outside the live space."""
    t = _need(Q2_TRUTH, "Q2")
    v23, v24 = season_values(answer_text, rows, 2023), season_values(
        answer_text, rows, 2024
    )
    ok23 = any(abs(v - t["ndvi_2023"]) <= NDVI_TOLERANCE + 1e-9 for v in v23)
    ok24 = any(abs(v - t["ndvi_2024"]) <= NDVI_TOLERANCE + 1e-9 for v in v24)
    truth_dir = 1 if t["change"] > 0 else -1
    says = _direction_evidence(answer_text, rows, t)
    if says:
        direction = (
            says == {truth_dir} if abs(t["change"]) >= 0.01 else truth_dir in says
        )
    else:  # nothing stated: two means within 0.01 of the truth fix the direction when the change is wider than that
        direction = ok23 and ok24 and abs(t["change"]) > 2 * NDVI_TOLERANCE
    reads, reads_why = reads_ok(sql, (space_spec or DEFAULT_SPEC).TABLES)
    ok = ok23 and ok24 and direction and (reads or not chain_required)
    return (
        ok,
        f"ndvi_2023={'ok' if ok23 else 'MISS'} (agent {sorted(set(v23))}, truth {t['ndvi_2023']}) "
        f"ndvi_2024={'ok' if ok24 else 'MISS'} (agent {sorted(set(v24))}, truth {t['ndvi_2024']}) "
        f"direction={'ok' if direction else 'MISS'} (agent {sorted(says)}, truth {truth_dir:+d}) {reads_why}",
    )


def _api(x) -> str:
    """An API number as digits only (`42-329-12345` and `4232912345` are the same well)."""
    return re.sub(r"\D", "", str(x))


def _truthy(v) -> bool | None:
    if isinstance(v, bool):
        return v
    s = str(v).strip().lower()
    return (
        True
        if s in ("true", "1", "yes", "y")
        else False if s in ("false", "0", "no", "n") else None
    )


def wells_from_answer(
    text: str, rows: list[dict], candidates: list[str]
) -> tuple[list[str], dict[str, bool]]:
    """The wells the agent lists (API numbers, in order, as digits) and the steep flag it gives each: from the `api`
    column of its rows and its `steep` column (or a slope column over 10 degrees); with no rows, the candidate wells
    named in the answer text."""
    listed, steep = [], {}
    for r in rows:
        key = next((k for k in r if str(k).lower() == "api"), None)
        if key is None or not _api(r[key]):
            continue
        api = _api(r[key])
        listed.append(api)
        flag = next(
            (
                _truthy(r[k])
                for k in r
                if str(k).lower() in ("steep", "is_steep", "on_steep_terrain")
            ),
            None,
        )
        if flag is None:
            slope = next(
                (_num(r[k]) for k in r if re.search(r"(?i)slope", str(k))), None
            )
            flag = None if slope is None else slope > 10
        if flag is not None:
            steep[api] = flag
    if not listed:
        known = {_api(c) for c in candidates}
        for m in re.finditer(r"\b\d{2}-\d{3}-\d{5}\b|\b\d{10,14}\b", text):
            api = _api(m.group(0))
            if api in known and api not in listed:
                listed.append(api)
    return list(dict.fromkeys(listed)), steep


def well_jaccard(
    agent: set[str], ranked: list[tuple[str, tuple]], k: int = WELL_LIMIT
) -> float:
    """Jaccard index of the agent's wells and the first `k` of the truth's ranking `(api, sort value)`. Wells tied
    with the k-th on the sort value are interchangeable: any of them fills a slot the tie leaves open.
    """
    top = ranked[:k]
    if not top:
        return 1.0 if not agent else 0.0
    cut = top[-1][1]
    core = {a for a, v in top if v != cut}
    tied = {a for a, v in ranked if v == cut}
    slots = len(top) - len(core)
    matched = len(agent & core) + min(len(agent & tied), slots)
    union = len(agent) + len(top) - matched
    return matched / union if union else 1.0


_NONE_FOUND = re.compile(
    r"(?i)\b(?:no|zero|none|0)\b[^.\n]{0,40}\bwells?\b|\bwells?\b[^.\n]{0,40}\b(?:none|zero)\b|"
    r"\bno\s+(?:new\s+)?(?:bare|clearing|wells)\b|\bnone (?:were )?found\b|\bnot (?:find|found)\b"
)


# "None ... steep" within one clause (never across `;`, never over an "all": "no well is flat, all are steep" is
# the opposite claim); a bare 0 is a whole number, never the 0 of 0.5.
_ZERO = r"(?<![\d.,])0(?![.,]?\d)"
_CLAUSE = r"(?:(?!\ball\b)[^.\n;]){0,%d}"
_NONE_STEEP = re.compile(
    rf"(?i)\b(?:no|none|zero|{_ZERO})\b{_CLAUSE % 60}\bsteep\b|\bsteep\b{_CLAUSE % 40}\b(?:none|zero|{_ZERO})\b"
    r"|\b(?:is|are|was|were) not (?:on |in )?(?:a |any )?steep\b|\bnot (?:on )?steep\b"
)


def _states_steep_count(text: str, n: int) -> bool:
    """The answer states how many wells are steep: `n` as a whole number within 40 characters of `steep`, or for
    `n` = 0 a sentence saying none is steep."""
    if n == 0:
        return bool(_NONE_STEEP.search(text))
    num = rf"(?<![\d.,]){n}(?![\d.,%])"
    return bool(
        re.search(rf"{num}[^.\n]{{0,40}}\bsteep|\bsteep[^.\n]{{0,40}}{num}", text, re.I)
    )


def check_q4(
    answer_text: str,
    rows: list[dict],
    sql: list[str],
    chain_required: bool = True,
    space_spec=None,
    executed: bool | None = None,
) -> tuple[bool, str]:
    """Q4 is correct when the wells the agent lists match `Q4_TRUTH`: the Jaccard index of its set and the truth's
    top 50 (wells with new bare ground, most first; ties at the cut-off interchangeable) is at least 0.9, or, when
    the agent lists only steep wells, of its set and the truth's top 50 steep ones; and its steep flag agrees for 90%
    or more of the wells both lists hold; an answer with no steep flag must state the truth's steep count (none, when the
    truth has no steep well). Both lists are in the verdict, with the wells the truth dropped (no pixel
    in a buffer) and the share flagged. `executed` says the agent's SQL was re-run and every statement succeeded (an
    empty result is then a real "none found"; a failed re-run is not). When the truth flags NO well, an answer that
    lists none (an executed empty result, or text saying none were found) is correct and one that lists wells is not.
    Otherwise, without rows or named wells nothing can be judged ("unverified")."""
    t = _need(Q4_TRUTH, "Q4")
    agent, flags = wells_from_answer(answer_text, rows, t["candidates"])
    size = f"truth_flagged_wells={len(t['wells'])} truth_steep_wells={sum(bool(w['steep']) for w in t['wells'])}"
    stats = f"truth_dropped_wells={t['dropped_wells']} of {len(t['candidates'])} flag_rate={t['flag_rate']}"
    if not t["wells"]:
        reads, reads_why = reads_ok(sql, (space_spec or DEFAULT_SPEC).TABLES)
        none_found = executed is True or bool(_NONE_FOUND.search(answer_text))
        if agent:
            return (
                False,
                f"wells=MISS the truth flags none, the agent lists {len(agent)} {agent} {size} {stats} {reads_why}",
            )
        if not none_found:
            return (
                False,
                f"unverified: the truth flags none; no executed empty result or none-found answer {size} {stats}",
            )
        ok = reads or not chain_required
        return ok, f"wells=ok none found (truth flags none) {size} {stats} {reads_why}"
    if not agent:
        if executed is True or _NONE_FOUND.search(answer_text):
            return (
                False,
                f"wells=MISS the agent found no wells, the truth flags {len(t['wells'])} {size} {stats}",
            )
        return (
            False,
            f"unverified: no wells in the re-run rows or the answer (run without --no-rerun; or the re-run failed) {size} {stats}",
        )
    ranked = [
        (_api(w["api"]), (w["new_bare_pct"], w["mean_slope_deg"])) for w in t["wells"]
    ]
    steep_of = {_api(w["api"]): bool(w["steep"]) for w in t["wells"]}
    ranked_steep = [(a, v) for a, v in ranked if steep_of[a]]
    aset = set(agent)
    j_all = well_jaccard(aset, ranked)
    steep_only = bool(flags) and all(flags.get(a) for a in agent)
    j_steep = well_jaccard(aset, ranked_steep) if steep_only else None
    common = [a for a in agent if a in steep_of and a in flags]
    agree = (
        sum(flags[a] == steep_of[a] for a in common) / len(common) if common else None
    )
    set_ok = j_all >= WELL_JACCARD_MIN or (
        j_steep is not None and j_steep >= WELL_JACCARD_MIN
    )
    if flags:
        # the agent flags its wells: the flags must agree with the truth's (a flag set that shares no well with the
        # truth proves nothing)
        steep_ok = agree is not None and agree >= WELL_JACCARD_MIN
    else:
        # no steep flag: the text must state the truth's steep count (the question asks which wells are steep)
        steep_ok = _states_steep_count(answer_text, sum(steep_of.values()))
    reads, reads_why = reads_ok(sql, (space_spec or DEFAULT_SPEC).TABLES)
    ok = set_ok and steep_ok and (reads or not chain_required)
    truth_list = [a for a, _ in ranked[:WELL_LIMIT]]
    return (
        ok,
        f"wells={'ok' if set_ok else 'MISS'} jaccard={j_all:.2f}"
        + (f" jaccard_steep_only={j_steep:.2f}" if j_steep is not None else "")
        + f" steep_flags={'ok' if steep_ok else 'MISS'} (agree {'n/a' if agree is None else f'{agree:.2f}'}) "
        f"{stats} {size} agent_wells={len(agent)} {agent} truth_wells={len(truth_list)} {truth_list} {reads_why}",
    )


CHECKS = {
    "Q3": check_q3,
    "Q1": check_q1,
    "Q5n": check_q5n,
    "Q2": check_q2,
    "Q4": check_q4,
}


def rerun_sql(sql: str, warehouse_id: str, client) -> list[dict] | None:
    """Run the agent's SQL on the warehouse and return its rows as dicts: `[]` for a statement that ran and returned
    nothing, `None` for one that failed, timed out or raised (so "found nothing" is not "could not check").
    """
    from databricks.sdk.service.sql import StatementState

    try:
        r = client.statement_execution.execute_statement(
            statement=sql, warehouse_id=warehouse_id, wait_timeout="50s"
        )
        t0 = time.time()
        while (
            r.status.state in (StatementState.PENDING, StatementState.RUNNING)
            and time.time() - t0 < 900
        ):
            time.sleep(3)
            r = client.statement_execution.get_statement(r.statement_id)
        if r.status.state != StatementState.SUCCEEDED:
            return None
        cols = [c.name for c in r.manifest.schema.columns]
        return [
            dict(zip(cols, row)) for row in ((r.result and r.result.data_array) or [])
        ]
    except Exception:
        return None


def summarize(rows: list[dict]) -> list[dict]:
    """One row per (space, question): runs, correct, median and max seconds."""
    out = []
    keys = dict.fromkeys((r["space"], r["question"]) for r in rows)
    for space, question in keys:
        rs = [r for r in rows if (r["space"], r["question"]) == (space, question)]
        secs = sorted(r["seconds"] for r in rs)
        n = len(secs)
        median = (
            secs[n // 2] if n % 2 else round((secs[n // 2 - 1] + secs[n // 2]) / 2, 2)
        )
        out.append(
            {
                "space": space,
                "question": question,
                "runs": n,
                "correct": sum(bool(r["correct"]) for r in rs),
                "median_s": median,
                "max_s": secs[-1],
            }
        )
    return out


def _extra(question: str, executed) -> dict:
    """The keyword only Q4's gate takes: whether the agent's SQL was re-run and every statement succeeded."""
    return {"executed": executed} if question == "Q4" else {}


def rejudge(src: Path, dst: Path, space_spec=None) -> list[dict]:
    """Judge a saved evidence file again with the current gates, without asking Genie anything: the answers,
    SQL and re-run rows are kept, `correct` and `why` are recomputed. Every row is marked `rejudged_offline`.
    """
    sp = space_spec or DEFAULT_SPEC
    examples = sp.EXAMPLES_PRECOMPUTED + sp.EXAMPLES
    if not any(_TRUTH_KEYS.values()):
        load_truths()  # raises TruthsError with a Fix when truths.json is missing or old
    rows = json.loads(Path(src).read_text())
    for r in rows:
        if r["status"] != "COMPLETED":
            continue
        text = "\n".join(r["text"]) if isinstance(r["text"], list) else r["text"]
        ok, why = CHECKS[r["question"]](
            text,
            r["rerun_rows"],
            r["sql"],
            r["space"] == "live",
            space_spec=sp,
            **_extra(r["question"], r.get("rerun_executed")),
        )
        r.update(correct=ok, why=why, verified=bool(r["rerun_rows"]))
        r["novel"], r["similarity"] = (
            novelty(r["sql"], examples) if r["sql"] else (None, None)
        )
        r.update(
            gate_version=GATE_VERSION,
            truths_generated=TRUTHS_META.get("generated"),
            rejudged_offline=True,
        )
    Path(dst).parent.mkdir(parents=True, exist_ok=True)
    Path(dst).write_text(json.dumps(rows, indent=2, default=str))
    return rows


def main(argv=None, client=None) -> list[dict]:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--profile")
    ap.add_argument("--space", choices=["live", "precomputed", "both"], default="live")
    ap.add_argument("--live-id", default=os.environ.get("GENIE_SPACE_ID"))
    ap.add_argument(
        "--precomputed-id", default=os.environ.get("GENIE_SPACE_ID_PRECOMPUTED")
    )
    ap.add_argument(
        "--warehouse-id",
        default=os.environ.get("GENIE_WAREHOUSE_ID"),
        help="SQL warehouse that re-runs the agent's SQL (not needed with --no-rerun)",
    )
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument(
        "--questions",
        default=None,
        help="comma list of Q3, Q1, Q5n, Q2, Q4 (default: all five on each space)",
    )
    ap.add_argument("--no-prewarm", action="store_true")
    ap.add_argument(
        "--no-rerun",
        action="store_true",
        help="judge the answer text only; by default the agent's SQL is re-run and its rows are judged",
    )
    ap.add_argument(
        "--rejudge",
        metavar="EVIDENCE_JSON",
        help="judge a saved evidence file again with the current gates (no Genie calls) and write --out",
    )
    ap.add_argument(
        "--truths",
        default=None,
        help="the ground truths written by truths.py (default: genie/truths.json beside this script)",
    )
    ap.add_argument("--timeout", type=int, default=420)
    ap.add_argument("--out", default="test-logs/raster-genie/evidence.json")
    spec.add_location_args(ap)
    args = ap.parse_args(argv)
    sp = spec.spec(args.catalog, args.schema, args.uc_schema)

    def truths_or_exit(keys):
        try:
            load_truths(args.truths)
            for key in keys:
                _need(_TRUTH_KEYS[_TRUTH_OF_QUESTION[key]], key)
        except TruthsError as exc:
            ap.exit(2, f"run_questions: {exc}\n")

    if args.rejudge:
        truths_or_exit(
            sorted({r["question"] for r in json.loads(Path(args.rejudge).read_text())})
        )
        rows_out = rejudge(Path(args.rejudge), Path(args.out), space_spec=sp)
        print(f"... re-judged {len(rows_out)} rows from {args.rejudge} into {args.out}")
        for r in summarize(rows_out):
            print(
                f"... [{r['space']}] {r['question']}: {r['correct']}/{r['runs']} correct, "
                f"median {r['median_s']} s, max {r['max_s']} s"
            )
        return rows_out

    spaces = {"live": args.live_id, "precomputed": args.precomputed_id}
    chosen = ["live", "precomputed"] if args.space == "both" else [args.space]
    for name in chosen:
        if not spaces[name]:
            ap.error(
                f"the {name} space id is required (--{name}-id or its environment variable)"
            )
    if not args.no_rerun and not args.warehouse_id:
        ap.error("--warehouse-id (or GENIE_WAREHOUSE_ID) is required unless --no-rerun")

    wanted = (
        [k.strip() for k in args.questions.split(",")]
        if args.questions
        else list(QUESTIONS)
    )
    unknown = [k for k in wanted if k not in QUESTIONS]
    if unknown:
        ap.error(f"unknown question(s) {unknown}; choose from {', '.join(QUESTIONS)}")
    truths_or_exit(wanted)

    if client is None:
        from databricks.sdk import WorkspaceClient

        client = WorkspaceClient(profile=args.profile)

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    rows_out: list[dict] = []
    for name in chosen:
        space_id = spaces[name]
        strict = name == "live"  # the live space must show the GeoBrix chain
        keys = wanted
        if not args.no_prewarm:
            for q in PREWARM:
                a = ask(space_id, q, client=client, timeout_s=args.timeout)
                print(
                    f"... [{name}] pre-warm {a['status']} in {a['seconds']} s: {q[:70]}"
                )
        for key in keys:
            q = QUESTIONS[key]
            for run in range(1, args.runs + 1):
                a = ask(space_id, q, client=client, timeout_s=args.timeout)
                text = clean_text("\n".join(a["text"]))
                rows: list[dict] = []
                executed = None  # every re-run statement succeeded (an empty result counts); None: not re-run
                if not args.no_rerun and a["sql"]:
                    results = [
                        rerun_sql(statement, args.warehouse_id, client)
                        for statement in a["sql"]
                    ]
                    executed = all(x is not None for x in results)
                    for x in results:
                        rows += x or []
                ok, why = (
                    (False, a["error"] or "no answer")
                    if a["status"] != "COMPLETED"
                    else CHECKS[key](
                        text,
                        rows,
                        a["sql"],
                        strict,
                        space_spec=sp,
                        **_extra(key, executed),
                    )
                )
                print(
                    f"... [{name}] {key} run {run}: {a['status']} in {a['seconds']} s, correct={ok} ({why})"
                )
                novel, sim = (
                    novelty(a["sql"], sp.EXAMPLES_PRECOMPUTED + sp.EXAMPLES)
                    if a["sql"]
                    else (None, None)
                )
                rows_out.append(
                    {
                        "space": name,
                        "space_id": space_id,
                        "question": key,
                        "run": run,
                        "status": a["status"],
                        "seconds": a["seconds"],
                        "correct": ok,
                        "why": why,
                        "verified": bool(rows),
                        "gate_version": GATE_VERSION,
                        "truths_generated": TRUTHS_META.get("generated"),
                        "rejudged_offline": False,
                        "novel": novel,
                        "similarity": sim,
                        "sql": a["sql"],
                        "text": [clean_text(t) for t in a["text"]],
                        "rerun_executed": executed,
                        "rerun_rows": rows[:100],
                        "error": a["error"],
                        "conversation_id": a["conversation_id"],
                    }
                )
                out.write_text(
                    json.dumps(rows_out, indent=2, default=str)
                )  # keep partial runs
    print(f"... wrote {out}")
    for r in summarize(rows_out):
        print(
            f"... [{r['space']}] {r['question']}: {r['correct']}/{r['runs']} correct, "
            f"median {r['median_s']} s, max {r['max_s']} s"
        )
    return rows_out


if __name__ == "__main__":
    main()
