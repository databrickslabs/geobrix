"""No SQL of the series calls a `gbx_rst_*` function inside a generator.

A session registers some `gbx_rst_*` functions as SQL functions, and Spark refuses a SQL function in a generator
(`[UNSUPPORTED_SQL_UDF_USAGE] Using SQL function gbx_rst_avg in Generate is not supported`), as Unity Catalog refuses a
function in `stack`, `explode` or `posexplode`. The rule: compute every `gbx_rst_*` value first, in a CTE, then unpivot or
explode plain columns. The one call proven to work in a generator block is `gbx_rst_align_to` in the SELECT list of a
`LATERAL VIEW explode` block (notebook 01 and 06). This test scans every SQL string of notebooks 01 to 06 and of
`land/*.py`."""

import ast
import json
import re
from pathlib import Path


NB_DIR = Path(__file__).resolve().parents[2]
LAND_DIR = Path(__file__).resolve().parents[1] / "land"

GENERATORS = (
    "stack",
    "explode",
    "explode_outer",
    "posexplode",
    "posexplode_outer",
    "inline",
    "inline_outer",
)
#: The gbx_rst_ function proven inside a LATERAL VIEW explode block.
PROVEN_IN_EXPLODE = {"gbx_rst_align_to"}
#: A SELECT list of a LATERAL VIEW block that ran in a session in notebook 01's harvested run, so a session accepts it
#: (the generator's own argument, `counts`, is a plain column). Unity Catalog refuses it, which is why notebook 06 and the
#: bundle compute those values in a step of their own. (notebook, text of the LATERAL VIEW line)
SESSION_PROVEN = {
    ("01_smokehouse_creek.ipynb", "LATERAL VIEW posexplode(counts) h AS pos, n")
}
_FN = re.compile(r"\bgbx_rst_\w+")


def _strip_comments(sql: str) -> str:
    return re.sub(r"--[^\n]*", "", sql)


def _depths(sql: str):
    depth, out = 0, []
    for ch in sql:
        if ch == ")":
            depth -= 1
        out.append(depth)
        if ch == "(":
            depth += 1
    return out


def _balanced(sql: str, open_at: int) -> str:
    """The text between the parenthesis at `open_at` and its partner."""
    depth = 0
    for i in range(open_at, len(sql)):
        if sql[i] == "(":
            depth += 1
        elif sql[i] == ")":
            depth -= 1
            if depth == 0:
                return sql[open_at + 1 : i]
    return sql[open_at + 1 :]


def findings(sql: str, where: str = ""):
    """Each way `sql` calls a gbx_rst_ function inside a generator, as text. `where` is the file the string is from."""
    sql = _strip_comments(sql)
    if "gbx_rst_" not in sql:
        return []
    out = []
    # 1. a gbx_rst_ call in the arguments of stack(, explode(, posexplode(, inline(
    for m in re.finditer(r"\b(%s)\s*\(" % "|".join(GENERATORS), sql, re.I):
        name = m.group(1).lower()
        args = _balanced(sql, m.end() - 1)
        names = set(_FN.findall(args))
        allowed = PROVEN_IN_EXPLODE if name.startswith("explode") else set()
        bad = sorted(names - allowed)
        if bad:
            out.append(f"{name}( takes {', '.join(bad)} in its arguments")
    # 2. a gbx_rst_ call in the SELECT list of a block that has a LATERAL VIEW
    depth = _depths(sql)
    for m in re.finditer(r"\bLATERAL\s+VIEW\s+(\w+)", sql, re.I):
        d, kind = depth[m.start()], m.group(1).lower()
        if any(
            where.startswith(nb) and sql[m.start() :].startswith(line)
            for nb, line in SESSION_PROVEN
        ):
            continue
        selects = [
            s
            for s in re.finditer(r"\bSELECT\b", sql[: m.start()], re.I)
            if depth[s.start()] == d
        ]
        if not selects:
            continue
        start = selects[-1].end()
        end = next(
            (
                start + f.start()
                for f in re.finditer(r"\bFROM\b", sql[start:], re.I)
                if depth[start + f.start()] == d
            ),
            m.start(),
        )
        names = set(_FN.findall(sql[start:end]))
        allowed = PROVEN_IN_EXPLODE if kind.startswith("explode") else set()
        bad = sorted(names - allowed)
        if bad:
            out.append(
                f"the SELECT list of a LATERAL VIEW {kind} block calls {', '.join(bad)}"
            )
    return out


# ---- the scanner itself ----------------------------------------------------------------------------------------------


# The index-summary SQL as notebook 03 first wrote it: a gbx_rst_ call in each argument of stack().
OLD_INDEX_SUMMARY_SQL = """
WITH indexed AS (SELECT asset_id, gbx_rst_ndvi(tile, red, nir) AS ndvi FROM reads)
SELECT asset_id,
       stack(3,
         'ndvi', gbx_rst_avg(ndvi)[0], gbx_rst_histogram(ndvi, 200, -1.0, 1.0, false)['band_1'],
                 gbx_rst_pixelcount(ndvi)[0], CAST(gbx_rst_width(ndvi) AS BIGINT) * gbx_rst_height(ndvi)
       ) AS (index_name, mean, counts, valid_px, total_px)
FROM indexed
"""


def test_the_scanner_catches_the_old_index_summary_sql():
    found = findings(OLD_INDEX_SUMMARY_SQL)
    assert found and "gbx_rst_avg" in found[0] and found[0].startswith("stack(")


def test_the_scanner_catches_a_function_in_the_other_generators_and_in_a_lateral_select():
    assert findings("SELECT explode(gbx_rst_subdivide(t, 5)) FROM x")
    assert findings("SELECT posexplode(gbx_rst_histogram(t, 5)['band_1']) FROM x")
    assert findings("SELECT inline(gbx_rst_metadata(t)) FROM x")
    assert findings(
        "SELECT gbx_rst_avg(x) AS a FROM d LATERAL VIEW explode(d.ts) e AS x"
    )
    assert findings(
        "SELECT gbx_rst_avg(x) AS a FROM d LATERAL VIEW posexplode(d.ts) e AS p, x"
    )
    assert findings(
        "SELECT gbx_rst_align_to(x, u) AS a FROM d LATERAL VIEW posexplode(d.ts) e AS p, x"
    )
    # a long SELECT list after a long prefix: the call is the last item, the scan must still reach it
    pad = "WITH c AS (SELECT 1 AS z FROM q), dd AS (SELECT 2 AS y FROM w) "
    cols = ", ".join(f"col{i}" for i in range(30))
    tail = " FROM d LATERAL VIEW explode(d.ts) e AS x"
    assert findings(f"{pad}SELECT {cols}, gbx_rst_avg(x) AS a{tail}")
    assert findings(f"{pad}SELECT gbx_rst_avg(x) AS a, {cols}{tail}")
    assert not findings(f"{pad}SELECT {cols}{tail}")


def test_the_scanner_lets_the_proven_pattern_and_plain_columns_through():
    assert not findings(
        "SELECT gbx_rst_align_to(x, g.u) AS a FROM d g LATERAL VIEW explode(g.ts) e AS x"
    )
    assert not findings(
        "WITH m AS (SELECT gbx_rst_avg(t)[0] AS a, gbx_rst_pixelcount(t)[0] AS n FROM r) "
        "SELECT stack(2, 'a', a, 'n', n) AS (k, v) FROM m"
    )
    assert not findings(
        "SELECT n FROM (SELECT gbx_rst_histogram(t, 5)['band_1'] AS c FROM r) LATERAL VIEW posexplode(c) h AS pos, n"
    )
    assert not findings("-- stack(gbx_rst_avg(t)) is refused\nSELECT 1")


# ---- every SQL string of the series ------------------------------------------------------------------------------------


def _strings(source: str):
    """Every string constant of a Python source; an f-string's pieces are joined with a stand-in for each value."""
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            yield node.value
        elif isinstance(node, ast.JoinedStr):
            yield "".join(
                v.value if isinstance(v, ast.Constant) else "0" for v in node.values
            )


def _notebook_strings():
    for path in sorted(NB_DIR.glob("0[1-6]_*.ipynb")):
        for i, cell in enumerate(json.loads(path.read_text())["cells"]):
            if cell["cell_type"] != "code":
                continue
            src = "".join(cell["source"])
            if src.lstrip().startswith("%sql"):
                yield f"{path.name} cell {i}", src
            elif not src.startswith("%"):
                for s in _strings(src):
                    yield f"{path.name} cell {i}", s


def _land_strings():
    for path in sorted(LAND_DIR.glob("*.py")):
        for s in _strings(path.read_text()):
            yield path.name, s


def test_the_scan_covers_the_notebooks_and_the_land_modules():
    names = {n.split(" ")[0] for n, _ in _notebook_strings()}
    assert {
        "01_smokehouse_creek.ipynb",
        "03_focus_enhanced.ipynb",
        "06_extras.ipynb",
    } <= names
    assert {"ledger.py", "scenes.py"} <= {n for n, _ in _land_strings()}
    sql = [s for _, s in _notebook_strings() if "gbx_rst_" in s and "LATERAL VIEW" in s]
    assert sql, "the proven explode pattern should be among the scanned strings"


def test_no_sql_calls_a_gbx_rst_function_inside_a_generator():
    bad = [
        (where, f)
        for where, s in [*_notebook_strings(), *_land_strings()]
        for f in findings(s, where)
    ]
    assert not bad, bad


def test_notebook_03_unpivots_plain_columns():
    src = next(
        "".join(c["source"])
        for c in json.loads((NB_DIR / "03_focus_enhanced.ipynb").read_text())["cells"]
        if c["cell_type"] == "code" and "SUMMARY_SQL = " in "".join(c["source"])
    )
    sql = next(s for s in _strings(src) if "stack(3" in s)
    args = _balanced(sql, sql.index("stack(3") + 5)
    assert "gbx_rst_" not in args and "ndvi_avg" in args and "nbr_total" in args
    measured = sql[: sql.index("stack(3")]
    for name in ("avg", "hist", "px", "total"):
        for ix in ("ndvi", "savi", "nbr"):
            assert f"AS {ix}_{name}" in measured
