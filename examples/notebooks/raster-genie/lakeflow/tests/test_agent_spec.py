"""agent_spec: the slice Genie Agent's tables, functions, text and examples hold together."""

import json
import re
import sys
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve()
_REPO = _HERE.parents[5]
sys.path.insert(0, str(_HERE.parents[2] / "genie"))
import agent_spec as spec  # noqa: E402

MANIFEST = _REPO / "python/geobrix/src/databricks/labs/gbx/manifest/functions.json"
FUNCTION_NAME = re.compile(r"[\w.]*gbx_\w+")


@pytest.fixture(scope="module")
def l4_names():
    rows = json.loads(MANIFEST.read_text())["functions"]
    return {r["sql_name"] for r in rows if "L4" in r.get("levels", {})}


SURFACE = [
    "raster_metadata",
    "raster_stats",
    "raster_index_stats",
    "raster_terrain_stats",
    "raster_histogram",
    "raster_change",
    "raster_zonal",
]


def _gbx(functions):
    return [f for f in functions if f.split(".")[-1].startswith("gbx_rst_")]


def test_every_function_is_qualified_and_an_l4_function(l4_names):
    assert spec.FUNCTIONS and len(set(spec.FUNCTIONS)) == len(spec.FUNCTIONS)
    for fq in _gbx(spec.FUNCTIONS):
        catalog, schema, name = fq.split(".")
        assert (catalog, schema) == ("geospatial_catalog", "geobrix_uc"), fq
        assert (
            name in l4_names
        ), f"{name} has no L4 (Unity Catalog) level in the manifest"
    # the generated surface lives in the data schema, beside the tables
    surface = [f for f in spec.FUNCTIONS if f not in _gbx(spec.FUNCTIONS)]
    assert surface == [f"geospatial_catalog.raster_genie.{n}" for n in SURFACE]


def test_instruction_count_is_within_the_genie_limit():
    # functions + examples + 1 text block; tables do not count
    assert spec.INSTRUCTION_COUNT == len(spec.FUNCTIONS) + len(spec.EXAMPLES) + 1
    assert spec.INSTRUCTION_COUNT <= 100
    assert (
        spec.INSTRUCTION_COUNT_PRECOMPUTED
        == len(spec.FUNCTIONS_PRECOMPUTED) + len(spec.EXAMPLES_PRECOMPUTED) + 1
    )
    assert spec.INSTRUCTION_COUNT_PRECOMPUTED <= 100


def test_tables_are_qualified():
    assert spec.TABLES and spec.TABLES_PRECOMPUTED
    for t in (*spec.TABLES, *spec.TABLES_PRECOMPUTED):
        assert t.startswith("geospatial_catalog.raster_genie."), t


def _balanced(sql: str) -> bool:
    depth = 0
    for ch in re.sub(r"'[^']*'", "", sql):  # ignore parens inside string literals
        depth += ch == "("
        depth -= ch == ")"
        if depth < 0:
            return False
    return depth == 0


ALL_EXAMPLES = list(dict.fromkeys([*spec.EXAMPLES, *spec.EXAMPLES_PRECOMPUTED]))


@pytest.mark.parametrize("question,sql", ALL_EXAMPLES)
def test_example_sql_is_well_formed(question, sql):
    assert question.strip()
    body = sql.strip()
    assert re.match(r"(?is)(with|select)\b", body), question
    assert re.search(r"(?i)\bselect\b", body)
    assert _balanced(body), question
    assert not body.endswith(";")


@pytest.mark.parametrize("question,sql", ALL_EXAMPLES)
def test_example_functions_and_tables_are_qualified_and_attached(question, sql):
    for m in FUNCTION_NAME.finditer(sql):
        assert m.group(0) in {
            f for f in spec.FUNCTIONS
        }, f"{m.group(0)} is not an attached, qualified function"
    # every table is referenced with its full name; the CTE names of an example are not tables
    for t in (
        "rasters",
        "aois",
        "s2_scene_assets",
        "coverage",
        "wells",
        "population_bg",
        "index_summary",
        "burn_severity_summary",
    ):
        for m in re.finditer(rf"(?i)\b(from|join)\s+((?:[\w]+\.)*{t})\b", sql):
            assert m.group(2).startswith("geospatial_catalog.raster_genie."), (
                question,
                m.group(2),
            )


@pytest.mark.parametrize("question,sql", ALL_EXAMPLES)
def test_examples_pass_file_and_geometry_directly(question, sql):
    assert not re.search(r"(?i)\bas\s+file\b", sql), question
    assert "'NULL'" not in sql, question


@pytest.mark.parametrize("t", [spec.TEXT, spec.TEXT_PRECOMPUTED])
def test_text_says_to_pass_file_and_geom_directly_and_never_cast_to_file(t):
    assert "rasters.file" in t and "aois.geom" in t
    assert re.search(r"NEVER wrap them in CAST\(\.\.\. AS FILE\)", t)
    assert "Never pass the string 'NULL'" in t
    assert "geospatial_catalog.geobrix_uc.gbx_rst_" in t  # tells the agent to qualify
    assert "ST_ASGEOJSON" in t


@pytest.mark.parametrize("t", [spec.TEXT, spec.TEXT_PRECOMPUTED])
def test_text_functions_are_attached(t):
    for m in re.finditer(r"geospatial_catalog\.geobrix_uc\.gbx_rst_\w+", t):
        assert m.group(0) in spec.FUNCTIONS or m.group(0).endswith("gbx_rst_<name>")


@pytest.mark.parametrize("variant", ["live", "precomputed"])
def test_the_space_builds_and_counts_match(variant):
    from databricks.labs.gbx.genie.space import build_serialized_space

    tables, functions, text, examples = spec.VARIANTS[variant]
    s = build_serialized_space(tables, functions, text, examples)
    ins = s["instructions"]
    assert len(ins["sql_functions"]) == len(functions)
    assert len(ins["example_question_sqls"]) == len(examples)
    assert len(ins["text_instructions"]) == 1
    assert len(s["data_sources"]["tables"]) == len(tables)


def test_no_precomputed_result_is_in_the_live_space():
    assert not any("burn_severity_summary" in t for t in spec.TABLES)
    assert "burn_severity_summary" not in spec.TEXT
    for _, sql in spec.EXAMPLES:
        assert "burn_severity_summary" not in sql


def test_the_precomputed_space_is_the_live_one_plus_the_saved_table():
    assert spec.TABLES_PRECOMPUTED[: len(spec.TABLES)] == spec.TABLES
    extra = spec.TABLES_PRECOMPUTED[len(spec.TABLES) :]
    assert extra == ["geospatial_catalog.raster_genie.burn_severity_summary"]
    assert spec.FUNCTIONS_PRECOMPUTED == spec.FUNCTIONS
    assert "burn_severity_summary" in spec.TEXT_PRECOMPUTED
    assert re.search(r"(?i)read burn_severity_summary", spec.TEXT_PRECOMPUTED)
    assert any("burn_severity_summary" in sql for _, sql in spec.EXAMPLES_PRECOMPUTED)
    # the live chain stays available in the precomputed space, for a recompute
    assert any(
        "gbx_rst_nbr" in sql and "burn_severity_summary" not in sql
        for _, sql in spec.EXAMPLES_PRECOMPUTED
    )


def test_the_variants_map_to_the_constants():
    assert spec.VARIANTS["live"] == (
        spec.TABLES,
        spec.FUNCTIONS,
        spec.TEXT,
        spec.EXAMPLES,
    )
    assert set(spec.VARIANTS) == {"live", "precomputed"}


def _example(prefix: str) -> str:
    return next(sql for q, sql in spec.EXAMPLES if q.startswith(prefix))


def test_the_severity_example_is_the_live_geobrix_chain():
    sql = _example("How much land burned")
    for fn in ("fromfile", "nbr", "mapalgebra", "merge", "histogram", "pixelwidth"):
        assert f"gbx_rst_{fn}" in sql, fn
    assert "geospatial_catalog.raster_genie.rasters" in sql


def test_the_coverage_example_makes_a_live_read():
    sql = _example("What imagery and elevation")
    assert "raster_genie.coverage" in sql
    assert (
        "gbx_rst_fromfile" in sql
        and "gbx_rst_pixelwidth" in sql
        and "gbx_rst_pixelcount" in sql
    )


def test_the_text_is_consistent_and_teaches_the_method():
    for t in (spec.TEXT, spec.TEXT_PRECOMPUTED):
        assert "one self-contained SQL statement for each part of a question" in t
        assert "Compute every number in SQL" in t
        assert "never convert it to WKB or WKT" in t
        assert "1.3 to 2.5 minutes" in t
        assert "about a minute" not in t
        assert "as it is" not in t  # the example is adapted, not copied
        assert "adapt" in t and "aois" in t
        assert "kind = 'county'" in t
    # the method behind a question about any area: dNBR, the ring offset, the classes
    for word in (
        "dNBR",
        "ring",
        "offset",
        "Key and Benson",
        "gbx_rst_mapalgebra",
        "gbx_rst_histogram",
    ):
        assert word in spec.TEXT, word


def test_the_headline_numbers_are_sql_output_not_arithmetic():
    sev = _example("How much land burned")
    assert re.search(
        r"(?s)sum\(CASE WHEN pos \+ 1 >= 2 THEN n END\) OVER \(\).*AS low_or_worse_acres",
        sev,
    )
    summary = next(
        sql for q, sql in spec.EXAMPLES_PRECOMPUTED if "burn_severity_summary" in sql
    )
    assert "AS low_or_worse_acres" in summary
    people = _example("How many people")
    assert (
        re.search(r"gbx_rst_avg\(t\) AS avg_values", people)
        and "gbx_rst_pixelcount" in people
    )
    assert not re.search(r"\d\.\d{4,}\s*\*", people)  # no typed-in constant


def test_no_example_answers_the_composition_question():
    # the novel question (average burn severity of a county and its acres) is left to the agent
    for q, sql in (*spec.EXAMPLES, *spec.EXAMPLES_PRECOMPUTED):
        assert "Hutchinson" not in q and "Hutchinson" not in sql
        assert (
            "county" not in q.lower() or "Carson" in q or "Gray" in q or "Lubbock" in q
        )


class _FakeApi:
    """GET list + GET one over a dict of {space_id: (title, stored parent_path)}; records writes."""

    def __init__(self, spaces):
        self.spaces = spaces
        self.writes = []

    def do(self, method, path, query=None, body=None):
        if method != "GET":
            self.writes.append((method, path))
            return {}
        if path.endswith("/spaces"):
            return {
                "spaces": [
                    {"space_id": i, "title": t} for i, (t, _) in self.spaces.items()
                ]
            }
        sid = path.rsplit("/", 1)[1]
        return {"space_id": sid, "parent_path": self.spaces[sid][1]}


class _FakeClient:
    def __init__(self, spaces):
        self.api_client = _FakeApi(spaces)


@pytest.mark.parametrize(
    "stored",
    [
        "/Users/me@x.com/geobrix/raster-genie",
        "/Workspace/Users/me@x.com/geobrix/raster-genie",
        "/Users/me@x.com/geobrix/raster-genie/",
    ],
)
@pytest.mark.parametrize(
    "asked",
    [
        "/Workspace/Users/me@x.com/geobrix/raster-genie",
        "/Users/me@x.com/geobrix/raster-genie",
    ],
)
def test_find_space_matches_the_folder_with_or_without_the_workspace_prefix(
    stored, asked
):
    import seed_agent

    client = _FakeClient(
        {"s1": ("T", stored), "s2": ("Other", stored), "s3": ("T", "/Users/x/else")}
    )
    assert seed_agent.find_space(client, "T", asked) == "s1"
    assert seed_agent.find_space(client, "Missing", asked) is None
    assert client.api_client.writes == []


# --- another catalog and schema: every qualified name follows ----------------------------------------------------------

_OTHER = ("my_cat", "my_data", "my_fns")


def _qualified_names(built):
    """Every catalog-qualified name in a built spec: tables, functions and each name in the text and the SQL."""
    texts = [built.TEXT, built.TEXT_PRECOMPUTED]
    texts += [sql for _, sql in built.EXAMPLES + built.EXAMPLES_PRECOMPUTED]
    found = set(built.TABLES + built.TABLES_PRECOMPUTED + built.FUNCTIONS)
    for t in texts:
        found |= set(re.findall(r"\b\w+\.\w+\.\w+", t))
    return found


def test_the_defaults_are_the_module_constants():
    built = spec.spec()
    assert built.TABLES == spec.TABLES and built.FUNCTIONS == spec.FUNCTIONS
    assert built.TEXT == spec.TEXT and built.EXAMPLES == spec.EXAMPLES
    assert built.VARIANTS == spec.VARIANTS


def test_an_override_reaches_every_qualified_name():
    catalog, schema, uc_schema = _OTHER
    built = spec.spec(catalog, schema, uc_schema)
    names = _qualified_names(built)
    assert names, "no qualified name found"
    for name in names:
        c, s, _ = name.split(".")
        assert c == catalog and s in (schema, uc_schema), name
    assert all(t.startswith(f"{catalog}.{schema}.") for t in built.TABLES_PRECOMPUTED)
    assert all(
        f.startswith(f"{catalog}.{uc_schema}.gbx_rst_") for f in _gbx(built.FUNCTIONS)
    )
    assert [f for f in built.FUNCTIONS if f not in _gbx(built.FUNCTIONS)] == [
        f"{catalog}.{schema}.{n}" for n in SURFACE
    ]
    for variant in ("live", "precomputed"):
        tables, functions, text, examples = built.VARIANTS[variant]
        assert tables[0].startswith(f"{catalog}.{schema}.")
        assert functions == built.FUNCTIONS
        assert f"{catalog}.{uc_schema}.gbx_rst_fromfile" in text
        assert all(f"{catalog}." in sql for _, sql in examples)
    assert built.INSTRUCTION_COUNT == spec.INSTRUCTION_COUNT


def test_no_default_name_leaks_when_overridden():
    built = spec.spec(*_OTHER)
    blob = "\n".join(
        [
            built.TEXT,
            built.TEXT_PRECOMPUTED,
            *built.TABLES_PRECOMPUTED,
            *built.FUNCTIONS,
        ]
        + [sql for _, sql in built.EXAMPLES + built.EXAMPLES_PRECOMPUTED]
    )
    for default in (spec.CATALOG, spec.DATA_SCHEMA, spec.UC_SCHEMA):
        assert default not in blob, default
    assert "{T}" not in blob and "{G}" not in blob


@pytest.mark.parametrize("bad", ["", "a.b", "a b", "x`y", "c;DROP"])
def test_a_name_that_is_not_plain_is_refused(bad):
    with pytest.raises(ValueError, match="Fix:"):
        spec.spec(catalog=bad)


# --- terrain, land cover, wells and the generated surface ---------------------------------------------------------------


def test_instruction_budget_under_cap():
    s = spec.spec("c", "s", "u")
    for v in spec.VARIANTS:
        tables, functions, text, examples = s.VARIANTS[v]
        n = (
            len(functions) + len(examples) + 1
        )  # each function, each example, one text block
        assert n <= 100, (v, n)


def test_terrain_tables_functions_and_questions():
    s = spec.spec("c", "s", "u")
    assert {"wells", "population_bg", "index_summary"} <= {
        t.split(".")[-1] for t in s.TABLES
    }
    names = {f.split(".")[-1] for f in s.FUNCTIONS}
    assert {
        "gbx_rst_slope",
        "gbx_rst_aspect",
        "gbx_rst_tpi",
        "gbx_rst_tri",
        "gbx_rst_hillshade",
        "gbx_rst_land_cover",
        "gbx_rst_ndwi",
        *SURFACE,
    } <= names
    for variant in ("live", "precomputed"):
        qs = " ".join(q for q, _ in s.VARIANTS[variant][3])
        for word in ("Lubbock", "Permian", "Austin", "Hill Country", "Rank"):
            assert word in qs, (variant, word)


def test_every_function_an_example_or_the_text_uses_is_attached():
    blob = "\n".join([spec.TEXT, *(sql for _, sql in spec.EXAMPLES)])
    used = set(re.findall(r"geospatial_catalog\.raster_genie\.(raster_\w+)", blob))
    assert used == set(SURFACE)  # the text names all seven; the examples call two
    for name in used:
        assert f"geospatial_catalog.raster_genie.{name}" in spec.FUNCTIONS


# own arguments of each surface function, after the six shared ones; resolution comes last
_SURFACE_ARGS = {
    "raster_metadata": 0,
    "raster_stats": 2,
    "raster_index_stats": 2,
    "raster_terrain_stats": 2,
    "raster_histogram": 4,
    "raster_change": 4,
    "raster_zonal": 2,
}


def _call_args(sql: str, name: str):
    """The top-level arguments of each call of `name` in `sql`."""
    out = []
    for m in re.finditer(rf"raster_genie\.{name}\(", sql):
        depth, args, cur, i, quoted = 1, [], "", m.end(), False
        while depth:
            ch = sql[i]
            if ch == "'":
                quoted = not quoted
            if not quoted:
                depth += ch == "("
                depth -= ch == ")"
            if ch == "," and depth == 1 and not quoted:
                args.append(cur.strip())
                cur = ""
            elif depth:
                cur += ch
            i += 1
        args.append(cur.strip())
        out.append(args)
    return out


def test_surface_calls_pass_every_argument_and_never_null():
    calls = 0
    for _, sql in spec.EXAMPLES:
        for name, own in _SURFACE_ARGS.items():
            for args in _call_args(sql, name):
                calls += 1
                assert len(args) == 6 + own + 1, (name, args)
                assert all(a.upper() != "NULL" for a in args), (name, args)
                assert args[1] != "NULL"
    assert calls >= 2


def test_surface_area_arguments_use_a_string_never_a_geometry_column():
    for _, sql in spec.EXAMPLES:
        for name in _SURFACE_ARGS:
            for args in _call_args(sql, name):
                area = args[1]
                assert (
                    area.startswith("'")
                    or area.startswith("(SELECT st_astext(")
                    or re.fullmatch(r"\w+\.wkt", area)
                ), area
        # a LATERAL call reads a STRING wkt built in a CTE
        for m in re.finditer(r"(?i)LATERAL\s+geospatial_catalog\.raster_genie", sql):
            assert re.search(r"st_astext\(geom\) AS wkt", sql)
    assert "Never use LATERAL over a GEOMETRY column" in spec.TEXT


_LAST_WINS = re.compile(r"(?i)last[- ](tile[- ])?(in[a-z ]*order )?wins?")


@pytest.mark.parametrize(
    "name,blob",
    [
        ("text", spec.TEXT),
        ("text_pre", spec.TEXT_PRECOMPUTED),
        *[(q[:40], sql) for q, sql in ALL_EXAMPLES],
    ],
)
def test_no_overlap_is_left_to_a_plain_merge(name, blob):
    # a mosaic made of gbx_rst_merge(collect_list(...)) alone keeps one tile's value where assets overlap
    assert not _LAST_WINS.search(blob), name
    if "gbx_rst_merge(collect_list(" in blob:
        assert "gbx_rst_align_to" in blob and "gbx_rst_combineavg" in blob, name


def test_the_text_teaches_the_overlap_mean_and_the_savi_scale():
    for t in (spec.TEXT, spec.TEXT_PRECOMPUTED):
        assert "gbx_rst_combineavg(collect_list(aligned))" in t
        assert "LATERAL VIEW explode" in t and "never inside transform" in t
        assert "gbx_rst_savi(tile, red, nir, 5000.0)" in t and "1.5 / 5001" in t
    # the raw chains of the examples use the same pattern
    sev = _example("How much land burned")
    for fn in ("merge", "align_to", "combineavg"):
        assert f"gbx_rst_{fn}" in sev
    assert "LATERAL VIEW explode(g.ts)" in sev


def test_the_text_says_surface_first_and_wells_are_not_all_wells():
    t = spec.TEXT
    assert "call a surface function first" in t
    assert "28,835 wells, not every well in Texas" in t
    assert "at most 6 assets" in t and "never NULL" in t


@pytest.fixture(scope="module")
def sql_parser():
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    try:
        session = (
            SparkSession.builder.master("local[1]")
            .appName("agent-spec-parse")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
    except Exception as e:  # no JVM on this host
        pytest.skip(f"no local Spark: {e}")
    yield session._jsparkSession.sessionState().sqlParser()
    session.stop()


@pytest.mark.parametrize("question,sql", ALL_EXAMPLES)
def test_example_sql_parses_with_spark(sql_parser, question, sql):
    filled = spec.spec("main", "data", "fns")
    for q, text in (*filled.EXAMPLES, *filled.EXAMPLES_PRECOMPUTED):
        if q == question:
            # the open-source parser refuses a qualified table function name, which Unity Catalog accepts
            text = re.sub(r"\b\w+\.\w+\.(raster_\w+)\(", r"\1(", text)
            sql_parser.parsePlan(text)  # raises ParseException on bad SQL
            return
    pytest.fail(f"{question} is in no variant")


def test_the_title_is_the_variants_unless_one_is_given(monkeypatch):
    import seed_agent

    seen = []

    def fake_apply(
        title, warehouse_id, parent_path, serialized, space_id=None, client=None
    ):
        seen.append(title)
        return "sp1"

    monkeypatch.setattr(seed_agent, "apply_space", fake_apply)
    monkeypatch.setattr(seed_agent, "find_space", lambda *a, **k: None)
    base = ["--warehouse-id", "w", "--parent-path", "/Users/me/x"]
    seed_agent.main(base + ["--variant", "precomputed"], client=object())
    seed_agent.main(base + ["--title", "Texas raster (live)"], client=object())
    assert seen == [seed_agent.TITLES["precomputed"], "Texas raster (live)"]
    # the defaults are the titles notebooks 05 and 06 seed, so the script updates the series' agents
    for nb in ("05_genie_agent", "06_extras"):
        cells = json.loads((Path(__file__).resolve().parents[2] / f"{nb}.ipynb").read_text())["cells"]
        line = next(
            ln
            for c in cells
            if c["cell_type"] == "code"
            for ln in "".join(c["source"]).splitlines()
            if ln.startswith("TITLES = ")
        )
        assert line == f"TITLES = {seed_agent.TITLES!r}".replace("'", '"'), nb


# --- cost: one read for an area, a clip for each well or block group ----------------------------------------------------


def _ctes(sql: str) -> dict:
    """{name: body} of the top-level CTEs; each starts a line as `name AS (` or `WITH name AS (`."""
    marks = list(re.finditer(r"(?m)^(?:WITH )?(\w+) AS \(", sql))
    return {
        m.group(1): sql[
            m.end() : (marks[i + 1].start() if i + 1 < len(marks) else len(sql))
        ]
        for i, m in enumerate(marks)
    }


def _per_row_sets(ctes: dict) -> set:
    """The CTEs that hold one row for each well or block group: they read wells or population_bg, or such a CTE."""
    rows = {
        n
        for n, b in ctes.items()
        if re.search(r"(?i)\b(from|join)\s+(\w+\.)*(wells|population_bg)\b", b)
    }
    grew = True
    while grew:
        grew = False
        for n, b in ctes.items():
            if n not in rows and any(
                re.search(rf"(?i)\b(from|join)\s+{r}\b", b) for r in rows
            ):
                rows.add(n)
                grew = True
    return rows


_PER_ROW_QUESTIONS = (
    "Which wells",
    "Where on the Austin edge",
    "Where in the Hill Country",
)


def test_no_read_runs_once_for_each_well_or_block_group():
    checked = 0
    for q, sql in spec.EXAMPLES:
        ctes = _ctes(sql)
        rows = _per_row_sets(ctes)
        if q.startswith(_PER_ROW_QUESTIONS):
            assert rows, q  # the detector finds the per-row sets
            checked += 1
        for name in rows:
            assert "gbx_rst_fromfile" not in ctes[name], (q, name)
    assert checked == 3


def test_a_per_row_set_only_clips_and_measures():
    # per well or block group: gbx_rst_clip, then avg and pixelcount; the pixel area comes from a one-row CTE
    for q, sql in spec.EXAMPLES:
        if not q.startswith(_PER_ROW_QUESTIONS):
            continue
        ctes = _ctes(sql)
        calls = 0
        for name in _per_row_sets(ctes):
            body = ctes[name]
            assert not re.search(
                r"gbx_rst_(ndvi|nbr|slope|tpi|mapalgebra|align_to)\(", body
            ), (q, name)
            calls += len(re.findall(r"gbx_rst_\w+\(", body))
        assert calls <= 6, (q, calls)  # a handful of calls for each row, not a chain
    built = _example("Where on the Austin edge")
    assert built.count("gbx_rst_pixelwidth") == 1  # the pixel area is made once


def test_the_per_row_examples_are_capped_and_say_so():
    wells = _example("Which wells")
    assert re.search(
        r"(?s)FROM \(\s*SELECT w\.api.*?LIMIT 200", wells
    ) and wells.rstrip().endswith("LIMIT 50")
    assert re.search(
        r"ORDER BY g\.population DESC\s+LIMIT 100", _example("Where on the Austin edge")
    )
    assert re.search(
        r"ORDER BY g\.population DESC\s+LIMIT 200",
        _example("Where in the Hill Country"),
    )
    low = _example("Where in the Hill Country")
    assert (
        "FROM per_group ORDER BY valley_pct DESC LIMIT 20)" in low
    )  # the 20 lowest, of the 200
    assert "people_in_these_block_groups" in low
    for t in (spec.TEXT, spec.TEXT_PRECOMPUTED):
        for phrase in (
            "200 most recently spudded wells",
            "50 with the most new bare ground",
            "100 most populated block groups",
            "200 most populated block groups",
            "listing the 20 with the largest share",
        ):
            assert phrase in t, phrase
        assert (
            "Never call gbx_rst_fromfile once for each row of wells or population_bg"
            in t
        )


def test_the_text_gives_the_merge_and_combine_limits_and_runtimes():
    for t in (spec.TEXT, spec.TEXT_PRECOMPUTED):
        assert "at most 8 tiles in gbx_rst_merge and 6 in gbx_rst_combineavg" in t
        for minutes in (
            "about 2 to 4 minutes",
            "about 3 to 5 minutes",
            "about 1 to 2 minutes",
        ):
            assert minutes in t, minutes
    # the question notes name the resolution of the read (about 80 m), not the native 10 m of the elevation
    assert "10 m elevation" not in spec._TEXT_EXAMPLES
    assert "about 80 m" in spec._TEXT_EXAMPLES


def test_the_overlap_mosaics_stay_inside_the_merge_and_combine_limits():
    built = _example("Where on the Austin edge")
    assert "WHERE yr = 2023" in built  # the grid comes from one year's tiles
    assert "at most 4 tiles" in built
    assert (
        "row_number() OVER (PARTITION BY regexp_extract(r.asset_id" in built
    )  # one scene for each tile and year
    wells = _example("Which wells")
    assert (
        "PARTITION BY mgrs, yr" in wells and "merge(" not in wells
    )  # no mosaic: one flag tile for each MGRS tile


def test_each_example_makes_each_measure_once_and_ranks_nulls_last():
    crop = _example("How did vegetation health on cropland")
    assert crop.count("gbx_rst_pixelcount") == 1 and crop.count("gbx_rst_avg") == 1
    assert "NULLS LAST) AS rank_by_ndvi_decline" in _example(
        "Rank the three focus areas"
    )
    wells = _example("Which wells")
    assert (
        "PARTITION BY w.api ORDER BY w.spud_date DESC" in wells
    )  # one row for each API number
    assert (
        "slope_pick" in wells
        and "row_number() OVER (PARTITION BY w.api ORDER BY s.asset_id)" in wells
    )


def test_the_precomputed_text_names_the_summary_column_as_computed():
    t = spec.TEXT_PRECOMPUTED
    assert (
        "The table holds one row per class; the example query adds the column low_or_worse_acres"
        in t
    )
    assert "Its column low_or_worse_acres" not in t


def test_the_rollup_weights_scenes_and_counts_areas_without_wells_as_zero():
    rollup = _example("Rank the three")
    assert "mean * focus_cover_pct" in rollup and "focus_cover_pct >= 50" not in rollup
    assert "coalesce(w.wells, 0) AS wells" in rollup
    assert "weight a mean by it" in spec.TEXT
    assert "that means not held, not zero" in spec.TEXT


def test_the_rollup_ranks_on_the_unrounded_change():
    sql = _example("Rank the three")
    veg = sql[sql.index("veg AS (") : sql.index("w AS (")]
    assert "round(" not in veg  # round only in the final SELECT
    assert "ORDER BY v.ndvi_2024 - v.ndvi_2023 NULLS LAST" in sql
    assert "round(v.ndvi_2024 - v.ndvi_2023, 4) AS ndvi_change" in sql
    assert "about the same in both years" in spec.TEXT
    assert "a cell sits at least 2 m below its neighbourhood" in spec.TEXT


def test_the_text_teaches_the_season_mean_and_the_area_itself():
    """Instruction gaps found by the first evidence run: a season question gets the season mean, and the area asked
    about is clipped as itself (not as its overlap with the fire perimeter)."""
    import agent_spec as spec

    for text in (spec.TEXT, spec.TEXT_PRECOMPUTED):
        assert (
            "season mean of each year" in text
            and "month-by-month table only when asked" in text
        )
        assert "never its overlap with the fire perimeter" in text
        assert "over all the area's valid pixels, burned or not" in text
    assert "do not read burn_severity_summary" in spec.TEXT_PRECOMPUTED
    # no example answers the Q5n question: the examples stay as they were (the fire's perimeter only)
    assert not any("Hutchinson" in sql for _, sql in spec.EXAMPLES)
    assert spec.INSTRUCTION_COUNT <= 100 and spec.INSTRUCTION_COUNT_PRECOMPUTED <= 100
