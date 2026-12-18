"""Notebooks 04 (catalog and coverage map), 05 (Genie agent) and 06 (extras): each runs `config_nb` first, the map uses an
Esri basemap only, the agent notebook builds the surface for the 10000-scaled imagery and asks only with an agent, the
extras' SQL functions name every GeoBrix function in full, every SQL statement parses, and nothing personal ships."""

import ast
import json
import re
import sys
from pathlib import Path
from unittest import mock

import pytest

NB_DIR = Path(__file__).resolve().parents[2]
NB04 = NB_DIR / "04_catalog_and_coverage_map.ipynb"
NB05 = NB_DIR / "05_genie_agent.ipynb"
NB06 = NB_DIR / "06_extras.ipynb"
NB01 = NB_DIR / "01_smokehouse_creek.ipynb"
ALL = [NB04, NB05, NB06]

sys.path.insert(0, str(NB_DIR / "genie"))


def _nb(path):
    return json.loads(path.read_text())


def _code(path):
    return ["".join(c["source"]) for c in _nb(path)["cells"] if c["cell_type"] == "code"]


def _markdown(path):
    return [
        "".join(c["source"]) for c in _nb(path)["cells"] if c["cell_type"] == "markdown"
    ]


def _cell(path, containing):
    return next(c for c in _code(path) if containing in c)


def _calls(source, name):
    if source.startswith("%"):
        return []
    return [
        n
        for n in ast.walk(ast.parse(source))
        if isinstance(n, ast.Call)
        and (
            (isinstance(n.func, ast.Name) and n.func.id == name)
            or (isinstance(n.func, ast.Attribute) and n.func.attr == name)
        )
    ]


# ---- structure ---------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("path", ALL, ids=lambda p: p.name)
def test_the_notebook_is_valid_and_every_cell_parses_and_its_outputs_are_clean(path):
    """Notebooks are committed executed or not: either way valid, parseable, and with no error, traceback or workspace id."""
    from _workspace_literals import output_problems

    nbformat = pytest.importorskip("nbformat")
    nb = nbformat.read(str(path), as_version=4)
    nbformat.validate(nb)
    assert not output_problems(_nb(path))
    for src in _code(path):
        if not src.startswith("%"):
            ast.parse(src)


@pytest.mark.parametrize(
    "path,number", [(NB04, "04"), (NB05, "05"), (NB06, "06")], ids=lambda p: str(p)
)
def test_title_then_config_run(path, number):
    cells = _nb(path)["cells"]
    assert cells[0]["cell_type"] == "markdown"
    assert "".join(cells[0]["source"]).startswith(f"# raster-genie {number}")
    assert "".join(cells[1]["source"]).strip() == "%run ./config_nb"


@pytest.mark.parametrize("path", ALL, ids=lambda p: p.name)
def test_it_shows_progress_and_uses_nothing_a_serverless_session_refuses(path):
    src = "\n".join(_code(path))
    assert src.count("progress.step(") >= 3
    for banned in (
        "sparkContext",
        ".rdd",
        "_jvm",
        "spark.conf.set",
        ".cache(",
        ".persist(",
    ):
        assert banned not in src, banned


# ---- 04: the map -----------------------------------------------------------------------------------------------------


def test_nb04_reads_coverage_and_the_footprints_and_writes_nothing():
    src = "\n".join(_code(NB04))
    assert 'spark.table(COVERAGE)' in src and "product = 's2_l2a'" in src
    assert "st_asbinary(footprint)" in src
    for banned in (".write", "saveAsTable", "CREATE ", "INSERT ", "DROP ", "savefig"):
        assert banned not in src, banned  # the controller saves the screenshot, not the notebook


def test_nb04_draws_standard_grey_and_enhanced_in_colour_over_an_esri_basemap_only():
    src = "\n".join(_code(NB04))
    assert 'standard = s2[s2["tier"] == "standard"]' in src
    assert 'enhanced = s2[s2["tier"] == "enhanced"]' in src
    assert "#808080" in src and "colour[aoi_id]" in src
    assert "kind IN ('state', 'focus', 'fire')" in src  # the outline, the focus areas and the fire
    assert "cx.providers.Esri." in src
    for banned in (
        "OpenStreetMap",
        "OSM",
        "CartoDB",
        "Stamen",
        "ipywidgets",
        "anywidget",
        "folium",
    ):
        assert banned not in src, banned
    # a static figure: matplotlib draws it
    assert "plt.subplots(" in src and "plt.show()" in src


def test_nb04_prints_the_coverage_table_and_a_narrative_from_its_numbers():
    src = _cell(NB04, "What the map shows")
    assert "What the map shows" in src
    assert "cov[" in src and "share" in src  # the sentences come from the printed numbers
    table = _cell(NB04, "Coverage table")
    assert "to_string(" in table and ".display()" in table


# ---- 05: the agent ---------------------------------------------------------------------------------------------------


def test_nb05_builds_the_surface_for_10000_scaled_imagery():
    cell = _cell(NB05, "genie_surface.genie_surface(")
    (call,) = [
        c
        for c in _calls(cell, "genie_surface")
        if isinstance(c.func, ast.Attribute) and c.func.value.id == "genie_surface"
    ]
    kw = {k.arg: k.value for k in call.keywords}
    assert isinstance(kw["reflectance_scale"], ast.Constant)
    assert kw["reflectance_scale"].value == 10000.0
    assert {"source", "schema", "uc_schema"} <= set(kw)


def test_nb05_prints_the_seven_surface_function_names():
    """Run the surface cell against the real generator: it creates the seven functions on the warehouse, not in the session."""
    from databricks.labs.gbx.uc import genie_surface as gs

    cell = _cell(NB05, "genie_surface.genie_surface(")
    spark = mock.MagicMock()
    seed = mock.MagicMock()
    seed.pick_warehouse.return_value = ("wh-1", "my warehouse")
    ns = {
        "SEED_AGENTS": True,
        "genie_surface": gs,
        "spark": spark,
        "seed_agent": seed,
        "WorkspaceClient": mock.MagicMock(),
        "WAREHOUSE_ID": "",
        "SOURCE": "main.data.rasters",
        "SCHEMA": "main.data",
        "UC": "main.fns",
        "re": re,
        "progress": __import__("databricks.labs.gbx.progress", fromlist=["step"]),
    }
    exec(compile(cell, "<nb05 surface>", "exec"), ns)
    assert ns["surface_names"] == [f"raster_{f}" for f in gs.FUNCTIONS]
    # Unity Catalog refuses a FILE-reading function from a Spark Connect session: nothing goes through spark
    assert spark.sql.call_count == 0
    ran = [c.args[2] for c in seed.run_on_warehouse.call_args_list]
    assert len(ran) == 7 and all(r.startswith("CREATE OR REPLACE FUNCTION") for r in ran)
    assert {c.args[1] for c in seed.run_on_warehouse.call_args_list} == {"wh-1"}


def test_nb05_surface_step_is_skipped_with_a_message_when_seeding_is_off():
    cell = _cell(NB05, "genie_surface.genie_surface(")
    spark = mock.MagicMock()
    ns = {
        "SEED_AGENTS": False,
        "spark": spark,
        "progress": __import__("databricks.labs.gbx.progress", fromlist=["step"]),
    }
    exec(compile(cell, "<nb05 surface>", "exec"), ns)
    assert spark.sql.call_count == 0 and ns["surface_names"] == []


def test_nb05_knobs_come_first_after_the_config_run_and_the_titles_are_set():
    first = _code(NB05)[1]  # [0] is %run ./config_nb
    assert re.search(r"^SEED_AGENTS = True\b", first, re.M)
    assert 'TITLES = {"live": "Texas raster (live)", "precomputed": "Texas raster (precomputed)"}' in first
    assert "agent_spec" in first and "run_questions" in first and "seed_agent" in first
    assert '"genie")' in first  # genie/ sits beside the notebook, like lakeflow/ for notebook 01


def test_nb05_seeds_both_variants_through_seed_agent_and_keeps_ids_out_of_the_output():
    cell = _cell(NB05, "def seed(")
    assert 'seed("live"' in cell and 'seed("precomputed"' in cell
    assert "seed_agent.find_space(" in cell and "seed_agent.default_parent_path(" in cell
    assert "apply_space(" in cell and "build_serialized_space(" in cell
    assert "built.VARIANTS[variant]" in cell
    src = "\n".join(_code(NB05))
    # a space id is printed only by its last four characters
    assert "[-4:]" in cell
    for ids in re.findall(r"print\([^\n]*", src):
        assert "{warehouse_id" not in ids, ids  # the warehouse is named, not numbered
        for name in ("LIVE_ID", "PRECOMPUTED_ID", "space_id"):
            for m in re.finditer(r"\{" + name + r"([^}]*)\}", ids):
                assert m.group(1) == "[-4:]", ids
    assert "parent_path" not in " ".join(re.findall(r"print\([^\n]*", src))  # it holds the user's home


def test_nb05_warms_the_live_agent_and_asks_the_four_headline_questions_only_with_an_agent():
    warm = _cell(NB05, "run_questions.PREWARM")
    assert "ask(LIVE_ID, question)" in warm
    ask_cell = _cell(NB05, "HEADLINE = ")
    assert 'HEADLINE = ["Q1", "Q2", "Q3", "Q4"]' in ask_cell
    # the asking sits in the else branch of `if not LIVE_ID`, and the other branch says it skips
    tree = ast.parse(ask_cell)
    guard = next(
        n
        for n in tree.body
        if isinstance(n, ast.If)
        and isinstance(n.test, ast.UnaryOp)
        and isinstance(n.test.op, ast.Not)
        and getattr(n.test.operand, "id", "") == "LIVE_ID"
    )
    assert "skipping" in ast.unparse(ast.Module(guard.body, []))
    orelse = ast.unparse(ast.Module(guard.orelse, []))
    assert "ask(LIVE_ID, run_questions.QUESTIONS[key])" in orelse
    assert "First SQL statement the agent ran" in ask_cell and "['seconds']" in ask_cell
    # the warm-up needs an agent too
    assert "if not LIVE_ID" in warm
    # the questions it names exist in run_questions
    import run_questions

    for key in ("Q1", "Q2", "Q3", "Q4"):
        assert key in run_questions.QUESTIONS


def test_nb05_prints_answers_through_run_questions_clean_text():
    src = "\n".join(_code(NB05))
    assert "def plain(" not in src
    assert "run_questions.clean_text(text)" in src
    import run_questions

    out = run_questions.clean_text("Acres [[1](https://example.invalid/x)] see https://example.invalid/y now")
    assert "http" not in out and "[1]" in out


def _pick_warehouse(warehouse_id_knob):
    import seed_agent

    return lambda client: seed_agent.pick_warehouse(client, warehouse_id_knob)


def _wh(name, creator, state="RUNNING", ident=None):
    w = mock.MagicMock()
    w.name, w.creator_name, w.id = name, creator, ident or f"id-{name}"
    w.state = mock.MagicMock(value=state)
    return w


def test_nb05_uses_only_the_warehouse_you_own_and_says_its_name():
    client = mock.MagicMock()
    client.current_user.me.return_value.user_name = "me@example.invalid"
    client.warehouses.list.return_value = [
        _wh("theirs", "other@example.invalid"),
        _wh("mine-stopped", "me@example.invalid", "STOPPED"),
        _wh("mine-running", "me@example.invalid"),
    ]
    assert _pick_warehouse("")(client) == ("id-mine-running", "mine-running")
    # a given id is used, and named
    client.warehouses.get.return_value.name = "given"
    assert _pick_warehouse("abc")(client) == ("abc", "given")
    # none of yours: stop with a Fix, never fall back to another team's
    client.warehouses.list.return_value = [_wh("theirs", "other@example.invalid")]
    with pytest.raises(RuntimeError, match="Fix: set WAREHOUSE_ID to your SQL warehouse"):
        _pick_warehouse("")(client)
    assert re.search(r'^WAREHOUSE_ID = ""', _code(NB05)[1], re.M)
    assert re.search(r'^WAREHOUSE_ID = ""', _code(NB06)[1], re.M)
    assert "serverless" not in "\n".join(_code(NB05))


def _statement_response(state, columns=(), rows=(), error=None):
    resp = mock.MagicMock()
    resp.statement_id = "s1"
    resp.status.state.value = state
    resp.status.error = mock.MagicMock(message=error) if error else None
    cols = []
    for name, kind in columns:
        col = mock.MagicMock()
        col.name = name
        col.type_name.value = kind
        cols.append(col)
    resp.manifest.schema.columns = cols
    resp.result.data_array = [list(r) for r in rows]
    return resp


def test_run_on_warehouse_returns_typed_rows_and_names_a_refusal():
    import datetime

    import seed_agent

    client = mock.MagicMock()
    client.statement_execution.execute_statement.return_value = _statement_response(
        "SUCCEEDED",
        [("class_id", "INT"), ("acres", "DOUBLE"), ("first_date", "DATE"), ("severity", "STRING"), ("x", "LONG")],
        [("2", "12.5", "2024-03-05", "Low", None)],
    )
    (row,) = seed_agent.run_on_warehouse(client, "wh", "SELECT 1")
    assert row == {"class_id": 2, "acres": 12.5, "first_date": datetime.date(2024, 3, 5), "severity": "Low", "x": None}
    client.statement_execution.execute_statement.return_value = _statement_response("FAILED", error="nope")
    with pytest.raises(RuntimeError, match="The warehouse refused the statement: nope"):
        seed_agent.run_on_warehouse(client, "wh", "SELECT 1")


# ---- 06: the extras --------------------------------------------------------------------------------------------------

NS06 = {
    "catalog_name": "main",
    "schema_name": "data",
    "UC_SCHEMA": "fns",
    "PRE_WINDOW": "2024-01-15/2024-02-25",
    "POST_WINDOW": "2024-03-05/2024-03-31",
}


def _sql06():
    ns = dict(NS06)
    exec(compile(_cell(NB06, "BURN_SEVERITY_SQL = "), "<nb06 sql>", "exec"), ns)
    return ns


def test_nb06_functions_are_language_sql_table_functions_in_the_data_schema():
    ns = _sql06()
    burn, cov = ns["BURN_SEVERITY_SQL"], ns["COVERAGE_FOR_SQL"]
    assert burn.startswith("CREATE OR REPLACE FUNCTION main.data.burn_severity(")
    assert cov.startswith("CREATE OR REPLACE FUNCTION main.data.coverage_for(")
    assert "fire_aoi STRING" in burn and "resolution DOUBLE" in burn
    assert "RETURNS TABLE (class_id INT, severity STRING" in burn and "acres DOUBLE" in burn
    assert "aoi STRING" in cov and "RETURNS TABLE (product STRING, tier STRING" in cov
    for sql in (burn, cov):
        assert "LANGUAGE PYTHON" not in sql
        assert ";" not in sql  # a UC function body is one statement
        assert "--" not in sql  # no comment in a function body


def _blocks(sql):
    """The SELECT blocks of `sql` as `(name, text)`: each CTE (it starts at the start of a line) and the final query."""
    marks = [
        (m.start(), m.group(1) or "final")
        for m in re.finditer(r"(?m)^(?:WITH )?(\w+) AS \(|^(?=SELECT)", sql)
    ]
    ends = [pos for pos, _ in marks[1:]] + [len(sql)]
    return [(name, sql[pos:end]) for (pos, name), end in zip(marks, ends)]


def _unity_catalog_shape_problems(sql):
    """What Unity Catalog refuses in a LANGUAGE SQL function that calls GeoBrix: a `gbx_rst_*` call in the block of a
    LATERAL VIEW posexplode (compute it in a step before), and a `gbx_rst_*(collect_list(` nesting (collect in a step
    before). `gbx_rst_align_to` over an exploded column is the raster_zonal pattern, proven on a warehouse."""
    problems = []
    for name, text in _blocks(sql):
        calls = re.findall(r"gbx_rst_\w+\(", text)
        if "LATERAL VIEW posexplode" in text and calls:
            problems.append(f"{name}: {calls[0]} in the block of a posexplode")
        if "LATERAL VIEW explode" in text:
            extra = [c for c in calls if not c.endswith("gbx_rst_align_to(")]
            if extra:
                problems.append(f"{name}: {extra[0]} in the block of an explode")
    for m in re.finditer(r"gbx_rst_\w+\(\s*(?:CASE WHEN [^)]*?)?collect_list\(", sql):
        problems.append(f"nested collect_list: {m.group(0)}")
    return problems


def test_nb06_functions_keep_to_the_shape_unity_catalog_runs():
    ns = _sql06()
    for fn in ("BURN_SEVERITY_SQL", "COVERAGE_FOR_SQL"):
        assert _unity_catalog_shape_problems(ns[fn]) == [], fn
    burn = ns["BURN_SEVERITY_SQL"]
    names = [n for n, _ in _blocks(burn)]
    assert names[0] == "perimeter" and "px" in names and names[-1] == "final", names  # the rule reads every block
    # the shape of raster_zonal and the histogram of genie_surface
    assert "SELECT collect_list(a) AS als FROM dnbr_aligned" in burn
    assert "gbx_rst_combineavg(als)" in burn and "combineavg(collect_list" not in burn
    assert "FROM px LATERAL VIEW posexplode(px.counts) h AS pos, n" in burn
    assert "try_element_at(main.fns.gbx_rst_histogram(tile, 5, 0.5, 5.5, false), 'band_1')" in burn
    # the rule itself rejects the old shape
    assert _unity_catalog_shape_problems(
        "WITH a AS (SELECT gbx_rst_combineavg(collect_list(x)) AS m FROM t)\nSELECT 1"
    )
    assert _unity_catalog_shape_problems(
        "WITH a AS (SELECT 1 AS t)\nSELECT gbx_rst_pixelwidth(t) FROM a LATERAL VIEW posexplode(c) h AS pos, n"
    )


def test_the_shape_rule_holds_for_the_functions_genie_surface_writes():
    from databricks.labs.gbx.uc import genie_surface as gs

    for sql in gs.genie_surface(source="c.s.rasters", schema="c.s", uc_schema="c.u", dry_run=True):
        assert _unity_catalog_shape_problems(sql) == [], sql[:80]


def test_nb06_stops_with_a_count_and_a_fix_when_there_are_too_many_tiles():
    burn = _sql06()["BURN_SEVERITY_SQL"]
    assert "WHEN n > 6" in burn and "raise_error(concat('The perimeter meets ', CAST(n AS STRING)" in burn
    assert "Fix: split the fire area" in burn
    # the count gates the merge: the raise sits inside its argument, so it runs before any mosaic
    assert re.search(r"gbx_rst_merge\(CASE WHEN n > 6\s+THEN raise_error", burn)
    assert "count(*) AS n FROM dnbr" in burn


def test_nb06_every_geobrix_call_and_table_carries_its_full_name():
    ns = _sql06()
    burn, cov = ns["BURN_SEVERITY_SQL"], ns["COVERAGE_FOR_SQL"]
    calls = re.findall(r"(?<![\w.])(?:\w+\.\w+\.)?gbx_rst_\w+\(", burn)
    assert calls and all(c.startswith("main.fns.gbx_rst_") for c in calls), [
        c for c in calls if not c.startswith("main.fns.")
    ]
    assert not re.search(r"(?<![\w.])gbx_rst_", burn.replace("main.fns.gbx_rst_", ""))
    for sql in (burn, cov):
        for m in re.finditer(r"\b(FROM|JOIN)\s+([\w.]+)", sql):
            name = m.group(2)
            # a CTE (lowercase, no dot) or a table named with its catalog and schema
            assert "." in name or name in {
                "perimeter", "ring", "meta", "scenes", "pairs", "reads", "parts", "dnbr_raw", "ring_pairs",
                "ring_reads", "ring_dnbr", "offsets", "dnbr", "dnbr_union", "dnbr_aligned", "dnbr_mean",
                "severity", "g", "dnbr_all", "dnbr_agg", "px",
            }, name
    for table in ("aois", "s2_scene_assets", "rasters"):
        assert f"main.data.{table}" in burn
    assert "main.data.coverage" in cov


def test_nb06_burn_chain_is_the_chain_of_notebook_01():
    ns = _sql06()
    burn = ns["BURN_SEVERITY_SQL"]
    used = set(re.findall(r"gbx_rst_\w+", burn))
    nb01 = _cell(NB01, "BURN_HEAD = ")
    theirs = set(re.findall(r"gbx_rst_\w+", nb01))
    assert used <= theirs, used - theirs
    for core in (
        "fromfile", "nbr", "mapalgebra", "merge", "align_to", "combineavg", "histogram", "pixelcount", "avg",
    ):
        assert f"gbx_rst_{core}" in used, core
    # the same method constants
    for pattern in (
        r"RING_INNER_M, RING_OUTER_M = (\d+), (\d+)",
        r"MIN_RING_PX = (\d+)",
        r'CLASSIFY = "([^"]+)"',
    ):
        assert re.search(pattern, nb01).groups() == re.search(pattern, _cell(NB06, "BURN_SEVERITY_SQL = ")).groups()
    # the windows come from config_nb and the fire id and the pixel size are the parameters
    assert "DATE'2024-01-15'" in burn and "DATE'2024-02-25'" in burn
    assert "DATE'2024-03-05'" in burn and "DATE'2024-03-31'" in burn
    assert "r.aoi_id = fire_aoi" in burn and "aoi_id = fire_aoi" in burn
    assert "'EPSG:4326', resolution)" in burn
    assert "__" not in burn  # no template token left over
    assert "{" not in burn and "}" not in burn


@pytest.fixture(scope="module")
def sql_parser():
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    try:
        session = (
            SparkSession.builder.master("local[1]")
            .appName("nb04-06-sql")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
    except Exception as e:  # no JVM on this host
        pytest.skip(f"no local Spark: {e}")
    return session._jsparkSession.sessionState().sqlParser()


def test_nb06_every_sql_statement_parses_with_spark(sql_parser):
    ns = _sql06()
    for sql in (ns["BURN_SEVERITY_SQL"], ns["COVERAGE_FOR_SQL"]):
        # the open-source parser refuses a qualified table function name in FROM, which Unity Catalog accepts
        sql = re.sub(r"\b\w+\.\w+\.(raster_\w+)\(", r"\1(", sql)
        sql_parser.parsePlan(sql)
    # the SQL the notebook runs to call them
    sql_parser.parsePlan("SELECT * FROM burn_severity('smokehouse_creek', 40.0)")
    sql_parser.parsePlan("SELECT * FROM coverage_for('Texas')")


def test_nb06_calls_the_functions_with_a_resolution_that_fits_the_64_mib_limit():
    cell = _cell(NB06, "def read_resolution(")
    assert "FROMFILE_CAP_BYTES = 64 * 1024**2" in cell
    assert "burn_severity('{FIRE_AOI_ID}', {burn_res_m})" in cell
    assert "read_resolution(FIRE_AOI_ID, BURN_RES_M)" in cell
    nb01 = _cell(NB01, "FROMFILE_CAP_BYTES")
    for needle in ("LEVELS_M = [NATIVE_M * f for f in (1, 2, 4, 8, 16)]", "len(S2_BANDS) * 2"):
        assert needle in nb01
    assert "N_BANDS = 7" in cell and "N_BANDS * 2" in cell and "(1, 2, 4, 8, 16)" in cell
    assert "+ 2 * RING_OUTER_M" in cell  # the ring reads 5 km beyond the perimeter


def test_nb06_read_resolution_steps_up_until_the_window_fits():
    cell = _cell(NB06, "def read_resolution(")
    tree = ast.parse(cell)
    wanted = [
        n for n in tree.body
        if isinstance(n, ast.Assign) and any(getattr(t, "id", "") in ("FROMFILE_CAP_BYTES", "LEVELS_M", "N_BANDS") for t in n.targets)
    ]
    fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef))
    ns = {"math": __import__("math")}
    from pyproj import Transformer
    from shapely import wkt

    ns.update({"Transformer": Transformer, "wkt": wkt, "RASTERS": "r", "AOIS": "a", "RING_OUTER_M": 5000})
    exec(ast.unparse(ast.Module(wanted, [])), ns)
    spark = mock.MagicMock()
    spark.table.return_value.filter.return_value.select.return_value.first.return_value = {"crs": "EPSG:32614"}
    assert "aoi_id = '{aoi_id}'" in cell  # the zone comes from the fire's own scenes, not any row of rasters
    spark.sql.return_value.first.return_value = {
        "wkt": "POLYGON((-101.5 35.5, -101.2 35.5, -101.2 35.7, -101.5 35.7, -101.5 35.5))"
    }
    ns["spark"] = spark
    exec(ast.get_source_segment(cell, fn), ns)
    # a small window fits at 20 m; a very large one steps up
    assert ns["read_resolution"]("x", 20.0) == 20.0
    # a perimeter that fits at 20 m on its own steps up once the 5 km ring around it is counted
    spark.sql.return_value.first.return_value = {
        "wkt": "POLYGON((-101.5 35.5, -101.05 35.5, -101.05 35.87, -101.5 35.87, -101.5 35.5))"
    }
    assert ns["read_resolution"]("x", 20.0) == 40.0
    spark.sql.return_value.first.return_value = {
        "wkt": "POLYGON((-101.5 35.5, -101.2 35.5, -101.2 35.7, -101.5 35.7, -101.5 35.5))"
    }
    spark.sql.return_value.first.return_value = {
        "wkt": "POLYGON((-102 34, -100 34, -100 36, -102 36, -102 34))"
    }
    assert ns["read_resolution"]("x", 20.0) > 20.0
    spark.sql.return_value.first.return_value = None
    with pytest.raises(RuntimeError, match="Fix:"):
        ns["read_resolution"]("x", 20.0)


def test_nb06_finds_the_agents_by_config_or_title_and_skips_when_one_is_missing():
    src = _cell(NB06, "def find_agent(")
    assert "configured or seed_agent.find_space(" in src
    assert "no comparison" in src and "run_questions.QUESTIONS[\"Q3\"]" in src
    assert 'TITLES = {"live": "Texas raster (live)", "precomputed": "Texas raster (precomputed)"}' in _code(NB06)[1]
    assert re.search(r"^TITLES = .*", _code(NB05)[1], re.M).group(0) == re.search(r"^TITLES = .*", _code(NB06)[1], re.M).group(0)
    assert "ask(space_id, run_questions.PREWARM[0])" in src  # the same warm-up for both


# ---- text ------------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("path", ALL, ids=lambda p: p.name)
def test_notebook_text_is_user_facing(path):
    banned = re.compile(r"\b(phase|ruling|wave|FLAG|GAP|TODO)\b", re.I)
    for text in _markdown(path) + _code(path):
        assert not banned.search(text), banned.search(text).group(0)
    for text in _markdown(path):
        prose = re.sub(r"`[^`]*`", "X", re.sub(r"```.*?```", "", text, flags=re.S))
        for sentence in re.split(r"(?<=[.!?])\s+|\n", prose):
            assert len(sentence.split()) <= 25, sentence


@pytest.mark.parametrize(
    "path,heading",
    [(NB04, "## What this shows"), (NB05, "## What we built"), (NB06, "## What we built")],
    ids=lambda p: str(p),
)
def test_the_closing_markdown_holds_no_measured_number(path, heading):
    closing = _markdown(path)[-1]
    assert closing.startswith(heading)
    assert not re.search(
        r"\d[\d,.]*\s*(TB|GB|%|min|assets|scenes|tiles|wells|s\b)", closing
    )


@pytest.mark.parametrize("path", ALL, ids=lambda p: p.name)
def test_no_markdown_hard_codes_a_measured_number(path):
    for text in _markdown(path):
        prose = re.sub(r"`[^`]*`", "X", text)
        assert not re.search(r"\d[\d,.]*\s*(TB|GB|%|min\b|minutes|seconds|acres|people)", prose), text


@pytest.mark.parametrize("path", ALL, ids=lambda p: p.name)
def test_no_workspace_values_ship(path):
    from _workspace_literals import findings

    raw = path.read_text()
    assert not findings(raw), findings(raw)[:5]


def test_the_readme_lists_the_three_notebooks():
    readme = (NB_DIR / "README.md").read_text()
    for name in ("04_catalog_and_coverage_map.ipynb", "05_genie_agent.ipynb", "06_extras.ipynb"):
        assert re.search(rf"^\| `{re.escape(name)}` \|", readme, re.M), name
