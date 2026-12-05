"""Notebook 03 (focus-area Enhanced): the notebook is wired to the ledger, the landing selection, the fan-out and the FILE
write the plan names; every table it creates carries a comment; its SQL parses; and nothing personal ships."""

import ast
import json
import re
from pathlib import Path

import pytest

NB_DIR = Path(__file__).resolve().parents[2]
NB03 = NB_DIR / "03_focus_enhanced.ipynb"


def _nb():
    return json.loads(NB03.read_text())


def _code():
    return ["".join(c["source"]) for c in _nb()["cells"] if c["cell_type"] == "code"]


def _markdown():
    return [
        "".join(c["source"]) for c in _nb()["cells"] if c["cell_type"] == "markdown"
    ]


def _cell(containing):
    return next(c for c in _code() if containing in c)


def _assigned(cell_source, name, **ns):
    """The value of the top-level assignment `name = <expr>` of a cell, evaluated with `ns` (the cell's other statements
    need a cluster)."""
    for node in ast.parse(cell_source).body:
        if isinstance(node, ast.Assign) and any(
            isinstance(t, ast.Name) and t.id == name for t in node.targets
        ):
            expr = ast.Expression(node.value)
            ast.fix_missing_locations(expr)
            return eval(compile(expr, "<cell>", "eval"), dict(ns))
    raise AssertionError(f"no assignment to {name}")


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


def test_the_notebook_is_valid_and_every_cell_parses_and_its_outputs_are_clean():
    """Notebooks are committed executed or not: either way valid, parseable, and with no error, traceback or workspace id."""
    from _workspace_literals import output_problems

    nbformat = pytest.importorskip("nbformat")
    nb = nbformat.read(str(NB03), as_version=4)
    nbformat.validate(nb)
    assert not output_problems(_nb())
    for src in _code():
        if not src.startswith("%"):
            ast.parse(src)


def test_title_then_config_run_and_the_knob_lives_in_config():
    cells = _nb()["cells"]
    assert cells[0]["cell_type"] == "markdown"
    assert "".join(cells[0]["source"]).startswith("# raster-genie 03")
    assert "".join(cells[1]["source"]).strip() == "%run ./config_nb"
    config = "".join(
        "".join(c["source"])
        for c in json.loads((NB_DIR / "config_nb.ipynb").read_text())["cells"]
    )
    assert re.search(r'^ENHANCED_CADENCE = "monthly"\s+#.*"all"', config, re.M)
    assert "ENHANCED_CADENCE" in _cell("enhanced_selection(")


def test_it_skips_held_scenes_and_records_what_it_writes():
    src = "\n".join(_code())
    assert 'ledger.held(spark, DOWNLOADS, "s2_l2a"' in src
    assert 'to_fetch = [s for s in scenes if s["asset_id"] not in held_ids]' in src
    assert "ledger.record(spark, DOWNLOADS, done)" in src  # after each batch
    assert "ledger.create_table_sql(DOWNLOADS)" in src


def test_it_picks_scenes_with_the_tested_helpers_and_the_config_knobs():
    src = "\n".join(_code())
    for needle in (
        "enhanced_selection(_found, ENHANCED_CADENCE, ENHANCED_YEARS, MAX_CLOUD, MAX_NODATA)",
        "enhanced_asset_id(",
        "items_from_rows(",
        "grid_boxes(bbox, step=1.0)",
        "stac_client.search(",
        'geojson_col="geojson"',
        "bbox=list(DOWNLOAD_BBOX[key]), bbox_crs=",
        "resolution=10",
        'f"dem10_{key}"',
    ):
        assert needle in src, needle


def test_it_downloads_on_workers_and_stacks_on_the_driver():
    stage = _cell("stack_on_driver(")
    # the workers download; no UDF stacks anything
    assert "stac_client.download(" in stage and "band_files_by_item(dl)" in stage
    for banned in (
        "F.udf",
        "stage_udf",
        "one_task_per_row",
        "STAGE_SCHEMA",
        "stage_scene(",
    ):
        assert banned not in stage, banned
    assert "cloudpickle" not in "\n".join(_code())
    # the driver stacks STACK_THREADS at once, with the cloud mask on (the default)
    assert "stack_on_driver(jobs, STACK_THREADS)" in stage
    assert "mask_scl" not in "\n".join(_code())
    assert "STACK_THREADS = check_stack_threads(STACK_THREADS)" in _cell(
        "check_stack_threads("
    )
    assert "stacking on the driver, {STACK_THREADS} at a time, scratch" in stage
    assert "BATCH = 25" in stage
    # the ledger is written from what passed the check, after the batch is stacked
    assert stage.index("stack_on_driver(") < stage.index(
        "ledger.record(spark, DOWNLOADS, done)"
    )
    # the raw band files of two focus areas never share a folder
    assert 'f"{S2_RAW_ENH_DIR}/{key}"' in stage


def test_the_stack_threads_knob_lives_in_config():
    config = "".join(
        "".join(c["source"])
        for c in json.loads((NB_DIR / "config_nb.ipynb").read_text())["cells"]
    )
    assert re.search(r"^STACK_THREADS = 4\s+#.*driver", config, re.M)


def test_landing_selection_comes_from_the_tested_helper_and_the_scratch_table_is_always_dropped():
    land = _cell("rasters_df = spark.sql")
    assert land.count("ledger.to_land(") == 2  # scenes, elevation
    assert "staged_ok or" not in land and "not in existing" not in land
    assert '"enhanced"' in land and '"s2_l2a"' in land and '"dem"' in land
    tree = ast.parse(land)
    write = next(t for t in ast.walk(tree) if isinstance(t, ast.Try) and t.finalbody)
    body = [ast.get_source_segment(land, n) for n in write.body]
    assert body[0].startswith("gbx_file_write(") and body[1].startswith(
        "ledger.merge_rasters("
    )  # write, then merge
    assert "DROP TABLE IF EXISTS {RASTERS_NEW}" in ast.get_source_segment(
        land, write.finalbody[0]
    )
    assert 'file_mode="external", file_col="file"' in land


def _select_columns(sql):
    """The output column names of the SELECT list that ends at `FROM landing`, in order."""
    body = sql[sql.index("SELECT") + 6 : sql.index("FROM landing")]
    parts, depth, cur = [], 0, ""
    for ch in body:
        depth += ch in "(["
        depth -= ch in ")]"
        if ch == "," and depth == 0:
            parts.append(cur)
            cur = ""
        else:
            cur += ch
    parts.append(cur)
    names = []
    for p in (x.strip() for x in parts if x.strip()):
        m = re.search(r"\bAS\s+(\w+)\s*$", p, re.I)
        names.append(m.group(1) if m else p.split()[-1])
    return names


def test_nb03_lands_the_same_columns_in_the_same_order_as_nb01():
    def landing_sql(path, marker):
        src = next(
            "".join(c["source"])
            for c in json.loads(path.read_text())["cells"]
            if c["cell_type"] == "code"
            and "rasters_df = spark.sql" in "".join(c["source"])
        )
        return _select_columns(src[src.index("rasters_df = spark.sql") :])

    cols01 = landing_sql(NB_DIR / "01_smokehouse_creek.ipynb", "")
    cols03 = landing_sql(NB03, "")
    assert cols03 == cols01, (cols01, cols03)


# ---- tables and comments -----------------------------------------------------------------------------------------------


EXPECTED_COLUMNS = {
    "WELLS": ["api", "operator", "status", "type", "spud_date", "county", "geom"],
    "POPULATION_BG": ["geoid", "population", "geom"],
}


def _comment_calls():
    """`{table variable: set of column names}` for every comment_table(<TABLE>, text, {columns}) call."""
    out = {}
    for src in _code():
        for call in _calls(src, "comment_table"):
            if isinstance(call.args[0], ast.Name) and len(call.args) == 3:
                table = call.args[0].id
                cols = {
                    k.value for k in call.args[2].keys if isinstance(k, ast.Constant)
                }
                out.setdefault(table, set()).update(cols)
    return out


def _created_tables():
    """The table variables the notebook writes: through finalize_delta, or a CREATE TABLE (or its helper)."""
    names = set()
    for src in _code():
        for call in _calls(src, "finalize_delta"):
            names.add(call.args[1].id)
        names.update(re.findall(r"CREATE TABLE IF NOT EXISTS \{(\w+)\}", src))
        names.update(re.findall(r"ledger\.create_table_sql\((\w+)\)", src))
    return names


def test_every_table_it_creates_has_a_table_and_column_comments():
    created = _created_tables()
    assert created == {"WELLS", "POPULATION_BG", "INDEX_SUMMARY", "DOWNLOADS"}
    commented = _comment_calls()
    for table, cols in EXPECTED_COLUMNS.items():
        assert commented.get(table) == set(cols), table
        # the columns it comments are the columns the table is built with
        build = _cell(f"comment_table({table}").replace("\n", " ")
        for c in cols:
            assert f'"{c}"' in build, (table, c)
    # the scene index table: a COMMENT on the table and on every column, in its DDL
    ddl_cell = _cell("CREATE TABLE IF NOT EXISTS {INDEX_SUMMARY}")
    create = re.search(
        r"CREATE TABLE IF NOT EXISTS \{INDEX_SUMMARY\} \((.*?)\n    \)\n    COMMENT '",
        ddl_cell,
        re.S,
    )
    assert create, "the table needs a COMMENT after its column list"
    lines = [ln.strip() for ln in create.group(1).strip().splitlines() if ln.strip()]
    assert len(lines) == 9 and all(" COMMENT '" in ln for ln in lines), lines
    names = [re.match(r"`?(\w+)`?", ln).group(1) for ln in lines]
    assert names == [
        "asset_id",
        "aoi_id",
        "date",
        "index",
        "mean",
        "p10",
        "p90",
        "valid_pct",
        "focus_cover_pct",
    ]
    schema = re.findall(r'StructField\("(\w+)"', ddl_cell.split("SUMMARY_SQL")[0])
    assert (
        schema == names
    )  # the rows the notebook writes have the table's columns, in order
    from land import stats

    row = stats.index_summary_row("a", "b", None, "ndvi", 0.0, [1], 1, 1, 1.0)
    assert list(row) == names
    # the shared tables keep their comments true
    assert commented["AOIS"] == {"kind"} and "RASTERS" in commented
    assert "DROP TABLE IF EXISTS {RASTERS_NEW}" in "\n".join(_code())


def test_the_index_summary_comment_names_the_percentile_resolution_and_savi_basis():
    ddl = _cell("CREATE TABLE IF NOT EXISTS {INDEX_SUMMARY}")
    assert ddl.count("accurate to 0.01") == 2  # p10 and p90
    assert "200 over -1 to 1 for ndvi and nbr, 300 over -1.5 to 1.5 for savi" in ddl
    assert "soil factor 0.5" in ddl and "SAVI is taken on reflectance" in ddl
    assert "Percentiles count only values in the index range" in ddl


def _savi_namespace():
    from land import stats

    l_scaled, k = stats.savi_scale(0.5, 10000.0)
    cell = _cell("SUMMARY_SQL = ")
    hist = _assigned(cell, "HIST", SAVI_L=0.5, SAVI_K=k)
    return cell, l_scaled, k, hist


def test_savi_is_taken_on_reflectance_and_every_bucket_is_001_wide():
    cell, l_scaled, k, hist = _savi_namespace()
    assert "SAVI_L, REFLECTANCE_SCALE = 0.5, 10000.0" in cell
    assert "stats.savi_scale(SAVI_L, REFLECTANCE_SCALE)" in cell
    assert "scale=HIST[r[" in cell  # the mean and percentiles are multiplied back by k
    assert l_scaled == 5000.0
    for name, (buckets, lo, hi, factor) in hist.items():
        assert (hi - lo) / buckets * factor == pytest.approx(0.01), name
    assert hist["savi"][1] == pytest.approx(-5001.0) and hist["savi"][3] == k
    assert hist["ndvi"] == (200, -1.0, 1.0, 1.0) == hist["nbr"]


def test_the_index_query_reads_the_focus_area_and_bins_the_histogram():
    cell, l_scaled, k, hist = _savi_namespace()
    sql = _assigned(
        cell, "SUMMARY_SQL", MAP_RES_M=80.0, HIST=hist, SAVI_L_SCALED=l_scaled
    )
    assert "gbx_rst_fromfile(w.file, 'GTiff', w.focus_wkb, 'EPSG:4326', 80.0)" in sql
    assert "gbx_rst_histogram(ndvi, 200, -1.0, 1.0, false)['band_1']" in sql
    assert "gbx_rst_histogram(savi, 300, -5001.0" in sql
    for fn in (
        "gbx_rst_ndvi(tile, red, nir)",
        "gbx_rst_savi(tile, red, nir, 5000.0)",
        "gbx_rst_nbr(tile, nir, swir)",
    ):
        assert fn in sql
    assert "gbx_rst_avg(" in sql and "gbx_rst_pixelcount(" in sql
    # band numbers come from the bands column, not from a fixed position
    assert (
        "array_position(w.bands, 'B04')" in sql
        and "array_position(w.bands, 'B08')" in sql
    )
    assert "array_position(w.bands, 'B12')" in sql
    _parse(sql)


def test_no_join_follows_the_one_task_per_scene_fan_out():
    cell, l_scaled, k, hist = _savi_namespace()
    sql = _assigned(
        cell, "SUMMARY_SQL", MAP_RES_M=80.0, HIST=hist, SAVI_L_SCALED=l_scaled
    )
    assert not re.search(
        r"\bJOIN\b", sql, re.I
    )  # the focus polygon rides in the work rows
    assert "focus_wkb" in cell and "box(*FOCUS_AREAS[" in cell
    loop = cell[cell.index("for b in range(0, len(summary_todo)") :]
    fan = loop.index("one_task_per_row(work")
    assert ".join(" in loop[:fan]  # the rasters columns are joined before the fan-out
    assert ".join(" not in loop[fan:] and "JOIN" not in loop[fan:]
    # and the fan-out is applied to the view the query reads
    assert 'createOrReplaceTempView("summary_work")' in loop[fan : fan + 120]


def test_the_wells_comment_names_the_rrc_layer():
    assert "WellSHL" in _cell("comment_table(WELLS")
    assert "texas_wells(WELLS_DIR" in _cell("comment_table(WELLS")


# ---- the SQL ---------------------------------------------------------------------------------------------------------


def _parse(sql):
    """Parse `sql` with Spark's own parser (a syntax check; names are not resolved)."""
    pyspark_sql = pytest.importorskip("pyspark.sql")
    session = (
        pyspark_sql.SparkSession.builder.master("local[1]")
        .appName("nb03-sql")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    return session._jsparkSession.sessionState().sqlParser().parsePlan(sql)


def test_the_merge_and_ddl_statements_parse():
    from land import ledger

    _parse(
        ledger.merge_by_key_sql(
            "c.s.aois", "v", ["aoi_id"], update_when="s.kind = 'focus'"
        )
    )
    _parse(ledger.merge_by_key_sql("c.s.index_summary", "v", ["asset_id", "index"]))
    _parse(ledger.create_table_sql("c.s.downloads"))
    ddl = _cell("CREATE TABLE IF NOT EXISTS {INDEX_SUMMARY}")
    body = ddl[ddl.index("f'''") + 4 : ddl.index("''')")]
    _parse(body.replace("{INDEX_SUMMARY}", "c.s.index_summary"))


# ---- text ------------------------------------------------------------------------------------------------------------


def test_it_uses_nothing_a_serverless_session_refuses():
    src = "\n".join(_code())
    for banned in (
        "sparkContext",
        ".rdd",
        "_jvm",
        "spark.conf.set",
        ".cache(",
        ".persist(",
    ):
        assert banned not in src, banned


def test_notebook_text_is_user_facing():
    banned = re.compile(r"\b(phase|ruling|wave|FLAG|GAP|TODO)\b", re.I)
    for text in _markdown() + _code():
        assert not banned.search(text), banned.search(text).group(0)
    for text in _markdown():
        prose = re.sub(r"`[^`]*`", "X", re.sub(r"```.*?```", "", text, flags=re.S))
        for sentence in re.split(r"(?<=[.!?])\s+|\n", prose):
            assert len(sentence.split()) <= 25, sentence


def test_the_closing_markdown_holds_no_measured_number():
    closing = _markdown()[-1]
    assert closing.startswith("## What this shows")
    assert not re.search(
        r"\d[\d,.]*\s*(TB|GB|%|min|assets|scenes|tiles|wells)", closing
    )


def test_no_markdown_hard_codes_a_count_that_the_config_sets():
    for text in _markdown():
        assert not re.search(
            r"\b(three|four|\d+)\s+(focus areas|areas|counties)\b", text, re.I
        ), text


def test_no_workspace_values_ship():
    from _workspace_literals import findings

    raw = NB03.read_text()
    assert not findings(raw), findings(raw)[:5]


def test_it_shows_progress_and_uses_esri_basemaps_only():
    src = "\n".join(_code())
    assert src.count("progress.step(") >= 7
    assert (
        "plot_tile" not in src or "basemap_source" not in src
    )  # no map in this notebook


def test_the_rasters_product_comment_matches_notebook_02s():
    def product_comment(path):
        nb = json.loads(path.read_text())
        src = next(
            "".join(c["source"])
            for c in nb["cells"]
            if c["cell_type"] == "code"
            and "comment_table(RASTERS" in "".join(c["source"])
        )
        return re.search(r'"product": "([^"]+)"', src).group(1)

    assert product_comment(NB03) == product_comment(
        NB_DIR / "02_statewide_standard.ipynb"
    )


def test_the_output_guard_flags_errors_tracebacks_and_workspace_values():
    from _workspace_literals import output_problems

    def nb(*outputs):
        return {"cells": [{"cell_type": "code", "outputs": list(outputs)}]}

    clean = {"output_type": "stream", "name": "stdout", "text": ["... 12 scenes\n"]}
    assert output_problems(nb(clean)) == [] and output_problems(nb()) == []
    err = {
        "output_type": "error",
        "ename": "ValueError",
        "evalue": "x",
        "traceback": [],
    }
    assert output_problems(nb(err)) == ["cell 1: an error output (ValueError)"]
    tb = dict(clean, text=["Traceback (most recent call last):\n"])
    assert output_problems(nb(tb)) == ["cell 1: a traceback"]
    host = dict(clean, text=["https://x" + ".cloud.databricks.com/jobs\n"])
    assert any("a workspace host" in p for p in output_problems(nb(host)))
