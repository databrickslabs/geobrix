"""Notebook 02 (statewide Standard): the notebook is wired to the ledger, the fan-out and the FILE write the plan
names, the per-scene worker and the COG helper run on real files, and nothing personal ships."""

import ast
import json
import re
from pathlib import Path

import pytest

NB_DIR = Path(__file__).resolve().parents[2]
NB02 = NB_DIR / "02_statewide_standard.ipynb"


def _nb():
    return json.loads(NB02.read_text())


def _code():
    return ["".join(c["source"]) for c in _nb()["cells"] if c["cell_type"] == "code"]


def _markdown():
    return [
        "".join(c["source"]) for c in _nb()["cells"] if c["cell_type"] == "markdown"
    ]


def _cell(containing):
    return next(c for c in _code() if containing in c)


def _defs(cell_source, *names):
    """The function definitions `names` of a cell, as source (the cell's other statements need a cluster)."""
    tree = ast.parse(cell_source)
    return "\n\n".join(
        ast.get_source_segment(cell_source, n)
        for n in tree.body
        if isinstance(n, ast.FunctionDef) and n.name in names
    )


def test_the_notebook_is_valid_and_every_cell_parses_and_its_outputs_are_clean():
    """Notebooks are committed executed or not: either way valid, parseable, and with no error, traceback or workspace id."""
    from _workspace_literals import output_problems

    nbformat = pytest.importorskip("nbformat")
    nb = nbformat.read(str(NB02), as_version=4)
    nbformat.validate(nb)
    assert not output_problems(_nb())
    for src in _code():
        if not src.startswith("%"):
            ast.parse(src)


def test_title_then_config_run_and_the_install_lives_in_config():
    cells = _nb()["cells"]
    assert cells[0]["cell_type"] == "markdown"
    assert "".join(cells[0]["source"]).startswith("# raster-genie 02")
    assert "".join(cells[1]["source"]).strip() == "%run ./config_nb"
    config = json.loads((NB_DIR / "config_nb.ipynb").read_text())
    first = "".join(config["cells"][0]["source"])
    assert re.search(
        r'^%pip install --quiet "geobrix\[.*\] @ https://github\.com/databrickslabs/geobrix/releases/download/',
        first,
        re.M,
    )


def test_it_skips_held_scenes_and_records_what_it_writes():
    src = "\n".join(_code())
    assert 'ledger.held(spark, DOWNLOADS, "s2_l2a"' in src
    assert 'DOWNLOADS = f"{catalog_name}.{schema_name}.downloads"' in src
    assert "ledger.record(spark, DOWNLOADS, done)" in src  # after each batch
    assert "ledger.merge_rasters(spark, RASTERS, spark.table(RASTERS_NEW))" in src
    assert 'to_fetch = [s for s in scenes if s["asset_id"] not in held_ids]' in src


def test_it_stages_raw_bands_and_fans_out_one_task_per_scene():
    stage = _cell("def stage_scene")
    assert "mask_scl=False" in stage and "mask_scl=True" not in stage
    assert "one_task_per_row(ready_df, len(ready))" in stage
    assert "ready.append((len(ready), s[" in stage  # the idx column, 0..n-1
    assert (
        ".repartition(min(" not in stage
    )  # no hash partitioning of asset_id, no dead cap
    assert "BATCH = 25" in stage  # one status line per 25 scenes
    assert "check_master(out_path)" in stage
    assert "cloudpickle.register_pickle_by_value(scenes_module)" in _cell(
        "register_pickle_by_value"
    )


def test_it_lands_new_rows_in_a_file_table_in_the_phase_one_pattern():
    land = _cell("gbx_file_write")
    assert 'file_mode="external", file_col="file"' in land
    for product in ('"s2_l2a"', '"dem"', '"land_cover"'):
        assert product in land
    assert '"standard"' in land
    assert "DROP TABLE IF EXISTS {RASTERS_NEW}" in land
    assert "DemDownloader().download(TX_BBOX, DEM_RAW_DIR, resolution=30" in _cell(
        "DemDownloader()."
    )
    assert "prepare_cogs(" in _cell("def master_cogs")


def test_search_uses_the_planned_helpers_and_the_config_knobs():
    src = "\n".join(_code())
    for needle in (
        "least_cloud_per_tile(",
        "clear_items(_items, STANDARD_MAX_CLOUD, MAX_NODATA)",
        "quarter_periods(STANDARD_YEAR)",
        "stac_client.search(",
        'geojson_col="geojson"',
        "grid_boxes(TX_BBOX",
        "standard_asset_id(",
    ):
        assert needle in src, needle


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


def test_every_column_of_the_table_it_creates_has_a_comment():
    create = re.search(
        r"CREATE TABLE IF NOT EXISTS \{DOWNLOADS\} \((.*?)\n    \)\n",
        _cell("CREATE TABLE IF NOT EXISTS"),
        re.S,
    )
    assert create
    columns = [ln.strip() for ln in create.group(1).strip().splitlines() if ln.strip()]
    assert len(columns) == 5
    assert all(" COMMENT '" in ln for ln in columns), columns
    assert re.search(
        r"\n    COMMENT '", _cell("CREATE TABLE IF NOT EXISTS")
    )  # the table too
    # the scratch table is dropped; rasters keeps notebook 01's column comments and gains the new product values
    assert "dem (elevation in metres" in _cell("comment_table(RASTERS")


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
    assert not re.search(r"\d[\d,.]*\s*(TB|GB|%|min|assets|scenes|tiles)", closing)


def test_no_workspace_values_ship():
    from _workspace_literals import findings

    raw = NB02.read_text()
    assert not findings(raw), findings(raw)[:5]


def _stage_ns(**over):
    from land.scenes import S2_BANDS, boa_offset_for, check_master, stack_scene

    ns = {
        "S2_BANDS": S2_BANDS,
        "boa_offset_for": boa_offset_for,
        "stack_scene": stack_scene,
        "STANDARD_REF": "B04",  # the notebook derives it from STANDARD_RES_M; B04 keeps these fixtures on a 10 m grid
        "check_master": check_master,
    }
    ns.update(over)
    return ns


def test_stage_scene_stacks_the_raw_bands_and_deletes_the_band_files(tmp_path):
    rasterio = pytest.importorskip("rasterio")
    from test_scenes import _scene_with_scl

    ns = _stage_ns()
    exec(_defs(_cell("def stage_scene"), "stage_scene"), ns)
    paths = _scene_with_scl(tmp_path, {(100, 100): 9})  # a cloud pixel
    out = tmp_path / "Q1" / "s2std_14SLE_20240312.tif"
    got = ns["stage_scene"](json.dumps(paths), str(out), "05.10")
    assert got[:3] == (str(out), out.stat().st_size, None)
    assert got[3]  # where the stack worked: a directory or "memory"
    with rasterio.open(out) as ds:
        assert ds.count == 7
        assert (
            ds.read(3)[200:202, 200:202] > 0
        ).all()  # the cloud pixel stays: no mask
        assert (ds.read(7)[200:202, 200:202] == 9).all()
    assert not any(Path(p).exists() for p in paths.values())  # the band files are gone


def test_stage_scene_returns_the_error_and_keeps_the_band_files(tmp_path):
    pytest.importorskip("rasterio")
    from test_scenes import _scene_with_scl

    ns = _stage_ns()
    exec(_defs(_cell("def stage_scene"), "stage_scene"), ns)
    paths = _scene_with_scl(tmp_path, {})
    del paths["B08"]  # a band is missing
    path, size, error, scratch = ns["stage_scene"](
        json.dumps(paths), str(tmp_path / "x.tif"), "05.10"
    )
    assert size is None and "B08" in error and error.startswith("ValueError")
    assert all(Path(p).exists() for p in paths.values())


def test_master_cogs_names_assets_and_refuses_an_unknown_source(tmp_path):
    import os
    import re as _re

    ns = {"os": os, "re": _re}

    def fake_prepare(sources, out_dir, **kw):
        results = [
            {
                "source": s,
                "output_path": f"{out_dir}/{os.path.basename(s)}.cog",
                "status": "ok" if "new" in s else "skipped",
            }
            for s in sources
        ]
        return {"results": results, "ok": 1, "skipped": 1}

    ns["prepare_cogs"] = fake_prepare
    exec(_defs(_cell("def master_cogs"), "_safe", "_wc_tile", "master_cogs"), ns)
    assert ns["_wc_tile"]("ESA_WorldCover_10m_2021_v200_N30W099_Map") == "N30W099"
    assert ns["_wc_tile"]("odd id!") == "odd_id"
    files = {"/v/raw/new_a.tif": "n30w099", "/v/raw/old_b.tif": "n31w099"}
    got = ns["master_cogs"](files, "/v/out", "dem30", "elevation", verbose=False)
    assert [(a["asset_id"], a["written"]) for a in got] == [
        ("dem30_n30w099", True),
        ("dem30_n31w099", False),
    ]
    ns["prepare_cogs"] = lambda sources, out_dir, **kw: {
        "results": [
            {"source": "/v/raw/stranger.tif", "output_path": "/x", "status": "ok"}
        ],
        "ok": 1,
        "skipped": 0,
    }
    with pytest.raises(RuntimeError, match="elevation COG"):
        ns["master_cogs"](files, "/v/out", "dem30", "elevation", verbose=False)


def test_a_truncated_master_is_not_valid_and_not_left_behind(tmp_path):
    """The ledger must never learn of a short file: stage_scene reports the error, removes the file and keeps the bands."""
    pytest.importorskip("rasterio")
    from land.scenes import stack_scene
    from test_scenes import _scene_with_scl

    def short_stack(files, out_path, **kw):
        stack_scene(files, out_path, **kw)
        blob = Path(out_path).read_bytes()
        Path(out_path).write_bytes(blob[: len(blob) // 2])  # a copy cut short
        return out_path

    ns = _stage_ns(stack_scene=short_stack)
    exec(_defs(_cell("def stage_scene"), "stage_scene"), ns)
    paths = _scene_with_scl(tmp_path, {})
    out = tmp_path / "Q1" / "s2std_x.tif"
    path, size, error, scratch = ns["stage_scene"](json.dumps(paths), str(out), "05.10")
    assert (
        size is None
        and error.startswith("ValueError")
        and "not a valid master" in error
    )
    assert not out.exists()
    assert all(Path(p).exists() for p in paths.values())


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


def test_nb02_lands_the_same_columns_in_the_same_order_as_nb01():
    nb01 = next(
        "".join(c["source"])
        for c in json.loads((NB_DIR / "01_smokehouse_creek.ipynb").read_text())["cells"]
        if c["cell_type"] == "code" and "rasters_df = spark.sql" in "".join(c["source"])
    )
    cols01 = _select_columns(nb01[nb01.index("rasters_df = spark.sql") :])
    cols02 = _select_columns(
        _cell("rasters_df = spark.sql")[
            _cell("rasters_df = spark.sql").index("rasters_df = spark.sql") :
        ]
    )
    assert cols02 == cols01, (cols01, cols02)
    assert cols01[:3] == ["asset_id", "product", "tier"] and cols01[-1] == "path"
    # the FILE column is appended by gbx_file_write, as in nb01, under the same name
    assert 'file_col="file"' in nb01 and 'file_col="file"' in _cell(
        "rasters_df = spark.sql"
    )


def test_landing_selection_comes_from_the_tested_helper_and_the_scratch_table_is_always_dropped():
    land = _cell("rasters_df = spark.sql")
    assert land.count("ledger.to_land(") == 3  # scenes, elevation, land cover
    assert (
        "staged_ok or" not in land and "not in existing" not in land
    )  # no inline copy of the rule
    tree = ast.parse(land)
    tries = [n for n in ast.walk(tree) if isinstance(n, ast.Try)]
    write = next(t for t in tries if t.finalbody)
    body = [ast.get_source_segment(land, n) for n in write.body]
    assert body[0].startswith("gbx_file_write(") and body[1].startswith(
        "ledger.merge_rasters("
    )  # write, then merge
    assert "DROP TABLE IF EXISTS {RASTERS_NEW}" in ast.get_source_segment(
        land, write.finalbody[0]
    )


def test_the_ledger_is_recorded_per_batch_before_anything_is_landed():
    cells = _code()
    stage = next(i for i, c in enumerate(cells) if "def stage_scene" in c)
    land = next(i for i, c in enumerate(cells) if "rasters_df = spark.sql" in c)
    assert stage < land
    src = cells[stage]
    assert src.index("ledger.record(spark, DOWNLOADS, done)") > src.index(
        "stage_udf("
    )  # after the batch is stacked
    assert "ledger.record(spark, DOWNLOADS" in "\n".join(
        cells[stage + 1 : land]
    )  # elevation and land cover too


def test_the_standard_tier_stages_raw_bands_whichever_stage_function_it_uses():
    """Standard keeps the raw bands. Whether this notebook stacks in its own cell function or calls the shared
    `scenes.stage_scene`, the call that does the stacking must pass `mask_scl=False`, and none may pass True.
    """
    stackers = ("stack_scene", "stage_scene")
    calls = []
    for src in _code():
        if src.startswith("%"):
            continue
        for node in ast.walk(ast.parse(src)):
            if isinstance(node, ast.Call):
                f = node.func
                name = f.id if isinstance(f, ast.Name) else getattr(f, "attr", None)
                if name in stackers:
                    calls.append(node)
    assert calls, "the notebook never calls stack_scene or stage_scene"
    for node in calls:
        flag = next((k.value for k in node.keywords if k.arg == "mask_scl"), None)
        assert isinstance(flag, ast.Constant) and flag.value is False, ast.dump(node)[
            :200
        ]


def test_the_reference_band_derives_from_standard_res_m_and_other_values_are_refused():
    setup = _cell("STANDARD_REF = _REF_BANDS")
    assert '_REF_BANDS = {10: "B04", 20: "B11"}' in setup
    assert "STANDARD_REF = _REF_BANDS[STANDARD_RES_M]" in setup
    assert "ref=STANDARD_REF" in _cell(
        "def stage_scene"
    ) and 'ref="B04"' not in "\n".join(_code())
    for value, ref in ((20, "B11"), (10, "B04")):
        ns = {"STANDARD_RES_M": value}
        lines = [
            ln
            for ln in setup.splitlines()
            if ln.startswith(("_REF_BANDS", "STANDARD_REF"))
        ]
        exec("\n".join(lines), ns)
        assert ns["STANDARD_REF"] == ref
    guard = setup[
        setup.index("if STANDARD_RES_M not in") : setup.index("STANDARD_REF =")
    ]
    ns = {"STANDARD_RES_M": 15, "_REF_BANDS": {10: "B04", 20: "B11"}}
    with pytest.raises(ValueError, match="Fix: set STANDARD_RES_M"):
        exec(guard, ns)
    cfg = "\n".join(
        "".join(c["source"])
        for c in json.loads((NB_DIR / "config_nb.ipynb").read_text())["cells"]
        if c["cell_type"] == "code"
    )
    assert re.search(r"^STANDARD_RES_M = 20 +# ", cfg, re.M)


def test_the_batch_prints_its_task_count_before_it_runs_and_checks_it_after():
    stage = _cell("def stage_scene")
    before = stage.index('scenes in {len(ready)} tasks")')
    assert before < stage.index("one_task_per_row(ready_df, len(ready))")
    assert "batch {b // BATCH + 1}/" in stage
    assert "F.spark_partition_id()" in stage and "shared a task" in stage


def test_the_stage_cell_prints_where_each_batch_worked():
    stage = _cell("def stage_scene")
    assert 'StructField("scratch", StringType())' in stage
    assert "stats=stats" in stage and 'stats.get("scratch")' in stage
    assert "working storage:" in stage
