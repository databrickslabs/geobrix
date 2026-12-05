"""Static checks of databricks.yml and of the pipeline files (no workspace)."""
import ast
import re
from pathlib import Path

import pytest
import yaml

LAKEFLOW = Path(__file__).resolve().parents[1]
TEXT = (LAKEFLOW / "databricks.yml").read_text()
B = yaml.safe_load(TEXT)
JOB = B["resources"]["jobs"]["h3_pixels_crop_yield_lf_job"]
PIPE = B["resources"]["pipelines"]["h3_pixels_crop_yield_lf_pipeline"]
INFRA_VARS = {"pipeline_channel", "gbx_wheel", "earthdata_secret", "force_aoi", "skip_earthdata"}  # not read through cfg


def test_the_job_tasks_run_in_dependency_order():
    keys = [t["task_key"] for t in JOB["tasks"]]
    assert keys == ["land", "pipeline", "train", "score", "tiles", "validate"]
    for prev, task in zip(JOB["tasks"], JOB["tasks"][1:]):
        assert [d["task_key"] for d in task["depends_on"]] == [prev["task_key"]]
    assert "depends_on" not in JOB["tasks"][0]
    assert "pipeline_task" in JOB["tasks"][1] and "notebook_task" in JOB["tasks"][-1]


def test_the_pipeline_is_serverless_on_the_channel_variable_with_one_environment_entry():
    assert B["variables"]["pipeline_channel"]["default"] == "PREVIEW"
    assert PIPE["serverless"] is True and PIPE["channel"] == "${var.pipeline_channel}"
    assert PIPE["environment"]["dependencies"] == ["${var.gbx_wheel}[vizx,stac]"]


def test_the_pipeline_configuration_holds_the_four_required_keys():
    conf = PIPE["configuration"]
    assert conf["pipelines.numUpdateRetryAttempts"] == "1" and conf["pipelines.maxFlowRetryAttempts"] == "0"
    assert "InferFiltersFromGenerate" in conf["spark.sql.optimizer.excludedRules"]
    assert conf["spark.sql.adaptive.coalescePartitions.enabled"] == "false"


def test_one_h3px_key_per_series_variable():
    want = {k for k in B["variables"]} - INFRA_VARS
    got = {k[len("h3px."):]: v for k, v in PIPE["configuration"].items() if k.startswith("h3px.")}
    assert set(got) == want
    assert all(v == "${var.%s}" % k for k, v in got.items())


def test_the_variables_match_the_plan_defaults():
    d = {k: v["default"] for k, v in B["variables"].items()}
    assert (d["schema"], d["volume"], d["raw_dir"], d["full_aoi"]) == ("h3_pixels_crop_yield_lf", "data", "", "true")
    assert (d["seasons"], d["forecast_season"], d["min_gain"], d["retrain"]) == ("2022,2023,2024,2025,2026", "2026", "0.5", "false")
    assert (d["field_h3_res"], d["setback_m"], d["edge_weight_d_m"], d["hls_mask_bits"]) == ("13", "10", "30", "1")
    assert d["catalog"] == "geospatial_docs" and d["gbx_wheel"].endswith("/geobrix/0.6.1/env6/geobrix-0.6.1+env6-py3-none-any.whl")
    assert "warehouse_id" not in d and "earthdata_secret" in d  # nothing reads a warehouse: validate runs on the job's own compute


def test_the_job_environment_is_env6_with_the_wheel_and_the_download_pins():
    env = JOB["environments"][0]["spec"]
    assert env["environment_version"] == "6"
    assert "${var.gbx_wheel}[vizx,stac]" in env["dependencies"]
    assert "earthaccess>=0.11,<1" in env["dependencies"] and "botocore<1.44.0" in env["dependencies"]
    assert all(t.get("environment_key") == JOB["environments"][0]["environment_key"] for t in JOB["tasks"] if "spark_python_task" in t)


def test_the_schedule_is_paused_and_no_target_is_in_development_mode():
    assert JOB["schedule"]["pause_status"] == "PAUSED"
    assert all("mode" not in t for t in B["targets"].values()) and not re.search(r"^\s*mode:", TEXT, re.M)


def test_land_gets_the_parameters_the_notebook_series_takes():
    params = JOB["tasks"][0]["spark_python_task"]["parameters"]
    for flag in ("--catalog", "--schema", "--volume", "--raw-dir", "--full-aoi", "--seasons", "--earthdata-secret"):
        assert flag in params
    assert params[params.index("--seasons") + 1] == "${var.seasons}"
    assert params[params.index("--force-aoi") + 1] == "${var.force_aoi}"
    assert params[params.index("--skip-earthdata") + 1] == "${var.skip_earthdata}"
    assert B["variables"]["force_aoi"]["default"] == "false" and B["variables"]["skip_earthdata"]["default"] == "false"


def test_every_task_file_exists():
    for t in JOB["tasks"]:
        for kind, key in (("spark_python_task", "python_file"), ("notebook_task", "notebook_path")):
            if kind in t:
                assert (LAKEFLOW / t[kind][key]).is_file(), t[kind][key]


def test_the_override_example_is_committed_with_a_profile_placeholder():
    assert "profile: YOUR_CLI_PROFILE" in (LAKEFLOW / "databricks.override.yml.example").read_text()


def _decorated(path):
    tree = ast.parse((LAKEFLOW / "transformations" / path).read_text())
    out = {}
    for fn in (n for n in tree.body if isinstance(n, ast.FunctionDef)):
        for d in fn.decorator_list:
            if (isinstance(d, ast.Call) and isinstance(d.func, ast.Attribute) and isinstance(d.func.value, ast.Name)
                    and d.func.value.id == "dp" and d.func.attr in ("table", "materialized_view")):
                name = next((k.value.value for k in d.keywords if k.arg == "name"), fn.name)
                out[name] = (d.func.attr, fn)
    return out


def test_bronze_declares_the_inventories_and_the_three_reference_views():
    got = _decorated("bronze_inventory.py")
    for s in ("stage4", "gridmet", "grace", "hls", "normals"):
        assert got[f"inv_{s}"][0] == "table"
    for v in ("csb_fields_raw", "nass_county_yield", "iowa_counties"):
        assert got[v][0] == "materialized_view"


def test_register_runs_inside_each_dataset_function_and_never_at_import():
    tree = ast.parse((LAKEFLOW / "transformations" / "bronze_inventory.py").read_text())
    assert not [n for n in tree.body if isinstance(n, ast.Expr) and isinstance(n.value, ast.Call) and "register_gbx" in ast.dump(n)]
    for name in ("csb_fields_raw", "iowa_counties"):
        assert "register_gbx" in ast.dump(_decorated("bronze_inventory.py")[name][1])


@pytest.mark.parametrize("path", sorted(p.name for p in (LAKEFLOW / "transformations").glob("*.py")) + ["../land/land.py"])
def test_no_connect_incompatible_calls_in_pipeline_code(path):
    src = (LAKEFLOW / "transformations" / path).read_text()
    for banned in ("spark.conf.set", "sparkContext", ".rdd", "_jvm"):
        assert banned not in src, (path, banned)
    if path not in ("_downloads.py", "../land/land.py"):  # the ledger helpers of _downloads run in the land task, never in the pipeline
        assert "tableExists" not in src, path


def test_inventory_stores_no_file_content():
    src = (LAKEFLOW / "transformations" / "bronze_inventory.py").read_text()
    assert '"content"' not in src and "'content'" not in src


# ---- the H3 dataset layer (silver_layer.py) ---------------------------------------------------------------------------------

def _silver_tree():
    return ast.parse((LAKEFLOW / "transformations" / "silver_layer.py").read_text())


def _constant(tree, name):
    return next(ast.literal_eval(n.value) for n in tree.body if isinstance(n, ast.Assign) and any(getattr(t, "id", "") == name for t in n.targets))


def test_the_layer_table_refuses_a_reset_and_is_clustered_like_the_notebooks():
    """A full refresh must not wipe the layer. The notebook table is liquid-clustered, with no partition."""
    tree = _silver_tree()
    calls = [n.value for n in tree.body if isinstance(n, ast.Expr) and isinstance(n.value, ast.Call)
             and ast.dump(n.value.func) == ast.dump(ast.parse("dp.create_streaming_table").body[0].value)]
    assert len(calls) == 1
    call = calls[0]
    assert _constant(tree, call.args[0].id) == "h3_dataset_measures"
    kw = {k.arg: ast.literal_eval(k.value) for k in call.keywords if k.arg != "comment"}
    assert kw["table_properties"] == {"pipelines.reset.allowed": "false"}
    assert kw["cluster_by"] == ["dataset", "attr_h3_cellid"]
    assert "partition_cols" not in kw


def test_every_layer_flow_appends_once_to_the_layer_table():
    tree = _silver_tree()
    decos = [d for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) for d in n.decorator_list
             if isinstance(d, ast.Call) and isinstance(d.func, ast.Attribute) and d.func.attr == "append_flow"]
    assert len(decos) == 1  # one declaration, made once per dataset and season
    kw = {k.arg: k.value for k in decos[0].keywords}
    assert kw["target"].id == "TABLE" and _constant(tree, "TABLE") == "h3_dataset_measures"
    assert ast.literal_eval(kw["once"]) is True


def test_the_layer_registers_gbx_inside_the_flow_only():
    tree = _silver_tree()
    assert not [n for n in tree.body if isinstance(n, ast.Expr) and isinstance(n.value, ast.Call) and "register_gbx" in ast.dump(n)]
    build = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "build_part")
    assert "register_gbx" in ast.dump(build)


def test_the_resolution_check_is_a_view_that_fails_on_a_second_resolution():
    tree = _silver_tree()
    fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "layer_resolution_check")
    decos = {d.func.attr: d for d in fn.decorator_list if isinstance(d, ast.Call) and isinstance(d.func, ast.Attribute)}
    assert [ast.literal_eval(k.value) for k in decos["materialized_view"].keywords if k.arg == "name"] == ["layer_resolution_check"]
    assert [ast.literal_eval(a) for a in decos["expect_or_fail"].args] == ["one_resolution_per_dataset", "n_res = 1"]
    src = ast.unparse(fn)
    assert "countDistinct('attr_h3_res')" in src and "groupBy('dataset')" in src


BANNED_ACTIONS = (".first(", ".count(", ".collect(", ".toPandas(", "read_scenes(", ".take(", ".head(", ".isEmpty(", ".show(",
                  ".toLocalIterator(", ".foreach(", ".foreachPartition(", ".cache(", ".persist(")


@pytest.mark.parametrize("path", ["silver_layer.py", "_layer.py"])
def test_no_flow_body_or_layer_builder_acts_on_data(path):
    """A run-once flow that acts on a table the pipeline produces sees it empty on the first update and never runs again. The
    measuring lives in `_fit`, which land runs."""
    tree = ast.parse((LAKEFLOW / "transformations" / path).read_text())
    calls = [n for n in ast.walk(tree) if isinstance(n, ast.Call)]
    found = []
    for call in calls:
        name = call.func.attr if isinstance(call.func, ast.Attribute) else getattr(call.func, "id", "")
        if f".{name}(" in BANNED_ACTIONS or f"{name}(" in BANNED_ACTIONS:
            found.append((name, call.lineno))
    assert found == []


def test_the_eager_measuring_is_in_fit_and_no_pipeline_file_imports_it():
    for path in (LAKEFLOW / "transformations").glob("*.py"):
        if path.name != "_fit.py":
            assert "import _fit" not in path.read_text() and "from _fit" not in path.read_text(), path.name


def test_no_job_task_retries_on_its_own():
    """A failed task stops the run: Serverless would otherwise run a failed task again."""
    assert [t["task_key"] for t in JOB["tasks"] if t.get("max_retries") != 0] == []


# ---- tables upstream of a table that cannot be reset cannot be reset either --------------------------------------------------

def _table_properties(tree, name):
    """The `table_properties` of the dataset `name` (a decorator keyword: a dict, or a module-level name of one)."""
    for fn in (n for n in tree.body if isinstance(n, ast.FunctionDef)):
        for d in fn.decorator_list:
            if isinstance(d, ast.Call) and any(k.arg == "name" and ast.literal_eval(k.value) == name for k in d.keywords):
                kw = next((k.value for k in d.keywords if k.arg == "table_properties"), None)
                if isinstance(kw, ast.Name):
                    return _constant(tree, kw.id)
                return None if kw is None else ast.literal_eval(kw)
    raise AssertionError(f"{name} is not declared")


@pytest.mark.parametrize("path,names", [
    ("bronze_inventory.py", ["inv_stage4", "inv_gridmet", "inv_grace", "inv_hls", "inv_normals", "csb_fields_raw"]),
    ("silver_fields_scores.py", ["field_polys"]),
])
def test_what_the_non_resettable_tables_read_cannot_be_reset(path, names):
    tree = ast.parse((LAKEFLOW / "transformations" / path).read_text())
    for name in names:
        assert _table_properties(tree, name) == {"pipelines.reset.allowed": "false"}, name
