"""Static checks of databricks.yml and of the pipeline files (no workspace)."""

import ast
import re
from pathlib import Path

import pytest
import yaml

LAKEFLOW = Path(__file__).resolve().parents[1]
TEXT = (LAKEFLOW / "databricks.yml").read_text()
B = yaml.safe_load(TEXT)
JOB = B["resources"]["jobs"]["raster_genie_lf_job"]
PIPE = B["resources"]["pipelines"]["raster_genie_lf_pipeline"]
# variables the pipeline does not read through cfg: the tasks and the wheel use them
INFRA_VARS = {
    "pipeline_channel",
    "gbx_wheel",
    "warehouse_id",
    "uc_schema",
    "standard_year",
    "quarters",
    "standard_res_m",
    "enhanced_years",
    "enhanced_cadence",
}


def test_the_job_tasks_run_in_dependency_order():
    keys = [t["task_key"] for t in JOB["tasks"]]
    assert keys == ["land", "pipeline", "genie", "validate"]
    for prev, task in zip(JOB["tasks"], JOB["tasks"][1:]):
        assert [d["task_key"] for d in task["depends_on"]] == [prev["task_key"]]
    assert "depends_on" not in JOB["tasks"][0]
    assert "spark_python_task" in JOB["tasks"][0] and "pipeline_task" in JOB["tasks"][1]
    assert "spark_python_task" in JOB["tasks"][2] and "notebook_task" in JOB["tasks"][-1]


def test_the_pipeline_is_serverless_on_the_channel_variable_with_one_environment_entry():
    assert B["variables"]["pipeline_channel"]["default"] == "PREVIEW"
    assert PIPE["serverless"] is True and PIPE["channel"] == "${var.pipeline_channel}"
    assert PIPE["environment"]["dependencies"] == ["${var.gbx_wheel}[vizx,stac]"]


def test_the_pipeline_configuration_holds_the_retry_caps_and_keeps_the_fan_out():
    conf = PIPE["configuration"]
    assert conf["pipelines.numUpdateRetryAttempts"] == "1" and conf["pipelines.maxFlowRetryAttempts"] == "0"
    assert conf["spark.sql.adaptive.coalescePartitions.enabled"] == "false"


def test_one_rg_key_per_variable_the_pipeline_reads():
    want = {k for k in B["variables"]} - INFRA_VARS
    got = {k[len("rg.") :]: v for k, v in PIPE["configuration"].items() if k.startswith("rg.")}
    assert set(got) == want
    assert all(v == "${var.%s}" % k for k, v in got.items())


def test_the_variables_match_the_defaults_of_config():
    import sys

    sys.path.insert(0, str(LAKEFLOW / "transformations"))
    import _config as C

    d = {k: v["default"] for k, v in B["variables"].items()}
    assert (d["catalog"], d["schema"], d["volume"], d["raw_dir"], d["uc_schema"]) == (
        "geospatial_docs",
        "raster_genie_lf",
        "data",
        "",
        "geobrix_uc",
    )
    assert (d["standard_year"], d["quarters"], d["standard_res_m"]) == ("2024", "Q1,Q2,Q3,Q4", "20")
    assert (d["enhanced_years"], d["enhanced_cadence"]) == ("2023,2024", "monthly")
    assert d["gbx_wheel"].endswith("/geobrix/0.6.1/env6/geobrix-0.6.1+env6-py3-none-any.whl")
    assert d["warehouse_id"] == ""  # the override file supplies it
    for key in C.DEFAULTS:
        if key in d:
            assert d[key] == C.DEFAULTS[key], key


def test_the_job_environment_is_env6_with_the_wheel_and_the_sdk_extra():
    env = JOB["environments"][0]["spec"]
    assert env["environment_version"] == "6"
    assert env["dependencies"] == ["${var.gbx_wheel}[vizx,stac,databricks]"]
    key = JOB["environments"][0]["environment_key"]
    assert all(t.get("environment_key") == key for t in JOB["tasks"] if "pipeline_task" not in t)


def test_the_schedule_is_paused_and_no_target_is_in_development_mode():
    assert JOB["schedule"]["pause_status"] == "PAUSED"
    assert all("mode" not in t for t in B["targets"].values()) and not re.search(r"^\s*mode:", TEXT, re.M)


def test_land_gets_every_setting_it_reads():
    params = JOB["tasks"][0]["spark_python_task"]["parameters"]
    for flag in (
        "--catalog",
        "--schema",
        "--volume",
        "--raw-dir",
        "--standard-year",
        "--quarters",
        "--standard-res-m",
        "--enhanced-years",
        "--enhanced-cadence",
    ):
        assert params[params.index(flag) + 1] == "${var.%s}" % flag[2:].replace("-", "_")


def test_genie_gets_the_warehouse_and_the_uc_schema():
    params = JOB["tasks"][2]["spark_python_task"]["parameters"]
    assert params[params.index("--warehouse-id") + 1] == "${var.warehouse_id}"
    assert params[params.index("--uc-schema") + 1] == "${var.uc_schema}"


def test_validate_gets_the_catalog_schema_and_uc_schema():
    assert JOB["tasks"][3]["notebook_task"]["base_parameters"] == {
        "catalog": "${var.catalog}",
        "schema": "${var.schema}",
        "uc_schema": "${var.uc_schema}",
    }


def test_the_genie_modules_of_the_series_are_synced():
    assert B["sync"]["paths"] == [".", "../genie"]


def test_every_task_file_exists():
    for t in JOB["tasks"]:
        for kind, key in (("spark_python_task", "python_file"), ("notebook_task", "notebook_path")):
            if kind in t:
                assert (LAKEFLOW / t[kind][key]).is_file(), t[kind][key]


def test_the_override_example_is_committed_with_the_fevm_values_and_a_warehouse_placeholder():
    text = (LAKEFLOW / "databricks.override.yml.example").read_text()
    ex = yaml.safe_load(text)["targets"]["dev"]
    assert ex["workspace"]["profile"] == "fevm-geospatial"
    v = ex["variables"]
    assert v["catalog"] == "geospatial_catalog"
    assert (
        v["gbx_wheel"]
        == "/Volumes/geospatial_catalog/geobrix/sample-data/env6/0.6.1-surface/geobrix-0.6.1+env6-py3-none-any.whl"
    )
    assert v["raw_dir"] == "/Volumes/geospatial_catalog/raster_genie/data/raster-genie"
    assert v["warehouse_id"] == "<your warehouse id>"


def test_serverless_auto_optimization_cannot_run_a_failed_task_again():
    """max_retries: 0 does not stop Serverless auto-optimization retries (a failed land task ran twice): every task that runs on the
    job's Serverless environment turns it off."""
    on_serverless = [t["task_key"] for t in JOB["tasks"] if "environment_key" in t]
    assert on_serverless == ["land", "genie", "validate"]
    assert [t["task_key"] for t in JOB["tasks"] if t.get("disable_auto_optimization") is not True and "environment_key" in t] == []


def test_no_job_task_retries_on_its_own():
    """A failed task stops the run: Serverless would otherwise run a failed task again."""
    assert [t["task_key"] for t in JOB["tasks"] if t.get("max_retries") != 0] == []


# ---- the pipeline files ----------------------------------------------------------------------------------------------------


def _decorated(path):
    tree = ast.parse((LAKEFLOW / "transformations" / path).read_text())
    out = {}
    for fn in (n for n in tree.body if isinstance(n, ast.FunctionDef)):
        for d in fn.decorator_list:
            if (
                isinstance(d, ast.Call)
                and isinstance(d.func, ast.Attribute)
                and isinstance(d.func.value, ast.Name)
                and d.func.value.id == "dp"
                and d.func.attr in ("table", "materialized_view")
            ):
                name = next((k.value.value for k in d.keywords if k.arg == "name"), fn.name)
                out[name] = (d.func.attr, fn)
    return out


def test_the_pipeline_declares_the_five_materialized_views():
    got = {}
    for path in ("reference.py", "catalog.py"):
        got.update(_decorated(path))
    assert sorted(got) == ["aois", "coverage", "index_summary", "population_bg", "wells"]
    assert {kind for kind, _ in got.values()} == {"materialized_view"}


def test_register_runs_inside_the_dataset_function_that_calls_gbx_and_never_at_import():
    tree = ast.parse((LAKEFLOW / "transformations" / "catalog.py").read_text())
    assert not [
        n
        for n in tree.body
        if isinstance(n, ast.Expr) and isinstance(n.value, ast.Call) and "register_gbx" in ast.dump(n)
    ]
    assert "register_gbx" in ast.dump(_decorated("catalog.py")["index_summary"][1])


@pytest.mark.parametrize(
    "path", sorted(p.name for p in (LAKEFLOW / "transformations").glob("*.py")) + ["../land/land_task.py"]
)
def test_no_connect_incompatible_calls_in_pipeline_code(path):
    src = (LAKEFLOW / "transformations" / path).read_text()
    for banned in ("spark.conf.set", "sparkContext", ".rdd", "_jvm"):
        assert banned not in src, (path, banned)
    if path != "../land/land_task.py":  # land checks the tables it writes; a pipeline file never does
        assert "tableExists" not in src, path


BANNED_ACTIONS = (
    ".first(",
    ".count(",
    ".collect(",
    ".toPandas(",
    ".take(",
    ".head(",
    ".isEmpty(",
    ".show(",
    ".toLocalIterator(",
    ".foreach(",
    ".foreachPartition(",
    ".cache(",
    ".persist(",
)


@pytest.mark.parametrize("path", ["reference.py", "catalog.py", "_index.py"])
def test_no_flow_body_acts_on_data(path):
    """A flow body that acts on a table the pipeline produces sees it empty on the first update."""
    tree = ast.parse((LAKEFLOW / "transformations" / path).read_text())
    found = []
    for call in (n for n in ast.walk(tree) if isinstance(n, ast.Call)):
        name = call.func.attr if isinstance(call.func, ast.Attribute) else getattr(call.func, "id", "")
        if f".{name}(" in BANNED_ACTIONS:
            found.append((name, call.lineno))
    assert found == []


def test_no_view_stores_the_file_column():
    for path in ("reference.py", "catalog.py"):
        src = (LAKEFLOW / "transformations" / path).read_text()
        assert '"file"' not in src and "'file'" not in src, path
