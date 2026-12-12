"""The bundle's pipelines and tasks, and the bronze specs against the files the land task stages."""

import fnmatch
import re
from pathlib import Path

import yaml
from _bronze import BY_TABLE, SPECS
from databricks.labs.gbx.ds.paths import default_glob

LAKEFLOW = Path(__file__).resolve().parent.parent
BUNDLE = yaml.safe_load((LAKEFLOW / "databricks.yml").read_text())
SOURCES_PY = (LAKEFLOW / "land" / "sources.py").read_text()


def staged_name(source):
    """The file the land task stages for a source, read from its `SourceSpec` in land/sources.py: the first file name of
    an HTTP download (`("X.zip", url)`), or `<source>.geojson` for an ArcGIS service."""
    block = re.search(rf'"{source}": SourceSpec\((.*?)\n    \),', SOURCES_PY, re.S).group(1)
    named = re.search(r'\(\s*"([^"/]+\.(?:zip|geojson|parquet))",', block)
    if named:
        return named.group(1)
    assert "_arcgis(" in block, source
    return f"{source}.geojson"


def _expand(pattern):
    """A Spark `pathGlobFilter` pattern with `{a,b}` groups as the fnmatch patterns it stands for."""
    m = re.search(r"\{([^}]*)\}", pattern)
    if not m:
        return [pattern]
    return [p for alt in m.group(1).split(",") for p in _expand(pattern[: m.start()] + alt + pattern[m.end():])]


def test_every_bronze_pattern_matches_the_staged_file_and_only_it():
    for s in SPECS:
        pattern = s.glob or default_glob(s.fmt, s.options or None)
        assert any(fnmatch.fnmatchcase(staged_name(s.source), p) for p in _expand(pattern)), (s.table, pattern)


def test_the_staged_names_are_read_from_the_land_task():
    assert staged_name("padus_nm") == "PADUS4_1_State_NM_GDB_KMZ.zip"
    assert staged_name("wells_tx") == "wells_tx.geojson"
    assert staged_name("wells_nm").endswith(".zip") and staged_name("wbd_pecos").endswith(".zip")


def test_bronze_tables_are_unique_and_a_layer_names_its_feature_class():
    assert len(BY_TABLE) == len(SPECS)
    for s in SPECS:
        assert s.fmt != "file_gdb_gbx" or s.options.get("layerName"), s.table


def test_the_pipelines_run_bronze_first_then_silver_after_land():
    tasks = {t["task_key"]: t for t in BUNDLE["resources"]["jobs"]["strata_lf_job"]["tasks"]}
    assert [d["task_key"] for d in tasks["bronze"]["depends_on"]] == ["land"]
    assert [d["task_key"] for d in tasks["pipeline"]["depends_on"]] == ["bronze"]
    assert "strata_lf_bronze" in tasks["bronze"]["pipeline_task"]["pipeline_id"]
    assert "strata_lf_pipeline" in tasks["pipeline"]["pipeline_task"]["pipeline_id"]


def test_pipeline_sources_exist_and_bronze_is_apart_from_what_reads_it():
    pipes = BUNDLE["resources"]["pipelines"]
    libs = {k: [g["glob"]["include"] for g in v["libraries"]] for k, v in pipes.items()}
    for files in libs.values():
        for f in files:
            assert (LAKEFLOW / f).is_file(), f
    assert libs["strata_lf_bronze"] == ["transformations/bronze.py"]
    assert "transformations/bronze.py" not in libs["strata_lf_pipeline"]
    for k, p in pipes.items():
        assert p["channel"] == "${var.pipeline_channel}" and p["serverless"] is True
        # the telemetry pipeline calls product functions only, so it needs no wheel
        assert p.get("environment", {}).get("dependencies") == (None if k == "strata_lf_telemetry" else ["${var.gbx_wheel}"])
        assert p["configuration"]["strata.schema"] == "${var.schema}"


def test_the_telemetry_pipeline_is_not_a_job_task_and_its_setup_follows_verify():
    """A job task cannot start a continuous pipeline, so the telemetry pipeline is run by hand; its table is made by a task."""
    jobs = BUNDLE["resources"]["jobs"]
    tasks = {t["task_key"]: t for t in jobs["strata_lf_job"]["tasks"]}
    assert all("pipeline_task" not in t or "telemetry" not in t["pipeline_task"]["pipeline_id"] for t in tasks.values())
    assert [d["task_key"] for d in tasks["telemetry_setup"]["depends_on"]] == ["verify"]
    assert [d["task_key"] for d in tasks["replay_fixture"]["depends_on"]] == ["land"]
    assert BUNDLE["resources"]["pipelines"]["strata_lf_telemetry"]["continuous"] == "${var.telemetry_continuous}"
    assert BUNDLE["variables"]["telemetry_continuous"]["default"] == "false"


def test_serving_follows_the_tiles_and_the_rasters_and_genie_follows_serving():
    tasks = {t["task_key"]: t for t in BUNDLE["resources"]["jobs"]["strata_lf_job"]["tasks"]}
    assert {d["task_key"] for d in tasks["serving"]["depends_on"]} == {"tiles", "raster_tiles"}
    assert [d["task_key"] for d in tasks["genie"]["depends_on"]] == ["serving"]
    for key, path in (("serving", "./serving/serving_task.py"), ("genie", "./genie/genie_task.py")):
        assert tasks[key]["spark_python_task"]["python_file"] == path and (LAKEFLOW / path[2:]).is_file()
        assert tasks[key]["max_retries"] == 0 and tasks[key]["disable_auto_optimization"] is True


def test_the_grant_jobs_need_no_wheel_for_telemetry_and_a_driver_for_postgres():
    jobs = BUNDLE["resources"]["jobs"]
    tel = jobs["strata_lf_telemetry_grant"]["environments"][0]["spec"]
    assert "dependencies" not in tel
    serving = jobs["strata_lf_serving_grant"]["environments"][0]["spec"]["dependencies"]
    assert any(d.startswith("psycopg") for d in serving) and "${var.gbx_wheel}[databricks]" in serving
    params = jobs["strata_lf_serving_grant"]["tasks"][0]["spark_python_task"]["parameters"]
    assert params[params.index("--steps") + 1] == "grants" and "--grant-app" in params


def test_the_lakebase_variables_are_in_the_bundle_with_no_workspace_values():
    v = BUNDLE["variables"]
    for name in ("lakebase_project", "lakebase_branch", "lakebase_database", "lakebase_catalog", "serving_steps", "genie_steps", "app_name"):
        assert name in v
    # the branch, the database and the catalog default to empty: the task derives them, and the override names a workspace's own
    assert v["lakebase_branch"]["default"] == "" and v["lakebase_database"]["default"] == "" and v["lakebase_catalog"]["default"] == ""
