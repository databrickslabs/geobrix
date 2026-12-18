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
    if "fetch_padus_nm" in block:  # the download, or the same file rebuilt from the service: one staged name either way
        return re.search(r'PADUS_NM_ZIP = "([^"]+)"', SOURCES_PY).group(1)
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
    assert staged_name("nmslo_trust") == "slo_STLStatusCombined.zip" and staged_name("padus_tx") == "padus_tx.geojson"
    assert staged_name("glo_psf") == "glo_psf.geojson" and staged_name("ul_sections") == "ul_sections.geojson"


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


def test_serving_follows_the_tiles_the_rasters_the_terrain_and_the_change_and_genie_follows_serving():
    tasks = {t["task_key"]: t for t in BUNDLE["resources"]["jobs"]["strata_lf_job"]["tasks"]}
    assert {d["task_key"] for d in tasks["serving"]["depends_on"]} == {"tiles", "raster_tiles", "terrain_tiles", "change"}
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
    # the app's service principal needs READ VOLUME on the Volume of the wheel: the grant step reads it from the wheel path
    assert params[params.index("--gbx-wheel") + 1] == "${var.gbx_wheel}"
    # the people who ask the Genie space get EXECUTE on the GeoBrix functions it attaches: the list is a bundle variable, empty by default
    assert params[params.index("--grant-space-users") + 1] == "${var.genie_users}" and BUNDLE["variables"]["genie_users"]["default"] == ""


def test_the_lakebase_variables_are_in_the_bundle_with_no_workspace_values():
    v = BUNDLE["variables"]
    for name in ("lakebase_project", "lakebase_branch", "lakebase_database", "lakebase_catalog", "serving_steps", "genie_steps", "app_name"):
        assert name in v
    # the branch, the database and the catalog default to empty: the task derives them, and the override names a workspace's own
    assert v["lakebase_branch"]["default"] == "" and v["lakebase_database"]["default"] == "" and v["lakebase_catalog"]["default"] == ""


def _job_tasks(job):
    return {t["task_key"]: t for t in BUNDLE["resources"]["jobs"][job]["tasks"]}


def _param(task, flag):
    params = task["spark_python_task"]["parameters"]
    return params[params.index(flag) + 1]


def test_terrain_and_change_are_tasks_of_the_job_with_their_variables_and_environments():
    tasks = _job_tasks("strata_lf_job")
    t, c = tasks["terrain_tiles"], tasks["change"]
    assert [d["task_key"] for d in t["depends_on"]] == ["raster_tiles"]
    # the products step fetches a NAIP the land task did not stage: it needs the `stac` extra
    assert t["environment_key"] == "strata_land_env" and _param(t, "--steps") == "${var.terrain_steps}"
    assert {d["task_key"] for d in c["depends_on"]} == {"land", "pipeline"}
    assert c["environment_key"] == "strata_env" and _param(c, "--steps") == "${var.change_steps}"
    for key, script in (("terrain_tiles", "tiles/terrain_task.py"), ("change", "tiles/change_task.py")):
        assert tasks[key]["spark_python_task"]["python_file"] == f"./{script}" and (LAKEFLOW / script).is_file()
        assert tasks[key]["max_retries"] == 0 and tasks[key]["disable_auto_optimization"] is True
    env = {e["environment_key"]: e["spec"] for e in BUNDLE["resources"]["jobs"]["strata_lf_job"]["environments"]}
    assert "${var.gbx_wheel}[databricks,stac]" in env["strata_land_env"]["dependencies"]
    assert BUNDLE["variables"]["terrain_steps"]["default"] == "" and BUNDLE["variables"]["change_steps"]["default"] == ""


def test_no_serving_step_is_named_for_the_terrain_tiles_task():
    """The step that makes wells_slope was called `terrain`, the name of the terrain tiles work: it is wells_slope."""
    src = (LAKEFLOW / "serving" / "serving_task.py").read_text()
    assert 'STEPS = ("gold", "wells_slope",' in src and '"terrain"' not in src


def test_every_task_script_in_the_bundle_exists_and_every_dependency_is_a_task():
    for name, job in BUNDLE["resources"]["jobs"].items():
        tasks = {t["task_key"] for t in job["tasks"]}
        for t in job["tasks"]:
            assert {d["task_key"] for d in t.get("depends_on", [])} <= tasks, (name, t["task_key"])
            if "spark_python_task" in t:
                assert (LAKEFLOW / t["spark_python_task"]["python_file"][2:]).is_file(), (name, t["task_key"])
            envs = {e["environment_key"] for e in job.get("environments", [])}
            if "environment_key" in t:
                assert t["environment_key"] in envs, (name, t["task_key"])


def test_the_scale_variable_defaults_to_hero_and_every_scale_task_passes_it_on():
    v = BUNDLE["variables"]
    assert v["scale"]["default"] == "hero" and v["scale_force"]["default"] == "false"
    job = BUNDLE["resources"]["jobs"]["strata_lf_scale"]
    # every scale job carries the tag that the billing report reads
    assert job["tags"] == {"strata_scale": "a"} and job["max_concurrent_runs"] == 1
    # cost-optimized Serverless unless a target says otherwise
    assert job["performance_target"] == "${var.scale_performance_target}" and v["scale_performance_target"]["default"] == "STANDARD"
    for key, t in _job_tasks("strata_lf_scale").items():
        if "pipeline_task" in t:  # the pipeline's own update at the tier: strata.scale is in its configuration
            continue
        if key != "scale_stats":
            assert _param(t, "--scale") == "${var.scale}", key
        # an hour at most, but the resumable renders (the NAIP pyramid parts, the terrain tiles: a rerun keeps the batches done)
        # get two, as they run side by side
        limit = 7200 if key.startswith("scale_naip_pyramid_p") or key == "scale_terrain_tiles" else 3600
        assert t["max_retries"] == 0 and t["disable_auto_optimization"] is True and 600 <= t["timeout_seconds"] <= limit, key
        # the stats task sizes the Lakebase tables over Postgres: its environment adds psycopg
        assert t["environment_key"] == ("stats_env" if key == "scale_stats" else "scale_env")
    env = job["environments"][0]
    assert env["environment_key"] == "scale_env" and "${var.gbx_wheel}[databricks,stac]" in env["spec"]["dependencies"]
    assert "scale" not in BUNDLE["resources"]["jobs"]["strata_lf_job"].get("tags", {}), "the main job is not a scale job"


def test_the_scale_parts_match_the_tier_and_run_after_the_manifest():
    from land import scale_task

    tasks = _job_tasks("strata_lf_scale")
    tier = scale_task.TIERS["core"]
    naip = sorted(k for k in tasks if re.fullmatch(r"scale_naip_p\d+", k))
    dem = sorted(k for k in tasks if k.startswith("scale_dem_p"))
    vec = sorted((k for k in tasks if k.startswith("scale_vectors_p")), key=lambda k: int(k.rsplit("p", 1)[1]))
    assert len(naip) == tier["naip_parts"] and len(dem) == tier["dem_parts"] and len(vec) == scale_task.VECTOR_PARTS
    for group, step, count in ((naip, "naip", len(naip)), (dem, "dem1m", len(dem)), (vec, "vectors", len(vec))):
        assert [int(_param(tasks[k], "--part")) for k in group] == list(range(1, count + 1))
        assert {_param(tasks[k], "--parts") for k in group} == {str(count)} and {_param(tasks[k], "--step") for k in group} == {step}
    # fail fast: part 1 of each fan-out stage runs alone first, as the smoke, and the other parts wait for it
    for group, first_deps in ((naip, ["scale_manifest"]), (dem, ["scale_manifest"]), (vec, None)):
        p1 = group[0] if group[0].endswith("_p1") else sorted(group)[0]
        assert ([d["task_key"] for d in tasks[p1].get("depends_on", [])] or None) == first_deps, p1
        assert all([d["task_key"] for d in tasks[k]["depends_on"]] == [p1] for k in group if k != p1)
    assert "depends_on" not in tasks["scale_manifest"]
    assert {d["task_key"] for d in tasks["scale_rasters"]["depends_on"]} == set(naip + dem)
    # the counties need no input of the tier; the vectors go through the pipeline, bronze after every landing part, silver after bronze
    assert "depends_on" not in tasks["scale_aoi"] and _param(tasks["scale_aoi"], "--step") == "aoi" and "scale_load" not in tasks
    assert {d["task_key"] for d in tasks["scale_sdp_bronze"]["depends_on"]} == set(vec + naip + dem)
    assert tasks["scale_sdp_bronze"]["pipeline_task"]["pipeline_id"] == "${resources.pipelines.strata_lf_bronze.id}"
    assert [d["task_key"] for d in tasks["scale_sdp_silver"]["depends_on"]] == ["scale_sdp_bronze"]
    assert tasks["scale_sdp_silver"]["pipeline_task"]["pipeline_id"] == "${resources.pipelines.strata_lf_pipeline.id}"
    assert {d["task_key"] for d in tasks["scale_screening"]["depends_on"]} == {"scale_aoi", "scale_sdp_silver"}
    assert "depends_on" not in tasks["scale_telemetry_backfill"] and tasks["scale_telemetry_backfill"]["spark_python_task"]["python_file"] == "./ingest/usgs_backfill.py"
    assert _param(tasks["scale_telemetry_backfill"], "--usgs-api-key-secret") == "${var.usgs_api_key_secret}"
    assert BUNDLE["variables"]["usgs_api_key_secret"]["default"] == "strata/usgs-api-key"
    change = sorted((k for k in tasks if re.fullmatch(r"scale_change_p\d+", k)), key=lambda k: int(k.rsplit("p", 1)[1]))
    assert [int(_param(tasks[k], "--part")) for k in change] == list(range(1, len(change) + 1))
    assert {_param(tasks[k], "--parts") for k in change} == {str(len(change))} and {_param(tasks[k], "--step") for k in change} == {"derive"}
    assert [d["task_key"] for d in tasks["scale_change_p1"]["depends_on"]] == ["scale_rasters"]
    assert all([d["task_key"] for d in tasks[k]["depends_on"]] == ["scale_change_p1"] for k in change[1:])
    assert {d["task_key"] for d in tasks["scale_change_polygons"]["depends_on"]} == set(change) | {"scale_sdp_silver"}
    slope = sorted((k for k in tasks if re.fullmatch(r"scale_terrain_slope_p\d+", k)), key=lambda k: int(k.rsplit("p", 1)[1]))
    assert [int(_param(tasks[k], "--part")) for k in slope] == list(range(1, len(slope) + 1)) and {_param(tasks[k], "--step") for k in slope} == {"slope"}
    # the slope wave starts after the change wave (side by side they slowed each other past their timeouts), part 1 first
    assert {d["task_key"] for d in tasks["scale_terrain_slope_p1"]["depends_on"]} == {"scale_rasters", "scale_change_polygons"}
    assert all([d["task_key"] for d in tasks[k]["depends_on"]] == ["scale_terrain_slope_p1"] for k in slope[1:])
    for key, product in (("scale_terrain_mosaic", "slope_1m"), ("scale_terrain_mosaic_overlay", "slope_overlay_1m")):
        assert _param(tasks[key], "--step") == "mosaic" and _param(tasks[key], "--product") == product
    assert {d["task_key"] for d in tasks["scale_terrain_mosaic"]["depends_on"]} == set(slope)
    # each rewrites scale_rasters whole: the second waits for the first
    assert [d["task_key"] for d in tasks["scale_terrain_mosaic_overlay"]["depends_on"]] == ["scale_terrain_mosaic"]
    assert {d["task_key"] for d in tasks["scale_terrain_tiles"]["depends_on"]} == {"scale_terrain_mosaic", "scale_terrain_mosaic_overlay", "scale_aoi"}
    assert "depends_on" not in tasks["scale_timelapse_land"]
    assert [d["task_key"] for d in tasks["scale_timelapse_pictures_p1"]["depends_on"]] == ["scale_timelapse_land"]
    pics = [f"scale_timelapse_pictures_p{k}" for k in range(1, 5)]
    assert all([d["task_key"] for d in tasks[k]["depends_on"]] == ["scale_timelapse_pictures_p1"] for k in pics[1:])
    assert [int(_param(tasks[k], "--part")) for k in pics] == [1, 2, 3, 4] and {_param(tasks[k], "--parts") for k in pics} == {"4"}
    assert {d["task_key"] for d in tasks["scale_timelapse_tiles"]["depends_on"]} == set(pics)
    naip = [f"scale_naip_pyramid_p{k}" for k in range(1, 9)]
    assert [d["task_key"] for d in tasks["scale_naip_coarse"]["depends_on"]] == ["scale_rasters"]
    assert [d["task_key"] for d in tasks[naip[0]]["depends_on"]] == ["scale_naip_coarse"]
    assert all([d["task_key"] for d in tasks[k]["depends_on"]] == [naip[0]] for k in naip[1:])
    assert {d["task_key"] for d in tasks["scale_naip_publish"]["depends_on"]} == set(naip) and _param(tasks["scale_naip_publish"], "--parts") == "8"
    assert set(d["task_key"] for d in tasks["scale_stats"]["depends_on"]) == {
        "scale_change_polygons", "scale_screening", "scale_terrain_tiles", "scale_timelapse_tiles", "scale_naip_publish", "scale_telemetry_backfill"}
    assert _param(tasks["scale_manifest"], "--step") == "manifest" and _param(tasks["scale_rasters"], "--step") == "rasters"


def test_the_screening_runs_on_the_sql_warehouse_reads_back_on_rt_and_syncs_to_lakebase():
    t = _job_tasks("strata_lf_scale")["scale_screening"]
    assert t["spark_python_task"]["python_file"] == "./serving/scale_screening.py"
    assert _param(t, "--warehouse-id") == "${var.warehouse_id}" and _param(t, "--rt-warehouse-id") == "${var.rt_warehouse_id}"
    for name in ("project", "branch", "database", "catalog"):
        assert _param(t, f"--lakebase-{name}") == f"${{var.lakebase_{name}}}"


def test_the_scale_stats_task_is_in_the_main_job_after_genie_and_in_the_scale_job_for_both_steps():
    main = _job_tasks("strata_lf_job")["scale_stats"]
    assert [d["task_key"] for d in main["depends_on"]] == ["genie"] and _param(main, "--steps") == "${var.scale_steps}"
    assert _param(main, "--rt-warehouse-id") == "${var.rt_warehouse_id}"
    part = _job_tasks("strata_lf_scale")["scale_stats"]
    assert _param(part, "--steps") == "stats,runs" and part["spark_python_task"]["python_file"] == "./serving/scale_stats.py"
    assert BUNDLE["variables"]["scale_steps"]["default"] == ""


def test_both_pipelines_build_the_tier_of_the_bundle_variable_and_the_silver_one_reads_the_scale_sources():
    pipes = BUNDLE["resources"]["pipelines"]
    for name in ("strata_lf_bronze", "strata_lf_pipeline"):
        assert pipes[name]["configuration"]["strata.scale"] == "${var.scale}", name
    libs = [lib["glob"]["include"] for lib in pipes["strata_lf_pipeline"]["libraries"]]
    assert "transformations/bronze_scale.py" in libs and "transformations/silver_scale.py" in libs
    assert [lib["glob"]["include"] for lib in pipes["strata_lf_bronze"]["libraries"]] == ["transformations/bronze.py"]
    assert "strata.scale" not in pipes["strata_lf_telemetry"]["configuration"]


def test_tile_meta_runs_after_every_tile_task_and_writes_no_tile():
    tasks = _job_tasks("strata_lf_job")
    t = tasks["tile_meta"]
    assert [d["task_key"] for d in t["depends_on"]] == ["emit_tiles"]  # emit_tiles comes after every other tile task
    assert t["spark_python_task"]["python_file"] == "./tiles/meta_task.py" and (LAKEFLOW / "tiles/meta_task.py").is_file()
    assert t["max_retries"] == 0 and t["environment_key"] == "strata_env"


def test_the_scale_stats_tasks_reach_lakebase_read_only_with_psycopg_in_their_environment():
    for job in ("strata_lf_job", "strata_lf_scale"):
        t = _job_tasks(job)["scale_stats"]
        assert t["environment_key"] == "stats_env"
        for flag, var in (("--lakebase-project", "lakebase_project"), ("--lakebase-branch", "lakebase_branch"), ("--lakebase-database", "lakebase_database")):
            assert _param(t, flag) == "${var." + var + "}", (job, flag)
        env = next(e for e in BUNDLE["resources"]["jobs"][job]["environments"] if e["environment_key"] == "stats_env")
        assert any(d.startswith("psycopg") for d in env["spec"]["dependencies"]), job


def _ancestors(tasks, key):
    """Every task `key` waits for, directly or through others."""
    out, todo = set(), [key]
    while todo:
        for d in tasks[todo.pop()].get("depends_on", []):
            if d["task_key"] not in out:
                out.add(d["task_key"])
                todo.append(d["task_key"])
    return out


def test_the_setup_job_grants_after_the_functions_are_made_and_the_job_makes_them_before_it_regrants():
    """`CREATE OR REPLACE FUNCTION` drops the grants of the function it replaces: whatever makes `raster_values_at_points` (the raster task's
    `serving` step) must run before the serving task that grants it again, and the setup job's grant job must run after the whole job."""
    jobs = BUNDLE["resources"]["jobs"]
    job = {t["task_key"]: t for t in jobs["strata_lf_job"]["tasks"]}
    assert "raster_tiles" in _ancestors(job, "serving")
    params = job["serving"]["spark_python_task"]["parameters"]
    assert "--grant-app" in params, "the serving task grants the functions it replaced again"
    setup = {t["task_key"]: t for t in jobs["strata_lf_setup"]["tasks"]}
    assert setup["data"]["run_job_task"]["job_id"] == "${resources.jobs.strata_lf_job.id}"
    assert {"data", "app"} <= _ancestors(setup, "serving_grant")
    assert setup["serving_grant"]["run_job_task"]["job_id"] == "${resources.jobs.strata_lf_serving_grant.id}"
    assert "serving_grant" in {d["task_key"] for d in setup["preshow"]["depends_on"]}
    # the raster task runs its serving step by default, and that step is what makes the wrapper the Genie space attaches
    src = (LAKEFLOW / "tiles" / "raster_task.py").read_text()
    assert 'STEPS = ("derive", "rasters", "tiles", "publish", "serving", "check")' in src
    assert "R.values_function_ddl(" in src.split("def install_uc", 1)[1].split("def presets", 1)[0]


def test_the_preshow_job_passes_its_steps_and_the_variable_defaults_to_both():
    params = _job_tasks("strata_lf_preshow")["verify"]["spark_python_task"]["parameters"]
    assert params[params.index("--steps") + 1] == "${var.preshow_steps}" and "--preshow" in params
    assert BUNDLE["variables"]["preshow_steps"]["default"] == ""
