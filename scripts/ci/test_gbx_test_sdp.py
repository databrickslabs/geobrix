"""gbx:test:sdp (examples/tests/run_sdp_bundle.py): the bundle checks, the plan guard, the poll and the table check.

A fake workspace and a fake `databricks` CLI record every call; nothing reaches a workspace.
"""

import importlib
import json
import subprocess
import sys
import types
from types import SimpleNamespace as NS

import pytest
from conftest import REPO_ROOT

SH = REPO_ROOT / "scripts" / "commands" / "gbx-test-sdp.sh"


@pytest.fixture
def sdp(monkeypatch):
    monkeypatch.syspath_prepend(str(REPO_ROOT / "examples" / "tests"))
    return importlib.import_module("run_sdp_bundle")


def test_help_names_the_options_and_an_unknown_option_exits_2():
    res = subprocess.run(["bash", str(SH), "--help"], capture_output=True, text=True)
    assert res.returncode == 0, res.stderr
    for opt in ("--bundle", "--profile", "--wheel", "--var", "--only", "--pipeline-only", "--pipeline", "--warehouse-id",
                "--timeout-min", "--max-wait-min", "--log"):
        assert opt in res.stdout
    assert subprocess.run(["bash", str(SH), "--nope"], capture_output=True, text=True).returncode == 2


def test_the_runner_is_unbuffered_so_a_log_shows_each_poll_line_as_it_happens():
    assert 'PYTHONUNBUFFERED=1 "${GBX_SDK_PYTHON[@]}" examples/tests/run_sdp_bundle.py' in SH.read_text()


def test_the_known_bundles_resolve_to_their_databricks_yml(sdp):
    for name, path in sdp.BUNDLES.items():
        assert sdp.resolve_bundle(name) == path
        assert sdp.bundle_name(sdp.bundle_text(path)) == name
        assert sdp.environment_versions(sdp.bundle_text(path)) == {"6"}  # the example jobs run Serverless env 6 (PREVIEW channel, DBR 19)
    with pytest.raises(SystemExit, match="no databricks.yml"):
        sdp.resolve_bundle(str(REPO_ROOT / "docs"))


def test_the_crop_yield_bundle_resolves_to_its_lakeflow_folder(sdp):
    path = sdp.resolve_bundle("h3_pixels_crop_yield_lf")
    assert path == REPO_ROOT / "examples" / "notebooks" / "h3-pixels-crop-yield" / "lakeflow"
    assert sdp.bundle_name(sdp.bundle_text(path)) == "h3_pixels_crop_yield_lf"


def test_the_raster_genie_bundle_resolves_to_its_lakeflow_folder(sdp):
    path = sdp.resolve_bundle("raster_genie_lf")
    assert path == REPO_ROOT / "examples" / "notebooks" / "raster-genie" / "lakeflow"
    assert sdp.bundle_name(sdp.bundle_text(path)) == "raster_genie_lf"
    assert sdp.wheel_problem(sdp.default_wheel(sdp.DEFAULT_WHEEL_ENV), sdp.bundle_text(path)) is None


def test_a_wheel_at_a_versioned_folder_is_accepted_and_paired_with_env6(sdp):
    wheel = "/Volumes/c/s/v/env6/0.6.1/geobrix-0.6.1+env6-py3-none-any.whl"
    env6_text = 'environments:\n  - spec:\n      environment_version: "6"\n'
    assert sdp.wheel_env(wheel) == 6
    assert sdp.wheel_problem(wheel, env6_text) is None
    assert sdp.wheel_problem(wheel, sdp.bundle_text(sdp.resolve_bundle("h3_pixels_crop_yield_lf"))) is None
    assert "refuses to import" in sdp.wheel_problem(wheel.replace("env6", "env5"), env6_text)


def test_the_default_wheel_is_the_versioned_staged_env6_wheel(sdp):
    w = sdp.default_wheel(sdp.DEFAULT_WHEEL_ENV)
    assert "/sample-data/geobrix/" in w and w.endswith("/env6/geobrix-%s+env6-py3-none-any.whl" % w.split("/")[-3])
    for name in sdp.BUNDLES:
        text = sdp.bundle_text(sdp.BUNDLES[name])
        assert sdp.wheel_problem(w, text) is None
        assert "refuses to import" in sdp.wheel_problem(w.replace("env6", "env5"), text)
        assert "not an env wheel" in sdp.wheel_problem("/Volumes/x/geobrix-0.6.1-py3-none-any.whl", text)


def test_the_bundles_run_the_pipeline_on_the_preview_channel_with_a_fallback_variable(sdp):
    import re

    for name in sdp.BUNDLES:
        text = sdp.bundle_text(sdp.BUNDLES[name])
        assert re.search(r'^\s+pipeline_channel:\s*\{default:\s*"PREVIEW"\}', text, re.M), name
        assert re.search(r"^\s+channel:\s*\$\{var\.pipeline_channel\}", text, re.M), name
        assert re.search(r"^\s+serverless:\s*true", text, re.M), name
        assert "+env6-py3-none-any.whl" in text, name


def test_the_cli_lines_carry_the_profile_target_and_vars(sdp):
    cmd = sdp.cli(["validate"], "p", "dev", {"gbx_wheel": "/V/w.whl", "full_aoi": "false"}, output_json=True)
    assert cmd == ["databricks", "bundle", "validate", "--profile", "p", "--target", "dev",
                   "--var=gbx_wheel=/V/w.whl", "--var=full_aoi=false", "-o", "json"]


@pytest.mark.parametrize("value", ["naip,dem", "a,b,c", 'say "hi", twice', "plain", "", "x=y,z", "a\nb", "a,\nb"])
def test_a_var_value_with_a_comma_stays_one_pair(sdp, value):
    """The CLI reads --var as a CSV list of NAME=VALUE pairs: a comma in a value must not split the pair."""
    import csv

    arg = sdp.var_arg("land_sources", value)
    assert arg.startswith("--var=")
    pairs = next(csv.reader([arg[len("--var="):]]))  # how the CLI's flag parser reads it
    assert pairs == [f"land_sources={value}"]
    assert sdp.cli(["validate"], "p", None, {"land_sources": value})[-1] == arg


def test_a_plain_var_value_is_not_quoted(sdp):
    assert sdp.var_arg("full_aoi", "false") == "--var=full_aoi=false"
    assert sdp.var_arg("gbx_wheel", "/V/w+env6.whl") == "--var=gbx_wheel=/V/w+env6.whl"


@pytest.mark.parametrize("plan,gone", [
    (json.dumps({"plan": {"resources.pipelines.p": {"action": "recreate"}, "resources.jobs.j": {"action": "update"}}}),
     ["recreate resources.pipelines.p"]),
    (json.dumps({"plan": {"resources.jobs.j": {"action": "update"}}}), []),
    ("update jobs.j\ndelete pipelines.p\n", ["delete pipelines.p"]),
])
def test_a_plan_that_deletes_or_recreates_is_caught(sdp, plan, gone):
    assert sdp.destructive_actions(plan) == gone


def test_a_failure_only_a_drop_fixes_is_one_line_for_the_orchestrator(sdp):
    msg = ("Table `geospatial_docs`.`wireless_coverage_lf`.`wc_lidar_pts` already exists as a MATERIALIZED_VIEW; "
           "a STREAMING_TABLE cannot replace it")
    hint = sdp.drop_hint(msg)
    assert hint.startswith("DROP NEEDED: DROP MATERIALIZED VIEW geospatial_docs.wireless_coverage_lf.wc_lidar_pts")
    assert "drops nothing" in hint
    assert sdp.drop_hint("flow silver_x failed: ZeroDivisionError") is None


def test_summary_ids(sdp):
    s = {"resources": {"jobs": {"j": {"id": "11"}}, "pipelines": {"p": {"id": "abc"}, "q": {}}}}
    assert sdp.summary_ids(s) == ({"j": "11"}, {"p": "abc"})


# ---------------------------------------------------------------------------------------------- the poll


class Clock:
    def __init__(self):
        self.t = 1000.0

    def now(self):
        return self.t

    def sleep(self, s):
        self.t += s


def _run(life, result=None, tasks=()):
    return NS(state=NS(life_cycle_state=life, result_state=result, state_message=""), tasks=list(tasks),
              run_page_url="u")


class FakeW:
    def __init__(self, runs, updates, errors=(), tables=(), counts=None, busy=(), change_after_gets=None):
        self.runs, self.updates, self.errors = list(runs), list(updates), list(errors)
        self.cancelled, self.stopped, self.sql = [], [], []
        self.busy = list(busy)  # per list_runs call: the active run ids (the last entry repeats); none = idle
        self.list_calls, self.gets, self.change_after_gets = 0, 0, change_after_gets
        self.jobs = NS(get_run=self._get_run, cancel_run=lambda run_id: self.cancelled.append(run_id),
                       list_runs=self._list_runs, get=self._get_job)
        self.workspace = NS(download=lambda path: NS(read=lambda: json.dumps({"seq": 3, "timestamp": 7}).encode()))
        self.pipelines = NS(
            list_updates=lambda pipeline_id, max_results: NS(updates=[NS(update_id="u1", creation_time=10**13)]),
            get_update=lambda pipeline_id, update_id: NS(update=NS(state=self._update())),
            list_pipeline_events=lambda **k: iter(self.errors),
            stop=lambda pipeline_id: self.stopped.append(pipeline_id),
            get=lambda pipeline_id: NS(spec=NS(catalog="c", schema="s")),
        )
        self.tables = NS(list=lambda catalog_name, schema_name: list(tables))
        self.warehouses = NS(get=lambda wid: NS(state=NS(value="RUNNING")))
        counts = counts or {}

        def execute(statement, warehouse_id, wait_timeout):
            self.sql.append((statement, warehouse_id))
            n = counts[statement.split()[-1]]
            return NS(status=NS(state="SUCCEEDED"), result=NS(data_array=[[str(n)]]), statement_id="s")

        self.statement_execution = NS(execute_statement=execute)

    def _list_runs(self, job_id, active_only):
        self.list_calls += 1
        ids = self.busy[min(self.list_calls, len(self.busy)) - 1] if self.busy else []
        return iter([NS(run_id=i) for i in ids])

    def _get_job(self, job_id):
        self.gets += 1
        late = self.change_after_gets is not None and self.gets > self.change_after_gets
        return NS(settings={"wheel": "/Volumes/other.whl" if late else "/Volumes/mine.whl"})

    def _get_run(self, run_id):
        return self.runs.pop(0) if len(self.runs) > 1 else self.runs[0]

    def _update(self):
        return self.updates.pop(0) if len(self.updates) > 1 else self.updates[0]


def _poll(sdp, w, clock, **kw):
    lines = []
    out = sdp.poll(w, pipeline_ids={"p": "pid"}, since_ms=0, timeout_s=kw.pop("timeout_s", 600), poll_s=30,
                   say=lines.append, now=clock.now, sleep=clock.sleep, **kw)
    return out, lines


def test_a_job_run_that_succeeds_is_ok(sdp):
    w = FakeW([_run("RUNNING"), _run("TERMINATED", "SUCCESS")], ["RUNNING", "COMPLETED"])
    (ok, problems), lines = _poll(sdp, w, Clock(), run_id=5)
    assert ok and problems == [] and w.cancelled == []
    assert any("pipeline p update u1: RUNNING" in x for x in lines)


def test_a_failed_flow_stops_the_job_run_at_once(sdp):
    err = NS(origin=NS(update_id="u1", flow_name="silver_surfaces"), event_type="flow_progress",
             message="Flow 'silver_surfaces' has FAILED", error=NS(exceptions=[NS(message="ZeroDivisionError")]))
    w = FakeW([_run("RUNNING")], ["RUNNING"], errors=[err])
    (ok, problems), _ = _poll(sdp, w, Clock(), run_id=5)
    assert not ok and w.cancelled == [5]
    assert "silver_surfaces" in problems[0] and "ZeroDivisionError" in problems[0]


def test_an_error_event_of_another_update_does_not_count(sdp):
    old = NS(origin=NS(update_id="older", flow_name="x"), event_type="flow_progress", message="old failure", error=None)
    w = FakeW([_run("RUNNING"), _run("TERMINATED", "SUCCESS")], ["RUNNING", "COMPLETED"], errors=[old])
    (ok, _), _ = _poll(sdp, w, Clock(), run_id=5)
    assert ok


def test_the_time_limit_cancels_the_run(sdp):
    clock = Clock()
    w = FakeW([_run("RUNNING")], ["RUNNING"])
    (ok, problems), _ = _poll(sdp, w, clock, run_id=5, timeout_s=90)
    assert not ok and w.cancelled == [5] and "cancelled" in problems[0] and clock.t - 1000.0 <= 150


def test_a_pipeline_only_update_is_polled_and_stopped_on_failure(sdp):
    w = FakeW([], ["RUNNING", "COMPLETED"])
    (ok, _), _ = _poll(sdp, w, Clock(), update=("pid", "u1"))
    assert ok
    w = FakeW([], ["FAILED"])
    (ok, problems), _ = _poll(sdp, w, Clock(), update=("pid", "u1"))
    assert not ok and "FAILED" in problems[0]
    # a pipeline outside development mode retries a failed update by itself (RETRY_ON_FAILURE): it is stopped
    assert w.stopped == ["pid"]


def test_a_failed_update_in_a_job_run_stops_its_pipeline(sdp):
    w = FakeW([_run("TERMINATED", "FAILED")], ["FAILED"])
    (ok, _), _ = _poll(sdp, w, Clock(), run_id=5)
    assert not ok and w.stopped == ["pid"]
    w = FakeW([_run("RUNNING")], ["FAILED"])  # the job run goes on: it is cancelled, and the pipeline stopped
    (ok, _), _ = _poll(sdp, w, Clock(), run_id=5)
    assert not ok and w.cancelled == [5] and w.stopped == ["pid"]


def test_a_failed_job_task_is_reported(sdp):
    task = NS(task_key="siting", state=NS(result_state="FAILED", life_cycle_state="TERMINATED", state_message="boom"),
              run_page_url="page")
    w = FakeW([_run("TERMINATED", "FAILED", [task])], ["COMPLETED"])
    (ok, problems), _ = _poll(sdp, w, Clock(), run_id=5)
    assert not ok and any("task siting: FAILED boom" in p for p in problems)


# ---------------------------------------------------------------------------------------------- the tables


def test_every_owned_table_must_hold_rows(sdp):
    tables = [NS(name="gold", pipeline_id="pid", table_type="MATERIALIZED_VIEW"),
              NS(name="quarantine", pipeline_id="pid", table_type="STREAMING_TABLE"),
              NS(name="other", pipeline_id="another", table_type="MANAGED")]
    w = FakeW([], ["COMPLETED"], tables=tables, counts={"c.s.gold": 7, "c.s.quarantine": 0})
    lines = []
    assert sdp.check_tables(w, "pid", "wh", say=lines.append) == ["c.s.quarantine is empty"]
    assert [s for s, _ in w.sql] == ["SELECT count(*) FROM c.s.gold", "SELECT count(*) FROM c.s.quarantine"]
    assert sdp.check_tables(w, "pid", "wh", allow_empty=["quarantine"], say=lines.append) == []
    assert sdp.check_tables(FakeW([], ["COMPLETED"]), "pid", "wh") == ["no table of c.s is owned by pipeline pid"]


# ---------------------------------------------------------------------------------------------- main


def _main(sdp, monkeypatch, argv, cli_results, w=None):
    calls = []

    def fake_run(cmd, cwd, say=print):
        calls.append(cmd[2])
        return cli_results.get(cmd[2], subprocess.CompletedProcess(cmd, 0, "{}", ""))

    monkeypatch.setattr(sdp, "run_cli", fake_run)
    if w is not None:
        sdk = types.ModuleType("databricks.sdk")
        sdk.WorkspaceClient = lambda profile: w
        service = types.ModuleType("databricks.sdk.service")
        jobs = types.ModuleType("databricks.sdk.service.jobs")
        jobs.PipelineParams = lambda full_refresh: NS(full_refresh=full_refresh)
        service.jobs = jobs
        for name, mod in (("databricks.sdk", sdk), ("databricks.sdk.service", service),
                          ("databricks.sdk.service.jobs", jobs)):
            monkeypatch.setitem(sys.modules, name, mod)
    return sdp.main(argv), calls


def test_the_profile_is_required(sdp, monkeypatch):
    with pytest.raises(SystemExit) as exc:
        _main(sdp, monkeypatch, ["--bundle", "wireless_coverage_lf", "--validate-only"], {})
    assert exc.value.code == 2


def test_validate_only_validates_and_plans_and_deploys_nothing(sdp, monkeypatch):
    code, calls = _main(sdp, monkeypatch, ["--bundle", "wireless_coverage_lf", "--profile", "p", "--validate-only"], {})
    assert code == 0 and calls == ["validate", "plan"]


def test_a_destructive_plan_stops_before_the_deploy(sdp, monkeypatch, capsys):
    plan = subprocess.CompletedProcess([], 0, json.dumps({"plan": {"pipelines.p": {"action": "delete"}}}), "")
    code, calls = _main(sdp, monkeypatch, ["--bundle", "wireless_coverage_lf", "--profile", "p", "--no-run"],
                        {"plan": plan})
    assert code == 1 and calls == ["validate", "plan"] and "DESTRUCTIVE PLAN" in capsys.readouterr().out


def test_a_full_run_deploys_runs_the_job_and_checks_the_tables(sdp, monkeypatch):
    summary = subprocess.CompletedProcess([], 0, json.dumps(
        {"resources": {"jobs": {"wc_job": {"id": "42"}}, "pipelines": {"wc_pipe": {"id": "pid"}}}}), "")
    w = FakeW([_run("TERMINATED", "SUCCESS")], ["COMPLETED"],
              tables=[NS(name="gold", pipeline_id="pid", table_type="MATERIALIZED_VIEW")], counts={"c.s.gold": 3})
    started = []
    w.jobs.run_now = lambda **kw: started.append(kw) or NS(run_id=5)
    code, calls = _main(sdp, monkeypatch, ["--bundle", "wireless_coverage_lf", "--profile", "p", "--warehouse-id",
                                           "wh", "--only", "land,pipeline", "--full-refresh", "--poll-secs", "0",
                                           "--var", "full_aoi=false"], {"summary": summary}, w=w)
    assert code == 0 and calls == ["validate", "plan", "deploy", "summary"]
    assert started[0]["job_id"] == 42 and started[0]["only"] == ["land", "pipeline"]
    assert started[0]["pipeline_params"].full_refresh is True and len(started[0]["idempotency_token"]) == 32
    assert w.sql == [("SELECT count(*) FROM c.s.gold", "wh")]


def _job_only_summary():
    return subprocess.CompletedProcess([], 0, json.dumps({"resources": {"jobs": {"j": {"id": "42"}}}}), "")


def test_a_job_only_bundle_runs_its_named_tasks(sdp, monkeypatch, capsys):
    w = FakeW([_run("TERMINATED", "SUCCESS")], [])
    started = []
    w.jobs.run_now = lambda **kw: started.append(kw) or NS(run_id=5)
    code, calls = _main(sdp, monkeypatch, ["--bundle", "wireless_coverage_lf", "--profile", "p", "--only", "verify",
                                           "--no-table-check", "--poll-secs", "0"], {"summary": _job_only_summary()}, w=w)
    assert code == 0 and calls == ["validate", "plan", "deploy", "summary"]
    assert started[0]["job_id"] == 42 and started[0]["only"] == ["verify"]
    assert "SUCCEEDED" in capsys.readouterr().out


def test_a_job_only_run_with_a_table_check_says_no_tables_were_checked(sdp, monkeypatch, capsys):
    w = FakeW([_run("TERMINATED", "SUCCESS")], [])
    w.jobs.run_now = lambda **kw: NS(run_id=5)
    code, _ = _main(sdp, monkeypatch, ["--bundle", "wireless_coverage_lf", "--profile", "p", "--only", "verify",
                                       "--warehouse-id", "wh", "--poll-secs", "0"], {"summary": _job_only_summary()}, w=w)
    out = capsys.readouterr().out
    assert code == 0 and "no pipeline: no tables checked" in out and "TABLES OK" not in out


def test_a_job_only_bundle_without_only_is_refused(sdp, monkeypatch, capsys):
    w = FakeW([_run("TERMINATED", "SUCCESS")], [])
    w.jobs.run_now = lambda **kw: pytest.fail("the job must not start")
    code, _ = _main(sdp, monkeypatch, ["--bundle", "wireless_coverage_lf", "--profile", "p", "--no-table-check"],
                    {"summary": _job_only_summary()}, w=w)
    assert code == 1 and "deployed no pipeline" in capsys.readouterr().out


def test_pipeline_only_needs_a_pipeline_even_with_only(sdp, monkeypatch, capsys):
    w = FakeW([_run("TERMINATED", "SUCCESS")], [])
    code, _ = _main(sdp, monkeypatch, ["--bundle", "wireless_coverage_lf", "--profile", "p", "--pipeline-only",
                                       "--only", "verify", "--no-table-check"], {"summary": _job_only_summary()}, w=w)
    assert code == 1 and "deployed no pipeline" in capsys.readouterr().out


def _two_pipelines_summary():
    return subprocess.CompletedProcess([], 0, json.dumps(
        {"resources": {"jobs": {"j": {"id": "42"}}, "pipelines": {"a_pipe": {"id": "pa"}, "b_pipe": {"id": "pb"}}}}), "")


def test_pipeline_only_of_a_bundle_of_two_pipelines_updates_the_one_named(sdp, monkeypatch, capsys):
    w = FakeW([], ["COMPLETED"])
    started = []
    w.pipelines.start_update = lambda **kw: started.append(kw) or NS(update_id="u1")
    code, calls = _main(sdp, monkeypatch, ["--bundle", "wireless_coverage_lf", "--profile", "p", "--pipeline-only",
                                           "--pipeline", "b_pipe", "--no-table-check", "--poll-secs", "0"],
                        {"summary": _two_pipelines_summary()}, w=w)
    assert code == 0 and calls == ["validate", "plan", "deploy", "summary"] and started == [{"pipeline_id": "pb", "full_refresh": False}]


def test_pipeline_only_of_two_pipelines_without_a_name_or_with_a_wrong_one_is_refused(sdp, monkeypatch, capsys):
    w = FakeW([], ["COMPLETED"])
    w.pipelines.start_update = lambda **kw: pytest.fail("no update may start")
    code, _ = _main(sdp, monkeypatch, ["--bundle", "wireless_coverage_lf", "--profile", "p", "--pipeline-only", "--no-table-check"],
                    {"summary": _two_pipelines_summary()}, w=w)
    assert code == 1 and "Fix: name one with --pipeline" in capsys.readouterr().out
    code, _ = _main(sdp, monkeypatch, ["--bundle", "wireless_coverage_lf", "--profile", "p", "--pipeline-only", "--pipeline", "c_pipe",
                                       "--no-table-check"], {"summary": _two_pipelines_summary()}, w=w)
    assert code == 1 and "the bundle's pipelines are ['a_pipe', 'b_pipe']" in capsys.readouterr().out
    with pytest.raises(SystemExit) as exc:  # --pipeline belongs to --pipeline-only
        _main(sdp, monkeypatch, ["--bundle", "wireless_coverage_lf", "--profile", "p", "--pipeline", "a_pipe", "--no-table-check"], {})
    assert exc.value.code == 2


def test_the_profiles_own_warehouse_key_beats_the_shared_one(sdp, tmp_path):
    cfg = tmp_path / "databricks_cluster_config.env"
    cfg.write_text("GBX_UC_WAREHOUSE_ID=shared\nGBX_UC_GATE_WAREHOUSE_ID__fevm_geo=own\n")
    assert sdp.config_warehouse("fevm-geo", cfg) == ("own", "GBX_UC_GATE_WAREHOUSE_ID__fevm_geo")
    assert sdp.config_warehouse("other", cfg) == ("shared", "GBX_UC_WAREHOUSE_ID")


def test_a_run_needs_a_warehouse_for_the_table_check(sdp, monkeypatch):
    monkeypatch.setattr(sdp, "config_warehouse", lambda profile: (None, None))
    with pytest.raises(SystemExit) as exc:
        _main(sdp, monkeypatch, ["--bundle", "wireless_coverage_lf", "--profile", "p"], {})
    assert exc.value.code == 2


# ---------------------------------------------------------------------------------------------- the start guards


def _guarded_main(sdp, monkeypatch, extra, w, clock=None):
    clock = clock or Clock()
    monkeypatch.setattr(sdp, "_clock", clock.now)
    monkeypatch.setattr(sdp, "_nap", clock.sleep)
    started = []
    w.jobs.run_now = lambda **kw: started.append(kw) or NS(run_id=5)
    code, calls = _main(sdp, monkeypatch, ["--bundle", "wireless_coverage_lf", "--profile", "p", "--only", "verify",
                                           "--no-table-check", "--poll-secs", "30", *extra],
                        {"summary": subprocess.CompletedProcess([], 0, json.dumps(
                            {"workspace": {"state_path": "/Workspace/Users/me/.bundle/b/dev/state"},
                             "resources": {"jobs": {"j": {"id": "42"}}}}), "")}, w=w)
    return code, started, clock


def test_a_job_that_stays_busy_is_given_up_on_without_run_now(sdp, monkeypatch, capsys):
    w = FakeW([_run("TERMINATED", "SUCCESS")], [], busy=[[777]])
    code, started, clock = _guarded_main(sdp, monkeypatch, ["--max-wait-min", "2"], w)
    out = capsys.readouterr().out
    assert code == 1 and started == []
    assert "gave up waiting for j: still busy after 2 min (active run 777)" in out
    assert 120 <= clock.t - 1000.0 < 160  # it waited the two minutes, not the 75 of the old queue


def test_a_job_that_frees_up_in_time_is_started(sdp, monkeypatch, capsys):
    w = FakeW([_run("TERMINATED", "SUCCESS")], [], busy=[[777], [777], []])
    code, started, clock = _guarded_main(sdp, monkeypatch, ["--max-wait-min", "5"], w)
    assert code == 0 and len(started) == 1 and "busy (active run 777): waiting up to 5 min" in capsys.readouterr().out
    assert clock.t - 1000.0 == 60


def test_a_changed_bundle_is_refused_without_run_now(sdp, monkeypatch, capsys):
    w = FakeW([_run("TERMINATED", "SUCCESS")], [], change_after_gets=1)  # the job definition moves after our stamp
    code, started, _ = _guarded_main(sdp, monkeypatch, [], w)
    out = capsys.readouterr().out
    assert code == 1 and started == []
    assert "the deployed bundle changed since this run was prepared" in out and "/Volumes/other.whl" not in out


def test_a_bundle_redeployed_while_waiting_is_refused(sdp, monkeypatch, capsys):
    w = FakeW([_run("TERMINATED", "SUCCESS")], [], busy=[[777], []])
    idle_next = w.jobs.list_runs

    def list_runs(job_id, active_only):  # the other agent deploys during our wait: the state file moves on
        w.workspace = NS(download=lambda path: NS(read=lambda: json.dumps({"seq": 4, "timestamp": 9}).encode()))
        return idle_next(job_id, active_only)
    w.jobs.list_runs = list_runs
    code, started, _ = _guarded_main(sdp, monkeypatch, ["--max-wait-min", "5"], w)
    out = capsys.readouterr().out
    assert code == 1 and started == [] and "the deployed bundle changed" in out and "seq=3" in out and "seq=4" in out


def test_a_missing_state_file_prints_a_note_and_never_blocks_the_run(sdp, monkeypatch, capsys):
    w = FakeW([_run("TERMINATED", "SUCCESS")], [])

    def gone(path):
        raise RuntimeError("RESOURCE_DOES_NOT_EXIST")
    w.workspace = NS(download=gone)
    code, started, _ = _guarded_main(sdp, monkeypatch, [], w)
    out = capsys.readouterr().out
    assert code == 0 and len(started) == 1
    assert "note: deployment.json is unreadable (RuntimeError): the bundle check uses the job and pipeline definitions only" in out


def test_a_missing_state_file_still_catches_a_changed_job_definition(sdp, monkeypatch, capsys):
    w = FakeW([_run("TERMINATED", "SUCCESS")], [], change_after_gets=1)
    w.workspace = NS(download=lambda path: (_ for _ in ()).throw(RuntimeError("gone")))
    code, started, _ = _guarded_main(sdp, monkeypatch, [], w)
    assert code == 1 and started == [] and "the deployed bundle changed" in capsys.readouterr().out


def test_the_state_file_fields_are_the_ones_a_real_deployment_json_holds(sdp):
    real = {"version": 1, "seq": 118, "cli_version": "1.30.0", "timestamp": "2026-12-13T08:41:06.817408Z", "files": [],
            "id": "3fd58c80"}
    w = NS(workspace=NS(download=lambda path: NS(read=lambda: json.dumps(real).encode())))
    assert sdp._deployment_state(w, "/Workspace/x/state") == ("seq=118 timestamp=2026-12-13T08:41:06.817408Z", None)


def test_the_normal_path_prints_one_start_line_with_the_run_id_and_no_host(sdp, monkeypatch, capsys):
    run = _run("TERMINATED", "SUCCESS")
    run.run_page_url = "https://adb-123.45.azuredatabricks.net/jobs/42/runs/5?o=99"
    w = FakeW([run], [])
    code, started, _ = _guarded_main(sdp, monkeypatch, [], w)
    out = capsys.readouterr().out
    assert code == 0 and len(started) == 1
    assert [ln.strip() for ln in out.splitlines() if "started job run" in ln] == ["started job run 5: /jobs/42/runs/5"]
    assert "azuredatabricks" not in out and "o=99" not in out


def test_a_fragment_run_url_keeps_its_path_and_loses_the_host(sdp):
    assert sdp.run_path("https://adb-1.net/?o=9#job/42/run/5") == "/#job/42/run/5"
    assert sdp.run_path(None, 42, 5) == "/jobs/42/runs/5"


def test_max_wait_zero_does_not_wait(sdp, monkeypatch, capsys):
    busy = FakeW([_run("TERMINATED", "SUCCESS")], [], busy=[[777]])
    code, started, clock = _guarded_main(sdp, monkeypatch, ["--max-wait-min", "0"], busy)
    assert code == 1 and started == [] and clock.t == 1000.0 and busy.list_calls == 1
    assert "gave up waiting for j: still busy after 0 min (active run 777)" in capsys.readouterr().out
    idle = FakeW([_run("TERMINATED", "SUCCESS")], [])
    code, started, clock = _guarded_main(sdp, monkeypatch, ["--max-wait-min", "0"], idle)
    assert code == 0 and len(started) == 1 and clock.t == 1000.0


def test_a_negative_max_wait_is_refused(sdp, monkeypatch):
    with pytest.raises(SystemExit) as exc:
        _main(sdp, monkeypatch, ["--bundle", "wireless_coverage_lf", "--profile", "p", "--max-wait-min", "-1"], {})
    assert exc.value.code == 2


# ---------------------------------------------------------------------------------------------- edit-safe scripts

GUARDED = ("gbx-test-sdp gbx-app-deploy gbx-bench-cluster gbx-bench-pool gbx-bench-all gbx-bench-changed "
           "gbx-bench-heavyweight gbx-bench-lightweight gbx-bench-readers gbx-bench-seed gbx-bench-gen-data "
           "gbx-bench-uc-probes gbx-test-notebooks-serverless gbx-uc-tests gbx-test-lakeflow-connector "
           "gbx-test-databricks gbx-test-bundle-databricks gbx-test-mutation-databricks "
           "gbx-test-primitive-databricks").split()


@pytest.mark.parametrize("name", GUARDED)
def test_a_workspace_launching_command_is_one_block_ending_in_exit(name):
    """Bash reads a script while it runs; an edit mid-run made a running copy read shifted lines and start the runner twice."""
    path = REPO_ROOT / "scripts" / "commands" / f"{name}.sh"
    lines = path.read_text().split("\n")
    start = lines.index("{")
    assert all(not ln.strip() or ln.lstrip().startswith("#") for ln in lines[1:start]), "code before the block"
    tail = [ln for ln in lines if ln.strip()]
    assert tail[-2:] == ["exit $?", "}"], "nothing may follow the block"
    assert subprocess.run(["bash", "-n", str(path)], capture_output=True).returncode == 0


def test_a_script_edited_while_it_runs_still_does_what_it_was_read_as(tmp_path):
    """The block form: rewrite the file (shifting every byte) after bash started it; it must not run a line twice."""
    import time as _time

    marker, flag, log = tmp_path / "marker", tmp_path / "go", tmp_path / "log"
    script = tmp_path / "s.sh"
    body = ("# Edit-safe\n{\nwhile [ ! -e %s ]; do sleep 0.05; done\necho launched >> %s\nexit 0\n}\n" % (flag, log))
    script.write_text("#!/bin/bash\n" + body)
    proc = subprocess.Popen(["bash", str(script)])
    _time.sleep(0.3)
    script.write_text("#!/bin/bash\n# a comment that moves every later byte by a lot ..............\n" + body + "echo extra >> %s\n" % marker)
    flag.write_text("")
    assert proc.wait(timeout=20) == 0
    assert log.read_text() == "launched\n" and not marker.exists()


def test_no_deploy_runs_the_job_as_deployed_without_validate_plan_or_deploy(sdp, monkeypatch, capsys):
    """Another tree's deploy is live (a lane sharing the bundle): the run must start from it, not roll it back."""
    w = FakeW([_run("TERMINATED", "SUCCESS")], [])
    started = []
    w.jobs.run_now = lambda **kw: started.append(kw) or NS(run_id=5)
    code, calls = _main(sdp, monkeypatch, ["--bundle", "wireless_coverage_lf", "--profile", "p", "--only", "verify",
                                           "--no-deploy", "--no-table-check", "--poll-secs", "0"], {"summary": _job_only_summary()}, w=w)
    out = capsys.readouterr().out
    assert code == 0 and calls == ["summary"] and started[0]["only"] == ["verify"]
    assert "as deployed" in out


def test_no_deploy_does_not_combine_with_a_mode_that_deploys_or_runs_nothing(sdp, monkeypatch):
    for other in ("--no-run", "--validate-only"):
        with pytest.raises(SystemExit) as exc:
            _main(sdp, monkeypatch, ["--bundle", "wireless_coverage_lf", "--profile", "p", "--no-deploy", other], {})
        assert exc.value.code == 2


def test_a_run_of_named_tasks_watches_only_the_pipelines_those_tasks_update(sdp):
    tasks = [NS(task_key="pipeline", pipeline_task=NS(pipeline_id="pid")), NS(task_key="tiles", pipeline_task=None),
             NS(task_key="other_pipe", pipeline_task=NS(pipeline_id="qid"))]
    pipes = {"p": "pid", "q": "qid"}
    assert sdp.pipelines_run_by(NS(tasks=tasks), ["tiles"], pipes) == {}  # another lane's update is not this run's
    assert sdp.pipelines_run_by(NS(tasks=tasks), ["tiles", "pipeline"], pipes) == {"p": "pid"}
    assert sdp.pipelines_run_by(NS(tasks=tasks), None, pipes) == pipes
    assert sdp.pipelines_run_by({"no": "tasks"}, ["tiles"], pipes) == pipes  # settings without a task list: watch them all


def test_a_failed_update_of_another_lane_does_not_cancel_a_run_of_other_tasks(sdp, monkeypatch, capsys):
    summary = subprocess.CompletedProcess([], 0, json.dumps(
        {"resources": {"jobs": {"j": {"id": "42"}}, "pipelines": {"p": {"id": "pid"}}}}), "")
    w = FakeW([_run("RUNNING", None), _run("TERMINATED", "SUCCESS")], ["FAILED"], errors=[NS(origin=NS(update_id="u1", flow_name="silver_x"), event_type="flow_progress", message="Flow 'silver_x' has FAILED",
                                                                                     error=NS(exceptions=[NS(message="boom")]))])
    w.jobs.run_now = lambda **kw: NS(run_id=5)
    w.jobs.get = lambda job_id: NS(settings=NS(tasks=[NS(task_key="tiles", pipeline_task=None),
                                                      NS(task_key="pipeline", pipeline_task=NS(pipeline_id="pid"))]))
    code, _ = _main(sdp, monkeypatch, ["--bundle", "wireless_coverage_lf", "--profile", "p", "--only", "tiles", "--no-deploy",
                                       "--no-table-check", "--poll-secs", "0"], {"summary": summary}, w=w)
    out = capsys.readouterr().out
    assert code == 0 and w.cancelled == [] and "watching pipelines none" in out
