"""The one-run setup (strata_lf_setup), the pre-show check, the reset job and the run target that brings a workspace up from nothing."""

import re
import types
from pathlib import Path

import yaml
from setup import app_task, reset_task, telemetry_seed
from verify import probes

LAKEFLOW = Path(__file__).resolve().parent.parent
BUNDLE = yaml.safe_load((LAKEFLOW / "databricks.yml").read_text())
APP_BUNDLE = yaml.safe_load((LAKEFLOW.parent.parent.parent / "apps" / "strata" / "databricks.yml").read_text())


def _tasks(job):
    return {t["task_key"]: t for t in BUNDLE["resources"]["jobs"][job]["tasks"]}


def _deps(t):
    return {d["task_key"] for d in t.get("depends_on", [])}


def _param(t, flag):
    p = t["spark_python_task"]["parameters"]
    return p[p.index(flag) + 1]


# --- the setup job -------------------------------------------------------------------------------------------------------


def test_setup_makes_the_objects_and_gauges_latest_before_the_data_job_and_ends_with_the_preshow_check():
    t = _tasks("strata_lf_setup")
    assert "depends_on" not in t["objects"] and t["objects"]["spark_python_task"]["python_file"] == "./verify/verify_task.py"
    assert _deps(t["telemetry_setup"]) == {"objects"} and _deps(t["telemetry_first"]) == {"telemetry_setup"}
    # the gold functions of the serving task read gauges_latest, so a first telemetry update comes before strata_lf_job
    assert _deps(t["data"]) == {"telemetry_first", "uc_deps"} and "strata_lf_job" in t["data"]["run_job_task"]["job_id"]
    # the UC functions' wheels are staged before strata_lf_job's raster task creates the functions
    assert _deps(t["uc_deps"]) == {"objects"} and _param(t["uc_deps"], "--mode") == "${var.gbx_uc_deps}"
    assert BUNDLE["variables"]["gbx_uc_deps"]["default"] == "shared" and BUNDLE["targets"]["run"]["variables"]["gbx_uc_deps"] == "volume"
    for k in ("telemetry_first", "telemetry"):
        assert "strata_lf_telemetry" in t[k]["pipeline_task"]["pipeline_id"]
    assert _deps(t["seed"]) == {"data"} and _deps(t["telemetry"]) == {"seed"} and _deps(t["genie_ask"]) == {"telemetry"}
    assert _param(t["genie_ask"], "--steps") == "ask"
    assert _deps(t["app"]) == {"data"} and _deps(t["serving_grant"]) == {"app"} and _deps(t["telemetry_grant"]) == {"app", "telemetry"}
    assert "strata_lf_serving_grant" in t["serving_grant"]["run_job_task"]["job_id"]
    assert "strata_lf_telemetry_grant" in t["telemetry_grant"]["run_job_task"]["job_id"]
    assert _deps(t["preshow"]) == {"genie_ask", "serving_grant", "telemetry_grant"} and "strata_lf_preshow" in t["preshow"]["run_job_task"]["job_id"]
    for k, task in t.items():
        if "spark_python_task" in task:
            assert task["max_retries"] == 0 and task["disable_auto_optimization"] is True, k


def test_the_preshow_and_reset_jobs_install_no_wheel_so_they_start_fast():
    jobs = BUNDLE["resources"]["jobs"]
    pre = _tasks("strata_lf_preshow")["verify"]
    assert "--preshow" in pre["spark_python_task"]["parameters"] and "--strict" in pre["spark_python_task"]["parameters"]
    # the Postgres driver for the Lakebase tile read, and no wheel
    assert jobs["strata_lf_preshow"]["environments"][0]["spec"]["dependencies"] == ["psycopg[binary]>=3.2,<4"]
    reset = jobs["strata_lf_reset"]["environments"][0]["spec"]["dependencies"]
    assert all("gbx_wheel" not in d for d in reset) and any(d.startswith("psycopg") for d in reset)
    assert _tasks("strata_lf_reset")["reset"]["timeout_seconds"] <= 600


def test_the_run_target_makes_its_warehouse_and_ships_the_app_with_the_bundle():
    run = BUNDLE["targets"]["run"]
    # the demo's own serverless warehouse, made by the run target, so the DBSQL timings of the talk are its own
    wh = run["resources"]["sql_warehouses"]["strata_sql"]
    assert wh["enable_serverless_compute"] is True and wh["warehouse_type"] == "PRO" and wh["cluster_size"] == "2X-Small" and wh["auto_stop_mins"] == 10
    assert run["variables"]["warehouse_id"] == "${resources.sql_warehouses.strata_sql.id}"
    assert run["variables"]["app_source_path"] == "${workspace.file_path}/apps/strata"
    assert run["sync"]["paths"] == [".", "../../../apps/strata"]
    assert "../../../apps/strata/client/src/generated/sources.json" in run["sync"]["include"]
    # every generated/ file the client imports travels with the upload: the build on compute cannot see the repo (a missing one is "Error building app")
    client = LAKEFLOW.parent.parent.parent / "apps" / "strata" / "client" / "src"
    imported = {m for f in client.rglob("*.ts*") for m in re.findall(r'from\s+"(?:\.\.?/)+generated/([\w-]+\.json)"', f.read_text())}
    assert imported >= {"sources.json", "functions.json"}
    for name in imported:
        assert f"../../../apps/strata/client/src/generated/{name}" in run["sync"]["include"], f"generated/{name} is not in the run target's sync include"
    # the switches have empty defaults: nothing workspace-specific is committed
    for name in ("rt_recording", "show_recordings", "app_source_path"):
        assert BUNDLE["variables"][name]["default"] == ""
    assert BUNDLE["variables"]["private_content"]["default"] == "0"


def test_the_dev_target_declares_no_warehouse_so_parallel_dev_deploys_make_and_bind_nothing():
    """Several lanes deploy dev side by side: the dev warehouse is the override's warehouse_id, never a resource of the bundle."""
    assert "sql_warehouses" not in BUNDLE["resources"]
    dev = BUNDLE["targets"]["dev"] or {}
    assert "sql_warehouses" not in (dev.get("resources") or {})
    assert "warehouse_id" not in (dev.get("variables") or {})


# --- the app task ---------------------------------------------------------------------------------------------------------


def _ns(**kw):
    base = dict(catalog="c", schema="strata", volume="data", warehouse_id="wh1", rt_warehouse_id="", private_content="0", rt_recording="")
    return types.SimpleNamespace(**{**base, **kw})


def test_the_app_spec_comes_from_the_app_bundle_with_the_setup_values_filled():
    spec = app_task.app_spec(APP_BUNDLE, app_task.app_values(_ns(rt_recording="rehearsal-x"), "projects/p/branches/b", "projects/p/branches/b/databases/d", "sp1"))
    names = {r["name"]: r for r in spec["resources"]}
    assert names["sql-warehouse-id"]["sql_warehouse"]["id"] == "wh1"
    assert names["data-volume"]["uc_securable"] == {"securable_type": "VOLUME", "securable_full_name": "c.strata.data", "permission": "READ_VOLUME"}
    assert names["postgres"]["postgres"]["branch"] == "projects/p/branches/b" and names["genie-space-id"]["genie_space"]["space_id"] == "sp1"
    env = {e["name"]: e for e in spec["env_vars"]}
    assert env["STRATA_REHEARSAL"]["value"] == "0" and env["STRATA_RT_RECORDING"]["value"] == "rehearsal-x"
    assert env["STRATA_PRIVATE_CONTENT"]["value"] == "0"
    assert spec["command"] == ["node", "dist/server/index.js"] and set(spec["user_api_scopes"]) == {"genie", "sql"}
    # no RT warehouse: its resource and the variable that reads it are left out, not sent empty
    assert "rt-warehouse-id" not in names and "STRATA_RT_WAREHOUSE_ID" not in env and spec["dropped"] == ["rt-warehouse-id"]
    assert "${" not in str(spec)


def test_an_rt_warehouse_is_kept_when_there_is_one():
    spec = app_task.app_spec(APP_BUNDLE, app_task.app_values(_ns(rt_warehouse_id="rt1"), "b", "d", "sp"))
    assert {r["name"] for r in spec["resources"]} >= {"rt-warehouse-id"} and spec["dropped"] == []
    assert any(e["name"] == "STRATA_RT_WAREHOUSE_ID" for e in spec["env_vars"])


def test_the_app_task_names_what_the_deploy_lacks():
    spec = app_task.app_spec(APP_BUNDLE, app_task.app_values(_ns(), "b", "d", ""))
    problems = app_task.missing_inputs(spec, set())
    assert any("sources.json" in p and "pnpm" in p for p in problems)
    assert any("functions.json" in p and "pnpm" in p for p in problems)
    assert any("genie-space-id" in p for p in problems)
    ok = app_task.app_spec(APP_BUNDLE, app_task.app_values(_ns(), "b", "d", "sp"))
    assert app_task.missing_inputs(ok, {"client/src/generated/sources.json", "client/src/generated/functions.json"}) == []
    # one of the two missing is named alone
    assert [p.split(" ")[0] for p in app_task.missing_inputs(ok, {"client/src/generated/sources.json"})] == ["client/src/generated/functions.json"]


def test_fill_refuses_a_variable_the_setup_does_not_set():
    try:
        app_task.fill("${var.nope}", {})
    except KeyError as e:
        assert "nope" in str(e)
    else:
        raise AssertionError("expected a KeyError")


# --- the seed and the reset ------------------------------------------------------------------------------------------------


def test_the_seed_takes_the_newest_replay_file_and_marks_its_rows_as_not_sent():
    assert telemetry_seed.newest_replay(["usgs_2026-12-11.jsonl", "usgs_2026-12-12.jsonl", "x.json"]) == "usgs_2026-12-12.jsonl"
    assert telemetry_seed.newest_replay([]) is None
    sql = telemetry_seed.seed_sql("c.s.telemetry_raw", "/Volumes/c/s/data/replay/usgs_2026-12-12.jsonl")
    assert "CAST(NULL AS TIMESTAMP) AS ingested_at" in sql and "'source_ts', ts" in sql and "to_timestamp(ts) AS ts" in sql
    # idempotent on (gauge, time): a second seed, or one after a history backfill, adds nothing
    assert "LEFT ANTI JOIN c.s.telemetry_raw t ON t.gauge_id = f.gauge_id AND t.ts = f.ts" in sql
    assert telemetry_seed.seeded_sql("t").endswith("WHERE ingested_at IS NULL")


def test_the_reset_deletes_only_what_the_app_sent_and_every_saved_area():
    sql = reset_task.telemetry_sql("c", "s")
    assert sql == "DELETE FROM c.s.telemetry_raw WHERE ingested_at IS NOT NULL AND payload:origin::string IS NULL"
    # the backfill (tens of millions of rows) is sent with ingested_at and an origin in its payload: a reset must never delete it
    from ingest import usgs_backfill

    assert usgs_backfill.ORIGIN and "origin" in sql
    # annotations first: they reference the saved areas
    assert reset_task.PG_RESET == ("DELETE FROM public.annotation", "DELETE FROM public.saved_aoi")


# --- the pre-show check ------------------------------------------------------------------------------------------------------


def test_a_red_row_has_a_fix_line_and_info_rows_never_count():
    out = probes.preshow_rows([
        probes.Check("warehouse", "ok", "strata-sql RUNNING"),
        probes.Check("tiles", "missing", "2 missing"),
        probes.Check("gauges", "unknown", "boom", "a fix of its own"),
        probes.Check("mcp", "info", "missing (the talk does not use it)"),
    ])
    lines = out.splitlines()
    assert lines[0].startswith("GREEN") and lines[1].startswith("RED") and "Fix: " + probes.FIXES["tiles"] in lines[2]
    assert "Fix: a fix of its own" in lines[4] and lines[5].startswith("INFO")
    assert out.rstrip().endswith("2 RED: 4 checks")
    assert probes.preshow_rows([probes.Check("app", "ok", "x")]).rstrip().endswith("ALL GREEN: 1 checks")


def test_rt_is_green_live_or_from_a_recording_and_red_with_neither():
    assert probes.rt_preshow({"id": "r", "name": "strata-rt", "warehouse_type": "REALTIME", "state": "RUNNING"}, "", None).status == "ok"
    assert probes.rt_preshow({"id": "r", "warehouse_type": "PRO"}, "", None).status == "missing"
    rec = probes.rt_preshow(None, "rehearsal-x", False)
    assert rec.status == "ok" and "rehearsal-x" in rec.detail and "offers no REALTIME" in rec.detail
    assert probes.rt_preshow(None, "", False).status == "missing"


def test_the_tiles_check_names_each_missing_archive():
    assert probes.missing_tiles([f"{t}.pmtiles" for t in probes.HERO_TILESETS]) == []
    assert probes.missing_tiles(["naip.pmtiles", "naip.pmtiles.tmp"]) == [t for t in probes.HERO_TILESETS if t != "naip"]


def test_every_preshow_check_has_a_default_fix_and_one_that_raises_is_red(monkeypatch):
    from verify import reach

    monkeypatch.setattr(reach, "probe_source", lambda source, endpoints=None, timeout=20.0: [("https://h/x", "tcp", "timed out")])
    names = {fn.__name__.removeprefix("check_").removesuffix("_preshow").removesuffix("_warm").removesuffix("_info") for fn in probes.PRESHOW_CHECKS}
    assert names - {"mcp"} <= set(probes.FIXES)

    class W:
        api_client = types.SimpleNamespace(do=lambda *a, **k: (_ for _ in ()).throw(TimeoutError()))

        def get_workspace_id(self):
            raise TimeoutError()

    out = probes.run_preshow(W(), None, {"catalog": "c", "schema": "s", "volume": "v", "warehouse_id": "w"})
    from verify import reach as _r

    assert len(out) == len(probes.PRESHOW_CHECKS) - 1 + len(_r.ENDPOINTS)  # the sources check gives a row per source
    by = {c.name: c for c in out}
    assert by["land:rrc_p5"].status == "missing" and "unreachable at tcp" in by["land:rrc_p5"].detail
    assert by["warehouse"].status == "unknown" and by["app"].status == "missing"


def test_uc_deps_counts_a_folder_staged_only_with_its_list_and_both_architectures(tmp_path):
    from setup import uc_deps

    assert not uc_deps.staged(str(tmp_path))
    (tmp_path / "wheels.txt").write_text("x")
    for a in ("x86_64", "aarch64"):
        (tmp_path / a).mkdir()
    assert not uc_deps.staged(str(tmp_path))
    for a in ("x86_64", "aarch64"):
        (tmp_path / a / "h3-4.5.0.whl").write_text("")
    assert uc_deps.staged(str(tmp_path))


def test_the_reset_and_the_checks_never_create_or_drop_a_catalog():
    """The Lakebase catalog is made once (it needs CREATE CATALOG on the metastore, a short-lived grant on some workspaces); the reset
    job and the checks only read it, or delete rows."""
    import re

    for f in ("setup/reset_task.py", "setup/app_task.py", "verify/probes.py", "verify/verify_task.py"):
        src = (LAKEFLOW / f).read_text()
        # a statement (CREATE CATALOG IF ..., DROP CATALOG `x`, an f-string name) or an SDK call; prose that names the privilege is fine
        assert not re.search(r"(CREATE|DROP)\s+CATALOG\s+(IF\b|`|\{|[a-z_]+\b(?<!on)\s*(CASCADE|;|\"|')|$)|DROP\s+CATALOG|create_catalog|delete_catalog|ensure_catalog|ensure_project|ensure_synced", src), f
    # nor drop a schema: the Lakebase schema holds the synced tables and the saved areas, and only rows are deleted
    for f in ("setup/reset_task.py", "setup/app_task.py", "verify/probes.py", "verify/verify_task.py"):
        assert not re.search(r"DROP\s+SCHEMA|schemas\.delete|delete_schema|ensure_schema|schemas\.create", (LAKEFLOW / f).read_text()), f
    # the reset attaches to the project it finds and never makes one
    src = (LAKEFLOW / "setup" / "reset_task.py").read_text()
    assert "require_project()" in src and all(st.startswith("DELETE FROM") for st in reset_task.PG_RESET)


def test_the_grants_check_reads_the_privileges_of_show_grants():
    rows = [["app-sp", "EXECUTE", "FUNCTION", "c.s.screen_aoi"], ["app-sp", "select", "TABLE", "c.s.assets"]]
    assert probes.held(rows) == {"EXECUTE", "SELECT"}
    assert {k for k, _, _ in probes.APP_GRANTS} == {"FUNCTION", "TABLE"}


def test_a_second_seed_adds_no_row(tmp_path, spark):
    """The seed statement run twice on the tests' Spark session: the second adds nothing."""
    import json

    f = tmp_path / "usgs_2026-12-13.jsonl"
    rows = [{"gauge_id": "g1", "ts": "2026-12-13T00:00:00Z", "lon": -103.0, "lat": 32.0, "parameter": "discharge", "unit": "ft3/s", "value": 1.5, "site_name": "a"},
            {"gauge_id": "g1", "ts": "2026-12-13T00:30:00Z", "lon": -103.0, "lat": 32.0, "parameter": "discharge", "unit": "ft3/s", "value": 1.6, "site_name": "a"}]
    f.write_text("\n".join(json.dumps(r) for r in rows))
    spark.sql("DROP TABLE IF EXISTS seed_raw")
    spark.sql("CREATE TABLE seed_raw (gauge_id STRING, ts TIMESTAMP, payload STRING, ingested_at TIMESTAMP) USING parquet")
    sql = telemetry_seed.seed_sql("seed_raw", str(f)).replace("parse_json(", "(")  # no VARIANT on the local session
    for _ in range(2):
        spark.sql(sql)
    assert spark.sql(telemetry_seed.seeded_sql("seed_raw")).collect()[0]["n"] == 2
    spark.sql("DROP TABLE IF EXISTS seed_raw")


# --- the land sources: reach from this workspace ----------------------------------------------------------------------------


def test_each_endpoint_is_one_the_land_task_or_its_downloader_uses():
    from verify import reach

    src = (LAKEFLOW / "land" / "sources.py").read_text()
    pkg = "".join(p.read_text() for p in (LAKEFLOW.parents[3] / "python" / "geobrix" / "src" / "databricks" / "labs" / "gbx" / "sample").rglob("*.py"))
    for source, urls in reach.ENDPOINTS.items():
        assert f'"{source}": SourceSpec' in src, source
        for url in urls:
            # the host the land task or its GeoBrix downloader fetches from
            host = url.split("/")[2]
            assert host in src or host in pkg, (source, url)


def test_a_source_row_names_the_stage_that_failed_or_the_fallback_that_answered():
    from verify import reach

    ok = reach.row("x", [("https://a.example/x", "ok", "TLSv1.3; HTTP/1.1 200 OK")])
    assert ok[0] == "ok" and "a.example" in ok[1] and "fallback" not in ok[1]
    via = reach.row("x", [("https://a.example/x", "tls", "the peer closed the TLS handshake"), ("https://b.example/y", "ok", "HTTP/1.1 200")])
    assert via[0] == "ok" and "fallback 1: b.example" in via[1] and "failed at tls" in via[1]
    gone = reach.row("x", [("https://a.example/x", "tcp", "timed out")])
    assert gone == ("missing", "unreachable at tcp: a.example: timed out")
    kept = reach.row("x", [("https://a.example/x", "tcp", "timed out")], "a fresh copy adopted from the Volume (fetched elsewhere)")
    assert kept[0] == "warn" and "the Volume holds a fresh copy" in kept[1]


def test_a_closed_handshake_reads_as_the_peer_closing_it():
    import ssl

    from verify import reach

    assert reach.classify_tls_error(ssl.SSLEOFError(8, "EOF occurred in violation of protocol")).startswith("the peer closed")
    assert reach.classify_tls_error(ConnectionResetError("reset")).startswith("the peer closed")


def test_the_inventory_says_which_copies_came_from_elsewhere():
    rows = [("rrc_p5", "fresh", "rebuilt from the files on the Volume; kept"), ("naip", "fresh", "18 files"), ("padus_nm", "fresh", "fallback: USGS service")]
    notes = probes.inventory_notes(rows)
    assert set(notes) == {"rrc_p5", "padus_nm"} and "adopted from the Volume" in notes["rrc_p5"]


def test_an_answer_below_500_counts_as_reachable(monkeypatch):
    """A probe that reaches the server: a 403 from an API root is the server answering, a 503 is it being down."""
    import ssl

    from verify import reach

    class Sock:
        def close(self):
            pass

    class Tls:
        def __init__(self, status):
            self.status = status

        def do_handshake(self):
            pass

        def close(self):
            pass

        def version(self):
            return "TLSv1.3"

        def cipher(self):
            return ("X",)

        def settimeout(self, t):
            pass

        def sendall(self, b):
            assert b.startswith(b"GET ")

        def recv(self, n):
            return f"HTTP/1.1 {self.status}\r\n".encode()

    monkeypatch.setattr(reach.socket, "getaddrinfo", lambda *a, **k: [(0, 0, 0, "", ("1.2.3.4", 443))])
    monkeypatch.setattr(reach.socket, "create_connection", lambda *a, **k: Sock())
    for status, stage in (("200 OK", "ok"), ("403 Forbidden", "ok"), ("404 Not Found", "http"), ("503 Service Unavailable", "http")):
        monkeypatch.setattr(ssl.SSLContext, "wrap_socket", lambda self, sock, server_hostname=None, do_handshake_on_connect=True, s=status: Tls(s))
        assert reach.probe("https://h.example/x")[0] == stage, status


def test_the_reset_deletes_rows_in_the_lakebase_schema_it_is_given():
    assert reset_task.pg_reset("strata_lb") == ("DELETE FROM strata_lb.annotation", "DELETE FROM strata_lb.saved_aoi")
    assert reset_task.pg_reset() == reset_task.PG_RESET == ("DELETE FROM public.annotation", "DELETE FROM public.saved_aoi")


def test_the_app_gets_the_postgres_schema_of_the_lakebase_objects():
    spec = app_task.app_spec(APP_BUNDLE, app_task.app_values(_ns(), "b", "d", "sp", "strata_lb"))
    assert {e["name"]: e.get("value") for e in spec["env_vars"]}["STRATA_LAKEBASE_SCHEMA"] == "strata_lb"
    dev = app_task.app_spec(APP_BUNDLE, app_task.app_values(_ns(), "b", "d", "sp"))
    assert {e["name"]: e.get("value") for e in dev["env_vars"]}["STRATA_LAKEBASE_SCHEMA"] == "public"


def test_the_run_target_keeps_lakebase_in_a_schema_of_its_catalog_and_dev_keeps_a_lakebase_catalog():
    run = BUNDLE["targets"]["run"]["variables"]
    assert run["lakebase_catalog"] == "geospatial_catalog" and run["lakebase_schema"] == "strata_lb"
    assert BUNDLE["variables"]["lakebase_schema"]["default"] == ""
    assert "lakebase_schema" not in ((BUNDLE["targets"]["dev"] or {}).get("variables") or {})
    # every task that reaches Lakebase gets the schema with the catalog
    for job in BUNDLE["resources"]["jobs"].values():
        for t in job["tasks"]:
            p = (t.get("spark_python_task") or {}).get("parameters") or []
            if "--lakebase-catalog" in p:
                assert p[p.index("--lakebase-schema") + 1] == "${var.lakebase_schema}", t["task_key"]


def test_the_preshow_lakebase_row_looks_for_the_schema_in_schema_mode():
    calls = []

    class W:
        api_client = types.SimpleNamespace(do=lambda method, path, **k: calls.append(path) or {"status": {"default_branch": "projects/strata/branches/production"}})

    c = probes.check_lakebase_preshow(W(), None, {"schema": "strata", "lakebase_catalog": "geospatial_catalog", "lakebase_schema": "strata_lb"})
    assert c.status == "ok" and "geospatial_catalog.strata_lb" in c.detail
    assert "/api/2.1/unity-catalog/schemas/geospatial_catalog.strata_lb" in calls and not any("/postgres/catalogs/" in x for x in calls)


class _Statements:
    def __init__(self, state="SUCCEEDED", rows=12):
        self.state, self.rows, self.sent = state, rows, []

    def execute_statement(self, statement, warehouse_id, wait_timeout):
        self.sent.append((warehouse_id, statement))
        err = types.SimpleNamespace(message="boom") if self.state != "SUCCEEDED" else None
        data = [["1", "10"]] * self.rows
        return types.SimpleNamespace(status=types.SimpleNamespace(state=types.SimpleNamespace(value=self.state), error=err), result=types.SimpleNamespace(data_array=data))


def _warm_w(state="RUNNING", scale=False, **kw):
    calls = []

    def do(method, path, **k):
        calls.append((method, path))
        if "/unity-catalog/tables/" in path and not scale:
            raise RuntimeError("TABLE_DOES_NOT_EXIST")  # no scale tier here
        return {"id": "w", "name": "strata-x", "state": state, "warehouse_type": "PRO", "cluster_size": "2X-Small"}

    return types.SimpleNamespace(
        api_client=types.SimpleNamespace(do=do),
        statement_execution=_Statements(**kw),
        calls=calls,
    )


def test_each_warehouse_reads_the_tiles_of_a_view_twice_before_the_show():
    w = _warm_w()
    cfg = {"catalog": "c", "schema": "s", "warehouse_id": "sql1", "rt_warehouse_id": "rt1"}
    out = probes.check_tile_engines_warm(w, None, cfg)
    assert [(c.name, c.status) for c in out] == [("tiles_dbsql", "ok"), ("tiles_rt", "ok"), ("naip_aoi_s", "info")]
    assert "a view of 12 tiles in" in out[0].detail and "again in" in out[0].detail
    sent = w.statement_execution.sent
    assert [x[0] for x in sent] == ["sql1", "sql1", "rt1", "rt1"] and all("FROM c.s.tiles_mvt WHERE tileset = 'vector_basin'" in x[1] for x in sent)


def test_a_stopped_warehouse_is_started_and_a_failed_read_is_red_and_no_rt_warehouse_is_info():
    w = _warm_w(state="STOPPED")
    ok, detail = probes.warm_tile_read(w, "sql1", "c.s", wait_s=0)
    assert not ok and "STOPPED" in detail and ("POST", "/api/2.0/sql/warehouses/sql1/start") in w.calls
    bad = _warm_w(state="RUNNING", rows=0)
    bad.statement_execution.state = "FAILED"
    ok, detail = probes.warm_tile_read(bad, "sql1", "c.s")
    assert not ok and "ended FAILED" in detail
    out = probes.check_tile_engines_warm(_warm_w(), None, {"catalog": "c", "schema": "s", "warehouse_id": "sql1"})
    assert [(c.name, c.status) for c in out] == [("tiles_dbsql", "ok"), ("tiles_rt", "info"), ("naip_aoi_s", "info")]


def test_with_the_scale_tier_the_naip_aoi_s_block_is_read_on_the_sql_warehouse_rt_and_lakebase(monkeypatch):
    w = _warm_w(scale=True)
    monkeypatch.setattr(probes, "warm_lakebase", lambda w_, cfg_, connect=None: (True, "Lakebase: 12 tiles of naip_aoi_s in 0.4s, again in 0.0s (the app waits 1.5 s)"))
    cfg = {"catalog": "c", "schema": "s", "warehouse_id": "sql1", "rt_warehouse_id": "rt1"}
    out = probes.check_tile_engines_warm(w, None, cfg)
    assert [(c.name, c.status) for c in out] == [("tiles_dbsql", "ok"), ("tiles_rt", "ok"), ("naip_aoi_s_dbsql", "ok"), ("naip_aoi_s_rt", "ok"), ("naip_aoi_s_lakebase", "ok")]
    assert "a block of 12 tiles of naip_aoi_s in" in out[2].detail
    sent = [x for x in w.statement_execution.sent if "scale_tiles_naip" in x[1]]
    assert [x[0] for x in sent] == ["sql1", "sql1", "rt1", "rt1"] and all("FROM c.s.scale_tiles_naip WHERE tileset = 'naip_aoi_s'" in x[1] for x in sent)


# --- the app's own engines, warmed through its route ----------------------------------------------------------------------------


class _AppRoute:
    """The app's tile route as the check sees it: `script[(engine)]` is the list of pass results, one per pass (None: clean)."""

    def __init__(self, script):
        self.script = {e: list(v) for e, v in script.items()}
        self.paths = []
        self.pass_of = {}

    def fetch(self, path):
        self.paths.append(path)
        _, _, engine, tileset, *_ = path.split("/")[1:]
        bad = self.script[engine][0]
        h = {"x-strata-source": engine, "x-strata-ms": "120.0"}
        if bad == "timeout":
            return 408, {"x-strata-source": f"{engine};failed=timeout", "x-strata-ms": "0.0"}
        if bad == "fallback":
            return 200, {"x-strata-source": "volume;fallback=timeout", "x-strata-ms": "9.0"}
        return 200, h

    def next_pass(self):
        for v in self.script.values():
            if len(v) > 1:
                v.pop(0)


def test_each_engine_is_read_through_the_app_until_a_pass_is_clean_and_a_cold_first_pass_is_retried_after_the_cooldown():
    route = _AppRoute({"dbsql": ["timeout", None], "rt": [None], "lakebase": ["fallback", None]})
    sleeps = []

    def warm(engine):
        def sleep(s):
            sleeps.append(s)
            route.script[engine].pop(0)  # the engine warmed while the check waited out the cool-down

        return probes.warm_app_engines(route.fetch, [engine], sleep=sleep)

    out = [c for e in ("dbsql", "rt", "lakebase") for c in warm(e)]
    assert [(c.name, c.status) for c in out] == [("app_dbsql", "ok"), ("app_rt", "ok"), ("app_lakebase", "ok")]
    assert "clean on pass 2" in out[0].detail and "clean on pass 1" in out[1].detail and "clean on pass 2" in out[2].detail
    assert sleeps == [probes.APP_COOLDOWN_S, probes.APP_COOLDOWN_S]  # the app skips an engine for 5 s after a slow answer: the retry waits it out
    assert all(p.startswith("/api/tiles/") and "/vector_basin/12/" in p for p in route.paths) and len({p for p in route.paths if "/dbsql/" in p}) == 12


def test_an_engine_that_stays_slow_or_falls_back_is_red_with_the_reason():
    route = _AppRoute({"dbsql": ["timeout"], "rt": ["fallback"]})
    out = probes.warm_app_engines(route.fetch, ["dbsql", "rt"], attempts=2, sleep=lambda s: None)
    assert [c.status for c in out] == ["missing", "missing"]
    assert "408 dbsql;failed=timeout" in out[0].detail and "not clean after 2 passes" in out[0].detail
    assert "200 volume;fallback=timeout" in out[1].detail  # a Volume tile standing in for the engine is not a warm engine


def test_the_app_engines_row_is_in_the_preshow_after_the_app_row_and_has_a_fix():
    names = [fn.__name__ for fn in probes.PRESHOW_CHECKS]
    assert names.index("check_app_engines_warm") == names.index("check_app") + 1
    assert "app_engines" in probes.FIXES


def test_where_the_app_refuses_the_jobs_sign_in_the_row_is_info_and_names_the_script(monkeypatch):
    import requests

    w = types.SimpleNamespace(
        api_client=types.SimpleNamespace(do=lambda *a, **k: {"url": "https://strata.example", "app_status": {"state": "RUNNING"}}),
        config=types.SimpleNamespace(authenticate=lambda: {"Authorization": "Bearer t"}),
    )
    monkeypatch.setattr(requests, "get", lambda url, **k: types.SimpleNamespace(status_code=302, headers={"location": "/login"}))
    c = probes.check_app_engines_warm(w, None, {"app_name": "strata", "warehouse_id": "w"})
    assert c.status == "info" and "302" in c.detail and "probe_engines.py" in c.detail and "--clear-cache" in c.detail


def test_with_the_app_reachable_the_engines_are_read_and_the_apps_caches_are_emptied_after(monkeypatch):
    import requests

    sent = []
    w = types.SimpleNamespace(
        api_client=types.SimpleNamespace(do=lambda *a, **k: {"url": "https://strata.example", "app_status": {"state": "RUNNING"}}),
        config=types.SimpleNamespace(authenticate=lambda: {"Authorization": "Bearer t"}),
    )

    def get(url, headers=None, **k):
        sent.append(("GET", url, headers.get("x-strata-fallback")))
        eng = url.split("/api/tiles/")[1].split("/")[0] if "/api/tiles/" in url and "/info" not in url else ""
        return types.SimpleNamespace(status_code=404 if "/volume/naip_aoi_s/" in url else 200, headers={"x-strata-source": eng, "x-strata-ms": "50.0"})

    monkeypatch.setattr(requests, "get", get)
    monkeypatch.setattr(requests, "post", lambda url, **k: sent.append(("POST", url, None)) or types.SimpleNamespace(status_code=200))
    out = probes.check_app_engines_warm(w, None, {"app_name": "strata", "warehouse_id": "w"})
    assert [(c.name, c.status) for c in out] == [("app_dbsql", "ok"), ("app_lakebase", "ok")]  # no RT warehouse here; no scale tier here
    assert all(fb == "off" for m, _, fb in sent if m == "GET")  # the fallback is off: a slow engine is a failure, not a Volume tile
    assert sent[-1] == ("POST", "https://strata.example/api/admin/cache/clear", None)


# --- a publisher that is down while the Volume holds a valid copy is amber, not red ------------------------------------------------


def test_an_unreachable_source_with_a_valid_copy_is_amber_and_names_its_age_and_one_without_is_red():
    from verify import reach

    down = [("https://a.example/x", "http", "TLSv1.3; HTTP/1.1 404 Not Found")]
    amber = reach.row("padus_nm", down, "", "a fresh copy (fetched 1.0 days ago)")
    assert amber[0] == "warn" and "unreachable at http: a.example" in amber[1] and "the Volume holds a fresh copy (fetched 1.0 days ago)" in amber[1]
    assert reach.row("padus_nm", down)[0] == "missing"
    assert reach.row("padus_nm", [("https://a.example/x", "ok", "HTTP/1.1 200")], "", "a fresh copy (fetched 1.0 days ago)")[0] == "ok"  # reachable: the copy is not mentioned


def test_the_copy_a_row_describes_has_its_age_and_a_missing_row_has_none():
    from datetime import datetime, timedelta, timezone

    now = datetime.now(timezone.utc)
    iso = (now - timedelta(hours=26)).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    got = probes.inventory_copies([("padus_nm", "fresh", "n", iso), ("naip", "stale", "n", now - timedelta(hours=5)), ("emit", "missing", "n", None), ("x", "fresh", "n", None)])
    assert got["padus_nm"] == "a fresh copy (fetched 1.1 days ago)"
    assert got["naip"] == "a stale copy (fetched 5 hours ago)"
    assert "emit" not in got and got["x"] == "a fresh copy (fetched at an unknown time)"


def test_an_amber_row_does_not_turn_the_preshow_red_or_fail_it_and_is_counted():
    checks = [probes.Check("a", "ok", "x"), probes.Check("land:padus_nm", "warn", "unreachable at http: h; the Volume holds a fresh copy (fetched 1.0 days ago)")]
    out = probes.preshow_rows(checks)
    assert out.splitlines()[1].startswith("AMBER") and "Fix:" not in out and out.rstrip().endswith("ALL GREEN, 1 AMBER: 2 checks")
    assert probes.STATUS_WORD["warn"] == "amber"


def test_check_sources_reads_the_inventory_for_the_age_of_the_copy(monkeypatch):
    from verify import reach

    monkeypatch.setattr(reach, "ENDPOINTS", {"padus_nm": ["https://a.example/x"]})
    monkeypatch.setattr(reach, "probe_source", lambda source, endpoints=None, timeout=20.0: [("https://a.example/x", "http", "TLSv1.3; HTTP/1.1 404 Not Found")])
    stamp = "2000-01-01T00:00:00.000Z"
    monkeypatch.setattr(probes, "run_sql", lambda *a, **k: [["padus_nm", "fresh", "rebuilt from the USGS PAD-US 4.1 service", stamp]])
    (c,) = probes.check_sources(None, None, {"catalog": "c", "schema": "s"})
    assert c.status == "warn" and "the Volume holds a fresh copy (fetched " in c.detail and "days ago)" in c.detail
    monkeypatch.setattr(probes, "run_sql", lambda *a, **k: [["padus_nm", "missing", "no copy", None]])
    (c,) = probes.check_sources(None, None, {"catalog": "c", "schema": "s"})
    assert c.status == "missing"
