"""Workspace feature checks for Strata: what is on, what is missing and how fresh the data is.

The helpers up to `report_rows` are pure (no workspace calls) and unit-tested. `run_all` makes the calls; each check
reports `ok`, `missing` or `unknown` and never raises, so one broken probe does not hide the others.
"""

import os
import socket
import time
from collections import namedtuple
from datetime import datetime, timezone

# fix: the line printed under a red check in the pre-show form (empty: the default fix of that check, FIXES)
Check = namedtuple("Check", "name status detail fix", defaults=("",))

STATUSES = ("ok", "missing", "unknown")


def rt_from_warehouses(whs):
    """`ok` with the id of the first REALTIME warehouse, else `missing`."""
    for wh in whs:
        if str(wh.get("warehouse_type", "")).upper().endswith("REALTIME"):
            return Check("rt", "ok", wh["id"])
    return Check("rt", "missing", "no REALTIME warehouse")


def zerobus_endpoint(workspace_id, region):
    return f"{workspace_id}.zerobus.{region}.cloud.databricks.com"


def report_rows(checks, checked_at=None):
    """`(name, status, detail, checked_at)` rows in check order: the shape of the `verify_report` table."""
    when = checked_at or datetime.now(timezone.utc)
    return [(c.name, c.status, c.detail, when) for c in checks]


def format_table(checks):
    """A fixed-width text table of the checks."""
    width = max([len("check")] + [len(c.name) for c in checks])
    lines = [f"{'check'.ljust(width)}  {'status'.ljust(7)}  detail", f"{'-' * width}  {'-' * 7}  {'-' * 40}"]
    lines += [f"{c.name.ljust(width)}  {c.status.ljust(7)}  {c.detail}" for c in checks]
    return "\n".join(lines)


REPORT_DDL = (
    "CREATE TABLE IF NOT EXISTS {fq} (name STRING, status STRING, detail STRING, checked_at TIMESTAMP)"
)


# ------------------------------------------------------------------------------------- the workspace calls


def _err(exc):
    first = (str(exc).splitlines() or [""])[0][:300]
    return f"{type(exc).__name__}: {first}" if first else type(exc).__name__


class StatementNotDone(RuntimeError):
    """The statement was still PENDING or RUNNING at the wait limit (a cold warehouse): not a failure of the feature."""


def run_sql(w, spark, cfg, statement, wait_s="50s"):
    """Run one statement on the SQL warehouse of `cfg`, or on `spark` when none is set. Returns rows as lists."""
    if cfg.get("warehouse_id"):
        r = w.statement_execution.execute_statement(
            statement=statement, warehouse_id=cfg["warehouse_id"], wait_timeout=wait_s
        )
        state = r.status.state.value if r.status and r.status.state else "?"
        if state in ("PENDING", "RUNNING"):
            raise StatementNotDone(state)
        if state != "SUCCEEDED":
            msg = r.status.error.message if r.status and r.status.error else state
            raise RuntimeError(msg)
        return (r.result.data_array if r.result and r.result.data_array else [])
    return [list(row) for row in spark.sql(statement).collect()]


def check_rt(w, spark, cfg):
    whs = w.api_client.do("GET", "/api/2.0/sql/warehouses").get("warehouses", [])
    return rt_from_warehouses(whs)


def check_file(w, spark, cfg):
    """FILE EXTERNAL (a bare Volume path) and FILE MANAGED (needs the filespace table property) in a scratch table."""
    fq = f"{cfg['catalog']}.{cfg['schema']}._verify_file"
    space = f"/Volumes/{cfg['catalog']}/{cfg['schema']}/{cfg['volume']}"
    forms = {
        "external": f"CREATE OR REPLACE TABLE {fq} (f FILE EXTERNAL)",
        "managed": f"CREATE OR REPLACE TABLE {fq} (f FILE MANAGED) "
        f"TBLPROPERTIES ('databricks.filespace-preview' = '{space}')",
    }
    worked, failed = [], []
    try:
        for form, ddl in forms.items():
            try:
                run_sql(w, spark, cfg, ddl)
                worked.append(form)
            except StatementNotDone as exc:
                return Check("file", "unknown", f"warehouse not ready ({exc}); the {form} form was not checked")
            except Exception as exc:  # noqa: BLE001
                failed.append(f"{form}: {_err(exc)}")
    finally:
        try:
            run_sql(w, spark, cfg, f"DROP TABLE IF EXISTS {fq}")
        except Exception:  # noqa: BLE001 - the scratch table is harmless
            pass
    if failed:
        return Check("file", "missing", "; ".join(failed + [f"worked: {', '.join(worked) or 'none'}"]))
    return Check("file", "ok", "FILE EXTERNAL and FILE MANAGED created and dropped")


def check_lakebase(w, spark, cfg):
    names, token = [], None
    while True:  # the list is paged
        page = w.api_client.do("GET", "/api/2.0/postgres/projects", query={"page_token": token} if token else None)
        names += [p.get("name", "").split("/")[-1] for p in page.get("projects", [])]
        token = page.get("next_page_token")
        if not token:
            break
    want = cfg.get("lakebase_project") or ""
    if not want:
        return Check("lakebase", "ok", f"{len(names)} projects; no lakebase_project set")
    if want in names:
        return Check("lakebase", "ok", want)
    return Check("lakebase", "missing", f"project {want} not in {len(names)} projects")


def _region(w, cfg):
    return cfg.get("region") or w.metastores.summary().region


def check_zerobus(w, spark, cfg):
    host = cfg.get("zerobus_endpoint") or zerobus_endpoint(w.get_workspace_id(), _region(w, cfg))
    try:
        socket.getaddrinfo(host, 443)
    except OSError as exc:
        return Check("zerobus", "missing", f"{host}: {_err(exc)}")
    return Check("zerobus", "ok", host)


def check_genie(w, spark, cfg):
    spaces, token = [], None
    while True:  # the list is paged
        page = w.genie.list_spaces(page_token=token) if token else w.genie.list_spaces()
        spaces += list(page.spaces or [])
        token = getattr(page, "next_page_token", None)
        if not token:
            break
    want = cfg.get("genie_space_id") or ""
    if want and want not in [s.space_id for s in spaces]:
        return Check("genie", "missing", f"space {want} not listed")
    return Check("genie", "ok", want or f"{len(spaces)} spaces")


MCP_INITIALIZE = {
    "jsonrpc": "2.0",
    "id": 1,
    "method": "initialize",
    "params": {"protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": "strata-verify", "version": "0"}},
}


def mcp_from_response(body):
    """`ok` when the managed SQL MCP server answers `initialize` with a result, `missing` when it says it is not enabled."""
    if isinstance(body, dict) and body.get("result"):
        return Check("mcp", "ok", "managed SQL MCP answers initialize")
    message = str(body)
    if isinstance(body, dict):
        error = body.get("error")
        message = str(error.get("message", error)) if isinstance(error, dict) else str(error or body)
    if "not enabled" in message.lower():
        return Check("mcp", "missing", message[:300])
    return Check("mcp", "unknown", message[:300])


def check_mcp(w, spark, cfg):
    try:
        body = w.api_client.do("POST", "/api/2.0/mcp/sql", body=MCP_INITIALIZE)
    except Exception as exc:  # noqa: BLE001 - an error status can carry the same JSON-RPC error text
        return mcp_from_response({"error": {"message": str(exc)}})
    return mcp_from_response(body)


def check_freshness(w, spark, cfg):
    fq = f"{cfg['catalog']}.{cfg['schema']}.assets"
    try:
        rows = run_sql(w, spark, cfg, f"SELECT max(refreshed_at) FROM {fq}")
    except Exception as exc:  # noqa: BLE001
        if "TABLE_OR_VIEW_NOT_FOUND" in str(exc):
            return Check("freshness", "unknown", f"{fq} does not exist yet")
        return Check("freshness", "unknown", f"{fq}: {_err(exc)}")
    value = rows[0][0] if rows and rows[0] else None
    return Check("freshness", "ok" if value else "unknown", str(value) if value else "assets is empty")


def ensure_objects(spark, cfg):
    """Create the schema and the Volume when missing. A failure (no privilege) becomes a `missing` row, not a crash."""
    fq = f"{cfg['catalog']}.{cfg['schema']}"
    out = []
    for name, ddl in (
        ("schema", f"CREATE SCHEMA IF NOT EXISTS {fq}"),
        ("volume", f"CREATE VOLUME IF NOT EXISTS {fq}.{cfg['volume']}"),
    ):
        try:
            spark.sql(ddl)
        except Exception as exc:  # noqa: BLE001
            out.append(Check(name, "missing", _err(exc)))
    return out


CHECKS = (check_rt, check_file, check_lakebase, check_zerobus, check_genie, check_mcp, check_freshness)


def run_all(w, spark, cfg):
    """Every check, in order. A check that raises becomes `unknown` with the error."""
    out = []
    for fn in CHECKS:
        name = fn.__name__.removeprefix("check_")
        try:
            out.append(fn(w, spark, cfg))
        except Exception as exc:  # noqa: BLE001
            out.append(Check(name, "unknown", _err(exc)))
    return out


# ------------------------------------------------------------------------------------------------- the pre-show check
#
# `--preshow` runs these instead of the feature probes above: one row per dependency of the talk, green or red, and a Fix line under
# each red. `info` rows (a feature the talk does not use) never turn the check red.

# The tile archives the hero tier serves from the Volume (<volume>/tiles/<name>.pmtiles).
HERO_TILESETS = ("vector_basin", "naip", "naip_2012", "hillshade", "slope", "terrain", "change", "viewshed", "contours")

FIXES = {
    "tile_engines": "read the error above: the SQL warehouse and the RT warehouse must start and read tiles_mvt; run the tiles task and the serving grant job",
    "tiles_dbsql": "read the error above: the tiles table the app reads (tiles_mvt) or the grant on it is missing; run the tiles task and the serving grant job",
    "tiles_rt": "read the error above: the RT warehouse must start and read tiles_mvt; start it from the SQL warehouses page, or run the tiles task and the serving grant job",
    "warehouse": "deploy the run target (it makes the warehouse strata-sql), or set warehouse_id in the override to one that exists",
    "rt": "add a REALTIME warehouse in the override (PRESENTER.md, Lakehouse//RT) where the workspace offers the type; else set rt_recording "
    "to a recording made where RT runs, and copy it to <volume>/recordings",
    "lakebase": "run strata_lf_setup (the serving task's lakebase step makes the project and the catalog); a catalog a cleanup removed is "
    "made again by the same run",
    "zerobus": "set region (or zerobus_endpoint) in the override; Zerobus must be enabled on the workspace",
    "app": "run strata_lf_setup (its app task deploys the app); a stopped app starts with `databricks apps start <app>`",
    "app_engines": "run the pre-show again (the engines were cold: the first read after a rest is slow); if it stays red, read the error above: an engine the app cannot reach, or "
    "a tile table it cannot read",
    "genie": "run strata_lf_setup (strata_lf_job's genie task makes the space)",
    "genie_recommends": "never red: the app keeps its own suggestions; run the pre-show again with preshow_steps set to genie_recommends once the space answers",
    "grants": "run the grant jobs after the app deploy: databricks bundle run strata_lf_serving_grant, then strata_lf_telemetry_grant "
    "(strata_lf_setup runs both); the serving grant needs the Lakebase tables first",
    "tiles": "run strata_lf_setup; one archive alone: strata_lf_job with --only tiles, raster_tiles, terrain_tiles or change",
    "recordings": "copy the recording to <volume>/recordings/<name> (PRESENTER.md, Recordings); a job cannot read another workspace's Volume",
    "gauges": "run strata_lf_setup (its seed and telemetry tasks fill gauges_latest), or one update: databricks bundle run strata_lf_telemetry",
    "emit": "set emit_secret_scope and emit_secret_key to a secret that holds an Earthdata Login token, then run strata_lf_job with --only land_emit "
    "and emit_tiles (the methane layer is a raster extra: without it the talk runs, and this row is info)",
    "sources": "fetch the source where it can be reached and copy raw/<source>/ to this Volume (lakeflow/README.md)",
    "freshness": "run strata_lf_job (land keeps a copy younger than max_age_days, so a second run is quick)",
}

# `warn` is amber: the thing is not as it should be, and the talk still runs (a publisher that is down while the Volume holds a valid copy). It never fails the check.
STATUS_WORD = {"ok": "green", "warn": "amber", "missing": "red", "unknown": "red", "info": "info"}


def preshow_rows(checks):
    """The printed pre-show table: `GREEN|RED|INFO  name  detail`, and a `Fix:` line under each red."""
    width = max([len("check")] + [len(c.name) for c in checks])
    lines = []
    for c in checks:
        word = STATUS_WORD.get(c.status, "red")
        lines.append(f"{word.upper():<5}  {c.name.ljust(width)}  {c.detail}")
        if word == "red":
            lines.append(f"{'':<5}  {''.ljust(width)}  Fix: {c.fix or FIXES.get(c.name, 'see PRESENTER.md')}")
    reds = sum(STATUS_WORD.get(c.status, "red") == "red" for c in checks)
    ambers = sum(STATUS_WORD.get(c.status, "red") == "amber" for c in checks)
    lines.append(f"\n{'ALL GREEN' if not reds else f'{reds} RED'}{f', {ambers} AMBER' if ambers else ''}: {len(checks)} checks")
    return "\n".join(lines)


def missing_tiles(names, wanted=HERO_TILESETS):
    have = {n[: -len(".pmtiles")] for n in names if n.endswith(".pmtiles")}
    return [t for t in wanted if t not in have]


def recording_name(value):
    """The recording named in `rt_recording`, or None: an empty value and `none` (what the app bundle writes, since an app takes no env var
    without a value) both mean RT runs live."""
    value = (value or "").strip()
    return None if value.lower() in ("", "none") else value


def rt_preshow(warehouse, rt_recording, offered):
    """The RT row from the configured warehouse (`None` when none), the RT recording and whether the workspace offers the type."""
    if warehouse is not None:
        if str(warehouse.get("warehouse_type", "")).upper() != "REALTIME":
            return Check("rt", "missing", f"{warehouse.get('id')} is a {warehouse.get('warehouse_type')} warehouse, not REALTIME")
        return Check("rt", "ok", f"live on {warehouse.get('name')} ({warehouse.get('state')})")
    rt_recording = recording_name(rt_recording)
    if rt_recording:
        note = "the workspace offers no REALTIME type" if offered is False else "no RT warehouse is set"
        return Check("rt", "ok", f"plays from the recording {rt_recording} ({note})")
    return Check("rt", "missing", "no RT warehouse and no rt_recording" + ("; the workspace offers no REALTIME type" if offered is False else ""))


def _warehouse(w, wid):
    return w.api_client.do("GET", f"/api/2.0/sql/warehouses/{wid}")


def realtime_offered(w):
    """True when the workspace has the REALTIME type, False when it has not, None when that cannot be read.

    The workspace settings list the enabled types (an admin call), but a workspace in the Lakehouse//RT preview can create a REALTIME
    warehouse before the list names the type (seen on 2026-12-14), so a REALTIME warehouse that exists answers True as well.
    """
    try:
        types = w.api_client.do("GET", "/api/2.0/sql/config/warehouses").get("enabled_warehouse_types") or []
    except Exception:  # noqa: BLE001 - not an admin
        types = None
    if types and any(t.get("warehouse_type") == "REALTIME" and t.get("enabled") for t in types):
        return True
    try:
        whs = w.api_client.do("GET", "/api/2.0/sql/warehouses").get("warehouses") or []
    except Exception:  # noqa: BLE001 - the list is a second look
        whs = []
    if rt_from_warehouses(whs).status == "ok":
        return True
    return None if types is None else False


def check_warehouse_warm(w, spark, cfg, wait_s=180):
    """The SQL warehouse exists; it is started, and the check waits until it runs (the warm-up)."""
    wid = cfg.get("warehouse_id")
    if not wid:
        return Check("warehouse", "missing", "no warehouse_id")
    wh = _warehouse(w, wid)
    if wh.get("state") not in ("RUNNING", "STARTING"):
        w.api_client.do("POST", f"/api/2.0/sql/warehouses/{wid}/start")
    t0 = time.time()
    while wh.get("state") != "RUNNING" and time.time() - t0 < wait_s:
        time.sleep(5)
        wh = _warehouse(w, wid)
    if wh.get("state") != "RUNNING":
        return Check("warehouse", "missing", f"{wh.get('name')} is {wh.get('state')} after {wait_s}s")
    # the warm-up: one statement, so the first query of the talk does not pay the start
    t1 = time.time()
    run_sql(w, spark, cfg, "SELECT 1")
    return Check("warehouse", "ok", f"{wh.get('name')} RUNNING ({wh.get('cluster_size')}): warm in {time.time() - t0:.0f}s, first statement {time.time() - t1:.1f}s")


def check_rt_preshow(w, spark, cfg):
    wid = cfg.get("rt_warehouse_id")
    wh = None
    if wid:
        wh = _warehouse(w, wid)
        if wh.get("state") not in ("RUNNING", "STARTING"):
            w.api_client.do("POST", f"/api/2.0/sql/warehouses/{wid}/start")
            wh["state"] = "STARTING"
    return rt_preshow(wh, cfg.get("rt_recording"), realtime_offered(w))


def check_lakebase_preshow(w, spark, cfg):
    project = cfg.get("lakebase_project") or "strata"
    catalog = cfg.get("lakebase_catalog") or f"{cfg['schema']}_lb"
    try:
        p = w.api_client.do("GET", f"/api/2.0/postgres/projects/{project}")
    except Exception as exc:  # noqa: BLE001
        return Check("lakebase", "missing", f"project {project}: {_err(exc)}")
    schema = cfg.get("lakebase_schema") or ""
    if schema:
        # the synced tables live in a schema of a standard catalog: no Lakebase catalog to look for
        try:
            w.api_client.do("GET", f"/api/2.1/unity-catalog/schemas/{catalog}.{schema}")
        except Exception as exc:  # noqa: BLE001
            return Check(
                "lakebase", "missing", f"project {project} ok; schema {catalog}.{schema}: {_err(exc)}",
                "run strata_lf_setup: its serving task makes the schema (CREATE SCHEMA on the catalog) and the synced tables in it",
            )
        return Check("lakebase", "ok", f"project {project} ({(p.get('status') or {}).get('default_branch', 'branch ?')}), synced tables in {catalog}.{schema}")
    try:
        w.api_client.do("GET", f"/api/2.0/postgres/catalogs/{catalog}")
    except Exception as exc:  # noqa: BLE001
        return Check(
            "lakebase", "missing", f"project {project} ok; catalog {catalog}: {_err(exc)}",
            "run strata_lf_setup: its serving task makes the catalog, which needs CREATE CATALOG on the metastore (a metastore admin grants "
            "it; it is needed for that one create only, not to reset or check)",
        )
    return Check("lakebase", "ok", f"project {project} ({(p.get('status') or {}).get('default_branch', 'branch ?')}), catalog {catalog}")


def check_app(w, spark, cfg):
    name = cfg.get("app_name") or "strata"
    try:
        app = w.api_client.do("GET", f"/api/2.0/apps/{name}")
    except Exception as exc:  # noqa: BLE001
        return Check("app", "missing", f"{name}: {_err(exc)}")
    status = (app.get("app_status") or {}).get("state")
    compute = (app.get("compute_status") or {}).get("state")
    dep = ((app.get("active_deployment") or {}).get("status") or {}).get("state")
    detail = f"{name}: app {status}, compute {compute}, deployment {dep}"
    ok = status == "RUNNING" and compute == "ACTIVE" and dep == "SUCCEEDED"
    return Check("app", "ok" if ok else "missing", detail)


# What the app's service principal must hold for the live talk: one securable of each grant job, so a grant job that did not run shows.
APP_GRANTS = (("FUNCTION", "screen_aoi", "EXECUTE"), ("TABLE", "assets", "SELECT"), ("TABLE", "telemetry_raw", "MODIFY"))


def held(rows):
    """The privileges in SHOW GRANTS rows (`[principal, privilege, object type, object]`)."""
    return {str(r[1]).upper() for r in rows if len(r) > 1}


def check_grants(w, spark, cfg):
    name = cfg.get("app_name") or "strata"
    app = w.api_client.do("GET", f"/api/2.0/apps/{name}")
    sp = app.get("service_principal_client_id")
    if not sp:
        return Check("grants", "missing", f"the app {name} has no service principal yet")
    fq = f"{cfg['catalog']}.{cfg['schema']}"
    gone = []
    for kind, obj, want in APP_GRANTS:
        try:
            rows = run_sql(w, spark, cfg, f"SHOW GRANTS `{sp}` ON {kind} {fq}.{obj}")
        except Exception as exc:  # noqa: BLE001
            gone.append(f"{want} on {obj} ({_err(exc)[:80]})")
            continue
        if not ({want, "ALL PRIVILEGES"} & held(rows)):
            gone.append(f"{want} on {obj}")
    if gone:
        return Check("grants", "missing", f"the app's service principal lacks {', '.join(gone)}")
    return Check("grants", "ok", f"the app's service principal holds {', '.join(f'{w_} on {o}' for _, o, w_ in APP_GRANTS)}")


def check_genie_preshow(w, spark, cfg):
    want = cfg.get("genie_space_id")
    title = f"Strata screening - {cfg['schema']}"
    page, token, found = None, None, []
    while True:
        page = w.api_client.do("GET", "/api/2.0/genie/spaces", query={"page_size": 100, **({"page_token": token} if token else {})}) or {}
        found += [s for s in page.get("spaces", []) if (want and s.get("space_id") == want) or (not want and s.get("title") == title)]
        token = page.get("next_page_token")
        if not token:
            break
    if not found:
        return Check("genie", "missing", f"no space {want or repr(title)}")
    return Check("genie", "ok", f"{found[0].get('title')}")


def check_genie_recommends(w, spark, cfg):
    """Genie recommends: one row per map step and a summary (see verify/genie_recommends.py). Never red: the app has its own suggestions."""
    from verify import genie_recommends

    return genie_recommends.run_recommends(w, cfg)


def _volume(cfg, *parts):
    return "/".join([f"/Volumes/{cfg['catalog']}/{cfg['schema']}/{cfg['volume']}", *parts])


def check_tiles(w, spark, cfg):
    folder = _volume(cfg, "tiles")
    names = os.listdir(folder) if os.path.isdir(folder) else []
    gone = missing_tiles(names)
    if gone:
        return Check("tiles", "missing", f"{len(gone)} of {len(HERO_TILESETS)} archives missing in {folder}: {', '.join(gone)}")
    return Check("tiles", "ok", f"{len(HERO_TILESETS)} archives in {folder}")


def check_recordings(w, spark, cfg):
    names = [n.strip() for n in (cfg.get("recordings") or "").split(",") if n.strip()]
    rt = recording_name(cfg.get("rt_recording"))
    if rt and rt not in names:
        names.append(rt)
    if not names:
        return Check("recordings", "missing", "no recording named (show_recordings, rt_recording): the talk has no recorded fallback")
    folder = _volume(cfg, "recordings")
    have, gone = [], []
    for n in names:
        path = f"{folder}/{n}"
        files = [f for f in os.listdir(path) if f.endswith(".json")] if os.path.isdir(path) else []
        (have if files else gone).append(f"{n} ({len(files)} files)" if files else n)
    if gone:
        return Check("recordings", "missing", f"not in {folder}: {', '.join(gone)}" + (f"; present: {', '.join(have)}" if have else ""))
    return Check("recordings", "ok", ", ".join(have))


def check_gauges(w, spark, cfg):
    fq = f"{cfg['catalog']}.{cfg['schema']}"
    try:
        rows = run_sql(
            w, spark, cfg,
            f"SELECT count(*), count_if(trend = 'falling') FROM {fq}.gauges_latest",
        )
    except Exception as exc:  # noqa: BLE001
        return Check("gauges", "missing", f"{fq}.gauges_latest: {_err(exc)}")
    n, falling = (int(rows[0][0] or 0), int(rows[0][1] or 0)) if rows else (0, 0)
    if not n:
        return Check("gauges", "missing", "gauges_latest is empty: the screening's gauges_falling and the agent's answer would be empty")
    return Check("gauges", "ok", f"{n} gauges, {falling} falling")


def check_freshness_preshow(w, spark, cfg, max_age_days=14):
    c = check_freshness(w, spark, cfg)
    if c.status != "ok":
        return Check("freshness", "missing", c.detail)
    when = datetime.fromisoformat(str(c.detail).replace(" ", "T").replace("Z", "+00:00"))
    when = when if when.tzinfo else when.replace(tzinfo=timezone.utc)
    age = (datetime.now(timezone.utc) - when).days
    if age > max_age_days:
        return Check("freshness", "missing", f"assets refreshed {c.detail} ({age} days ago, over {max_age_days})")
    return Check("freshness", "ok", f"assets refreshed {c.detail} ({age} days ago)")


def inventory_notes(rows):
    """`{source: what the last land run kept}` from inventory rows `(source, status, note)`: a fallback the fetch used, or a copy the
    task adopted from the Volume (fetched elsewhere); a source fetched from its publisher has no entry."""
    out = {}
    for source, status, note in rows:
        text = str(note or "")
        if "rebuilt from the files on the Volume" in text:
            out[source] = f"a {status} copy adopted from the Volume (fetched elsewhere)"
        elif "fallback" in text.lower():
            out[source] = f"a {status} copy from the fallback ({text[:120]})"
    return out


def inventory_copies(rows):
    """`{source: description}` of the copy each inventory row `(source, status, note, fetched_at)` says the Volume holds, for a row that is `fresh` or
    `stale` (a valid copy); a `missing` row holds none. The description names the copy's age, from `fetched_at` (a time or an ISO string)."""
    now = datetime.now(timezone.utc)
    out = {}
    for source, status, _note, fetched_at in rows:
        if status not in ("fresh", "stale"):
            continue
        when = fetched_at
        if isinstance(when, str):
            try:
                when = datetime.fromisoformat(when.replace("Z", "+00:00"))
            except ValueError:
                when = None
        if isinstance(when, datetime):
            when = when if when.tzinfo else when.replace(tzinfo=timezone.utc)
            days = (now - when).total_seconds() / 86400.0
            age = f"fetched {days:.1f} days ago" if days >= 1 else f"fetched {days * 24:.0f} hours ago"
        else:
            age = "fetched at an unknown time"
        out[source] = f"a {status} copy ({age})"
    return out


def check_sources(w, spark, cfg):
    """One row per land source: reachable from this workspace (and by which endpoint), or why not and what the Volume holds."""
    from verify import reach

    fq = f"{cfg['catalog']}.{cfg['schema']}.inventory"
    try:
        rows = run_sql(w, spark, cfg, f"SELECT source, status, note, fetched_at FROM {fq}")
        notes, copies = inventory_notes([r[:3] for r in rows]), inventory_copies(rows)
    except Exception:  # noqa: BLE001 - no inventory yet: every source is judged on reach alone
        notes, copies = {}, {}
    out = []
    for source in reach.ENDPOINTS:
        status, detail = reach.row(source, reach.probe_source(source), notes.get(source, ""), copies.get(source, ""))
        fix = (
            f"the land task cannot fetch {source} from this workspace: fetch it where it can and copy raw/{source}/ to this Volume "
            "(lakeflow/README.md, A publisher the workspace cannot reach); the land task adopts a valid copy"
        )
        out.append(Check(f"land:{source}", status, detail, fix))
    return out


EMIT_TILESETS = ("emit_ch4", "emit_plumes")


def secret_names(w, scope):
    """The names of the secrets in `scope` (a `<catalog>.<schema>` of Unity Catalog secrets, or a classic scope). Never the values."""
    if "." in scope:
        catalog, schema = scope.split(".", 1)
        out = w.api_client.do("GET", "/api/2.1/unity-catalog/secrets", query={"catalog_name": catalog, "schema_name": schema}) or {}
        return [s["name"] for s in out.get("secrets", [])]
    return [s.key for s in w.secrets.list_secrets(scope)]


def check_emit(w, spark, cfg):
    """The methane layer: info when no Earthdata secret is named (the layer is an extra), else the secret is there and the plumes and
    their two tile archives are made."""
    scope, key = (cfg.get("emit_secret_scope") or "").strip(), (cfg.get("emit_secret_key") or "").strip()
    if not scope or not key:
        return Check("emit", "info", "not set up: emit_secret_scope and emit_secret_key are empty, so the methane layer is skipped (the talk does not need it)")
    try:
        if key not in secret_names(w, scope):
            return Check("emit", "missing", f"the secret {key} is not in {scope}")
    except Exception as exc:  # noqa: BLE001
        return Check("emit", "missing", f"the secrets of {scope} could not be listed: {_err(exc)}")
    fq = f"{cfg['catalog']}.{cfg['schema']}"
    try:
        rows = run_sql(w, spark, cfg, f"SELECT count(*), count_if(wells_near > 0) FROM {fq}.emit_plumes")
    except Exception as exc:  # noqa: BLE001
        return Check("emit", "missing", f"{fq}.emit_plumes: {_err(exc)}")
    n, with_wells = (int(rows[0][0] or 0), int(rows[0][1] or 0)) if rows else (0, 0)
    if not n:
        return Check("emit", "missing", "emit_plumes is empty: the secret is named but no plume was landed")
    folder = _volume(cfg, "tiles")
    gone = [t for t in EMIT_TILESETS if not os.path.exists(f"{folder}/{t}.pmtiles")]
    if gone:
        return Check("emit", "missing", f"{n} plumes, but the archives {', '.join(gone)} are missing in {folder}")
    return Check("emit", "ok", f"{n} plumes, {with_wells} with a well in reach; {len(EMIT_TILESETS)} archives in {folder}")


def check_mcp_info(w, spark, cfg):
    c = check_mcp(w, spark, cfg)
    return Check("mcp", "info", f"{c.status}: {c.detail} (the talk does not use it)")


# One read of the tiles of a view (a block of twelve basin tiles around the hero lease at z12), the statement the app sends for a map view of the engine.
WARM_TILES = "SELECT tile_id, length(tile) AS bytes FROM {fq}.tiles_mvt WHERE tileset = 'vector_basin' AND z = 12 AND x BETWEEN 865 AND 870 AND y BETWEEN 1660 AND 1664"


def warm_tile_read(w, wid, fq, wait_s=180, label="warehouse", statement=None, noun="a view of", of="", strict=False):
    """Starts the warehouse when it is stopped and waits until it runs, then reads a block of tiles twice, timed. Returns (ok, detail)."""
    wh = _warehouse(w, wid)
    if wh.get("state") not in ("RUNNING", "STARTING"):
        w.api_client.do("POST", f"/api/2.0/sql/warehouses/{wid}/start")
    t0 = time.time()
    while wh.get("state") != "RUNNING" and time.time() - t0 < wait_s:
        time.sleep(5)
        wh = _warehouse(w, wid)
    if wh.get("state") != "RUNNING":
        return False, f"{wh.get('name')} is {wh.get('state')} after {wait_s}s"
    times, rows = [], 0
    for _ in range(2):
        t1 = time.time()
        r = w.statement_execution.execute_statement(statement=(statement or WARM_TILES).format(fq=fq), warehouse_id=wid, wait_timeout="50s")
        state = r.status.state.value if r.status and r.status.state else "?"
        if state != "SUCCEEDED":
            return False, f"{wh.get('name')}: the tile read ended {state}: {r.status.error.message if r.status and r.status.error else ''}"
        times.append(time.time() - t1)
        # RT answers as an Arrow attachment: no data_array, but the row count
        rows = (len(r.result.data_array) if r.result and r.result.data_array else (getattr(r.result, "row_count", None) or 0)) if r.result else 0
    ok = not strict or (rows > 0 and times[1] <= ENGINE_TIMEOUT_S)  # strict: the second read must have rows and be within the app's wait
    return ok, f"{wh.get('name')} RUNNING: {noun} {rows} tiles{of} in {times[0]:.1f}s, again in {times[1]:.1f}s (the app waits {ENGINE_TIMEOUT_S} s)"


ENGINE_TIMEOUT_S = 1.5


# The scale tier's NAIP (2.6 GB, 313,339 tiles) is the table a cold engine is slowest on: its first batched read of a view timed out on the SQL
# warehouse on 2026-12-14. One read of twelve tiles at z14, a block 4 x 3 near the south edge of the hero lease's county.
AOI_S_TILESET, AOI_S_TABLE, AOI_S_ZOOM, AOI_S_POINT = "naip_aoi_s", "scale_tiles_naip", 14, (-103.84, 31.95)


def tile_xy(lon, lat, z):
    """The XYZ tile that holds a point."""
    import math

    n = 2**z
    return int((lon + 180) / 360 * n), int((1 - math.asinh(math.tan(math.radians(lat))) / math.pi) / 2 * n)


def aoi_s_read(fq):
    """The twelve-tile read of `naip_aoi_s` (`fq` is the table's schema: `catalog.schema` for Delta, the Postgres schema for Lakebase)."""
    x0, y0 = tile_xy(*AOI_S_POINT, AOI_S_ZOOM)
    return (
        f"SELECT tile_id, length(tile) AS bytes FROM {fq}.{{table}} WHERE tileset = '{AOI_S_TILESET}' AND z = {AOI_S_ZOOM} "
        f"AND x BETWEEN {x0} AND {x0 + 3} AND y BETWEEN {y0} AND {y0 + 2}"
    )


def warm_timed_reads(run, label, repeats=2, limit_s=ENGINE_TIMEOUT_S):
    """`run()` returns the rows of one read. Reads `repeats` times, timed; `(ok, detail)`: green when it returns rows and the last read is within
    `limit_s` (the app's wait), so the first read of the talk is not the first read on a cold engine."""
    times, rows = [], 0
    for _ in range(repeats):
        t0 = time.time()
        rows = run()
        times.append(time.time() - t0)
    ok = rows > 0 and times[-1] <= limit_s
    note = "" if rows else "; no tile of it in the table"
    return ok, f"{label}: {rows} tiles of {AOI_S_TILESET} in {times[0]:.1f}s, again in {times[-1]:.1f}s (the app waits {limit_s} s){note}"


def warm_lakebase(w, cfg, connect=None):
    """The same read on the Lakebase copy (`<pg schema>.scale_tiles_naip_sync`). `connect` is a Postgres connection factory (a fake in the tests)."""
    if connect is None:
        here = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        import sys

        for d in (here, os.path.join(here, "serving"), os.path.join(here, "transformations")):
            if d not in sys.path:
                sys.path.insert(0, d)
        import _serving
        import serving_task

        c = {"catalog": cfg["catalog"], "schema": cfg["schema"], "volume": cfg.get("volume", "data")}
        lb = serving_task.Lakebase(w, cfg.get("lakebase_project") or "strata", "", "", _serving.lakebase_catalog_name(c, cfg.get("lakebase_catalog") or ""), log=lambda m: None, schema=cfg.get("lakebase_schema") or "")
        lb.require_project()
        lb.resolve()
        connect, pg_schema = lb.connect, lb.pg_schema
    else:
        pg_schema = cfg.get("lakebase_schema") or "public"
    sql = aoi_s_read(pg_schema).format(table=f"{AOI_S_TABLE}_sync")
    with connect() as conn:
        cur = conn.cursor()

        def run():
            cur.execute(sql)
            return len(cur.fetchall())

        return warm_timed_reads(run, "Lakebase")


def check_tile_engines_warm(w, spark, cfg):
    """The SQL warehouse, the RT warehouse and Lakebase each read the tiles of a view once, and the scale tier's NAIP once more, so the first
    view of the talk is not the first read on a cold engine. A workspace without the scale tier's NAIP table has the second read as `info`."""
    fq = f"{cfg['catalog']}.{cfg['schema']}"
    out = []
    for name, key in (("tiles_dbsql", "warehouse_id"), ("tiles_rt", "rt_warehouse_id")):
        wid = cfg.get(key)
        if not wid:
            if name == "tiles_rt":
                out.append(Check(name, "info", "no RT warehouse: the RT tiles play from the recording"))
            continue
        ok, detail = warm_tile_read(w, wid, fq)
        out.append(Check(name, "ok" if ok else "missing", detail))
    try:
        w.api_client.do("GET", f"/api/2.1/unity-catalog/tables/{fq}.{AOI_S_TABLE}")
    except Exception:  # noqa: BLE001 - no scale tier here: nothing to warm
        return out + [Check("naip_aoi_s", "info", f"no {AOI_S_TABLE} in {fq}: the scale tier's imagery is not on this workspace")]
    statement = aoi_s_read(fq).format(table=AOI_S_TABLE)
    for name, key, label in (("naip_aoi_s_dbsql", "warehouse_id", "strata-sql"), ("naip_aoi_s_rt", "rt_warehouse_id", "strata-rt")):
        wid = cfg.get(key)
        if not wid:
            continue
        ok, detail = warm_tile_read(w, wid, fq, statement=statement, noun="a block of", of=f" of {AOI_S_TILESET}", strict=True)
        out.append(Check(name, "ok" if ok else "missing", detail, f"read {AOI_S_TILESET} once more (the pre-show again); if it stays over {ENGINE_TIMEOUT_S} s, the first map of the scale tier falls back to the Volume"))
    try:
        ok, detail = warm_lakebase(w, cfg)
        out.append(Check("naip_aoi_s_lakebase", "ok" if ok else "missing", detail, f"read {AOI_S_TILESET} once more (the pre-show again); a Lakebase compute that scaled to zero wakes on the first read"))
    except Exception as exc:  # noqa: BLE001
        out.append(Check("naip_aoi_s_lakebase", "missing", _err(exc)))
    return out


# The app's own engine state is cold too: after a rest its first tile read waits for the engine, and with the fallback off a read over 1.5 s is a 408 (the
# "slow" prompt on stage). A read of the warehouse by the job does not warm that. So the pre-show reads one block of tiles per engine through the app's own
# route, as the page does, and tries again after the app's cool-down until a pass is clean. The block is the hero view of the basin and, where the scale tier is
# here, the NAIP block of the scale tier; both are read with the fallback off, so a slow engine shows as a failure, not as a Volume tile.
APP_WARM_BLOCKS = (("vector_basin", 12, (865, 1660), (4, 3)),)
APP_WARM_ENGINES = (("dbsql", "warehouse_id"), ("rt", "rt_warehouse_id"), ("lakebase", None))  # the second is the config key that says the engine is here
APP_COOLDOWN_S = 6  # the app skips an engine for 5 s after a slow answer


def app_tile_pass(fetch, engine, tileset, z, x0, y0, size):
    """One concurrent read of a block of tiles through the app. `fetch(path)` returns `(status, headers)`. Returns `(clean, worst_ms, why)`: clean when every
    tile came from the engine itself (no fallback, no failure) with a 200 or an empty 204."""
    from concurrent.futures import ThreadPoolExecutor

    paths = [f"/api/tiles/{engine}/{tileset}/{z}/{x0 + i}/{y0 + j}" for i in range(size[0]) for j in range(size[1])]
    with ThreadPoolExecutor(len(paths)) as pool:
        got = list(pool.map(fetch, paths))
    worst, bad = 0.0, []
    for status, h in got:
        src = (h.get("x-strata-source") or "").split(";")
        try:
            worst = max(worst, float(h.get("x-strata-ms") or 0))
        except ValueError:
            pass
        if status not in (200, 204) or src[0] != engine or any(p.startswith(("fallback=", "failed=")) for p in src):
            bad.append(f"{status} {';'.join(src) or 'no source'}")
    return not bad, worst, (sorted(set(bad))[0] + (f" (and {len(bad) - 1} more)" if len(bad) > 1 else "")) if bad else ""


def warm_app_engines(fetch, engines, blocks=APP_WARM_BLOCKS, attempts=3, pause_s=APP_COOLDOWN_S, sleep=time.sleep):
    """Reads each block on each engine through the app until a pass is clean, at most `attempts` passes. Returns one Check per engine and block."""
    out = []
    for engine in engines:
        for tileset, z, (x0, y0), size in blocks:
            why, ok, worst, n = "", False, 0.0, 0
            for n in range(1, attempts + 1):
                t0 = time.time()
                ok, worst, why = app_tile_pass(fetch, engine, tileset, z, x0, y0, size)
                if ok:
                    took = time.time() - t0
                    break
                if n < attempts:
                    sleep(pause_s)
            name = f"app_{engine}" if tileset == "vector_basin" else f"app_{engine}_{tileset}"
            if ok:
                out.append(Check(name, "ok", f"{engine}: a block of {size[0] * size[1]} tiles of {tileset} through the app in {took:.1f}s (slowest tile {worst:.0f} ms), clean on pass {n}"))
            else:
                out.append(Check(name, "missing", f"{engine}: {tileset} through the app was not clean after {attempts} passes: {why}", FIXES["app_engines"]))
    return out


def check_app_engines_warm(w, spark, cfg):
    """One block of tiles per engine through the deployed app's route (with the fallback off), then the app's caches emptied, so the show's first view reads the
    engine and not a tile this check left. The app does not take every sign-in: where it refuses the job's, this row is info and names the way to do it by hand."""
    import requests

    name = cfg.get("app_name") or "strata"
    app = w.api_client.do("GET", f"/api/2.0/apps/{name}")
    url = (app.get("url") or "").rstrip("/")
    if not url or (app.get("app_status") or {}).get("state") != "RUNNING":
        return Check("app_engines", "info", f"{name} is not running, so its engines were not read (the app row says why)")
    headers = {**w.config.authenticate(), "x-strata-fallback": "off"}

    def fetch(path):
        r = requests.get(url + path, headers=headers, timeout=30, allow_redirects=False)
        return r.status_code, {k.lower(): v for k, v in r.headers.items()}

    status, _ = fetch("/api/tiles/info")
    if status != 200:
        return Check(
            "app_engines", "info",
            f"the app answered {status} to the job's sign-in, so its engines were not read here. Read them from your machine instead: "
            f"python examples/apps/strata/scripts/probe_engines.py --profile <profile> --only vector_basin,naip,naip_aoi_s --clear-cache",
        )
    engines = [e for e, key in APP_WARM_ENGINES if key is None or cfg.get(key)]
    blocks = list(APP_WARM_BLOCKS)
    x, y = tile_xy(*AOI_S_POINT, AOI_S_ZOOM)
    if fetch(f"/api/tiles/volume/{AOI_S_TILESET}/{AOI_S_ZOOM}/{x}/{y}")[0] != 404:
        blocks.append((AOI_S_TILESET, AOI_S_ZOOM, (x, y), (4, 3)))
    out = warm_app_engines(fetch, engines, tuple(blocks))
    cleared = requests.post(url + "/api/admin/cache/clear", headers=headers, timeout=30)
    if cleared.status_code != 200:
        out.append(Check("app_cache", "info", f"the app answered {cleared.status_code} to emptying its caches: the tiles this check read stay in them until it restarts or you POST /api/admin/cache/clear"))
    return out


PRESHOW_CHECKS = (
    check_warehouse_warm, check_tile_engines_warm, check_rt_preshow, check_lakebase_preshow, check_zerobus, check_app, check_app_engines_warm, check_grants, check_genie_preshow,
    check_tiles, check_recordings, check_gauges, check_freshness_preshow, check_sources, check_emit, check_mcp_info,
)


def run_preshow(w, spark, cfg):
    """Every pre-show check, in order. A check that raises is red with the error."""
    out = []
    for fn in PRESHOW_CHECKS:
        name = fn.__name__.removeprefix("check_").removesuffix("_preshow").removesuffix("_warm").removesuffix("_info")
        try:
            got = fn(w, spark, cfg)
            out.extend(got if isinstance(got, list) else [got])
        except Exception as exc:  # noqa: BLE001
            out.append(Check(name, "unknown", _err(exc)))
    return out
