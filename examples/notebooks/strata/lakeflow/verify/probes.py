"""Workspace feature checks for Strata: what is on, what is missing and how fresh the data is.

The helpers up to `report_rows` are pure (no workspace calls) and unit-tested. `run_all` makes the calls; each check
reports `ok`, `missing` or `unknown` and never raises, so one broken probe does not hide the others.
"""

import socket
from collections import namedtuple
from datetime import datetime, timezone

Check = namedtuple("Check", "name status detail")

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
