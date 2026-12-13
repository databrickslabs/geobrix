"""Reads one screened cell three ways, read-only, and writes the warm medians to fixtures/queries/screening_reads.json, the result recorded mode plays.

    uv run --with databricks-sdk --with 'psycopg[binary]' python examples/apps/strata/scripts/measure_screening.py \\
        --profile <cli profile> --warehouse <sql warehouse id> --rt-warehouse <rt warehouse id> [--schema geospatial_docs.strata] [--branch projects/strata/branches/production]

Each engine reads the best cell of AOI-S by its key: the SQL warehouse (the app's poll mode) and Lakehouse//RT (one call) read the Delta table `scale_screening`,
Lakebase its synced copy `scale_screening_sync`. One warm-up, then 5 runs, and the median is kept. It runs from where you run it, so every time includes the
network between there and the workspace (a call from the app, in the workspace's region, is quicker). Only SELECTs and a database credential are used.
The warehouse ids are arguments and are not written to the file."""
import argparse, datetime, json, pathlib, statistics, sys, time
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import ExecuteStatementRequestOnWaitTimeout, StatementParameterListItem, StatementState, Disposition, Format

ap = argparse.ArgumentParser()
ap.add_argument("--profile", required=True)
ap.add_argument("--warehouse", required=True)
ap.add_argument("--rt-warehouse", required=True)
ap.add_argument("--schema", default="geospatial_docs.strata")
ap.add_argument("--branch", default="projects/strata/branches/production")
a = ap.parse_args()
DB, RT, SCHEMA = a.warehouse, a.rt_warehouse, a.schema
ROOT = pathlib.Path(__file__).resolve().parents[1]
COLS = "cell_id, county, state, classes_hit, wells, wells_active, buildings, storage_tanks, pipeline_km, roads_km"
w = WorkspaceClient(profile=a.profile)
# the best cell of AOI-S: the first of the ranked list the card shows
CELL = json.loads((ROOT / "fixtures/queries/scale_screening_top.json").read_text())[0]["cell_id"]

def sql_poll(warehouse):
    t0 = time.perf_counter()
    r = w.statement_execution.execute_statement(warehouse_id=warehouse, statement=f"SELECT {COLS} FROM {SCHEMA}.scale_screening WHERE cell_id = :cell_id",
        parameters=[StatementParameterListItem(name="cell_id", value=CELL, type="STRING")], wait_timeout="0s", on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CONTINUE, disposition=Disposition.INLINE, format=Format.JSON_ARRAY)
    gaps = [0.025, 0.05, 0.1, 0.2]
    i = 0
    while r.status.state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(gaps[min(i, 3)]); i += 1
        r = w.statement_execution.get_statement(r.statement_id)
    ms = (time.perf_counter() - t0) * 1000
    assert r.status.state == StatementState.SUCCEEDED, r.status
    return ms, len(r.result.data_array or [])

def sql_sync(warehouse):
    t0 = time.perf_counter()
    r = w.statement_execution.execute_statement(warehouse_id=warehouse, statement=f"SELECT {COLS} FROM {SCHEMA}.scale_screening WHERE cell_id = :cell_id",
        parameters=[StatementParameterListItem(name="cell_id", value=CELL, type="STRING")], wait_timeout="30s", on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CANCEL, disposition=Disposition.INLINE, format=Format.JSON_ARRAY)
    ms = (time.perf_counter() - t0) * 1000
    assert r.status.state == StatementState.SUCCEEDED, r.status
    return ms, len(r.result.data_array or [])

def runs(fn, n=5):
    fn()  # warm-up
    out = [fn() for _ in range(n)]
    ms = [m for m, _ in out]
    return {"p50": round(statistics.median(ms), 1), "min": round(min(ms), 1), "max": round(max(ms), 1), "rows": out[-1][1], "runs": [round(m, 1) for m in ms]}

result = {"cell_id": CELL}
try:
    result["dbsql"] = runs(lambda: sql_poll(DB))
except Exception as e:
    result["dbsql"] = {"error": str(e)[:300]}
try:
    result["rt"] = runs(lambda: sql_sync(RT))
except Exception as e:
    result["rt"] = {"error": str(e)[:300]}

try:
    import psycopg
    branch = a.branch
    eps = [e for e in w.postgres.list_endpoints(branch)]
    writer = [e for e in eps if "READ_WRITE" in str(e.status.endpoint_type)][0]
    db = list(w.postgres.list_databases(branch))[0].status.postgres_database
    token = w.postgres.generate_database_credential(endpoint=writer.name).token
    user = w.current_user.me().user_name
    with psycopg.connect(host=writer.status.hosts.host, user=user, password=token, dbname=db, sslmode="require", autocommit=True) as conn:
        cur = conn.cursor()
        def lb():
            t0 = time.perf_counter()
            cur.execute(f"SELECT {COLS} FROM scale_screening_sync WHERE cell_id = %s", (CELL,))
            rows = cur.fetchall()
            return (time.perf_counter() - t0) * 1000, len(rows)
        result["lakebase"] = runs(lb)
except Exception as e:
    result["lakebase"] = {"error": f"{type(e).__name__}: {str(e)[:300]}"}
when = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
short = "Medians of 5 warm reads, measured on the dev workspace from a laptop (network included)."
rows = []
for k in ("dbsql", "rt", "lakebase"):
    r = result[k] if isinstance(result.get(k), dict) else {}
    rows.append({"engine": k, "ms": r.get("p50"), "min_ms": r.get("min"), "max_ms": r.get("max"), "runs": len(r.get("runs", [])), "cell_id": CELL, "measured_at": when, "note": short})
# What recorded mode plays when it cannot read live: bundled with the client as the recorded result of the `screening_reads` query. An engine that could not be
# reached has a null time, and the card says "live only" for it.
(ROOT / "fixtures" / "queries" / "screening_reads.json").write_text(json.dumps(rows, indent=1) + "\n")
print(json.dumps({"rows": rows, "detail": {k: result[k] for k in ("dbsql", "rt", "lakebase")}}, indent=1))
