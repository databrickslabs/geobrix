"""Put the demo back to its opening state: the `reset` task of strata_lf_reset. Target: under 2 minutes, start-up included.

Three steps, run side by side, each printed with its time:

1. `telemetry`  delete the readings the app sent from `telemetry_raw` (`ingested_at IS NOT NULL`, and no `origin` in the payload: the
                backfill of the scale run is sent with `ingested_at` too, and carries `origin`), so the live dots are dark until the replay
                starts. The gauge history the setup seeded (`ingested_at` NULL) and the backfill stay, and with them the trends in `gauges_latest`.
2. `lakebase`   delete every saved area and annotation (`saved_aoi`, `annotation`, in `public` or in lakebase_schema).
3. `replay`     stop the app's replay, if one is running, so the next start sends the file from its first line. The replay lives in
                the app process; this asks the app (`/api/replay/stop`) with the job's token. Where the app does not accept that token
                the line is a NOTE, not a failure: a replay that ran to its end is armed again by itself, and one still running is
                stopped on its panel.

The task needs no GeoBrix wheel, so its environment installs in seconds.

    python setup/reset_task.py --catalog <c> --schema <s> --warehouse-id <id> --app-name strata
"""

import argparse
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


def say(msg):
    print(msg, flush=True)


def _add_bundle_dirs():
    here = globals().get("__file__")
    spots = [Path(here).resolve().parent.parent] if here else []
    for p in [*sys.path, os.getcwd()]:
        if p:
            spots += [Path(p), Path(p).parent]
    for spot in spots:
        if (spot / "serving" / "serving_task.py").is_file():
            for d in (spot, spot / "serving", spot / "transformations"):
                if str(d) not in sys.path:
                    sys.path.insert(0, str(d))
            return spot
    raise ImportError("serving/serving_task.py not found. Fix: deploy the bundle with its sync paths.")


def telemetry_sql(catalog, schema):
    """The readings the app sent. Kept: the seeded history (ingested_at NULL) and the USGS backfill (it is sent with ingested_at, and its payload has `origin`)."""
    return f"DELETE FROM {catalog}.{schema}.telemetry_raw WHERE ingested_at IS NOT NULL AND payload:origin::string IS NULL"


# a step that did what it could and left the presenter one thing to check: printed NOTE, not RED, and the task does not fail
NOTE = "NOTE: "

def pg_reset(schema="public"):
    """Rows only: annotations first (they reference the saved areas). The schema and the tables stay."""
    return (f"DELETE FROM {schema}.annotation", f"DELETE FROM {schema}.saved_aoi")


PG_RESET = pg_reset()


def reset_telemetry(w, ns, serving_task):
    sql = serving_task.Engine(w, ns.warehouse_id)
    rows, _ms = sql.run(telemetry_sql(ns.catalog, ns.schema), limit_s=90)
    n = (rows[0].get("num_affected_rows") or rows[0].get("num_deleted_rows")) if rows else None
    return f"{n if n is not None else '?'} sent readings deleted from telemetry_raw"


def reset_lakebase(w, ns, serving_task, S):
    c = {"catalog": ns.catalog, "schema": ns.schema, "volume": ns.volume}
    lb = serving_task.Lakebase(w, ns.lakebase_project, ns.lakebase_branch, ns.lakebase_database, S.lakebase_catalog_name(c, ns.lakebase_catalog), log=lambda m: None, schema=ns.lakebase_schema)
    lb.require_project()
    lb.resolve()
    counts = []
    with lb.connect() as conn:
        cur = conn.cursor()
        for st in pg_reset(lb.pg_schema):
            cur.execute(st)
            counts.append(f"{cur.rowcount} {st.rsplit('.', 1)[1]}")
    return "deleted " + ", ".join(counts)


def stop_replay(w, ns):
    """Ask the app to stop its replay. Returns a line; never raises (the replay is idle after a restart of the app anyway)."""
    import requests

    app = w.apps.get(ns.app_name)
    url = (app.url or "").rstrip("/")
    if not url:
        return NOTE + f"the app {ns.app_name} has no URL (not deployed); nothing to stop"
    headers = w.config.authenticate()
    try:
        r = requests.post(f"{url}/api/replay/stop", headers=headers, timeout=20)
    except Exception as exc:  # noqa: BLE001
        return NOTE + f"the app did not answer ({type(exc).__name__}): if a replay is still running, press Stop on its panel"
    if r.status_code in (200, 204):
        return "replay stopped (the next start sends the file from its first line)"
    # A job's token is not one the app accepts (the Apps proxy signs in users and service principals that hold CAN USE). A
    # replay that ran to its end is armed again by itself; only one still running needs a Stop.
    return NOTE + f"the app answered {r.status_code} to the job's token: if a replay is still running, press Stop on its panel"


def main(argv=None):
    t0 = time.time()
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--catalog", required=True)
    ap.add_argument("--schema", default="strata")
    ap.add_argument("--volume", default="data")
    ap.add_argument("--warehouse-id", required=True)
    ap.add_argument("--lakebase-project", default="strata")
    ap.add_argument("--lakebase-branch", default="")
    ap.add_argument("--lakebase-database", default="")
    ap.add_argument("--lakebase-catalog", default="")
    ap.add_argument("--lakebase-schema", default="")
    ap.add_argument("--app-name", default="strata")
    ns = ap.parse_args(argv)
    _add_bundle_dirs()
    import _serving as S
    import serving_task
    from databricks.sdk import WorkspaceClient

    w = WorkspaceClient()

    def timed(name, fn):
        s = time.time()
        try:
            return name, True, fn(), time.time() - s
        except Exception as exc:  # noqa: BLE001 - each step reports; the task fails at the end
            return name, False, f"{type(exc).__name__}: {str(exc).splitlines()[0][:300] if str(exc) else ''}", time.time() - s

    with ThreadPoolExecutor(3) as pool:
        futures = [
            pool.submit(timed, "telemetry", lambda: reset_telemetry(w, ns, serving_task)),
            pool.submit(timed, "lakebase", lambda: reset_lakebase(w, ns, serving_task, S)),
            pool.submit(timed, "replay", lambda: stop_replay(w, ns)),
        ]
        results = [f.result() for f in futures]
    failed = []
    for name, ok, line, secs in results:
        word = "RED " if not ok else ("NOTE" if line.startswith(NOTE) else "ok  ")
        say(f"RESET {name:<9} {word} {secs:5.1f}s  {line.removeprefix(NOTE)}")
        if not ok:
            failed.append(name)
    say(f"RESET done in {time.time() - t0:.1f}s in the task" + (f"; failed: {', '.join(failed)}" if failed else ""))
    if failed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
