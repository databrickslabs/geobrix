"""Put the demo back to its opening state: the `reset` task of strata_lf_reset. Target: under 2 minutes, start-up included.

Three steps, run side by side, each printed with its time:

1. `telemetry`  delete the readings the app sent from `telemetry_raw` (`ingested_at IS NOT NULL`; the producer always sends it), so
                the live dots are dark until the replay starts. The gauge history the setup seeded (`ingested_at` NULL) stays, and
                with it the trends in `gauges_latest`.
2. `lakebase`   delete every saved area and annotation (`saved_aoi`, `annotation`).
3. `replay`     stop the app's replay, if one is running, so the next start sends the file from its first line. The replay lives in
                the app process; this asks the app (`/api/replay/stop`) with the job's token, and says what to do when the app refuses it.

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
    """The readings the app sent; the seeded history (ingested_at NULL) is kept."""
    return f"DELETE FROM {catalog}.{schema}.telemetry_raw WHERE ingested_at IS NOT NULL"


PG_RESET = ("DELETE FROM public.annotation", "DELETE FROM public.saved_aoi")


def reset_telemetry(w, ns, serving_task):
    sql = serving_task.Engine(w, ns.warehouse_id)
    rows, _ms = sql.run(telemetry_sql(ns.catalog, ns.schema), limit_s=90)
    n = rows[0].get("num_deleted_rows") if rows else None
    return f"{n if n is not None else '?'} sent readings deleted from telemetry_raw"


def reset_lakebase(w, ns, serving_task, S):
    c = {"catalog": ns.catalog, "schema": ns.schema, "volume": ns.volume}
    lb = serving_task.Lakebase(w, ns.lakebase_project, ns.lakebase_branch, ns.lakebase_database, S.lakebase_catalog_name(c, ns.lakebase_catalog), log=lambda m: None)
    lb.require_project()
    lb.resolve()
    counts = []
    with lb.connect() as conn:
        cur = conn.cursor()
        for st in PG_RESET:
            cur.execute(st)
            counts.append(f"{cur.rowcount} {st.rsplit('.', 1)[1]}")
    return "deleted " + ", ".join(counts)


def stop_replay(w, ns):
    """Ask the app to stop its replay. Returns a line; never raises (the replay is idle after a restart of the app anyway)."""
    import requests

    app = w.apps.get(ns.app_name)
    url = (app.url or "").rstrip("/")
    if not url:
        return f"FIX: the app {ns.app_name} has no URL (not deployed); nothing to stop"
    headers = w.config.authenticate()
    try:
        r = requests.post(f"{url}/api/replay/stop", headers=headers, timeout=20)
    except Exception as exc:  # noqa: BLE001
        return f"FIX: the app did not answer ({type(exc).__name__}); press Stop on the replay panel, or restart the app"
    if r.status_code in (200, 204):
        return "replay stopped (the next start sends the file from its first line)"
    return f"FIX: the app answered {r.status_code} to the job's token; press Stop on the replay panel before the telemetry act"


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
        say(f"RESET {name:<9} {'ok ' if ok else 'RED'} {secs:5.1f}s  {line}")
        if not ok:
            failed.append(name)
    say(f"RESET done in {time.time() - t0:.1f}s in the task" + (f"; failed: {', '.join(failed)}" if failed else ""))
    if failed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
