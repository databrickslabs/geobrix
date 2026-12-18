"""Create or update the Strata app, deploy it from the bundle's copy of its source and wait until it runs: the `app` task of strata_lf_setup.

The app's command, environment and resources are read from the app's own bundle file (`examples/apps/strata/databricks.yml`), so a
setup run and a `gbx:app:deploy` give the same app. The ids that bundle takes as variables are filled here from what the setup run
made: the SQL warehouse, the Lakebase branch and database (asked of the project), the Genie space (found by its title) and the
Lakehouse//RT warehouse when there is one. A resource with no id (no RT warehouse) is left out, with the environment variable that
reads it.

    python setup/app_task.py --catalog <c> --schema <s> --app-source <workspace folder of the app> --warehouse-id <id>
"""

import argparse
import os
import re
import sys
import time
from pathlib import Path

APP_BUNDLE = Path("apps") / "strata" / "databricks.yml"
# the files `pnpm extract` makes and the client imports from generated/: git-ignored, so they travel with the upload or the build on compute fails
GENERATED = tuple(Path("client") / "src" / "generated" / f for f in ("sources.json", "functions.json"))
_VAR = re.compile(r"\$\{var\.([A-Za-z_][A-Za-z0-9_]*)\}")


def say(msg):
    print(msg, flush=True)


def _add_bundle_dirs():
    """Put the bundle folder and its `serving`, `genie` and `transformations` folders on sys.path (a job task may have no `__file__`)."""
    here = globals().get("__file__")
    spots = [Path(here).resolve().parent.parent] if here else []
    for p in [*sys.path, os.getcwd()]:
        if p:
            spots += [Path(p), Path(p).parent]
    for spot in spots:
        if (spot / "serving" / "serving_task.py").is_file() and (spot / "genie" / "genie_task.py").is_file():
            for d in (spot, spot / "serving", spot / "genie", spot / "transformations"):
                if str(d) not in sys.path:
                    sys.path.insert(0, str(d))
            return spot
    raise ImportError("serving/serving_task.py not found. Fix: deploy the bundle with its sync paths.")


def fill(value, values):
    """`${var.<name>}` in a text replaced by `values[name]`; a name with no value is an error naming it."""

    def one(m):
        if m.group(1) not in values:
            raise KeyError(f"the app bundle reads ${{var.{m.group(1)}}}, which the setup run does not set. Fix: add it to app_values().")
        return str(values[m.group(1)])

    return _VAR.sub(one, value) if isinstance(value, str) else value


def _filled(obj, values):
    if isinstance(obj, dict):
        return {k: _filled(v, values) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_filled(v, values) for v in obj]
    return fill(obj, values)


def _resource_id(r):
    """The id a resource names (a warehouse id, a space id, a branch), or '' when it names none."""
    for kind in ("sql_warehouse", "genie_space"):
        if kind in r:
            return r[kind].get("id") or r[kind].get("space_id") or ""
    if "postgres" in r:
        return r["postgres"].get("branch") or ""
    if "uc_securable" in r:
        return r["uc_securable"].get("securable_full_name") or ""
    return "?"


def app_spec(bundle, values, app_key="strata"):
    """`dict(name, description, command, env_vars, resources, user_api_scopes)` of the app in a parsed app bundle file, with the
    variables filled. A resource whose id is empty is dropped, and so is each environment variable that reads it (`value_from`)."""
    defaults = {k: (v or {}).get("default") for k, v in (bundle.get("variables") or {}).items() if (v or {}).get("default") is not None}
    app = bundle["resources"]["apps"][app_key]
    vals = {**defaults, **values}
    resources = []
    dropped = set()
    for r in _filled(app.get("resources") or [], vals):
        if _resource_id(r):
            resources.append(r)
        else:
            dropped.add(r["name"])
    cfg = app.get("config") or {}
    env = [e for e in _filled(cfg.get("env") or [], vals) if e.get("value_from") not in dropped]
    for r in resources:  # a genie space resource names itself inside its block too
        if "genie_space" in r:
            r["genie_space"].setdefault("name", r["name"])
    return {
        "name": app["name"],
        "description": fill(app.get("description", ""), vals),
        "command": list(cfg.get("command") or []),
        "env_vars": env,
        "resources": resources,
        "user_api_scopes": list(app.get("user_api_scopes") or []),
        "dropped": sorted(dropped),
    }


def app_values(ns, branch, database, space_id, pg_schema="public"):
    """The variables of the app bundle, from the setup run."""
    return {
        "catalog": ns.catalog,
        "schema": ns.schema,
        "volume": ns.volume,
        "warehouse_id": ns.warehouse_id,
        "rt_warehouse_id": ns.rt_warehouse_id,
        "lakebase_branch": branch,
        "lakebase_database": database,
        "genie_space_id": space_id,
        "rehearsal": "0",
        "volume_permission": "READ_VOLUME",
        "private_content": ns.private_content or "0",
        "rt_recording": ns.rt_recording,
        "lakebase_schema": pg_schema,
    }


def missing_inputs(spec, source_files):
    """What the deploy cannot do without, as Fix lines: the drawer sources and the functions they name (built locally before the upload) and the ids."""
    out = []
    for gen in GENERATED:
        if str(gen) not in source_files:
            out.append(
                f"{gen} is not in the app's source folder. Fix: run `pnpm --dir examples/apps/strata install && pnpm --dir examples/apps/strata extract` "
                "in the repo, then deploy the bundle again (the file is built from the repo and is not committed)."
            )
    names = {r["name"] for r in spec["resources"]}
    for need, fix in (
        ("sql-warehouse-id", "set warehouse_id (the run target makes the warehouse strata-sql)"),
        ("postgres", "run the serving task's lakebase step, which makes the Lakebase project"),
        ("genie-space-id", "run the genie task's seed step, which makes the space"),
        ("data-volume", "set catalog, schema and volume"),
    ):
        if need not in names:
            out.append(f"the app resource {need} has no id. Fix: {fix}.")
    return out


# ------------------------------------------------------------------------------------------------------ the workspace calls


def _get_app(w, name):
    try:
        return w.api_client.do("GET", f"/api/2.0/apps/{name}")
    except Exception as exc:  # noqa: BLE001 - only a 404 means "make it"
        if "does not exist" in str(exc) or "NOT_FOUND" in str(exc) or "404" in str(exc):
            return None
        raise


def _wait(what, fn, done, timeout_s, every_s=10):
    t0 = time.time()
    while True:
        v = fn()
        state = done(v)
        if state is True:
            return v
        if state is not None and state is not False:
            raise RuntimeError(f"{what}: {state}")
        if time.time() - t0 > timeout_s:
            raise RuntimeError(f"{what}: not done after {timeout_s}s")
        time.sleep(every_s)


def ensure_app(w, spec, log=say):
    """Create the app, or update its resources and scopes; then make sure its compute is up."""
    body = {k: spec[k] for k in ("name", "description", "resources", "user_api_scopes") if spec[k]}
    have = _get_app(w, spec["name"])
    if have is None:
        w.api_client.do("POST", "/api/2.0/apps", body=body)
        log(f"APP {spec['name']}: created")
    else:
        w.api_client.do("PATCH", f"/api/2.0/apps/{spec['name']}", body=body)
        log(f"APP {spec['name']}: updated (resources {', '.join(r['name'] for r in spec['resources'])})")

    def compute(app):
        st = (app.get("compute_status") or {}).get("state", "")
        if st == "ACTIVE":
            return True
        if st in ("STOPPED", "ERROR"):
            if st == "ERROR":
                return f"compute is in ERROR: {(app.get('compute_status') or {}).get('message')}"
            w.api_client.do("POST", f"/api/2.0/apps/{spec['name']}/start")
            log(f"APP {spec['name']}: compute was STOPPED, starting it")
        return False

    app = _wait(f"app {spec['name']} compute", lambda: _get_app(w, spec["name"]), compute, timeout_s=900)
    log(f"APP {spec['name']}: compute ACTIVE")
    return app


def deploy(w, spec, source, log=say):
    body = {"source_code_path": source, "mode": "SNAPSHOT", "command": spec["command"], "env_vars": spec["env_vars"]}
    d = w.api_client.do("POST", f"/api/2.0/apps/{spec['name']}/deployments", body=body)
    did = d["deployment_id"]
    log(f"APP {spec['name']}: deployment {did} from {source}")
    t0 = time.time()

    def state(x):
        st = (x.get("status") or {}).get("state", "")
        if st == "SUCCEEDED":
            return True
        if st in ("FAILED", "CANCELLED"):
            return f"deployment {st}: {(x.get('status') or {}).get('message')}. Fix: open the app's Logs tab; a build error names the file."
        return False

    _wait(f"deployment {did}", lambda: w.api_client.do("GET", f"/api/2.0/apps/{spec['name']}/deployments/{did}"), state, timeout_s=1500, every_s=15)
    log(f"APP {spec['name']}: deployment SUCCEEDED in {time.time() - t0:.0f}s")

    def running(app):
        st = (app.get("app_status") or {}).get("state", "")
        return True if st == "RUNNING" else (f"app is {st}: {(app.get('app_status') or {}).get('message')}" if st in ("CRASHED", "UNAVAILABLE") else False)

    app = _wait(f"app {spec['name']} status", lambda: _get_app(w, spec["name"]), running, timeout_s=300)
    log(f"APP {spec['name']}: RUNNING; service principal {app.get('service_principal_client_id')}")
    return app


def source_files(w, root):
    """The paths under `root` in the workspace, relative to it (one listing, recursive)."""
    out = set()
    for o in w.workspace.list(root, recursive=True):
        if o.path and str(o.object_type).endswith("FILE"):
            out.add(o.path[len(root.rstrip("/")) + 1 :])
    return out


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--catalog", required=True)
    ap.add_argument("--schema", default="strata")
    ap.add_argument("--volume", default="data")
    ap.add_argument("--app-source", required=True, help="the workspace folder of the app's source (the bundle's synced copy)")
    ap.add_argument("--warehouse-id", default="")
    ap.add_argument("--rt-warehouse-id", default="")
    ap.add_argument("--genie-space-id", default="", help="empty finds the space the genie task made, by its title")
    ap.add_argument("--lakebase-project", default="strata")
    ap.add_argument("--lakebase-branch", default="")
    ap.add_argument("--lakebase-database", default="")
    ap.add_argument("--lakebase-catalog", default="")
    ap.add_argument("--lakebase-schema", default="", help="the Postgres schema of the Lakebase objects; empty is public")
    ap.add_argument("--private-content", default="0")
    ap.add_argument("--rt-recording", default="", help="the recording the app answers the Lakehouse//RT calls from; empty runs them live")
    return ap.parse_args(argv)


def main(argv=None):
    ns = parse_args(argv)
    _add_bundle_dirs()
    import _serving as S
    import _space
    import genie_task
    import serving_task
    import yaml
    from databricks.sdk import WorkspaceClient

    w = WorkspaceClient()
    source = ns.app_source.rstrip("/")
    bundle_file = Path(source) / "databricks.yml"
    bundle = yaml.safe_load(bundle_file.read_text())

    c = {"catalog": ns.catalog, "schema": ns.schema, "volume": ns.volume}
    lb = serving_task.Lakebase(w, ns.lakebase_project, ns.lakebase_branch, ns.lakebase_database, S.lakebase_catalog_name(c, ns.lakebase_catalog), schema=ns.lakebase_schema)
    lb.require_project()
    lb.resolve()
    space_id = ns.genie_space_id or genie_task.find_space(w, _space.title(ns.schema), genie_task.parent_path(w)) or ""
    say(f"APP inputs: warehouse {ns.warehouse_id or '-'}, RT {ns.rt_warehouse_id or 'none'}, Lakebase {lb.branch} {lb.database}, Genie {space_id or 'none'}")

    spec = app_spec(bundle, app_values(ns, lb.branch, lb.database, space_id, lb.pg_schema))
    if spec["dropped"]:
        say(f"APP resources left out (no id): {', '.join(spec['dropped'])}")
    problems = missing_inputs(spec, source_files(w, source))
    if problems:
        raise SystemExit("the app cannot be deployed:\n" + "\n".join(f"  {p}" for p in problems))
    ensure_app(w, spec)
    app = deploy(w, spec, source)
    say(f"APP url {app.get('url')}")


if __name__ == "__main__":
    main()
