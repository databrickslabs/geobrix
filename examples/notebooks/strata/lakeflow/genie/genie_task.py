"""Seed the Genie space of Strata and ask it the agent question for each lease and the basin: the `genie` task of the strata_lf job.

Steps (`--steps`, default both):

1. `seed`  create the space, or update it when one of that title is already in the folder, from `genie/_space.py`
           (`build_serialized_space`, `apply_space` of `databricks.labs.gbx.genie`). Prints its id: set it as the bundle variable
           `genie_space_id` for the app.
2. `ask`   ask the space the agent question for Lease A: basin floor (hero) and Lease B: Pecos breaks, and the basin-wide form, and print
           the SQL it wrote and its answer. The answers are kept in `<schema>.genie_answers`. A question that does not come back COMPLETED fails the task.

    python genie/genie_task.py --catalog <c> --schema <s> --warehouse-id <id>
"""

import argparse
import os
import sys
from pathlib import Path

STEPS = ("seed", "ask")
SPACES_PATH = "/api/2.0/genie/spaces"


def say(msg):
    print(msg, flush=True)


def _add_bundle_dirs():
    """Put the bundle folder and its `genie` and `transformations` folders on sys.path (a job task may have no `__file__`)."""
    here = globals().get("__file__")
    spots = [Path(here).resolve().parent.parent] if here else []
    for p in [*sys.path, os.getcwd()]:
        if p:
            spots += [Path(p), Path(p).parent]
    for spot in spots:
        if (spot / "genie" / "_space.py").is_file():
            for d in (spot, spot / "genie", spot / "transformations"):
                if str(d) not in sys.path:
                    sys.path.insert(0, str(d))
            return
    raise ImportError("genie/_space.py not found. Fix: deploy the bundle with its sync paths.")


def parent_path(client):
    """The folder of the space: `/Workspace/Users/<current user>/geobrix/strata`."""
    return f"/Workspace/Users/{client.current_user.me().user_name}/geobrix/strata"


def _norm(path):
    path = (path or "").rstrip("/")
    return path[len("/Workspace") :] if path.startswith("/Workspace/") else path


def find_space(client, title, folder):
    """The id of the space called `title` in `folder`, or None; two are an error."""
    found, token = [], None
    while True:
        resp = client.api_client.do("GET", SPACES_PATH, query={"page_size": 100, **({"page_token": token} if token else {})}) or {}
        found += [sp["space_id"] for sp in resp.get("spaces", []) if sp.get("title") == title]
        token = resp.get("next_page_token")
        if not token:
            break
    here = [sid for sid in found if _norm((client.api_client.do("GET", f"{SPACES_PATH}/{sid}") or {}).get("parent_path")) == _norm(folder)]
    if len(here) > 1:
        raise RuntimeError(f"{len(here)} spaces are called {title!r} in {folder}: {here}. Fix: delete the extra ones.")
    return here[0] if here else None


def scale_parts(client, s, space, say=say):
    """`(screening, statewide)`: which parts of the scale tier are in the schema `s`.

    The screening is the two `scale_screening*` tables and the `scale_screened` function, which the screening task makes together and the scale question
    reads. The statewide part is the `silver_scale_*` tables of the pipeline. Each is judged alone: a workspace with the screening and without the
    statewide tables keeps the screening."""

    def there(tables, functions):
        try:
            return all(client.tables.exists(f"{s}.{t}").table_exists for t in tables) and all(_function_exists(client, f"{s}.{f}") for f in functions)
        except Exception as exc:  # noqa: BLE001 - the check is read-only: when it cannot run, the space keeps the hero tables
            say(f"GENIE scale tier check failed ({type(exc).__name__}): the space keeps the hero tables")
            return False

    return there(space.SCREENING_TABLES, space.SCREENING_FUNCTIONS), there(space.STATEWIDE_TABLES, ())


def gauge_part(client, s, space, say=say):
    """True when the precomputed ground around the gauges (`gauge_ground_stats`, made by the serving task's `gauge_stats` step) is in the schema `s`:
    the space then reads it for the gauge question, and a workspace without gauge readings keeps the space it had."""
    try:
        return all(client.tables.exists(f"{s}.{t}").table_exists for t in space.GAUGE_TABLES)
    except Exception as exc:  # noqa: BLE001 - the check is read-only: when it cannot run, the space keeps what it had
        say(f"GENIE gauge table check failed ({type(exc).__name__}): the space keeps its tables")
        return False


def _table_exists(client, name):
    try:
        return bool(client.tables.exists(name).table_exists)
    except Exception:  # noqa: BLE001 - when the check cannot run, the table counts as there (the space keeps what it had)
        return True


def _fromfile_usable(client, warehouse_id, gbx):
    """True when `gbx_rst_fromfile` of the schema `gbx` can be called on the warehouse (Databricks SQL 2026.49 and later refuse it): see `raster.fromfile_usable`."""
    import time

    import raster as R

    def state(r):
        return getattr(r.status.state, "value", r.status.state)  # a StatementState of the SDK, or its text

    def run(statement):
        r = client.statement_execution.execute_statement(statement=statement, warehouse_id=warehouse_id, wait_timeout="50s")
        while state(r) in ("PENDING", "RUNNING"):
            time.sleep(3)
            r = client.statement_execution.get_statement(r.statement_id)
        if state(r) != "SUCCEEDED":
            raise RuntimeError(f"statement failed on warehouse {warehouse_id}: {r.status.error}")

    return R.fromfile_usable(run, gbx)


def _function_exists(client, name):
    try:
        client.functions.get(name)
        return True
    except Exception:  # noqa: BLE001 - NotFound: the screening has not run here
        return False


def seed(client, ns, c, space, say=say):
    from databricks.labs.gbx.genie.space import apply_space, build_serialized_space

    s = f"{c['catalog']}.{c['schema']}"
    screening, statewide = scale_parts(client, s, space, say=say)
    gauges = gauge_part(client, s, space, say=say)
    gbx = space.gbx_schema_of(c["catalog"], c["schema"], getattr(ns, "gbx_uc_schema", ""))
    import raster as R

    usable = _fromfile_usable(client, ns.warehouse_id, gbx)  # Databricks SQL 2026.49 and later refuse gbx_rst_fromfile: then it is not needed
    missing = [f for f in space.GBX_FUNCTIONS if not (f == "gbx_rst_fromfile" and not usable) and not _function_exists(client, f"{gbx}.{f}")]
    if missing:
        raise RuntimeError(f"the GeoBrix functions {missing} are not in {gbx}. Fix: run the serving task first (it installs them), or set gbx_uc_schema.")
    # What reads a raster through gbx_rst_fromfile may not be there, or may not run on this warehouse (Databricks SQL 2026.49 and later refuse it):
    # the space is built without it, and says so.
    # The questions the space is asked (`QUESTIONS`) read the change tables, and the gauge question reads gauge_ground_stats: none needs a skipped function.
    skip = [f for f in space.RASTER_FUNCTIONS if not usable or not _function_exists(client, f"{s}.{f}")]
    skip += [t for t in space.RASTER_TABLES if not usable or not _table_exists(client, f"{s}.{t}")]
    for name in skip:
        say(R.fromfile_skip_line(f"{s}.{name}", "The Genie space is built without it."))
    tables, functions = space.names(c["catalog"], c["schema"], screening, statewide, gauges, skip=skip)
    examples = space.examples(s, screening, gauges, skip=skip)
    for question, _ in [e for e in space.examples(s, screening, gauges) if e not in examples]:
        say(f"SKIPPED example {question!r}: it calls a function that is not in {s} (it needs a SQL warehouse pinned to Databricks SQL 2026.48); the space is built without it")
    serialized = build_serialized_space(tables, functions, space.instructions(s, screening, statewide, gauges, skip=skip), examples)
    folder = parent_path(client)
    t = space.title(c["schema"])
    existing = find_space(client, t, folder)
    client.workspace.mkdirs(folder.removeprefix("/Workspace"))  # the API does not create the folder of a new space
    space_id = apply_space(t, ns.warehouse_id, folder, serialized, space_id=existing, client=client)
    attached = [name for name, on in (("footprint screening", screening), ("silver_scale_* tables", statewide), ("gauge_ground_stats", gauges)) if on]
    tier = f"scale tier: {' and '.join(attached)}" if attached else "hero tables only: no scale tier here"
    say(f"GENIE space '{t}' {'updated' if existing else 'created'}: {len(tables)} tables, {len(functions)} functions (the raster ones through raster_values_at_points, which calls {', '.join(space.GBX_FUNCTIONS)} of {gbx}), {len(examples)} examples ({tier})")
    say(f"GENIE space id {space_id}: set the bundle variable genie_space_id to it")
    return space_id


def ask_all(space_id, space, client, say=say):
    from databricks.labs.gbx.genie.agent import ask

    answers = []
    for area, question in space.QUESTIONS.items():
        a = ask(space_id, question, client=client)
        say(f"GENIE {area}: {a['status']} in {a['seconds']} s")
        say(f"GENIE {area} question: {question}")
        for i, sql in enumerate(a["sql"], 1):
            say(f"GENIE {area} sql {i}: {sql}")
        say(f"GENIE {area} answer: {' '.join(a['text'])[:1200]}")
        if a["status"] != "COMPLETED":
            raise RuntimeError(f"the space did not answer the {area} question: {a.get('error')}. Fix: open the space and ask it.")
        answers.append((area, question, "\n".join(a["sql"]), " ".join(a["text"]), float(a["seconds"])))
    return answers


def save_answers(client, warehouse_id, c, answers):
    from databricks.sdk.service.sql import StatementState

    def lit(v):
        return "'" + str(v).replace("\\", "\\\\").replace("'", "\\'") + "'"

    values = ", ".join(f"({lit(a)}, {lit(q)}, {lit(sql)}, {lit(txt)}, {sec})" for a, q, sql, txt, sec in answers)
    r = client.statement_execution.execute_statement(
        statement=(
            f"CREATE OR REPLACE TABLE {c['catalog']}.{c['schema']}.genie_answers COMMENT 'What the Genie space answered to the agent question for each preset area' AS "
            f"SELECT * FROM VALUES {values} AS t(area, question, generated_sql, answer, seconds)"
        ),
        warehouse_id=warehouse_id,
        wait_timeout="50s",
    )
    if r.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(f"could not save the answers: {r.status.error}")
    table = f"{c['catalog']}.{c['schema']}.genie_answers"
    for col, text in {
        "area": "hero or escarpment",
        "question": "The question put to the Genie space",
        "generated_sql": "The SQL the space wrote and ran, in order",
        "answer": "The answer the space gave, as text",
        "seconds": "How long the answer took",
    }.items():
        client.statement_execution.execute_statement(statement=f"COMMENT ON COLUMN {table}.{col} IS '{text}'", warehouse_id=warehouse_id, wait_timeout="30s")


def main(argv=None):
    _add_bundle_dirs()
    import _config
    import _space
    from databricks.sdk import WorkspaceClient

    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    _config.add_cfg_args(ap)
    ap.add_argument("--steps", default="")
    ap.add_argument("--warehouse-id", default="")
    ap.add_argument("--gbx-uc-schema", default="", help="the catalog.schema of the GeoBrix functions raster_values_at_points calls (default <schema>_gbx)")
    ap.add_argument("--space-id", default="", help="ask this space instead of the one the seed step made")
    ns = ap.parse_args(argv)
    c = _config.cfg_from_args(ns)
    steps = [x.strip() for x in ns.steps.split(",") if x.strip()] or list(STEPS)
    bad = [x for x in steps if x not in STEPS]
    if bad:
        raise SystemExit(f"unknown steps {bad}. Fix: use {', '.join(STEPS)}.")
    if not ns.warehouse_id:
        raise SystemExit("the genie task needs --warehouse-id. Fix: pass the SQL warehouse of the bundle (variable warehouse_id).")
    client = WorkspaceClient()
    space_id = ns.space_id
    if "seed" in steps:
        space_id = seed(client, ns, c, _space)
    if "ask" in steps:
        if not space_id:
            space_id = find_space(client, _space.title(c["schema"]), parent_path(client))
        if not space_id:
            raise SystemExit("no space to ask. Fix: run the seed step first.")
        save_answers(client, ns.warehouse_id, c, ask_all(space_id, _space, client))


if __name__ == "__main__":
    main()
