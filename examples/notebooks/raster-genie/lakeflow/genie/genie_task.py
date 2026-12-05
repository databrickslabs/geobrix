"""Create the Genie surface and the two Genie Agents over the bundle's tables, and warm the live agent: the `genie` task of the
raster_genie_lf job (notebook `05_genie_agent`, sections 1 to 3).

It writes the seven surface functions over the `rasters` table (`gbx.uc.genie_surface`), seeds the live and the precomputed
agent from `agent_spec` (`seed_agent.find_space`, `apply_space`), and asks the live agent one cheap question of each function
family (`run_questions.PREWARM`), so the first timed answer is not a cold start. The agents carry the schema in their titles
(`_config.space_title`), so they never replace the notebook series' own agents. A table the pipeline did not build is left
out of an agent, and the task says so.

    python genie/genie_task.py --catalog geospatial_docs --schema raster_genie_lf --uc-schema geobrix_uc --warehouse-id <id>
"""

from __future__ import annotations

import argparse
import os
import re
import sys
import time
from pathlib import Path


def series_genie_dir(here=None):
    """The series' `genie/` folder (`agent_spec.py`, `seed_agent.py`, `run_questions.py`): two folders up from this file, beside
    the bundle folder. A job task may have no `__file__`, so the sys.path entries and the working directory are tried too.
    """
    spots = [Path(here).parent.parent.parent / "genie"] if here else []
    for p in [*sys.path, os.getcwd()]:
        if p:
            spots += [Path(p).parent.parent / "genie", Path(p).parent / "genie", Path(p) / "genie"]
    for spot in spots:
        if (spot / "agent_spec.py").is_file():
            return str(spot.resolve())
    raise ImportError(
        "genie/agent_spec.py not found beside the bundle folder. Fix: deploy the bundle with its sync paths."
    )


_here = globals().get("__file__")
_series = series_genie_dir(os.path.abspath(_here) if _here else None)
_root = str(Path(_series).parent / "lakeflow" / "transformations")
for _p in (_series, _root):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import _config as C  # noqa: E402


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--catalog", default=C.DEFAULTS["catalog"])
    ap.add_argument("--schema", default=C.DEFAULTS["schema"])
    ap.add_argument("--uc-schema", dest="uc_schema", default=C.DEFAULTS["uc_schema"])
    ap.add_argument(
        "--warehouse-id",
        dest="warehouse_id",
        default="",
        help="the SQL warehouse the agents run on; empty picks a serverless one",
    )
    ap.add_argument("--reflectance-scale", dest="reflectance_scale", type=float, default=10000.0)
    return ap.parse_args(argv)


def pick_warehouse(client, warehouse_id=""):
    """The warehouse the agents run on: `warehouse_id`, else a serverless one (a running one first)."""
    if warehouse_id:
        return warehouse_id
    found = [w for w in client.warehouses.list() if w.enable_serverless_compute]
    found.sort(key=lambda w: (getattr(w.state, "value", w.state) != "RUNNING", w.name or ""))
    if not found:
        raise RuntimeError("No serverless SQL warehouse found. Fix: set warehouse_id to the id of a SQL warehouse.")
    return found[0].id


def surface_names(statements):
    """The function names a list of `CREATE FUNCTION` statements creates."""
    return [re.search(r"FUNCTION\s+(\S+?)\(", s).group(1).split(".")[-1].strip("`") for s in statements]


def present_tables(spark, tables):
    """(tables that exist, tables that do not) of the full names `tables`."""
    have = [t for t in tables if spark.catalog.tableExists(t)]
    return have, [t for t in tables if t not in have]


def comment_columns(spark, catalog, schema):
    """Put the column comments of the pipeline's tables where Unity Catalog accepts them; one line says what it could not."""
    done = failed = 0
    for table, columns in C.COLUMN_COMMENTS.items():
        for col, text in columns.items():
            lit = "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"
            try:
                spark.sql(f"COMMENT ON COLUMN {catalog}.{schema}.{table}.`{col}` IS {lit}")
                done += 1
            except Exception:  # noqa: BLE001 - a comment is a nicety, never a reason to stop the task
                failed += 1
    print(f"... column comments: {done} set, {failed} not accepted")


def main(argv=None):
    ns = parse_args(argv)
    import agent_spec
    import run_questions
    import seed_agent
    from databricks.labs.gbx import progress
    from databricks.labs.gbx.genie.agent import ask
    from databricks.labs.gbx.genie.space import apply_space, build_serialized_space
    from databricks.labs.gbx.uc import genie_surface
    from databricks.sdk import WorkspaceClient
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    t0 = time.time()
    data = f"{ns.catalog}.{ns.schema}"
    uc = f"{ns.catalog}.{ns.uc_schema}"
    source = f"{data}.rasters"
    if not spark.catalog.tableExists(source):
        raise RuntimeError(f"{source} does not exist. Fix: run the land task first. It creates the table.")

    with progress.step("Genie surface", expected="under a minute", of=(1, 3)) as st:
        statements = genie_surface.genie_surface(
            spark, source=source, schema=data, uc_schema=uc, reflectance_scale=ns.reflectance_scale
        )
        names = surface_names(statements)
        print(f"... {len(names)} functions in {data}: {', '.join(names)}")
        st.rows(len(names))

    with progress.step("Seed the agents", expected="about 1 min", of=(2, 3)) as st:
        comment_columns(spark, ns.catalog, ns.schema)
        client = WorkspaceClient()
        warehouse_id = pick_warehouse(client, ns.warehouse_id)
        print(f"... SQL warehouse: id ends {warehouse_id[-4:]}")
        parent_path = seed_agent.default_parent_path(client)
        built = agent_spec.spec(ns.catalog, ns.schema, ns.uc_schema)
        ids = {}
        for variant in ("live", "precomputed"):
            tables, functions, text, examples = built.VARIANTS[variant]
            tables, missing = present_tables(spark, tables)
            if missing:
                print(
                    f"... {variant}: left out {', '.join(t.split('.')[-1] for t in missing)} (not built by this bundle)"
                )
            title = C.space_title(variant, ns.schema)
            serialized = build_serialized_space(tables, functions, text, examples)
            space_id = seed_agent.find_space(client, title, parent_path)
            existed = bool(space_id)
            ids[variant] = apply_space(title, warehouse_id, parent_path, serialized, space_id=space_id, client=client)
            print(
                f"... {variant}: {'updated' if existed else 'created'} '{title}' (id ends {ids[variant][-4:]}): "
                f"{len(tables)} tables, {len(functions)} functions, {len(examples)} examples"
            )

    with progress.step("Warm the live agent", expected="a few minutes", of=(3, 3)) as st:
        failed = 0
        for i, question in enumerate(run_questions.PREWARM, start=1):
            warm = ask(ids["live"], question)
            failed += warm["status"] != "COMPLETED"
            print(f"... warm-up {i} of {len(run_questions.PREWARM)}: {warm['status']} in {warm['seconds']} s")
        st.note(f"{len(run_questions.PREWARM) - failed} of {len(run_questions.PREWARM)} answered")
    print(f"... genie task done in {progress.format_elapsed(time.time() - t0)}")
    if failed:
        raise RuntimeError(
            f"{failed} warm-up question(s) failed. Fix: open the live agent and ask it one, then run the task again."
        )


if __name__ == "__main__":
    main()
