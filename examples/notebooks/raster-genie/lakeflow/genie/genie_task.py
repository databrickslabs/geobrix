"""Create the Genie surface and the two Genie Agents over the bundle's tables, and warm the live agent: the `genie` task of the
raster_genie_lf job (notebook `05_genie_agent`, sections 1 to 3).

It writes the seven surface functions over the `rasters` table (`gbx.uc.genie_surface`), seeds the live and the precomputed
agent from `agent_spec` (`seed_agent.find_space`, `apply_space`), and asks the live agent one cheap question of each function
family (`run_questions.PREWARM`), so the first timed answer is not a cold start. The agents carry the schema in their titles
(`_config.space_title`), so they never replace the notebook series' own agents. The precomputed agent reads `burn_severity_summary`: when it is
missing, the task creates the `burn_severity` function (notebook 06) and saves its answer as that table (`land/severity.py`).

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
_lakeflow = Path(_series).parent / "lakeflow"
for _p in (_series, str(_lakeflow / "transformations"), str(_lakeflow)):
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
        help="the SQL warehouse the agents run on; empty picks one of your own warehouses",
    )
    ap.add_argument("--reflectance-scale", dest="reflectance_scale", type=float, default=10000.0)
    return ap.parse_args(argv)


def pick_warehouse(client, warehouse_id=""):
    """The warehouse the agents run on, as (id, name): `warehouse_id`, else one that you created (a running one first). Another
    team's warehouse is never taken."""
    if warehouse_id:
        return warehouse_id, client.warehouses.get(warehouse_id).name
    me = client.current_user.me().user_name
    mine = [w for w in client.warehouses.list() if w.creator_name == me]
    mine.sort(key=lambda w: (getattr(w.state, "value", w.state) != "RUNNING", w.name or ""))
    if not mine:
        raise RuntimeError("No SQL warehouse of yours was found. Fix: set warehouse_id to your SQL warehouse.")
    return mine[0].id, mine[0].name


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


def _lit(text):
    """A SQL string literal: escape the backslash and the single quote."""
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def ensure_burn_summary(spark, catalog, schema, uc_schema):
    """Build `burn_severity_summary` when it is missing or empty: create the `burn_severity` function of notebook 06 in the data
    schema, read the fire at the finest overview whose window fits, and save the answer with the `overlap_rule` column and its
    comments. The precomputed agent reads this table. Returns the number of rows (0 means it was already there)."""
    from land import severity

    table = f"{catalog}.{schema}.burn_severity_summary"
    if spark.catalog.tableExists(table) and spark.table(table).count() > 0:
        print(f"... {table} exists with rows (skip)")
        return 0
    spark.sql(severity.burn_severity_sql(catalog, schema, uc_schema, C.PRE_WINDOW, C.POST_WINDOW))
    crs = (
        spark.table(f"{catalog}.{schema}.rasters")
        .where(f"product = 's2_l2a' AND aoi_id = '{C.FIRE_AOI_ID}'")
        .select("crs")
        .first()
    )
    wkt = spark.sql(
        f"SELECT st_astext(geom) AS wkt FROM {catalog}.{schema}.aois WHERE aoi_id = '{C.FIRE_AOI_ID}'"
    ).first()
    if crs is None or wkt is None:
        raise RuntimeError(
            f"no fire scene or no fire area '{C.FIRE_AOI_ID}' in {catalog}.{schema}. Fix: run the land task and the pipeline first."
        )
    res_m = severity.read_resolution(crs["crs"], wkt["wkt"], C.BURN_RES_M)
    print(f"... burn severity of {C.FIRE_AOI_ID} read at {res_m:g} m")
    spark.sql(severity.summary_table_sql(table, catalog, schema, C.FIRE_AOI_ID, res_m))
    spark.sql(f"COMMENT ON TABLE {table} IS {_lit(severity.SUMMARY_COMMENT)}")
    for col, text in severity.SUMMARY_COLUMNS.items():
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN {col} COMMENT {_lit(text)}")
    n = spark.table(table).count()
    if n == 0:
        raise RuntimeError(
            "the burn severity chain returned no class. Fix: check that the fire has a pre and a post scene in rasters."
        )
    return n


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

    with progress.step("Genie surface", expected="under a minute", of=(1, 4)) as st:
        statements = genie_surface.genie_surface(
            spark, source=source, schema=data, uc_schema=uc, reflectance_scale=ns.reflectance_scale
        )
        names = surface_names(statements)
        print(f"... {len(names)} functions in {data}: {', '.join(names)}")
        st.rows(len(names))

    with progress.step("Burn severity summary", expected="about 10 min", of=(2, 4)) as st:
        st.rows(ensure_burn_summary(spark, ns.catalog, ns.schema, ns.uc_schema))

    with progress.step("Seed the agents", expected="about 1 min", of=(3, 4)) as st:
        comment_columns(spark, ns.catalog, ns.schema)
        client = WorkspaceClient()
        warehouse_id, warehouse_name = pick_warehouse(client, ns.warehouse_id)
        print(f"... SQL warehouse: {warehouse_name}")
        parent_path = seed_agent.default_parent_path(client)
        built = agent_spec.spec(ns.catalog, ns.schema, ns.uc_schema)
        ids = {}
        for variant in ("live", "precomputed"):
            tables, functions, text, examples = built.VARIANTS[variant]
            tables, missing = present_tables(spark, tables)
            if missing:
                raise RuntimeError(
                    f"{variant}: {', '.join(t.split('.')[-1] for t in missing)} does not exist. "
                    "Fix: run the land task and the pipeline first."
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

    with progress.step("Warm the live agent", expected="a few minutes", of=(4, 4)) as st:
        failed = 0
        for i, question in enumerate(run_questions.PREWARM, start=1):
            warm = ask(ids["live"], question)
            failed += warm["status"] != "COMPLETED"
            print(f"... warm-up {i} of {len(run_questions.PREWARM)}: {warm['status']} in {warm['seconds']} s")
        st.note(f"{len(run_questions.PREWARM) - failed} of {len(run_questions.PREWARM)} answered")
    print(f"... genie task done in {progress.format_elapsed(time.time() - t0)}")
    n_warm = len(run_questions.PREWARM)
    if failed == n_warm:
        raise RuntimeError(
            "every warm-up question failed. Fix: open the live agent and ask it one, then run the task again."
        )
    if failed:
        print(f"... {failed} of {n_warm} warm-up questions failed; the live agent is seeded and the others answered")


if __name__ == "__main__":
    main()
