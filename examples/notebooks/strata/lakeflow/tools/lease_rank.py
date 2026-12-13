"""Rank the lease-sized boxes of a search window for Lease B: steep ground and an active field in one box.

Run it against a SQL warehouse (the workspace comes from the usual Databricks environment or `--profile`):

    python tools/lease_rank.py --warehouse-id <id> --catalog <catalog> --schema <schema> [--gbx-schema <catalog.schema>] [--top 10]

`lease_rank.sql` holds the query. The default window is AOI-S (Loving and Ward counties, where the 1 m terrain is). A box needs at
least `--min-steep-acres` of ground on a 10% grade (50) and 10 active wells to be listed. The query reads the 10 m slope of every 0.02
degree bin of the window through the GeoBrix functions, so it takes several minutes on a small warehouse.

Lease B was chosen with it: of the boxes inside AOI-S, the Pecos River breaks (Loving County, and Reeves across the river) at -103.86 31.88 have the most
steep ground and active wells together.
"""

import argparse
import os

HERE = os.path.dirname(os.path.abspath(__file__))
SQL_FILE = os.path.join(HERE, "lease_rank.sql")
# AOI-S, aligned so that the 0.02 degree bins of the query fall on the edges of the chosen lease (-103.86 31.88).
AOI_S = (-104.06, 31.26, -102.68, 32.08)
COLUMNS = (
    "west", "south", "east", "north", "in_aoi_s", "steep_acres_10m", "steepest_bin_acres", "wells_active", "wells_permitted",
    "wells", "tanks", "pipelines", "pipeline_km", "roads_km", "classes_hit",
)  # fmt: skip


def parameters(window, min_steep_acres=50.0):
    """The named parameters of `lease_rank.sql` (all DOUBLE) for a search window `(west, south, east, north)`."""
    p = dict(zip(("west", "south", "east", "north"), window))
    p["min_steep_acres"] = min_steep_acres
    return p


def statement(gbx_schema):
    """The text of the query, with the GeoBrix function schema (`catalog.schema`) filled in."""
    with open(SQL_FILE) as f:
        text = f.read()
    return text.replace("{{gbx}}", ".".join(f"`{part}`" for part in gbx_schema.split(".")) + ".")


def run(warehouse_id, window, catalog, schema, gbx_schema=None, min_steep_acres=50.0, profile=None):
    """The ranked rows as dicts, best box first."""
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.sql import StatementParameterListItem, StatementState

    w = WorkspaceClient(profile=profile) if profile else WorkspaceClient()
    params = [StatementParameterListItem(name=k, value=str(v), type="DOUBLE") for k, v in parameters(window, min_steep_acres).items()]
    r = w.statement_execution.execute_statement(
        statement=statement(gbx_schema or f"{catalog}.{schema}_gbx"),
        warehouse_id=warehouse_id,
        catalog=catalog,
        schema=schema,
        parameters=params,
        wait_timeout="50s",
    )
    while r.status.state in (StatementState.PENDING, StatementState.RUNNING):
        r = w.statement_execution.get_statement(r.statement_id)
    if r.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(f"lease_rank failed: {r.status.error}")
    names = [c.name for c in r.manifest.schema.columns]
    return [dict(zip(names, row)) for row in (r.result.data_array or [])]


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--warehouse-id", required=True)
    ap.add_argument("--catalog", default="geospatial_docs")
    ap.add_argument("--schema", default="strata")
    ap.add_argument("--gbx-schema", default=None, help="catalog.schema of the GeoBrix UC functions (default <catalog>.<schema>_gbx)")
    ap.add_argument("--profile", default=None)
    ap.add_argument("--window", nargs=4, type=float, metavar=("W", "S", "E", "N"), default=AOI_S)
    ap.add_argument("--min-steep-acres", type=float, default=50.0)
    ap.add_argument("--top", type=int, default=10)
    a = ap.parse_args(argv)
    rows = run(a.warehouse_id, tuple(a.window), a.catalog, a.schema, a.gbx_schema, a.min_steep_acres, a.profile)
    print("\t".join(COLUMNS))
    for r in rows[: a.top]:
        print("\t".join(str(r.get(c)) for c in COLUMNS))


if __name__ == "__main__":
    main()
