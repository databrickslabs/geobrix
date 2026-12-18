"""Rank the lease-sized boxes of a search window by the Strata asset classes they hit: the data picks the hero lease.

Run it against a SQL warehouse (the workspace comes from the usual Databricks environment or `--profile`):

    python tools/lease_candidates.py --warehouse-id <id> --catalog <catalog> --schema <schema> [--window W S E N] [--top 15]

`lease_candidates.sql` holds the query. The default window is the staged imagery window (`NAIP_BBOX`), so a box that is `in_naip`
needs no new imagery. A wider `--window` shows the nearest boxes that hit more classes, and `in_naip` says which of them need it.

The hero lease was chosen with it. In the first imagery window (`-103.70 31.935 -103.59 32.025`) no box reaches a pipeline or a
gauge: four classes at most. The nearest boxes that hit all six are at -103.85 on the state line, where a gas pipeline runs north
to south through the middle of the box. The hero is the 0.04 degree box centred on both, and the imagery window moved with it.
"""

import argparse
import os

HERE = os.path.dirname(os.path.abspath(__file__))
# The staged imagery window of `land/sources.py` (`NAIP_BBOX`; a test pins them equal). Not imported: that module needs the GeoBrix wheel.
NAIP_BBOX = (-103.895, 31.955, -103.785, 32.045)
SQL_FILE = os.path.join(HERE, "lease_candidates.sql")
COLUMNS = (
    "side", "west", "south", "east", "north", "in_naip", "classes_hit", "wells_tx", "wells_nm",
    "pipelines", "pipeline_km", "federal_acres", "federal_pct", "watersheds", "gauges", "new_pads",
)  # fmt: skip


def parameters(window, step=0.005, naip=NAIP_BBOX):
    """The named parameters of `lease_candidates.sql` (all DOUBLE) for a search window `(west, south, east, north)`."""
    names = ("west", "south", "east", "north")
    p = dict(zip(names, window))
    p["step"] = step
    p.update({f"naip_{k}": v for k, v in zip(names, naip)})
    return p


def run(warehouse_id, window, catalog, schema, step=0.005, profile=None):
    """The ranked rows as dicts, best box first."""
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.sql import StatementParameterListItem, StatementState

    w = WorkspaceClient(profile=profile) if profile else WorkspaceClient()
    params = [StatementParameterListItem(name=k, value=str(v), type="DOUBLE") for k, v in parameters(window, step).items()]
    with open(SQL_FILE) as f:
        statement = f.read()
    r = w.statement_execution.execute_statement(
        statement=statement, warehouse_id=warehouse_id, catalog=catalog, schema=schema, parameters=params, wait_timeout="50s"
    )
    while r.status.state in (StatementState.PENDING, StatementState.RUNNING):
        r = w.statement_execution.get_statement(r.statement_id)
    if r.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(f"lease_candidates failed: {r.status.error}")
    names = [c.name for c in r.manifest.schema.columns]
    return [dict(zip(names, row)) for row in (r.result.data_array or [])]


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--warehouse-id", required=True)
    ap.add_argument("--catalog", default="geospatial_docs")
    ap.add_argument("--schema", default="strata")
    ap.add_argument("--profile", default=None)
    ap.add_argument("--window", nargs=4, type=float, metavar=("W", "S", "E", "N"), default=NAIP_BBOX)
    ap.add_argument("--step", type=float, default=0.005)
    ap.add_argument("--top", type=int, default=15)
    a = ap.parse_args(argv)
    rows = run(a.warehouse_id, tuple(a.window), a.catalog, a.schema, a.step, a.profile)
    print("\t".join(COLUMNS))
    for r in rows[: a.top]:
        print("\t".join(str(r.get(c)) for c in COLUMNS))


if __name__ == "__main__":
    main()
