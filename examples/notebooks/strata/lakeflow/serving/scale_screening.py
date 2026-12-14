"""The all-area screening of the scale tier: every lease-sized cell of the basin footprint, in one SQL statement on a warehouse.

The `scale_screening` task of the `strata_lf_scale` job. It runs `scale_screening.sql` as one `CREATE OR REPLACE TABLE` on the SQL
warehouse, timed, and then writes what the app reads:

- `scale_screening`      one row per cell (0.04 degrees a side, about 3.8 by 4.4 km, the hero lease's size): its county, the counts
                         and lengths of each asset class in it, the classes it hits, and its rank over the footprint and over AOI-S;
- `scale_screening_aoi`  one row per area: AOI-S (Loving and Ward), the footprint, and each county, summed from the cells;
- `scale_screening_run`  one row: how many areas were screened (K), over how many bytes and rows of input tables (G), in how many
                         seconds (S), the statement id and the warehouse;
- `scale_screened(aoi, n)` a SQL table function: the top `n` cells of an area (`aoi_s`, `footprint` or a county name).

Every table holds plain columns (no GEOMETRY, no FILE), so Lakehouse//RT reads them; `--rt-warehouse-id` reads them back through it as a
check. With `--lakebase-project` the two tables are synced to Lakebase (keys `cell_id` and `aoi`).

    python serving/scale_screening.py --catalog <c> --schema <s> --warehouse-id <id> [--rt-warehouse-id <id>] [--scale core]
"""

import argparse
import os
import re
import sys
import time
from pathlib import Path

SQL_NAME = "scale_screening.sql"  # beside this file, not in serving/sql: that folder holds the gold functions the serving task creates


def sql_file():
    """The screening SQL beside this module. A job task may have no `__file__`, so the bundle folders on sys.path are tried too."""
    here = globals().get("__file__")
    spots = [Path(here).resolve().parent] if here else []
    for p in [*sys.path, os.getcwd()]:
        if p:
            spots += [Path(p), Path(p) / "serving"]
    for spot in spots:
        if (spot / SQL_NAME).is_file() and (spot / "scale_screening.py").is_file():
            return spot / SQL_NAME
    raise FileNotFoundError(f"serving/{SQL_NAME} not found. Fix: deploy the bundle with its sync paths.")
STEP_DEG = 0.04
SCALES = ("hero", "core", "core_all")
CELLS, AOIS, RUN, FUNCTION = "scale_screening", "scale_screening_aoi", "scale_screening_run", "scale_screened"
# the double-brace table names of the SQL and the table each stands for: the counties of the scale job, and the pipeline's silver layers
TABLES = {
    "aoi": "scale_aoi",
    "wells": "silver_scale_wells",
    "buildings": "silver_scale_buildings",
    "infrastructure": "silver_scale_infrastructure",
    "places": "silver_scale_places",
    "pipelines": "silver_scale_pipelines",
    "roads": "silver_scale_roads",
    "leases": "silver_scale_leases",
    "surveys": "silver_scale_surveys",
}
SPATIAL = (
    "st_geomfromtext",
    "st_contains",
    "st_point",
    "st_intersects",
    "st_intersection",
    "st_length",
    "st_transform",
    "st_area",
    "st_union_agg",
    "st_astext",
)
NAME_RE = re.compile(r"\{\{([a-z0-9_]+)\}\}")
HOST_PREFIX = "h_"
# the sums of the cells that make an area's row (a count of distinct lines or leases is not additive across cells, so it is not summed)
SUMS = (
    "area_km2",
    "wells",
    "wells_active",
    "wells_permitted",
    "wells_plugged",
    "wells_tx",
    "wells_nm",
    "buildings",
    "storage_tanks",
    "places",
    "pipeline_km",
    "roads_km",
    "powerline_km",
    "blm_lease_acres",
    "glo_lease_acres",
)
RUN_DDL = (
    "areas BIGINT, areas_aoi_s BIGINT, cell_deg DOUBLE, input_tables STRING, input_bytes BIGINT, input_rows BIGINT, seconds DOUBLE, "
    "warehouse_id STRING, statement_id STRING, read_bytes BIGINT, screened_at TIMESTAMP"
)


def say(msg):
    print(msg, flush=True)


def render(fq=None, host=False, step=STEP_DEG):
    """The SELECT of the screening: product functions and `fq` tables for a warehouse, `h_*` stand-ins and bare view names for a host test."""
    text = sql_file().read_text()
    values = {"step": f"{float(step)!r}D"}  # a DOUBLE literal: a bare 0.04 is a DECIMAL in Spark SQL
    for name, table in TABLES.items():
        values[name] = table if host else f"{fq}.{table}"
    for fn in SPATIAL:
        values[fn] = HOST_PREFIX + fn if host else fn
    missing = sorted(set(NAME_RE.findall(text)) - set(values))
    if missing:
        raise KeyError(f"no value for {missing}")
    body = NAME_RE.sub(lambda m: values[m.group(1)], text)
    return "\n".join(line for line in body.splitlines() if not line.lstrip().startswith("--")).strip()


def ctas(fq, step=STEP_DEG):
    comment = (
        f"Every lease-sized cell ({step} degrees a side) of the seven-county basin footprint, screened in one statement against the silver layers of the scale tier (the silver_scale_* tables of the pipeline): "
        "wells by status and state, Overture buildings, storage tanks and places, pipeline, road and power line km, federal (BLM) and state (GLO) "
        "leases and their dissolved acres, RRC survey abstracts, the classes hit (of 8) and the rank over the footprint and over AOI-S (Loving and Ward)."
    )
    return f"CREATE OR REPLACE TABLE {fq}.{CELLS} COMMENT '{comment}' AS\n{render(fq, step=step)}"


def aoi_sql(fq):
    """The per-area rows, summed from the cells: AOI-S, the footprint and each county, each with its top cell."""
    sums = ", ".join(f"sum({c}) AS {c}" for c in SUMS)
    top = "min_by(cell_id, rank_footprint) AS top_cell, max(classes_hit) AS max_classes_hit"
    return (
        f"CREATE OR REPLACE TABLE {fq}.{AOIS} COMMENT 'The scale screening per area, summed from scale_screening: AOI-S (Loving and Ward), the footprint and each county.' AS "
        f"SELECT 'aoi_s' AS aoi, 'AOI-S: Loving and Ward' AS label, count(*) AS cells, {sums}, {top} FROM {fq}.{CELLS} WHERE in_aoi_s "
        f"UNION ALL SELECT 'footprint', 'The seven-county basin footprint', count(*), {sums}, {top} FROM {fq}.{CELLS} "
        f"UNION ALL SELECT lower(county), county || ' County, ' || first(state), count(*), {sums}, {top} FROM {fq}.{CELLS} GROUP BY county"
    )


def function_sql(fq):
    cols = (
        "cell_id STRING, county STRING, state STRING, west DOUBLE, south DOUBLE, east DOUBLE, north DOUBLE, classes_hit INT, wells BIGINT, "
        "wells_active BIGINT, wells_permitted BIGINT, buildings BIGINT, storage_tanks BIGINT, pipeline_km DOUBLE, roads_km DOUBLE, "
        "powerline_km DOUBLE, blm_leases BIGINT, glo_leases BIGINT, blm_lease_acres DOUBLE, rank INT, cell_wkt STRING"
    )
    return (
        f"CREATE OR REPLACE FUNCTION {fq}.{FUNCTION}(\n"
        "  aoi STRING DEFAULT 'aoi_s' COMMENT 'aoi_s (Loving and Ward), footprint (the seven counties) or a county name',\n"
        "  n INT DEFAULT 25 COMMENT 'How many cells, best first'\n"
        f") RETURNS TABLE ({cols})\n"
        "COMMENT 'The top n lease-sized cells of an area from the precomputed scale screening (scale_screening, made from the silver_scale_* tables of the pipeline), best first: most asset classes hit, "
        "then most active wells, then most pipeline km. Example: SELECT * FROM scale_screened(''aoi_s'', 10)'\n"
        # a parameter cannot sit in QUALIFY (UNRESOLVED_COLUMN on a warehouse): the rank is made in a subquery and filtered outside it
        "RETURN SELECT * FROM (\n"
        "  SELECT cell_id, county, state, west, south, east, north, classes_hit, wells, wells_active, wells_permitted, buildings, storage_tanks, "
        "pipeline_km, roads_km, powerline_km, blm_leases, glo_leases, blm_lease_acres, "
        "CAST(row_number() OVER (ORDER BY classes_hit DESC, wells_active DESC, pipeline_km DESC, cell_id) AS INT) AS rank, cell_wkt\n"
        f"  FROM {fq}.{CELLS}\n"
        f"  WHERE lower({FUNCTION}.aoi) = 'footprint' OR (lower({FUNCTION}.aoi) = 'aoi_s' AND in_aoi_s) OR lower(county) = lower({FUNCTION}.aoi)\n"
        f") WHERE rank <= {FUNCTION}.n"
    )


def input_sizes(sql, fq):
    """`(bytes, rows, [table])` of the input tables, from `DESCRIBE DETAIL` and `count(*)` (on the task's own Spark).

    The silver layers are materialized views of the pipeline: `DESCRIBE DETAIL` refuses a view, so their bytes are those of the Delta
    table that holds their rows (`scale_stats.table_size`). An input whose size cannot be read stops the task, with a Fix.
    """
    from scale_stats import table_size

    size = rows = 0
    names = []
    for table in TABLES.values():
        got, _, _, note = table_size(lambda st: sql.run(st)[0], fq, table)
        if got is None:
            raise RuntimeError(f"no size for {fq}.{table}: {note}. Fix: run the pipeline at scale=core (strata_lf_pipeline), then the screening.")
        n, _ = sql.run(f"SELECT count(*) AS n FROM {fq}.{table}")
        size += int(got)
        rows += int(n[0]["n"])
        names.append(table)
    return size, rows, names


def read_bytes_of(w, statement_id):
    """The bytes the statement read, from the query history (None when the history has no metrics for it yet)."""
    try:
        from databricks.sdk.service.sql import QueryFilter

        got = w.query_history.list(filter_by=QueryFilter(statement_ids=[statement_id]), include_metrics=True, max_results=1)
        for q in (got.res if hasattr(got, "res") else list(got)) or []:
            if q.metrics and q.metrics.read_bytes is not None:
                return int(q.metrics.read_bytes)
    except Exception as exc:  # noqa: BLE001 - the history is a nicety: the run row keeps a NULL
        say(f"SCREEN query history not read: {type(exc).__name__}")
    return None


class SparkSql:
    """The task's own Spark session with the `run(statement) -> (rows as dicts, ms)` of the serving task's Engine: the metadata, the area rows,
    the function and the run row go through it, so the warehouse runs the one screening statement and nothing else."""

    def __init__(self, spark):
        self.spark = spark

    def run(self, statement):
        t0 = time.perf_counter()
        rows = [r.asDict() for r in self.spark.sql(statement).collect()]
        return rows, (time.perf_counter() - t0) * 1000


class Timed:
    """A warehouse statement that keeps its statement id (the serving task's Engine returns rows and milliseconds only)."""

    def __init__(self, w, warehouse_id):
        self.w, self.warehouse_id = w, warehouse_id

    def run(self, statement, limit_s=1800):
        body = {"statement": statement, "warehouse_id": self.warehouse_id, "disposition": "INLINE", "format": "JSON_ARRAY", "wait_timeout": "50s",
                "on_wait_timeout": "CONTINUE"}  # fmt: skip
        t0 = time.perf_counter()
        r = self.w.api_client.do("POST", "/api/2.0/sql/statements", body=body)
        sid = r.get("statement_id")
        said = 0.0
        while r["status"]["state"] in ("PENDING", "RUNNING"):
            if time.perf_counter() - said > 30:
                say(f"... screening statement {sid}: {r['status']['state']} after {time.perf_counter() - t0:.0f}s")
                said = time.perf_counter()
            if time.perf_counter() - t0 > limit_s:
                self.w.api_client.do("POST", f"/api/2.0/sql/statements/{sid}/cancel")
                raise RuntimeError(f"the screening still runs after {limit_s}s on {self.warehouse_id}. Fix: size the warehouse up.")
            time.sleep(1.0)
            r = self.w.api_client.do("GET", f"/api/2.0/sql/statements/{sid}")
        seconds = time.perf_counter() - t0
        if r["status"]["state"] != "SUCCEEDED":
            err = (r["status"].get("error") or {}).get("message", r["status"]["state"])
            raise RuntimeError(f"the screening failed on {self.warehouse_id}: {err}")
        return sid, seconds


def screen(w, sql, fq, warehouse_id, rt=None, step=STEP_DEG):
    """Run the screening and write the four objects. Returns the run row (a dict)."""
    from datetime import datetime, timezone

    say(f"SCREEN measuring the input tables of {fq}")
    size, rows, names = input_sizes(sql, fq)
    say(f"SCREEN inputs: {len(names)} tables, {size / 1e9:.2f} GB, {rows:,} rows: {', '.join(names)}")
    sid, seconds = Timed(w, warehouse_id).run(ctas(fq, step))
    n, _ = sql.run(f"SELECT count(*) AS n, count_if(in_aoi_s) AS s FROM {fq}.{CELLS}")
    k, k_s = int(n[0]["n"]), int(n[0]["s"])
    if k == 0:
        raise RuntimeError(f"{fq}.{CELLS} has no cell. Fix: check scale_aoi (the scale_aoi task) and the silver_scale_* tables (the pipeline at scale=core).")
    say(f"SCREENED {k:,} areas ({k_s:,} in AOI-S) over {size / 1e9:.1f} GB in {seconds:.1f} s (statement {sid})")
    sql.run(aoi_sql(fq))
    sql.run(function_sql(fq))
    say("SCREEN area rows and the function written; reading the statement's metrics")
    read = read_bytes_of(w, sid)
    row = {
        "areas": k, "areas_aoi_s": k_s, "cell_deg": float(step), "input_tables": ",".join(names), "input_bytes": size, "input_rows": rows,
        "seconds": round(seconds, 2), "warehouse_id": warehouse_id, "statement_id": sid, "read_bytes": read, "screened_at": datetime.now(timezone.utc),
    }  # fmt: skip
    values = ", ".join(_lit(row[c.split()[0]]) for c in RUN_DDL.split(", "))
    cols = ", ".join(f"{_lit_cast(c)}" for c in RUN_DDL.split(", "))
    sql.run(f"CREATE OR REPLACE TABLE {fq}.{RUN} COMMENT 'The last scale screening run: K areas over G bytes of input tables in S seconds.' AS "
            f"SELECT {cols} FROM VALUES ({values}) AS v({', '.join(c.split()[0] for c in RUN_DDL.split(', '))})")  # fmt: skip
    for r in sql.run(f"SELECT aoi, cells, wells, wells_active, buildings, storage_tanks, pipeline_km, roads_km, blm_lease_acres, top_cell FROM {fq}.{AOIS} ORDER BY cells DESC")[0]:
        say(f"AOI {r['aoi']:<10} {r['cells']:>6} cells  wells {r['wells']}  active {r['wells_active']}  buildings {r['buildings']}  tanks {r['storage_tanks']}  "
            f"pipeline_km {float(r['pipeline_km']):.0f}  roads_km {float(r['roads_km']):.0f}  blm_acres {float(r['blm_lease_acres']):.0f}  top {r['top_cell']}")  # fmt: skip
    top, ms = sql.run(f"SELECT * FROM {fq}.{FUNCTION}('aoi_s', 5)")
    say(f"FUNCTION {FUNCTION}('aoi_s', 5): {len(top)} rows in {ms:.0f} ms; best {top[0]['cell_id'] if top else None}")
    if rt is not None:
        say("SCREEN reading the tables back on Lakehouse//RT")
        for table in (CELLS, AOIS, RUN):
            got, ms = rt.run(f"SELECT * FROM {fq}.{table} LIMIT 5")
            if not got:
                raise RuntimeError(f"RT read {fq}.{table}: no rows")
            say(f"RT {table}: {len(got)} rows in {ms:.0f} ms")
    return row


def _lit(v):
    if v is None:
        return "NULL"
    if isinstance(v, (int, float)):
        return repr(v)
    if hasattr(v, "isoformat"):
        return f"TIMESTAMP'{v.strftime('%Y-%m-%d %H:%M:%S')}'"
    return "'" + str(v).replace("'", "''") + "'"


def _lit_cast(col_ddl):
    name, kind = col_ddl.split()
    return f"CAST({name} AS {kind}) AS {name}"


def lakebase_sync(w, ns, c, log=say):
    """Sync `scale_screening` and `scale_screening_aoi` to Lakebase through the serving task's `Lakebase` (one snapshot pipeline)."""
    from types import SimpleNamespace

    import _serving
    from serving_task import Lakebase

    S = SimpleNamespace(
        LAKEBASE_SOURCES={f"{CELLS}_sync": {"source": CELLS, "key": "cell_id"}, f"{AOIS}_sync": {"source": AOIS, "key": "aoi"}},
        schema_fq=_serving.schema_fq,
    )
    lb = Lakebase(w, ns.lakebase_project, ns.lakebase_branch, ns.lakebase_database, _serving.lakebase_catalog_name(c, ns.lakebase_catalog), log=log, schema=getattr(ns, "lakebase_schema", ""))
    lb.require_project()
    lb.resolve()
    lb.ensure_catalog()
    try:
        lb.ensure_synced(S, c)
    except Exception as exc:  # noqa: BLE001 - a new synced table starts its pipeline's first update itself: wait for that one
        if "already exists" not in str(exc) and type(exc).__name__ != "ResourceConflict":
            raise
        log(f"LAKEBASE an update of the sync pipeline is already running ({type(exc).__name__}): waiting for the tables to be online")
        wait_online(lb, S.LAKEBASE_SOURCES, log=log)
    return lb


def wait_online(lb, names, timeout_s=1200, poll_s=15, log=say, clock=time.monotonic, sleep=time.sleep):
    """Wait until every synced table of `names` is ONLINE; a FAILED one, or the time limit, raises with a Fix."""
    t0 = clock()
    restarted = set()
    while True:
        statuses = {n: lb.synced_table(n).status for n in names}
        states = {n: str(st.detailed_state) for n, st in statuses.items()}
        # a table added while the pipeline's first update ran is not in that update: it stays OFFLINE until one more update starts
        for n, st in statuses.items():
            pid = getattr(st, "pipeline_id", None)
            if "OFFLINE" in states[n] and "FAILED" not in states[n] and pid and pid not in restarted and hasattr(lb, "w"):
                lb.w.pipelines.start_update(pid)
                restarted.add(pid)
                log(f"LAKEBASE {n} is OFFLINE with its pipeline idle: started an update of pipeline {pid}")
        if all("ONLINE" in v for v in states.values()):
            log(f"LAKEBASE online in {clock() - t0:.0f}s: {', '.join(names)}")
            return states
        bad = {n: v for n, v in states.items() if "FAILED" in v}
        if bad:
            raise RuntimeError(f"synced tables failed: {bad}. Fix: read the message of the table in Catalog Explorer.")
        if clock() - t0 > timeout_s:
            raise RuntimeError(f"synced tables not online after {timeout_s}s: {states}. Fix: open the sync pipeline's update.")
        sleep(poll_s)


def _add_bundle_dirs():
    here = globals().get("__file__")
    spots = [Path(here).resolve().parent.parent] if here else []
    for p in [*sys.path, os.getcwd()]:
        if p:
            spots += [Path(p), Path(p).parent]
    for spot in spots:
        if (spot / "serving" / "_gold.py").is_file():
            for d in (spot, spot / "serving", spot / "transformations"):
                if str(d) not in sys.path:
                    sys.path.insert(0, str(d))
            return
    raise ImportError("serving/_gold.py not found. Fix: deploy the bundle with its sync paths.")


def parse_args(argv=None):
    _add_bundle_dirs()
    import _config

    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    _config.add_cfg_args(ap)
    ap.add_argument("--scale", default="hero", help=f"the tier: {', '.join(SCALES)}; hero does nothing")
    ap.add_argument("--warehouse-id", default="", help="the SQL warehouse that runs the screening")
    ap.add_argument("--rt-warehouse-id", default="", help="a Lakehouse//RT warehouse: read the tables back through it, as a check")
    for name in ("lakebase-project", "lakebase-branch", "lakebase-database", "lakebase-catalog", "lakebase-schema"):
        ap.add_argument(f"--{name}", default="")
    return ap.parse_args(argv)


def main(argv=None):
    ns = parse_args(argv)
    if ns.scale not in SCALES:
        raise SystemExit(f"unknown scale {ns.scale!r}. Fix: use one of {', '.join(SCALES)}.")
    if ns.scale == "hero":
        say("scale=hero: the scale screening adds nothing. Fix: set the bundle variable scale to core to run it.")
        return 0
    if not ns.warehouse_id:
        raise SystemExit("the screening runs on a SQL warehouse. Fix: set the bundle variable warehouse_id.")
    import _config
    from databricks.sdk import WorkspaceClient
    from serving_task import Engine

    c = _config.cfg_from_args(ns)
    fq = f"{c['catalog']}.{c['schema']}"
    from pyspark.sql import SparkSession

    w = WorkspaceClient()
    rt = Engine(w, ns.rt_warehouse_id, realtime=True) if ns.rt_warehouse_id else None
    screen(w, SparkSql(SparkSession.builder.getOrCreate()), fq, ns.warehouse_id, rt=rt)
    if ns.lakebase_project:
        say(f"SCREEN syncing {CELLS} and {AOIS} to Lakebase project {ns.lakebase_project}")
        lakebase_sync(w, ns, c)
        say("SCREEN Lakebase sync done")
    return 0


if __name__ == "__main__":
    # A Serverless task runs under IPython, where sys.exit(0) raises SystemExit and fails the task: exit only on failure.
    _rc = main()
    if _rc:
        sys.exit(_rc)
