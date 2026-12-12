"""How big Strata's data is, measured and kept in tables the app reads: the `scale_stats` task of the strata_lf job.

Steps (`--steps`, default both):

1. `stats`  `scale_stats` (one row for each governed object the demo uses: a table, a Volume folder or file, a tile archive) and
            `scale_summary` (the totals for each act and asset class). Both are rewritten whole on every run, so a run
            is idempotent, and both hold plain columns (strings, bigints, a timestamp), so Lakehouse//RT can read them.
2. `runs`   `bigger_runs`: the longest successful run of each task, with the bytes and rows it read (the inputs as measured now),
            its seconds, and its DBUs and cost where `system.billing.usage` can be read. The table keeps the biggest run it has
            ever seen for a task: a run that was deleted, or a job that was removed, stays in the table.

Where each number comes from:

- Delta tables: `DESCRIBE DETAIL` for `sizeInBytes` and `numFiles`; the rows are `count(*)`, which Delta answers from its file
  statistics without reading a data file (the cheaper of the two, and the only one that also works on a materialized view).
  `DESCRIBE DETAIL` refuses a materialized view, so its bytes are NULL and `note` says so; its rows are still counted.
- Raw Volume folders: the land inventory's bytes for each source (the sum the land task checked), and a walk for the files.
- Everything else on the Volume (cogs, tile archives, the replay file, the scale landing folders): a walk. A PMTiles archive
  also gives its addressed tile count, read from the 127-byte header.

    python serving/scale_stats.py --catalog <c> --schema <s> [--steps stats,runs] [--rt-warehouse-id <id>]
"""

import argparse
import os
import re
import struct
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from itertools import islice
from pathlib import Path

STEPS = ("stats", "runs")
JOBS = ("strata_lf_job", "strata_lf_scale", "strata_change_scratch")
ACTS = ("basin", "registration", "raster", "telemetry", "engines", "agent")

STATS_TABLE, SUMMARY_TABLE, RUNS_TABLE = "scale_stats", "scale_summary", "bigger_runs"
STATS_DDL = (
    "act STRING, asset_class STRING, object STRING, kind STRING, bytes BIGINT, rows BIGINT, files BIGINT, tiles BIGINT, "
    "source STRING, note STRING, measured_at TIMESTAMP"
)
SUMMARY_DDL = "act STRING, asset_class STRING, objects BIGINT, bytes BIGINT, rows BIGINT, files BIGINT, bytes_unknown BIGINT, measured_at TIMESTAMP"
RUNS_DDL = (
    "step STRING, job STRING, run_id BIGINT, scale STRING, started_at TIMESTAMP, seconds DOUBLE, input_bytes BIGINT, input_rows BIGINT, "
    "input_objects BIGINT, dbus DOUBLE, cost_usd DOUBLE, cost_note STRING, measured_at TIMESTAMP"
)
COMMENTS = {
    STATS_TABLE: (
        "The size of every governed object the Strata demo uses: Delta tables, Volume folders and files, and tile archives. One row per object; "
        "an object that more than one act shows has its acts in `act` as a comma list. Rewritten whole by the scale_stats task.",
        {
            "act": "The acts that show the object, comma list: basin, registration, raster, telemetry, engines, agent",
            "asset_class": "vector, raster, telemetry, tiles or serving",
            "object": "A table name, or a path under the Volume (raw/<source>, cogs/<file>, tiles/<archive>)",
            "kind": "table, volume or archive",
            "bytes": "Size in bytes; NULL where the source does not expose it (a materialized view)",
            "rows": "Rows of a table",
            "files": "Files of a Volume folder, 1 for a file or an archive, the data files of a Delta table",
            "tiles": "Addressed tiles of a PMTiles archive",
            "source": "How it was measured: describe_detail, inventory, volume_walk or pmtiles_header",
            "note": "What a NULL means, or a difference between two ways of measuring",
            "measured_at": "When the task measured it (UTC)",
        },
    ),
    SUMMARY_TABLE: (
        "The totals of scale_stats for each act and asset class, and for all of an act (asset_class all) and of the demo (act all). "
        "An object shown by two acts counts in both; the act all rows count each object once.",
        {
            "act": "An act id, or all",
            "asset_class": "vector, raster, telemetry, tiles, serving, or all",
            "objects": "Objects counted",
            "bytes": "Bytes of the objects whose size is known",
            "rows": "Rows of the tables",
            "files": "Files of the Volume folders and archives",
            "bytes_unknown": "Objects whose size is not known (not in bytes)",
            "measured_at": "When the task measured it (UTC)",
        },
    ),
    RUNS_TABLE: (
        "The longest successful run of each task of the strata_lf jobs: the data it read (as measured now), its seconds, and its DBUs and cost "
        "where system.billing.usage can be read. Keeps the biggest run ever seen for a task.",
        {
            "step": "The task key",
            "job": "The job it ran in",
            "run_id": "The job run id",
            "scale": "The job's strata_scale tag, or hero",
            "started_at": "When the run started (UTC)",
            "seconds": "The task's own execution time in seconds",
            "input_bytes": "Bytes of the objects the task reads, as scale_stats measured them now",
            "input_rows": "Rows of the tables the task reads, as measured now",
            "input_objects": "How many objects those are",
            "dbus": "DBUs the run billed; NULL when not readable or not attributable",
            "cost_usd": "DBUs at the list price; NULL when dbus is NULL",
            "cost_note": "Why dbus or cost_usd is NULL, or what they cover",
            "measured_at": "When the task measured it (UTC)",
        },
    ),
}


def say(msg):
    print(msg, flush=True)


# --- which act and asset class each object belongs to -----------------------------------------------------------------------

# (table name pattern, acts, asset class); the first that matches wins. A table no rule names is a serving table of the engines act.
TABLE_RULES = (
    (r"^(telemetry|gauges_latest)", ("telemetry",), "telemetry"),
    (r"^(tiles|tile_stats)", ("raster", "engines"), "tiles"),
    (r"^(rasters|aoi_raster|aoi_products|viewshed|isobands|contours|change_)", ("raster",), "raster"),
    (r"^(engine_latency|genie_answers|verify_report|inventory|scale_|bigger_runs)", ("engines", "agent"), "serving"),
    (r"^(monster_|lod_)", ("registration",), "vector"),
    (r"^(bronze_|silver_|wells|assets|federal_land|aoi_watersheds)", ("basin", "registration"), "vector"),
)
# the raw sources a land task stages, by asset class
RAW_VECTOR = ("padus_nm", "wbd_pecos", "wells_tx", "wells_nm", "pipelines", "overture_roads", "rrc_wellbore", "rrc_p5", "rrc_permits")
RAW_RASTER = ("naip", "naip_aoi", "naip_change", "dem", "nlcd")
RAW_TELEMETRY = ("usgs_water",)
# a table that is not worth a row: scratch, a pipeline's own event tables, a view of another table
SKIP_TABLE = re.compile(r"^(_|__materialization|scale_stats$|scale_summary$|bigger_runs$)|(_file_events|_file_versions|_current|_bad_records)$")


def classify_table(name):
    """`(acts, asset_class)` of a table by its name."""
    for pattern, acts, cls in TABLE_RULES:
        if re.match(pattern, name):
            return acts, cls
    return ("engines",), "serving"


def classify_path(rel):
    """`(acts, asset_class, kind)` of a Volume path relative to the Volume root: `raw/<source>`, `raw/scale/<x>`, `cogs/<f>`, `tiles/<f>`, `replay`."""
    parts = rel.split("/")
    top = parts[0]
    if top == "tiles":
        name = parts[-1].removesuffix(".pmtiles")
        acts = ("basin", "engines") if name.startswith("vector") else ("raster", "engines")
        return acts, "tiles", "archive"
    if top == "cogs":
        return ("raster",), "raster", "volume"
    if top == "replay":
        return ("telemetry",), "telemetry", "volume"
    if top == "raw":
        if len(parts) > 2 and parts[1] == "scale":
            what = parts[2]
            if what in ("naip", "dem1m"):
                return ("raster",), "raster", "volume"
            return ("basin", "registration"), "vector", "volume"
        src = parts[1] if len(parts) > 1 else ""
        if src in RAW_RASTER:
            return ("raster",), "raster", "volume"
        if src in RAW_TELEMETRY:
            return ("telemetry",), "telemetry", "volume"
        return ("basin", "registration"), "vector", "volume"
    return ("engines",), "serving", "volume"


# --- measuring ----------------------------------------------------------------------------------------------------------


def _retry(fn, tries=10, wait=3.0):
    """A Volume read can fail for a moment after a write (eventual consistency): try again."""
    for attempt in range(tries):
        try:
            return fn()
        except OSError:
            if attempt == tries - 1:
                raise
            time.sleep(wait)


def walk_stats(path):
    """`(bytes, files)` under a folder, or `(size, 1)` for a file. A manifest or scratch folder (`_gbx_manifest`, `.gbx_scratch`, `.tmp`) is not data."""
    if os.path.isfile(path):
        return os.path.getsize(path), 1
    total = files = 0
    for root, dirs, names in os.walk(path):
        dirs[:] = [d for d in dirs if not d.startswith((".", "_gbx_manifest"))]
        for n in names:
            if n.startswith("_gbx_manifest"):
                continue
            total += os.path.getsize(os.path.join(root, n))
            files += 1
    return total, files


def pmtiles_tiles(path):
    """The addressed tile count in a PMTiles v3 header (127 bytes: 7 of magic, 1 of version, then little-endian uint64 fields), or None."""
    with open(path, "rb") as fh:
        head = fh.read(127)
    if len(head) < 127 or head[:7] != b"PMTiles" or head[7] != 3:
        return None
    return struct.unpack_from("<Q", head, 72)[0]


def table_names(spark, fq):
    """`[(name, table_type)]` of the tables of a schema that are worth a row."""
    rows = spark.sql(f"SELECT table_name, table_type FROM {fq.split('.')[0]}.information_schema.tables WHERE table_schema = '{fq.split('.')[1]}' ORDER BY 1").collect()
    return [(r["table_name"], r["table_type"]) for r in rows if r["table_type"] != "VIEW" and not SKIP_TABLE.search(r["table_name"])]


def measure_table(spark, fq, name):
    """`(bytes, rows, files, source, note)` of one table. Bytes come from `DESCRIBE DETAIL`, rows from `count(*)`."""
    full = f"{fq}.`{name}`"
    size = nfiles = None
    source, note = "describe_detail", None
    try:
        d = spark.sql(f"DESCRIBE DETAIL {full}").collect()[0]
        size, nfiles = d["sizeInBytes"], d["numFiles"]
    except Exception as exc:  # noqa: BLE001 - a materialized view is refused: the row still counts
        text = str(exc)
        source = "count"
        note = "bytes not exposed: DESCRIBE DETAIL refuses a materialized view" if "is a view" in text or "EXPECT_TABLE_NOT_VIEW" in text else f"DESCRIBE DETAIL failed: {text[:160]}"
    n = spark.sql(f"SELECT count(*) AS n FROM {full}").collect()[0]["n"]
    return size, n, nfiles, source, note


def table_rows(spark, fq, now, workers=8):
    """The `scale_stats` rows of the schema's tables."""
    names = table_names(spark, fq)

    def one(item):
        name, _ = item
        try:
            return name, measure_table(spark, fq, name)
        except Exception as exc:  # noqa: BLE001 - a table that cannot be read is a row with a note, not a stop
            return name, (None, None, None, "error", f"{type(exc).__name__}: {str(exc)[:160]}")

    with ThreadPoolExecutor(workers) as pool:
        got = list(pool.map(one, names))
    out = []
    for name, (size, n, nfiles, source, note) in got:
        acts, cls = classify_table(name)
        out.append(row(acts, cls, name, "table", size, n, nfiles, None, source, note, now))
    return out


def row(acts, cls, obj, kind, size, rows_, files, tiles, source, note, now):
    return {
        "act": ",".join(acts),
        "asset_class": cls,
        "object": obj,
        "kind": kind,
        "bytes": None if size is None else int(size),
        "rows": None if rows_ is None else int(rows_),
        "files": None if files is None else int(files),
        "tiles": None if tiles is None else int(tiles),
        "source": source,
        "note": note,
        "measured_at": now,
    }


def inventory_bytes(spark, fq):
    """`{source: bytes}` from the land inventory (fresh or stale copies), or `{}` when there is none."""
    try:
        rows = spark.table(f"{fq}.inventory").where("status IN ('fresh', 'stale')").select("source", "bytes").collect()
    except Exception:  # noqa: BLE001 - a missing inventory leaves the walk to measure
        return {}
    return {r["source"]: r["bytes"] for r in rows if r["bytes"] is not None}


def _children(path):
    return sorted(e for e in os.listdir(path) if not e.startswith((".", "_")))


def volume_rows(root, inv, now):
    """The `scale_stats` rows of the Volume: `raw/<source>` (a source of the land inventory takes its bytes), `raw/scale/<folder>`, `cogs/*`, `tiles/*.pmtiles`, `replay`."""
    out = []

    def add(rel, size_override=None, source="volume_walk"):
        path = os.path.join(root, rel)
        size, files = _retry(lambda: walk_stats(path))
        note = None
        if size_override is not None:
            if size_override != size:
                note = f"the inventory says {size_override} bytes, the folder holds {size}"
            size, source = size_override, "inventory"
        acts, cls, kind = classify_path(rel)
        tiles = None
        if kind == "archive" and rel.endswith(".pmtiles"):
            tiles, source = _retry(lambda: pmtiles_tiles(path)), "pmtiles_header"
        out.append(row(acts, cls, rel, kind, size, None, files, tiles, source, note, now))

    raw = os.path.join(root, "raw")
    if os.path.isdir(raw):
        for src in _children(raw):
            if src == "scale":
                for sub in _children(os.path.join(raw, "scale")):
                    add(f"raw/scale/{sub}")
            else:
                add(f"raw/{src}", inv.get(src))
    for top, keep in (("cogs", None), ("tiles", (".pmtiles",))):
        folder = os.path.join(root, top)
        if os.path.isdir(folder):
            for name in _children(folder):
                if keep is None or name.endswith(keep):
                    add(f"{top}/{name}")
    if os.path.isdir(os.path.join(root, "replay")):
        add("replay")
    return out


def summarize(stats, now):
    """The `scale_summary` rows: each act and asset class, each act in all, and the whole demo."""
    buckets = {}

    def put(act, cls, r):
        b = buckets.setdefault((act, cls), {"objects": 0, "bytes": 0, "rows": 0, "files": 0, "bytes_unknown": 0})
        b["objects"] += 1
        if r["bytes"] is None:
            b["bytes_unknown"] += 1
        else:
            b["bytes"] += r["bytes"]
        b["rows"] += r["rows"] or 0
        b["files"] += r["files"] or 0

    for r in stats:
        for act in r["act"].split(","):
            put(act, r["asset_class"], r)
            put(act, "all", r)
        put("all", r["asset_class"], r)
        put("all", "all", r)
    order = {a: i for i, a in enumerate((*ACTS, "all"))}
    return [
        {"act": act, "asset_class": cls, **b, "measured_at": now}
        for (act, cls), b in sorted(buckets.items(), key=lambda kv: (order.get(kv[0][0], 99), kv[0][1] == "all", kv[0][1]))
    ]


def _q(text):
    return text.replace("\\", "\\\\").replace("'", "''")


def write_table(spark, fq, name, rows, ddl):
    """Write `rows` (dicts) as the whole table `name`: every run replaces it, so it is idempotent. Plain columns, a comment on each."""
    cols = [c.split()[0] for c in ddl.split(", ")]
    from pyspark.sql import Row

    frame = spark.createDataFrame([Row(**{c: r.get(c) for c in cols}) for r in rows], ddl)
    full = f"{fq}.{name}"
    frame.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(full)
    table_comment, column_comments = COMMENTS[name]
    spark.sql(f"COMMENT ON TABLE {full} IS '{_q(table_comment)}'")
    for col, text in column_comments.items():
        spark.sql(f"ALTER TABLE {full} ALTER COLUMN `{col}` COMMENT '{_q(text)}'")
    say(f"WROTE {full}: {len(rows)} rows")


# --- bigger runs ---------------------------------------------------------------------------------------------------------

# the objects each task reads, by `scale_stats` object name (a prefix with a trailing slash covers a folder tree, a bare name is a table pattern)
STEP_INPUTS = {
    "land": ("sources",),
    "bronze": tuple(f"raw/{src}" for src in RAW_VECTOR),
    "pipeline": ("bronze_",),
    "tiles": ("silver_", "lod_", "monster_"),
    "raster_tiles": ("raw/dem", "raw/nlcd", "raw/naip"),
    "terrain_tiles": ("cogs/dem", "raw/naip", "raw/dem"),
    "change": ("raw/naip_change", "raw/naip", "wells"),
    "replay_fixture": ("raw/usgs_water",),
    "serving": ("wells", "silver_", "tiles_", "rasters", "gauges_latest", "telemetry"),
    "genie": ("wells", "silver_", "assets", "tiles_"),
    "scale_naip": ("raw/scale/naip",),
    "scale_dem": ("raw/scale/dem1m",),
    "scale_vectors": ("raw/scale/vectors",),
    "scale_rasters": ("raw/scale/naip", "raw/scale/dem1m"),
    "scale_stats": ("tiles/", "cogs/", "raw/"),
}


def known_step(step):
    """Whether a task key is one of the jobs' current tasks (a probe task of an earlier job version has no row)."""
    return re.sub(r"_p\d+$", "", step) in STEP_INPUTS or step in ("verify", "telemetry_setup")


def step_inputs(step, stats):
    """`(bytes, rows, objects)` of the objects a task reads, from the `scale_stats` rows."""
    key = re.sub(r"_p\d+$", "", step)
    wanted = STEP_INPUTS.get(key, ())
    if wanted == ("sources",):
        wanted = tuple(f"raw/{s}" for s in (*RAW_VECTOR, *RAW_RASTER, *RAW_TELEMETRY))
    got = [r for r in stats if any(r["object"].startswith(w) for w in wanted)]
    return sum(r["bytes"] or 0 for r in got), sum(r["rows"] or 0 for r in got), len(got)


def candidate_runs(w, job_names=JOBS, limit=200):
    """`[{step, job, run_id, scale, started_at, seconds, tasks}]`: every successful task run of the jobs, one dict for each.

    `tasks` is how many tasks of the run actually ran (not DISABLED), so a caller knows whether the run's bill is one task's.
    """
    out = []
    for name in job_names:
        for job in w.jobs.list(name=name):
            tags = (job.settings.tags or {}) if job.settings else {}
            scale = tags.get("strata_scale") or "hero"
            for run in islice(w.jobs.list_runs(job_id=job.job_id, expand_tasks=True, completed_only=True, limit=25), limit):
                ran = [t for t in (run.tasks or []) if _result(t) not in ("DISABLED", "EXCLUDED", None)]
                for t in ran:
                    if _result(t) != "SUCCESS" or not t.execution_duration:
                        continue
                    out.append(
                        {
                            "step": t.task_key,
                            "job": name,
                            "run_id": run.run_id,
                            "scale": scale,
                            "started_at": datetime.fromtimestamp((run.start_time or 0) / 1000, tz=timezone.utc),
                            "seconds": t.execution_duration / 1000.0,
                            "tasks": len(ran),
                        }
                    )
    return out


def _result(task):
    state = getattr(task, "state", None)
    rs = getattr(state, "result_state", None)
    return getattr(rs, "value", rs)


def biggest(cands):
    """The longest run of each step."""
    best = {}
    for c in cands:
        if not known_step(c["step"]):
            continue
        if c["step"] not in best or c["seconds"] > best[c["step"]]["seconds"]:
            best[c["step"]] = c
    return best


def bill_of(spark, run_ids):
    """`({run_id: (dbus, usd)}, note)` from `system.billing.usage` and the list prices; `({}, reason)` when they cannot be read."""
    if not run_ids:
        return {}, "no run"
    ids = ", ".join(str(int(i)) for i in sorted(set(run_ids)))
    sql = (
        "SELECT CAST(u.usage_metadata.job_run_id AS BIGINT) AS run_id, SUM(u.usage_quantity) AS dbus, "
        "SUM(u.usage_quantity * p.pricing.default) AS usd "
        "FROM system.billing.usage u LEFT JOIN system.billing.list_prices p ON u.sku_name = p.sku_name "
        "AND u.usage_end_time >= p.price_start_time AND (p.price_end_time IS NULL OR u.usage_end_time < p.price_end_time) "
        f"WHERE u.usage_metadata.job_run_id IN ({ids}) AND u.usage_unit = 'DBU' GROUP BY 1"
    )
    try:
        rows = spark.sql(sql).collect()
    except Exception as exc:  # noqa: BLE001 - not readable: cost stays NULL, with the reason
        return {}, f"system.billing.usage is not readable here: {type(exc).__name__}"
    return {int(r["run_id"]): (r["dbus"], r["usd"]) for r in rows}, None


def run_rows(best, stats, bills, bill_note, now):
    """The `bigger_runs` rows for the biggest run of each step."""
    out = []
    for step, c in sorted(best.items()):
        size, n, objs = step_inputs(step, stats)
        dbus = usd = None
        note = None
        if bill_note:
            note = bill_note
        elif c["tasks"] != 1:
            note = f"the run holds {c['tasks']} tasks and billing is for the whole run"
        elif c["run_id"] not in bills:
            note = "no billing record for the run (billing posts hours after a run, and a pipeline task is billed to its pipeline update)"
        else:
            dbus, usd = bills[c["run_id"]]
            note = "the run's whole bill: it ran this one task"
        out.append(
            {
                "step": step,
                "job": c["job"],
                "run_id": c["run_id"],
                "scale": c["scale"],
                "started_at": c["started_at"],
                "seconds": c["seconds"],
                "input_bytes": size,
                "input_rows": n,
                "input_objects": objs,
                "dbus": None if dbus is None else float(dbus),
                "cost_usd": None if usd is None else float(usd),
                "cost_note": note,
                "measured_at": now,
            }
        )
    return out


def keep_biggest(old, new):
    """`new` rows, with an `old` row kept where it ran longer (a deleted run or job stays in the table)."""
    merged = {r["step"]: r for r in new}
    for r in old:
        if not known_step(r["step"]):
            continue
        if r["step"] not in merged or (r["seconds"] or 0) > merged[r["step"]]["seconds"]:
            merged[r["step"]] = r
    return [merged[k] for k in sorted(merged)]


def read_old_runs(spark, fq):
    try:
        return [r.asDict() for r in spark.table(f"{fq}.{RUNS_TABLE}").collect()]
    except Exception:  # noqa: BLE001 - the first run has no table
        return []


# --- the task -----------------------------------------------------------------------------------------------------------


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
    ap.add_argument("--steps", default="", help=f"comma list of {', '.join(STEPS)}; empty runs both")
    ap.add_argument("--rt-warehouse-id", default="", help="a Lakehouse//RT warehouse: read the tables back through it, as a check")
    return ap.parse_args(argv)


def rt_read_check(rt_warehouse_id, fq):
    """Read `scale_summary` and `scale_stats` through Lakehouse//RT: plain columns must come back."""
    from databricks.sdk import WorkspaceClient
    from serving_task import Engine

    rt = Engine(WorkspaceClient(), rt_warehouse_id, realtime=True)
    for table in (SUMMARY_TABLE, STATS_TABLE):
        rows, ms = rt.run(f"SELECT * FROM {fq}.{table} LIMIT 5")
        if not rows:
            raise RuntimeError(f"RT read {fq}.{table}: no rows. Fix: run the stats step first.")
        say(f"RT {table}: {len(rows)} rows in {ms:.0f} ms")


def main(argv=None):
    ns = parse_args(argv)
    import _config
    from pyspark.sql import SparkSession

    steps = [x.strip() for x in ns.steps.split(",") if x.strip()] or list(STEPS)
    bad = [x for x in steps if x not in STEPS]
    if bad:
        raise SystemExit(f"unknown steps {bad}. Fix: use {', '.join(STEPS)}.")
    c = _config.cfg_from_args(ns)
    fq = f"{c['catalog']}.{c['schema']}"
    root = f"/Volumes/{c['catalog']}/{c['schema']}/{c['volume']}"
    spark = SparkSession.builder.getOrCreate()
    now = datetime.now(timezone.utc)
    t0 = time.time()
    stats = None
    if "stats" in steps:
        stats = table_rows(spark, fq, now) + volume_rows(root, inventory_bytes(spark, fq), now)
        say(f"MEASURED {len(stats)} objects in {time.time() - t0:.0f}s")
        write_table(spark, fq, STATS_TABLE, stats, STATS_DDL)
        write_table(spark, fq, SUMMARY_TABLE, summarize(stats, now), SUMMARY_DDL)
        for r in spark.table(f"{fq}.{SUMMARY_TABLE}").where("asset_class = 'all'").orderBy("act").collect():
            say(f"TOTAL {r['act']:<13} {r['objects']:>4} objects {r['bytes'] or 0:>16,} bytes {r['rows'] or 0:>14,} rows {r['files'] or 0:>7,} files")
        if ns.rt_warehouse_id:
            rt_read_check(ns.rt_warehouse_id, fq)
    if "runs" in steps:
        from databricks.sdk import WorkspaceClient

        if stats is None:
            stats = [r.asDict() for r in spark.table(f"{fq}.{STATS_TABLE}").collect()]
        best = biggest(candidate_runs(WorkspaceClient()))
        bills, note = bill_of(spark, [c_["run_id"] for c_ in best.values() if c_["tasks"] == 1])
        rows = keep_biggest(read_old_runs(spark, fq), run_rows(best, stats, bills, note, now))
        write_table(spark, fq, RUNS_TABLE, rows, RUNS_DDL)
        for r in rows:
            say(f"RUN {r['step']:<16} {r['seconds']:>8.0f}s  {r['input_bytes'] or 0:>16,} B in  cost={r['cost_usd']}  ({r['cost_note'] or ''})")
    say(f"scale_stats done in {time.time() - t0:.0f}s: {', '.join(steps)}")


if __name__ == "__main__":
    main()
