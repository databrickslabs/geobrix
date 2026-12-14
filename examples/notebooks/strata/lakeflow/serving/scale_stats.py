"""How big Strata's data is, measured and kept in tables the app reads: the `scale_stats` task of the strata_lf job.

Steps (`--steps`, default both):

1. `stats`  `scale_stats` (one row for each governed object the demo uses: a table, a Volume folder or file, a tile archive) and
            `scale_summary` (the totals for each act and asset class). Both are rewritten whole on every run, so a run
            is idempotent, and both hold plain columns (strings, bigints, a timestamp), so Lakehouse//RT can read them.
2. `runs`   `bigger_runs`: the longest successful run of each task, with the bytes and rows it read (the inputs as measured now),
            its seconds, and its DBUs and cost from `system.billing.usage`. The table keeps the biggest run it has ever seen for a
            task: a run that was deleted, or a job that was removed, stays in the table. `scale_cost`: what each job, each pipeline
            and the tag `strata_scale=a` has billed in all, and the total.

Where each number comes from:

- Delta tables: `DESCRIBE DETAIL` for `sizeInBytes` and `numFiles`; the rows are `count(*)`, which Delta answers from its file
  statistics without reading a data file (the cheaper of the two, and the only one that also works on a materialized view).
  `DESCRIBE DETAIL` refuses a materialized view: its bytes are those of the Delta table that holds its rows (the backing table of
  its pipeline, at the view's location; `source` is `backing_table`). When that is not found the bytes are NULL and `note` says so.
- Lakebase tables synced from Delta (`<name>_sync` in the Lakebase catalog): `count(*)` only, they have no Delta size.
- Raw Volume folders: the land inventory's bytes for each source (the sum the land task checked), and a walk for the files.
- Everything else on the Volume (cogs, tile archives, the replay file, the scale landing folders): a walk. A PMTiles archive
  also gives its addressed tile count, read from the 127-byte header.
- Pixels (width x height x bands) of a raster object: the header of each raster file under it (rasterio; a `.vrt` mosaic is not
  counted, it holds the same pixels as its files). A FILE table (`rasters`, `scale_rasters`, `silver_scale_rasters`) shows the pixels of the files its rows
  name; the summary does not add those again. Tiles: the rows of a `tiles_*` table, the header count of an archive.
- Cost: a task that ran alone in its run is that run's bill (`usage_metadata.job_run_id`); a pipeline task is its update's bill
  (`dlt_update_id`); a run of several tasks is billed as a whole, so its row carries the run's bill and no task share.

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
# the jobs (by the name on their billing records) and pipelines whose whole bill is summed in scale_cost
JOB_PREFIX = "strata_"
COST_PIPELINES = ("strata_lf_bronze", "strata_lf_pipeline", "strata_lf_telemetry")
SCALE_TAG = ("strata_scale", "a")
ACTS = ("basin", "registration", "raster", "telemetry", "engines", "agent")

STATS_TABLE, SUMMARY_TABLE, RUNS_TABLE, COST_TABLE = "scale_stats", "scale_summary", "bigger_runs", "scale_cost"
# the table property setup/scale_copy.py puts on a table it copied from the workspace that ran the scale tier
COPY_MARK = "strata.scale_copy_from"
STATS_DDL = (
    "act STRING, asset_class STRING, object STRING, kind STRING, bytes BIGINT, rows BIGINT, files BIGINT, pixels BIGINT, tiles BIGINT, "
    "source STRING, note STRING, measured_at TIMESTAMP"
)
SUMMARY_DDL = (
    "act STRING, asset_class STRING, objects BIGINT, bytes BIGINT, rows BIGINT, files BIGINT, pixels BIGINT, tiles BIGINT, "
    "bytes_unknown BIGINT, measured_at TIMESTAMP"
)
RUNS_DDL = (
    "step STRING, job STRING, run_id BIGINT, scale STRING, started_at TIMESTAMP, seconds DOUBLE, input_bytes BIGINT, input_rows BIGINT, "
    "input_objects BIGINT, dbus DOUBLE, cost_usd DOUBLE, cost_scope STRING, run_tasks BIGINT, run_dbus DOUBLE, run_cost_usd DOUBLE, "
    "usage_through TIMESTAMP, cost_note STRING, measured_at TIMESTAMP"
)
COST_DDL = (
    "line STRING, kind STRING, name STRING, dbus DOUBLE, cost_usd DOUBLE, usage_records BIGINT, usage_from TIMESTAMP, usage_through TIMESTAMP, "
    "note STRING, measured_at TIMESTAMP"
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
            "pixels": "Width x height x bands of the raster files of the object (a header read for each file). A FILE table shows the pixels of the files its rows name",
            "tiles": "Tiles of a tile table (one row each) or addressed tiles of a PMTiles archive",
            "source": "How it was measured: describe_detail, inventory, volume_walk, pmtiles_header, or count with file_headers",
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
            "pixels": "Pixels of the raster files (Volume objects; a FILE table names the same files and is not added again)",
            "tiles": "Tiles stored: the tile tables and the PMTiles archives, each copy counted",
            "bytes_unknown": "Objects whose size is not known (not in bytes)",
            "measured_at": "When the task measured it (UTC)",
        },
    ),
    COST_TABLE: (
        "What the Strata jobs and pipelines have billed in all (list price), each job and pipeline, the tag strata_scale=a (the scale tier), and the total of the jobs and pipelines. "
        "Read from system.billing.usage by the scale_stats task. SQL warehouses are shared and not in it.",
        {
            "line": "A label for the line",
            "kind": "job, pipeline, tag or total",
            "name": "The job or pipeline name, the tag as key=value, or total",
            "dbus": "DBUs billed",
            "cost_usd": "DBUs at the list price",
            "usage_records": "Billing records summed",
            "usage_from": "Start of the first record (UTC)",
            "usage_through": "End of the last record (UTC)",
            "note": "A real gap, such as a job that no longer exists (its last measured line is kept)",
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
            "dbus": "DBUs billed to this task: its run's bill when it ran alone, its update's bill for a pipeline task; NULL for a task of a multi-task run, which billing does not split",
            "cost_usd": "dbus at the list price",
            "cost_scope": "task (it ran alone in its run), pipeline_update, or run (several tasks ran in the run)",
            "run_tasks": "How many tasks ran in the run",
            "run_dbus": "DBUs billed to the whole run, all its tasks",
            "run_cost_usd": "run_dbus at the list price",
            "usage_through": "The newest usage time the billing table holds (UTC): later runs have no bill yet",
            "cost_note": "Only a real gap: billing not posted yet, a run billed as a whole, or what the run-as principal lacks to read billing",
            "measured_at": "When the task measured it (UTC)",
        },
    ),
}


def say(msg):
    print(msg, flush=True)


# --- which act and asset class each object belongs to -----------------------------------------------------------------------

# The scale tier counts in these acts, and nowhere else. Its vector layers, the screening of the footprint and the Lakebase tables that serve them
# belong to the engines act (the screening step lives there) and show on the basin; its rasters, mosaics and tiles are the raster act's, also on the basin.
SCALE_ACTS = {"vector": ("engines", "basin"), "raster": ("raster", "basin")}
# the Lakebase tables synced from a Delta table end in this: they count in the vector acts of the scale tier, in the class of the table they copy
SYNC_SUFFIX = "_sync"

# (table name pattern, acts, asset class); the first that matches wins. A table no rule names is a serving table of the engines act.
TABLE_RULES = (
    # the scale tier: its acts are set once, in SCALE_ACTS
    # the counties of the scale job (the vector layers are the pipeline's, below)
    (r"^scale_aoi$", SCALE_ACTS["vector"], "vector"),
    # the scale tier in the pipeline: bronze and silver of the landed files; the NAIP and 3DEP listing and its silver are rasters
    (r"^(bronze|silver)_scale_(naip|dem1m|rasters)", SCALE_ACTS["raster"], "raster"),
    (r"^((bronze|silver)_scale_|assets_scale$)", SCALE_ACTS["vector"], "vector"),
    (r"^scale_screening", SCALE_ACTS["vector"], "serving"),
    (r"^scale_(rasters|manifest|change_)", SCALE_ACTS["raster"], "raster"),
    (r"^scale_tiles_", SCALE_ACTS["raster"], "tiles"),
    (r"^(telemetry|gauges_latest)", ("telemetry",), "telemetry"),
    (r"^(tiles|tile_stats)", ("raster", "engines"), "tiles"),
    (r"^(rasters|aoi_raster|aoi_products|viewshed|isobands|contours|change_)", ("raster",), "raster"),
    (r"^(engine_latency|genie_answers|verify_report|inventory|scale_|bigger_runs)", ("engines", "agent"), "serving"),
    (r"^(monster_|lod_)", ("registration",), "vector"),
    (r"^(bronze_|silver_|wells|assets|federal_land|aoi_watersheds)", ("basin", "registration"), "vector"),
)
# the raw sources a land task stages, by asset class
RAW_VECTOR = ("padus_nm", "nmslo_trust", "glo_psf", "ul_sections", "padus_tx", "wbd_pecos", "wells_tx", "wells_nm", "pipelines", "overture_roads", "rrc_wellbore", "rrc_p5", "rrc_permits")
RAW_RASTER = ("naip", "naip_aoi", "naip_change", "dem", "nlcd")
RAW_TELEMETRY = ("usgs_water",)
# a table that is not worth a row: scratch, a pipeline's own event tables, a view of another table
SKIP_TABLE = re.compile(r"^(_|__materialization|scale_stats$|scale_summary$|bigger_runs$|scale_cost$)|(_file_events|_file_versions|_current|_bad_records)$")


def classify_table(name):
    """`(acts, asset_class)` of a table by its name. A Lakebase sync table counts in the scale tier's vector acts, in the class of the table it copies."""
    if name.endswith(SYNC_SUFFIX):
        return SCALE_ACTS["vector"], classify_table(name.removesuffix(SYNC_SUFFIX))[1]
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
        if name.startswith("scale"):
            return SCALE_ACTS["raster"], "tiles", "archive"
        acts = ("basin", "engines") if name.startswith("vector") else ("raster", "engines")
        return acts, "tiles", "archive"
    if top == "cogs":
        return (SCALE_ACTS["raster"] if parts[1:2] == ["scale"] else ("raster",)), "raster", "volume"
    if top == "replay":
        return ("telemetry",), "telemetry", "volume"
    if top == "raw":
        if len(parts) > 2 and parts[1] == "scale":
            what = parts[2]
            if what in ("naip", "dem1m", "timelapse"):
                return SCALE_ACTS["raster"], "raster", "volume"
            return SCALE_ACTS["vector"], "vector", "volume"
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


def walk_stats(path, workers=32):
    """`(bytes, files)` under a folder, or `(size, 1)` for a file. A manifest or scratch folder (`_gbx_manifest`, `.gbx_scratch`, `.tmp`) is not data.

    The sizes are read by `workers` threads: on a Volume each is a FUSE round trip, and the scale tier's mosaics hold tens of thousands of files."""
    if os.path.isfile(path):
        return os.path.getsize(path), 1
    found = []
    for root, dirs, names in os.walk(path):
        dirs[:] = [d for d in dirs if not d.startswith((".", "_gbx_manifest"))]
        found += [os.path.join(root, n) for n in names if not n.startswith("_gbx_manifest")]
    if len(found) < 64:
        return sum(os.path.getsize(f) for f in found), len(found)
    with ThreadPoolExecutor(workers) as pool:
        return sum(pool.map(os.path.getsize, found)), len(found)


def pmtiles_tiles(path):
    """The addressed tile count in a PMTiles v3 header (127 bytes: 7 of magic, 1 of version, then little-endian uint64 fields), or None."""
    with open(path, "rb") as fh:
        head = fh.read(127)
    if len(head) < 127 or head[:7] != b"PMTiles" or head[7] != 3:
        return None
    return struct.unpack_from("<Q", head, 72)[0]


RASTER_EXT = (".tif", ".tiff", ".cog")
FILE_TABLES = ("rasters", "scale_rasters", "silver_scale_rasters")  # tables whose rows name raster files (a FILE column and a `path`)


def raster_pixels(path):
    """Width x height x bands of a raster file (a header read), or of every raster in a zip. None for a file that is not a raster."""
    import rasterio

    if path.lower().endswith(".zip"):
        import zipfile

        with zipfile.ZipFile(path) as z:
            members = [n for n in z.namelist() if n.lower().endswith(RASTER_EXT)]
        total = [raster_pixels(f"/vsizip/{path}/{m}") for m in members]
        return sum(t for t in total if t) or None
    with rasterio.open(path) as ds:
        return int(ds.width) * int(ds.height) * int(ds.count)


def raster_files(path):
    """The raster files under a path (or the file itself): not a `.vrt` mosaic (the pixels of its files), a warped sidecar, a manifest or scratch folder."""
    if os.path.isfile(path):
        return [path] if path.lower().endswith((*RASTER_EXT, ".zip")) else []
    out = []
    for root, dirs, names in os.walk(path):
        dirs[:] = [d for d in dirs if not d.startswith((".", "_gbx_manifest")) and "_warped" not in d]
        out += [os.path.join(root, n) for n in names if n.lower().endswith((*RASTER_EXT, ".zip"))]
    return sorted(out)


def pixels_of(paths, cache, workers=16):
    """`(pixels, unreadable)` summed over raster files; `cache` maps a path to its pixels (None for one that would not open), so a file is read once."""
    todo = [p for p in paths if p not in cache]

    def one(p):
        try:
            return p, _retry(lambda: raster_pixels(p), tries=3, wait=1.0)
        except Exception:  # noqa: BLE001 - a file that does not open has no pixels; the row's note says so
            return p, None

    if todo:
        with ThreadPoolExecutor(workers) as pool:
            cache.update(dict(pool.map(one, todo)))
    got = [cache[p] for p in paths]
    return sum(g for g in got if g), sum(1 for g in got if g is None)


def table_names(spark, fq):
    """`[(name, table_type)]` of the tables of a schema that are worth a row."""
    rows = spark.sql(f"SELECT table_name, table_type FROM {fq.split('.')[0]}.information_schema.tables WHERE table_schema = '{fq.split('.')[1]}' ORDER BY 1").collect()
    return [(r["table_name"], r["table_type"]) for r in rows if r["table_type"] != "VIEW" and not SKIP_TABLE.search(r["table_name"])]


def _is_view_refusal(text):
    return "is a view" in text or "EXPECT_TABLE_NOT_VIEW" in text


def backing_table(run, fq, name):
    """The backing table of a pipeline's materialized view (`__materialization_mat_<pipeline>_<name>_<n>`), or None.

    `DESCRIBE DETAIL` refuses a materialized view, and answers for the Delta table that holds its rows. The view's metadata names its
    pipeline (`pipelines.pipelineId`) and its location; the backing table is the one of that pipeline at the same location.
    `run(statement)` returns the rows as dicts.
    """
    import json

    meta = json.loads(next(iter(run(f"DESCRIBE TABLE EXTENDED {fq}.`{name}` AS JSON")[0].values())))
    pid = (meta.get("table_properties") or {}).get("pipelines.pipelineId")
    if not pid:
        return None
    catalog, _, schema = fq.rpartition(".")
    prefix = f"__materialization_mat_{pid.replace('-', '_')}_{name}_"
    found = run(
        f"SELECT table_name FROM {catalog + '.' if catalog else ''}information_schema.tables WHERE table_schema = '{schema}' "
        f"AND startswith(table_name, '{prefix}') ORDER BY table_name DESC"
    )
    for r in found:
        cand = r["table_name"]
        detail = run(f"DESCRIBE DETAIL {fq}.`{cand}`")[0]
        if not meta.get("location") or detail.get("location") == meta["location"]:
            return cand
    return None


def table_size(run, fq, name):
    """`(bytes, files, source, note)` of the table `name` of the schema `fq` (`catalog.schema`): `DESCRIBE DETAIL`, or for a materialized
    view that of its backing table."""
    try:
        d = run(f"DESCRIBE DETAIL {fq}.`{name}`")[0]
        return d["sizeInBytes"], d["numFiles"], "describe_detail", None
    except Exception as exc:  # noqa: BLE001 - a materialized view is refused: its backing table is measured instead
        text = str(exc)
        if not _is_view_refusal(text):
            return None, None, "count", f"DESCRIBE DETAIL failed: {text[:160]}"
    try:
        back = backing_table(run, fq, name)
    except Exception as exc:  # noqa: BLE001 - the metadata could not be read: the row still counts
        return None, None, "count", f"bytes not exposed: the materialized view's backing table was not found ({type(exc).__name__})"
    if back is None:
        return None, None, "count", "bytes not exposed: the materialized view's backing table was not found"
    d = run(f"DESCRIBE DETAIL {fq}.`{back}`")[0]
    return d["sizeInBytes"], d["numFiles"], "backing_table", "a materialized view: the bytes of the Delta table that holds its rows"


def spark_run(spark):
    """`run(statement) -> [dict]` on a Spark session, as `table_size` takes it."""
    return lambda statement: [r.asDict() for r in spark.sql(statement).collect()]


def measure_table(spark, fq, name):
    """`(bytes, rows, files, source, note)` of one table. Bytes come from `DESCRIBE DETAIL` (a materialized view's from its backing
    table), rows from `count(*)`."""
    full = f"{fq}.`{name}`"
    size, nfiles, source, note = table_size(spark_run(spark), fq, name)
    n = spark.sql(f"SELECT count(*) AS n FROM {full}").collect()[0]["n"]
    return size, n, nfiles, source, note


def file_table_pixels(spark, fq, name, cache):
    """`(pixels, unreadable)` of the raster files the rows of a FILE table name (`path`), or None when it has no `path`."""
    if "path" not in spark.table(f"{fq}.`{name}`").columns:
        return None
    paths = [r["path"] for r in spark.sql(f"SELECT DISTINCT path FROM {fq}.`{name}` WHERE path IS NOT NULL").collect()]
    return pixels_of(sorted(p for p in paths if p.lower().endswith(RASTER_EXT)), cache)


def table_rows(spark, fq, now, workers=8, cache=None):
    """The `scale_stats` rows of the schema's tables. A `tiles_*` table's rows are its tiles; a FILE table shows the pixels of its files."""
    cache = {} if cache is None else cache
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
        tiles = n if name.startswith("tiles_") else None
        pixels = None
        if name in FILE_TABLES:
            try:
                found = file_table_pixels(spark, fq, name, cache)
            except Exception as exc:  # noqa: BLE001 - the row stays, without pixels
                found, note = None, f"{note + '; ' if note else ''}pixels: {type(exc).__name__}"
            if found:
                pixels, bad = found
                source = f"{source}+file_headers"
                note = "; ".join(x for x in (note, f"{bad} file(s) did not open" if bad else None, "rows are FILE rows: the pixels are those of the files they name") if x)
        out.append(row(acts, cls, name, "table", size, n, nfiles, tiles, source, note, now, pixels=pixels))
    return out


def sync_rows(spark, catalog, now, schema="public"):
    """The `scale_stats` rows of the Lakebase tables synced into a Unity Catalog catalog (`<name>_sync`): their rows, no Delta size.

    A catalog that is not there (no Lakebase yet) gives no row.
    """
    try:
        names = sorted(r["tableName"] for r in spark.sql(f"SHOW TABLES IN {catalog}.{schema}").collect() if r["tableName"].endswith(SYNC_SUFFIX))
    except Exception as exc:  # noqa: BLE001 - no Lakebase catalog: the demo runs without it
        say(f"LAKEBASE {catalog}.{schema}: not read ({type(exc).__name__}); no sync table rows")
        return []
    out = []
    for name in names:
        acts, cls = classify_table(name)
        try:
            n = spark.sql(f"SELECT count(*) AS n FROM {catalog}.{schema}.`{name}`").collect()[0]["n"]
            note = "a Lakebase (Postgres) table synced from Delta: no Delta size"
        except Exception as exc:  # noqa: BLE001 - a row with a note, not a stop
            n, note = None, f"not counted: {type(exc).__name__}: {str(exc)[:120]}"
        out.append(row(acts, cls, f"lakebase/{name}", "table", None, n, None, None, "count", note, now))
    return out


def row(acts, cls, obj, kind, size, rows_, files, tiles, source, note, now, pixels=None):
    return {
        "act": ",".join(acts),
        "asset_class": cls,
        "object": obj,
        "kind": kind,
        "bytes": None if size is None else int(size),
        "rows": None if rows_ is None else int(rows_),
        "files": None if files is None else int(files),
        "pixels": None if pixels is None else int(pixels),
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


# Volume objects too big to stat file by file: the scale tier's cogs/scale holds about 23,000 slope and overlay COGs, and a size and a
# header read per file over FUSE did not fit the task's time even on 32 threads. They are sized from one listing of the folder through
# the Files API (each entry carries its size) and their pixels from the mosaic VRTs in them (the source rectangles the XML lists).
SUMMARIZED = ("cogs/scale",)


def listing_stats(lister, path):
    """`(bytes, files)` of a folder from `lister(dir) -> [(path, is_dir, size)]`, walked through its subfolders; a hidden or manifest
    folder or file is not data, as in `walk_stats`."""
    total = files = 0
    todo = [path]
    while todo:
        d = todo.pop()
        for p, is_dir, size in lister(d):
            name = p.rstrip("/").rsplit("/", 1)[-1]
            if name.startswith((".", "_gbx_manifest")):
                continue
            if is_dir:
                todo.append(p)
            else:
                total += int(size or 0)
                files += 1
    return total, files


def vrt_pixels(vrt_path, inside):
    """Pixels of the sources of a VRT that lie under `inside` (bands x the width x height of each source rectangle), from its XML alone:
    the mosaic's own files, counted once even where they overlap, and nothing for a source elsewhere (counted by its own object)."""
    import xml.etree.ElementTree as ET

    root = ET.parse(vrt_path).getroot()
    base = os.path.dirname(os.path.abspath(vrt_path))
    inside = os.path.abspath(inside)
    total = 0
    for band in root.iter("VRTRasterBand"):
        for src in band:
            name, rect = src.find("SourceFilename"), src.find("SrcRect")
            if name is None or rect is None or not (name.text or "").strip():
                continue
            text = name.text.strip()
            path = os.path.normpath(os.path.join(base, text)) if name.get("relativeToVRT") == "1" or not os.path.isabs(text) else text
            if path.startswith(inside + os.sep):
                total += int(float(rect.get("xSize", 0))) * int(float(rect.get("ySize", 0)))
    return total


def summarized_stats(path, lister):
    """`(bytes, files, pixels, note)` of a SUMMARIZED folder: one listing for the bytes and files, the VRTs in it for the pixels."""
    size, files = listing_stats(lister, path)
    vrts = sorted(os.path.join(path, n) for n in os.listdir(path) if n.endswith(".vrt"))
    pixels = sum(vrt_pixels(v, path) for v in vrts)
    return size, files, pixels, f"sized from one Files API listing; pixels from the source rectangles of {len(vrts)} mosaic VRT(s) in it"


def files_api_lister(w):
    """A `lister` over the Files API: one paginated listing per folder, each entry with its size (no stat per file)."""

    def lister(d):
        return [(e.path, bool(e.is_directory), e.file_size) for e in w.files.list_directory_contents(d.rstrip("/") + "/")]

    return lister


def volume_rows(root, inv, now, cache=None, lister=None):
    """The `scale_stats` rows of the Volume: `raw/<source>` (a source of the land inventory takes its bytes), `raw/scale/<folder>`, `cogs/*`, `tiles/*.pmtiles`, `replay`."""
    out = []
    cache = {} if cache is None else cache

    def add(rel, size_override=None, source="volume_walk"):
        path = os.path.join(root, rel)
        t0 = time.time()
        acts, cls, kind = classify_path(rel)
        if rel in SUMMARIZED and lister is not None and os.path.isdir(path):
            size, files, pixels, note = summarized_stats(path, lister)
            out.append(row(acts, cls, rel, kind, size, None, files, None, "files_api_listing", note, now, pixels=pixels))
            print(f"VOLUME {rel}: {files} files, {size} bytes, {pixels} pixels, from a listing ({time.time() - t0:.1f}s)", flush=True)
            return
        size, files = _retry(lambda: walk_stats(path))
        note = None
        if size_override is not None:
            if size_override != size:
                note = f"the inventory says {size_override} bytes, the folder holds {size}"
            size, source = size_override, "inventory"
        tiles = None
        if kind == "archive" and rel.endswith(".pmtiles"):
            tiles, source = _retry(lambda: pmtiles_tiles(path)), "pmtiles_header"
        pixels = None
        if cls == "raster" and kind == "volume":
            pixels, bad = pixels_of(raster_files(path), cache)
            if bad:
                note = "; ".join(x for x in (note, f"pixels: {bad} file(s) did not open") if x)
        out.append(row(acts, cls, rel, kind, size, None, files, tiles, source, note, now, pixels=pixels))
        print(f"VOLUME {rel}: {files} files, {size} bytes{'' if pixels is None else f', {pixels} pixels'} ({time.time() - t0:.1f}s)", flush=True)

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
        b = buckets.setdefault((act, cls), {"objects": 0, "bytes": 0, "rows": 0, "files": 0, "pixels": 0, "tiles": 0, "bytes_unknown": 0})
        b["objects"] += 1
        if r["bytes"] is None:
            b["bytes_unknown"] += 1
        else:
            b["bytes"] += r["bytes"]
        b["rows"] += r["rows"] or 0
        b["files"] += r["files"] or 0
        # a FILE table names the files a Volume object already counts: its pixels are not added again
        b["pixels"] += 0 if r["kind"] == "table" else (r.get("pixels") or 0)
        b["tiles"] += r.get("tiles") or 0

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
    "scale_aoi": (),  # the counties, from Census TIGERweb: no input of the demo
    "scale_sdp_bronze": ("raw/scale/vectors", "raw/scale/naip", "raw/scale/dem1m"),
    "scale_sdp_silver": ("bronze_scale_",),
    "scale_telemetry_backfill": ("raw/scale/usgs_iv",),
    "scale_change": ("raw/scale/naip",),
    "scale_timelapse_land": ("raw/scale/timelapse",),
    "scale_timelapse_pictures": ("raw/scale/timelapse",),
    "scale_timelapse_tiles": ("cogs/scale",),
    "scale_naip_coarse": ("raw/scale/naip",),
    "scale_naip_pyramid": ("raw/scale/naip",),
    "scale_naip_publish": ("scale_tiles_naip",),
    "scale_change_polygons": ("scale_change_pieces", "silver_scale_wells"),
    "scale_terrain_slope": ("raw/scale/dem1m",),
    "scale_terrain_mosaic": ("cogs/scale",),
    "scale_terrain_tiles": ("raw/scale/dem1m", "cogs/scale"),
    "scale_screening": ("scale_aoi", *(f"silver_scale_{t}" for t in ("wells", "buildings", "infrastructure", "places", "pipelines", "roads", "leases", "surveys"))),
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
    """`[{step, job, run_id, scale, started_at, seconds, tasks, ...}]`: every successful task run of the jobs, one dict for each.

    `tasks` is how many tasks of the run actually ran (not DISABLED), `task_names` which, so a caller knows whether the run's bill is one
    task's. A pipeline task also has its `pipeline_id` and the task's start and end (ms), to find its update.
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
                    pt = getattr(t, "pipeline_task", None)
                    out.append(
                        {
                            "step": t.task_key,
                            "job": name,
                            "run_id": run.run_id,
                            "scale": scale,
                            "started_at": datetime.fromtimestamp((run.start_time or 0) / 1000, tz=timezone.utc),
                            "seconds": t.execution_duration / 1000.0,
                            "tasks": len(ran),
                            "task_names": sorted(x.task_key for x in ran),
                            "pipeline_id": getattr(pt, "pipeline_id", None),
                            "task_start": getattr(t, "start_time", None),
                            "task_end": getattr(t, "end_time", None),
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


def update_of(w, pipeline_id, start_ms, end_ms, slack_ms=120_000):
    """The update id of a pipeline task: the update of the pipeline created in the task's time window (the nearest to its start), or None."""
    if not (pipeline_id and start_ms):
        return None
    got = w.pipelines.list_updates(pipeline_id, max_results=100)
    near = [u for u in (getattr(got, "updates", None) or []) if start_ms - slack_ms <= (u.creation_time or 0) <= (end_ms or start_ms) + slack_ms]
    near.sort(key=lambda u: abs((u.creation_time or 0) - start_ms))
    return near[0].update_id if near else None


# --- what was billed ----------------------------------------------------------------------------------------------------

PRICE_JOIN = (
    "LEFT JOIN system.billing.list_prices p ON u.sku_name = p.sku_name AND u.usage_end_time >= p.price_start_time "
    "AND (p.price_end_time IS NULL OR u.usage_end_time < p.price_end_time)"
)
GRANTS_NEEDED = (
    "USE CATALOG on `system`, USE SCHEMA on `system.billing`, and SELECT on `system.billing.usage` and `system.billing.list_prices` "
    "(a metastore admin grants them; this task grants nothing at metastore level)"
)


def explain_billing_error(exc):
    """What a failed read of `system.billing` means and which grant fixes it, from the error text."""
    text = f"{type(exc).__name__}: {exc}"
    low = text.lower()
    if any(k in low for k in ("permission_denied", "insufficient_permissions", "does not have", "not authorized", "cannot be accessed", "privilege")):
        return f"the run-as principal cannot read system.billing: it needs {GRANTS_NEEDED}"
    if any(k in low for k in ("table_or_view_not_found", "schema_not_found", "catalog_not_found")):
        return "the system.billing schema is not enabled in this metastore: an account admin enables the billing system schema, then the principal needs " + GRANTS_NEEDED
    return f"system.billing.usage could not be read ({type(exc).__name__}: {str(exc)[:160]})"


def billing_state(spark):
    """`{ok, through, error}`: whether `system.billing.usage` and the prices can be read, and the newest usage end time it holds."""
    try:
        through = spark.sql("SELECT max(usage_end_time) AS t FROM system.billing.usage WHERE usage_date >= date_sub(current_date(), 3)").collect()[0]["t"]
        spark.sql("SELECT 1 FROM system.billing.list_prices LIMIT 1").collect()
    except Exception as exc:  # noqa: BLE001 - the reason goes into the rows
        return {"ok": False, "through": None, "error": explain_billing_error(exc)}
    return {"ok": True, "through": through, "error": None}


def usage_by(spark, key, values):
    """`{value: (dbus, usd, records, first, last)}`: the DBU usage summed for each value of a billing expression (`key`), with the list price."""
    values = sorted({str(v) for v in values if v})
    if not values:
        return {}
    ids = ", ".join("'" + v.replace("'", "") + "'" for v in values)
    sql = (
        f"SELECT {key} AS k, SUM(u.usage_quantity) AS dbus, SUM(u.usage_quantity * p.pricing.default) AS usd, COUNT(*) AS n, "
        f"MIN(u.usage_start_time) AS t0, MAX(u.usage_end_time) AS t1 FROM system.billing.usage u {PRICE_JOIN} "
        f"WHERE {key} IN ({ids}) AND u.usage_unit = 'DBU' GROUP BY 1"
    )
    return {r["k"]: (r["dbus"], r["usd"], r["n"], r["t0"], r["t1"]) for r in spark.sql(sql).collect()}


def usage_like(spark, key, prefix):
    """`{value: (dbus, usd, records, first, last)}` for every value of a billing expression that starts with `prefix`."""
    sql = (
        f"SELECT {key} AS k, SUM(u.usage_quantity) AS dbus, SUM(u.usage_quantity * p.pricing.default) AS usd, COUNT(*) AS n, "
        f"MIN(u.usage_start_time) AS t0, MAX(u.usage_end_time) AS t1 FROM system.billing.usage u {PRICE_JOIN} "
        f"WHERE {key} LIKE '{prefix}%' AND u.usage_unit = 'DBU' GROUP BY 1"
    )
    return {r["k"]: (r["dbus"], r["usd"], r["n"], r["t0"], r["t1"]) for r in spark.sql(sql).collect()}


def tag_usage(spark, key, value):
    sql = (
        "SELECT SUM(u.usage_quantity) AS dbus, SUM(u.usage_quantity * p.pricing.default) AS usd, COUNT(*) AS n, MIN(u.usage_start_time) AS t0, "
        f"MAX(u.usage_end_time) AS t1 FROM system.billing.usage u {PRICE_JOIN} WHERE u.custom_tags['{key}'] = '{value}' AND u.usage_unit = 'DBU'"
    )
    r = spark.sql(sql).collect()[0]
    return (r["dbus"], r["usd"], r["n"], r["t0"], r["t1"]) if r["n"] else None


def _f(x):
    return None if x is None else float(x)


def _missing_bill_note(c, state):
    """Why a run has no bill: billing cannot be read (and which grants it needs), it is not posted that far yet, or it holds no record."""
    if not state["ok"]:
        return state["error"]
    ended = (c["started_at"].timestamp() + c["seconds"]) if c.get("started_at") else None
    if state["through"] is not None and ended and state["through"].timestamp() < ended + 3600:
        return f"billing is posted through {state['through']:%Y-%m-%d %H:%M} UTC; this run ended after it, so its bill is not posted yet"
    return "billing is posted past the run's end but holds no record for it"


def run_rows(best, stats, run_bills, update_bills, updates, state, now):
    """The `bigger_runs` rows for the biggest run of each step.

    A task that ran alone in its run has the run's bill; a pipeline task has its update's bill; a task of a multi-task run has the run's
    bill in `run_*` and none of its own (billing is for the whole run). `cost_note` is for a real gap only.
    """
    out = []
    for step, c in sorted(best.items()):
        size, n, objs = step_inputs(step, stats)
        scope = "pipeline_update" if c.get("pipeline_id") else ("task" if c["tasks"] == 1 else "run")
        run_bill = run_bills.get(str(c["run_id"]))
        dbus = usd = None
        note = None
        if scope == "pipeline_update":
            uid = updates.get(step)
            bill = update_bills.get(uid) if uid else None
            run_bill = None
            if bill:
                dbus, usd = bill[0], bill[1]
            else:
                note = "no update of the pipeline was found in the task's time window" if not uid else None
        elif scope == "task" and run_bill:
            dbus, usd = run_bill[0], run_bill[1]
        elif scope == "run":
            note = f"billing is for the whole run, not its tasks: the run ran {', '.join(c['task_names'])}; run_cost_usd is all of them"
            if not run_bill:
                note += "; " + _missing_bill_note(c, state)
        if scope != "run" and dbus is None and note is None:
            note = _missing_bill_note(c, state)
        if not state["ok"] and note is None:
            note = state["error"]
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
                "dbus": _f(dbus),
                "cost_usd": _f(usd),
                "cost_scope": scope,
                "run_tasks": c["tasks"],
                "run_dbus": _f(run_bill[0]) if run_bill else (_f(dbus) if scope == "task" else None),
                "run_cost_usd": _f(run_bill[1]) if run_bill else (_f(usd) if scope == "task" else None),
                "usage_through": state["through"],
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


def read_old(spark, fq, table):
    try:
        return [r.asDict() for r in spark.table(f"{fq}.{table}").collect()]
    except Exception:  # noqa: BLE001 - the first run has no table
        return []


def read_old_runs(spark, fq):
    return read_old(spark, fq, RUNS_TABLE)


def old_run_ids(old):
    """The run ids of old rows that have no cost and whose run was a task alone (a row from before `cost_scope`, or one billed late): billing still knows them."""
    return [r["run_id"] for r in old if r.get("cost_usd") is None and r.get("run_id") and not str(r.get("cost_note") or "").startswith(("the run holds", "billing is for the whole run"))
            and r.get("cost_scope") in (None, "task")]


def refill_old(old, run_bills, state, now):
    """`old` rows with their cost filled from billing when it is posted now, `cost_scope` set, and the note that no longer holds dropped."""
    out = []
    for r in old:
        r = dict(r)
        bill = run_bills.get(str(r.get("run_id")))
        if bill and r["run_id"] in old_run_ids([r]):
            r.update(dbus=_f(bill[0]), cost_usd=_f(bill[1]), run_dbus=_f(bill[0]), run_cost_usd=_f(bill[1]), cost_note=None)
        if r.get("cost_scope") is None and r.get("cost_usd") is not None:
            r.update(cost_scope="task", run_tasks=1, run_dbus=r.get("dbus"), run_cost_usd=r.get("cost_usd"), cost_note=None)
        r["usage_through"] = state["through"]
        out.append(r)
    return out


def cost_line(kind, name, bill, now, note=None):
    dbus, usd, n, t0, t1 = bill if bill else (None, None, 0, None, None)
    return {"line": f"{kind}: {name}", "kind": kind, "name": name, "dbus": _f(dbus), "cost_usd": _f(usd), "usage_records": int(n or 0),
            "usage_from": t0, "usage_through": t1, "note": note, "measured_at": now}


def cost_lines(spark, w, state, now, old=()):
    """The `scale_cost` rows: each job whose name starts with `strata_` and each pipeline (all runs, all tasks), the tag `strata_scale=a`, and the total.

    A job's records carry its name, so a removed scratch job keeps its line. A pipeline that no longer exists keeps its last measured line.
    """
    if not state["ok"]:
        return [cost_line("total", "total", None, now, state["error"])]
    out = []
    # a job's billing records carry its name, so a job that was removed (a scratch job) still has its line
    for name, bill in sorted(usage_like(spark, "u.usage_metadata.job_name", JOB_PREFIX).items()):
        out.append(cost_line("job", name, bill, now))
    for name in COST_PIPELINES:
        ids = [p.pipeline_id for p in w.pipelines.list_pipelines(filter=f"name LIKE '{name}'") if p.name == name]
        bill = usage_by(spark, "u.usage_metadata.dlt_pipeline_id", ids) if ids else {}
        if bill:
            tot = [sum(float(b[i] or 0) for b in bill.values()) for i in (0, 1, 2)]
            out.append(cost_line("pipeline", name, (tot[0], tot[1], tot[2], min(b[3] for b in bill.values()), max(b[4] for b in bill.values())), now))
    have = {(r["kind"], r["name"]) for r in out}
    for r in old:
        if r["kind"] in ("job", "pipeline") and (r["kind"], r["name"]) not in have and r["kind"] + ": " + r["name"] == r["line"]:
            out.append({**r, "note": f"no longer exists; the last measured line, from {r['measured_at']:%Y-%m-%d %H:%M} UTC"})
    key, value = SCALE_TAG
    tagged = tag_usage(spark, key, value)
    out.append(cost_line("tag", f"{key}={value}", tagged, now, None if tagged else f"no usage is tagged {key}={value} yet: the scale job has not billed, or billing has not posted it"))
    parts = [r for r in out if r["kind"] in ("job", "pipeline")]
    total = (sum(r["dbus"] or 0 for r in parts), sum(r["cost_usd"] or 0 for r in parts), sum(r["usage_records"] for r in parts),
             min((r["usage_from"] for r in parts if r["usage_from"]), default=None), max((r["usage_through"] for r in parts if r["usage_through"]), default=None))
    out.append(cost_line("total", "jobs and pipelines", total, now, "the jobs and pipelines above; SQL warehouses are shared and not counted. The tag line is part of the jobs"))
    return out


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
    ap.add_argument("--lakebase-catalog", default="", help="the catalog of the Lakebase synced tables; empty is <schema>_lb")
    ap.add_argument("--lakebase-schema", default="", help="their schema in that catalog; empty is public (a Lakebase catalog)")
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


def copied_tables(spark, fq, names=None):
    """`{table: source}` of the tables of the task that `setup/scale_copy.py` copied from another workspace (they carry `COPY_MARK`)."""
    out = {}
    for t in names or (STATS_TABLE, SUMMARY_TABLE, RUNS_TABLE, COST_TABLE):
        try:
            rows = spark.sql(f"SHOW TBLPROPERTIES {fq}.{t}").collect()
        except Exception:  # noqa: BLE001 - a table that is not there has no mark
            continue
        for r in rows:
            if r[0] == COPY_MARK:
                out[t] = r[1]
    return out


def skip_message(copied):
    """The line that says why the task wrote nothing, or None when no table is a copy."""
    if not copied:
        return None
    src = ", ".join(sorted(set(copied.values())))
    return (
        f"SKIP scale_stats: {', '.join(sorted(copied))} were copied from {src} by setup/scale_copy.py, so Data in play shows the scale tier's "
        "figures, and a measurement of this workspace would replace them. Fix: to measure here instead, drop those tables and run again."
    )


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
    skip = skip_message(copied_tables(spark, fq))
    if skip:
        say(skip)
        return
    now = datetime.now(timezone.utc)
    t0 = time.time()
    stats = None
    if "stats" in steps:
        cache = {}
        from databricks.sdk import WorkspaceClient

        vol = volume_rows(root, inventory_bytes(spark, fq), now, cache, lister=files_api_lister(WorkspaceClient()))
        stats = table_rows(spark, fq, now, cache=cache) + vol + sync_rows(spark, ns.lakebase_catalog or f"{c['schema']}_lb", now, ns.lakebase_schema or "public")
        say(f"MEASURED {len(stats)} objects in {time.time() - t0:.0f}s")
        write_table(spark, fq, STATS_TABLE, stats, STATS_DDL)
        write_table(spark, fq, SUMMARY_TABLE, summarize(stats, now), SUMMARY_DDL)
        for r in spark.table(f"{fq}.{SUMMARY_TABLE}").where("asset_class = 'all'").orderBy("act").collect():
            say(
                f"TOTAL {r['act']:<13} {r['objects']:>4} objects {r['bytes'] or 0:>16,} bytes {r['rows'] or 0:>14,} rows "
                f"{r['files'] or 0:>7,} files {r['pixels'] or 0:>17,} pixels {r['tiles'] or 0:>10,} tiles"
            )
        if ns.rt_warehouse_id:
            rt_read_check(ns.rt_warehouse_id, fq)
    if "runs" in steps:
        from databricks.sdk import WorkspaceClient

        w = WorkspaceClient()
        if stats is None:
            stats = [r.asDict() for r in spark.table(f"{fq}.{STATS_TABLE}").collect()]
        state = billing_state(spark)
        say(f"BILLING readable={state['ok']} posted through {state['through']} {state['error'] or ''}")
        best = biggest(candidate_runs(w))
        run_bills, update_bills, updates = {}, {}, {}
        if state["ok"]:
            run_bills = usage_by(spark, "u.usage_metadata.job_run_id", [c_["run_id"] for c_ in best.values() if not c_.get("pipeline_id")])
            for step, c_ in best.items():
                if c_.get("pipeline_id"):
                    updates[step] = update_of(w, c_["pipeline_id"], c_["task_start"], c_["task_end"])
            update_bills = usage_by(spark, "u.usage_metadata.dlt_update_id", updates.values())
        old = read_old_runs(spark, fq)
        if state["ok"]:
            run_bills.update(usage_by(spark, "u.usage_metadata.job_run_id", old_run_ids(old)))
        rows = keep_biggest(refill_old(old, run_bills, state, now), run_rows(best, stats, run_bills, update_bills, updates, state, now))
        write_table(spark, fq, RUNS_TABLE, rows, RUNS_DDL)
        for r in rows:
            say(f"RUN {r['step']:<16} {r['seconds']:>8.0f}s {r['input_bytes'] or 0:>16,} B in  cost={r['cost_usd']} ({r.get('cost_scope')}; run {r.get('run_cost_usd')})  {r['cost_note'] or ''}")
        lines = cost_lines(spark, w, state, now, read_old(spark, fq, COST_TABLE))
        write_table(spark, fq, COST_TABLE, lines, COST_DDL)
        for r in lines:
            say(f"COST {r['line']:<48} {r['dbus'] or 0:>10.2f} DBU ${r['cost_usd'] or 0:>9.2f}  through {r['usage_through']}  {r['note'] or ''}")
    say(f"scale_stats done in {time.time() - t0:.0f}s: {', '.join(steps)}")


if __name__ == "__main__":
    main()
