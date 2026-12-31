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
- Lakebase tables synced from Delta (`<name>_sync` in the Lakebase catalog): `count(*)` for the rows, and `pg_total_relation_size` (table, partitions, indexes and TOAST) for the bytes, read
  from Postgres with one read-only query over the serving task's own connection. When Postgres cannot be reached the bytes are NULL and `note` says why.
- Raw Volume folders: the land inventory's bytes for each source (the sum the land task checked), and a walk for the files.
- Everything else on the Volume (cogs, tile archives, the replay file, the scale landing folders): a walk. A PMTiles archive
  also gives its addressed tile count, read from the 127-byte header.
- Pixels (width x height x bands) of a raster object: the header of each raster file under it (rasterio; a `.vrt` mosaic is not
  counted, it holds the same pixels as its files). A FILE table (`rasters`, `scale_rasters`, `silver_scale_rasters`) shows the pixels of the files its rows
  name; the summary does not add those again. A raster that is a render of another (a hillshade, a colour relief or overlay, an RGB or false-colour picture:
  `RENDERS`), a COG folder's copy of a raster counted before it (the same file name and pixels) and a warped sidecar of a mosaic are copies: their pixels are in
  `copy_pixels`, not in `pixels`. A raw folder that holds `.tif` files is a raster, whatever its name. Tiles: the rows of a `tiles_*` or `scale_tiles_*` table, the header count of an archive.
- What counts: bytes and files are physical storage, every object counts. Rows, tiles and pixels count each dataset once (`COUNT_RULES`): not bronze, a
  serving copy, an intermediate, a Lakebase sync or a PMTiles archive of a tile table; a tile table's rows are tiles, not rows. See `DATA_IN_PLAY.md` next to this file.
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
    "source STRING, note STRING, storage STRING, counts_rows BIGINT, counts_tiles BIGINT, counts_pixels BIGINT, copy_pixels BIGINT, copy_of STRING, "
    "rule STRING, measured_at TIMESTAMP"
)
SUMMARY_DDL = (
    "act STRING, asset_class STRING, objects BIGINT, bytes BIGINT, rows BIGINT, files BIGINT, pixels BIGINT, tiles BIGINT, "
    "bytes_unknown BIGINT, bytes_delta BIGINT, bytes_volume BIGINT, bytes_lakebase BIGINT, lakebase_objects BIGINT, lakebase_rows BIGINT, uncounted_rows BIGINT, "
    "uncounted_tiles BIGINT, uncounted_pixels BIGINT, measured_at TIMESTAMP"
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
            "storage": "Where the bytes live: delta (a Delta table), volume (Volume files and tile archives) or lakebase (a synced Postgres copy)",
            "counts_rows": "1 when the object's rows are counted in the totals, 0 when its rows are held in another object (bronze, a copy, an intermediate, a pipeline log) or are tiles (a tile table's rows count as tiles). Bytes and files always count",
            "counts_tiles": "1 when the object's tiles are counted in the totals, 0 for a copy of a tile table (an archive of it, a Lakebase sync)",
            "counts_pixels": "1 when the pixels of the object's raster files are counted, 0 for a table (a FILE table names files a Volume object counts) and for a raster that is only a render",
            "copy_pixels": "Pixels of the object's raster files that are held again and not counted: a render of another raster, a warped sidecar of a mosaic, a COG copy of a file counted elsewhere. `pixels` is what is counted",
            "copy_of": "The dataset this object copies, renders or refines (its silver table, its Delta tile table, the table a Lakebase table syncs, the raster a render is made from; a comma list for a mosaic folder); NULL when it is a dataset itself",
            "rule": "The named rule that set counts_rows, counts_tiles and copy_of (dataset when none applies)",
            "measured_at": "When the task measured it (UTC)",
        },
    ),
    SUMMARY_TABLE: (
        "The totals of scale_stats for each act and asset class, and for all of an act (asset_class all) and of the demo (act all). "
        "An object shown by two acts counts in both; the act all rows count each object once. Bytes and files are those of every object. "
        "Rows, tiles and pixels count each dataset once (see counts_rows, counts_tiles and counts_pixels in scale_stats).",
        {
            "act": "An act id, or all",
            "asset_class": "vector, raster, telemetry, tiles, serving, or all",
            "objects": "Objects counted",
            "bytes": "Bytes of the objects whose size is known",
            "rows": "Rows of the tables, each dataset once: not bronze, a copy, a Lakebase sync or a pipeline log",
            "files": "Files of the Delta tables, the Volume folders and the archives",
            "pixels": "Pixels of the raster files, each raster once (Volume objects; a FILE table, a warped sidecar and a COG copy are not added again)",
            "tiles": "Tiles stored, each tileset once: the Delta tile tables, not their PMTiles archives or Lakebase copies",
            "bytes_unknown": "Objects whose size is not known (not in bytes)",
            "bytes_delta": "Of bytes: the Delta tables",
            "bytes_volume": "Of bytes: the Volume files (rasters, raw sources and tile archives)",
            "bytes_lakebase": "Of bytes: the Lakebase (Postgres) tables synced from Delta, with their indexes (pg_total_relation_size); NULL values are in bytes_unknown",
            "lakebase_objects": "Lakebase tables synced from Delta: copies of Delta tables, they take space and count in bytes",
            "lakebase_rows": "Rows held in those Lakebase copies (not in rows)",
            "uncounted_rows": "Rows held in objects that are not counted in rows (bronze, copies, Lakebase syncs, pipeline logs)",
            "uncounted_tiles": "Tiles held in tile archives and Lakebase copies (not in tiles)",
            "uncounted_pixels": "Pixels held again in sidecars and COG copies (not in pixels)",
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
    (r"^(complex_|lod_)", ("registration",), "vector"),
    (r"^(bronze_|silver_|wells|assets|federal_land|aoi_watersheds)", ("basin", "registration"), "vector"),
)
# the raw sources a land task stages, by asset class
RAW_VECTOR = ("padus_nm", "nmslo_trust", "glo_psf", "ul_sections", "padus_tx", "wbd_pecos", "wells_tx", "wells_nm", "pipelines", "overture_roads", "rrc_wellbore", "rrc_p5", "rrc_permits")
RAW_RASTER = ("naip", "naip_aoi", "naip_change", "dem", "nlcd")
# raw folders the relief task stages (1 m elevation of the leases): rasters too, but not sources the land task fetches
RAW_RASTER_STAGED = ("dem1m_escarpment", "dem1m_lease_a")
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
            if what in ("naip", "dem1m", "timelapse") or what.startswith("dem"):
                return SCALE_ACTS["raster"], "raster", "volume"
            return SCALE_ACTS["vector"], "vector", "volume"
        src = parts[1] if len(parts) > 1 else ""
        if src in (*RAW_RASTER, *RAW_RASTER_STAGED):
            return ("raster",), "raster", "volume"
        if src in RAW_TELEMETRY:
            return ("telemetry",), "telemetry", "volume"
        return ("basin", "registration"), "vector", "volume"
    return ("engines",), "serving", "volume"


# --- what counts: each dataset once ---------------------------------------------------------------------------------------------

# Bytes and files are physical storage, so every object counts in them. Rows, tiles and pixels are about the data, so a dataset is counted once, at
# the layer the demo serves it from, and each object carries the decision: `counts_rows`, `counts_tiles` and `counts_pixels` (1 or 0), `copy_of` (the
# dataset it copies or refines) and `rule` (the name of the rule below that decided). A new kind of copy is a new rule with a test;
# `suspect_copies` also names, on every run, the counted tables that hold the same number of rows, which is how a copy no rule knows shows up.
COUNTED = {"counts_rows": 1, "counts_tiles": 1}
NOT_COUNTED = {"counts_rows": 0, "counts_tiles": 0}

# the Lakebase table that serves a Delta table: `<name>_sync` copies the Delta table `<name>` unless named here (its source is a WKB copy)
LAKEBASE_OF = {"wells_sync": "wells", "federal_land_sync": "silver_federal_land", "aoi_watersheds_sync": "silver_watersheds"}
# the serving copies of a silver or gold table: the same rows, one column added or changed (an H3 cell, a slope, the geometry as WKB)
SERVING_COPIES = {
    "wells_h3": "wells",
    "wells_slope": "wells",
    "wells_proximity": "wells",
    "wells_wkb": "wells",
    "federal_land_wkb": "silver_federal_land",
    "aoi_watersheds_wkb": "silver_watersheds",
}
# a bronze table and the silver table that refines it; a bronze table with no entry feeds a silver table by a join (the Railroad Commission's
# operator and permit tables), and has a rule but no copy_of
BRONZE_TO_SILVER = {
    "bronze_wells_tx": "wells",
    "bronze_wells_nm": "wells",
    "bronze_wbd_hu4": "silver_watersheds",
    "bronze_wbd_hu8": "silver_watersheds",
    "bronze_wbd_hu12": "silver_watersheds",
    "bronze_padus_nm": "silver_federal_land",
    "bronze_padus_tx": "silver_public_land",
    "bronze_glo_psf": "silver_public_land",
    "bronze_nmslo_trust": "silver_public_land",
    "bronze_ul_sections": "silver_public_land",
    "bronze_pipelines": "silver_pipelines",
    "bronze_overture_roads": "silver_roads",
    "bronze_emit_plumes": "silver_emit_plumes",
    "bronze_scale_wells_tx": "silver_scale_wells",
    "bronze_scale_wells_nm": "silver_scale_wells",
    "bronze_scale_pipelines_rrc": "silver_scale_pipelines",
    "bronze_scale_pipelines_eia": "silver_scale_pipelines",
    "bronze_scale_leases_blm": "silver_scale_leases",
    "bronze_scale_leases_glo": "silver_scale_leases",
    "bronze_scale_surveys": "silver_scale_surveys",
    "bronze_scale_overture_building": "silver_scale_buildings",
    "bronze_scale_overture_connector": "silver_scale_connectors",
    "bronze_scale_overture_infrastructure": "silver_scale_infrastructure",
    "bronze_scale_overture_place": "silver_scale_places",
    "bronze_scale_overture_segment": "silver_scale_roads",
    "bronze_scale_overture_water": "silver_scale_water",
    "bronze_scale_naip": "silver_scale_rasters",
    "bronze_scale_dem1m": "silver_scale_rasters",
}
TILE_TABLE = re.compile(r"^(scale_)?tiles_")
# a table that holds a step's pieces on the way to a dataset (a result cut into pieces, a staging or scratch table, a render): its bytes are storage, its rows are
# not data. The pieces of a result are named `<result>_pieces`; the complex polygons' parts and H3 chips are the cut-up form of the silver features the screening reads.
INTERMEDIATE_SUFFIX = re.compile(r"_(pieces|scratch|stage|staging|render|tmp)$")
INTERMEDIATES = ("complex_parts", "complex_chips")


def _rule_lakebase_sync(r, ctx):
    """A Lakebase table synced from Delta holds the rows of its Delta table again: nothing of it counts (its bytes are not measured at all)."""
    if r["storage"] != "lakebase":
        return None
    sync = r["object"].removeprefix("lakebase/")
    return {**NOT_COUNTED, "copy_of": LAKEBASE_OF.get(sync, sync.removesuffix(SYNC_SUFFIX))}


SERIES_STEP = re.compile(r"^tiles/([a-z0-9_]+)/([0-9]+(?:T[0-9.]+Z?)?)\.pmtiles$")


def archive_tileset(obj):
    """The tileset an archive holds, as the tile view names it: `tiles/slope.pmtiles` is `slope`, and the step `tiles/naip_lease_a/2012.pmtiles` of a tile
    series is `naip_lease_a_2012` (the series and its token)."""
    m = SERIES_STEP.match(obj)
    return f"{m.group(1)}_{m.group(2)}" if m else obj.rsplit("/", 1)[-1].removesuffix(".pmtiles")


def _rule_legacy_archive(r, ctx):
    """A per-year archive (`tiles/<series>_<token>.pmtiles`) that a tile series now holds as a step is legacy: it is kept for apps that still read it, and nothing of
    it counts. An archive with no step in a series is the only copy and is not legacy."""
    new = ctx["steps"].get(archive_tileset(r["object"])) if r["kind"] == "archive" and not SERIES_STEP.match(r["object"]) else None
    return {**NOT_COUNTED, "copy_of": new} if new else None


def _rule_tile_archive(r, ctx):
    """A PMTiles archive holds the tiles of a tileset that a Delta tile table holds as rows: the table counts, the archive is its copy.
    An archive of a tileset no tile table holds is the only copy, and counts."""
    if r["kind"] != "archive":
        return None
    held = ctx["tilesets"].get(archive_tileset(r["object"]))
    if not held:
        return None
    return {**NOT_COUNTED, "copy_of": held[0]}


def _rule_tile_table(r, ctx):
    """A tile table's rows are tiles: they count as tiles, not as rows (a row is a record of a dataset)."""
    if r["kind"] == "table" and r["storage"] == "delta" and TILE_TABLE.match(r["object"]):
        return {"counts_rows": 0, "counts_tiles": 1, "copy_of": None}
    return None


def _rule_intermediate(r, ctx):
    """A step's pieces, staging or scratch table (`change_pieces`, `<x>_scratch`, `complex_parts`): storage, not data. `copy_of` is the result the pieces make, when the name says."""
    if r["kind"] != "table" or r["storage"] != "delta":
        return None
    name = r["object"]
    if not (INTERMEDIATE_SUFFIX.search(name) or name in INTERMEDIATES):
        return None
    result = name.removesuffix("_pieces") + "_polygons" if name.endswith("_pieces") else None
    return {**NOT_COUNTED, "copy_of": result if result in ctx["tables"] else None}


def _rule_bronze(r, ctx):
    """A bronze table is the landed form of a silver table: its rows are counted once, in the silver or gold table the demo serves."""
    if r["kind"] != "table" or not r["object"].startswith("bronze_"):
        return None
    target = BRONZE_TO_SILVER.get(r["object"])
    return {**NOT_COUNTED, "copy_of": target if target in ctx["tables"] else None}


def _rule_raw_landing(r, ctx):
    """`telemetry_raw` is the table the readings land in; `telemetry` is the same rows with the payload unpacked."""
    if r["kind"] == "table" and r["object"] == "telemetry_raw" and "telemetry" in ctx["tables"]:
        return {**NOT_COUNTED, "copy_of": "telemetry"}
    return None


def _rule_serving_copy(r, ctx):
    """A serving copy of a silver or gold table has its rows: counted once, in the table it copies."""
    target = SERVING_COPIES.get(r["object"]) if r["kind"] == "table" else None
    return {**NOT_COUNTED, "copy_of": target} if target in ctx["tables"] else None


def _rule_lod_band(r, ctx):
    """`lod_<x>` is a silver table's geometry again in four simplified bands, for the tile builders: the features are counted once, in `silver_<x>`."""
    if r["kind"] == "table" and r["object"].startswith("lod_") and f"silver_{r['object'][4:]}" in ctx["tables"]:
        return {**NOT_COUNTED, "copy_of": f"silver_{r['object'][4:]}"}
    return None


def _rule_pipeline_log(r, ctx):
    """A pipeline's event log is bookkeeping of the pipeline, not data of the demo (its bytes are still storage)."""
    return {**NOT_COUNTED, "copy_of": None} if r["kind"] == "table" and r["object"].startswith("event_log_") else None


def _rule_render(r, ctx):
    """A raster made only of renders (a hillshade or colour relief of a DEM, an RGB or false-colour picture of imagery, a colour overlay of a slope) holds no pixels of its own:
    its bytes count, its pixels are `copy_pixels`, and `copy_of` names what it is made from."""
    if r["kind"] == "volume" and r.get("copy_pixels") and not r["pixels"] and r.get("_copy_kinds") == {"render"}:
        return {**COUNTED, "counts_pixels": 0, "copy_of": r["copy_of"]}
    return None


def _rule_raster_copies(r, ctx):
    """A folder of rasters some of which another object holds too (a warped sidecar of a mosaic, a COG copy of a raw file, a render): those pixels are `copy_pixels`,
    the rest count; `copy_of` lists what the copies are of."""
    if r["kind"] == "volume" and r.get("copy_pixels"):
        return {**COUNTED, "counts_pixels": 0 if not r["pixels"] else 1, "copy_of": r["copy_of"]}
    return None


# in this order: the first that answers decides
COUNT_RULES = (
    ("lakebase_sync", _rule_lakebase_sync),
    ("legacy_archive", _rule_legacy_archive),
    ("tile_archive", _rule_tile_archive),
    ("tile_table", _rule_tile_table),
    ("intermediate", _rule_intermediate),
    ("bronze", _rule_bronze),
    ("raw_landing", _rule_raw_landing),
    ("serving_copy", _rule_serving_copy),
    ("lod_band", _rule_lod_band),
    ("pipeline_log", _rule_pipeline_log),
    ("render", _rule_render),
    ("raster_copies", _rule_raster_copies),
)


def decide_counts(stats, tilesets=None):
    """Set `counts_rows`, `counts_tiles`, `copy_of` and `rule` of each `scale_stats` row by `COUNT_RULES`, and return the rows.

    `tilesets` is `{tileset: (tile table, tiles)}` of the Delta tile tables (`tile_sets`). A row no rule answers is a dataset of its own."""
    steps = {archive_tileset(r["object"]): r["object"] for r in stats if r["kind"] == "archive" and SERIES_STEP.match(r["object"])}  # tileset -> its series step
    ctx = {"tilesets": tilesets or {}, "steps": steps, "tables": {r["object"] for r in stats if r["kind"] == "table" and r["storage"] == "delta"}}
    for r in stats:
        for name, rule in COUNT_RULES:
            got = rule(r, ctx)
            if got is not None:
                r.update(got, rule=name)
                break
        else:
            r.update(COUNTED, copy_of=r.get("copy_of") if r["kind"] == "volume" else None, rule="dataset")
        if r["rule"] == "tile_archive":
            held = ctx["tilesets"][archive_tileset(r["object"])]
            r["note"] = "; ".join(x for x in (r.get("note"), f"the tiles are those of `{held[0]}` ({held[1]:,} rows)") if x)
        elif r["rule"] == "legacy_archive":
            r["note"] = "; ".join(x for x in (r.get("note"), f"legacy: the tile series step `{r['copy_of']}` holds these tiles; kept for apps that still read this file") if x)
    return stats


def suspect_copies(stats, min_rows=10_000):
    """`[[object, ...]]`: the counted tables that hold the same number of rows (at least `min_rows`). Two datasets with the same count are rare; a copy no rule knows
    is the usual reason, so each group is printed and a test keeps the last run's list empty."""
    by = {}
    for r in stats:
        if r["kind"] == "table" and r["counts_rows"] and (r["rows"] or 0) >= min_rows:
            by.setdefault(r["rows"], []).append(r["object"])
    return [sorted(v) for v in by.values() if len(v) > 1]


def tile_sets(spark, fq, stats):
    """`{tileset: (tile table, tiles)}` read from the tile tables of the stats rows (`tiles_*`, `scale_tiles_*`). A table keyed by a DATE (a `vintage` column) or a
    year names each slice `<tileset>_<year>`, as the view names it. A table that cannot be read gives none, and its archives count."""
    out = {}
    for r in stats:
        name = r["object"]
        if r["kind"] != "table" or r["storage"] != "delta" or not TILE_TABLE.match(name):
            continue
        try:
            cols = spark.table(f"{fq}.`{name}`").columns
            if "tileset" not in cols:
                continue
            by_year = "year(vintage)" if "vintage" in cols else "year" if "year" in cols else None
            keys = ["tileset", f"{by_year} AS year"] if by_year else ["tileset"]
            groups = ["tileset", by_year] if by_year else ["tileset"]
            for g in spark.sql(f"SELECT {', '.join(keys)}, count(*) AS n FROM {fq}.`{name}` GROUP BY {', '.join(groups)}").collect():
                out[f"{g['tileset']}_{g['year']}" if by_year else g["tileset"]] = (name, int(g["n"]))
        except Exception as exc:  # noqa: BLE001 - the archives of an unread table count instead
            say(f"TILESETS {name}: not read ({type(exc).__name__}: {str(exc)[:120]}); its archives count")
    return out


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

# A raster rendered from another raster (a hillshade or colour relief of a DEM, a false-colour or RGB picture of imagery, a colour overlay of a slope) holds
# no pixels of its own: its bytes count, its pixels are `copy_pixels`, and `copy_of` names what it is made from. (regex on the path under the Volume, source)
# A computed layer (a slope, an NDVI, a change) is data and is not here.
RENDERS = (
    (r"^cogs/slope_overlay_10m", "cogs/slope_pct_10m.cog"),
    (r"^cogs/hillshade_10m", "cogs/dem_10m.cog"),
    (r"^cogs/naip_\d+_rgb", "raw/naip"),
    (r"^cogs/change/naip_\d+_rgb", "raw/naip_change"),
    (r"^cogs/relief/cir_", "raw/naip"),
    (r"^cogs/relief/relief_10m_basin", "cogs/dem_10m.cog"),
    (r"^cogs/relief/(relief|lrm)\w*(lease_a|smooth)", "raw/dem1m_lease_a"),
    (r"^cogs/relief/(relief|lrm)", "raw/dem1m_escarpment"),
    (r"^cogs/scale/slope_overlay", "cogs/scale/slope_1m"),
    (r"^cogs/scale/naip_\d+_rgb", "raw/scale/naip"),
)


def render_source(rel):
    """What the raster at `rel` (a path under the Volume root) is a render of, or None when it holds data of its own."""
    return next((src for pattern, src in RENDERS if re.search(pattern, rel)), None)


def holds_rasters(path):
    """Whether a folder holds a raster file (`.tif`, `.tiff`, `.cog`): a raw folder that does is a raster whatever its name says."""
    for _, dirs, names in os.walk(path):
        dirs[:] = [d for d in dirs if not d.startswith((".", "_gbx_manifest"))]
        if any(n.lower().endswith(RASTER_EXT) for n in names):
            return True
    return False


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


def raster_key(path, pixels):
    """What makes two raster files one raster: the same file name and the same pixels (a COG copy of a file keeps its name and its grid; some are named
    `<name>.tif.cog`, and that is the same name)."""
    name = os.path.basename(path)
    return (name[: -len(".cog")] if name.lower().endswith((".tif.cog", ".tiff.cog")) else name), pixels


def count_pixels(paths, cache, seen, owner="", root=None, workers=16):
    """`(counted, copies, unreadable, copy_of)` over raster files.

    A file under `root` that is a render of another raster (`RENDERS`) is a copy, and so is a file whose name and pixels are already in `seen` (a raster
    another object counted). Their pixels are in `copies`, not `counted`, and `copy_of` is `{source: kind}` (kind: render or copy). `seen` maps what a counted file
    is to the object that counted it, and is added to, so the objects of one run are counted in the order they are given."""
    pixels_of(paths, cache, workers)
    known = dict(seen)  # what other objects counted: two files of one object with the same name (one in each part folder) are two rasters
    counted = copies = bad = 0
    sources = {}
    for p in paths:
        px = cache.get(p)
        if not px:
            bad += px is None
            continue
        made_from = render_source(os.path.relpath(p, root)) if root else None
        key = raster_key(p, px)
        if made_from:
            copies += px
            sources[made_from] = "render"
        elif key in known:
            copies += px
            sources.setdefault(known[key], "copy")
        else:
            seen.setdefault(key, owner)
            counted += px
    return counted, copies, bad, sources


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
        tiles = n if TILE_TABLE.match(name) else None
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


def pg_sizes(connect, pg_schema="public"):
    """`{table: bytes}` of the tables of a Postgres schema, each with its indexes and TOAST (`pg_total_relation_size`): one read-only query.

    A synced table is a partitioned table whose rows are in partitions of another schema, and the parent itself holds 0 bytes: its size is the sum over the leaves
    of its partition tree. `connect()` returns a Postgres connection."""
    with connect() as conn:
        cur = conn.cursor()
        cur.execute(
            "SELECT c.relname, CASE WHEN c.relkind = 'p' THEN (SELECT COALESCE(sum(pg_total_relation_size(t.relid)), 0) FROM pg_partition_tree(c.oid) t WHERE t.isleaf) "
            "ELSE pg_total_relation_size(c.oid) END FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = %s AND c.relkind IN ('r', 'p')",
            (pg_schema,),
        )
        return {name: int(size) for name, size in cur.fetchall()}


def lakebase_sizes(w, project, branch="", database="", pg_schema="public", log=None):
    """`({table: bytes}, why)`: the sizes of the Lakebase tables, read with the serving task's own connection (`serving_task.Lakebase`: the project's read-write
    compute, a short-lived credential of the run-as user, `sslmode=require`). Nothing is written. `why` says what could not be read (then the sizes are `{}`)."""
    if not project:
        return {}, "no Lakebase project is configured (--lakebase-project)"
    try:
        from serving_task import Lakebase

        lb = Lakebase(w, project, branch, database, "", log=log or say, schema="" if pg_schema == "public" else pg_schema)
        lb.require_project()
        lb.resolve()
        return pg_sizes(lb.connect, lb.pg_schema), None
    except Exception as exc:  # noqa: BLE001 - the sizes stay unknown, with the reason, and the task goes on
        return {}, f"{type(exc).__name__}: {str(exc)[:160]}"


def sync_rows(spark, catalog, now, schema="public", sizes=None, why=None):
    """The `scale_stats` rows of the Lakebase tables synced into a Unity Catalog catalog (`<name>_sync`): their rows, and their size when `sizes` (Postgres, from
    `lakebase_sizes`) has it. A table with no size says why in its note.

    A catalog that is not there (no Lakebase yet) gives no row.
    """
    sizes = sizes or {}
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
            note = "a Lakebase (Postgres) table synced from Delta; its size is pg_total_relation_size (table, partitions, indexes and TOAST)"
            if name not in sizes:
                note = f"a Lakebase (Postgres) table synced from Delta; its size was not read: {why or 'the table is not in the Postgres schema'}"
        except Exception as exc:  # noqa: BLE001 - a row with a note, not a stop
            n, note = None, f"not counted: {type(exc).__name__}: {str(exc)[:120]}"
        tiles = n if TILE_TABLE.match(name) else None
        size = sizes.get(name)
        out.append(row(acts, cls, f"lakebase/{name}", "table", size, n, None, tiles, "count+pg_size" if size is not None else "count", note, now))
    return out


def row(acts, cls, obj, kind, size, rows_, files, tiles, source, note, now, pixels=None, copy_pixels=None):
    """One `scale_stats` row. The counting columns start as 'a dataset of its own' (`decide_counts` sets them from the rules); a table's pixels are
    never counted (a FILE table names files a Volume object counts)."""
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
        "storage": "lakebase" if obj.startswith("lakebase/") else ("delta" if kind == "table" else "volume"),
        **COUNTED,
        "counts_pixels": 0 if kind == "table" else 1,
        "copy_pixels": None if copy_pixels is None else int(copy_pixels),
        "copy_of": None,
        "rule": "dataset",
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


def vrt_members(vrt_path, inside):
    """`{path: pixels}` of the sources of a VRT that lie under `inside` (bands x the width x height of each source rectangle), from its XML alone: the
    mosaic's own files, each source rectangle once (a repeat of the same rectangle of the same band is one), and nothing for a source elsewhere
    (counted by its own object)."""
    import xml.etree.ElementTree as ET

    root = ET.parse(vrt_path).getroot()
    base = os.path.dirname(os.path.abspath(vrt_path))
    inside = os.path.abspath(inside)
    members, once = {}, set()
    for band_no, band in enumerate(root.iter("VRTRasterBand")):
        for src in band:
            name, rect = src.find("SourceFilename"), src.find("SrcRect")
            if name is None or rect is None or not (name.text or "").strip():
                continue
            text = name.text.strip()
            path = os.path.normpath(os.path.join(base, text)) if name.get("relativeToVRT") == "1" or not os.path.isabs(text) else text
            if not path.startswith(inside + os.sep):
                continue
            x, y = int(float(rect.get("xSize", 0))), int(float(rect.get("ySize", 0)))
            if (band_no, path, rect.get("xOff"), rect.get("yOff"), x, y) in once:
                continue
            once.add((band_no, path, rect.get("xOff"), rect.get("yOff"), x, y))
            members[path] = members.get(path, 0) + x * y
    return members


def vrt_pixels(vrt_path, inside):
    """Pixels of the sources of a VRT that lie under `inside` (see `vrt_members`)."""
    return sum(vrt_members(vrt_path, inside).values())


def summarized_stats(path, lister, seen=None, owner="", root=None):
    """`(bytes, files, pixels, copy_pixels, copy_of, note)` of a SUMMARIZED folder: one listing for the bytes and files, the VRTs in it for the pixels.

    A mosaic's pixels are those of its member files, each counted once across all the VRTs of the folder. Not counted, as `copy_pixels`: a member that is a render
    of another raster (`RENDERS`), a member in a `_warped` folder (a reprojected sidecar of a mosaic) and a member whose name and pixels are in `seen` (a COG copy
    of a raster another object counted). `copy_of` is `{source: kind}`."""
    seen = {} if seen is None else seen
    root = root or os.path.dirname(os.path.dirname(os.path.abspath(path)))
    size, files = listing_stats(lister, path)
    vrts = sorted(os.path.join(path, n) for n in os.listdir(path) if n.endswith(".vrt"))
    members = {}
    for v in vrts:
        for m, px in vrt_members(v, path).items():
            members[m] = max(members.get(m, 0), px)
    known = dict(seen)
    pixels = copies = 0
    sources = {}
    for m, px in sorted(members.items()):
        key = raster_key(m, px)
        folders = os.path.relpath(m, path).split(os.sep)[:-1]
        warped = next((f for f in folders if "_warped" in f), None)
        made_from = render_source(os.path.relpath(m, root))
        if made_from:
            copies += px
            sources[made_from] = "render"
        elif warped:
            copies += px
            sources.setdefault(os.path.join(os.path.relpath(path, root), warped.split("_warped")[0]), "copy")
        elif key in known:
            copies += px
            sources.setdefault(known[key], "copy")
        else:
            seen.setdefault(key, owner)
            pixels += px
    note = (f"sized from one Files API listing; pixels from the source rectangles of {len(vrts)} mosaic VRT(s) in it, each file once"
            + (f"; {copies} pixels of renders, warped sidecars and COG copies of other rasters are not counted" if copies else ""))
    return size, files, pixels, copies, sources, note


def files_api_lister(w):
    """A `lister` over the Files API: one paginated listing per folder, each entry with its size (no stat per file)."""

    def lister(d):
        return [(e.path, bool(e.is_directory), e.file_size) for e in w.files.list_directory_contents(d.rstrip("/") + "/")]

    return lister


def mark_copies(r, sources):
    """Record on a Volume row what its not-counted pixels are copies of: `copy_of` (the sources, a comma list) and the kinds, for `decide_counts`."""
    if sources:
        r["copy_of"] = ",".join(sorted(sources))
        r["_copy_kinds"] = set(sources.values())


def volume_rows(root, inv, now, cache=None, lister=None):
    """The `scale_stats` rows of the Volume: `raw/<source>` (a source of the land inventory takes its bytes), `raw/scale/<folder>`, `cogs/*`, `tiles/*.pmtiles` and the steps of each tile series (`tiles/<series>/<token>.pmtiles`), `replay`.

    The raw folders come first, so a raster the COG folders hold again (the same name and pixels) is the COG's copy: its pixels are in `copy_pixels`."""
    out = []
    cache = {} if cache is None else cache
    seen = {}  # (file name, pixels) -> the object that counted it

    def add(rel, size_override=None, source="volume_walk"):
        path = os.path.join(root, rel)
        t0 = time.time()
        acts, cls, kind = classify_path(rel)
        if cls != "raster" and kind == "volume" and rel.startswith("raw/") and os.path.isdir(path) and holds_rasters(path):
            # a raw folder with raster files in it is a raster, whatever its name: a new one is not counted as a vector by default
            acts, cls = (SCALE_ACTS["raster"] if rel.startswith("raw/scale/") else ("raster",)), "raster"
        if rel in SUMMARIZED and lister is not None and os.path.isdir(path):
            size, files, pixels, copies, sources, note = summarized_stats(path, lister, seen, rel, root)
            r = row(acts, cls, rel, kind, size, None, files, None, "files_api_listing", note, now, pixels=pixels, copy_pixels=copies)
            mark_copies(r, sources)
            out.append(r)
            print(f"VOLUME {rel}: {files} files, {size} bytes, {pixels} pixels ({copies} in copies), from a listing ({time.time() - t0:.1f}s)", flush=True)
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
        pixels = copies = None
        sources = {}
        if cls == "raster" and kind == "volume":
            pixels, copies, bad, sources = count_pixels(raster_files(path), cache, seen, rel, root)
            if bad:
                note = "; ".join(x for x in (note, f"pixels: {bad} file(s) did not open") if x)
            if copies:
                note = "; ".join(x for x in (note, f"{copies} pixels are renders or COG copies of rasters counted elsewhere: not counted here") if x)
        r = row(acts, cls, rel, kind, size, None, files, tiles, source, note, now, pixels=pixels, copy_pixels=copies)
        mark_copies(r, sources)
        out.append(r)
        print(f"VOLUME {rel}: {files} files, {size} bytes{'' if pixels is None else f', {pixels} pixels ({copies} in copies)'} ({time.time() - t0:.1f}s)", flush=True)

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
                elif top == "tiles" and os.path.isfile(os.path.join(folder, name, "series.json")):
                    # a tile series: a folder of `<token>.pmtiles` steps and a `series.json` root; each step is an archive
                    for step in _children(os.path.join(folder, name)):
                        if step.endswith(".pmtiles"):
                            add(f"tiles/{name}/{step}")
    if os.path.isdir(os.path.join(root, "replay")):
        add("replay")
    return out


def summarize(stats, now):
    """The `scale_summary` rows: each act and asset class, each act in all, and the whole demo.

    Bytes, files and objects are those of every object (physical storage), split by where they live. Rows, tiles and pixels are those of the objects that
    count them (`counts_rows`, `counts_tiles`, `counts_pixels`); what the others hold is in the `uncounted_*` columns, so a copy is shown, not hidden."""
    buckets = {}
    zero = {"objects": 0, "bytes": 0, "rows": 0, "files": 0, "pixels": 0, "tiles": 0, "bytes_unknown": 0, "bytes_delta": 0, "bytes_volume": 0, "bytes_lakebase": 0,
            "lakebase_objects": 0, "lakebase_rows": 0, "uncounted_rows": 0, "uncounted_tiles": 0, "uncounted_pixels": 0}

    def put(act, cls, r):
        b = buckets.setdefault((act, cls), dict(zero))
        b["objects"] += 1
        if r["bytes"] is None:
            b["bytes_unknown"] += 1
        else:
            b["bytes"] += r["bytes"]
            b["bytes_" + r.get("storage", "delta" if r["kind"] == "table" else "volume")] += r["bytes"]
        b["files"] += r["files"] or 0
        if r.get("counts_rows", 1):
            b["rows"] += r["rows"] or 0
        else:
            b["uncounted_rows"] += r["rows"] or 0
        if r.get("counts_tiles", 1):
            b["tiles"] += r.get("tiles") or 0
        else:
            b["uncounted_tiles"] += r.get("tiles") or 0
        # a FILE table names the files a Volume object already counts: its pixels are not added again
        if r.get("counts_pixels", 0 if r["kind"] == "table" else 1):
            b["pixels"] += r.get("pixels") or 0
        b["uncounted_pixels"] += r.get("copy_pixels") or 0
        if r.get("storage") == "lakebase":
            b["lakebase_objects"] += 1
            b["lakebase_rows"] += r["rows"] or 0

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
    "tiles": ("silver_", "lod_", "complex_"),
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
    ap.add_argument("--lakebase-project", default="", help="the Lakebase project whose synced tables are sized (read-only, pg_total_relation_size); empty: sizes stay unknown")
    ap.add_argument("--lakebase-branch", default="", help="its branch; empty is the project's default branch")
    ap.add_argument("--lakebase-database", default="", help="its database; empty is the branch's first")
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
        pg_schema = ns.lakebase_schema or "public"
        sizes, why = lakebase_sizes(WorkspaceClient(), ns.lakebase_project, ns.lakebase_branch, ns.lakebase_database, pg_schema)
        say(f"LAKEBASE sizes: {len(sizes)} Postgres tables read" + (f"; not read: {why}" if why else ""))
        stats = table_rows(spark, fq, now, cache=cache) + vol + sync_rows(spark, ns.lakebase_catalog or f"{c['schema']}_lb", now, pg_schema, sizes, why)
        say(f"MEASURED {len(stats)} objects in {time.time() - t0:.0f}s")
        decide_counts(stats, tile_sets(spark, fq, stats))
        for rule in sorted({r["rule"] for r in stats}):
            hit = [r for r in stats if r["rule"] == rule]
            say(f"RULE {rule:<14} {len(hit):>4} objects {sum(r['rows'] or 0 for r in hit):>14,} rows {sum(r['tiles'] or 0 for r in hit):>10,} tiles")
        for group in suspect_copies(stats):
            say(f"SUSPECT COPIES: {', '.join(group)} hold the same number of rows and all count. Fix: if one copies another, add a rule to COUNT_RULES.")
        write_table(spark, fq, STATS_TABLE, stats, STATS_DDL)
        write_table(spark, fq, SUMMARY_TABLE, summarize(stats, now), SUMMARY_DDL)
        for r in spark.table(f"{fq}.{SUMMARY_TABLE}").where("asset_class = 'all'").orderBy("act").collect():
            say(
                f"TOTAL {r['act']:<13} {r['objects']:>4} objects {r['bytes'] or 0:>16,} bytes {r['rows'] or 0:>14,} rows "
                f"{r['files'] or 0:>7,} files {r['pixels'] or 0:>17,} pixels {r['tiles'] or 0:>10,} tiles "
                f"(held again, not counted: {r['uncounted_rows'] or 0:,} rows, {r['uncounted_tiles'] or 0:,} tiles, {r['uncounted_pixels'] or 0:,} pixels)"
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
