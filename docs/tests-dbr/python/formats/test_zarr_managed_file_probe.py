"""Probe: can a FILE MANAGED table row own a Zarr zip snapshot (gates G1 to G3 of the delivery recipe)?

What: a synthetic cube is zipped on a Volume with ``gbx_zarr_export(method="zip")`` (timed), the zip is ingested into a
``FILE MANAGED`` column with ``create_file`` (G1), read back by GDAL ``/vsizip/`` and ``zarr.storage.ZipStore`` through the
FILE's own path (G2), then the row is deleted and the table vacuumed to see whether the bytes leave the FileSpace Volume
(G3). G4 (browser range reads) and G5 (a SQL warehouse reads the row) are run from the host, against the schema this
test keeps (``GBX_ZARR_PROBE_KEEP``).

Run it on a DBR 19 dedicated cluster with ``spark.databricks.fileReferenceCreationMode=MANAGED`` in the cluster config
(``gbx:test:python-dbr --new-cluster --spark-conf ...``) and ``spark.databricks.delta.retentionDurationCheck.enabled=false``.
Each gate records one JSON line to the results file, so a failing gate does not hide the others:
``<GBX_ZARR_PROBE_RESULTS_DIR>/<runtime tag>-zarr_managed_probe.json``. A gate that fails is data, not a failed test.
When the workspace has no FILE type, G1 to G3 record ``PRECONDITION MISSING`` and the zip timing still runs.

Environment: ``GBX_ZARR_PROBE_SIZES_MB`` (default ``50``: a pyramid; every other size is a plain store of random float32),
``GBX_ZARR_PROBE_GATES`` (default ``G0,Z,G1,G2,G3``; ``S`` is the read and write split of the zip export), ``GBX_ZARR_PROBE_KEEP`` (a schema named ``gbx_zarr_probe_...`` that is kept, so a
SQL warehouse can read it; without it the schema, its tables and its Volume are dropped).
"""

import hashlib
import math
import os
import re
import shutil
import sys
import tempfile
import threading
import time
import uuid
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from databricks.labs.gbx.ds._scratch import new_scratch_dir, remove_scratch_dir  # noqa: E402
from _helpers import copy_tree  # noqa: E402
from _records import Recorder, runtime_tag  # noqa: E402

CATALOG = os.environ.get("GBX_GPQ_TEST_CATALOG", "geospatial_docs")
RESULTS_DIR = os.environ.get("GBX_ZARR_PROBE_RESULTS_DIR", "/Volumes/geospatial_docs/geobrix/sample-data/zarr-cubes-t23/results")
KEEP_PREFIX = "gbx_zarr_probe_"
SUITE = "zarr_managed_probe"
VAR = "t2m"
NY = NX = 1024
STEP_BYTES = NY * NX * 4  # one float32 step
SPLIT_STEPS = 30  # the many-small-objects pyramid of gate S: unsharded, so each 256 x 256 chunk is one object
SPLIT_PLAIN_MB = 500
SWEEP_THREADS = (8, 32, 64, 128)  # reader and lister threads of the sweep in gate S
PYRAMID_STEPS = 10  # a native pyramid of 10 steps of 1024 x 1024 is about 49 MB (measured: 9 steps gave 44 MB)
MAX_BINARY = 2**31 - 1  # a BINARY column, and the binaryFile reader, hold at most this many bytes


def sizes_mb():
    return [int(x) for x in os.environ.get("GBX_ZARR_PROBE_SIZES_MB", "50").split(",") if x.strip()]


def wanted(gate: str) -> bool:
    return gate in os.environ.get("GBX_ZARR_PROBE_GATES", "G0,Z,G1,G2,G3").split(",")


def label(mb: int) -> str:
    return f"{mb}mb"


def keep_schema(name):
    """The schema a kept run uses, checked before any SQL: the run drops it with CASCADE, so it must be its own."""
    if not name:
        return None
    if not re.fullmatch(KEEP_PREFIX + r"[a-z0-9_]+", name):
        raise ValueError(
            f"GBX_ZARR_PROBE_KEEP={name!r} is not a schema this probe may drop: its name must start with {KEEP_PREFIX!r} "
            f"and hold only lower-case letters, digits and underscores. Fix: pass a name such as {KEEP_PREFIX}keep1."
        )
    return name


def tree_bytes(root: str) -> int:
    """The bytes of every file under ``root`` (0 when it does not exist)."""
    total = 0
    for base, _, files in os.walk(root):
        for f in files:
            try:
                total += os.path.getsize(os.path.join(base, f))
            except OSError:
                pass
    return total


def mb(n) -> float:
    return round(n / 1e6, 1)


def short(e: BaseException, n: int = 1500) -> str:
    return f"{type(e).__name__}: {e}"[:n]


class Sampler(threading.Thread):
    """Peak memory of this (driver) node, sampled twice a second: the node's used memory and this process's RSS."""

    def __init__(self):
        super().__init__(daemon=True)
        self.stop = threading.Event()
        self.used = self.rss = 0
        try:
            import psutil

            self.ps = psutil
        except ImportError:
            self.ps = None

    def run(self):
        if self.ps is None:
            return
        me = self.ps.Process()
        while not self.stop.is_set():
            self.used = max(self.used, self.ps.virtual_memory().used)
            self.rss = max(self.rss, me.memory_info().rss)
            self.stop.wait(0.5)

    def __enter__(self):
        self.start()
        return self

    def __exit__(self, *exc):
        self.stop.set()
        self.join(2)

    def result(self) -> dict:
        return {"driver_node_used_peak_mb": mb(self.used), "driver_python_rss_peak_mb": mb(self.rss)}


def _ui(spark):
    import requests

    base, app = spark.sparkContext.uiWebUrl, spark.sparkContext.applicationId
    return lambda path: requests.get(f"{base}/api/v1/applications/{app}/{path}", timeout=15).json()


def last_stage_id(spark) -> int:
    try:
        return max((st["stageId"] for st in _ui(spark)("stages")), default=-1)
    except Exception:  # noqa: BLE001
        return -1


def stage_peaks(spark, after: int) -> list:
    """The peaks of each stage run since stage ``after``: its executors' JVM heap peak and the task summary's peak
    execution memory and input bytes. A per-stage figure, unlike the executors' cumulative ones (best effort)."""
    try:
        get = _ui(spark)
        out = []
        for st in get("stages"):
            if st["stageId"] <= after or st.get("status") != "COMPLETE":
                continue
            p = st.get("peakExecutorMetrics") or {}
            row = {"stage": st["stageId"], "tasks": st.get("numCompleteTasks"), "input_mb": mb(st.get("inputBytes", 0)),
                   "jvm_heap_peak_mb": mb(p.get("JVMHeapMemory", 0)), "jvm_offheap_peak_mb": mb(p.get("JVMOffHeapMemory", 0))}  # fmt: skip
            try:
                q = get(f"stages/{st['stageId']}/{st['attemptId']}/taskSummary?quantiles=1.0")
                row["task_peak_execution_mb"] = mb(q["peakExecutionMemory"][0])
                row["task_input_max_mb"] = mb(q["inputMetrics"]["bytesRead"][0])
            except Exception as e:  # noqa: BLE001
                row["task_summary_error"] = short(e, 120)
            out.append(row)
        return out
    except Exception as e:  # noqa: BLE001
        return [{"error": short(e, 300)}]


def executor_peaks(spark) -> list:
    """Each executor's peak memory so far, from the Spark UI's REST API on the driver (best effort)."""
    try:
        import requests

        base = spark.sparkContext.uiWebUrl
        app = spark.sparkContext.applicationId
        out = []
        for e in requests.get(f"{base}/api/v1/applications/{app}/executors", timeout=15).json():
            p = e.get("peakMemoryMetrics") or {}
            out.append(
                {
                    "id": e["id"],
                    "jvm_heap_peak_mb": mb(p.get("JVMHeapMemory", 0)),
                    "jvm_offheap_peak_mb": mb(p.get("JVMOffHeapMemory", 0)),
                    "process_tree_rss_peak_mb": mb(p.get("ProcessTreeJVMRSSMemory", 0)),
                    "max_memory_mb": mb(e.get("maxMemory", 0)),
                    "failed_tasks": e.get("failedTasks"),
                    "gc_s": round(e.get("totalGCTime", 0) / 1000, 1),
                }
            )
        return out
    except Exception as e:  # noqa: BLE001 - a measurement that cannot be taken is reported, never fatal
        return [{"error": short(e, 300)}]


# --- the synthetic cubes -------------------------------------------------------------------------------------------


def build_store(root: str, steps: int, seed: int = 1) -> str:
    """A plain v3 store of ``steps`` random float32 steps of 1024 x 1024 (random: it does not compress, so the zip's
    size is the data's), uncompressed, with the time and coordinate arrays of a ERA5-like grid at 0.01 degrees."""
    import zarr

    g = zarr.open_group(root, mode="w", zarr_format=3)
    t = g.create_array("time", shape=(steps,), chunks=(steps,), dtype="i8", dimension_names=("time",),
                       attributes={"units": "hours since 2021-08-26T00:00:00", "calendar": "standard"})  # fmt: skip
    t[:] = np.arange(steps)
    for name, vals, units in (
        ("latitude", 34.995 - 0.01 * np.arange(NY), "degrees_north"),
        ("longitude", -99.995 + 0.01 * np.arange(NX), "degrees_east"),
    ):
        a = g.create_array(name, shape=vals.shape, chunks=vals.shape, dtype="f8", dimension_names=(name,), attributes={"units": units})  # fmt: skip
        a[:] = vals
    v = g.create_array(VAR, shape=(steps, NY, NX), chunks=(1, 512, NY), dtype="f4", compressors=None, fill_value=float("nan"),
                       dimension_names=("time", "latitude", "longitude"))  # fmt: skip
    rng = np.random.default_rng(seed)
    for k in range(steps):
        v[k] = rng.random((NY, NX), dtype=np.float32)
    return root


def finest_level(names) -> "str | None":
    """The finest level of a native pyramid's zip entry names (level 0 holds the source's cells, each higher
    number halves them), None for a plain store."""
    levels = [int(m.group(1)) for n in names if (m := re.fullmatch(rf"(\d+)/{VAR}/zarr\.json", n))]
    return str(min(levels)) if levels else None


# --- the module's state: one schema, one Volume, the gates' results -------------------------------------------------


@pytest.fixture(scope="module")
def probe(request, spark_with_geobrix):
    spark = spark_with_geobrix
    keep = keep_schema(os.environ.get("GBX_ZARR_PROBE_KEEP"))  # refused before any SQL runs
    schema = keep or KEEP_PREFIX + uuid.uuid4().hex[:8]
    where = f"{CATALOG}.{schema}"
    reporter = request.config.pluginmanager.get_plugin("terminalreporter")
    emit = reporter.write_line if reporter is not None else print
    import importlib.metadata
    import pyspark

    info = {"dbr": os.environ.get("DATABRICKS_RUNTIME_VERSION", "unknown"), "spark": spark.version, "schema": where,
            "geobrix": importlib.metadata.version("geobrix"), "sizes_mb": sizes_mb(),
            "conf": {k: spark.conf.get(k, "unset") for k in (
                "spark.databricks.fileReferenceCreationMode", "spark.databricks.delta.retentionDurationCheck.enabled")}}  # fmt: skip
    rec = Recorder(RESULTS_DIR, runtime_tag(pyspark_version=pyspark.__version__), "", info, emit)
    spark.sql(f"DROP SCHEMA IF EXISTS {where} CASCADE")  # a kept schema of an earlier run is replaced
    spark.sql(f"CREATE SCHEMA {where}")
    volume = f"/Volumes/{CATALOG}/{schema}/v"
    state = SimpleNamespace(
        spark=spark, where=where, schema=schema, volume=volume, fs=f"{volume}/filespace", work=f"{volume}/work",
        table=f"{where}.deliveries", rec=rec, file_ok=None, table_made=False, zips={}, kinds={}, ingested=[], paths={},
    )  # fmt: skip
    try:  # from here on, a failure still drops the schema
        spark.sql(f"CREATE VOLUME {where}.v")
        os.makedirs(state.fs, exist_ok=True)
        os.makedirs(state.work, exist_ok=True)
        rec("probe", info, ok=True, suite=SUITE)
        yield state
    finally:
        end = {"kept": bool(keep), "filespace_bytes_at_end": tree_bytes(state.fs)}
        try:
            end["volume_storage_location"] = str(spark.sql(f"DESCRIBE VOLUME {where}.v").collect()[0]["storage_location"])
        except Exception as e:  # noqa: BLE001 - a record that cannot be taken is reported, never fatal
            end["volume_storage_location"] = "error: " + short(e, 200)
        if keep:
            emit(f"ZARR-PROBE-KEPT schema={where} volume={volume}")
        else:
            spark.sql(f"DROP SCHEMA IF EXISTS {where} CASCADE")  # the tables, and the Volume with its folders
            end["volume_path_exists_after_drop"] = os.path.exists(volume)
        rec("done", end, ok=True, suite=SUITE)
        rec.flush()


def skip_unless(probe, gate: str):
    if not wanted(gate):
        pytest.skip(f"{gate} is not in GBX_ZARR_PROBE_GATES")


def need_file(probe, gate: str):
    skip_unless(probe, gate)
    if probe.file_ok is not True:
        probe.rec(gate, "not run: PRECONDITION MISSING (see G0)", ok=False, suite=SUITE, reason=probe.file_ok)
        pytest.skip(f"{gate} not run: the FILE type is not usable here")


# --- G0: is FILE MANAGED usable at all? ---------------------------------------------------------------------------


def test_g0_file_managed_is_usable(probe):
    """A 1 KB row into a FILE MANAGED table: the precondition of G1 to G3, so a missing preview is named once."""
    skip_unless(probe, "G0")
    spark = probe.spark
    t = f"{probe.where}.g0"
    value = {"typeof_file": None, "file_supported": None}
    try:
        value["typeof_file"] = spark.sql("SELECT typeof(CAST(NULL AS FILE))").collect()[0][0]
        from databricks.labs.gbx.ds.file_gbx import file_supported

        value["file_supported"] = bool(file_supported(spark))
        spark.sql(f"CREATE TABLE {t} (name STRING, snapshot FILE MANAGED) TBLPROPERTIES ('databricks.filespace-preview' = '{probe.fs}')")  # fmt: skip
        spark.sql(f"INSERT INTO {t} SELECT 'tiny', create_file(content => CAST(repeat('x', 1024) AS BINARY))")
        value["rows"] = spark.sql(f"SELECT count(*) FROM {t}").collect()[0][0]
        fields = {}
        for f in ("uri", "path", "size"):
            try:
                fields[f] = str(spark.sql(f"SELECT snapshot.{f} FROM {t}").collect()[0][0])
            except Exception as e:  # noqa: BLE001
                fields[f] = "error: " + short(e, 120)
        value["snapshot_fields"] = fields
        value["filespace_files"] = sum(len(fs) for _, _, fs in os.walk(probe.fs))
        probe.file_ok = True
        probe.rec("G0", value, ok=True, suite=SUITE)
    except Exception as e:  # noqa: BLE001
        probe.file_ok = "PRECONDITION MISSING: " + short(e, 600)
        probe.rec("G0", value, ok=False, suite=SUITE, error=short(e), precondition_missing=True)
    finally:
        try:
            spark.sql(f"DROP TABLE IF EXISTS {t}")
        except Exception:  # noqa: BLE001
            pass


# --- Z: the zip export on a Volume (the zip export timing); runs with or without FILE ------------------------------


def test_zip_export_on_a_volume_timed(probe):
    """Zip each size on the Volume and time it: MB a second of the zip's bytes, from the store's read to the file."""
    skip_unless(probe, "Z")
    from databricks.labs.gbx.zarr import gbx_zarr_export, gbx_zarr_pyramid

    spark = probe.spark
    scratch_root = "/local_disk0" if os.path.isdir("/local_disk0") else tempfile.gettempdir()
    for size in sizes_mb():
        lab = label(size)
        kind = "pyramid" if size == 50 else "plain"
        zip_path = f"{probe.work}/ida_{lab}.zip"
        local = new_scratch_dir(scratch_root)
        os.makedirs(local, exist_ok=True)
        try:
            t0 = time.perf_counter()
            if kind == "pyramid":
                src = f"{probe.work}/src_{lab}.zarr"  # on the Volume: the build's tasks read it
                build_store(src, PYRAMID_STEPS)
                source = f"{probe.work}/pyr_{lab}.zarr"
                gbx_zarr_pyramid(spark, src, source, tms="native")
                shutil.rmtree(src, ignore_errors=True)
            else:
                source = build_store(f"{local}/{lab}.zarr", max(1, math.ceil(size * 1e6 / STEP_BYTES)))
            prep_s = time.perf_counter() - t0
            with Sampler() as s:
                t1 = time.perf_counter()
                got = gbx_zarr_export(spark, source, zip_path, method="zip")
                zip_s = time.perf_counter() - t1
            n = os.path.getsize(zip_path)
            probe.zips[lab], probe.kinds[lab] = zip_path, kind
            probe.rec(f"Z.{lab}", {"kind": kind, "zip_bytes": n, "content_bytes": got["bytes"], "entries": got["entries"], "prep_s": round(prep_s, 1),
                                   "zip_s": round(zip_s, 2), "zip_mb_per_s": round(n / 1e6 / zip_s, 1), "fits_binary": n <= MAX_BINARY,
                                   **s.result()}, ok=True, suite=SUITE, source="synthetic random float32 cube, no Ida pyramid staged")  # fmt: skip
        except Exception as e:  # noqa: BLE001
            probe.rec(f"Z.{lab}", None, ok=False, suite=SUITE, error=short(e))
            break  # a size that cannot be zipped stops the larger ones
        finally:
            remove_scratch_dir(local)


# --- G1: ingest ------------------------------------------------------------------------------------------------


def test_g1_ingest_zip_snapshots_into_a_file_managed_column(probe):
    need_file(probe, "G1")
    spark = probe.spark
    if not probe.zips:
        probe.rec("G1", "not run: no zip to ingest (Z failed or was not run)", ok=False, suite=SUITE)
        pytest.skip("no zip")
    try:
        spark.sql(f"CREATE TABLE {probe.table} (name STRING, built_at TIMESTAMP, snapshot FILE MANAGED) TBLPROPERTIES ('databricks.filespace-preview' = '{probe.fs}')")  # fmt: skip
        probe.table_made = True
    except Exception as e:  # noqa: BLE001
        probe.rec("G1", None, ok=False, suite=SUITE, error="CREATE TABLE: " + short(e))
        return
    for lab, zip_path in probe.zips.items():
        n = os.path.getsize(zip_path)
        view = f"zarr_probe_zip_{lab}"
        row = {"zip_bytes": n, "fs_before": tree_bytes(probe.fs)}
        first_stage = last_stage_id(spark)
        if n > MAX_BINARY:
            probe.rec(f"G1.{lab}", row, ok=False, suite=SUITE, error=f"{n} bytes is over the {MAX_BINARY} a BINARY column holds: create_file(content => ...) cannot take it")  # fmt: skip
            break
        try:
            spark.read.format("binaryFile").load(zip_path).createOrReplaceTempView(view)
            with Sampler() as s:
                t0 = time.perf_counter()
                spark.sql(f"INSERT INTO {probe.table} SELECT 'ida_{lab}', current_timestamp(), create_file(content => content) FROM {view}")
                sec = time.perf_counter() - t0
            got = spark.sql(f"SELECT snapshot.size FROM {probe.table} WHERE name = 'ida_{lab}'").collect()
            row.update(seconds=round(sec, 1), mb_per_s=round(n / 1e6 / sec, 1), rows=len(got), size_in_row=got[0][0] if got else None,
                       size_matches=bool(got) and got[0][0] == n, fs_after=tree_bytes(probe.fs), executors=executor_peaks(spark), stages=stage_peaks(spark, first_stage), **s.result())  # fmt: skip
            probe.ingested.append(lab)
            probe.rec(f"G1.{lab}", row, ok=bool(row["size_matches"]), suite=SUITE)
        except Exception as e:  # noqa: BLE001
            row.update(error=short(e), executors=executor_peaks(spark), fs_after=tree_bytes(probe.fs))
            probe.rec(f"G1.{lab}", row, ok=False, suite=SUITE, error=short(e))
            break  # fail fast: a larger size cannot pass when this one did not
        finally:
            try:
                spark.catalog.dropTempView(view)
            except Exception:  # noqa: BLE001
                pass
    ok = bool(probe.ingested) and len(probe.ingested) == len(probe.zips)
    probe.rec("G1", {"ingested": probe.ingested, "largest_ok_mb": max((int(x[:-2]) for x in probe.ingested), default=None)}, ok=ok, suite=SUITE)


# --- G2: read back ---------------------------------------------------------------------------------------------


def file_path_of(spark, table: str, name: str) -> str:
    """The FILE's bare ``/Volumes`` path: its ``uri`` (or ``path``) with ``dbfs:`` removed."""
    for f in ("uri", "path"):
        try:
            return str(spark.sql(f"SELECT snapshot.{f} FROM {table} WHERE name = '{name}'").collect()[0][0]).removeprefix("dbfs:")
        except Exception:  # noqa: BLE001
            continue
    raise RuntimeError("the FILE struct has neither a uri nor a path field")


def sha(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for part in iter(lambda: f.read(8 << 20), b""):
            h.update(part)
    return h.hexdigest()


def test_g2_read_the_zip_back_through_the_files_path(probe):
    need_file(probe, "G2")
    if not probe.ingested:
        probe.rec("G2", "not run: G1 ingested nothing", ok=False, suite=SUITE)
        pytest.skip("no ingested row")
    lab = probe.ingested[0]
    name, original = f"ida_{lab}", probe.zips[lab]
    row = {"row": name}
    try:
        p = file_path_of(probe.spark, probe.table, name)
        probe.paths[lab] = p
        row.update(path=p, exists=os.path.exists(p), size=os.path.getsize(p), same_size_as_zip=os.path.getsize(p) == os.path.getsize(original))
        row["same_sha256_as_zip"] = sha(p) == sha(original)
        import zipfile

        import zarr

        level = finest_level(zipfile.ZipFile(p).namelist()) or ""
        store = zarr.storage.ZipStore(p, mode="r")
        try:
            arr = zarr.open_group(store, mode="r")[f"{level}/{VAR}" if level else VAR]
            row.update(zipstore_shape=list(arr.shape), zipstore_level=level, zipstore_slice_finite=bool(np.isfinite(arr[0, :8, :8]).all()))
        finally:
            store.close()
        try:
            from databricks.labs.gbx._osgeo import bindings

            gdal = bindings("the managed file probe", same_libgdal=False).gdal
        except Exception:  # noqa: BLE001
            from osgeo import gdal
        # a FILE MANAGED path is a bare UUID, with no .zip extension: GDAL finds the archive's end only by that
        # extension, so the plain spelling fails and the braced one (/vsizip/{path}) is the one that opens
        member = f"/{level}/{VAR}" if level else f"/{VAR}"
        for tag, vsi in (("plain", f"/vsizip/{p}"), ("braced", "/vsizip/{" + p + "}")):
            sub = f'ZARR:"{vsi}":{member}'
            try:
                ds = gdal.Open(sub)
                row[f"gdal_{tag}"] = {"open": True, "size": [ds.RasterXSize, ds.RasterYSize], "bands": ds.RasterCount,
                                      "overviews": ds.GetRasterBand(1).GetOverviewCount(), "subdataset": sub}  # fmt: skip
            except Exception as e:  # noqa: BLE001
                row[f"gdal_{tag}"] = {"open": False, "error": short(e, 300), "subdataset": sub}
        row["gdal_open"] = row["gdal_braced"]["open"]
        ok = row["exists"] and row["same_sha256_as_zip"] and row["gdal_open"] and row["zipstore_slice_finite"]
        probe.rec("G2", row, ok=bool(ok), suite=SUITE)
    except Exception as e:  # noqa: BLE001
        probe.rec("G2", row, ok=False, suite=SUITE, error=short(e))


# --- G3: lifecycle ------------------------------------------------------------------------------------------------


def poll_freed(probe, path: str, want_below: int, rounds: int = 9, wait: float = 10.0) -> dict:
    """Look at the FileSpace every ``wait`` seconds: has the file gone, and are the bytes under ``want_below``?"""
    seen = []
    for i in range(rounds):
        now = {"t_s": round(i * wait), "exists": os.path.exists(path), "fs_bytes": tree_bytes(probe.fs)}
        seen.append(now)
        if not now["exists"] and now["fs_bytes"] <= want_below:
            break
        time.sleep(wait)
    return {"polls": seen, "freed": not seen[-1]["exists"] and seen[-1]["fs_bytes"] <= want_below}


def test_g3_delete_and_vacuum_release_the_files_bytes(probe):
    """The CONFLICT: does VACUUM reclaim a managed file's bytes (the docs say no, the FILE type's pitch says yes)?"""
    need_file(probe, "G3")
    if not probe.ingested:
        probe.rec("G3", "not run: G1 ingested nothing", ok=False, suite=SUITE)
        pytest.skip("no ingested row")
    spark = probe.spark
    lab = probe.ingested[0]
    name = f"ida_{lab}"
    path = probe.paths.get(lab) or file_path_of(spark, probe.table, name)
    size = os.path.getsize(path)
    row = {"row": name, "path": path, "bytes": size, "fs_before": tree_bytes(probe.fs), "exists_before": os.path.exists(path),
           "check_conf": spark.conf.get("spark.databricks.delta.retentionDurationCheck.enabled", "unset")}  # fmt: skip
    try:
        spark.sql(f"DELETE FROM {probe.table} WHERE name = '{name}'")
        row.update(rows_after_delete=spark.sql(f"SELECT count(*) FROM {probe.table} WHERE name = '{name}'").collect()[0][0],
                   exists_after_delete=os.path.exists(path), fs_after_delete=tree_bytes(probe.fs))  # fmt: skip
        row["retention"] = None
        for interval in ("interval 0 hours", "interval 1 hours"):  # the shortest the workspace accepts
            try:
                spark.sql(f"ALTER TABLE {probe.table} SET TBLPROPERTIES ('delta.deletedFileRetentionDuration' = '{interval}')")
                row["retention"] = interval
                break
            except Exception as e:  # noqa: BLE001
                row[f"retention_refused_{interval.split()[1]}"] = short(e, 300)
        floor = row["fs_before"] - size  # the FileSpace without this row's file
        try:
            row["vacuum"] = [list(r) for r in spark.sql(f"VACUUM {probe.table} RETAIN 0 HOURS").collect()][:3]
        except Exception as e:  # noqa: BLE001
            row["vacuum_error"] = short(e)
        row["attempt1"] = poll_freed(probe, path, floor + 4096)
        freed = row["attempt1"]["freed"]
        if not freed:  # a second try: rewrite the table's files, then vacuum again
            try:
                spark.sql(f"REORG TABLE {probe.table} APPLY (PURGE)")
                row["reorg"] = "ok"
            except Exception as e:  # noqa: BLE001
                row["reorg"] = short(e, 300)
            try:
                spark.sql(f"VACUUM {probe.table} RETAIN 0 HOURS")
            except Exception as e:  # noqa: BLE001
                row["vacuum2_error"] = short(e)
            row["attempt2"] = poll_freed(probe, path, floor + 4096, rounds=6)
            freed = row["attempt2"]["freed"]
        row["history"] = [[str(c) for c in (r["version"], r["operation"])] for r in spark.sql(f"DESCRIBE HISTORY {probe.table}").collect()][:8]
        probe.rec("G3", row, ok=bool(freed), suite=SUITE)
    except Exception as e:  # noqa: BLE001
        probe.rec("G3", row, ok=False, suite=SUITE, error=short(e))


# --- S: the zip export's read and write, split ------------------------------------------------------------------------


def store_objects(root: str) -> dict:
    """The objects a zip of the store at ``root`` holds (every file but the documents) and their bytes."""
    n = size = 0
    for base, dirs, files in os.walk(root):
        dirs[:] = [d for d in dirs if not d.startswith(".")]
        for f in files:
            if f not in ("zarr.json", ".zarray", ".zgroup", ".zattrs", ".zmetadata") and not f.startswith("."):
                n += 1
                size += os.path.getsize(os.path.join(base, f))
    return {"objects": n, "object_bytes": size}


def test_s_zip_read_and_write_split(probe):
    """Zip a many-object pyramid and a 500 MB plain store as Volume to local (the read side), local to Volume (the write
    side) and Volume to Volume, twice each (the first read is cold), with the export's own phase seconds (open, list, read
    wait, write); then a thread sweep of the pyramid, Volume to local. Not part of the FILE gates: it runs without FILE."""
    skip_unless(probe, "S")
    from databricks.labs.gbx.zarr import gbx_zarr_export, gbx_zarr_pyramid

    spark = probe.spark
    scratch = new_scratch_dir("/local_disk0" if os.path.isdir("/local_disk0") else tempfile.gettempdir())
    os.makedirs(scratch, exist_ok=True)
    try:
        t0 = time.perf_counter()
        src = f"{probe.work}/split_src.zarr"
        build_store(src, SPLIT_STEPS)
        pyr_vol = f"{probe.work}/split_pyr.zarr"
        gbx_zarr_pyramid(spark, src, pyr_vol, tms="native", shards=False)
        shutil.rmtree(src, ignore_errors=True)
        big_local = build_store(f"{scratch}/plain.zarr", math.ceil(SPLIT_PLAIN_MB * 1e6 / STEP_BYTES))
        big_vol = f"{probe.work}/split_plain.zarr"
        copy_tree(Path(big_local), big_vol)
        pyr_local = f"{scratch}/pyr.zarr"
        copy_tree(Path(pyr_vol), pyr_local)
        probe.rec("S.setup", {"seconds": round(time.perf_counter() - t0, 1), "pyramid": store_objects(pyr_vol), "plain": store_objects(big_vol)}, ok=True, suite=SUITE)  # fmt: skip
        cases = (("V2L", "volume", "local"), ("L2V", "local", "volume"), ("V2V", "volume", "volume"))
        for name, vol, loc in (("pyramid", pyr_vol, pyr_local), ("plain500", big_vol, big_local)):
            facts = store_objects(vol)
            for case, frm, to_where in cases:
                source = vol if frm == "volume" else loc
                for rep in (1, 2):
                    to = f"{scratch if to_where == 'local' else probe.work}/s_{name}_{case}_{rep}.zip"
                    try:
                        with Sampler() as sm:
                            t1 = time.perf_counter()
                            got = gbx_zarr_export(spark, source, to, method="zip")
                            sec = time.perf_counter() - t1
                        n = os.path.getsize(to)
                        probe.rec(f"S.{name}.{case}.{rep}", {**facts, "entries": got["entries"], "zip_bytes": n, "seconds": round(sec, 2), "mb_per_s": round(n / 1e6 / sec, 1),
                                                           "objects_per_s": round(facts["objects"] / sec, 1), "phases": got["seconds"], **sm.result()}, ok=True, suite=SUITE)  # fmt: skip
                    except Exception as e:  # noqa: BLE001
                        probe.rec(f"S.{name}.{case}.{rep}", facts, ok=False, suite=SUITE, error=short(e))
                    finally:
                        if os.path.exists(to):
                            os.remove(to)
        # the thread sweep: the pyramid, Volume to local, with the listing and the reads on 8, 32, 64 and 128 threads
        from databricks.labs.gbx.zarr import _zip

        defaults, listing = dict(_zip.write_zip.__kwdefaults__), _zip.READ_THREADS
        try:
            for threads in SWEEP_THREADS:
                _zip.write_zip.__kwdefaults__["threads"] = _zip.READ_THREADS = threads
                for rep in (1, 2):
                    to = f"{scratch}/sweep_{threads}_{rep}.zip"
                    try:
                        got = gbx_zarr_export(spark, pyr_vol, to, method="zip")
                        n = os.path.getsize(to)
                        phases = got["seconds"]
                        probe.rec(f"S.sweep.{threads}.{rep}", {"threads": threads, "phases": phases, "zip_bytes": n, "mb_per_s": round(n / 1e6 / phases["total_s"], 1),
                                                                "objects_per_s": round(store_objects(pyr_vol)["objects"] / phases["total_s"], 1)}, ok=True, suite=SUITE)  # fmt: skip
                    except Exception as e:  # noqa: BLE001
                        probe.rec(f"S.sweep.{threads}.{rep}", {"threads": threads}, ok=False, suite=SUITE, error=short(e))
                    finally:
                        if os.path.exists(to):
                            os.remove(to)
        finally:
            _zip.write_zip.__kwdefaults__.update(defaults)
            _zip.READ_THREADS = listing
    finally:
        remove_scratch_dir(scratch)
