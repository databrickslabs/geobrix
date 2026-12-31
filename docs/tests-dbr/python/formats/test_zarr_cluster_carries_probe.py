"""Probes of three questions about the Zarr cube code that only a Databricks runtime can answer.

Each test prints one ``T14-CARRY {...}`` line with what it measured, so the run output is the record. Run the file on
Serverless environment 6 (``--serverless --extras zarr``) and on DBR 19 (``--new-cluster``):

1. ``test_two_appends_at_once_one_wins``: two threads call ``gbx_zarr_pyramid(mode="append")`` on one pyramid at the
   same moment. The Delta claim should let one run and turn the other away with its ``Fix:``. The winner keeps its
   lease until the other has been turned away, so the two really overlap.
2. ``test_mnt_paths_are_dbfs_paths_to_spark``: where the append claim lands for a ``/mnt/<mount>/...`` path on this
   driver, the DBFS mount (where Spark puts it) or the driver's own ``/mnt`` (where ``open()`` writes the pyramid).
   It writes one folder in a mount, so it runs only with ``--env GBX_T14_MOUNT=/mnt/<a mount you own>``; otherwise
   the claim half records ``PRECONDITION MISSING``.
3. ``test_the_sampling_exchange_is_reused_with_aqe_on``: a bilinear point sample on the large route has two read
   branches over one shuffled frame. With adaptive query execution on, Spark should read that exchange once. A classic
   driver shows it in the final plan (``ReusedExchange``). A Spark Connect client (Serverless) cannot read the final
   plan, so the test also counts how often each partition of the weights stage ran: once when the exchange is reused,
   twice when it is not.
"""

import contextlib
import io
import json
import os
import shutil
import sys
import threading
import uuid
from collections import Counter
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).parent))
import zarr_cube_e2e_examples as cube  # noqa: E402


LINES: list = []


def carry(name, **fields):
    """Keep one result line. The ``env`` fixture writes them all to the terminal report at the end of the module (a
    passing test's own output is hidden), and to a file on the Volume."""
    LINES.append("T14-CARRY " + json.dumps({"carry": name, **fields}, default=str, sort_keys=True))


RESULTS_DIR = os.environ.get("GBX_T14_RESULTS_DIR", "/Volumes/geospatial_docs/geobrix/sample-data/zarr-cubes-t14/results")


@pytest.fixture(scope="module")
def env(request, gpq):
    spark = gpq.spark
    schema = "gbx_zarr_t14_" + uuid.uuid4().hex[:8]
    spark.sql(f"CREATE SCHEMA {gpq.catalog}.{schema}")
    spark.sql(f"CREATE VOLUME {gpq.catalog}.{schema}.v")
    where = f"{gpq.catalog}.{schema}"
    state = SimpleNamespace(spark=spark, catalog=gpq.catalog, schema=schema, where=where, volume=f"/Volumes/{gpq.catalog}/{schema}/v")  # fmt: skip
    try:
        yield state
    finally:
        spark.sql(f"DROP SCHEMA IF EXISTS {where} CASCADE")  # its tables, and the Volume with its folders
        reporter = request.config.pluginmanager.get_plugin("terminalreporter")
        for line in LINES:
            (reporter.write_line if reporter is not None else print)(line)
        with contextlib.suppress(Exception):
            os.makedirs(RESULTS_DIR, exist_ok=True)
            tag = os.environ.get("DATABRICKS_RUNTIME_VERSION", "local").replace("/", "_")
            with open(f"{RESULTS_DIR}/{tag}-carries.json", "w") as f:
                json.dump([json.loads(line.split(" ", 1)[1]) for line in LINES], f, indent=1)


def runtime():
    return {
        "runtime": os.environ.get("DATABRICKS_RUNTIME_VERSION", "local"),
        "env_version": os.environ.get("DATABRICKS_ENV_VERSION", ""),
    }


# --- 1. two appends at once on Serverless (and DBR 19) -----------------------------------------


def test_two_appends_at_once_one_wins(env):
    from databricks.labs.gbx.zarr import _append_guard as G
    from databricks.labs.gbx.zarr import _register as R
    from databricks.labs.gbx.zarr import gbx_zarr_pyramid

    spark = env.spark
    store = f"{env.where}.carry_store"
    path = f"{env.volume}/pyramids/carry.zarr"
    cube.write_store(spark, store, f"{env.volume}/stores/carry", hours=8)
    gbx_zarr_pyramid(spark, store, path, name="carry")
    cube.append_hours(spark, store, start=8, hours=2)  # two steps the pyramid does not have yet

    outcomes: dict = {}
    barrier = threading.Barrier(2)
    turned_away = threading.Event()
    real_release = G.Lease.release

    def release(self):
        turned_away.wait(timeout=300)  # keep the lease until the other append was refused: the two really overlap
        return real_release(self)

    def run(name):
        barrier.wait(timeout=120)
        try:
            out = gbx_zarr_pyramid(spark, store, path, mode="append")
            outcomes[name] = {"result": "appended", "steps_written": out["steps_written"]}
        except Exception as e:  # noqa: BLE001
            outcomes[name] = {"result": "refused", "type": type(e).__name__, "message": str(e)}
            turned_away.set()

    G.Lease.release = release
    try:
        threads = [threading.Thread(target=run, args=(n,)) for n in ("a", "b")]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=900)
    finally:
        G.Lease.release = real_release
        turned_away.set()

    results = sorted(o["result"] for o in outcomes.values())
    held = R._held(spark, R._ledger_table(path, G.LEDGER))
    third = gbx_zarr_pyramid(spark, store, path, mode="append")
    carry("T12-two-appends-at-once", outcomes=outcomes, ledger_rows_after=len(held), third_append_steps=third["steps_written"], **runtime())  # fmt: skip
    assert results == ["appended", "refused"], outcomes
    loser = next(o for o in outcomes.values() if o["result"] == "refused")
    assert loser["type"] == "ZarrError" and "another append holds the lease" in loser["message"] and "Fix:" in loser["message"]  # fmt: skip
    assert next(o for o in outcomes.values() if o["result"] == "appended")["steps_written"] == 2
    assert held == [] and third["steps_written"] == 0  # the lease was given back, and the pyramid is whole


# --- 2. /mnt on a real driver ---------------------------------------------------------------


def _spark_says(spark, path):
    try:
        spark.read.format("delta").load(path).count()
    except Exception as e:  # noqa: BLE001
        return f"{type(e).__name__}: {str(e)[:700]}"
    return "read"


def _mounts(spark):
    try:
        from pyspark.dbutils import DBUtils

        return [m.mountPoint for m in DBUtils(spark).fs.mounts()]
    except Exception as e:  # noqa: BLE001
        return f"unavailable: {type(e).__name__}: {str(e)[:200]}"


def test_mnt_paths_are_dbfs_paths_to_spark(env):
    from databricks.labs.gbx.zarr import _append_guard as G

    spark = env.spark
    mounts = _mounts(spark)
    user = [m for m in mounts if m.startswith("/mnt/")] if isinstance(mounts, list) else []
    absent = f"/mnt/gbx_t14_absent_{uuid.uuid4().hex[:6]}"
    says_mnt = _spark_says(spark, absent)
    says_volume = _spark_says(spark, f"{env.volume}/absent")
    facts = {
        "driver_has_mnt": os.path.isdir("/mnt"),
        "driver_mnt_is_mount": os.path.ismount("/mnt"),
        "driver_mnt_entries": sorted(os.listdir("/mnt"))[:10] if os.path.isdir("/mnt") else None,
        "dbfs_mnt_on_driver": os.path.isdir("/dbfs/mnt"),
        "dbfs_mnt_entries": sorted(os.listdir("/dbfs/mnt"))[:10] if os.path.isdir("/dbfs/mnt") else None,
        "dbutils_mounts": mounts,
        "spark_on_absent_mnt": says_mnt,
        "spark_on_absent_volume": says_volume,
        "spark_reads_mnt_as_dbfs": "dbfs:/mnt" in says_mnt,
        "check_claimable_mnt": "ok" if _claimable("/mnt/x/p") else "refused",
    }
    wanted = os.environ.get("GBX_T14_MOUNT", "").rstrip("/")  # a mount the caller owns: the claim half writes a folder in it
    if wanted not in user:
        why = "no DBFS mount under /mnt in this workspace" if not user else "no mount was named: pass --env GBX_T14_MOUNT=/mnt/<a mount you own>"  # fmt: skip
        carry("T13-mnt", claim=f"PRECONDITION MISSING: {why}; the claim beside a pyramid on a mount was not run", mounts_seen=len(user), **facts, **runtime())  # fmt: skip
        return
    root = f"{wanted}/gbx_t14_{uuid.uuid4().hex[:8]}/pyr"
    os.makedirs(root, exist_ok=True)  # the driver's own /mnt: a local folder, not the mount
    try:
        lease = G.acquire(spark, root, source="t14")
        landed = {
            "ledger_at_local_mnt": os.path.isdir(f"{root}/{G.LEDGER}"),
            "ledger_at_dbfs_mnt": os.path.isdir(f"/dbfs{root}/{G.LEDGER}"),
        }
        lease.release()
        carry("T13-mnt", claim="ran", mount=wanted, **landed, **facts, **runtime())
    finally:
        folder = os.path.dirname(root)
        shutil.rmtree(folder, ignore_errors=True)  # the local folder
        shutil.rmtree(f"/dbfs{folder}", ignore_errors=True)  # and the ledger Spark put in the mount


def _claimable(path):
    from databricks.labs.gbx.zarr import _append_guard as G

    try:
        G._check_claimable(path)
        return True
    except Exception:  # noqa: BLE001
        return False


# --- 3. the sampling exchange with AQE on -----------------------------------------------------


def test_the_sampling_exchange_is_reused_with_aqe_on(env, monkeypatch):
    import pyspark.cloudpickle as cp

    from databricks.labs.gbx.zarr import _sample, gbx_zarr_sample, gbx_zarr_write

    spark = env.spark
    store = f"{env.where}.carry_sample"
    gbx_zarr_write(
        cube.dataset(0, 4), store, root=f"{env.volume}/stores/sample", spark=spark,
        chunks={"time": 1, "latitude": 40, "longitude": 50}, shards=False,
    )  # fmt: skip
    lat, lon = cube.axes()
    xy = [(float(lon[49] + 0.125 + 0.01 * (i % 5 - 2)), float(lat[10 + 7 * i % 60])) for i in range(40)]  # on the column seam
    xy += [(float(lon[10 + 3 * i % 80]), float((lat[39] + lat[40]) / 2 + 0.01 * (i % 5 - 2))) for i in range(40)]  # on the row seam
    xy += [(float(lon[12 + i % 30]), float(lat[12 + i % 20])) for i in range(120)]  # inside one chunk
    points = spark.createDataFrame([(i, f"POINT ({x} {y})") for i, (x, y) in enumerate(xy)], "id INT, geom STRING")

    marks = f"{env.volume}/marks"
    os.makedirs(marks)
    cp.register_pickle_by_value(sys.modules[__name__])  # the wrapper below travels to the workers by value
    real = _sample._weights_task

    def counting(cfg, geom_col):
        run = real(cfg, geom_col)

        def counted(batches):
            import os as _os
            import uuid as _uuid

            from pyspark import TaskContext

            open(_os.path.join(marks, f"{TaskContext.get().partitionId()}-{_uuid.uuid4().hex}"), "w").close()
            yield from run(batches)

        return counted

    monkeypatch.setattr(_sample, "_weights_task", counting)
    monkeypatch.setattr(_sample, "_DRIVER_BYTES", -1)  # the large route, on every runtime
    conf = {}
    for key in ("spark.sql.adaptive.enabled", "spark.sql.exchange.reuse"):
        try:
            conf[key] = spark.conf.get(key)
        except Exception as e:  # noqa: BLE001
            conf[key] = f"unreadable: {type(e).__name__}"
    out = gbx_zarr_sample(spark, points, store, variables=["t2m"], method="bilinear")
    n_rows = len(out.collect())
    ran = Counter(name.split("-")[0] for name in os.listdir(marks))

    plan = {}
    if hasattr(out, "_jdf"):  # a classic driver: the plan of the execution that just ran
        text = out._jdf.queryExecution().executedPlan().toString()
        final = text.split("== Initial Plan ==")[0]
        plan = {
            "is_final_plan": "isFinalPlan=true" in text,
            "reused_exchange_in_final_plan": final.count("ReusedExchange"),
            "exchanges_in_final_plan": final.count("Exchange hashpartitioning(__gbx_uid"),
            "map_in_arrow_in_final_plan": final.count("MapInArrow"),
            "final_plan": final[:6000],
        }
    else:  # Spark Connect: explain builds a new, unexecuted plan, so only the initial plan is available
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            out.explain(mode="formatted")
        plan = {"initial_plan_only_reused_exchange": buf.getvalue().count("ReusedExchange"), "initial_plan": buf.getvalue()[:3000]}  # fmt: skip

    carry(
        "T16-exchange-reuse", rows=n_rows, conf=conf, weights_stage_runs_by_partition=dict(sorted(ran.items())),
        each_partition_once=bool(ran) and set(ran.values()) == {1}, **plan, **runtime(),
    )  # fmt: skip
    assert n_rows == len(xy) * 4
    assert ran, "the weights stage left no mark: the wrapper did not run on the workers"
    assert set(ran.values()) == {1}, f"the weights stage ran twice for a partition: {dict(ran)}"
    if plan.get("is_final_plan"):
        assert plan["reused_exchange_in_final_plan"] >= 1, plan
