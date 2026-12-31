"""Tile series on a Unity Catalog Volume: rename, export, append and retain, files left by a killed task, the SQL token.

Records go to ``<results dir>/<runtime tag>-tile-series.json``, as the tile-tables suite writes its own."""

import datetime as dt
import io
import json
import os
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).parent))
from _helpers import is_connect  # noqa: E402
from _records import Recorder, runtime_tag  # noqa: E402

from databricks.labs.gbx.tiles.functions import (  # noqa: E402
    gbx_tiles_to_pmtiles,
    gbx_tiles_write,
    tiles_time_token,
)

pytestmark = pytest.mark.tiles
UTC = dt.timezone.utc
H0 = dt.datetime(2026, 6, 1, tzinfo=UTC)
RESULTS_DIR = os.environ.get("GBX_TILES_RESULTS_DIR", "/Volumes/geospatial_docs/geobrix/sample-data/geobrix/0.6.1-tiles/results")
SUITE = "tile-series"


def _version(name):
    import importlib.metadata

    try:
        return importlib.metadata.version(name)
    except importlib.metadata.PackageNotFoundError:
        return "missing"


@pytest.fixture(scope="module")
def trec(request, gpq):
    """``trec(id, value, ok=True)`` records an outcome; ``with trec.timed(id):`` times a block (own file, own folder)."""
    import pyspark

    reporter = request.config.pluginmanager.get_plugin("terminalreporter")
    emit = (lambda line: reporter.write_line(line)) if reporter is not None else print  # noqa: E731
    info = {
        "dbr": os.environ.get("DATABRICKS_RUNTIME_VERSION", "unknown"), "pyspark": pyspark.__version__,
        "spark": gpq.spark.version, "python": sys.version.split()[0], "connect": is_connect(gpq.spark),
        "pyarrow": _version("pyarrow"), "numpy": _version("numpy"), "geobrix": _version("geobrix"),
    }  # fmt: skip
    r = Recorder(RESULTS_DIR, runtime_tag(pyspark_version=pyspark.__version__), SUITE, info, emit)
    r("runtime", r.info, suite=SUITE)
    yield r
    r.flush()
    emit("TILE-SERIES-RESULTS " + ", ".join(r.written))


def _png(v):
    import numpy as np
    from PIL import Image

    rng = np.random.default_rng(v)
    buf = io.BytesIO()
    Image.fromarray(rng.integers(0, 255, (256, 256, 4), dtype=np.uint8), "RGBA").save(buf, "PNG")
    return buf.getvalue()


@pytest.fixture(scope="module")
def series(gpq, trec):
    from databricks.labs.gbx import register

    spark = gpq.spark
    registered = register(spark)
    choice = registered.get("gbx_tiles_time_token")
    trec("register_gbx_tiles_time_token",
         {"level": getattr(choice, "level", None), "variant": getattr(choice, "variant", None),
          "reasons": list(getattr(choice, "reasons", ()) or ()),
          "notes": [n for n in registered.notes if "gbx_tiles_time_token" in n]},
         True, suite=SUITE)  # fmt: skip
    table = f"{gpq.catalog}.{gpq.schema}.e2e_hourly"
    rows = [(H0 + dt.timedelta(hours=h), 2, x, y, _png(h * 16 + x * 4 + y)) for h in range(6) for x in range(4) for y in range(4)]
    gbx_tiles_write(spark.createDataFrame(rows, "t TIMESTAMP, z INT, x INT, y INT, tile BINARY"), table, time_col="t")
    return SimpleNamespace(spark=spark, table=table, out=gpq.volume + "/series", registered=registered)


def test_1_os_replace_on_a_volume(series, trec):
    os.makedirs(series.out, exist_ok=True)
    a, b = os.path.join(series.out, "probe.tmp"), os.path.join(series.out, "probe")
    with open(a, "w") as fh:
        fh.write("x")
    try:
        os.replace(a, b)
        outcome = "works"
    except OSError as exc:  # the writers then write in place; the size check guards a step
        outcome = f"raises {type(exc).__name__}: {exc}"
    trec("os_replace_on_volume", outcome, True, suite=SUITE)
    # what the writers do on every append: replace over a file that exists (series.json, .gbx-series.json)
    with open(a, "w") as fh:
        fh.write("new")
    try:
        os.replace(a, b)
        outcome = "works, new bytes" if open(b).read() == "new" else "returns, old bytes"
    except OSError as exc:
        outcome = f"raises {type(exc).__name__}: {exc}"
    trec("os_replace_over_existing_on_volume", outcome, True, suite=SUITE)
    # a folder step is retired by renaming its directory
    d1, d2 = os.path.join(series.out, "dir_a"), os.path.join(series.out, "dir_b")
    os.makedirs(os.path.join(d1, "2", "0"), exist_ok=True)
    with open(os.path.join(d1, "2", "0", "0.png"), "wb") as fh:
        fh.write(b"p")
    try:
        os.rename(d1, d2)
        outcome = "works" if os.path.isfile(os.path.join(d2, "2", "0", "0.png")) and not os.path.exists(d1) else "returns, tree not moved"
    except OSError as exc:
        outcome = f"raises {type(exc).__name__}: {exc}"
    trec("os_rename_directory_on_volume", outcome, True, suite=SUITE)


def test_2_export_append_retain_token(series, trec):
    spark, root = series.spark, series.out + "/pm"
    with trec.timed("export_6_steps", suite=SUITE):
        gbx_tiles_to_pmtiles(spark, series.table, root, time="all")
    assert len(json.load(open(root + "/series.json"))["time"]["tokens"]) == 6
    with trec.timed("append_latest_retain", suite=SUITE):
        gbx_tiles_to_pmtiles(spark, series.table, root, time="latest", mode="append", retain="PT2H")
    doc = json.load(open(root + "/series.json"))
    assert doc["time"]["tokens"] == ["20260601T04Z", "20260601T05Z"]
    assert sorted(p for p in os.listdir(root) if p.endswith(".pmtiles")) == [f"{t}.pmtiles" for t in doc["time"]["tokens"]]
    q = f"SELECT gbx_tiles_time_token(convert_timezone('UTC', max(t)), 'PT1H') AS k FROM {series.table}"
    assert spark.sql(q).first()["k"] == doc["time"]["default"]
    trec("pmtiles_series_written", {"connect": is_connect(spark), "steps_kept": doc["time"]["tokens"]}, True, suite=SUITE)


def test_3_files_left_by_a_killed_task_are_counted(series, trec):
    """A killed task leaves same-bytes files in a step that is not complete; the next write keeps and counts them."""
    spark, root = series.spark, series.out + "/f"
    rows = [(H0, 2, x, y, _png(x * 4 + y)) for x in range(4) for y in range(4)]
    step = os.path.join(root, "20260601T00Z")
    for _, z, x, y, b in rows[:8]:  # half the tiles, as the killed attempt wrote them
        os.makedirs(os.path.join(step, str(z), str(x)), exist_ok=True)
        with open(os.path.join(step, str(z), str(x), f"{y}.png"), "wb") as fh:
            fh.write(b)
    with open(os.path.join(step, ".gbx-xyz.json"), "w") as fh:
        json.dump({"writer": "xyz_gbx", "scheme": "xyz", "status": "writing"}, fh)
    with open(os.path.join(root, ".gbx-series.json"), "w") as fh:  # the root the killed job had started
        json.dump({"writer": "gbx", "layout": "folder", "kind": "utc", "unit": "hour", "period": "PT1H",
                   "time_format": None, "scheme": "xyz", "ext": "png", "retain": None, "metadata": {}, "steps": {}}, fh)  # fmt: skip
    df = spark.createDataFrame(rows, "t TIMESTAMP, z INT, x INT, y INT, bytes BINARY")
    df.write.format("xyz_gbx").mode("append").option("timeCol", "t").option("period", "PT1H").save(root)
    marker = json.load(open(os.path.join(step, ".gbx-xyz.json")))
    trec("killed_task_step_tiles", marker.get("tiles"), marker.get("tiles") == 16, suite=SUITE)
    assert marker["status"] == "complete" and marker["tiles"] == 16


def test_4_token_ignores_the_session_time_zone(series, trec):
    """A TIMESTAMP is read as its UTC wall clock in any session zone (the SQL function, whichever level runs it, and the
    column function); a TIMESTAMP_NTZ is taken as it stands; a cast of a TIMESTAMP to NTZ is the session's local clock."""
    from pyspark.sql import functions as F

    spark = series.spark
    before = spark.conf.get("spark.sql.session.timeZone")
    ts, ntz = "TIMESTAMP'2026-06-01 12:05:00+00:00'", "TIMESTAMP_NTZ'2026-06-01 12:05:00'"
    q = (f"SELECT gbx_tiles_time_token({ts}, 'PT1H') AS ts, gbx_tiles_time_token({ntz}, 'PT1H') AS ntz, "
         f"gbx_tiles_time_token(CAST({ts} AS TIMESTAMP_NTZ), 'PT1H') AS cast_ntz")  # fmt: skip
    got = {}
    try:
        for zone in ("UTC", "America/Chicago"):
            spark.sql(f"SET TIME ZONE '{zone}'")
            row = spark.sql(q).first()
            col_api = {r[0] for r in series.spark.table(series.table).select(tiles_time_token(F.col("t"), F.lit("PT1H"))).distinct().collect()}
            got[zone] = {"sql_timestamp": row["ts"], "sql_ntz": row["ntz"], "sql_cast_ntz": row["cast_ntz"],
                         "column_api_steps": sorted(col_api)}  # fmt: skip
    finally:
        spark.sql(f"SET TIME ZONE '{before}'")
    utc, chicago = got["UTC"], got["America/Chicago"]
    ok = (utc["sql_timestamp"] == chicago["sql_timestamp"] == "20260601T12Z"
          and utc["sql_ntz"] == chicago["sql_ntz"] == "20260601T12Z"
          and utc["column_api_steps"] == chicago["column_api_steps"]
          and chicago["column_api_steps"] == [f"20260601T0{h}Z" for h in range(6)])  # fmt: skip
    level = getattr(series.registered.get("gbx_tiles_time_token"), "level", None)
    trec("token_session_zone", {"level": level, "results": got}, ok, suite=SUITE)
    assert ok, got
    # the cast reads the session's local clock, so it differs by the zone offset (a TIMESTAMP_NTZ has no zone to ignore)
    assert utc["sql_cast_ntz"] == "20260601T12Z" and chicago["sql_cast_ntz"] == "20260601T07Z", got


def test_5_folder_layout_retain_renames_step_directories(series, trec):
    """A folder series retires an expired step by renaming its directory to a dot name and deleting it (the rename
    is the part a Volume might refuse; the writer then falls back to removing the marker first)."""
    spark, root = series.spark, series.out + "/folder_retain"
    rows = [(H0 + dt.timedelta(hours=h), 2, x, y, _png(h * 4 + x * 2 + y)) for h in range(4) for x in range(2) for y in range(2)]
    df = spark.createDataFrame(rows, "t TIMESTAMP, z INT, x INT, y INT, bytes BINARY")
    df.write.format("xyz_gbx").mode("append").option("timeCol", "t").option("period", "PT1H").option("retain", "2").save(root)
    doc = json.load(open(root + "/tilejson.json"))
    left = sorted(p for p in os.listdir(root) if not p.startswith(".") and "." not in p)
    dots = sorted(p for p in os.listdir(root) if p.startswith(".2026"))
    ok = doc["time"]["tokens"] == ["20260601T02Z", "20260601T03Z"] and left == doc["time"]["tokens"] and dots == []
    trec("folder_retain_rename", {"tokens": doc["time"]["tokens"], "folders": left, "dot_leftovers": dots}, ok, suite=SUITE)
    assert ok, (doc["time"]["tokens"], left, dots)


def _fresh_registration(spark, name):
    """A session in which `name` is not registered and no probe is cached: a new session where the platform makes one,
    else (Serverless cannot copy its Connect session) the same session with the name's registration state dropped."""
    from databricks.labs.gbx import _api
    from databricks.labs.gbx.manager import capabilities

    try:
        return spark.newSession()
    except Exception:  # noqa: BLE001 - Serverless: the channel of the session cannot be copied
        _api._done(spark).discard(name)
        _api.chosen(spark).pop(name, None)
        capabilities.forget(spark)
        return spark


def test_6_first_use_picks_the_level_in_a_fresh_registration(series, trec):
    """The first call of a Python API function registers one name (`register(only=[name])`), not the whole library:
    the path that skipped the SQL-function probe before d6bee3074. A SQL function runner (a classic cluster) takes the SQL
    expression level; Serverless creates no SQL functions and takes the Python level, saying why."""
    from pyspark.sql import functions as F

    from databricks.labs.gbx import manager

    name = "gbx_tiles_time_token"
    serverless = os.environ.get("DATABRICKS_RUNTIME_VERSION", "").startswith("client.")
    expected = "L3" if serverless else "L0"
    full = series.registered.get(name)
    assert full is not None and full.level == expected, (expected, full)  # the full registration of the fixture
    fresh = _fresh_registration(series.spark, name)
    choices = manager.register(fresh, only=[name])
    choice = choices[name]
    first = {"level": choice.level, "variant": choice.variant, "reasons": list(choice.reasons)}
    steps = sorted(r[0] for r in fresh.table(series.table).select(tiles_time_token(F.col("t"), F.lit("PT1H"))).distinct().collect())
    exists = None if serverless else bool(fresh.catalog.functionExists(name))
    ok = choice.level == expected and steps == [f"20260601T0{h}Z" for h in range(6)] and (serverless or exists)
    if serverless:
        ok = ok and any("SQL functions are unavailable" in r for r in choice.reasons)
    trec("first_use_registration_level", {**first, "expected": expected, "function_exists": exists, "steps": steps}, ok, suite=SUITE)
    assert ok, (first, steps, exists)


def test_7_a_timestamp_ntz_column_ignores_the_session_time_zone(series, trec):
    """A TIMESTAMP_NTZ column is taken as it stands under any session zone; a TIMESTAMP column of the same wall clock
    is read as UTC, so both give the same steps in UTC and differ from a local reading only through a cast."""
    from pyspark.sql import functions as F

    spark = series.spark
    before = spark.conf.get("spark.sql.session.timeZone")
    ntz = spark.createDataFrame([(dt.datetime(2026, 6, 1, h, 5),) for h in range(3)], "t TIMESTAMP_NTZ")
    got = {}
    try:
        for zone in ("UTC", "America/Chicago"):
            spark.sql(f"SET TIME ZONE '{zone}'")
            got[zone] = {
                "ntz_column": sorted(r[0] for r in ntz.select(tiles_time_token(F.col("t"), F.lit("PT1H"))).collect()),
                "ntz_cast_of_timestamp": sorted(
                    r[0] for r in series.spark.table(series.table).select(tiles_time_token(F.col("t").cast("timestamp_ntz"), F.lit("PT1H"))).distinct().collect()
                ),
            }  # fmt: skip
    finally:
        spark.sql(f"SET TIME ZONE '{before}'")
    steps = [f"20260601T0{h}Z" for h in range(3)]
    ok = got["UTC"]["ntz_column"] == got["America/Chicago"]["ntz_column"] == steps
    # the cast reads the session's own wall clock: 00Z..05Z in UTC, 19Z (31 May) .. 00Z in Chicago (UTC-5 in June)
    local = ["20260531T19Z", "20260531T20Z", "20260531T21Z", "20260531T22Z", "20260531T23Z", "20260601T00Z"]
    ok = ok and got["America/Chicago"]["ntz_cast_of_timestamp"] == local
    trec("ntz_column_session_zone", got, ok, suite=SUITE)
    assert ok, got
