"""Tile tables end to end on Databricks: pyramids written with gbx_tiles_write, a merge refresh, lookups by tile id, the
PMTiles round trip, and probes of the platform behaviour the writer relies on (clustering after INSERT OVERWRITE, NOT
NULL contract columns, the raise_error append, scratch-table names, DESCRIBE DETAIL createdAt).

Every outcome is a record, written to ``<results dir>/<runtime tag>-tiles.json`` on a Volume that outlives the schema
the session drops. A case asserts only where the spec states the behaviour. The data is generated here: a three-band
GeoTIFF on the session's Volume (raster pyramid, zoom 0 to 10) and 400 random lines (MVT pyramid, zoom 0 to 12).
"""

import json
import os
import random
import shutil
import statistics
import sys
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).parent))
from _helpers import is_connect  # noqa: E402
from _records import Recorder, runtime_tag  # noqa: E402

from databricks.labs.gbx.tiles.errors import TileTableError  # noqa: E402
from databricks.labs.gbx.tiles.functions import (  # noqa: E402
    gbx_tiles_from_pmtiles,
    gbx_tiles_tilejson,
    gbx_tiles_to_pmtiles,
    gbx_tiles_write,
)

pytestmark = pytest.mark.tiles

RESULTS_DIR = os.environ.get("GBX_TILES_RESULTS_DIR", "/Volumes/geospatial_docs/geobrix/sample-data/geobrix/0.6.1-tiles/results")
MAX_Z_RASTER, MAX_Z_MVT = 10, 12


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
    r = Recorder(RESULTS_DIR, runtime_tag(pyspark_version=pyspark.__version__), "tiles", info, emit)
    r("runtime", r.info, suite="tiles")
    yield r
    r.flush()
    emit("TILES-RESULTS " + ", ".join(r.written))


def _rec(trec, id, value=None, ok=True, **extra):
    return trec(id, value, ok, suite="tiles", **extra)


def _peak_mb():
    """The peak memory of this process in MB (and the container's, where a cgroup reports it)."""
    import resource

    out = {"rss_mb": round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)}
    for p in ("/sys/fs/cgroup/memory.peak", "/sys/fs/cgroup/memory/memory.max_usage_in_bytes"):
        try:
            out["cgroup_peak_mb"] = round(int(Path(p).read_text().strip()) / 2**20, 1)
            break
        except (OSError, ValueError):
            continue
    return out


def _make_geotiff(path):
    import numpy as np
    import rasterio
    from rasterio.transform import from_bounds

    w, h = 1024, 512
    xs, ys = np.meshgrid(np.linspace(0, 1, w), np.linspace(0, 1, h))
    rng = np.random.default_rng(7)
    bands = [
        (255 * xs).astype("uint8"), (255 * ys).astype("uint8"),
        np.clip(127 + 80 * np.sin(12 * xs) * np.cos(9 * ys) + rng.normal(0, 8, xs.shape), 0, 255).astype("uint8"),
    ]  # fmt: skip
    local = os.path.join(tempfile.mkdtemp(prefix="gbx_tiles_"), "dem.tif")
    with rasterio.open(local, "w", driver="GTiff", width=w, height=h, count=3, dtype="uint8", crs="EPSG:4326",
                       transform=from_bounds(-6, 50, 2, 54, w, h), tiled=True, blockxsize=256, blockysize=256) as dst:  # fmt: skip
        for i, b in enumerate(bands, 1):
            dst.write(b, i)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    shutil.copyfile(local, path)  # sequential copy to the FUSE mount
    shutil.rmtree(os.path.dirname(local), ignore_errors=True)


def _lines(n=400, seed=11):
    rnd = random.Random(seed)
    out = []
    for i in range(n):
        x, y = rnd.uniform(-3, 1), rnd.uniform(51, 53)
        pts = [(x, y)]
        for _ in range(2):
            x, y = x + rnd.uniform(-0.15, 0.15), y + rnd.uniform(-0.1, 0.1)
            pts.append((x, y))
        out.append((i, "LINESTRING (" + ", ".join(f"{px:.5f} {py:.5f}" for px, py in pts) + ")"))
    return out


@pytest.fixture(scope="module")
def world(gpq, trec):
    from databricks.labs.gbx import register

    spark = gpq.spark
    register(spark)
    base = f"{gpq.catalog}.{gpq.schema}"
    tif = gpq.volume + "/raw/e2e/dem.tif"
    _make_geotiff(tif)
    spark.read.format("raster_gbx").load(tif).createOrReplaceTempView("e2e_rasters")
    spark.createDataFrame(_lines(), "id INT, wkt STRING").write.saveAsTable(f"{base}.e2e_feats")
    return SimpleNamespace(spark=spark, base=base, raster=f"{base}.e2e_raster_tiles", mvt=f"{base}.e2e_mvt_tiles",
                           feats=f"{base}.e2e_feats", exports=gpq.volume + "/exports")  # fmt: skip


def _mvt_pyramid(spark, feats, where="TRUE"):
    return spark.sql(f"""
        SELECT t.z, t.x, t.y, t.mvt_bytes
        FROM (SELECT * FROM {feats} WHERE {where}) r,
             LATERAL gbx_st_asmvt_pyramid(r.wkt, named_struct('name', CAST(r.id AS STRING)), 0, {MAX_Z_MVT}, 'roads') t
    """)


def _props(spark, table):
    return {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}


def _detail(spark, table):
    return spark.sql(f"DESCRIBE DETAIL {table}").first()


def _same_rows(spark, a, b):
    """(rows of a, rows of b, rows that differ by key or bytes)."""
    na, nb = spark.table(a).count(), spark.table(b).count()
    bad = spark.sql(f"""
        SELECT count(*) AS c FROM {a} x FULL OUTER JOIN {b} y ON x.tile_id = y.tile_id
        WHERE x.tile_id IS NULL OR y.tile_id IS NULL OR NOT (x.tile <=> y.tile)
    """).first().c
    return na, nb, bad


def test_1_raster_pyramid(world, trec):
    spark = world.spark
    frame = spark.sql(f"SELECT t.z, t.x, t.y, t.bytes FROM e2e_rasters, LATERAL gbx_rst_xyzpyramid(tile, 0, {MAX_Z_RASTER}) t")
    with trec.timed("eval_raster_pyramid_z0_10_no_write", suite="tiles"):  # the pyramid alone, to a sink that stores nothing
        frame.write.format("noop").mode("overwrite").save()
    before = _peak_mb()
    with trec.timed("write_raster_pyramid_z0_10", suite="tiles") as box:
        gbx_tiles_write(frame, world.raster, payload_col="bytes", metadata={"name": "e2e_raster"})
    df = spark.table(world.raster)
    n = df.count()
    props = _props(spark, world.raster)
    _rec(trec, "raster_pyramid", {"rows": n, "tile_type": props.get("gbx.tiles.tile_type"), "maxzoom": props.get("gbx.tiles.maxzoom"),
                                  "seconds": box["seconds"], "peak_before": before, "peak_after": _peak_mb()})  # fmt: skip
    assert n > 100 and df.where("z = 0").count() == 1
    assert props["gbx.tiles.tile_type"] == "png" and props["gbx.tiles.maxzoom"] == str(MAX_Z_RASTER)
    assert props["delta.enableChangeDataFeed"] == "true"
    assert list(_detail(spark, world.raster).clusteringColumns) == ["tile_id"]
    assert {f.name: f.nullable for f in df.schema.fields} == {c: False for c in ["tile_id", "z", "x", "y", "tile"]}
    assert all(bytes(r.tile)[:4] == b"\x89PNG" for r in df.limit(20).collect())


def test_1_mvt_pyramid(world, trec):
    spark = world.spark
    with trec.timed("write_mvt_pyramid_z0_12", suite="tiles") as box:
        gbx_tiles_write(_mvt_pyramid(spark, world.feats), world.mvt, payload_col="mvt_bytes", metadata={"name": "roads"})
    df = spark.table(world.mvt)
    n = df.count()
    props = _props(spark, world.mvt)
    _rec(trec, "mvt_pyramid", {"rows": n, "tile_type": props.get("gbx.tiles.tile_type"), "maxzoom": props.get("gbx.tiles.maxzoom"),
                               "seconds": box["seconds"], "peak": _peak_mb()})  # fmt: skip
    assert n > 1000 and props["gbx.tiles.tile_type"] == "mvt" and props["gbx.tiles.maxzoom"] == str(MAX_Z_MVT)
    assert props["delta.enableChangeDataFeed"] == "true"
    assert list(_detail(spark, world.mvt).clusteringColumns) == ["tile_id"]
    assert df.agg({"z": "max"}).first()[0] == MAX_Z_MVT and df.where("z = 0").count() == 1
    doc = gbx_tiles_tilejson(spark, world.mvt, tiles_url="https://t.example.com/{z}/{x}/{y}.pbf")
    assert doc["tilejson"] == "3.0.0" and (doc["minzoom"], doc["maxzoom"]) == (0, MAX_Z_MVT)


def test_2_merge_refresh_of_a_subset(world, trec):
    spark = world.spark
    before = {r.tile_id: bytes(r.tile) for r in spark.table(world.mvt).collect()}
    subset = _mvt_pyramid(spark, world.feats, "id < 40")
    touched = {(r.z, r.x, r.y) for r in subset.select("z", "x", "y").distinct().collect()}
    with trec.timed("merge_refresh_subset", suite="tiles"):
        gbx_tiles_write(subset, world.mvt, mode="merge", payload_col="mvt_bytes")
    after = {r.tile_id: (r.z, r.x, r.y, bytes(r.tile)) for r in spark.table(world.mvt).collect()}
    changed = {t for t, v in after.items() if before.get(t) != v[3]}
    replaced_bytes = sum(len(after[t][3]) for t in changed)
    _rec(trec, "merge_refresh", {"rows_before": len(before), "rows_after": len(after), "tiles_in_subset": len(touched),
                                 "tiles_changed": len(changed), "bytes_replaced": replaced_bytes})  # fmt: skip
    assert len(after) == len(before)  # the subset's tiles all exist already
    assert changed and {after[t][:3] for t in changed} <= touched
    assert all(before[t] == after[t][3] for t in before if after[t][:3] not in touched)  # other tiles untouched
    # append refuses a key that exists, with a Fix:
    with pytest.raises(TileTableError, match="Fix:"):
        gbx_tiles_write(subset, world.mvt, mode="append", payload_col="mvt_bytes")
    _rec(trec, "append_refuses_existing_key", "TileTableError with Fix:")
    assert spark.table(world.mvt).count() == len(before)


def test_3_lookup_by_tile_id(world, trec):
    from databricks.labs.gbx import register

    spark = world.spark
    register(spark, only=["gbx_tile_id", "gbx_tile_zxy"])
    for table in (world.raster, world.mvt):
        bad = spark.sql(f"""
            SELECT count(*) AS c FROM {table}
            WHERE tile_id <> gbx_tile_id(z, x, y) OR gbx_tile_zxy(tile_id).z <> z
               OR gbx_tile_zxy(tile_id).x <> x OR gbx_tile_zxy(tile_id).y <> y
        """).first().c
        _rec(trec, f"tile_id_zxy_consistent_{table.rsplit('.', 1)[-1]}", {"mismatches": bad}, ok=bad == 0)
        assert bad == 0
    rows = spark.table(world.mvt).where("z = 12").limit(20).collect()
    times, literal = [], []  # the function in the filter (scans the table), and the id computed first
    for r in rows:
        t0 = time.time()
        got = spark.sql(f"SELECT tile FROM {world.mvt} WHERE tile_id = gbx_tile_id(:z, :x, :y)",
                        args={"z": r.z, "x": r.x, "y": r.y}).first()  # fmt: skip
        times.append(time.time() - t0)
        assert bytes(got.tile) == bytes(r.tile)
    _rec(trec, "function_in_filter_ms", {"n": len(times), "median_ms": round(1000 * statistics.median(times), 1),
                                         "max_ms": round(1000 * max(times), 1)})  # fmt: skip
    for r in rows:
        t0 = time.time()
        got = spark.sql(f"SELECT tile FROM {world.mvt} WHERE tile_id = {int(r.tile_id)}").first()
        literal.append(time.time() - t0)
        assert bytes(got.tile) == bytes(r.tile)
    _rec(trec, "lookup_by_literal_id_ms", {"n": len(literal), "median_ms": round(1000 * statistics.median(literal), 1),
                                           "max_ms": round(1000 * max(literal), 1)})  # fmt: skip
    # the documented lookup: the id first (its own statement), then the filter by the value
    first = []
    for r in rows:
        t0 = time.time()
        tid = spark.sql("SELECT gbx_tile_id(:z, :x, :y) AS t", args={"z": r.z, "x": r.x, "y": r.y}).first().t
        got = spark.sql(f"SELECT tile FROM {world.mvt} WHERE tile_id = :t", args={"t": tid}).first()
        first.append(time.time() - t0)
        assert bytes(got.tile) == bytes(r.tile)
    _rec(trec, "lookup_id_first_ms", {"n": len(first), "median_ms": round(1000 * statistics.median(first), 1),
                                      "max_ms": round(1000 * max(first), 1)})  # fmt: skip
    from pmtiles.tile import zxy_to_tileid

    empty = spark.sql(f"SELECT tile FROM {world.mvt} WHERE tile_id = :t", args={"t": zxy_to_tileid(12, 0, 0)}).first()
    assert empty is None  # a tile with no row is an empty tile
    _rec(trec, "named_markers_args", "spark.sql(args={...}) works")
    _rec(trec, "register_only", "register(spark, only=[...]) works")


def test_4_pmtiles_round_trip(world, trec):
    spark = world.spark
    os.makedirs(world.exports, exist_ok=True)
    for kind, table in (("raster", world.raster), ("mvt", world.mvt)):
        archive = f"{world.exports}/{kind}.pmtiles"
        back = f"{table}_back"
        with trec.timed(f"to_pmtiles_{kind}", suite="tiles"):
            assert gbx_tiles_to_pmtiles(spark, table, archive) == archive
        with trec.timed(f"from_pmtiles_{kind}", suite="tiles"):
            assert gbx_tiles_from_pmtiles(spark, archive, back) == back
        na, nb, bad = _same_rows(spark, table, back)
        _rec(trec, f"pmtiles_round_trip_{kind}", {"rows": na, "rows_back": nb, "differ": bad,
                                                  "archive_mb": round(Path(archive).stat().st_size / 2**20, 2)}, ok=na == nb and bad == 0)  # fmt: skip
        assert na == nb and bad == 0


def test_5_platform_probes(world, trec):
    """What the writer relies on, probed directly on a tiny table (records only; the asserts are the spec's)."""
    spark = world.spark
    t = f"{world.base}.e2e_probe"
    spark.sql(f"CREATE OR REPLACE TABLE {t} (k BIGINT NOT NULL, v BINARY NOT NULL) USING delta CLUSTER BY (k)")
    spark.sql(f"INSERT INTO {t} VALUES (1, X'00')")
    _rec(trec, "create_not_null_then_insert", "ok")  # the writer's two statements (CREATE ... NOT NULL; INSERT)
    spark.sql(f"INSERT OVERWRITE {t} SELECT k, v FROM VALUES (2L, X'01') AS s(k, v)")
    cols = list(_detail(spark, t).clusteringColumns)
    nullable = {f.name: f.nullable for f in spark.table(t).schema.fields}
    _rec(trec, "insert_overwrite_keeps_clustering", {"clusteringColumns": cols, "nullable_after": nullable}, ok=cols == ["k"])
    try:
        spark.sql(f"""MERGE INTO {t} AS t USING (SELECT 2L AS k, X'02' AS v) AS s ON t.k = s.k
                      WHEN MATCHED THEN UPDATE SET t.v = CAST(raise_error('gbx_tiles_key_exists') AS BINARY)
                      WHEN NOT MATCHED THEN INSERT *""")  # fmt: skip
        _rec(trec, "merge_raise_error_append", "NOT RAISED", ok=False)
        pytest.fail("the MERGE with raise_error did not raise on a matched key")
    except Exception as e:  # noqa: BLE001
        if isinstance(e, pytest.fail.Exception):
            raise
        ok = "gbx_tiles_key_exists" in str(e)
        _rec(trec, "merge_raise_error_append", {"raised": type(e).__name__, "marker_in_message": ok}, ok=ok)
        assert ok
    spark.sql(f"MERGE INTO {t} AS t USING (SELECT 3L AS k, X'03' AS v) AS s ON t.k = s.k "
              "WHEN MATCHED THEN UPDATE SET t.v = CAST(raise_error('gbx_tiles_key_exists') AS BINARY) WHEN NOT MATCHED THEN INSERT *")  # fmt: skip
    assert spark.table(t).count() == 2  # an unmatched key appends
    # DESCRIBE DETAIL createdAt: the type the stale-stage sweep reads
    from databricks.labs.gbx.tiles import _write

    d = _detail(spark, t)
    created = d["createdAt"]
    dtype = spark.sql(f"DESCRIBE DETAIL {t}").schema["createdAt"].dataType.simpleString()
    stale = _write._is_stale(created)
    _rec(trec, "describe_detail_created_at", {"python_type": type(created).__name__, "tz_aware": created.tzinfo is not None,
                                              "spark_type": dtype, "is_stale_now": stale}, ok=stale is False)  # fmt: skip
    assert stale is False


def test_6_scratch_tables_are_gone(world, trec):
    """Scratch names (a double underscore) work on this catalog, and no write leaves one behind."""
    spark = world.spark
    left = [r.tableName for r in spark.sql(f"SHOW TABLES IN {world.base} LIKE '__gbx_tiles_stage_*'").collect()]
    probe = f"{world.base}.__gbx_tiles_stage_" + "0" * 32
    spark.sql(f"CREATE TABLE {probe} (a INT) USING delta")
    seen = [r.tableName for r in spark.sql(f"SHOW TABLES IN {world.base} LIKE '__gbx_tiles_stage_*'").collect()]
    d = _detail(spark, probe)["createdAt"]
    spark.sql(f"DROP TABLE {probe}")
    _rec(trec, "stage_names", {"left_after_writes": left, "double_underscore_name_created_and_listed": probe.rsplit(".", 1)[-1] in seen,
                               "created_at_type": type(d).__name__}, ok=not left)  # fmt: skip
    assert left == []


def test_7_pending_surfaces(world, trec):
    _rec(trec, "uc", "pending install (full UC gate at release)")
    _rec(trec, "lakebase", "pending joint session")
    _rec(trec, "peak_memory_end", _peak_mb())
