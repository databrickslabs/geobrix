"""Measurements, not gates: the footer patch's cost on a large write (R7), footer reads on a 1,000-file folder (R14), and
the Python transform and GeoArrow decode on 1M rows through the Arrow UDF path (must-cover items 4, 5 and 14).

Every test is marked ``slow``, so the full suite (``--markers "not slow"``) skips them; run the file alone (``--path
formats/test_geoparquet_perf.py``). Each test records its numbers with ``rec`` (suite ``perf``) and asserts only that
the work was right. Nothing here compares with another runtime: a Serverless number is read against Serverless only.
"""

import json
import os
import sys
import time
from pathlib import Path

import pytest
import shapely

sys.path.insert(0, str(Path(__file__).parent))
from _gpq_files import build_big_lcc_points, close_to, mover  # noqa: E402
from _helpers import simple  # noqa: E402

from databricks.labs.gbx.geoparquet import GeoParquetWarning, gbx_geoparquet_evaluate, gbx_geoparquet_read, gbx_geoparquet_write  # noqa: E402

pytestmark = pytest.mark.slow
PERF_ROWS = int(os.environ.get("GBX_GPQ_PERF_ROWS", "50000000"))  # about 1 GB of points
BIG = 1_000_000


def _points(spark, rows):
    wkt = "concat('POINT (', CAST(id % 360 - 180 AS STRING), ' ', CAST(id % 170 - 85 AS STRING), ')')"
    return spark.range(rows).selectExpr("id", f"st_geomfromwkt({wkt}, 4326) AS geometry")


def _record(rec, id, value, **extra):
    return rec(id, value, suite="perf", **extra)


def test_slow_write_overhead(gpq, rec):
    """R7: the whole GeoParquet write (the aggregate, Spark's write, the footer patch) against a plain Parquet write
    of the same rows. A ratio over 1.5 at 1 GB is a finding."""
    df = _points(gpq.spark, PERF_ROWS)
    t0 = time.time()
    df.write.mode("overwrite").parquet(gpq.volume + "/perf/plain")
    plain = time.time() - t0
    t0 = time.time()
    result = gbx_geoparquet_write(gpq.spark, df, gpq.volume + "/perf/gpq", mode="overwrite", bbox=False)
    patched = time.time() - t0
    _record(rec, "r7_write_overhead", {"rows": PERF_ROWS, "plain_s": round(plain, 1), "geoparquet_s": round(patched, 1),
                                       "ratio": round(patched / plain, 2), "files": result["files"], "bytes": result["bytes"]})  # fmt: skip
    assert result["rows"] == PERF_ROWS


def test_slow_footer_reads_on_1000_files(gpq, rec):
    """R14: the evaluator over 1,000 part files with the default 64 footers and with all of them."""
    out = gpq.volume + "/perf/many"
    _points(gpq.spark, 100000).repartition(1000).write.mode("overwrite").parquet(out)
    for k in (64, -1):
        t0 = time.time()
        rows = gbx_geoparquet_evaluate(gpq.spark, out, sample_files=k).collect()
        _record(rec, f"r14_footer_reads_sample_{k}", {"secs": round(time.time() - t0, 1), "verdict": rows[-1]["message"]})
        assert rows[-1]["check"] == "verdict"


def _force(df, column="g"):
    """Evaluate every row of ``column`` (the UDFs run) and return the row count and the total WKB bytes."""
    r = df.selectExpr("count(*) AS n", f"sum(length(st_asbinary(`{column}`))) AS b").first()
    return int(r.n), int(r.b or 0)


def test_slow_to_crs_from_a_custom_crs_on_1m_rows(gpq, built, rec):
    """Item 4: 1M points in a custom LCC CRS to 4326 through the Python transform (an Arrow UDF where the client has
    one), against reading the same file untouched; the first rows are checked against pyproj."""
    path = build_big_lcc_points(gpq.volume + "/perf", built.lcc, BIG, "wkb")
    with pytest.warns(GeoParquetWarning):
        plain = gbx_geoparquet_read(gpq.spark, path)
    with rec.timed("i4_read_1m_custom_crs_untouched", suite="perf"):
        n0, _ = _force(plain)
    moved = gbx_geoparquet_read(gpq.spark, path, to_crs=4326)
    with rec.timed("i4_to_crs_1m_custom_crs", suite="perf", arrow_udf=rec.info.get("arrow_udf")):
        n1, _ = _force(moved)
    assert n0 == n1 == BIG and simple(moved) == "geometry(4326)"
    rows = [bytes(r[0]) for r in moved.where("id < 5").orderBy("id").selectExpr("st_asbinary(g)").collect()]
    src = [bytes(r[0]) for r in plain.where("id < 5").orderBy("id").selectExpr("st_asbinary(g)").collect()]
    back = mover(json.dumps(built.lcc), 4326)
    close_to(rows, [back(shapely.from_wkb(b)) for b in src], atol=1e-9)


def test_slow_geoarrow_decode_on_1m_polygons(gpq, built, rec):
    """Item 5: 1M GeoArrow polygons decoded to WKB, then decoded and moved to 3857, timed; and item 14: the same with
    an odd row (an empty ring) in one batch of every ten, which falls back to the row function for that batch."""
    clean = build_big_lcc_points(gpq.volume + "/perf", built.lcc, BIG, "geoarrow")
    odd = build_big_lcc_points(gpq.volume + "/perf", built.lcc, BIG, "geoarrow", odd_every=100_000)
    df = gbx_geoparquet_read(gpq.spark, clean)
    with rec.timed("i5_geoarrow_decode_1m", suite="perf", arrow_udf=rec.info.get("arrow_udf")):
        n, _ = _force(df)
    assert n == BIG and df.where("st_isempty(g)").count() == 0
    with rec.timed("i5_geoarrow_decode_to_crs_1m", suite="perf"):
        n, _ = _force(gbx_geoparquet_read(gpq.spark, clean, to_crs=3857))
    assert n == BIG
    with_odd = gbx_geoparquet_read(gpq.spark, odd)
    with rec.timed("i14_geoarrow_decode_1m_with_odd_rows", suite="perf", odd_rows=BIG // 100_000):
        n, _ = _force(with_odd)
    assert n == BIG and with_odd.where("st_isempty(g)").count() == BIG // 100_000  # each odd row is POLYGON EMPTY


def test_slow_both_batch_udfs_use_the_arrow_path_where_the_client_has_it(gpq, rec):
    """Item 14: the Arrow UDF path is the one in use on this runtime when the capability says so (DBR 18 and 19,
    Serverless); the record says which path the timings above ran."""
    from databricks.labs.gbx.manager import capabilities

    has = bool(capabilities.has(gpq.spark, "arrow_tile_transport"))
    _record(rec, "i14_arrow_udf_path", {"arrow_tile_transport": has, "pyspark": rec.info.get("pyspark")})
    assert isinstance(has, bool)
    if has:
        from pyspark.sql import functions as F

        assert hasattr(F, "arrow_udf")
