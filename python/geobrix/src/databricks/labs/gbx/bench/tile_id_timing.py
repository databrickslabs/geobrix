"""Timing of ``gbx_tile_id`` over N rows (default 10 million): the Spark UDF form, a no-op UDF of the same shape (the
boundary floor), a plain scan, and the numpy kernel on its own.

This is the run behind the tile id table on the Performance page (``docs/docs/api/performance.mdx``, "Arrow scalar
UDFs"). It is a single-task local timing: ``local[<parallelism>]``, no JAR, no cluster. The UDF form follows the PySpark
in the environment: the Arrow batch UDF on PySpark 4.1 and later, the exact row UDF on 4.0. Time both by running it in
a venv of each version. ``gbx:bench:local-timing`` has no set for this UDF (``levels_family.WEB_TILES_PENDING``), so
this module is the standing way to repeat the measurement.

Usage (set ``PYSPARK_PYTHON`` to the interpreter that runs it)::

    python -m databricks.labs.gbx.bench.tile_id_timing [--rows N] [--parallelism P] [--repeats R] [--data-dir DIR]

Prints one line, ``RESULT <json>``: the walls of each form and ``ns_per_row``, plus the kernel share two ways (the numpy
kernel over the UDF time, and the UDF minus the floor over the UDF time).
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import tempfile
import time
from typing import List

import numpy as np
import pyarrow as pa


def _spark(parallelism: int):
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.master(f"local[{parallelism}]")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def _data(spark, rows: int, parallelism: int, data_dir: str):
    """``rows`` tiles at zoom 8 to 14 (pseudo-random columns and rows), written once as Parquet and re-read."""
    path = os.path.join(data_dir, f"tile_id_{rows}.parquet")
    if not os.path.exists(path):
        (
            spark.range(rows)
            .selectExpr("CAST(8 + (id % 7) AS INT) z", "id")
            .selectExpr(
                "z",
                "CAST(pmod(id * 7919, shiftleft(1L, z)) AS INT) x",
                "CAST(pmod(id * 104729, shiftleft(1L, z)) AS INT) y",
            )
            .repartition(parallelism * 2)
            .write.parquet(path)
        )
    return spark.read.parquet(path)


def _floor():
    """A UDF of the same shape as ``gbx_tile_id`` with no kernel: what the Python boundary costs."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import LongType

    if getattr(F, "arrow_udf", None) is not None:
        return F.arrow_udf(LongType())(
            lambda z, x, y: pa.array(np.zeros(len(z), dtype=np.int64))
        )
    return F.udf(lambda z, x, y: 0, LongType(), useArrow=False)


def measure(
    rows: int = 10_000_000, parallelism: int = 2, repeats: int = 3, data_dir: str = ""
) -> dict:
    import pyspark
    from pyspark.sql import functions as F

    from databricks.labs.gbx.tiles import _hilbert as H
    from databricks.labs.gbx.tiles import _udfs as U

    spark = _spark(parallelism)
    df = _data(
        spark,
        rows,
        parallelism,
        data_dir or tempfile.mkdtemp(prefix="gbx_tile_id_timing_"),
    )
    floor = _floor()

    def run(expr) -> float:
        t = time.perf_counter()
        df.select(expr.alias("r")).write.format("noop").mode("overwrite").save()
        return time.perf_counter() - t

    pdf = df.toPandas()
    z, x, y = (pdf[c].to_numpy(dtype=np.int64) for c in ("z", "x", "y"))
    n = len(z)

    def numpy_batches(size: int) -> float:
        t = time.perf_counter()
        for i in range(0, n, size):
            H.tile_id_vec(z[i : i + size], x[i : i + size], y[i : i + size])
        return time.perf_counter() - t

    za, xa, ya = (pa.array(a.astype("int32")) for a in (z, x, y))

    def arrow_batches(size: int = 10_000) -> float:
        t = time.perf_counter()
        for i in range(0, n, size):
            U._tile_id_arrow(za.slice(i, size), xa.slice(i, size), ya.slice(i, size))
        return time.perf_counter() - t

    run(U.tile_id_udf("z", "x", "y"))  # warm the Python workers
    run(floor("z", "x", "y"))
    walls = {
        "udf": [run(U.tile_id_udf("z", "x", "y")) for _ in range(repeats)],
        "floor": [run(floor("z", "x", "y")) for _ in range(repeats)],
        "scan_only": [run(F.col("z")) for _ in range(repeats)],
        "numpy_full": [numpy_batches(n) for _ in range(repeats)],
        "numpy_10k_batches": [numpy_batches(10_000) for _ in range(repeats)],
        "arrow_fn_10k_batches": [arrow_batches() for _ in range(repeats)],
    }
    per_row = {k: round(statistics.median(v) / n * 1e9, 1) for k, v in walls.items()}
    per_row["udf_minus_floor"] = round(per_row["udf"] - per_row["floor"], 1)
    return {
        "pyspark": pyspark.__version__,
        "form": "arrow" if getattr(F, "arrow_udf", None) is not None else "row",
        "rows": n,
        "parallelism": parallelism,
        "walls_s": walls,
        "ns_per_row": per_row,
        "share_numpy_kernel_of_udf_pct": round(
            100 * per_row["numpy_10k_batches"] / (per_row["udf"] * parallelism), 1
        ),
        "share_udf_over_floor_pct": round(
            100 * per_row["udf_minus_floor"] / per_row["udf"], 1
        ),
    }


def main(argv: List[str] = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--rows", type=int, default=10_000_000)
    p.add_argument("--parallelism", type=int, default=2)
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument(
        "--data-dir",
        default="",
        help="where the generated Parquet input is kept (default: a temp folder)",
    )
    a = p.parse_args(argv)
    print("RESULT " + json.dumps(measure(a.rows, a.parallelism, a.repeats, a.data_dir)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
