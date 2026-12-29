"""Local timing of ``gbx_tiles_build_overviews``: a real COG, and the DataFrame form against the table form.

Two modes, each one process on a local Delta Spark session (the Delta jars of the Maven cache; no GeoBrix JAR, so every
function runs at the Python level):

* ``real``  -- the same pyramid of a raster two ways. ``overviews``: ``gbx_rst_xyzpyramid(min_z=from_z, max_z=from_z)``
  -> ``gbx_tiles_write`` -> ``gbx_tiles_build_overviews(.., min_z)``. ``source``: ``gbx_rst_xyzpyramid(min_z, from_z)``
  -> ``gbx_tiles_write``. Prints the wall time of each phase and the tiles per zoom. ``--compare`` (after both) lists
  how far the built tiles are from the rendered ones.
* ``forms`` -- ``--n`` finest tiles (a square block of real tile bytes, cycled) built down to ``--min-z`` by the table
  form (``gbx_tiles_build_overviews(spark, table, ..)``, the finest level written first) or the DataFrame form
  (``gbx_tiles_build_overviews(spark, frame, ..)`` written to Parquet), to find where the table form wins.

This module times the build and write around the parent kernel; the kernel's own split is ``tileparent_timing``.

Usage::

    python -m databricks.labs.gbx.bench.tile_overviews_timing real --aoi COG --route overviews|source [--cores 1]
    python -m databricks.labs.gbx.bench.tile_overviews_timing forms --n 10000 --form table|frame --seed-aoi COG

Prints ``RESULT <json>`` last.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import shlex
import shutil
import sys
import time
from pathlib import Path
from typing import Dict, List, Optional

DELTA = "io.delta.sql.DeltaSparkSessionExtension"
CATALOG = "org.apache.spark.sql.delta.catalog.DeltaCatalog"
VERSION = "4.0.1"


def _jars() -> List[Path]:
    here = Path(__file__).resolve()
    for repo in (
        os.environ.get("GBX_M2_REPO"),
        here.parents[7] / "scripts" / "docker" / "m2",
        Path.home() / ".m2" / "repository",
    ):
        if not repo:
            continue
        jars = [
            Path(repo)
            / f"io/delta/delta-spark_2.13/{VERSION}/delta-spark_2.13-{VERSION}.jar",
            Path(repo)
            / f"io/delta/delta-storage/{VERSION}/delta-storage-{VERSION}.jar",
        ]
        if all(j.is_file() for j in jars):
            return jars
    raise SystemExit(
        "PRECONDITION MISSING: the Delta jars (run gbx:test:python once to fetch them); not run"
    )


def session(warehouse: str, cores: int, partitions: int, snapshot_partitions: int = 2):
    """A local Delta session, as ``test/zarr/conftest.delta_session`` builds it, with ``cores`` task slots."""
    os.environ.setdefault(
        "PYSPARK_SUBMIT_ARGS",
        f"--driver-class-path {shlex.quote(os.pathsep.join(map(str, _jars())))} --driver-memory 8g pyspark-shell",
    )
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.master(f"local[{cores}]")
        .appName("gbx-tile-overviews-timing")
        .config("spark.sql.extensions", DELTA)
        .config("spark.sql.catalog.spark_catalog", CATALOG)
        .config("spark.sql.warehouse.dir", warehouse)
        .config("spark.sql.shuffle.partitions", str(partitions))
        # Delta reads its log in this many tasks (default 50): a table of a few thousand rows pays 50 tasks per query
        .config("spark.databricks.delta.snapshotPartitions", str(snapshot_partitions))
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.delta.logStore.class", "io.delta.storage.LocalLogStore")
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem")
        .config(
            "spark.hadoop.fs.AbstractFileSystem.file.impl",
            "org.apache.hadoop.fs.local.RawLocalFs",
        )
        .getOrCreate()
    )


def _per_zoom(spark, table: str) -> Dict[int, int]:
    return {
        r.z: r.n
        for r in spark.sql(
            f"SELECT z, count(*) n FROM {table} GROUP BY z ORDER BY z"
        ).collect()
    }


def _timed(label: str, fn, out: Dict[str, object]):
    t = time.perf_counter()
    value = fn()
    out[label] = round(time.perf_counter() - t, 3)
    print(f"  {label}: {out[label]} s", flush=True)
    return value


def real(a) -> Dict[str, object]:
    from databricks.labs.gbx import register
    from databricks.labs.gbx.tiles.functions import (
        gbx_tiles_build_overviews,
        gbx_tiles_write,
    )

    work = Path(a.work)
    work.mkdir(parents=True, exist_ok=True)
    spark = session(str(work / "wh"), a.cores, a.partitions, a.snapshot_partitions)
    register(spark)
    # the reader lists a folder: the AOI sits alone in its own folder
    spark.read.format("gtiff_gbx").load(
        str(Path(a.aoi).parent)
    ).createOrReplaceTempView("rasters")
    table = f"tiles_{a.route}"
    spark.sql(f"DROP TABLE IF EXISTS {table}")
    out: Dict[str, object] = {
        "route": a.route,
        "aoi": a.aoi,
        "cores": a.cores,
        "from_z": a.from_z,
        "min_z": a.min_z,
    }
    print(
        f"route={a.route} cores={a.cores} z{a.min_z}-z{a.from_z} format={a.format} size={a.size}",
        flush=True,
    )
    lo = a.from_z if a.route == "overviews" else a.min_z
    frame = spark.sql(
        f"SELECT t.z, t.x, t.y, t.bytes FROM rasters, LATERAL gbx_rst_xyzpyramid(tile, {lo}, {a.from_z}, '{a.format}', {a.size}) t"
    )
    _timed(
        "render_and_write_s",
        lambda: gbx_tiles_write(frame, table, metadata={"name": "aoi"}),
        out,
    )
    out["tiles_after_write"] = _per_zoom(spark, table)
    if a.route == "overviews":
        _timed(
            "build_overviews_s",
            lambda: gbx_tiles_build_overviews(spark, table, a.min_z),
            out,
        )
    out["total_s"] = round(sum(v for k, v in out.items() if k.endswith("_s")), 3)
    out["tiles_per_zoom"] = _per_zoom(spark, table)
    # keep the tiles for --compare: the zoom, x, y and the tile bytes
    spark.sql(f"SELECT z, x, y, tile FROM {table} WHERE z < {a.from_z}").write.mode(
        "overwrite"
    ).parquet(str(work / f"out_{a.route}"))
    spark.stop()
    return out


def compare(a) -> Dict[str, object]:
    """Mean absolute difference per band value between the built and the rendered tile of the same (z, x, y)."""
    import io

    import numpy as np
    import pandas as pd
    from PIL import Image

    work = Path(a.work)
    o = pd.read_parquet(work / "out_overviews").set_index(["z", "x", "y"])
    s = pd.read_parquet(work / "out_source").set_index(["z", "x", "y"])
    common = o.index.intersection(s.index)
    res: Dict[str, object] = {
        "tiles_overviews": len(o),
        "tiles_source": len(s),
        "common": len(common),
        "only_overviews": len(o.index.difference(s.index)),
        "only_source": len(s.index.difference(o.index)),
    }
    diffs = {}
    for z in sorted({k[0] for k in common}):
        ds = []
        keys = [k for k in common if k[0] == z]
        for k in keys[
            :: max(1, len(keys) // 200)
        ]:  # an even sample: the first tiles are the raster's edge
            ia = np.asarray(
                Image.open(io.BytesIO(bytes(o.loc[k, "tile"]))).convert("RGBA")
            ).astype(float)
            ib = np.asarray(
                Image.open(io.BytesIO(bytes(s.loc[k, "tile"]))).convert("RGBA")
            ).astype(float)
            both = (ia[..., 3] > 0) & (ib[..., 3] > 0)
            if both.any():
                ds.append(np.abs(ia[both][:, :3] - ib[both][:, :3]).mean())
        diffs[int(z)] = round(float(np.mean(ds)), 3) if ds else None
    res["mean_abs_diff_by_zoom_levels_of_255"] = diffs
    return res


def forms(a) -> Dict[str, object]:
    from databricks.labs.gbx import register
    from databricks.labs.gbx.tiles.functions import (
        gbx_tiles_build_overviews,
        gbx_tiles_write,
    )

    work = Path(a.work)
    work.mkdir(parents=True, exist_ok=True)
    spark = session(str(work / "wh"), a.cores, a.partitions, a.snapshot_partitions)
    register(spark)
    # real tile bytes, cycled: 32 z15 tiles rendered from the seed raster (as gbx_rst_xyzpyramid renders them)
    from databricks.labs.gbx._gdal_policy import open_data
    from databricks.labs.gbx.pyrx.core import xyz

    with open_data(a.seed_aoi) as ds:
        west, south, east, north = xyz._wgs84_bounds(ds)
        tiles = list(xyz._TMS.tiles(west, south, east, north, [a.from_z]))
        step = max(1, len(tiles) // 32)
        in_range = xyz._resolve_or_outcome(ds, "auto")
        if in_range is None:
            in_range = xyz._NO_RESCALE
        seeds = [
            xyz.render_tile(
                ds, t.z, t.x, t.y, "PNG", 256, "bilinear", in_range=in_range
            )
            for t in tiles[::step][:32]
        ]
    side = math.isqrt(a.n)
    z0 = a.from_z
    base_x = 1 << (z0 - 1)
    rows = [
        (z0, base_x + x, base_x + y, seeds[(x * 7 + y * 3) % len(seeds)])
        for x in range(side)
        for y in range(side)
    ]
    finest = spark.createDataFrame(
        rows, "z INT, x INT, y INT, bytes BINARY"
    ).repartition(a.partitions)
    out: Dict[str, object] = {
        "form": a.form,
        "finest_tiles": len(rows),
        "from_z": z0,
        "min_z": a.min_z,
        "cores": a.cores,
        "seed_bytes_mean": round(sum(map(len, seeds)) / len(seeds)),
    }
    print(
        f"form={a.form} finest={len(rows)} z{a.min_z}-z{z0} cores={a.cores}", flush=True
    )
    if a.form == "table":
        table = f"forms_{a.n}"
        spark.sql(f"DROP TABLE IF EXISTS {table}")
        _timed("write_finest_s", lambda: gbx_tiles_write(finest, table), out)
        _timed("build_s", lambda: gbx_tiles_build_overviews(spark, table, a.min_z), out)
        out["tiles_per_zoom"] = _per_zoom(spark, table)
    else:
        dest = work / f"frame_{a.n}"
        shutil.rmtree(dest, ignore_errors=True)
        finest.write.mode("overwrite").parquet(str(work / f"finest_{a.n}"))
        src = spark.read.parquet(str(work / f"finest_{a.n}"))
        built = gbx_tiles_build_overviews(spark, src, a.min_z)
        _timed(
            "build_and_write_s",
            lambda: built.write.mode("overwrite").parquet(str(dest)),
            out,
        )
        back = spark.read.parquet(str(dest))
        out["tiles_per_zoom"] = {
            r.z: r.n
            for r in back.groupBy("z").count().withColumnRenamed("count", "n").collect()
        }
    spark.stop()
    return out


def main(argv: Optional[List[str]] = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = p.add_subparsers(dest="mode", required=True)
    for name in ("real", "forms", "compare"):
        q = sub.add_parser(name)
        q.add_argument("--work", default="/tmp/gbx-t6/work")
        q.add_argument("--cores", type=int, default=1)
        q.add_argument("--partitions", type=int, default=0, help="default: the cores")
        q.add_argument(
            "--snapshot-partitions",
            type=int,
            default=2,
            help="spark.databricks.delta.snapshotPartitions",
        )
        q.add_argument("--from-z", type=int, default=15)
        q.add_argument("--min-z", type=int, default=8)
        if name == "real":
            q.add_argument("--aoi", required=True)
            q.add_argument("--route", choices=["overviews", "source"], required=True)
            q.add_argument("--format", default="PNG")
            q.add_argument("--size", type=int, default=256)
        if name == "forms":
            q.add_argument("--n", type=int, required=True)
            q.add_argument("--form", choices=["table", "frame"], required=True)
            q.add_argument(
                "--seed-aoi",
                default="/tmp/gbx-t6/aoi_4000/aoi.tif",
                help="a raster whose tiles seed the frame",
            )
    a = p.parse_args(argv)
    a.partitions = a.partitions or getattr(a, "cores", 1)
    res = {"real": real, "forms": forms, "compare": compare}[a.mode](a)
    print("RESULT " + json.dumps(res))
    return 0


if __name__ == "__main__":
    sys.exit(main())
