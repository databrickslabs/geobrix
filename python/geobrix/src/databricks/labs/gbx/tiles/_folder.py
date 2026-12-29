"""Write one slice of a tile table as a ``{z}/{x}/{y}`` folder (``gbx_tiles_to_folder``)."""

from __future__ import annotations

import json
from typing import Any

from databricks.labs.gbx.tiles import _contract as C
from databricks.labs.gbx.tiles import _steps
from databricks.labs.gbx.tiles._pmtiles import _slice_filter
from databricks.labs.gbx.tiles._write import _check_table_name, table_properties

_OPTIONS = (
    "scheme",
    "tilecompression",
    "catalog",
)  # the xyz_gbx writer options, lower-cased as Spark passes them


def to_folder(
    spark, table: str, path: str, *, time: Any = None, tileset: Any = None, **options
) -> str:
    """Write one slice of the tile table ``table`` with the ``xyz_gbx`` writer; returns ``path``.

    A gzip MVT table already stores gzipped payloads, and the writer writes a gzipped payload as it is, so the files hold
    each tile gzipped once whatever ``tileCompression`` says.
    """
    from pyspark.sql import functions as F

    from databricks.labs.gbx import manager

    _check_table_name(table)
    info = C.read_properties(table_properties(spark, table), tileset)
    frame = spark.table(table)
    conds, sel = _slice_filter(spark, table, info, time, tileset)
    for cond in conds:
        frame = frame.where(cond)
    mode = str(options.pop("mode", "append"))
    unknown = sorted(k for k in options if k.lower() not in _OPTIONS)
    if unknown:
        raise ValueError(
            f"gbx_tiles_to_folder: unknown option {', '.join(unknown)}. "
            "Fix: pass mode, time, tileset, scheme, tileCompression or catalog"
        )
    manager.register_sources(spark, only=["xyz_gbx"])
    # no ordering: the folder writer is order-free (only PMTiles needs tile-id order)
    writer = (
        frame.select("z", "x", "y", F.col("tile").alias("bytes"))
        .write.format("xyz_gbx")
        .mode(mode)
    )
    for key, value in options.items():
        writer = writer.option(key, str(value))
    if sel is not None and sel.kind is not None:
        # internal: the writer copies this block into the marker and the catalog
        writer = writer.option(
            "stepTime", json.dumps(_steps.gbx_time(sel.values[0], sel.kind, info))
        )
    writer.save(path)
    return path
