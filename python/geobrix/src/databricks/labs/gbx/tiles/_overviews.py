"""Coarser zoom levels of a tile table built from their child tiles (``gbx_tiles_build_overviews``)."""

from __future__ import annotations

import json
from typing import Any, Dict, List, Optional

from databricks.labs.gbx.tiles import _contract as C
from databricks.labs.gbx.tiles._write import (
    _check_table_name,
    _kv,
    _lit,
    table_properties,
)
from databricks.labs.gbx.tiles.errors import TileTableError

FN = "gbx_tiles_build_overviews"
KEY = C.PROP + "overviews"
RASTER_TYPES = {"png": "PNG", "jpeg": "JPEG", "webp": "WEBP"}


def _refuse(what: str, fix: str) -> TileTableError:
    return TileTableError(f"{FN}: {what}. Fix: {fix}")


def _settings(resampling, encoding, nodata_height, background) -> Dict[str, Any]:
    return {
        "resampling": str(resampling or "average").lower(),
        "encoding": encoding,
        "nodata_height": float(0.0 if nodata_height is None else nodata_height),
        "background": background,
    }


def _parents(frame, keys: List[str], payload: str, s: Dict[str, Any]):
    from pyspark.sql import functions as F

    from databricks.labs.gbx.rasterx import functions as rx

    return frame.groupBy(
        *[F.col(k) for k in keys],
        (F.col("z") - 1).alias("pz"),
        F.shiftrightunsigned("x", 1).alias("px"),
        F.shiftrightunsigned("y", 1).alias("py"),
    ).agg(
        rx.rst_tileparent_agg(
            "z", "x", "y", payload,
            F.lit(s["resampling"]), F.lit(s["encoding"]), F.lit(s["nodata_height"]), F.lit(s["background"]),
        ).alias(payload)
    ).select(*keys, F.col("pz").alias("z"), F.col("px").alias("x"), F.col("py").alias("y"), payload)  # fmt: skip


def _check_range(min_z, from_z) -> None:
    if min_z is None or int(min_z) < 0 or int(min_z) >= int(from_z):
        raise _refuse(
            f"min_z={min_z} must be 0 or more and below from_z={from_z}",
            "pass a min_z below the finest zoom",
        )


def build_table(
    spark,
    table: str,
    min_z: int,
    from_z: Optional[int],
    s: Dict[str, Any],
    replace: bool,
) -> str:
    from pyspark.sql import functions as F

    from databricks.labs.gbx.tiles.functions import gbx_tiles_write

    _check_table_name(table)
    raw = table_properties(spark, table)
    info = C.read_properties(raw)
    if info["tile_type"] not in RASTER_TYPES:
        raise _refuse(
            f"the table holds {info['tile_type']} tiles; overviews are built from raster tiles only",
            "render each zoom of a vector tile set with gbx_st_asmvt_pyramid",
        )
    if s["encoding"] is not None and s["encoding"] != info["encoding"]:
        raise _refuse(
            f"encoding {s['encoding']!r} differs from the table's {info['encoding']!r}",
            "leave encoding unset",
        )
    s = dict(s, encoding=info["encoding"])
    present = sorted(r[0] for r in spark.table(table).select("z").distinct().collect())
    from_z = int(present[-1] if from_z is None else from_z)
    if from_z not in present:
        raise _refuse(
            f"the table has no tiles at from_z={from_z}",
            f"pass a zoom it holds ({present})",
        )
    _check_range(min_z, from_z)
    min_z = int(min_z)
    rec = json.loads(raw[KEY]) if KEY in raw else None
    same = (
        rec is not None
        and rec["from_z"] == from_z
        and all(rec.get(k) == v for k, v in s.items())
    )
    if replace:
        spark.sql(f"DELETE FROM {table} WHERE z < {from_z}")
        spark.sql(f"ALTER TABLE {table} UNSET TBLPROPERTIES IF EXISTS ({_lit(KEY)})")
        start = from_z
    elif rec is not None and not same:
        raise _refuse(
            f"the table's overviews were built with {json.dumps({k: rec.get(k) for k in s})}, not {json.dumps(s)}",
            "pass the same settings, or replace=True to rebuild every level below from_z",
        )
    else:
        start = rec["built_to"] if same else from_z
        foreign = [z for z in present if min_z <= z < start]
        if foreign:
            raise _refuse(
                f"the table already holds zoom levels {foreign} that {FN} did not build",
                "pass replace=True to rebuild them from their children",
            )
    keys = [k for k in (info["tileset_col"], info["time_col"]) if k]
    for z in range(start, min_z, -1):
        level = (
            spark.table(table)
            .where(F.col("z") == z)
            .select(*keys, "z", "x", "y", "tile")
        )
        gbx_tiles_write(
            _parents(level, keys, "tile", s),
            table,
            mode="merge",
            time_col=info["time_col"],
            tileset_col=info["tileset_col"],
            encoding=info["encoding"],
        )
        done = dict(s, from_z=from_z, built_to=z - 1)
        spark.sql(
            f"ALTER TABLE {table} SET TBLPROPERTIES ({_kv({KEY: json.dumps(done)})})"
        )
    return table


def build_frame(df, min_z: int, from_z: Optional[int], s: Dict[str, Any]):
    from pyspark.sql import functions as F

    names = df.columns
    payload = "bytes" if "bytes" in names else "tile" if "tile" in names else None
    if payload is None or not {"z", "x", "y"} <= set(names):
        raise _refuse(
            f"the frame has columns {names}",
            "pass z, x, y and a bytes (or tile) column",
        )
    keys = [c for c in names if c not in ("z", "x", "y", payload)]
    if from_z is None:
        from_z = df.agg(F.max("z")).first()[0]
    from_z = int(from_z)
    _check_range(min_z, from_z)
    cols = [*keys, "z", "x", "y", payload]
    out = df.where(F.col("z") >= from_z).select(*cols)
    cur = df.where(F.col("z") == from_z).select(*cols)
    for _ in range(from_z, int(min_z), -1):
        cur = _parents(cur, keys, payload, s)
        out = out.unionByName(cur)
    return out
