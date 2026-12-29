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
RASTER_TYPES = {"png", "jpeg", "webp"}


def _refuse(what: str, fix: str) -> TileTableError:
    return TileTableError(f"{FN}: {what}. Fix: {fix}")


def _settings(resampling, encoding, nodata_height, background) -> Dict[str, Any]:
    return {
        "resampling": str(resampling or "average").lower(),
        "encoding": encoding,
        "nodata_height": float(0.0 if nodata_height is None else nodata_height),
        "background": background.lower() if isinstance(background, str) else background,
    }


def _validate(s: Dict[str, Any]) -> None:
    """Refuse a bad setting on the driver, before any record or row is written: the check ``build_parent`` runs on each
    group, so a setting the workers would refuse never reaches them."""
    from databricks.labs.gbx.pyrx.core import tileparent

    try:
        tileparent.check_settings(
            s["resampling"], s["encoding"], s["nodata_height"], s["background"], fn=FN
        )
    except ValueError as exc:
        raise TileTableError(str(exc)) from exc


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


def _record(spark, table: str, rec: Dict[str, Any]) -> None:
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ({_kv({KEY: json.dumps(rec)})})")


def _read_record(raw: Dict[str, str]) -> Optional[Dict[str, Any]]:
    if KEY not in raw:
        return None
    try:
        rec = json.loads(raw[KEY])
        if not isinstance(rec, dict):
            raise TypeError("not an object")
        int(rec["from_z"]), int(rec["built_to"])
        return rec
    except (ValueError, TypeError, KeyError) as exc:
        raise _refuse(
            f"the table property {KEY} is malformed ({type(exc).__name__}: {exc})",
            f"pass replace=True to rebuild the levels, or unset the {KEY} property",
        ) from exc


def _refuse_foreign(
    present: List[int], min_z: int, start: int, building: Optional[int]
) -> None:
    foreign = [z for z in present if min_z <= z < start and z != building]
    if foreign:
        raise _refuse(
            f"the table already holds zoom levels {foreign} that {FN} did not build",
            "pass replace=True to rebuild them from their children",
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
            f"the table holds {info['tile_type']} tiles; overviews are built from PNG, WebP and JPEG tiles only",
            (
                "render each zoom of a vector tile set with gbx_st_asmvt_pyramid"
                if info["tile_type"] == "mvt"
                else "write the tiles as PNG, WebP or JPEG"
            ),
        )
    if s["encoding"] is not None and s["encoding"] != info["encoding"]:
        raise _refuse(
            f"encoding {s['encoding']!r} differs from the table's {info['encoding']!r}",
            "leave encoding unset",
        )
    s = dict(s, encoding=info["encoding"])
    _validate(s)
    present = sorted(r[0] for r in spark.table(table).select("z").distinct().collect())
    if not present:
        raise _refuse(
            "the table holds no tiles", "write tiles to it with gbx_tiles_write first"
        )
    from_z = int(present[-1] if from_z is None else from_z)
    if from_z not in present:
        raise _refuse(
            f"the table has no tiles at from_z={from_z}",
            f"pass a zoom it holds ({present})",
        )
    _check_range(min_z, from_z)
    min_z = int(min_z)
    rec = _read_record(raw)
    if replace:
        spark.sql(f"DELETE FROM {table} WHERE z < {from_z}")
        spark.sql(f"ALTER TABLE {table} UNSET TBLPROPERTIES IF EXISTS ({_lit(KEY)})")
        start, building = from_z, None
    elif rec is None:
        start, building = from_z, None
        _refuse_foreign(present, min_z, start, building)
    else:
        if rec["from_z"] != from_z or any(rec.get(k) != v for k, v in s.items()):

            def shown(d, z):
                return json.dumps({"from_z": z, **{k: d.get(k) for k in s}})

            only_from = all(rec.get(k) == v for k, v in s.items())
            raise _refuse(
                f"the table's overviews were built with {shown(rec, rec['from_z'])}, not {shown(s, from_z)}",
                (
                    f"pass from_z={rec['from_z']} to extend the recorded build, or replace=True to rebuild from {from_z}"
                    if only_from
                    else "pass the same settings and from_z, or replace=True to rebuild every level below from_z"
                ),
            )
        # A level the last run was writing when it stopped is rebuilt, not foreign: the merge is idempotent.
        start, building = rec["built_to"], rec.get("building")
        _refuse_foreign(present, min_z, start, building)
    keys = [k for k in (info["tileset_col"], info["time_col"]) if k]
    for z in range(start, min_z, -1):
        level = (
            spark.table(table)
            .where(F.col("z") == z)
            .select(*keys, "z", "x", "y", "tile")
        )
        # Recorded before the merge: a run that stops after the merge commits, before the record below, still resumes.
        _record(spark, table, dict(s, from_z=from_z, built_to=z, building=z - 1))
        gbx_tiles_write(
            _parents(level, keys, "tile", s),
            table,
            mode="merge",
            time_col=info["time_col"],
            tileset_col=info["tileset_col"],
            encoding=info["encoding"],
        )
        _record(spark, table, dict(s, from_z=from_z, built_to=z - 1))
    return table


def build_frame(df, min_z: int, from_z: Optional[int], s: Dict[str, Any]):
    from pyspark.sql import functions as F

    _validate(s)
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
        if from_z is None:
            raise _refuse("the frame has no rows", "pass a frame with tiles, or from_z")
    from_z = int(from_z)
    _check_range(min_z, from_z)
    cols = [*keys, "z", "x", "y", payload]
    out = df.where(F.col("z") >= from_z).select(*cols)
    cur = df.where(F.col("z") == from_z).select(*cols)
    for _ in range(from_z, int(min_z), -1):
        cur = _parents(cur, keys, payload, s)
        out = out.unionByName(cur)
    return out
