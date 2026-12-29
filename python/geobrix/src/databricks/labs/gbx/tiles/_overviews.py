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
# A level of at most this many tiles is built with every coarser level below it in ONE write. Each write to the table
# has a fixed cost (about 16 s a level on Serverless, whatever its size); one pass over the small levels pays it once.
# The frame form, one pass for every level, was faster than one write a level up to about 30,000 finest tiles
# (estimated on Serverless): 20,000 leaves a margin. A larger level keeps its own write, so no pass grows unbounded.
TAIL_TILES = 20_000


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


def _chain(
    level, keys: List[str], payload: str, s: Dict[str, Any], from_z: int, min_z: int
):
    """Every level from ``from_z - 1`` down to ``min_z``, built from ``level`` (the rows at ``from_z``), as one frame.

    A level that feeds the next is partitioned by the next level's group keys. Its rows then sit behind one exchange,
    which the union and the next level share (Spark reuses it), so each parent is built once. Without it each level
    was built twice: once for the union and once for the level below (counted: 1,991 kernel calls for 996 parents).
    The keys are the ones the next group-by needs, so this adds no shuffle.
    """
    from pyspark.sql import functions as F

    out, cur = None, level
    for z in range(from_z, min_z, -1):
        cur = _parents(cur, keys, payload, s)
        if z - 1 > min_z:
            cur = cur.repartition(
                *[F.col(k) for k in keys],
                F.col("z") - 1,
                F.shiftrightunsigned("x", 1),
                F.shiftrightunsigned("y", 1),
            )
        out = cur if out is None else out.unionByName(cur)
    return out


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
        for k in ("building", "building_to"):
            if rec.get(k) is not None:
                int(rec[k])
        return rec
    except (ValueError, TypeError, KeyError) as exc:
        raise _refuse(
            f"the table property {KEY} is malformed ({type(exc).__name__}: {exc})",
            f"pass replace=True to rebuild the levels, or unset the {KEY} property",
        ) from exc


def _refuse_foreign(
    present: List[int],
    min_z: int,
    start: int,
    building: Optional[int],
    building_to: Optional[int] = None,
) -> None:
    low = building if building_to is None else building_to
    foreign = [
        z
        for z in present
        if min_z <= z < start and not (building is not None and low <= z <= building)
    ]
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
    sizes = {
        r[0]: r[1] for r in spark.table(table).groupBy("z").count().collect()
    }  # tiles per zoom: the zooms present, and the size of the first level read
    present = sorted(sizes)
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
    redo = None  # the lowest level of a stopped run's one write of several levels, written again in one write
    if replace:
        spark.sql(f"DELETE FROM {table} WHERE z < {from_z}")
        spark.sql(f"ALTER TABLE {table} UNSET TBLPROPERTIES IF EXISTS ({_lit(KEY)})")
        start = from_z
    elif rec is None:
        start = from_z
        _refuse_foreign(present, min_z, start, None)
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
        # The levels the last run was writing when it stopped are rebuilt, not foreign: the merge is idempotent.
        start = int(rec["built_to"])
        building, low = rec.get("building"), rec.get("building_to")
        _refuse_foreign(present, min_z, start, building, low)
        if building is not None and low is not None and min_z < start:
            # a stopped run's one write of several levels went below this call's min_z: those levels go, so the table
            # holds the levels this call builds and the record names them all
            stale = [z for z in present if int(low) <= z < min_z]
            if stale:
                spark.sql(f"DELETE FROM {table} WHERE z >= {int(low)} AND z < {min_z}")
            redo = max(min_z, int(low))
    keys = [k for k in (info["tileset_col"], info["time_col"]) if k]

    def rows_at(z: int):
        return (
            spark.table(table)
            .where(F.col("z") == z)
            .select(*keys, "z", "x", "y", "tile")
        )

    z, n = start, sizes.get(start)
    while z > min_z:
        if n is None:
            n = rows_at(z).count()
        # a small level is built with every level below it in one write; a large one alone
        low = min_z if n <= TAIL_TILES else z - 1
        if (
            redo is not None
        ):  # so no level of that write is left out of the record, whatever the threshold now
            low, redo = min(low, redo), None
        # ONE record a write, set before it: it names the levels being written (building .. building_to) and the level
        # they are built from (built_to), so it also says the write before it finished. A run that stops anywhere
        # resumes from built_to and writes those levels again; the merge makes that idempotent.
        rec = dict(s, from_z=from_z, built_to=z, building=z - 1)
        if low < z - 1:
            rec["building_to"] = low
        _record(spark, table, rec)
        gbx_tiles_write(
            _chain(rows_at(z), keys, "tile", s, z, low),
            table,
            mode="merge",
            time_col=info["time_col"],
            tileset_col=info["tileset_col"],
            encoding=info["encoding"],
        )
        z, n = low, None
    if start > min_z:
        _record(spark, table, dict(s, from_z=from_z, built_to=min_z))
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
    level = df.where(F.col("z") == from_z).select(*cols)
    return out.unionByName(_chain(level, keys, payload, s, from_z, int(min_z)))
