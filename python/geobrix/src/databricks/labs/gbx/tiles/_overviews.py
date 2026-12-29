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
# The threshold is on the level a write READS. A level of more than this many tiles is read to build the next level
# alone, in its own write. A level of at most this many is read to build every coarser level down to min_z in ONE
# write. Each write to the table has a fixed cost (about 16 s on Serverless, whatever its size), so one write over the
# small levels pays it once. A level read alone keeps each pass bounded, however large the pyramid. 20,000 is a
# judgement: on Serverless one write of every level beat one write a level at 10,000 and 50,000 finest tiles alike,
# and a larger threshold is unmeasured.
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


# One group of a stage holds the tiles under one tile this many levels up (at most 4 ** 4 = 256 tiles), and builds
# those levels in one Python call. A pass of more levels runs one such stage after another.
STAGE_LEVELS = 4
# A stage of a table build asks for one partition a group, up to this many. A shuffle of a hash on explicit columns
# with an explicit count keeps its partitions on Serverless, which merges a small shuffle into one task otherwise.
MAX_STAGE_PARTITIONS = 512


def _subpyramid(children, top: int, low: int, s: Dict[str, Any]):
    """The tiles of levels ``top - 1`` down to ``low`` built from ``children`` (``(x, y, bytes)`` at ``top``), as
    ``(z, x, y, bytes)``. Each parent is ``build_parent`` of its children with a payload, as ``gbx_rst_tileparent_agg``
    builds it: a NULL child is skipped, and a parent of no payload is NULL."""
    from databricks.labs.gbx.pyrx.core.tileparent import build_parent

    out, cur = [], list(children)
    for z in range(top, low, -1):
        groups: Dict[Any, list] = {}
        for x, y, b in cur:
            groups.setdefault((x >> 1, y >> 1), []).append((x, y, b))
        cur = []
        for (px, py), kids in sorted(groups.items()):
            tile = build_parent(
                [k for k in kids if k[2] is not None],
                resampling=s["resampling"],
                encoding=s["encoding"],
                nodata_height=s["nodata_height"],
                background=s["background"],
                fn="gbx_rst_tileparent_agg",
            )
            cur.append((px, py, tile))
            out.append((z - 1, px, py, tile))
    return out


def _stage_fn(
    keys: List[str], payload: str, s: Dict[str, Any], top: int, low: int, keep: bool
):
    """The ``applyInPandas`` body of one stage. A group at ``top`` builds its levels down to ``low`` (and returns its
    children too when ``keep``); a group of any other level passes through as it is."""
    names = [*keys, "z", "x", "y", payload]

    def run(pdf):
        import pandas as pd

        pdf = pdf[names]
        if len(pdf) == 0 or int(pdf["z"].iloc[0]) != top:
            return pdf
        first = {k: pdf[k].iloc[0] for k in keys}
        kids = [
            (int(x), int(y), None if b is None else bytes(b))
            for x, y, b in zip(pdf["x"], pdf["y"], pdf[payload])
        ]
        rows = [
            {**first, "z": z, "x": x, "y": y, payload: b}
            for z, x, y, b in _subpyramid(kids, top, low, s)
        ]
        built = pd.DataFrame(rows, columns=names)
        return pd.concat([pdf, built], ignore_index=True) if keep else built

    return run


def _stage_groups(frame, keys: List[str]):
    """``frame`` with the group columns of a stage, and their names. Every row is grouped by its tile ``STAGE_LEVELS``
    levels up, at its own zoom: at a stage's top level that ancestor holds whole subtrees down to the stage's lowest
    level, and a row of any other zoom only passes through. Either way a group holds at most ``4 ** STAGE_LEVELS``
    tiles, so no Python call holds more than that, whatever the input."""
    from pyspark.sql import functions as F

    def ancestor(c):
        return F.shiftrightunsigned(F.col(c), STAGE_LEVELS)

    staged = frame.select(
        *frame.columns,
        F.col("z").alias("_gz"),
        ancestor("x").alias("_gx"),
        ancestor("y").alias("_gy"),
    )
    return staged, [*keys, "_gz", "_gx", "_gy"]


def _chain(
    level,
    keys: List[str],
    payload: str,
    s: Dict[str, Any],
    from_z: int,
    min_z: int,
    tiles: Optional[int] = None,
):
    """Every level from ``from_z - 1`` down to ``min_z``, built from ``level`` (the rows at ``from_z``), as one frame.

    Each parent is built once. A stage groups the tiles of its top level by their ancestor ``STAGE_LEVELS`` levels up
    and builds its levels (at most ``STAGE_LEVELS``) in one call per group. The next stage reads that output: its own
    top level is grouped the same way, and every other row passes through in groups of the same size (``_stage_groups``). So the plan is one line of stages, and no
    stage is read twice. A union of one frame per level, as this was, is read once per level below it where Spark does
    not share the exchange: on Serverless a 7-level pass of 2,916 tiles took 48 s against 4 s for its first level.
    ``tiles`` (the tiles at ``from_z``, when known) sets each stage's partitions.
    """
    cols = [*keys, "z", "x", "y", payload]
    cur, top, first = level.select(*cols), from_z, True
    schema = cur.schema
    while top > min_z:
        low = max(min_z, top - STAGE_LEVELS)
        staged, by = _stage_groups(cur, keys)
        if tiles is not None:
            groups = max(1, tiles >> (2 * (from_z - top + STAGE_LEVELS)))
            staged = staged.repartition(min(MAX_STAGE_PARTITIONS, groups), *by)
        cur = staged.groupBy(*by).applyInPandas(
            _stage_fn(keys, payload, s, top, low, keep=not first), schema
        )
        top, first = low, False
    return cur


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


def _fingerprint(spark, table: str, z: int, keys: List[str]) -> Dict[str, Any]:
    """The tiles at zoom ``z`` as one value: their count and the sum of a hash of each tile's keys and bytes, in one
    aggregate. A tile added, removed or rewritten at ``z`` changes it, so a rerun can tell its levels are stale. The hash
    sum is a DECIMAL, so it never overflows (an ANSI sum of BIGINT would)."""
    from pyspark.sql import functions as F

    h = F.xxhash64(*[F.col(c) for c in keys], "x", "y", "tile").cast("decimal(38,0)")
    row = (
        spark.table(table)
        .where(F.col("z") == z)
        .agg(F.count(F.lit(1)), F.sum(h))
        .first()
    )
    return {"tiles": int(row[0]), "hash": str(row[1] if row[1] is not None else 0)}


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
    keys = [k for k in (info["tileset_col"], info["time_col"]) if k]
    fp = _fingerprint(spark, table, from_z, keys)
    redo = None  # the lowest level of a stopped run's one write of several levels, written again in one write
    if replace:
        # the record goes first: a run that stops before the delete leaves levels with no record, which a call without
        # replace refuses as foreign; with the record kept, that call would skip them as built
        spark.sql(f"ALTER TABLE {table} UNSET TBLPROPERTIES IF EXISTS ({_lit(KEY)})")
        spark.sql(f"DELETE FROM {table} WHERE z < {from_z}")
        start = from_z
    elif (
        rec := _read_record(raw)
    ) is None:  # read here, so replace=True works over a malformed record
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
        # A record of an older build has no fingerprint: its levels are taken as built, as before.
        if rec.get("fingerprint") is not None and rec["fingerprint"] != fp:
            was = rec["fingerprint"]
            then = was.get("tiles") if isinstance(was, dict) else None
            raise _refuse(
                f"the tiles at from_z={from_z} changed after the overviews were built ({then} tiles then and "
                f"{fp['tiles']} now, or other bytes), so the levels below it are stale",
                "pass replace=True to rebuild from the changed level",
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
        rec = dict(s, from_z=from_z, fingerprint=fp, built_to=z, building=z - 1)
        if low < z - 1:
            rec["building_to"] = low
        _record(spark, table, rec)
        gbx_tiles_write(
            _chain(rows_at(z), keys, "tile", s, z, low, tiles=n),
            table,
            mode="merge",
            time_col=info["time_col"],
            tileset_col=info["tileset_col"],
            encoding=info["encoding"],
        )
        z, n = low, None
    if start > min_z:
        _record(spark, table, dict(s, from_z=from_z, fingerprint=fp, built_to=min_z))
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
    # tile_id is derived from z, x and y (a tile table's column), never a key: as a key, each child would be its own group
    tid = "tile_id" in names
    keys = [c for c in names if c not in ("z", "x", "y", "tile_id", payload)]
    if from_z is None:
        from_z = df.agg(F.max("z")).first()[0]
        if from_z is None:
            raise _refuse("the frame has no rows", "pass a frame with tiles, or from_z")
    from_z = int(from_z)
    _check_range(min_z, from_z)
    cols = [*keys, "z", "x", "y", payload]
    level = df.where(F.col("z") == from_z).select(*cols)
    built = _chain(level, keys, payload, s, from_z, int(min_z))
    if not tid:
        return df.where(F.col("z") >= from_z).select(*cols).unionByName(built)
    from databricks.labs.gbx.tiles._udfs import tile_id_udf

    # every output row gets the tile_id gbx_tiles_write gives it, in a tile table's column order
    rows = df.where(F.col("z") >= from_z).select(*cols).unionByName(built)
    return rows.select(
        *keys,
        tile_id_udf(F.col("z"), F.col("x"), F.col("y")).alias("tile_id"),
        "z",
        "x",
        "y",
        payload,
    )
