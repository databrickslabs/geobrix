"""Coarser zoom levels of a tile table built from their child tiles (``gbx_tiles_build_overviews``)."""

from __future__ import annotations

import json
import uuid
from typing import Any, Dict, List, Optional, Tuple

from pyspark.sql import functions as F

from databricks.labs.gbx.tiles import _contract as C
from databricks.labs.gbx.tiles import _steps
from databricks.labs.gbx.tiles import _time as T
from databricks.labs.gbx.tiles._write import (
    _check_table_name,
    _kv,
    _lit,
    _q,
    retry_conflict,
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
    return _parse_record(
        raw[KEY],
        f"the table property {KEY}",
        f"pass replace=True to rebuild the levels, or unset the {KEY} property",
    )


def _parse_record(text: str, what: str, fix: str) -> Dict[str, Any]:
    """The overview record in ``text`` (a table property, or a row of the state table); ``what`` and ``fix`` name it in a
    refusal."""
    try:
        rec = json.loads(text)
        if not isinstance(rec, dict):
            raise TypeError("not an object")
        int(rec["from_z"]), int(rec["built_to"])
        for k in ("building", "building_to"):
            if rec.get(k) is not None:
                int(rec[k])
        return rec
    except (ValueError, TypeError, KeyError) as exc:
        raise _refuse(
            f"{what} is malformed ({type(exc).__name__}: {exc})", fix
        ) from exc


def _fp_aggs(keys: List[str]):
    """The aggregates of a fingerprint (``tiles``, ``hash``): one hash rule for the whole table and for each step. The
    hash sum is a DECIMAL, so it never overflows (an ANSI sum of BIGINT would)."""
    h = F.xxhash64(*[F.col(_q(c)) for c in keys], "x", "y", "tile").cast(
        "decimal(38,0)"
    )
    return F.count(F.lit(1)).alias("tiles"), F.sum(h).alias("hash")


def _fp_value(tiles, hash_) -> Dict[str, Any]:
    return {"tiles": int(tiles), "hash": str(hash_ if hash_ is not None else 0)}


def _fingerprint(spark, table: str, z: int, keys: List[str]) -> Dict[str, Any]:
    """The tiles at zoom ``z`` as one value: their count and the sum of a hash of each tile's keys and bytes, in one
    aggregate. A tile added, removed or rewritten at ``z`` changes it, so a rerun can tell its levels are stale.
    """
    row = spark.table(table).where(F.col("z") == z).agg(*_fp_aggs(keys)).first()
    return _fp_value(row[0], row[1])


def _refuse_foreign(
    present: List[int],
    min_z: int,
    start: int,
    building: Optional[int],
    building_to: Optional[int] = None,
    scope: str = "",
) -> None:
    low = building if building_to is None else building_to
    foreign = [
        z
        for z in present
        if min_z <= z < start and not (building is not None and low <= z <= building)
    ]
    if foreign:
        raise _refuse(
            f"the table already holds zoom levels {foreign}{scope} that {FN} did not build",
            "pass replace=True to rebuild them from their children",
        )


def _check_same(
    rec: Dict[str, Any], s: Dict[str, Any], from_z: int, step: str = ""
) -> None:
    """Refuse a record built with other settings or another ``from_z`` than this call's. ``step`` names the step of a
    series, whose overviews the record is."""
    if rec["from_z"] == from_z and all(rec.get(k) == v for k, v in s.items()):
        return

    def shown(d, z):
        return json.dumps({"from_z": z, **{k: d.get(k) for k in s}})

    only_from = all(rec.get(k) == v for k, v in s.items())
    what = f"the overviews of {step}" if step else "the table's overviews"
    raise _refuse(
        f"{what} were built with {shown(rec, rec['from_z'])}, not {shown(s, from_z)}",
        (
            f"pass from_z={rec['from_z']} to extend the recorded build, or replace=True to rebuild from {from_z}"
            if only_from
            else "pass the same settings and from_z, or replace=True to rebuild every level below from_z"
        ),
    )


def _stale(was: Any, fp: Dict[str, Any], from_z: int) -> TileTableError:
    then = was.get("tiles") if isinstance(was, dict) else None
    return _refuse(
        f"the tiles at from_z={from_z} changed after the overviews were built ({then} tiles then and "
        f"{fp['tiles']} now, or other bytes), so the levels below it are stale",
        "pass replace=True to rebuild from the changed level",
    )


def build_table(
    spark,
    table: str,
    min_z: int,
    from_z: Optional[int],
    s: Dict[str, Any],
    replace: bool,
    time: Any = "all",
) -> str:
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
    kind = _steps.column_kind(spark, table, info)
    if kind is not None:
        return _build_series(
            spark, table, info, kind, raw, present, min_z, from_z, s, replace, time
        )
    if not (isinstance(time, str) and time == "all"):
        col = info["time_col"]
        raise _refuse(
            f"time={time!r} selects steps, and "
            + (
                f"the time column '{col}' is {spark.table(table).schema[col].dataType.simpleString()}, which has no series"
                if col
                else "the table has no time column"
            ),
            "leave time unset: the overviews of every value are built together",
        )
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
        _check_same(rec, s, from_z)
        # A record of an older build has no fingerprint: its levels are taken as built, as before.
        if rec.get("fingerprint") is not None and rec["fingerprint"] != fp:
            raise _stale(rec["fingerprint"], fp, from_z)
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


# ---- the state of a series: one record per (tileset, step), in a sidecar Delta table ------------------------------

STATE_SUFFIX = "__gbx_state"
STATE_KIND = "overviews"
_STATE_SCHEMA = (
    "kind STRING, tileset STRING, time_us BIGINT, time_text STRING, record STRING"
)
# (the tileset as text, or None for a table without a tileset column; the step as T.micros)
Pair = Tuple[Optional[str], int]


def _state_table(table: str) -> str:
    return (
        f"{table}{STATE_SUFFIX}"
        if not table.endswith("`")
        else f"{table[:-1]}{STATE_SUFFIX}`"
    )


def _ensure_state(spark, table: str) -> str:
    """The sidecar of ``table``, created on the first series build (and only then)."""
    name = _state_table(table)
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {name} ({_STATE_SCHEMA}) USING DELTA "
        f"TBLPROPERTIES ({_lit('gbx.tiles.state_of')} = {_lit(table)})"
    )
    return name


def _read_states(spark, table: str) -> Dict[Pair, Dict[str, Any]]:
    """Every overview record of the sidecar, by (tileset, step); empty before the first series build."""
    name = _state_table(table)
    if not spark.catalog.tableExists(name):
        return {}
    out = {}
    for r in spark.table(name).where(F.col("kind") == STATE_KIND).collect():
        out[(r["tileset"], int(r["time_us"]))] = _parse_record(
            r["record"],
            f"the overview record of {r['time_text']} in {name}",
            "pass replace=True to rebuild that step",
        )
    return out


def _merge_records(spark, table: str, rows: List[tuple]) -> None:
    """ONE MERGE of the records ``rows`` (kind, tileset, time_us, time_text, record) into the sidecar, whatever their
    number: the source is a frame of them as a temporary view, never a statement a step.
    """
    if not rows:
        return
    name = _ensure_state(spark, table)
    view = f"__gbx_overviews_{uuid.uuid4().hex}"
    spark.createDataFrame(rows, _STATE_SCHEMA).createOrReplaceTempView(view)
    try:
        retry_conflict(
            lambda: spark.sql(
                f"MERGE INTO {name} t USING {view} s "
                "ON t.kind = s.kind AND t.tileset <=> s.tileset AND t.time_us = s.time_us "
                "WHEN MATCHED THEN UPDATE SET t.time_text = s.time_text, t.record = s.record "
                "WHEN NOT MATCHED THEN INSERT (kind, tileset, time_us, time_text, record) "
                "VALUES (s.kind, s.tileset, s.time_us, s.time_text, s.record)"
            ),
            "the overview state",
        )
    finally:
        spark.catalog.dropTempView(view)


def _text(ts) -> Optional[str]:
    return None if ts is None else str(ts)


def _fingerprints(
    frame, info: Dict[str, Any], kind: str, from_z: int
) -> Dict[Pair, dict]:
    """One grouped aggregate: the fingerprint of each step's leaf rows (at ``from_z``), keyed by (tileset, step).

    A TIMESTAMP groups by ``unix_micros`` (no session time zone); TIMESTAMP_NTZ and DATE group by the value itself and
    convert on the driver, so no cast ever reads the session time zone. The tileset column is hashed with the tile; the
    time column is the group key."""
    col, ts_col = info["time_col"], info["tileset_col"]
    c = F.col(_q(col))
    by = [(F.unix_micros(c) if kind == "utc" else c).alias("__k")]
    if ts_col:
        by.append(F.col(_q(ts_col)).alias("__ts"))
    rows = (
        frame.where(F.col("z") == from_z)
        .groupBy(*by)
        .agg(*_fp_aggs([ts_col] if ts_col else []))
        .collect()
    )
    out = {}
    for r in rows:
        if r["__k"] is None or (ts_col and r["__ts"] is None):
            continue
        us = int(r["__k"]) if kind == "utc" else T.micros(r["__k"])
        out[(_text(r["__ts"]) if ts_col else None, us)] = _fp_value(
            r["tiles"], r["hash"]
        )
    return out


def _time_sql(col: str, kind: str, values: List[Any]) -> str:
    """The SQL of "the time column is one of ``values``" (no session time zone is read)."""
    if kind == "utc":
        return (
            f"unix_micros({_q(col)}) IN ({', '.join(str(T.micros(v)) for v in values)})"
        )
    typ = "DATE" if kind == "date" else "TIMESTAMP_NTZ"
    lits = ", ".join(typ + _lit(T.iso(v).replace("T", " ")) for v in values)
    return f"{_q(col)} IN ({lits})"


def _ts_sql(col: str, tilesets: List[Any]) -> str:
    lits = ", ".join(_lit(v) if isinstance(v, str) else str(v) for v in tilesets)
    return f"{_q(col)} IN ({lits})"


def _cond(info: Dict[str, Any], kind: str, steps: Dict[Any, List[Any]]) -> str:
    """The SQL condition of the rows of ``steps`` (a tileset, or None, to its step values): tilesets with the same steps
    share one clause."""
    groups: Dict[tuple, List[Any]] = {}
    for ts, vals in steps.items():
        if vals:
            groups.setdefault(tuple(sorted(T.micros(v) for v in vals)), []).append(ts)
    parts = []
    for tss in groups.values():
        clause = _time_sql(info["time_col"], kind, steps[tss[0]])
        if info["tileset_col"]:
            clause = f"{_ts_sql(info['tileset_col'], tss)} AND {clause}"
        parts.append(f"({clause})")
    return " OR ".join(parts) or "false"


def _migrate_property(spark, table, info, kind, raw, from_z, s, replace, frame) -> None:
    """A table whose overviews C built has ONE record in the ``gbx.tiles.overviews`` property. When it fits this call
    (settings, ``from_z``, and the fingerprint of every leaf tile together), it becomes one record per step, with each
    step's own fingerprint, and the property is removed: an upgrade rebuilds nothing. When it does not fit, a call
    without ``replace`` is refused as C refuses it, and ``replace=True`` drops the property and every overview level
    of the table (no per-step record says which steps they belong to)."""
    if KEY not in raw:
        return
    fix = None
    try:
        rec = _read_record(raw)
        _check_same(rec, s, from_z)
        keys = [k for k in (info["tileset_col"], info["time_col"]) if k]
        fp = _fingerprint(spark, table, from_z, keys)
        if rec.get("fingerprint") is not None and rec["fingerprint"] != fp:
            raise _stale(rec["fingerprint"], fp, from_z)
    except TileTableError as exc:
        if not replace:
            raise
        fix = exc
    if fix is not None:
        spark.sql(f"ALTER TABLE {table} UNSET TBLPROPERTIES IF EXISTS ({_lit(KEY)})")
        spark.sql(f"DELETE FROM {table} WHERE z < {from_z}")
        return
    built = {k: v for k, v in rec.items() if k != "fingerprint"}
    rows = [
        (
            STATE_KIND,
            ts,
            us,
            T.iso(T.from_micros(us, kind)),
            json.dumps(dict(built, fingerprint=f)),
        )
        for (ts, us), f in _fingerprints(frame, info, kind, from_z).items()
    ]
    _merge_records(spark, table, rows)
    spark.sql(f"ALTER TABLE {table} UNSET TBLPROPERTIES IF EXISTS ({_lit(KEY)})")


class _Series:
    """The steps of one series build: the (tileset, step) pairs wanted, their leaf fingerprints, and the conditions,
    record rows and levels that follow from them."""

    def __init__(self, spark, table, info, kind, s, from_z, min_z, time):
        self.spark, self.table, self.info, self.kind = spark, table, info, kind
        self.s, self.from_z, self.min_z = s, from_z, min_z
        self.col, self.ts_col = info["time_col"], info["tileset_col"]
        self.keys = [k for k in (self.ts_col, self.col) if k]
        self.frame = spark.table(table)
        self.raw_of: Dict[Optional[str], Any] = {None: None}
        if self.ts_col:
            self.raw_of = {
                str(r[0]): r[0]
                for r in self.frame.select(_q(self.ts_col)).distinct().collect()
                if r[0] is not None
            }
        # each tileset's own steps for ``time`` (a series form picks from that tileset's steps alone)
        picked: Dict[Any, List[Any]] = {}
        self.wanted: Dict[Pair, Any] = {}
        for text in sorted(self.raw_of, key=lambda k: (k is None, k)):
            ts = self.raw_of[text]
            where = (
                () if self.ts_col is None else (F.col(_q(self.ts_col)) == F.lit(ts),)
            )
            picked[ts] = _steps.selection(spark, table, info, time, where).values
            for v in picked[ts]:
                self.wanted[(text, T.micros(v))] = v
        leaves = self.frame.where(F.expr(_cond(info, kind, picked)))
        self.fps = _fingerprints(leaves, info, kind, from_z)
        # a step with leaves at from_z
        self.wanted = {p: v for p, v in self.wanted.items() if p in self.fps}

    def sql(self, pairs) -> str:
        steps: Dict[Any, List[Any]] = {}
        for p in pairs:
            steps.setdefault(self.raw_of[p[0]], []).append(self.wanted[p])
        return _cond(self.info, self.kind, steps)

    def label(self, pair: Pair) -> str:
        return T.iso(self.wanted[pair]) + (
            f" (tileset {pair[0]})" if pair[0] is not None else ""
        )

    def records(self, pairs, **extra) -> List[tuple]:
        return [
            (
                STATE_KIND,
                p[0],
                p[1],
                T.iso(self.wanted[p]),
                json.dumps(
                    dict(
                        self.s,
                        from_z=self.from_z,
                        fingerprint=self.fps[p],
                        **extra,
                    )
                ),
            )
            for p in pairs
        ]

    def classify(self, done, replace: bool):
        """(start, old, changed): the level each step to build is built from, the record of each step to continue, and the
        steps whose leaves changed since their record."""
        start: Dict[Pair, int] = {}
        old: Dict[Pair, Dict[str, Any]] = {}
        changed: List[Pair] = []
        for p in sorted(self.wanted, key=lambda p: (p[0] or "", p[1])):
            rec = None if replace else done.get(p)
            if rec is None:
                start[p] = self.from_z
                continue
            _check_same(rec, self.s, self.from_z, self.label(p))
            # A record of an older build has no fingerprint: its levels are taken as built, as before.
            if rec.get("fingerprint") is not None and rec["fingerprint"] != self.fps[p]:
                changed.append(p)
            elif int(rec["built_to"]) > self.min_z:
                start[p] = int(rec["built_to"])
                old[p] = rec
        return start, old, changed

    def refuse_foreign(self, start: Dict[Pair, int], old) -> None:
        """Refuse levels of a step to build that no record of it explains (one distinct over their zooms)."""
        c = F.col(_q(self.col))
        by = [F.col("z"), (F.unix_micros(c) if self.kind == "utc" else c).alias("__k")]
        if self.ts_col:
            by.append(F.col(_q(self.ts_col)).alias("__ts"))
        levels: Dict[Pair, List[int]] = {}
        rows = (
            self.frame.where(
                (F.col("z") >= self.min_z)
                & (F.col("z") < self.from_z)
                & F.expr(self.sql(start))
            )
            .select(*by)
            .distinct()
            .collect()
        )
        for r in rows:
            us = int(r["__k"]) if self.kind == "utc" else T.micros(r["__k"])
            key = (_text(r["__ts"]) if self.ts_col else None, us)
            levels.setdefault(key, []).append(int(r["z"]))
        for p, z0 in start.items():
            rec = old.get(p) or {}
            _refuse_foreign(
                sorted(levels.get(p, [])),
                self.min_z,
                z0,
                rec.get("building"),
                rec.get("building_to"),
                f" for {self.label(p)}",
            )

    def build(self, group: List[Pair], z: int, old) -> None:
        """Every level from ``z`` down to ``min_z`` for the steps of ``group``, a pass a level (or one write of the small
        levels) over all of them."""
        from databricks.labs.gbx.tiles.functions import gbx_tiles_write

        spark, table, min_z = self.spark, self.table, self.min_z
        cond = self.sql(group)
        redo = None  # the lowest level of a stopped run's one write of several levels, written again in one write
        lows = [
            int(old[p]["building_to"])
            for p in group
            if p in old
            and old[p].get("building") is not None
            and old[p].get("building_to") is not None
        ]
        if lows:
            # a stopped run's one write of several levels went below this call's min_z: those levels go, so the table
            # holds the levels this call builds and each record names them all
            if min(lows) < min_z:
                spark.sql(
                    f"DELETE FROM {table} WHERE z >= {min(lows)} AND z < {min_z} AND ({cond})"
                )
            redo = max(min_z, min(lows))

        def rows_at(zoom: int):
            return (
                spark.table(table)
                .where(F.col("z") == zoom)
                .where(F.expr(cond))
                .select(*self.keys, "z", "x", "y", "tile")
            )

        n = None
        while z > min_z:
            if n is None:
                n = rows_at(z).count()
            # a small level is built with every level below it in one write; a large one alone
            low = min_z if n <= TAIL_TILES else z - 1
            if redo is not None:
                low, redo = min(low, redo), None
            # ONE MERGE of records a write, before it: each names the levels being written (building .. building_to) and
            # the level they are built from (built_to), so it also says the write before it finished.
            extra = dict(built_to=z, building=z - 1)
            if low < z - 1:
                extra["building_to"] = low
            _merge_records(spark, table, self.records(group, **extra))
            gbx_tiles_write(
                _chain(rows_at(z), self.keys, "tile", self.s, z, low, tiles=n),
                table,
                mode="merge",
                time_col=self.col,
                tileset_col=self.ts_col,
                encoding=self.info["encoding"],
            )
            z, n = low, None
        _merge_records(spark, table, self.records(group, built_to=min_z))


def _build_series(
    spark,
    table: str,
    info: Dict[str, Any],
    kind: str,
    raw: Dict[str, str],
    present: List[int],
    min_z: int,
    from_z: int,
    s: Dict[str, Any],
    replace: bool,
    time: Any,
) -> str:
    """The overviews of the selected steps of a table keyed by a DATE, TIMESTAMP or TIMESTAMP_NTZ column.

    Each (tileset, step) has a record in the sidecar: a step with none is built, one whose leaf fingerprint matches its
    record is skipped (or continued, when a lower ``min_z`` asks for more levels), one whose leaves changed is refused
    unless ``replace``. Every level of every step to build is ONE pass (the time column is a group key of the parent
    aggregation, as the tileset is) and ONE MERGE of records."""
    series = _Series(spark, table, info, kind, s, from_z, min_z, time)
    if not series.wanted:
        return table
    _migrate_property(spark, table, info, kind, raw, from_z, s, replace, series.frame)
    start, old, changed = series.classify(_read_states(spark, table), replace)
    if changed:
        raise _refuse(
            f"the leaf tiles of {', '.join(series.label(p) for p in changed)} changed since their overviews were built",
            "rebuild them with replace=True (and time= those steps), or restore the leaf tiles",
        )
    if replace:
        # the records go first (built to from_z: no level built): a run that stops before the delete leaves levels a
        # call without replace refuses as foreign, as C's does
        _merge_records(spark, table, series.records(series.wanted, built_to=from_z))
        spark.sql(
            f"DELETE FROM {table} WHERE z < {from_z} AND ({series.sql(series.wanted)})"
        )
    elif start:
        series.refuse_foreign(start, old)
    for z in sorted(set(start.values()), reverse=True):
        series.build([p for p in start if start[p] == z], z, old)
    return table


def build_frame(df, min_z: int, from_z: Optional[int], s: Dict[str, Any]):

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
