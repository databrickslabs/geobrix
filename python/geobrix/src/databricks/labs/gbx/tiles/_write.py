"""gbx_tiles_write: write a ``(z, x, y, bytes)`` frame into a governed Delta tile table.

Steps (each is one Spark job): a sample sniff of the payloads, one aggregate that checks the whole frame (ranges, NULLs,
duplicates, zoom range and the extent at the top zoom), the duplicate merge for MVT, then the write. Nothing here uses
``sparkContext``, ``.rdd``, the JVM gateway or a session conf, so it runs the same on classic compute, Spark Connect and
Serverless; the frame is never cached for the same reason, so it is evaluated once per step.
"""

from __future__ import annotations

import dataclasses
import datetime
import gzip
import json
import logging
import random
import re
import time
import uuid
from typing import Any, Dict, List, Optional, Tuple

from databricks.labs.gbx.tiles import _contract as C
from databricks.labs.gbx.tiles import _steps
from databricks.labs.gbx.tiles import _time as T
from databricks.labs.gbx.tiles._contract import (
    PROP,
    Columns,
    WriteOptions,
    _refuse,
    key_columns,
)
from databricks.labs.gbx.tiles.errors import TileTableError

_SAMPLE = 64
_LOG = logging.getLogger(__name__)


def table_properties(spark, table: str) -> Dict[str, str]:
    """The table properties of ``table`` (``SHOW TBLPROPERTIES``; works on classic compute and Spark Connect)."""
    _check_table_name(table)
    return {
        r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()
    }


def _q(name: str) -> str:
    """``name`` as a quoted SQL identifier."""
    return "`" + name.replace("`", "``") + "`"


def _lit(value: str) -> str:
    """``value`` as a single-quoted SQL string literal."""
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _sniff(blob: bytes) -> Tuple[str, bool]:
    """(tile type name, gzip-wrapped) of one payload."""
    from databricks.labs.gbx.ds.tiles._header import sniff_tile_type
    from databricks.labs.gbx.ds.tiles.merge import is_geojson, is_gzip

    gz = is_gzip(blob)
    raw = blob
    if gz:
        try:
            raw = gzip.decompress(blob)
        except (OSError, EOFError):  # a corrupt gzip is not an image
            raw = b""
    if is_geojson(raw):
        return "geojson", gz
    return sniff_tile_type(raw).name.lower(), gz


def _detect(sample: List[bytes], opts: WriteOptions) -> Tuple[str, str]:
    """(tile_type, tile_compression) of the frame from its sample and the options; refuses a contradiction.

    The sample holds non-empty payloads only: the frame check ran first.
    """
    seen = {_sniff(b) for b in sample}
    types = {t for t, _ in seen}
    if len(types) > 1:
        raise _refuse(
            f"the frame holds mixed tile types in its first {len(sample)} payloads ({', '.join(sorted(types))})",
            "write one tile type per table, for example filter the frame by type",
        )
    if len({g for _, g in seen}) > 1:
        raise _refuse(
            "the frame holds mixed gzip and plain payloads",
            "compress every tile or none, as gbx_st_asmvt_pyramid writes them",
        )
    detected = types.pop()
    gz = next(iter(seen))[1]
    if opts.tile_type is not None and opts.tile_type != detected:
        raise _refuse(
            f"tile_type '{opts.tile_type}' contradicts the payloads, which look like {detected}",
            f"set tile_type='{detected}' or leave it unset",
        )
    comp = opts.tile_compression
    if gz and comp not in (None, "gzip"):
        raise _refuse(
            f"tile_compression '{comp}' contradicts the payloads, which are gzip-wrapped",
            "set tile_compression='gzip' or leave it unset",
        )
    if not gz and comp == "gzip":
        raise _refuse(
            "tile_compression 'gzip' contradicts the payloads, which are not gzip-wrapped",
            "set tile_compression='none' or leave it unset",
        )
    return detected, comp or ("gzip" if gz else "none")


#: Payload classes by magic prefix: the whole-frame check of the tile type and the gzip wrapping. ``mvt`` is whatever has
#: no magic of its own (a protobuf), as in the sample sniff.
_CLASSES = ("png", "jpeg", "webp", "avif", "gzip", "geojson", "mvt")


def _sample_class(sample: List[bytes]) -> str:
    """The class of the sample's payloads (they agree: :func:`_detect` ran first)."""
    kind, gz = _sniff(sample[0])
    return "gzip" if gz else kind


def _class_column():
    """A Spark expression: the class of each tile payload by its first 20 bytes, with the rules of ``sniff_tile_type``
    (``ds/tiles/_header.py``): PNG signature; JPEG ``FF D8 FF``; ``RIFF`` at byte 0 and ``WEBP`` at byte 8; ``ftyp`` at
    byte 4 and ``avif`` anywhere in bytes 8 to 20 (a compatible brand counts); ``{`` (0x7B) after any white space is GeoJSON; else MVT. gzip (``1F 8B``) comes first,
    as ``_sniff`` unwraps it before it looks at the type."""
    from pyspark.sql import functions as F

    head = F.hex(F.substring(F.col("tile"), 1, 20))  # 40 hex digits
    return (
        F.when(head.startswith("1F8B"), "gzip")
        .when(head.startswith("89504E470D0A1A0A"), "png")
        .when(head.startswith("FFD8FF"), "jpeg")
        .when(
            head.startswith("52494646") & (F.substring(head, 17, 8) == "57454250"),
            "webp",
        )
        .when(head.rlike("^(..){4}66747970(..){0,8}61766966"), "avif")
        .when(head.rlike("^(09|0A|0B|0C|0D|20)*7B"), "geojson")
        .otherwise("mvt")
    )


def _check_uniform(rows, sample_class: str) -> None:
    """Refuse a frame with a payload of another class than the sample's (one tile type and one wrapping per table)."""
    other = [
        (c, sum(r[f"cls_{c}"] for r in rows)) for c in _CLASSES if c != sample_class
    ]
    n = sum(count for _, count in other)
    if not n:
        return
    ex_class = next(c for c, count in other if count)
    ex = next(
        r[f"cls_{ex_class}_example"]
        for r in rows
        if r[f"cls_{ex_class}_example"] is not None
    )
    raise _refuse(
        f"{n} payload(s) are not {sample_class} like the first payloads, for example z/x/y {ex} ({ex_class})",
        "write one tile type per table, all gzip-wrapped or none: filter the frame by type or compress every tile "
        "the same way",
    )


def _inner_class(blob) -> Optional[str]:
    """The tile type of a gzip payload by its first 32 inflated bytes; None for a payload that is not gzip.

    A gzip that cannot be inflated counts as MVT, as :func:`_sniff` reads it.
    """
    import zlib

    from databricks.labs.gbx.ds.tiles._header import sniff_tile_type
    from databricks.labs.gbx.ds.tiles.merge import is_geojson, is_gzip

    if blob is None:
        return None
    raw = bytes(blob)
    if not is_gzip(raw):
        return None
    try:
        head = zlib.decompressobj(31).decompress(raw, 32)
    except zlib.error:
        head = b""
    return "geojson" if is_geojson(head) else sniff_tile_type(head).name.lower()


def _check_gzip_inner(staged, rows) -> None:
    """Refuse a frame whose gzip payloads are of more than one tile type.

    The class column calls every gzip payload ``gzip``, and the sample inflates only its first payloads, so gzip MVT and
    gzip GeoJSON in one frame would pass as one type. This inflates at most the first 32 bytes of each gzip row, in an
    Arrow UDF, and runs only when the frame is gzip throughout.
    """
    import pandas as pd
    from pyspark.sql import functions as F

    if not sum(r["cls_gzip"] for r in rows):
        return

    def classes(tiles):
        return tiles.map(_inner_class)

    # type hints as objects, not the strings this module's `from __future__ import annotations` would make: the pandas
    # UDF reads them to pick the Series -> Series form
    classes.__annotations__ = {"tiles": pd.Series, "return": pd.Series}
    inner = F.pandas_udf(classes, "string")

    found = (
        staged.where(F.hex(F.substring(F.col("tile"), 1, 2)) == "1F8B")
        .select(inner(F.col("tile")).alias("k"), F.col(_ORIG))
        .groupBy("k")
        .agg(F.first(_ORIG).alias("ex"))
        .collect()
    )
    if len(found) > 1:
        kinds = sorted(r["k"] for r in found)
        ex = next(r["ex"] for r in found if r["k"] == kinds[-1])
        raise _refuse(
            f"the gzip payloads hold more than one tile type ({', '.join(kinds)}), for example z/x/y {ex} ({kinds[-1]})",
            "write one tile type per table: filter the frame by type",
        )


_INT_MIN, _INT_MAX = -(2**31), 2**31 - 1
#: Stage-only columns: an overflowing BIGINT z / x / y is NULL in the stage but not "NULL in the input".
_OVF, _ORIG = "__ovf", "__orig"
#: Marker of the errors the writer raises inside Spark so that it can translate them.
_EXISTS = "gbx_tiles_key_exists"
_UNDECODABLE = "gbx_tiles_undecodable_mvt"
_IDENT = r"(?:[A-Za-z0-9_]+|`(?:[^`]|``)+`)"
_NAME = re.compile(rf"^{_IDENT}(?:\.{_IDENT}){{0,2}}$")


def _check_table_name(table: str) -> List[str]:
    """The parts of ``table`` (1 to 3 plain or backticked identifiers); refuses anything else."""
    if not isinstance(table, str) or not _NAME.match(table):
        raise _refuse(
            f"table name {table!r} is not one to three identifiers (table, schema.table or catalog.schema.table)",
            "quote a part with backticks when it has a hyphen or other special character, for example "
            "`my-catalog`.sales.tiles",
        )
    return re.findall(_IDENT, table)


def _stage_name(parts: List[str]) -> str:
    """A scratch table next to the target (same catalog and schema; the current schema for a one-part name)."""
    return ".".join(parts[:-1] + [f"__gbx_tiles_stage_{uuid.uuid4().hex}"])


def out_columns(cols: Columns) -> List[str]:
    """The columns of the written table, in order: ``[tileset] [time] tile_id, z, x, y, tile``."""
    return key_columns(cols) + ["z", "x", "y", "tile"]


def _normalise(df, cols: Columns):
    """The frame as the stage holds it: ``out_columns`` plus the stage-only ``__ovf`` and ``__orig``.

    z, x and y become INT; a value beyond the INT range becomes NULL (never wrapped, never a CAST_OVERFLOW error) and is
    flagged in ``__ovf``. A caller's tile_id (or any other column) is never read.
    """
    from pyspark.sql import functions as F

    from databricks.labs.gbx.tiles._udfs import tile_id_udf

    def c(name):
        return F.col(_q(name))

    ints, ovf, shown = {}, [], []
    for out, name in (("z", cols.z), ("x", cols.x), ("y", cols.y)):
        col = c(name)
        fits = col.between(_INT_MIN, _INT_MAX)
        ints[out] = F.when(fits, col.cast("int")).alias(out)
        ovf.append(col.isNotNull() & ~fits)
        shown.append(F.coalesce(col.cast("string"), F.lit("NULL")))
    lead = [c(n) for n in (cols.tileset, cols.time) if n is not None]
    base = df.select(
        *lead,
        *ints.values(),
        c(cols.payload).alias("tile"),
        (ovf[0] | ovf[1] | ovf[2]).alias(_OVF),
        F.concat_ws("/", *shown).alias(_ORIG),
    )
    keyed = base.withColumn("tile_id", tile_id_udf(F.col("z"), F.col("x"), F.col("y")))
    return keyed.select(*[F.col(_q(n)) for n in out_columns(cols)], _OVF, _ORIG)


def _extent(rows, ok_key: str = "ok", bounds=None) -> Optional[Dict[str, Any]]:
    """minzoom, maxzoom and the bounds of the finest coverage from per-zoom aggregate rows.

    The bounds are those of the tiles no finer tile covers (``C.leaf_bounds``): the top zoom's for a pyramid whose zooms cover the
    same data, wider where a coarser zoom reaches ground the finer ones do not. ``bounds`` (a ``(west, south, east, north)``
    given by the caller) replaces them.
    """
    live = [r for r in rows if r[ok_key] and r["z"] is not None]
    if not live:
        return None
    top = max(live, key=lambda r: r["z"])
    bounds = C.check_bounds(bounds) if bounds is not None else C.leaf_bounds(live)
    minzoom = min(r["z"] for r in live)
    return {
        "minzoom": minzoom,
        "maxzoom": top["z"],
        "bounds": bounds,
        "center": ((bounds[0] + bounds[2]) / 2, (bounds[1] + bounds[3]) / 2, minzoom),
    }


def _per_zoom(frame, checks: Optional[List[str]] = None):
    """One group-by-zoom job: counts, and the x / y extent of the valid (in-range) tiles at each zoom.

    With ``checks`` (the key columns, ``tile_id`` last) it also counts what the frame check refuses; the frame is the
    stage table, which carries ``__ovf`` and ``__orig``.
    """
    from pyspark.sql import functions as F

    valid = F.col("tile_id").isNotNull()
    aggs = [
        F.count(F.when(valid, 1)).alias("ok"),
        F.min(F.when(valid, F.col("x"))).alias("xmin"),
        F.max(F.when(valid, F.col("x"))).alias("xmax"),
        F.min(F.when(valid, F.col("y"))).alias("ymin"),
        F.max(F.when(valid, F.col("y"))).alias("ymax"),
    ]
    if checks is not None:
        nullish = (
            F.col("z").isNull() | F.col("x").isNull() | F.col("y").isNull()
        ) & ~F.col(_OVF)
        bad = ~valid & ~nullish
        empty = F.length(F.col("tile")) == 0
        cls = _class_column()
        aggs += (
            [
                F.count(F.lit(1)).alias("n"),
                F.count(F.when(nullish, 1)).alias("null_zxy"),
                F.count(F.when(bad, 1)).alias("bad"),
                F.first(F.when(bad, F.col(_ORIG)), ignorenulls=True).alias(
                    "bad_example"
                ),
                F.count(F.when(F.col("tile").isNull(), 1)).alias("null_tile"),
                F.count(F.when(empty, 1)).alias("empty"),
                F.first(F.when(empty, F.col(_ORIG)), ignorenulls=True).alias(
                    "empty_example"
                ),
                F.countDistinct(*[F.col(_q(k)) for k in checks]).alias("distinct"),
            ]
            + [
                agg
                for c in _CLASSES
                for agg in (
                    F.count(F.when(cls == c, 1)).alias(f"cls_{c}"),
                    F.first(F.when(cls == c, F.col(_ORIG)), ignorenulls=True).alias(
                        f"cls_{c}_example"
                    ),
                )
            ]
            + [
                F.count(F.when(F.col(_q(k)).isNull(), 1)).alias(f"null__{i}")
                for i, k in enumerate(checks[:-1])
            ]
        )
    return frame.groupBy("z").agg(*aggs).collect()


def _scan_table(frame, cols: Columns):
    """One job over the whole table for ``_refresh``: the per-zoom extent rows and the distinct time values (None when
    the table has no series time column). The job groups by zoom and step, so the extent and the steps need one scan.
    """
    from pyspark.sql import functions as F

    kind = C.series_kind(frame.schema[cols.time].dataType) if cols.time else None
    if kind is None:
        return _per_zoom(frame), None
    c = F.col(_q(cols.time))
    valid = F.col("tile_id").isNotNull()
    rows = (
        frame.groupBy("z", (F.unix_micros(c) if kind == "utc" else c).alias("__k"))
        .agg(
            F.count(F.when(valid, 1)).alias("ok"),
            F.min(F.when(valid, F.col("x"))).alias("xmin"),
            F.max(F.when(valid, F.col("x"))).alias("xmax"),
            F.min(F.when(valid, F.col("y"))).alias("ymin"),
            F.max(F.when(valid, F.col("y"))).alias("ymax"),
        )
        .collect()
    )
    by_zoom: Dict[Any, Dict[str, Any]] = {}
    for r in rows:
        z = by_zoom.setdefault(
            r["z"],
            {
                "z": r["z"],
                "ok": 0,
                "xmin": None,
                "xmax": None,
                "ymin": None,
                "ymax": None,
            },
        )
        z["ok"] += r["ok"]
        for k, pick in (("xmin", min), ("xmax", max), ("ymin", min), ("ymax", max)):
            if r[k] is not None:
                z[k] = r[k] if z[k] is None else pick(z[k], r[k])
    keys = {r["__k"] for r in rows if r["__k"] is not None}
    values = (
        sorted(T.from_micros(k, "utc") for k in keys) if kind == "utc" else sorted(keys)
    )
    return list(by_zoom.values()), values


def _check_frame(rows, keys: List[str]) -> Dict[str, Any]:
    """Refuse a frame with NULL, out-of-range, empty or NULL-keyed tiles; returns the extent and the duplicate count."""
    if not rows:
        raise _refuse("the frame has no rows", "pass a frame with at least one tile")

    def total(name: str) -> int:
        return sum(r[name] for r in rows)

    if total("null_zxy"):
        raise _refuse(
            f"{total('null_zxy')} row(s) have a NULL z, x or y",
            "drop or correct those rows before the write",
        )
    if total("bad"):
        ex = next(r["bad_example"] for r in rows if r["bad_example"] is not None)
        raise _refuse(
            f"{total('bad')} tile(s) out of range (zoom 0 to 31, x and y 0 to 2^z - 1), for example z/x/y {ex}",
            "drop or correct those rows before the write",
        )
    if total("null_tile"):
        raise _refuse(
            f"{total('null_tile')} row(s) have a NULL tile payload",
            "filter out rows without tile bytes",
        )
    if total("empty"):
        ex = next(r["empty_example"] for r in rows if r["empty_example"] is not None)
        raise _refuse(
            f"{total('empty')} empty payload(s), for example z/x/y {ex}",
            "filter empty tiles out of the frame; a missing row means an empty tile",
        )
    for i, k in enumerate(keys[:-1]):
        n = total(f"null__{i}")
        if n:
            raise _refuse(
                f"{n} row(s) have a NULL in the key column '{k}'",
                "fill or filter those rows: a NULL key cannot be merged or replaced",
            )
    ext = _extent(rows)
    assert ext is not None  # a frame whose rows were all invalid was refused above
    ext["duplicates"] = total("n") - total("distinct")
    return ext


def _merge_group_of(tile_type: str):
    """The applyInPandas body that merges the payloads of one tile key (MVT or GeoJSON) into one row."""

    def _merge_group(pdf):
        from databricks.labs.gbx.ds.tiles.merge import (
            merge_geojson_blobs,
            merge_mvt_blobs,
        )

        blobs = sorted(bytes(b) for b in pdf["tile"])
        out = pdf.iloc[:1].copy()
        try:
            if tile_type == "geojson":
                merged = merge_geojson_blobs(blobs)
            else:
                merged = merge_mvt_blobs(blobs, strict=True)
        except ValueError as exc:
            r = out.iloc[0]
            raise ValueError(
                f"{_UNDECODABLE} z/x/y {r['z']}/{r['x']}/{r['y']}: {exc}"
            ) from exc
        out["tile"] = [merged]
        return out

    return _merge_group


# Merging the MVT of one key costs about 2 ms for each repeated row of it (measured: 193 s for the 92,000 repeats of notebook
# 02's default size in one task), so a task is given about this many repeats, and no more tasks than the cluster spreads over.
_MERGE_ROWS_PER_TASK = 2000


def _merge_partitions(spark, duplicates: int) -> int:
    """The tasks that merge ``duplicates`` repeated rows: enough to spread them, and at least one."""
    return max(1, min(C.spread_cap(spark), -(-int(duplicates) // _MERGE_ROWS_PER_TASK)))


def _dedupe(
    spark,
    frame,
    keys: List[str],
    tile_type: str,
    merged_stage: str,
    duplicates: int = 0,
):
    """The frame with one row per key: refuses duplicate raster tiles, merges duplicate MVT and GeoJSON tiles.

    The merged rows are written to ``merged_stage`` here, so an undecodable payload refuses the write BEFORE the target
    table is touched. ``duplicates`` is the count of repeated rows: the merge runs in as many tasks as it needs, cut by
    key (a few small files would otherwise be merged in one task).
    """
    from pyspark.sql import functions as F

    kc = [F.col(_q(k)) for k in keys]
    dups = (
        frame.groupBy(*kc)
        .agg(
            F.count(F.lit(1)).alias("n"),
            F.first("z").alias("z"),
            F.first("x").alias("x"),
            F.first("y").alias("y"),
        )
        .filter("n > 1")
    )
    if tile_type not in ("mvt", "geojson"):
        n = dups.count()
        ex = dups.first()
        raise _refuse(
            f"{n} duplicate key(s), for example z/x/y {ex['z']}/{ex['x']}/{ex['y']}; "
            f"{tile_type} tiles are not merged",
            "deduplicate the frame before the write",
        )
    dupkeys = dups.select(*kc)
    singles = frame.join(dupkeys, keys, "left_anti")
    merged = (
        frame.join(dupkeys, keys, "left_semi")
        .repartition(_merge_partitions(spark, duplicates), *kc)
        .groupBy(*kc)
        .applyInPandas(_merge_group_of(tile_type), frame.schema)
    )
    merged.writeTo(merged_stage).using("delta").create()
    return singles.unionByName(spark.table(merged_stage))


def _existing_props(spark, table: str, mode: str) -> Optional[Dict[str, str]]:
    """The properties of the existing table, or None when it does not exist; refuses a table that is not a tile table."""
    if not spark.catalog.tableExists(table):
        return None
    props = table_properties(spark, table)
    if PROP + "version" not in props:
        raise _refuse(
            f"table {table} exists and is not a GeoBrix tile table",
            (
                "choose a new table name, or drop the table first"
                if mode == "overwrite"
                else "append or merge only into a table written by gbx_tiles_write"
            ),
        )
    return props


def _check_key_shape(
    spark, table: str, df_schema, existing: Dict[str, Any], cols: Columns
) -> None:
    """Refuse (schema and properties only, no job) a frame whose key columns differ from the table's."""
    table_schema = spark.table(table).schema
    for opt, mine in (("time_col", cols.time), ("tileset_col", cols.tileset)):
        theirs = existing[opt]
        if (theirs or None) != (mine or None):
            raise _refuse(
                f"{opt} is {mine!r} but the table was written with {opt}={theirs!r}",
                f"write with {opt}={theirs!r}, or write to a new table",
            )
        if mine is None:
            continue
        have = df_schema[mine].dataType
        want = table_schema[theirs].dataType if theirs in table_schema.names else None
        if want is not None and have != want:
            raise _refuse(
                f"{opt} '{mine}' is {have.simpleString()} but the table's key column is {want.simpleString()}",
                f"cast the column first, for example df.withColumn('{mine}', col('{mine}').cast('{want.simpleString()}'))",
            )


def _check_same_encoding(existing: Dict[str, Any], encoding: Optional[str]) -> None:
    """Refuse (properties only, no job) a write whose encoding differs from the table's; an absent encoding differs
    from a present one."""
    theirs = existing["encoding"]
    if theirs != encoding:
        raise _refuse(
            f"encoding is {_shown(encoding)} but the table holds {_shown(theirs)} tiles",
            "write the same kind of tiles (pass the table's encoding, or none for imagery), or write to a new table",
        )


def _check_same_kind(
    existing: Dict[str, Any], tile_type: str, compression: str
) -> None:
    for opt, mine in (("tile_type", tile_type), ("tile_compression", compression)):
        theirs = existing[opt]
        if theirs is not None and theirs != mine:
            raise _refuse(
                f"{opt} is '{mine}' but the table holds '{theirs}' tiles",
                "write the same kind of tiles, or write to a new table",
            )


def _shown(encoding: Optional[str]) -> str:
    return f"'{encoding}'" if encoding is not None else "none (imagery)"


def _kv(props: Dict[str, str]) -> str:
    return ", ".join(f"{_lit(k)} = {_lit(v)}" for k, v in props.items())


def _create(
    spark,
    table: str,
    view: str,
    cols: Columns,
    props: Dict[str, str],
    schema,
    replace: bool = True,
) -> bool:
    """Create ``table`` (or replace it with a new key shape) with the rows of ``view``, every contract column NOT NULL.

    Two statements: ``CREATE OR REPLACE TABLE <t> (<cols> NOT NULL) ... CLUSTER BY ... TBLPROPERTIES`` and then
    ``INSERT INTO``. A CTAS output is always nullable and open-source Delta cannot ALTER a column to NOT NULL, so the
    explicit schema is the only form that works on both. Readers see an empty table until the INSERT commits, and a
    failed INSERT leaves it empty (recover with ``RESTORE TABLE <t> TO VERSION AS OF <n>``). The rows are validated and
    staged first, so only the INSERT job itself can fail. An existing table of the same shape is replaced by
    :func:`_overwrite` instead, in one commit.

    With ``replace=False`` (an append or a merge onto a table that does not exist) the table is created only if no other
    writer created it first: then nothing is written and False is returned, for the caller to append or merge into it.
    """
    names = out_columns(cols)
    keys = key_columns(cols)
    ddl = ", ".join(
        f"{_q(n)} {schema[n].dataType.simpleString()} NOT NULL" for n in names
    )
    try:
        spark.sql(
            f"CREATE {'OR REPLACE ' if replace else ''}TABLE {table} ({ddl}) USING delta "
            f"CLUSTER BY ({', '.join(_q(k) for k in keys)}) TBLPROPERTIES ({_kv(props)})"
        )
    except (
        Exception
    ) as exc:  # noqa: BLE001 - only another writer's table is a reason to join it
        if replace or not any(m in str(exc) for m in _EXISTS_ALREADY):
            raise
        return False
    spark.sql(
        f"INSERT INTO {table} SELECT {', '.join(_q(n) for n in names)} FROM {_q(view)}"
    )
    return True


def _same_shape(
    spark, table: str, props: Dict[str, str], cols: Columns, schema
) -> bool:
    """True when the existing tile table has this write's key columns and NOT NULL schema (so it can be overwritten
    in place)."""
    try:
        info = C.read_properties(props)
    except (
        TileTableError
    ):  # a table written by a newer GeoBrix is replaced, not overwritten in place
        return False
    if (info["time_col"] or None) != cols.time or (
        info["tileset_col"] or None
    ) != cols.tileset:
        return False
    have = spark.table(table).schema
    if have.names != out_columns(cols):
        return False
    return all(
        not f.nullable and f.dataType == schema[f.name].dataType for f in have.fields
    )


#: The sidecar table that holds the per-step overview records of a tile table keyed by a time series.
STATE_SUFFIX = "__gbx_state"


def state_table(table: str) -> str:
    """The sidecar table of ``table`` (the last name part gets the suffix; a backticked one keeps its quotes)."""
    if table.endswith("`"):
        return f"{table[:-1]}{STATE_SUFFIX}`"
    return f"{table}{STATE_SUFFIX}"


def clear_state(spark, table: str) -> None:
    """Forget the overview records of ``table`` before its rows are replaced, as the overwrite unsets the
    ``gbx.tiles.overviews`` property: a record kept over new rows would skip a step whose levels are gone. The sidecar
    stays (it is created by the first series build and dropped with the table by the user); a table with none has
    nothing to clear."""
    name = state_table(table)
    if spark.catalog.tableExists(name):
        spark.sql(f"DELETE FROM {name}")


#: The columns of the sidecar: one record per (kind, tileset, step).
STATE_SCHEMA = (
    "kind STRING, tileset STRING, time_us BIGINT, time_text STRING, record STRING"
)
_STATE_ON = "t.tileset <=> s.tileset AND t.time_us = s.time_us"


def _state_merge(spark, table: str, rows: List[tuple], on: str, then: str) -> None:
    """ONE MERGE into the sidecar from a frame of ``rows`` (as a temporary view), whatever their number."""
    name = state_table(table)
    view = f"__gbx_state_{uuid.uuid4().hex}"
    spark.createDataFrame(rows, STATE_SCHEMA).createOrReplaceTempView(view)
    try:
        retry_conflict(
            lambda: spark.sql(f"MERGE INTO {name} t USING {view} s ON {on} {then}"),
            "the overview state",
        )
    finally:
        spark.catalog.dropTempView(view)


def merge_records(spark, table: str, rows: List[tuple], insert_only=False) -> None:
    """ONE MERGE of the records ``rows`` (kind, tileset, time_us, time_text, record) into the sidecar: an upsert, or
    with ``insert_only`` an insert of the ones it does not hold (a newer record of the same key wins).
    """
    if not rows:
        return
    then = "WHEN NOT MATCHED THEN INSERT (kind, tileset, time_us, time_text, record) "
    then += "VALUES (s.kind, s.tileset, s.time_us, s.time_text, s.record)"
    if not insert_only:
        then = (
            "WHEN MATCHED THEN UPDATE SET t.time_text = s.time_text, t.record = s.record "
            + then
        )
    _state_merge(spark, table, rows, f"t.kind = s.kind AND {_STATE_ON}", then)


def forget_records(spark, table: str, pairs, kind: Optional[str] = None) -> None:
    """ONE MERGE that deletes the records of ``pairs`` ((tileset text or None, step micros)) from the sidecar: those of
    ``kind``, or of every kind."""
    if not pairs or not spark.catalog.tableExists(state_table(table)):
        return
    rows = [(kind or "", p[0], p[1], "", "") for p in pairs]
    on = _STATE_ON if kind is None else f"t.kind = s.kind AND {_STATE_ON}"
    _state_merge(spark, table, rows, on, "WHEN MATCHED THEN DELETE")


def _restore_records(spark, table: str, rows: List[tuple]) -> None:
    """Put back the records a failed write forgot (its rows did not change); a failure here never hides the write's."""
    try:
        merge_records(spark, table, rows, insert_only=True)
    except Exception as exc:  # noqa: BLE001 - housekeeping never hides the real outcome
        _LOG.warning(
            "gbx_tiles_write: could not restore %d overview record(s): %s",
            len(rows),
            exc,
        )


def _record_from_z(text: str) -> Optional[int]:
    """The ``from_z`` of a sidecar record, or None when the record does not say (it is then forgotten, to be safe)."""
    try:
        return int(json.loads(text)["from_z"])
    except (ValueError, TypeError, KeyError):
        return None


def forget_steps(spark, table: str, frame, cols: Columns) -> List[tuple]:
    """Forget the sidecar records of the (tileset, step) pairs ``frame`` writes BELOW the zoom their record was built
    from, before an append or a merge changes their rows, and return them (so a write that fails can put them back).

    A record says ``gbx_tiles_build_overviews`` built the levels of a step below its ``from_z``; a tile written there
    since is a source the record does not know of, and a later build could take it for one of those levels. A write at
    or above ``from_z`` keeps the record: the leaf fingerprint then decides (the same bytes are skipped, other bytes
    refused as changed, naming the step). One grouped distinct over the frame and one MERGE, whatever the number of
    steps."""
    from pyspark.sql import functions as F

    name = state_table(table)
    if cols.time is None or not spark.catalog.tableExists(name):
        return []
    kind = C.series_kind(frame.schema[cols.time].dataType)
    if kind is None:
        return []
    c = F.col(_q(cols.time))
    by = [(F.unix_micros(c) if kind == "utc" else c).alias("__k")]
    if cols.tileset:
        by.append(F.col(_q(cols.tileset)).alias("__ts"))
    low: Dict[Tuple[Optional[str], int], int] = (
        {}
    )  # the coarsest zoom the write touches per pair
    for r in frame.groupBy(*by).agg(F.min("z").alias("__z")).collect():
        if r["__k"] is None:
            continue
        us = int(r["__k"]) if kind == "utc" else T.micros(r["__k"])
        # the tileset as the build keys it (its text: ``_overviews._text``)
        low[(str(r["__ts"]) if cols.tileset else None, us)] = int(r["__z"])
    if not low:
        return []
    keys = spark.createDataFrame(
        [(p[0], p[1]) for p in low], "tileset STRING, time_us BIGINT"
    )
    state = spark.table(name)
    held = [
        tuple(r)
        for r in state.join(
            keys,
            state["tileset"].eqNullSafe(keys["tileset"])
            & (state["time_us"] == keys["time_us"]),
            "left_semi",
        )
        .select("kind", "tileset", "time_us", "time_text", "record")
        .collect()
    ]
    gone = []
    for r in held:
        top = _record_from_z(r[4])
        if top is None or low[(r[1], int(r[2]))] < top:
            gone.append(r)
    if gone:
        _state_merge(
            spark,
            table,
            gone,
            f"t.kind = s.kind AND {_STATE_ON}",
            "WHEN MATCHED THEN DELETE",
        )
    return gone


def _overwrite_sql(table: str, names: List[str], view: str) -> str:
    return f"INSERT OVERWRITE {table} SELECT {', '.join(_q(n) for n in names)} FROM {_q(view)}"


def _overwrite(
    spark,
    table: str,
    view: str,
    cols: Columns,
    props: Dict[str, str],
    old: Dict[str, str],
) -> None:
    """Replace the rows of an existing tile table of the same shape in ONE commit (``INSERT OVERWRITE``), keeping its
    NOT NULL schema and clustering, then set the new properties and unset the ``gbx.tiles.*`` ones this write does not
    set (a dropped name or description). Readers never see an empty table; a failed INSERT leaves the old rows. A
    failure between the INSERT and the property update leaves the previous zoom range and bounds until the next write.
    A failure between the INSERT and the ALTER leaves correct data with its clustering cleared until the next write.

    Open-source Delta 4.0 clears the clustering columns on ``INSERT OVERWRITE``, so the key columns are set again with
    ``ALTER TABLE ... CLUSTER BY`` (a metadata-only commit; a no-op where the overwrite already kept them).
    """
    spark.sql(_overwrite_sql(table, out_columns(cols), view))
    spark.sql(
        f"ALTER TABLE {table} CLUSTER BY ({', '.join(_q(k) for k in key_columns(cols))})"
    )
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ({_kv(props)})")
    gone = [k for k in old if k.startswith(PROP) and k not in props]
    if gone:
        spark.sql(
            f"ALTER TABLE {table} UNSET TBLPROPERTIES IF EXISTS ({', '.join(_lit(k) for k in gone)})"
        )


def _append(spark, table: str, view: str, final, keys: List[str]) -> None:
    """Add the rows of ``view`` in one MERGE that fails on a key already in the table."""
    on = " AND ".join(f"t.{_q(k)} = s.{_q(k)}" for k in keys)
    try:
        spark.sql(
            f"MERGE INTO {table} AS t USING {_q(view)} AS s ON {on} "
            f"WHEN MATCHED THEN UPDATE SET t.`tile` = CAST(raise_error('{_EXISTS}') AS BINARY) "
            "WHEN NOT MATCHED THEN INSERT *"
        )
    except Exception as exc:  # noqa: BLE001 - Spark wraps the error in several types
        if _EXISTS not in str(exc):
            raise
        clash = final.join(
            spark.table(table).select(*[_q(k) for k in keys]), keys, "left_semi"
        )
        n = clash.count()
        ex = clash.first()
        where = f", for example z/x/y {ex['z']}/{ex['x']}/{ex['y']}" if ex else ""
        raise _refuse(
            f"{n} tile(s) already exist in {table}{where}",
            "use mode='merge' to replace them, or drop them from the frame",
        ) from exc


# Delta's optimistic-concurrency refusals: another writer committed to the table first (two tilesets written to one table at once).
# The statement committed nothing, so it is run again on the new version.
_CONFLICTS = (
    "DELTA_METADATA_CHANGED",
    "MetadataChangedException",
    "DELTA_CONCURRENT_APPEND",
    "ConcurrentAppendException",
    "DELTA_CONCURRENT_DELETE_READ",
    "ConcurrentDeleteReadException",
    "DELTA_CONCURRENT_DELETE_DELETE",
    "ConcurrentDeleteDeleteException",
    "DELTA_CONCURRENT_TRANSACTION",
    "ConcurrentTransactionException",
    "DELTA_CONCURRENT_WRITE",
    "DELTA_PROTOCOL_CHANGED",
    "ProtocolChangedException",
)
CONFLICT_ATTEMPTS = 8
# a CREATE TABLE that another writer's table beat (Delta reports two creations of one path as a protocol change)
_EXISTS_ALREADY = (
    "DELTA_PROTOCOL_CHANGED",
    "ProtocolChangedException",
    "DELTA_CREATE_TABLE_WITH_NON_EMPTY_LOCATION",
    "TABLE_OR_VIEW_ALREADY_EXISTS",
    "TableAlreadyExistsException",
    "DELTA_TABLE_ALREADY_EXISTS",
    "already exists",
)


def _is_conflict(exc: BaseException) -> bool:
    text = f"{type(exc).__name__}: {exc}"
    return any(m in text for m in _CONFLICTS)


def retry_conflict(fn, what: str, attempts: int = CONFLICT_ATTEMPTS, sleep=time.sleep):
    """``fn()``, run again (at most ``attempts`` times, with a backoff of 0.5 s doubling to 8 s, and jitter) while Delta refuses
    it for a concurrent commit of another writer; any other error, or the last refusal, is raised.
    """
    for k in range(attempts):
        try:
            return fn()
        except (
            Exception
        ) as exc:  # noqa: BLE001 - only Delta's concurrency refusals are retried
            if not _is_conflict(exc) or k == attempts - 1:
                raise
            wait = min(8.0, 0.5 * 2**k) * (1.0 + 0.5 * random.random())
            _LOG.warning(
                "gbx_tiles_write: %s met a concurrent commit (%s); trying again in %.1f s",
                what,
                type(exc).__name__,
                wait,
            )
            sleep(wait)
    raise AssertionError("unreachable")


def _merge(spark, table: str, view: str, keys: List[str]) -> None:
    on = " AND ".join(f"t.{_q(k)} = s.{_q(k)}" for k in keys)
    spark.sql(
        f"MERGE INTO {table} AS t USING {_q(view)} AS s ON {on} "
        "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
    )


def _drop(spark, name: str, view: bool = False) -> None:
    try:
        if view:
            spark.catalog.dropTempView(name)
        else:
            spark.sql(f"DROP TABLE IF EXISTS {name}")
    except Exception as exc:  # noqa: BLE001 - cleanup never hides the real outcome
        _LOG.warning("gbx_tiles_write: could not drop %s: %s", name, exc)


_STAGE = re.compile(r"^__gbx_tiles_stage_[0-9a-f]{32}(_m)?$")
_STALE = datetime.timedelta(hours=24)


def _now() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc)


def _utc(value: datetime.datetime) -> datetime.datetime:
    """``value`` as a UTC-aware datetime (a naive value is taken as UTC, as ``DESCRIBE DETAIL`` reports it)."""
    if value.tzinfo is None:
        return value.replace(tzinfo=datetime.timezone.utc)
    return value.astimezone(datetime.timezone.utc)


def _is_stale(created: Optional[datetime.datetime]) -> bool:
    """True when a stage table created at ``created`` is older than 24 hours.

    Both sides are normalised to UTC-aware: ``createdAt`` is tz-aware on Spark Connect and Serverless, and subtracting
    it from a naive clock raises TypeError (which the sweep would swallow, silently sweeping nothing).
    """
    return created is not None and _utc(_now()) - _utc(created) > _STALE


def _sweep(spark, parts: List[str]) -> None:
    """Drop stage tables a killed driver or a cancelled job left in the target's schema (older than 24 hours).

    Only names of the exact stage shape are touched. A failure to sweep is logged and never fails the write.
    """
    try:
        schema = ".".join(parts[:-1])
        where = f" IN {schema}" if schema else ""
        names = [
            r["tableName"]
            for r in spark.sql(
                f"SHOW TABLES{where} LIKE '__gbx_tiles_stage_*'"
            ).collect()
        ]
        for name in names:
            if not _STAGE.match(name):
                continue
            full = f"{schema}.{name}" if schema else name
            try:
                created = spark.sql(f"DESCRIBE DETAIL {full}").first()["createdAt"]
                if _is_stale(created):
                    spark.sql(f"DROP TABLE IF EXISTS {full}")
            except (
                Exception
            ) as exc:  # noqa: BLE001 - one table's failure does not stop the sweep
                _LOG.warning("gbx_tiles_write: could not sweep %s: %s", full, exc)
    except Exception as exc:  # noqa: BLE001 - housekeeping never fails the write
        _LOG.warning("gbx_tiles_write: stage sweep failed: %s", exc)


def _materialise(df, cols: Columns, stage: str) -> None:
    """Evaluate the source frame ONCE into the stage table; every later step reads the stage."""
    _normalise(df, cols).writeTo(stage).using("delta").create()


def _period_needs_series(name: str, dtype) -> TileTableError:
    return _refuse(
        f"period applies to a DATE, TIMESTAMP or TIMESTAMP_NTZ time column; '{name}' is {dtype.simpleString()}",
        "cast it first; an integer year: make_date(year, 1, 1) (with P1Y its token is still the year)",
    )


def _check_period_before_commit(
    spark,
    table: str,
    staged,
    cols: Columns,
    opts: WriteOptions,
    existing: Dict[str, Any],
) -> None:
    """Refuse, before an append or a merge commits, a value that does not sit on the period the table will hold: a
    ``period=`` this write declares is held against the table's rows AND the stage's (one distinct over both), the
    table's own declared period against the stage's. An inferred period is never checked.
    """
    if cols.time is None:
        return
    dtype = staged.schema[cols.time].dataType
    kind = C.series_kind(dtype)
    if kind is None:
        if opts.period is not None:
            raise _period_needs_series(cols.time, dtype)
        return
    declared = opts.period
    frame = staged
    if declared is not None:
        frame = (
            spark.table(table)
            .select(_q(cols.time))
            .unionByName(staged.select(_q(cols.time)))
        )
    elif existing.get("time_period_source") == "declared":
        declared = existing["time_period"]
    if declared is not None:
        T.check_on_period(_steps.distinct(frame, cols.time, kind), declared)


def _time_props(
    frame,
    cols: Columns,
    opts: WriteOptions,
    existing: Optional[Dict[str, Any]],
    values: Optional[List[Any]] = None,
) -> Optional[Dict[str, str]]:
    """The ``gbx.tiles.time_*`` properties of ``frame`` (one distinct over the time column), or None for no time column
    or a key type with no series. A DECLARED period (this write's, else the table's declared one) is checked on every
    value, on the stage before the target is touched; an inferred period is recorded as data and never checked.
    """
    if cols.time is None:
        return None
    dtype = frame.schema[cols.time].dataType
    kind = C.series_kind(dtype)
    if kind is None:
        if opts.period is not None:
            raise _period_needs_series(cols.time, dtype)
        return None
    if values is None:
        values = _steps.distinct(frame, cols.time, kind)
    declared = opts.period
    if (
        declared is None
        and existing is not None
        and existing.get("time_period_source") == "declared"
    ):
        declared = existing["time_period"]
    if declared is not None:
        block = T.time_block(values, declared)  # checks every value sits on it
        source = "declared"
    else:
        block = T.time_block(values)  # the period is inferred: recorded, not checked
        source = "inferred"
    out = {
        "time_kind": kind,
        "time_period_source": source,
        "time_unit": block["unit"],
        "time_min": block["values"][0],
        "time_max": block["values"][-1],
        "time_steps": str(len(values)),
    }
    if block["period"] is not None:
        out["time_period"] = block["period"]
    return out


def write(df, table: str, opts: WriteOptions, keep_state: bool = False) -> str:
    """Write ``df`` to the tile table ``table``; see :func:`databricks.labs.gbx.tiles.functions.gbx_tiles_write`.

    An append or a merge forgets the overview records of the steps it writes (``forget_steps``); ``keep_state`` is for
    ``gbx_tiles_build_overviews``'s own writes of the levels its records name."""
    opts.validate()
    cols = C.resolve_columns(df.schema, opts)
    parts = _check_table_name(table)
    spark = df.sparkSession
    keys = key_columns(cols)
    existing_props = _existing_props(spark, table, opts.mode)
    existing = None
    if existing_props is not None and opts.mode != "overwrite":
        existing = C.read_properties(existing_props)
        _check_key_shape(spark, table, df.schema, existing, cols)
        _check_same_encoding(existing, opts.encoding)

    _sweep(spark, parts)
    stage = _stage_name(parts)
    merged_stage = stage + "_m"
    view = f"__gbx_tiles_{uuid.uuid4().hex}"
    merged_made = False
    try:
        _materialise(df, cols, stage)
        staged = spark.table(stage)
        rows = _per_zoom(staged, keys)
        ext = _check_frame(rows, keys)
        if existing is None:
            time_props = _time_props(staged, cols, opts, None)
        else:  # an append or a merge: its properties come from the whole table in _refresh
            _check_period_before_commit(spark, table, staged, cols, opts, existing)
            time_props = None
        sample = [
            bytes(r["tile"]) for r in staged.select("tile").limit(_SAMPLE).collect()
        ]
        tile_type, compression = _detect(sample, opts)
        tilesets = (
            sorted(r[0] for r in staged.select(_q(cols.tileset)).distinct().collect())
            if cols.tileset
            else None
        )
        C.check_encoding_type(opts.encoding, tile_type)
        sample_class = _sample_class(sample)
        _check_uniform(rows, sample_class)
        if sample_class == "gzip":
            _check_gzip_inner(staged, rows)
        if existing is not None:
            _check_same_kind(existing, tile_type, compression)
        try:
            if ext["duplicates"]:
                merged_made = True  # the stage the next finally drops exists from here
                final = _dedupe(
                    spark, staged, keys, tile_type, merged_stage, ext["duplicates"]
                )
            else:
                final = staged
            final.select(*[_q(n) for n in out_columns(cols)]).createOrReplaceTempView(
                view
            )
            if existing is None and existing_props is None and opts.mode != "overwrite":
                # an append or a merge that creates the table: another writer may create it first, and then this write
                # joins that table as the append or merge it asked for
                props = _props(
                    opts, cols, tile_type, compression, ext, tilesets, time_props
                )
                if not _create(
                    spark, table, view, cols, props, staged.schema, replace=False
                ):
                    existing = C.read_properties(_created_by_another(spark, table))
                    _check_key_shape(spark, table, df.schema, existing, cols)
                    _check_same_encoding(existing, opts.encoding)
                    _check_same_kind(existing, tile_type, compression)
            elif existing is None:
                props = _props(
                    opts, cols, tile_type, compression, ext, tilesets, time_props
                )
                clear_state(spark, table)  # before the rows change: see clear_state
                if existing_props is not None and _same_shape(
                    spark, table, existing_props, cols, staged.schema
                ):
                    _overwrite(spark, table, view, cols, props, existing_props)
                else:
                    _create(spark, table, view, cols, props, staged.schema)
            if existing is not None:
                # after every check and before the rows change, as clear_state: a write that stops after it leaves a
                # step with no record (a later build refuses its levels as foreign), never a record over changed rows
                held = [] if keep_state else forget_steps(spark, table, staged, cols)
                try:
                    if opts.mode == "append":
                        retry_conflict(
                            lambda: _append(spark, table, view, final, keys),
                            "the append",
                        )
                    else:
                        retry_conflict(
                            lambda: _merge(spark, table, view, keys), "the merge"
                        )
                except (
                    Exception
                ):  # noqa: BLE001 - the rows did not change: their records hold again
                    _restore_records(spark, table, held)
                    raise
                # the extent is worked out again until no other commit came between, so a concurrent writer's tiles are in it
                _refresh_settled(
                    spark, table, opts, cols, tile_type, compression, tilesets
                )
        except (
            Exception
        ) as exc:  # noqa: BLE001 - only the writer's own marker is translated
            if _UNDECODABLE in str(exc):
                detail = str(exc).split(_UNDECODABLE, 1)[1].strip().splitlines()[0]
                raise _refuse(
                    f"an MVT payload is not decodable (key {detail})",
                    "give every row of a tile a valid MVT payload, as gbx_st_asmvt_pyramid writes",
                ) from exc
            raise
    finally:
        _drop(spark, view, view=True)
        if merged_made:  # only a write with repeated keys makes this stage
            _drop(spark, merged_stage)
        _drop(spark, stage)
    return table


def _props(
    opts, cols, tile_type, compression, ext, tilesets=None, time=None
) -> Dict[str, str]:
    override = None
    if (
        opts.bounds is not None
    ):  # the caller's box replaces the one worked out from the tiles
        override = C.check_bounds(opts.bounds)
        ext = dict(
            ext,
            bounds=override,
            center=(
                (override[0] + override[2]) / 2,
                (override[1] + override[3]) / 2,
                ext["minzoom"],
            ),
        )
    return C.properties(
        tile_type=tile_type,
        tile_compression=compression,
        minzoom=ext["minzoom"],
        maxzoom=ext["maxzoom"],
        bounds=ext["bounds"],
        center=ext["center"],
        metadata=opts.metadata,
        time_col=cols.time,
        tileset_col=cols.tileset,
        encoding=opts.encoding,
        bounds_override=override,
        metadata_tilesets=tilesets,
        time=time,
    )


def _refresh(spark, table, opts, cols, tile_type, compression, tilesets=None) -> None:
    """Recompute minzoom, maxzoom, bounds and centre over the whole table after an append or merge.

    This is a second commit: a failure between the write and this ALTER leaves the zoom range and bounds stale until
    the next write to the table.
    """
    zoom_rows, steps = _scan_table(spark.table(table), cols)
    ext = _extent(zoom_rows)
    assert ext is not None
    current = table_properties(spark, table)
    if (
        opts.bounds is None
    ):  # an append or a merge that gives no box keeps the one the table was given
        kept = current.get(C.PROP + "bounds_override")
        if kept:
            opts = dataclasses.replace(opts, bounds=tuple(json.loads(kept)))
    time_props = _time_props(
        spark.table(table), cols, opts, C.read_properties(current), steps
    )
    props = _props(opts, cols, tile_type, compression, ext, tilesets, time_props)
    kv = _kv({k: v for k, v in props.items() if not k.startswith("delta.")})
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ({kv})")
    # a time key this table no longer has (a series that turned irregular has no period) must not keep its old value
    stale = [
        PROP + k for k in C._TIME_KEYS if PROP + k in current and PROP + k not in props
    ]
    if stale:
        spark.sql(
            f"ALTER TABLE {table} UNSET TBLPROPERTIES IF EXISTS ({', '.join(_lit(k) for k in stale)})"
        )


def _created_by_another(
    spark, table: str, attempts: int = CONFLICT_ATTEMPTS, sleep=time.sleep
) -> Dict[str, str]:
    """The properties of the tile table another writer is creating, once its creation has committed (a CREATE that lost
    the race can fail before the winner's commit is readable)."""
    for k in range(attempts):
        if spark.catalog.tableExists(table):
            props = table_properties(spark, table)
            if PROP + "version" in props:
                return props
        sleep(min(8.0, 0.5 * 2**k) * (1.0 + 0.5 * random.random()))
    raise _refuse(
        f"another writer started creating {table} and it is still not a tile table",
        "run the write again once the other writer has finished",
    )


def _version(spark, table: str) -> int:
    """The table's current Delta version."""
    return int(spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").collect()[0]["version"])


def _refresh_settled(
    spark,
    table,
    opts,
    cols,
    tile_type,
    compression,
    tilesets,
    attempts=CONFLICT_ATTEMPTS,
) -> None:
    """``_refresh`` until no other writer committed between its read of the table and its ALTER: a writer that appended
    in between would not be in the extent the ALTER wrote, and Delta does not refuse that ALTER (it starts after the
    other commit). The ALTER is the only commit between two reads of the version when the version moved by one.
    """
    for _ in range(attempts):
        before = _version(spark, table)
        retry_conflict(
            lambda: _refresh(
                spark, table, opts, cols, tile_type, compression, tilesets
            ),
            "the table properties",
        )
        if _version(spark, table) == before + 1:
            return
    _LOG.warning(
        "gbx_tiles_write: the table properties of %s were set while other writers kept committing; the next write sets them again",
        table,
    )


def _is_metadata_key(key: str, prefix: str) -> bool:
    """A metadata property under ``prefix`` (a tileset's prefix, or the table-wide ``gbx.tiles.``, whose own keys and
    per-tileset keys are not metadata)."""
    if not key.startswith(prefix):
        return False
    name = key[len(prefix) :]
    return prefix != C.PROP or (name not in C._OWN_KEYS and not name.startswith(C.TS))


def set_metadata(spark, table: str, metadata, tileset: Any = None) -> str:
    """Replace the metadata of a tile table, or of one tileset of it, writing no tile; see ``gbx_tiles_set_metadata``."""
    props = table_properties(spark, table)
    C.read_properties(props)  # refuses a table that is not a tile table
    metadata = dict(metadata or {})
    C._check_metadata_keys(metadata)
    ts_col = props.get(C.PROP + "tileset_col")
    if tileset is not None:
        if ts_col is None:
            raise C._refuse(
                f"{table} has no tileset column, so it has no tileset {tileset!r}",
                "leave tileset out to set the table's metadata",
            )
        from pyspark.sql import functions as F

        if (
            not spark.table(table)
            .where(F.col(ts_col) == F.lit(tileset))
            .limit(1)
            .collect()
        ):
            raise C._refuse(
                f"{table} holds no tile of tileset {tileset!r}",
                "pass the tileset column value of tiles in the table",
            )
    prefix = C.tileset_prefix(tileset) if tileset is not None else C.PROP
    new = {prefix + str(k): C._dump_metadata(k, v) for k, v in metadata.items()}
    gone = [k for k in props if _is_metadata_key(k, prefix) and k not in new]
    if tileset is not None:
        # once every tileset has metadata of its own, the table-wide keys of an older write are no tileset's
        have = {
            k[: k.index(".", len(C.PROP + C.TS)) + 1]
            for k in list(props) + list(new)
            if k.startswith(C.PROP + C.TS) and "." in k[len(C.PROP + C.TS) :]
        }
        have -= {C.tileset_prefix(tileset)} if not new else set()
        shared = [k for k in props if _is_metadata_key(k, C.PROP)]
        if shared:  # nothing table-wide left: no need to scan the tileset column
            names = [
                r[0] for r in spark.table(table).select(ts_col).distinct().collect()
            ]
            if all(C.tileset_prefix(n) in have for n in names):
                gone += shared
    if new:
        retry_conflict(
            lambda: spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ({_kv(new)})"),
            "the metadata",
        )
    if gone:
        retry_conflict(
            lambda: spark.sql(
                f"ALTER TABLE {table} UNSET TBLPROPERTIES IF EXISTS ({', '.join(_lit(k) for k in gone)})"
            ),
            "the metadata",
        )
    return table


__all__ = ["TileTableError", "set_metadata", "table_properties", "write"]
