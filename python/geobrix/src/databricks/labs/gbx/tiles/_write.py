"""gbx_tiles_write: write a ``(z, x, y, bytes)`` frame into a governed Delta tile table.

Steps (each is one Spark job): a sample sniff of the payloads, one aggregate that checks the whole frame (ranges, NULLs,
duplicates, zoom range and the extent at the top zoom), the duplicate merge for MVT, then the write. Nothing here uses
``sparkContext``, ``.rdd``, the JVM gateway or a session conf, so it runs the same on classic compute, Spark Connect and
Serverless; the frame is never cached for the same reason, so it is evaluated once per step.
"""

from __future__ import annotations

import gzip
import uuid
from typing import Any, Dict, List, Optional, Tuple

from databricks.labs.gbx.tiles import _contract as C
from databricks.labs.gbx.tiles._contract import (
    PROP,
    Columns,
    WriteOptions,
    _refuse,
    key_columns,
)
from databricks.labs.gbx.tiles.errors import TileTableError

_SAMPLE = 64


def table_properties(spark, table: str) -> Dict[str, str]:
    """The table properties of ``table`` (``SHOW TBLPROPERTIES``; works on classic compute and Spark Connect)."""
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
    from databricks.labs.gbx.ds.tiles.merge import is_gzip

    gz = is_gzip(blob)
    raw = blob
    if gz:
        try:
            raw = gzip.decompress(blob)
        except (OSError, EOFError):  # a corrupt gzip is not an image
            raw = b""
    return sniff_tile_type(raw).name.lower(), gz


def _detect(sample: List[bytes], opts: WriteOptions) -> Tuple[str, str]:
    """(tile_type, tile_compression) of the frame from its sample and the options; refuses a contradiction."""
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


def _normalise(df, cols: Columns):
    """``[tileset] [time] tile_id, z, x, y, tile``: key columns first (a caller's tile_id is never read)."""
    from pyspark.sql import functions as F

    from databricks.labs.gbx.tiles._udfs import tile_id_udf

    def c(name):
        return F.col(_q(name))

    lead = [c(n) for n in (cols.tileset, cols.time) if n is not None]
    base = df.select(
        *lead,
        c(cols.z).cast("int").alias("z"),
        c(cols.x).cast("int").alias("x"),
        c(cols.y).cast("int").alias("y"),
        c(cols.payload).alias("tile"),
    )
    keyed = base.withColumn("tile_id", tile_id_udf(F.col("z"), F.col("x"), F.col("y")))
    names = [n for n in (cols.tileset, cols.time) if n is not None]
    return keyed.select(
        *[F.col(_q(n)) for n in names], "tile_id", "z", "x", "y", "tile"
    )


def _extent(rows, ok_key: str = "ok") -> Optional[Dict[str, Any]]:
    """minzoom, maxzoom and the bounds of the top zoom from per-zoom aggregate rows."""
    live = [r for r in rows if r[ok_key] and r["z"] is not None]
    if not live:
        return None
    top = max(live, key=lambda r: r["z"])
    bounds = C.bounds_of(top["z"], top["xmin"], top["xmax"], top["ymin"], top["ymax"])
    minzoom = min(r["z"] for r in live)
    return {
        "minzoom": minzoom,
        "maxzoom": top["z"],
        "bounds": bounds,
        "center": ((bounds[0] + bounds[2]) / 2, (bounds[1] + bounds[3]) / 2, minzoom),
    }


def _per_zoom(frame, checks: Optional[List[str]] = None):
    """One group-by-zoom job: counts, and the x / y extent of the valid (in-range) tiles at each zoom."""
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
        aggs += [
            F.count(F.lit(1)).alias("n"),
            F.count(F.when(~valid, 1)).alias("bad"),
            F.count(F.when(F.col("tile").isNull(), 1)).alias("null_tile"),
            F.countDistinct(*[F.col(_q(k)) for k in checks]).alias("distinct"),
            F.first(F.when(~valid, F.struct("z", "x", "y")), ignorenulls=True).alias(
                "example"
            ),
        ] + [
            F.count(F.when(F.col(_q(k)).isNull(), 1)).alias(f"null__{i}")
            for i, k in enumerate(checks[:-1])
        ]
    return frame.groupBy("z").agg(*aggs).collect()


def _check_frame(rows, keys: List[str]) -> Dict[str, Any]:
    """Refuse a frame with out-of-range, NULL-keyed or NULL-payload tiles; returns the extent and the duplicate count."""
    bad = sum(r["bad"] for r in rows)
    if bad:
        ex = next(r["example"] for r in rows if r["example"] is not None)
        raise _refuse(
            f"{bad} tile(s) out of range (zoom 0 to 31, x and y 0 to 2^z - 1), for example "
            f"z/x/y {ex['z']}/{ex['x']}/{ex['y']}",
            "drop or correct those rows before the write",
        )
    if sum(r["null_tile"] for r in rows):
        raise _refuse(
            f"{sum(r['null_tile'] for r in rows)} row(s) have a NULL tile payload",
            "filter out rows without tile bytes",
        )
    for i, k in enumerate(keys[:-1]):
        n = sum(r[f"null__{i}"] for r in rows)
        if n:
            raise _refuse(
                f"{n} row(s) have a NULL in the key column '{k}'",
                "fill or filter those rows: a NULL key cannot be merged or replaced",
            )
    ext = _extent(rows)
    assert ext is not None  # an empty frame was refused from the sample
    ext["duplicates"] = sum(r["n"] - r["distinct"] for r in rows)
    return ext


def _merge_group(pdf):
    """applyInPandas body: the MVT payloads of one tile key merged into one row."""
    from databricks.labs.gbx.ds.tiles.merge import merge_mvt_blobs

    blobs = sorted(bytes(b) for b in pdf["tile"])
    out = pdf.iloc[:1].copy()
    out["tile"] = [merge_mvt_blobs(blobs, strict=False)]
    return out


def _dedupe(frame, keys: List[str], tile_type: str):
    """The frame with one row per key: refuses duplicate raster tiles, merges duplicate MVT tiles."""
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
    if tile_type != "mvt":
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
        .groupBy(*kc)
        .applyInPandas(_merge_group, frame.schema)
    )
    return singles.unionByName(merged)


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


def _check_same_shape(
    existing: Dict[str, Any], cols: Columns, tile_type, compression
) -> None:
    for opt, mine in (("time_col", cols.time), ("tileset_col", cols.tileset)):
        theirs = existing[opt]
        if (theirs or None) != (mine or None):
            raise _refuse(
                f"{opt} is {mine!r} but the table was written with {opt}={theirs!r}",
                f"write with {opt}={theirs!r}, or write to a new table",
            )
    for opt, mine in (("tile_type", tile_type), ("tile_compression", compression)):
        theirs = existing[opt]
        if theirs is not None and theirs != mine:
            raise _refuse(
                f"{opt} is '{mine}' but the table holds '{theirs}' tiles",
                "write the same kind of tiles, or write to a new table",
            )


def _create(
    spark, table: str, frame, keys: List[str], props: Dict[str, str], view: str
) -> None:
    frame.createOrReplaceTempView(view)
    kv = ", ".join(f"{_lit(k)} = {_lit(v)}" for k, v in props.items())
    spark.sql(
        f"CREATE OR REPLACE TABLE {table} USING delta CLUSTER BY ({', '.join(_q(k) for k in keys)}) "
        f"TBLPROPERTIES ({kv}) AS SELECT * FROM {_q(view)}"
    )


def write(df, table: str, opts: WriteOptions) -> str:
    """Write ``df`` to the tile table ``table``; see :func:`databricks.labs.gbx.tiles.functions.gbx_tiles_write`."""
    opts.validate()
    cols = C.resolve_columns(df.schema, opts)
    spark = df.sparkSession
    keys = key_columns(cols)
    existing_props = _existing_props(spark, table, opts.mode)
    frame = _normalise(df, cols)

    sample = [bytes(r["tile"]) for r in frame.select("tile").limit(_SAMPLE).collect()]
    if not sample:
        raise _refuse("the frame has no rows", "pass a frame with at least one tile")
    tile_type, compression = _detect([b for b in sample if b is not None], opts)

    existing = None
    if existing_props is not None and opts.mode != "overwrite":
        existing = C.read_properties(existing_props)
        _check_same_shape(existing, cols, tile_type, compression)

    ext = _check_frame(_per_zoom(frame, keys), keys)
    if ext["duplicates"]:
        frame = _dedupe(frame, keys, tile_type)

    view = f"__gbx_tiles_{uuid.uuid4().hex}"
    try:
        if existing is None:
            props = C.properties(
                tile_type=tile_type,
                tile_compression=compression,
                minzoom=ext["minzoom"],
                maxzoom=ext["maxzoom"],
                bounds=ext["bounds"],
                center=ext["center"],
                metadata=opts.metadata,
                time_col=cols.time,
                tileset_col=cols.tileset,
            )
            _create(spark, table, frame, keys, props, view)
        else:
            _add(spark, table, frame, keys, cols, opts, view, tile_type, compression)
    finally:
        spark.catalog.dropTempView(view)
    return table


def _add(spark, table, frame, keys, cols, opts, view, tile_type, compression) -> None:
    """append / merge into an existing tile table, then refresh its zoom range, bounds and centre."""
    if opts.mode == "append":
        clash = frame.join(
            spark.table(table).select(*[_q(k) for k in keys]), keys, "left_semi"
        )
        n = clash.count()
        if n:
            ex = clash.first()
            raise _refuse(
                f"{n} tile(s) already exist in {table}, for example z/x/y {ex['z']}/{ex['x']}/{ex['y']}",
                "use mode='merge' to replace them, or drop them from the frame",
            )
        frame.writeTo(table).append()
    else:
        frame.createOrReplaceTempView(view)
        on = " AND ".join(f"t.{_q(k)} = s.{_q(k)}" for k in keys)
        spark.sql(
            f"MERGE INTO {table} AS t USING {_q(view)} AS s ON {on} "
            "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
        )
    ext = _extent(_per_zoom(spark.table(table)))
    assert ext is not None
    props = C.properties(
        tile_type=tile_type,
        tile_compression=compression,
        minzoom=ext["minzoom"],
        maxzoom=ext["maxzoom"],
        bounds=ext["bounds"],
        center=ext["center"],
        metadata=opts.metadata,
        time_col=cols.time,
        tileset_col=cols.tileset,
    )
    kv = ", ".join(
        f"{_lit(k)} = {_lit(v)}" for k, v in props.items() if not k.startswith("delta.")
    )
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ({kv})")


__all__ = ["TileTableError", "table_properties", "write"]
