"""Tile table <-> PMTiles archive: ``gbx_tiles_to_pmtiles`` and ``gbx_tiles_from_pmtiles``.

``to_pmtiles`` sorts one slice of a tile table by ``tile_id`` and hands it to the ``pmtiles_gbx`` writer in single-archive
mode (``shardZoom=0``); ``from_pmtiles`` reads an archive with the ``pmtiles_gbx`` archive reader and writes it through
``gbx_tiles_write``, so every check and the stage of that write apply. Neither uses ``sparkContext``, ``.rdd``, the JVM
gateway, a cache or a session conf, so both run on classic compute, Spark Connect and Serverless.
"""

from __future__ import annotations

import json
import os
from typing import Any, Dict, Optional

from databricks.labs.gbx.tiles import _contract as C
from databricks.labs.gbx.tiles import _steps
from databricks.labs.gbx.tiles._contract import _refuse
from databricks.labs.gbx.tiles._write import (
    _check_table_name,
    _extent,
    _per_zoom,
    _q,
    table_properties,
)

_SUFFIX = ".pmtiles"
#: Archive metadata keys the contract writes itself, so they never travel back into a tile table as metadata.
_DERIVED = ("bounds", "center", "minzoom", "maxzoom", "gbx:time")
#: The archive's ``encoding`` is the client value (``mapbox`` / ``terrarium``), as in the TileJSON; the GeoBrix value
#: ``terrain-rgb`` is read too (an archive written before the client values were used).
_ARCHIVE_ENCODING = {
    "mapbox": "terrain-rgb",
    "terrain-rgb": "terrain-rgb",
    "terrarium": "terrarium",
}


def _register_writer(spark) -> None:
    """``pmtiles_gbx`` registered in the session (the readers and writers only; no JAR, no functions)."""
    from databricks.labs.gbx import manager

    manager.register_sources(spark, only=["pmtiles_gbx"])


def _slice_filter(spark, table: str, info: Dict[str, Any], time: Any, tileset: Any):
    """The filter of one slice of a tile table, and the time selection; refuses a missing or an unexpected ``time=`` /
    ``tileset=``. Returns ``(conds, sel)``: ``sel`` is the :class:`~databricks.labs.gbx.tiles._steps.Selection` of
    ``time=`` (None when the table has no time column). A series form is refused here until the series export takes it.
    """
    from pyspark.sql import functions as F

    conds = []
    sel = None
    for arg, label, col in (
        (tileset, "tileset", info["tileset_col"]),
        (time, "time", info["time_col"]),
    ):
        if col is not None and arg is None:
            raise _refuse(
                f"the table has the {label} column '{col}', and an archive holds one slice",
                f"pass {label}=<value of '{col}'> to choose the slice to export; export each slice to its own archive",
            )
        if col is None and arg is not None:
            raise _refuse(
                f"{label}= was given but the table has no {label} column",
                f"leave {label} unset",
            )
        if col is None:
            continue
        if label == "time":
            sel = _steps.selection(spark, table, info, arg)
            if sel.series:
                raise _refuse(
                    f"time={arg!r} selects a series, and this export writes one slice",
                    "pass one value of the time column",
                )
            conds.append(sel.filter)
        else:
            conds.append(F.col(_q(col)) == F.lit(arg))
    return conds, sel


def _target(path: str, file_name: Optional[str]) -> str:
    """The archive file the single-archive writer produces for ``path`` and ``fileName`` (its three-case naming)."""
    from databricks.labs.gbx.ds._listing import to_local_path
    from databricks.labs.gbx.ds.vector import _resolve_single_file_output

    return _resolve_single_file_output(to_local_path(path), file_name, _SUFFIX)


def _default_metadata(
    info: Dict[str, Any], extent: Optional[Dict[str, Any]] = None
) -> Dict[str, Any]:
    """The archive metadata read from the table; ``extent`` (a slice's own zoom range and bounds) wins over the table's."""
    meta: Dict[str, Any] = dict(info["metadata"])
    if info["encoding"] is not None:
        meta["encoding"] = C.TILEJSON_ENCODING[info["encoding"]]
    for key in ("minzoom", "maxzoom", "bounds", "center"):
        value = (extent or {}).get(key, info[key])
        if value is not None:
            meta[key] = value
    return meta


def _keep_encoding(opts: Dict[str, Any], encoding: Optional[str]) -> None:
    """Keep a terrain table's encoding in the archive when the caller's ``metadata`` replaces the default one.

    The caller's metadata wins for every other key. A missing ``encoding`` is added (client value); one that names
    another encoding than the table's is refused.
    """
    key = next((k for k in opts if k.lower() == "metadata"), None)
    if encoding is None or key is None:
        return
    given = opts[key]
    try:
        meta = json.loads(given) if isinstance(given, str) else dict(given)
    except (TypeError, ValueError):  # the writer reports metadata it cannot read
        return
    if not isinstance(meta, dict):
        return
    client = C.TILEJSON_ENCODING[encoding]
    if "encoding" in meta and _ARCHIVE_ENCODING.get(meta["encoding"]) != encoding:
        raise _refuse(
            f"metadata encoding '{meta['encoding']}' contradicts the table, whose encoding is '{encoding}'",
            f"leave encoding out of metadata (the archive gets '{client}'), or write a table with that encoding",
        )
    meta["encoding"] = client
    opts[key] = json.dumps(meta)


def _keep_time(opts: Dict[str, Any], block: Optional[Dict[str, Any]]) -> None:
    """Keep the step's ``gbx:time`` in the archive when the caller's ``metadata`` replaces the default one. A ``gbx:time``
    the caller wrote that differs from the step's is refused."""
    key = next((k for k in opts if k.lower() == "metadata"), None)
    if block is None or key is None:
        return
    given = opts[key]
    try:
        meta = json.loads(given) if isinstance(given, str) else dict(given)
    except (TypeError, ValueError):  # the writer reports metadata it cannot read
        return
    if not isinstance(meta, dict):
        return
    if "gbx:time" in meta and meta["gbx:time"] != block:
        raise _refuse(
            f"metadata gbx:time {meta['gbx:time']!r} contradicts the exported step {block!r}",
            "leave gbx:time out of metadata (the archive gets the step's), or export the step it names",
        )
    meta["gbx:time"] = block
    opts[key] = json.dumps(meta)


def to_pmtiles(
    spark, table: str, path: str, *, time: Any = None, tileset: Any = None, **options
) -> str:
    """Write one slice of the tile table ``table`` as a single PMTiles archive; returns the archive file path."""
    from pyspark.sql import functions as F

    _check_table_name(table)
    info = C.read_properties(table_properties(spark, table), tileset)
    conds, sel = _slice_filter(spark, table, info, time, tileset)

    opts: Dict[str, Any] = {}
    if info["tile_type"] is not None:
        opts["tileType"] = info["tile_type"]
    if info["tile_compression"] is not None:
        opts["tileCompression"] = info["tile_compression"]
    frame = spark.table(table)
    for cond in conds:
        frame = frame.where(cond)
    # a time or tileset slice has its own zoom range and bounds: one aggregate over the slice's rows
    bkey = next((k for k in options if k.lower() == "bounds"), None)
    override = C.check_bounds(options.pop(bkey)) if bkey is not None else None
    if override is None and not conds and info.get("bounds_override"):
        override = C.check_bounds(
            info["bounds_override"]
        )  # the whole table, as the caller boxed it when they wrote it
    if override is not None:
        opts["bounds"] = json.dumps(list(override))
    extent = _extent(_per_zoom(frame)) if conds else None
    meta = _default_metadata(info, extent)
    if sel is not None and sel.kind is not None:
        meta["gbx:time"] = _steps.gbx_time(sel.values[0], sel.kind, info)
    if override is not None:
        meta["bounds"] = list(override)
        meta["center"] = [
            (override[0] + override[2]) / 2,
            (override[1] + override[3]) / 2,
            info["minzoom"],
        ]
    if meta:
        opts["metadata"] = json.dumps(meta)
    by_lower = {k.lower(): k for k in opts}
    for key, value in options.items():
        opts.pop(by_lower.get(key.lower(), key), None)
        opts[key] = value
    lowered = {k.lower(): v for k, v in opts.items()}
    if str(lowered.get("shardzoom", "0")) != "0":
        raise _refuse(
            f"shardZoom={lowered['shardzoom']} writes a folder of shards, not one archive",
            "leave shardZoom unset (gbx_tiles_to_pmtiles always writes one archive)",
        )
    _keep_encoding(opts, info["encoding"])
    _keep_time(
        opts,
        (
            _steps.gbx_time(sel.values[0], sel.kind, info)
            if sel is not None and sel.kind is not None
            else None
        ),
    )
    for key in [k for k in opts if k.lower() == "metadata"]:
        if isinstance(
            opts[key], dict
        ):  # the writer takes the text, whatever the option's case
            opts[key] = json.dumps(opts[key])
    opts = {k: v for k, v in opts.items() if k.lower() != "shardzoom"}
    opts["shardZoom"] = "0"
    out = _target(path, lowered.get("filename"))

    _register_writer(spark)
    frame = frame.orderBy("tile_id").select(
        F.col("z"), F.col("x"), F.col("y"), F.col("tile").alias("bytes")
    )
    writer = frame.write.format("pmtiles_gbx").mode("overwrite")
    for key, value in opts.items():
        writer = writer.option(key, str(value))
    writer.save(path)
    if not os.path.isfile(out):
        raise _refuse(
            "the slice has no tiles, so no archive was written",
            "check the time= / tileset= value against the table's key column",
        )
    return out


def _header_and_metadata(local: str):
    from pmtiles.reader import MmapSource, Reader

    with open(local, "rb") as f:
        reader = Reader(MmapSource(f))
        return reader.header(), reader.metadata()


def _enum_name(value: Any, known: tuple) -> Optional[str]:
    name = getattr(value, "name", str(value)).lower()
    return name if name in known else None


def _key_literals(write_options: Dict[str, Any], time: Any, tileset: Any):
    """The ``(column name, value)`` pairs the archive's rows get as constant key columns; refuses a name without a
    value and a value without a name (an archive holds one slice, so its key values are given, not read).
    """
    out = []
    for label, value in (("tileset", tileset), ("time", time)):
        col = write_options.get(f"{label}_col")
        if col is not None and value is None:
            raise _refuse(
                f"{label}_col='{col}' was given but the archive has no '{col}' values",
                f"pass {label}=<the value of '{col}' for this archive>",
            )
        if col is None and value is not None:
            raise _refuse(
                f"{label}= was given without {label}_col=",
                f"pass {label}_col=<name of the {label} key column> to load the archive as one {label} slice",
            )
        if col is not None:
            out.append((col, value))
    return out


def _archive_encoding(meta: Dict[str, Any], explicit: Optional[str]) -> Optional[str]:
    """The terrain encoding (GeoBrix value) to load an archive with: the archive's, the caller's, or both when they agree.

    The archive says ``mapbox`` or ``terrarium`` (the client values) or ``terrain-rgb``. A caller's value that differs
    from the archive's is refused. A value in the archive that no vocabulary knows is refused unless the caller names the
    encoding.
    """
    raw = meta.get("encoding")
    if raw is None:
        return explicit
    archive = _ARCHIVE_ENCODING.get(raw) if isinstance(raw, str) else None
    if archive is None:
        if explicit is not None:
            return explicit
        raise _refuse(
            f"the archive's metadata has encoding '{raw}', which GeoBrix does not know "
            f"(it knows {', '.join(_ARCHIVE_ENCODING)})",
            "pass encoding='terrain-rgb' or encoding='terrarium' to name the encoding of the tiles",
        )
    if explicit is not None and explicit != archive:
        raise _refuse(
            f"encoding='{explicit}' contradicts the archive, whose metadata says '{raw}' ({archive})",
            f"pass encoding='{archive}' or leave it unset",
        )
    return archive


def from_pmtiles(
    spark,
    path: str,
    table: str,
    *,
    time: Any = None,
    tileset: Any = None,
    **write_options,
) -> str:
    """Load the one PMTiles archive ``path`` into the tile table ``table`` (through ``gbx_tiles_write``)."""
    from pyspark.sql import functions as F

    from databricks.labs.gbx.ds._listing import to_local_path
    from databricks.labs.gbx.tiles.functions import gbx_tiles_write

    _check_table_name(table)
    keys = _key_literals(write_options, time, tileset)
    local = to_local_path(path)
    if os.path.isdir(local):
        raise _refuse(
            f"{path} is a folder, not one PMTiles archive",
            f"pass one archive, for example {local.rstrip('/')}/overview.pmtiles, or read each shard",
        )
    if not os.path.isfile(local):
        raise _refuse(
            f"archive {path} not found",
            "pass the path of one .pmtiles file",
        )
    try:
        header, meta = _header_and_metadata(local)
    except (
        Exception
    ) as exc:  # noqa: BLE001 - the pmtiles library raises several types for a bad or truncated file
        raise _refuse(
            f"{path} is not a PMTiles archive ({type(exc).__name__}: {exc})",
            "pass one .pmtiles file written by a PMTiles writer",
        ) from exc
    encoding = _archive_encoding(meta, write_options.get("encoding"))
    kwargs: Dict[str, Any] = {
        "tile_type": _enum_name(header.get("tile_type"), C.TILE_TYPES),
        "tile_compression": _enum_name(header.get("tile_compression"), C.COMPRESSIONS),
        "metadata": {
            k: v for k, v in meta.items() if k not in _DERIVED and k not in C._OWN_KEYS
        },
    }
    caller_meta = write_options.pop("metadata", None) or {}
    kwargs.update(write_options)
    kwargs["metadata"] = {**kwargs["metadata"], **dict(caller_meta)}
    if encoding is not None:
        kwargs["encoding"] = encoding

    _register_writer(spark)
    frame = (
        spark.read.format("pmtiles_gbx").option("source", "archive").load(path)
    ).select(*[F.lit(v).alias(c) for c, v in keys], "z", "x", "y", "bytes")
    return gbx_tiles_write(frame, table, **kwargs)


def slice_tilejson(
    spark, table: str, tiles_url, tileset: Any = None, time: Any = None
) -> Dict[str, Any]:
    """The TileJSON of a table, or of one tileset or time slice of it.

    The zoom range, bounds and centre of a slice are worked out over its own tiles, as :func:`to_pmtiles` works out its archive's,
    so a tileset that covers little is not framed by the table's others. With neither argument it is the table's own, from its
    properties (the box of every tileset together, or the ``bounds=`` the table was given).
    """
    props = table_properties(spark, table)
    doc = C.tilejson(props, tiles_url, tileset)
    if tileset is None and time is None:
        return doc
    info = C.read_properties(props)
    for arg, label, col in (
        (tileset, "tileset", info["tileset_col"]),
        (time, "time", info["time_col"]),
    ):
        if arg is not None and col is None:
            raise _refuse(
                f"{label}= was given but the table has no {label} column",
                f"leave {label} unset",
            )
    conds = []
    sel = None
    from pyspark.sql import functions as F

    if tileset is not None:
        conds.append(F.col(_q(info["tileset_col"])) == F.lit(tileset))
    if time is not None:
        sel = _steps.selection(spark, table, info, time)
        if sel.series:
            raise _refuse(
                f"time={time!r} selects a series, and this TileJSON describes one slice",
                "pass one value of the time column",
            )
        conds.append(sel.filter)
    frame = spark.table(table)
    for cond in conds:
        frame = frame.where(cond)
    extent = _extent(_per_zoom(frame))
    if extent is None:
        raise _refuse(
            "the slice has no tiles",
            "check the time= / tileset= value against the table's key column",
        )
    doc["minzoom"], doc["maxzoom"] = extent["minzoom"], extent["maxzoom"]
    doc["bounds"] = [float(b) for b in extent["bounds"]]
    doc["center"] = list(extent["center"])
    if sel is not None and sel.kind is not None:
        doc["gbx:time"] = _steps.gbx_time(sel.values[0], sel.kind, info)
    return doc
