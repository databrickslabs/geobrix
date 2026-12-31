"""Tile table <-> PMTiles archive: ``gbx_tiles_to_pmtiles`` and ``gbx_tiles_from_pmtiles``.

``to_pmtiles`` sorts one slice of a tile table by ``tile_id`` and hands it to the ``pmtiles_gbx`` writer in single-archive
mode (``shardZoom=0``); ``from_pmtiles`` reads an archive with the ``pmtiles_gbx`` archive reader and writes it through
``gbx_tiles_write``, so every check and the stage of that write apply. Neither uses ``sparkContext``, ``.rdd``, the JVM
gateway, a cache or a session conf, so both run on classic compute, Spark Connect and Serverless.
"""

from __future__ import annotations

import json
import os
from typing import Any, Dict, List, Optional

from databricks.labs.gbx.tiles import _contract as C
from databricks.labs.gbx.tiles import _steps
from databricks.labs.gbx.tiles import _time as T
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
    ``time=`` (None when the table has no time column); a series form is the caller's to export (``sel.series``), its
    filter None for ``"all"``.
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
            sel = _steps.selection(spark, table, info, arg, tuple(conds))
            conds.append(sel.filter)
        else:
            if isinstance(arg, (list, tuple, set, frozenset)):
                raise _refuse(
                    f"tileset={arg!r} names several tilesets, and an export takes one",
                    "pass one tileset value (with any time form), and export each tileset to its own path",
                )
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


_SERIES_OPTIONS = {"mode", "retain", "catalog", "timeformat", "metadata", "period"}
_FOLDER_SERIES_OPTIONS = {"scheme", "tilecompression"}


def _series_fan_out(spark, n_steps: int) -> int:
    """How many partitions the frame of a series export is cut into: one for each step up to ``C.spread_cap``."""
    return max(1, min(n_steps, C.spread_cap(spark)))


def _declared_period(info: Dict[str, Any]) -> Optional[str]:
    """The period the table was DECLARED with, else None: an inferred period is a fact about the values and is never
    handed to a writer, which would hold every value to it."""
    return (
        info.get("time_period")
        if info.get("time_period_source") == "declared"
        else None
    )


def _user_metadata(given: Any) -> Dict[str, Any]:
    try:
        meta = json.loads(given) if isinstance(given, str) else dict(given)
    except (TypeError, ValueError) as exc:
        raise _refuse(
            "metadata is not a JSON object or a dict", "pass a dict or a JSON object"
        ) from exc
    if not isinstance(meta, dict):
        raise _refuse(
            "metadata is not a JSON object or a dict", "pass a dict or a JSON object"
        )
    return meta


def _series_frame(
    spark, table: str, info: Dict[str, Any], sel, conds, options, *, layout: str
):
    """``(frame, writer options, mode)`` of a series export: every selected step in one frame (one Spark job).

    The writers get the period only when the table DECLARED it (or the caller passes ``period=``). Otherwise they get the
    table's token unit (``timeUnit``, internal), so a one-step export does not infer a unit from one value, and values
    that sit off an inferred period's unit (month-ends, noon) are not refused.
    """
    from pyspark.sql import functions as F

    allowed = _SERIES_OPTIONS | (
        _FOLDER_SERIES_OPTIONS if layout == "folder" else set()
    )
    unknown = sorted(k for k in options if k.lower() not in allowed)
    if unknown:
        raise _refuse(
            f"option {', '.join(unknown)} does not apply to a series export",
            "pass mode, retain, catalog, timeFormat, metadata or period"
            + (
                " (and scheme, tileCompression for a folder)"
                if layout == "folder"
                else ""
            ),
        )
    lowered = {k.lower(): v for k, v in options.items()}
    mode = str(lowered.pop("mode", "overwrite" if layout == "pmtiles" else "append"))
    meta = _default_metadata(info, None)
    for key in ("bounds", "center", "minzoom", "maxzoom", "gbx:time"):
        meta.pop(key, None)  # the root works these out over its steps
    if "metadata" in lowered and lowered["metadata"] is not None:
        given = _user_metadata(lowered.pop("metadata"))
        if "gbx:time" in given:
            raise _refuse(
                "metadata has gbx:time, and every step of a series gets its own",
                "leave gbx:time out of metadata",
            )
        meta.update(given)
    period = lowered.pop("period", None) or _declared_period(info)
    if layout == "folder" and period is None and sel.period is None:
        raise _refuse(
            "the selected steps are irregular (no period), and a folder series names each step's folder from its period",
            "pass period= the step to cut to (for example PT1H), or export the series with gbx_tiles_to_pmtiles",
        )
    opts: Dict[str, Any] = {"timeCol": info["time_col"], "metadata": json.dumps(meta)}
    opts["stepTotal"] = len(
        sel.values
    )  # internal: the status line of a long export counts toward it
    if period is not None:
        opts["period"] = period
    else:
        opts["timeUnit"] = sel.unit
    if layout == "pmtiles":
        if info["tile_type"] is not None:
            opts["tileType"] = info["tile_type"]
        if info["tile_compression"] is not None:
            opts["tileCompression"] = info["tile_compression"]
    _keep_encoding(opts, info["encoding"])
    for key, out in (
        ("retain", "retain"),
        ("catalog", "catalog"),
        ("timeformat", "timeFormat"),
        ("scheme", "scheme"),
        ("tilecompression", "tileCompression"),
    ):
        if lowered.get(key) is not None:
            opts[out] = lowered[key]
    frame = spark.table(table)
    for cond in conds:
        if cond is not None:
            frame = frame.where(cond)
    frame = frame.select(
        "z", "x", "y", F.col("tile").alias("bytes"), F.col(_q(info["time_col"]))
    )
    if layout == "pmtiles" and len(sel.values) > 1:
        # cut by step: all the tiles of a step are in one task, which folds the repeats of a tile there and writes the
        # step's archive on its own node (stepsWhole), so the steps spread over the cluster and not over the driver's
        # Volume writes. This shuffle is not skipped for a table of many files: the archives need whole steps.
        frame = frame.repartition(
            _series_fan_out(spark, len(sel.values)), F.col(_q(info["time_col"]))
        )
        opts["stepsWhole"] = "true"  # internal
    return frame, opts, mode


#: An overwrite clears the old series first. A Volume deletes about 27 files a second on one node (8 or 32 threads gave the
#: same, and a rename costs as much as a delete), so a series of thousands of steps would clear for minutes before its first
#: archive. From this many old steps the clear is a Spark job: each task removes a share, on its own node.
#: A pool of 16 removes in each task did not help: 8,761 steps cleared in 2 min 14 s (128 tasks), inside the 85 s to 2.7 min
#: of one remove at a time. A Volume answers a directory of thousands of entries at its own rate, whatever is in flight.
_PARALLEL_CLEAR_MIN = 1000


def _old_steps(root: str, layout: str):
    """The step entries an overwrite of the series at ``root`` clears (``S.clear_plan``: the steps the record names and
    old orphans), or [] when ``root`` is no series root (the writer refuses that)."""
    from databricks.labs.gbx.tiles import _series as S

    try:
        if not os.path.isfile(os.path.join(root, S.MARKER)):
            return []
        return S.clear_plan(root)[0]
    except OSError:
        return []


def _clear_old_steps(
    spark, path: str, layout: str, opts: Dict[str, Any], kind: str
) -> Optional[str]:
    """Clear the series an overwrite replaces, on the cluster, when it has many steps (see ``_PARALLEL_CLEAR_MIN``);
    returns the id of its clear (a file named by it is left in the root; the writer is handed the id), or None when it left the clear
    to the writer (a small series). It removes only what the record named when it looked, plus old orphans
    (``S.clear_root``), so a step another machine publishes meanwhile stays, and it keeps the marker until the writer
    begins, so a kill in between leaves a root a rerun accepts. The options the writer checks first are checked here
    first (``S.check_writer_options``, the function the writers call), so a write it would refuse leaves the old series
    whole. A failure of the cluster job leaves the removal to this process, one file at a time.
    """
    from databricks.labs.gbx.ds._listing import to_local_path
    from databricks.labs.gbx.tiles import _series as S

    root = to_local_path(path).rstrip("/")
    names = _old_steps(root, layout)
    if len(names) < _PARALLEL_CLEAR_MIN:
        return None
    # the writer's own refusals, before a step is removed: a write it would refuse raises here and leaves the series whole
    S.check_writer_options(
        "pmtiles" if layout == "pmtiles" else "folder",
        {k.lower(): v for k, v in opts.items()},
        kind,
    )

    def remove(where: str, planned: List[str]) -> int:
        from databricks.labs.gbx import progress

        with progress.step(
            f"Clearing the {len(planned):,} steps of the old series", beat=30
        ) as st:
            try:
                parts = max(1, min(C.spread_cap(spark), len(planned) // 50))

                def work(batches):
                    import pyarrow as pa

                    from databricks.labs.gbx.tiles import _series as WS

                    # one remove after another in a task: a pool of 16 in each task gave no gain on a Volume (it answers a
                    # directory of thousands of entries at about the same rate whatever the number of calls in flight)
                    for batch in batches:
                        yield pa.RecordBatch.from_pydict(
                            {
                                "gone": [
                                    WS._remove_entries(
                                        where, batch.column(0).to_pylist()
                                    )
                                ]
                            }
                        )

                frame = spark.createDataFrame([(n,) for n in planned], "name string")
                rows = frame.repartition(parts).mapInArrow(work, "gone long").collect()
                gone = sum(r["gone"] for r in rows)
            except Exception:  # noqa: BLE001 - this process removes them instead
                gone = S._remove_entries(where, planned)
            st.note(f"{gone:,} removed")
            return gone

    return S.clear_root(root, remove, hand_off=True)[1]


def _write_series(
    spark,
    writer_format: str,
    frame,
    opts,
    mode,
    path: str,
    *,
    layout: str = "pmtiles",
    kind: Optional[str] = None,
) -> str:
    """One write of every selected step; returns the series root ``path``."""
    from databricks.labs.gbx import manager

    manager.register_sources(spark, only=[writer_format])
    import uuid

    from databricks.labs.gbx import progress
    from databricks.labs.gbx.ds._listing import to_local_path

    note_id = uuid.uuid4().hex[
        :12
    ]  # names the notes of this write: this call reads only its own (the writer's own id is its own)
    opts = {**opts, "noteId": note_id}
    if mode == "overwrite" and kind is not None:
        cleared = _clear_old_steps(spark, path, layout, opts, kind)
        if cleared is not None:
            opts = {
                **opts,
                "clearedWith": cleared,
            }  # the root holds a file named by this id; any other id is ignored
    writer = frame.write.format(writer_format).mode(mode)
    for key, value in opts.items():
        writer = writer.option(key, str(value))
    writer.save(path)
    progress.say_notes(
        to_local_path(path).rstrip("/"), note_id
    )  # what the publish left for the user (a window that lost)
    return path


def to_pmtiles(
    spark, table: str, path: str, *, time: Any = None, tileset: Any = None, **options
) -> str:
    """Write one slice of the tile table ``table`` as a single PMTiles archive; returns the archive file path.

    A series form of ``time`` (a list, a range, ``"all"``, ``"latest"``) writes a PMTiles series instead, in one Spark job,
    and returns the series root ``path``.
    """
    from pyspark.sql import functions as F

    _check_table_name(table)
    info = C.read_properties(table_properties(spark, table), tileset)
    if info["tile_type"] == "geojson":
        raise _refuse(
            "PMTiles has no GeoJSON tile type, and this table holds GeoJSON tiles",
            "encode MVT for PMTiles (gbx_st_asmvt_pyramid), or write the GeoJSON tiles as a folder (gbx_tiles_to_folder)",
        )
    conds, sel = _slice_filter(spark, table, info, time, tileset)
    if sel is not None and sel.series:
        frame, opts, mode = _series_frame(
            spark, table, info, sel, conds, options, layout="pmtiles"
        )
        return _write_series(
            spark, "pmtiles_gbx", frame, opts, mode, path, kind=sel.kind
        )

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


def series_tilejson(
    spark, table: str, tiles_url, tileset: Any = None, time: Any = None
) -> Dict[str, Any]:
    """The root TileJSON of a series a client reads from ``tiles_url`` (which holds ``{time}``); reads no files, writes none.

    Its ``time`` block is what the series export would write for the same ``time=``.
    """
    if tiles_url is None:
        raise _refuse(
            "a series TileJSON needs tiles_url, with a {time} placeholder where the step token goes",
            "pass tiles_url, for example https://host/msl/{time}/{z}/{x}/{y}.png",
        )
    urls = [tiles_url] if isinstance(tiles_url, str) else list(tiles_url)
    if not urls or not all("{time}" in u for u in urls):
        raise _refuse(
            f"tiles_url {urls[0] if urls else None!r} has no {{time}} placeholder, and a series has one path per step",
            "put {time} where the step token goes, for example https://host/msl/{time}/{z}/{x}/{y}.png",
        )
    props = table_properties(spark, table)
    info = C.read_properties(props, tileset)
    conds, sel = _slice_filter(spark, table, info, time, tileset)
    doc = C.tilejson(props, urls[0], tileset)
    doc["tiles"] = urls
    frame = spark.table(table)
    for cond in conds:
        if cond is not None:
            frame = frame.where(cond)
    extent = _extent(_per_zoom(frame))
    if extent is None:
        raise _refuse(
            "the selected steps have no tiles",
            "check the tileset= value against the table's key column",
        )
    doc["minzoom"], doc["maxzoom"] = extent["minzoom"], extent["maxzoom"]
    doc["bounds"] = [float(b) for b in extent["bounds"]]
    doc["center"] = list(extent["center"])
    block = T.time_block(sel.values, _declared_period(info))
    block["tokens"] = T.tokens(
        sel.values, sel.unit
    )  # the table's unit, as the export names its steps
    block["default"], block["unit"] = block["tokens"][-1], sel.unit
    doc["time"] = block
    return doc


def slice_tilejson(
    spark, table: str, tiles_url, tileset: Any = None, time: Any = None
) -> Dict[str, Any]:
    """The TileJSON of a table, or of one tileset or time slice of it.

    The zoom range, bounds and centre of a slice are worked out over its own tiles, as :func:`to_pmtiles` works out its archive's,
    so a tileset that covers little is not framed by the table's others. With neither argument it is the table's own, from its
    properties (the box of every tileset together, or the ``bounds=`` the table was given).
    """
    props = table_properties(spark, table)
    if time is not None and T.is_series(time):
        info = C.read_properties(props, tileset)
        if info["time_col"] is not None and _steps.column_kind(spark, table, info):
            return series_tilejson(spark, table, tiles_url, tileset, time)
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
