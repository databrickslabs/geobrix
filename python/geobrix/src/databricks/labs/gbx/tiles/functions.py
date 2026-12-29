"""Tile-table Python API.

Thin wrappers around the SQL functions that key a tile table on the PMTiles tile id:

  * ``tile_id(z, x, y)`` is the PMTiles tile id of an XYZ tile, a BIGINT.
  * ``tile_zxy(tile_id)`` is the struct ``z, x, y`` of a tile id.

Each registers its SQL function in the session on first use::

    from databricks.labs.gbx.tiles import functions as tx
    df.select(tx.tile_id("z", "x", "y").alias("tile_id"))

Both give NULL for a NULL or out-of-range argument, and stay exact for ids past 2**53.
"""

# Before the pyspark imports: one clear error when PySpark is missing.
from databricks.labs.gbx import _pyspark  # noqa: F401

# isort: split

from typing import Any, Dict, Mapping, Optional, Sequence, Union  # noqa: F401

from pyspark.sql import Column, DataFrame, SparkSession  # noqa: F401
from pyspark.sql import functions as f

from databricks.labs.gbx import _api  # noqa: F401

ColLike = Union[Column, str, bool, int, float, bytes]


def _col(x: ColLike) -> Union[Column, str]:
    """Auto-wrap bool/int/float/bytes scalars via f.lit(); pass strings and Columns through.

    Strings stay as strings so pyspark's call_function treats them as column
    references. Use f.lit("...") for string literals.
    """
    if isinstance(x, Column) or isinstance(x, str):
        return x
    return f.lit(x)


def __getattr__(name):
    """``register`` was removed: SQL functions register through the manager."""
    if name == "register":
        raise AttributeError(
            f"{__name__}.register was removed in 0.6.0: SQL functions register through the manager. "
            "Fix: databricks.labs.gbx.register(spark)"
        )
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def gbx_tiles_write(
    df: DataFrame,
    table: str,
    *,
    mode: str = "overwrite",
    time_col: Optional[str] = None,
    tile_type: Optional[str] = None,
    tile_compression: Optional[str] = None,
    metadata: Optional[Mapping[str, Any]] = None,
    tileset_col: Optional[str] = None,
    payload_col: Optional[str] = None,
    encoding: Optional[str] = None,
    bounds: Optional[Sequence[float]] = None,
    period: Optional[str] = None,
) -> str:
    """Write a frame of ``z, x, y`` and tile bytes to a Delta tile table; returns ``table``.

    The table has the columns ``[tileset] [time] tile_id, z, x, y, tile``, is clustered on the key columns, and carries
    its description in ``gbx.tiles.*`` table properties (read them back with :func:`gbx_tiles_tilejson`; for elevation
    tiles that includes the ``encoding`` a map client needs).

    Args:
        df: Frame with integral ``z``, ``x``, ``y`` columns and one BINARY payload column (``tile``, ``bytes``,
            ``data`` or ``payload``, or ``payload_col``), as ``gbx_rst_xyzpyramid`` and ``gbx_st_asmvt_pyramid`` return.
        table: Target table name, one to three parts (``catalog.schema.table``). Quote a part with backticks when it
            has a hyphen or another special character (```my-catalog`.sales.tiles``).
        mode: ``overwrite`` replaces the table (refused when it exists and is not a tile table); ``append`` adds tiles
            and refuses a key that already exists; ``merge`` replaces tiles with the same key and adds the rest.
        time_col: Optional column that is part of the tile key (one slice per value, for example a date).
        tile_type: ``mvt``, ``png``, ``jpeg``, ``webp`` or ``avif``; sniffed from the payloads when unset.
        tile_compression: ``none``, ``gzip``, ``brotli`` or ``zstd``; detected from the payloads when unset.
        metadata: Extra TileJSON-style metadata (``name``, ``description``, ``attribution``, ``vector_layers``). With
            ``tileset_col`` it is kept per tileset (``gbx.tiles.ts.<tileset>.<key>``) for each tileset in the frame; the other
            tilesets keep theirs. A write that meets another writer's commit on the table is run again.
        tileset_col: Optional column that is part of the tile key (one tile set per value).
        payload_col: The BINARY column that holds the tile bytes, when it is not named as above.
        encoding: ``terrain-rgb`` or ``terrarium`` for a table of elevation tiles (as ``gbx_rst_terrainpyramid`` returns),
            else unset. It is stored as the ``gbx.tiles.encoding`` property, shown in the TileJSON as ``mapbox`` or
            ``terrarium`` and carried into PMTiles archives. Only PNG and WebP tiles take it, and ``metadata`` may not
            hold an ``encoding`` key. ``append`` and ``merge`` refuse an encoding that differs from the table's (none
            differs from any); ``overwrite`` replaces it, or removes it when unset.
        bounds: ``(west, south, east, north)`` in degrees for the ``gbx.tiles.bounds`` property and the centre, in place of
            the bounds worked out from the tiles. Those are the tiles no finer tile covers: for a pyramid whose zooms cover
            the same data, the top zoom's box; where a coarse zoom reaches ground the finer ones do not, that ground as well.
            ``append`` and ``merge`` work the bounds out again over the whole table, so pass ``bounds`` on each of them to keep it.
        period: The ISO 8601 duration of one step (``PT1H``, ``P1D``, ``P1M``) of a DATE, TIMESTAMP or TIMESTAMP_NTZ
            ``time_col``; every value must sit on it. Unset, it is inferred on each write (none for an irregular series).

    The frame is evaluated once, into a scratch table next to the target that is dropped when the call ends (a stage
    a killed job left behind is dropped by the next write after 24 hours). Duplicate tiles of one key are merged for MVT
    (an undecodable payload refuses the write) and refused for raster tiles. The contract columns are NOT NULL; ``z``,
    ``x`` and ``y`` beyond the INT range count as out of range.

    ``overwrite`` of an existing tile table with the same key columns replaces its rows in one commit, so readers never
    see an empty table and a failed write leaves the old rows; a failure between that commit and the property update
    leaves the previous zoom range and bounds until the next write. For a new table or a change of key columns, readers
    see an empty table until the INSERT commits and a failed INSERT leaves it empty (recover with
    ``RESTORE TABLE t TO VERSION AS OF n``). After ``append`` or ``merge`` the zoom range and bounds are refreshed in a
    second commit; a failure between the two leaves them stale until the next write. On a table with per-step overview
    records (``<table>__gbx_state``, see :func:`gbx_tiles_build_overviews`), ``append`` and ``merge`` first clear the
    record of a step they write at a zoom coarser than the one its overviews were built from (a refused write puts it
    back), and ``overwrite`` clears them all.
    """
    from databricks.labs.gbx.tiles import _write
    from databricks.labs.gbx.tiles._contract import WriteOptions

    opts = WriteOptions(
        mode=mode,
        time_col=time_col,
        tile_type=tile_type,
        tile_compression=tile_compression,
        metadata=dict(metadata or {}),
        tileset_col=tileset_col,
        payload_col=payload_col,
        encoding=encoding,
        bounds=tuple(bounds) if bounds is not None else None,
        period=period,
    )
    return _write.write(df, table, opts)


def gbx_tiles_set_metadata(
    spark: SparkSession,
    table: str,
    metadata: Optional[Mapping[str, Any]],
    *,
    tileset: Any = None,
) -> str:
    """Replace the metadata of a tile table, or of one tileset of it, with no tile written; returns ``table``.

    Use it to correct a name, a description, an attribution or a legend without rendering the tiles again. The zoom
    range, bounds and centre stay as they are.

    Args:
        spark: The session.
        table: A table written by :func:`gbx_tiles_write`.
        metadata: The new metadata, as for :func:`gbx_tiles_write`. It replaces the old: a key it leaves out is removed.
            ``None`` or ``{}`` removes all of it.
        tileset: The value of the tileset column, for that tileset's metadata (``gbx.tiles.ts.<tileset>.<key>``); the
            table must hold tiles of it. Without it, the table-wide ``gbx.tiles.<key>`` metadata.

    Once every tileset of the table has metadata of its own, the table-wide metadata keys are removed: no tileset reads
    them. Until then a tileset with no keys of its own reads the table-wide ones, so clearing a tileset (``None`` or ``{}``)
    on such a table leaves it showing those. A change that meets another writer's commit on the table is run again.
    """
    from databricks.labs.gbx.tiles import _write

    return _write.set_metadata(spark, table, metadata, tileset)


def gbx_tiles_tilejson(
    spark: SparkSession,
    table: str,
    *,
    tiles_url: Union[str, Sequence[str], None] = None,
    tileset: Any = None,
    time: Any = None,
) -> Dict[str, Any]:
    """The TileJSON 3.0.0 document of a tile table, read from its ``gbx.tiles.*`` properties.

    Args:
        spark: The session.
        table: A table written by :func:`gbx_tiles_write`.
        tiles_url: The tile URL template (``https://host/{z}/{x}/{y}.png``) to put in ``tiles``. With a series ``time``
            it must hold ``{time}`` where the step token goes (``https://host/msl/{time}/{z}/{x}/{y}.png``); a list of
            templates is kept as the ``tiles`` list.
        tileset: The value of the tileset column, for the TileJSON of that tileset alone: its zoom range, bounds and centre are
            worked out over its own tiles, and its metadata is the tileset's own, as :func:`gbx_tiles_to_pmtiles` works out its
            archive's. Without it the document is the table's, whose ``bounds`` frame every tileset together and whose
            metadata is the table-wide keys alone, never one tileset's.
        time: The value of the time column, for one slice of a time-keyed table, as ``tileset``. For a DATE, TIMESTAMP
            or TIMESTAMP_NTZ column the document carries the step as ``gbx:time`` (``value``, ``token``, ``period``).
            A series form (a list, a ``(start, end)`` range with ``None`` for an open end, ``"all"`` or ``"latest"``)
            gives the root document of a series: ``tiles`` is ``tiles_url``, the zoom range and bounds cover the
            selected steps, and a ``time`` block lists their ``values``, ``tokens``, ``default`` (the latest), ``period``,
            ``unit`` and ``zone``. No file is read or written. A list or range on a time column that is not DATE,
            TIMESTAMP or TIMESTAMP_NTZ is refused with a Fix.

    A table of elevation tiles adds ``"encoding": "mapbox"`` (Terrain-RGB) or ``"terrarium"``, the values of the
    ``raster-dem`` source in MapLibre and Mapbox; any other table has no ``encoding`` key.
    """
    from databricks.labs.gbx.tiles import _pmtiles

    return _pmtiles.slice_tilejson(spark, table, tiles_url, tileset, time)


def gbx_tiles_build_overviews(
    spark: SparkSession,
    source: Union[str, DataFrame],
    min_z: int,
    *,
    from_z: Optional[int] = None,
    resampling: str = "average",
    encoding: Optional[str] = None,
    nodata_height: float = 0.0,
    background: Optional[str] = None,
    replace: bool = False,
    time: Any = "all",
) -> Union[str, DataFrame]:
    """Build the coarser zoom levels of a raster tile pyramid from their child tiles, down to ``min_z``.

    Each parent tile is built from its four children with ``gbx_rst_tileparent_agg``, so the source is read once, at the
    finest zoom. Not the internal overviews of a GeoTIFF: these are zoom levels of web tiles.

    Args:
        spark: The session.
        source: A tile table written by :func:`gbx_tiles_write` (the levels are merged into it; returns the table name),
            or a frame of ``z, x, y`` and ``bytes`` (or ``tile``) whose other columns are group keys (returns the frame's
            rows at ``from_z`` and above plus the new levels, lazily, in one pass; nothing is kept until it is written).
            A ``tile_id`` column (``spark.table`` of a tile table) is no key: every output row gets its tile's id.
        min_z: The coarsest zoom to build.
        from_z: The zoom the build starts from; default the finest zoom of the source (for a frame, one pass over it).
        resampling: ``average`` (alpha-weighted for imagery), ``nearest`` or ``mode`` (categorical imagery).
        encoding: ``terrain-rgb`` or ``terrarium`` for a frame of terrain tiles; a table's own encoding is used.
        nodata_height: The height of a missing quadrant of a terrain tile.
        background: A ``#rrggbb`` colour for a missing quadrant; default transparent (PNG, WebP) or black (JPEG).
        replace: Rebuild every level below ``from_z``, deleting what is there. On a table keyed by a DATE, TIMESTAMP or
            TIMESTAMP_NTZ column, only the levels of the steps ``time`` selects are deleted and rebuilt; the other steps
            keep theirs. A selected step whose leaf tiles are gone loses the levels its record names, a tile written
            inside them since included (under a ``gbx.tiles.overviews`` record from an earlier build, which says nothing
            per step, every level below ``from_z`` of such a step).
        time: The steps to build on a table keyed by a DATE, TIMESTAMP or TIMESTAMP_NTZ column: one value, a list, a
            ``(start, end)`` range, ``"latest"`` or ``"all"`` (default). Steps already built and unchanged are skipped; the
            state of each step is kept in the table ``<table>__gbx_state``. A table with no time column, or a time column
            that is not a DATE or a timestamp, takes no ``time`` and keeps its one record in ``gbx.tiles.overviews``.

    For a table, a level built from more than 20,000 tiles gets its own write; from the first level built from 20,000 or
    fewer, every level down to ``min_z`` shares one write. A table records its settings in the ``gbx.tiles.overviews`` property. A second call with the same settings continues
    from the coarsest level built (after a failure, or with a lower ``min_z``); other settings, or levels the build did not
    write, are refused unless ``replace=True``. The record keeps a count and a hash of the tiles at ``from_z``: after
    tiles there are added or changed, a second call is refused, and ``replace=True`` rebuilds the levels from them. The
    table's bounds stay those of the finest coverage.

    On a table keyed by a time column, the record of the table's overviews is one record for each (tileset, step) in the
    sidecar table ``<table>__gbx_state`` (created by the first build; drop it with the table). A scheduled job builds the
    steps with no record; a step whose leaf tiles changed since its overviews were built is refused unless ``replace=True``
    (with ``time=`` that step). A table with a ``gbx.tiles.overviews`` record from an earlier build is converted once to
    step records, with nothing rebuilt, when its leaf tiles are unchanged apart from steps added since (those have no
    record and are built); if its leaves changed, only ``replace=True`` with ``time="all"`` rebuilds it. Writing a table
    with ``mode="overwrite"`` clears its step records. ``append`` and ``merge`` keep a step's record when they write at or
    above the zoom it was built from (the leaf fingerprint then decides: the same tiles are skipped, other tiles refused
    as changed), and clear it when they write a coarser zoom, so the step builds as new. A step the call selects whose leaf tiles were deleted loses the overview levels
    its record names, and the record (with or without ``replace``; overviews of deleted leaves are stale), and the call
    logs that it did. That applies only to a step whose record says it was built from a zoom finer than every tile it
    now holds: a step or tileset whose tiles are all coarser than ``from_z`` with no such record is a source, and is
    left alone.
    """
    from databricks.labs.gbx.tiles import _overviews

    s = _overviews._settings(resampling, encoding, nodata_height, background)
    if isinstance(source, str):
        return _overviews.build_table(spark, source, min_z, from_z, s, replace, time)
    if replace:
        raise ValueError(
            f"{_overviews.FN}: replace applies to a tile table. Fix: leave replace unset for a frame"
        )
    if not (isinstance(time, str) and time == "all"):
        raise ValueError(
            f"{_overviews.FN}: time selects the steps of a tile table. Fix: leave time unset for a frame"
        )
    return _overviews.build_frame(source, min_z, from_z, s)


def gbx_tiles_to_pmtiles(
    spark: SparkSession,
    table: str,
    path: str,
    *,
    time: Any = None,
    tileset: Any = None,
    **options: Any,
) -> str:
    """Write one slice of a tile table as a single PMTiles archive; returns the archive file path. With a series form of
    ``time``, write a PMTiles series instead, in one write job (never one job per step); returns the series root ``path``.

    Any PMTiles reader (MapLibre through the ``pmtiles://`` protocol, ``pmtiles show``) can then use the archive.

    Args:
        spark: The session.
        table: A table written by :func:`gbx_tiles_write`.
        path: Where to write: a ``.pmtiles`` file (``/Volumes/c/s/v/roads.pmtiles``), a directory (the archive is named
            after it, or after ``fileName``) or a stem (``.pmtiles`` is appended).
        time: The value of the time column to export; required when the table has one (an archive holds one slice). For a
            DATE, TIMESTAMP or TIMESTAMP_NTZ column the archive's metadata carries the step as ``gbx:time``
            (``value``, ``token``, ``period``). A series form (a list, a range, ``"all"``, ``"latest"``) is not an
            archive's slice. A series form is a list of steps, a ``(start, end)`` range (``None`` for an open end), ``"all"``
            or ``"latest"``: it writes ``path/{token}.pmtiles`` per step and ``path/series.json`` (a TileJSON-style root with
            a ``time`` block), all steps in ONE write job, never one job per step (a ``distinct`` on the time column runs first). ``mode`` is ``overwrite`` (default) or
            ``append``: an append adds the selected steps to the root and rebuilds it from the complete steps on disk.
        tileset: The value of the tileset column to export; required when the table has one. A series export takes ONE
            tileset (a list is refused with a Fix).
        **options: ``pmtiles_gbx`` writer options (``fileName``, ``tileType``, ``tileCompression``, ``bounds``, ``metadata`` as a
            JSON string or a dict). They win over the defaults read from the table: its tile type, compression and
            metadata (name, description, attribution, ``vector_layers``, zoom range, bounds, centre, and the ``encoding``
            of an elevation table, as ``mapbox`` or ``terrarium``). A
            ``metadata`` option replaces the default metadata but keeps the table's ``encoding``, and one that names another
            encoding is refused. ``bounds`` is ``(west, south, east, north)`` in degrees for the header and the metadata, in
            place of the box of the finest coverage (the tiles no finer tile covers). ``shardZoom`` is always 0: one archive.
            A series export takes ``mode``, ``retain``, ``catalog``, ``timeFormat``, ``metadata`` and ``period`` only.
            ``retain`` keeps the steps within that window of the latest (a count of steps such as ``24``, or an ISO 8601
            duration such as ``"PT72H"``; ``"all"`` clears a recorded window) and deletes the rest after the root is
            rewritten; ``catalog="stac"`` also writes ``collection.json`` and ``items.json`` (one item per step);
            ``timeFormat`` is a strftime pattern for the step token in place of the default (it must keep every step
            apart); ``metadata`` (a dict or JSON) is merged over the table's, and every step keeps its own ``gbx:time``;
            ``period`` is the step the values sit on. It defaults to the period the table was declared with.
            An inferred period is never held against the values; the root works one out over its steps.

    Tiles are written in tile-id order. The archive is written on the driver's file system (a UC Volume is FUSE-mounted
    on a cluster), so ``path`` must be a local or ``/Volumes`` path.
    """
    from databricks.labs.gbx.tiles import _pmtiles

    return _pmtiles.to_pmtiles(
        spark, table, path, time=time, tileset=tileset, **options
    )


def gbx_tiles_to_folder(
    spark: SparkSession,
    table: str,
    path: str,
    *,
    time: Any = None,
    tileset: Any = None,
    **options: Any,
) -> str:
    """Write one slice of a tile table as a ``{z}/{x}/{y}.{ext}`` folder; returns ``path``. With a series form of
    ``time``, write a folder series instead, in one write job (never one job per step): ``path/{token}/{z}/{x}/{y}.{ext}`` per step (each a folder
    with its own ``tilejson.json``) and ``path/tilejson.json`` (the root, with a ``time`` block).

    Any static file host or XYZ client (MapLibre, Leaflet, QGIS) can then use the folder.

    Args:
        spark: The session.
        table: A table written by :func:`gbx_tiles_write`.
        path: The folder to write: a UC Volume path (``/Volumes/c/s/v/roads``), empty or new, or one this writer made.
        time: The value of the time column to export; required when the table has one (a folder holds one slice). For a
            DATE, TIMESTAMP or TIMESTAMP_NTZ column the marker and the catalog carry the step as ``gbx:time``. A series
            form is a list of steps, a ``(start, end)`` range (``None`` for an open end), ``"all"`` or ``"latest"``.
        tileset: The value of the tileset column to export; required when the table has one. A series export takes ONE
            tileset.
        **options: ``mode`` (``append``, the default, or ``overwrite``; a folder with other files in it is refused in
            both), and the ``xyz_gbx`` writer options ``scheme`` (``xyz`` or ``tms``), ``tileCompression`` (``none`` or
            ``gzip``; MVT only) and ``catalog`` (``none``, ``tilejson`` or ``metadata``). A gzip MVT table writes its
            tiles gzipped once. A series export also takes ``retain``, ``timeFormat``, ``metadata`` and ``period``, as
            :func:`gbx_tiles_to_pmtiles` does. Its ``catalog`` is ``none`` or ``stac``. A folder names each step from
            its period, so a series with irregular steps needs ``period=``. A regular series takes the table's.
            Use PMTiles for a rolling window: ``retain`` deletes a folder step file by file.

    The marker file ``.gbx-xyz.json`` is written before the first tile (``"status": "writing"``) and completed after the last
    (``"status": "complete"``), so a folder that holds the first is a write that did not finish. The folder is
    written from the executors, so ``path`` must be a ``/Volumes`` path (or any path every node sees).
    """
    from databricks.labs.gbx.tiles import _folder

    return _folder.to_folder(spark, table, path, time=time, tileset=tileset, **options)


def gbx_tiles_from_pmtiles(
    spark: SparkSession,
    path: str,
    table: str,
    *,
    time: Any = None,
    tileset: Any = None,
    **write_options: Any,
) -> str:
    """Load one PMTiles archive into a tile table through :func:`gbx_tiles_write`; returns ``table``.

    Args:
        spark: The session.
        path: One ``.pmtiles`` file (a folder is refused: pass one archive, for example ``<folder>/overview.pmtiles``,
            or read each shard).
        table: Target table name, as for :func:`gbx_tiles_write`.
        time: The value of the time key for this archive (an archive is one slice); give it with ``time_col=`` to load
            the archive into a time-keyed table, as :func:`gbx_tiles_to_pmtiles` exports one.
        tileset: The value of the tileset key for this archive; give it with ``tileset_col=``.
        **write_options: Keyword arguments of :func:`gbx_tiles_write` (``mode``, ``time_col``, ``tileset_col``,
            ``tile_type``, ``tile_compression``, ``metadata``, ``encoding``, ...). They win over what the archive says
            (except ``encoding``, which is refused when it differs from the archive's); a ``metadata`` dict is merged
            over the archive's. ``time_col`` needs ``time=`` and ``tileset_col`` needs ``tileset=``.

    To fill a time-keyed table from several archives, call this once per archive with ``mode="merge"`` (or
    ``"append"``) and that archive's ``time=``.

    The archive's header gives the tile type and compression, and its metadata JSON (name, description, attribution,
    ``vector_layers``, ...) becomes the table's metadata. The zoom range and bounds are recomputed from the tiles.
    Non-string archive metadata values other than ``vector_layers`` are stored as text (their JSON), and an archive key
    the contract owns (for example ``version``) is not carried over. The archive's ``encoding`` becomes the table's
    (``terrain-rgb`` or ``terrarium``): an archive says ``mapbox`` or ``terrarium``, as the TileJSON does, and
    ``terrain-rgb`` is read too. An ``encoding=`` that disagrees with the archive is refused, and one given on one side
    only is used. An archive encoding that is none of these is refused unless ``encoding=`` is given.
    """
    from databricks.labs.gbx.tiles import _pmtiles

    return _pmtiles.from_pmtiles(
        spark, path, table, time=time, tileset=tileset, **write_options
    )


# BEGIN GENERATED by gbx:manifest:gen: edit manifest/functions.json, then run the generator


def tile_id(
    z: ColLike,
    x: ColLike,
    y: ColLike,
) -> Column:
    """Return the PMTiles tile id of an XYZ tile.

    Args:
        z: Zoom level, 0 to 31.
        x: Tile column, 0 to 2^z - 1 (XYZ, from the west).
        y: Tile row, 0 to 2^z - 1 (XYZ, from the north).

    Returns:
        The tile id, or NULL when an argument is NULL or out of range.

    SQL: ``gbx_tile_id(z, x, y)``
    """
    return _api.call(
        "gbx_tile_id",
        z,
        x,
        y,
    )


def tile_zxy(
    tile_id: ColLike,
) -> Column:
    """Return the zoom, column and row of a PMTiles tile id.

    Args:
        tile_id: A PMTiles tile id.

    Returns:
        A struct of z, x and y, or NULL when the id is NULL or out of range.

    SQL: ``gbx_tile_zxy(tile_id)``
    """
    return _api.call(
        "gbx_tile_zxy",
        tile_id,
    )


def tiles_time_token(
    value: ColLike,
    period: ColLike,
    zone: ColLike = None,
) -> Column:
    """Return the path token of a time step, as the tile series writers name its archive or folder.

    Args:
        value: The step's time as a wall clock. For a TIMESTAMP column, pass
            `timestampadd(MICROSECOND, unix_micros(t), TIMESTAMP_NTZ'1970-01-01 00:00:00')`,
            the UTC wall clock of the instant in any session time zone. Pass a DATE or
            TIMESTAMP_NTZ column as it is. A TIMESTAMP passed directly is cast to a wall
            clock in the time zone fixed when the function was created. That is at
            `register`, and for the Unity Catalog function at install. Spark keeps the
            creating session's SQL config on a SQL function. For the zone at the call, write
            `CAST(t AS TIMESTAMP_NTZ)` at the call site.
        period: The series period (ISO 8601, `PT1H`, `P1D`, `P1M`) or its unit word
            (`hour`, the root's `time.unit`).
        zone: `UTC` (the token ends in `Z` at hour and finer) or `local` (TIMESTAMP_NTZ
            and DATE series), as the root's `time.zone`. SQL default: ``'UTC'``.

    Returns:
        The token (`20260601T12Z`, `202606`, `2026`), or NULL when `value` or `period`
        is NULL.

    SQL: ``gbx_tiles_time_token(value, period, [zone])``
    """
    return _api.call(
        "gbx_tiles_time_token",
        value,
        period,
        zone,
    )


# END GENERATED
