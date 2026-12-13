"""raster_gbx — catch-all pure-Python DataSource V2 raster reader.

1:1 swap-out for the Scala ``gdal`` reader: recursively lists files, splits each
into layout-aware tiles determined by a decoded-memory budget, re-encodes each
tile as GTiff, emits (source, tile) rows matching pyrx._serde.TILE_SCHEMA.
Pure Python (Serverless).

Split strategy (``splitStrategy`` option, default ``none``):
  - ``none``       — no split; one tile per file (default — halo mode).
  - ``auto``       — resolves to ``serverless`` or ``classic`` by env probe.
  - ``serverless`` — 64 MiB decoded budget per tile (opt-in split).
  - ``classic``    — 1 536 MiB decoded budget per tile (opt-in split).

**Halo mode** (recommended for large rasters): prepare a master COG via
``cog_gbx`` writer, then read windows with ``splitStrategy``.
COG creation is a writer concern; the reader always emits plain GTiff tiles.

AOI selection (mutually exclusive, single value or list of values):
  - ``clipPolygons`` — one tile per polygon whose envelope intersects the raster
    (materialized tiles are pre-clipped to the polygon; virtual tiles carry the
    clip as an instruction). Spark options are string-typed, so pass a **single
    WKT/EWKT string** for one polygon, or a **JSON-array string** for a list,
    e.g. ``json.dumps([wkt1, wkt2])`` -> ``'["<wkt1>","<wkt2>"]'`` (auto-detected:
    a value that ``json.loads`` to a list is a list; a bare WKT is one geometry).
    Raw WKB/EWKB bytes are accepted only from programmatic callers passing a
    Python list via the options dict.
  - ``windows`` — one tile per pixel window ``(col,row,w,h)``; partial windows
    clip to the raster extent, fully-outside windows are skipped. Over
    ``.option()`` a single window is a JSON 4-int array ``"[0,0,256,256]"``; a
    list is a JSON array of them ``"[[0,0,256,256],[256,0,256,256]]"``.
  - ``clipCrs`` — CRS for clipPolygons lacking an embedded SRID (precedence:
    embedded EWKB/EWKT SRID → clipCrs → raster CRS).

Power-user override: ``sizeInMB`` (positive integer) overrides the budget in
MiB, bypassing the strategy-derived budget. Implies opt-in split.

Fast path: when a source is a single whole-raster GTiff tile, the original file
bytes are passed through unchanged — pixels are identical (parity-safe) and
~80x cheaper per tile.

One-tile-per-partition architecture: the tile window plan is computed at the
driver in ``partitions()``, and each ``_TilePartition`` covers exactly one
(file, window) pair.  Each ``read()`` call emits exactly ONE row and then
releases all buffers — this eliminates the per-file tile-accumulation that
previously caused Serverless OOM when all N tile bytes for a file were held
concurrently in a single partition task.

Worker-local staging cache: source files that require windowed reads are staged
to worker-local disk once per (worker process, file path) via a module-level
dict.  Tasks for the same file on the same worker reuse the staged copy without
re-copying (no 2.4 TiB re-staging tax).  Staged files are removed at process
exit via ``atexit``.

Limitation: per-band masks/alpha and source colormaps are not yet propagated to
the re-encoded tiles (band data + nodata/dtype/crs/transform are). Sources that
rely on a colormap or per-band mask will differ structurally from the heavy
reader; tracked as a follow-up.
"""

from __future__ import annotations

import json
import logging
import os
import shutil
from typing import Dict, Iterator, Mapping, Optional, Sequence, Tuple

from pyspark.sql.datasource import (
    CaseInsensitiveDict,
    DataSource,
    DataSourceReader,
    InputPartition,
)
from pyspark.sql.types import BinaryType, StringType, StructField, StructType

from databricks.labs.gbx._gdal_policy import (
    carried,
    data_path,
    driver_switch,
    no_network,
    open_bytes,
)
from databricks.labs.gbx.ds import _encode, _listing
from databricks.labs.gbx.pyrx import _env, _serde
from databricks.labs.gbx.pyrx._env import open_raster
from databricks.labs.gbx.pyrx.core import budget
from databricks.labs.gbx.pyrx.core.local_temp import (
    StageCache,
    copy_source_with_sidecars,
    new_local_temp_dir,
    retried_raster_source_signature,
)

logger = logging.getLogger(__name__)

# Spark BinaryType cells are bounded by the JVM 2 GiB array limit; a single
# whole-image tile larger than this cannot be materialized and would otherwise
# fail deep in the writer with an opaque error. Guard the no-split path against
# it (conservative ~1.9 GiB) so users get an actionable "set sizeInMB" message.
_MAX_TILE_BYTES = 1932735283  # ~1.8 GiB

# ---------------------------------------------------------------------------
# Worker-local staging cache (process-global; see local_temp.StageCache)
# ---------------------------------------------------------------------------


# Each source is staged once and shared by every tile task for it on the worker,
# within a bounded cache. The signature takes in the sidecars staged with the file, so an edited .aux.xml or .hdr
# beside an unchanged file is staged again.
_RASTER_STAGE = StageCache(
    "gbx_stage_", copy_source_with_sidecars, retried_raster_source_signature
)


def _is_transient_miss(e: BaseException) -> bool:
    """A file the mount (a Serverless Volume) briefly does not show, not a file that is bad: worth a retry. GDAL words a
    missing file as an IO error with no errno."""
    if isinstance(e, FileNotFoundError):
        return True
    text = str(e)
    return "does not exist in the file system" in text or "No such file" in text


def _whole_file_header(path: str) -> tuple:
    """``(size, crs, width, height, driver, bands, dtype, compression)`` of a whole file read at a worker, with the
    transient-miss retry of every worker read of a Volume (``_listing._retry_transient``): a miss is retried, a bad file
    is not (it would wait out the retries for nothing)."""

    def read():
        try:
            from databricks.labs.gbx.pyrx.core.crs import crs_to_canonical

            size = os.path.getsize(path)
            with open_raster(path) as ds:
                return (
                    size,
                    crs_to_canonical(ds.crs),
                    ds.width,
                    ds.height,
                    ds.driver,
                    ds.count,
                    ds.dtypes[0],
                    str(ds.profile.get("compress") or "DEFLATE").upper(),
                ), None
        except OSError as e:
            if _is_transient_miss(e):
                raise
            return None, e

    header, error = _listing._retry_transient(read)
    if error is not None:
        raise error
    return header


def _numpy_itemsize(dtype: str) -> int:
    import numpy as np

    try:
        return np.dtype(dtype).itemsize
    except TypeError:
        return 1


def _estimate_tile_bytes(
    width: int, height: int, count: int, dtype, file_size: int
) -> int:
    """Conservative encoded-size estimate for a single whole-image tile.

    Uses the larger of the raw pixel-array size (width*height*bands*itemsize) and
    the on-disk encoded size, so neither a highly compressed source nor an
    expanded re-encode slips past the cell-limit guard.
    """
    raw = width * height * max(count, 1) * _numpy_itemsize(str(dtype))
    return max(raw, file_size)


def reader_schema() -> StructType:
    """(source, tile) — tile from the single-source TILE_SCHEMA."""
    return StructType(
        [
            StructField("source", StringType(), nullable=False),
            StructField("tile", _serde.TILE_SCHEMA, nullable=False),
        ]
    )


def reader_schema_v2() -> StructType:
    """(source, tile) — tile is the v2 VirtualTile struct (raster nullable)."""
    from databricks.labs.gbx.pyrx.core.virtual_tile import V2_TILE_SCHEMA

    return StructType(
        [
            StructField("source", StringType(), nullable=False),
            StructField("tile", V2_TILE_SCHEMA, nullable=False),
        ]
    )


def _v2_tile_row(
    cellid,
    raster,
    path,
    window,
    metadata,
    clip_polygon=None,
    clip_crs=None,
    crs=None,
) -> tuple:
    """Assemble one v2 tile tuple in V2_TILE_SCHEMA field order.

    ``window`` is a (col_off, row_off, width, height) tuple or None; it is
    serialized to the nested struct dict Spark expects (or None). This is the
    SINGLE place the reader assembles a v2 tile — both the virtual and
    materialized paths route through it.
    """
    win = None
    if window is not None:
        c, r, w, h = window
        win = {"col_off": int(c), "row_off": int(r), "width": int(w), "height": int(h)}
    return (
        int(cellid),
        raster,
        path,
        None,  # path_mode: materialized/unknown; effective_path_mode() infers downstream
        win,
        clip_polygon,
        clip_crs,
        crs,
        metadata,
    )


def _resolve_emit_format(tile_format: str, split: bool) -> str:
    """Resolve the actual emit format for a tile.

    ``cog``   -> always ``"cog"``
    ``gtiff`` -> always ``"gtiff"``
    ``auto``  -> ``"cog"`` when splitting (sub-tiles); ``"gtiff"`` when whole-image.
    """
    fmt = (tile_format or "auto").lower()
    if fmt == "cog":
        return "cog"
    if fmt == "gtiff":
        return "gtiff"
    # auto
    return "cog" if split else "gtiff"


class _TilePartition(InputPartition):
    """One (source file, tile window) = one partition (picklable).

    ``window`` is ``None`` for passthrough tiles (whole-file GTiff fast path).
    For split, clipPolygons, and windows tiles it is
    ``(col_off, row_off, win_w, win_h)``.

    ``is_passthrough`` signals the whole-file GTiff fast path (no decode/
    re-encode — original file bytes emitted directly).

    ``is_whole`` signals a single-tile whole-image encode (not a sub-tile of
    a larger split plan).
    """

    __slots__ = (
        "file_path",
        "window",
        "is_passthrough",
        "is_whole",
        "emit_fmt",
        "emit_virtual",
        "cog_blocksize",
        "cog_overview_resampling",
        "all_parents",
        # clipPolygons selection: the clip geometry (WKB) and its resolved CRS.
        "clip_polygon",
        "clip_crs",
        # Kept for backward compat with tests that still inspect budget_bytes.
        "budget_bytes",
        "size_mib",
        "tile_format",
        # VRT member metadata tags (GBX_CELLID → "cellid", GBX_GRIDSYSTEM →
        # "gridSystem") read from the member header during VRT expansion.  None
        # for non-VRT partitions; empty dict for VRT members with no GBX tags
        # (native tiles).  A non-empty dict is merged into tile.metadata in
        # read() so downstream ops can dispatch by cell without re-opening.
        "vrt_tags",
        # Files the planner found in this file's folder (None when not planned from a
        # folder listing); stamped on virtual tiles as metadata["path_folder_files"].
        "folder_files",
        # True when the planner's listing of this file's folder showed no sidecar beside it
        # (stamped as metadata["path_sidecar_free"]; see pyrx._env.SIDECAR_FREE_KEY).
        "sidecar_free",
    )

    def __init__(
        self,
        file_path: str,
        window: Optional[Tuple[int, int, int, int]],
        *,
        is_passthrough: bool = False,
        is_whole: bool = False,
        emit_fmt: str = "gtiff",
        emit_virtual: bool = False,
        cog_blocksize: int = 512,
        cog_overview_resampling: str = "AVERAGE",
        all_parents: str = "",
        clip_polygon: Optional[bytes] = None,
        clip_crs: Optional[str] = None,
        # Legacy fields so old tests that pass _FilePartition kwargs still work.
        budget_bytes: int = 0,
        size_mib: int = -1,
        tile_format: str = "auto",
    ):
        self.file_path = file_path
        self.window = window
        self.is_passthrough = is_passthrough
        self.is_whole = is_whole
        self.emit_fmt = emit_fmt
        self.emit_virtual = emit_virtual
        self.cog_blocksize = cog_blocksize
        self.cog_overview_resampling = cog_overview_resampling
        self.all_parents = all_parents
        self.clip_polygon = clip_polygon
        self.clip_crs = clip_crs
        self.budget_bytes = budget_bytes
        self.size_mib = size_mib
        self.tile_format = tile_format
        self.vrt_tags: Optional[dict] = None
        self.folder_files: Optional[int] = None
        self.sidecar_free: bool = False


# A folder of many files is read in groups: the planner opens no header (that is one serial open per file on the
# driver, a FUSE round trip each on a Volume) and a task decodes `files_per_task(n)` files in bounded Arrow batches.
_FILES_PER_TASK_MAX = 8  # the most files in one task (a few ~16 MB tiles each: the batch is bounded by bytes, too)
_FILES_PER_TASK_FROM = 64  # a task takes n_files // this files, so a folder under 128 files is a task per file


def files_per_task(n_files: int) -> int:
    """How many files one task of a plain read decodes: `n_files // _FILES_PER_TASK_FROM`, at least 1 and never more
    than `_FILES_PER_TASK_MAX`. A folder under 128 files is one task per file; 1000 files are 125 tasks of 8; the task
    count then stays at 64 to 128 for folders up to 512 files, so a cluster's cores are not left idle.
    """
    return max(1, min(_FILES_PER_TASK_MAX, int(n_files) // _FILES_PER_TASK_FROM))


class _BatchPartition(InputPartition):
    """The whole-file tiles of one task of a plain read (``virtualTiles=false``, no clip, window, tile size or split).

    Planned without opening a file: the task opens each header when it decodes (``materialize_batches``), so the
    planner's cost does not grow with the file count. ``file_paths`` are in listing order; ``folder_files`` is the
    count of files the planner found beside each (None when it is under the bound a worker lists up to).
    """

    window = (
        None  # a task of whole files: no part of one file (``_quarantine.part_label``)
    )

    def __init__(self, file_paths, folder_files=None, sidecar_free=None):
        self.file_paths = list(file_paths)
        self.folder_files = list(folder_files or [None] * len(self.file_paths))
        self.sidecar_free = list(sidecar_free or [False] * len(self.file_paths))

    @property
    def file_path(self) -> str:
        return self.file_paths[0]


# ---------------------------------------------------------------------------
# Backward-compatible alias: old code that constructs _FilePartition directly
# (notably test_raster_datasource.py and test_raster_large.py) still works.
# _FilePartition is now a thin factory that returns a _TilePartition configured
# to reproduce the OLD per-file behaviour — read() will compute the tile plan
# inline when it sees a _TilePartition with window=None and is_passthrough=False
# and is_whole=False.
# ---------------------------------------------------------------------------


class _FilePartition(_TilePartition):
    """Legacy: one source file = one partition.  Retained for test compatibility.

    Constructed like the old _FilePartition; ``read()`` detects this via
    ``_is_legacy`` and runs the full tile-plan-inline path (one call can yield
    multiple tiles, mirroring the old behaviour).  New code should construct
    ``_TilePartition`` objects via ``RasterGbxReader.partitions()``.
    """

    _is_legacy = True

    def __init__(
        self,
        file_path: str,
        size_mib: int,
        budget_bytes: int = 0,
        tile_format: str = "auto",
        cog_blocksize: int = 512,
        cog_overview_resampling: str = "AVERAGE",
    ):
        super().__init__(
            file_path=file_path,
            window=None,
            is_passthrough=False,
            is_whole=False,
            emit_fmt=_resolve_emit_format(tile_format, split=False),
            cog_blocksize=cog_blocksize,
            cog_overview_resampling=cog_overview_resampling,
            all_parents="",
            budget_bytes=budget_bytes,
            size_mib=size_mib,
            tile_format=tile_format,
        )


def _resolve_clip_crs(geom, reader_clip_crs):
    """Reader CRS precedence: embedded SRID > reader clipCrs > raster CRS (None)."""
    import shapely

    srid = shapely.get_srid(geom)
    if srid and srid > 0:
        return f"EPSG:{srid}"
    return reader_clip_crs or None


def _clip_partitions(
    file_path: str,
    clip_polygons: Sequence,
    clip_crs: Optional[str],
    *,
    emit_virtual: bool,
) -> list:
    """One _TilePartition per clipPolygon whose envelope intersects the raster
    (skip disjoint). Shared by the virtual and materialized planning branches;
    the two differ only by the ``emit_virtual`` flag on the emitted partition.

    Fields: window=envelope, clip_polygon=<WKB bytes>, clip_crs=<resolved>.
    """
    import shapely.wkb

    from databricks.labs.gbx._geom import parse_geom
    from databricks.labs.gbx.ds._window import window_for_geom

    parts: list = []
    with open_raster(file_path) as ds:
        for raw in clip_polygons:
            geom = parse_geom(raw)
            if geom is None:
                raise ValueError(f"raster_gbx: unparseable clipPolygons entry: {raw!r}")
            resolved = _resolve_clip_crs(geom, clip_crs)
            win = window_for_geom(ds, geom, geom_crs=resolved)
            if win is None:
                continue  # envelope disjoint -> no tile
            parts.append(
                _TilePartition(
                    file_path=file_path,
                    window=(
                        int(win.col_off),
                        int(win.row_off),
                        int(win.width),
                        int(win.height),
                    ),
                    is_passthrough=False,
                    is_whole=True,
                    emit_fmt="gtiff",
                    emit_virtual=emit_virtual,
                    clip_polygon=(
                        raw
                        if isinstance(raw, (bytes, bytearray))
                        else shapely.wkb.dumps(geom)
                    ),
                    clip_crs=resolved,
                )
            )
    return parts


def _plan_partitions_for_file(
    file_path: str,
    budget_bytes: int,
    *,
    clip_polygons: Sequence = (),
    clip_crs: Optional[str] = None,
    windows: Sequence = (),
    tile_size=None,
    overlap_percent: int = 0,
    emit_virtual: bool = False,
) -> Sequence["_TilePartition"]:
    """Driver-side: open a raster header and return one _TilePartition per tile.

    All window planning happens here so each worker task handles exactly one
    (file, window) pair.
    """

    # ------------------------------------------------------------------
    # virtualTiles short-circuit: bytes-free partitions.
    #  - no clip: one whole-file partition.
    #  - clipPolygons: one bytes-free partition per polygon whose envelope
    #    intersects the raster, carrying the clip as instructions that
    #    open_tile applies at read time (raster stays null).
    # tileSize and windows take precedence: either one falls through to its own
    # planning branch, which threads emit_virtual (a virtual read with windows
    # used to get one whole-file tile here, the windows dropped).
    # ------------------------------------------------------------------
    if emit_virtual and not tile_size and not windows:
        if clip_polygons:
            return _clip_partitions(
                file_path, clip_polygons, clip_crs, emit_virtual=True
            )

        # Budget-aware virtual split (issue #84): when a positive decoded-byte
        # budget is set (splitStrategy=serverless|classic or sizeInMB>0), bound
        # each virtual tile's decoded footprint exactly as the materialized path
        # does, so splitStrategy/sizeInMB behave identically regardless of
        # virtualTiles. Planning windows needs the header dims, so this opens the
        # file once — but only on this opt-in path; the no-split default below
        # keeps its lazy, header-free fast path.
        if budget_bytes > 0:
            with open_raster(file_path) as ds:
                width, height = ds.width, ds.height
                bands = ds.count
                itemsize = _numpy_itemsize(ds.dtypes[0])
                tiled = bool(ds.profile.get("tiled", False))
                blockxsize = ds.profile.get("blockxsize")
                blockysize = ds.profile.get("blockysize")
            # Only split when the whole raster actually exceeds the budget;
            # otherwise fall through to the single whole-file virtual partition.
            if width * height * bands * itemsize > budget_bytes:
                plan = budget.plan_layout(
                    width,
                    height,
                    bands,
                    itemsize,
                    tiled,
                    blockxsize,
                    blockysize,
                    budget_bytes,
                )
                if plan.degraded:
                    logger.warning(
                        "raster %s: layout plan hit the 512-tile cap; some "
                        "tiles may exceed the decoded-memory budget.",
                        file_path,
                    )
                return [
                    _TilePartition(
                        file_path=file_path,
                        window=(col, row, w, h),
                        is_passthrough=False,
                        is_whole=False,
                        emit_fmt="gtiff",
                        emit_virtual=True,
                    )
                    for col, row, w, h in plan.tiles
                ]

        # Approach 3 — lazy planning: skip the header open at plan time.
        # Reuses the existing null-window slot (window=None already means
        # "passthrough GTiff fast path" for materialized tiles), gated by
        # emit_virtual=True. read() dispatches emit_virtual first, so there
        # is no collision with the materialized passthrough case (is_passthrough=True).
        # This avoids N rasterio.open calls when loading a directory of N files.
        return [
            _TilePartition(
                file_path=file_path,
                window=None,  # filled lazily by read() on the executor
                is_passthrough=False,
                is_whole=True,
                emit_fmt="gtiff",
                emit_virtual=True,
            )
        ]

    # ------------------------------------------------------------------
    # clipPolygons: one tile per polygon whose envelope intersects the raster.
    # ------------------------------------------------------------------
    if clip_polygons:
        return _clip_partitions(file_path, clip_polygons, clip_crs, emit_virtual=False)

    # ------------------------------------------------------------------
    # windows: one tile per pixel window, clipped to extent (skip fully-outside).
    # ------------------------------------------------------------------
    if windows:
        from rasterio.windows import Window as _W

        parts = []
        with open_raster(file_path) as ds:
            full = _W(0, 0, ds.width, ds.height)
            for c, r, w, h in windows:
                try:
                    iw = _W(c, r, w, h).intersection(full)
                except Exception:
                    continue  # disjoint
                if iw.width < 1 or iw.height < 1:
                    continue
                parts.append(
                    _TilePartition(
                        file_path=file_path,
                        window=(
                            int(iw.col_off),
                            int(iw.row_off),
                            int(iw.width),
                            int(iw.height),
                        ),
                        is_passthrough=False,
                        is_whole=True,
                        emit_fmt="gtiff",
                        emit_virtual=emit_virtual,
                    )
                )
        return parts

    # ------------------------------------------------------------------
    # tileSize: plan a regular grid of (tw x th) windows using
    # plan_grid_windows.  Materialized tiles are guarded against the
    # ~2 GB Spark cell limit at plan time; virtual tiles are bytes-free
    # so no guard is applied (it fires later at materialize time if ever).
    # ------------------------------------------------------------------
    if tile_size:
        from databricks.labs.gbx.pyrx.core.tiling import plan_grid_windows

        tw, th = int(tile_size[0]), int(tile_size[1])
        with open_raster(file_path) as ds:
            W, H = ds.width, ds.height
            bands = ds.count
            itemsize = _numpy_itemsize(ds.dtypes[0])
        if not emit_virtual:
            # materialized-only guard: the nominal cell must fit the ~2 GB Spark
            # cell limit (overlap changes stride, not tile size). Virtual tiles
            # carry no bytes -> no guard here (fires later at materialize time).
            cell = tw * th * max(bands, 1) * itemsize
            if cell > _MAX_TILE_BYTES:
                raise ValueError(
                    f"raster_gbx: tileSize {tw}x{th} materialized cell is "
                    f"~{cell // (1024 * 1024)} MB, exceeding the ~2 GB Spark cell "
                    f"limit; use a smaller tileSize or virtualTiles=true."
                )
        return [
            _TilePartition(
                file_path=file_path,
                window=(c, r, w, h),
                is_passthrough=False,
                is_whole=True,
                emit_fmt="gtiff",
                emit_virtual=emit_virtual,
            )
            for c, r, w, h in plan_grid_windows(W, H, tw, th, overlap_percent)
        ]

    size_bytes = os.path.getsize(file_path)

    # ------------------------------------------------------------------
    # Normal path: read header metadata, decide whole vs split.
    # ------------------------------------------------------------------
    with open_raster(file_path) as ds:
        width, height, driver = ds.width, ds.height, ds.driver
        bands = ds.count
        itemsize = _numpy_itemsize(ds.dtypes[0])
        tiled = bool(ds.profile.get("tiled", False))
        blockxsize = ds.profile.get("blockxsize")
        blockysize = ds.profile.get("blockysize")

    whole = budget_bytes <= 0 or (width * height * bands * itemsize <= budget_bytes)

    if whole:
        est = _estimate_tile_bytes(width, height, bands, "float32", size_bytes)
        if est > _MAX_TILE_BYTES:
            raise ValueError(
                f"raster {file_path} is ~{est // (1024 * 1024)} MB "
                f"as a single tile, which exceeds the ~2 GB Spark cell limit; "
                f"set the reader option sizeInMB=<n> (a positive MB value) to "
                f"tile it into smaller pieces."
            )

    # Reader always emits plain GTiff (COG is a writer concern — use cog_gbx).
    # Passthrough: whole GTiff — emit original bytes unchanged.
    if whole and driver == "GTiff":
        return [
            _TilePartition(
                file_path=file_path,
                window=None,
                is_passthrough=True,
                is_whole=True,
                emit_fmt="gtiff",
            )
        ]

    if whole:
        # Single whole-image re-encode (non-GTiff source or explicit re-encode).
        return [
            _TilePartition(
                file_path=file_path,
                window=(0, 0, width, height),
                is_passthrough=False,
                is_whole=True,
                emit_fmt="gtiff",
            )
        ]

    # Split: one partition per tile window, all plain GTiff.
    plan = budget.plan_layout(
        width,
        height,
        bands,
        itemsize,
        tiled,
        blockxsize,
        blockysize,
        budget_bytes,
    )
    if plan.degraded:
        logger.warning(
            "raster %s: layout plan hit the 512-tile cap; some tiles "
            "may exceed the decoded-memory budget.",
            file_path,
        )
    return [
        _TilePartition(
            file_path=file_path,
            window=(col, row, w, h),
            is_passthrough=False,
            is_whole=False,
            emit_fmt="gtiff",
        )
        for col, row, w, h in plan.tiles
    ]


def _as_geom_list(val) -> list:
    """Normalize a clipPolygons option to a list of geometry inputs.

    Spark ``.option()`` values are strings, so a list is passed as a JSON-array
    string ``'["<wkt1>","<wkt2>"]'`` and auto-detected: ``json.loads`` that
    yields a list is used as the list; anything else (a bare WKT/EWKT string,
    which is never valid JSON) is treated as ONE geometry. Programmatic callers
    may pass a real Python list (used as-is) or single bytes/str.
    """
    if val is None or val == "":
        return []
    if isinstance(val, (bytes, bytearray)):
        return [val]
    if isinstance(val, str):
        try:
            parsed = json.loads(val)
        except (ValueError, TypeError):
            return [val]  # bare WKT/EWKT (not JSON) -> single geometry
        return list(parsed) if isinstance(parsed, list) else [val]
    return list(val)  # already a sequence of geometry inputs (programmatic)


def _as_tile_size(val):
    """Parse a tileSize option ("w,h" or bare "n" -> (n,n)) to (w,h) or None."""
    if val is None or val == "":
        return None
    if isinstance(val, (tuple, list)) and len(val) == 2:
        w, h = int(val[0]), int(val[1])
    else:
        parts = [p for p in str(val).split(",") if p.strip() != ""]
        if len(parts) == 1:
            w = h = int(parts[0])
        elif len(parts) == 2:
            w, h = int(parts[0]), int(parts[1])
        else:
            raise ValueError(
                f"raster_gbx: 'tileSize' must be 'w,h' or a single int; got {val!r}"
            )
    if w <= 0 or h <= 0:
        raise ValueError(f"raster_gbx: 'tileSize' must be positive; got {val!r}")
    return (w, h)


def _as_window_list(val) -> list:
    """Normalize a windows option to a list of (col,row,w,h) int tuples.

    Over ``.option()`` a single window is a JSON 4-int array ``"[0,0,256,256]"``
    and a list is a JSON array of 4-int arrays ``"[[..],[..]]"`` (auto-detected
    via ``json.loads``: list-of-lists -> many; flat 4-int list -> one).
    Programmatic callers may pass a 4-int tuple/list or a list of them.
    """
    if val is None or val == "":
        return []
    if isinstance(val, str):
        try:
            val = json.loads(val)  # JSON 4-int array or array-of-4-int-arrays
        except ValueError as exc:
            raise ValueError(
                "raster_gbx: 'windows' must be a JSON 4-int array '[c,r,w,h]' or a "
                f"JSON array of them '[[..],[..]]'; got {val!r}"
            ) from exc
    # single (c,r,w,h)?
    if (
        isinstance(val, (tuple, list))
        and len(val) == 4
        and all(isinstance(v, (int, float)) for v in val)
    ):
        return [tuple(int(v) for v in val)]
    return [tuple(int(v) for v in w) for w in val]  # list of windows


# ---------------------------------------------------------------------------
# Budget resolution helper (shared by partitions() and _partitions_from_tile_rows)
# ---------------------------------------------------------------------------


def _resolved_budget(size_mib: int, strategy) -> int:
    """Return the decoded-memory budget in bytes.

    ``size_mib > 0`` is a power-user override that wins over ``strategy``.
    ``size_mib <= 0`` defers to the strategy-derived budget (0 = no split).
    """
    if size_mib > 0:
        return size_mib * 1024 * 1024
    return budget.decoded_budget_bytes(strategy)


# ---------------------------------------------------------------------------
# Manifest / tile-table helpers (Approach 1 — pre-computed tile input)
# ---------------------------------------------------------------------------


def _read_manifest_rows(manifest_path: str) -> list:
    """Read tile rows from a JSON or Parquet manifest file.

    JSON: a list of dicts; each must have ``path`` (str) and optionally
    ``window`` ([col_off, row_off, width, height]), ``width``, ``height``,
    ``bands``, ``dtype``, ``srid``.

    Parquet (a file, or the directory Spark writes): read with pyarrow, with no Spark
    session (``partitions()`` runs in a worker that has none); returns a list of dicts,
    a ``window`` struct column being a dict (see :func:`_row_to_window`).
    """
    import os as _os

    local = _listing.to_local_path(manifest_path)
    if not _os.path.exists(local):
        raise FileNotFoundError(f"raster_gbx: manifest not found: {manifest_path!r}")
    if local.endswith(".parquet"):
        import pyarrow.parquet as pq

        return pq.read_table(local).to_pylist()
    # JSON (default)
    with open(local) as fh:
        return json.load(fh)


def _row_to_window(w) -> Optional[Tuple[int, int, int, int]]:
    """Normalise a manifest row's ``window`` value to a 4-int tuple or None.

    Accepts: None, a 4-element list/tuple [c, r, w, h], a mapping (an Arrow struct)
    or a Spark Row / namedtuple, the last two with fields ``col_off``, ``row_off``,
    ``width``, ``height``.
    """
    if w is None:
        return None
    if isinstance(w, (list, tuple)):
        return tuple(int(v) for v in w)  # type: ignore[return-value]
    if isinstance(w, Mapping):
        return (
            int(w["col_off"]),
            int(w["row_off"]),
            int(w["width"]),
            int(w["height"]),
        )
    # Spark Row / namedtuple
    return (int(w.col_off), int(w.row_off), int(w.width), int(w.height))


def _partitions_from_tile_rows(
    rows,
    *,
    emit_virtual: bool,
    budget_bytes: int,
    clip_polygons: Sequence = (),
    clip_crs: Optional[str] = None,
    windows: Sequence = (),
    tile_size=None,
    overlap_percent: int = 0,
) -> list:
    """Build ``_TilePartition`` objects from pre-computed tile rows.

    Each row is a dict (JSON manifest) or a ``pyspark.sql.Row`` (Parquet /
    table). Required field: ``path``. Optional fields: ``window`` (4-element),
    ``width``, ``height`` (whole-file dims when window absent).

    Decision tree per row:
    - Row has ``window``  → build ``_TilePartition`` directly; NO rasterio.open.
    - Row has ``width`` + ``height`` (no window) → use ``(0, 0, w, h)``; NO open.
    - Row has only ``path`` → call ``_plan_partitions_for_file``; header read
      occurs for that file only when ``emit_virtual=False``.  When
      ``emit_virtual=True``, planning defers the header open to the executor
      (lazy ``window=None``), so no header open happens at planning time even
      for path-only rows.
    """
    result: list = []
    for row in rows:
        # recursive: a nested ``window`` Row becomes a mapping, read by field name (a Row
        # is a tuple, so as it stands its fields would be taken by position).
        r: dict = row.asDict(recursive=True) if hasattr(row, "asDict") else dict(row)
        path = str(r.get("path") or "")
        if not path:
            raise ValueError(
                f"raster_gbx manifest/table: row missing 'path' field: {r!r}"
            )
        # a row's path is data: a remote location is refused here, before any open (the remote-path gate)
        data_path(path, "raster_gbx manifest/table row")

        win = _row_to_window(r.get("window"))

        # Also handle flat column layout: col_off/row_off/width/height at top level
        # (common for tilesTable results that store window fields as separate columns).
        if win is None and all(
            k in r for k in ("col_off", "row_off", "width", "height")
        ):
            win = (
                int(r["col_off"]),
                int(r["row_off"]),
                int(r["width"]),
                int(r["height"]),
            )

        if win is None:
            # Try whole-file dims as fallback
            w_val = r.get("width")
            h_val = r.get("height")
            if w_val is not None and h_val is not None:
                win = (0, 0, int(w_val), int(h_val))

        if win is not None:
            # Window is known → build partition directly, no header open
            result.append(
                _TilePartition(
                    file_path=path,
                    window=win,
                    is_passthrough=False,
                    is_whole=True,
                    emit_fmt="gtiff",
                    emit_virtual=emit_virtual,
                )
            )
        else:
            # Path only → open header for this specific file
            result.extend(
                _plan_partitions_for_file(
                    file_path=path,
                    budget_bytes=budget_bytes,
                    clip_polygons=clip_polygons,
                    clip_crs=clip_crs,
                    windows=list(windows),
                    tile_size=tile_size,
                    overlap_percent=overlap_percent,
                    emit_virtual=emit_virtual,
                )
            )
    return result


def _parse_vrt_members(vrt_path: str) -> list:
    """Parse a GDAL VRT XML and return deduplicated absolute member file paths.

    Handles both ``relativeToVRT="1"`` (path is relative to the VRT's directory)
    and absolute paths (``relativeToVRT="0"`` or attribute absent).

    Multi-band VRTs reference the same tile once per ``VRTRasterBand`` — the
    resulting duplicates are removed while preserving first-occurrence order.

    Connect-safe: pure Python / stdlib I/O; no Spark session, no ``_jvm``.
    No ``osgeo`` required — parses VRT XML directly.

    Parameters
    ----------
    vrt_path:
        Path to the ``.vrt`` file (local, FUSE Volume, or ``dbfs:`` URI).

    Returns
    -------
    list of str
        Ordered, deduplicated absolute paths of all ``SourceFilename`` members.

    Raises
    ------
    ValueError
        When the VRT contains no ``SourceFilename`` elements.
    """
    # Prefer defusedxml for external-origin XML (guards against XXE / XML bombs).
    # Fall back to stdlib when defusedxml is not installed.
    try:
        import defusedxml.ElementTree as _ET
    except ImportError:
        import xml.etree.ElementTree as _ET  # type: ignore[no-redef]

    local_vrt = _listing.to_local_path(vrt_path)
    tree = _ET.parse(local_vrt)
    vrt_dir = os.path.dirname(os.path.abspath(local_vrt))

    seen: set = set()
    paths: list = []
    for sf in tree.getroot().iter("SourceFilename"):
        text = (sf.text or "").strip()
        if not text:
            continue
        # the name as GDAL reads it is judged first: normalising can make "/vsicurl/http://..." look like a local path
        data_path(text, f"raster_gbx: a source of the VRT {vrt_path}")
        rel = sf.get("relativeToVRT", "0")
        if rel == "1":
            abs_path = os.path.normpath(os.path.join(vrt_dir, text))
        elif os.path.isabs(text):
            abs_path = text
        else:
            abs_path = os.path.abspath(text)
        if abs_path not in seen:
            # a member's name is data: a remote location is refused before any open (the remote-path gate)
            data_path(abs_path, f"raster_gbx: a source of the VRT {vrt_path}")
            seen.add(abs_path)
            paths.append(abs_path)

    if not paths:
        raise ValueError(
            f"raster_gbx: VRT at {vrt_path!r} contains no SourceFilename members"
        )
    return paths


# The VRT kinds GeoBrix reads as one raster: a plain mosaic and a warped member (mint_vrt writes both). Any other
# subclass (pansharpened, processed, ...) can name inputs this check does not know, so it is refused.
_VRT_DATASETS = {None, "VRTWarpedDataset"}
_VRT_BANDS = {
    None,
    "VRTSourcedRasterBand",
    "VRTWarpedRasterBand",
    "VRTDerivedRasterBand",
}
_VRT_REFERENCES = ("SourceFilename", "SourceDataset")
_VRT_MAX_DEPTH = 8


def _check_vrt_tree(vrt_path: str, depth: int = 0, seen: Optional[set] = None) -> None:
    """Refuse a VRT read as one raster unless every reference GDAL would follow is a local file: every ``SourceFilename``
    and ``SourceDataset`` (sources, overviews, mask and derived bands, a warp's source), judged raw and resolved, a
    nested ``.vrt`` walked the same way; any text or attribute naming a remote location; and a dataset or band subclass
    GeoBrix does not know. ``RemotePathError`` (remote) or ``ValueError`` (a subclass) with a ``Fix:``. Defence in
    depth: the open itself runs under ``no_network``."""
    try:
        import defusedxml.ElementTree as _ET
    except ImportError:
        import xml.etree.ElementTree as _ET  # type: ignore[no-redef]

    if depth > _VRT_MAX_DEPTH:
        raise ValueError(
            f"raster_gbx: the VRT {vrt_path!r} nests VRTs over {_VRT_MAX_DEPTH} deep. Fix: flatten the mosaic."
        )
    seen = set() if seen is None else seen
    local_vrt = os.path.abspath(_listing.to_local_path(vrt_path))
    if local_vrt in seen:
        return
    seen.add(local_vrt)
    root = _ET.parse(local_vrt).getroot()
    vrt_dir = os.path.dirname(local_vrt)
    what = f"raster_gbx: a reference in the VRT {vrt_path}"
    for el in root.iter():
        for value in [el.text or "", *el.attrib.values()]:
            if value.strip():
                data_path(value.strip(), what)
        if el.tag == "VRTDataset" and el.get("subClass") not in _VRT_DATASETS:
            raise ValueError(
                f"raster_gbx: the VRT {vrt_path!r} is a {el.get('subClass')}, which GeoBrix does not read as one raster. "
                "Fix: read its sources, or make a plain mosaic with mint_vrt."
            )
        if el.tag == "VRTRasterBand" and el.get("subClass") not in _VRT_BANDS:
            raise ValueError(
                f"raster_gbx: a band of the VRT {vrt_path!r} is a {el.get('subClass')}, which GeoBrix does not read. "
                "Fix: make a plain mosaic with mint_vrt."
            )
        if el.tag in _VRT_REFERENCES:
            text = (el.text or "").strip()
            if not text:
                continue
            rel = el.get("relativeToVRT", "0") == "1"
            ref = (
                os.path.normpath(os.path.join(vrt_dir, text))
                if rel or not os.path.isabs(text)
                else text
            )
            data_path(ref, what)
            if ref.lower().endswith(".vrt") and os.path.exists(ref):
                _check_vrt_tree(ref, depth + 1, seen)


def _read_gbx_member_tags(member_path: str) -> dict:
    """Read GBX metadata tags from a mini-COG member header.

    Opens the file header cheaply (no pixel read) via rasterio and extracts
    ``GBX_CELLID`` and ``GBX_GRIDSYSTEM`` when present, mapping them to the
    canonical tile-metadata keys ``cellid`` and ``gridSystem``.

    Returns an empty dict for untagged files (native tiles) and on any error
    (graceful degradation so a stale/missing member does not abort planning).

    Called once per VRT member at partitions() time on the driver.  The cost is
    one rasterio.open + one GDAL metadata call per member (header read only,
    no pixel I/O).

    Connect-safe: pure rasterio, no Spark session, no ``_jvm``.
    """

    tags_out: dict = {}
    try:
        with open_raster(member_path) as ds:
            raw = ds.tags()
            if "GBX_CELLID" in raw:
                tags_out["cellid"] = raw["GBX_CELLID"]
            if "GBX_GRIDSYSTEM" in raw:
                tags_out["gridSystem"] = raw["GBX_GRIDSYSTEM"]
    except Exception:
        logger.warning(
            f"Could not read metadata from member {member_path!r}; treating as untagged.",
            exc_info=True,
        )  # unreadable or non-rasterio member → no tags (safe default)
    return tags_out


def _table_time_travel(options, *, has_tiles_table: bool):
    """The ``versionAsOf`` / ``timestampAsOf`` options of a reader: ``(version, timestamp)``.

    Both are ``None`` when unset (a blank value counts as unset). Only one may be set, and
    only with ``tilesTable``: they pin the Delta version of the table the tiles are read
    from, and a manifest or a directory walk has no version. The timestamp goes to Delta as
    given; Delta rejects a malformed one, or one before the table's first commit.
    """
    # Spark hands a reader its options with lowercase keys; the helper that matches
    # them case-insensitively lives with the netcdf reader (which imports this module).
    from databricks.labs.gbx.ds.netcdf import _option

    # None means unset; a programmatic int 0 is a real version, not a blank.
    raw_version, timestamp = (
        "" if value is None else str(value).strip()
        for value in (
            _option(options, "versionAsOf", None),
            _option(options, "timestampAsOf", None),
        )
    )
    if raw_version and timestamp:
        raise ValueError(
            "raster_gbx: 'versionAsOf' and 'timestampAsOf' are mutually exclusive; "
            "supply at most one."
        )
    given = "versionAsOf" if raw_version else "timestampAsOf" if timestamp else None
    if given and not has_tiles_table:
        raise ValueError(
            f"raster_gbx: '{given}' requires 'tilesTable'; it pins the version of the "
            "table the tiles are read from, so it does not apply to 'manifest' or to a "
            "directory walk."
        )
    version = None
    if raw_version:
        if not (raw_version.isascii() and raw_version.isdigit()):
            raise ValueError(
                f"raster_gbx: 'versionAsOf' must be a non-negative integer; got {raw_version!r}."
            )
        version = int(raw_version)
    return version, (timestamp or None)


def _read_tile_index(spark, table: str, version_as_of, timestamp_as_of):
    """The tile-index table as a DataFrame, at the pinned Delta version if one is given.

    Uses only ``spark.read`` and the session it is given, so it runs on a Spark Connect
    client as well as on a classic session.
    """
    table_reader = spark.read
    if version_as_of is not None:
        table_reader = table_reader.option("versionAsOf", str(version_as_of))
    elif timestamp_as_of is not None:
        table_reader = table_reader.option("timestampAsOf", timestamp_as_of)
    return table_reader.table(table)


class RasterGbxReader(DataSourceReader):
    def __init__(self, options: Dict[str, str]):
        from databricks.labs.gbx.core import proj_grids

        # The PROJ grid directories registered on the driver, carried to the executors with the pickled reader: a
        # clip polygon in another CRS than the raster is moved by PROJ there, and a worker has no registry.
        self.grid_dirs = tuple(proj_grids.get_registered_dirs())
        self.path = options.get("path")
        if not self.path:
            raise ValueError("raster_gbx requires a 'path' (e.g. .load(path)).")
        self.size_mib = int(options.get("sizeInMB", "-1"))
        self.filter_regex = options.get("filterRegex", ".*")
        # Unified enumeration options (session-free file_gbx core).
        # These are parsed once in __init__ and consumed by _list_source_files().
        self.recursive = str(options.get("recursive", "true")).lower() == "true"
        self.include_hidden = (
            str(options.get("includeHidden", "false")).lower() == "true"
        )
        _exts = options.get("extensions")
        self.extensions = (
            tuple(e.strip() for e in _exts.split(",") if e.strip()) if _exts else None
        )
        self.path_glob_filter = options.get("pathGlobFilter") or None
        # Split strategy: default is "none" (halo mode — prepare a COG via the
        # cog_gbx writer, then read windows). Opt-in split: splitStrategy=serverless
        # or splitStrategy=classic, or sizeInMB>0. COG creation is a writer concern;
        # split tiles are always emitted as plain GTiff.
        self.strategy = budget.resolve_strategy(options.get("splitStrategy", "none"))
        # AOI selection (mutually exclusive): clipPolygons (arbitrary geometry,
        # single or list) OR windows (pixel (col,row,w,h), single or list) OR
        # tileSize (regular grid, (tw,th) in pixels, optional overlapPercent).
        self.clip_polygons = _as_geom_list(options.get("clipPolygons"))
        self.windows = _as_window_list(options.get("windows"))
        self.clip_crs = options.get("clipCrs")
        self.tile_size = _as_tile_size(options.get("tileSize"))
        self.overlap_percent = int(options.get("overlapPercent", "0"))
        if not (0 <= self.overlap_percent < 100):
            raise ValueError(
                f"raster_gbx: 'overlapPercent' must be 0..99; got {self.overlap_percent}"
            )
        _selectors = [
            bool(self.clip_polygons),
            bool(self.windows),
            bool(self.tile_size),
        ]
        if sum(_selectors) > 1:
            raise ValueError(
                "raster_gbx: 'clipPolygons', 'windows', and 'tileSize' are mutually "
                "exclusive; supply at most one."
            )
        if self.overlap_percent > 0 and not self.tile_size:
            raise ValueError(
                "raster_gbx: 'overlapPercent' requires 'tileSize' (it modifies the "
                "regular tiling grid only)."
            )
        self.emit_virtual = str(options.get("virtualTiles", "true")).lower() == "true"
        # Approach 1 — pre-computed tile input.
        # When manifest or tilesTable is present, partitions() reads tile rows
        # from those sources instead of walking self.path.
        self.manifest = options.get("manifest")
        self.tiles_table = options.get("tilesTable")
        # skipOrdering: when True, suppress the sort-by-source-path at the end
        # of partitions() so rows are returned in manifest/table/walk enumeration
        # order.  Default False preserves today's always-on sort.
        self.skip_ordering = str(options.get("skipOrdering", "false")).lower() == "true"
        if self.manifest and self.tiles_table:
            raise ValueError(
                "raster_gbx: 'manifest' and 'tilesTable' are mutually exclusive; "
                "supply at most one."
            )
        # Delta time travel on the tilesTable: re-plan from the exact table version a
        # pipeline used (as the Zarr reader's version_as_of / timestamp_as_of does).
        self.version_as_of, self.timestamp_as_of = _table_time_travel(
            options, has_tiles_table=bool(self.tiles_table)
        )

    # The driver's read cap, carried in at registration (``_gdal_policy.carrying_source``) or by ``read_paths``: the
    # planner and per-file readers run where no session may be active, so they must not resolve it themselves.
    _gbx_read_cap: Optional[int] = None
    _read_cap_set: Optional[int] = None

    @property
    def _read_cap(self) -> Optional[int]:
        """The read cap of a task that decodes at read (64 MiB on Serverless, 256 MiB on classic compute, standard access
        mode included; None when the read keeps virtual tiles). A worker cannot measure it: it is the cap the driver
        carried, else (a reader used with no registration) what this process resolves; with no session, as on a worker,
        the smaller Serverless cap.
        """
        if self._read_cap_set is not None:
            return self._read_cap_set
        if self.emit_virtual:
            return None
        if self._gbx_read_cap is not None:
            return self._gbx_read_cap
        from databricks.labs.gbx.ds.file_gbx import lazy_read_cap

        return lazy_read_cap()

    @_read_cap.setter
    def _read_cap(self, value: Optional[int]) -> None:
        self._read_cap_set = value

    def _list_source_files(self) -> list:
        """Enumerate source files via the session-free file_gbx core.

        Unified options (recursive / includeHidden / extensions / pathGlobFilter)
        drive the shared enumerator; ``filterRegex`` (if set to something other
        than the default ".*") is applied as an ADDITIONAL full-path regex filter
        on top, preserving the historical power-tool surface used by samples/bench.
        """
        from databricks.labs.gbx.ds.file_gbx import list_local_files

        names_by_folder: Dict[str, list] = {}
        files = list_local_files(
            self.path,
            recursive=self.recursive,
            include_hidden=self.include_hidden,
            extensions=self.extensions,
            path_glob_filter=self.path_glob_filter,
            names_out=names_by_folder,
        )
        # Files per folder, from this listing (only files it accepted, so never more than
        # the folder holds), kept for the folders past the bound a worker lists up to
        # (pyrx._env.listing_ceiling): stamped on their virtual tiles as a hint that lets a
        # worker skip listing such a folder (pyrx._env.note_folder_files). A count at or
        # under the bound changes nothing on a worker, so it is not stamped, and the tile
        # stays the one read_paths plans for the same file.
        folder_files: Dict[str, int] = {}
        for f in files:
            d = os.path.dirname(f)
            folder_files[d] = folder_files.get(d, 0) + 1
        bound = _env.listing_ceiling()
        self._folder_files = {d: n for d, n in folder_files.items() if n > bound}
        self._sidecar_free = self._files_without_sidecars(files, names_by_folder)
        if self.filter_regex and self.filter_regex != ".*":
            import re as _re

            pat = _re.compile(self.filter_regex)
            files = [f for f in files if pat.match(f)]
        # A .vrt is a mosaic INDEX, not a walkable raster member. Reading it during
        # a directory walk double-counts: the VRT spans the union of the tiles it
        # indexes, and those tile_*.tif are also walked. A .vrt is honored only
        # when the load path points directly at it (the .vrt branch in partitions()).
        files = [f for f in files if not f.lower().endswith(".vrt")]
        return files

    def _plan_tile_rows(self, rows, budget_bytes: int) -> list:
        """Partitions for pre-computed tile rows (a manifest or a tile index).

        The one place those rows are decoded, for ``partitions()`` and for
        :func:`read_tiles_table`; with the remote-path switch the driver carried in.
        """
        with carried(getattr(self, "_gbx_remote_allowed", None)):
            parts = _partitions_from_tile_rows(
                rows,
                emit_virtual=self.emit_virtual,
                budget_bytes=budget_bytes,
                clip_polygons=self.clip_polygons,
                clip_crs=self.clip_crs,
                windows=self.windows,
                tile_size=self.tile_size,
                overlap_percent=self.overlap_percent,
            )
        # Layout convention: sort by source file path so tiles from the
        # same file are adjacent. Maximises per-worker open/stage cache reuse
        # when a worker processes consecutive partitions from the same source.
        # None-safe: place None values at the end (deterministic ordering).
        # skipOrdering=True bypasses this sort (opt-out for pre-ordered tables).
        if self.skip_ordering:
            return parts
        return sorted(parts, key=lambda p: (p.file_path is None, p.file_path or ""))

    def _decodes_whole_files(self, budget_bytes: int) -> bool:
        """A plain read with bytes: whole files, no selector (clip, windows, tile size) and no split budget. Its tiles
        are decoded at read in bounded batches (:meth:`_read_batch`); any other read plans a tile at a time.
        """
        return (
            not self.emit_virtual
            and not (self.clip_polygons or self.windows or self.tile_size)
            and budget_bytes <= 0
        )

    @staticmethod
    def _files_without_sidecars(files: list, names_by_folder: dict) -> set:
        """The files of the folders past GDAL's listing limit that have nothing beside them a GDAL open
        could pick up (``readdir_mode_for`` gives ``EMPTY_DIR``), from the names the enumeration scanned.

        A worker would list such a folder itself at its second open (the names of a 32,000-file folder
        take 15 to 60 s on a Volume, once per Python worker) or check each sidecar name by name (1.4 s an
        open); the planner has the names already, so it says so on the tile (``path_sidecar_free``) and
        the open takes ``EMPTY_DIR`` with neither. A smaller folder is left to the worker's own listing,
        which costs less than a second.
        """
        cap = _env.listing_cap()
        from_names = 1000 if cap is None else cap
        by_folder: Dict[str, list] = {}
        for f in files:
            d = os.path.dirname(f)
            if len(names_by_folder.get(d, ())) > from_names:
                by_folder.setdefault(d, []).append(f)
        free: set = set()
        for d, in_folder in by_folder.items():
            index = _env._IndexedNames(names_by_folder[d])
            for f in in_folder:
                if _env.readdir_mode_for(os.path.basename(f), index) == "EMPTY_DIR":
                    free.add(f)
        return free

    def _plan_batches(self, files: list, folder_files: dict) -> list:
        """One :class:`_BatchPartition` per `files_per_task` consecutive files (listing order). No header is opened."""
        if self.skip_ordering:
            order = files
        else:
            order = sorted(files)
        per_task = files_per_task(len(order))
        free = getattr(self, "_sidecar_free", None) or set()
        return [
            _BatchPartition(
                order[i : i + per_task],
                [folder_files.get(os.path.dirname(f)) for f in order[i : i + per_task]],
                [f in free for f in order[i : i + per_task]],
            )
            for i in range(0, len(order), per_task)
        ]

    def partitions(self) -> Sequence[InputPartition]:
        resolved_budget = _resolved_budget(self.size_mib, self.strategy)

        # Approach 1: pre-computed tile input bypasses os.walk + per-file header opens.
        if self.manifest or self.tiles_table:
            if self.manifest:
                tile_rows = _read_manifest_rows(self.manifest)
            else:
                from pyspark.sql import SparkSession

                spark = SparkSession.getActiveSession()
                if spark is None:
                    # The planner worker that runs partitions() for spark.read has no
                    # session, so the table cannot be read here; read_tiles_table reads
                    # it with the caller's session and plans the same tiles.
                    raise RuntimeError(
                        "raster_gbx: 'tilesTable' cannot be read through spark.read: the "
                        "read is planned in a worker that has no Spark session to open "
                        "the table with. Fix: read the tile index with "
                        "read_tiles_table(spark, table, options) from "
                        "databricks.labs.gbx.ds.raster; it takes these same options "
                        "(and format='gtiff_gbx' or 'cog_gbx' for those readers)."
                    )
                tile_rows = _read_tile_index(
                    spark, self.tiles_table, self.version_as_of, self.timestamp_as_of
                ).collect()
            return self._plan_tile_rows(tile_rows, resolved_budget)

        # VRT expansion: when the path is a .vrt file, parse the VRT XML to
        # enumerate member paths instead of walking a directory.  Each member
        # is treated as an independent whole-file source — one _TilePartition
        # per member (the existing whole-file virtual-tile path handles the
        # actual emission in read()).  This is the payoff of the mini-COG
        # mosaic write: the reader expands the VRT back into per-member tile
        # rows so all downstream rst_* ops work unchanged.
        #
        # Primary load convention: point at the .vrt directly.
        #   spark.read.format("raster_gbx").load("/mosaic/mosaic.vrt")
        # Directory walk (unmodified, .vrt files included as rasterio sources)
        # remains available when the user points at the containing directory.
        #
        # Connect-safe: _parse_vrt_members() does pure Python / stdlib I/O with
        # no Spark session, no _jvm, no .rdd access.
        if self.path.lower().endswith(".vrt"):
            with carried(getattr(self, "_gbx_remote_allowed", None)):
                member_paths = _parse_vrt_members(self.path)
            if self.windows or self.tile_size:
                # windows and tileSize are pixel offsets of the mosaic, so the VRT
                # is read as one raster on its own grid. Its members were checked
                # above; expanding them would read each offset in each member's
                # own pixel space (a window past the first member was dropped).
                with carried(getattr(self, "_gbx_remote_allowed", None)):
                    _check_vrt_tree(self.path)
                    with no_network():
                        parts = _plan_partitions_for_file(
                            file_path=_listing.to_local_path(self.path),
                            budget_bytes=resolved_budget,
                            windows=self.windows,
                            tile_size=self.tile_size,
                            overlap_percent=self.overlap_percent,
                            emit_virtual=self.emit_virtual,
                        )
                return (
                    parts
                    if self.skip_ordering
                    else sorted(
                        parts, key=lambda p: (p.file_path is None, p.file_path or "")
                    )
                )
            result: list = []
            for member_path in member_paths:
                # Read GBX_CELLID / GBX_GRIDSYSTEM from the member header.
                # One cheap rasterio.open per member at plan time; no pixel I/O.
                # Returns {} for native (untagged) members → no metadata set.
                member_tags = _read_gbx_member_tags(member_path)
                parts = _plan_partitions_for_file(
                    file_path=member_path,
                    budget_bytes=resolved_budget,
                    clip_polygons=self.clip_polygons,
                    clip_crs=self.clip_crs,
                    windows=self.windows,
                    tile_size=self.tile_size,
                    overlap_percent=self.overlap_percent,
                    emit_virtual=self.emit_virtual,
                )
                if member_tags:
                    for p in parts:
                        p.vrt_tags = member_tags
                result.extend(parts)
            if self.skip_ordering:
                return result
            return sorted(
                result, key=lambda p: (p.file_path is None, p.file_path or "")
            )

        # Default path: walk self.path and plan partitions per file.
        # Layout convention: sort the final list by file_path so tiles
        # from the same source are always adjacent, regardless of walk order.
        # Maximises per-worker rasterio open/stage cache reuse.
        # To control task parallelism or re-align after a join, use
        #   df.repartition(n, 'source').sortWithinPartitions('source')
        # on the read result; n is a parallelism signal (classic ≈ 3–5× cores),
        # never n = file_count.
        files = self._list_source_files()
        folder_files = getattr(self, "_folder_files", {})
        if self._decodes_whole_files(resolved_budget):
            batches = self._plan_batches(files, folder_files)
            self._sidecar_free = (
                None  # planned: not shipped to the tasks with the reader
            )
            return batches
        result: list = []
        free = getattr(self, "_sidecar_free", None) or set()
        self._sidecar_free = None  # planned: not shipped to the tasks with the reader
        for f in files:
            n = folder_files.get(os.path.dirname(f))
            _env.note_folder_files(f, n)  # the planner's own header opens
            _env.note_sidecar_free(f, f in free)
            parts = _plan_partitions_for_file(
                file_path=f,
                budget_bytes=resolved_budget,
                clip_polygons=self.clip_polygons,
                clip_crs=self.clip_crs,
                windows=self.windows,
                tile_size=self.tile_size,
                overlap_percent=self.overlap_percent,
                emit_virtual=self.emit_virtual,
            )
            for p in parts:
                p.folder_files = n
                p.sidecar_free = f in free
            result.extend(parts)
        # None-safe: place None values at the end (deterministic ordering).
        # skipOrdering=True bypasses this sort (opt-out for pre-ordered input).
        if self.skip_ordering:
            return result
        return sorted(result, key=lambda p: (p.file_path is None, p.file_path or ""))

    def read(self, partition: "_TilePartition") -> Iterator[Tuple]:
        # a .vrt partition (a mosaic read as one raster) is read with GDAL kept off the network: its file can name
        # more files than the remote-path gate walks (overviews, masks, nested VRTs)
        path = getattr(partition, "file_path", None)
        if isinstance(path, str) and path.lower().endswith(".vrt"):
            with no_network():
                yield from self._read_partition(partition)
            return
        yield from self._read_partition(partition)

    def _read_partition(self, partition: "_TilePartition") -> Iterator[Tuple]:
        from databricks.labs.gbx.pyrx import _env

        _env.configure_gdal_env(extra_proj_dirs=getattr(self, "grid_dirs", None))

        # Spark's Python DataSource V2 calls read once with a placeholder when the partition
        # list is empty (e.g. all clip polygons miss): None on OSS Spark, a bare InputPartition
        # (no file_path) on the Databricks runtime. Guard and emit nothing.
        if _listing.is_empty_plan(partition):
            return

        # ------------------------------------------------------------------
        # Legacy _FilePartition: the partition was built by tests with the old
        # API — run the inline tile-plan path (may yield multiple rows).
        # ------------------------------------------------------------------
        if getattr(partition, "_is_legacy", False):
            yield from self._read_legacy(partition)
            return

        if isinstance(partition, _BatchPartition):
            yield from self._read_batch(partition)
            return

        source = _listing.to_spark_uri(partition.file_path)
        folder_files = getattr(partition, "folder_files", None)
        _env.note_folder_files(partition.file_path, folder_files)
        sidecar_free = bool(getattr(partition, "sidecar_free", False))
        _env.note_sidecar_free(partition.file_path, sidecar_free)

        # ------------------------------------------------------------------
        # Virtual tile: bytes-free emission (path + whole-file window).
        # No staging, no encode — header opened locally for metadata.
        # NOTE: tile.crs is intentionally left None for virtual tiles.
        # The field doubles as the open_tile warp-target instruction; setting
        # it to the source CRS here would activate the warp path when a user
        # subsequently calls rst_setsrid (pending_srid != tile.crs -> spurious
        # warp).  For virtual tiles the source CRS is implicit in the path.
        # ------------------------------------------------------------------
        if getattr(partition, "emit_virtual", False):
            # ---------------------------------------------------------------
            # Whole-file virtual tile (window=None, no clip): DEFER the
            # rasterio.open.  The per-tile FUSE header open is the dominant
            # Serverless cost (~74s/1k tiles); deferring it removes ~1000 FUSE
            # opens from the DataSource read path.
            #
            # os.path.getsize is kept: it is a single cheap metadata stat
            # (not a file open) and is required for path_file_size so the
            # LRU size-aware scheduler (grouped_exec.py / file_gbx.py) still
            # receives source size without a separate per-tile call.
            #
            # width/height/count/driver are OMITTED from metadata: they are
            # resolved lazily at the first pixel op via the FILE-stream +
            # per-partition LRU (open_windowed_via_fileref / open_tile).
            # ---------------------------------------------------------------
            if partition.window is None and partition.clip_polygon is None:
                file_size = os.path.getsize(partition.file_path)
                # Deferred whole-file virtual read: the header is NOT opened here,
                # so COG cannot be distinguished from plain GeoTIFF (both are .tif)
                # without a read — report "gtiff". The pixel read opens the file and
                # rasterio applies COG overviews regardless of this metadata string.
                meta = {
                    "sourcePath": partition.file_path,
                    "format": "gtiff",
                    "path_file_size": str(file_size),
                }
                if folder_files is not None:
                    meta[_env.FOLDER_FILES_KEY] = str(folder_files)
                if sidecar_free:
                    meta[_env.SIDECAR_FREE_KEY] = "1"
                # Propagate VRT member tags (cellid, gridSystem) when present.
                # Set by partitions() for quadbin mini-COG members; absent for
                # native tiles and for partitions built outside the VRT branch.
                _vrt_tags = getattr(partition, "vrt_tags", None)
                if _vrt_tags:
                    meta.update(_vrt_tags)
                yield (
                    source,
                    _v2_tile_row(
                        _encode.CELLID_FRESH,
                        None,
                        path=partition.file_path,
                        window=None,  # deferred: open_tile resolves to full extent
                        metadata=meta,
                        clip_polygon=None,
                        clip_crs=None,
                    ),
                )
            else:
                # Non-whole-file virtual tile (clip-envelope window, explicit
                # window, or tile_size window): keep the header open.
                # window is already set by the planner; dims are needed for
                # metadata and to confirm the window fits the source extent.
                file_size = os.path.getsize(partition.file_path)
                with open_raster(partition.file_path) as ds:
                    meta = {
                        "sourcePath": partition.file_path,
                        "driver": ds.driver,
                        "format": ("cog" if ds.driver == "COG" else "gtiff"),
                        "width": str(ds.width),
                        "height": str(ds.height),
                        "count": str(ds.count),
                        "path_file_size": str(file_size),
                    }
                    if folder_files is not None:
                        meta[_env.FOLDER_FILES_KEY] = str(folder_files)
                    if sidecar_free:
                        meta[_env.SIDECAR_FREE_KEY] = "1"
                    win = (
                        partition.window
                    )  # always set for non-whole-file virtual tiles
                # Propagate VRT member tags when present (mirrors the whole-file path).
                _vrt_tags = getattr(partition, "vrt_tags", None)
                if _vrt_tags:
                    meta.update(_vrt_tags)
                yield (
                    source,
                    _v2_tile_row(
                        _encode.CELLID_FRESH,
                        None,
                        path=partition.file_path,
                        window=win,
                        metadata=meta,
                        clip_polygon=partition.clip_polygon,
                        clip_crs=partition.clip_crs,
                    ),
                )
            return

        # ------------------------------------------------------------------
        # Materialized clip tile (Choice 2): stage + encode the envelope window,
        # then pre-clip via _clip.clip_dataset. A None return (all-nodata /
        # non-overlap) means SKIP -> emit nothing. Otherwise emit the clipped
        # GTiff bytes with clip_polygon/clip_crs kept as a reference to what was
        # applied. Runs BEFORE the generic encode branch.
        # ------------------------------------------------------------------
        if partition.clip_polygon is not None:
            from rasterio.io import MemoryFile

            from databricks.labs.gbx.pyrx.core import _clip
            from databricks.labs.gbx.pyrx.core.crs import crs_to_canonical

            with _RASTER_STAGE.use(partition.file_path) as local_path:
                with _env.capped_block_cache(budget.block_cache_bytes(self.strategy)):
                    with open_raster(local_path) as ds:
                        tile_crs = crs_to_canonical(ds.crs)
                        _cellid, win_bytes, meta = _encode.encode_tile(
                            ds,
                            window=partition.window,
                            source_path=partition.file_path,
                            all_parents=partition.all_parents,
                            tile_format="gtiff",
                        )
            with MemoryFile(win_bytes) as mf, open_bytes(mf) as wds:
                clipped = _clip.clip_dataset(
                    wds, partition.clip_polygon, partition.clip_crs
                )
            if clipped is None:
                return  # all-nodata / non-overlap -> skip (no tile)
            # Add tile_size metadata (materialized raster byte length).
            meta["tile_byte_size"] = str(len(clipped))
            # Propagate VRT member tags (cellid, gridSystem) when present.
            # Native reads have no vrt_tags, so getattr returns None — no-op.
            _vrt_tags = getattr(partition, "vrt_tags", None)
            if _vrt_tags:
                meta.update(_vrt_tags)
            yield (
                source,
                _v2_tile_row(
                    _encode.CELLID_FRESH,
                    clipped,
                    path=partition.file_path,
                    window=partition.window,
                    metadata=meta,
                    clip_polygon=partition.clip_polygon,
                    clip_crs=partition.clip_crs,
                    crs=tile_crs,
                ),
            )
            return

        # ------------------------------------------------------------------
        # Passthrough tile: emit original file bytes, no decode.
        # ------------------------------------------------------------------
        # A sidecar that changes the CRS or NoData (a GeoTIFF's .aux.xml) is not in the file's bytes: such a file is
        # written from the open dataset below, with those values baked in.
        if partition.is_passthrough and not _env.sidecars_alter_open(
            partition.file_path
        ):
            from databricks.labs.gbx.pyrx.core.crs import crs_to_canonical

            with open_raster(partition.file_path) as ds:
                tile_crs = crs_to_canonical(ds.crs)
                width, height = ds.width, ds.height
                compression = str(ds.profile.get("compress") or "DEFLATE").upper()
            cellid, raster_bytes, meta = _encode.passthrough_tile(
                partition.file_path,
                width,
                height,
                source_path=partition.file_path,
                all_parents=partition.all_parents,
                compression=compression,
            )
            # Add tile_size metadata (materialized raster byte length).
            meta["tile_byte_size"] = str(len(raster_bytes))
            # Propagate VRT member tags (cellid, gridSystem) when present.
            # Native reads have no vrt_tags, so getattr returns None — no-op.
            _vrt_tags = getattr(partition, "vrt_tags", None)
            if _vrt_tags:
                meta.update(_vrt_tags)
            yield (
                source,
                _v2_tile_row(
                    cellid,
                    raster_bytes,
                    path=partition.file_path,
                    window=(0, 0, width, height),
                    metadata=meta,
                    crs=tile_crs,
                ),
            )
            return

        # ------------------------------------------------------------------
        # Windowed / whole-image encode: stage source once, read one window.
        # ------------------------------------------------------------------
        from databricks.labs.gbx.pyrx.core.crs import crs_to_canonical

        with _RASTER_STAGE.use(partition.file_path) as local_path:
            with _env.capped_block_cache(budget.block_cache_bytes(self.strategy)):
                with open_raster(local_path) as ds:
                    tile_crs = crs_to_canonical(ds.crs)
                    window = partition.window or (0, 0, ds.width, ds.height)
                    cellid, raster_bytes, meta = _encode.encode_tile(
                        ds,
                        window=window,
                        source_path=partition.file_path,
                        all_parents=partition.all_parents,
                        tile_format=partition.emit_fmt,
                        cog_blocksize=partition.cog_blocksize,
                        cog_overview_resampling=partition.cog_overview_resampling,
                    )
        # Add tile_size metadata (materialized raster byte length).
        meta["tile_byte_size"] = str(len(raster_bytes))
        # Propagate VRT member tags (cellid, gridSystem) when present.
        # Native reads have no vrt_tags, so getattr returns None — no-op.
        _vrt_tags = getattr(partition, "vrt_tags", None)
        if _vrt_tags:
            meta.update(_vrt_tags)
        yield (
            source,
            _v2_tile_row(
                cellid,
                raster_bytes,
                path=partition.file_path,
                window=window,
                metadata=meta,
                crs=tile_crs,
            ),
        )

    # ------------------------------------------------------------------
    # Decode at read: a task of whole files, in bounded Arrow batches
    # ------------------------------------------------------------------
    def _read_batch(self, partition: "_BatchPartition") -> Iterator:
        """The tiles of a task's files as Arrow batches of ``(source, tile)``, decoded in one Python call by
        ``tile_batches.materialize_batches``: a batch holds at most ``out_chunk_bytes()`` of decoded bytes, so a
        task's memory does not grow with its file count.

        A file is the unit of failure. One that cannot be read (a bad file, a refused location, a tile over the read
        cap) fails the read naming that file; with the bad-record hook ``read_paths`` sets (``on_error="skip"`` or
        ``"quarantine"``) it is recorded under its own path and left out, and the rows of the other files are kept.
        An error of the environment (memory, I/O) fails the read either way."""
        import pyarrow as pa

        from databricks.labs.gbx.ds import _quarantine
        from databricks.labs.gbx.ds.paths import _arrow_schema
        from databricks.labs.gbx.pyrx import tile_batches
        from databricks.labs.gbx.pyrx.core.virtual_tile import VirtualTile

        want = _arrow_schema(reader_schema_v2())
        one = pa.schema([pa.field("tile", want.field("tile").type)])
        for path, n, free in zip(
            partition.file_paths,
            partition.folder_files,
            getattr(partition, "sidecar_free", None)
            or [False] * len(partition.file_paths),
        ):
            _env.note_folder_files(path, n)
            _env.note_sidecar_free(path, free)
        batch = pa.RecordBatch.from_pylist(
            [
                {"tile": VirtualTile(cellid=_encode.CELLID_FRESH, path=p).to_row()}
                for p in partition.file_paths
            ],
            schema=one,
        )
        sources = [_listing.to_spark_uri(p) for p in partition.file_paths]
        hook = _quarantine.hook_of(self)
        set_aside: set = set()

        def decode(tile, cap_bytes):
            path = tile["path"]
            diag = _quarantine.Diagnostics()
            try:
                with _quarantine.capture(diag):
                    return self._whole_file_tile(tile, cap_bytes)
            except RecursionError:
                raise
            except Exception as e:  # noqa: BLE001 - this file's, named below
                _quarantine.name_the_file(e, path)
                if hook is None:
                    raise
                _quarantine.reraise_environment(e)
                hook(None, _quarantine.error_class(e), _quarantine.describe(e, diag))
                set_aside.add(path)
                return _serde.build_error_tile(str(e), _encode.CELLID_FRESH)

        at = 0
        for out in tile_batches.materialize_batches(
            [batch], cap_bytes=self._read_cap, decode=decode
        ):
            n = out.num_rows
            tiles, srcs = out.column("tile"), sources[at : at + n]
            keep = [p not in set_aside for p in partition.file_paths[at : at + n]]
            at += n
            if not all(keep):
                tiles = tiles.filter(pa.array(keep, pa.bool_()))
                srcs = [s for s, k in zip(srcs, keep) if k]
            if srcs:
                yield pa.RecordBatch.from_arrays(
                    [pa.array(srcs, want.field("source").type), tiles], schema=want
                )

    def _whole_file_tile(self, tile: dict, cap_bytes) -> dict:
        """The materialized row of a whole file: a GTiff passes through as the file's own bytes (no decode, colormaps
        and masks kept), any other driver is re-encoded as a GTiff. Refused over the read cap before the bytes are
        read, and over the 2 GiB cell limit."""
        from databricks.labs.gbx.pyrx import tile_batches

        path = tile["path"]
        size, tile_crs, width, height, driver, bands, dtype, compression = (
            _whole_file_header(path)
        )
        est = _estimate_tile_bytes(width, height, bands, "float32", size)
        if est > _MAX_TILE_BYTES:
            raise ValueError(
                f"raster {path} is ~{est // (1024 * 1024)} MB "
                f"as a single tile, which exceeds the ~2 GB Spark cell limit; "
                f"set the reader option sizeInMB=<n> (a positive MB value) to "
                f"tile it into smaller pieces."
            )
        # a GeoTIFF's own bytes stand for it unless a sidecar beside it changes its CRS or NoData (an .aux.xml)
        passthrough = driver == "GTiff" and not _env.sidecars_alter_open(path)
        held = (
            size
            if passthrough
            else _estimate_tile_bytes(width, height, bands, dtype, size)
        )
        tile_batches.refuse_over_cap(held, cap_bytes, "the tile")
        if passthrough:
            cellid, raster_bytes, meta = _encode.passthrough_tile(
                path,
                width,
                height,
                source_path=path,
                all_parents="",
                compression=compression,
            )
        else:
            with _RASTER_STAGE.use(path) as local_path:
                with _env.capped_block_cache(budget.block_cache_bytes(self.strategy)):
                    with open_raster(local_path) as ds:
                        cellid, raster_bytes, meta = _encode.encode_tile(
                            ds,
                            window=(0, 0, width, height),
                            source_path=path,
                            all_parents="",
                            tile_format="gtiff",
                        )
        meta["tile_byte_size"] = str(len(raster_bytes))
        return {
            "cellid": int(cellid),
            "raster": raster_bytes,
            "path": path,
            "path_mode": None,
            "window": {
                "col_off": 0,
                "row_off": 0,
                "width": int(width),
                "height": int(height),
            },
            "clip_polygon": None,
            "clip_crs": None,
            "crs": tile_crs,
            "metadata": meta,
        }

    # ------------------------------------------------------------------
    # Legacy path (backward compat with tests that use _FilePartition directly)
    # ------------------------------------------------------------------
    def _read_legacy(self, partition: "_FilePartition") -> Iterator[Tuple]:
        """Reproduce original one-file-yields-all-tiles behaviour for _FilePartition."""

        source = _listing.to_spark_uri(partition.file_path)

        size_bytes = os.path.getsize(partition.file_path)
        with open_raster(partition.file_path) as ds:
            width, height, driver = ds.width, ds.height, ds.driver
            bands = ds.count
            itemsize = _numpy_itemsize(ds.dtypes[0])
            whole = partition.budget_bytes <= 0 or (
                width * height * bands * itemsize <= partition.budget_bytes
            )
            if whole:
                est = _estimate_tile_bytes(
                    width, height, bands, ds.dtypes[0], size_bytes
                )
                if est > _MAX_TILE_BYTES:
                    raise ValueError(
                        f"raster {partition.file_path} is ~{est // (1024 * 1024)} MB "
                        f"as a single tile, which exceeds the ~2 GB Spark cell limit; "
                        f"set the reader option sizeInMB=<n> (a positive MB value) to "
                        f"tile it into smaller pieces."
                    )
            if whole and driver == "GTiff":
                compression = str(ds.profile.get("compress") or "DEFLATE").upper()
                cellid, raster_bytes, meta = _encode.passthrough_tile(
                    partition.file_path,
                    width,
                    height,
                    source_path=partition.file_path,
                    all_parents="",
                    compression=compression,
                )
                # Add tile_size metadata (materialized raster byte length).
                meta["tile_byte_size"] = str(len(raster_bytes))
                yield (
                    source,
                    _v2_tile_row(
                        cellid,
                        raster_bytes,
                        path=partition.file_path,
                        window=(0, 0, width, height),
                        metadata=meta,
                    ),
                )
                return
            tiled = bool(ds.profile.get("tiled", False))
            blockxsize = ds.profile.get("blockxsize")
            blockysize = ds.profile.get("blockysize")

        staged_dir = new_local_temp_dir("gbx_raster_")
        try:
            local_path = os.path.join(
                staged_dir,
                os.path.basename(partition.file_path) or "raster.tif",
            )
            with (
                open(partition.file_path, "rb") as _src,
                open(local_path, "wb") as _dst,
            ):
                shutil.copyfileobj(_src, _dst, length=8 * 1024 * 1024)
            with open_raster(local_path) as ds:
                if whole:
                    plan_tiles = [(0, 0, width, height)]
                else:
                    plan = budget.plan_layout(
                        width,
                        height,
                        bands,
                        itemsize,
                        tiled,
                        blockxsize,
                        blockysize,
                        partition.budget_bytes,
                    )
                    if plan.degraded:
                        logger.warning(
                            "raster %s: layout plan hit the 512-tile cap; some tiles "
                            "may exceed the decoded-memory budget.",
                            partition.file_path,
                        )
                    plan_tiles = plan.tiles
                for col, row, w, h in plan_tiles:
                    cellid, raster_bytes, meta = _encode.encode_tile(
                        ds,
                        window=(col, row, w, h),
                        source_path=partition.file_path,
                        all_parents="",
                        tile_format="gtiff",
                    )
                    # Add tile_size metadata (materialized raster byte length).
                    meta["tile_byte_size"] = str(len(raster_bytes))
                    yield (
                        source,
                        _v2_tile_row(
                            cellid,
                            raster_bytes,
                            path=partition.file_path,
                            window=(col, row, w, h),
                            metadata=meta,
                        ),
                    )
        finally:
            shutil.rmtree(staged_dir, ignore_errors=True)


class RasterGbxDataSource(DataSource):
    @classmethod
    def name(cls) -> str:
        return "raster_gbx"

    def schema(self) -> StructType:
        return reader_schema_v2()

    def reader(self, schema: StructType) -> DataSourceReader:
        return RasterGbxReader(self.options)

    def writer(
        self, schema: StructType, overwrite: bool
    ) -> "DataSourceWriter":  # noqa: F821
        from pyspark.sql.datasource import DataSourceWriter  # noqa: F401

        from databricks.labs.gbx.ds.writer import RasterGbxWriter

        path = self.options.get("path")
        if not path:
            raise ValueError("raster_gbx writer requires an output path (.save(path)).")
        # Resolve the compression surface.
        # ``compress`` is the canonical option; ``cogCompression`` is a
        # deprecated alias retained for back-compat. When both are supplied,
        # ``compress`` wins.
        _compress = self.options.get("compress")
        _cog_compression_alias = self.options.get("cogCompression")
        if _compress is None and _cog_compression_alias is not None:
            _compress = _cog_compression_alias.lower()
        if _compress is None:
            _compress = "auto"
        _compress_level_raw = self.options.get("compressLevel")
        _compress_level = (
            int(_compress_level_raw) if _compress_level_raw is not None else None
        )
        _predictor_raw = self.options.get("predictor")
        _predictor = int(_predictor_raw) if _predictor_raw is not None else None
        return RasterGbxWriter(
            path,
            schema,
            overwrite,
            name_col=self.options.get("nameCol"),
            ext=self.options.get("ext", "tif"),
            force_driver=None,
            cog=str(self.options.get("cog", "false")).lower() == "true",
            cog_blocksize=int(self.options.get("cogBlockSize", "512")),
            cog_overview_resampling=self.options.get(
                "cogOverviewResampling", "AVERAGE"
            ),
            compress=_compress,
            compress_level=_compress_level,
            predictor=_predictor,
        )


# ---------------------------------------------------------------------------
# read_tiles_table: read a tile index (tilesTable) with the caller's session
# ---------------------------------------------------------------------------

# Readers that take a tile index: the catch-all and the two that extend it.
_TILE_INDEX_FORMATS = ("raster_gbx", "gtiff_gbx", "cog_gbx")

# The columns of a tile index that _partitions_from_tile_rows reads; the rest of the
# table (FILE columns included) is not sent through Arrow.
_TILE_INDEX_COLUMNS = ("path", "window", "col_off", "row_off", "width", "height")

# Most tasks read_tiles_table uses by default: more only adds shuffle and scheduling work.
# The default is two tasks per index row up to this many. Tiles are assigned to tasks by a
# hash of the tile, so several share a task while others get none; twice as many tasks as
# rows leaves fewer tasks without a tile and fewer tiles to a task than one task per row.
_DEFAULT_MAX_TASKS = 256

# Tile-index rows decoded at a time: a path-only row cut into windows (tileSize,
# sizeInMB) fans out, so this bounds the partitions held in memory at once.
_PLAN_CHUNK_ROWS = 256

# One row per reader partition: its source path and the pickled partition.
_TILE_PLAN_SCHEMA = StructType(
    [StructField("path", StringType(), True), StructField("part", BinaryType(), True)]
)


def _plan_tile_index(reader, budget_bytes: int):
    """``mapInArrow`` function: tile-index rows -> one ``(path, part)`` row per reader
    partition, decoded by the reader that ``spark.read`` would have used."""
    import pickle

    import pyarrow as pa

    out = _arrow_schema(_TILE_PLAN_SCHEMA)

    def _plan(batches):
        for batch in batches:
            rows = batch.to_pylist()
            for i in range(0, len(rows), _PLAN_CHUNK_ROWS):
                parts = reader._plan_tile_rows(
                    rows[i : i + _PLAN_CHUNK_ROWS], budget_bytes
                )
                if parts:
                    yield pa.RecordBatch.from_arrays(
                        [
                            pa.array([p.file_path for p in parts], pa.string()),
                            pa.array([pickle.dumps(p) for p in parts], pa.binary()),
                        ],
                        schema=out,
                    )

    return _plan


def _read_tile_parts(reader, schema: StructType):
    """``mapInArrow`` function: planned ``(path, part)`` rows -> the reader's rows."""
    import pickle

    from databricks.labs.gbx.ds.paths import _read_partition

    def _read(batches):
        want = _arrow_schema(schema)
        for batch in batches:
            for blob in batch.column("part").to_pylist():
                part = pickle.loads(blob)
                # A tile whose file is gone fails the read, as it does in the reader.
                yield from _read_partition(
                    reader, part, part.file_path, None, schema, want, False
                )

    return _read


def _arrow_schema(schema: StructType):
    from databricks.labs.gbx.ds.paths import _arrow_schema as arrow_schema

    return arrow_schema(schema)


def read_tiles_table(
    spark,
    table: str,
    options: Optional[dict] = None,
    *,
    format: str = "raster_gbx",
    num_partitions: Optional[int] = None,
):
    """Read the tiles a Delta tile index lists, with the caller's session.

    ``spark.read.format("raster_gbx").option("tilesTable", table)`` cannot read the table:
    the read is planned in a worker that has no Spark session. This function reads the
    table with ``spark``, decodes its rows into tiles exactly as the reader decodes a
    ``tilesTable`` (``path`` plus a ``window`` struct or flat ``col_off``, ``row_off``,
    ``width`` and ``height`` columns, or whole files), and returns what the reader returns:
    a DataFrame of ``(source, tile)``. Nothing is collected to the driver: the table is
    decoded and read in tasks.

    ``options`` are the reader's options, as on the Raster Reader page: ``virtualTiles``,
    ``versionAsOf`` or ``timestampAsOf`` (read a pinned version of the table),
    ``skipOrdering``, ``sizeInMB``, ``tileSize`` and the others. ``format`` is
    ``"raster_gbx"``, ``"gtiff_gbx"`` or ``"cog_gbx"``.

    The tiles are spread across tasks by tile, not by source file: two tasks per index row,
    up to 256 (a row cut into several tiles by ``tileSize`` or ``sizeInMB`` counts once), or
    ``num_partitions`` tasks when given. A tile goes to the task its hash picks, so the tiles of
    one source file are read in parallel, and some tasks hold several tiles while others hold
    none. Inside each task the tiles are ordered by source path, so those of one source that
    share a task are read one after another (``skipOrdering`` of ``"true"`` leaves that order
    out). A tile whose file is missing fails the read.

    Uses only ``spark.read`` and DataFrame operations (Spark Connect and Serverless safe).
    """
    name = (format or "").strip().lower()
    name = name if name.endswith("_gbx") else name + "_gbx"
    if name not in _TILE_INDEX_FORMATS:
        raise ValueError(
            f"read_tiles_table reads a tile index with {', '.join(_TILE_INDEX_FORMATS)}; "
            f"got {format!r}. Fix: pass one of those as format."
        )
    from databricks.labs.gbx.ds.paths import resolve_format

    # Spark hands a reader its options case-insensitively; so does this.
    source = resolve_format(name)(
        CaseInsensitiveDict({**(options or {}), "path": "/", "tilesTable": table})
    )
    schema = source.schema()
    reader = source.reader(schema)
    # the tile rows are planned on the workers: the driver's remote-path switch goes with the reader
    reader._gbx_remote_allowed = driver_switch()
    budget_bytes = _resolved_budget(reader.size_mib, reader.strategy)

    index = _read_tile_index(spark, table, reader.version_as_of, reader.timestamp_as_of)
    if "path" not in index.columns:
        raise ValueError(
            f"{name}: the tile index {table!r} has no 'path' column (it has "
            f"{index.columns}). Fix: read a table with one row per tile and a 'path' "
            "column."
        )
    index = index.select(*[c for c in _TILE_INDEX_COLUMNS if c in index.columns])
    planned = index.mapInArrow(
        _plan_tile_index(reader, budget_bytes), _TILE_PLAN_SCHEMA
    )
    # Tiles spread by the per-tile key over two tasks per index row (up to the cap). An
    # explicit count, repartition(N, column): the Serverless fan-out rule, and AQE does
    # not coalesce it.
    tasks = (
        int(num_partitions)
        if num_partitions
        else max(1, min(2 * index.count(), _DEFAULT_MAX_TASKS))
    )
    planned = planned.repartition(tasks, "part")
    if not reader.skip_ordering:
        planned = planned.sortWithinPartitions("path")
    return planned.mapInArrow(_read_tile_parts(reader, schema), schema)
