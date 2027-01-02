"""Decoded-memory budget resolution + layout-aware tile geometry.

`splitStrategy` resolves to a per-tile DECODED-byte budget; `plan_layout`
turns that budget into concrete windows honoring physical layout (row-bands
for striped sources, block-snapped grid for tiled). Budget math is always on
decoded size (w*h*bands*itemsize), never encoded bytes.
"""

from __future__ import annotations

import functools
import math
import os
import sys
from dataclasses import dataclass
from typing import List, Optional, Tuple

_MIB = 1024 * 1024


def peak_rss_mib() -> Optional[float]:
    """Process peak RSS in MiB for diagnostics only (never a budget input); None if unmeasurable."""
    try:
        import resource  # POSIX only: imported here so the package imports without it

        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        # darwin reports bytes, linux KiB
        return rss / _MIB if sys.platform == "darwin" else rss / 1024
    except (
        Exception
    ):  # noqa: BLE001 — no resource module, or getrusage failed: try psutil
        pass
    try:
        import psutil

        info = psutil.Process().memory_info()
        return float(getattr(info, "peak_wset", None) or info.rss) / _MIB
    except Exception:  # noqa: BLE001 — diagnostics must never raise
        return None


# serverless: 64 MiB decoded/tile fallback (when no cgroup limit is detectable).
# The Serverless PySpark UDF has a hard 1 GB memory cap. With one-tile-per-partition
# each task encodes exactly ONE tile, so the constraint is the single-tile encode PEAK
# plus Serverless worker overhead (Spark/Arrow/GDAL working set, ~350+ MiB) — NOT tile
# count or concurrency.  Empirically bisected on an 8-core Serverless worker (0.5 GiB
# striped source): 96 MiB/tile passes, 128 MiB fails.  64 MiB is chosen for ~50% margin
# under the proven-safe 96, absorbing multiband/dtype/worker-size and encode-peak
# variation.  When the cgroup memory limit is readable (K8s pods), 15% of the pod limit
# is used instead (floor: 32 MiB).
# classic has no UDF cap (bounded by executor memory); its larger budget is fine on
# typical instances — very large tiles carry a ~10x encode-peak multiplier, so small
# classic executors may need a smaller sizeInMB override.
_BUDGETS = {"serverless": 64 * _MIB, "classic": 1536 * _MIB, "none": 0}
# A Unity Catalog function decodes a tile within the Serverless worker's cap whatever the compute: the sandbox's own
# memory is not published, and 64 MiB is what a Serverless task has been measured to hold. One value for every UC tile
# function (uc.tier_b); a tile decoded over it is refused with a Fix, never truncated.
UC_DECODED_CAP = _BUDGETS["serverless"]
# The Unity Catalog functions that read a tile in windows (gbx_rst_retile, gbx_rst_maketiles, gbx_rst_tooverlappingtiles)
# decode it up to this size: they hold one window, never the whole raster. Measured on Serverless and a SQL warehouse: a
# retile of 16, 64 and 256 MiB decoded passes. A function that decodes a whole tile or a whole band (avg, clip,
# separatebands) keeps UC_DECODED_CAP; a window is held to UC_DECODED_CAP too (uc.forms).
UC_WINDOWED_DECODED_CAP = 256 * _MIB
_MAX_TILES = 512

# cgroup memory-limit paths (worker-safe: readable from any Spark task on Linux)
_CGROUP_V2_MEM = "/sys/fs/cgroup/memory.max"
_CGROUP_V1_MEM = "/sys/fs/cgroup/memory/memory.limit_in_bytes"
_1_TIB = 1024 * _MIB * 1024  # treat > 1 TiB as "unlimited"


def _read_cgroup_file(path: str) -> str:
    """Read and return the stripped contents of a cgroup file. Seam for tests."""
    with open(path) as fh:
        return fh.read().strip()


def _cgroup_task_limit_bytes() -> Optional[int]:
    """Return the cgroup memory limit for this task (worker-safe).

    Does NOT call _assert_driver; does NOT read /proc/meminfo.
    Tries cgroup v2 (/sys/fs/cgroup/memory.max) first, then cgroup v1
    (/sys/fs/cgroup/memory/memory.limit_in_bytes).  Returns None when the
    limit is effectively unlimited or all cgroup files are unreadable.
    Never raises.
    """
    for path in (_CGROUP_V2_MEM, _CGROUP_V1_MEM):
        try:
            raw = _read_cgroup_file(path)
        except OSError:
            continue
        if raw == "max":
            # cgroup v2 unlimited sentinel
            return None
        try:
            val = int(raw)
        except ValueError:
            continue
        # cgroup v1 uses 2^63-ish (~9.2e18) as the unlimited sentinel;
        # also treat any value above 1 TiB as effectively unlimited.
        if val > _1_TIB:
            return None
        return val
    return None


# The environment keys a classic cluster sets and Serverless does not. Tests that fake a compute kind read
# these names from here, so the names stay in this one file.
CLASSIC_MEMORY_ENV = ("SPARK_WORKER_MEMORY", "SPARK_EXECUTOR_MEMORY")


def runtime_kind() -> str:
    """Driver-side runtime probe (NO Spark API). Defaults to 'serverless' (safe)."""
    if os.environ.get("IS_SERVERLESS", "").lower() in ("true", "1"):
        return "serverless"
    # Classic clusters expose an executor/worker memory env; Serverless does not.
    if any(os.environ.get(k) for k in CLASSIC_MEMORY_ENV):
        return "classic"
    return "serverless"


def resolve_strategy(strategy: str) -> str:
    s = (strategy or "auto").strip().lower()
    if s == "auto":
        return runtime_kind()
    if s not in _BUDGETS:
        raise ValueError(
            f"splitStrategy must be one of auto|serverless|classic|none; got '{strategy}'"
        )
    return s


# The session key of the read cap: the decoded size, in bytes, a materialized tile may have where a function reads its
# bytes (the JVM's RasterDriver.readFromBytes and the light _serde.open_tile). It lives here, not in ds, so the heavy
# tier's registrar can name it without importing the light readers (rasterio).
READ_CAP_KEY = "spark.databricks.labs.gbx.read_cap"


def decoded_budget_bytes(strategy: str) -> int:
    s = resolve_strategy(strategy)
    if s == "serverless":
        limit = _cgroup_task_limit_bytes()
        if limit is not None:
            return max(int(limit * 0.15), 32 * _MIB)
        return _BUDGETS["serverless"]
    return _BUDGETS[s]


# A Zarr read cuts its work into units (one task each). The decoded budget above is the most a task may hold, not
# the size to cut by: on a classic cluster (1536 MiB) it put a 1 GB read in one task and a 10 GB read in seven. A
# unit is cut to this decoded size instead, and to no more than the budget. MEASURED locally on a 100 MB county
# read: one task 0.81 s, 16 MiB tasks (7) 0.57 s, 4 MiB tasks (35) 1.21 s.
ZARR_READ_UNIT_TARGET = 16 * _MIB
# A read too small for every slot to get a 16 MiB unit is spread over the slots, but never into units below this:
# under it a task costs more to start than to run.
ZARR_READ_UNIT_FLOOR = 4 * _MIB


def read_unit_bytes(budget: int, total: int, slots: int = 1) -> int:
    """Decoded bytes a Zarr read unit may hold: the target, lowered towards ``total / slots`` (so each of ``slots``
    task slots gets a unit) but not below the floor, and never above ``budget``, the memory cap of a task.
    ``total`` is the decoded bytes of everything the read touches."""
    even = -(-max(0, int(total)) // max(1, int(slots)))
    want = min(ZARR_READ_UNIT_TARGET, max(ZARR_READ_UNIT_FLOOR, even))
    return max(1, min(int(budget), want))


# rasterio's names for GDAL's complex integer types, which numpy has no dtype of
_COMPLEX_INT_SIZES = {"complex_int16": 4, "complex_int32": 8}


def grid_bytes(width: int, height: int, dtypes) -> int:
    """The decoded size of a raster of this grid, one entry of ``dtypes`` per band: width x height x the type size."""
    import numpy as np

    pixels = int(width) * int(height)
    return sum(
        pixels * (_COMPLEX_INT_SIZES.get(name) or np.dtype(name).itemsize)
        for name in dtypes
    )


def decoded_bytes(ds) -> int:
    """The decoded size of an open raster, from its header: width x height x the type size of each band."""
    return grid_bytes(ds.width, ds.height, ds.dtypes)


def size_text(n: int) -> str:
    """A byte count as the refusal texts print it: whole MiB, or KiB under one MiB."""
    return f"{n >> 20} MiB" if n >= (1 << 20) else f"{n >> 10} KiB"


def tile_read_cap() -> int:
    """Worker side: the decoded size, in bytes, a materialized tile may have where its bytes are read: the cap the
    registration carried (:func:`session_read_cap`), else this process's decoded budget (``decoded_budget_bytes``).
    It lives here, free of pyspark, so a function that runs in a Unity Catalog sandbox can read it.
    """
    from databricks.labs.gbx._gdal_policy import carried_read_cap

    carried = carried_read_cap()
    return carried if carried is not None else process_read_cap()


def _worker_knows_its_memory() -> bool:
    """Whether this process has a memory signal of its own: a classic worker's memory environment, the Serverless flag,
    or a task cgroup limit. A worker of standard access mode (Spark Connect over classic compute) has none.
    """
    return (
        any(os.environ.get(k) for k in CLASSIC_MEMORY_ENV)
        or os.environ.get("IS_SERVERLESS", "").lower() in ("true", "1")
        or _cgroup_task_limit_bytes() is not None
    )


def call_decoded_budget() -> int:
    """Worker side: the decoded bytes one call may hold, its inputs and its output together (the GDAL spec engine's
    budget): the cap the registration carried (:func:`session_read_cap`), no more than this process's decoded budget
    (``decoded_budget_bytes("auto")``) where it has a memory signal of its own; that budget where nothing is carried. A
    worker of standard access mode (Spark Connect over classic compute) reads neither ``SPARK_WORKER_MEMORY`` nor a
    cgroup limit, so its own budget would be Serverless's 64 MiB: the carried cap, the classic budget there, is the one
    that holds. Where the worker can tell its own budget, a read cap lowered on the driver lowers what one call may hold,
    and one raised there does not raise it.
    """
    from databricks.labs.gbx._gdal_policy import carried_read_cap

    carried = carried_read_cap()
    if carried is None:
        return decoded_budget_bytes("auto")
    if _worker_knows_its_memory():
        return min(carried, decoded_budget_bytes("auto"))
    return carried


# One cell of a raster->grid partial call, as the Arrow struct (band INT, cellid BIGINT, count, sum, m2, min, max DOUBLE).
PARTIAL_STRUCT_BYTES = 4 + 8 + 5 * 8
# The cells of one call are held as columns and then as the Arrow array handed back, about the output's size once (see
# ``_transport._list_of_structs``), on a task that already holds a few hundred MB: the cells of a call may be this many
# times the decoded bytes a call may hold. 256 MiB on Serverless (about 5 M cells); six GiB on a classic cluster.
PARTIAL_OUTPUT_FACTOR = 4


def partial_output_cap_bytes() -> int:
    """Worker side: the most bytes the cells of ONE raster->grid partial call may take (``PARTIAL_OUTPUT_FACTOR`` times
    ``call_decoded_budget``)."""
    return PARTIAL_OUTPUT_FACTOR * call_decoded_budget()


def carried_or(cap: Optional[int]) -> Optional[int]:
    """Worker side: the cap the registration carried (:func:`session_read_cap`) when one is carried, else *cap* (a cap the
    function was built with on the driver). A virtual tile's window is judged by the same read cap as a tile's bytes.
    """
    from databricks.labs.gbx._gdal_policy import carried_read_cap

    carried = carried_read_cap()
    return carried if carried is not None else cap


@functools.lru_cache(maxsize=1)
def process_read_cap() -> int:
    """This process's decoded budget, read once (it reads the task's cgroup limit on Serverless)."""
    return decoded_budget_bytes("auto")


def read_cap_refusal(decoded: int, cap: int) -> str:
    """The reason of a tile decoded over the read cap, the same text on every level (the JVM's TileBytes)."""

    return (
        f"the tile is {size_text(decoded)} decoded, over this compute's read cap ({size_text(cap)}). "
        "Fix: retile it first (gbx_rst_retile) so each tile is smaller"
    )


class StageTooLargeError(Exception):
    """Raised when a source file exceeds ``GBX_STAGE_MAX_BYTES`` and cannot be staged, or a window decodes over a cap.

    Callers (grouped-exec, scalar UDF paths) catch ``Exception`` and degrade
    gracefully (return None / fall back to header), so this is intentionally a
    plain ``Exception`` subclass. Defined here, in the light core, so a Unity Catalog handler can raise and catch it
    without importing PySpark, and stay importable in any Python environment; ``ds.file_gbx`` re-exports it.
    """


class WindowOverReadCap(ValueError):
    """A window of a virtual tile, or a materialized tile, would be decoded over the read cap (the reason and Fix every level gives)."""


def refuse_window_over_cap(width: int, height: int, dtypes) -> None:
    """Raise :class:`WindowOverReadCap` when a window of ``width`` x ``height`` pixels, one entry of ``dtypes`` per band,
    is about to be decoded into memory over the read cap (:func:`tile_read_cap`). The gate of a virtual tile, which
    carries no bytes for ``_serde.open_tile`` to judge: it is called where the window is read out of its file, from the
    header alone, before a pixel is read.
    """
    decoded, cap = grid_bytes(width, height, dtypes), tile_read_cap()
    if decoded > cap:
        raise WindowOverReadCap(read_cap_refusal(decoded, cap))


# A table function that cuts one tile into pieces (rst_retile, rst_tooverlappingtiles, rst_maketiles) hands every piece of that
# input back at once: PySpark's Arrow UDTF makes one DataFrame of all the rows one call yields. Pieces with their pixels are about
# the input's decoded size together; past this the Python worker runs out of memory and dies (a 23 km NAIP window, 5.8 GB, did on
# Serverless; a 10 km one, 1.2 GB, did not). A virtual input is cut into virtual pieces and holds nothing; this bounds the rest.
SPLIT_HOLD_MAX_BYTES = 2048 * _MIB


def split_hold_ceiling() -> int:
    """The most decoded bytes one call of a splitting table function may hand back with their pixels (`SPLIT_HOLD_MAX_BYTES`, or
    the `GBX_SPLIT_HOLD_MAX_BYTES` environment variable)."""
    v = os.environ.get("GBX_SPLIT_HOLD_MAX_BYTES", "").strip()
    return int(v) if v.isdigit() and int(v) > 0 else SPLIT_HOLD_MAX_BYTES


class SplitOverHold(ValueError):
    """A tile whose pieces, with their pixels, are over what one call of a splitting table function can hand back."""


def refuse_split_over_hold(ds, fn: str) -> None:
    """Raise :class:`SplitOverHold` when the pieces of ``ds`` (its decoded size) are over :func:`split_hold_ceiling`."""
    decoded, ceiling = decoded_bytes(ds), split_hold_ceiling()
    if decoded > ceiling:
        raise SplitOverHold(
            f"{fn}: the tile is {size_text(decoded)} decoded, and its pieces come back from one call together, over the "
            f"{size_text(ceiling)} a call can hold. Fix: read the raster as windows with the raster_gbx reader "
            "(spark.read.format('raster_gbx').option('tileSize', ...) or option('windows', ...)), one row a window, or give "
            "this function a tile of a file (gbx_rst_fromfile of its path), whose pieces are cut as windows of the file"
        )


def over_read_cap(ds) -> Optional[str]:
    """The refusal (reason and Fix, the text every level gives) when ``ds`` is decoded over the read cap, else None."""
    decoded, cap = decoded_bytes(ds), tile_read_cap()
    return read_cap_refusal(decoded, cap) if decoded > cap else None


# GDAL's raster block cache, for the sites that cap it (the raster reader's opens, the STAC window
# download, the COG file conversion; all through ``_env.capped_block_cache``). Left alone it is a
# share of the machine's RAM, which on a Serverless task is far more than the task may hold.
# Those sites take a share of the tile budget instead: sequential reads of one window need to keep a
# few blocks, not the window, so 1/16 of the decoded bytes a tile may take, and never more than
# _BLOCK_CACHE_MAX. The streaming COG copy passes a lower ceiling (STREAMING_BLOCK_CACHE_MAX):
# the memory of that copy, and of the streamed merge built on it, grows with its cache.
_BLOCK_CACHE_SHARE = 16
_BLOCK_CACHE_MAX = 128 * _MIB
STREAMING_BLOCK_CACHE_MAX = 4 * _MIB
# GDAL's cache holds a block at a time at the least: a block of a 512-pixel float32 tile is 1 MiB, and a cache smaller
# than the block being read thrashes (the same block read again for each of its rows). A fold within a tiny budget (the
# rows that lower the cap to a few hundred bytes) still gets this much.
_BLOCK_CACHE_MIN = 1 * _MIB


def block_cache_bytes(
    strategy: str = "auto", *, ceiling: int = _BLOCK_CACHE_MAX
) -> int:
    """Size in bytes for GDAL's block cache in a block of work that reads one tile.

    ``strategy`` is the one :func:`decoded_budget_bytes` takes. ``none`` (no tile splitting)
    says nothing about memory, so it is sized for the runtime it runs on (``auto``).
    """
    s = resolve_strategy(strategy)
    if s == "none":
        s = runtime_kind()
    return block_cache_for(decoded_budget_bytes(s), ceiling=ceiling)


# A call that streams its output (a band calculation is bound by this; a warp is not) still holds its inputs' bytes and
# its output tile: the bytes it may hold are this share of the task's memory, the rest being the Python process, Spark's
# buffers and GDAL.
_STREAMED_HOLD_SHARE = 2


def streamed_hold_ceiling() -> int:
    """Worker side: the most bytes a streamed call may hold of its inputs (their encoded bytes, copied into GDAL's
    memory) and its output tile: ``1 / _STREAMED_HOLD_SHARE`` of the task's memory: half the task's cgroup limit
    (:func:`_cgroup_task_limit_bytes`) where it is readable, else half the classic decoded budget, the largest one this
    module holds (768 MiB). Only the band math that streams (``raster calc``) is bound by it; a streamed warp is not.
    Never RAM-probed (a worker's ``/proc/meminfo`` reports the node).
    """
    limit = _cgroup_task_limit_bytes() or _BUDGETS["classic"]
    return limit // _STREAMED_HOLD_SHARE


def streaming_cache_bytes(budget_bytes: int, held_bytes: int) -> int:
    """Size in bytes for GDAL's block cache in a GDAL spec engine call that streams its raster (a file read by its path,
    or a reprojection over its decoded budget): what the call's budget leaves after what it holds (``held_bytes``),
    under ``_BLOCK_CACHE_MAX``, and never less than :func:`block_cache_bytes`. A budget of 0 (none) gets the ceiling.

    GDAL's line-at-a-time algorithms (the viewshed) read across the whole window, so one line touches a row of the
    source's blocks. A cache smaller than that row decodes each block again for each of its lines: a 4393-pixel-wide
    window of 512-pixel float32 blocks needs 10 MiB, and the 4 MiB share took minutes on Serverless where it fits
    in seconds.
    """
    spare = (
        _BLOCK_CACHE_MAX
        if not budget_bytes
        else max(0, int(budget_bytes) - int(held_bytes))
    )
    return max(block_cache_bytes(), min(_BLOCK_CACHE_MAX, spare))


def block_cache_for(budget_bytes: int, *, ceiling: int = _BLOCK_CACHE_MAX) -> int:
    """Size in bytes for GDAL's block cache in a fold that works within ``budget_bytes`` (the same share of it as
    :func:`block_cache_bytes` takes of a tile budget): the many members a fold keeps open are read a window at a
    time, and their blocks must not pile up to the machine's default cache. Never less than one block of a large tile
    (1 MiB), whatever the budget, unless the ceiling is lower."""
    share = max(_BLOCK_CACHE_MIN, int(budget_bytes) // _BLOCK_CACHE_SHARE)
    return min(int(ceiling), share)


# A pass that masks, copies or writes a raster a band of rows at a time (a clip, a window read written as a GeoTIFF)
# holds one band of this many decoded bytes, and the raster only as the compressed file it writes. Reading a window
# whole and then copying it through a mask held it three or four times over: a 27 MiB scene band took about 100 MiB.
STRIP_BYTES = 4 * _MIB


def strip_rows(width: int, bands: int, itemsize: int, block_rows: int = 1) -> int:
    """Rows in one band of a strip pass (:data:`STRIP_BYTES` decoded, at least one block row): a whole number of the
    source's block rows, so no block is decoded twice by neighbouring bands."""
    row_bytes = max(1, int(width) * int(bands) * int(itemsize))
    block_rows = max(1, int(block_rows))
    rows = max(1, STRIP_BYTES // row_bytes)
    return max(block_rows, rows // block_rows * block_rows)


# A source's blocks are at least this many rows high when a strip pass sizes the cache it reads them through: a VRT declares blocks of
# 128 rows over sources whose own blocks are 512 rows high, and the cache must hold the source's.
_SOURCE_BLOCK_ROWS = 512


# The share of what a task may hold (streamed_hold_ceiling) a strip read's block cache may take, as a divisor.
_STRIP_CACHE_SHARE = 4


def strip_cache_bytes(
    width: int, bands: int, itemsize: int, block_rows: int = 1
) -> int:
    """Size in bytes for GDAL's block cache while a window is read in strips (``strip_rows``) and written: four rows of source
    blocks across the window, every band of them (the strip's blocks, the next strip's, and the blocks a seam or an unaligned
    edge adds). A cache smaller than one row of blocks decodes each block again for each strip that touches it (a 2,647-pixel
    window of a four-band mosaic of 512-pixel blocks needs 5.4 MiB a row, 22 MiB held; the 4 MiB share read 8 times the bytes
    the window holds and took three times the cpu). Sources with blocks up to 1,024 rows high fit (the floor is 512 rows, four
    of them are two block rows of 1,024).

    At most ``_BLOCK_CACHE_MAX`` and at most ``1 / _STRIP_CACHE_SHARE`` of what the task may hold (``streamed_hold_ceiling``: a
    quarter of half its memory), so a small task never holds a large window's worth of blocks beside the strip and the output;
    never less than :func:`block_cache_bytes`.
    :func:`~databricks.labs.gbx.pyrx.core.compression.write_gtiff` caps the cache at the larger of this and
    :func:`block_cache_bytes`."""
    rows = max(int(block_rows), _SOURCE_BLOCK_ROWS)
    need = 4 * int(width) * int(bands) * int(itemsize) * rows
    ceiling = min(_BLOCK_CACHE_MAX, streamed_hold_ceiling() // _STRIP_CACHE_SHARE)
    return max(block_cache_bytes(), min(ceiling, need))


def row_cache_bytes(ds) -> int:
    """Size in bytes for GDAL's block cache while windows of *ds* are read left to right, row of windows by row of
    windows (a retile): one row of its blocks, so a block is decoded once for the windows it spans, never the whole
    raster. At least :func:`block_cache_bytes`, at most the ceiling the other readers take (``_BLOCK_CACHE_MAX``).
    """
    import numpy as np

    block_w, block_h = (int(v) for v in ds.block_shapes[0][::-1])
    itemsize = max(
        (_COMPLEX_INT_SIZES.get(n) or np.dtype(n).itemsize) for n in ds.dtypes
    )
    across = -(-int(ds.width) // max(1, block_w))
    row = across * block_w * block_h * itemsize * int(ds.count)
    return max(block_cache_bytes(), min(_BLOCK_CACHE_MAX, row))


@dataclass(frozen=True)
class LayoutPlan:
    tiles: List[Tuple[int, int, int, int]]  # (col_off, row_off, w, h)
    degraded: bool


def _row_bands(width, height, per_row_bytes, budget_bytes, max_tiles):
    rows_per_band = max(1, budget_bytes // max(1, per_row_bytes))
    n = math.ceil(height / rows_per_band)
    degraded = False
    if n > max_tiles:
        rows_per_band = math.ceil(height / max_tiles)
        n = math.ceil(height / rows_per_band)
        degraded = True
    tiles = []
    row = 0
    while row < height:
        h = min(rows_per_band, height - row)
        tiles.append((0, row, width, h))
        row += rows_per_band
    return LayoutPlan(tiles=tiles, degraded=degraded)


def _block_grid(width, height, bytes_per_px, budget_bytes, bx, by, max_tiles):
    # Power-of-4 rounds until per-tile decoded bytes <= budget or tile cap hit.
    decoded = width * height * bytes_per_px
    k = 0
    degraded = False
    while (decoded >> (2 * k)) > budget_bytes:
        if (1 << (2 * (k + 1))) > max_tiles:
            degraded = True
            break
        k += 1
    n = 1 << k
    # Snap tile dims up to a block multiple so reads pull whole blocks.
    tile_w = min(width, _ceil_to(math.ceil(width / n), bx or 1))
    tile_h = min(height, _ceil_to(math.ceil(height / n), by or 1))
    tiles = []
    row = 0
    while row < height:
        col = 0
        h = min(tile_h, height - row)
        while col < width:
            w = min(tile_w, width - col)
            tiles.append((col, row, w, h))
            col += tile_w
        row += tile_h
    return LayoutPlan(tiles=tiles, degraded=degraded)


def _ceil_to(v, m):
    return v if m <= 1 else ((v + m - 1) // m) * m


def plan_layout(
    width: int,
    height: int,
    bands: int,
    dtype_itemsize: int,
    tiled: bool,
    blockxsize: Optional[int],
    blockysize: Optional[int],
    budget_bytes: int,
    max_tiles: int = _MAX_TILES,
) -> LayoutPlan:
    bytes_per_px = max(1, bands) * max(1, dtype_itemsize)
    if budget_bytes <= 0:
        return LayoutPlan(tiles=[(0, 0, width, height)], degraded=False)
    if width * height * bytes_per_px <= budget_bytes:
        return LayoutPlan(tiles=[(0, 0, width, height)], degraded=False)
    if tiled:
        return _block_grid(
            width, height, bytes_per_px, budget_bytes, blockxsize, blockysize, max_tiles
        )
    per_row_bytes = width * bytes_per_px
    return _row_bands(width, height, per_row_bytes, budget_bytes, max_tiles)


# ---------------------------------------------------------------------------
# Budget authority — driver_merge + dense_alloc intents
# ---------------------------------------------------------------------------

_MERGE_FALLBACK_BYTES = 512 * _MIB  # conservative floor if the RAM probe fails
_DENSE_RESERVE_MB = (
    6 * 1024
)  # 6 GiB — GPU dense-alloc node baseline (= mvs.recommend_dense_allocation default)


@dataclass(frozen=True)
class BudgetDecision:
    """Result of budget_for: action + the budget that applied + a log/error reason."""

    action: str  # "stream" | "fuse" | "driver" | "error" | "ok"
    budget_bytes: int
    reason: str = ""


def _import_task_context():
    """Return pyspark.TaskContext (or None if pyspark absent). Seam for tests."""
    try:
        from pyspark import TaskContext

        return TaskContext
    except Exception:  # noqa: BLE001
        return None


def _assert_driver(intent: str) -> None:
    """RAM-measured intents are DRIVER-ONLY: /proc/meminfo on a Spark worker reports
    node-total RAM (not the ~1 GB task quota), so a worker-side budget would be
    dangerously large. Fail loud rather than risk OOM."""
    tc = _import_task_context()
    if tc is not None and tc.get() is not None:
        raise RuntimeError(
            f"budget_for({intent!r}) is driver-only: /proc/meminfo on a Spark worker "
            f"reports node-total RAM, not the task quota. Call it from the driver "
            f"(e.g. DataSource commit()), never from write()/a UDF."
        )


def _probe_infra():
    """(host_ram_available_mb, gpu_count) via gpu_infra(); (0, 0) on any failure.
    DRIVER-ONLY (see _assert_driver)."""
    try:
        from databricks.labs.gbx.rasterx.mvs import gpu_infra

        infra = gpu_infra()
        avail = int(infra.get("host_ram_available_mb") or infra.get("host_ram_mb") or 0)
        return avail, int(infra.get("gpu_count", 0))
    except Exception:  # noqa: BLE001
        return 0, 0


def _resolve_avail(infra=None):
    """(avail_mb, gpu_count) from an injected infra dict, or probe live via _probe_infra().
    When infra is provided (hermetic tests, or callers that already ran gpu_infra()), no
    shell-out occurs. Otherwise delegates to _probe_infra() -> gpu_infra()."""
    if infra is not None:
        avail = int(infra.get("host_ram_available_mb") or infra.get("host_ram_mb") or 0)
        return avail, int(infra.get("gpu_count", 0))
    return _probe_infra()


def _driver_merge_budget(override_mb, infra=None):
    """Returns (budget_bytes, avail_mb, gpu). Budget = (avail - reserve)/2 (2x merge
    peak); reserve 6 GiB if GPU else 2 GiB; floor _MERGE_FALLBACK_BYTES; override wins.
    """
    override = (
        override_mb
        or os.environ.get("GBX_LIDAR_MERGE_MAX_MB")
        or os.environ.get("GBX_MERGE_MAX_MB")
    )
    if override:
        return max(int(float(override) * _MIB), 0), 0, 0
    avail_mb, gpu = _resolve_avail(infra)
    if avail_mb <= 0:
        return _MERGE_FALLBACK_BYTES, avail_mb, gpu
    reserve_mb = (6 if gpu > 0 else 2) * 1024
    usable_mb = max(0, avail_mb - reserve_mb)
    return max((usable_mb * _MIB) // 2, _MERGE_FALLBACK_BYTES), avail_mb, gpu


def budget_for(intent, est_bytes=None, *, override_mb=None, infra=None):
    """Driver-side RAM-measured budget authority (driver_merge, dense_alloc only).

    Worker-side reads, writes, ingests and COG writes (the kinds of materialize_decision) are
    intentionally NOT budget_for intents: a Serverless worker cannot RAM-probe its ~1 GB task
    quota (/proc/meminfo reports node total), so those use the empirically bisected binary cap
    in materialize_decision (file_gbx.py).
    tile_split uses decoded_budget_bytes(strategy) in this module instead.

    Both implemented intents are _assert_driver-guarded. Returns a BudgetDecision.

    session/kind/override_bytes are intentionally NOT parameters: they would only
    serve the deferred worker/cog facade over materialize_decision/decoded_budget_bytes.
    Add them alongside that facade if it is ever built, not speculatively (phase2 spec).
    """
    if intent == "driver_merge":
        _assert_driver(intent)
        budget, avail_mb, gpu = _driver_merge_budget(override_mb, infra=infra)
        ctx = (
            f"{gpu}xGPU detected, RAM avail {avail_mb} MiB"
            if avail_mb
            else "RAM probe unavailable -> floor"
        )
        if est_bytes is not None and est_bytes > budget:
            remedy = (
                "increase mergeMaxMB or run on a node with more RAM"
                if override_mb
                else "use mergeMaxMB=<MiB> to override or run on a node with more RAM"
            )
            return BudgetDecision(
                "error",
                budget,
                f"lidar_gbx merge: estimated {est_bytes / 1e6:.0f} MB exceeds the "
                f"compute-aware budget of {budget / 1e6:.0f} MB (host-RAM-based; {ctx}); "
                f"{remedy}.",
            )
        merging = f", merging {est_bytes / 1e6:.0f} MB" if est_bytes is not None else ""
        return BudgetDecision(
            "ok",
            budget,
            f"{gpu}xGPU · RAM avail {avail_mb} MiB → budget {budget / 1e6:.0f} MB{merging}",
        )
    if intent == "dense_alloc":
        _assert_driver(intent)
        override = override_mb or os.environ.get("GBX_DENSE_ALLOC_MAX_MB")
        if override:
            usable_bytes = max(int(float(override) * _MIB), 0)
            return BudgetDecision(
                "ok", usable_bytes, f"dense_alloc: override {override} MiB"
            )
        avail_mb, gpu = _resolve_avail(infra)
        usable_bytes = max(0, avail_mb - _DENSE_RESERVE_MB) * _MIB
        ctx = (
            f"{gpu}xGPU detected, RAM avail {avail_mb} MiB"
            if avail_mb
            else "RAM probe unavailable"
        )
        return BudgetDecision(
            "ok",
            usable_bytes,
            f"dense_alloc: {usable_bytes / 1e9:.1f} GB usable ({ctx})",
        )
    raise ValueError(
        f"budget_for: unknown intent {intent!r}. "
        f"RAM-measured driver intents: driver_merge, dense_alloc. "
        f"Worker-side binary caps: use materialize_decision (file_gbx.py) for "
        f"a read, write, ingest or cog_write. Tile splitting: use decoded_budget_bytes(strategy)."
    )


def session_read_cap(spark) -> Optional[int]:
    """Driver side: the read cap a registration, or a Column-API call, carries to its workers.

    On a classic session it is the session's :data:`READ_CAP_KEY` when set, else the classic decoded budget (the cap the
    JVM reads there). On a Spark Connect session, whose configuration is not read here, it is the classic budget when the
    DRIVER's compute is not Serverless (standard access mode is Connect too, and its workers can read neither
    ``SPARK_WORKER_MEMORY`` nor a cgroup limit, so their own budget would be Serverless's 64 MiB), else None: a
    Serverless worker then uses its own budget (``pyrx.core.budget.tile_read_cap``), which is the right one there.

    The light tier keeps the cap it was registered with: it is read here, once per registration, and travels with the
    function. Changing :data:`READ_CAP_KEY` afterwards does not reach a function already registered (the JVM reads
    the key per query): call ``register()`` again after changing it.
    """
    if spark is None:
        return None
    if "connect" in type(spark).__module__:
        return None if session_on_serverless(spark) else decoded_budget_bytes("classic")
    try:
        value = spark.conf.get(READ_CAP_KEY, None)
    except (
        Exception
    ):  # noqa: BLE001 - a session without a readable configuration carries the default
        value = None
    try:
        cap = int(str(value).strip()) if value is not None else 0
    except ValueError:
        cap = 0
    return cap if cap > 0 else decoded_budget_bytes("classic")


def session_on_serverless(spark) -> bool:
    """Driver side: True for a Spark Connect session on Serverless compute, the one kind of session whose tasks hold
    Serverless's memory. A classic session is not, nor is a Connect session of standard access mode: its driver has
    the classic memory environment and a runtime version that is not Serverless's (read on DBR 19.15:
    ``SPARK_WORKER_MEMORY=26985m``, ``DATABRICKS_RUNTIME_VERSION=19.15``), and its workers run on classic executors.
    Every connect-aware cap (``ds.file_gbx._connect_aware_lru_sizing``, :func:`session_read_cap`) keys on this.
    """
    from databricks.labs.gbx import _gdal_policy

    spark = _gdal_policy.real_session(spark)
    return (
        spark is not None
        and "connect" in type(spark).__module__
        and not _driver_compute_is_classic()
    )


def _driver_compute_is_classic() -> bool:
    """True when the driver's compute is not Serverless, by the two probes the rest of the package uses (the runtime
    version the manager keys on, and the budget's own ``runtime_kind``, which defaults to Serverless when it sees
    nothing). Reads the environment only: no Spark call, so it is safe on a Connect session.
    """
    from databricks.labs.gbx.manager import capabilities

    return not capabilities.is_serverless() and runtime_kind() == "classic"


# One in-memory COG write (``analysis.cog_write``) holds the source bytes, GDAL's decode cache, the COG driver's own
# work copy and the output bytes at once: it takes this share of the writer's memory cap, so a source of up to
# ``cap // COG_INMEMORY_SHARE`` bytes is converted in memory and a larger one on the local disk.
COG_INMEMORY_SHARE = 4


def cog_inmemory_limit(cap_bytes: Optional[int] = None) -> int:
    """The largest source, in bytes, that ``cog_write`` converts in memory: ``cap_bytes // COG_INMEMORY_SHARE``.

    ``cap_bytes`` is the writer's memory cap, the one ``materialize_decision(..., "cog_write")`` takes: the writer
    captures it on the driver and passes it down. Without it the cap is the one a session-less worker resolves from
    its runtime (``_lru_sizing``: 64 MiB on Serverless, 256 MiB on classic; ``GBX_STREAM_MAX_BYTES`` overrides).
    """
    if cap_bytes is None:
        from databricks.labs.gbx.ds.file_gbx import _lru_sizing

        cap_bytes = _lru_sizing(runtime_kind() == "serverless")[0]
    return int(cap_bytes) // COG_INMEMORY_SHARE
