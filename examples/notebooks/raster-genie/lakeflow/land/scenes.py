"""Stack the per-band files of one Sentinel-2 scene into a single master COG.

One scene, one file: the bands an index needs plus SCL, on the 10 m grid of a reference band, with
512-pixel internal blocks, average overviews at 2/4/8/16, GeoBrix's own compression options and nodata 0.

The scene is **cloud-masked when the file is written**: at the native 10 m, every reflectance pixel whose
SCL class is no data (0), saturated (1), cloud shadow (3), cloud medium or high probability (8, 9), thin
cirrus (10) or snow (11) is set to nodata. Downstream SQL then needs no mask: a coarse read is already
clean. GDAL's average skips nodata, so a masked pixel does not pull an overview pixel toward zero; an
overview pixel is nodata only where all the pixels it covers are.

SCL stays in the file as band 7, for reference, and is valid at full resolution only: its overview
levels are averages of class ids and mean nothing. Nodata is the only validity signal. The file carries
no internal mask band, which the Unity Catalog windowed reader (`gbx_rst_fromfile` with a geometry or a
resolution) does not plan.

No Spark, no side effects beyond `out_path`.
"""

import calendar
import datetime
import json
import math
import os
import shutil
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Callable, Dict, Iterable, List, Optional, Sequence, Tuple

import numpy as np

from databricks.labs.gbx.pyrx.core.compression import creation_opts
from databricks.labs.gbx.pyrx.core.local_temp import (
    copy_source_with_sidecars,
    new_staged_local_file,
    remove_staged,
)

#: Band order of every Sentinel-2 master COG: NIR (B08) is band 4, SWIR2 (B12) band 6 (1-based).
S2_BANDS = ("B02", "B03", "B04", "B08", "B11", "B12", "SCL")
#: Bands that hold class ids, resampled with nearest neighbour. Every other band is reflectance.
CATEGORICAL = frozenset({"SCL"})
#: A COG's block size and overview levels.
BLOCKSIZE = 512
OVERVIEW_LEVELS = [2, 4, 8, 16]
NODATA = 0
_DTYPE = "uint16"
#: SCL classes masked out of the reflectance bands: no data, saturated, cloud shadow, cloud (medium, high
#: probability), thin cirrus, snow.
SCL_MASKED = (0, 1, 3, 8, 9, 10, 11)
#: The version of what `stack_scene` writes, stamped in each master COG as the tag `GBX_STACK_VERSION`.
#: 1 (no tag) left cloud, shadow and snow in the reflectance; 2 masks them at stack time. Raise it when the
#: output changes, so a master written by an older version is rebuilt (see `is_current`).
STACK_VERSION = 2
STACK_VERSION_TAG = "GBX_STACK_VERSION"
#: Where the COG driver puts its temporary overview file (uncompressed, a third of the scene). `/vsimem` keeps it off the
#: local disk, which a Serverless worker has little of; a local directory trades that memory for disk.
OVERVIEW_TMPDIR = "/vsimem"
#: The chunk (bytes) in which a finished COG is streamed to the Volume.
_WRITE_CHUNK = 8 * 1024 * 1024
#: A tmpfs a Serverless task can write to when its local disk is small: `/dev/shm`.
SHM_DIR = "/dev/shm"
#: A scratch directory needs this many times the scene's uncompressed size free: the lossless intermediate, the COG and
#: the COG driver's overview file, each of which is at most about one scene.
SCRATCH_FACTOR = 3
LOCAL_TEMP_ENV = "GBX_LOCAL_TEMP_DIR"


def scratch_dir(need_bytes: int) -> Optional[str]:
    """A local directory with at least `need_bytes` free to stack a scene in, or None when there is none.

    With `GBX_LOCAL_TEMP_DIR` set, that directory (`local_temp_root`, which also decides whether it is usable) is the only
    candidate. Otherwise the candidates are `tempfile.gettempdir()` and `/dev/shm`, when it exists and is writable, and
    the one with the most free space wins. A Serverless task has about 1 GB of `/tmp` and a much larger `/dev/shm`. The
    answer is a directory, not a promise: the caller makes its own sub-directory in it and removes it.
    """
    from databricks.labs.gbx.pyrx.core.local_temp import local_temp_root

    if os.environ.get(LOCAL_TEMP_ENV):
        candidates = [local_temp_root()]
    else:
        candidates = [tempfile.gettempdir(), SHM_DIR]
    best, best_free = None, -1
    for d in dict.fromkeys(candidates):
        if not os.path.isdir(d) or not os.access(d, os.W_OK | os.X_OK):
            continue
        try:
            free = shutil.disk_usage(d).free
        except OSError:
            continue
        if free > best_free:
            best, best_free = d, free
    return best if best is not None and best_free >= need_bytes else None


class ScratchBudget:
    """`scratch_dir` for stacks that run at once in threads of one process (`stack_on_driver` makes one and hands it to each).

    A stack writes its files over minutes, so the free space `scratch_dir` reads does not yet show what the other
    stacks will use; without a budget, four threads could each be told that the same disk has room for a full tile.
    `reserve` checks and reserves in one step under a lock, asking for the bytes already reserved on top of its own;
    `release` gives them back when the stack ends. The count is for all directories together, so it errs on the side
    of the memory path. The object holds a lock, so it stays in the driver process (a worker gets None).
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.held = 0  # bytes reserved by the stacks running now

    def reserve(self, need_bytes: int) -> Optional[str]:
        with self._lock:
            root = scratch_dir(need_bytes + self.held)
            if root is not None:
                self.held += need_bytes
            return root

    def release(self, need_bytes: int) -> None:
        with self._lock:
            self.held = max(0, self.held - need_bytes)


def stack_version(path: str) -> int:
    """The `GBX_STACK_VERSION` stamped in the master COG at `path`; 0 when the tag is missing or not a number."""
    import rasterio

    with rasterio.open(path) as ds:
        try:
            return int(ds.tags().get(STACK_VERSION_TAG, 0))
        except ValueError:
            return 0


STACK_VERSION_PROPERTY = "gbx.stack_version"


def table_stack_version(spark, table: str) -> str | None:
    """The `gbx.stack_version` table property of `table` (a string), or None when the property is not set.

    `SHOW TBLPROPERTIES <t> ('<key>')` returns one row `(key, value)`; a missing key does not raise but
    returns a row whose value says so, which is not a version.
    """
    row = spark.sql(f"SHOW TBLPROPERTIES {table} ('{STACK_VERSION_PROPERTY}')").first()
    value = None if row is None else str(row["value"])
    return value if value and value.isdigit() else None


def is_current(path: str) -> bool:
    """True when the file exists and was written by this version of `stack_scene` or a later one."""
    return os.path.exists(path) and stack_version(path) >= STACK_VERSION


def boa_offset_for(processing_baseline) -> int:
    """The additive offset of Sentinel-2 L2A reflectance: 1000 from processing baseline 04.00, else 0."""
    try:
        return 1000 if float(str(processing_baseline)) >= 4.0 else 0
    except ValueError:
        return 0


def _resampling(categorical: bool, source_res: float, target_res: float):
    """How a band is resampled onto the output grid: nearest for a class band; average for a reflectance band whose own
    pixel is finer than the grid (a 10 m band onto a 20 m grid: each output pixel is the mean of the pixels it covers,
    where a bilinear read of that ratio would sample 2 of every 4); bilinear for a band as fine as the grid or coarser.
    """
    from rasterio.enums import Resampling

    if categorical:
        return Resampling.nearest
    if source_res < target_res * 0.999:
        return Resampling.average
    return Resampling.bilinear


def stack_scene(
    band_paths: Dict[str, str],
    out_path: str,
    bands: Sequence[str] = S2_BANDS,
    ref: str = "B04",
    boa_offset: int = 0,
    mask_scl: bool = True,
    stats: Optional[dict] = None,
    block_cache: Optional[int] = None,
    scratch: Optional["ScratchBudget"] = None,
) -> str:
    """Write one multi-band master COG from per-band files and return `out_path`.

    `band_paths` maps a band name to its file. The grid of `ref` (a 10 m band) is the output grid:
    the other bands are resampled onto it: nearest for the bands in `CATEGORICAL`, the mean of the covered
    pixels (average) for a reflectance band finer than the grid, bilinear for any other. `ref` is `B04` for a 10 m
    grid and `B11` (a native 20 m band) for a 20 m grid, which holds a quarter of the pixels and needs a quarter of
    the memory below. Band descriptions are the band names, in `bands` order.

    With `mask_scl` (the default) and an SCL band among `bands`, the reflectance bands are set to nodata
    wherever SCL is in `SCL_MASKED`, at the native 10 m, before the file is written. SCL itself is
    written as it is. A dict passed as `stats` is filled with the scene's counts: `data_px` (pixels whose
    SCL is not no data), `masked_px` (pixels masked for cloud, shadow, snow or saturation) and
    `masked_pct` (their share of `data_px`).

    `boa_offset` is subtracted from the reflectance bands, never below 1 so that a valid pixel does
    not become nodata. Pass `boa_offset_for(baseline)` so that an index (a ratio) is taken on true
    reflectance. Overviews are averages that skip nodata, so a reflectance overview is the mean of its
    valid pixels; SCL is valid at full resolution only.

    **Where it works.** A full 10980 x 10980 tile is 1.78 GB uncompressed, so the intermediate stack is a lossless
    compressed tiled GTiff (`creation_opts`), the COG is built from it, and the COG bytes are streamed to
    `out_path + ".part"` and renamed. `scratch_dir(3 x the uncompressed size)` decides where the first two live (with a
    `scratch` budget, `scratch.reserve` decides instead, so stacks that run at once do not all count on the same free
    space):

    - **Disk path** (a directory with room: `GBX_LOCAL_TEMP_DIR`, else the roomier of `/tmp` and `/dev/shm`): a fresh
      sub-directory there holds the intermediate and the COG, and `CPL_TMPDIR` points at it for the copy, so the COG
      driver's overview file lands there too. It is removed in a `finally`. Memory stays at the block-row buffers and
      GDAL's block cache.
    - **Memory path** (no directory has room): both files are `MemoryFile`s and the overview file is in `/vsimem`. A
      task then holds the compressed intermediate, the COG and the overview file (a third of the scene) at once,
      about 2.5 GB for a full 10 m tile (an estimate); a Serverless worker crashes on that, so use it only for scenes
      that fit, such as the 20 m grid.

    The block cache is capped for the whole call (`capped_block_cache`) at `block_cache` bytes, by default
    `block_cache_bytes("auto")`: 4 MiB on a Serverless worker, whose task may hold 1 GB. Left alone the cache is a share of
    the node's RAM, for every task on the worker. The driver passes more (`stack_on_driver`): seven warped bands of a
    512-row block row do not fit in 4 MiB, and the blocks are decoded again and again. Both paths write the same pixels: the
    compression is lossless. A dict passed as `stats` also gets `scratch`: the directory the disk path used, or
    `"memory"`.
    """
    import contextlib

    import rasterio
    from rasterio.io import MemoryFile
    from rasterio.shutil import copy as rio_copy
    from rasterio.vrt import WarpedVRT
    from rasterio.windows import Window

    from databricks.labs.gbx.pyrx._env import capped_block_cache
    from databricks.labs.gbx.pyrx.core.budget import block_cache_bytes

    bands = tuple(bands)
    missing = [b for b in bands if b not in band_paths]
    if missing:
        raise ValueError(
            f"stack_scene: no file for band(s) {', '.join(missing)}. "
            f"Fix: pass band_paths with a file for each of {', '.join(bands)}."
        )
    if ref not in bands:
        raise ValueError(
            f"stack_scene: ref band {ref} is not one of {', '.join(bands)}. "
            "Fix: pass a reference band that is in bands."
        )

    # GDAL's block cache is one size for the process, by default a share of the node's RAM, and a Serverless task
    # may hold far less: cap it for the whole stack (the block-row reads and the COG copy), as the downloads do.
    with capped_block_cache(
        block_cache_bytes("auto") if block_cache is None else int(block_cache)
    ):
        part = out_path + ".part"
        work = None  # the scratch sub-directory of the disk path
        reserved = 0  # the bytes this stack holds in `scratch`
        staged = cog = None  # the in-memory files of the memory path
        try:
            with rasterio.open(band_paths[ref]) as r:
                profile = dict(
                    driver="GTiff",
                    width=r.width,
                    height=r.height,
                    count=len(bands),
                    dtype=_DTYPE,
                    crs=r.crs,
                    transform=r.transform,
                    nodata=NODATA,
                    tiled=True,
                    blockxsize=BLOCKSIZE,
                    blockysize=BLOCKSIZE,
                    BIGTIFF="IF_SAFER",
                    **creation_opts(_DTYPE, compress="auto", driver="GTiff"),
                )
                height, width = r.height, r.width

            # Where the intermediate and the COG are built: a roomy local directory, else memory.
            need = SCRATCH_FACTOR * width * height * len(bands) * 2
            root = scratch_dir(need) if scratch is None else scratch.reserve(need)
            reserved = need if root is not None and scratch is not None else 0
            if stats is not None:
                stats["scratch"] = root or "memory"
            if root is not None:
                work = tempfile.mkdtemp(prefix="gbx_stack_", dir=root)
                staged_ref = os.path.join(work, "stage.tif")
                cog_ref = os.path.join(work, "scene.tif")
                overview_tmp = work
            else:
                staged, cog = MemoryFile(), MemoryFile()
                staged_ref, cog_ref = staged.name, cog.name
                overview_tmp = OVERVIEW_TMPDIR

            masking = mask_scl and "SCL" in bands
            data_px = masked_px = 0
            with contextlib.ExitStack() as stack:
                dst = stack.enter_context(
                    rasterio.open(staged_ref, "w", **profile)
                    if work is not None
                    else staged.open(**profile)
                )
                vrts = {}
                for name in bands:
                    src = stack.enter_context(rasterio.open(band_paths[name]))
                    vrts[name] = stack.enter_context(
                        WarpedVRT(
                            src,
                            crs=profile["crs"],
                            transform=profile["transform"],
                            width=width,
                            height=height,
                            resampling=_resampling(
                                name in CATEGORICAL,
                                abs(src.transform.a),
                                abs(profile["transform"].a),
                            ),
                            nodata=NODATA,
                            dtype=_DTYPE,
                        )
                    )
                # One block row at a time: memory stays bounded for a full scene.
                for row in range(0, height, BLOCKSIZE):
                    win = Window(0, row, width, min(BLOCKSIZE, height - row))
                    bad = None
                    if masking:
                        scl = vrts["SCL"].read(1, window=win)
                        bad = np.isin(scl, SCL_MASKED)
                        data_px += int((scl != NODATA).sum())
                        masked_px += int((bad & (scl != NODATA)).sum())
                    for i, name in enumerate(bands, start=1):
                        categorical = name in CATEGORICAL
                        data = vrts[name].read(1, window=win)
                        offset = 0 if categorical else int(boa_offset)
                        if offset:
                            valid = data != NODATA
                            shifted = np.maximum(data.astype("int32") - offset, 1)
                            data = np.where(valid, shifted, NODATA).astype(_DTYPE)
                        if bad is not None and not categorical:
                            data = np.where(bad, NODATA, data).astype(_DTYPE)
                        dst.write(data, i, window=win)
                for i, name in enumerate(bands, start=1):
                    dst.set_band_description(i, name)
                dst.update_tags(**{STACK_VERSION_TAG: str(STACK_VERSION)})
            if stats is not None:
                stats.update(
                    data_px=data_px,
                    masked_px=masked_px,
                    masked_pct=(
                        round(100.0 * masked_px / data_px, 2) if data_px else 0.0
                    ),
                )

            opts = creation_opts(_DTYPE, compress="auto", driver="COG")
            try:
                # The COG driver writes its overviews to a temporary file of its own in CPL_TMPDIR (see OVERVIEW_TMPDIR):
                # in the scratch sub-directory on the disk path, in /vsimem on the memory path.
                with rasterio.Env(CPL_TMPDIR=overview_tmp):
                    rio_copy(
                        staged_ref,
                        cog_ref,
                        driver="COG",
                        blocksize=BLOCKSIZE,
                        overview_resampling="AVERAGE",
                        overview_count=len(OVERVIEW_LEVELS),
                        bigtiff="IF_SAFER",
                        **opts,
                    )
            finally:
                if staged is not None:
                    staged.close()  # the intermediate is not needed once the COG exists
                elif os.path.exists(staged_ref):
                    os.remove(staged_ref)
            os.makedirs(os.path.dirname(os.path.abspath(out_path)), exist_ok=True)
            # A Volume is FUSE: write whole and sequentially, then publish by rename.
            if work is not None:
                with open(cog_ref, "rb") as src_fh, open(part, "wb") as fh:
                    shutil.copyfileobj(src_fh, fh, _WRITE_CHUNK)
            else:
                buf = cog.getbuffer()  # a view of the in-memory file: no second copy
                with open(part, "wb") as fh:
                    for off in range(0, len(buf), _WRITE_CHUNK):
                        fh.write(buf[off : off + _WRITE_CHUNK])
                del buf
            os.replace(part, out_path)
        finally:
            for mem in (staged, cog):
                if mem is not None:
                    mem.close()
            if work is not None:
                shutil.rmtree(work, ignore_errors=True)
            if reserved and scratch is not None:
                scratch.release(reserved)
            if os.path.exists(part):
                os.remove(part)  # a write that failed half way leaves nothing behind
    return out_path


def _clean(rows: List[dict], max_cloud: float, max_nodata: float) -> List[dict]:
    """Scenes at or under the cloud limit (`MAX_CLOUD` in `config_nb`: "at or below"; the tiers' `clear_items` keeps
    only scenes under `STANDARD_MAX_CLOUD`, as its knob says), and at or under the no-data limit or with no no-data
    figure (kept, not dropped: the STAC figure is a whole-tile one, and a scene without it is judged by the coverage
    check on the result).
    """
    return [
        r
        for r in rows
        if r["cloud_pct"] is not None
        and r["cloud_pct"] <= max_cloud
        and (r["nodata_pct"] is None or r["nodata_pct"] <= max_nodata)
    ]


def _best_on_day(rows: List[dict]) -> dict:
    """The scene of one tile on one day: the least cloud, ties (the same whole percent) by item id."""
    return min(
        rows, key=lambda r: (round(r["cloud_pct"]), r["cloud_pct"], r["item_id"])
    )


def _cover(
    rows: List[dict], tiles: Sequence[str], later_is_better: bool
) -> Dict[str, dict]:
    """One scene per tile, on as few dates as possible: take the date that serves most tiles, then the date
    that serves most of the rest, and so on. A tie goes to the date closest to the fire (`later_is_better`
    for the window before it, earlier for the window after)."""
    chosen: Dict[str, dict] = {}
    remaining = set(tiles)
    sign = -1 if later_is_better else 1
    while remaining:
        by_day: Dict[str, Dict[str, List[dict]]] = {}
        for r in rows:
            if r["mgrs_tile"] in remaining:
                by_day.setdefault(r["date"][:10], {}).setdefault(
                    r["mgrs_tile"], []
                ).append(r)
        if not by_day:
            break
        day = min(
            by_day,
            key=lambda d: (
                -len(by_day[d]),
                sign * datetime.date.fromisoformat(d).toordinal(),
                d,
            ),
        )
        for tile, rs in by_day[day].items():
            chosen[tile] = _best_on_day(rs)
            remaining.discard(tile)
    return chosen


def choose_scene_pairs(
    pre: List[dict], post: List[dict], max_cloud: float, max_nodata: float
) -> Dict[str, object]:
    """Pick one pre and one post scene per MGRS tile.

    Rows are dicts with `item_id`, `mgrs_tile`, `date` (ISO), `orbit` (relative orbit), `cloud_pct`, `nodata_pct`
    (None when STAC has no figure). The rules, in order:

    1. A scene is a candidate when its cloud cover is at most `max_cloud` and its no-data share at most
       `max_nodata` (or unknown).
    2. The pre scenes are chosen to share as few dates as possible across the tiles, the date closest to the
       fire first.
    3. A tile's post scene is on the same relative orbit as its pre scene where that orbit has a candidate
       (the same view angle, so a difference between the two is the ground). Then the post scenes share as few
       dates as possible, the earliest first.

    Returns `{"pre": {tile: row}, "post": {tile: row}, "dropped": [tiles without a candidate on a side],
    "orbit_mismatch": [tiles whose post orbit is not their pre orbit]}`.
    """
    pre_c, post_c = _clean(pre, max_cloud, max_nodata), _clean(
        post, max_cloud, max_nodata
    )
    tiles = sorted({r["mgrs_tile"] for r in pre_c} & {r["mgrs_tile"] for r in post_c})
    dropped = sorted(
        ({r["mgrs_tile"] for r in pre} | {r["mgrs_tile"] for r in post}) - set(tiles)
    )
    pre_sel = _cover(pre_c, tiles, later_is_better=True)
    post_rows: List[dict] = []
    for t in tiles:
        same = [
            r
            for r in post_c
            if r["mgrs_tile"] == t and r["orbit"] == pre_sel[t]["orbit"]
        ]
        post_rows += same or [r for r in post_c if r["mgrs_tile"] == t]
    post_sel = _cover(post_rows, tiles, later_is_better=False)
    mismatch = [t for t in tiles if post_sel[t]["orbit"] != pre_sel[t]["orbit"]]
    return {
        "pre": pre_sel,
        "post": post_sel,
        "dropped": dropped,
        "orbit_mismatch": mismatch,
    }


def quarter_periods(year: int) -> Dict[str, tuple]:
    """The four calendar quarters of `year` as `{"Q1": ("YYYY-01-01", "YYYY-03-31"), ...}` (ISO dates, both ends inclusive)."""
    return {
        "Q1": (f"{year}-01-01", f"{year}-03-31"),
        "Q2": (f"{year}-04-01", f"{year}-06-30"),
        "Q3": (f"{year}-07-01", f"{year}-09-30"),
        "Q4": (f"{year}-10-01", f"{year}-12-31"),
    }


def _number(value, default: float) -> float:
    """`value` as a float (STAC properties come back as strings or numbers); `default` when it is missing or not a number."""
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def least_cloud_per_tile(
    items: List[dict], periods: Dict[str, tuple]
) -> Dict[tuple, dict]:
    """The clearest scene of each MGRS tile in each period: `{(mgrs_tile, period): item}`.

    `items` are STAC item dicts whose `properties` hold `s2:mgrs_tile`, `eo:cloud_cover` (string or number),
    `s2:nodata_pixel_percentage` and `datetime`. An item belongs to the period whose (start, end) dates
    hold `datetime[:10]`; an item outside every period, or with no tile or no cloud figure, is left out. The
    chosen item has the least cloud cover; ties go to the least no-data share (an unknown share sorts last),
    then to the earliest `datetime`. A tile with no item in a period has no key for it.
    """
    chosen: Dict[tuple, tuple] = {}
    for it in items:
        p = it.get("properties") or {}
        tile, day = p.get("s2:mgrs_tile"), str(p.get("datetime") or "")[:10]
        cloud = _number(p.get("eo:cloud_cover"), float("nan"))
        if not tile or not day or cloud != cloud:
            continue
        period = next((k for k, (a, b) in periods.items() if a <= day <= b), None)
        if period is None:
            continue
        rank = (
            cloud,
            _number(p.get("s2:nodata_pixel_percentage"), float("inf")),
            str(p["datetime"]),
        )
        key = (tile, period)
        if key not in chosen or rank < chosen[key][0]:
            chosen[key] = (rank, it)
    return {k: v[1] for k, v in chosen.items()}


def clear_items(items: List[dict], max_cloud: float, max_nodata: float) -> List[dict]:
    """The STAC items under the cloud limit (`eo:cloud_cover` below `max_cloud`) and at or under the no-data limit
    (`s2:nodata_pixel_percentage` at most `max_nodata`; an item with no such figure is kept, as in `choose_scene_pairs`).
    An item with no cloud figure is left out."""
    out = []
    for it in items:
        p = it.get("properties") or {}
        cloud = _number(p.get("eo:cloud_cover"), float("nan"))
        if cloud != cloud or cloud >= max_cloud:
            continue
        if _number(p.get("s2:nodata_pixel_percentage"), 0.0) > max_nodata:
            continue
        out.append(it)
    return out


def standard_asset_id(mgrs_tile: str, acquired: str) -> str:
    """The `asset_id` of a Standard Sentinel-2 master COG: `s2std_<mgrs_tile>_<yyyymmdd>`. `acquired` is an ISO date or
    datetime (only its first 10 characters are read)."""
    return f"s2std_{mgrs_tile}_{str(acquired)[:10].replace('-', '')}"


def grid_boxes(bbox: Sequence[float], step: float = 2.0) -> List[tuple]:
    """`bbox` (west, south, east, north) cut into boxes of at most `step` degrees a side, as (west, south, east, north)
    tuples, west to east then south to north. The boxes tile the bbox exactly: a STAC search per box returns a page of
    items a worker can hold, where one search over a state would return thousands."""
    w, s, e, n = bbox
    nx, ny = math.ceil((e - w) / step - 1e-9), math.ceil((n - s) / step - 1e-9)
    return [
        (
            w + i * step,
            s + j * step,
            min(w + (i + 1) * step, e),
            min(s + (j + 1) * step, n),
        )
        for j in range(ny)
        for i in range(nx)
    ]


def check_master(path: str, band_count: int = len(S2_BANDS)) -> None:
    """Raise `ValueError` unless the master COG at `path` opens, has `band_count` bands and overviews, and its last
    block (where a short copy ends) decodes. A file that fails is not a valid master: do not ledger it.
    """
    import rasterio
    from rasterio.windows import Window

    problem = None
    try:
        with rasterio.open(path) as ds:
            if ds.count != band_count:
                problem = f"{ds.count} bands, expected {band_count}"
            elif not ds.overviews(1):
                problem = "no overviews"
            else:
                row = max(0, ds.height - 1)
                col = max(0, ds.width - 1)
                for i in (1, ds.count):
                    ds.read(i, window=Window(col, row, 1, 1))
    except Exception as exc:  # a truncated file raises while opening or decoding
        problem = f"{type(exc).__name__}: {exc}"
    if problem:
        raise ValueError(
            f"check_master: {path} is not a valid master COG ({problem}). "
            "Fix: delete the file and run the notebook again."
        )


def month_periods(years: Sequence[int]) -> Dict[str, tuple]:
    """Every calendar month of `years` as `{"2023-01": ("2023-01-01", "2023-01-31"), ...}` (ISO dates, both ends
    inclusive), in date order. February has its real length, leap years included."""
    out: Dict[str, tuple] = {}
    for year in sorted(set(years)):
        for month in range(1, 13):
            last = calendar.monthrange(year, month)[1]
            out[f"{year}-{month:02d}"] = (
                f"{year}-{month:02d}-01",
                f"{year}-{month:02d}-{last:02d}",
            )
    return out


def enhanced_asset_id(focus: str, mgrs_tile: str, acquired: str) -> str:
    """The `asset_id` of an Enhanced Sentinel-2 master COG: `s2enh_<focus>_<mgrs_tile>_<yyyymmdd>`. `acquired` is an ISO
    date or datetime (only its first 10 characters are read)."""
    return f"s2enh_{focus}_{mgrs_tile}_{str(acquired)[:10].replace('-', '')}"


def items_from_rows(
    rows: Iterable[dict], n_bands: int, intersects: Callable[[Sequence[float]], bool]
) -> List[dict]:
    """STAC items, as `choose`-ready dicts, from collected search rows: one row per scene with `item_id`, `bbox`, `tile`,
    `cloud`, `nodata`, `datetime`, `baseline` and `hrefs` (a dict of band name to href).

    A row is dropped when it has no footprint, no tile or fewer than `n_bands` band files, or when
    `intersects(bbox)` is false (the scene's footprint misses the area). The result holds `id`, `properties`
    (`s2:mgrs_tile`, `eo:cloud_cover`, `s2:nodata_pixel_percentage`, `datetime`), `baseline` and `hrefs`.
    """
    items = []
    for r in rows:
        if not r["bbox"] or not r["tile"] or len(r["hrefs"]) < n_bands:
            continue
        if not intersects(r["bbox"]):
            continue
        items.append(
            {
                "id": r["item_id"],
                "properties": {
                    "s2:mgrs_tile": r["tile"],
                    "eo:cloud_cover": r["cloud"],
                    "s2:nodata_pixel_percentage": r["nodata"],
                    "datetime": r["datetime"],
                },
                "baseline": r["baseline"],
                "hrefs": dict(r["hrefs"]),
            }
        )
    return items


def enhanced_selection(
    items: List[dict],
    cadence: str,
    years: Sequence[int],
    max_cloud: float,
    max_nodata: float,
) -> List[dict]:
    """The scenes of one focus area to land, sorted by tile then date.

    Scenes over the cloud or no-data limit are dropped first (`clear_items`). Then:

    - `"monthly"`: the clearest scene of each MGRS tile in each calendar month of `years` (`least_cloud_per_tile`
      over `month_periods`).
    - `"all"`: every clear scene dated in `years`, one per tile and day (the clearest, then the least no data, then
      the item id, if two items of a tile share a day).
    """
    clear = clear_items(items, max_cloud, max_nodata)
    if cadence == "monthly":
        picked = list(least_cloud_per_tile(clear, month_periods(years)).values())
    elif cadence == "all":
        wanted = {str(y) for y in years}
        best: Dict[tuple, tuple] = {}
        for it in clear:
            p = it["properties"]
            day = str(p["datetime"])[:10]
            if day[:4] not in wanted:
                continue
            rank = (
                _number(p.get("eo:cloud_cover"), float("inf")),
                _number(p.get("s2:nodata_pixel_percentage"), float("inf")),
                str(it["id"]),
            )
            key = (p["s2:mgrs_tile"], day)
            if key not in best or rank < best[key][0]:
                best[key] = (rank, it)
        picked = [v[1] for v in best.values()]
    else:
        raise ValueError(
            f"enhanced_selection: unknown cadence {cadence!r}. "
            'Fix: set ENHANCED_CADENCE in config_nb to "monthly" or "all".'
        )
    return sorted(
        picked,
        key=lambda it: (
            it["properties"]["s2:mgrs_tile"],
            str(it["properties"]["datetime"]),
        ),
    )


def stage_scene(
    band_files_json: str,
    out_path: str,
    baseline,
    mask_scl: bool = True,
    ref: str = "B04",
    block_cache: Optional[int] = None,
    scratch: Optional[ScratchBudget] = None,
) -> tuple:
    """Runs on a worker, or in a driver thread (`stack_on_driver`): stack one scene's band files (a JSON object of band name to path) into its master COG, check the
    finished file, then delete the band files. Returns `(out_path, size, None, scratch)`, or `(out_path, None, error,
    scratch)` when anything fails (`scratch` is where `stack_scene` worked: a directory or `"memory"`, None if it did
    not get that far): one bad scene must not stop a batch. A file that fails the check is removed and its band files are
    kept, so the next run fetches the scene again. `ref` is the band whose grid the scene is stacked on (`B04` for 10 m,
    `B11` for the 20 m Standard tier). `block_cache` and `scratch` are `stack_scene`'s: None for a worker's default.
    """
    stats: dict = {}
    try:
        files = json.loads(band_files_json)
        stack_scene(
            files,
            out_path,
            bands=S2_BANDS,
            ref=ref,
            boa_offset=boa_offset_for(baseline),
            mask_scl=mask_scl,
            stats=stats,
            block_cache=block_cache,
            scratch=scratch,
        )
        try:
            check_master(out_path)  # a short or corrupt file is not valid
        except ValueError:
            os.remove(out_path)
            raise
        size = os.path.getsize(out_path)
        for p in files.values():
            if os.path.exists(p):
                os.remove(p)
        return (out_path, size, None, stats.get("scratch"))
    except Exception as exc:
        return (
            out_path,
            None,
            f"{type(exc).__name__}: {exc}"[:300],
            stats.get("scratch"),
        )


#: Scenes stacked at once on the driver (`stack_on_driver`).
DEFAULT_STACK_THREADS = 4
MAX_STACK_THREADS = 8


def check_stack_threads(n) -> int:
    """`n` if it is a whole number from 1 to `MAX_STACK_THREADS`, else `ValueError` with a Fix."""
    if isinstance(n, bool) or not isinstance(n, int) or not 1 <= n <= MAX_STACK_THREADS:
        raise ValueError(
            f"STACK_THREADS is {n!r}. Fix: set it in config_nb to a whole number from 1 to {MAX_STACK_THREADS}."
        )
    return n


def band_files_by_item(rows: Iterable) -> Dict[str, Dict[str, str]]:
    """The band files a download left, from the rows `StacClient.download` returned: `{item_id: {band: path}}`. A row whose
    file is not valid is left out, so a scene with a failed band has fewer than its bands. Nothing is read or stacked.
    """
    files: Dict[str, Dict[str, str]] = {}
    for r in rows:
        if r["is_out_file_valid"]:
            files.setdefault(r["item_id"], {})[r["asset_name"]] = r["out_file_path"]
    return files


def driver_block_cache_bytes() -> int:
    """GDAL's block cache for a stack on the driver: the ceiling (128 MiB), which holds the seven warped bands of a block
    row. `block_cache_bytes("none")` would not give it: it sizes for the runtime, and a Serverless driver is `serverless`
    (4 MiB). The driver has gigabytes; the cap is process-wide, so the stacks in their threads share it.
    """
    from databricks.labs.gbx.pyrx.core.budget import streaming_cache_bytes

    return streaming_cache_bytes(0, 0)


def stack_on_driver(
    jobs: Sequence[dict],
    threads: int = DEFAULT_STACK_THREADS,
    mask_scl: bool = True,
    ref: str = "B04",
    every: int = 10,
    say: Callable[[str], None] = print,
) -> Tuple[List[dict], List[tuple], set]:
    """Stack downloaded scenes into master COGs on this machine, `threads` at a time.

    Each job is a dict with `asset_id`, `files` (band name to path), `out` (the master COG) and `baseline`. A job runs
    `stage_scene` (stack, check the finished file, delete the band files) in a thread of a `ThreadPoolExecutor`, so one
    bad scene does not stop the others. Returns `(done, failed, scratch)`: `done` holds a ledger row (`asset_id`,
    `product`, `path`, `size`, `valid`) for each scene whose COG passed the check, sorted by asset id, and nothing for any
    other; `failed` holds `(asset_id, error)`; `scratch` is the set of places the stacks worked in. `say` gets a progress
    line every `every` scenes, with the time left.

    Threads: the block-cache cap (`capped_block_cache`) is lock-protected and holds overlapping callers to the largest
    cap; `CPL_TMPDIR` is set through `rasterio.Env`, which keeps it thread-local in every thread but the main one, and
    these are pool threads; each stack makes its own scratch sub-directory. A thread holds no module state of its own.

    Each thread first copies the scene's band files from the Volume to local disk (`copy_source_with_sidecars`, one
    sequential pass each), stacks from the copies with a block cache of `driver_block_cache_bytes()`, and removes the copies
    in a `finally`. The downloaded originals are deleted only when the COG passed its check.
    """
    threads = check_stack_threads(threads)
    n, finished, t0 = len(jobs), 0, time.time()
    done: List[dict] = []
    failed: List[tuple] = []
    scratch: set = set()

    cache = driver_block_cache_bytes()
    budget = ScratchBudget()  # the threads share the free space: each reserves its share before it writes

    def run(job):
        # Copy the band files to this machine's disk first, in one sequential pass each: GDAL reading a cold Volume file a
        # block at a time makes a round trip per read, and a warp reads every band many times over.
        local: Dict[str, str] = {}
        try:
            for band, path in job["files"].items():
                local[band] = new_staged_local_file(os.path.basename(path))
                copy_source_with_sidecars(path, local[band])
            result = stage_scene(
                json.dumps(local),
                job["out"],
                job["baseline"],
                mask_scl,
                ref,
                block_cache=cache,
                scratch=budget,
            )
            if (
                result[2] is None
            ):  # stacked and checked: the downloaded originals are not needed
                for path in job["files"].values():
                    if os.path.exists(path):
                        os.remove(path)
            return result
        finally:  # the local copies go, on success and on failure
            for path in local.values():
                remove_staged(path)

    with ThreadPoolExecutor(max_workers=threads) as pool:
        futures = {pool.submit(run, job): job for job in jobs}
        for fut in as_completed(futures):
            job = futures[fut]
            try:
                path, size, error, where = fut.result()
            except (
                Exception
            ) as exc:  # stage_scene reports its own; this is a failure outside it
                path, size, error, where = (
                    job["out"],
                    None,
                    f"{type(exc).__name__}: {exc}"[:300],
                    None,
                )
            if where:
                scratch.add(where)
            if error is None:
                done.append(
                    dict(
                        asset_id=job["asset_id"],
                        product="s2_l2a",
                        path=path,
                        size=size,
                        valid=True,
                    )
                )
            else:
                failed.append((job["asset_id"], error))
            finished += 1
            if finished % every == 0 and finished < n:
                left = (n - finished) * (time.time() - t0) / finished
                say(
                    f"... stacked {finished} of {n} scenes in this batch, {len(failed)} failed, "
                    f"about {max(1, round(left / 60))} min left"
                )
    done.sort(key=lambda d: d["asset_id"])
    return done, failed, scratch
