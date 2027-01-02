"""What a read of a VRT at one of its overview levels decodes from its sources.

GDAL shows the overviews of a VRT, in this order: the ``<Overview>`` files a band names, an external ``.ovr`` beside
the VRT, then virtual levels: the ``<OverviewList>`` factors, or the overviews of the one source of a VRT that has a
single source per band. A virtual level holds no pixel. GDAL reads each source downsampled, and a source decodes at
its own overview of that factor, or at a finer one, or at full resolution where it has none. ``<OverviewList>`` over
a source with no overview still reports the level, so the size of a level is not what its read decodes.

:func:`level_check` counts the bytes a read of a window at a level decodes, source by source, so the read cap of
``gbx_rst_fromfile`` judges the read GDAL will do. A source decodes at the coarsest of its overview factors that is
no coarser than the level asks of it. GDAL may take one up to a fifth coarser (its oversampling threshold), never a
finer one, so the count is an upper bound. A source that cannot be opened, or is a VRT whose levels are not real
overviews, counts at full resolution.

Light-tier safe: rasterio through the shared opener, no ``osgeo``, no Spark.
"""

from __future__ import annotations

import functools
import math
import os
import threading
from dataclasses import dataclass
from typing import Callable, List, Optional, Tuple

# The bytes of one value of a VRT band's dataType; a type not listed counts as 8 (never under the size).
_TYPE_SIZE = {
    "Byte": 1,
    "Int8": 1,
    "UInt16": 2,
    "Int16": 2,
    "Float16": 2,
    "UInt32": 4,
    "Int32": 4,
    "Float32": 4,
    "CInt16": 4,
    "UInt64": 8,
    "Int64": 8,
    "Float64": 8,
    "CInt32": 8,
    "CFloat16": 4,
    "CFloat32": 8,
    "CFloat64": 16,
}
# A source decodes at an overview no coarser than the level asks of it; a factor read from a header is rounded, so
# one this close above the ask is taken as the same.
_TOLERANCE = 1e-6
# A source whose overview factor is under the ask by less than this share is not named as short of the level (the
# ask of a level is a ratio of sizes, 8.016 for an overview of 8). It only words the refusal; the count is the same.
_SHORT = 1.01
# A VRT source of a VRT is followed this deep (a warped VRT over a file); deeper is counted at full resolution.
_MAX_DEPTH = 2


@dataclass(frozen=True)
class _Source:
    path: str
    dst: Tuple[
        float, float, float, float
    ]  # col, row, width, height in the VRT's pixels
    src: Optional[
        Tuple[float, float]
    ]  # width, height of the source rectangle; None: the whole source


@dataclass(frozen=True)
class _Band:
    size: int  # bytes of one value
    sources: Tuple[_Source, ...]


@dataclass(frozen=True)
class _Index:
    width: int
    height: int
    bands: Tuple[_Band, ...]
    overview_files: Tuple[str, ...]  # the <Overview> files band 1 names
    warped_source: Optional[str]  # a warped VRT: the dataset it warps
    overview_list: bool


def _resolve(text: str, relative: Optional[str], base: str) -> str:
    text = (text or "").strip()
    if relative == "1" and not os.path.isabs(text) and not text.startswith("/vsi"):
        return os.path.normpath(os.path.join(base, text))
    return text


def _rect(el, w_key="xSize", h_key="ySize"):
    if el is None:
        return None
    try:
        return tuple(
            float(el.get(k)) for k in ("xOff", "yOff", w_key, h_key)
        )  # type: ignore[return-value]
    except (TypeError, ValueError):
        return None


def _parse(path: str) -> _Index:
    import defusedxml.ElementTree as DET  # the VRT is a user's file

    with open(path, "rb") as fh:
        root = DET.fromstring(fh.read())
    base = os.path.dirname(os.path.abspath(path))
    width, height = int(root.get("rasterXSize", 0)), int(root.get("rasterYSize", 0))
    bands: List[_Band] = []
    overview_files: Tuple[str, ...] = ()
    for i, band in enumerate(root.findall("VRTRasterBand")):
        size = _TYPE_SIZE.get(band.get("dataType", ""), 8)
        sources = []
        for el in band:
            if not el.tag.endswith("Source"):
                continue
            fn = el.find("SourceFilename")
            if fn is None:
                continue
            dst = _rect(el.find("DstRect")) or (0.0, 0.0, float(width), float(height))
            src = _rect(el.find("SrcRect"))
            sources.append(
                _Source(
                    _resolve(fn.text, fn.get("relativeToVRT"), base),
                    dst,  # type: ignore[arg-type]
                    None if src is None else (src[2], src[3]),
                )
            )
        bands.append(_Band(size, tuple(sources)))
        if i == 0:
            overview_files = tuple(
                _resolve(
                    o.findtext("SourceFilename"),
                    o.find("SourceFilename").get("relativeToVRT"),
                    base,
                )
                for o in band.findall("Overview")
                if o.find("SourceFilename") is not None
            )
    warped = None
    if root.get("subClass") == "VRTWarpedDataset":
        sd = root.find("GDALWarpOptions/SourceDataset")
        if sd is not None:
            warped = _resolve(sd.text, sd.get("relativeToVRT"), base)
    return _Index(
        width,
        height,
        tuple(bands),
        overview_files,
        warped,
        root.find("OverviewList") is not None,
    )


def _stamp(path: str):
    try:
        st = os.stat(path)
        return st.st_mtime_ns, st.st_size
    except OSError:
        return None


@functools.lru_cache(maxsize=16)
def _index_at(path: str, stamp) -> _Index:
    return _parse(path)


def _index(path: str) -> _Index:
    """The parsed VRT at *path*, once per file version in this process."""
    return _index_at(path, _stamp(path))


def _is_vrt_file(path: str) -> bool:
    try:
        with open(path, "rb") as fh:
            return b"<VRTDataset" in fh.read(512)
    except OSError:
        return path.lower().endswith(".vrt")


# The headers of sources, by (path, the version of the VRT that names them, depth), for one Spark task: a source is
# opened once in a task while its VRT is unchanged, so a read stats no source. The next task (or process) opens them
# again, and so does a new version of the VRT (minted again after building overviews).
_HEADERS: dict = {}
_HEADERS_MAX = 8192
_HEADERS_LOCK = threading.Lock()
_HEADERS_TASK: list = [
    None
]  # the task the headers were opened in (None: no task, the driver)


def _task() -> Optional[Tuple[int, int]]:
    """``(stage, task attempt)`` of the Spark task this runs in, or None outside one."""
    try:
        from pyspark import TaskContext

        tc = TaskContext.get()
    except ImportError:
        return None
    return None if tc is None else (tc.stageId(), tc.taskAttemptId())


def _open_header(path: str, version, depth: int):
    """``(width, height, factors)`` of the source at *path*: the overview factors at which a downsampled read of it
    decodes that much less. None when it cannot be opened."""
    from databricks.labs.gbx.pyrx._env import open_raster

    try:
        with open_raster(
            path
        ) as ds:  # the shared opener: the driver policy and the remote-path gate judge it
            width, height, factors, driver = (
                ds.width,
                ds.height,
                tuple(ds.overviews(1)),
                ds.driver,
            )
    except (
        Exception
    ):  # noqa: BLE001 - a source that cannot be opened counts at full resolution
        return None
    if driver == "VRT":
        factors = _vrt_factors(path, factors, version, depth)
    return width, height, factors


def _headers(paths, version, depth: int = 0) -> dict:
    """The header of each of *paths*; those not yet known are opened on the pool ``mint_vrt`` scans with (a Volume
    open is a round trip, so a window over a hundred members waits on one round of them, not a hundred).
    """
    from databricks.labs.gbx.ds._mosaic import _parallel_map, _scan_workers

    keys = {p: (p, version, depth) for p in dict.fromkeys(paths)}
    task = _task()
    with _HEADERS_LOCK:
        if (
            task != _HEADERS_TASK[0]
        ):  # a new task: a source rewritten since is opened again
            _HEADERS.clear()
            _HEADERS_TASK[0] = task
        missing = [p for p, k in keys.items() if k not in _HEADERS]
    if missing:
        found = _parallel_map(
            lambda p: _open_header(p, version, depth),
            missing,
            _scan_workers(None, missing),
        )
        with _HEADERS_LOCK:
            if len(_HEADERS) + len(missing) > _HEADERS_MAX:
                _HEADERS.clear()
            _HEADERS.update({keys[p]: h for p, h in zip(missing, found)})
    with _HEADERS_LOCK:
        return {p: _HEADERS.get(k) for p, k in keys.items()}


def _vrt_factors(
    path: str, factors: Tuple[int, ...], version, depth: int
) -> Tuple[int, ...]:
    """The factors of a VRT source that are real overviews: a warped VRT's implicit ones, which GDAL makes from the
    overviews of the dataset it warps, so only those that dataset has. Any other VRT's are not followed.
    """
    if depth >= _MAX_DEPTH:
        return ()
    try:
        idx = _index(path)
    except Exception:  # noqa: BLE001 - a VRT that cannot be parsed is not followed
        return ()
    if idx.warped_source is None or idx.overview_list or idx.overview_files:
        return ()
    under = _headers([idx.warped_source], version, depth + 1)[idx.warped_source]
    if under is None:
        return ()
    return tuple(f for f in factors if f in set(under[2]))


@dataclass(frozen=True)
class Decode:
    """The bytes a window of a level decodes from the sources it covers, and the sources among them that decode
    finer than the level (no overview at its factor)."""

    nbytes: int
    covered: int
    short: Tuple[str, ...]


# RUST-REVISIT: no candidate; per read, a loop over the covered sources and GDAL header opens (see the rust-revisit register, section 7, "VRT overview read gate").
def decoded_at_level(
    path: str,
    level: int,
    factor: Tuple[float, float],
    window: Tuple[float, float, float, float],
) -> Optional[Decode]:
    """The decode of a read of *window* (col, row, width, height in the VRT's full-resolution pixels) of the VRT at
    *path*, at overview *level*, whose pixels are *factor* (x, y) of the full-resolution ones. None where the level is
    a raster of its own (an ``.ovr``, or an ``<Overview>`` file that is no VRT), decoded at the level's size. A VRT
    this cannot parse raises (the caller counts the window at full resolution)."""
    version = _stamp(path)
    idx = _index_at(path, version)
    followed = True  # the sources' own overviews are what the level reads
    if idx.overview_files:
        if level < len(idx.overview_files) and not _is_vrt_file(
            idx.overview_files[level]
        ):
            return None
        followed = False  # an <Overview> VRT is not followed: every source counts at full resolution
    elif os.path.exists(path + ".ovr"):
        return None
    c0, r0, ww, wh = window
    c1, r1 = c0 + ww, r0 + wh
    hits = []
    for band in idx.bands:
        for s in band.sources:
            dc, dr, dw, dh = s.dst
            ow = min(c1, dc + dw) - max(c0, dc)
            oh = min(r1, dr + dh) - max(r0, dr)
            if ow > 0 and oh > 0 and dw > 0 and dh > 0:
                hits.append((band, s, ow, oh))
    heads = _headers([s.path for _, s, _, _ in hits], version)
    total, short = 0.0, []
    for band, s, ow, oh in hits:
        dw, dh = s.dst[2], s.dst[3]
        head = heads[s.path]
        factors: Tuple[int, ...] = head[2] if head is not None and followed else ()
        if s.src is not None:
            sw, sh = s.src
        elif head is not None:
            sw, sh = float(head[0]), float(head[1])
        else:
            sw, sh = dw, dh
        sx, sy = sw / dw, sh / dh  # source pixels per VRT pixel
        ask = min(
            factor[0] * sx, factor[1] * sy
        )  # source pixels per pixel of the level
        eff = max((f for f in factors if f <= ask * (1 + _TOLERANCE)), default=1)
        if eff * _SHORT < ask:
            short.append(s.path)
        total += ow * oh * sx * sy / (eff * eff) * band.size
    return Decode(int(math.ceil(total)), len(hits), tuple(dict.fromkeys(short)))


def level_check(
    path: str, level: int, native: Tuple[int, int]
) -> Callable[[object, object, Optional[int]], None]:
    """The check ``read_clip`` runs on the window of a read of the VRT at *path* at overview *level* (*native* is the
    VRT's full-resolution width and height): it raises ``StageTooLargeError`` with a Fix when the sources the window
    covers decode to more than the cap. A VRT it cannot parse counts the window at full resolution.
    """

    def check(ds, win, cap_bytes: Optional[int]) -> None:
        if cap_bytes is None:
            return
        fx, fy = native[0] / ds.width, native[1] / ds.height
        window = (
            float(win.col_off) * fx,
            float(win.row_off) * fy,
            float(win.width) * fx,
            float(win.height) * fy,
        )
        try:
            got = decoded_at_level(path, level, (fx, fy), window)
        except (
            Exception
        ):  # noqa: BLE001 - unparsed: every pixel of the window at full resolution
            import numpy as np

            size = max(np.dtype(d).itemsize for d in ds.dtypes)
            got = Decode(int(window[2] * window[3]) * ds.count * size, 0, ())
        if got is None or got.nbytes <= cap_bytes:
            return
        from databricks.labs.gbx.pyrx.core.budget import StageTooLargeError

        nominal = int(round(min(fx, fy)))
        why = ""
        if got.short:
            why = (
                f" {len(got.short)} of the {got.covered} sources it covers have no overview at 1/{nominal}, so GDAL "
                f"reads them finer (the first is {os.path.basename(got.short[0])})."
            )
        raise StageTooLargeError(
            f"gbx_rst_fromfile: the window of the VRT at 1/{nominal} decodes {got.nbytes} bytes from its sources, "
            f"over the {cap_bytes}-byte cap.{why} Fix: build the same overview levels on every source "
            "(gbx_rst_buildoverviews or gdaladdo) and mint the VRT again, or pass a coarser resolution or a "
            "smaller geom."
        )

    return check


__all__ = ["Decode", "decoded_at_level", "level_check"]
