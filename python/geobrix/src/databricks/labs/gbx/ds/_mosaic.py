"""on-demand (mint) transient VRT builder.

Provides :func:`mint_vrt`, which assembles a TRANSIENT GDAL VRT over a
dynamic tile collection — a filtered query result, an ad-hoc list, or a
directory of COG files — without persisting the index alongside the tiles.

This is the counterpart to the *persisted* ``mosaic.vrt`` that
:func:`~databricks.labs.gbx.ds.cog_writer.CogGbxWriter.commit` writes after a
full mosaic-mode write.  The minted VRT is ephemeral: the caller opens it, uses
it, and may discard it.

Sources may differ in CRS and pixel size. Each one that is not on the target grid
is wrapped in a warped VRT (``rasterio.vrt.WarpedVRT``, saved as a ``.vrt`` file) and the
mosaic composites those, so no pixel is read until a window is requested.

Light-tier safe: pure Python + rasterio only — no ``osgeo`` / native GDAL
Python bindings, no Spark session, no ``_jvm`` / ``_jsc``.

Exported names
--------------
:func:`mint_vrt`
    Build a transient VRT over an explicit tile list.
"""

from __future__ import annotations

import contextlib
import contextvars
import hashlib
import logging
import math
import numbers
import os
import re
import shutil
import threading
import uuid
import warnings
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from typing import Callable, Iterator, List, Optional, Sequence, Tuple, TypeVar, Union
from xml.sax.saxutils import escape

from databricks.labs.gbx.ds.cog_writer import (
    _build_mosaic_vrt,
    _common_overviews,
    _tile_meta,
)
from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir

__all__ = ["mint_vrt", "minted_vrt"]

_logger = logging.getLogger(__name__)


# Resampling a warped member may use, by the name a caller gives (lower case, no underscore).
_RESAMPLING = {
    "nearest": "nearest",
    "bilinear": "bilinear",
    "cubic": "cubic",
    "cubicspline": "cubic_spline",
    "lanczos": "lanczos",
    "average": "average",
    "mode": "mode",
    "max": "max",
    "min": "min",
    "med": "med",
    "q1": "q1",
    "q3": "q3",
    "sum": "sum",
    "rms": "rms",
}
# A class code must stay a class code: only these pick an existing value rather than make a new one.
_CLASS_SAFE = frozenset({"nearest", "mode"})
_KINDS = ("continuous", "categorical")
_MAX_DIM = 2**31 - 1
# Relative tolerance of "the same pixel size": float noise in a tile's header is not a different size, and a
# call over such tiles keeps the plain (no warp) mosaic it always built.
_SAME = 1e-6
# A foreign source's pixel size is an estimate (the UTM scale factor moves 0.6 m to 0.59997 m): it is rounded to
# this many significant figures, and snapped to a source's own size within _SNAP.
_SIG = 4
_SNAP = 1e-3

# Header opens of a mint run on a bounded pool of threads. Each open is a GDAL open of one file (rasterio releases the
# GIL for it), and on a UC Volume it is a FUSE round trip of about 100 ms, so a serial scan of thousands of members
# is minutes of waiting. The default is a few threads per CPU under a ceiling; ``workers=`` of the call or this
# environment variable sets it (1 = serial), up to _WORKERS_MAX.
WORKERS_ENV = "GBX_MINT_VRT_WORKERS"
_WORKERS_PER_CPU = 4
_WORKERS_DEFAULT_CAP = 32
_WORKERS_MAX = 128
# With no workers= and no environment setting, the pool is used where an open waits (a Volume, DBFS, a remote or
# /vsi name) or the call has many members; a few local files are read one by one (a thread costs more than a local
# open, measured 1.5x slower on 3,000 files of a local disk).
_POOL_MIN_MEMBERS = 256
_WAITING_PREFIXES = ("/volumes/", "/dbfs/", "/vsi", "dbfs:", "file:/volumes/")

_T = TypeVar("_T")
_R = TypeVar("_R")


def _cpus() -> int:
    try:
        return max(1, len(os.sched_getaffinity(0)))  # the CPUs this process may use
    except AttributeError:  # no affinity call on this platform
        return max(1, os.cpu_count() or 1)


def _worker_count(workers: Optional[int]) -> int:
    """How many threads a header scan may use: *workers*, else ``GBX_MINT_VRT_WORKERS``, else a few per CPU under a cap."""
    source = "workers="
    value = workers
    if value is None:
        raw = os.environ.get(WORKERS_ENV, "").strip()
        if raw:
            source, value = WORKERS_ENV, raw
    if value is None:
        return min(_WORKERS_DEFAULT_CAP, _WORKERS_PER_CPU * _cpus())
    try:
        if isinstance(value, bool) or (
            isinstance(value, float) and not value.is_integer()
        ):
            raise ValueError(value)
        n = int(value)
    except (TypeError, ValueError):
        n = 0
    if not 1 <= n <= _WORKERS_MAX:
        raise _fix(
            f"{source} must be a whole number from 1 to {_WORKERS_MAX}, got {value!r}",
            f"pass workers=<n> or set {WORKERS_ENV} (1 reads the headers one by one)",
        )
    return n


def _waits_on_open(path) -> bool:
    """Whether opening *path* is a round trip: a UC Volume or DBFS path, a ``/vsi`` name or any URL."""
    p = os.fspath(path).lower()
    return p.startswith(_WAITING_PREFIXES) or "://" in p


# GDAL's netCDF and HDF5 drivers are not thread safe (two threads of one process in them crash it: SIGSEGV in
# H5CX_pop), so a member named for either is read by one thread.
_HDF_SUFFIXES = (".nc", ".nc4", ".cdf", ".h5", ".hdf5", ".he5", ".hdf")


def _scan_workers(workers: Optional[int], paths: Sequence[str]) -> int:
    """The threads a call uses. A *workers* of the call or ``GBX_MINT_VRT_WORKERS`` is used as given. Otherwise the
    default pool where a member is on a Volume, DBFS or a remote name, or there are ``_POOL_MIN_MEMBERS`` members or
    more; a few local files are read serially (1). A call with a netCDF or HDF member (by its name) is always serial.
    """
    n = _worker_count(workers)
    if any(os.fspath(p).lower().endswith(_HDF_SUFFIXES) for p in paths):
        return 1
    if workers is not None or os.environ.get(WORKERS_ENV, "").strip():
        return n
    if len(paths) >= _POOL_MIN_MEMBERS or any(_waits_on_open(p) for p in paths):
        return n
    return 1


def _read_header(path: str) -> dict:
    """``_tile_meta`` of one member, with its overview factors; a file GDAL cannot read raises the same kind of error
    with a ``Fix:``."""
    from rasterio.errors import RasterioIOError

    try:
        return _tile_meta(path, overviews=True)
    except RasterioIOError as exc:
        raise type(exc)(
            f"mint_vrt: cannot read the member {path} ({exc}). Fix: re-write or remove this member; "
            "it may be cut short"
        ) from exc


@contextlib.contextmanager
def _caller_env() -> Iterator[Optional[dict]]:
    """The GDAL options of the rasterio.Env the calling thread is in (None: not in one). rasterio keeps its Env per
    thread, so a worker enters the same options to open a file as the call would have.
    """
    try:
        from rasterio.env import getenv, hasenv

        yield dict(getenv()) if hasenv() else None
    except ImportError:
        yield None


# RUST-REVISIT: no candidate; the scan is I/O-bound GDAL header opens (see the rust-revisit register, section 7, "mint_vrt header scan").
def _parallel_map(
    fn: Callable[[_T], _R], items: Sequence[_T], workers: Optional[int]
) -> List[_R]:
    """``[fn(x) for x in items]``, on up to *workers* threads (see ``_worker_count``), in the order of *items*.

    Each worker runs in a copy of the caller's context (the remote-path switch of ``_gdal_policy`` is a context
    variable) and inside the caller's rasterio.Env, so an open there is judged and configured as the serial one.
    Items are handed out in order, one at a time, and a failure stops the hand-out. Every item before the failed one
    was handed out first and runs to its end, so the error raised is that of the FIRST failing item in order, as a
    serial loop raises it: the same exception object, whatever the threads' timing.
    """
    n = len(items)
    threads = min(_worker_count(workers), n)
    if threads <= 1:
        return [fn(x) for x in items]

    results: List = [None] * n
    errors: dict = {}
    lock = threading.Lock()
    nxt = [0]

    def claim() -> Optional[int]:
        with lock:
            if errors or nxt[0] >= n:
                return None
            nxt[0] += 1
            return nxt[0] - 1

    def work(env: Optional[dict]) -> None:
        scope = contextlib.nullcontext()
        if env is not None:
            import rasterio

            scope = rasterio.Env(**env)
        with scope:
            while True:
                i = claim()
                if i is None:
                    return
                try:
                    results[i] = fn(items[i])
                except (
                    BaseException
                ) as exc:  # noqa: BLE001 - re-raised below, in item order
                    with lock:
                        errors[i] = exc
                    return

    with (
        _caller_env() as env,
        ThreadPoolExecutor(max_workers=threads, thread_name_prefix="gbx-mint") as pool,
    ):
        futures = [
            pool.submit(contextvars.copy_context().run, work, env)
            for _ in range(threads)
        ]
        for f in futures:
            f.result()
    if errors:
        raise errors[min(errors)]
    return results


def _fix(msg: str, fix: str) -> ValueError:
    return ValueError(f"mint_vrt: {msg}. Fix: {fix}")


def _name(meta: dict) -> str:
    return os.path.basename(meta["path"])


def _bounds(meta: dict) -> Tuple[float, float, float, float]:
    from rasterio.transform import array_bounds

    return array_bounds(meta["height"], meta["width"], meta["transform"])


def _pixel(meta: dict) -> Tuple[float, float]:
    t = meta["transform"]
    return abs(t.a), abs(t.e)


def _same_pixel(a: Tuple[float, float], b: Tuple[float, float]) -> bool:
    return math.isclose(a[0], b[0], rel_tol=_SAME) and math.isclose(
        a[1], b[1], rel_tol=_SAME
    )


def _check_bands(bands):
    """The *bands* of ``mint_vrt`` as a list of ints from 1, or None; ValueError with a Fix for anything else."""
    if bands is None:
        return None
    ok = (
        isinstance(bands, (list, tuple))
        and len(bands) > 0
        and all(
            isinstance(b, numbers.Integral) and not isinstance(b, bool) and b >= 1
            for b in bands
        )
    )
    if not ok:
        raise _fix(
            f"bands {bands!r} is not a list of band numbers from 1",
            "pass the 1-based source bands to take, in the order wanted, for example bands=[1, 2, 3]",
        )
    return [int(b) for b in bands]


def _check_bands_held(bands, metas) -> None:
    """Refuse *bands* that name a band some source does not have (its header count is in *metas*)."""
    if bands is None:
        return
    few = [m for m in metas if m["count"] < max(bands)]
    if few:
        raise _fix(
            f"bands {bands} name band {max(bands)}, and {os.path.basename(few[0]['path'])} has {few[0]['count']} "
            f"({len(few)} of {len(metas)} sources have fewer)",
            "take only the bands every source has",
        )


def _check_args(resolution, resampling, kind, nodata):
    """Validate the grid and resampling arguments: ``(xres, yres) | None``, the resampling name or ``None``."""
    res = None
    if resolution is not None:
        vals = (
            tuple(resolution)
            if isinstance(resolution, (tuple, list))
            else (resolution, resolution)
        )
        ok = len(vals) == 2 and all(
            isinstance(v, numbers.Real)
            and not isinstance(v, bool)
            and math.isfinite(v)
            and v > 0
            for v in vals
        )
        if not ok:
            raise _fix(
                f"resolution {resolution!r} is not a positive pixel size",
                "pass one number, or (x_size, y_size), in the units of the target CRS (for example 1.0)",
            )
        res = (float(vals[0]), float(vals[1]))
    name = None
    if resampling is not None:
        name = _RESAMPLING.get(
            str(resampling).lower().replace("_", "").replace("-", "")
        )
        if name is None:
            raise _fix(
                f"resampling {resampling!r} is not one a warp can use",
                "pass one of " + ", ".join(sorted(_RESAMPLING)),
            )
    if kind is not None and kind not in _KINDS:
        raise _fix(
            f"kind {kind!r} is not a data kind",
            "pass kind='continuous' (bilinear by default) or kind='categorical' (nearest by default)",
        )
    if kind == "categorical" and name is not None and name not in _CLASS_SAFE:
        raise _fix(
            f"resampling {name!r} would blend class codes into values that are no class",
            "use resampling='nearest' or 'mode' for categorical data, or kind='continuous' to blend",
        )
    if nodata is not None and (
        not isinstance(nodata, numbers.Real) or isinstance(nodata, bool)
    ):
        raise _fix(
            f"nodata {nodata!r} is not a number",
            "pass a number such as -9999 or float('nan')",
        )
    return res, name


def _majority_crs(metas: List[dict]):
    """The CRS whose sources cover the most area: each source's planar area in its own CRS, in square metres, summed
    per distinct CRS (overlaps count twice). A tie raises, since no CRS is then the majority.
    """
    from shapely.geometry import box

    from databricks.labs.gbx.core.crs import area_m2, crs_equal, crs_to_canonical

    groups: List[list] = []  # [crs, area_m2, count]
    for m in metas:
        area = area_m2(box(*_bounds(m)), m["crs"])
        for g in groups:
            if crs_equal(g[0], m["crs"]):
                g[1] += area
                g[2] += 1
                break
        else:
            groups.append([m["crs"], area, 1])
    groups.sort(key=lambda g: -g[1])
    if len(groups) > 1 and math.isclose(groups[0][1], groups[1][1], rel_tol=1e-6):
        names = ", ".join(str(crs_to_canonical(g[0])) for g in groups[:2])
        raise _fix(
            f"the sources cover the same area in two CRSs ({names}), so there is no majority to choose",
            "pass crs= (for example crs='EPSG:32613') to say which CRS the mosaic uses",
        )
    return groups[0][0]


def _round_sig(x: float) -> float:
    return float(f"{x:.{_SIG - 1}e}")


def _nominal(estimate: float, native: List[float]) -> float:
    """A foreign source's estimated pixel size as the size it was made at: the size of a source already on the
    target when they agree within ``_SNAP`` (0.59997 -> the 0.6 of its neighbour), else rounded to ``_SIG``
    significant figures."""
    r = _round_sig(estimate)
    for v in native:
        if math.isclose(r, v, rel_tol=_SNAP):
            return v
    return r


def _resolve_target(metas: List[dict], crs, res):
    """The target ``(crs, (xres, yres), warp)``, or ``None`` when every source already is on it.

    The rule, where the caller gives neither: the CRS that covers the most area, and the finest pixel size among
    the sources. A source in the target CRS counts at its own size, exactly; a source in another CRS counts at the
    size it would have in the target (see :func:`_nominal`). ``warp`` is True for each source off the target
    grid: another CRS, or another pixel size.
    """
    from rasterio.warp import calculate_default_transform

    from databricks.labs.gbx.core.crs import crs_equal, resolve_crs

    with_crs = [m["crs"] is not None for m in metas]
    if crs is not None or (any(with_crs) and not all(with_crs)):
        if not all(with_crs):
            lacking = ", ".join(_name(m) for m in metas if m["crs"] is None)
            raise _fix(
                f"these sources have no CRS: {lacking}",
                "assign the CRS to each (rio edit-info --crs, or gbx_rst_setsrid) before mosaicking them",
            )
    elif not any(with_crs):
        return None  # no CRS anywhere: nothing to warp, the legacy path
    if crs is None and res is None:
        # the common case: one CRS, one pixel size -> the existing builder, with no warp
        first = metas[0]
        if all(crs_equal(first["crs"], m["crs"]) for m in metas) and all(
            _same_pixel(_pixel(first), _pixel(m)) for m in metas
        ):
            return None
    if crs is not None:
        try:
            target = resolve_crs(crs)
        except Exception as exc:  # noqa: BLE001 - resolve_crs names its own Fix
            raise _fix(
                f"crs {crs!r} is not a CRS ({exc})",
                "pass EPSG:<code>, WKT or an SRID",
            ) from exc
    else:
        target = _majority_crs(metas)
    in_target = [crs_equal(target, m["crs"]) for m in metas]
    if res is None:
        native = [_pixel(m) for m, same in zip(metas, in_target) if same]
        sizes = list(native)
        for m, same in zip(metas, in_target):
            if same:
                continue
            t, _, _ = calculate_default_transform(
                m["crs"], target, m["width"], m["height"], *_bounds(m)
            )
            est = (abs(t.a), abs(t.e))
            sizes.append(
                (
                    _nominal(est[0], [n[0] for n in native]),
                    _nominal(est[1], [n[1] for n in native]),
                )
            )
        res = (min(z[0] for z in sizes), min(z[1] for z in sizes))
    warp = [
        (not same) or (not _same_pixel(_pixel(m), res))
        for m, same in zip(metas, in_target)
    ]
    if not any(warp):
        return None
    return target, res, warp


def _choose_resampling(name, kind, metas, warp):
    """The resampling of the warped members: *name* when given, else the default of the data kind.

    A palette raster is categorical. A group of warped members that mixes palette and plain rasters has no one
    default, so the caller says which kind it is.
    """
    if name is not None:
        return name
    if kind is None:
        from rasterio.enums import ColorInterp

        pal = {
            ColorInterp.palette in m["colorinterp"] for m, w in zip(metas, warp) if w
        }
        if len(pal) > 1:
            raise _fix(
                "the sources to warp mix colour-table (class) rasters with plain ones, so no one resampling fits",
                "pass kind='categorical' (nearest) or kind='continuous' (bilinear), or resampling=",
            )
        kind = "categorical" if pal == {True} else "continuous"
    return "nearest" if kind == "categorical" else "bilinear"


def _warn_sum_crs_change(name, metas, warp, target) -> None:
    """Warn, once per mint call, that GDAL's ``sum`` can undercount a warp that changes the CRS.

    GDAL's ``sum`` warp kernel clips each destination cell against the source cells it covers. A sort bug in that
    clip (on 90-degree ties) makes the polygon cross itself, so a cell whose west edge lies exactly on a source cell
    edge can count as little as half its sum. It needs the polygon-clip path, which only a warp that changes the CRS
    takes; a warp inside one CRS is exact. GDAL reads the VRT lazily, so the result cannot be corrected here.
    """
    if name != "sum":
        return
    from databricks.labs.gbx.core.crs import crs_equal

    if not any(w and not crs_equal(m["crs"], target) for m, w in zip(metas, warp)):
        return
    warnings.warn(
        "resampling='sum' through a warp that changes the CRS can undercount cells: GDAL's sum kernel "
        "(GDAL 3.13 and earlier; 3.14 fixes only exactly rectangular pixels) counts too little in a "
        "destination cell whose edge lies exactly on a source cell edge, by up to half in a pyramid. Members in the same CRS as the mosaic are exact, and resampling='average' "
        "is not affected. The VRT is read by GDAL, so GeoBrix cannot correct it. See "
        "https://github.com/OSGeo/gdal/issues/15413 and https://github.com/OSGeo/gdal/issues/15847.",
        UserWarning,
        stacklevel=3,
    )


def _fill_value(metas, warp, nodata):
    """``(mosaic NoData, [each source's own NoData])``. The mosaic's is the caller's, else the first source's that
    declares one: the value the warped members fill outside their footprint with. A source's own is that of its
    first band that has one (a warp takes one NoData for all bands)."""
    own = [next((v for v in m["nodatavals"] if v is not None), None) for m in metas]
    fill = (
        nodata if nodata is not None else next((v for v in own if v is not None), None)
    )
    if fill is None:
        raise _fix(
            "no source declares a NoData value, so a warped member has nothing to mark the area outside its "
            "footprint with (the fill would be 0, a valid value, and would paint over its neighbour)",
            "pass nodata= (for example nodata=0 for 8-bit imagery or nodata=-9999 for elevation), or set one on the sources",
        )
    fill = float(fill)
    import numpy as np

    for m, w in zip(metas, warp):
        if not w:
            continue
        for dt in {np.dtype(d) for d in m["dtypes"]}:
            if np.issubdtype(dt, np.integer):
                info = np.iinfo(dt)
                if not (fill.is_integer() and info.min <= fill <= info.max):
                    raise _fix(
                        f"NoData {fill!r} cannot be stored in {_name(m)}, a {dt.name} raster",
                        f"pass nodata= a value that {dt.name} holds ({info.min} to {info.max}), or convert the source first",
                    )
    return fill, own


def _grid_of(meta, target, res, anchor):
    """``(transform, width, height)`` of the part of the target grid that covers *meta*'s footprint: pixels on the
    grid lines of *anchor*, rounded outward so the footprint is inside."""
    from rasterio import Affine
    from rasterio.warp import transform_bounds

    xres, yres = res
    ax, ay = anchor
    left, bottom, right, top = transform_bounds(
        meta["crs"], target, *_bounds(meta), densify_pts=21
    )
    col0 = math.floor((left - ax) / xres + 1e-9)
    col1 = math.ceil((right - ax) / xres - 1e-9)
    row0 = math.floor((ay - top) / yres + 1e-9)
    row1 = math.ceil((ay - bottom) / yres - 1e-9)
    width, height = col1 - col0, row1 - row0
    if not (0 < width <= _MAX_DIM and 0 < height <= _MAX_DIM):
        raise _fix(
            f"{_name(meta)} covers {width} x {height} pixels at {xres:g} x {yres:g} in the target CRS",
            "pass a coarser resolution=, or a crs= in which the source has a sensible extent",
        )
    return (
        Affine(xres, 0.0, ax + col0 * xres, 0.0, -yres, ay - row0 * yres),
        width,
        height,
    )


def _under(path: str, root: str) -> Optional[str]:
    """*path* relative to the folder *root*, with ``/``, or ``None`` when it is not under it."""
    rel = os.path.relpath(path, root)
    if rel.split(os.sep)[0] == os.pardir or os.path.isabs(rel):
        return None
    return rel.replace(os.sep, "/")


def _write_warped(
    path, target, grid, resampling, src_nodata, fill, dest, source_ref=None
) -> Tuple[int, ...]:
    """Write the warped VRT of one source onto *grid* to *dest*, and return its overview factors. This opens the
    source once and reads no pixel: GDAL reads it only when a window of the mosaic is. *source_ref*: the path of the
    source relative to the folder the warped VRT will sit in, where it sits under the mosaic's folder (the pair then
    moves as one). The factors are the warped VRT's implicit overviews, which GDAL makes from the source's own (a
    warp of each source overview): a source with none gives none.
    """
    from rasterio.enums import Resampling
    from rasterio.vrt import WarpedVRT

    from databricks.labs.gbx.pyrx._env import open_raster

    transform, width, height = grid
    with (
        open_raster(path) as src,
        WarpedVRT(
            src,
            crs=target,
            transform=transform,
            width=width,
            height=height,
            resampling=Resampling[resampling],
            nodata=fill,
            src_nodata=src_nodata,
        ) as vrt,
    ):
        xml = vrt.tags(ns="xml:VRT")["xml:VRT"]
        factors = tuple(vrt.overviews(1))
    if source_ref is not None:
        xml = re.sub(
            r'<SourceDataset relativeToVRT="0">.*?</SourceDataset>',
            lambda _: f'<SourceDataset relativeToVRT="1">{escape(source_ref)}</SourceDataset>',
            xml,
            count=1,
            flags=re.S,
        )
    with open(dest, "w", encoding="utf-8") as fh:
        fh.write(xml)
    return factors


def _warp_members(
    abs_paths,
    metas,
    plan,
    resampling,
    kind,
    nodata,
    work_dir,
    root,
    folder_stem=None,
    workers=None,
):
    """Write the warped VRT of each source off the target grid into *work_dir*, and describe the mosaic over them.

    *root* is the folder the mosaic will sit in. A member under it is linked by a path relative to the mosaic, so
    the mosaic and its folder can be copied together. The warped VRTs sit in *root* (``folder_stem=None``) or in
    ``<root>/<folder_stem>_warped_<token>``; the token names the inputs, so one set of inputs always has one folder
    and a different set never reuses it. Each source header is opened once to decide the grid (by the caller) and
    once more for each warped source here; nothing is read back.

    Returns ``(paths, metas, fill, refs, folder)``: the member paths, headers and relative links of the mosaic
    builder, the mosaic NoData, and the folder name (``""`` for *root*).
    """
    target, res, warp = plan
    name = _choose_resampling(resampling, kind, metas, warp)
    _warn_sum_crs_change(name, metas, warp, target)
    fill, own = _fill_value(metas, warp, nodata)
    for m, w in zip(metas, warp):
        if (
            w
            and m["own_mask"]
            and not m["alpha"]
            and all(v is None for v in m["nodatavals"])
        ):
            raise _fix(
                f"{_name(m)} is masked by a mask band, which a warp does not carry over",
                "give the source a NoData value, or apply its mask to the pixels first",
            )
    unwarped = [m for m, w in zip(metas, warp) if not w]
    t0 = unwarped[0]["transform"] if unwarped else None
    anchor = (
        (t0.c, t0.f) if t0 is not None else (0.0, 0.0)
    )  # on grid lines of a source that is not resampled
    grids = {
        i: _grid_of(m, target, res, anchor)
        for i, (m, w) in enumerate(zip(metas, warp))
        if w
    }

    # the whole mosaic must stay addressable, not only each member
    lefts, rights, tops, bottoms = [], [], [], []
    for i, m in enumerate(metas):
        if i in grids:
            tr, w_, h_ = grids[i]
        else:
            tr, w_, h_ = m["transform"], m["width"], m["height"]
        lefts.append(tr.c)
        rights.append(tr.c + w_ * abs(tr.a))
        tops.append(tr.f)
        bottoms.append(tr.f - h_ * abs(tr.e))
    cols = (max(rights) - min(lefts)) / res[0]
    rows = (max(tops) - min(bottoms)) / res[1]
    if cols > _MAX_DIM or rows > _MAX_DIM:
        raise _fix(
            f"the mosaic would be {cols:.0f} x {rows:.0f} pixels at {res[0]:g} x {res[1]:g}",
            "pass a coarser resolution=, or mosaic the sources of one area at a time",
        )

    folder = ""
    if folder_stem is not None:
        from databricks.labs.gbx.core.crs import crs_to_exact_canonical

        key = repr(
            (
                abs_paths,
                crs_to_exact_canonical(target),
                res,
                name,
                fill,
                [own[i] for i in grids],
            )
        )
        folder = f"{folder_stem}_warped_{hashlib.sha1(key.encode()).hexdigest()[:8]}"
    folder_dir = os.path.join(root, folder) if folder else root

    paths, new_metas, refs = list(abs_paths), list(metas), [None] * len(metas)
    jobs = []
    for i, m in enumerate(metas):
        if i not in grids:
            refs[i] = _under(
                abs_paths[i], root
            )  # None: not under root, linked by its path
            continue
        stem = re.sub(r"[^A-Za-z0-9_.-]", "_", os.path.splitext(_name(m))[0])[:40]
        fname = f"warp_{i:05d}_{stem}.vrt"
        under = _under(abs_paths[i], root)
        jobs.append(
            (
                i,
                fname,
                abs_paths[i],
                grids[i],
                own[i],
                os.path.join(work_dir, fname),
                None if under is None else os.path.relpath(abs_paths[i], folder_dir),
            )
        )

    def write(job):
        i, _, path, grid, src_nodata, dest, source_ref = job
        return _write_warped(
            path, target, grid, name, src_nodata, fill, dest, source_ref
        )

    # each warped source is opened once more here; the opens run on the pool, a failure is the first in member order
    factors = _parallel_map(write, jobs, workers)
    for (i, fname, *_), ovr in zip(jobs, factors):
        m = metas[i]
        tr, w_, h_ = grids[i]
        paths[i] = os.path.join(work_dir, fname)
        refs[i] = f"{folder}/{fname}" if folder else fname
        # the header of the warped VRT, from what is known: nothing is opened or read back
        new_metas[i] = {
            "path": paths[i],
            "width": w_,
            "height": h_,
            "transform": tr,
            "crs": target,
            "dtypes": m["dtypes"],
            "count": m["count"],
            "nodatavals": (fill,) * m["count"],
            "colorinterp": m["colorinterp"],
            "own_mask": False,
            "alpha": m["alpha"],
            "overviews": ovr,
        }
    return paths, new_metas, fill, refs, folder


def _members_in(vrt_path: str) -> int:
    """How many distinct members a VRT file names."""
    with open(vrt_path, encoding="utf-8") as fh:
        return len(
            set(re.findall(r"<SourceFilename[^>]*>(.*?)</SourceFilename>", fh.read()))
        )


def _publish(
    built: str, work_dir: str, out: str, dest_dir: str, folder: str, refs, paths
) -> None:
    """Publish a mosaic built in *work_dir* to *out*, with its warped VRTs in ``<dest_dir>/<folder>``.

    The warped VRTs go first and the mosaic last, through a file beside *out* that replaces it, so a failed call
    leaves a mosaic written earlier as it was. A failure removes only the files and the folder this call created.
    """
    from databricks.labs.gbx.ds.writer import _publish_merged

    os.makedirs(dest_dir, exist_ok=True)
    folder_dir = os.path.join(dest_dir, folder)
    made_dir = not os.path.isdir(folder_dir)
    os.makedirs(folder_dir, exist_ok=True)
    made, staged = [], f"{out}.{uuid.uuid4().hex[:8]}.tmp"
    try:
        for f in sorted(os.listdir(work_dir)):
            if f.startswith("warp_"):
                dst = os.path.join(folder_dir, f)
                existed = os.path.exists(dst)
                shutil.copyfile(os.path.join(work_dir, f), dst)
                if not existed:
                    made.append(dst)
        members = len({r if r is not None else p for r, p in zip(refs, paths)})
        _publish_merged(built, staged, members, _members_in)
        try:
            os.replace(staged, out)
        except OSError:  # a filesystem that cannot rename over a file: copy the bytes
            shutil.copyfile(staged, out)
    except Exception:
        for f in made:
            try:
                os.remove(f)
            except OSError:
                pass
        if made_dir:
            try:
                os.rmdir(folder_dir)  # only if nothing else is in it
            except OSError:
                pass
        raise
    finally:
        if os.path.exists(staged):
            os.remove(staged)


def mint_vrt(
    tile_paths: List[str],
    out: Optional[str] = None,
    *,
    crs: Union[int, str, None] = None,
    resolution: Union[float, Sequence[float], None] = None,
    resampling: Optional[str] = None,
    kind: Optional[str] = None,
    nodata: Optional[float] = None,
    workers: Optional[int] = None,
    bands: Optional[Sequence[int]] = None,
) -> str:
    """Build a transient GDAL VRT over *tile_paths*.

    The VRT is NOT placed alongside the tiles; it is written to a temp
    location (or to *out* when given) with **absolute** ``SourceFilename``
    paths so rasterio can resolve each member regardless of where the VRT
    file lives.

    Connect-safe: runs entirely on the driver/notebook Python process with no
    Spark session, no ``_jvm``, and no ``.rdd`` access.  No ``osgeo`` is
    required — the XML is built by the pure-Python
    :func:`~databricks.labs.gbx.ds.cog_writer._build_mosaic_vrt` routine.

    **Sources on different grids.**  Tiles may differ in CRS and pixel size.
    The mosaic is built on one target CRS and pixel size: the *crs* and
    *resolution* given, else the CRS that covers the most area (a tie raises)
    and the finest pixel size among the sources, in that CRS's units.  A
    source already on that CRS and pixel size is referenced as it is.  Each
    other source is wrapped in a warped VRT written as a ``.vrt`` file (in
    the mosaic's temp folder, or in ``<out stem>_warped_<token>/`` beside
    *out*), and the mosaic composites those.  No pixel is read until a
    window of the mosaic is.  A call over one CRS and pixel size gives the
    VRT it always did, plus the overview list below where every member
    has overviews.

    **Overviews.**  GDAL shows no overview of a VRT of two or more sources
    unless the VRT lists them.  Where every member has overviews, the
    mosaic lists the factors they all have (``<OverviewList>``, the finest
    common ones), so ``ds.overviews(1)`` reports them and a read at a
    level decodes each member's own overview at that factor.  A warped
    member has the overviews GDAL makes from its source's.  Where one
    member has none, the mosaic lists none, as before.

    With *out*, a mosaic over warped members names the files under *out*'s
    folder by relative paths, so the mosaic and its folders can be copied
    together; a source elsewhere is named by its absolute path.

    Cost: each source header is opened once, a warped source twice (its overview factors come from the same opens). The opens run on a bounded pool of threads
    (see *workers*), because on a UC Volume each is a round trip of about 100 ms. The VRT is the same, byte for
    byte, whatever the number of threads, and a source that cannot be opened raises the error of the first such
    source in *tile_paths* order, with a ``Fix:`` that names it.

    Parameters
    ----------
    tile_paths:
        Absolute paths to the tiles to include in the mosaic.  They must share
        band count and dtype; CRS and pixel size may differ.
    out:
        Optional destination path for the VRT.  When omitted the VRT is
        placed in a local temp directory (see
        :func:`~databricks.labs.gbx.pyrx.core.local_temp.new_local_temp_dir`).
        The caller is responsible for cleanup when the file is no longer
        needed.  A failed call leaves a mosaic written earlier to *out* as it was.
    crs:
        Target CRS (``EPSG:n``, an SRID, WKT).  ``None``: the majority CRS by area.
    resolution:
        Target pixel size in the units of the target CRS: one number, or ``(x_size, y_size)``.
        ``None``: the finest among the sources.
    resampling:
        ``nearest``, ``bilinear``, ``cubic``, ``cubic_spline``, ``lanczos``, ``average``, ``mode``, ``max``,
        ``min``, ``med``, ``q1``, ``q3``, ``sum`` or ``rms``.  ``None``: the default of *kind*.
    kind:
        ``"continuous"`` (default: bilinear) or ``"categorical"`` (nearest).  With no *kind*, a source with a
        colour table is categorical.  Categorical data with a blending resampling raises.
    nodata:
        The NoData of the mosaic and the fill of the warped members.  ``None``: the first NoData a source
        declares (of its first band that has one).  A mosaic that needs a warp and has none raises.  A pixel of
        a source equal to it is transparent, so pick a value the data never takes.
    workers:
        Threads that open the source headers: ``1`` reads them one by one, up to 128. ``None``: the
        ``GBX_MINT_VRT_WORKERS`` environment variable, else four per CPU up to 32 where a source is on a Volume,
        DBFS or a remote name or there are 256 sources or more, else one (a few local files).
    bands:
        The 1-based source bands the mosaic takes, in the order it gives them: ``[1, 2, 3]`` mosaics the red, green and
        blue of four-band scenes as a three-band raster, so a read decodes and carries three bands and no band select
        follows. Each band keeps the data type, NoData and colour interpretation of its source band, and every source must
        have the bands named. ``None`` (default): every band, as before.

    Returns
    -------
    str
        Absolute path to the written VRT file.

    Raises
    ------
    ValueError
        With a ``Fix:`` line, for a source with no CRS among sources that have one, a tie for the majority
        CRS, a resampling that does not fit the data kind, no NoData for a warped mosaic, a NoData the dtype
        cannot hold, a mosaic too large to address, a *workers* that is not a whole number from 1 to 128, or *bands*
        that are not band numbers from 1 or name a band a source does not have.
    """
    if not tile_paths:
        raise ValueError("mint_vrt: tile_paths must not be empty")
    res, resampling_name = _check_args(resolution, resampling, kind, nodata)
    bands = _check_bands(bands)

    # Normalise to absolute paths so that VRT member references survive a cwd change.
    abs_paths = [os.path.abspath(p) for p in tile_paths]
    workers = _scan_workers(
        workers, tile_paths
    )  # a bad value is refused before any file is opened
    metas = _parallel_map(_read_header, abs_paths, workers)
    _check_bands_held(bands, metas)
    plan = _resolve_target(metas, crs, res)

    if plan is None:
        return _mint_one_grid(abs_paths, metas, out, nodata, bands)

    work = new_local_temp_dir("gbx_mint_")
    if out is None:
        # Transient: the mosaic and the warped VRTs sit in one private temp dir, linked relative to it, so
        # removing it removes them.
        try:
            paths, member_metas, fill, refs, _ = _warp_members(
                abs_paths,
                metas,
                plan,
                resampling_name,
                kind,
                nodata,
                work,
                work,
                workers=workers,
            )
            vrt_path = _build_mosaic_vrt(
                paths,
                work,
                vrt_paths="absolute",
                metas=member_metas,
                nodata=fill,
                refs=refs,
                overview_factors=_common_overviews(member_metas),
                bands=bands,
            )
        except Exception:
            shutil.rmtree(work, ignore_errors=True)  # created by this call
            raise
        _logger.debug(
            "mint_vrt: wrote %d-tile transient VRT to %s", len(abs_paths), vrt_path
        )
        return vrt_path

    # With out: build in a local folder, then publish (see _publish). The warped VRTs are linked relative to out.
    out_abs = os.path.abspath(out)
    dest_dir = os.path.dirname(out_abs)
    try:
        paths, member_metas, fill, refs, folder = _warp_members(
            abs_paths,
            metas,
            plan,
            resampling_name,
            kind,
            nodata,
            work,
            dest_dir,
            folder_stem=os.path.splitext(os.path.basename(out_abs))[0],
            workers=workers,
        )
        built = _build_mosaic_vrt(
            paths,
            work,
            vrt_paths="absolute",
            metas=member_metas,
            nodata=fill,
            refs=refs,
            overview_factors=_common_overviews(member_metas),
            bands=bands,
        )
        _publish(built, work, out_abs, dest_dir, folder, refs, paths)
    finally:
        shutil.rmtree(work, ignore_errors=True)  # created by this call
    _logger.debug("mint_vrt: wrote %d-tile VRT to %s", len(abs_paths), out)
    return out


def _mint_one_grid(abs_paths, metas, out, nodata, bands=None) -> str:
    """The VRT over sources already on one CRS and pixel size: the mosaic builder over them as they are."""
    tmp_dir = new_local_temp_dir("gbx_mint_")
    factors = _common_overviews(metas)
    if out is not None:
        # Caller supplied a destination — write into a temp dir first, then move.
        try:
            built = _build_mosaic_vrt(
                abs_paths,
                tmp_dir,
                vrt_paths="absolute",
                metas=metas,
                nodata=nodata,
                overview_factors=factors,
                bands=bands,
            )
            dest_dir = os.path.dirname(os.path.abspath(out))
            if dest_dir:
                os.makedirs(dest_dir, exist_ok=True)
            # Content-only copy, NOT shutil.move/copy2: the destination may be a UC
            # Volume FUSE mount, where copy2's copystat -> utime() raises
            # "Operation not permitted". copyfile writes bytes only (no stat/mode/mtime),
            # and the VRT references tiles by absolute path so its location is irrelevant.
            shutil.copyfile(built, out)
        finally:
            shutil.rmtree(tmp_dir, ignore_errors=True)
        _logger.debug("mint_vrt: wrote %d-tile VRT to %s", len(abs_paths), out)
        return out

    # Transient: write into a private temp dir.  The VRT references tiles by
    # absolute path, so the temp dir location is irrelevant to rasterio.
    try:
        vrt_path = _build_mosaic_vrt(
            abs_paths,
            tmp_dir,
            vrt_paths="absolute",
            metas=metas,
            nodata=nodata,
            overview_factors=factors,
            bands=bands,
        )
    except Exception:
        shutil.rmtree(tmp_dir, ignore_errors=True)
        raise
    _logger.debug(
        "mint_vrt: wrote %d-tile transient VRT to %s", len(abs_paths), vrt_path
    )
    return vrt_path


@contextmanager
def minted_vrt(tile_paths: List[str], **grid) -> Iterator[str]:
    """Context-manager form of :func:`mint_vrt` that cleans up the temp VRT.

    Builds a transient VRT over *tile_paths* in a private temp directory
    (absolute member paths), yields its path for the duration of the ``with``
    block, and removes the temp directory (and the ``.vrt`` in it) on exit —
    including when the block raises. Member tiles are referenced by absolute
    path and are NOT copied into the temp dir, so cleanup never touches them.

    Use this for the common driver-side pattern of minting a VRT, opening it
    with rasterio for a windowed read, and discarding it::

        with minted_vrt(tile_paths) as vrt_path:
            with open_data(vrt_path) as ds:
                data = ds.read(window=viewport)

    For a VRT that must PERSIST — reopened later, or read from workers or an
    external GDAL tool — call :func:`mint_vrt` with an explicit ``out`` on a
    Volume instead (see the VRT Mosaics docs for the reachability rules).

    Parameters
    ----------
    tile_paths:
        Non-empty list of absolute paths to COG tiles (same constraints as
        :func:`mint_vrt`).
    grid:
        The target-grid arguments of :func:`mint_vrt` (``crs``, ``resolution``, ``resampling``, ``kind``,
        ``nodata``), its ``workers`` and its ``bands``.

    Yields
    ------
    str
        Absolute path to the transient VRT, valid only inside the ``with``.
    """
    vrt_path = mint_vrt(tile_paths, **grid)
    tmp_dir = os.path.dirname(vrt_path)
    try:
        yield vrt_path
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)
