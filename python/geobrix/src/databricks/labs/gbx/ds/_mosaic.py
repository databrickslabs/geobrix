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

import logging
import math
import os
import re
import shutil
from contextlib import contextmanager
from typing import Iterator, List, Optional, Sequence, Tuple, Union

from databricks.labs.gbx.ds.cog_writer import _build_mosaic_vrt, _tile_meta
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
_SAME = (
    1e-9  # relative tolerance of "the same pixel size" (as the merge's mixed-grid test)
)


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
            isinstance(v, (int, float))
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
    if nodata is not None and not isinstance(nodata, (int, float)):
        raise _fix(
            f"nodata {nodata!r} is not a number",
            "pass a number such as -9999 or float('nan')",
        )
    return res, name


def _majority_crs(metas: List[dict]):
    """The CRS whose sources cover the most area (square metres, whatever the CRS units): one per distinct CRS.
    A tie raises, since no CRS is then the majority."""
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


def _resolve_target(metas: List[dict], crs, res):
    """The target ``(crs, (xres, yres))`` and which sources are not on it, or ``None`` when every source already is.

    The rule, where the caller gives neither: the CRS that covers the most area, and the finest pixel size among
    the sources, each in the units of that CRS.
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
                f"crs {crs!r} is not a CRS ({exc})", "pass EPSG:<code>, WKT or an SRID"
            ) from exc
    else:
        target = _majority_crs(metas)
    in_target = [crs_equal(target, m["crs"]) for m in metas]

    def own_pixel(m, same):
        if same:
            return _pixel(m)
        t, _, _ = calculate_default_transform(
            m["crs"], target, m["width"], m["height"], *_bounds(m)
        )
        return abs(t.a), abs(t.e)

    pixels = [own_pixel(m, same) for m, same in zip(metas, in_target)]
    if res is None:
        res = (min(p[0] for p in pixels), min(p[1] for p in pixels))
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


def _fill_value(metas, warp, nodata):
    """``(mosaic NoData, [each source's own NoData])``. The mosaic's is the caller's, else the first source's that
    declares one: the value the warped members fill outside their footprint with."""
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
    import numpy as np

    for m, w in zip(metas, warp):
        if not w:
            continue
        dt = np.dtype(m["dtypes"][0])
        if np.issubdtype(dt, np.integer):
            info = np.iinfo(dt)
            if not (float(fill).is_integer() and info.min <= fill <= info.max):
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


def _write_warped(path, meta, target, grid, resampling, src_nodata, fill, dest) -> None:
    """Write the warped VRT of one source onto *grid* to *dest*. Nothing is read: GDAL reads the source only
    when a window of the mosaic is."""
    from rasterio.enums import Resampling
    from rasterio.vrt import WarpedVRT

    from databricks.labs.gbx.pyrx._env import open_raster

    transform, width, height = grid
    with open_raster(path) as src, WarpedVRT(
        src,
        crs=target,
        transform=transform,
        width=width,
        height=height,
        resampling=Resampling[resampling],
        nodata=fill,
        src_nodata=src_nodata,
    ) as vrt:
        xml = vrt.tags(ns="xml:VRT")["xml:VRT"]
    with open(dest, "w", encoding="utf-8") as fh:
        fh.write(xml)


def _warp_members(abs_paths, metas, plan, resampling, kind, nodata, dest_dir):
    """Replace each source that is not on the target grid by its warped VRT in *dest_dir*; return ``(paths, metas,
    fill)`` for the mosaic builder."""
    target, res, warp = plan
    name = _choose_resampling(resampling, kind, metas, warp)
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
    os.makedirs(dest_dir, exist_ok=True)
    paths, new_metas = list(abs_paths), list(metas)
    for i, (m, w) in enumerate(zip(metas, warp)):
        if not w:
            continue
        stem = re.sub(r"[^A-Za-z0-9_.-]", "_", os.path.splitext(_name(m))[0])[:40]
        dest = os.path.join(dest_dir, f"warp_{i:05d}_{stem}.vrt")
        grid = _grid_of(m, target, res, anchor)
        _write_warped(abs_paths[i], m, target, grid, name, own[i], fill, dest)
        paths[i], new_metas[i] = dest, _tile_meta(dest)
    return paths, new_metas, fill


def mint_vrt(
    tile_paths: List[str],
    out: Optional[str] = None,
    *,
    crs: Union[int, str, None] = None,
    resolution: Union[float, Sequence[float], None] = None,
    resampling: Optional[str] = None,
    kind: Optional[str] = None,
    nodata: Optional[float] = None,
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
    and the finest pixel size among the sources, in that CRS's units.  Each
    source not on that grid is wrapped in a warped VRT written as a ``.vrt``
    file (beside the mosaic, in its temp folder, or in ``<out stem>_warped/``
    with *out*), and the mosaic composites those.  Nothing is read until a
    window of the mosaic is.  Sources already on the grid are referenced as
    they are, so a call over one CRS and pixel size gives the VRT it always did.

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
        needed.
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
        declares.  A mosaic that needs a warp and has none raises.

    Returns
    -------
    str
        Absolute path to the written VRT file.

    Raises
    ------
    ValueError
        With a ``Fix:`` line, for a source with no CRS among sources that have one, a tie for the majority
        CRS, a resampling that does not fit the data kind, no NoData for a warped mosaic, a NoData the dtype
        cannot hold, or a target grid too large to address.
    """
    if not tile_paths:
        raise ValueError("mint_vrt: tile_paths must not be empty")
    res, resampling_name = _check_args(resolution, resampling, kind, nodata)

    # Normalise to absolute paths so that VRT member references survive a cwd change.
    abs_paths = [os.path.abspath(p) for p in tile_paths]
    metas = [_tile_meta(p) for p in abs_paths]
    plan = _resolve_target(metas, crs, res)

    if out is not None:
        # Caller supplied a destination — write into a temp dir first, then move.
        tmp_dir = new_local_temp_dir("gbx_mint_")
        dest_dir = os.path.dirname(os.path.abspath(out))
        warp_dir = os.path.splitext(os.path.abspath(out))[0] + "_warped"
        try:
            paths, member_metas, fill = abs_paths, metas, nodata
            if plan is not None:
                paths, member_metas, fill = _warp_members(
                    abs_paths, metas, plan, resampling_name, kind, nodata, warp_dir
                )
            built = _build_mosaic_vrt(
                paths, tmp_dir, vrt_paths="absolute", metas=member_metas, nodata=fill
            )
            if dest_dir:
                os.makedirs(dest_dir, exist_ok=True)
            # Content-only copy, NOT shutil.move/copy2: the destination may be a UC
            # Volume FUSE mount, where copy2's copystat -> utime() raises
            # "Operation not permitted". copyfile writes bytes only (no stat/mode/mtime),
            # and the VRT references tiles by absolute path so its location is irrelevant.
            shutil.copyfile(built, out)
        except Exception:
            if plan is not None:
                shutil.rmtree(warp_dir, ignore_errors=True)
            raise
        finally:
            shutil.rmtree(tmp_dir, ignore_errors=True)
        _logger.debug("mint_vrt: wrote %d-tile VRT to %s", len(abs_paths), out)
        return out

    # Transient: write into a private temp dir.  The VRT references tiles by
    # absolute path, so the temp dir location is irrelevant to rasterio.  The
    # warped members, if any, go in the same dir, so removing it removes them.
    tmp_dir = new_local_temp_dir("gbx_mint_")
    try:
        paths, member_metas, fill = abs_paths, metas, nodata
        if plan is not None:
            paths, member_metas, fill = _warp_members(
                abs_paths, metas, plan, resampling_name, kind, nodata, tmp_dir
            )
        vrt_path = _build_mosaic_vrt(
            paths, tmp_dir, vrt_paths="absolute", metas=member_metas, nodata=fill
        )
    except Exception:
        shutil.rmtree(tmp_dir, ignore_errors=True)
        raise
    _logger.debug(
        "mint_vrt: wrote %d-tile transient VRT to %s", len(abs_paths), vrt_path
    )
    return vrt_path


@contextmanager
def minted_vrt(tile_paths: List[str]) -> Iterator[str]:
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

    Yields
    ------
    str
        Absolute path to the transient VRT, valid only inside the ``with``.
    """
    vrt_path = mint_vrt(tile_paths)
    tmp_dir = os.path.dirname(vrt_path)
    try:
        yield vrt_path
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)
