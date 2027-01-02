"""``gbx_zarr_pyramid``: a GeoZarr multiscale pyramid built from a Zarr cube (since 0.6.2).

``plan_pyramid`` runs once on the driver: it opens the source as a read does, chooses the variables on one grid,
resolves the selection, the roles, the time steps, the CRS and the levels, so a task only reads, warps, reduces and
writes. ``reduce2x`` is the one numpy kernel that makes a coarser level from the finer one. The build writes the
array documents first, then one Spark pass per level (the finest level is warped from the source, each coarser one
is the 2x reduction of the level before it), and the group and root documents last, so a build that stops part way
leaves objects and no store.
"""

from __future__ import annotations

import dataclasses
import datetime as dt
import inspect
import itertools
import json
import logging
import math
import os
import types
import uuid
import warnings
from dataclasses import dataclass, field
from typing import Any

import numpy as np
import pyarrow as pa

from databricks.labs.gbx.pyrx.core.budget import ZARR_READ_UNIT_TARGET
from databricks.labs.gbx.tiles import _time
from databricks.labs.gbx.zarr import _catalog, _exact_sum, _meta, _read
from databricks.labs.gbx.zarr._geozarr import (  # noqa: F401
    coarse_method,
    cube_descriptor,
    root_attributes,
)
from databricks.labs.gbx.zarr._tms import (
    TILE,
    TMS_IDS,
    Level,
    level_coords,
    native_levels,
    tile_levels,
)
from databricks.labs.gbx.zarr.errors import (
    ZarrError,
    ZarrGridMismatch,
    ZarrStoreDrift,
    ZarrUnsupported,
)

_LOG = logging.getLogger(__name__)

# --- resampling names -----------------------------------------------------------------

RESAMPLING = ("average", "nearest", "mode", "min", "max", "sum", "bilinear")
# GeoBrix name -> the name of the ``rasterio.enums.Resampling`` member the warp uses (one place)
WARP = {
    "average": "average",
    "nearest": "nearest",
    "mode": "mode",
    "min": "min",
    "max": "max",
    "sum": "sum",
    "bilinear": "bilinear",
}
_CATEGORY_BREAKERS = ("average", "bilinear", "sum")  # new values: wrong for categories
_FLOAT_OUT = ("average", "bilinear", "sum")  # an integer variable's levels are float32


def level_dtype(dtype, method: str) -> np.dtype:
    """The dtype every level of a variable of ``dtype`` has under ``method``: float32 for an integer variable
    whose levels are means or sums (its fill becomes NaN), else the variable's own dtype.
    """
    dtype = np.dtype(dtype)
    if dtype.kind in "iu" and method in _FLOAT_OUT:
        return np.dtype(np.float32)
    return dtype


# --- the 2x reductions ----------------------------------------------------------------


def _pad_even(block: np.ndarray, fill) -> np.ndarray:
    ny, nx = block.shape[-2:]
    pad = [(0, 0)] * (block.ndim - 2) + [(0, ny % 2), (0, nx % 2)]
    return np.pad(block, pad, constant_values=fill) if (ny % 2 or nx % 2) else block


def _quads(block: np.ndarray) -> np.ndarray:
    """(..., ny/2, nx/2, 4): the four children of each parent cell, upper-left first."""
    *lead, ny, nx = block.shape
    q = block.reshape(*lead, ny // 2, 2, nx // 2, 2)
    return np.moveaxis(q, -3, -2).reshape(*lead, ny // 2, nx // 2, 4)


def _check_fill(dtype, fill, method: str) -> None:
    """An integer level that keeps its dtype takes ``fill`` for its missing cells; a ``fill`` outside the dtype
    (-1 for uint8) would wrap in the cast to a different number, so it is refused."""
    dtype = np.dtype(dtype)
    if dtype.kind not in "iu" or fill is None:
        return
    if isinstance(fill, (float, np.floating)) and np.isnan(fill):
        return
    info = np.iinfo(dtype)
    ok = (
        isinstance(fill, (int, float, np.number))
        and not isinstance(fill, (bool, np.bool_))
        and float(fill).is_integer()
        and info.min <= fill <= info.max
    )
    if not ok:
        raise ValueError(
            f"fill {fill!r} is not a {dtype} value ({info.min} to {info.max}), so {method} could not keep it as the "
            f"missing value of a {dtype} level. Fix: use a fill inside that range, or read the variable "
            "as floating point."
        )


def _missing(block: np.ndarray, fill) -> np.ndarray | None:
    """The cells of ``block`` that hold no data: NaN, and ``fill`` when it is a number; ``None`` for none."""
    mask = np.isnan(block) if block.dtype.kind == "f" else None
    if fill is not None and not (isinstance(fill, float) and np.isnan(fill)):
        hit = block == fill
        mask = hit if mask is None else mask | hit
    return mask


def reduce2x(block: np.ndarray, method: str, fill=None) -> np.ndarray:
    """``block`` with its last two axes halved (rounded up): each parent cell from its 2x2 children.

    NaN-aware: a missing child (NaN, or ``fill``) is left out, and a parent with none is missing. ``average``
    (and ``bilinear``, which differs from it in the warp only) is the mean, ``sum`` the sum, ``min`` and ``max``
    the extremes, ``nearest`` the upper-left child (as GDAL's nearest overview) and ``mode`` the most common
    value, ties to the lowest. An integer block gives float32 with NaN for a mean or sum (``level_dtype``) and
    its own dtype, with ``fill`` for missing, for the others. Leading axes are kept.
    """
    if method == "mode":
        _check_fill(block.dtype, fill, method)
        return _mode2x(block, fill)
    if method not in RESAMPLING:
        raise ValueError(
            f"resampling {method!r} has no 2x reduction. Fix: use one of {', '.join(RESAMPLING)}."
        )
    if level_dtype(block.dtype, method).kind in "iu":
        _check_fill(block.dtype, fill, method)
    ints = block.dtype.kind in "iu"
    work = (
        block.astype(np.float32 if block.dtype.itemsize <= 2 else np.float64)
        if ints
        else block
    )
    gone = _missing(block, fill)
    if gone is not None:
        work = np.where(gone, np.nan, work)
    q = _quads(_pad_even(work, np.nan))
    if method == "nearest":
        out = q[..., 0]  # the upper-left child, as GDAL's nearest overview
    elif method in ("min", "max"):
        out = (np.fmin if method == "min" else np.fmax).reduce(q, axis=-1)
    else:
        valid = ~np.isnan(q)
        total = np.where(valid, q, 0).sum(axis=-1, dtype=np.float64)
        n = valid.sum(axis=-1)
        if method == "sum":
            out = np.where(n > 0, total, np.nan)
        else:  # average, bilinear
            out = np.where(n > 0, total / np.maximum(n, 1), np.nan)
    want = level_dtype(block.dtype, method)
    if want.kind in "iu":
        # nearest, min and max of an integer block keep its dtype, with its fill for a missing cell
        return np.where(np.isnan(out), 0 if fill is None else fill, out).astype(want)
    return out.astype(want)


def _mode2x(block: np.ndarray, fill) -> np.ndarray:
    """Mode of each 2x2 parent, ties to the lowest value; a missing child (``fill``, NaN, or padding past an odd
    edge) never wins, and a parent with none is ``fill``."""  # RUST-REVISIT
    gone = _missing(block, fill)
    fill_out = fill if fill is not None else (np.nan if block.dtype.kind == "f" else 0)
    # the padding is marked missing below, so its value never counts
    q = _quads(_pad_even(block, 0))
    bad = _quads(
        _pad_even(gone if gone is not None else np.zeros(block.shape, bool), True)
    )
    # ascending, so the first maximum is the lowest value
    order = np.argsort(q, axis=-1, kind="stable")
    s = np.take_along_axis(q, order, axis=-1)
    bad = np.take_along_axis(bad, order, axis=-1)
    # counts[..., j]: how many valid children equal child j (4 vectorised passes, no loop over cells)
    counts = np.zeros(s.shape, np.int8)
    for k in range(4):
        counts += (s == s[..., k : k + 1]) & ~bad[..., k : k + 1]
    counts[bad] = -1
    best = np.argmax(counts, axis=-1)
    out = np.take_along_axis(s, best[..., None], axis=-1)[..., 0]
    return np.where(counts.max(axis=-1) <= 0, fill_out, out).astype(block.dtype)


# What a 2x reduction holds beyond its input block, per input cell, MEASURED with tracemalloc on 2048 x 2048 blocks
# (uint8, int16, float32, float64; with and without a fill) and rounded up with a margin:
#   average, bilinear, sum   17-18 B at 1-4 byte cells, 28 B at 8: float32 copies of the block, a validity mask, the sums
#   min, max                 10-11 B, 21 B at 8
#   nearest                  9-10 B, 19 B at 8
#   mode                     15 B (uint8), 18 B (int16), 24 B (float32), 35 B (float64): ``argsort`` returns int64 indices,
#                            8 B a cell whatever the dtype, so a small dtype is not a small mode
# The model is ``factor x max(itemsize, 4)`` (the workspace is float32 at least), and for mode ``1.25 x (13 + 3 x
# itemsize)``. ``test_the_cost_model_covers_the_measured_peak`` re-measures it.
_REDUCE_FACTOR = {
    "average": 5.0,
    "bilinear": 5.0,
    "sum": 5.0,
    "min": 3.5,
    "max": 3.5,
    "nearest": 3.0,
}


def reduce_cost(method: str, dtype) -> int:
    """Bytes ``reduce2x`` holds beyond its input block, per input cell (a bound; see the measurements above)."""
    item = np.dtype(dtype).itemsize
    if method == "mode":
        return math.ceil(1.25 * (13 + 3 * item))
    return math.ceil(_REDUCE_FACTOR[method] * max(item, 4))


def window_cells(method: str, dtype, budget: int | None = None) -> int:
    """The most input cells (a block of the finer level) one ``reduce2x`` may take within ``budget`` bytes (default
    ``_read._budget_bytes()``): the block, what the reduction holds beside it, and the output (a quarter of it).
    """
    budget = _read._budget_bytes() if budget is None else int(budget)
    item = np.dtype(dtype).itemsize
    return max(1, budget // (item + reduce_cost(method, dtype) + item // 4 + 1))


def resampling_for(variables: list[str], metas: dict, resampling) -> dict[str, str]:
    """The resampling of each of ``variables``: one name for all, or a dict of variable to name (the others
    ``average``). A name that is not a resampling, a variable the dict names that is not being pyramided, and a
    mean, sum or bilinear warp of CF ``flag_values`` categories are ``ValueError``s."""
    if resampling is None:
        resampling = "average"
    if isinstance(resampling, dict):
        stray = [v for v in resampling if v not in variables]
        if stray:
            raise ValueError(
                f"resampling names {stray}, which are not among the variables {list(variables)}. "
                "Fix: name only these variables."
            )
        chosen = {v: resampling.get(v, "average") for v in variables}
    else:
        chosen = {v: resampling for v in variables}
    for v, m in chosen.items():
        if not isinstance(m, str) or m not in RESAMPLING:
            raise ValueError(
                f"resampling {m!r} is not one GeoBrix has. Fix: pass one of {', '.join(RESAMPLING)}."
            )
        if m in _CATEGORY_BREAKERS and metas[v].attrs.get("flag_values") is not None:
            raise ValueError(
                f"{v} has CF flag_values (categories); {m} would make new categories. "
                f"Fix: pass resampling='mode' or 'nearest' for {v}."
            )
    return chosen


# --- the plan -------------------------------------------------------------------------

# the methods whose levels of an integer variable keep its dtype and fill
_KEEP = ("nearest", "mode", "min", "max")
# the CF attributes whose decoding changes the values
_PACKING = ("scale_factor", "add_offset", "_Unsigned", "dtype")
_KEPT_ATTRS = (  # the source attributes a level array keeps
    "units",
    "long_name",
    "standard_name",
    "flag_values",
    "flag_meanings",
    "flag_masks",
)


def level_rules(meta, method: str, flag=None) -> tuple[np.dtype, object, object, bool]:
    """``(dtype, fill, missing, stored)`` of a variable's levels under ``method``.

    An integer variable whose levels take ``nearest``, ``mode``, ``min`` or ``max`` and that CF does not pack keeps
    its stored dtype and its fill: ``stored`` is True (the build reads the stored values, as CF would decode them to
    floats only to mask the fill), ``missing`` is the CF ``_FillValue`` or ``missing_value`` (``None`` for none) and
    ``fill`` is that value, else 0 (what an unwritten chunk reads as). Every other variable is read decoded, and its
    levels are floating point with NaN for missing: float32 for the mean, sum or bilinear warp of an integer variable.
    A ``_FillValue`` outside the stored dtype is a ``ValueError``.
    """
    from databricks.labs.gbx.zarr import _tiles

    stored = np.dtype(meta.dtype).newbyteorder("=")
    attrs = _meta._cf_attrs(meta, flag)
    if (
        method in _KEEP
        and stored.kind in "iu"
        and not any(k in attrs for k in _PACKING)
    ):
        raw = attrs.get("_FillValue", attrs.get("missing_value"))
        if isinstance(raw, (list, tuple)):
            raw = raw[0] if raw else None
        scalar = isinstance(raw, (int, float, np.number)) and not isinstance(
            raw, (bool, np.bool_)
        )
        if raw is None or (scalar and np.isnan(raw)):
            return stored, 0, None, True
        if scalar:
            _check_fill(stored, raw, method)
            return stored, int(raw), int(raw), True
    decoded = _tiles._decoded_dtype(meta, True, flag)
    dtype = level_dtype(decoded, method)
    if dtype.kind not in "f" and not (method in _KEEP and dtype.kind in "iu"):
        raise ZarrUnsupported(
            f"array {meta.name!r} holds {decoded} values, which a pyramid does not carry",
            fix="convert it to a number first",
        )
    if dtype.kind in "iu":  # an integer that decoding leaves as it is
        return dtype, 0, None, True
    return dtype, float("nan"), float("nan"), False


@dataclass
class PyramidPlan:
    """What a pyramid build decides once, on the driver.

    ``variables`` are the output names (a multiscale source's level prefix dropped: ``t2m``, not ``0/t2m``) and
    ``paths`` the source array each is read from. ``dims`` are the dimensions of every variable in the pyramid: the
    source's non-spatial dimensions in source order, then the two spatial ones (``dims[-2:]`` is ``(y, x)``).
    ``positions[d]`` is the source index of each cell the plan keeps along ``d``, in plan order (-1 for a longitude column
    the source lacks, when a source that crosses 180 became the whole circle; ``periodic`` says the longitude columns go
    round the circle): ascending time for
    the time-role dimension, and for the two spatial dimensions north to south and west to east, so an array stored
    south to north lists its rows backwards (the build reads them in that order and flips the block). ``steps`` are the
    kept time values (aware UTC datetimes, ascending; empty with no time-role dimension), one per
    ``positions[time_dim]``. ``src_transform`` is the geotransform ``(a, b, c, d, e, f)`` of the selected source
    cells, ``src_shape`` their ``(rows, columns)``.
    ``dtypes``, ``fills``, ``missing`` and ``stored`` are the ``level_rules`` of each variable, ``attrs`` the source
    attributes its levels keep, ``kinds``, ``labels`` and ``durations`` describe each non-spatial dimension for the descriptor,
    ``coord_paths`` are the source arrays that label them, ``flag`` is ``use_zarr_fill_value_as_mask`` and ``access``
    is what the tasks read the source with.
    """

    src: Any
    variables: list[str]
    dims: tuple[str, ...]
    roles: dict[str, str]
    time_dim: str | None
    steps: list
    positions: dict[str, np.ndarray]
    src_crs: str
    src_transform: tuple
    src_shape: tuple[int, int]
    tms: str
    levels: list[Level]
    resampling: dict[str, str]
    wrap: bool
    dtypes: dict[str, str]
    access: Any = field(default=None)
    paths: dict[str, str] = field(default_factory=dict)
    fills: dict[str, Any] = field(default_factory=dict)
    missing: dict[str, Any] = field(default_factory=dict)
    stored: dict[str, bool] = field(default_factory=dict)
    attrs: dict[str, dict] = field(default_factory=dict)
    kinds: dict[str, str] = field(default_factory=dict)
    labels: dict[str, list] = field(default_factory=dict)
    durations: dict[str, list] = field(default_factory=dict)
    periodic: bool = False
    coord_paths: dict[str, str | None] = field(default_factory=dict)
    flag: bool | None = None


def defaults() -> dict:
    """The keyword defaults of ``plan_pyramid`` as a dict (read from its signature, so they cannot drift)."""
    return {
        n: p.default
        for n, p in inspect.signature(plan_pyramid).parameters.items()
        if p.default is not inspect.Parameter.empty
    }


def _check_levels(tms, min_zoom, max_zoom, levels) -> None:
    if tms not in TMS_IDS:
        raise ValueError(
            f"tms {tms!r} is not a tile matrix set GeoBrix writes. Fix: pass one of {', '.join(TMS_IDS)}."
        )
    if tms == "native":
        given = [
            n
            for n, v in (
                ("min_zoom", min_zoom != 0),
                ("max_zoom", max_zoom is not None),
            )
            if v
        ]
        if given:
            raise ValueError(
                f"{' and '.join(given)} {'is' if len(given) == 1 else 'are'} for a tile matrix set, "
                f"and this pyramid is tms='native'. Fix: drop {' and '.join(given)}; native pyramids take levels=."
            )
    elif levels is not None:
        raise ValueError(
            f"levels is for tms='native', and this pyramid is tms={tms!r}. "
            "Fix: pass min_zoom/max_zoom, or tms='native'."
        )


def _crs_of(src, meta, dim_coords, grid_crs) -> str:
    """The CRS of ``meta``'s grid as ``output="tiles"`` finds it (its ``grid_mapping``, else ``grid_crs``, else
    EPSG:4326 for a latitude/longitude grid); a projected grid with neither is refused with the pyramid's Fix.
    """
    from databricks.labs.gbx.zarr import _tiles

    arrays = src.arrays
    attrs = {d: arrays[c].attrs for d, c in zip(meta.dims, dim_coords) if c in arrays}
    y, x = _tiles._spatial_dims(meta, attrs)
    geographic = _tiles._is_geographic(
        meta.dims[y], attrs.get(meta.dims[y])
    ) and _tiles._is_geographic(meta.dims[x], attrs.get(meta.dims[x]))
    mapping = _read._grid_mapping_attrs(src, meta)
    if mapping is None and grid_crs is None and not geographic:
        raise ZarrUnsupported(
            f"array {meta.name!r} has projected x/y axes and no grid_mapping, so its pyramid levels would have no CRS",
            fix="pass grid_crs=<the grid's CRS>, for example grid_crs='EPSG:5070'",
        )
    return _tiles._grid_crs(meta, mapping, geographic, override=grid_crs)


def _positions(axis) -> np.ndarray:
    """The source indices an ``AxisSel`` keeps, in its output order."""
    if not axis.ranges:
        return np.empty(0, np.int64)
    return np.concatenate([np.arange(a, b, dtype=np.int64) for a, b in axis.ranges])


def _utc_values(labels: np.ndarray, dim: str) -> list:
    """The labels of a time-role dimension as aware UTC datetimes (what ``_time`` selects among)."""
    if labels.dtype.kind != "M":
        raise ValueError(
            f"the time-role dimension {dim!r} does not decode to times, so time= and retain= cannot read it. "
            "Fix: give its coordinate CF time units, or pass roles= so another dimension has the role 'time'."
        )
    micros = labels.astype("datetime64[us]")
    if np.isnat(micros).any():
        raise ZarrUnsupported(
            f"the time coordinate {dim!r} has missing values",
            fix="select around them with isel, or correct the store",
        )
    return [v.replace(tzinfo=dt.timezone.utc) for v in micros.tolist()]


def _bare(path: str, level: str | None) -> str:
    """The output name of the source array ``path``: a multiscale store's level prefix dropped."""
    prefix = None if level is None else f"{level}/"
    return path[len(prefix) :] if prefix and path.startswith(prefix) else path


def _kind_of(role: str, values) -> str:
    if role in ("time", "init"):
        return "time"
    if role == "lead":
        return "duration"
    if values is None:
        return "number"
    kind = np.asarray(values).dtype.kind
    return {"M": "time", "m": "duration"}.get(
        kind, "label" if kind in "OUS" else "number"
    )


def _check_one_grid(src, names, path_of, dim_coords) -> None:
    """Every variable has the dimensions, shape and coordinate arrays of the first, else ``ZarrGridMismatch``."""
    arrays = src.arrays
    ref = arrays[path_of[names[0]]]
    for v in names[1:]:
        other = arrays[path_of[v]]
        if (other.dims, other.shape, dim_coords[v]) != (
            ref.dims,
            ref.shape,
            dim_coords[names[0]],
        ):
            shown = "; ".join(
                f"{n}{arrays[path_of[n]].dims}={arrays[path_of[n]].shape}"
                for n in names
            )
            raise ZarrGridMismatch(
                f"a pyramid needs its variables on the same grid, but they differ: {shown}",
                fix="pass variables= on one grid",
            )


def _steps_and_positions(nonspatial, axis_of, time_dim, by_dim, coords, time, retain):
    """``(positions, steps)`` of the non-spatial dimensions: the source index of each kept cell, and the kept time
    values of the time-role dimension (``time`` then ``retain`` through ``tiles._time``).
    """
    positions: dict[str, np.ndarray] = {}
    steps: list = []
    for d in nonspatial:
        pos = _positions(axis_of[d])
        if d == time_dim:
            cpath = by_dim[d]
            if cpath is None or cpath not in coords:
                raise ZarrUnsupported(
                    f"the time-role dimension {d!r} has no coordinate array GeoBrix can read",
                    fix="add a coordinate array with CF time units for it, or pass roles= so another dimension is the time",
                )
            values = _utc_values(np.asarray(coords[cpath])[pos], d)
            index = {}
            for p, v in zip(pos.tolist(), values):
                index.setdefault(_time.micros(v), p)
            chosen_steps = _time.select(values, "all" if time is None else time)
            steps, _ = _time.retain(chosen_steps, retain)
            pos = np.array([index[_time.micros(v)] for v in steps], dtype=np.int64)
        if pos.size == 0:
            raise ValueError(
                f"the selection leaves no cells along {d!r}. Fix: widen sel, or select labels the store has."
            )
        positions[d] = pos
    return positions, steps


def _spatial_range(axis, dim: str, cpath, coords) -> tuple[int, int]:
    """The one index range a spatial dimension's selection covers (``ZarrUnsupported`` for a seam or a list)."""
    if cpath is None or cpath not in coords:
        raise ZarrUnsupported(
            f"dimension {dim!r} has no coordinate array that GeoBrix can read, so its cells have no position",
            fix='add a coordinate array for it, or use output="blocks"',
        )
    ranges = axis.ranges
    if not ranges:
        raise ValueError(
            f"the selection leaves no cells along {dim!r}. Fix: widen sel, or select labels the store has."
        )
    if len(ranges) > 1:
        if ranges[0][0] > ranges[1][0]:  # the first range holds the higher indices
            raise ZarrUnsupported(
                f"the selection of {dim!r} crosses the seam of the axis, so it is two ranges",
                fix="select one range, or pass wrap_longitude to build across the seam",
            )
        raise ZarrUnsupported(
            f"the selection of {dim!r} is {len(ranges)} separate ranges of cells, and a pyramid covers one",
            fix="select one slice of labels along it, not a list",
        )
    return ranges[0]


def _source_grid(
    meta,
    ydim,
    xdim,
    axis_of,
    by_dim,
    coords,
    wrap: bool = False,
    fill: bool = False,
    geographic: bool = False,
):
    """``(src_transform, src_shape, ypos, xpos, periodic)`` of the selected cells of a regular grid: the rasterio
    geotransform, the shape, the source index of each row (north to south) and of each column (west to east, -1 for a
    column the source does not have), and whether the columns go round the whole circle.

    With ``wrap`` the longitudes are put into -180..180 (``_tms.wrap_longitudes``): the transform and shape are those
    of the wrapped grid and ``xpos`` lists the stored column of each wrapped column, so a 0..360 axis rolls and a
    selection across its stored seam is one run. With ``fill`` a source that crosses 180 without covering the circle
    becomes the whole circle, its missing columns -1. A ``geographic`` grid that goes round the circle is periodic
    (its ends are neighbours) whether or not ``wrap`` rolls it into -180..180.
    """
    from databricks.labs.gbx.zarr import _tiles, _tms

    ya, yb = _spatial_range(axis_of[ydim], ydim, by_dim[ydim], coords)
    xaxis = axis_of[xdim]
    # a selection across the stored seam is two ranges, the east arc (to the axis end) first
    seam = wrap and len(xaxis.ranges) == 2 and xaxis.ranges[0][0] > xaxis.ranges[1][0]
    if not seam:
        xa, xb = _spatial_range(xaxis, xdim, by_dim[xdim], coords)
    cy, cx = np.asarray(coords[by_dim[ydim]]), np.asarray(coords[by_dim[xdim]])
    ylo, yhi = _tiles._selected_span(axis_of[ydim], cy.shape[0])
    xlo, xhi = _tiles._selected_span(xaxis, cx.shape[0])
    grid = _tiles.affine_of(cy[ylo:yhi], cx[xlo:xhi])
    if grid is None:
        raise ZarrUnsupported(
            f"the {ydim!r} and {xdim!r} coordinates of array {meta.name!r} are not a regular grid over the "
            "selected cells (a constant step along each, at least two labels)",
            fix='regrid the source to a regular grid first, or read it with output="blocks"',
        )
    xstep, ystep = grid[1], -grid[5]
    # north to south, west to east: an axis stored the other way lists its cells backwards
    ypos = np.arange(ya, yb, dtype=np.int64)
    if not cy[ya] >= cy[yb - 1]:
        ypos = ypos[::-1].copy()
    if seam:
        xpos = _positions(xaxis)
    else:
        xpos = np.arange(xa, xb, dtype=np.int64)
        if not cx[xa] <= cx[xb - 1]:
            xpos = xpos[::-1].copy()
    fixed = _tms.wrap_longitudes(cx[xpos], xstep, fill=fill) if wrap else None
    periodic = False
    if fixed is not None:
        periodic = fixed.periodic
        left = fixed.first - xstep / 2.0
        if fixed.centres is not None and (
            _tiles.affine_of(cy[ylo:yhi], fixed.centres.astype(cx.dtype)) is None
        ):
            raise ZarrUnsupported(
                f"the wrapped {xdim!r} coordinates of array {meta.name!r} are not a regular grid",
                fix="select longitudes on one side of 180 with sel, or use tms='native'",
            )
        xpos = np.where(fixed.index >= 0, xpos[np.maximum(fixed.index, 0)], -1)
    elif seam:
        raise ZarrUnsupported(
            f"the selection of {xdim!r} crosses the stored seam of longitudes outside -180..360",
            fix="select longitudes between -180 and 360 with sel, or use tms='native'",
        )
    else:
        left = float(cx[xa:xb].min()) - xstep / 2.0
        periodic = geographic and _tms.goes_round(cx[xpos], xstep)
    transform = (xstep, 0.0, left, 0.0, -ystep, float(cy[ya:yb].max()) + ystep / 2.0)
    return transform, (yb - ya, len(xpos)), ypos, xpos.astype(np.int64), periodic


def _refuse_unwrapped(axis, cpath, coords) -> None:
    """``wrap_longitude=False`` on a tile matrix set needs longitudes the set has: a column centred east of 180 is a
    0..360 axis, which the web tile matrix sets do not use."""
    if cpath is None or cpath not in coords or not axis.ranges:
        return
    lon = np.asarray(coords[cpath])[_positions(axis)].astype(np.float64)
    step = abs(float(np.median(np.diff(lon)))) if lon.size > 1 else 0.0
    if lon.size and float(lon.max()) > 180.0 + step * 1e-6:
        raise ValueError(
            "wrap_longitude=False keeps 0..360 longitudes, which web tile matrix sets do not use. "
            "Fix: leave wrap_longitude unset; web tile matrix sets run from -180 to 180."
        )


def _describe_dims(nonspatial, role_of, by_dim, coords, positions, given=()):
    """``(kinds, labels, durations)`` of the non-spatial dimensions, for the descriptor: each one's kind, the labels
    or numbers of a number or label dimension, and the microseconds of each kept cell of a duration dimension. A
    ``lead`` that does not decode to durations is a store problem (``ZarrUnsupported``), or an argument one
    (``ValueError``) when its role is one the caller ``given`` with ``roles=``."""
    kinds, labels, durations = {}, {}, {}
    for d in nonspatial:
        cpath = by_dim[d]
        held = (
            None
            if cpath is None or cpath not in coords
            else np.asarray(coords[cpath])[positions[d]]
        )
        kinds[d] = _kind_of(role_of[d], held)
        if kinds[d] in ("number", "label"):
            labels[d] = (held if held is not None else positions[d]).tolist()
        elif kinds[d] == "duration":
            if held is None or held.dtype.kind != "m" or np.isnat(held).any():
                what = f"the lead dimension {d!r} does not decode to durations, so its lead times cannot be described"
                units = "CF duration units (days, hours, minutes or seconds, with no 'since')"
                if d in given:
                    raise ValueError(
                        f"{what}. Fix: give its coordinate {units} and standard_name 'forecast_period', "
                        "or pass roles= without 'lead' for it."
                    )
                raise ZarrUnsupported(
                    what,
                    fix=f"give its coordinate {units}, with standard_name 'forecast_period'",
                )
            durations[d] = held.astype("timedelta64[us]").astype(np.int64).tolist()
    return kinds, labels, durations


def plan_pyramid(
    spark,
    source: str,
    *,
    source_type: str = "auto",
    variables=None,
    sel=None,
    time=None,
    retain=None,
    tms: str = "WebMercatorQuad",
    min_zoom: int = 0,
    max_zoom: int | None = None,
    levels: int | None = None,
    resampling="average",
    roles=None,
    grid_crs=None,
    wrap_longitude: bool | None = None,
    version_as_of=None,
    timestamp_as_of=None,
    access: str = "auto",
    use_zarr_fill_value_as_mask: bool | None = None,
) -> PyramidPlan:
    """The ``PyramidPlan`` of ``source``: everything a pyramid build decides on the driver, in this order.

    The source is opened as ``gbx_zarr_read`` opens it (a multiscale store at its finest level), the variables
    must share one grid, the grid must be regular, and the CRS is the store's ``grid_mapping`` or ``grid_crs``.
    ``sel`` selects labels along any dimension but ``time`` when ``time=`` is given; ``time`` and ``retain`` pick
    the steps of the time-role dimension through ``tiles._time``. ``tms="native"`` takes ``levels`` and a tile
    matrix set takes ``min_zoom`` and ``max_zoom``. ``use_zarr_fill_value_as_mask`` is the read's option of that
    name. Every refusal ends with ``Fix:``.
    """
    flag = use_zarr_fill_value_as_mask
    _read.check_access(access)
    _read.check_version_args(version_as_of, timestamp_as_of)
    _check_levels(tms, min_zoom, max_zoom, levels)
    from databricks.labs.gbx.core.crs import resolve_crs
    from databricks.labs.gbx.zarr import _tiles

    _tiles.check_grid_crs(grid_crs)
    kind = _read.classify_source(source, source_type)
    if kind == "path" and access == "direct":
        raise _read.plain_direct_error(source)

    # 1. the source, as a read opens it, and how its tasks reach it
    src = _read._open_source(spark, source, kind, version_as_of, timestamp_as_of)
    chosen = _read.resolve_level(src, None, None)
    reach = _read.source_access(spark, src, access)

    # 2. the variables, on one grid
    arrays = src.arrays
    src_names = _read._choose_variables(variables, src, level=chosen)
    names = [_bare(p, chosen) for p in src_names]
    if len(set(names)) != len(names):
        raise ValueError(
            f"the variables {src_names} would have the same name in the pyramid. "
            "Fix: pass variables= with names that differ once their group is dropped."
        )
    path_of = dict(zip(names, src_names))
    dim_coords = {
        v: tuple(_read._coordinate_of(d, p, src) for d in arrays[p].dims)
        for v, p in path_of.items()
    }
    first = names[0]
    meta = arrays[path_of[first]]
    _check_one_grid(src, names, path_of, dim_coords)

    # 3. the spatial dimensions, the regular grid and the CRS
    coord_attrs = {
        d: arrays[c].attrs for d, c in zip(meta.dims, dim_coords[first]) if c in arrays
    }
    yi, xi = _tiles._spatial_dims(meta, coord_attrs)
    ydim, xdim = meta.dims[yi], meta.dims[xi]
    src_crs = _crs_of(src, meta, dim_coords[first], grid_crs)
    for v in names[1:]:
        other = _crs_of(src, arrays[path_of[v]], dim_coords[v], grid_crs)
        if other != src_crs:
            raise ZarrGridMismatch(
                f"a pyramid needs its variables in one CRS, but {first} is {src_crs} and {v} is {other}",
                fix="pass variables= on one grid",
            )

    # 4. the roles, and the time dimension
    by_dim = dict(zip(meta.dims, dim_coords[first]))
    dims_all = meta.dims
    role_of = _meta.dimension_roles(
        dims_all, {d: arrays.get(c) for d, c in by_dim.items()}, roles
    )
    time_dim = _meta.time_role_dim(
        {d: r for d, r in role_of.items() if d not in (ydim, xdim)}
    )
    if (time is not None or retain is not None) and time_dim is None:
        raise ValueError(
            "time= and retain= need a time-role dimension; this store has none. "
            "Fix: drop them, or pass roles={'<dim>': 'time'}."
        )
    sel = dict(sel or {})
    if time is not None and time_dim in sel:
        raise ValueError(
            f"sel and time= both select {time_dim!r}, the time-role dimension. "
            "Fix: select the time-role dimension with time= only."
        )

    # 5. the selection and the steps
    _, _, coords, axes = _read._resolve_axes(
        src, [path_of[v] for v in names], sel, {}, True, flag
    )
    axis_of = dict(zip(dims_all, axes[path_of[first]]))
    nonspatial = tuple(d for d in dims_all if d not in (ydim, xdim))
    positions, steps = _steps_and_positions(
        nonspatial, axis_of, time_dim, by_dim, coords, time, retain
    )
    wrap = (tms != "native") if wrap_longitude is None else bool(wrap_longitude)
    geographic = bool(resolve_crs(src_crs).is_geographic)
    if wrap_longitude and not geographic:
        raise ValueError(
            "wrap_longitude=True puts longitudes into -180..180, and this grid is projected, so it has none. "
            "Fix: leave wrap_longitude unset."
        )
    if geographic and tms != "native" and not wrap:
        _refuse_unwrapped(axis_of[xdim], by_dim[xdim], coords)
    src_transform, src_shape, ypos, xpos, periodic = _source_grid(
        meta,
        ydim,
        xdim,
        axis_of,
        by_dim,
        coords,
        wrap and geographic,
        tms != "native",
        geographic,
    )
    positions[ydim], positions[xdim] = ypos, xpos

    # 6. the levels (of the wrapped grid when the longitudes were put into -180..180)
    if tms == "native":
        lvls = native_levels(src_crs, src_transform, src_shape, levels=levels)
    else:
        lvls = tile_levels(
            tms, src_crs, src_transform, src_shape, min_zoom=min_zoom, max_zoom=max_zoom
        )

    # 8. resampling, and each variable's dtype and fill
    how = resampling_for(names, {v: arrays[path_of[v]] for v in names}, resampling)
    rules = {v: level_rules(arrays[path_of[v]], how[v], flag) for v in names}

    # 9. what the descriptor says of each non-spatial dimension
    kinds, labels, durations = _describe_dims(
        nonspatial, role_of, by_dim, coords, positions, given=tuple(roles or ())
    )

    return PyramidPlan(
        src=src,
        variables=names,
        dims=(*nonspatial, ydim, xdim),
        roles={d: role_of[d] for d in nonspatial},
        time_dim=time_dim,
        steps=steps,
        positions=positions,
        src_crs=src_crs,
        src_transform=src_transform,
        src_shape=src_shape,
        tms=tms,
        levels=lvls,
        resampling=how,
        wrap=wrap,
        dtypes={v: rules[v][0].name for v in names},
        access=reach,
        paths=path_of,
        fills={v: rules[v][1] for v in names},
        missing={v: rules[v][2] for v in names},
        stored={v: rules[v][3] for v in names},
        attrs={
            v: {
                k: arrays[path_of[v]].attrs[k]
                for k in _KEPT_ATTRS
                if k in arrays[path_of[v]].attrs
            }
            for v in names
        },
        kinds=kinds,
        labels=labels,
        durations=durations,
        periodic=periodic,
        coord_paths={d: by_dim[d] for d in nonspatial},
        flag=flag,
    )


# --- the build ------------------------------------------------------------------------

_MODES = ("create", "append")
# a shard is cut along time to spread work, but not below this many steps
_MIN_STEPS_PER_SHARD = 8
_REPORT_DDL = "level STRING, objects BIGINT, bytes BIGINT"
_REPORT = pa.schema(
    [("level", pa.string()), ("objects", pa.int64()), ("bytes", pa.int64())]
)
_GRID_MAPPING = "spatial_ref"
# The time coordinate is cut in chunks of this many steps, whatever the length: a chunk holds its steps and then fill, so
# an append rewrites the last chunk (the steps it had first, then the new ones) and adds chunks after it, and a reader
# who still has the shorter document reads the same steps from the longer chunk.
_TIME_CHUNK = 1024
# The most a finest-level atom holds: one band of a chunk, its warped cells and the source window under them, at
# three cells of the variable's width each. The Zarr read unit target, 16 MiB, below every task budget (a
# Serverless task's is 32 MiB or more). Not the budget itself: an atom must not depend on the cluster.
_ATOM_BYTES = ZARR_READ_UNIT_TARGET
_COORD_DROP = (
    "bounds",
    "coordinates",
    "grid_mapping",
    "_FillValue",
    "_ARRAY_DIMENSIONS",
)


@dataclass(frozen=True)
class _Array:
    """One array the build creates: a variable at a level. ``block`` is the unit of work, whole shards when the
    array is sharded (a task writes each shard once, whole), else the same cut an unsharded array would be.
    """

    level: str
    var: str
    meta: Any  # the ArrayMeta of its document
    block: tuple[int, ...]
    method: str
    fill: Any
    missing: Any
    stored: bool
    path: str  # the source array of the variable

    @property
    def name(self) -> str:
        return self.meta.name


@dataclass
class _Build:
    """What every task of a build carries (it travels in the ``mapInArrow`` closure)."""

    root: str
    dims: tuple[str, ...]
    # source index of each kept cell along each leading dimension
    lead: dict[str, np.ndarray]
    # the source rows kept: start, stop and whether they run south to north
    ys: tuple[int, int, bool]
    xs: tuple[int, int, bool]
    # the source column of each plan column (-1 for a column the source lacks), only for columns that are not one run
    # of the source: a wrapped axis (a 0..360 axis rolled into -180..180, or a selection across its stored seam) or
    # one that goes round the circle
    xcols: np.ndarray | None
    # the columns go round the whole circle: a window past either end reads the other end (modulo the columns)
    periodic: bool
    # some plan column is not a source column: a read fills it
    gaps: bool
    src_crs: str
    src_transform: tuple
    src_shape: tuple[int, int]
    native: bool
    levels: dict[str, Level]
    order: list[str]  # level names, finest first
    arrays: dict[tuple[str, str], _Array]
    # per variable, the dimensions of its source array
    src_dims: dict[str, tuple[str, ...]]
    reader: Any  # the source's _read._TaskConfig
    budget: int
    atom_bytes: int
    # an append: the tasks write into shards older steps began (the sink merges), and only the steps of the time-role
    # axis from ``first = (axis, index)`` on
    merge: bool = False
    first: tuple[int, int] | None = None


# --- the layout ----------------------------------------------------------------------


def _cells_under(lv: Level, src_crs: str, src_transform, X: float, Y: float):
    """``(rx, ry)``: the source cells along a row and along a column of the level under one cell of level ``lv`` at
    the point ``(X, Y)`` of the level's CRS (``(1.0, 1.0)`` where the CRSs cannot be related there).
    """
    from databricks.labs.gbx.core.crs import get_transformer

    dx, dy = abs(lv.transform[0]), abs(lv.transform[4])
    a, e = abs(src_transform[0]), abs(src_transform[4])
    t = get_transformer(lv.crs, src_crs)
    try:
        west = t.transform(X - dx / 2, Y)
        east = t.transform(X + dx / 2, Y)
        north = t.transform(X, Y + dy / 2)
        south = t.transform(X, Y - dy / 2)
    except Exception:  # noqa: BLE001 - a point the CRS cannot place
        return 1.0, 1.0
    rx = math.hypot((east[0] - west[0]) / a, (east[1] - west[1]) / e)
    ry = math.hypot((north[0] - south[0]) / a, (north[1] - south[1]) / e)
    if not (math.isfinite(rx) and math.isfinite(ry)) or rx <= 0 or ry <= 0:
        return 1.0, 1.0
    return rx, ry


def _source_ratio(plan, lv: Level) -> float:
    """The most source cells under one cell of finest level ``lv`` anywhere the source has data (at least 1): the
    cells under a level cell at a grid of points over the source's footprint in the level. The mean over the level
    (its extent over its cells) is up to two times lower near the equator for a geographic source on Web Mercator.
    """
    from databricks.labs.gbx.core.crs import get_transformer

    ny, nx = lv.shape
    t = lv.transform_affine
    left, top = t.c, t.f
    right, bottom = left + t.a * nx, top + t.e * ny
    c0, f0 = plan.src_transform[2], plan.src_transform[5]
    sy, sx = plan.src_shape
    ex = (c0, c0 + plan.src_transform[0] * sx)
    ey = (f0, f0 + plan.src_transform[4] * sy)
    try:
        w, s, e, n = get_transformer(plan.src_crs, lv.crs).transform_bounds(
            min(ex), min(ey), max(ex), max(ey), densify_pts=21
        )
    except Exception:  # noqa: BLE001
        w = s = e = n = float("nan")
    lo_x, hi_x = max(min(left, right), w), min(max(left, right), e)
    lo_y, hi_y = max(min(top, bottom), s), min(max(top, bottom), n)
    if not (lo_x < hi_x and lo_y < hi_y):  # no overlap, or a bound that is not a number
        return max(1.0, math.prod(plan.src_shape) / (ny * nx))
    worst = 1.0
    for i in range(5):
        for j in range(5):
            X = lo_x + (hi_x - lo_x) * (i + 0.5) / 5
            Y = lo_y + (hi_y - lo_y) * (j + 0.5) / 5
            rx, ry = _cells_under(lv, plan.src_crs, plan.src_transform, X, Y)
            worst = max(worst, rx * ry)
    return worst


def _level_bytes(plan: PyramidPlan, i: int, v: str, cells: int) -> int:
    """Bytes a task holds for one step of a block of ``cells`` cells of level ``i`` of ``v``. For the finest level, as
    ``_finest_unit`` holds it: the warped block, the source window under it (never more than the source) and one
    atom (at most a chunk), about three cells of the variable's width each. For a coarser one, four finer cells with
    what ``reduce2x`` holds beside them (``reduce_cost``, measured; an integer with no missing value reduces as
    float at the edge, ``_work_dtype``) and the output."""
    dtype = np.dtype(plan.dtypes[v])
    if i == 0:
        window = cells
        if plan.tms != "native":
            window = min(
                math.prod(plan.src_shape),
                math.ceil(cells * _source_ratio(plan, plan.levels[0])),
            )
        # the cells are held as the warp holds them: an integer with no missing marker, from a grid with columns the
        # source lacks, is floating point (float64 above two bytes)
        gaps = bool((plan.positions[plan.dims[-1]] < 0).any())
        work = _work_dtype(dtype, plan.missing[v], gaps)
        return (
            3
            * max(dtype.itemsize, work.itemsize, 4)
            * (cells + window + min(cells, TILE * TILE))
        )
    m = coarse_method(plan.resampling[v])
    work = _work_dtype(dtype, plan.missing[v], True)
    return cells * (4 * (work.itemsize + reduce_cost(m, work)) + dtype.itemsize)


def _fit_block(
    plan, i: int, v: str, shape, chunks, auto, budget: int, slots: int
) -> tuple[int, ...]:
    """The unit block of one array: the automatic shard, cut so one step of it fits ``budget`` (the spatial counts
    halve, in whole chunks, the larger first) and, while there are fewer units than ``slots``, so does the run of
    steps (not below ``_MIN_STEPS_PER_SHARD``). A chunk is the least a block can be: ``_finest_unit`` warps a chunk
    of a very dense source in bands, each held to ``_ATOM_BYTES``."""
    n = len(shape)
    count = [max(1, a // c) for a, c in zip(auto, chunks)]
    if n > 2:
        count[0] = min(count[0], max(1, shape[0]))

    def cells() -> int:
        return count[-2] * chunks[-2] * count[-1] * chunks[-1]

    while _level_bytes(plan, i, v, cells()) > budget and (
        count[-2] > 1 or count[-1] > 1
    ):
        d = -2 if count[-2] >= count[-1] else -1
        count[d] = -(-count[d] // 2)

    def units() -> int:
        return math.prod(-(-s // (c * k)) for s, c, k in zip(shape, chunks, count))

    floor = min(_MIN_STEPS_PER_SHARD, shape[0]) if n > 2 else 1
    while n > 2 and units() < slots and count[0] > floor:
        count[0] = max(floor, -(-count[0] // 2))
    return tuple(c * k for c, k in zip(chunks, count))


def _shards_for(shards, dims, chunks, block):
    """``(shard shape or None, unit block)`` for ``shards`` (None: computed, False: unsharded, or a dict of dimension
    to shard size, as ``gbx_zarr_write`` takes it)."""
    from databricks.labs.gbx.zarr._write import _explicit_shards

    if shards is None:
        return block, block
    out = _explicit_shards(types.SimpleNamespace(dims=dims), chunks, block, shards)
    return out, (block if out is None else out)


def _array_attrs(plan, v, lv: Level, geo: dict) -> dict:
    attrs = dict(plan.attrs.get(v, {}))
    attrs.update(geo)
    if _writes_grid_mapping(lv):
        attrs["grid_mapping"] = _GRID_MAPPING
    if plan.stored[v] and plan.missing[v] is not None:
        attrs["_FillValue"] = int(plan.missing[v])
    return attrs


def _writes_grid_mapping(lv: Level) -> bool:
    """A level in EPSG:4326 (or CRS84) says its CRS in its attributes only; any other has a ``spatial_ref``."""
    from databricks.labs.gbx.core.crs import crs_equal

    return not (
        crs_equal(lv.crs, "EPSG:4326", ignore_axis_order=True)
        or crs_equal(lv.crs, "OGC:CRS84", ignore_axis_order=True)
    )


def _level_geo(lv: Level) -> dict:
    from databricks.labs.gbx.zarr._geozarr import array_attributes

    y, x = level_coords(lv)
    return array_attributes(y, x, ("y", "x"), lv.crs)


def _arrays(plan, shards, codecs, budget, slots) -> dict[tuple[str, str], _Array]:
    """The ``_Array`` of every (level, variable), with its document made by zarr itself."""
    from databricks.labs.gbx.zarr._layout import chunk_layout
    from databricks.labs.gbx.zarr._meta import parse_v3
    from databricks.labs.gbx.zarr._write import _check_doc, _codec_chain, _v3_doc

    chain = _codec_chain(codecs)
    lead = tuple(len(plan.positions[d]) for d in plan.dims[:-2])
    # a level's own spatial dimensions, whatever the source called them
    dims = (*plan.dims[:-2], "y", "x")
    out = {}
    for i, lv in enumerate(plan.levels):
        geo = _level_geo(lv)
        for v in plan.variables:
            shape = (*lead, *lv.shape)
            dtype = np.dtype(plan.dtypes[v])
            chunks, auto = chunk_layout(shape, dims, dtype, "web")
            block = _fit_block(plan, i, v, shape, chunks, auto, budget, slots)
            shard, block = _shards_for(shards, dims, chunks, block)
            name = f"{lv.name}/{v}"
            doc = _v3_doc(
                name,
                dims,
                shape,
                dtype,
                chunks,
                shard,
                plan.fills[v],
                _array_attrs(plan, v, lv, geo),
                chain,
            )
            meta = parse_v3(name, doc)
            if chain is not None and not out:
                _check_doc(meta, chain)
            out[(lv.name, v)] = _Array(
                level=lv.name,
                var=v,
                meta=meta,
                block=block,
                method=(
                    plan.resampling[v] if i == 0 else coarse_method(plan.resampling[v])
                ),
                fill=plan.fills[v],
                missing=plan.missing[v],
                stored=plan.stored[v],
                path=plan.paths[v],
            )
    return out


# --- coordinates and documents --------------------------------------------------------


def _coordinate_attrs(src, cpath: str) -> dict:
    """The attributes of the coordinate array at ``cpath``: its ``ArrayMeta``'s, or for a text array (which has none)
    those in its document (``zarr.json``, or ``.zattrs`` in a v2 store)."""
    meta = src.arrays.get(cpath)
    if meta is not None:
        return dict(meta.attrs)
    if f"{cpath}/zarr.json" in src.metas:
        return dict(json.loads(src.metas[f"{cpath}/zarr.json"]).get("attributes") or {})
    raw = src.metas.get(f"{cpath}/.zattrs")
    return dict(json.loads(raw)) if raw else {}


def _coordinate_arrays(plan, prior=None) -> dict[str, tuple[dict, np.ndarray]]:
    """``{path: (document, values)}`` of every coordinate array of the pyramid: ``y`` and ``x`` of each level, the
    grid mapping of a level that has one, and the non-spatial coordinates the source has, in every level group. A
    time, duration or number coordinate is its stored values at the kept positions with its CF attributes (a duration
    keeps its unit and ``standard_name: forecast_period``); a text-labelled one is an ``int32`` index with the kept
    names in ``gbx:labels``. An append passes ``prior``: dimension to the values the pyramid already holds, which
    lead the first ``len(prior[d])`` cells of ``plan.positions[d]``."""
    from databricks.labs.gbx.core.crs import crs_to_wkt2, resolve_crs
    from databricks.labs.gbx.zarr._write import _v3_doc

    src = plan.src
    found = {}
    # a text coordinate is read for its labels, which the plan holds; its values are not the stored ones, and reading
    # it as numbers fails
    numeric = {p for d, p in plan.coord_paths.items() if p and plan.kinds[d] != "label"}
    stored = _read._read_coordinates(src, sorted(numeric))
    for d, cpath in plan.coord_paths.items():
        attrs = (
            {}
            if cpath is None
            else {
                k: x
                for k, x in _coordinate_attrs(src, cpath).items()
                if k not in _COORD_DROP
            }
        )
        if plan.kinds[d] == "label":
            # text labels are an int index and the names in order (`gbx:labels`), as `gbx_zarr_write` stores them
            attrs["gbx:labels"] = [str(x) for x in plan.labels[d]]
            found[d] = (np.arange(len(plan.labels[d]), dtype=np.int32), attrs)
            continue
        if cpath is None or cpath not in stored:
            continue
        if prior is not None and d in prior:
            old = np.asarray(prior[d])
            new = np.asarray(stored[cpath])[plan.positions[d][len(old) :]]
            if new.dtype != old.dtype and not np.can_cast(
                new.dtype, old.dtype, "same_kind"
            ):
                raise ZarrGridMismatch(
                    f"the coordinate {d!r} is {new.dtype} in the source and {old.dtype} in the pyramid",
                    fix=f"append from the source the pyramid was built from; if the source now stores {d!r} as "
                    f"{new.dtype} on purpose, build a new pyramid at a new path with mode='create'",
                )
            values = np.concatenate([old, new.astype(old.dtype, copy=False)])
        else:
            values = np.asarray(stored[cpath])[plan.positions[d]]
        if values.dtype.kind not in "biuf":
            _LOG.info(
                "coordinate %s of %s is not written: %s values", d, cpath, values.dtype
            )
            continue
        found[d] = (values, attrs)
    out = {}
    for lv in plan.levels:
        crs = resolve_crs(lv.crs)
        geographic = bool(crs.is_geographic)
        unit = "m" if crs.linear_units in ("metre", "meter") else crs.linear_units
        y, x = level_coords(lv)
        for name, values, std, units, axis in (
            (
                "y",
                y,
                "latitude" if geographic else "projection_y_coordinate",
                "degrees_north" if geographic else unit,
                "Y",
            ),
            (
                "x",
                x,
                "longitude" if geographic else "projection_x_coordinate",
                "degrees_east" if geographic else unit,
                "X",
            ),
        ):
            attrs = {"standard_name": std, "units": units, "axis": axis}
            doc = _v3_doc(
                f"{lv.name}/{name}",
                (name,),
                values.shape,
                "float64",
                (len(values),),
                None,
                float("nan"),
                attrs,
                None,
            )
            out[f"{lv.name}/{name}"] = (doc, values)
        if _writes_grid_mapping(lv):
            wkt = crs_to_wkt2(lv.crs)
            doc = _v3_doc(
                f"{lv.name}/{_GRID_MAPPING}",
                (),
                (),
                "int32",
                (),
                None,
                0,
                {"crs_wkt": wkt, "spatial_ref": wkt},
                None,
            )
            out[f"{lv.name}/{_GRID_MAPPING}"] = (doc, np.zeros((), "int32"))
        for d, (values, attrs) in found.items():
            doc = _v3_doc(
                f"{lv.name}/{d}",
                (d,),
                values.shape,
                values.dtype,
                (_TIME_CHUNK,) if d == plan.time_dim else (len(values),),
                None,
                0,
                attrs,
                None,
            )
            out[f"{lv.name}/{d}"] = (doc, values)
    return out


def _write_coordinates(root: str, coordinates, *, replace: bool = False) -> None:
    """The chunks of each coordinate array, on the driver (a coordinate is one small object, the time one a run of
    ``_TIME_CHUNK`` steps). ``replace`` writes each through a temp name and a rename, as an append's must: a reader
    sees the old chunk or the new one."""
    from databricks.labs.gbx.zarr._meta import parse_v3
    from databricks.labs.gbx.zarr._pack import encode_inner_chunk
    from databricks.labs.gbx.zarr._write_plain import PlainSink

    sink = PlainSink(root, merge=replace)
    for name, (doc, values) in coordinates.items():
        meta = parse_v3(name, doc)
        values = np.asarray(values, dtype=np.dtype(meta.dtype))
        grid = [-(-n // c) for n, c in zip(meta.shape, meta.chunks)]
        for idx in itertools.product(*(range(g) for g in grid)):
            block = values[
                tuple(slice(i * c, (i + 1) * c) for i, c in zip(idx, meta.chunks))
            ]
            sink.add(
                meta,
                idx,
                meta.key_encoding.chunk_key(idx),
                encode_inner_chunk(meta, block),
                False,
            )
    sink.flush()


def _group(attrs: dict) -> bytes:
    return json.dumps(
        {"zarr_format": 3, "node_type": "group", "attributes": attrs}
    ).encode()


def _documents_of(
    plan,
    arrays,
    coordinates,
    source_info,
    mode,
    build=None,
    identity=None,
    recorded_extent=None,
) -> dict[str, bytes]:
    """Every document of the store: the arrays', each level's group (its ``proj:`` and ``spatial:`` attributes), and
    the root's, whose attributes carry the layout, the tile offsets and the descriptor. ``identity`` is
    ``(build_id, name, labels)``, which the descriptor records for the catalog; ``recorded_extent`` is the extent an
    append found, which the descriptor's extent takes in (a union).
    """
    docs = {
        f"{a.name}/zarr.json": json.dumps(a.meta.doc).encode() for a in arrays.values()
    }
    for path, (doc, _) in coordinates.items():
        docs[f"{path}/zarr.json"] = json.dumps(doc).encode()
    for lv in plan.levels:
        docs[f"{lv.name}/zarr.json"] = _group(_level_geo(lv))
    build_id, name, labels = identity or (None, None, None)
    attrs = root_attributes(
        plan,
        mode=mode,
        source_info=source_info,
        build_id=build_id,
        name=name,
        labels=labels,
        recorded_extent=recorded_extent,
    )
    if build is not None:
        attrs["gbx:build"] = build
    docs["zarr.json"] = _group(attrs)
    return docs


# --- the source window ----------------------------------------------------------------


def _source_window(b: _Build, lv: Level, y0, y1, x0, x1):
    """``(r0, r1, c0, c1)``: the rows and columns of the selected source cells (plan order) a block of level ``lv`` reads,
    with two cells of margin, or ``None`` when the block lies off the source."""
    ny, nx = b.src_shape
    if b.native and lv.name == b.order[0]:
        return y0, y1, x0, x1
    from databricks.labs.gbx.core.crs import get_transformer

    # every edge on one path, c + a * index, so a block and an atom that share an edge compute the same number
    t = lv.transform_affine
    left, top = t.c + t.a * x0, t.f + t.e * y0
    right, bottom = t.c + t.a * x1, t.f + t.e * y1
    w, s, e, n = get_transformer(lv.crs, b.src_crs).transform_bounds(
        left, bottom, right, top, densify_pts=21
    )
    a0, c0, e0, f0 = (
        b.src_transform[0],
        b.src_transform[2],
        b.src_transform[4],
        b.src_transform[5],
    )
    if not all(math.isfinite(v) for v in (w, s, e, n)):
        return 0, ny, 0, nx
    cols = sorted(((w - c0) / a0, (e - c0) / a0))
    rows = sorted(((n - f0) / e0, (s - f0) / e0))
    r0, r1 = max(0, math.floor(rows[0]) - 2), min(ny, math.ceil(rows[1]) + 2)
    c0_, c1 = math.floor(cols[0]) - 2, math.ceil(cols[1]) + 2
    if (
        not b.periodic
    ):  # a grid round the circle has no end to stop at: its margin is the other end's cells
        c0_, c1 = max(0, c0_), min(nx, c1)
    if r0 >= r1 or c0_ >= c1:
        return None
    if b.gaps and not _x_pieces(b, c0_, c1):
        return None  # a window of columns the source lacks holds nothing to warp
    return r0, r1, c0_, c1


@dataclass(frozen=True)
class _Atom:
    """The least part of a finest-level level a warp is run on: rows ``[ya, yb)`` and columns ``[xa, xb)`` of the
    level, and ``window`` = the source rows and columns ``(r0, r1, c0, c1)`` it reads.
    """

    ya: int
    yb: int
    xa: int
    xb: int
    window: tuple[int, int, int, int]


def _chunk_atoms(b: _Build, lv: Level, ya, yb, xa, xb, width: int) -> list[_Atom]:
    """The atoms of one chunk: the chunk itself, or bands of it (rows halved) while a band's cells and its source
    window pass ``b.atom_bytes``; a one-row band is the least. A band off the source is left out. Depends on the
    chunk, the level and the source only."""
    rows = yb - ya
    while True:
        atoms, worst = [], 0
        for a in range(ya, yb, rows):
            e = min(a + rows, yb)
            w = _source_window(b, lv, a, e, xa, xb)
            if w is not None:
                worst = max(worst, (e - a) * (xb - xa) + (w[1] - w[0]) * (w[3] - w[2]))
                atoms.append(_Atom(a, e, xa, xb, w))
        if rows == 1 or width * worst <= b.atom_bytes:
            return atoms
        rows = -(-rows // 2)


def _atoms(b: _Build, arr: _Array, lv: Level, y0, y1, x0, x1, width: int):
    """The atoms of a block, chunk by chunk in raster order. The result of a warp depends on the window it is run on
    (GDAL sets its resampling scale and rounds coordinates from it, and decides ties on those), so the warp is run on
    atoms that depend only on the chunk grid, never on how the block was cut: the same call gives the same bytes
    whatever the budget, the number of slots or ``shards=``. A native finest level is not warped: one atom.
    """
    if b.native and lv.name == b.order[0]:
        return [_Atom(y0, y1, x0, x1, (y0, y1, x0, x1))]
    cy, cx = arr.meta.chunks[-2:]
    out = []
    for ya in range(y0, y1, cy):
        for xa in range(x0, x1, cx):
            out += _chunk_atoms(
                b, lv, ya, min(ya + cy, y1), xa, min(xa + cx, x1), width
            )
    return out


def _union(windows) -> tuple[int, int, int, int]:
    """The window ``(r0, r1, c0, c1)`` that holds every one of ``windows``."""
    return (
        min(w[0] for w in windows),
        max(w[1] for w in windows),
        min(w[2] for w in windows),
        max(w[3] for w in windows),
    )


def _groups(atoms: list[_Atom], block: int, width: int, budget: int):
    """``[(atoms, union window)]``: consecutive atoms read together, as many as keep ``block`` (the warped block),
    their union window and the largest atom within ``budget``. One atom is the least a read takes.
    """
    cap = max(1, budget // width)
    out, cur, box, biggest = [], [], None, 0
    for a in atoms:
        r0, r1, c0, c1 = a.window
        new = (
            (r0, r1, c0, c1)
            if box is None
            else (min(box[0], r0), max(box[1], r1), min(box[2], c0), max(box[3], c1))
        )
        mine = max(biggest, (a.yb - a.ya) * (a.xb - a.xa))
        if cur and block + (new[1] - new[0]) * (new[3] - new[2]) + mine > cap:
            out.append((cur, box))
            cur, new, mine = [], (r0, r1, c0, c1), (a.yb - a.ya) * (a.xb - a.xa)
        cur.append(a)
        box, biggest = new, mine
    if cur:
        out.append((cur, box))
    return out


def _pin(b: _Build, lv: Level, a: _Atom) -> dict:
    """The warp's ``XSCALE`` and ``YSCALE`` of an atom, from the level and the source at the atom's centre: level cells
    per source cell along each axis, 1 at most. GDAL otherwise takes them from the sizes of the window it is given,
    which changes with the cut and, for an atom the source covers little of, gives upsampling for a level that
    downsamples."""
    X, Y = lv.transform_affine * ((a.xa + a.xb) / 2, (a.ya + a.yb) / 2)
    rx, ry = _cells_under(lv, b.src_crs, b.src_transform, X, Y)
    return {"XSCALE": repr(min(1.0, 1.0 / rx)), "YSCALE": repr(min(1.0, 1.0 / ry))}


def _translation(x, y):
    import rasterio

    return rasterio.Affine.translation(x, y)


def _source_span(span: tuple[int, int, bool], lo: int, hi: int):
    """``(start, stop, flip)`` of the source indices of plan rows (or columns) ``[lo, hi)``."""
    start, stop, rev = span
    if not rev:
        return start + lo, start + hi, False
    return stop - hi, stop - lo, True


def _runs_at(pos) -> list[tuple[int, int, int, bool]]:
    """``[(offset, start, stop, flip)]``: the source indices ``pos`` as runs of consecutive indices, each ascending or
    (flip) descending, and where each starts in ``pos``. A negative index is a column the source lacks and is no run.
    A wrapped axis is two runs where it crosses the stored seam; every other window is one.
    """
    p = np.asarray(pos).tolist()
    out, i = [], 0
    while i < len(p):
        if p[i] < 0:
            i += 1
            continue
        j, step = i + 1, 0
        if j < len(p) and p[j] >= 0 and abs(p[j] - p[i]) == 1:
            step = p[j] - p[i]
            while j < len(p) and p[j] >= 0 and p[j] - p[j - 1] == step:
                j += 1
        a, z = p[i], p[j - 1]
        out.append((i, min(a, z), max(a, z) + 1, step < 0))
        i = j
    return out


def _runs(pos) -> list[tuple[int, int, bool]]:
    """``_runs_at`` without the offsets."""
    return [(a, z, f) for _, a, z, f in _runs_at(pos)]


def _x_pieces(b: _Build, lo: int, hi: int) -> list[tuple[int, int, int, bool]]:
    """The source column runs ``(offset, start, stop, flip)`` of plan columns ``[lo, hi)``, in plan order, ``offset``
    being where the run starts in the window. A grid round the circle reads columns past either end from the other
    end (modulo its columns); a column the source lacks is no run."""
    if b.xcols is None:
        start, stop, flip = _source_span(b.xs, lo, hi)
        return [(0, start, stop, flip)]
    if b.periodic:
        return _runs_at(b.xcols[np.arange(lo, hi) % len(b.xcols)])
    return _runs_at(b.xcols[lo:hi])


def _x_runs(b: _Build, lo: int, hi: int) -> list[tuple[int, int, bool]]:
    """The source column runs ``(start, stop, flip)`` of plan columns ``[lo, hi)``, in plan order."""
    return [(a, z, f) for _, a, z, f in _x_pieces(b, lo, hi)]


def _source_boxes(b: _Build, v: str, lead_ranges, window) -> list[tuple]:
    """The boxes of the source array of ``v`` a unit reads, per source dimension: the run of its leading indices and
    the window, a box for each run of source columns (two across the stored seam). Used to find the manifest rows a
    unit needs."""
    r0, r1, c0, c1 = window
    ydim, xdim = b.dims[-2:]
    out = []
    for xlo, xhi, _ in _x_runs(b, c0, c1):
        box = []
        for d in b.src_dims[v]:
            if d == ydim:
                lo, hi, _ = _source_span(b.ys, r0, r1)
            elif d == xdim:
                lo, hi = xlo, xhi
            else:
                k = b.dims.index(d)
                a, z = lead_ranges[k]
                pos = b.lead[d][a:z]
                lo, hi = int(pos.min()), int(pos.max()) + 1
            box.append((lo, hi))
        out.append(tuple(box))
    return out


# --- the units ------------------------------------------------------------------------


@dataclass
class _PUnit:
    """One task's work: a block of one array, as the JSON a ``_work_frame`` row carries."""

    body: dict

    def to_json(self) -> str:
        return json.dumps(self.body, separators=(",", ":"))


def _blocks(shape, block):
    """The ``[lo, hi)`` ranges of each dimension, cut by ``block``."""
    return [
        [(lo, min(lo + c, n)) for lo in range(0, n, c)] for n, c in zip(shape, block)
    ]


def _units(plan, b: _Build, i: int) -> list[_PUnit]:
    """The units of level ``i``: one per block of each variable. A finest-level unit of a table source also carries
    the manifest rows its source window needs (a task has no session to look them up with).
    """
    from databricks.labs.gbx.zarr._plan import Unit, keys_of_boxes, rows_for_boxes

    name = b.order[i]
    lv = b.levels[name]
    pending = []
    for v in plan.variables:
        arr = b.arrays[(name, v)]
        shape = arr.meta.shape
        cuts = _blocks(shape, arr.block)
        if b.first is not None:
            axis, start = b.first
            cuts[axis] = [(max(lo, start), hi) for lo, hi in cuts[axis] if hi > start]
        for combo in itertools.product(*cuts):
            lead_ranges, (y0, y1), (x0, x1) = combo[:-2], combo[-2], combo[-1]
            body = {
                "level": name,
                "var": v,
                "lead": [list(r) for r in lead_ranges],
                "y": [y0, y1],
                "x": [x0, x1],
            }
            boxes = None
            if i == 0:
                window = _source_window(b, lv, y0, y1, x0, x1)
                if window is None:
                    continue  # off the source: nothing to write
                if plan.src.kind == "table":
                    # the rows a unit carries are those of every window an atom of it reads, which may pass the
                    # block's own by a cell
                    width = 3 * max(np.dtype(arr.meta.dtype).itemsize, 4)
                    atoms = _atoms(b, arr, lv, y0, y1, x0, x1, width)
                    if not atoms:
                        continue
                    boxes = _source_boxes(
                        b, v, lead_ranges, _union([a.window for a in atoms])
                    )
            pending.append((v, body, boxes))
    if i > 0 or plan.src.kind != "table":
        return [_PUnit(body) for _, body, _ in pending]
    wanted = []
    for v in plan.variables:
        meta = plan.src.arrays[plan.paths[v]]
        keys = sorted(
            {
                k
                for pv, _, boxes in pending
                if pv == v
                for k in keys_of_boxes(meta, boxes)
            }
        )
        wanted.append((meta, keys))
    # one manifest query for the variables that share their chunk keys (one grid)
    fetched = plan.src.rows_of(wanted)
    by_var = {v: fetched[plan.paths[v]] for v in plan.variables}
    out = []
    for v, body, boxes in pending:
        meta = plan.src.arrays[plan.paths[v]]
        rows = rows_for_boxes(meta, boxes, by_var[v])
        body["read"] = Unit(plan.paths[v], (), tuple(rows)).to_json()
        out.append(_PUnit(body))
    return out


# --- the tasks ------------------------------------------------------------------------


def _emit(sink, arr: _Array, lead_index, block, y0: int, x0: int):
    """Cut ``block`` (steps, rows, columns; its upper-left cell is the level's ``(y0, x0)``) into the chunks of ``arr``
    and hand each to ``sink``. Returns ``(chunks written, the shard keys they lie in)``.
    """
    from databricks.labs.gbx.zarr._keys import shard_of
    from databricks.labs.gbx.zarr._pack import encode_inner_chunk, is_fill

    meta = arr.meta
    cy, cx = meta.chunks[-2:]
    ones = (1,) * (len(meta.chunks) - 2)  # one step of each leading dimension a chunk
    written, shards = 0, set()
    for j in range(block.shape[0]):
        for r in range(0, block.shape[1], cy):
            for c in range(0, block.shape[2], cx):
                tile = block[j, r : r + cy, c : c + cx]
                tile = tile.reshape(*ones, *tile.shape)
                idx = (*lead_index(j), (y0 + r) // cy, (x0 + c) // cx)
                empty = is_fill(tile, arr.fill)
                # fill is no object (the sink takes out one an earlier, stopped write left for it)
                data = b"" if empty else encode_inner_chunk(meta, tile)
                sink.add(meta, idx, meta.key_encoding.chunk_key(idx), data, empty)
                if not empty:
                    written += 1
                    if meta.shard is not None:
                        shards.add(shard_of(idx, meta.shard.cps))
    return written, shards


def _objects(arr: _Array, written: int, shards: set) -> int:
    """Files a unit wrote: a shard each for a sharded array, else a file a chunk."""
    return len(shards) if arr.meta.shard is not None else written


def _steps(positions, lead_ranges, batch: int):
    """Batches of the first leading dimension: ``(first output index, its source positions)`` of runs of consecutive
    source positions, cut to at most ``batch`` steps."""
    lo, hi = lead_ranges[0]
    pos = positions[lo:hi]
    breaks = np.flatnonzero(np.diff(pos) != 1) + 1
    for run, start in zip(np.split(pos, breaks), np.concatenate(([0], breaks))):
        for a in range(0, len(run), batch):
            part = run[a : a + batch]
            yield lo + int(start) + a, part


def _leads(b: _Build, v: str, lead_ranges, batch: int):
    """Everything a unit loops over besides space: ``(output leading index of step j, source positions of the run)``.
    The first leading dimension runs in batches; every other one in a single index."""
    dims = b.dims[:-2]
    if not dims:
        yield (lambda j: ()), None, ()
        return
    others = [range(a, z) for a, z in lead_ranges[1:]]
    for rest in itertools.product(*others):
        for first, pos in _steps(b.lead[dims[0]], lead_ranges, batch):
            yield (lambda j, first=first, rest=rest: (first + j, *rest)), pos, rest


def _read_steps(b: _Build, reader, v: str, arr: _Array, pos, rest, window):
    """The source cells of a run of steps and a window, decoded, as ``(steps, rows, columns)`` in plan order. The
    columns of a wrapped axis that cross the stored seam are read as two runs and joined in plan order, so the
    window is the same array however it is cut. A column the source lacks holds the variable's missing value (NaN, or
    its marker); an integer with no marker has none, so a plan with such columns reads it as floating point with NaN
    there (``_work_dtype``, as the warp then runs it)."""
    r0, r1, c0, c1 = window
    parts = [
        (off, _read_run(b, reader, v, arr, pos, rest, (r0, r1), (a, z, f)))
        for off, a, z, f in _x_pieces(b, c0, c1)
    ]
    dtype = np.dtype(arr.meta.dtype)
    work = _work_dtype(dtype, arr.missing, b.gaps)
    if work != dtype:
        parts = [(off, p.astype(work)) for off, p in parts]
    width = c1 - c0
    if len(parts) == 1 and parts[0][1].shape[2] == width:
        return parts[0][1]
    first = parts[0][1]
    # a column that is not stored is NaN, or a stored integer's marker; the pieces of a grid with no gap cover it
    gap = (
        np.nan
        if first.dtype.kind == "f"
        else (0 if arr.missing is None else arr.missing)
    )
    out = np.full((first.shape[0], first.shape[1], width), gap, first.dtype)
    for off, p in parts:
        out[:, :, off : off + p.shape[2]] = p
    return out


def _read_run(b: _Build, reader, v: str, arr: _Array, pos, rest, rows, cols):
    """One run of source columns ``cols = (start, stop, flip)`` of ``_read_steps``."""
    from databricks.labs.gbx.zarr import _read as R

    meta = b.reader.arrays[arr.path]
    ydim, xdim = b.dims[-2:]
    dims0 = b.dims[:-2]
    box, flips = [], {}
    for d in b.src_dims[v]:
        if d == ydim:
            lo, hi, flips[d] = _source_span(b.ys, *rows)
        elif d == xdim:
            lo, hi, flips[d] = cols
        elif dims0 and d == dims0[0]:
            lo, hi = int(pos[0]), int(pos[-1]) + 1
        else:
            k = dims0.index(d)
            lo = int(b.lead[d][rest[k - 1]])
            hi = lo + 1
        box.append((lo, hi))
    values = reader.stored(meta, box)
    if not arr.stored:
        values = R._decode_values(values, meta, True, b.reader.flag)
    order = [b.src_dims[v].index(d) for d in b.dims]
    values = np.transpose(values, order)
    n = values.shape[0] if dims0 else 1
    values = values.reshape(n, *values.shape[-2:])
    if flips.get(ydim):
        values = values[:, ::-1, :]
    if flips.get(xdim):
        values = values[:, :, ::-1]
    return values


def _finest_unit(b: _Build, u: dict) -> tuple[int, int]:
    """One unit of the finest level: read the source window of each step, warp it to the level grid, and write the
    chunks that hold data. A ``sum`` of a lon/lat source on a lon/lat or Web Mercator level is the exact overlap sum of
    ``_exact_sum`` (GDAL's sum warp loses about half of a cell whose west edge is a source cell edge); every other
    warp is GDAL's. ``# RUST-REVISIT: NO CANDIDATE (warp is GDAL C); the exact sum: TRACK (low), see _exact_sum``.
    """
    from rasterio.warp import Resampling, reproject

    from databricks.labs.gbx.core.crs import resolve_crs
    from databricks.labs.gbx.zarr._plan import Unit
    from databricks.labs.gbx.zarr._read import _UnitReader
    from databricks.labs.gbx.zarr._write_plain import PlainSink

    lv = b.levels[u["level"]]
    arr = b.arrays[(lv.name, u["var"])]
    (y0, y1), (x0, x1) = u["y"], u["x"]
    lead_ranges = [tuple(r) for r in u["lead"]]
    dtype = np.dtype(arr.meta.dtype).newbyteorder("=")
    width = 3 * max(dtype.itemsize, 4)
    native = b.native and lv.name == b.order[0]
    atoms = _atoms(b, arr, lv, y0, y1, x0, x1, width)
    if not atoms:
        return 0, 0
    block = (y1 - y0) * (x1 - x0)
    groups = _groups(atoms, block, width, b.budget)
    held = block + max(
        (box[1] - box[0]) * (box[3] - box[2])
        + max((a.yb - a.ya) * (a.xb - a.xa) for a in members)
        for members, box in groups
    )
    batch = max(1, b.budget // (width * held))
    sink = PlainSink(b.root, merge=b.merge, stream=True, fill_absent=True)
    reader = _UnitReader(
        b.reader, Unit.from_json(u["read"]) if "read" in u else Unit(arr.path, (), ())
    )
    written, shards = 0, set()
    src_crs, dst_crs = resolve_crs(b.src_crs), resolve_crs(lv.crs)
    # an integer with no missing marker, from a plan with columns the source lacks, is warped as floating point with
    # NaN for them (as a padded coarser level is reduced): a 0 there would be a class
    work = _work_dtype(dtype, arr.missing, b.gaps)
    floaty = work != dtype
    nodata = float("nan") if floaty else arr.missing
    exact = (
        None
        if native or arr.method != "sum"
        else _exact_sum.separable_kind(b.src_crs, lv.crs, b.src_transform, b.src_shape)
    )
    # the weights of an atom, made at its first step and kept for the others
    sum_weights: dict = {}
    # GDAL's arguments of each atom, only for a level GDAL warps (``_pin`` makes a pyproj transform an atom)
    warps = (
        {}
        if native or exact is not None
        else {
            a: dict(
                src_transform=_affine(b.src_transform)
                * _translation(a.window[2], a.window[0]),
                src_crs=src_crs,
                dst_transform=lv.transform_affine * _translation(a.xa, a.ya),
                dst_crs=dst_crs,
                resampling=Resampling[WARP[arr.method]],
                src_nodata=nodata,
                # an integer with no missing value has no destination nodata either: GDAL would move a valid cell
                # equal to it (0, the fill) to the next value
                dst_nodata=(
                    nodata if floaty else (None if arr.missing is None else arr.fill)
                ),
                **_pin(b, lv, a),
            )
            for a in atoms
        }
    )
    try:
        for lead_index, pos, rest in _leads(b, arr.var, lead_ranges, batch):
            dst = None
            for members, (u0, u1, v0, v1) in groups:
                values = _read_steps(
                    b, reader, arr.var, arr, pos, rest, (u0, u1, v0, v1)
                )
                if dst is None:
                    dst = np.full(
                        (values.shape[0], y1 - y0, x1 - x0),
                        np.nan if floaty else arr.fill,
                        work,
                    )
                if native:
                    dst[:] = values
                    continue
                for a in members:
                    r0, r1, c0, c1 = a.window
                    piece = np.ascontiguousarray(
                        values[:, r0 - u0 : r1 - u0, c0 - v0 : c1 - v0], dtype=work
                    )
                    part = np.full(
                        (values.shape[0], a.yb - a.ya, a.xb - a.xa),
                        np.nan if floaty else arr.fill,
                        work,
                    )
                    if exact is not None:
                        if a not in sum_weights:
                            sum_weights[a] = _exact_sum.weights(
                                b.src_transform,
                                (r0, c0),
                                piece.shape[1:],
                                lv.transform,
                                (a.ya, a.xa),
                                part.shape[1:],
                                exact,
                            )
                        for j in range(values.shape[0]):
                            part[j] = _exact_sum.sum_step(
                                sum_weights[a], piece[j], nodata, arr.fill, work
                            )
                        dst[:, a.ya - y0 : a.yb - y0, a.xa - x0 : a.xb - x0] = part
                        continue
                    how = warps[a]
                    # one step a call: GDAL's warp of several bands lets the NaNs of one step into the others
                    # (a cloud mask that differs by step), so the answer would follow the number of steps held
                    for j in range(values.shape[0]):
                        reproject(piece[j], part[j], **how)
                        if arr.method == "sum":
                            _sum_empty_cells(piece[j], part[j], how, arr.fill)
                    dst[:, a.ya - y0 : a.yb - y0, a.xa - x0 : a.xb - x0] = part
            if floaty:
                dst = np.where(np.isnan(dst), arr.fill, dst).astype(dtype)
            w, s = _emit(sink, arr, lead_index, dst, y0, x0)
            written += w
            shards |= s
        sink.flush()
    except BaseException:
        sink.abort()
        raise
    finally:
        reader.close()
    return _objects(arr, written, shards), sink.bytes


def _affine(t):
    import rasterio

    return rasterio.Affine(*t)


# Source cells (as a fraction of one) that a level cell must cover with valid data for its ``sum`` to be a total. A
# level cell edge that is a source cell edge to the last bit can still take a sliver of the valid cell on the other side
# (about 1e-14), which GDAL adds as a number of that size; no real overlap is anywhere near this small.
_SUM_EMPTY = _exact_sum.SUM_EMPTY


def _sum_empty_cells(piece, part, how: dict, fill) -> None:
    """Set to ``fill`` the cells of ``part`` (the ``sum`` warp of ``piece``) that no valid source cell covers: the cover
    is the warp of 1 for each valid cell with the same kernel, scale and window, so it is as independent of the cut as
    the sum is. Without it a cell beside a hole holds the residue of an edge, not NaN. This is the GDAL branch, for a
    source that is not lon/lat: GDAL's polygon clip there can still lose part of a cell whose west edge is a source
    cell edge (the lon/lat sources take ``_exact_sum``).
    """
    valid = (~np.isnan(piece)).astype(part.dtype)
    cover = np.zeros(part.shape, part.dtype)
    from rasterio.warp import reproject

    reproject(valid, cover, **{**how, "src_nodata": None, "dst_nodata": None})
    part[cover <= _SUM_EMPTY] = fill


def _work_dtype(dtype, missing, padded: bool) -> np.dtype:
    """The dtype ``_pad_cells`` reduces in: an integer level with no missing value reduces as floating point while it
    is padded (so the padding, NaN, is never a class), every other as it is stored."""
    dtype = np.dtype(dtype)
    if padded and dtype.kind in "iu" and missing is None:
        return np.dtype(np.float32 if dtype.itemsize <= 2 else np.float64)
    return dtype


def _pad_cells(block, pad, method, missing, fill, dtype):
    """``reduce2x`` of ``block`` (steps, rows, columns) after ``pad`` = (top, bottom, left, right) missing cells.
    An integer level with no missing value reduces as floating point while it is padded (``_work_dtype``).
    """
    top, bottom, left, right = pad
    padded = any(pad)
    dtype = np.dtype(dtype)
    if _work_dtype(dtype, missing, padded) != dtype:
        work = block.astype(_work_dtype(dtype, missing, padded))
        work = np.pad(
            work, ((0, 0), (top, bottom), (left, right)), constant_values=np.nan
        )
        out = reduce2x(work, method, fill=None)
        return np.where(np.isnan(out), fill, out).astype(dtype)
    if padded:
        value = np.nan if dtype.kind == "f" else missing
        block = np.pad(
            block, ((0, 0), (top, bottom), (left, right)), constant_values=value
        )
    return reduce2x(block, method, fill=missing if dtype.kind in "iu" else None)


def _offsets(fine: Level, coarse: Level) -> tuple[int, int]:
    """Where the finer level's first cell lies in the coarser level's 2x grid: a coarser cell ``(i, j)`` covers the
    finer cells ``(2 i + oy, 2 j + ox)`` and the next. Tile-aligned levels differ by whole tiles, a native level
    by none."""
    if coarse.z is None:
        return 0, 0
    return (2 * coarse.y0 - fine.y0) * TILE, (2 * coarse.x0 - fine.x0) * TILE


def _coarser_unit(b: _Build, u: dict) -> tuple[int, int]:
    """One unit of a coarser level: read the 2x window of the finer level, reduce it and write the chunks that hold data."""
    from databricks.labs.gbx.zarr._write_plain import PlainSink, open_plain_array

    name, v = u["level"], u["var"]
    arr = b.arrays[(name, v)]
    k = b.order.index(name)
    fine_arr = b.arrays[(b.order[k - 1], v)]
    fine = open_plain_array(b.root, fine_arr.meta)
    oy, ox = _offsets(b.levels[b.order[k - 1]], b.levels[name])
    (y0, y1), (x0, x1) = u["y"], u["x"]
    fny, fnx = fine_arr.meta.shape[-2:]
    fy0, fy1, fx0, fx1 = 2 * y0 + oy, 2 * y1 + oy, 2 * x0 + ox, 2 * x1 + ox
    ry0, ry1, rx0, rx1 = max(fy0, 0), min(fy1, fny), max(fx0, 0), min(fx1, fnx)
    if ry0 >= ry1 or rx0 >= rx1:
        return 0, 0
    pad = (ry0 - fy0, fy1 - ry1, rx0 - fx0, fx1 - rx1)
    dtype = np.dtype(arr.meta.dtype).newbyteorder("=")
    cells = (fy1 - fy0) * (fx1 - fx0)
    work = _work_dtype(dtype, arr.missing, any(pad))
    batch = max(1, window_cells(arr.method, work, b.budget) // max(1, cells))
    lead_ranges = [tuple(r) for r in u["lead"]]
    sink = PlainSink(b.root, merge=b.merge, stream=True, fill_absent=True)
    written, shards = 0, set()
    try:
        for lead_index, pos, rest in _leads(b, v, lead_ranges, batch):
            first = lead_index(0)
            n = len(pos) if pos is not None else 1
            lo = first[:1] if first else ()
            index = (
                *(slice(a, a + n) for a in lo),
                *(slice(i, i + 1) for i in first[1:]),
                slice(ry0, ry1),
                slice(rx0, rx1),
            )
            block = np.asarray(fine[index]).reshape(n, ry1 - ry0, rx1 - rx0)
            out = _pad_cells(block, pad, arr.method, arr.missing, arr.fill, dtype)
            w, s = _emit(sink, arr, lead_index, out, y0, x0)
            written += w
            shards |= s
        sink.flush()
    except BaseException:
        sink.abort()
        raise
    return _objects(arr, written, shards), sink.bytes


def _task(b: _Build, unit_fn):
    """The function ``mapInArrow`` runs: each input row is one unit, as JSON; each output row its report."""

    def run(batches):
        for batch in batches:
            for text in batch.column("unit").to_pylist():
                u = json.loads(text)
                objects, size = unit_fn(b, u)
                yield pa.RecordBatch.from_pylist(
                    [{"level": u["level"], "objects": objects, "bytes": size}],
                    schema=_REPORT,
                )

    return run


def _finest_task(b: _Build):
    return _task(b, _finest_unit)


def _coarser_task(b: _Build):
    return _task(b, _coarser_unit)


# --- the public function --------------------------------------------------------------


_REBUILD = "rebuild the pyramid at a new path with mode='create'; the source changed steps the pyramid already holds"
# the commits that can change a step the source already had (an append is the new steps; optimize, tag and untag move
# no cell, and create and register make the store)
_DRIFT_MODES = ("update", "overwrite", "restore", "sync", "publish")


def _source_info(spark, source, src, version_as_of=None) -> dict:
    """``{kind, table, version, tag, path}`` of what a build read, for the descriptor: a table source records the table,
    the version it read (a tag records the version the tag names, as that is the data it holds) and the tag; a plain
    path has no version."""
    if src.kind != "table" or src.snap is None:
        return {
            "kind": src.kind,
            "table": None,
            "version": None,
            "tag": None,
            "path": src.root,
        }
    snap = src.snap
    version = snap.version
    if snap.tag is not None:
        from databricks.labs.gbx.zarr import _manifest as M

        version = M.tag_source_version(spark, src.table or source, snap.tag)
    return {
        "kind": src.kind,
        "table": src.table or source,
        "version": int(version),
        "tag": snap.tag,
        "path": src.root,
    }


def _check_drift(
    spark,
    table: str,
    pinned: int,
    upto: int | None,
    variables,
    time_dim: str,
    last_position: int,
) -> None:
    """Raise ``ZarrStoreDrift`` when a commit of ``table`` after version ``pinned`` (and up to ``upto``, the version being
    read; ``None`` for no limit) changed a step the pyramid holds: its mode is one that can rewrite cells (``update``,
    ``overwrite``, ``restore``, ``sync``, ``publish``), its ``variables`` meet the pyramid's ``variables`` (a commit that
    names none meets every one), and its ``region`` on ``time_dim`` starts at or before ``last_position``, the source
    index of the pyramid's last step. A commit with no region on ``time_dim`` may have touched any step, so it counts. An
    append is the new steps; optimize, tag and untag move no cell."""
    from pyspark.sql import functions as F

    from databricks.labs.gbx.zarr import _maint

    hist = _maint.gbx_zarr_history(spark, table).where(F.col("version") > int(pinned))
    if upto is not None:
        hist = hist.where(F.col("version") <= int(upto))
    mine = set(variables)
    for r in hist.orderBy("version").collect():
        if r["mode"] not in _DRIFT_MODES:
            continue
        touched = r["variables"]
        if touched and not mine.intersection(touched):
            continue
        span = (r["region"] or {}).get(time_dim)
        if span and int(span[0]) > int(last_position):
            continue  # past the pyramid's last step: the new data, not a changed past
        raise ZarrStoreDrift(
            f"{table} changed steps the pyramid already holds (version {r['version']}, {r['mode']}).",
            fix=_REBUILD,
        )


# --- the settings of a build, kept for an append ------------------------------------------


def _encode(v):
    """``v`` (a ``sel`` value) as JSON that ``_decode`` turns back: a slice, a list, a time and the plain scalars; any
    other value is kept as its ``repr``, which ``_decode`` cannot turn back."""
    if v is None or isinstance(v, (bool, str, int, float)):
        return v
    if isinstance(v, slice):
        return {"slice": [_encode(v.start), _encode(v.stop)]}
    if isinstance(v, (list, tuple, np.ndarray)):
        return [_encode(x) for x in np.asarray(v, dtype=object).tolist()]
    if isinstance(v, np.datetime64):
        return {"datetime64": str(v)}
    if isinstance(v, np.generic):
        return _encode(v.item())
    if isinstance(v, (dt.datetime, dt.date)):
        return {"datetime": v.isoformat()}
    return {"repr": repr(v)}


def _decode(v):
    if isinstance(v, list):
        return [_decode(x) for x in v]
    if isinstance(v, dict):
        if "slice" in v:
            return slice(*[_decode(x) for x in v["slice"]])
        if "datetime64" in v:
            return np.datetime64(v["datetime64"])
        if "datetime" in v:
            return dt.datetime.fromisoformat(v["datetime"])
        raise ValueError(f"cannot decode {v!r}")
    return v


def _encode_sel(sel):
    return None if not sel else {d: _encode(v) for d, v in sel.items()}


def _unrecordable(v) -> bool:
    return (
        isinstance(v, dict)
        and ("repr" in v or any(_unrecordable(x) for x in v.values()))
    ) or (isinstance(v, list) and any(_unrecordable(x) for x in v))


def _build_record(sel, grid_crs, wrap_longitude, flag) -> dict:
    """The root attribute ``gbx:build``: the arguments of the create that the descriptor does not hold and an append
    must repeat (``sel``, ``grid_crs``, ``wrap_longitude``, ``use_zarr_fill_value_as_mask``), as given.
    """
    return {
        "sel": _encode_sel(sel),
        "grid_crs": grid_crs,
        "wrap_longitude": wrap_longitude,
        "use_zarr_fill_value_as_mask": flag,
    }


def _build_of(
    plan, arrays, root: str, budget: int, atom_bytes: int | None = None
) -> _Build:
    from databricks.labs.gbx.zarr._meta import NODE_DOCS

    src = plan.src
    read = {plan.paths[v]: src.arrays[plan.paths[v]] for v in plan.variables}
    docs = {
        k: src.metas[k]
        for p in read
        for k in (f"{p}/{d}" for d in (*NODE_DOCS, ".zattrs"))
        if k in src.metas
    }
    reader = _read._TaskConfig(
        kind=src.kind,
        output="blocks",
        root=src.root,
        base_root=src.base_root,
        docs=docs,
        arrays=read,
        axes={},
        coords={},
        labels={},
        dim_coords={},
        variables=tuple(read),
        decode=True,
        flag=plan.flag,
        batch_bytes=1,
    )
    ydim, xdim = plan.dims[-2:]

    def span(d):
        pos = plan.positions[d]
        pos = pos[pos >= 0]
        rev = bool(len(pos) > 1 and pos[0] > pos[-1])
        return int(pos.min()), int(pos.max()) + 1, rev

    return _Build(
        root=root,
        dims=plan.dims,
        lead={d: plan.positions[d] for d in plan.dims[:-2]},
        ys=span(ydim),
        xs=span(xdim),
        xcols=(
            plan.positions[xdim]
            if plan.periodic or len(_runs(plan.positions[xdim])) != 1
            else None
        ),
        periodic=plan.periodic,
        gaps=bool((plan.positions[xdim] < 0).any()),
        src_crs=plan.src_crs,
        src_transform=plan.src_transform,
        src_shape=plan.src_shape,
        native=plan.tms == "native",
        levels={lv.name: lv for lv in plan.levels},
        order=[lv.name for lv in plan.levels],
        arrays=arrays,
        src_dims={v: src.arrays[plan.paths[v]].dims for v in plan.variables},
        reader=reader,
        budget=budget,
        atom_bytes=_ATOM_BYTES if atom_bytes is None else atom_bytes,
    )


def _warn_gdal_sum(b: _Build) -> None:
    """Warn, once a build, that a ``sum`` GDAL warps can come out short, as the VRT mosaic does for the same defect.

    A ``sum`` of a lon/lat source on a lon/lat or Web Mercator level is ``_exact_sum``; any other warped ``sum`` (a
    projected source, or a lon/lat grid the exact sum does not take) is GDAL's sum kernel, which clips each level cell
    against the source cells as a polygon and can count too little in a cell whose edge lies exactly on a source cell
    edge. A native pyramid warps nothing (the finest level is the source, the coarser ones are exact 2x sums).
    """
    if b.native:
        return
    finest = b.order[0]
    names = sorted(
        {v for (lv, v), a in b.arrays.items() if lv == finest and a.method == "sum"}
    )
    if not names:
        return
    lv = b.levels[finest]
    if (
        _exact_sum.separable_kind(b.src_crs, lv.crs, b.src_transform, b.src_shape)
        is not None
    ):
        return
    warnings.warn(
        f"resampling='sum' of {', '.join(names)} goes through GDAL's warp from the source CRS, whose sum kernel "
        "(GDAL 3.13 and earlier; 3.14 fixes only exactly rectangular pixels) can count too little in a level cell "
        "whose edge lies exactly on a source cell edge, by up to half. A lon/lat source takes GeoBrix's exact sum, "
        "and resampling='average' is not affected. See https://github.com/OSGeo/gdal/issues/15413 and "
        "https://github.com/OSGeo/gdal/issues/15847.",
        UserWarning,
        stacklevel=4,
    )


def _run_levels(spark, plan, b: _Build) -> tuple[int, int]:
    """One Spark pass per level, finest first: ``(objects, bytes)`` written. A ``sum`` GDAL warps warns first
    (``_warn_gdal_sum``)."""
    from databricks.labs.gbx.zarr._access import bounded_closure
    from databricks.labs.gbx.zarr._read import _work_frame

    _warn_gdal_sum(b)
    objects = size = 0
    for i, name in enumerate(b.order):
        units = _units(plan, b, i)
        if not units:
            continue
        _LOG.info("pyramid level %s: %d task(s)", name, len(units))
        if i == 0:
            task, _ = bounded_closure(
                spark,
                plan.access,
                lambda a: _finest_task(
                    dataclasses.replace(
                        b, reader=dataclasses.replace(b.reader, access=a)
                    )
                ),
            )
        else:
            task = _coarser_task(dataclasses.replace(b, reader=None))
        report = _work_frame(spark, units).mapInArrow(task, _REPORT_DDL).toArrow()
        objects += int(sum(report.column("objects").to_pylist()))
        size += int(sum(report.column("bytes").to_pylist()))
    return objects, size


def _check_empty(root: str) -> None:
    """``to`` for a create must not exist, or be an empty directory (as every GeoBrix writer takes it)."""
    from databricks.labs.gbx.zarr._write_plain import check_absent

    check_absent(root)
    if os.path.isdir(root) and os.listdir(root):
        raise ZarrError(
            f"{root} exists and is not empty, and a pyramid is built at a path that holds nothing",
            fix="choose a new path, or empty the directory first",
        )
    if os.path.exists(root) and not os.path.isdir(root):
        raise ZarrError(
            f"{root} exists and is a file", fix="choose a path that does not exist"
        )


# --- append ---------------------------------------------------------------------------


def _read_pyramid(to: str, root: str) -> tuple[dict, dict]:
    """``(root attributes, gbx:cube)`` of the pyramid at ``root``, or ``ZarrError`` when it holds none."""
    attrs = {}
    try:
        with open(os.path.join(root, "zarr.json")) as f:
            attrs = json.load(f).get("attributes") or {}
    except (OSError, ValueError):
        pass
    cube = attrs.get("gbx:cube")
    if not isinstance(cube, dict) or "multiscales" not in attrs:
        raise ZarrError(
            f"{to} holds no GeoBrix pyramid (no gbx:cube attribute).",
            fix="pass the path a gbx_zarr_pyramid create wrote, or use mode='create' at a new path",
        )
    return attrs, cube


def _changed(what, recorded, given):
    raise ValueError(
        f"append keeps the settings of the pyramid's create, and {what} is {recorded!r} there, not {given!r}. "
        "Fix: build a new pyramid at a new path with these settings."
    )


def _zoom_settings(layout, rec_tms, tms, min_zoom, max_zoom, levels) -> dict:
    """The zoom or level arguments that give the pyramid's levels again; a different one given is refused."""
    if tms is not None and tms != rec_tms:
        _changed("tms", rec_tms, tms)
    if rec_tms == "native":
        for what, given in (("min_zoom", min_zoom), ("max_zoom", max_zoom)):
            if given is not None:
                _changed(what, None, given)
        if levels is not None and levels != len(layout):
            _changed("levels", len(layout), levels)
        return {"levels": len(layout)}
    lo, hi = int(layout[-1]["asset"]), int(layout[0]["asset"])
    if levels is not None:
        _changed("levels", None, levels)
    for what, rec, given in (("min_zoom", lo, min_zoom), ("max_zoom", hi, max_zoom)):
        if given is not None and given != rec:
            _changed(what, rec, given)
    return {"min_zoom": lo, "max_zoom": hi}


def _check_variables(rec_vars, rec_how, variables, resampling) -> None:
    if variables is not None:
        given = [variables] if isinstance(variables, str) else list(variables)
        if len(given) != len(rec_vars) or any(
            g not in rec_vars and g.rpartition("/")[2] not in rec_vars for g in given
        ):
            _changed("variables", rec_vars, given)
    if resampling is None:
        return
    named = (
        dict(resampling)
        if isinstance(resampling, dict)
        else {v: resampling for v in rec_vars}
    )
    for v, m in named.items():
        if v not in rec_how:
            _changed("resampling", rec_how, resampling)
        if m != rec_how[v]:
            _changed(f"resampling of {v}", rec_how[v], m)
    if isinstance(resampling, dict):
        for v in set(rec_how) - set(named):
            if rec_how[v] != "average":  # a name the dict leaves out is the default
                _changed(f"resampling of {v}", rec_how[v], "average")


def _same_settings(
    attrs,
    cube,
    *,
    tms,
    variables,
    sel,
    resampling,
    roles,
    min_zoom,
    max_zoom,
    levels,
    grid_crs,
    wrap_longitude,
    flag,
    shards,
    codecs,
    retain,
) -> dict:
    """The ``plan_pyramid`` arguments that give the pyramid's own plan again, from its ``gbx:cube``, ``gbx:build`` and
    levels. Any setting the caller gives that differs from the pyramid's is a ``ValueError``: an append keeps them.
    """
    if retain is not None:
        raise ValueError(
            "retain trims steps, which an append cannot do. Fix: build a new pyramid with mode='create', "
            "retain=<window> at a new path; PMTiles series (gbx_tiles_to_pmtiles) keep rolling windows in place."
        )
    for what, given in (("shards", shards), ("codecs", codecs)):
        if given is not None:
            _changed(what, "the layout its arrays were made with", given)
    built, build = cube.get("built") or {}, attrs.get("gbx:build") or {}
    rec_tms = built.get("tms")
    zoom = _zoom_settings(
        attrs["multiscales"]["layout"], rec_tms, tms, min_zoom, max_zoom, levels
    )
    rec_vars = list(cube.get("variables") or {})
    rec_how = {v: cube["variables"][v]["resampling"] for v in rec_vars}
    _check_variables(rec_vars, rec_how, variables, resampling)
    rec_roles = {d["name"]: d["role"] for d in cube.get("dimensions") or []}
    for d, r in (roles or {}).items():
        if rec_roles.get(d) != r:
            _changed(f"the role of {d}", rec_roles.get(d), r)
    rec_sel = build.get("sel")
    if sel is not None and _encode_sel(sel) != rec_sel:
        _changed("sel", rec_sel, _encode_sel(sel))
    if grid_crs is not None and grid_crs != build.get("grid_crs"):
        _changed("grid_crs", build.get("grid_crs"), grid_crs)

    def wraps(x):
        return (rec_tms != "native") if x is None else bool(x)

    if wrap_longitude is not None and wraps(wrap_longitude) != wraps(
        build.get("wrap_longitude")
    ):
        _changed("wrap_longitude", wraps(build.get("wrap_longitude")), wrap_longitude)
    rec_flag = build.get("use_zarr_fill_value_as_mask")
    if flag is not None and flag != rec_flag:
        _changed("use_zarr_fill_value_as_mask", rec_flag, flag)
    if not _unrecordable(rec_sel):
        decoded = {d: _decode(v) for d, v in (rec_sel or {}).items()} or None
    elif sel is not None:
        decoded = sel
    else:
        raise ValueError(
            "the pyramid's sel holds a value that was not kept as one the append can read again. "
            "Fix: pass the same sel to the append."
        )
    return {
        **zoom,
        "tms": rec_tms,
        "variables": rec_vars,
        "resampling": rec_how,
        "roles": rec_roles,
        "sel": decoded,
        "grid_crs": build.get("grid_crs"),
        "wrap_longitude": build.get("wrap_longitude"),
        "use_zarr_fill_value_as_mask": rec_flag,
    }


def _check_same_grid(plan, attrs, cube, src_info) -> None:
    """The plan of the source now is the pyramid's: the dimensions, the variables, the levels, and the source."""
    if [d["name"] for d in cube.get("dimensions") or []] != list(
        plan.dims[:-2]
    ) or list(cube.get("variables") or {}) != list(plan.variables):
        raise ZarrGridMismatch(
            "the source's dimensions or variables are not the ones the pyramid was built from.",
            fix="pass the source the pyramid was built from; to build from this one, make a new pyramid at a new "
            "path with mode='create'",
        )
    layout = attrs["multiscales"]["layout"]
    now = [(lv.name, list(lv.transform), list(lv.shape)) for lv in plan.levels]
    then = [
        (i["asset"], list(i["spatial:transform"]), list(i["spatial:shape"]))
        for i in layout
    ]
    if now != then:
        raise ZarrGridMismatch(
            "the source's grid is not the one the pyramid was built on (its levels differ).",
            fix="the source's extent, resolution or CRS is not the pyramid's: pass the source the pyramid was built "
            "from, or build a new pyramid on this grid at a new path with mode='create'",
        )
    rec = cube.get("source") or {}
    mine = (
        (src_info["kind"], src_info["table"])
        if src_info["kind"] == "table"
        else (src_info["kind"], os.path.normpath(src_info["path"]))
    )
    was = (
        (rec.get("kind"), rec.get("table"))
        if rec.get("kind") == "table"
        else (rec.get("kind"), os.path.normpath(rec.get("path") or ""))
    )
    if mine != was:
        raise ValueError(
            f"the pyramid was built from {was[1]!r}, not {mine[1]!r}. "
            "Fix: pass the source the pyramid was built from, or build a new pyramid at a new path."
        )


def _append_arrays(plan, root: str, total: int, tpos: int, budget: int, slots: int):
    """The arrays of an append: the ``_Array`` of every (level, variable) from the document the pyramid
    has, its time-role axis resized to ``total``. The chunks and shards are the pyramid's own, so a unit is a shard
    (or the same cut of chunks) as in the create."""
    from databricks.labs.gbx.zarr._layout import chunk_layout
    from databricks.labs.gbx.zarr._meta import parse_v3

    dims = (*plan.dims[:-2], "y", "x")
    out = {}
    for i, lv in enumerate(plan.levels):
        for v in plan.variables:
            name = f"{lv.name}/{v}"
            try:
                with open(os.path.join(root, *name.split("/"), "zarr.json"), "rb") as f:
                    raw = f.read()
            except OSError:
                raise ZarrError(
                    f"the pyramid at {root} has no array {name}, so it is damaged.",
                    fix="restore the pyramid from a copy, or build it again at a new path with mode='create'",
                ) from None
            doc = json.loads(raw)
            want = [
                total if k == tpos else len(plan.positions[d])
                for k, d in enumerate(plan.dims[:-2])
            ] + list(lv.shape)
            if [s for k, s in enumerate(doc["shape"]) if k != tpos] != [
                s for k, s in enumerate(want) if k != tpos
            ] or np.dtype(parse_v3(name, doc).dtype).newbyteorder("=") != np.dtype(
                plan.dtypes[v]
            ):
                raise ZarrGridMismatch(
                    f"the pyramid's array {name} is not the shape or type the source gives now.",
                    fix=f"append from the source the pyramid was built from; if {v!r} changed shape or type in the "
                    "source on purpose, build a new pyramid at a new path with mode='create'",
                )
            doc["shape"] = want
            meta = parse_v3(name, doc)
            if meta.shards is not None:
                block = tuple(meta.shards)
            else:
                _, auto = chunk_layout(
                    tuple(want), dims, np.dtype(plan.dtypes[v]), "web"
                )
                block = _fit_block(
                    plan, i, v, tuple(want), meta.chunks, auto, budget, slots
                )
            out[(lv.name, v)] = _Array(
                level=lv.name,
                var=v,
                meta=meta,
                block=block,
                method=(
                    plan.resampling[v] if i == 0 else coarse_method(plan.resampling[v])
                ),
                fill=plan.fills[v],
                missing=plan.missing[v],
                stored=plan.stored[v],
                path=plan.paths[v],
            )
    return out


def _identity(
    cube: dict | None, to: str, name: str | None, labels: dict | None
) -> tuple[str, str, dict | None]:
    """``(build_id, name, labels)`` of a build that has no catalog to ask. A create mints the id and names the pyramid
    (``name``, else the last segment of ``to``). An append with no ``catalog_table`` keeps the create's id, name and
    labels from the root, refusing a ``name`` that is not the pyramid's own; nothing governed is written from them (a
    row is only ever made by ``_governed``)."""
    if cube is None:
        return uuid.uuid4().hex, name or _catalog.default_name(to), labels
    held = cube.get("name")
    if name is not None and held is not None and name != held:
        raise ValueError(
            f"name {name!r} is not the pyramid's name, {held!r}: an append adds to the same pyramid. "
            f"Fix: leave name out, or pass name={held!r}; build a new pyramid at a new path with mode='create' to name it differently."
        )
    return (
        cube.get("build_id") or uuid.uuid4().hex,
        held or name or _catalog.default_name(to),
        labels if labels is not None else cube.get("labels"),
    )


def _governed(spark, table, cube, root, name, labels):
    """``(build_id, name, labels, latest, newest)`` of an append to a catalogued pyramid. The root ``gbx:cube`` can be
    edited by anyone who can write to the Volume, while the catalog row is governed (a row filter keys on
    ``labels``), so the file is never the source of a governance value, and its ``build_id`` only says which row it
    claims to be.

    The row that governs is the latest one you can see **at this path**, in the order of ``CURRENT_BUILD_SQL``, and
    only when its ``build_id`` is the root's. Then the caller's ``name`` and ``labels`` win when given, else the row's.
    ``latest`` is that row, or ``None`` when no row of the returned ``build_id`` is visible at this path (the heal then
    adds its ``create`` row); ``newest`` is the latest ``built_at`` at the path, which a new row must follow.
    ``build_id`` is the root's, or a new one for a root with none (0.6.1) or for a stale root the caller governs.

    - The root names a build that is not the current one at its path (a path emptied and built again, with the old
      root's id and labels written in): refused, unless the caller gives ``name`` and ``labels``. Then the root's id
      is not verified, so the append is listed under a new ``build_id``.
    - No row you can see for the root's build (a create whose row was never written, a pyramid made before
      ``build_id`` or with no ``catalog_table``, a row a filter hides from you): ``name`` and ``labels`` must be
      passed, as the files cannot say what the row would have.
    - The root's own copy of the labels is advisory: when it differs from the row's and the caller gave no ``labels``
      the append is refused, and a ``labels`` the caller gives is written over it.

    What this cannot see is a row hidden from the caller by a row filter: a root that copies the id and labels of a
    visible older build while the new one is hidden still passes, and explicit ``labels=`` is the answer there.
    """
    root_id = cube.get("build_id")
    build_id = root_id or uuid.uuid4().hex
    at_path = _catalog.latest_at_path(spark, table, root)
    newest = None if at_path is None else at_path["built_at"]
    if at_path is not None and root_id is not None and at_path["build_id"] == root_id:
        latest = at_path
    else:
        latest = (
            None
            if root_id is None
            else _catalog.latest_of_build(spark, table, root_id, root)
        )
        if latest is not None and (name is None or labels is None):
            raise ZarrError(
                f"the root gbx:cube of {root} names build {root_id}, which is not the current build listed at this "
                f"path in {table} (that is {at_path['build_id']}): the root is stale, or was edited.",
                fix="pass name= and labels= to say what this append is (it is then listed under a new build_id, "
                "with a create row of its own), or restore the root's gbx:cube, or build the pyramid again at a new "
                "path",
            )
        if latest is not None:
            # the caller governs, and the root's id is not verified: a new id, with no row yet (the heal adds one)
            return uuid.uuid4().hex, name, labels, None, newest
    if latest is None:
        if name is None or labels is None:
            raise ValueError(
                f"{table} shows no row for the pyramid at {root}: it was made with no catalog_table, its row was "
                "never written, or a row filter hides it from you. Its name and labels are what that row governs, "
                "and its own files can be edited by anyone who can write to the Volume, so they are not read from "
                "them. Fix: pass name= and labels= on this append (labels={} for none)."
            )
        return build_id, name, labels, None, newest
    if name is not None and name != latest["name"]:
        raise ValueError(
            f"name {name!r} is not the pyramid's name, {latest['name']!r}: an append adds to the same pyramid. "
            f"Fix: leave name out, or pass name={latest['name']!r}; build a new pyramid at a new path with "
            "mode='create' to name it differently."
        )
    if labels is None:
        if (cube.get("labels") or {}) != (latest["labels"] or {}):
            raise ZarrError(
                f"the labels in the root gbx:cube of {root} ({cube.get('labels')!r}) differ from those of its row in "
                f"{table} ({latest['labels']!r}), and the files are not the authority for them.",
                fix="pass labels= to set them (a row records them, and the root is then rewritten to them), or put "
                "the root gbx:cube back as the catalog has it",
            )
        labels = latest["labels"]
    return build_id, latest["name"], labels, latest, newest


def _advice(cube: dict) -> tuple:
    """``(build_id, name, labels)`` as the root ``gbx:cube`` holds them: advice, never governance."""
    return cube.get("build_id"), cube.get("name"), cube.get("labels")


def _stamp_root(root: str, cube: dict, identity, *, id_only: bool = False) -> None:
    """Put the governed ``build_id``, ``name`` and ``labels`` in the root ``gbx:cube``, when they are not there. That
    is advice for the next reader, so it is written only once a catalog row has them (a refused call, or one whose
    insert fails, leaves the root as it was). ``id_only`` writes the ``build_id`` alone: the one-time upgrade of a
    root with none (0.6.1), made before the heal so a retry finds the row it adds. One document, through a temp name
    and a rename; ``cube`` is updated to match."""
    from databricks.labs.gbx.zarr._export import _write_documents

    build_id, name, labels = identity
    held_id, held_name, held_labels = _advice(cube)
    if id_only:
        name, labels = held_name, held_labels
    if (held_id, held_name, held_labels) == (build_id, name, labels):
        return
    with open(os.path.join(root, "zarr.json")) as f:
        doc = json.load(f)
    held = doc["attributes"]["gbx:cube"]
    held["build_id"] = build_id
    if not id_only:
        held["name"] = name
        if labels is None:
            held.pop("labels", None)
        else:
            held["labels"] = dict(labels)
    _write_documents(root, {"zarr.json": json.dumps(doc).encode()}, uuid.uuid4().hex)
    cube.clear()
    cube.update(held)


def _early_row(spark, plan, *, root, source, identity, mode, descriptor, recorded_extent=None) -> dict:  # fmt: skip
    """The catalog row of a build, made before the build writes anything: everything that can fail (the source kind,
    the user, the bounds) fails here. The clock, the counts and the descriptor as written are put in after the root
    document (``_catalog.finish_row``)."""
    return _catalog.catalog_row(
        plan,
        {"path": root, "source": source, "objects": 0, "bytes": 0},
        name=identity[1],
        build_id=identity[0],
        mode=mode,
        labels=identity[2],
        descriptor=descriptor,
        source_kind=_catalog.source_kind(spark, plan),
        built_by=_catalog.current_user(spark),
        recorded_extent=recorded_extent,
    )


def _row_after(spark, table, early, *, objects, size, descriptor, previous, root):
    """Add the row of a build that is whole (after its documents; an append: its commit). What remains here is the
    clock, the counts, the descriptor text and the insert. A failure is the pyramid whole and the row missing, so it
    says so and rolls nothing back."""
    try:
        row = _catalog.finish_row(
            early,
            built_at=_catalog.next_built_at(previous),
            objects=objects,
            bytes=size,
            descriptor=descriptor,
        )
        _catalog.append_row(spark, table, row)
    except Exception as exc:  # noqa: BLE001
        raise ZarrError(
            f"the pyramid at {root} is whole and reads as it should, but its row was not added to {table}: "
            f"{type(exc).__name__}: {exc}.",
            fix="fix the table (its schema, or your privileges on it), then run mode='append' on the pyramid with the "
            "same catalog_table, name= and labels=: an append adds the missing row first, whether the pyramid has a "
            "time axis (it then adds its own steps, if any) or not (it then refuses, the row added)",
        ) from exc
    return row


def _way_back(spark, table, to, root) -> str | None:
    """For a create refused because ``root`` is not empty: when it is a whole pyramid of this catalog's that the
    catalog does not list (a create that stopped between its root document and its row), the sentence that names the
    way back; else ``None``."""
    if table is None:
        return None
    try:
        _, cube = _read_pyramid(to, root)
        if cube.get("build_id") is None:
            return None
        if _catalog.latest_of_build(spark, table, cube["build_id"], root) is not None:
            return None
    except Exception:  # noqa: BLE001
        return None
    return (
        f"the pyramid there is whole but {table} shows no row for it: run gbx_zarr_pyramid(..., mode='append', "
        f"catalog_table={table!r}, name=..., labels=...) on it to add the row (the name and labels are the ones "
        "you give: its files are not trusted for them), or empty the directory and build it again"
    )


def _listed(descriptor: dict, identity) -> dict:
    """``descriptor`` with the governed ``build_id``, ``name`` and ``labels`` written in: what a row's descriptor
    column holds, so the row is self-consistent whatever the root's advice says."""
    build_id, name, labels = identity
    out = {**descriptor, "build_id": build_id, "name": name}
    out.pop("labels", None)
    if labels is not None:
        out["labels"] = dict(labels)
    return out


def _root_row(spark, plan, cube, root, identity, *, mode, built_at, counts=None, built_by=None) -> dict:  # fmt: skip
    """A catalog row made from the root's facts (``time_steps``, the bounds, the descriptor text; a static row has no
    steps), with the governed ``identity``: a heal's row (``counts`` and the user unknown) or the row of an append
    that adds no steps but new labels (``counts`` ``(0, 0)``)."""
    objects, size = counts or (None, None)
    return _catalog.catalog_row(
        plan,
        {"path": root, "source": None, "objects": objects, "bytes": size},
        name=identity[1],
        build_id=identity[0],
        mode=mode,
        labels=identity[2],
        descriptor=_listed(cube, identity),
        source_kind=_catalog.source_kind(spark, plan),
        built_by=built_by,
        built_at=built_at,
        recorded_extent=cube.get("extent"),
    )


def _insert_row(spark, table, row, *, root, what, fix) -> None:
    """Add ``row`` to the catalog; a failure is a ``ZarrError`` with a ``Fix:``, not a raw Spark error. ``what`` says
    which row it was (the row a stopped build left out, or the one that records new labels); the root is untouched.
    """
    try:
        _catalog.append_row(spark, table, row)
    except Exception as exc:  # noqa: BLE001
        raise ZarrError(
            f"the {what} of the pyramid at {root} could not be written to {table}: {type(exc).__name__}: {exc}.",
            fix=fix,
        ) from exc


def _heal(spark, table, plan, cube, root, identity, latest, newest) -> tuple:
    """With the lease held: add the row a stopped build left out. Returns ``(built_at, row)``: the ``built_at`` the
    next row must follow (the latest of the build's row and ``newest``, the latest at the path; ``None`` for none),
    and the row added, or ``None`` when none was needed. ``identity`` is
    ``(build_id, name, labels)`` from ``_governed`` and ``latest`` the catalog's row for it. The catalog says what
    the pyramid is listed as; the root ``gbx:cube`` says what it holds: a ``latest`` of ``None`` is a create that
    stopped between its root document and its row (or a pyramid made with no ``catalog_table``), and a latest row
    with other ``time_steps`` than the root is an append that stopped the same way (a pyramid with no time axis has
    none, which counts as 0). A root with fewer steps than the row is behind the catalog (edited, or restored from an
    older copy): refused. The row is made from the root's facts (``time_steps``, the bounds, the descriptor text; a
    static row has no steps), with the name and labels of ``identity``, ``mode`` from whether there is an earlier
    row, and ``built_at`` from the clock after the latest row's; the counts and the user are unknown.
    """
    steps = len((cube.get("time") or {}).get("values") or [])
    behind = _catalog.latest_built_at(
        None if latest is None else latest["built_at"], newest
    )
    if latest is not None and (latest["time_steps"] or 0) == steps:
        return behind, None
    if latest is not None and (latest["time_steps"] or 0) > steps:
        raise ZarrError(
            f"the root gbx:cube of {root} lists {steps} steps, fewer than the {latest['time_steps']} of its row in "
            f"{table}: the root was edited, or restored from an older copy.",
            fix="put the pyramid's root gbx:cube back as it was, or build the pyramid again at a new path with "
            "mode='create'",
        )
    src = cube.get("source") or {}
    if not (src.get("table") or src.get("path")):
        raise ZarrError(
            f"the root gbx:cube of {root} lists no source, which a catalog row needs.",
            fix="put the pyramid's root gbx:cube back as it was, or build the pyramid again at a new path with "
            "mode='create'",
        )
    row = _root_row(
        spark,
        plan,
        cube,
        root,
        identity,
        mode="create" if latest is None else "append",
        built_at=_catalog.next_built_at(behind),
    )
    _insert_row(
        spark,
        table,
        row,
        root=root,
        what="catalog row a stopped build left out",
        fix="fix the table (its schema, or your privileges on it), then run mode='append' on the pyramid again with "
        "the same catalog_table, name= and labels=: the root is as it was, and the append adds the row",
    )
    _LOG.warning(
        "added the catalog row of %s, which a stopped build had not (%s, %d steps)",
        root,
        row["mode"],
        steps,
    )
    return row["built_at"], row


def _settle(spark, table, plan, cube, root, name, labels) -> tuple:
    """Settle the catalog of an append before anything that can refuse: ``(identity, latest, previous, healed)``.
    The name and labels come from the caller or the catalog, never from the files (``_governed``). A row a stopped
    build left out is added now (``_heal``), before any refusal that follows (a pyramid with no time axis, a source
    that drifted): the call then refuses with the row in place. The root is written to only in two ways: a 0.6.1 root
    gets its minted ``build_id`` alone before the heal (once, so a retry after a heal that stopped finds the row it
    adds), and the governed name and labels (and a new id) after the heal's row is in, never before it.
    """
    _catalog.ensure_table(spark, table)
    build_id, gov_name, gov_labels, latest, newest = _governed(
        spark, table, cube, root, name, labels
    )
    identity = (build_id, gov_name, gov_labels)
    if cube.get("build_id") is None:
        _stamp_root(root, cube, identity, id_only=True)
    previous, healed = _heal(spark, table, plan, cube, root, identity, latest, newest)
    if healed is not None:
        _stamp_root(root, cube, identity)
    return identity, latest, previous, healed


def _no_step_row(spark, table, plan, cube, root, identity, latest, previous):
    """An append that adds no steps and needed no heal: when it is given labels other than ``latest``'s, a row records
    them (the catalog is their authority) and the root follows; else no row, and the root is put in line with the
    catalog's values. Returns the row added, or ``None``."""
    row = None
    if (identity[1], identity[2] or {}) != (latest["name"], latest["labels"] or {}):
        row = _root_row(
            spark,
            plan,
            cube,
            root,
            identity,
            mode="append",
            built_at=_catalog.next_built_at(previous),
            counts=(0, 0),
            built_by=_catalog.current_user(spark),
        )
        _insert_row(
            spark,
            table,
            row,
            root=root,
            what="catalog row that records the new labels",
            fix="fix the table (its schema, or your privileges on it), then run mode='append' on the pyramid again with "
            "the same catalog_table, name= and labels=: the root keeps its old labels until the row is written",
        )
    _stamp_root(root, cube, identity)
    return row


def _append(
    spark,
    source,
    to,
    *,
    source_type,
    version_as_of,
    timestamp_as_of,
    access,
    time,
    given,
    catalog_table=None,
    name=None,
    labels=None,
):
    """``gbx_zarr_pyramid(mode="append")``: see there. One append at a time (its lease), and one that stopped is
    restored from its journal before this one reads anything (``_append_guard``)."""
    from databricks.labs.gbx.zarr import _append_guard as guard
    from databricks.labs.gbx.zarr._register import _local_root

    root = _local_root(to)
    _read_pyramid(
        to, root
    )  # refused before the lease is taken at a path that holds no pyramid
    if catalog_table is not None:
        _catalog.check_table(spark, catalog_table)  # refused before anything is read
    lease = guard.acquire(spark, root, source=source)
    try:
        guard.recover(root)
        return _append_held(
            spark,
            source,
            to,
            root,
            lease,
            source_type=source_type,
            version_as_of=version_as_of,
            timestamp_as_of=timestamp_as_of,
            access=access,
            time=time,
            given=given,
            catalog_table=catalog_table,
            name=name,
            labels=labels,
        )
    finally:
        lease.release()


def _append_held(
    spark,
    source,
    to,
    root,
    lease,
    *,
    source_type,
    version_as_of,
    timestamp_as_of,
    access,
    time,
    given,
    catalog_table=None,
    name=None,
    labels=None,
):
    """The append, with the lease held and the pyramid at ``root`` whole. With ``catalog_table`` its row is added
    after the commit, so a row never names an append that did not happen."""
    import zarr

    from databricks.labs.gbx.zarr import _append_guard as guard
    from databricks.labs.gbx.zarr._export import _write_documents
    from databricks.labs.gbx.zarr._write_plain import write_documents

    attrs, cube = _read_pyramid(to, root)
    kw = _same_settings(attrs, cube, **given)
    time_block = cube.get("time")
    plan = plan_pyramid(
        spark,
        source,
        source_type=source_type,
        time=time,
        version_as_of=version_as_of,
        timestamp_as_of=timestamp_as_of,
        access=access,
        **kw,
    )
    src_info = _source_info(spark, source, plan.src, version_as_of)
    _check_same_grid(plan, attrs, cube, src_info)
    previous = latest = healed = None
    if catalog_table is None:
        identity = _identity(cube, to, name, labels)
    else:
        identity, latest, previous, healed = _settle(
            spark, catalog_table, plan, cube, root, name, labels
        )
    if not time_block or not time_block.get("values"):
        raise ValueError(
            f"{to} has no time-role dimension, and an append adds steps along one. "
            "Fix: build a new pyramid with mode='create' at a new path."
        )
    time_dim = plan.time_dim
    old_steps = [_time.from_iso(v) for v in time_block["values"]]
    last_us = _time.micros(old_steps[-1])
    stamps = [_time.micros(x) for x in plan.steps]
    held = [k for k, us in enumerate(stamps) if us == last_us]
    if not held:
        raise ZarrStoreDrift(
            f"the source has no step {_time.iso(old_steps[-1])}, the last one the pyramid holds.",
            fix=_REBUILD
            + (
                "; or drop time= so the source's steps are all read"
                if time is not None
                else ""
            ),
        )
    last_position = int(plan.positions[time_dim][held[0]])
    pinned = (cube.get("source") or {}).get("version")
    if plan.src.kind == "table":
        if pinned is None:
            raise ZarrError(
                f"the pyramid records no version of {plan.src.table}, so what changed since cannot be told.",
                fix="the pyramid's gbx:cube was not written by a build from this table; build a new pyramid from the "
                "table at a new path with mode='create'",
            )
        _check_drift(
            spark,
            plan.src.table,
            int(pinned),
            src_info["version"],
            [*plan.variables, *plan.paths.values()],
            time_dim,
            last_position,
        )
    new = [k for k, us in enumerate(stamps) if us > last_us]
    levels = {lv.name: list(lv.shape) for lv in plan.levels}
    if not new:
        row = None
        if catalog_table is not None and healed is None:
            row = _no_step_row(
                spark, catalog_table, plan, cube, root, identity, latest, previous
            )
        return {
            "path": root,
            "mode": "append",
            "tms": plan.tms,
            "levels": levels,
            "steps_written": 0,
            "objects": 0,
            "bytes": 0,
            "source": source,
            "source_version": pinned,
            "catalog_row": row,
        }
    old_n = len(old_steps)
    total = old_n + len(new)
    tpos = plan.dims.index(time_dim)
    padded = np.concatenate(
        [np.full(old_n, -1, np.int64), plan.positions[time_dim][new]]
    )
    full = dataclasses.replace(
        plan,
        positions={**plan.positions, time_dim: padded},
        steps=[*old_steps, *[plan.steps[k] for k in new]],
    )
    early = None
    if catalog_table is not None:
        early = _early_row(
            spark,
            full,
            root=root,
            source=source,
            identity=identity,
            mode="append",
            descriptor=cube_descriptor(
                full,
                mode="append",
                source_info=src_info,
                build_id=identity[0],
                name=identity[1],
                labels=identity[2],
                recorded_extent=cube.get("extent"),
            ),
            recorded_extent=cube.get("extent"),
        )
    budget = _read._budget_bytes()
    arrays = _append_arrays(full, root, total, tpos, budget, _read._task_slots(spark))
    first = full.levels[0].name
    try:
        held_values = np.asarray(
            zarr.open_array(os.path.join(root, first, time_dim), mode="r")[:old_n]
        )
    except Exception:  # noqa: BLE001
        # whatever the store says, the pyramid is not what its descriptor says
        held_values = np.empty(0)
    if len(held_values) != old_n:
        raise ZarrError(
            f"the pyramid's {time_dim!r} coordinate does not hold the {old_n} steps its descriptor lists.",
            fix="the coordinate was damaged or edited: restore the pyramid from a copy, or build it again at a new "
            "path with mode='create'",
        )
    coordinates = _coordinate_arrays(full, prior={time_dim: held_values})
    with open(os.path.join(root, first, time_dim, "zarr.json")) as f:
        held_attrs = json.load(f).get("attributes") or {}
    new_attrs = coordinates[f"{first}/{time_dim}"][0].get("attributes") or {}
    if any(held_attrs.get(k) != new_attrs.get(k) for k in ("units", "calendar")):
        raise ZarrGridMismatch(
            f"the source's {time_dim!r} coordinate has other time units than the pyramid's.",
            fix="a pyramid keeps one unit and calendar for its steps: append from a source that has the pyramid's, "
            "or build a new pyramid at a new path with mode='create'",
        )
    write_id = uuid.uuid4().hex
    growing = {
        path: c
        for path, c in coordinates.items()
        if path.rpartition("/")[2] == time_dim
    }
    documents = [
        "zarr.json",
        *(f"{lv.name}/zarr.json" for lv in full.levels),
        *(f"{a.name}/zarr.json" for a in arrays.values()),
        *(f"{path}/zarr.json" for path in coordinates),
    ]
    lacking = [
        d for d in documents if not os.path.isfile(os.path.join(root, *d.split("/")))
    ]
    if lacking:
        raise ZarrError(
            f"the pyramid at {root} lacks {', '.join(lacking[:3])}{' ...' if len(lacking) > 3 else ''}, so it is damaged.",
            fix="restore the pyramid from a copy, or build it again at a new path with mode='create'",
        )
    # The restore point comes first. What a reader sees while the append runs: the root's documents (the consolidated
    # metadata of every array) are the old ones until the very last write, so a reader of them sees the pyramid as it
    # was, whole, through every other write: the time coordinate's chunks are written first and hold the old steps in
    # the same places, and a shard it rewrites is replaced whole with the older cells in it. GeoBrix's reader takes
    # the journal's documents while it is not committed (``_append_guard.pending_documents``), so it reads the pyramid
    # as it was too, also after a kill. Another reader that opens the arrays one by one sees, once their documents are
    # written, the longer extent, whose new steps read as fill until
    # their objects land (a finer level before a coarser one).
    guard.save(root, documents, list(growing), write_id)
    try:
        _write_coordinates(root, growing, replace=True)
        _write_documents(
            root,
            {
                **{
                    f"{a.name}/zarr.json": json.dumps(a.meta.doc).encode()
                    for a in arrays.values()
                },
                **{
                    f"{p}/zarr.json": json.dumps(c[0]).encode()
                    for p, c in growing.items()
                },
            },
            write_id,
        )
        b = dataclasses.replace(
            _build_of(full, arrays, root, budget), merge=True, first=(tpos, old_n)
        )
        objects, size = _run_levels(spark, full, b)
        lease.check()
        # with a catalog the root keeps its advice through the commit: new labels (or id) are written in only
        # after the row that has them
        docs = _documents_of(
            full,
            arrays,
            coordinates,
            src_info,
            "append",
            attrs.get("gbx:build"),
            identity if catalog_table is None else _advice(cube),
            recorded_extent=cube.get("extent"),
        )
        write_documents(
            root,
            docs,
            write_id,
        )
        # the root is written, the last of the writes: the append is whole. A journal found with this mark is not
        # restored from (a kill before clear, or a journal that cannot be removed): the pyramid is the longer one
        guard.commit(root, write_id)
    except BaseException:
        # the pyramid is the steps it had: the objects of the new ones lie past its shape, and a retry replaces them.
        # A lost lease rolls back too, from this append's own journal only (its write id): a journal another append
        # saved since is that append's restore point, and restoring it would undo that append's work.
        try:
            guard.rollback(root, write_id)
        except Exception:  # noqa: BLE001
            # the error being raised is the one to read; the journal stays, and the next append restores from it
            _LOG.warning("could not restore %s from its append journal", root)
        raise
    guard.clear(root, write_id)
    result = {
        "path": root,
        "mode": "append",
        "tms": plan.tms,
        "levels": levels,
        "steps_written": len(new),
        "objects": objects,
        "bytes": size,
        "source": source,
        "source_version": src_info["version"],
        "catalog_row": None,
    }
    if catalog_table is not None:
        # after the commit and outside the rollback above: the append is whole, whatever the table says
        result["catalog_row"] = _row_after(
            spark,
            catalog_table,
            early,
            objects=objects,
            size=size,
            descriptor=_listed(
                json.loads(docs["zarr.json"])["attributes"]["gbx:cube"], identity
            ),
            previous=previous,
            root=root,
        )
        _stamp_root(root, cube, identity)
    return result


def gbx_zarr_pyramid(
    spark,
    source: str,
    to: str,
    *,
    mode: str = "create",
    source_type: str = "auto",
    variables=None,
    sel=None,
    time=None,
    retain=None,
    tms: str | None = None,
    min_zoom: int | None = None,
    max_zoom: int | None = None,
    levels: int | None = None,
    resampling=None,
    roles=None,
    grid_crs=None,
    wrap_longitude: bool | None = None,
    shards=None,
    codecs=None,
    version_as_of=None,
    timestamp_as_of=None,
    access: str = "auto",
    use_zarr_fill_value_as_mask: bool | None = None,
    catalog_table: str | None = None,
    name: str | None = None,
    labels: dict | None = None,
) -> dict:
    """Build a GeoZarr multiscale pyramid of a Zarr cube at ``to`` (since 0.6.2).

    The finest level is the source warped to a tile matrix set (or the source grid itself for ``tms="native"``);
    every coarser level is the 2x reduction of the one before it. The store is plain Zarr v3, 256 x 256 chunks
    (one chunk is one web tile), sharded, with GeoZarr ``proj:``, ``spatial:`` and ``multiscales`` metadata, so
    GDAL 3.13, QGIS and the web map clients that read GeoZarr open it directly. The root attribute ``gbx:cube``
    describes the cube (its variables, dimensions and time steps) and ``gbx:tms`` the tile offsets of each level.
    Chunks that hold only fill are not written.

    The same call gives the same bytes however the work is cut (the cluster, the budget, ``shards=``): the warp runs
    on one chunk of the level at a time, with the resampling scale taken from the level and the source at the chunk's
    centre. A chunk of a source far denser than the level is warped in bands, whose height depends on the chunk and
    the source and not on memory; a band of one row is the least, so a single row whose source window alone passes
    the task budget is held as it is.

    Parameters:

    - ``source``: a Zarr store path, or a GeoBrix store table (``source_type`` as for ``gbx_zarr_read``).
      ``version_as_of`` and ``timestamp_as_of`` pin a table.
    - ``mode``: ``"create"`` (default) builds a new pyramid at ``to``, a path that does not exist or is an empty
      directory. ``"append"`` (since 0.6.2) adds the steps of the time-role axis that the source has after the
      pyramid's last one, at every level, to the pyramid at ``to``. Every other setting comes from the pyramid's own
      ``gbx:cube``, ``gbx:tms`` and ``gbx:build``: ``tms``, ``variables``, ``resampling``, ``roles``, ``sel``,
      ``min_zoom``, ``max_zoom``, ``levels``, ``grid_crs``, ``wrap_longitude``, ``use_zarr_fill_value_as_mask``,
      ``shards`` and ``codecs`` may be left out, and are refused if they differ from it (``retain`` always is). The
      new steps hold the values a create over all the steps would give, and a shard they share with older steps
      keeps the older cells; the files are byte for byte a create's when the pyramid's ``shards`` are the same cut
      (an explicit ``shards=``, or none), while a computed cut was made for the steps the create had, and an append
      keeps it. The time coordinate is stored in chunks of 1024 steps, so an append rewrites the last chunk and
      adds chunks after it. ``time`` narrows the new steps; ``access`` and ``version_as_of`` /
      ``timestamp_as_of`` say how to read the source. A pyramid built from a table records the table, the version
      read and the tag (``version_as_of="tag:<name>"``), and an append moves the record to the version it read. Before
      it writes, an append reads the commits of the table after the recorded version (``gbx_zarr_history``): one that
      rewrote a step the pyramid holds (``update``, ``overwrite``, ``restore``, ``sync`` or ``publish``) is a
      ``ZarrStoreDrift``, and nothing is written; ``append``, ``optimize``, ``tag`` and ``untag`` are not. A plain path
      has no history, so its append trusts the source. One append runs at a time: it holds a lease, a claim row
      in the small Delta table ``.gbx-append`` at the pyramid, put there with the compare-and-swap commit the ownership
      claim of a store root uses, so two drivers on two nodes cannot both hold it. A second append is refused with
      the directory's name. A killed driver leaves its claim (there is no age or heartbeat rule: a person removes the
      directory when no append is running, as the refusal says). Before its first write an append
      saves the pyramid's documents and time coordinate in ``.gbx-append.journal``; an append that fails puts them
      back, and one that finds a journal (the driver was killed, and its lease is removed as the refusal says) puts
      them back first. A reader of the root's consolidated metadata sees the pyramid as it was until the last write,
      the root's. GeoBrix's own reads (``gbx_zarr_read``, ``zarr_gbx``, the sample and zonal functions) take the
      journal's documents while it is not committed (since 0.6.2), so they too see the pyramid as it was, during an
      append and after a killed one, until the next append has restored it. Another reader that opens the arrays one
      by one (xarray with ``consolidated=False``, GDAL) sees, from the second write on, the longer extent, whose new
      steps read as fill until their objects are down, and after a killed append until the next one.
    - ``variables``: the variables to build, all on one grid (default: every gridded variable).
    - ``sel``, ``time``, ``retain``: pick cells of the non-spatial dimensions by label, the time steps through the
      time rules of the tile series (``time``), and the latest steps to keep (``retain``, since 0.6.2: the window
      is measured from the latest step as in the tile series, and applies to ``mode="create"`` only; a rolling window
      is a new build at a new path).
    - ``tms``: ``"WebMercatorQuad"`` (default on create), ``"WorldCRS84Quad"`` or ``"native"``. A tile matrix set takes
      ``min_zoom`` and ``max_zoom`` (default: the smallest zoom no coarser than the source); ``"native"`` takes
      ``levels``.
    - ``resampling``: ``"average"`` (default), ``"nearest"``, ``"mode"``, ``"min"``, ``"max"``, ``"sum"`` or
      ``"bilinear"`` (the warp only; coarser levels average), or a dict of variable to name. An integer variable
      with ``nearest``, ``mode``, ``min`` or ``max`` keeps its dtype and fill; with ``average``, ``bilinear`` or
      ``sum`` its levels are float32. CF ``flag_values`` categories take ``mode`` or ``nearest`` only. ``sum`` is
      the exact total of each level cell for a lon/lat source. A projected source goes through GDAL's warp instead.
      There a cell whose edge lies exactly on a source cell edge can come out short.
    - ``roles``: a dict of dimension to role, overriding the CF-derived roles. Every non-spatial dimension is kept,
      in source order, ahead of ``y`` and ``x``, with its coordinate (and CF attributes) in every level group. A
      dimension of text labels is stored as an ``int32`` index with the names in ``gbx:labels``; a forecast lead is
      kept as it is (an integer in its unit, ``standard_name: forecast_period``). ``gbx:cube`` lists each dimension
      with its ``role`` and ``kind`` and, for members, scenarios and other labelled or numbered axes, its ``values``;
      with a lead dimension it gives ``lead`` (the leads as ISO 8601 durations and their period) and, with run times
      too, ``valid`` (the first and last valid time).
    - ``grid_crs``: the CRS of a grid whose store names none.
    - ``wrap_longitude``: put longitudes into -180..180. The default is ``True`` for a tile matrix set and ``False``
      for ``"native"``. A source that goes round the globe is a periodic grid: a global 0..360 source is rolled, and
      the cells at the edges are read with their neighbours from the other side (a window past an edge is read from
      the other end, as two runs of columns joined in order), so the dateline has no gap, in any resampling method,
      and the result does not depend on how the work is cut. A regional source east of 180 is shifted. A source that
      crosses 180 without covering the globe (170 to 200, the Pacific) is built on the whole circle on a tile matrix
      set, its own cells where it has them and the fill value where it has none, and chunks with nothing in them are
      not written; ``"native"`` refuses it, since its level would be 360 degrees wide and mostly empty. ``False``
      with a tile matrix set on a 0..360 source is refused, as is ``True`` for a projected grid (it has no
      longitudes); ``True`` with ``"native"`` makes level ``"0"`` the source rolled to -180..180.
    - ``shards``: ``None`` (computed, cut so a task fits its memory), ``False`` (one object per chunk) or a dict of
      dimension to shard size. ``codecs``: a Zarr v3 codec chain for each chunk.
    - ``access``, ``use_zarr_fill_value_as_mask``: as ``gbx_zarr_read``.
    - ``catalog_table`` (since 0.6.2): a Delta table, ``catalog.schema.table``, that lists the pyramids. It is created
      on first use and gets one row per ``create`` or ``append`` (the columns are ``_catalog.CATALOG_SCHEMA``: the
      name, path, build id, source and its version, extent in EPSG:4326, variables, dimensions, time range,
      ``labels`` and the descriptor). The row is added after the pyramid is whole (its root document, or an append's
      commit), so a build that fails or is killed adds none, and an append that adds no steps adds none (unless it
      is given labels that differ from the row's: one row then records them). A table of another schema is refused
      before anything is built.
    - ``name`` (since 0.6.2): the logical pyramid (default: the last segment of ``to``); builds at new paths with
      one name are its versions, and the newest is the one ``CURRENT_BUILD_SQL`` (importable from
      ``databricks.labs.gbx.zarr``) returns. It is
      recorded in the root ``gbx:cube`` as ``name``, with the build's ``build_id`` (an append keeps both).
    - ``labels`` (since 0.6.2): a dict of strings (tag to value) stored in the row, for the row filters of the
      table's governance. They are recorded in the root ``gbx:cube`` too, as advice: the catalog row governs, and
      the root is never read as the authority for a name or labels (anyone who can write to the Volume can edit
      it). An append that gives none carries those of the catalog's latest row you can see at the pyramid's path,
      when its build is the root's (``{}`` clears them); when the root's copy differs from the catalog's, or the
      root names a build that is not the path's current one, it is refused. The root's ``name`` and ``labels`` are
      rewritten only after a row has them, so a call that is refused, or whose row fails to write, leaves the root
      as it was; the one exception is a root with no ``build_id`` (0.6.1), which gets one, once. An append that can
      see no row for the pyramid (a create whose row was never written, a pyramid built with no ``catalog_table``,
      or a row a filter hides from you) must be given ``name`` and ``labels``. A stale root given both is listed
      under a new ``build_id`` (its own is not verified), with a ``create`` row of its own. A row hidden from you by
      a row filter cannot be seen through it, so a root that copies a visible older build's id and labels passes
      while the newer row is hidden; explicit ``labels=`` is the answer. It needs ``catalog_table``.
    - Clock skew at a reused path: a create does not order its row against the rows already at its path, so when
      a path is emptied and built again from a machine whose clock is behind the last row of the build before, the
      new build's row sorts first, and its next append is refused as a stale root although nothing was edited. Pass
      ``name=`` and ``labels=`` on that append (it is then listed under a new ``build_id``, after the older rows),
      or build at a new path; and keep the clocks of the machines that build to one path in sync.

    Returns a dict with ``path``, ``mode``, ``tms``, ``levels`` (level name to ``[rows, columns]``),
    ``steps_written``, ``objects``, ``bytes``, ``source``, ``source_version`` (``None`` for a path) and
    ``catalog_row``: the row dict that was added to ``catalog_table``, else ``None``.

    Refuses, each with a ``Fix:``: a ``mode`` that is not ``create`` or ``append``; a ``to`` that is not empty (a
    create), or that holds no GeoBrix pyramid (an append); a setting an append changes, or ``retain`` with it; a
    source that is not the pyramid's, or whose grid is not the one it was built on; ``ZarrStoreDrift`` (above);
    an unknown ``tms``, or ``min_zoom``/``max_zoom``/``levels`` for the other kind; ``max_zoom`` finer than the
    data; variables on different grids or CRS; a grid with no regular cells or no CRS; a ``resampling`` that is
    unknown or that a categorical variable cannot take; a ``catalog_table`` that exists with another schema;
    ``labels`` that is not a dict of strings, or given with no ``catalog_table``; a ``name`` that is not the
    pyramid's own on an append; ``time`` or ``retain`` with no time dimension;
    ``wrap_longitude=False`` for a tile matrix set on longitudes past 180; ``wrap_longitude=True`` for a projected
    grid; longitudes that cross 180 without covering the globe on ``"native"``, or that pass 360; a lead
    dimension with no CF duration units.

    A build writes files, so it runs in a notebook or a job and not in a SQL warehouse. The warehouse reads tables:
    ``catalog_table`` is a plain Delta table, so warehouse queries, dashboards and Genie read it, table grants and
    governed tags apply to it, and an ABAC row filter over ``labels`` (with a mapping table of principal to
    entitlement) gates its rows. The descriptor, with its roles and values, reaches SQL in the ``descriptor`` and
    ``dims`` columns. The files keep Volume privileges, so the layout that matches an entitlement is one Volume per
    tier. The current build of each name::

        SELECT * FROM <catalog_table>
        QUALIFY row_number() OVER (PARTITION BY name ORDER BY built_at DESC, time_steps DESC, path DESC) = 1

    Everything that can fail (the source kind, the user, the bounds, the table and its schema) is settled before the
    first object is written. The row comes after the documents (an append: its commit), so what remains after the
    root document is the clock, the counts and the insert. A driver killed in that window leaves a whole pyramid
    that the catalog does not list: the next ``mode="append"`` with the same ``catalog_table``, ``name`` and ``labels``
    (it may add no steps, and it adds the row before it refuses a pyramid with no time axis or a drifted source) adds
    the missing row, made from the root's facts and the name and labels you give, before its own, and a create at
    that path is refused with that way named. The catalog is keyed on the build and the path, so a copied directory
    gets a row of its own. A row that fails while the driver lives is a ``ZarrError`` that says so, and nothing is rolled
    back. A row's ``built_at`` is at least a microsecond after the build's previous one, whatever the clock says.
    """
    if mode not in _MODES:
        raise ValueError(
            f"mode {mode!r} is not a pyramid mode. Fix: pass mode='create' or mode='append'."
        )
    _catalog.check_labels(labels)
    _catalog.check_name(name)
    if labels is not None and catalog_table is None:
        raise ValueError(
            "labels are stored in the catalog's rows, and there is no catalog_table. "
            "Fix: pass catalog_table='catalog.schema.zarr_pyramids', or leave labels out."
        )
    if mode == "append":
        return _append(
            spark,
            source,
            to,
            source_type=source_type,
            version_as_of=version_as_of,
            timestamp_as_of=timestamp_as_of,
            access=access,
            time=time,
            given=dict(
                tms=tms,
                variables=variables,
                sel=sel,
                resampling=resampling,
                roles=roles,
                min_zoom=min_zoom,
                max_zoom=max_zoom,
                levels=levels,
                grid_crs=grid_crs,
                wrap_longitude=wrap_longitude,
                flag=use_zarr_fill_value_as_mask,
                shards=shards,
                codecs=codecs,
                retain=retain,
            ),
            catalog_table=catalog_table,
            name=name,
            labels=labels,
        )
    if catalog_table is not None:
        _catalog.check_table(
            spark, catalog_table
        )  # refused before anything is read or written
    tms = "WebMercatorQuad" if tms is None else tms
    min_zoom = 0 if min_zoom is None else min_zoom
    from databricks.labs.gbx.zarr._register import _local_root
    from databricks.labs.gbx.zarr._write_plain import discard, write_documents

    root = _local_root(to)
    try:
        _check_empty(root)
    except ZarrError as exc:
        way = _way_back(spark, catalog_table, to, root)
        if way is None:
            raise
        raise ZarrError(exc.message, fix=f"{exc.fix}; {way}") from exc
    plan = plan_pyramid(
        spark,
        source,
        source_type=source_type,
        variables=variables,
        sel=sel,
        time=time,
        retain=retain,
        tms=tms,
        min_zoom=min_zoom,
        max_zoom=max_zoom,
        levels=levels,
        resampling=resampling,
        roles=roles,
        grid_crs=grid_crs,
        wrap_longitude=wrap_longitude,
        version_as_of=version_as_of,
        timestamp_as_of=timestamp_as_of,
        access=access,
        use_zarr_fill_value_as_mask=use_zarr_fill_value_as_mask,
    )
    budget = _read._budget_bytes()
    arrays = _arrays(plan, shards, codecs, budget, _read._task_slots(spark))
    coordinates = _coordinate_arrays(plan)
    source_info = _source_info(spark, source, plan.src, version_as_of)
    build = _build_record(sel, grid_crs, wrap_longitude, use_zarr_fill_value_as_mask)
    identity = _identity(None, to, name, labels)
    early = None
    if catalog_table is not None:
        # the table is made or refused, and the whole row but its clock, counts and descriptor text is made, before
        # the first object: a build never ends at a table it cannot write, or at a row it cannot make
        _catalog.ensure_table(spark, catalog_table)
        early = _early_row(
            spark,
            plan,
            root=root,
            source=source,
            identity=identity,
            mode=mode,
            descriptor=cube_descriptor(
                plan,
                mode=mode,
                source_info=source_info,
                build_id=identity[0],
                name=identity[1],
                labels=identity[2],
            ),
        )
    existed = os.path.isdir(root)
    written = [a.name for a in arrays.values()] + list(coordinates)
    written += [lv.name for lv in plan.levels]
    write_id = uuid.uuid4().hex
    try:
        from databricks.labs.gbx.zarr._export import _write_documents

        # the array documents first: a task of a coarser level opens the finer level through its own
        _write_documents(
            root,
            {
                f"{a.name}/zarr.json": json.dumps(a.meta.doc).encode()
                for a in arrays.values()
            },
            write_id,
        )
        objects, size = _run_levels(spark, plan, _build_of(plan, arrays, root, budget))
        _write_coordinates(root, coordinates)
        docs = _documents_of(
            plan, arrays, coordinates, source_info, mode, build, identity
        )
        write_documents(root, docs, write_id)
    except BaseException:
        discard(root, written, remove_root=not existed)
        raise
    result = {
        "path": root,
        "mode": mode,
        "tms": plan.tms,
        "levels": {lv.name: list(lv.shape) for lv in plan.levels},
        "steps_written": len(plan.steps),
        "objects": objects,
        "bytes": size,
        "source": source,
        "source_version": source_info["version"],
        "catalog_row": None,
    }
    if catalog_table is not None:
        # the root is down, the last of the writes: the pyramid is whole, and only now does the catalog list it
        result["catalog_row"] = _row_after(
            spark,
            catalog_table,
            early,
            objects=objects,
            size=size,
            descriptor=json.loads(docs["zarr.json"])["attributes"]["gbx:cube"],
            previous=None,
            root=root,
        )
    return result
