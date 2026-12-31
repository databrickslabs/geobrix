"""The plan of a GeoZarr pyramid and the 2x reductions its coarser levels are made with (since 0.6.2).

``plan_pyramid`` runs once on the driver: it opens the source as a read does, chooses the variables on one grid,
resolves the selection, the roles, the time steps, the CRS and the levels, so a task only reads, warps, reduces and
writes. ``reduce2x`` is the one numpy kernel that makes a coarser level from the finer one.
"""

from __future__ import annotations

import datetime as dt
import inspect
import math
from dataclasses import dataclass, field
from typing import Any

import numpy as np

from databricks.labs.gbx.tiles import _time
from databricks.labs.gbx.zarr import _meta, _read
from databricks.labs.gbx.zarr._tms import TMS_IDS, Level, native_levels, tile_levels
from databricks.labs.gbx.zarr.errors import ZarrGridMismatch, ZarrUnsupported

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

_KEEP = (
    "nearest",
    "mode",
    "min",
    "max",
)  # an integer variable's levels keep its dtype and fill
_PACKING = (
    "scale_factor",
    "add_offset",
    "_Unsigned",
    "dtype",
)  # CF decoding that changes the values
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
    ``positions[d]`` is the source index of each cell the plan keeps along ``d``, in plan order: ascending time for
    the time-role dimension, and for the two spatial dimensions north to south and west to east, so an array stored
    south to north lists its rows backwards (the build reads them in that order and flips the block). ``steps`` are the
    kept time values (aware UTC datetimes, ascending; empty with no time-role dimension), one per
    ``positions[time_dim]``. ``src_transform`` is the geotransform ``(a, b, c, d, e, f)`` of the selected source
    cells, ``src_shape`` their ``(rows, columns)``.
    ``dtypes``, ``fills``, ``missing`` and ``stored`` are the ``level_rules`` of each variable, ``attrs`` the source
    attributes its levels keep, ``kinds`` and ``labels`` describe each non-spatial dimension for the descriptor,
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


def _source_grid(meta, ydim, xdim, axis_of, by_dim, coords):
    """``(src_transform, src_shape, ypos, xpos)`` of the selected cells of a regular grid: the rasterio
    geotransform, the shape, and the source index of each row (north to south) and column (west to east).
    """
    from databricks.labs.gbx.zarr import _tiles

    ya, yb = _spatial_range(axis_of[ydim], ydim, by_dim[ydim], coords)
    xa, xb = _spatial_range(axis_of[xdim], xdim, by_dim[xdim], coords)
    cy, cx = np.asarray(coords[by_dim[ydim]]), np.asarray(coords[by_dim[xdim]])
    ylo, yhi = _tiles._selected_span(axis_of[ydim], cy.shape[0])
    xlo, xhi = _tiles._selected_span(axis_of[xdim], cx.shape[0])
    grid = _tiles.affine_of(cy[ylo:yhi], cx[xlo:xhi])
    if grid is None:
        raise ZarrUnsupported(
            f"the {ydim!r} and {xdim!r} coordinates of array {meta.name!r} are not a regular grid over the "
            "selected cells (a constant step along each, at least two labels)",
            fix='regrid the source to a regular grid first, or read it with output="blocks"',
        )
    xstep, ystep = grid[1], -grid[5]
    transform = (
        xstep,
        0.0,
        float(cx[xa:xb].min()) - xstep / 2.0,
        0.0,
        -ystep,
        float(cy[ya:yb].max()) + ystep / 2.0,
    )
    # north to south, west to east: an axis stored the other way lists its cells backwards
    ypos, xpos = np.arange(ya, yb, dtype=np.int64), np.arange(xa, xb, dtype=np.int64)
    if not cy[ya] >= cy[yb - 1]:
        ypos = ypos[::-1].copy()
    if not cx[xa] <= cx[xb - 1]:
        xpos = xpos[::-1].copy()
    return transform, (yb - ya, xb - xa), ypos, xpos


def _describe_dims(nonspatial, role_of, by_dim, coords, positions):
    """``(kinds, labels)`` of the non-spatial dimensions, for the descriptor."""
    kinds, labels = {}, {}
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
    return kinds, labels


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
    src_transform, src_shape, ypos, xpos = _source_grid(
        meta, ydim, xdim, axis_of, by_dim, coords
    )
    positions[ydim], positions[xdim] = ypos, xpos

    # 6. the levels
    if tms == "native":
        lvls = native_levels(src_crs, src_transform, src_shape, levels=levels)
    else:
        lvls = tile_levels(
            tms, src_crs, src_transform, src_shape, min_zoom=min_zoom, max_zoom=max_zoom
        )

    # 7. the longitude wrap (the checks for a 0..360 grid come with the wrap itself)
    wrap = (tms != "native") if wrap_longitude is None else bool(wrap_longitude)

    # 8. resampling, and each variable's dtype and fill
    how = resampling_for(names, {v: arrays[path_of[v]] for v in names}, resampling)
    rules = {v: level_rules(arrays[path_of[v]], how[v], flag) for v in names}

    # 9. what the descriptor says of each non-spatial dimension
    kinds, labels = _describe_dims(nonspatial, role_of, by_dim, coords, positions)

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
        coord_paths={d: by_dim[d] for d in nonspatial},
        flag=flag,
    )
