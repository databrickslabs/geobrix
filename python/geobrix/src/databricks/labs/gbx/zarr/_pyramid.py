"""The plan of a GeoZarr pyramid and the 2x reductions its coarser levels are made with (since 0.6.2).

``plan_pyramid`` runs once on the driver: it opens the source as a read does, chooses the variables on one grid,
resolves the selection, the roles, the time steps, the CRS and the levels, so a task only reads, warps, reduces and
writes. ``reduce2x`` is the one numpy kernel that makes a coarser level from the finer one.
"""

from __future__ import annotations

import datetime as dt
import inspect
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
        return _mode2x(block, fill)
    if method not in RESAMPLING:
        raise ValueError(
            f"resampling {method!r} has no 2x reduction. Fix: use one of {', '.join(RESAMPLING)}."
        )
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
    if (
        want.kind in "iu"
    ):  # nearest, min, max of an integer block keep its dtype and its fill
        return np.where(np.isnan(out), 0 if fill is None else fill, out).astype(want)
    return out.astype(want)


def _mode2x(block: np.ndarray, fill) -> np.ndarray:
    """Mode of each 2x2 parent, ties to the lowest value; a missing child (``fill``, NaN, or padding past an odd
    edge) never wins, and a parent with none is ``fill``."""  # RUST-REVISIT
    gone = _missing(block, fill)
    fill_out = fill if fill is not None else (np.nan if block.dtype.kind == "f" else 0)
    q = _quads(
        _pad_even(block, 0)
    )  # the padding is marked missing below, so its value never counts
    bad = _quads(
        _pad_even(gone if gone is not None else np.zeros(block.shape, bool), True)
    )
    order = np.argsort(
        q, axis=-1, kind="stable"
    )  # ascending, so the first maximum is the lowest value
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


@dataclass
class PyramidPlan:
    """What a pyramid build decides once, on the driver.

    ``dims`` are the dimensions of every variable in the pyramid: the source's non-spatial dimensions in source
    order, then the two spatial ones (``dims[-2:]`` is ``(y, x)``). ``positions[d]`` is the source index of each
    cell the plan keeps along ``d``, in plan order: ascending time for the time-role dimension, and for the two
    spatial dimensions north to south and west to east, so an array stored south to north lists its rows
    backwards (the build reads them in that order and never flips). ``steps`` are the kept time values (aware UTC
    datetimes, ascending; empty with no time-role dimension), one per ``positions[time_dim]``. ``src_transform``
    is the geotransform ``(a, b, c, d, e, f)`` of the selected source cells, ``src_shape`` their ``(rows, columns)``.
    ``dtypes`` are the dtype each level of each variable has (``level_dtype``), and ``access`` is what the tasks
    read the source with.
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
) -> PyramidPlan:
    """The ``PyramidPlan`` of ``source``: everything a pyramid build decides on the driver, in this order.

    The source is opened as ``gbx_zarr_read`` opens it (a multiscale store at its finest level), the variables
    must share one grid, the grid must be regular, and the CRS is the store's ``grid_mapping`` or ``grid_crs``.
    ``sel`` selects labels along any dimension but ``time`` when ``time=`` is given; ``time`` and ``retain`` pick
    the steps of the time-role dimension through ``tiles._time``. ``tms="native"`` takes ``levels`` and a tile
    matrix set takes ``min_zoom`` and ``max_zoom``. Every refusal ends with ``Fix:``.
    """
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
    names = _read._choose_variables(variables, src, level=chosen)
    arrays = src.arrays
    dim_coords = {
        v: tuple(_read._coordinate_of(d, v, src) for d in arrays[v].dims) for v in names
    }
    first = names[0]
    for v in names[1:]:
        if (arrays[v].dims, arrays[v].shape, dim_coords[v]) != (
            arrays[first].dims,
            arrays[first].shape,
            dim_coords[first],
        ):
            shown = "; ".join(f"{n}{arrays[n].dims}={arrays[n].shape}" for n in names)
            raise ZarrGridMismatch(
                f"a pyramid needs its variables on the same grid, but they differ: {shown}",
                fix="pass variables= on one grid",
            )

    # 3. the spatial dimensions, the regular grid and the CRS
    meta = arrays[first]
    coord_attrs = {
        d: arrays[c].attrs for d, c in zip(meta.dims, dim_coords[first]) if c in arrays
    }
    yi, xi = _tiles._spatial_dims(meta, coord_attrs)
    ydim, xdim = meta.dims[yi], meta.dims[xi]
    src_crs = _crs_of(src, meta, dim_coords[first], grid_crs)
    for v in names[1:]:
        other = _crs_of(src, arrays[v], dim_coords[v], grid_crs)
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
    _, _, coords, axes = _read._resolve_axes(src, names, sel, {}, True, None)
    axis_of = dict(zip(dims_all, axes[first]))
    nonspatial = tuple(d for d in dims_all if d not in (ydim, xdim))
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

    spans = {}
    for d, ci in ((ydim, by_dim[ydim]), (xdim, by_dim[xdim])):
        if ci is None or ci not in coords:
            raise ZarrUnsupported(
                f"dimension {d!r} of array {meta.name!r} has no coordinate array that GeoBrix can read, "
                "so its cells have no position",
                fix='add a coordinate array for it, or use output="blocks"',
            )
        ranges = axis_of[d].ranges
        if not ranges:
            raise ValueError(
                f"the selection leaves no cells along {d!r}. Fix: widen sel, or select labels the store has."
            )
        if len(ranges) > 1:
            raise ZarrUnsupported(
                f"the selection of {d!r} crosses the seam of the axis, so it is two ranges",
                fix="select one range, or pass wrap_longitude to build across the seam",
            )
        spans[d] = ranges[0]
    cy, cx = np.asarray(coords[by_dim[ydim]]), np.asarray(coords[by_dim[xdim]])
    (ya, yb), (xa, xb) = spans[ydim], spans[xdim]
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
    src_transform = (
        xstep,
        0.0,
        float(cx[xa:xb].min()) - xstep / 2.0,
        0.0,
        -ystep,
        float(cy[ya:yb].max()) + ystep / 2.0,
    )
    src_shape = (yb - ya, xb - xa)
    # north to south, west to east: an axis stored the other way lists its cells backwards
    north_down = bool(cy[ya] >= cy[yb - 1])
    west_east = bool(cx[xa] <= cx[xb - 1])
    ypos, xpos = np.arange(ya, yb, dtype=np.int64), np.arange(xa, xb, dtype=np.int64)
    positions[ydim] = ypos if north_down else ypos[::-1].copy()
    positions[xdim] = xpos if west_east else xpos[::-1].copy()

    # 6. the levels
    if tms == "native":
        lvls = native_levels(src_crs, src_transform, src_shape, levels=levels)
    else:
        lvls = tile_levels(
            tms, src_crs, src_transform, src_shape, min_zoom=min_zoom, max_zoom=max_zoom
        )

    # 7. the longitude wrap (the checks for a 0..360 grid come with the wrap itself)
    wrap = (tms != "native") if wrap_longitude is None else bool(wrap_longitude)

    # 8. resampling and dtypes
    how = resampling_for(names, arrays, resampling)
    dtypes = {
        v: level_dtype(_tiles._decoded_dtype(arrays[v], True, None), how[v]).name
        for v in names
    }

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
        dtypes=dtypes,
        access=reach,
    )
