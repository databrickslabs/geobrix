"""Geometry subdivision kernel for ``gbx_st_subdivide`` (PostGIS ST_Subdivide contract).

Splits a geometry into parts of at most ``max_vertices`` vertices by halving its bounding
box across the longer side and clipping both halves, level by level. Spark-free: shapely
in, shapely out. The batch form takes one level of every pending part at a time, so the
vertex counts, bounds, validity, area and length checks are array calls; only the
rectangle clip itself is one scalar call per part (``shapely.clip_by_rect`` takes one box).

Parts come back in a deterministic order: by input unit, then depth-first with the low
half before the high half. Every part keeps the input SRID. Nothing is reprojected.
"""

import math
from typing import Optional, Sequence

import numpy as np
import shapely
from shapely import clip_by_rect  # module attribute on purpose: tests patch it
from shapely.geometry.base import BaseGeometry

MIN_VERTICES = 5
DEFAULT_MAX_VERTICES = 256
MAX_DEPTH = 50

_COLLECTION = 7  # shapely type id of GeometryCollection


def check_args(max_vertices, grid_size) -> tuple:
    """Validate the arguments; NULL ``max_vertices`` is the default, NULL ``grid_size`` is none."""
    if max_vertices is None:
        mv = DEFAULT_MAX_VERTICES
    else:
        try:
            f = float(max_vertices)
        except (TypeError, ValueError):
            f = math.nan
        if (
            isinstance(max_vertices, bool)
            or not math.isfinite(f)
            or f != int(f)
            or f < MIN_VERTICES
        ):
            raise ValueError(
                f"gbx_st_subdivide: max_vertices must be a whole number of {MIN_VERTICES} or more; "
                f"got {max_vertices!r}. Fix: pass max_vertices >= {MIN_VERTICES} "
                f"(NULL uses {DEFAULT_MAX_VERTICES})."
            )
        mv = int(f)
    if grid_size is None:
        return mv, None
    try:
        gs = float(grid_size)
    except (TypeError, ValueError):
        gs = math.nan
    if not math.isfinite(gs) or gs < 0.0:
        raise ValueError(
            f"gbx_st_subdivide: grid_size must be a finite number, 0 or more; got {grid_size!r}. "
            "Fix: pass a grid size >= 0, or NULL for no snapping."
        )
    return mv, gs


def _simple_parts(g, dim: int) -> list:
    """The non-empty single-type members of ``g`` (flattened through every collection) of dimension ``dim``."""
    out = []
    stack = [g]
    while stack:
        cur = stack.pop()
        if cur is None or cur.is_empty:
            continue
        tid = shapely.get_type_id(cur)
        if tid in (_COLLECTION, 4, 5, 6):  # collection or multi-geometry
            stack.extend(reversed(list(shapely.get_parts(cur))))
        elif shapely.get_dimensions(cur) == dim:
            out.append(cur)
    return out


def _keep_dim(g, dim: int):
    """``g`` reduced to its members of dimension ``dim`` (None when none are left).

    A plain geometry of the right dimension, and a multi-geometry of it, pass through as
    they are; only a geometry collection (or a result of the wrong dimension) is rebuilt.
    """
    if g is None or g.is_empty:
        return None
    if shapely.get_type_id(g) != _COLLECTION and shapely.get_dimensions(g) == dim:
        return g
    members = _simple_parts(g, dim)
    if not members:
        return None
    if len(members) == 1:
        return members[0]
    build = (shapely.multipoints, shapely.multilinestrings, shapely.multipolygons)[dim]
    return build(members)


def _expand_collections(rows, geoms):
    """One entry per non-collection member, in input order (nested collections flattened)."""
    tids = shapely.get_type_id(geoms)
    if not (tids == _COLLECTION).any():
        return rows, geoms
    out_rows, out_geoms = [], []
    for r, g, t in zip(rows, geoms, tids):
        if t != _COLLECTION:
            out_rows.append(r)
            out_geoms.append(g)
            continue
        stack = list(reversed(list(shapely.get_parts(g))))
        while stack:
            cur = stack.pop()
            if shapely.get_type_id(cur) == _COLLECTION:
                stack.extend(reversed(list(shapely.get_parts(cur))))
            else:
                out_rows.append(r)
                out_geoms.append(cur)
    arr = np.empty(len(out_geoms), dtype=object)
    arr[:] = out_geoms
    return np.asarray(out_rows, dtype=np.int64), arr


def _pivots(cur, todo, split_x, lo, hi, centre):
    """The cut position for each part in ``todo``: the median of its vertex coordinates on the cut axis.

    Only coordinates strictly inside ``(lo, hi)`` count; a part with none is cut at ``centre``. A cut through a
    vertex halves the vertex count of a part, and it always makes progress: a cut at the box centre can leave a
    part (a rectangle with one corner chopped) the same shape at half the size, for as many levels as there are.
    """
    xy, idx = shapely.get_coordinates(cur[todo], return_index=True)
    sx = split_x[todo]
    val = np.where(sx[idx], xy[:, 0], xy[:, 1])
    inside = (val > lo[todo][idx]) & (val < hi[todo][idx])
    val, idx = val[inside], idx[inside]
    order = np.lexsort((val, idx))
    val, idx = val[order], idx[order]
    counts = np.bincount(idx, minlength=len(todo))
    starts = np.cumsum(counts) - counts
    out = centre[todo].copy()
    has = counts > 0
    out[has] = val[starts[has] + counts[has] // 2]
    return out


def _split_points(g, axis: int, mid: float):
    """A multi-point cut at ``mid`` on ``axis``: (low part, high part), each None when empty.

    ``clip_by_rect`` drops a point that lies exactly on the cut, so points are partitioned by coordinate.
    """
    xy = shapely.get_coordinates(g, include_z=bool(shapely.has_z(g)))
    low = xy[:, axis] < mid
    lo = shapely.multipoints(xy[low]) if low.any() else None
    hi = shapely.multipoints(xy[~low]) if (~low).any() else None
    return lo, hi


def _exact(parents, x0, y0, x1, y1):
    """Exact intersection of each parent with its box (array call; per item when GEOS refuses one)."""
    boxes = shapely.box(x0, y0, x1, y1)
    try:
        return shapely.intersection(parents, boxes)
    except shapely.errors.GEOSException:
        out = np.empty(len(parents), dtype=object)
        for i in range(len(parents)):
            try:
                out[i] = shapely.intersection(parents[i], boxes[i])
            except shapely.errors.GEOSException:
                out[i] = None  # the caller keeps the clip result
        return out


def _prepare(geoms, gs):
    """The starting units: (row index, geometry, SRID per row, units array) with collections flattened."""
    n_in = len(geoms)
    idx = [i for i, g in enumerate(geoms) if g is not None]
    srid_of_row = np.zeros(n_in, dtype=np.int64)
    if not idx:
        return np.empty(0, dtype=np.int64), np.empty(0, dtype=object), srid_of_row
    rows = np.asarray(idx, dtype=np.int64)
    arr = np.empty(len(idx), dtype=object)
    arr[:] = [geoms[i] for i in idx]
    srid_of_row[rows] = np.maximum(shapely.get_srid(arr), 0)
    if gs:
        arr = shapely.set_precision(arr, gs, mode="valid_output")
    rows, arr = _expand_collections(rows, arr)
    keep = ~shapely.is_empty(arr)
    return rows[keep], arr[keep], srid_of_row


def _cut(cur, dim, todo, split_x, mid, bounds):
    """Both halves of every part in ``todo``: (geometries, parent index, half bit, half box)."""
    xmin, ymin, xmax, ymax = bounds
    c_geom, c_parent, c_bit, c_box = [], [], [], []
    for k in todo:
        if split_x[k]:
            boxes = (
                (xmin[k], ymin[k], mid[k], ymax[k]),
                (mid[k], ymin[k], xmax[k], ymax[k]),
            )
        else:
            boxes = (
                (xmin[k], ymin[k], xmax[k], mid[k]),
                (xmin[k], mid[k], xmax[k], ymax[k]),
            )
        if dim[k] == 0:
            halves = _split_points(cur[k], 0 if split_x[k] else 1, mid[k])
        else:
            halves = tuple(clip_by_rect(cur[k], *bx) for bx in boxes)
        for bit in (0, 1):
            c_geom.append(halves[bit])
            c_parent.append(k)
            c_bit.append(bit)
            c_box.append(boxes[bit])
    cg = np.empty(len(c_geom), dtype=object)
    cg[:] = c_geom
    return (
        cg,
        np.asarray(c_parent, dtype=np.int64),
        np.asarray(c_bit, dtype=np.int64),
        np.asarray(c_box, dtype=float).reshape(-1, 4),
    )


def _repair(cur, dim, bounds, cg, cp, cbox, cdim):
    """Recompute, with the exact intersection, every clip that is invalid or does not add up.

    ``clip_by_rect`` is fast but possibly dirty: its result can be invalid, and it can be valid and
    wrong (a polygon edge lying on the box edge). The areas (lengths for lines) of the two halves
    must add up to the part's.
    """
    xmin, ymin, xmax, ymax = bounds
    present = np.array([g is not None for g in cg])
    redo = np.zeros(len(cg), dtype=bool)
    sel = present & (cdim == 2)
    if sel.any():
        redo[np.flatnonzero(sel)[~shapely.is_valid(cg[sel])]] = True
    measure = np.where(
        dim == 2, shapely.area(cur), np.where(dim == 1, shapely.length(cur), 0.0)
    )
    child_measure = np.zeros(len(cg))
    m2, m1 = np.flatnonzero(present & (cdim == 2)), np.flatnonzero(
        present & (cdim == 1)
    )
    child_measure[m2] = shapely.area(cg[m2])
    child_measure[m1] = shapely.length(cg[m1])
    got = np.bincount(cp, weights=child_measure, minlength=len(cur))
    scale = np.maximum(np.abs(xmin), np.abs(xmax)) + np.maximum(
        np.abs(ymin), np.abs(ymax)
    )
    tol = 1e-9 * measure + 1e-14 * scale * ((xmax - xmin) + (ymax - ymin))
    off = (dim > 0) & ((got < measure - tol) | ((dim == 2) & (got > measure + tol)))
    redo |= off[cp]
    if redo.any():
        r = np.flatnonzero(redo)
        fixed = _exact(cur[cp[r]], cbox[r, 0], cbox[r, 1], cbox[r, 2], cbox[r, 3])
        for j, f in zip(r, fixed):
            if f is not None:
                cg[j] = f
    return cg


def _survivors(cg, cdim, gs):
    """Indices of the children worth keeping: non-empty, of the input's dimension, with area / length."""
    present = np.array([g is not None for g in cg])
    if gs:  # the cut vertices are new: put them on the grid too
        snap = np.flatnonzero(present & (cdim > 0))
        cg[snap] = shapely.set_precision(cg[snap], gs, mode="valid_output")
    for j in np.flatnonzero(
        [g is not None and shapely.get_type_id(g) == _COLLECTION for g in cg]
    ):
        cg[j] = _keep_dim(cg[j], int(cdim[j]))
    ok = np.flatnonzero([g is not None and not g.is_empty for g in cg])
    ok = ok[shapely.get_dimensions(cg[ok]) == cdim[ok]]
    pos = ok[cdim[ok] == 2]
    lin = ok[cdim[ok] == 1]
    flat = np.concatenate(
        [pos[~(shapely.area(cg[pos]) > 0.0)], lin[~(shapely.length(cg[lin]) > 0.0)]]
    )
    return np.setdiff1d(ok, flat, assume_unique=True)


def _cut_positions(cur, nv, depth, split_x, lo, hi, mv, gs):
    """The cut position per part and which parts are finished (small enough, too deep, or cannot be halved)."""
    centre = lo + (hi - lo) / 2.0
    done = (nv <= mv) | (depth >= MAX_DEPTH)
    cand = np.flatnonzero(~done)
    mid = centre.copy()
    if len(cand):
        mid[cand] = _pivots(cur, cand, split_x, lo, hi, centre)
    if gs:
        mid = np.round(mid / gs) * gs
    done |= ~(
        (mid > lo) & (mid < hi)
    )  # a zero extent, NaN, or a box one grid step or ulp wide
    return mid, done


def subdivide_many(
    geoms: Sequence[Optional[BaseGeometry]],
    max_vertices=DEFAULT_MAX_VERTICES,
    grid_size=None,
) -> list:
    """Subdivide a batch: one list of parts per input geometry (``[]`` for None or empty)."""
    mv, gs = check_args(max_vertices, grid_size)
    result: list = [[] for _ in range(len(geoms))]
    rows, cur, srid_of_row = _prepare(geoms, gs)
    if not len(cur):
        return result
    unit = np.arange(
        len(cur), dtype=np.int64
    )  # input order of the units; sorts a row's parts by unit
    dim = shapely.get_dimensions(cur).astype(np.int64)
    bits = np.zeros(
        len(cur), dtype=np.int64
    )  # the halves taken so far, low = 0, high = 1
    depth = np.zeros(len(cur), dtype=np.int64)
    fin = []  # finished parts: (geometries, rows, units, order keys)

    def finish(m):
        fin.append((cur[m], rows[m], unit[m], bits[m] << (MAX_DEPTH - depth[m])))

    while len(cur):
        b = shapely.bounds(cur)
        bounds = (b[:, 0], b[:, 1], b[:, 2], b[:, 3])
        split_x = (b[:, 2] - b[:, 0]) >= (b[:, 3] - b[:, 1])
        lo, hi = np.where(split_x, b[:, 0], b[:, 1]), np.where(
            split_x, b[:, 2], b[:, 3]
        )
        mid, done = _cut_positions(
            cur, shapely.get_num_coordinates(cur), depth, split_x, lo, hi, mv, gs
        )
        if done.any():
            finish(done)
        todo = np.flatnonzero(~done)
        if not len(todo):
            break
        cg, cp, cbit, cbox = _cut(cur, dim, todo, split_x, mid, bounds)
        cdim = dim[cp]
        cg = _repair(cur, dim, bounds, cg, cp, cbox, cdim)
        ok = _survivors(cg, cdim, gs)
        # A part with no surviving child is emitted as it is: nothing is ever dropped.
        has_child = np.zeros(len(cur), dtype=bool)
        has_child[cp[ok]] = True
        orphan = np.zeros(len(cur), dtype=bool)
        orphan[todo] = ~has_child[todo]
        if orphan.any():
            finish(orphan)
        parent = cp[ok]
        rows, unit, dim = rows[parent], unit[parent], dim[parent]
        bits, depth = (bits[parent] << 1) | cbit[ok], depth[parent] + 1
        cur = cg[ok]

    all_geoms, all_rows, all_unit, all_key = (np.concatenate(c) for c in zip(*fin))
    order = np.lexsort((all_key, all_unit, all_rows))
    all_geoms, all_rows = all_geoms[order], all_rows[order]
    srid = srid_of_row[all_rows]
    if (srid > 0).any():
        all_geoms[srid > 0] = shapely.set_srid(all_geoms[srid > 0], srid[srid > 0])
    for r, g in zip(all_rows, all_geoms):
        result[r].append(g)
    return result


def subdivide(
    geom: Optional[BaseGeometry], max_vertices=DEFAULT_MAX_VERTICES, grid_size=None
) -> list:
    """The parts of one geometry (``[]`` for None or empty); see ``subdivide_many``."""
    return subdivide_many([geom], max_vertices, grid_size)[0]
