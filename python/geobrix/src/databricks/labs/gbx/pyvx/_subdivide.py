"""Geometry subdivision kernel for ``gbx_st_subdivide`` (PostGIS ST_Subdivide contract).

Splits a geometry into parts of at most ``max_vertices`` vertices. Each level cuts every part over
the limit in two with a GEOS rectangle clip, at the median vertex coordinate of the box side that has
vertices strictly inside it (the longer side when both do). Spark-free: shapely in, shapely out. The
batch form takes one level of every pending part at a time, so the vertex counts, bounds, validity,
area and length checks are array calls; only the rectangle clip itself is one scalar call per part
(``shapely.clip_by_rect`` takes one box).

A part that no cut shrinks (neither axis, at either middle vertex) is emitted as it is, as is one at
depth ``MAX_DEPTH``; a row never yields more than ``part_cap`` parts. Such parts may exceed
``max_vertices``. A line lying on a cut belongs to the high half only.

Parts come back in a deterministic order: by input unit, then depth-first with the low half before
the high half. Every part keeps the input SRID. Nothing is reprojected. Z is kept: GEOS carries it
through the clip, the exact intersection and the grid snap, interpolating it at the cut vertices.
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
STALL_RATIO = 0.9  # a cut leaving a child over the limit with more than this share of its parent's vertices made no progress
PART_CAP_FACTOR = 16
PART_CAP_FLOOR = 64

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


def _survivors(cg, cdim, gs):
    """Indices of the children worth keeping: non-empty, of the input's dimension, with area / length."""
    present = np.array([g is not None for g in cg], dtype=bool)
    if gs:  # the cut vertices are new: put them on the grid too
        snap = np.flatnonzero(present & (cdim > 0))
        cg[snap] = shapely.set_precision(cg[snap], gs, mode="valid_output")
    for j in np.flatnonzero(
        [g is not None and shapely.get_type_id(g) == _COLLECTION for g in cg]
    ):
        cg[j] = _keep_dim(cg[j], int(cdim[j]))
    ok = np.flatnonzero(
        np.array([g is not None and not g.is_empty for g in cg], dtype=bool)
    )
    ok = ok[shapely.get_dimensions(cg[ok]) == cdim[ok]]
    pos = ok[cdim[ok] == 2]
    lin = ok[cdim[ok] == 1]
    flat = np.concatenate(
        [pos[~(shapely.area(cg[pos]) > 0.0)], lin[~(shapely.length(cg[lin]) > 0.0)]]
    )
    return np.setdiff1d(ok, flat, assume_unique=True)


def part_cap(vertices, max_vertices):
    """The most parts one input row may produce: ``PART_CAP_FLOOR + PART_CAP_FACTOR * ceil(vertices / max_vertices)``.

    A balanced split needs about ``vertices / max_vertices`` parts (up to about 5x that at the smallest
    limit, where every cut adds vertices). The cap is a guard against a shape the cuts cannot separate;
    a row that reaches it keeps its pending parts as they are, which may exceed ``max_vertices``.
    """
    return PART_CAP_FLOOR + PART_CAP_FACTOR * np.ceil(
        np.asarray(vertices, dtype=float) / max_vertices
    ).astype(np.int64)


def _choose_axis(sub, sb):
    """True where a part is cut across x, false across y.

    The longer side of the bounding box, unless no vertex lies strictly inside it (``lo < v < hi``) while
    the other side has some: a cut that separates no vertices cannot shrink a part (a zigzag whose
    vertices sit on the box edges is cut across the axis they are spread along instead).
    """
    xy, idx = shapely.get_coordinates(sub, return_index=True)
    n = len(sub)
    inside_x = (xy[:, 0] > sb[idx, 0]) & (xy[:, 0] < sb[idx, 2])
    inside_y = (xy[:, 1] > sb[idx, 1]) & (xy[:, 1] < sb[idx, 3])
    cnt_x = np.bincount(idx[inside_x], minlength=n)
    cnt_y = np.bincount(idx[inside_y], minlength=n)
    longer_x = (sb[:, 2] - sb[:, 0]) >= (sb[:, 3] - sb[:, 1])
    has_long = np.where(longer_x, cnt_x, cnt_y) > 0
    has_other = np.where(longer_x, cnt_y, cnt_x) > 0
    return longer_x ^ (~has_long & has_other)


def _pivots(sub, sb, split_x, gs, lower=False):
    """The cut position per part (median of its vertex coordinates on the cut axis) and whether it can be halved.

    Only coordinates strictly inside ``(lo, hi)`` count; a part with none is cut at the box centre. A cut
    through a vertex halves the vertex count of a part, and it always makes progress: a cut at the box
    centre can leave a part (a rectangle with one corner chopped) the same shape at half the size, for as
    many levels as there are. With two middle values the upper one is taken, the lower one when ``lower``. With a
    grid the position is rounded to it.
    """
    n = len(sub)
    lo = np.where(split_x, sb[:, 0], sb[:, 1])
    hi = np.where(split_x, sb[:, 2], sb[:, 3])
    xy, idx = shapely.get_coordinates(sub, return_index=True)
    val = np.where(split_x[idx], xy[:, 0], xy[:, 1])
    inside = (val > lo[idx]) & (val < hi[idx])
    val, idx = val[inside], idx[inside]
    order = np.lexsort((val, idx))
    val, idx = val[order], idx[order]
    counts = np.bincount(idx, minlength=n)
    starts = np.cumsum(counts) - counts
    mid = lo + (hi - lo) / 2.0
    has = counts > 0
    mid[has] = val[starts[has] + (counts[has] - 1 if lower else counts[has]) // 2]
    if gs:
        mid = np.round(mid / gs) * gs
    return mid, (mid > lo) & (
        mid < hi
    )  # false for a zero extent, NaN, or a box one grid step or ulp wide


def _cut(parts, dim, split_x, mid, sb):
    """Both halves of every part: (geometries, parent index, half bit, half box)."""
    c_geom, c_parent, c_bit, c_box = [], [], [], []
    for k in range(len(parts)):
        x0, y0, x1, y1 = sb[k]
        if split_x[k]:
            boxes = ((x0, y0, mid[k], y1), (mid[k], y0, x1, y1))
        else:
            boxes = ((x0, y0, x1, mid[k]), (x0, mid[k], x1, y1))
        if dim[k] == 0:
            halves = _split_points(parts[k], 0 if split_x[k] else 1, mid[k])
        else:
            halves = tuple(clip_by_rect(parts[k], *bx) for bx in boxes)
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


def _cut_edges(cbox, split_x):
    """The cut line of each low half box (its high edge across the cut axis) as a line geometry."""
    x0, y0, x1, y1 = cbox.T
    ax = np.where(split_x, x1, x0)
    ay = np.where(split_x, y0, y1)
    return shapely.linestrings(
        np.stack([np.stack([ax, ay], axis=1), np.stack([x1, y1], axis=1)], axis=1)
    )


def _repair(parts, dim, sb, cg, cp, cbit, cbox, split_x):
    """Recompute, with the exact intersection, every clip that is invalid or does not add up.

    ``clip_by_rect`` is fast but possibly dirty: its result can be invalid, and it can be valid and
    wrong (a polygon edge lying on the box edge), and it drops a line lying on the cut from both halves.
    The areas (lengths for lines) of the two halves must add up to the part's. A line lying on the cut
    belongs to the high half only: it is taken off the low half, so the parts never overlap on it.
    """
    cdim = dim[cp]
    present = np.array([g is not None for g in cg], dtype=bool)
    redo = np.zeros(len(cg), dtype=bool)
    sel = present & (cdim == 2)
    if sel.any():
        redo[np.flatnonzero(sel)[~shapely.is_valid(cg[sel])]] = True
    measure = np.where(
        dim == 2, shapely.area(parts), np.where(dim == 1, shapely.length(parts), 0.0)
    )
    child_measure = np.zeros(len(cg))
    m2, m1 = np.flatnonzero(present & (cdim == 2)), np.flatnonzero(
        present & (cdim == 1)
    )
    child_measure[m2] = shapely.area(cg[m2])
    child_measure[m1] = shapely.length(cg[m1])
    got = np.bincount(cp, weights=child_measure, minlength=len(parts))
    xmin, ymin, xmax, ymax = sb.T
    scale = np.maximum(np.abs(xmin), np.abs(xmax)) + np.maximum(
        np.abs(ymin), np.abs(ymax)
    )
    tol = 1e-9 * measure + 1e-14 * scale * ((xmax - xmin) + (ymax - ymin))
    off = (dim > 0) & ((got < measure - tol) | (got > measure + tol))
    redo |= off[cp]
    if redo.any():
        r = np.flatnonzero(redo)
        fixed = _exact(parts[cp[r]], cbox[r, 0], cbox[r, 1], cbox[r, 2], cbox[r, 3])
        for j, f in zip(r, fixed):
            if f is not None:
                cg[j] = f
        low_lines = r[(cdim[r] == 1) & (cbit[r] == 0)]
        low_lines = low_lines[
            [cg[j] is not None and not cg[j].is_empty for j in low_lines]
        ]
        if len(low_lines):
            edges = _cut_edges(cbox[low_lines], split_x[cp[low_lines]])
            cg[low_lines] = shapely.difference(cg[low_lines], edges)
        # The overlay returns a line cut into one piece per segment: join them back, or the vertex counts double.
        lines = r[cdim[r] == 1]
        lines = lines[
            [cg[j] is not None and shapely.get_type_id(cg[j]) in (1, 5) for j in lines]
        ]
        if len(lines):
            cg[lines] = shapely.line_merge(cg[lines], directed=True)
    return cg


def _trial(parts, dim, sb, split_x, mv, gs, lower=False):
    """Cut every part across the given axis: (children, parent index, half bit, stalled per part).

    A part is stalled when it cannot be halved there, loses all its children, or leaves a child over the
    limit that kept most of its vertices (a cut that separates nothing).
    """
    mid, halvable = _pivots(parts, sb, split_x, gs, lower)
    use = np.flatnonzero(halvable)
    cg, cp, cbit, cbox = _cut(parts[use], dim[use], split_x[use], mid[use], sb[use])
    cp = use[cp]
    cg = _repair(parts, dim, sb, cg, cp, cbit, cbox, split_x)
    ok = _survivors(cg, dim[cp], gs)
    cg, cp, cbit = cg[ok], cp[ok], cbit[ok]
    worst = np.zeros(len(parts), dtype=np.int64)
    np.maximum.at(worst, cp, shapely.get_num_coordinates(cg))
    has_child = np.zeros(len(parts), dtype=bool)
    has_child[cp] = True
    nv = shapely.get_num_coordinates(parts)
    stalled = ~halvable | ~has_child | ((worst > mv) & (worst > STALL_RATIO * nv))
    return cg, cp, cbit, stalled


def _halve(parts, dim, mv, gs):
    """The next level of every part over the limit: (children, parent index, half bit, parts given up on).

    Tries the axis ``_choose_axis`` picks. A stalled part is tried again in turn across the other axis,
    then both axes at the lower middle vertex; one that stalls on all four is given up on (emitted as it
    is, which may exceed the limit).
    """
    sb = shapely.bounds(parts)
    split_x = _choose_axis(parts, sb)
    cg, cp, cbit, stalled = _trial(parts, dim, sb, split_x, mv, gs)
    for flip, lower in ((True, False), (False, True), (True, True)):
        if not stalled.any():
            break
        s = np.flatnonzero(stalled)
        sx = ~split_x[s] if flip else split_x[s]
        cg2, cp2, cbit2, stalled2 = _trial(parts[s], dim[s], sb[s], sx, mv, gs, lower)
        keep1, keep2 = ~stalled[cp], ~stalled2[cp2]
        cg = np.concatenate([cg[keep1], cg2[keep2]])
        cp = np.concatenate([cp[keep1], s[cp2[keep2]]])
        cbit = np.concatenate([cbit[keep1], cbit2[keep2]])
        stalled = np.zeros(len(parts), dtype=bool)
        stalled[s[stalled2]] = True
    return cg, cp, cbit, stalled


def subdivide_many(
    geoms: Sequence[Optional[BaseGeometry]],
    max_vertices=DEFAULT_MAX_VERTICES,
    grid_size=None,
) -> list:
    """Subdivide a batch: one list of parts per input geometry (``[]`` for None or empty).

    A row never yields more than ``part_cap(vertices, max_vertices)`` parts (one more level can overshoot
    it): when it would, its pending parts are emitted as they are.
    """
    mv, gs = check_args(max_vertices, grid_size)
    result: list = [[] for _ in range(len(geoms))]
    rows, cur, srid_of_row = _prepare(geoms, gs)
    if not len(cur):
        return result
    n_rows = len(geoms)
    cap = part_cap(
        np.bincount(rows, weights=shapely.get_num_coordinates(cur), minlength=n_rows),
        mv,
    )
    fin_count = np.zeros(n_rows, dtype=np.int64)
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
        fin_count[:] += np.bincount(rows[m], minlength=n_rows)

    while len(cur):
        emit = (shapely.get_num_coordinates(cur) <= mv) | (depth >= MAX_DEPTH)
        todo = np.flatnonzero(~emit)
        if len(todo):
            cg, cp, cbit, gave_up = _halve(cur[todo], dim[todo], mv, gs)
            emit[todo[gave_up]] = True
            parent = todo[cp]
        else:
            cg, cbit, parent = (
                np.empty(0, dtype=object),
                np.empty(0, dtype=np.int64),
                np.empty(0, dtype=np.int64),
            )
        if emit.any():
            finish(emit)
        rows, unit, dim = rows[parent], unit[parent], dim[parent]
        bits, depth = (bits[parent] << 1) | cbit, depth[parent] + 1
        cur = cg
        if len(cur):
            over = (fin_count + np.bincount(rows, minlength=n_rows))[rows] > cap[rows]
            if over.any():
                finish(over)
                cur, rows, unit, dim, bits, depth = (
                    a[~over] for a in (cur, rows, unit, dim, bits, depth)
                )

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
