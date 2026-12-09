"""Geometry subdivision kernel for ``gbx_st_subdivide`` (PostGIS ST_Subdivide contract).

Splits a geometry into parts of at most ``max_vertices`` vertices. Each level cuts every part over
the limit in two, across the side of its bounding box that has vertices strictly inside it (the
longer side when both do), through the median vertex coordinate. Polygons are cut with a GEOS
rectangle clip (recomputed with the exact intersection when GEOS raises, returns an invalid polygon
or one whose area does not add up); lines are cut by splitting their segments at the cut, exactly and
in linear time; multi-points are partitioned by coordinate. Spark-free: shapely in, shapely out. The
batch form takes one level of every pending part at a time, so the vertex counts, bounds, validity
and area checks are array calls; only the polygon clip itself is one scalar call per part
(``shapely.clip_by_rect`` takes one box).

A part no cut shrinks is cut at the box centre while the row's budget lasts (``vertex_budget``), and
is emitted as it is when that fails too, as is one at depth ``MAX_DEPTH``. A row never yields more
than ``part_cap`` parts or ``vertex_budget`` vertices: its pending parts are then emitted as they
are. Such parts may exceed ``max_vertices``. A line lying on a cut belongs to the high half only.

Parts come back in a deterministic order: by input unit, then depth-first with the low half before
the high half. Every part keeps the input SRID. Nothing is reprojected. Z is kept: GEOS carries it
through the clip, the exact intersection and the grid snap, and the line split interpolates it at the
cut vertices.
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
CENTRE_STALL_RATIO = 2.0
BLIND_MIN_EXTRA = 32
VERTEX_BUDGET_FACTOR = 96
VERTEX_BUDGET_FLOOR = 4096
STALL_RATIO = 0.9  # a cut leaving a child over the limit with more than this share of its parent's vertices made no progress
PART_CAP_FACTOR = 2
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


def _split_line(g, axis: int, c: float):
    """A line or multi-line cut at ``c`` on ``axis``: (low part, high part), each None when empty.

    Exact and linear: every segment is split where it crosses the cut (the new vertex is on the cut, Z
    interpolated), nothing is noded or merged, so a retraced segment stays twice. A segment lying on
    the cut goes to the high half; one that only touches it stays on its own side. Consecutive pieces
    on one side join into one line; a side with several runs is a multi-line.
    """
    z = bool(shapely.has_z(g))
    xy, line = shapely.get_coordinates(
        shapely.get_parts(g), include_z=z, return_index=True
    )
    inline = line[:-1] == line[1:]
    a, b, sline = xy[:-1][inline], xy[1:][inline], line[:-1][inline]
    ca, cb = a[:, axis], b[:, axis]
    cross = ((ca < c) & (cb > c)) | ((ca > c) & (cb < c))
    high = ~(
        (ca <= c) & (cb <= c) & ~((ca == c) & (cb == c))
    )  # whole segment's side when it does not cross
    t = np.where(cross, (c - ca) / np.where(cross, cb - ca, 1.0), 0.0)
    p = a + t[:, None] * (b - a)
    p[:, axis] = c
    start = np.stack([a, p], axis=1)
    end = np.stack([np.where(cross[:, None], p, b), b], axis=1)
    side = np.stack([np.where(cross, ca > c, high), cb > c], axis=1)
    keep = np.stack([np.ones(len(a), dtype=bool), cross], axis=1)
    d = xy.shape[1]
    start, end, side, keep = (
        start.reshape(-1, d),
        end.reshape(-1, d),
        side.ravel(),
        keep.ravel(),
    )
    owner = np.repeat(sline, 2)
    keep &= ~(
        keep & (start == end).all(axis=1) & np.repeat(cross, 2)
    )  # a cut that lands on a vertex
    start, end, side, owner = start[keep], end[keep], side[keep], owner[keep]
    n = len(start)
    if not n:
        return None, None
    new_run = np.ones(n, dtype=bool)
    new_run[1:] = (owner[1:] != owner[:-1]) | (side[1:] != side[:-1])
    run = np.cumsum(new_run) - 1
    end_at = np.arange(n) + run + 1
    start_at = end_at[new_run] - 1
    pts = np.empty((n + int(new_run.sum()), d))
    pts[end_at] = end
    pts[start_at] = start[new_run]
    point_run = np.empty(len(pts), dtype=np.int64)
    point_run[end_at] = run
    point_run[start_at] = run[new_run]
    lines = shapely.linestrings(pts, indices=point_run)
    run_side = side[new_run]

    def join(ls):
        if not len(ls):
            return None
        return ls[0] if len(ls) == 1 else shapely.multilinestrings(ls)

    return join(lines[~run_side]), join(lines[run_side])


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
    """The most parts one input row may produce: ``PART_CAP_FLOOR + PART_CAP_FACTOR * vertices``.

    A balanced split needs about ``vertices / max_vertices`` parts (up to about 1x ``vertices`` at the
    smallest limit, where every cut adds vertices, and more for a part whose vertices are all close together,
    which only box-sized cuts can separate). The cap is a guard against a shape the cuts cannot separate;
    a row that reaches it keeps its pending parts as they are, which may exceed ``max_vertices``.
    """
    return PART_CAP_FLOOR + PART_CAP_FACTOR * np.asarray(vertices, dtype=np.int64)


def vertex_budget(vertices):
    """The most vertices one row's parts may hold in all: ``VERTEX_BUDGET_FLOOR + VERTEX_BUDGET_FACTOR * vertices``.

    Cuts add vertices, and a part no cut shrinks is cut anyway at the box centre; this bounds the work and
    the memory of a row whose parts keep (nearly) all their vertices (a line zigzagging across its box).
    """
    return VERTEX_BUDGET_FLOOR + VERTEX_BUDGET_FACTOR * np.asarray(
        vertices, dtype=float
    )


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


def _pivots(sub, sb, split_x, gs, how="upper"):
    """The cut position per part on its cut axis, and whether it can be halved.

    ``how`` picks the position among the vertex coordinates strictly inside ``(lo, hi)``: ``upper`` / ``lower`` the
    two middle values, ``q25`` / ``q75`` the quartiles, ``centre`` the box centre. A part with no such
    coordinate is cut at the centre. The median is the default because a cut through a vertex halves the
    vertex count and always makes progress; a cut at the box centre can leave a part (a rectangle with one
    corner chopped) the same shape at half the size, for as many levels as there are. With a grid the
    position is rounded to it.
    """
    n = len(sub)
    lo = np.where(split_x, sb[:, 0], sb[:, 1])
    hi = np.where(split_x, sb[:, 2], sb[:, 3])
    mid = lo + (hi - lo) / 2.0
    if how != "centre":
        xy, idx = shapely.get_coordinates(sub, return_index=True)
        val = np.where(split_x[idx], xy[:, 0], xy[:, 1])
        inside = (val > lo[idx]) & (val < hi[idx])
        val, idx = val[inside], idx[inside]
        order = np.lexsort((val, idx))
        val, idx = val[order], idx[order]
        counts = np.bincount(idx, minlength=n)
        starts = np.cumsum(counts) - counts
        pick = {
            "upper": counts // 2,
            "lower": (counts - 1) // 2,
            "q25": counts // 4,
            "q75": (3 * counts) // 4,
        }[how]
        has = counts > 0
        mid[has] = val[starts[has] + np.minimum(pick[has], counts[has] - 1)]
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
        elif dim[k] == 1:
            halves = _split_line(parts[k], 0 if split_x[k] else 1, mid[k])
        else:
            try:
                halves = tuple(clip_by_rect(parts[k], *bx) for bx in boxes)
            except (
                shapely.errors.GEOSException
            ):  # e.g. "Invalid number of points in LinearRing" on a valid part
                halves = (
                    None,
                    None,
                )  # _repair recomputes both halves with the exact intersection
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


def _repair(parts, dim, sb, cg, cp, cbox):
    """Recompute, with the exact intersection, every polygon clip that is invalid or does not add up.

    ``clip_by_rect`` is fast but possibly dirty: its result can be invalid, it can be valid and wrong (a
    polygon edge lying on the box edge), and it can raise (then the clip is missing). The areas of the
    two halves must add up to the part's. Lines are not clipped: ``_split_line`` is exact.
    """
    cdim = dim[cp]
    present = np.array([g is not None for g in cg], dtype=bool)
    redo = np.zeros(len(cg), dtype=bool)
    sel = present & (cdim == 2)
    if sel.any():
        redo[np.flatnonzero(sel)[~shapely.is_valid(cg[sel])]] = True
    measure = np.where(dim == 2, shapely.area(parts), 0.0)
    child_measure = np.zeros(len(cg))
    m2 = np.flatnonzero(present & (cdim == 2))
    child_measure[m2] = shapely.area(cg[m2])
    got = np.bincount(cp, weights=child_measure, minlength=len(parts))
    xmin, ymin, xmax, ymax = sb.T
    scale = np.maximum(np.abs(xmin), np.abs(xmax)) + np.maximum(
        np.abs(ymin), np.abs(ymax)
    )
    tol = 1e-9 * measure + 1e-14 * scale * ((xmax - xmin) + (ymax - ymin))
    off = (dim == 2) & ((got < measure - tol) | (got > measure + tol))
    redo |= off[cp]
    if redo.any():
        r = np.flatnonzero(redo)
        fixed = _exact(parts[cp[r]], cbox[r, 0], cbox[r, 1], cbox[r, 2], cbox[r, 3])
        for j, f in zip(r, fixed):
            if f is not None:
                cg[j] = f
    return cg


def _trial(parts, dim, sb, split_x, mv, gs, how="upper"):
    """Cut every part across the given axis at the given position: (children, parent index, half bit, stalled).

    A part is stalled when it cannot be halved there, loses all its children, or leaves a child over the
    limit that kept most of its vertices (a cut that separates nothing). A cut at the box centre may keep
    a few more (``CENTRE_STALL_RATIO``): it shrinks the box, not the vertex count, which is the way
    through a part whose vertices all lie close together.
    """
    mid, halvable = _pivots(parts, sb, split_x, gs, how)
    use = np.flatnonzero(halvable)
    cg, cp, cbit, cbox = _cut(parts[use], dim[use], split_x[use], mid[use], sb[use])
    cp = use[cp]
    cg = _repair(parts, dim, sb, cg, cp, cbox)
    ok = _survivors(cg, dim[cp], gs)
    cg, cp, cbit = cg[ok], cp[ok], cbit[ok]
    worst = np.zeros(len(parts), dtype=np.int64)
    np.maximum.at(worst, cp, shapely.get_num_coordinates(cg))
    has_child = np.zeros(len(parts), dtype=bool)
    has_child[cp] = True
    ratio = CENTRE_STALL_RATIO if how == "centre" else STALL_RATIO
    nv = shapely.get_num_coordinates(parts)
    stalled = ~halvable | ~has_child | ((worst > mv) & (worst > ratio * nv))
    if how == "centre":
        stalled |= nv <= mv + BLIND_MIN_EXTRA
    return cg, cp, cbit, stalled


# After the first try (the chosen axis, upper median): the other axis, then the lower median, then the
# box centre, then the quartiles, each (across the other axis?, position).
_RETRIES = (
    (True, "upper"),
    (False, "lower"),
    (True, "lower"),
    (False, "centre"),
    (True, "centre"),
    (False, "q25"),
    (False, "q75"),
    (True, "q25"),
    (True, "q75"),
)


def _halve(parts, dim, blind, mv, gs):
    """The next level of every part over the limit: (children, parent index, half bit, given up, cut blind).

    Tries the axis ``_choose_axis`` picks at the upper median vertex. A stalled part is tried again down
    ``_RETRIES``; one that stalls on every try is given up on (emitted as it is, which may exceed the limit).
    A part whose parent had to be cut at the box centre is cut there first (``blind``): the same shape
    stalls the same way, and each failed try costs a full clip.
    """
    n = len(parts)
    sb = shapely.bounds(parts)
    split_x = _choose_axis(parts, sb)
    longer_x = (sb[:, 2] - sb[:, 0]) >= (sb[:, 3] - sb[:, 1])
    cg, cp, cbit = (
        np.empty(0, dtype=object),
        np.empty(0, dtype=np.int64),
        np.empty(0, dtype=np.int64),
    )
    stalled = np.zeros(n, dtype=bool)
    cut_blind = np.zeros(n, dtype=bool)

    def run(idx, sx, how):
        nonlocal cg, cp, cbit
        cg2, cp2, cbit2, stalled2 = _trial(
            parts[idx], dim[idx], sb[idx], sx, mv, gs, how
        )
        keep = ~stalled2[cp2]
        cg = np.concatenate([cg, cg2[keep]])
        cp = np.concatenate([cp, idx[cp2[keep]]])
        cbit = np.concatenate([cbit, cbit2[keep]])
        stalled[idx] = stalled2
        if how == "centre":
            cut_blind[idx[~stalled2]] = True

    first_blind = np.flatnonzero(blind)
    first_median = np.flatnonzero(~blind)
    if len(first_blind):
        run(first_blind, longer_x[first_blind], "centre")
    if len(first_median):
        run(first_median, split_x[first_median], "upper")
    for flip, how in _RETRIES:
        if not stalled.any():
            break
        s = np.flatnonzero(stalled)
        run(s, ~split_x[s] if flip else split_x[s], how)
    return cg, cp, cbit, stalled, cut_blind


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
    fin_vertices = np.zeros(n_rows)
    budget = vertex_budget(
        np.bincount(rows, weights=shapely.get_num_coordinates(cur), minlength=n_rows)
    )
    unit = np.arange(
        len(cur), dtype=np.int64
    )  # input order of the units; sorts a row's parts by unit
    dim = shapely.get_dimensions(cur).astype(np.int64)
    bits = np.zeros(
        len(cur), dtype=np.int64
    )  # the halves taken so far, low = 0, high = 1
    depth = np.zeros(len(cur), dtype=np.int64)
    blind = np.zeros(
        len(cur), dtype=bool
    )  # the parent was cut at the box centre: try that first
    fin = []  # finished parts: (geometries, rows, units, order keys)

    def finish(m):
        fin.append((cur[m], rows[m], unit[m], bits[m] << (MAX_DEPTH - depth[m])))
        fin_count[:] += np.bincount(rows[m], minlength=n_rows)
        fin_vertices[:] += np.bincount(
            rows[m], weights=shapely.get_num_coordinates(cur[m]), minlength=n_rows
        )

    while len(cur):
        emit = (shapely.get_num_coordinates(cur) <= mv) | (depth >= MAX_DEPTH)
        todo = np.flatnonzero(~emit)
        if len(todo):
            cg, cp, cbit, gave_up, cut_blind = _halve(
                cur[todo], dim[todo], blind[todo], mv, gs
            )
            emit[todo[gave_up]] = True
            parent = todo[cp]
            blind_next = cut_blind[cp]
        else:
            cut_blind = np.zeros(0, dtype=bool)
            cg, cbit, parent = (
                np.empty(0, dtype=object),
                np.empty(0, dtype=np.int64),
                np.empty(0, dtype=np.int64),
            )
        if emit.any():
            finish(emit)
        if not len(todo):
            blind_next = np.zeros(0, dtype=bool)
        rows, unit, dim = rows[parent], unit[parent], dim[parent]
        blind = blind_next
        bits, depth = (bits[parent] << 1) | cbit, depth[parent] + 1
        cur = cg
        if len(cur):
            pend = np.bincount(rows, minlength=n_rows)
            pend_vertices = np.bincount(
                rows, weights=shapely.get_num_coordinates(cur), minlength=n_rows
            )
            over = ((fin_count + pend)[rows] > cap[rows]) | (
                (fin_vertices + pend_vertices)[rows] > budget[rows]
            )
            if over.any():
                finish(over)
                cur, rows, unit, dim, bits, depth, blind = (
                    a[~over] for a in (cur, rows, unit, dim, bits, depth, blind)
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


def part_blobs(geom: BaseGeometry, max_vertices=DEFAULT_MAX_VERTICES, grid_size=None):
    """``(part, ewkb)`` for each part of ``geom``, numbered from 1; every part keeps the input SRID.

    The one place the session function and the Unity Catalog form encode their rows.
    """
    srid = max(int(shapely.get_srid(geom)), 0)
    for i, part in enumerate(subdivide(geom, max_vertices, grid_size), start=1):
        if srid:
            part = shapely.set_srid(part, srid)
        yield i, shapely.to_wkb(part, include_srid=True)
