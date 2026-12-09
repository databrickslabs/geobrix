"""Geometry subdivision kernel for ``gbx_st_subdivide`` (PostGIS ST_Subdivide contract).

Splits a geometry into parts of at most ``max_vertices`` vertices. Each level cuts every part over
the limit in two, across the side of its bounding box that has vertices strictly inside it (the
longer side when both do), through the median vertex coordinate. Polygons are cut with a GEOS
rectangle clip (recomputed with the exact intersection when GEOS raises, returns an invalid polygon
or one whose area does not add up; a polygon with Z is always cut with the exact intersection); lines are cut by splitting their segments at the cut, exactly and
in linear time; multi-points are partitioned by coordinate. Spark-free: shapely in, shapely out. The
batch form takes one level of every pending part at a time, so the vertex counts, bounds, validity
and area checks are array calls; only the polygon clip itself is one scalar call per part
(``shapely.clip_by_rect`` takes one box).

A part no cut shrinks is cut at the box centre while the row's budget lasts (``vertex_budget``), and
is emitted as it is when that fails too, as is one at depth ``MAX_DEPTH``. A row never yields more
than ``part_cap`` parts or ``vertex_budget`` vertices (never above ``ROW_VERTEX_CEILING`` unless the
input itself holds more): a level that would break either is not taken, and the parts it would have cut
are emitted as they are. So are the parts of a row whose level grows the pending vertices by more than
``CONVERGENCE_GROWTH`` with no fewer parts over the limit, and a stalled part once the row has spent
its retry allowance. Such parts may exceed ``max_vertices``. A line lying on a cut belongs to the high half only.

Parts come back in a deterministic order: by input unit, then depth-first with the low half before
the high half. Every part keeps the input SRID. Nothing is reprojected. Z is kept: GEOS carries it
through the exact intersection and the grid snap, a polygon vertex that lies on an input vertex gets
that vertex's Z back, and the line split interpolates Z at the cut vertices. M is kept on lines and
points (interpolated at a cut); a polygon loses M when it is split (the overlay drops it), as does the M
of a polygon Z M. A geometry with a non-finite coordinate is refused.
"""

import math
import struct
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
VERTEX_BUDGET_FLOOR = 4096
VERTEX_BUDGET_BASE = 2.0  # the budget is (BASE + LIMIT_TERM / max_vertices) times the input's vertices, plus the floor
VERTEX_BUDGET_LIMIT_TERM = 64.0
ROW_VERTEX_CEILING = 1_000_000  # most vertices one row's parts hold in all: measured about 0.3 GB peak, 16 MB of EWKB
ROW_CEILING_INPUT_FACTOR = (
    1.5  # a row whose input holds more than the ceiling may still grow this much
)
PART_GROWTH_SLACK = 1.5  # one part's children may hold this times the row's factor: a lineage can outgrow the row's average
PART_ALLOW_MIN_LIMITS = 4  # a part may always be cut into children of at most this many times max_vertices in all
RAW_STALL_MIN_VERTICES = 4096  # below this the repair is cheap, so a stall is judged on the repaired children only
CONVERGENCE_GROWTH = 3.0  # a level that grows the pending vertices by more than this, with no fewer parts over the limit, ends the row
RETRY_WORK_FLOOR = 32_768  # what a row may spend on retried clips: this plus RETRY_WORK_FACTOR times its vertices ...
RETRY_WORK_FACTOR = 2.0
RETRY_COST_SCALE = 1000  # ... where a clip of a part costs its vertices, times its vertices / this when it holds more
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


def _check_finite(geoms) -> None:
    """Refuse a geometry with a NaN or infinite X, Y, Z or M: no cut can place it, and it would split into nonsense."""
    idx = [i for i, g in enumerate(geoms) if g is not None]
    if not idx:
        return
    arr = np.empty(len(idx), dtype=object)
    arr[:] = [geoms[i] for i in idx]
    xyzm, at = shapely.get_coordinates(
        arr, include_z=True, include_m=True, return_index=True
    )
    bad = (
        ~np.isfinite(xyzm[:, :2]).all(axis=1)
        | (shapely.has_z(arr)[at] & ~np.isfinite(xyzm[:, 2]))
        | (shapely.has_m(arr)[at] & ~np.isfinite(xyzm[:, 3]))
    )
    if bad.any():
        raise ValueError(
            "gbx_st_subdivide: the geometry has a non-finite coordinate (NaN or infinity), "
            "which no cut can place. Fix: remove or repair that vertex before the call "
            "(for example drop the rows whose geometry is not finite)."
        )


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
    z, m = bool(shapely.has_z(g)), bool(shapely.has_m(g))
    xy = shapely.get_coordinates(g, include_z=z, include_m=m)
    low = xy[:, axis] < mid
    build = _multipoints_m if m else lambda c, _z: shapely.multipoints(c)
    lo = build(xy[low], z) if low.any() else None
    hi = build(xy[~low], z) if (~low).any() else None
    return lo, hi


def _wkb_code(base: int, z: bool) -> int:
    """The ISO WKB type code of a geometry with M (and Z when ``z``): shapely cannot build one from arrays."""
    return base + (3000 if z else 2000)


def _multipoints_m(coords, z: bool):
    pt = struct.pack("<BI", 1, _wkb_code(1, z))
    body = b"".join(pt + row.astype("<f8").tobytes() for row in coords)
    return shapely.from_wkb(struct.pack("<BII", 1, _wkb_code(4, z), len(coords)) + body)


def _lines_m(pts, point_run, z: bool) -> np.ndarray:
    """The WKB of one line with M per run of consecutive points (``point_run`` is sorted)."""
    counts = np.bincount(point_run)
    ends = np.cumsum(counts)
    blobs = np.empty(len(counts), dtype=object)
    code = _wkb_code(2, z)
    for r, (e, c) in enumerate(zip(ends, counts)):
        blobs[r] = (
            struct.pack("<BII", 1, code, int(c))
            + pts[e - c : e].astype("<f8").tobytes()
        )
    return blobs


def _multilines_m(blobs, z: bool):
    return shapely.from_wkb(
        struct.pack("<BII", 1, _wkb_code(5, z), len(blobs)) + b"".join(blobs)
    )


def _split_line(g, axis: int, c: float):
    """A line or multi-line cut at ``c`` on ``axis``: (low part, high part), each None when empty.

    Exact and linear: every segment is split where it crosses the cut (the new vertex is on the cut, Z
    interpolated), nothing is noded or merged, so a retraced segment stays twice. A segment lying on
    the cut goes to the high half; one that only touches it stays on its own side. Consecutive pieces
    on one side join into one line; a side with several runs is a multi-line.
    """
    z, m = bool(shapely.has_z(g)), bool(shapely.has_m(g))
    xy, line = shapely.get_coordinates(
        shapely.get_parts(g), include_z=z, include_m=m, return_index=True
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
    lines = (
        _lines_m(pts, point_run, z)
        if m
        else shapely.linestrings(pts, indices=point_run)
    )
    run_side = side[new_run]

    def join(ls):
        if not len(ls):
            return None
        if m:
            return shapely.from_wkb(ls[0]) if len(ls) == 1 else _multilines_m(ls, z)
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


def vertex_budget(vertices, max_vertices):
    """The most vertices one row's parts may hold in all.

    ``VERTEX_BUDGET_FLOOR + (VERTEX_BUDGET_BASE + VERTEX_BUDGET_LIMIT_TERM / max_vertices) * vertices``, at most
    ``ROW_VERTEX_CEILING`` (or ``ROW_CEILING_INPUT_FACTOR`` times the input when that is more, so a huge input
    can still be cut) and never less than the input's own vertices. Cuts add vertices where they cross the
    shape: a converging shape adds 1.03-1.44x at a limit of 256, up to 4.3x at 16 and 8.7x at 5, and the
    factor leaves room for that. A shape whose cuts cross many edges (radial spikes, a hub of spokes) grows
    without end; the budget is what stops it. Levels are checked before they are taken, so it is never passed.
    """
    n = np.asarray(vertices, dtype=float)
    factor = VERTEX_BUDGET_BASE + VERTEX_BUDGET_LIMIT_TERM / max_vertices
    ceiling = np.maximum(ROW_VERTEX_CEILING, ROW_CEILING_INPUT_FACTOR * n)
    return np.maximum(np.minimum(VERTEX_BUDGET_FLOOR + factor * n, ceiling), n)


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


def _cut_with_z(part, box):
    """One half of a polygon with Z: the exact intersection, or the rectangle clip when GEOS refuses the polygon.

    The clip still splits an invalid polygon; its Z at the ring vertices is restored from the part afterwards.
    """
    try:
        return shapely.intersection(part, shapely.box(*box))
    except shapely.errors.GEOSException:
        return clip_by_rect(part, *box)


def _cut(parts, dim, split_x, mid, sb):
    """Both halves of every part: (geometries, parent index, half bit, half box)."""
    c_geom, c_parent, c_bit, c_box = [], [], [], []
    has_z = shapely.has_z(parts)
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
                if has_z[
                    k
                ]:  # the rectangle clip rebuilds the ring on the box edge and drops its Z
                    halves = tuple(_cut_with_z(parts[k], bx) for bx in boxes)
                else:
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


def _restore_z(cg, cp, parts, dim):
    """Give a cut polygon's vertices that lie on a parent vertex (in XY) the parent's Z.

    The exact intersection can derive a Z at a vertex the cut passes through; the parent's own is the right one.
    Vertices the cut creates keep the interpolated Z.
    """
    pz = shapely.has_z(parts) & (dim == 2)
    todo = np.flatnonzero(np.array([g is not None for g in cg], dtype=bool) & pz[cp])
    for k in np.unique(cp[todo]):
        pxyz = shapely.get_coordinates(parts[k], include_z=True)
        key = pxyz[:, 0] + 1j * pxyz[:, 1]
        order = np.argsort(key, kind="stable")
        key, pzs = key[order], pxyz[order, 2]
        for j in todo[cp[todo] == k]:
            if not shapely.has_z(cg[j]):
                continue
            cxyz = shapely.get_coordinates(cg[j], include_z=True)
            ck = cxyz[:, 0] + 1j * cxyz[:, 1]
            at = np.minimum(np.searchsorted(key, ck), len(key) - 1)
            hit = key[at] == ck
            if hit.any():
                cxyz[hit, 2] = pzs[at[hit]]
                cg[j] = shapely.set_coordinates(cg[j], cxyz)
    return cg


def growth_factor(max_vertices):
    """How many times its own (attributed) input vertices one part's descendants may hold: ``BASE + LIMIT_TERM / mv``."""
    return VERTEX_BUDGET_BASE + VERTEX_BUDGET_LIMIT_TERM / max_vertices


def _doomed(parts, mv, cg, cp, allow, ratio):
    """The parts whose raw children (``cg``, of parent ``cp``) show the trial cannot be taken.

    A trial fails when the children hold more than ``allow`` (the most a part's children may hold in all), or
    more than ``CONVERGENCE_GROWTH`` times the part's with one still over the limit, or when one child over the
    limit kept more than ``ratio`` of the part's vertices (a cut that separates nothing; only for a part of
    ``RAW_STALL_MIN_VERTICES`` or more, where the repair is costly and the raw count is a close proxy). Called on the raw clip,
    before the validity checks and the exact intersection (the costly steps) are spent on a trial that fails.
    """
    n = len(parts)
    nv_c = shapely.get_num_coordinates(cg)
    total = np.bincount(cp, weights=nv_c, minlength=n)
    over = np.bincount(cp[nv_c > mv], minlength=n)
    worst = np.zeros(n, dtype=np.int64)
    np.maximum.at(worst, cp, nv_c)
    nv = shapely.get_num_coordinates(parts)
    return (
        (total > allow)
        | ((total > CONVERGENCE_GROWTH * nv) & (over >= 1))
        | ((nv >= RAW_STALL_MIN_VERTICES) & (worst > mv) & (worst > ratio * nv))
    )


def _trial(parts, dim, sb, split_x, mv, gs, how="upper", allow=None):
    """Cut every part across the given axis at the given position: (children, parent index, half bit, stalled).

    A part is stalled when it cannot be halved there, loses all its children, or leaves a child over the
    limit that kept most of its vertices (a cut that separates nothing). A cut at the box centre may keep
    a few more (``CENTRE_STALL_RATIO``): it shrinks the box, not the vertex count, which is the way
    through a part whose vertices all lie close together. With ``allow`` (the most vertices each part's children
    may hold), a part whose raw children already hold more is stalled before the costly repair.
    """
    mid, halvable = _pivots(parts, sb, split_x, gs, how)
    use = np.flatnonzero(halvable)
    cg, cp, cbit, cbox = _cut(parts[use], dim[use], split_x[use], mid[use], sb[use])
    cp = use[cp]
    ratio = CENTRE_STALL_RATIO if how == "centre" else STALL_RATIO
    doomed = np.zeros(len(parts), dtype=bool)
    if allow is not None and len(cg):
        doomed = _doomed(parts, mv, cg, cp, allow, ratio)
        live = ~doomed[cp]
        cg, cp, cbit, cbox = cg[live], cp[live], cbit[live], cbox[live]
    cg = _repair(parts, dim, sb, cg, cp, cbox)
    cg = _restore_z(cg, cp, parts, dim)
    ok = _survivors(cg, dim[cp], gs)
    cg, cp, cbit = cg[ok], cp[ok], cbit[ok]
    worst = np.zeros(len(parts), dtype=np.int64)
    np.maximum.at(worst, cp, shapely.get_num_coordinates(cg))
    has_child = np.zeros(len(parts), dtype=bool)
    has_child[cp] = True
    nv = shapely.get_num_coordinates(parts)
    stalled = ~halvable | ~has_child | doomed | ((worst > mv) & (worst > ratio * nv))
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


def _allow_retries(idx, nv, rows, retry_left):
    """The members of ``idx`` whose row can still pay for another clip of them; the cost is taken.

    A clip of a big part costs more per vertex (the exact intersection of a dense part is not linear), so a row
    can retry many small stalled parts or a few large ones.
    """
    order = np.argsort(rows[idx], kind="stable")
    r = rows[idx][order]
    cost = nv[idx][order] * np.maximum(1.0, nv[idx][order] / RETRY_COST_SCALE)
    cum = np.cumsum(cost)
    first = np.r_[True, r[1:] != r[:-1]]
    base = (cum - cost)[first][np.cumsum(first) - 1]
    ok = (cum - base) <= retry_left[r]
    np.subtract.at(retry_left, r[ok], cost[ok])
    return np.sort(idx[order][ok])


def _halve(parts, dim, blind, mv, gs, rows=None, retry_left=None, allow=None):
    """The next level of every part over the limit: (children, parent index, half bit, given up, cut blind).

    Tries the axis ``_choose_axis`` picks at the upper median vertex. A stalled part is tried again down
    ``_RETRIES`` while its row (``rows``, with ``retry_left`` vertices to spend per row) can pay for the clip;
    one that stalls on every try, or that its row can no longer afford, is given up on (emitted as it is,
    which may exceed the limit). ``allow`` is the most vertices each part's children may hold (see ``_trial``).
    A part whose parent had to be cut at the box centre is cut there first (``blind``): the same shape
    stalls the same way, and each failed try costs a full clip.
    """
    n = len(parts)
    if rows is None:
        rows, retry_left = np.zeros(n, dtype=np.int64), np.full(1, np.inf)
    nvs = shapely.get_num_coordinates(parts)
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
            parts[idx],
            dim[idx],
            sb[idx],
            sx,
            mv,
            gs,
            how,
            None if allow is None else allow[idx],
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
        s = _allow_retries(np.flatnonzero(stalled), nvs, rows, retry_left)
        if not len(s):
            break
        run(s, ~split_x[s] if flip else split_x[s], how)
    return cg, cp, cbit, stalled, cut_blind


def _hold_to_fit(rows, added, saved, over_v, over_c):
    """Which of the candidate parents to hold so that each row fits again, largest growth first.

    ``rows``, ``added`` (vertices a parent's cut adds) and ``saved`` (parts it adds) describe the candidates; ``over_v`` and
    ``over_c`` are, per row, how many vertices and parts the row is over. A row takes the fewest parents that clear both.
    """
    hold = np.zeros(len(rows), dtype=bool)
    if not len(rows):
        return hold
    order = np.lexsort((-added, rows))
    r, a, c = rows[order], added[order], saved[order]
    first = np.r_[True, r[1:] != r[:-1]]
    start = np.cumsum(first) - 1
    cum_a, cum_c = np.cumsum(a), np.cumsum(c)
    before_a = (cum_a - a) - (cum_a - a)[first][start]
    before_c = (cum_c - c) - (cum_c - c)[first][start]
    hold[order] = (before_a < over_v[r]) | (before_c < over_c[r])
    return hold


def subdivide_many(
    geoms: Sequence[Optional[BaseGeometry]],
    max_vertices=DEFAULT_MAX_VERTICES,
    grid_size=None,
) -> list:
    """Subdivide a batch: one list of parts per input geometry (``[]`` for None or empty).

    The bounds act on each part, so one pathological region of a row never freezes the rest. A part's children may
    hold at most ``PART_GROWTH_SLACK * growth_factor`` times the input vertices it stands for (plus its share of the
    floor); a part whose
    children hold more than ``CONVERGENCE_GROWTH`` times its own with one still over the limit is held as well. A held
    part is emitted as it is. A row also never yields more than ``part_cap`` parts or ``vertex_budget`` vertices: when a level would pass
    either, the parts whose cuts add the most are held until it fits. Levels are checked before they are taken.
    """
    mv, gs = check_args(max_vertices, grid_size)
    _check_finite(geoms)
    result: list = [[] for _ in range(len(geoms))]
    rows, cur, srid_of_row = _prepare(geoms, gs)
    if not len(cur):
        return result
    n_rows = len(geoms)
    row_vertices = np.bincount(
        rows, weights=shapely.get_num_coordinates(cur), minlength=n_rows
    )
    cap = part_cap(row_vertices, mv)
    budget = vertex_budget(row_vertices, mv)
    factor = growth_factor(mv)
    retry_left = RETRY_WORK_FLOOR + RETRY_WORK_FACTOR * row_vertices
    fin_count = np.zeros(n_rows, dtype=np.int64)
    fin_vertices = np.zeros(n_rows)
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
    stands_for = shapely.get_num_coordinates(cur).astype(
        float
    )  # the input vertices a part stands for: split among children by size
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
            floor_share = VERTEX_BUDGET_FLOOR * stands_for / row_vertices[rows]
            allow = np.maximum(
                PART_GROWTH_SLACK * factor * stands_for + floor_share,
                PART_ALLOW_MIN_LIMITS * mv,
            )
            cg, cp, cbit, gave_up, cut_blind = _halve(
                cur[todo],
                dim[todo],
                blind[todo],
                mv,
                gs,
                rows[todo],
                retry_left,
                allow[todo],
            )
            emit[todo[gave_up]] = True
            parent = todo[cp]
            blind_next = cut_blind[cp]
        else:
            cg, cbit, parent = (
                np.empty(0, dtype=object),
                np.empty(0, dtype=np.int64),
                np.empty(0, dtype=np.int64),
            )
            blind_next = np.zeros(0, dtype=bool)
        if emit.any():
            finish(emit)
        child_total = np.zeros(len(cur))
        if len(cg):
            # Take the level part by part. A part whose children hold more than it may grow to, or more than
            # CONVERGENCE_GROWTH times its own with one still over the limit, is held (emitted as it is). Then
            # the row limits: where a level would pass one, the parts whose cuts add the most are held.
            c_nv = shapely.get_num_coordinates(cg)
            n_cur = len(cur)
            child_total = np.bincount(parent, weights=c_nv, minlength=n_cur)
            child_count = np.bincount(parent, minlength=n_cur)
            child_over = np.bincount(parent[c_nv > mv], minlength=n_cur)
            p_nv = shapely.get_num_coordinates(cur).astype(float)
            cut = child_count > 0
            hold = cut & (
                (child_total > allow)
                | ((child_total > CONVERGENCE_GROWTH * p_nv) & (child_over >= 1))
            )
            live = np.flatnonzero(cut & ~hold)
            held = np.flatnonzero(hold)
            total_v = (
                fin_vertices
                + np.bincount(rows[live], weights=child_total[live], minlength=n_rows)
                + np.bincount(rows[held], weights=p_nv[held], minlength=n_rows)
            )
            total_c = (
                fin_count
                + np.bincount(rows[live], weights=child_count[live], minlength=n_rows)
                + np.bincount(rows[held], minlength=n_rows)
            )
            over_v = np.maximum(total_v - budget, 0.0)
            over_c = np.maximum(total_c - cap, 0)
            if (over_v > 0).any() or (over_c > 0).any():
                more = _hold_to_fit(
                    rows[live],
                    child_total[live] - p_nv[live],
                    child_count[live] - 1,
                    over_v,
                    over_c,
                )
                hold[live[more]] = True
            if hold.any():
                finish(hold)
            refused = hold[parent]
            cg, cbit, parent, blind_next, c_nv = (
                a[~refused] for a in (cg, cbit, parent, blind_next, c_nv)
            )
            stands_next = stands_for[parent] * c_nv / child_total[parent]
        else:
            stands_next = np.zeros(0)
        rows, unit, dim = rows[parent], unit[parent], dim[parent]
        blind = blind_next
        bits, depth = (bits[parent] << 1) | cbit, depth[parent] + 1
        stands_for = stands_next
        cur = cg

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
    for i, part in enumerate(subdivide(geom, max_vertices, grid_size), start=1):
        yield i, shapely.to_wkb(part, include_srid=True)
