"""``gbx_zarr_sample_lines``: the values of a Zarr store along the lines of a DataFrame.

A line becomes a run of samples, and the samples are points: they are read by ``gbx_zarr_sample`` (``_sample``'s
planning and reading, ``_sample_planned``), so chunk grouping, dense boxes, time slabs, ``at_cols``, ``version_col``,
the driver and Spark routes are the points' own, and a bilinear sample is four weighted cells (``_weighted``).

1. **Move.** Each line is read like a point (WKB, EWKB, WKT, EWKT; an embedded SRID wins over ``crs``) and moved to
   the grid's CRS, its edges densified first to a quarter cell (``_zonal._grid_geoms``), so a straight line that bends
   in the grid keeps its shape. On a grid whose longitude wraps, a line that crosses the antimeridian is made
   continuous first (an edge of more than 180 degrees of longitude is taken the short way round, as a zone's).
2. **Cut.** ``at="cells"``: ``crossings`` cuts every segment of a batch where it crosses the grid's x and y lines, one
   piece for each cell it passes through, vectorised over all segments. Pieces of one cell that follow one another
   along a part are one sample, at the middle of the run by length. ``at="spacing"``: a sample every ``spacing_m``
   along each part (the geodesic of a geographic grid, the plane of a projected one), then its end point.
3. **Measure.** ``piece_lengths``: geodesic metres (``pyproj.Geod`` on the grid's ellipsoid) on a geographic grid,
   planar metres (axis units converted) on a projected one.
4. **Read.** The samples are a frame of points (``sample_geom``, WKB in EPSG:4326) that ``gbx_zarr_sample`` reads.

since: 0.6.2
"""

from __future__ import annotations

import dataclasses
import functools
import math

import numpy as np
import pyarrow as pa

from databricks.labs.gbx.zarr import _read, _sample, _zonal
from databricks.labs.gbx.zarr._meta import _check_mask_flag
from databricks.labs.gbx.zarr._read import (
    check_access,
    check_version_args,
    classify_source,
    plain_direct_error,
)

__all__ = ["crossings", "gbx_zarr_sample_lines", "piece_lengths"]

_AT = ("cells", "spacing")
_T_EPS = 1e-12  # a piece shorter than this share of its segment is the rounding of a corner, not a cell crossed
_BATCH_SAMPLES = 200_000  # samples a task builds before it hands a batch on
_M_PER_DEGREE = 111_700.0  # the longest degree (the poles'): an upper bound on how many samples a line makes
_NEW = (
    "sample",
    "distance_m",
    "length_m",
    "sample_geom",
)  # the columns the result adds after the line's own
_POS = "_gbx_lines_pos"  # a hidden column: where each sample is read, in the grid's CRS and its own longitude
_BATCH_SHARE = 8  # a batch of samples is at most this share of the memory budget
_ROW_BYTES = 64  # what a sample row itself weighs (WKB points, three numbers), besides the line's own columns


# --- the kernel: where a segment crosses the grid ----------------------------------------------------------------


def _edge_hits(a: np.ndarray, b: np.ndarray, edges: np.ndarray):
    """``(seg, t)``: where each segment ``a -> b`` (one coordinate of its ends) crosses an edge strictly inside it, as
    the parameter ``t`` along the segment. ``edges`` ascend or descend. Only the edges between a segment's ends are
    gathered, so the work and the memory are the crossings, not the grid."""
    e = edges if edges.size < 2 or edges[0] <= edges[-1] else edges[::-1]
    lo, hi = np.minimum(a, b), np.maximum(a, b)
    i0 = np.searchsorted(e, lo, side="right")
    i1 = np.searchsorted(e, hi, side="left")
    k = np.maximum(i1 - i0, 0)
    total = int(k.sum())
    if not total:
        return np.zeros(0, np.int64), np.zeros(0)
    seg = np.repeat(np.arange(a.size), k)
    within = np.arange(total) - np.repeat(np.cumsum(k) - k, k)
    return seg, (e[np.repeat(i0, k) + within] - a[seg]) / (b - a)[seg]


def _cell_of(edges: np.ndarray, v: np.ndarray) -> np.ndarray:
    """The cell of each value among the cells between ``edges`` (ascending or descending): its position in the array's
    order, below 0 or at ``len(edges) - 1`` or above where the value is outside."""
    if edges.size < 2 or edges[0] <= edges[-1]:
        return np.searchsorted(edges, v, side="right") - 1
    return edges.size - 1 - np.searchsorted(edges[::-1], v, side="right")


# RUST-REVISIT: line cell traversal. Pure arithmetic over coordinates (the crossings of every segment with the grid's
# lines, a sort, the cell of each piece); the numpy form comes first. TRACK (the register row "Line cell traversal").
def _segment_pieces(x0, y0, x1, y1, x_edges, y_edges):
    """``(seg, t0, t1, row, col)`` for the segments ``(x0, y0) -> (x1, y1)``: the pieces between the grid lines, in order
    along each segment (``seg`` the segment, ``t0 < t1`` the parameters along it) and the cell of each, found at the
    middle of the piece (``row`` and ``col`` are positions along ``y_edges`` and ``x_edges``, outside the grid where they
    are below 0 or at ``len(edges) - 1`` and above). A piece shorter than ``_T_EPS`` of its segment is dropped.
    """
    n = x0.size
    sx, tx = _edge_hits(x0, x1, x_edges)
    sy, ty = _edge_hits(y0, y1, y_edges)
    ends = np.arange(n)
    seg = np.concatenate([ends, ends, sx, sy])
    t = np.concatenate([np.zeros(n), np.ones(n), tx, ty])
    order = np.lexsort((t, seg))
    seg, t = seg[order], t[order]
    same = seg[1:] == seg[:-1]
    s, t0, t1 = seg[:-1][same], t[:-1][same], t[1:][same]
    keep = t1 - t0 > _T_EPS
    s, t0, t1 = s[keep], t0[keep], t1[keep]
    tm = (t0 + t1) / 2
    mx = x0[s] + tm * (x1 - x0)[s]
    my = y0[s] + tm * (y1 - y0)[s]
    return s, t0, t1, _cell_of(y_edges, my), _cell_of(x_edges, mx)


def crossings(
    xs: np.ndarray, ys: np.ndarray, x_edges: np.ndarray, y_edges: np.ndarray
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """The pieces of the line through the vertices ``(xs, ys)`` between the grid lines ``x_edges`` and ``y_edges``
    (each ascending or descending): ``(seg, t0, t1, row, col)`` per piece, the segment ``seg`` (between vertex ``seg`` and
    ``seg + 1``), the parameters ``t0 < t1`` of its ends along the segment (the pieces of a segment tile ``0..1``) and the
    cell it lies in (positions along the edge arrays; a value outside them is off the grid). Vectorised over every segment.
    since: 0.6.2."""
    xs, ys = np.asarray(xs, dtype=np.float64), np.asarray(ys, dtype=np.float64)
    return _segment_pieces(
        xs[:-1], ys[:-1], xs[1:], ys[1:], np.asarray(x_edges, dtype=np.float64), np.asarray(y_edges, dtype=np.float64)
    )  # fmt: skip


def _lon(x: np.ndarray) -> np.ndarray:
    return (np.asarray(x, dtype=np.float64) + 180.0) % 360.0 - 180.0


def piece_lengths(x0, y0, x1, y1, geod=None, unit: float = 1.0) -> np.ndarray:
    """The length in metres of each piece from ``(x0, y0)`` to ``(x1, y1)``: geodesic on ``geod``'s ellipsoid for
    longitude and latitude in degrees (``geod`` a ``pyproj.Geod``), else planar times ``unit`` (metres per axis unit).
    since: 0.6.2."""
    x0, y0, x1, y1 = (np.asarray(v, dtype=np.float64) for v in (x0, y0, x1, y1))
    if geod is None:
        return np.hypot(x1 - x0, y1 - y0) * unit
    if not x0.size:
        return np.zeros(0)
    return np.asarray(geod.inv(_lon(x0), y0, _lon(x1), y1)[2], dtype=np.float64)


# --- the grid -------------------------------------------------------------------------------------------------------


@functools.lru_cache(maxsize=16)
def _metric(crs: str):
    """``(geod, unit)``: the ``pyproj.Geod`` of a geographic grid's ellipsoid (``unit`` 1), or ``(None, metres per axis
    unit)`` of a projected one."""
    from databricks.labs.gbx.core.crs import projected_unit_metres, to_pyproj_crs

    pp = to_pyproj_crs(crs)
    if pp.is_geographic:
        return pp.get_geod(), 1.0
    return None, float(projected_unit_metres(crs) or 1.0)


def _edges_of(grid, x_range):
    """``(x_edges, y_edges, x_order, y_order, nx, ny, wraps)``: the grid's cell edges ascending, along y and along x (a
    wrapping longitude repeated over the periods ``x_range`` reaches), and the stored index of each ascending cell.
    """
    ey, ex = _zonal._grid_edges(grid)
    y_e = np.append(ey.lo_s, ey.hi_s[-1])
    x_e = np.append(ex.lo_s, ex.hi_s[-1])
    if ex.period is not None:
        p, e0 = ex.period, float(ex.lo_s[0])
        k0 = int(math.floor((x_range[0] - e0) / p))
        k1 = int(math.floor((x_range[1] - e0) / p))
        x_e = np.concatenate([*(x_e[:-1] + k * p for k in range(k0, k1 + 1)), [x_e[-1] + k1 * p]])  # fmt: skip
    return (
        x_e,
        y_e,
        ex.order,
        ey.order,
        ex.lo_s.size,
        ey.lo_s.size,
        ex.period is not None,
    )


# --- lines: parts, runs, samples ------------------------------------------------------------------------------------


def _unwrap_line(line):
    """``line`` (LINESTRING or MULTILINESTRING of longitude and latitude) as one piece of the plane across the
    antimeridian: each part continuous (``_zonal._unwrap_ring``), the parts carried to within 180 degrees of the first.
    """
    import shapely

    parts, ref = [], None
    for part in shapely.get_parts(line):
        if part.is_empty:
            continue
        c, _ = _zonal._unwrap_ring(np.asarray(part.coords))
        mean = float(c[:, 0].mean())
        ref = mean if ref is None else ref
        c[:, 0] -= 360.0 * round((mean - ref) / 360.0)
        parts.append(shapely.LineString(c))
    return parts[0] if len(parts) == 1 else shapely.MultiLineString(parts)


def _refuse(seen: str) -> str:
    return (
        f"gbx_zarr_sample_lines takes LINESTRING or MULTILINESTRING geometries; got {seen}. "
        "Fix: use gbx_zarr_sample for points or gbx_zarr_zonal_stats for polygons."
    )


def _check_kinds(values) -> None:
    """``ValueError`` for a geometry among ``values`` that is not a LINESTRING or MULTILINESTRING, or whose embedded
    SRID is not a CRS."""
    import shapely

    geoms = _sample._parse(values)
    geoms[shapely.is_empty(geoms)] = None
    found = shapely.get_type_id(geoms)
    wrong = (found >= 0) & ~np.isin(found, (1, 5))
    if wrong.any():
        raise ValueError(_refuse(geoms[wrong][0].geom_type.upper()))
    srid = shapely.get_srid(geoms)
    for k in np.unique(srid[(found >= 0) & (srid > 0)]):
        _sample._resolve(
            int(k), None
        )  # a CRS that cannot be read is an argument mistake: ValueError, here


@dataclasses.dataclass(frozen=True)
class _Runs:
    """Samples of the parts of some lines, in order along each part: ``part`` the part, ``dist`` the distance from the
    part's start to the sample, ``length`` its length, ``x`` and ``y`` where it is (the grid's CRS). ``total`` is the
    length of each part."""

    part: np.ndarray
    dist: np.ndarray
    length: np.ndarray
    x: np.ndarray
    y: np.ndarray
    total: np.ndarray


def _segments(parts):
    """``(x0, y0, x1, y1, owner)``: the segments of the line ``parts`` (each between two vertices of a part) and the part
    each belongs to."""
    import shapely

    xy, idx = shapely.get_coordinates(parts, return_index=True)
    ok = idx[1:] == idx[:-1]
    a, b = xy[:-1][ok], xy[1:][ok]
    return a[:, 0], a[:, 1], b[:, 0], b[:, 1], idx[:-1][ok]


def _cell_runs(grid, x0, y0, x1, y1, owner, n_parts) -> _Runs:
    """One sample for each run of pieces of one cell along a part: its middle by length, its length the run's."""
    geod, unit = _metric(grid.crs)
    reach = (
        (min(x0.min(), x1.min()), max(x0.max(), x1.max())) if x0.size else (0.0, 0.0)
    )
    x_e, y_e, x_order, y_order, nx, ny, wraps = _edges_of(grid, reach)
    seg, t0, t1, rj, cj = _segment_pieces(x0, y0, x1, y1, x_e, y_e)
    inside = (rj >= 0) & (rj < ny) & (wraps | ((cj >= 0) & (cj < nx)))
    row = np.where(inside, y_order[np.clip(rj, 0, ny - 1)], -1)
    col = np.where(inside, x_order[np.clip(cj % nx if wraps else cj, 0, nx - 1)], -1)
    ax, ay = x0[seg] + t0 * (x1 - x0)[seg], y0[seg] + t0 * (y1 - y0)[seg]
    bx, by = x0[seg] + t1 * (x1 - x0)[seg], y0[seg] + t1 * (y1 - y0)[seg]
    length = piece_lengths(ax, ay, bx, by, geod, unit)
    part = owner[seg]
    cell = np.where(inside, row * nx + col, -1)
    new = np.concatenate([[True], (part[1:] != part[:-1]) | (cell[1:] != cell[:-1])])
    starts = np.flatnonzero(new)
    stops = np.append(starts[1:], part.size)
    before = (
        np.cumsum(length) - length
    )  # distance along the batch to the start of each piece
    run_len = np.add.reduceat(length, starts) if length.size else np.zeros(0)
    run_part = part[starts]
    first_of_part = np.flatnonzero(np.concatenate([[True], part[1:] != part[:-1]]))
    base = np.zeros(n_parts)
    base[part[first_of_part]] = before[first_of_part]
    run_before = before[starts]
    middle = run_before + run_len / 2
    ends = before + length
    at = np.clip(np.searchsorted(ends, middle, side="left"), starts, stops - 1)
    u = np.where(
        length[at] > 0,
        (middle - before[at]) / np.where(length[at] > 0, length[at], 1.0),
        0.5,
    )
    t = t0[at] + np.clip(u, 0.0, 1.0) * (t1[at] - t0[at])
    s = seg[at]
    return _Runs(
        run_part,
        run_before - base[run_part] + run_len / 2,
        run_len,
        x0[s] + t * (x1 - x0)[s],
        y0[s] + t * (y1 - y0)[s],
        np.bincount(part, weights=length, minlength=n_parts),
    )  # fmt: skip


def _spacing_runs(grid, x0, y0, x1, y1, owner, n_parts, spacing: float) -> _Runs:
    """A sample every ``spacing`` metres along each part from its start (the geodesic of each segment on a geographic grid,
    the plane on a projected one), then its end point. ``length`` is the spacing, the end point's the distance from the
    sample before it; a part of no length is one sample of length 0."""
    geod, unit = _metric(grid.crs)
    az = None
    if geod is not None:
        az, _, seglen = geod.inv(_lon(x0), y0, _lon(x1), y1)
        az, seglen = np.asarray(az), np.asarray(seglen)
    else:
        seglen = np.hypot(x1 - x0, y1 - y0) * unit
    cum = np.cumsum(seglen)
    seg_start = cum - seglen
    total = np.bincount(owner, weights=seglen, minlength=n_parts)
    parts = np.unique(owner)
    first = np.searchsorted(owner, parts, side="left")
    last = np.searchsorted(owner, parts, side="right") - 1
    tot = total[parts]
    regular = np.maximum(np.ceil(tot / spacing - 1e-9).astype(np.int64), 1)
    has_end = tot > 0
    count = regular + has_end
    part_of = np.repeat(np.arange(parts.size), count)
    k = np.arange(part_of.size) - np.repeat(np.cumsum(count) - count, count)
    is_end = has_end[part_of] & (k == count[part_of] - 1)
    dist = np.where(is_end, tot[part_of], k * spacing)
    length = np.where(is_end, tot[part_of] - (k - 1) * spacing, spacing)
    length = np.where(has_end[part_of], length, 0.0)
    g = seg_start[first][part_of] + dist
    s = np.clip(np.searchsorted(cum, g, side="right"), first[part_of], last[part_of])
    off = np.clip(g - seg_start[s], 0.0, seglen[s])
    if geod is not None:
        px, py, _ = geod.fwd(_lon(x0[s]), y0[s], az[s], off)
        px, py = np.asarray(px), np.asarray(py)
    else:
        frac = np.divide(off, seglen[s], out=np.zeros(s.size), where=seglen[s] > 0)
        px, py = x0[s] + frac * (x1 - x0)[s], y0[s] + frac * (y1 - y0)[s]
    start, finish = k == 0, is_end  # the ends are the vertices themselves
    px = np.where(start, x0[first[part_of]], np.where(finish, x1[last[part_of]], px))
    py = np.where(start, y0[first[part_of]], np.where(finish, y1[last[part_of]], py))
    return _Runs(parts[part_of], dist, length, px, py, total)


def _sample_rows(grid, geoms, at: str, spacing: float | None):
    """``(line, sample, distance, length, x, y)`` for the lines ``geoms`` (all present, in the grid's CRS): a row for each
    sample, ``line`` the position in ``geoms``, ``sample`` counting along the line and across its parts, ``distance``
    the length of the line (its parts, one after the other) up to the sample."""
    import shapely

    parts, owner_line = shapely.get_parts(geoms, return_index=True)
    x0, y0, x1, y1, owner = _segments(parts)
    if not x0.size:
        z = np.zeros(0)
        return np.zeros(0, np.int64), np.zeros(0, np.int64), z, z, z, z
    if at == "cells":
        runs = _cell_runs(grid, x0, y0, x1, y1, owner, parts.size)
    else:
        runs = _spacing_runs(grid, x0, y0, x1, y1, owner, parts.size, spacing)
    line = owner_line[runs.part]
    first_run = np.searchsorted(line, line, side="left")
    sample = np.arange(line.size) - first_run
    done = np.cumsum(runs.total) - runs.total  # length before each part along the batch
    first_part = np.searchsorted(owner_line, owner_line, side="left")
    carried = done - done[first_part]  # ... and before it along its own line
    return line, sample, carried[runs.part] + runs.dist, runs.length, runs.x, runs.y


def _estimates(grid, geoms, at: str, spacing: float | None) -> np.ndarray:
    """About how many samples each line makes (to cut a batch of lines before the samples are built)."""
    import shapely

    size = shapely.length(geoms)
    n = shapely.get_num_coordinates(geoms) + 2.0
    if at == "cells":
        steps = [s for s in (_zonal._cell_size(grid.y), _zonal._cell_size(grid.x)) if s]
        return np.ceil(2.0 * size / (min(steps) if steps else 1.0)) + n
    geod, unit = _metric(grid.crs)
    return np.ceil(size * (_M_PER_DEGREE if geod is not None else unit) / spacing) + n


def _wkb_4326(grid, x: np.ndarray, y: np.ndarray) -> pa.Array:
    """The points ``(x, y)`` of the grid's CRS as WKB in EPSG:4326, a longitude within -180..180 (the output
    ``sample_geom``: where the sample is, not where it is read, which is ``_wkb_grid``).
    """
    import shapely

    from databricks.labs.gbx.core.crs import crs_equal, get_transformer

    if not crs_equal(grid.crs, "EPSG:4326"):
        x, y = _sample._move(get_transformer(grid.crs, "EPSG:4326"), x, y)
    pts = shapely.points(_lon(x), np.asarray(y, dtype=np.float64))
    return pa.array(list(shapely.to_wkb(pts)), type=pa.binary())


def _wkb_grid(x: np.ndarray, y: np.ndarray) -> pa.Array:
    """The points ``(x, y)`` as WKB, as they are: in the grid's CRS and its own longitude (0..360 stays 0..360, a
    sample at exactly 180 stays 180), so the read finds the cell the line was cut in."""
    import shapely

    pts = shapely.points(
        np.asarray(x, dtype=np.float64), np.asarray(y, dtype=np.float64)
    )
    return pa.array(list(shapely.to_wkb(pts)), type=pa.binary())


def _batch_bytes() -> int:
    """The bytes a batch of samples may hold: a share of the memory budget (``_read._budget_bytes()``)."""
    return max(1, _read._budget_bytes() // _BATCH_SHARE)


def _expand(grid, crs, at: str, spacing, values, widths):
    """Yield ``(take, columns)`` for each group of the lines ``values``: their rows as samples, ``take`` the position in
    ``values`` of each row's line, ``columns`` its ``sample``, ``distance_m``, ``length_m``, ``sample_geom`` and the read
    position (Arrow). A group holds at most ``_BATCH_SAMPLES`` samples and ``_batch_bytes()`` bytes by the estimate of
    each line's samples (``widths``: the bytes of each line's own columns, which every sample repeats), and a group is
    cut again by its real rows (a long line is cut across batches, each row standing alone). A line that is missing, empty, unmovable or has no sample is one row with ``NULL``
    in all five, in the last group.
    """
    import shapely

    geoms, _ = _zonal._grid_geoms(grid, values, crs, (1, 5), _refuse, _unwrap_line)
    live = np.flatnonzero(~shapely.is_missing(geoms))
    done = np.zeros(len(values), dtype=bool)
    groups = []
    if live.size:
        n = _estimates(grid, geoms[live], at, spacing)
        weight = np.maximum(
            n / _BATCH_SAMPLES,
            n * (np.asarray(widths)[live] + _ROW_BYTES) / _batch_bytes(),
        )
        groups = _zonal._groups(weight, 1.0)
    for lo, hi in groups:
        line, sample, dist, length, x, y = _sample_rows(
            grid, geoms[live[lo:hi]], at, spacing
        )
        take = live[lo:hi][line]
        done[take] = True
        new = [
            pa.array(sample.astype(np.int32)),
            pa.array(dist),
            pa.array(length),
            _wkb_4326(grid, x, y),
            _wkb_grid(x, y),
        ]
        # the estimate cut the lines into groups; the samples are known now, so a group (a single long line too) is
        # cut again where its real rows reach the bound. Each row stands alone, so a line may be cut anywhere.
        cost = np.maximum(
            1.0 / _BATCH_SAMPLES,
            (np.asarray(widths)[take] + _ROW_BYTES) / _batch_bytes(),
        )
        if cost.sum() <= 1.0:
            yield take, new
            continue
        for a, b in _zonal._groups(cost, 1.0):
            yield take[a:b], [col.slice(a, b - a) for col in new]
    empty = np.flatnonzero(~done)
    if empty.size or not groups:
        types = (pa.int32(), pa.float64(), pa.float64(), pa.binary(), pa.binary())
        yield empty, [pa.nulls(empty.size, type=t) for t in types]


def _lines_task(grid, crs, at: str, spacing, geom_col: str):
    """The ``mapInArrow`` function that turns lines into samples: a batch of samples for each group of lines (see
    ``_expand``), the lines' own columns repeated and the new ones after them."""

    @_sample._marks_refusals
    def run(batches):
        for batch in batches:
            values = batch.column(geom_col).to_pylist()
            rows = max(batch.num_rows, 1)
            own = (batch.nbytes - batch.column(geom_col).nbytes) / rows
            widths = own + np.array(
                [len(v) if v is not None else 0 for v in values], dtype=np.float64
            )
            for take, new in _expand(grid, crs, at, spacing, values, widths):
                index = pa.array(take)
                yield pa.RecordBatch.from_arrays(
                    [batch.column(i).take(index) for i in range(batch.num_columns)]
                    + new,
                    names=[*batch.schema.names, *_NEW, _POS],
                )

    return run


def _kinds_task(geom_col: str):
    """The ``mapInArrow`` function of the pre-pass: a row naming the first geometry that is not a line, else none."""

    def run(batches):
        for batch in batches:
            try:
                _check_kinds(batch.column(geom_col).to_pylist())
            except ValueError as e:
                yield pa.RecordBatch.from_arrays(
                    [pa.array([str(e)])], names=["refusal"]
                )

    return run


# --- the function ---------------------------------------------------------------------------------------------------


def _check_line_args(at, spacing_m, method) -> None:
    if at not in _AT:
        raise ValueError(
            f"at={at!r} is not a way to sample a line. Fix: pass at='cells' (a sample for each cell the line crosses) "
            "or at='spacing' (a sample every spacing_m metres)."
        )
    if at == "spacing":
        ok = (
            isinstance(spacing_m, (int, float, np.integer, np.floating))
            and not isinstance(spacing_m, bool)
            and math.isfinite(spacing_m)
            and spacing_m > 0
        )
        if not ok:
            raise ValueError(
                f"spacing_m={spacing_m!r} is not a positive distance in metres, and at='spacing' needs one. "
                "Fix: pass spacing_m=<metres>, such as spacing_m=1000."
            )
    elif spacing_m is not None:
        raise ValueError(
            f"spacing_m={spacing_m!r} is the step of at='spacing', and at='cells' samples each cell the line crosses. "
            "Fix: drop spacing_m, or pass at='spacing'."
        )
    if method not in _sample._METHODS:
        raise ValueError(
            f"method={method!r} is not a sampling method. Fix: pass method='nearest' or method='bilinear'."
        )
    if method == "bilinear" and at == "cells":
        raise ValueError(
            "method='bilinear' blends the four cells around a point, and at='cells' samples each cell the line "
            "crosses. Fix: use at='spacing', or method='nearest'; a cell's value is the cell."
        )


def gbx_zarr_sample_lines(
    spark,
    lines_df,
    source: str,
    *,
    geom_col: str = "geom",
    crs=None,
    at: str = "cells",
    spacing_m: float | None = None,
    method: str = "nearest",
    variables=None,
    sel=None,
    at_cols: dict | None = None,
    at_method: str | dict = "nearest",
    at_tolerance: dict | None = None,
    level=None,
    resolution=None,
    grid_crs=None,
    valid_time=False,
    version_as_of=None,
    timestamp_as_of=None,
    access: str = "auto",
    use_zarr_fill_value_as_mask: bool | None = None,
    version_col: str | None = None,
):
    """Sample a Zarr store along the lines of a DataFrame (since 0.6.2).

    ``lines_df`` has a LINESTRING or MULTILINESTRING column ``geom_col`` (WKB, EWKB, WKT or EWKT; an embedded SRID wins
    over ``crs``, and a line with neither is taken to be in the store's CRS). A line is moved to the CRS of the store's
    grid after its edges are densified to a quarter of a cell, so a line in EPSG:5070 can be read from a cube in
    EPSG:4326 and keeps its curve. Any other geometry raises ``ValueError``. ``source``, ``variables``, ``sel``,
    ``level``, ``resolution``, ``grid_crs``, ``valid_time``, ``version_as_of``, ``timestamp_as_of``, ``access`` and
    ``use_zarr_fill_value_as_mask`` are as in ``gbx_zarr_sample``, and so are ``at_cols``, ``at_method`` and
    ``at_tolerance``: with ``at_cols`` each line is read at its own label (a pipeline's inspection date, say) and is not
    repeated for that dimension.

    ``at`` is how the line is cut into samples:

    - ``"cells"`` (the default): one sample for each cell the line passes through. The sample sits at the middle, by
      length, of the line's part inside the cell (pieces of one cell that follow one another along the line are one
      sample), and ``length_m`` is that part's length, so the length-weighted mean along a line is one SQL aggregate,
      ``SUM(v * length_m) / SUM(length_m)``, and ``SUM(length_m)`` is the line's length. A line that leaves a cell
      and comes back has a sample for each visit. A part of the line off the grid is one sample with no value, so
      ``length_m`` still adds up to the line. Each segment of the line is taken as straight in the grid's x and y (in
      lon/lat on a geographic grid; for a line moved from another CRS, after the quarter-cell densify), which is how it crosses the cells; only the
      lengths are geodesic.
    - ``"spacing"``: a sample every ``spacing_m`` metres from the start of each part, along the geodesic of a geographic
      grid (the shortest path on the ellipsoid, which is not the straight lon/lat line ``"cells"`` follows) and the
      plane of a projected one, then the end point. ``length_m`` is ``spacing_m``, the last sample's the distance from
      the one before it. So ``SUM(length_m)`` is not the line's length here: each part counts one ``spacing_m`` too
      many (its first sample stands for a step before the start). The line's length is ``MAX(distance_m)`` (a
      MULTILINESTRING's parts one after the other), and ``AVG(v)`` is the mean of the samples (a regular walk, with a
      short last step; for a length-weighted mean use ``"cells"``). ``method`` may be ``"bilinear"`` here (as in ``gbx_zarr_sample``: the four cells
      around the sample, weighted); with ``"cells"`` it may not (a cell's value is the cell).

    The result has every column of ``lines_df``, then ``sample INT`` (0-based along the line, continuing across the parts
    of a MULTILINESTRING), ``distance_m DOUBLE`` (from the line's start to the sample, the parts of a MULTILINESTRING
    one after the other, the gaps between them not counted), ``length_m DOUBLE`` and ``sample_geom BINARY`` (a WKB point
    in EPSG:4326, longitude in -180..180: where the sample is, whatever the store's longitude convention, which
    is the one it is read in: a line at 185 east reads a store of 170..195 at 185, and a line ending at 180 reads the
    cell at 180 of a 0..360 store), then a column for each dimension that ``sel`` leaves in (one row for each sample and step), then the
    variables, as in ``gbx_zarr_sample``, then ``version_col`` if given. A line that is missing, empty, or has a vertex
    that cannot be moved to the grid's CRS is one row with ``NULL`` in ``sample``, ``distance_m``, ``length_m``,
    ``sample_geom`` and the variables.

    Lengths are geodesic metres (``pyproj.Geod`` on the grid's ellipsoid, between the ends of each piece) for a geographic
    grid and planar metres (axis units converted) for a projected one. A line that crosses the antimeridian of a grid
    whose longitude wraps is one line: an edge of more than 180 degrees of longitude is taken the short way round, so
    a line wider than that needs a vertex at least every 180 degrees. A line to a pole follows the pole row of the
    grid (a row centred on a pole is half a cell).

    Refusals are a ``ValueError`` that ends in ``Fix:`` (an argument: ``at``, ``spacing_m``, ``method``, a geometry that is
    not a line, a column the result adds) or a ``ZarrError`` (the store).

    A task builds the samples of a group of lines at a time, not of all its lines, and hands them on in batches that
    stay under a bound (200,000 samples, and an eighth of the memory budget counting the bytes of every column of the
    line, which each of its samples repeats). A long line is cut across batches, its ``sample`` and ``distance_m``
    still counting along the whole line. Only one sample whose own row is wider than the bound (a ``geom`` of that
    size) is a batch over it.

    Up to 100,000 lines are collected, checked, and cut into samples by one Spark job. Above that, ``lines_df`` is read
    more than once, so it must be deterministic. The samples are read as ``gbx_zarr_sample`` reads points: one read a
    chunk, on the driver when they are few and small, otherwise in Spark tasks.

    Warehouse: this builds files-derived data, so it runs in a notebook or a job, not on a SQL warehouse. Write the
    result with ``df.write.saveAsTable(...)``: the exposure table (a pipeline's hours, say) is what a warehouse queries
    with SQL, from ``length_m``.
    """
    _check_line_args(at, spacing_m, method)
    if at_cols is None and (at_method != "nearest" or at_tolerance is not None):
        raise ValueError(
            "at_method and at_tolerance say how at_cols labels are read, and at_cols is not set. "
            "Fix: pass at_cols={<dimension>: <column>}, or drop them."
        )
    check_access(access)
    if access == "direct" and classify_source(source) == "path":
        raise plain_direct_error(source)
    check_version_args(version_as_of, timestamp_as_of)
    _check_mask_flag(use_zarr_fill_value_as_mask)
    if geom_col not in lines_df.columns:
        raise ValueError(
            f"lines_df has no column {geom_col!r} (it has {lines_df.columns}). "
            "Fix: pass geom_col=<the geometry column>."
        )
    from pyspark.sql import types as T

    if not isinstance(lines_df.schema[geom_col].dataType, (T.BinaryType, T.StringType)):
        raise ValueError(
            f"column {geom_col!r} is {lines_df.schema[geom_col].dataType.simpleString()}, not a geometry. "
            "Fix: pass WKB/EWKB (BINARY) or WKT/EWKT (STRING) lines."
        )
    if crs is not None:
        _sample._resolve(None, crs)
    used = sorted(c for c in lines_df.columns if c.startswith(_sample._RESERVED))
    if used:
        raise ValueError(
            f"lines_df has column(s) {used}, whose names are reserved: the sample uses the prefix "
            f"{_sample._RESERVED!r} for its own columns. Fix: rename them in lines_df."
        )
    clash = sorted(n for n in (*_NEW, _POS) if n in lines_df.columns)
    if clash:
        raise ValueError(
            f"lines_df already has column(s) {clash}, which the result adds. Fix: rename them in lines_df."
        )
    src, cfg, weighted = _sample._plan_points(
        spark, lines_df, source, crs=crs, variables=variables, sel=sel, method=method,
        version_as_of=version_as_of, timestamp_as_of=timestamp_as_of, access=access,
        use_zarr_fill_value_as_mask=use_zarr_fill_value_as_mask, level=level, resolution=resolution,
        grid_crs=grid_crs, valid_time=valid_time, key_col=None, at_cols=at_cols, at_method=at_method,
        at_tolerance=at_tolerance,
    )  # fmt: skip

    limit = _sample._POINT_LIMIT
    rows = lines_df.limit(limit + 1).collect()
    if len(rows) <= limit:
        _check_kinds([r[geom_col] for r in rows])
        base = spark.createDataFrame(rows, lines_df.schema)  # the lines the checks saw
    else:
        found = (
            lines_df.select(geom_col)
            .mapInArrow(_kinds_task(geom_col), "refusal string")
            .limit(1)
            .collect()
        )
        if found:
            raise ValueError(found[0]["refusal"])
        base = lines_df
    out_schema = T.StructType(
        [
            *lines_df.schema.fields,
            T.StructField("sample", T.IntegerType()),
            T.StructField("distance_m", T.DoubleType()),
            T.StructField("length_m", T.DoubleType()),
            T.StructField("sample_geom", T.BinaryType()),
            T.StructField(_POS, T.BinaryType()),
        ]
    )
    samples = base.mapInArrow(
        _lines_task(cfg.grid, cfg.crs, at, spacing_m, geom_col), out_schema
    )
    cfg = dataclasses.replace(
        cfg, crs=cfg.grid.crs
    )  # the read positions are in the grid's own CRS
    with _sample._refusals_as_value_errors():
        out = _sample._sample_planned(
            spark, samples, _POS, src, cfg, weighted, None, version_col, what="lines_df"
        )
    return out.drop(_POS)
