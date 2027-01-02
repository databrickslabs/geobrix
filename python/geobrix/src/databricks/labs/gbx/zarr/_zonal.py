"""``gbx_zarr_zonal_stats``: statistics of a Zarr store over the polygons of a DataFrame, one row per zone and step.

A zone is the cells it touches, each weighted by the share of its area inside the zone. The cells are read as the
sampler reads points (``_sample._sample_points``: one read per chunk, dense boxes, time slabs) and folded to the
mergeable partial state of ``_weighted``, so a zone that spans chunks, tasks or batches gives the one-pass answer.

1. **Move.** Each zone is read like a point (WKB, EWKB, WKT, EWKT; an embedded SRID wins over ``crs``) and moved to
   the grid's CRS, its edges densified first (a quarter cell) so they keep their shape.
2. **Weigh.** ``zone_weights``: the grid rows and columns the zone's bounds cover, the cell boxes as one array, and
   ``f`` the share of each cell inside the zone: whole for a cell the zone contains, one vectorised
   ``shapely.intersection`` for the rest. A cell is kept when ``f`` is above ``_MIN_F``. A zone's cells of one chunk
   travel as one box of ``f`` (a dense array) when they fill ``_DENSE`` of it, and as a row a cell otherwise.
3. **Read and fold.** Pieces are grouped by chunk (``repartition(N, uid)``) and read once. A zone whose cells lie in
   one chunk is finished in its task; the others send partial states to one ``groupBy``.
4. **Finish.** ``_weighted.finish`` makes every statistic from the merged state.

since: 0.6.2
"""

from __future__ import annotations

import dataclasses
import functools
import math
from dataclasses import dataclass

import numpy as np
import pyarrow as pa

from databricks.labs.gbx.zarr import _read, _sample, _weighted
from databricks.labs.gbx.zarr._access import bounded_closure
from databricks.labs.gbx.zarr._meta import _check_mask_flag
from databricks.labs.gbx.zarr._read import (
    _TABLE_ARROW,
    _choose_variables,
    _cube_selection,
    _open_source,
    _spark_type,
    _task_slots,
    check_access,
    check_version_args,
    classify_source,
    plain_direct_error,
    resolve_level,
    source_access,
    store_version,
)
from databricks.labs.gbx.zarr._tiles import check_grid_crs
from databricks.labs.gbx.zarr.errors import ZarrUnsupported

__all__ = ["STATS", "cell_areas", "gbx_zarr_zonal_stats", "zone_weights"]

STATS = _weighted.STATS  # ("mean", "min", "max", "sum", "count", "coverage")

_EARTH_RADIUS_M = 6371008.8  # the mean radius a spherical cell area is taken on
_MIN_F = 1e-9  # a cell holding less of the zone than this (the rounding of a shared edge) is not touched by it
_TURN_SLACK = 1e-9  # degrees of longitude a zone may fall short of 360 by rounding alone and still span a whole turn
_DENSE = 0.1  # a zone's cells of one chunk travel as a box when they fill at least this share of it
_BLOCK_MIN = 16  # ... and are at least this many (fewer are as cheap as rows)
_SOLO_CELLS = (
    20_000  # a zone of more cells is merged by the groupBy, so no task holds all of it
)
_DRIVER_CELLS = 250_000  # the driver weighs the zones itself only when their bounds cover no more cells than this
_BOX_BYTES = (
    256  # working bytes of one cell box while its share of the zone is computed
)
_CELL_WORK = 128  # working bytes of one weighted cell in a task (its row, column, weight, unit, key and values)

_NEED_FIELDS = {
    "mean": ("sum_wv", "sum_w"),
    "sum": ("sum_w",),
    "min": ("min", "count", "sum_w"),
    "max": ("max", "count", "sum_w"),
    "count": ("count",),
    "coverage": ("sum_w", "sum_w_all"),
}
_SUM_F = "sum_fv"  # the sum of f * v: the state ``sum`` needs besides ``sum_w`` (which says where there is no data)
_BW, _BF, _NC, _OW = (
    "__gbx_bw",
    "__gbx_bf",
    "__gbx_nc",
    "__gbx_ow",
)  # box width, the box's ``f`` values, cells the zone touches, the zone's weight outside the grid


def _fields_of(stats) -> tuple[str, ...]:
    """The state fields ``stats`` need, in ``_weighted.STATE`` order."""
    need = {f for s in stats for f in _NEED_FIELDS[s]}
    return tuple(f for f in _weighted.STATE if f in need)


# --- the grid's cells as intervals ----------------------------------------------------------


@dataclass(frozen=True)
class _Edges:
    """The cells of one axis as intervals on the axis: ``lo`` and ``hi`` by stored index, and ascending (``lo_s``,
    ``hi_s``) with ``order`` the stored index of each. A wrapping axis (a global longitude) repeats every ``period``.
    """

    lo: np.ndarray
    hi: np.ndarray
    lo_s: np.ndarray
    hi_s: np.ndarray
    order: np.ndarray
    period: float | None

    def span(self, a: float, b: float) -> tuple[np.ndarray, np.ndarray]:
        """``(index, shift)``: the stored index of every cell that holds a positive share of ``(a, b)``, and how far
        the cell lies from where it is stored (``k * period`` on a wrapping axis, else 0).
        """
        if not (math.isfinite(a) and math.isfinite(b)):
            return np.zeros(0, np.int64), np.zeros(0)
        if self.period is None:
            j0 = int(np.searchsorted(self.hi_s, a, side="right"))
            j1 = int(np.searchsorted(self.lo_s, b, side="left"))
            j = np.arange(j0, max(j0, j1))
            return self.order[j], np.zeros(j.size)
        p, e0 = self.period, float(self.lo_s[0])
        found, shifts = [], []
        for k in range(
            int(math.floor((a - e0) / p)), int(math.floor((b - e0) / p)) + 1
        ):
            aa, bb = max(a - k * p, e0), min(b - k * p, e0 + p)
            if bb <= aa:
                continue
            j0 = int(np.searchsorted(self.hi_s, aa, side="right"))
            j1 = int(np.searchsorted(self.lo_s, bb, side="left"))
            j = np.arange(j0, max(j0, j1))
            found.append(self.order[j])
            shifts.append(np.full(j.size, k * p))
        if not found:
            return np.zeros(0, np.int64), np.zeros(0)
        return np.concatenate(found), np.concatenate(shifts)


def _axis_edges(axis: _sample._AxisMap, width: float, latitude: bool = False) -> _Edges:
    """The cells of ``axis`` as intervals. A ``latitude`` axis of a geographic grid is cut at the poles (a row centred
    on a pole is half a cell), here once, so the cell's share of the zone and its area weight see the same edges.
    """
    labels = np.asarray(axis.labels, dtype=np.float64)
    n = labels.size
    ascending = n < 2 or labels[0] <= labels[-1]
    num = labels if ascending else labels[::-1]
    if n == 1:
        e = np.array([num[0] - width / 2, num[0] + width / 2])
    else:
        mid = (num[1:] + num[:-1]) / 2
        if axis.origin is not None:  # the first and last cell meet across the seam
            first = (num[-1] - _sample._PERIOD + num[0]) / 2
            last = (num[-1] + num[0] + _sample._PERIOD) / 2
        else:
            first = num[0] - (num[1] - num[0]) / 2
            last = num[-1] + (num[-1] - num[-2]) / 2
        e = np.concatenate([[first], mid, [last]])
    if latitude:
        e = np.clip(e, -90.0, 90.0)
    order = np.arange(n) if ascending else np.arange(n)[::-1]
    lo, hi = np.empty(n), np.empty(n)
    lo[order], hi[order] = e[:-1], e[1:]
    return _Edges(
        lo,
        hi,
        e[:-1],
        e[1:],
        order,
        _sample._PERIOD if axis.origin is not None else None,
    )


def _cell_size(axis: _sample._AxisMap) -> float | None:
    d = np.abs(np.diff(axis.labels))
    return float(np.median(d)) if d.size else None


def _grid_edges(grid: _sample._Grid) -> tuple[_Edges, _Edges]:
    """The cell intervals along y and x. An axis of one cell has no spacing of its own: it takes the other axis's."""
    sy, sx = _cell_size(grid.y), _cell_size(grid.x)
    if sy is None and sx is None:
        raise ZarrUnsupported(
            "the grid has one cell, so its cells have no size to weigh a zone by",
            fix="use a store with at least two coordinates along one of its axes",
        )
    return (
        _axis_edges(grid.y, sy or sx, _geographic(grid.crs)),
        _axis_edges(grid.x, sx or sy),
    )


@functools.lru_cache(maxsize=32)
def _geographic(crs: str) -> bool:
    from databricks.labs.gbx.core.crs import to_pyproj_crs

    return bool(to_pyproj_crs(crs).is_geographic)


def cell_areas(grid: _sample._Grid, rows) -> np.ndarray:
    """The area weight of each grid row's cells: m2 on the sphere for a geographic grid (cells shrink toward the
    poles), 1 for a projected one (a constant cancels in a mean). since: 0.6.2."""
    rows = np.asarray(rows)
    if not _geographic(grid.crs):
        return np.ones(rows.shape, dtype=np.float64)
    ey, ex = _grid_edges(grid)
    south, north = np.radians(ey.lo[rows]), np.radians(ey.hi[rows])
    dlon = np.radians(float(np.median(ex.hi_s - ex.lo_s)))
    return _EARTH_RADIUS_M**2 * dlon * (np.sin(north) - np.sin(south))


# --- zones: parse, move to the grid, weigh the cells ---------------------------------------------


def _move_zones(forward, back, zones: np.ndarray, quarter: float) -> np.ndarray:
    """``zones`` (in the source CRS) in the grid's CRS: edges densified to a quarter cell (``quarter``, in the grid's
    units, measured back in the source's at each zone) so a straight edge that bends in the grid keeps its shape.
    """
    import shapely

    b = shapely.bounds(zones)
    cx, cy = (b[:, 0] + b[:, 2]) / 2, (b[:, 1] + b[:, 3]) / 2
    gx, gy = (np.atleast_1d(v) for v in _sample._move(forward, cx, cy))
    ex_, ey_ = (np.atleast_1d(v) for v in _sample._move(back, gx + quarter, gy))
    nx_, ny_ = (np.atleast_1d(v) for v in _sample._move(back, gx, gy + quarter))
    reach = np.minimum(np.hypot(ex_ - cx, ey_ - cy), np.hypot(nx_ - cx, ny_ - cy))
    extent = np.maximum(b[:, 2] - b[:, 0], b[:, 3] - b[:, 1])
    seg = np.where(
        np.isfinite(reach) & (reach > 0),
        np.maximum(reach, extent / 10_000.0),
        extent + 1.0,  # no reach: leave the edges as they are
    )
    dense = shapely.segmentize(zones, seg)

    def move(c):
        x, y = _sample._move(forward, c[:, 0], c[:, 1])
        return np.column_stack([np.atleast_1d(x), np.atleast_1d(y)])

    return shapely.transform(dense, move)


def _unwrap_ring(c: np.ndarray) -> tuple[np.ndarray, int]:
    """``(ring, turns)``: the ring ``c`` (``(n, 2)`` lon/lat) with its longitudes made continuous, and how many full turns
    of longitude it makes. A step of more than 180 degrees between two vertices is the ring crossing the antimeridian,
    and is carried across by 360. A ring that does not close afterwards (``turns`` is not 0: its end is a turn of
    360 degrees from its start, east (positive) or west) goes round a pole."""
    dx = np.diff(c[:, 0])
    shift = np.concatenate(
        [
            [0.0],
            np.cumsum(np.where(dx > 180.0, -360.0, np.where(dx < -180.0, 360.0, 0.0))),
        ]
    )
    out = c.copy()
    out[:, 0] += shift
    return out, int(round(shift[-1] / 360.0))


def _close_to_pole(c: np.ndarray, turns: int) -> np.ndarray | None:
    """The ring ``c`` (unwrapped, ending a whole turn of longitude from where it started) closed through the pole it
    goes round: out along the meridian of its last vertex to the pole, back along the pole to the meridian of its first,
    and down to the start, which is the polar cap. The pole is the one on the side of the equator the ring lies on
    (the north for a ring across it). ``None`` for a ring that goes round more than once, which has no cap.
    """
    if abs(turns) != 1:
        return None
    pole = 90.0 if float(c[:, 1].mean()) >= 0.0 else -90.0
    return np.vstack([c, [[c[-1, 0], pole], [c[0, 0], pole], c[0]]])


def _area_of(geom) -> float:
    """The area of ``geom`` once it is valid: a ring that crosses itself is measured as the parts it encloses."""
    import shapely

    return float(shapely.area(geom if geom.is_valid else shapely.make_valid(geom)))


def _whole_turn(poly):
    """The parts of ``poly`` (a POLYGON whose exterior spans a whole turn of longitude or more, as written) within one
    turn from its western edge: the whole circle of longitude between its latitudes, and the polar cap where it
    reaches a pole. A box from -180 to 180 is this; one wider than a turn is cut, so no cell counts twice.
    """
    import shapely

    if not poly.is_valid:
        poly = shapely.make_valid(poly)
    west = float(poly.bounds[0])
    cut = shapely.intersection(poly, shapely.box(west, -90.0, west + 360.0, 90.0))
    return [
        p for p in shapely.get_parts(cut) if p.geom_type == "Polygon" and not p.is_empty
    ]


def _unwrap_zone(zone):
    """``zone`` (POLYGON or MULTIPOLYGON of longitude and latitude) as one piece of the plane where it crosses the
    antimeridian: each ring continuous (``_unwrap_ring``), the holes and parts carried to within 180 degrees of the
    first exterior ring, so a zone at 179.2 to 180.8 is 1.6 degrees wide rather than 358.4. An exterior ring that goes
    once round a pole is the cap around it (``_close_to_pole``); a hole that does is left as it is.

    A part whose exterior spans 360 degrees of longitude or more as written (to rounding) and does not wind round a
    pole is the whole circle between its latitudes, the polar cap where it reaches a pole (``_whole_turn``; since
    0.6.2): a box from -180 to 180, whose long edges taken the short way round fold onto one meridian. Any other zone
    that is left with no area raises ``ValueError``: it would weigh no cell, and read as a zone off the grid.
    """
    import shapely

    polys, ref = [], None
    for poly in shapely.get_parts(zone):
        written = np.asarray(poly.exterior.coords)
        ext, turns = _unwrap_ring(written)
        if turns:
            capped = _close_to_pole(ext, turns)
            ext = np.array(poly.exterior.coords) if capped is None else capped
        if not turns and float(np.ptp(written[:, 0])) >= 360.0 - _TURN_SLACK:
            whole = _whole_turn(poly)
            polys.extend(whole)
            if ref is None and whole:
                ref = float(np.mean(whole[0].exterior.coords, axis=0)[0])
            continue
        ref = float(ext[:, 0].mean()) if ref is None else ref
        k = 360.0 * round((float(ext[:, 0].mean()) - ref) / 360.0)
        holes = []
        for r in poly.interiors:
            h, spun = _unwrap_ring(np.asarray(r.coords))
            if spun:
                h = np.array(r.coords)
            h[:, 0] -= 360.0 * round(
                (float(h[:, 0].mean()) - float(ext[:, 0].mean())) / 360.0
            )
            holes.append(h)
        ext[:, 0] -= k
        for h in holes:
            h[:, 0] -= k
        polys.append(shapely.Polygon(ext, holes))
    out = (
        shapely.Polygon()
        if not polys
        else polys[0] if len(polys) == 1 else shapely.MultiPolygon(polys)
    )
    if _area_of(out) == 0.0:
        text = zone.wkt
        raise ValueError(
            f"gbx_zarr_zonal_stats: the zone {text[:120]}{' ...' if len(text) > 120 else ''} is over 180 degrees of "
            "longitude wide, and taken the short way round across the antimeridian (as each edge of a zone on a grid "
            "whose longitude wraps is) it has no area, so it would weigh no cell. Fix: for a zone round the whole "
            "globe give one ring from -180 to 180; split a zone that is meant to be over 180 degrees wide into parts "
            "each under 180 degrees wide; or check that its vertices run in order."
        )
    return out


def _grid_geoms(
    grid: _sample._Grid, values, crs, kinds, refuse, unwrap
) -> tuple[np.ndarray, np.ndarray]:
    """``(geoms, bad)``: the geometries of ``values`` as shapely geometries in the grid's CRS (``None`` for a missing,
    empty or unmovable one) and which of them are unmovable: a vertex that has no place in the grid's CRS (``bad``).
    An embedded SRID wins over ``crs``; one with neither is taken to be in the grid's CRS. A geometry whose type id is
    not in ``kinds`` raises ``ValueError(refuse(<its type>))``. On a grid whose longitude wraps, one that is over 180
    degrees wide is made one continuous piece by ``unwrap`` (an edge of more than 180 degrees of longitude is taken
    the short way round). Zones and lines both come through here."""
    import shapely

    from databricks.labs.gbx.core.crs import crs_equal, get_transformer

    geoms = _sample._parse(values)
    geoms[shapely.is_empty(geoms)] = None
    found = shapely.get_type_id(geoms)  # -1 for a missing geometry
    wrong = (found >= 0) & ~np.isin(found, kinds)
    if wrong.any():
        raise ValueError(refuse(geoms[wrong][0].geom_type.upper()))
    srid = shapely.get_srid(geoms)
    present = found >= 0
    fallback = None if crs is None else _sample._resolve(None, crs)
    dst = _sample._resolve(None, grid.crs)
    steps = [s for s in (_cell_size(grid.y), _cell_size(grid.x)) if s]
    quarter = min(steps) / 4.0 if steps else 1.0
    for s in np.unique(srid[present]):
        src = _sample._resolve(int(s), None) if s > 0 else fallback
        if src is None or crs_equal(src, dst):
            continue
        here = np.flatnonzero(present & (srid == s))
        geoms[here] = _move_zones(
            get_transformer(src, dst), get_transformer(dst, src), geoms[here], quarter
        )
    bad = np.zeros(len(geoms), dtype=bool)
    live = np.flatnonzero(present)
    if live.size:
        coords, owner = shapely.get_coordinates(geoms[live], return_index=True)
        gone = np.zeros(live.size, dtype=bool)
        gone[np.unique(owner[~np.isfinite(coords).all(axis=1)])] = True
        bad[live[gone]] = True
        geoms[live[gone]] = None
        live = live[~gone]
        if live.size and grid.x.origin is not None:
            b = shapely.bounds(geoms[live])
            for k in live[(b[:, 2] - b[:, 0]) > 180.0]:
                geoms[k] = unwrap(geoms[k])
    return geoms, bad


def _zone_geoms(grid: _sample._Grid, values, crs) -> tuple[np.ndarray, np.ndarray]:
    """``(geoms, bad)``: the zones of ``values`` in the grid's CRS (``_grid_geoms``): a zone that crosses the antimeridian
    of a grid whose longitude wraps is made one continuous piece (``_unwrap_zone``), and an invalid one is repaired
    (``make_valid``). A zone that is not a POLYGON or MULTIPOLYGON raises ``ValueError``.
    """
    import shapely

    geoms, bad = _grid_geoms(
        grid,
        values,
        crs,
        (3, 6),
        lambda seen: (
            f"gbx_zarr_zonal_stats takes POLYGON or MULTIPOLYGON zones; got {seen}. "
            "Fix: ST_Buffer lines or points first, or use gbx_zarr_sample_lines / gbx_zarr_sample."
        ),
        _unwrap_zone,
    )
    live = np.flatnonzero(~shapely.is_missing(geoms))
    broken = live[~shapely.is_valid(geoms[live])]
    if broken.size:
        geoms[broken] = shapely.make_valid(geoms[broken])
    return geoms, bad


def _band_cap() -> int:
    """The cells a block of weighed cells holds at most: ``_BOX_BYTES`` each of a quarter of the memory budget."""
    return max(1024, _read._budget_bytes() // (_BOX_BYTES * 4))


def _coalesced(blocks, cap: int):
    """``blocks`` (``(key, row, col, f)``) with neighbours joined while they hold at most ``cap`` cells together, so
    many small zones are one block (one pass of ``_piece_parts``, one count a block) and a zone of millions of cells
    stays the bands it was cut to."""
    held, size = [], 0
    for block in blocks:
        n = block[0].size
        if held and size + n > cap:
            yield (
                held[0]
                if len(held) == 1
                else tuple(np.concatenate(p) for p in zip(*held))
            )
            held, size = [], 0
        held.append(block)
        size += n
    if held:
        yield (
            held[0] if len(held) == 1 else tuple(np.concatenate(p) for p in zip(*held))
        )


# RUST-REVISIT: coverage fraction. GEOS (C) is 44-79% of the weighing locally; a scanline coverage kernel is
# arithmetic and could win on zones of over 10k cells. TRACK (the register row "Zonal coverage fractions").
def _zone_cell_blocks(grid: _sample._Grid, zones: np.ndarray):
    """Yield ``(key, row, col, f)`` blocks: every cell each zone touches, a band of grid rows of one zone at a time, so
    a zone of millions of cells is never weighed in one allocation (a band holds at most what ``_BOX_BYTES`` a cell
    of a quarter of the memory budget allows, and one row if that is more than the budget). ``key`` is the zone's
    position, ``f`` the share of the cell inside the zone (above ``_MIN_F``). One vectorised ``shapely.intersection``
    a band for the cells it cuts; the cells the zone contains are whole.
    """
    import shapely

    ey, ex = _grid_edges(grid)
    cap = _band_cap()
    for i, zone in enumerate(zones):
        if zone is None:
            continue
        minx, miny, maxx, maxy = zone.bounds
        ri, _ = ey.span(miny, maxy)
        ci, shift = ex.span(minx, maxx)
        if not ri.size or not ci.size:
            continue
        ylo, yhi = ey.lo[ri], ey.hi[ri]
        xlo, xhi = ex.lo[ci] + shift, ex.hi[ci] + shift
        shapely.prepare(zone)
        band = max(1, cap // ci.size)
        for a in range(0, ri.size, band):
            sl = slice(a, a + band)
            flat = shapely.box(
                xlo[None, :], ylo[sl, None], xhi[None, :], yhi[sl, None]
            ).ravel()
            inside = shapely.contains(zone, flat)
            f = inside.astype(np.float64)
            edge = np.flatnonzero(~inside & shapely.intersects(zone, flat))
            if edge.size:
                area = ((yhi[sl] - ylo[sl])[:, None] * (xhi - xlo)[None, :]).ravel()
                f[edge] = (
                    shapely.area(shapely.intersection(flat[edge], zone)) / area[edge]
                )
            keep = np.flatnonzero(f > _MIN_F)
            if not keep.size:
                continue
            r, c = np.divmod(keep, ci.size)
            yield (
                np.full(keep.size, i, dtype=np.int64),
                ri[sl][r].astype(np.int64),
                ci[c].astype(np.int64),
                np.minimum(f[keep], 1.0),
            )


def _zone_cells(grid: _sample._Grid, zones: np.ndarray):
    """``(key, row, col, f)`` of every cell each zone touches, all blocks of ``_zone_cell_blocks`` in one."""
    blocks = list(_zone_cell_blocks(grid, zones))
    if not blocks:
        z = np.zeros(0, dtype=np.int64)
        return z, z.copy(), z.copy(), np.zeros(0)
    return tuple(np.concatenate(part) for part in zip(*blocks))


def _ring_area(ring) -> float:
    """The area on the unit sphere of a ring of longitude and latitude (degrees) whose edges are straight in the lon/lat
    plane, under the area model of a cell, ``dlon * (sin n - sin s)``. By Green's theorem the area is the sum over the
    edges of ``dlon`` times the mean of ``sin(lat)`` along the edge, which is exact for a straight edge.
    """
    c = np.asarray(ring.coords)
    lam, phi = np.radians(c[:, 0]), np.radians(np.clip(c[:, 1], -90.0, 90.0))
    dp = np.diff(phi)
    mean_sin = np.sin((phi[1:] + phi[:-1]) / 2) * np.sinc(dp / (2 * math.pi))
    return abs(float(np.sum(np.diff(lam) * mean_sin)))


def _sphere_area(geom) -> float:
    """The area in m2 of a lon/lat polygon (or several) under the cell-area model of ``cell_areas``."""
    import shapely

    total = 0.0
    for part in shapely.get_parts(geom):
        if part.geom_type == "Polygon" and not part.is_empty:
            total += _ring_area(part.exterior) - sum(
                _ring_area(r) for r in part.interiors
            )
    return total * _EARTH_RADIUS_M**2


def _outside_weights(grid: _sample._Grid, zones: np.ndarray) -> np.ndarray:
    """Per zone, the weight of the part of it outside the grid's cells, in the units the cell weights are in: m2 on
    the sphere for a geographic grid, cells for a projected one (where a cell weighs 1). It makes ``coverage`` the
    share of the whole zone, not only of the part that lies in the grid. A grid whose longitude wraps has no edge in
    x."""
    import shapely

    out = np.zeros(len(zones))
    live = np.flatnonzero([z is not None for z in zones])
    if not live.size:
        return out
    ey, ex = _grid_edges(grid)
    y0, y1 = float(ey.lo_s[0]), float(ey.hi_s[-1])
    x0, x1 = (
        (-1e9, 1e9)
        if ex.period is not None
        else (float(ex.lo_s[0]), float(ex.hi_s[-1]))
    )
    b = shapely.bounds(zones[live])
    over = live[(b[:, 0] < x0) | (b[:, 1] < y0) | (b[:, 2] > x1) | (b[:, 3] > y1)]
    if not over.size:
        return out
    rest = shapely.difference(zones[over], shapely.box(x0, y0, x1, y1))
    if _geographic(grid.crs):
        out[over] = [_sphere_area(g) for g in rest]
    else:
        cell = float(np.median(ey.hi_s - ey.lo_s) * np.median(ex.hi_s - ex.lo_s))
        out[over] = shapely.area(rest) / cell
    return out


def _chunk_of(grid: _sample._Grid, row, col) -> np.ndarray:
    return (np.asarray(row) // grid.chunks[0]) * grid.n_chunks_x + np.asarray(
        col
    ) // grid.chunks[1]


def zone_weights(
    grid: _sample._Grid, geoms, crs
) -> tuple[_weighted.Weighted, np.ndarray]:
    """``(Weighted, f)`` of the zones ``geoms`` (WKB, EWKB, WKT or EWKT; an embedded SRID wins over ``crs``): a row for
    each cell a zone touches (``key`` the zone's position in ``geoms``), its ``weight`` ``f * A_c`` (``A_c`` from
    ``cell_areas``) and ``f`` alone, the share of the cell inside the zone, as the second result (what ``sum`` weighs
    by). A row that reads no cell (a negative ``uid``, ``f`` 0) carries the weight of the part of the zone outside the
    grid, and a zone with no cell and no area outside (missing, empty) has one such row of weight 0. Rows come grouped
    by zone. since: 0.6.2."""
    zones, _ = _zone_geoms(grid, geoms, crs)
    key, row, col, f = _zone_cells(grid, zones)
    n = len(zones)
    out = _outside_weights(grid, zones)
    lost = np.flatnonzero((np.bincount(key, minlength=n) == 0) | (out > 0))
    uid = np.concatenate([_chunk_of(grid, row, col), -1 - lost % _sample._SPREAD])
    weight = np.concatenate([f * cell_areas(grid, row), out[lost]])
    key = np.concatenate([key, lost])
    row, col = np.concatenate([row, np.zeros(lost.size, np.int64)]), np.concatenate(
        [col, np.zeros(lost.size, np.int64)]
    )
    f = np.concatenate([f, np.zeros(lost.size)])
    order = np.argsort(key, kind="stable")
    key, row, col, f, uid, weight = (
        key[order],
        row[order],
        col[order],
        f[order],
        uid[order],
        weight[order],
    )
    return (
        _weighted.Weighted(
            key.astype(np.int64),
            row.astype(np.int32),
            col.astype(np.int32),
            weight,
            uid.astype(np.int64),
        ),
        f,
    )


# --- pieces: what travels to the reading tasks ---------------------------------------------


@dataclass
class _Pieces:
    """The weighted cells of the zones, as pieces grouped by zone. A piece is a box of ``f`` values (``w`` wide, its
    first cell ``(r0, c0)``; a lone cell is a box of one) that lies in one unit (``uid``; negative: reads nothing).
    ``mult`` scales the piece's weights (the share of a step a ``linear`` ``at_cols`` read blends), ``at`` is the
    stored position it reads along the ``at_cols`` dimensions, and ``cells`` the cells each zone touches.
    """

    key: np.ndarray
    uid: np.ndarray
    r0: np.ndarray
    c0: np.ndarray
    w: np.ndarray
    lens: np.ndarray
    fv: np.ndarray  # the f values of all pieces, end to end
    mult: np.ndarray
    at: np.ndarray | None
    cells: (
        np.ndarray
    )  # (n_zones,): -1 for a zone whose vertices cannot be moved to the grid's CRS
    out: (
        np.ndarray
    )  # per piece: the weight of the zone's part outside the grid, on the first piece of each zone

    def expand(self, grid):
        return _expand(
            grid,
            self.key,
            self.uid,
            self.r0,
            self.c0,
            self.w,
            self.lens,
            self.fv,
            self.mult,
            self.at,
            self.out,
        )

    def solo(self) -> np.ndarray:
        """Per piece: whether all the cells of its zone lie in one unit and are few enough for one task to hold."""
        if not self.key.size:
            return np.zeros(0, bool)
        starts = np.flatnonzero(np.concatenate([[True], self.key[1:] != self.key[:-1]]))
        counts = np.diff(np.append(starts, self.key.size))
        same = np.minimum.reduceat(self.uid, starts) == np.maximum.reduceat(
            self.uid, starts
        )
        few = np.add.reduceat(self.lens, starts) <= _SOLO_CELLS
        return np.repeat(same & few, counts)


def _ragged_take(
    fv: np.ndarray, lens: np.ndarray, order: np.ndarray, take: np.ndarray | None = None
):
    """The pieces ``order`` of the pieces whose values are ``fv`` (``lens`` long each) as one array, and their lengths
    (``take`` shortens a piece to its first ``take`` values)."""
    starts = np.cumsum(lens) - lens
    n = lens[order] if take is None else take
    total = int(n.sum())
    out_starts = np.cumsum(n) - n
    idx = np.repeat(starts[order], n) + (np.arange(total) - np.repeat(out_starts, n))
    return fv[idx], n


_PART_KEYS = ("key", "uid", "r0", "c0", "w", "lens", "fv")


def _piece_parts(grid, key, row, col, f, dense: float, block_min: int):
    """The pieces of one block of cells ``(key, row, col, f)`` as a dict of arrays (``_PART_KEYS``), a zone's cells of
    one chunk a box when they are at least ``block_min`` and fill ``dense`` of it (``inf``: never), else a piece a
    cell."""
    uid = _chunk_of(grid, row, col)
    order = np.lexsort((uid, key))
    key, row, col, f, uid = key[order], row[order], col[order], f[order], uid[order]
    parts = {k: [] for k in _PART_KEYS}
    edge = np.flatnonzero(
        np.concatenate([[True], (key[1:] != key[:-1]) | (uid[1:] != uid[:-1])])
    )
    count = np.diff(np.append(edge, key.size))
    rmin, rmax = np.minimum.reduceat(row, edge), np.maximum.reduceat(row, edge)
    cmin, cmax = np.minimum.reduceat(col, edge), np.maximum.reduceat(col, edge)
    height, width = rmax - rmin + 1, cmax - cmin + 1
    boxed = (count >= block_min) & (count >= dense * height * width)
    cell_boxed = np.repeat(boxed, count)
    lone = np.flatnonzero(~cell_boxed)
    parts["key"].append(key[lone])
    parts["uid"].append(uid[lone])
    parts["r0"].append(row[lone])
    parts["c0"].append(col[lone])
    parts["w"].append(np.ones(lone.size, np.int64))
    parts["lens"].append(np.ones(lone.size, np.int64))
    parts["fv"].append(f[lone])
    if boxed.any():
        g = np.flatnonzero(boxed)
        size = height[g] * width[g]
        off = np.cumsum(size) - size
        where = np.full(count.size, -1, np.int64)
        where[g] = np.arange(g.size)
        gid = np.repeat(where, count)[cell_boxed]
        box = np.zeros(int(size.sum()))
        at = (
            off[gid]
            + (row[cell_boxed] - rmin[g][gid]) * width[g][gid]
            + (col[cell_boxed] - cmin[g][gid])
        )
        box[at] = f[cell_boxed]
        parts["key"].append(key[edge][g])
        parts["uid"].append(uid[edge][g])
        parts["r0"].append(rmin[g])
        parts["c0"].append(cmin[g])
        parts["w"].append(width[g])
        parts["lens"].append(size)
        parts["fv"].append(box)
    return parts


def _make_pieces(
    grid, blocks, n: int, dense: float, block_min: int, out=None, bad=None
) -> _Pieces:
    """The pieces of the cells of ``n`` zones, in zone order: ``blocks`` an iterable of ``(key, row, col, f)`` (blocks
    are joined up to ``_band_cap`` cells and each is turned to pieces on its own, so a zone's cells never exist all at
    once; a zone's cells in two blocks of one chunk make two pieces, which merge as pieces of two chunks). A zone with no cell is one piece that reads nothing.
    ``out``: each zone's weight outside the grid (carried on its first piece); ``bad``: the zones that cannot be moved
    (``cells`` -1)."""
    cells = np.zeros(n, np.int64)
    got = {k: [] for k in _PART_KEYS}
    for key, row, col, f in _coalesced(blocks, _band_cap()):
        if not key.size:
            continue
        cells += np.bincount(key, minlength=n)
        for k, v in _piece_parts(grid, key, row, col, f, dense, block_min).items():
            got[k].extend(v)
    lost = np.flatnonzero(
        cells == 0
    )  # a zone with no cell: one piece that reads nothing
    zero = np.zeros(lost.size, np.int64)
    got["key"].append(lost)
    got["uid"].append(-1 - lost % _sample._SPREAD)
    got["r0"].append(zero)
    got["c0"].append(zero)
    got["w"].append(zero + 1)
    got["lens"].append(zero + 1)
    got["fv"].append(np.zeros(lost.size))
    cat = {
        k: np.concatenate(v).astype(np.float64 if k == "fv" else np.int64)
        for k, v in got.items()
    }
    order = np.lexsort((cat["uid"], cat["key"]))
    fv, lens = _ragged_take(cat["fv"], cat["lens"], order)
    key = cat["key"][order]
    first = np.flatnonzero(np.concatenate([[True], key[1:] != key[:-1]]))
    weight = np.zeros(key.size)
    if out is not None:
        weight[first] = np.asarray(out)[key[first]]
    if bad is not None:
        cells[np.asarray(bad)] = -1
    return _Pieces(
        key, cat["uid"][order], cat["r0"][order], cat["c0"][order], cat["w"][order],
        lens, fv, np.ones(order.size), None, cells, weight,
    )  # fmt: skip


def _replicate(cfg, base: _Pieces, rows, n: int) -> _Pieces:
    """``base`` for each step a zone reads along its ``at_cols`` dimensions (``rows``: ``AtRows`` of the zones): the
    pieces once for each combination of steps (two for a ``linear`` dimension, weighted by ``mult``), in the unit of
    the step. A zone with no label reads nothing: one piece of weight 0."""
    point, pos, weight = cfg.at.combinations(rows)
    absent = np.flatnonzero(~np.isin(np.arange(n), point))
    point = np.concatenate([point, absent])
    pos = np.vstack([pos, np.zeros((absent.size, pos.shape[1]), np.int64)])
    weight = np.concatenate([weight, np.zeros(absent.size)])
    fake = np.concatenate(
        [np.zeros(point.size - absent.size, bool), np.ones(absent.size, bool)]
    )
    order = np.argsort(point, kind="stable")
    point, pos, weight, fake = point[order], pos[order], weight[order], fake[order]
    counts = np.bincount(base.key, minlength=n)
    starts = np.cumsum(counts) - counts
    reps = np.where(fake, 1, counts[point])
    group = np.repeat(np.arange(point.size), reps)
    within = np.arange(group.size) - np.repeat(np.cumsum(reps) - reps, reps)
    src = starts[point][group] + within
    gone = (base.uid[src] < 0) | fake[group]
    key = point[group]
    at = pos[group]
    uid = np.where(
        gone, -1 - key % _sample._SPREAD, base.uid[src] * cfg.at.n + cfg.at.chunk_of(at)
    )
    lens = np.where(gone, 1, base.lens[src])
    fv, lens = _ragged_take(base.fv, base.lens, src, lens)
    fv[(np.cumsum(lens) - lens)[gone]] = 0.0
    return _Pieces(
        key, uid.astype(np.int64), np.where(gone, 0, base.r0[src]), np.where(gone, 0, base.c0[src]),
        np.where(gone, 1, base.w[src]), lens, fv, np.where(gone, 0.0, weight[group]), at, base.cells,
        np.where(fake[group], 0.0, base.out[src] * weight[group]),
    )  # fmt: skip


def _zone_pieces(
    cfg, zones: np.ndarray, wanted, dense: float, block_min: int, bad=None
):
    """``(pieces, labels)`` of the zones (``wanted``: the label columns of ``at_cols``, else ``None``; ``bad``: which
    zones cannot be moved to the grid; ``labels``: the label each zone shows for each at dimension, one Arrow array
    each, else ``None``).
    """
    base = _make_pieces(
        cfg.grid,
        _zone_cell_blocks(cfg.grid, zones),
        len(zones),
        dense,
        block_min,
        _outside_weights(cfg.grid, zones),
        bad,
    )
    if cfg.at is None:
        return base, None
    rows = _sample._at_rows(cfg, wanted)
    return _replicate(cfg, base, rows, len(zones)), _sample._at_labels(
        cfg, rows, wanted
    )


def _expand(grid, key, uid, r0, c0, w, lens, fv, mult, at, out):
    """``(Weighted, f)`` per cell of pieces: ``f`` as the pieces carry it times ``mult``, the weight that times the
    cell's area. A cell of a box that the zone does not touch (``f`` 0) is dropped; a piece that reads nothing stays.
    A piece with ``out`` above 0 adds a row that reads nothing and weighs ``out``: the zone's part outside the grid,
    which has no data."""
    n = int(np.sum(lens))
    piece = np.repeat(np.arange(lens.size), lens)
    j = np.arange(n) - np.repeat(np.cumsum(lens) - lens, lens)
    wide = w[piece]
    row, col = r0[piece] + j // wide, c0[piece] + j % wide
    u = uid[piece]
    keep = (fv > _MIN_F) | (u < 0)
    piece, row, col, u, f = piece[keep], row[keep], col[keep], u[keep], fv[keep]
    live = u >= 0
    fm = np.where(live, f * mult[piece], 0.0)
    weight = np.where(live, fm * cell_areas(grid, row), 0.0)
    keys = np.asarray(key)[piece].astype(np.int64)
    ats = None if at is None else np.asarray(at)[piece]
    more = np.flatnonzero(np.asarray(out) > 0)
    if more.size:
        mk = np.asarray(key)[more].astype(np.int64)
        keys = np.concatenate([keys, mk])
        row = np.concatenate([row, np.zeros(more.size, row.dtype)])
        col = np.concatenate([col, np.zeros(more.size, col.dtype)])
        weight = np.concatenate([weight, np.asarray(out)[more]])
        u = np.concatenate([u, -1 - mk % _sample._SPREAD])
        fm = np.concatenate([fm, np.zeros(more.size)])
        if ats is not None:
            ats = np.concatenate([ats, np.asarray(at)[more]])
    return (
        _weighted.Weighted(
            keys, row.astype(np.int32), col.astype(np.int32), weight, u.astype(np.int64), ats
        ),
        fm,
    )  # fmt: skip


# --- which chunks a zone reaches (the plan) ------------------------------------------------------


def _uid_rows(cfg, zones: np.ndarray, wanted):
    """``(uid, cells)``: each unit the zones read (spatial chunk and, with ``at_cols``, the chunk of the step) with an
    upper estimate of the cells the zones put there. The chunks are those the zone's outline crosses inside its
    bounds: a superset of the ones it reads, found without weighing a cell."""
    import shapely

    grid = cfg.grid
    ey, ex = _grid_edges(grid)
    chy, chx = grid.chunks
    per_zone = []
    for z in zones:
        if z is None:
            per_zone.append((np.zeros(0, np.int64), np.zeros(0, np.int64)))
            continue
        minx, miny, maxx, maxy = z.bounds
        ri, _ = ey.span(miny, maxy)
        ci, shift = ex.span(minx, maxx)
        if not ri.size or not ci.size:
            per_zone.append((np.zeros(0, np.int64), np.zeros(0, np.int64)))
            continue
        cy, ny = np.unique(ri // chy, return_counts=True)
        combo, back, nx = np.unique(
            np.column_stack([ci // chx, shift]),
            axis=0,
            return_inverse=True,
            return_counts=True,
        )
        back = np.asarray(back).reshape(-1)
        m = combo.shape[0]
        yi, xi = np.repeat(np.arange(cy.size), m), np.tile(
            np.arange(m), cy.size
        )  # every chunk of the bounds
        if yi.size > 1:  # keep those the zone's outline reaches
            x = ex.lo[ci] + shift
            xlo = np.array([x[back == k].min() for k in range(m)])
            xhi = np.array([(ex.hi[ci] + shift)[back == k].max() for k in range(m)])
            ylo = np.array([ey.lo[ri[ri // chy == c]].min() for c in cy])
            yhi = np.array([ey.hi[ri[ri // chy == c]].max() for c in cy])
            hit = shapely.intersects(z, shapely.box(xlo[xi], ylo[yi], xhi[xi], yhi[yi]))
            yi, xi = yi[hit], xi[hit]
        per_zone.append(
            (cy[yi] * grid.n_chunks_x + combo[xi, 0].astype(np.int64), ny[yi] * nx[xi])
        )
    if cfg.at is None:
        uid = np.concatenate([u for u, _ in per_zone] or [np.zeros(0, np.int64)])
        est = np.concatenate([c for _, c in per_zone] or [np.zeros(0, np.int64)])
        return uid, est
    rows = _sample._at_rows(cfg, wanted)
    point, pos, _ = cfg.at.combinations(rows)
    at_unit = cfg.at.chunk_of(pos)
    uids, ests = [], []
    for p, a in zip(point, at_unit):
        u, c = per_zone[p]
        uids.append(u * cfg.at.n + a)
        ests.append(c)
    return (
        np.concatenate(uids or [np.zeros(0, np.int64)]),
        np.concatenate(ests or [np.zeros(0, np.int64)]),
    )


def _bounds_sizes(grid, zones: np.ndarray) -> np.ndarray:
    """The cells the bounds of each zone cover: at most what weighing it takes."""
    ey, ex = _grid_edges(grid)
    out = np.zeros(len(zones), dtype=np.int64)
    for i, z in enumerate(zones):
        if z is not None:
            minx, miny, maxx, maxy = z.bounds
            out[i] = ey.span(miny, maxy)[0].size * ex.span(minx, maxx)[0].size
    return out


def _cell_cap() -> int:
    """The cells a task works on at once (weighing zones, expanding pieces): ``_CELL_WORK`` bytes each, a quarter of
    the memory budget."""
    return max(10_000, _read._budget_bytes() // (4 * _CELL_WORK))


def _groups(sizes, cap: int) -> list[tuple[int, int]]:
    """``(start, stop)`` slices of ``sizes`` that hold about ``cap`` in all (a single item over it is a slice of its own)."""
    out, a, held = [], 0, 0
    for i, size in enumerate(np.asarray(sizes).tolist()):
        if held and held + size > cap:
            out.append((a, i))
            a, held = i, 0
        held += size
    out.append((a, len(sizes)))
    return [g for g in out if g[1] > g[0]]


# --- statistics ---------------------------------------------------------------------------------


def _out_names(cfg, stats) -> list[tuple[str, str]]:
    """``(column, kind)`` of the statistics, variable by variable."""
    return [
        (f"{v}_{s}", "long" if s == "count" else "double")
        for v, _ in cfg.var_columns
        for s in stats
    ]


def _stat_arrays(state: dict[str, np.ndarray], stats) -> list[np.ndarray]:
    """The statistics of one variable's state arrays (any shape), in the order of ``stats``."""
    out = []
    for s in stats:
        if s == "sum":
            out.append(
                _weighted.finish(
                    {"sum_wv": state[_SUM_F], "sum_w": state["sum_w"]}, "sum"
                )
            )
        else:
            out.append(_weighted.finish(state, s))
    return out


def _stat_column(values: np.ndarray, stat: str) -> pa.Array:
    if stat == "count":
        return pa.array(np.asarray(values, dtype=np.int64))
    return pa.array(values, type=pa.float64(), mask=np.isnan(values))


def _merge_flat(parts, cfg, fields):
    """The partial states ``parts`` (what ``sample_weighted`` yields) as one flat state per ``(key, step)``, the states
    of a key and step that arrive in several parts merged. Returns ``(key, step, {variable: {field: array}})``.
    """
    n_steps = max(1, cfg.n_steps)
    if not parts:
        z = np.zeros(0, np.int64)
        return z, z, {v: {f: np.zeros(0) for f in fields} for v in cfg.variables}
    key = np.concatenate([np.repeat(k, s.size) for k, s, _ in parts])
    step = np.concatenate([np.tile(s, k.size) for k, s, _ in parts])
    code = key * n_steps + step
    order = np.argsort(code, kind="stable")
    sc = code[order]
    first = np.flatnonzero(np.concatenate([[True], sc[1:] != sc[:-1]]))
    merged = {}
    for v in cfg.variables:
        merged[v] = {}
        for f in fields:
            flat = np.concatenate([st[v][f].reshape(-1) for _, _, st in parts])[order]
            ufunc = np.minimum if f == "min" else np.maximum if f == "max" else np.add
            merged[v][f] = ufunc.reduceat(flat, first)
    return key[order][first], step[order][first], merged


# --- the Spark stages --------------------------------------------------------------------------------


def _piece_fields(cfg):
    from pyspark.sql import types as T

    at = () if cfg.at is None else cfg.at.dims
    return [
        (_sample._UID, T.LongType()),
        (_sample._ROW, T.IntegerType()),
        (_sample._COL, T.IntegerType()),
        (_BW, T.IntegerType()),
        (_BF, T.ArrayType(T.DoubleType())),
        (_sample._WGT, T.DoubleType()),
        (_sample._SOLO, T.BooleanType()),
        (_NC, T.LongType()),
        (_OW, T.DoubleType()),
        *((_sample._at_a(j), T.LongType()) for j in range(len(at))),
        *((_sample._at_o(j), _spark_type(d.out_kind)) for j, d in enumerate(at)),
    ]


def _pieces_task(cfg, geom_col: str, dense: float, block_min: int, cap: int):
    """The ``mapInArrow`` function that weighs each zone: a row for each of its pieces (``_KEY``, ``_KEY2``, then the
    ``_piece_fields``)."""

    @_sample._marks_refusals
    def run(batches):
        for whole in batches:
            every, gone = _zone_geoms(
                cfg.grid, whole.column(geom_col).to_pylist(), cfg.crs
            )
            for lo, hi in _groups(_bounds_sizes(cfg.grid, every), cap):
                yield from piece_batches(
                    whole.slice(lo, hi - lo), every[lo:hi], gone[lo:hi]
                )

    def piece_batches(batch, zones, gone):
        wanted = _sample._at_wanted_of(cfg, batch.column)
        p, labels = _zone_pieces(cfg, zones, wanted, dense, block_min, gone)
        kk = pa.array(p.key)
        offsets = np.concatenate([[0], np.cumsum(p.lens)]).astype(np.int32)
        columns = [
            batch.column(_sample._KEY).take(kk),
            batch.column(_sample._KEY2).take(kk),
            pa.array(p.uid),
            pa.array(p.r0.astype(np.int32)),
            pa.array(p.c0.astype(np.int32)),
            pa.array(p.w.astype(np.int32)),
            pa.ListArray.from_arrays(pa.array(offsets), pa.array(p.fv)),
            pa.array(p.mult),
            pa.array(p.solo()),
            pa.array(p.cells[p.key]),
            pa.array(p.out),
        ]
        fields = [
            (_sample._KEY, pa.int64()),
            (_sample._KEY2, pa.int64()),
            (_sample._UID, pa.int64()),
            (_sample._ROW, pa.int32()),
            (_sample._COL, pa.int32()),
            (_BW, pa.int32()),
            (_BF, pa.list_(pa.float64())),
            (_sample._WGT, pa.float64()),
            (_sample._SOLO, pa.bool_()),
            (_NC, pa.int64()),
            (_OW, pa.float64()),
        ]
        if labels is not None:
            for j in range(len(labels)):
                columns.append(pa.array(p.at[:, j]))
                fields.append((_sample._at_a(j), pa.int64()))
            for j, lab in enumerate(labels):
                columns.append(lab.take(kk))
                fields.append((_sample._at_o(j), lab.type))
        yield pa.RecordBatch.from_arrays(columns, schema=pa.schema(fields))

    return run


def _uids_task(cfg, geom_col: str):
    """The ``mapInArrow`` function of the planning pass: ``(unit, estimated cells)`` of every unit a zone reads."""

    @_sample._marks_refusals
    def run(batches):
        for batch in batches:
            zones, _ = _zone_geoms(
                cfg.grid, batch.column(geom_col).to_pylist(), cfg.crs
            )
            uid, est = _uid_rows(cfg, zones, _sample._at_wanted_of(cfg, batch.column))
            yield pa.RecordBatch.from_arrays(
                [pa.array(uid.astype(np.int64)), pa.array(est.astype(np.int64))],
                schema=pa.schema([(_sample._UID, pa.int64()), (_NC, pa.int64())]),
            )

    return run


def _batch_cells(cfg, batch, ids):
    """``(Weighted, f)`` of the cells of a batch of pieces (``ids``: the dense key of each piece row)."""
    import pyarrow.compute as pc

    def col(n):
        return batch.column(n).to_numpy(zero_copy_only=False)

    bf = batch.column(_BF)
    lens = pc.list_value_length(bf).to_numpy(zero_copy_only=False).astype(np.int64)
    at = (
        None
        if cfg.at is None
        else np.column_stack([col(_sample._at_a(j)) for j in range(len(cfg.at.dims))])
    )
    return _expand(
        cfg.grid, ids, col(_sample._UID), col(_sample._ROW), col(_sample._COL), col(_BW),
        lens, bf.flatten().to_numpy(zero_copy_only=False), col(_sample._WGT), at, col(_OW),
    )  # fmt: skip


def _read_batch(cfg, units, batch, fields, second: bool, cap: int):
    """``(points, first, key, step, state)`` of a batch of pieces: the distinct zones (``points``: their key pairs,
    ``first``: a row of each), and the merged partial state per zone number and step. The pieces are expanded to cells
    ``cap`` at a time (a piece is never cut; a zone's pieces in different slices merge as those in different chunks).
    """
    import pyarrow.compute as pc

    points, first, ids = _sample._dense_keys(batch)
    lens = pc.list_value_length(batch.column(_BF)).to_numpy(zero_copy_only=False)
    parts = []
    for lo, hi in _groups(lens, cap):
        w, fm = _batch_cells(cfg, batch.slice(lo, hi - lo), ids[lo:hi])
        parts.extend(
            _weighted.sample_weighted(
                cfg,
                w,
                None,
                units,
                "zarr",
                fields,
                second=fm if second else None,
                whole=False,
            )
        )
    key, step, state = _merge_flat(parts, cfg, (*fields, _SUM_F) if second else fields)
    return points, first, key, step, state


def _plain_fields(cfg):
    """``(name, arrow type)`` of the columns of a finished zone row before its statistics."""
    return [
        *((n, _TABLE_ARROW[k]) for n, k in cfg.dim_columns),
        *((n, _TABLE_ARROW[k]) for n, k in cfg.at_columns),
        ("cells", pa.int64()),
    ]


def _schema_fields(cfg, stats):
    """``(name, arrow type)`` of the columns of a finished zone row (without the zone's own columns)."""
    return [
        *_plain_fields(cfg),
        *(
            (n, pa.int64() if k == "long" else pa.float64())
            for n, k in _out_names(cfg, stats)
        ),
    ]


def _solo_task(cfg, units, stats, cap):
    """The ``mapInArrow`` function for zones whose cells lie in one unit: finished rows (``_KEY``, ``_KEY2``, the
    dimension columns, ``cells``, the statistics)."""
    fields, second = _fields_of(stats), "sum" in stats

    def run(batches):
        dims = _sample._dimension_columns(cfg, 1)
        held = _sample._stitched(
            batches, (_sample._UID,), 4 * _sample._ROWS_A_TASK,
            (_sample._UID, _sample._KEY, _sample._KEY2), share=_sample._held_bytes(),
        )  # fmt: skip  # a unit's pieces together, a zone never split
        for batch in held:
            points, first, key, step, state = _read_batch(
                cfg, units, batch, fields, second, cap
            )
            if not key.size:
                continue
            rows = pa.array(first[key])
            columns = [
                pa.array(points[key, 0]),
                pa.array(points[key, 1]),
                *(d.take(pa.array(step)) for d in dims),
                *_sample._at_outs(cfg, batch, rows),
                batch.column(_NC).take(rows),
            ]
            for v in cfg.variables:
                for s, vals in zip(stats, _stat_arrays(state[v], stats)):
                    columns.append(_stat_column(vals, s))
            yield pa.RecordBatch.from_arrays(
                columns,
                schema=pa.schema(
                    [
                        (_sample._KEY, pa.int64()),
                        (_sample._KEY2, pa.int64()),
                        *_schema_fields(cfg, stats),
                    ]
                ),
            )

    return run


def _state_cols(cfg, fields) -> list[tuple[str, str, str]]:
    return [
        (v, f, f"__gbx_p{j}_{f}") for j, v in enumerate(cfg.variables) for f in fields
    ]


def _seam_task(cfg, units, stats, cap):
    """The ``mapInArrow`` function for zones whose cells lie in several units: the partial state of each ``(zone,
    step)`` this unit holds (``_KEY``, ``_KEY2``, ``_STEP``, the dimension columns, ``cells``, then the state).
    """
    fields, second = _fields_of(stats), "sum" in stats
    names = _state_cols(cfg, (*fields, _SUM_F) if second else fields)

    def run(batches):
        dims = _sample._dimension_columns(cfg, 1)
        for batch in _sample._whole_units(cfg, batches):
            points, first, key, step, state = _read_batch(
                cfg, units, batch, fields, second, cap
            )
            if not key.size:
                continue
            rows = pa.array(first[key])
            columns = [
                pa.array(points[key, 0]),
                pa.array(points[key, 1]),
                pa.array(step.astype(np.int32)),
                *(d.take(pa.array(step)) for d in dims),
                *_sample._at_outs(cfg, batch, rows),
                batch.column(_NC).take(rows),
                *(pa.array(state[v][f]) for v, f, _ in names),
            ]
            yield pa.RecordBatch.from_arrays(
                columns,
                schema=pa.schema(
                    [
                        (_sample._KEY, pa.int64()),
                        (_sample._KEY2, pa.int64()),
                        (_sample._STEP, pa.int32()),
                        *_plain_fields(cfg),
                        *((c, pa.float64()) for _, _, c in names),
                    ]
                ),
            )

    return run


def _finish_task(cfg, stats):
    """The ``mapInArrow`` function that turns merged partial states into finished rows."""
    fields, second = _fields_of(stats), "sum" in stats
    names = _state_cols(cfg, (*fields, _SUM_F) if second else fields)
    plain = len(_plain_fields(cfg))

    def run(batches):
        for batch in batches:
            keep = [_sample._KEY, _sample._KEY2, *batch.schema.names[3 : 3 + plain]]
            columns = [batch.column(n) for n in keep]
            for v in cfg.variables:
                state = {
                    f: batch.column(c).to_numpy(zero_copy_only=False)
                    for vv, f, c in names
                    if vv == v
                }
                for s, vals in zip(stats, _stat_arrays(state, stats)):
                    columns.append(_stat_column(vals, s))
            yield pa.RecordBatch.from_arrays(
                columns,
                schema=pa.schema(
                    [
                        (_sample._KEY, pa.int64()),
                        (_sample._KEY2, pa.int64()),
                        *_schema_fields(cfg, stats),
                    ]
                ),
            )

    return run


def _finished_spark_fields(cfg, stats):
    from pyspark.sql import types as T

    return [
        *(
            T.StructField(n, _spark_type(k), True)
            for n, k in cfg.dim_columns + cfg.at_columns
        ),
        T.StructField("cells", T.LongType(), True),
        *(
            T.StructField(n, T.LongType() if k == "long" else T.DoubleType(), True)
            for n, k in _out_names(cfg, stats)
        ),
    ]


def _through_spark(df, cfg, units, stats):
    """``df`` (the pieces of the zones, ``_piece_fields``) read in tasks, a unit's pieces together, and finished: the
    zones that lie in one unit in its task, the others by one ``groupBy`` of their partial states. A unit with both
    kinds goes to the merge whole, and is read once, when shuffling its solo zones costs less than its read
    (``_sample._branch_rows``, counting each piece as a state row). Returns the finished rows (``_KEY``, ``_KEY2``,
    the dimension columns, ``cells``, the statistics).
    """
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    parts = cfg.parts or max(1, min(len(units), _sample._MAX_PARTITIONS))
    shuffled = _sample._fan_out(df, cfg.n_slabs).repartition(parts, _sample._UID)
    fields, second = _fields_of(stats), "sum" in stats
    cap = _cell_cap()
    keys = [
        T.StructField(_sample._KEY, T.LongType()),
        T.StructField(_sample._KEY2, T.LongType()),
    ]
    finished = T.StructType([*keys, *_finished_spark_fields(cfg, stats)])
    names = _state_cols(cfg, (*fields, _SUM_F) if second else fields)
    plain = _finished_spark_fields(cfg, stats)[: -len(_out_names(cfg, stats))]
    state_schema = T.StructType(
        [
            *keys,
            T.StructField(_sample._STEP, T.IntegerType()),
            *plain,
            *(T.StructField(c, T.DoubleType()) for _, _, c in names),
        ]
    )
    rows, to_merge, ordered = _sample._branch_rows(
        shuffled, cfg, _sample._merge_limit(cfg, state_schema, cells_a_state=1)
    )  # a zone's pieces are not known per zone here: each piece counts as a state row

    def read(kind, task, schema):
        # a condition that is not deterministic as a whole stays above the exchange, so both branches share it
        kept = F.when(F.spark_partition_id() >= 0, kind)
        closure, _ = bounded_closure(
            df.sparkSession,
            cfg.read.access,
            lambda a: task(
                dataclasses.replace(cfg, read=dataclasses.replace(cfg.read, access=a)),
                units,
                stats,
                cap,
            ),
        )
        picked = rows.where(kept)
        picked = (
            picked.drop(_sample._SEAMED)
            if ordered
            else picked.sortWithinPartitions(_sample._UID, _sample._KEY, _sample._KEY2)
        )
        return picked.mapInArrow(closure, schema)

    solo = read(~to_merge, _solo_task, finished)
    states = read(to_merge, _seam_task, state_schema)
    agg = [F.first(_sample._q(f.name)).alias(f.name) for f in plain]
    for _, f, c in names:
        op = F.min if f == "min" else F.max if f == "max" else F.sum
        agg.append(op(_sample._q(c)).alias(c))
    merged = states.groupBy(_sample._KEY, _sample._KEY2, _sample._STEP).agg(*agg)
    closure, _ = bounded_closure(
        df.sparkSession,
        cfg.read.access,
        lambda a: _finish_task(
            dataclasses.replace(cfg, read=dataclasses.replace(cfg.read, access=a)),
            stats,
        ),
    )
    return solo.unionByName(merged.mapInArrow(closure, finished))


# --- the public function ---------------------------------------------------------------------------


def _check_zonal(src, cfg, stats):
    """``cfg`` for zonal statistics (every variable's column ``DOUBLE``, a batch smaller by the fold's working
    memory), or a refusal: a variable that is not a number, a CF ``flag_values`` (categories) variable asked for a
    ``mean`` or ``sum``, and a ``linear`` ``at_cols`` read asked for a statistic it does not define.
    """
    for name, kind in cfg.var_columns:
        if kind not in _sample._NUMERIC:
            raise ZarrUnsupported(
                f"{name} holds {kind} values, which zonal statistics cannot weigh.",
                fix="leave it out of variables",
            )
        if "flag_values" in (src.arrays[name].attrs or {}):
            bad = [s for s in ("mean", "sum") if s in stats]
            if bad:
                raise ZarrUnsupported(
                    f"{name} has CF flag_values (categories), which {' and '.join(bad)} would blend.",
                    fix="use count, or min/max (or coverage), for categorical variables",
                )
    if cfg.at is not None and cfg.at.weighted:
        bad = [s for s in ("min", "max", "count") if s in stats]
        if bad:
            raise ValueError(
                f"at_method='linear' blends two steps, so {', '.join(bad)} of a zone is not defined for it. "
                "Fix: pass stats from mean, sum and coverage, or read the step with at_method='nearest'."
            )
    return dataclasses.replace(
        cfg,
        var_columns=tuple((n, "double") for n, _ in cfg.var_columns),
        batch_cells=max(
            1,
            cfg.batch_cells
            * _sample._CELL_BYTES
            // (_sample._CELL_BYTES + _sample._FOLD_BYTES),
        ),
    )


def _check_stats(stats) -> tuple[str, ...]:
    if isinstance(stats, str):
        stats = (stats,)
    stats = tuple(dict.fromkeys(stats))
    if not stats:
        raise ValueError(f"stats is empty. Fix: pass some of {', '.join(STATS)}.")
    for s in stats:
        if s not in STATS:
            raise ValueError(
                f"stat {s!r} is not a zonal stat. Fix: use some of {', '.join(STATS)}."
            )
    return stats


def _on_driver(spark, rows, cfg, units, pieces, labels, stats, schema, n_zone_cols):
    """The zones read and finished on the driver: ``rows`` the collected zones, ``pieces`` their weights."""
    fields, second = _fields_of(stats), "sum" in stats
    n = len(rows)
    w, fm = pieces.expand(cfg.grid)
    parts = list(
        _weighted.sample_weighted(
            cfg, w, n, units, "auto", fields, second=fm if second else None, whole=False
        )
    )
    key, step, state = _merge_flat(parts, cfg, (*fields, _SUM_F) if second else fields)
    full = {}
    for v in cfg.variables:
        full[v] = {}
        for f, flat in state[v].items():
            init = _weighted._INIT.get(f, 0.0)
            arr = np.full((n, cfg.n_steps), init)
            arr[key, step] = flat
            full[v][f] = arr
    columns = []
    for v in cfg.variables:
        for s, vals in zip(stats, _stat_arrays(full[v], stats)):
            obj = vals.astype(object)
            if s != "count":
                obj[np.isnan(vals)] = None
            columns.append(obj)
    if cfg.dim_columns:
        dims = pa.RecordBatch.from_arrays(
            _sample._dimension_columns(cfg, 1),
            schema=pa.schema([(c, _TABLE_ARROW[k]) for c, k in cfg.dim_columns]),
        ).to_pylist()
        dim_values = [tuple(d.values()) for d in dims]
    else:
        dim_values = [()] * cfg.n_steps
    at_values = [lab.to_pylist() for lab in labels or ()]
    out = []
    for i, row in enumerate(rows):
        at = tuple(a[i] for a in at_values)
        unmoved = (
            pieces.cells[i] < 0
        )  # the zone has no place in the grid: its cells and statistics are NULL
        for s in range(cfg.n_steps):
            out.append(
                (
                    *row[:n_zone_cols],
                    *dim_values[s],
                    *at,
                    None if unmoved else int(pieces.cells[i]),
                    *((None if unmoved else c[i, s]) for c in columns),
                )
            )
    return spark.createDataFrame(out, schema)


def gbx_zarr_zonal_stats(
    spark,
    zones_df,
    source: str,
    *,
    geom_col: str = "geom",
    crs=None,
    stats=("mean", "min", "max", "coverage"),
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
    """Statistics of a Zarr store over the polygons of a DataFrame, one row per zone and step (since 0.6.2).

    ``zones_df`` has a POLYGON or MULTIPOLYGON column ``geom_col`` (WKB, EWKB, WKT or EWKT; an embedded SRID wins over
    ``crs``, and a zone with neither is taken to be in the store's CRS). A zone is moved to the CRS of the store's
    grid, so a field in EPSG:5070 can be read from a cube in EPSG:4326. Any other geometry raises ``ValueError``.
    ``source``, ``variables``, ``sel``, ``level``, ``resolution``, ``grid_crs``, ``valid_time``, ``version_as_of``,
    ``timestamp_as_of``, ``access`` and ``use_zarr_fill_value_as_mask`` are as in ``gbx_zarr_sample``, and so are
    ``at_cols``, ``at_method`` and ``at_tolerance``: with ``at_cols`` each zone is read at its own label (a field's
    own harvest date, say) and is not repeated for that dimension.

    The result has every column of ``zones_df``, a column for each dimension that ``sel`` leaves in (one row for each
    zone and selected step: a time series per zone), ``cells BIGINT`` (the cells the zone touches), then
    ``<variable>_<stat>`` for each variable and stat in ``stats``: ``DOUBLE``, and ``count`` ``BIGINT``. ``NULL`` where
    the zone has no data. A zone that is missing, empty or outside the grid has ``cells`` 0 and no data. A zone with a
    vertex that cannot be moved to the grid's CRS has ``cells`` ``NULL`` and every statistic ``NULL`` (``count`` too):
    its place on the grid is unknown, which is not the same as being off it.

    For a cell ``c``, ``f`` is the share of its area inside the zone, from the intersection of the cell box and the
    polygon in the grid's CRS, and ``w = f * A`` where ``A`` is the cell's area on the sphere for a geographic grid
    (cells shrink toward the poles) and constant for a projected one. A cell with ``f`` above 1e-9 is touched by the
    zone. ``stats`` are some of:

    - ``mean``: ``sum(w v) / sum(w)`` over the touched cells with data;
    - ``min``, ``max``: over the touched cells with data;
    - ``sum``: ``sum(f v)``, for a quantity per cell such as a count (a whole cell adds its whole value);
    - ``count``: the touched cells with data;
    - ``coverage``: the share of the zone's whole area that lies over cells with data, so a zone half off the edge of
      a regional store, or half over a masked cell, reads 0.5, and a zone wholly off the grid reads 0.0. It uses the
      weights' own area model, so a zone inside the grid with data everywhere reads 1.0. Filter ``coverage > 0.8`` to
      keep the zones the store describes.

    A zone that crosses the antimeridian is read as one zone on a grid whose longitude wraps: an edge of more than 180
    degrees of longitude is taken the short way round. A ring that goes once round a pole with no seam jump (its
    longitude winds a full turn) is the cap around the pole nearer to it, closed through that pole. The weights' planar share ``f`` against the cell's spherical area
    ``A`` is the model of the weights: a cell cut by the zone is weighed by the share of its box in the grid's CRS.

    A zone much smaller than a cell (a 40 ha field in a 4 km cell) touches one or a few cells, and its mean is those
    cells' weighted value: honest at that resolution, not a value at the field. A grid axis of one cell takes the cell
    size of the other axis. A variable with CF ``flag_values`` (categories) raises ``ZarrUnsupported`` for ``mean`` and
    ``sum``: use ``count``, ``min``, ``max`` or ``coverage``. With ``at_method="linear"`` only ``mean``, ``sum`` and
    ``coverage`` are defined (the blend of two steps), and the others raise ``ValueError``.

    ``version_col`` names a ``BIGINT`` column, added last, that holds the snapshot version the zones read (``NULL`` for a
    plain-path store). Refusals are a ``ValueError`` that ends in ``Fix:`` (an argument) or a ``ZarrError`` (the store).

    Up to 100,000 zones are collected and, when they are small and cover few chunks, read on the driver with no Spark
    job. Otherwise Spark reads each chunk once for all its zones, and the cells a zone fills densely in a chunk travel
    as one array rather than a row each. When zones go through Spark, ``zones_df`` is read more than once, so it must
    be deterministic. A zone's result is exactly that of the zone read alone, however its cells lie in chunks: the
    statistics are finished from merged state, and sums differ from a one-pass sum by rounding only.

    Warehouse: this builds files-derived data, so it runs in a notebook or a job, not on a SQL warehouse. Write the
    result with ``df.write.saveAsTable(...)``: the zone-by-step table (a field-day table, say) is what a warehouse
    queries with SQL.
    """
    stats = _check_stats(stats)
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
    if geom_col not in zones_df.columns:
        raise ValueError(
            f"zones_df has no column {geom_col!r} (it has {zones_df.columns}). "
            "Fix: pass geom_col=<the geometry column>."
        )
    from pyspark.sql import types as T

    if not isinstance(zones_df.schema[geom_col].dataType, (T.BinaryType, T.StringType)):
        raise ValueError(
            f"column {geom_col!r} is {zones_df.schema[geom_col].dataType.simpleString()}, not a geometry. "
            "Fix: pass WKB/EWKB (BINARY) or WKT/EWKT (STRING) polygons."
        )
    if crs is not None:
        _sample._resolve(None, crs)
    grid_crs = check_grid_crs(grid_crs)
    if version_col is not None and not (
        isinstance(version_col, str) and version_col.strip()
    ):
        raise ValueError(
            f"version_col={version_col!r} is not a column name. Fix: pass a name such as version_col='zarr_version'."
        )

    kind = classify_source(source)
    src = _open_source(spark, source, kind, version_as_of, timestamp_as_of)
    chosen = resolve_level(src, level, resolution)
    names = _choose_variables(variables, src, level=chosen)
    user_sel = sel
    sel, isel, valid = _cube_selection(
        src,
        names,
        sel,
        None,
        "table",
        True,
        use_zarr_fill_value_as_mask,
        grid_crs=grid_crs,
        valid_time=valid_time,
    )
    cfg = _sample._plan_sample(
        src, names, sel, crs, use_zarr_fill_value_as_mask, grid_crs, chosen, isel=isel, valid=valid,
        at_args=None if at_cols is None else (at_cols, at_method, at_tolerance, user_sel, zones_df.schema),
    )  # fmt: skip
    cfg = _check_zonal(src, cfg, stats)
    cfg = dataclasses.replace(
        cfg,
        read=dataclasses.replace(cfg.read, access=source_access(spark, src, access)),
    )
    out_cols = (
        [n for n, _ in cfg.dim_columns + cfg.at_columns]
        + ["cells"]
        + [n for n, _ in _out_names(cfg, stats)]
        + ([version_col] if version_col else [])
    )
    used = sorted(c for c in zones_df.columns if c.startswith(_sample._RESERVED))
    if used:
        raise ValueError(
            f"zones_df has column(s) {used}, whose names are reserved: the stats use the prefix "
            f"{_sample._RESERVED!r} for their own columns. Fix: rename them in zones_df."
        )
    clash = sorted(
        {c for c in out_cols if c in zones_df.columns}
        | {c for c in set(out_cols) if out_cols.count(c) > 1}
    )
    if clash:
        raise ValueError(
            f"zones_df already has column(s) {clash}, which the result adds. Fix: rename them in zones_df, "
            "or pass other variables or stats."
        )
    schema = T.StructType(
        [*zones_df.schema.fields, *_finished_spark_fields(cfg, stats)]
    )
    if version_col:
        version = store_version(src)
    if cfg.n_steps == 0:
        out = spark.createDataFrame([], schema)
    else:
        out = _zonal_stats(spark, zones_df, geom_col, src, cfg, stats, schema)
    if version_col:
        from pyspark.sql import functions as F

        out = out.withColumn(version_col, F.lit(version).cast("bigint"))
    return out


def _zonal_stats(spark, zones_df, geom_col, src, cfg, stats, schema):
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    work = _sample._with_at_keys(zones_df, cfg) if cfg.at is not None else zones_df
    limit = _sample._POINT_LIMIT
    rows = work.limit(limit + 1).collect()
    large = len(rows) > limit
    slots = _task_slots(spark)
    if not large:
        zones, gone = _zone_geoms(cfg.grid, [r[geom_col] for r in rows], cfg.crs)
        wanted = _sample._at_wanted_of(cfg, lambda n: [r[n] for r in rows])
        uid, est = _uid_rows(cfg, zones, wanted)
        chunks = np.unique(uid[uid >= 0])
        total, slabs = _sample._split_steps(
            cfg, len(chunks), slots, _read._budget_bytes()
        )
        if (
            total <= _sample._DRIVER_BYTES
            and len(rows) * cfg.n_steps <= _sample._DRIVER_ROWS
            and int(_bounds_sizes(cfg.grid, zones).sum()) <= _DRIVER_CELLS
        ):
            units = _sample._units(src, cfg, chunks)
            pieces, labels = _zone_pieces(
                cfg, zones, wanted, math.inf, _BLOCK_MIN, gone
            )
            return _on_driver(
                spark,
                rows,
                cfg,
                units,
                pieces,
                labels,
                stats,
                schema,
                len(zones_df.columns),
            )
        n_est = int(est.sum())
    else:
        wanted = [_sample._at_t(j) for j in range(len(cfg.at.dims) if cfg.at else 0)]
        with _sample._refusals_as_value_errors():
            found = (
                work.select(geom_col, *wanted)
                .mapInArrow(
                    _uids_task(cfg, geom_col),
                    T.StructType(
                        [
                            T.StructField(_sample._UID, T.LongType()),
                            T.StructField(_NC, T.LongType()),
                        ]
                    ),
                )
                .where(F.col(_sample._UID) >= 0)
                .groupBy(_sample._UID)
                .agg(F.sum(_NC).alias("n"))
                .collect()
            )
        chunks = sorted(r[_sample._UID] for r in found)
        total, slabs = _sample._split_steps(
            cfg, len(chunks), slots, _read._budget_bytes()
        )
        n_est = sum(r["n"] for r in found)
    cfg = dataclasses.replace(cfg, slabs=slabs)
    units = _sample._units(src, cfg, chunks)
    cfg = dataclasses.replace(
        cfg, parts=_sample._partitions(cfg, units, total, n_est * cfg.n_slabs, slots)
    )
    keyed = _sample._keyed(work, None)
    piece_schema = T.StructType(
        [
            T.StructField(_sample._KEY, T.LongType()),
            T.StructField(_sample._KEY2, T.LongType()),
            *(T.StructField(n, t) for n, t in _piece_fields(cfg)),
        ]
    )
    wanted = [_sample._at_t(j) for j in range(len(cfg.at.dims) if cfg.at else 0)]
    pieces = keyed.select(
        _sample._q(geom_col),
        *[_sample._q(c) for c in wanted],
        _sample._KEY,
        _sample._KEY2,
    ).mapInArrow(
        _pieces_task(cfg, geom_col, _DENSE, _BLOCK_MIN, _cell_cap()), piece_schema
    )
    finished = _through_spark(pieces, cfg, units, stats)
    mine = [_sample._q(c) for c in zones_df.columns]
    joined = finished.join(
        keyed.select(*mine, _sample._KEY, _sample._KEY2, _sample._N),
        [_sample._KEY, _sample._KEY2],
    )
    copy = "__gbx_copy"
    unmoved = (
        _sample._q("cells") < 0
    )  # the zone has no place in the grid: NULL cells and statistics
    nulled = {n for n, _ in _out_names(cfg, stats)} | {"cells"}
    return joined.withColumn(
        copy, F.explode(F.sequence(F.lit(1), F.col(_sample._N).cast("int")))
    ).select(
        *[
            (
                F.when(~unmoved, _sample._q(f.name)).alias(f.name)
                if f.name in nulled
                else _sample._q(f.name)
            )
            for f in schema.fields
        ]
    )
