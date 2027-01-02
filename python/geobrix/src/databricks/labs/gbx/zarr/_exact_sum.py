"""The exact ``sum`` of a lon/lat source on a WorldCRS84Quad or WebMercatorQuad level (the pyramid's finest level).

GDAL's sum warp (``GWKSumPreservingThread``) clips each source cell against each level cell as a polygon whenever its
transform is not a plain affine one. For a geographic source it never is: GDAL adds a reprojection step (the
``CENTER_LONG`` one) even from CRS84 to CRS84. Where a source cell's west edge lies on the level cell's west edge,
the clip makes a point a few ULPs off the corner, sorts it into a self-crossing polygon, and keeps about half the
cell. ERA5's edges (odd multiples of 0.125 degrees) meet many level edges, so whole columns came out short.

Here a lon/lat cell maps to a rectangle on either level (Mercator keeps lon/lat rectangles), so GDAL's own sum (each
source cell's share inside the level cell, measured in level units) factors into one overlap matrix per axis:

    sum   = Wy @ (data, holes as 0) @ Wx.T
    cover = Wy @ valid @ Wx.T

On a Web Mercator level the share is measured in Mercator metres, the level's own unit. That is the exact share of
the level cell's area, and GDAL computes the same: within 1e-10 relative from 5.6 source cells a level cell down to
0.05, once ``XSCALE`` is the true ratio. A split linear in latitude is off by 1e-3 to 3e-3 relative.

``Wy`` and ``Wx`` are sparse (a level cell meets one to four source rows and columns). Every edge is ``c + a * index``
of the whole grid, source and level, so a window gives the same numbers as the whole and the bytes do not follow how
the work is cut. ``# RUST-REVISIT: TRACK (low)``: two scipy sparse products, about 0.2 ms a 256 x 256 atom step
(GDAL's warp and cover took about 70 ms); a fused Rust pass is estimated at 2-4x on that share only.
"""

from __future__ import annotations

import logging
import math

import numpy as np

_LOG = logging.getLogger(__name__)

R_3857 = 6378137.0
# Source cells (as a fraction of one) that a level cell must cover with valid data for its ``sum`` to be a total: a
# level cell with no more holds the missing value (the residue of an edge is no total of anything)
SUM_EMPTY = 1e-9


def separable_kind(src_crs, level_crs, src_transform, src_shape) -> str | None:
    """``"crs84"`` or ``"3857"`` when the exact sum applies: a lon/lat WGS 84 source on an axis-aligned grid, on a
    lon/lat or a Web Mercator level. ``None`` for any other pair, which GDAL warps. ``src_shape`` is the grid's
    ``(rows, columns)``: a lon/lat grid must be wrapped into -180..180 first (see ``lon_range_refusal``).
    """
    from databricks.labs.gbx.core.crs import crs_equal

    a, b, _, d, e, _ = tuple(src_transform)[:6]
    if b != 0 or d != 0 or a == 0 or e == 0:
        return None
    if not crs_equal(str(src_crs), "OGC:CRS84", ignore_axis_order=True):
        return None
    if crs_equal(str(level_crs), "OGC:CRS84", ignore_axis_order=True):
        kind = "crs84"
    elif crs_equal(str(level_crs), "EPSG:3857"):
        kind = "3857"
    else:
        return None
    why = lon_range_refusal(src_transform, src_shape)
    if why is not None:
        _LOG.warning("sum: no exact sum, GDAL warps it instead: %s", why)
        return None
    return kind


# how far (degrees) a cell centre may sit past -180 or 180, or the grid past 360, by rounding alone
_LON_SLACK = 1e-9


def lon_range_refusal(src_transform, src_shape) -> str | None:
    """Why a lon/lat grid cannot take the exact sum, or ``None``. The weights follow the level's -180..180 only, so
    a column centred past 180 (a 0..360 grid not wrapped first) would be dropped, and a grid wider than 360 degrees
    would count some places twice."""
    a, _, c = tuple(src_transform)[:3]
    nx = int(src_shape[1])
    first, last = c + a * 0.5, c + a * (nx - 0.5)
    lo, hi = min(first, last), max(first, last)
    if lo < -180.0 - _LON_SLACK or hi > 180.0 + _LON_SLACK:
        return f"the cell centres run from {lo:g} to {hi:g} degrees east, outside -180..180 (wrap the grid first)"
    if abs(a) * nx > 360.0 + _LON_SLACK:
        return f"the grid spans {abs(a) * nx:g} degrees of longitude, more than 360"
    return None


def _merc_y(lat: np.ndarray) -> np.ndarray:
    """EPSG:3857 northings of latitudes; NaN at and past the poles, where the projection has none (GDAL then skips
    the source cell, and so does ``overlap``)."""
    lat = np.asarray(lat, np.float64)
    out = np.full(lat.shape, np.nan)
    ok = np.abs(lat) < 90.0
    out[ok] = R_3857 * np.log(np.tan(math.pi / 4 + np.radians(lat[ok]) / 2))
    return out


def overlap(src_edges: np.ndarray, dst_edges: np.ndarray):
    """``W[d, s]`` (CSR, indices sorted): the share of source cell ``s`` inside destination cell ``d`` along one axis.
    Either edge order; a source cell with an edge that is not a number has no share. Built from the destination cells
    between each source cell's edges only, so the work and the storage are the non-zeros.
    """
    from scipy import sparse

    src_edges = np.asarray(src_edges, np.float64)
    dst_edges = np.asarray(dst_edges, np.float64)
    s_lo = np.fmin(src_edges[:-1], src_edges[1:])
    s_hi = np.fmax(src_edges[:-1], src_edges[1:])
    d_lo = np.minimum(dst_edges[:-1], dst_edges[1:])
    d_hi = np.maximum(dst_edges[:-1], dst_edges[1:])
    nd, ns = d_lo.size, s_lo.size
    ok = np.isfinite(src_edges[:-1]) & np.isfinite(src_edges[1:]) & (s_hi > s_lo)
    asc = nd < 2 or d_lo[0] <= d_lo[-1]
    lo_s, hi_s = (d_lo, d_hi) if asc else (d_lo[::-1], d_hi[::-1])
    first = np.searchsorted(hi_s, np.where(ok, s_lo, 0.0), side="right")
    last = np.searchsorted(lo_s, np.where(ok, s_hi, 0.0), side="left")
    span = np.where(ok, last - first, 0)
    width = int(span.max(initial=0))
    if width <= 0:
        return sparse.csr_matrix((nd, ns))
    src = np.nonzero(ok)[0]
    k = first[src, None] + np.arange(width)[None]
    inside = k < nd
    kk = np.minimum(k, nd - 1)
    got = np.minimum(hi_s[kk], s_hi[src, None]) - np.maximum(lo_s[kk], s_lo[src, None])
    share = np.where(inside, np.clip(got, 0.0, None), 0.0) / (s_hi - s_lo)[src, None]
    rows = kk if asc else nd - 1 - kk
    keep = share > 0
    cols = np.broadcast_to(src[:, None], k.shape)[keep]
    w = sparse.csr_matrix((share[keep], (rows[keep], cols)), shape=(nd, ns))
    w.sort_indices()
    return w


def weights(
    src_transform,
    src_origin,
    src_shape,
    level_transform,
    level_origin,
    level_shape,
    kind: str,
):
    """``(Wy, Wx)`` of a window of the source (rows and columns from ``src_origin = (r0, c0)``, ``src_shape``) onto
    a window of the level (from ``level_origin = (ya, xa)``, ``level_shape``). ``src_transform`` and
    ``level_transform`` are those of the whole grids. For ``"3857"`` the shares are in Mercator metres (the level
    cell's area), not linear in latitude."""
    a, _, c, _, e, f = tuple(src_transform)[:6]
    A, _, C, _, E, F = tuple(level_transform)[:6]
    r0, c0 = src_origin
    ya, xa = level_origin
    ny, nx = src_shape
    nyd, nxd = level_shape
    sx = c + a * (c0 + np.arange(nx + 1, dtype=np.float64))
    sy = f + e * (r0 + np.arange(ny + 1, dtype=np.float64))
    lx = C + A * (xa + np.arange(nxd + 1, dtype=np.float64))
    ly = F + E * (ya + np.arange(nyd + 1, dtype=np.float64))
    if kind == "3857":
        sx = R_3857 * np.radians(sx)
        sy = _merc_y(sy)
    elif kind != "crs84":
        raise ValueError(f"no exact sum onto a {kind!r} level")
    return overlap(sy, ly), overlap(sx, lx)


def sum_step(
    w, piece: np.ndarray, nodata=float("nan"), fill=float("nan"), dtype=None
) -> np.ndarray:
    """The exact ``sum`` of one step ``piece`` (rows, columns) with the weights ``w`` of ``weights``: NaN and
    ``nodata`` are holes, and a level cell whose valid cover is at most ``SUM_EMPTY`` is ``fill``. In ``dtype``
    (default ``piece``'s)."""
    Wy, Wx = w
    piece = np.asarray(piece)
    valid = ~np.isnan(piece) if piece.dtype.kind == "f" else np.ones(piece.shape, bool)
    if nodata is not None and not np.isnan(np.float64(nodata)):
        valid &= piece != nodata
    data = np.where(valid, piece, 0).astype(np.float64, copy=False)
    total = (Wx @ (Wy @ data).T).T
    cover = (Wx @ (Wy @ valid.astype(np.float64)).T).T
    return np.where(cover <= SUM_EMPTY, fill, total).astype(
        dtype or piece.dtype, copy=False
    )
