"""The PMTiles v3 tile id (a Hilbert curve per zoom, zooms in order): numpy batch and scalar forms.

Bit-identical to ``pmtiles.tile.zxy_to_tileid`` / ``tileid_to_zxy`` (pmtiles 3.x). All arithmetic stays in int64:
the largest id (z 31) is ~6.15e18 < 2**63. The inverse finds the zoom with ``searchsorted`` over the level starts,
because pmtiles' ``3 * id + 1`` overflows int64 at z 31.

RUST-REVISIT: an integer kernel that touches every row; see the rust-revisit register, section 7 (``tiles._hilbert``).
"""

import numbers
from typing import Optional, Tuple

import numpy as np

MAX_ZOOM = 31
# LEVEL_START[z] = number of tiles in all zooms below z = (4**z - 1) // 3; index 32 = one past the last valid id.
LEVEL_START = np.array(
    [((1 << (2 * z)) - 1) // 3 for z in range(MAX_ZOOM + 2)], dtype=np.int64
)


def _rotate(n, x, y, rx, ry):
    """pmtiles ``rotate`` over arrays: where ry == 0, reflect when rx != 0, then swap x and y."""
    flip = (ry == 0) & (rx != 0)
    x = np.where(flip, n - 1 - x, x)
    y = np.where(flip, n - 1 - y, y)
    swap = ry == 0
    return np.where(swap, y, x), np.where(swap, x, y)


def tile_id_vec(z, x, y, valid=None) -> Tuple[np.ndarray, np.ndarray]:
    z = np.asarray(z, dtype=np.int64)
    x = np.asarray(x, dtype=np.int64)
    y = np.asarray(y, dtype=np.int64)
    ok = (
        np.ones(z.shape, dtype=bool)
        if valid is None
        else np.asarray(valid, dtype=bool).copy()
    )
    ok &= (z >= 0) & (z <= MAX_ZOOM)
    zc = np.where(ok, z, 0)
    n = np.left_shift(np.int64(1), zc)
    ok &= (x >= 0) & (y >= 0) & (x < n) & (y < n)
    x = np.where(ok, x, 0)
    y = np.where(ok, y, 0)
    zc = np.where(ok, zc, 0)
    acc = LEVEL_START[zc].copy()
    for a in range(
        MAX_ZOOM - 1, -1, -1
    ):  # bit a, high to low; rows with z <= a skip it
        live = zc > a
        s = np.int64(1 << a)
        rx = np.where(live, s & x, 0)
        ry = np.where(live, s & y, 0)
        acc += np.where(live, ((3 * rx) ^ ry) << a, 0)
        nx, ny = _rotate(s, x, y, rx, ry)
        x = np.where(live, nx, x)
        y = np.where(live, ny, y)
    return np.where(ok, acc, 0), ok


def tile_zxy_vec(tid, valid=None):
    tid = np.asarray(tid, dtype=np.int64)
    ok = (
        np.ones(tid.shape, dtype=bool)
        if valid is None
        else np.asarray(valid, dtype=bool).copy()
    )
    ok &= (tid >= 0) & (tid < LEVEL_START[MAX_ZOOM + 1])
    t = np.where(ok, tid, 0)
    z = np.searchsorted(LEVEL_START, t, side="right").astype(np.int64) - 1
    pos = t - LEVEL_START[z]
    x = np.zeros_like(t)
    y = np.zeros_like(t)
    for b in range(MAX_ZOOM):  # s = 1 << b while s < n
        s = np.int64(1 << b)
        live = z > b
        rx = np.where(live, (pos // 2) & s, 0)
        ry = np.where(live, (pos ^ rx) & s, 0)
        nx, ny = _rotate(s, x, y, rx, ry)
        x = np.where(live, nx + rx, x)
        y = np.where(live, ny + ry, y)
        pos = np.where(live, pos >> 1, pos)
    zero = np.zeros_like(t)
    return np.where(ok, z, zero), np.where(ok, x, zero), np.where(ok, y, zero), ok


_INT64_MIN, _INT64_MAX = -(1 << 63), (1 << 63) - 1


def _as_int(v) -> Optional[int]:
    """``v`` as a Python int, or None for what is no int64: None, a bool, text, NaN or infinity, a non-integral float,
    an int beyond int64. Never raises, so a UC handler or a row UDF answers NULL for a value it cannot use.
    """
    if isinstance(v, (bool, np.bool_)):
        return None
    try:
        if isinstance(v, numbers.Integral):
            n = int(v)
        elif isinstance(v, numbers.Real):
            f = float(v)
            if not f.is_integer():  # NaN, infinity and 1.5 are not
                return None
            n = int(f)
        else:
            return None
    except (OverflowError, ValueError, TypeError):
        return None
    return n if _INT64_MIN <= n <= _INT64_MAX else None


def tile_id(z, x, y) -> Optional[int]:
    z, x, y = _as_int(z), _as_int(x), _as_int(y)
    if z is None or x is None or y is None:
        return None
    ids, ok = tile_id_vec([z], [x], [y])
    return int(ids[0]) if ok[0] else None


def tile_zxy(tid) -> Optional[Tuple[int, int, int]]:
    tid = _as_int(tid)
    if tid is None:
        return None
    z, x, y, ok = tile_zxy_vec([tid])
    return (int(z[0]), int(x[0]), int(y[0])) if ok[0] else None
