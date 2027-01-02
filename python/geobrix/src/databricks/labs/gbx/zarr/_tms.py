"""Tile matrix sets for pyramids: levels, offsets and the honest max zoom, all from morecantile (no TMS numbers here)."""

from __future__ import annotations

import math
from dataclasses import dataclass

import numpy as np

from databricks.labs.gbx.zarr.errors import ZarrUnsupported

TMS_IDS = ("WebMercatorQuad", "WorldCRS84Quad", "native")
TILE = 256
URIS = {t: f"http://www.opengis.net/def/tilematrixset/OGC/1.0/{t}" for t in TMS_IDS[:2]}
_EPS = 1e-9
_MERCATOR_LAT = 85.0511


@dataclass(frozen=True)
class Level:
    """One pyramid level: its name, tile offsets (None for a native level), grid shape, geotransform and CRS."""

    name: str
    z: int | None
    x0: int | None
    y0: int | None
    x1: int | None
    y1: int | None
    shape: tuple[int, int]
    transform: tuple[float, float, float, float, float, float]
    crs: str

    @property
    def cell(self) -> float:
        return abs(self.transform[0])

    @property
    def transform_affine(self):
        """The geotransform as a ``rasterio.Affine`` (what ``rasterio.warp.reproject`` takes)."""
        import rasterio

        return rasterio.Affine(*self.transform)


def tms_of(tms: str):
    """The morecantile ``TileMatrixSet`` for a tile matrix set id GeoBrix writes; refuses any other id."""
    import morecantile

    if tms not in TMS_IDS[:2]:
        raise ValueError(
            f"tms {tms!r} is not a tile matrix set GeoBrix writes. Fix: pass one of {', '.join(TMS_IDS)}."
        )
    return morecantile.tms.get(tms)


def _check_grid(transform, shape) -> None:
    """Refuse a grid the level math cannot honour: empty, degenerate or rotated."""
    a, b, _, d, e, _ = transform
    ny, nx = shape
    if ny < 1 or nx < 1:
        raise ValueError(
            f"shape {tuple(shape)} has no cells. Fix: pass a (rows, columns) shape of at least (1, 1)."
        )
    if a == 0 or e == 0:
        raise ValueError(
            f"transform {tuple(transform)} has a zero cell size. Fix: pass a transform with non-zero cells."
        )
    if abs(b) > _EPS * abs(a) or abs(d) > _EPS * abs(e):
        raise ValueError(
            f"transform {tuple(transform)} is rotated or skewed, and pyramid levels are axis-aligned. "
            "Fix: pass an axis-aligned grid, or resample first."
        )


def _bounds(transform, shape):
    _check_grid(transform, shape)
    a, _, c, _, e, f = transform
    ny, nx = shape
    xs, ys = sorted((c, c + a * nx)), sorted((f, f + e * ny))
    return xs[0], ys[0], xs[1], ys[1]


def _outside_mercator(tms: str) -> ZarrUnsupported:
    return ZarrUnsupported(
        f"The source lies wholly beyond latitude {_MERCATOR_LAT}, which {tms} does not cover.",
        fix="use tms='WorldCRS84Quad' or tms='native' for a polar source.",
    )


_BEYOND_FIX = (
    "pass longitudes from -180 to 360 (gbx_zarr_pyramid rolls a 0..360 grid into -180..180 itself), "
    "or select a region with sel."
)
_M_PER_DEG = 111_319.49  # metres per degree of latitude (sphere), to size a source cell in a target's units
_DEGENERATE = 4.0  # GDAL's suggestion this many times coarser than the source's own cell is a pole artefact
_POLE_LAT = 89.0  # GDAL's suggestion holds short of this latitude; from it to the pole the own cell takes over


def _own_cell(tms: str, src, transform, lat: float) -> float:
    """The source cell in the tile matrix set's units, from its ground size at latitude ``lat`` (either hemisphere)."""
    cell = math.sqrt(abs(transform[0] * transform[4]))
    metres = (
        cell * _M_PER_DEG if src.is_geographic else cell * src.linear_units_factor[1]
    )
    if tms == "WebMercatorQuad":
        return metres / max(math.cos(math.radians(min(abs(lat), _MERCATOR_LAT))), _EPS)
    return metres / _M_PER_DEG


def source_zoom(tms: str, src_crs: str, transform, shape) -> int:
    """The first zoom whose cell is no coarser than the source resolution after the warp (GDAL's suggested resolution).

    A geographic source is clipped to the latitudes WebMercatorQuad covers and to +-180 longitude first, so a global
    grid's poles and half-cell overhang do not skew the resolution; more than half a cell past +-180 is refused.
    A geographic source into WorldCRS84Quad is an identity warp, so its degree cell sizes the zoom directly.

    GDAL's suggestion degenerates for a box around a pole (the warp spans every longitude, so a 1 km box at the pole
    gets cells of 2.5 degrees). When the box's polar-most latitude (either pole) is past 89 degrees and the suggestion
    is more than four times coarser than the source's own cell, the resolution moves from GDAL's towards the own cell,
    geometrically, by the fraction of the last degree the box reaches: none at 89, all at the pole. Short of 89 GDAL's
    suggestion stands, and the zoom climbs smoothly to the own cell with no step (EPSG:3413, 1 km cells, 200 km box:
    edge at 88.9 z2, 89.1 z3, 89.5 z4, 89.9 z6, around the pole z7).
    """
    from rasterio.warp import calculate_default_transform

    from databricks.labs.gbx.core.crs import resolve_crs

    t = tms_of(tms)
    src = resolve_crs(src_crs)
    left, bottom, right, top = _bounds(transform, shape)
    height, width = shape
    if src.is_geographic:
        slack = abs(transform[0]) * (0.5 + _EPS)
        if (
            right <= -180.0
            or left >= 180.0
            or right > 180.0 + slack
            or left < -180.0 - slack
        ):
            raise ZarrUnsupported(
                f"The source spans longitudes {left:g} to {right:g}, beyond +-180, so its tiles would wrap around the map edge.",
                fix=_BEYOND_FIX,
            )
        lo, hi = max(left, -180.0), min(right, 180.0)
        width = max(1, round(width * (hi - lo) / (right - left)))
        left, right = lo, hi
        if tms == "WebMercatorQuad":
            lo, hi = max(bottom, -_MERCATOR_LAT), min(top, _MERCATOR_LAT)
            if lo >= hi:
                raise _outside_mercator(tms)
            height = max(1, round(height * (hi - lo) / (top - bottom)))
            bottom, top = lo, hi
        lat, polar = (bottom + top) / 2, max(abs(bottom), abs(top))
        if tms == "WorldCRS84Quad":
            return _first_zoom(t, math.sqrt(abs(transform[0] * transform[4])))
    else:
        _, lat_s, _, lat_n = _lonlat_bounds(tms, src_crs, transform, shape)
        lat, polar = (lat_s + lat_n) / 2, max(abs(lat_s), abs(lat_n))
    dst, _, _ = calculate_default_transform(
        src, t.rasterio_crs, width, height, left, bottom, right, top
    )
    res = abs(dst.a)
    toward_pole = min(max(polar - _POLE_LAT, 0.0) / (90.0 - _POLE_LAT), 1.0)
    if toward_pole > 0.0:
        own = _own_cell(tms, src, transform, lat)
        if res > _DEGENERATE * own:
            res = math.exp(
                (1.0 - toward_pole) * math.log(res) + toward_pole * math.log(own)
            )
    return _first_zoom(t, res)


_LON_TOL = 1e-6  # of a cell: how far past a limit a longitude may be and still be on it
_CIRCLE_TOL = 0.01  # of a cell: how far a grid's span may be from 360 degrees and still be the whole circle


@dataclass(frozen=True)
class Wrapped:
    """A longitude axis put into -180..180 (``wrap_longitudes``): ``index[p]`` is the input centre of plan column
    ``p`` (-1 for a column the source lacks, a grid of the whole circle with gaps), ``first`` the centre of plan
    column 0, ``periodic`` whether the columns go round the whole circle (a window past either end then reads the
    other end) and ``centres`` the wrapped centres of a grid with no gaps (``None`` otherwise).
    """

    index: np.ndarray
    first: float
    periodic: bool
    centres: np.ndarray | None = None


def _circle(count: int, step: float) -> bool:
    """Whether ``count`` cells of ``step`` degrees go round the whole circle."""
    return abs(count * step - 360.0) <= step * _CIRCLE_TOL


def goes_round(lon, step: float) -> bool:
    """Whether the longitude centres ``lon`` (west to east, as stored) go round the whole circle: their cells span 360
    degrees, a grid stored 0..360 inclusive (its last centre is its first again) counted once. A grid that does has
    its ends as neighbours, whatever range it is stored in and whether or not it is wrapped into -180..180.
    """
    lon = np.asarray(lon, dtype=np.float64)
    step = abs(float(step))
    if lon.size < 2 or not np.isfinite(lon).all() or step <= 0:
        return False
    count = lon.size
    if abs(lon[-1] - lon[0] - 360.0) <= step * _CIRCLE_TOL:
        count -= 1
    return _circle(count, step)


def wrap_longitudes(lon, step: float, *, fill: bool = False) -> Wrapped | None:
    """The longitude centres ``lon`` (in plan order, west to east) put into -180..180, or ``None`` when they need
    nothing (they are already there and do not go round the circle, or lie outside -180..360, which the level math
    refuses).

    A centre past 180 moves 360 degrees west, so a 0..360 grid becomes -180..180 and a grid wholly east of 180 is
    shifted. A centre at exactly 180 stays there. ``lon`` may hold two arcs, the one up to the end of a stored
    longitude axis and then the one from its start (a selection across the seam): they are joined as one run. A grid
    stored 0..360 inclusive (its last centre is its first again) drops that repeat.

    A source that crosses 180 without covering the circle has a gap once wrapped. With ``fill`` (a tile matrix set)
    the grid becomes the whole circle on the source's own lattice, and ``index`` is -1 for the columns it lacks; they
    are empty cells, and a chunk with nothing in it is not written. Without it (a native level) such a source is
    refused. ``periodic`` is true for any grid that goes round the circle, wrapped or not: a kernel at one end of it
    must see the cells at the other.
    """
    from databricks.labs.gbx.zarr.errors import ZarrUnsupported

    lon = np.asarray(lon, dtype=np.float64)
    step = abs(float(step))
    tol = step * _LON_TOL
    if (
        lon.size < 2
        or not np.isfinite(lon).all()
        or lon.min() < -180.0 - tol
        or lon.max() > 360.0 + tol
    ):
        return None
    drops = np.diff(lon) < 0
    if not drops.any() and lon.max() <= 180.0 + tol:
        # inside already: only a grid that goes round the circle has something to say (its ends are neighbours)
        if not _circle(lon.size, step):
            return None
        return Wrapped(np.arange(lon.size, dtype=np.int64), float(lon[0]), True)
    # the arcs of a seam selection: each drop is the seam, and what follows it is a turn further east
    u = lon + 360.0 * np.concatenate(([0.0], np.cumsum(drops)))
    keep = lon.size
    if abs(u[-1] - u[0] - 360.0) <= step * _CIRCLE_TOL:
        keep -= 1  # stored 0..360 inclusive: the last centre is the first again
    u = u[:keep]
    k = np.where(u > 180.0 + tol, np.ceil((u - 180.0 - tol) / 360.0), 0.0)
    w = u - 360.0 * k
    order = np.argsort(w, kind="stable")
    ws = w[order]
    if keep < 2 or (np.abs(np.diff(ws) - step) <= step * _CIRCLE_TOL).all():
        return Wrapped(order.astype(np.int64), float(ws[0]), _circle(keep, step), ws)
    span = f"{lon.min():g} to {lon.max():g}"
    if not fill:
        raise ZarrUnsupported(
            f"The source's longitudes {span} cross 180 without covering the whole globe, so a native level of them "
            "would be 360 degrees wide and mostly empty.",
            fix="leave wrap_longitude unset to keep their longitudes, or build a tile matrix set pyramid.",
        )
    nfull = round(360.0 / step)
    if not _circle(nfull, step):
        raise ZarrUnsupported(
            f"The source's longitudes {span} cross 180 and its {step:g} degree cells do not divide the circle, so "
            "its cells on the two sides of 180 are not one grid.",
            fix="select longitudes on one side of 180 with sel.",
        )
    # the circle on the source's own lattice: centres in (-180, 180], a centre at 180 stays at 180
    first = float(ws[0] + step * np.ceil((-180.0 + tol - ws[0]) / step))
    exact = (ws - first) / step
    pos = np.rint(exact)
    if (np.abs(exact - pos) > _CIRCLE_TOL).any():
        raise ZarrUnsupported(
            f"The source's longitudes {span} are not on one grid once the part east of 180 is moved west.",
            fix="select longitudes on one side of 180 with sel.",
        )
    pos = pos.astype(np.int64) % nfull
    if np.unique(pos).size != pos.size:
        raise ZarrUnsupported(
            f"The source's longitudes {span} overlap once wrapped round the circle.",
            fix="select less than 360 degrees of longitude with sel.",
        )
    index = np.full(nfull, -1, dtype=np.int64)
    index[pos] = order
    return Wrapped(index, first, True)


def _first_zoom(t, res: float) -> int:
    """The first zoom whose cell is no coarser than ``res``."""
    for z in range(t.minzoom, t.maxzoom + 1):
        if t.matrix(z).cellSize <= res * (1 + _EPS):
            return z
    return t.maxzoom


def _lonlat_bounds(tms: str, src_crs: str, transform, shape):
    from databricks.labs.gbx.core.crs import get_transformer

    w, s, e, n = get_transformer(src_crs, "EPSG:4326").transform_bounds(
        *_bounds(transform, shape), densify_pts=21
    )
    if e < w:
        raise ZarrUnsupported(
            "The source crosses the antimeridian, so its tiles wrap around the map edge.",
            fix="select a region that stays on one side of the antimeridian, or use tms='native'.",
        )
    w, e = max(w, -180.0), min(e, 180.0)
    if tms == "WebMercatorQuad":
        s, n = max(s, -_MERCATOR_LAT), min(n, _MERCATOR_LAT)
        if s >= n:
            raise _outside_mercator(tms)
    return w, s, e, n


def tile_levels(
    tms: str,
    src_crs: str,
    transform,
    shape,
    *,
    min_zoom: int = 0,
    max_zoom: int | None = None,
):
    """Tile-aligned levels covering the source, finest first; the finest is never finer than the data."""
    import morecantile

    from databricks.labs.gbx.core.crs import crs_to_exact_canonical, resolve_crs

    t = tms_of(tms)
    zmax = source_zoom(tms, src_crs, transform, shape)
    if max_zoom is None:
        max_zoom = zmax
    elif max_zoom > zmax:
        raise ValueError(
            f"max_zoom={max_zoom} is finer than the data. "
            f"Fix: leave max_zoom unset, or pass at most {zmax}, the first zoom whose cell is no coarser than "
            "the source resolution."
        )
    if min_zoom > max_zoom:
        raise ValueError(
            f"min_zoom={min_zoom} is above max_zoom={max_zoom}. Fix: pass min_zoom <= max_zoom."
        )
    if min_zoom < t.minzoom:
        raise ValueError(
            f"min_zoom={min_zoom} is below {t.minzoom}. Fix: pass min_zoom >= {t.minzoom}."
        )
    w, s, e, n = _lonlat_bounds(tms, src_crs, transform, shape)
    crs = crs_to_exact_canonical(
        resolve_crs("EPSG:3857" if tms == "WebMercatorQuad" else "OGC:CRS84")
    )
    out = []
    for z in range(max_zoom, min_zoom - 1, -1):
        tiles = list(t.tiles(w, s, e, n, [z], truncate=True))
        if not tiles:
            raise ZarrUnsupported(
                f"No {tms} tile covers the source at zoom {z}.",
                fix="check the source CRS and transform.",
            )
        x0, x1 = min(k.x for k in tiles), max(k.x for k in tiles)
        y0, y1 = min(k.y for k in tiles), max(k.y for k in tiles)
        ul = t.xy_bounds(morecantile.Tile(x0, y0, z))
        cell = t.matrix(z).cellSize
        out.append(
            Level(
                name=str(z),
                z=z,
                x0=x0,
                y0=y0,
                x1=x1,
                y1=y1,
                shape=((y1 - y0 + 1) * TILE, (x1 - x0 + 1) * TILE),
                transform=(cell, 0.0, ul.left, 0.0, -cell, ul.top),
                crs=crs,
            )
        )
    return out


def native_levels(src_crs: str, transform, shape, *, levels: int | None = None):
    """Levels in the source CRS, each half the one before, until one chunk covers it (or ``levels`` of them). Each
    level names the source CRS itself (``crs_to_exact_canonical``): an authority code only where it is that CRS, so a
    near match such as Dutch RD with a null datum shift keeps its WKT and is not moved onto EPSG:28992.
    """
    from databricks.labs.gbx.core.crs import crs_to_exact_canonical, resolve_crs

    _check_grid(transform, shape)
    if levels is not None and levels < 1:
        raise ValueError(
            f"levels={levels} asks for no levels. Fix: pass levels >= 1, or leave it unset."
        )
    a, _, c, _, e, f = transform
    ny, nx = shape
    crs = crs_to_exact_canonical(resolve_crs(src_crs))
    out = []
    i = 0
    while True:
        k = 2**i
        shp = (math.ceil(ny / k), math.ceil(nx / k))
        out.append(
            Level(
                str(i),
                None,
                None,
                None,
                None,
                None,
                shp,
                (a * k, 0.0, c, 0.0, e * k, f),
                crs,
            )
        )
        i += 1
        if max(shp) <= TILE or (levels is not None and i >= levels):
            return out


def gbx_tms_attr(tms: str, levels: list[Level]) -> dict:
    """The root ``gbx:tms`` attribute: the tile matrix set and each level's tile offsets."""
    if tms == "native":
        return {"id": "native", "tile_size": TILE, "levels": {}}
    return {
        "id": tms,
        "uri": URIS[tms],
        "tile_size": TILE,
        "levels": {
            lv.name: {"x0": lv.x0, "y0": lv.y0, "x1": lv.x1, "y1": lv.y1}
            for lv in levels
        },
    }


def level_coords(level: Level) -> tuple[np.ndarray, np.ndarray]:
    """Cell-centre ``y`` and ``x`` coordinates of a level."""
    a, _, c, _, e, f = level.transform
    ny, nx = level.shape
    return f + e * (np.arange(ny) + 0.5), c + a * (np.arange(nx) + 0.5)


def chunk_tile(level: Level, r: int, c: int) -> tuple[int, int, int]:
    """The web-map tile ``(z, x, y)`` for chunk row ``r`` and column ``c`` of a tile-aligned level."""
    if level.z is None:
        raise ValueError(
            f"level {level.name!r} is a native level and has no web-map tile. "
            "Fix: use chunk_tile only on a WebMercatorQuad or WorldCRS84Quad level."
        )
    return tile_at(level.z, level.x0, level.y0, r, c)


def tile_at(z: int, x0: int, y0: int, r: int, c: int) -> tuple[int, int, int]:
    """The web-map tile ``(z, x, y)`` of chunk row ``r`` and column ``c`` of a level whose first tile is
    ``(x0, y0)`` (the ``gbx:tms`` offsets): tile ranges are inclusive, so chunk ``(r, c)`` is tile
    ``(x0 + c, y0 + r)``. ``chunk_tile`` is this for a ``Level``."""
    return (z, x0 + c, y0 + r)
