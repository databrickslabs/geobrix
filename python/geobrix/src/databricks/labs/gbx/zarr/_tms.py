"""Tile matrix sets for pyramids: levels, offsets and the honest max zoom, all from morecantile (no TMS numbers here)."""

from __future__ import annotations

import math
from dataclasses import dataclass

import numpy as np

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


def tms_of(tms: str):
    """The morecantile ``TileMatrixSet`` for a tile matrix set id GeoBrix writes; refuses any other id."""
    import morecantile

    if tms not in TMS_IDS[:2]:
        raise ValueError(
            f"tms {tms!r} is not a tile matrix set GeoBrix writes. Fix: pass one of {', '.join(TMS_IDS)}."
        )
    return morecantile.tms.get(tms)


def _bounds(transform, shape):
    a, _, c, _, e, f = transform
    ny, nx = shape
    xs, ys = sorted((c, c + a * nx)), sorted((f, f + e * ny))
    return xs[0], ys[0], xs[1], ys[1]


def source_zoom(tms: str, src_crs: str, transform, shape) -> int:
    """The smallest zoom whose cell is no larger than the source cell after the warp (GDAL's suggested resolution)."""
    from rasterio.warp import calculate_default_transform

    from databricks.labs.gbx.core.crs import resolve_crs

    t = tms_of(tms)
    dst, _, _ = calculate_default_transform(
        resolve_crs(src_crs),
        t.rasterio_crs,
        shape[1],
        shape[0],
        *_bounds(transform, shape),
    )
    res = abs(dst.a)
    for z in range(t.minzoom, t.maxzoom + 1):
        if t.matrix(z).cellSize <= res * (1 + _EPS):
            return z
    return t.maxzoom


def _lonlat_bounds(tms: str, src_crs: str, transform, shape):
    from databricks.labs.gbx.core.crs import get_transformer
    from databricks.labs.gbx.zarr.errors import ZarrUnsupported

    w, s, e, n = get_transformer(src_crs, "EPSG:4326").transform_bounds(
        *_bounds(transform, shape), densify_pts=21
    )
    if e < w:
        raise ZarrUnsupported(
            "The source crosses the antimeridian, so its tiles wrap around the map edge.",
            fix="pass wrap_longitude.",
        )
    if tms == "WebMercatorQuad":
        s, n = max(s, -_MERCATOR_LAT), min(n, _MERCATOR_LAT)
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

    from databricks.labs.gbx.core.crs import crs_to_canonical, resolve_crs

    t = tms_of(tms)
    zmax = source_zoom(tms, src_crs, transform, shape)
    if max_zoom is None:
        max_zoom = zmax
    elif max_zoom > zmax:
        raise ValueError(
            f"max_zoom={max_zoom} is finer than the data. "
            f"Fix: leave max_zoom unset, or pass at most {zmax}, the zoom of the source resolution."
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
    crs = crs_to_canonical(
        resolve_crs("EPSG:3857" if tms == "WebMercatorQuad" else "OGC:CRS84")
    )
    out = []
    for z in range(max_zoom, min_zoom - 1, -1):
        tiles = list(t.tiles(w, s, e, n, [z], truncate=True))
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
    """Levels in the source CRS, each half the one before, until one chunk covers it (or ``levels`` of them)."""
    from databricks.labs.gbx.core.crs import crs_to_canonical, resolve_crs

    a, _, c, _, e, f = transform
    ny, nx = shape
    crs = crs_to_canonical(resolve_crs(src_crs))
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
    return (level.z, level.x0 + c, level.y0 + r)
