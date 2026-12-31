"""Pure-Python MVT encoding + XYZ pyramid tiling (Spark-free, Serverless-safe)."""

import functools
import math
from typing import Any, Dict, Iterator, List, Tuple

import mapbox_vector_tile as mvt
import numpy as np
import shapely
from shapely.geometry.base import BaseGeometry

from ._geom import parse_geom
from ._props import to_native_props

MAX_ZOOM = 20
MAX_TILES = 1_000_000
BATCH = 4096  # the most tiles clipped, projected and encoded per vectorised call
# Bytes one vertex of a clipped tile holds while its batch is in flight: the GEOS clip, the coordinate arrays of the
# projection (about a dozen float64 and index arrays a vertex) and the projected copy. MEASURED (a 200,000-vertex
# polygon over z11-15, a batch of 2,048 tiles): about 150 bytes a vertex; 160 keeps a margin.
BYTES_PER_VERTEX = 160
DEFAULT_EXTENT = 4096
# Tile buffer in tile-local pixels (at `extent`). Features straddling a tile boundary are
# clipped to the tile box EXPANDED by this margin, so their geometry overhangs the [0,
# extent] core into the buffer. Without it, polygons/lines are hard-clipped exactly at the
# seam: the clip edge renders as a visible line and adjacent tiles' pieces don't join, so
# seams shift as the tile grid changes per zoom (the "tiles moving/disappearing" artifact).
# The renderer clips the overhang at draw time, so the join is seamless. 64/4096 ~= 1.5%.
DEFAULT_BUFFER = 64


def encode_layer(
    features: List[Dict[str, Any]],
    layer_name: str,
    extent: int = DEFAULT_EXTENT,
) -> bytes:
    """Encode features into one MVT layer blob.

    Each feature is ``{'geometry': <WKB/EWKB bytes, WKT/EWKT str, or Shapely geom>,
    'properties': dict}``. Geometry inputs route through the shared ``_geom.parse_geom``
    contract so every geom-accepting pyvx function accepts the same encodings.
    Callers are responsible for projecting to tile-local pixel coordinates [0, extent]
    before calling (e.g. via ``_to_tile_local``).
    Property values keep their native Python type (bool/int/float/str); a date or datetime is
    written as epoch milliseconds; other types are str()-ified via ``to_native_props``.

    Uses ``y_coord_down=True`` so the caller's y-axis (0 = top) is preserved
    as-is without an additional flip.
    """
    layer_feats = []
    for f in features:
        geom = f["geometry"]
        # Shapely geoms (already-projected tile-local coords) pass through untouched;
        # raw WKB/EWKB/WKT/EWKT inputs decode via the shared parse_geom contract.
        if isinstance(geom, BaseGeometry):
            shp = geom
        else:
            shp = parse_geom(geom)
        if shp is None or shp.is_empty:
            continue
        layer_feats.append(
            {
                "geometry": shp,
                "properties": to_native_props(f.get("properties")),
            }
        )
    return _encode(layer_feats, layer_name, extent)


def _encode(layer_feats: List[Dict[str, Any]], layer_name: str, extent: int) -> bytes:
    """The MVT layer blob of features already parsed (non-empty Shapely geometry, native properties)."""
    return mvt.encode(
        {"name": layer_name, "features": layer_feats},
        default_options={"extents": extent, "y_coord_down": True},
    )


def _lonlat_to_tile(lon: float, lat: float, z: int) -> Tuple[int, int]:
    n = 2**z
    x = int((lon + 180.0) / 360.0 * n)
    lat_r = math.radians(lat)
    y = int((1.0 - math.asinh(math.tan(lat_r)) / math.pi) / 2.0 * n)
    return max(0, min(n - 1, x)), max(0, min(n - 1, y))


def _tile_bounds(z: int, x: int, y: int) -> Tuple[float, float, float, float]:
    n = 2**z
    lon1 = x / n * 360.0 - 180.0
    lon2 = (x + 1) / n * 360.0 - 180.0
    lat1 = math.degrees(math.atan(math.sinh(math.pi * (1 - 2 * y / n))))
    lat2 = math.degrees(math.atan(math.sinh(math.pi * (1 - 2 * (y + 1) / n))))
    return lon1, min(lat1, lat2), lon2, max(lat1, lat2)


_MAX_MERC_LAT = 85.05112877980659  # Web Mercator latitude limit


def _project_batch(geoms, z, x, y, extent: int):
    """Project WGS-84 geometries into tile-pixel space, one vectorised call for all of them.

    ``geoms`` is an array of geometries, ``z``, ``x`` and ``y`` the tile of each (arrays of the same length). The
    arithmetic is the same IEEE operations, in the same order, as a per-vertex callback would run, so a vertex lands
    on the same float. The result has no Z (a Z of the input is dropped).
    """
    geoms = np.asarray(geoms, dtype=object)
    if shapely.has_z(geoms).any():
        geoms = shapely.force_2d(geoms)
    coords, idx = shapely.get_coordinates(geoms, return_index=True)
    n = np.left_shift(1, np.asarray(z, dtype="int64")).astype("float64")[idx]
    xt = np.asarray(x, dtype="float64")[idx]
    yt = np.asarray(y, dtype="float64")[idx]
    lon_min = xt / n * 360.0 - 180.0
    lon_scale = extent * n / 360.0
    lat = np.clip(coords[:, 1], -_MAX_MERC_LAT, _MAX_MERC_LAT)
    s = np.sin(np.radians(lat))
    merc = 0.5 - np.log((1.0 + s) / (1.0 - s)) / (4.0 * np.pi)  # [0,1], 0=north
    px = (coords[:, 0] - lon_min) * lon_scale
    py = (merc * n - yt) * extent
    return shapely.set_coordinates(geoms, np.column_stack((px, py)))


def _to_tile_local(geom, z: int, x: int, y: int, extent: int):
    """Project a WGS-84 geometry into [0, extent] tile-pixel space for tile (z, x, y).

    X is linear in longitude; Y uses the **Web Mercator** projection because latitude
    is nonlinear in the XYZ tile grid. A linear-in-latitude mapping is very wrong for
    large low-zoom tiles (a feature drifts south by degrees) and only converges at high
    zoom — which renders as data that "moves north as you zoom in". Origin is the NW
    corner (x=0, y=0); coords outside [0, extent] are the buffer overhang.
    """
    return _project_batch(np.array([geom], dtype=object), [z], [x], [y], extent)[0]


def check_zooms(min_z: int, max_z: int) -> None:
    """Refuse a zoom range a pyramid cannot take (shared by the MVT and GeoJSON pyramids)."""
    if min_z < 0:
        raise ValueError(f"min_z must be >= 0; got {min_z}")
    if max_z < min_z:
        raise ValueError(f"max_z ({max_z}) must be >= min_z ({min_z})")
    if max_z > MAX_ZOOM:
        raise ValueError(f"max_z {max_z} exceeds MAX_ZOOM {MAX_ZOOM}")


def tile_spans(shp, min_z: int, max_z: int) -> Dict[int, Tuple[range, range]]:
    """The ``(x range, y range)`` of the tiles a feature's bounds touch at each zoom of ``[min_z, max_z]``.

    Counts the tiles first and raises when the pyramid would pass ``MAX_TILES``, before anything is emitted.
    """
    minx, miny, maxx, maxy = shp.bounds
    total = 0
    spans: Dict[int, Tuple[range, range]] = {}
    for z in range(min_z, max_z + 1):
        # Tile y increases southward, so SW corner has higher y than NE corner.
        x_sw, y_sw = _lonlat_to_tile(minx, miny, z)
        x_ne, y_ne = _lonlat_to_tile(maxx, maxy, z)
        xr = range(min(x_sw, x_ne), max(x_sw, x_ne) + 1)
        yr = range(min(y_ne, y_sw), max(y_ne, y_sw) + 1)
        spans[z] = (xr, yr)
        total += len(xr) * len(yr)
        if total > MAX_TILES:
            raise ValueError(
                f"pyramid would emit > {MAX_TILES} tiles; narrow the zoom range"
            )
    return spans


def pyramid_tiles(
    geom: Any,
    attrs: Any,
    min_z: int,
    max_z: int,
    layer_name: str,
    extent: int = DEFAULT_EXTENT,
    buffer: int = DEFAULT_BUFFER,
) -> Iterator[Tuple[int, int, int, bytes]]:
    """Yield ``(z, x, y, mvt_bytes)`` for every tile a WGS-84 feature intersects across [min_z, max_z].

    Yields incrementally (no buffering) to keep worker memory flat. Limits:
    - ``max_z`` <= MAX_ZOOM (20).
    - Total intersecting tiles <= MAX_TILES (1,000,000); raises ValueError if exceeded.

    Args:
        geom: WKB/EWKB bytes, WKT/EWKT str, or Shapely geometry in EPSG:4326
            (decoded via the shared ``_geom.parse_geom`` contract).
        attrs: Mapping or PySpark Row of feature attributes.
        min_z: Minimum zoom level (inclusive).
        max_z: Maximum zoom level (inclusive).
        layer_name: MVT layer name written into each tile blob.
        extent: Tile coordinate extent (default 4096).
        buffer: Tile-local-pixel overhang each tile keeps beyond its [0, extent] core, so
            seam-straddling features aren't hard-clipped at tile edges (default 64). Set 0
            to disable (exact-tile clip).
    """
    check_zooms(min_z, max_z)
    if isinstance(geom, BaseGeometry):
        shp = geom
    else:
        shp = parse_geom(geom)
    if shp is None or shp.is_empty:
        return
    props = to_native_props(attrs)
    spans = tile_spans(shp, min_z, max_z)
    # RUST-REVISIT: the tiles of a feature are cut in batches (all zooms together; up to BATCH tiles, fewer for a feature of
    # many vertices, see `batch_for`): one GEOS clip call, one
    # vectorised projection, then one encode per tile. Measured per tile (100k points, z10-14, local): see the MVT
    # encode row in section 7 of the Rust register. What is left per tile is `mapbox_vector_tile.encode`.
    pad = buffer / extent
    batch = batch_for(int(shapely.get_num_coordinates(shp)))
    for z_arr, x_arr, y_arr, boxes in _tile_batches(spans, min_z, max_z, pad, batch):
        clipped = shapely.intersection(shp, boxes)
        keep = ~shapely.is_empty(clipped)
        if not keep.all():
            clipped, z_arr, x_arr, y_arr = (
                clipped[keep],
                z_arr[keep],
                x_arr[keep],
                y_arr[keep],
            )
        if len(clipped) == 0:
            continue
        local = _project_batch(clipped, z_arr, x_arr, y_arr, extent)
        for z, x, y, g in zip(z_arr.tolist(), x_arr.tolist(), y_arr.tolist(), local):
            yield (
                z,
                x,
                y,
                _encode([{"geometry": g, "properties": props}], layer_name, extent),
            )


@functools.lru_cache(maxsize=None)
def _batch_budget_bytes() -> int:
    """The bytes a batch of clipped tiles may hold: the task's decoded budget (64 MiB on Serverless, 1.5 GiB classic).
    Read once for the process (the runtime does not change), so a point feature does not pay for it.
    """
    from databricks.labs.gbx.pyrx.core.budget import decoded_budget_bytes

    return decoded_budget_bytes("auto")


def batch_for(n_vertices: int) -> int:
    """Tiles a batch of this feature holds: ``BATCH``, fewer when ``n_vertices`` times the tiles would pass the budget.

    Every tile of a feature may hold most of the feature (a polygon that covers its tiles), so the bound takes the
    feature's own vertex count; a point or a small feature keeps ``BATCH`` and a big polygon falls toward one tile.
    """
    cap = _batch_budget_bytes() // BYTES_PER_VERTEX // max(1, n_vertices)
    return max(1, min(BATCH, cap))


def _tile_batches(spans, min_z: int, max_z: int, pad: float, batch: int = BATCH):
    """Yield ``(z, x, y, boxes)`` arrays of exactly ``batch`` tiles (fewer at the end), in the order z, x, y.

    ``boxes`` holds each tile's box grown by ``pad`` of its width and height (the buffer). A tile edge is computed once
    for each distinct x or y, with ``math`` as ``_tile_bounds`` does, so the box is the one that function gives. The
    columns are built as lists and made arrays once for a batch: a point is one tile a zoom, and an array call for
    each zoom would cost more than the tile.
    """
    cols: Tuple[List, ...] = ([], [], [], [], [], [], [])
    zs, xs, ys, lon1, lon2, lat1, lat2 = cols
    for z in range(min_z, max_z + 1):
        xr, yr = spans[z]
        nx, ny = len(xr), len(yr)
        n = 2**z
        lon = [i / n * 360.0 - 180.0 for i in range(xr.start, xr.stop + 1)]
        lat = [
            math.degrees(math.atan(math.sinh(math.pi * (1 - 2 * i / n))))
            for i in range(yr.start, yr.stop + 1)
        ]
        total = nx * ny
        if total > 16:
            lon_a, lat_a = np.array(lon), np.array(lat)
        start = 0
        while start < total:
            stop = min(start + batch - len(zs), total)
            if stop - start <= 16:  # the usual feature: a few tiles of a zoom
                for k in range(start, stop):
                    xi, yi = divmod(k, ny)
                    zs.append(z)
                    xs.append(xr.start + xi)
                    ys.append(yr.start + yi)
                    lon1.append(lon[xi])
                    lon2.append(lon[xi + 1])
                    lat1.append(lat[yi])
                    lat2.append(lat[yi + 1])
            else:
                k = np.arange(start, stop)
                xi, yi = k // ny, k % ny
                zs.extend([z] * len(k))
                xs.extend((xr.start + xi).tolist())
                ys.extend((yr.start + yi).tolist())
                lon1.extend(lon_a[xi].tolist())
                lon2.extend(lon_a[xi + 1].tolist())
                lat1.extend(lat_a[yi].tolist())
                lat2.extend(lat_a[yi + 1].tolist())
            start = stop
            if len(zs) >= batch:
                yield _boxes(cols, pad)
                for c in cols:
                    c.clear()
    if zs:
        yield _boxes(cols, pad)


def _boxes(cols, pad: float):
    zs, xs, ys, lon1, lon2, lat1, lat2 = cols
    z, x, y = (np.array(c, dtype="int64") for c in (zs, xs, ys))
    lon1, lon2, lat1, lat2 = (
        np.array(c, dtype="float64") for c in (lon1, lon2, lat1, lat2)
    )
    miny, maxy = np.minimum(lat1, lat2), np.maximum(lat1, lat2)
    bx = (lon2 - lon1) * pad
    by = (maxy - miny) * pad
    return z, x, y, shapely.box(lon1 - bx, miny - by, lon2 + bx, maxy + by)
