"""GeoJSON tiles: the RFC 7946 twin of ``_mvt.pyramid_tiles`` (spec 2.4a).

Every stage runs over all tiles of one zoom at once (shapely ufuncs broadcast over arrays of tile boxes), in batches of
``BATCH`` tiles; the per-tile Python is only the string join. RUST-REVISIT: clip, simplify, set_precision and
to_geojson are GEOS; the register row (section 7, "GeoJSON tile encode") holds the assessment.
"""

import json
import math
from typing import Any, Iterator, Tuple

import numpy as np
import shapely

from databricks.labs.gbx.pyvx._geom import parse_geom
from databricks.labs.gbx.pyvx._mvt import _tile_bounds, check_zooms, tile_spans
from databricks.labs.gbx.pyvx._props import to_native_props

TILE_PX = 256
DEFAULT_BUFFER = 4
BATCH = 4096
_HEAD = '{"type":"FeatureCollection","features":['
_TAIL = "]}"


def digits(z: int) -> int:
    """Decimal places a pixel at zoom ``z`` needs: rounding moves a vertex by at most half a pixel."""
    return max(0, math.ceil(math.log10(TILE_PX * 2**z / 360.0)))


def feature_collection(features_json) -> bytes:
    """The UTF-8 FeatureCollection of already-encoded feature texts."""
    return (_HEAD + ",".join(features_json) + _TAIL).encode("utf-8")


def _finite(props: dict) -> dict:
    """The properties with each NaN or infinite float as None: JSON has no such number, so the tile would not parse."""
    return {
        k: None if isinstance(v, float) and not math.isfinite(v) else v
        for k, v in props.items()
    }


def pyramid_tiles(
    geom: Any, attrs: Any, min_z: int, max_z: int, buffer: int = DEFAULT_BUFFER
) -> Iterator[Tuple[int, int, int, bytes]]:
    """Yield ``(z, x, y, geojson_bytes)`` for every tile a WGS-84 feature touches across ``[min_z, max_z]``.

    Each tile holds one feature, clipped to the tile plus ``buffer`` pixels of a 256-pixel tile, simplified by half a
    pixel (lines and polygons), rounded to the zoom's pixel, with polygons counter-clockwise. A NULL or empty geometry
    gives no rows.
    """
    check_zooms(min_z, max_z)
    shp = geom if isinstance(geom, shapely.Geometry) else parse_geom(geom)
    if shp is None or shp.is_empty:
        return
    props = json.dumps(
        _finite(to_native_props(attrs)),
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )
    spans = tile_spans(shp, min_z, max_z)
    for z in range(min_z, max_z + 1):
        xr, yr = spans[z]
        keys = [(x, y) for x in xr for y in yr]
        tol = 360.0 / (TILE_PX * 2**z) / 2
        grid = 10.0 ** -digits(z)
        for i in range(0, len(keys), BATCH):
            part = keys[i : i + BATCH]
            b = np.array([_tile_bounds(z, x, y) for x, y in part], dtype="float64")
            pad_x = (b[:, 2] - b[:, 0]) * buffer / TILE_PX
            pad_y = (b[:, 3] - b[:, 1]) * buffer / TILE_PX
            # clip_by_rect takes scalar bounds only; box arrays broadcast through intersection
            boxes = shapely.box(
                b[:, 0] - pad_x, b[:, 1] - pad_y, b[:, 2] + pad_x, b[:, 3] + pad_y
            )
            g = shapely.intersection(shp, boxes)
            g = shapely.simplify(g, tol, preserve_topology=True)
            g = shapely.orient_polygons(
                shapely.set_precision(g, grid), exterior_cw=False
            )
            text = shapely.to_geojson(g)
            empty = shapely.is_empty(g)
            for (x, y), t, e in zip(part, text, empty):
                if not e:
                    yield z, x, y, feature_collection(
                        [
                            '{"type":"Feature","geometry":'
                            + t
                            + ',"properties":'
                            + props
                            + "}"
                        ]
                    )
