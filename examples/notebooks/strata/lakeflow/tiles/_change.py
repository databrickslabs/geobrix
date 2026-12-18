"""The tilesets of the change act: the older NAIP vintage (for a swipe against `naip`) and the change polygons.

| tileset | source | zooms | tiles | table |
|---|---|---|---|---|
| `naip_<year>` | the oldest 4-band NAIP over the pad window, RGB | 12-17 | lossy WebP | `tiles_webp` |
| `change` | `change_polygons`, layer `change` | 10-16 | MVT, gzip | `tiles_mvt` |

The older vintage is rendered as the newest is (`tiles/_raster.py`: an RGB picture COG, a pyramid sharded by z15 tile), so the
two line up tile for tile in a swipe. The change polygons are few (about a hundred), so one pyramid job draws them all.
"""

import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
_TRANSFORMATIONS = os.path.join(os.path.dirname(_HERE), "transformations")
if _TRANSFORMATIONS not in sys.path:
    sys.path.insert(0, _TRANSFORMATIONS)

from pyspark.sql import functions as F  # noqa: E402

CHANGE_TILESET = "change"
CHANGE_LAYER = "change"
CHANGE_ZOOMS = (10, 16)
EXTENT = 4096
# the tile properties of a change polygon: (property, column, TileJSON type)
CHANGE_ATTRS = (("id", "id", "String"), ("acres", "acres", "Number"), ("is_pad", "is_pad", "Boolean"), ("has_well_100m", "has_well_100m", "Boolean"))


def old_tileset(year):
    """The `Tileset` of the older vintage: as `naip` (WebP, z12-17, shards of z15, the low zooms read at 8 m)."""
    from tiles import _raster as T

    return T.Tileset(f"naip_{year}", "WEBP", "tiles_webp", 12, 17, f"NAIP aerial imagery of {year} over the pad-scale window", 15, 8.0)


CHANGE_TILES_CALL = (
    f"vx.st_asmvt_pyramid(change_polygons.select(id, struct(id, acres, is_pad, has_well_100m), st_asbinary(geometry)), 'geom_wkb', 'attrs', "
    f"{CHANGE_ZOOMS[0]}, {CHANGE_ZOOMS[1]}, '{CHANGE_LAYER}', {EXTENT}) -> gzip -> gbx_tiles_write(tile_compression='gzip') -> gbx_tiles_to_pmtiles"
)


def raster_tiles_call(ts):
    """The GeoBrix calls of a raster tileset rendered as `tiles/_raster.py` renders them (sharded pyramid), as text."""
    return (
        f"for each z{ts.parent} tile and margin: rx.rst_xyzpyramid(rx.rst_fromfile(<picture>, None, <window>, 'EPSG:4326', None), {ts.zmin}..{ts.zmax}, "
        f"'{ts.fmt}', 256, 'bilinear', 'auto'), and the zooms below z{ts.parent} from the whole picture at {ts.low_res:g} m -> gbx_tiles_write(tile_type='{ts.fmt.lower()}') -> gbx_tiles_to_pmtiles"
    )


def change_vector_layers():
    """The `vector_layers` of the change tileset's metadata."""
    return [{"id": CHANGE_LAYER, "fields": {p: t for p, _, t in CHANGE_ATTRS}, "minzoom": CHANGE_ZOOMS[0], "maxzoom": CHANGE_ZOOMS[1]}]


def change_tile_rows(polygons, zmin=CHANGE_ZOOMS[0], zmax=CHANGE_ZOOMS[1], partitions=8):
    """`(z, x, y, mvt_bytes)` of the change polygons (`geometry` GEOMETRY(4326) and the `CHANGE_ATTRS` columns)."""
    from databricks.labs.gbx.vectorx import functions as vx

    attrs = F.struct(*[F.col(c).alias(p) for p, c, _ in CHANGE_ATTRS])
    d = polygons.select(F.col("id").alias("feature_id"), attrs.alias("attrs"), F.call_function("st_asbinary", F.col("geometry")).alias("geom_wkb"))
    d = d.repartition(partitions, "feature_id")
    return vx.st_asmvt_pyramid(d, "geom_wkb", "attrs", zmin, zmax, CHANGE_LAYER, EXTENT).select("z", "x", "y", "mvt_bytes")
