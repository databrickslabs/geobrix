"""PMTiles header assembly + tile-type sniffing from magic bytes."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Dict, Iterable

from databricks.labs.gbx.ds.tiles.grid import BBox, Grid, TileKey

if TYPE_CHECKING:
    # Runtime uses are function-local (pmtiles is an optional dep); these imports
    # exist only so static analysis resolves TileType/Compression in the module-level
    # annotations below. `from __future__ import annotations` keeps them lazy at runtime.
    from pmtiles.tile import Compression, TileType


def sniff_tile_type(data: bytes) -> TileType:
    """Detect tile encoding from magic bytes; default MVT for vector payloads."""
    from pmtiles.tile import TileType

    if data[:8] == b"\x89PNG\r\n\x1a\n":
        return TileType.PNG
    if data[:3] == b"\xff\xd8\xff":
        return TileType.JPEG
    if data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return TileType.WEBP
    if data[4:8] == b"ftyp" and b"avif" in data[8:20]:
        return TileType.AVIF
    # MVT is protobuf (often gzipped) with no reliable magic.
    return TileType.MVT


def _e7(v: float) -> int:
    return int(round(v * 1e7))


@dataclass
class HeaderInfo:
    tile_type: TileType
    tile_compression: Compression
    min_zoom: int
    max_zoom: int
    bbox: BBox
    metadata: Dict[str, object]

    def header_dict(self) -> Dict[str, object]:
        from pmtiles.tile import Compression

        minlon, minlat, maxlon, maxlat = self.bbox
        clon = (minlon + maxlon) / 2.0
        clat = (minlat + maxlat) / 2.0
        return {
            "tile_type": self.tile_type,
            "tile_compression": self.tile_compression,
            # Gzip the root/leaf directories + metadata explicitly. The PMTiles
            # spec stores directories gzipped and readers gzip-decompress them
            # unconditionally; relying on the pmtiles Writer's default is
            # version-dependent (some versions default to NONE, producing an
            # archive the reader can't parse — "Not a gzipped file").
            "internal_compression": Compression.GZIP,
            "min_zoom": self.min_zoom,
            "max_zoom": self.max_zoom,
            "min_lon_e7": _e7(minlon),
            "min_lat_e7": _e7(minlat),
            "max_lon_e7": _e7(maxlon),
            "max_lat_e7": _e7(maxlat),
            "center_zoom": self.min_zoom,
            "center_lon_e7": _e7(clon),
            "center_lat_e7": _e7(clat),
        }


def leaf_tiles(tiles: Iterable[TileKey]) -> list:
    """The tiles of `tiles` that have no tile of a finer zoom inside them: the finest coverage at each place."""
    by_zoom: Dict[int, set] = {}
    for z, x, y in tiles:
        by_zoom.setdefault(z, set()).add((x, y))
    covered: set = set()  # (x, y) at the zoom in hand that hold a finer tile
    out = []
    prev = None
    for z in sorted(by_zoom, reverse=True):
        if prev is not None:
            for _ in range(prev - z):
                covered = {(x >> 1, y >> 1) for x, y in covered}
        out += [(z, x, y) for x, y in by_zoom[z] if (x, y) not in covered]
        covered |= by_zoom[z]
        prev = z
    return out


def build_header_info(
    tiles: Iterable[TileKey],
    grid: Grid,
    tile_type: TileType,
    tile_compression: Compression,
    metadata: Dict[str, object],
    bounds: "BBox | None" = None,
) -> HeaderInfo:
    """Compute min/max zoom + bbox over a set of (z,x,y) tiles.

    The bbox frames the tiles that no finer tile covers (`leaf_tiles`), not the union across all zooms. A coarse tile
    is large (a z6 web-mercator tile spans ~5.6 deg), so unioning it with its fine descendants balloons the extent well
    beyond the data -- which then makes an interactive viewer's fitBounds open far off the data (data appears offset and
    drifts as you zoom). For a pyramid whose zooms cover the same data the finest tiles are the leaves, so the bbox is theirs
    alone; where a coarse zoom reaches ground the finer ones do not (a basin at z8-11 and two leases at z12-14), that
    ground is framed too. `bounds` (west, south, east, north) replaces the bbox.
    """
    tiles = list(tiles)
    if not tiles:
        raise ValueError("build_header_info requires at least one tile")
    zs = [z for z, _, _ in tiles]
    if bounds is not None:
        bbox = tuple(bounds)
    else:
        minlon = minlat = float("inf")
        maxlon = maxlat = float("-inf")
        for z, x, y in leaf_tiles(tiles):
            bb = grid.tile_bbox(z, x, y)
            minlon, minlat = min(minlon, bb[0]), min(minlat, bb[1])
            maxlon, maxlat = max(maxlon, bb[2]), max(maxlat, bb[3])
        bbox = (minlon, minlat, maxlon, maxlat)
    return HeaderInfo(
        tile_type=tile_type,
        tile_compression=tile_compression,
        min_zoom=min(zs),
        max_zoom=max(zs),
        bbox=bbox,
        metadata=metadata,
    )
