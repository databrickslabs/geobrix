"""Oracle table for the web-tile functions (`gbx_rst_tilexyz`, `gbx_rst_xyzpyramid`, `gbx_rst_terrainxyz`,
`gbx_rst_terrainpyramid`, `gbx_rst_terraindecode`, `gbx_pmtiles_agg`): inputs ->
expected, run at every level by test_family_cross_tier.py.

Expected values come from the fixtures' definitions and the slippy-map tile scheme, never from the function under test.
`tile_4326` is 64 x 48 pixels of 0.01 degrees from (-1.0, 52.0), so it spans longitude -1.0..-0.36 and latitude
51.52..52.0. A zoom-11 tile (x 1020, y 678, spanning longitude -0.703..-0.527 and latitude 51.727..51.836) lies wholly inside
it, so its image is opaque; at zoom 10 the tile x 510, y 339 (longitude -0.703..-0.352) sticks out east of the raster, so
its image is part transparent; tile 0/0 of zoom 10 is far away. The tiles of a pyramid are counted with the standard
longitude/latitude to tile formula, written out below. A PMTiles archive is read with the pmtiles library's header decoder
and the spec's directory layout. The terrain functions read a Float32 DEM in EPSG:3857 that covers web tile 10/511/340
exactly, 256 x 256 pixels, each height 100 + 0.5 * column + 0.25 * row; the heights an image must hold follow from that
definition (a bilinear read of a plane is the plane), to one encoding step."""

import math

from databricks.labs.gbx.bench.oracle_tables._uc_tile import (
    Adapt,
    collect_group,
    edges,
    share,
    twin,
)
from databricks.labs.gbx.bench.oracles import Build, Case, _gtiff, _tile, builder

TXYZ, PYR, PMA = "gbx_rst_tilexyz", "gbx_rst_xyzpyramid", "gbx_pmtiles_agg"
TPA, TPU = "gbx_rst_tileparent_agg", "gbx_rst_tileparent"
TERX, TERP, TERD = (
    "gbx_rst_terrainxyz",
    "gbx_rst_terrainpyramid",
    "gbx_rst_terraindecode",
)
TILE, VIRT, ERR, CORRUPT = (
    Build("tile_4326"),
    Build("tile_virtual"),
    Build("tile_error"),
    Build("tile_corrupt"),
)
ONLY = ("session",)
PNG_256 = {"driver": "PNG", "width": 256, "height": 256, "count": 4}
BOUNDS = (-1.0, 51.52, -0.36, 52.0)  # tile_4326: west, south, east, north

# the terrain DEM: web tile 10/511/340, 256 x 256 pixels, h = 100 + 0.5 * column + 0.25 * row
PLANE, HALF = Build("tile_dem_plane_3857"), Build("tile_dem_nodata_half")
TRUNCATED = Build(
    "tile_dem_truncated"
)  # opens, but a read past its first block rows fails
PLANE_VIRT = Build(
    "tile_dem_plane_virtual"
)  # the plane as a path and a window, no bytes
PNG_RGB, PNG_TERRARIUM, NOT_IMAGE = (
    Build("terrain_png_plane"),
    Build("terrain_png_plane_terrarium"),
    Build("terrain_not_image"),
)
PNG_HUGE = Build(
    "terrain_png_huge"
)  # 2048 x 2048: over the 64 MiB a Unity Catalog function decodes
PLANE_H = (100.0, 0.5, 0.25, 256)  # h0, per column, per row, side in pixels
TILE_ZXY = (10, 511, 340)
_WORLD = 20037508.342789244  # half the width of web mercator, in metres


def _tile_bounds_3857(z, x, y):
    """West, south, east, north in metres of slippy-map tile (z, x, y): the world's square cut in 2^z."""
    size = 2 * _WORLD / 2**z
    return (
        -_WORLD + x * size,
        _WORLD - (y + 1) * size,
        -_WORLD + (x + 1) * size,
        _WORLD - y * size,
    )


def _plane_heights(left_nodata=0):
    import numpy as np

    row, col = np.mgrid[0:256, 0:256]
    h = 100.0 + 0.5 * col + 0.25 * row
    if left_nodata:
        h[:, :left_nodata] = -9999.0
    return h[np.newaxis]


def _lonlat_of_tile(z, x, y):
    """West, south, east, north in degrees of tile (z, x, y), from the slippy-map formula."""
    n = 2**z

    def lat(row):
        return math.degrees(math.atan(math.sinh(math.pi * (1 - 2 * row / n))))

    return x / n * 360.0 - 180.0, lat(y + 1), (x + 1) / n * 360.0 - 180.0, lat(y)


def _plane_pyramid(min_z, max_z):
    """The tiles of the plane's extent (nudged inward, as a tile edge is no overlap) across the zooms."""
    w, s, e, n = _lonlat_of_tile(*TILE_ZXY)
    eps = 1e-9
    return _pyramid(min_z, max_z, (w + eps, s + eps, e - eps, n - eps))


@builder("tile_dem_plane_3857")
def _tile_dem_plane_3857(tmpdir):
    west, _, _, north = _tile_bounds_3857(*TILE_ZXY)
    return _tile(
        _gtiff(
            _plane_heights(),
            "EPSG:3857",
            nodata=-9999.0,
            origin=(west, north),
            px=2 * _WORLD / 2 ** TILE_ZXY[0] / 256,
        )
    )


@builder("tile_dem_nodata_half")
def _tile_dem_nodata_half(tmpdir):
    west, _, _, north = _tile_bounds_3857(*TILE_ZXY)
    return _tile(
        _gtiff(
            _plane_heights(left_nodata=128),
            "EPSG:3857",
            nodata=-9999.0,
            origin=(west, north),
            px=2 * _WORLD / 2 ** TILE_ZXY[0] / 256,
        )
    )


TRUNCATED_KEEP = (
    0.7  # the share of the file kept: the first block rows read, the rest do not
)


@builder("tile_dem_truncated")
def _tile_dem_truncated(tmpdir):
    """A deflate-tiled 1024 x 1024 Int16 DEM over web tile 10/511/340 cut after 70% of its bytes: it opens, the
    tiles of the top block rows read, and every read that reaches a later block fails (a damaged file).
    """
    import numpy as np
    from rasterio.io import MemoryFile
    from rasterio.transform import from_bounds

    west, south, east, north = _tile_bounds_3857(*TILE_ZXY)
    heights = (
        np.random.default_rng(1).integers(-500, 3000, (1024, 1024)).astype("int16")
    )
    with MemoryFile() as mf:
        with mf.open(
            driver="GTiff",
            width=1024,
            height=1024,
            count=1,
            dtype="int16",
            crs="EPSG:3857",
            transform=from_bounds(west, south, east, north, 1024, 1024),
            tiled=True,
            blockxsize=128,
            blockysize=128,
            compress="deflate",
        ) as dst:
            dst.write(heights, 1)
        raw = mf.read()
    return _tile(raw[: int(len(raw) * TRUNCATED_KEEP)])


@builder("tile_dem_all_nodata")
def _tile_dem_all_nodata(tmpdir):
    """The plane's grid and extent with every pixel NoData: a Float32 band with no valid pixel to rescale by."""
    import numpy as np

    west, _, _, north = _tile_bounds_3857(*TILE_ZXY)
    return _tile(
        _gtiff(
            np.full((1, 256, 256), -9999.0),
            "EPSG:3857",
            nodata=-9999.0,
            origin=(west, north),
            px=2 * _WORLD / 2 ** TILE_ZXY[0] / 256,
        )
    )


@builder("tile_dem_plane_virtual")
def _tile_dem_plane_virtual(tmpdir):
    import os

    path = os.path.join(tmpdir, "oracle_dem_plane_3857.tif")
    if not os.path.exists(path):
        with open(path, "wb") as fh:
            fh.write(_tile_dem_plane_3857(tmpdir)["raster"])
    side = PLANE_H[3]
    return _tile(
        None, path, {"col_off": 0, "row_off": 0, "width": side, "height": side}
    )


def _plane_png(encoding):
    from databricks.labs.gbx.pyrx.core import terrain

    rgb, _ = terrain.encode(_plane_heights()[0], encoding)
    return terrain.write_image(rgb, "PNG")


@builder("terrain_png_plane")
def _terrain_png_plane(tmpdir):
    return _plane_png("terrain-rgb")


@builder("terrain_png_plane_terrarium")
def _terrain_png_plane_terrarium(tmpdir):
    return _plane_png("terrarium")


@builder("terrain_png_huge")
def _terrain_png_huge(tmpdir):
    import numpy as np

    from databricks.labs.gbx.pyrx.core import terrain

    return terrain.write_image(np.zeros((3, 2048, 2048), dtype=np.uint8), "PNG")


@builder("terrain_not_image")
def _terrain_not_image(tmpdir):
    return b"these bytes are not an image"


def _heights(encoding="terrain-rgb", size=256, plane=PLANE_H, **more):
    """The expectation of a terrain image of the plane: `encoding`, `size`, and any extra key of the check."""
    return {"encoding": encoding, "size": size, "plane": plane, **more}


def _decoded(encoding="terrain-rgb"):
    """The expectation of a decoded terrain tile: one Float32 band on the web tile's grid in EPSG:3857."""
    return {
        "encoding": encoding,
        "plane": PLANE_H,
        "meta": {
            "crs": "EPSG:3857",
            "width": 256,
            "height": 256,
            "count": 1,
            "dtype": "float32",
            "driver": "GTiff",
            "meta_driver": "GTiff",
            "materialized": True,
        },
    }


@builder("tile_flat_40")
def _tile_flat_40(tmpdir):
    """`tile_4326`'s grid and extent, every pixel 40 (no NoData): a rescale of it has one known value."""
    import numpy as np

    return _tile(
        _gtiff(
            np.full((1, 48, 64), 40.0),
            "EPSG:4326",
            nodata=None,
            origin=(-1.0, 52.0),
            px=0.01,
        )
    )


def _tile_of(lon, lat, z):
    """The slippy-map (x, y) of a longitude/latitude at zoom z."""
    n = 2**z
    x = int((lon + 180.0) / 360.0 * n)
    y = int((1.0 - math.asinh(math.tan(math.radians(lat))) / math.pi) / 2.0 * n)
    return x, y


def _pyramid(min_z, max_z, bounds=BOUNDS):
    west, south, east, north = bounds
    out = []
    for z in range(min_z, max_z + 1):
        x0, y0 = _tile_of(west, north, z)
        x1, y1 = _tile_of(east - 1e-9, south + 1e-9, z)
        out += [(z, x, y) for x in range(x0, x1 + 1) for y in range(y0, y1 + 1)]
    return out


def _under_root(min_z, max_z):
    """The tiles of `_pyramid(min_z, max_z)` at or below the root tile `_ROOT` (the first tile of the lowest zoom)."""
    all_tiles = _pyramid(min_z, max_z)
    rz, rx, ry = _ROOT
    return [
        (z, x, y)
        for z, x, y in all_tiles
        if z >= rz and x >> (z - rz) == rx and y >> (z - rz) == ry
    ]


_ROOT = _pyramid(8, 8)[0]


def _payload(magic: bytes, n: int) -> bytes:
    return magic + b"tile-%d" % n


PNG, JPEG = b"\x89PNG\r\n\x1a\n", b"\xff\xd8\xff"


def _solid_png(rgba, size=4):
    """A `size` x `size` RGBA PNG of one flat colour, written with the PNG spec's chunks (no image library)."""
    import struct
    import zlib

    def chunk(kind, data):
        body = kind + data
        return struct.pack(">I", len(data)) + body + struct.pack(">I", zlib.crc32(body))

    row = b"\x00" + bytes(rgba) * size  # filter type 0 (none), then the row's pixels
    return (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", struct.pack(">IIBBBBB", size, size, 8, 6, 0, 0, 0))
        + chunk(b"IDAT", zlib.compress(row * size))
        + chunk(b"IEND", b"")
    )


# the parent of zoom-5 tiles (2, 4), (3, 4) and (3, 5) is tile 4/1/2; child (x, y) fills quadrant (x & 1, y & 1), and
# the missing child (2, 5) leaves its quadrant (0, 1) empty
RED, GREEN, BLUE = (255, 0, 0, 255), (0, 255, 0, 255), (0, 0, 255, 255)
PARENT_KIDS = (  # the members (z, x, y, bytes) of an aggregate group
    (5, 2, 4, _solid_png(RED)),
    (5, 3, 4, _solid_png(GREEN)),
    (5, 3, 5, _solid_png(BLUE)),
)
PARENT_QUADRANTS = {(0, 0): RED, (1, 0): GREEN, (1, 1): BLUE, (0, 1): (0, 0, 0, 0)}
PARENT_IMAGE = {"driver": "PNG", "size": 4, "quadrants": PARENT_QUADRANTS}
TILES = (
    (_payload(PNG, 0), 0, 0, 0),
    (_payload(PNG, 1), 1, 0, 0),
    (_payload(PNG, 2), 1, 1, 1),
)
_SESSION_ROWS = (
    # --- tilexyz: a web tile of the raster, as image bytes
    Case(
        "tilexyz_covered",
        TXYZ,
        (TILE, 11, 1020, 678),
        "image_meta",
        {**PNG_256, "alpha": "opaque"},
        ONLY,
    ),
    Case(
        "tilexyz_virtual",
        TXYZ,
        (VIRT, 11, 1020, 678),
        "image_meta",
        {**PNG_256, "alpha": "opaque"},
        ONLY,
    ),
    Case(
        "tilexyz_partial",
        TXYZ,
        (TILE, 10, 510, 339),
        "image_meta",
        {**PNG_256, "alpha": "mixed"},
        ONLY,
    ),
    Case(
        "tilexyz_out_of_extent",
        TXYZ,
        (TILE, 10, 0, 0),
        "image_meta",
        {**PNG_256, "alpha": "transparent"},
        ONLY,
    ),
    # rescale 'auto' of a source with no statistics (damaged, or no valid pixel) is a transparent image
    *(
        Case(
            f"tilexyz_{name}",
            TXYZ,
            (Build(build), *TILE_ZXY),
            "image_meta",
            {**PNG_256, "alpha": "transparent"},
            ONLY,
        )
        for name, build in (
            ("truncated_dem", "tile_dem_truncated"),
            ("all_nodata_dem", "tile_dem_all_nodata"),
        )
    ),
    Case(
        "tilexyz_jpeg",
        TXYZ,
        (TILE, 11, 1020, 678, "JPEG"),
        "image_meta",
        {"driver": "JPEG", "width": 256, "height": 256, "count": 3},
        ONLY,
    ),
    Case(
        "tilexyz_size",
        TXYZ,
        (TILE, 11, 1020, 678, "PNG", 64),
        "image_meta",
        {"driver": "PNG", "width": 64, "height": 64, "count": 4, "alpha": "opaque"},
        ONLY,
    ),
    # a NULL tile, an error tile and a tile that cannot be read give a transparent tile, never NULL (a slippy-map
    # server needs a body); a NULL coordinate is NULL
    *(
        Case(
            f"tilexyz_{name}",
            TXYZ,
            (tile, 11, 1020, 678),
            "image_meta",
            {**PNG_256, "alpha": "transparent"},
            ONLY,
        )
        for name, tile in (
            ("null_tile", None),
            ("error_tile", ERR),
            ("corrupt_tile", CORRUPT),
        )
    ),
    Case("tilexyz_null_coordinate", TXYZ, (TILE, None, 1020, 678), "null", None, ONLY),
    # a rescale between two numbers maps them to 0 and 255: 40 of 0..100 is 102 (a pixel of 40 everywhere, so the
    # warp cannot change it); a pair with min above max raises and names it
    Case(
        "tilexyz_rescale_pair",
        TXYZ,
        (Build("tile_flat_40"), 11, 1020, 678, "PNG", 256, "bilinear", "0,100"),
        "image_meta",
        {**PNG_256, "alpha": "opaque", "gray": (101, 103)},
        ONLY,
    ),
    Case(
        "tilexyz_rescale_reversed",
        TXYZ,
        (TILE, 11, 1020, 678, "PNG", 256, "bilinear", "100,0"),
        "raises",
        "100.0",
        ONLY,
    ),
    # a bad argument raises and names the value (H13)
    Case(
        "tilexyz_bad_format",
        TXYZ,
        (TILE, 11, 1020, 678, "TIFF"),
        "raises",
        "TIFF",
        ONLY,
    ),
    Case(
        "tilexyz_bad_size",
        TXYZ,
        (TILE, 11, 1020, 678, "PNG", 5000),
        "raises",
        "5000",
        ONLY,
    ),
    # --- xyzpyramid: every tile the raster touches, once
    Case(
        "xyzpyramid_z8_9",
        PYR,
        (TILE, 8, 9),
        "xyz_tiles",
        {"tiles": _pyramid(8, 9), "size": 256},
        ONLY,
    ),
    Case(
        "xyzpyramid_size",
        PYR,
        (TILE, 8, 8, "PNG", 32),
        "xyz_tiles",
        {"tiles": _pyramid(8, 8), "size": 32},
        ONLY,
    ),
    *(
        Case(f"xyzpyramid_{name}", PYR, (tile, 8, 9), "no_rows", None, ONLY)
        for name, tile in (
            ("null_tile", None),
            ("error_tile", ERR),
            ("corrupt_tile", CORRUPT),
            ("truncated_dem", TRUNCATED),  # opens, but its statistics cannot be read
        )
    ),
    # a root keeps the tiles at or below one tile: the z8 tile west of the raster's middle and its z9 children
    Case(
        "xyzpyramid_root",
        PYR,
        (TILE, 8, 9, "PNG", 256, "bilinear", "auto", *_ROOT),
        "xyz_tiles",
        {"tiles": _under_root(8, 9), "size": 256},
        ONLY,
    ),
    Case(
        "xyzpyramid_root_above_range",
        PYR,
        (TILE, 8, 9, "PNG", 256, "bilinear", "auto", 10, 0, 0),
        "no_rows",
        None,
        ONLY,
    ),
    Case(
        "xyzpyramid_bad_root",
        PYR,
        (TILE, 8, 9, "PNG", 256, "bilinear", "auto", 8, 256, 0),
        "raises",
        "not a tile of the grid",
        ONLY,
    ),
    Case("xyzpyramid_bad_zoom_range", PYR, (TILE, 9, 8), "raises", "max_z", ONLY),
    Case("xyzpyramid_bad_format", PYR, (TILE, 8, 9, "TIFF"), "raises", "TIFF", ONLY),
    # --- terrainxyz: a web tile of a DEM as heights in the colour bytes of an image. Unlike tilexyz, a NULL, an error
    # or an unreadable tile, or a tile outside the DEM, is NULL: a filled image would be served as a real 0 m surface
    Case(
        "terrainxyz_covered",
        TERX,
        (PLANE, *TILE_ZXY),
        "terrain_heights",
        _heights(),
        ONLY,
    ),
    # a virtual tile renders like the materialized one it names (a Unity Catalog function refuses it)
    Case(
        "terrainxyz_virtual",
        TERX,
        (PLANE_VIRT, *TILE_ZXY),
        "terrain_heights",
        _heights(),
        ONLY,
    ),
    Case(
        "terrainxyz_terrarium",
        TERX,
        (PLANE, *TILE_ZXY, "terrarium"),
        "terrain_heights",
        _heights("terrarium"),
        ONLY,
    ),
    Case(
        "terrainxyz_webp",
        TERX,
        (PLANE, *TILE_ZXY, "terrain-rgb", "WEBP"),
        "terrain_heights",
        _heights(driver="WEBP"),
        ONLY,
    ),
    Case(
        "terrainxyz_size",
        TERX,
        (PLANE, *TILE_ZXY, "terrain-rgb", "PNG", 512),
        "terrain_heights",
        _heights(size=512, margin=2),
        ONLY,
    ),
    Case(
        "terrainxyz_vertical_scale",
        TERX,
        (PLANE, *TILE_ZXY, "terrain-rgb", "PNG", 256, "bilinear", 0.0, 2.0),
        "terrain_heights",
        _heights(plane=(200.0, 1.0, 0.5, 256)),
        ONLY,
    ),
    Case(
        "terrainxyz_nodata_filled",
        TERX,
        (HALF, *TILE_ZXY, "terrain-rgb", "PNG", 256, "bilinear", 7.0),
        "terrain_heights",
        _heights(fill=(128, 7.0)),
        ONLY,
    ),
    Case("terrainxyz_outside", TERX, (PLANE, 10, 0, 0), "null", None, ONLY),
    # a source that opens but cannot be read is NULL, as a tile that cannot be opened
    Case("terrainxyz_truncated_tile", TERX, (TRUNCATED, *TILE_ZXY), "null", None, ONLY),
    *(
        Case(f"terrainxyz_{name}", TERX, (tile, *TILE_ZXY), "null", None, ONLY)
        for name, tile in (
            ("null_tile", None),
            ("error_tile", ERR),
            ("corrupt_tile", CORRUPT),
        )
    ),
    *(
        Case(f"terrainxyz_{name}", TERX, (PLANE, *zxy), "null", None, ONLY)
        for name, zxy in (
            ("null_z", (None, 511, 340)),
            ("null_x", (10, None, 340)),
            ("null_y", (10, 511, None)),
            ("zoom_over_cap", (21, 511, 340)),
            ("negative_zoom", (-1, 0, 0)),
            ("x_out_of_range", (10, 1024, 340)),
            ("negative_y", (10, 511, -1)),
        )
    ),
    Case(
        "terrainxyz_bad_encoding",
        TERX,
        (PLANE, *TILE_ZXY, "mapbox"),
        "raises",
        "mapbox",
        ONLY,
    ),
    Case(
        "terrainxyz_bad_encoding_null_tile",
        TERX,
        (None, *TILE_ZXY, "mapbox"),
        "raises",
        "mapbox",
        ONLY,
    ),
    Case(
        "terrainxyz_jpeg",
        TERX,
        (PLANE, *TILE_ZXY, "terrain-rgb", "JPEG"),
        "raises",
        "lossy",
        ONLY,
    ),
    Case(
        "terrainxyz_bad_size",
        TERX,
        (PLANE, *TILE_ZXY, "terrain-rgb", "PNG", 5000),
        "raises",
        "5000",
        ONLY,
    ),
    Case(
        "terrainxyz_zero_vertical_scale",
        TERX,
        (PLANE, *TILE_ZXY, "terrain-rgb", "PNG", 256, "bilinear", 0.0, 0.0),
        "raises",
        "vertical_scale",
        ONLY,
    ),
    # --- terrainpyramid: every tile the DEM touches, once, none of them empty
    Case(
        "terrainpyramid_z9_10",
        TERP,
        (PLANE, 9, 10),
        "terrain_tiles",
        _heights(tiles=_plane_pyramid(9, 10), plane_at=TILE_ZXY, nodata=0.0),
        ONLY,
    ),
    Case(
        "terrainpyramid_terrarium",
        TERP,
        (PLANE, 10, 10, "terrarium"),
        "terrain_tiles",
        _heights(
            "terrarium", tiles=_plane_pyramid(10, 10), plane_at=TILE_ZXY, nodata=0.0
        ),
        ONLY,
    ),
    *(
        Case(f"terrainpyramid_{name}", TERP, (tile, 9, 10), "no_rows", None, ONLY)
        for name, tile in (
            ("null_tile", None),
            ("error_tile", ERR),
            ("corrupt_tile", CORRUPT),
        )
    ),
    Case(
        "terrainpyramid_truncated_tile",
        TERP,
        (TRUNCATED, 10, 10),
        "no_rows",
        None,
        ONLY,
    ),
    # a root keeps the tiles at or below one tile: the z10 tile of the plane, and not the z9 tile above it
    Case(
        "terrainpyramid_root",
        TERP,
        (PLANE, 9, 10, "terrain-rgb", "PNG", 256, "bilinear", 0.0, 1.0, *TILE_ZXY),
        "terrain_tiles",
        _heights(
            tiles=[t for t in _plane_pyramid(9, 10) if t == TILE_ZXY],
            plane_at=TILE_ZXY,
            nodata=0.0,
        ),
        ONLY,
    ),
    Case(
        "terrainpyramid_root_beside_the_dem",
        TERP,
        (PLANE, 9, 10, "terrain-rgb", "PNG", 256, "bilinear", 0.0, 1.0, 10, 0, 0),
        "no_rows",
        None,
        ONLY,
    ),
    Case(
        "terrainpyramid_bad_root",
        TERP,
        (PLANE, 9, 10, "terrain-rgb", "PNG", 256, "bilinear", 0.0, 1.0, 10, 1024, 0),
        "raises",
        "not a tile of the grid",
        ONLY,
    ),
    Case("terrainpyramid_null_zoom", TERP, (PLANE, None, 10), "no_rows", None, ONLY),
    Case(
        "terrainpyramid_bad_zoom_range", TERP, (PLANE, 10, 9), "raises", "max_z", ONLY
    ),
    Case(
        "terrainpyramid_bad_encoding",
        TERP,
        (PLANE, 9, 10, "mapbox"),
        "raises",
        "mapbox",
        ONLY,
    ),
    Case(
        "terrainpyramid_bad_encoding_null_tile",
        TERP,
        (None, 9, 10, "mapbox"),
        "raises",
        "mapbox",
        ONLY,
    ),
    Case(
        "terrainpyramid_jpeg",
        TERP,
        (PLANE, 9, 10, "terrain-rgb", "JPEG"),
        "raises",
        "lossy",
        ONLY,
    ),
    # --- terraindecode: terrain image bytes back to a Float32 tile of heights on the web tile's grid
    Case(
        "terraindecode_rgb",
        TERD,
        (PNG_RGB, *TILE_ZXY),
        "terrain_decoded",
        _decoded(),
        ONLY,
    ),
    Case(
        "terraindecode_terrarium",
        TERD,
        (PNG_TERRARIUM, *TILE_ZXY, "terrarium"),
        "terrain_decoded",
        _decoded("terrarium"),
        ONLY,
    ),
    Case("terraindecode_not_image", TERD, (NOT_IMAGE, *TILE_ZXY), "null", None, ONLY),
    Case("terraindecode_null_bytes", TERD, (None, *TILE_ZXY), "null", None, ONLY),
    Case("terraindecode_null_z", TERD, (PNG_RGB, None, 511, 340), "null", None, ONLY),
    Case(
        "terraindecode_zoom_over_cap", TERD, (PNG_RGB, 21, 511, 340), "null", None, ONLY
    ),
    Case(
        "terraindecode_x_out_of_range",
        TERD,
        (PNG_RGB, 10, 1024, 340),
        "null",
        None,
        ONLY,
    ),
    Case(
        "terraindecode_bad_encoding",
        TERD,
        (PNG_RGB, *TILE_ZXY, "mapbox"),
        "raises",
        "mapbox",
        ONLY,
    ),
    # --- tileparent_agg: the parent of up to four sibling tiles, each quadrant the flat colour of its child
    Case(
        "tileparent_agg_three_children",
        TPA,
        (PARENT_KIDS,),
        "image_quadrants",
        PARENT_IMAGE,
        ONLY,
    ),
    Case(
        "tileparent_agg_nearest",
        TPA,
        (PARENT_KIDS, "nearest"),
        "image_quadrants",
        PARENT_IMAGE,
        ONLY,
    ),
    Case(
        "tileparent_agg_background",
        TPA,
        (PARENT_KIDS, "average", None, 0.0, "#ff00ff"),
        "image_quadrants",
        {**PARENT_IMAGE, "quadrants": {**PARENT_QUADRANTS, (0, 1): (255, 0, 255, 255)}},
        ONLY,
    ),
    # a NULL tile is skipped; a group with no tile is NULL
    Case(
        "tileparent_agg_null_tile_skipped",
        TPA,
        (PARENT_KIDS + ((5, 2, 5, None),),),
        "image_quadrants",
        PARENT_IMAGE,
        ONLY,
    ),
    Case("tileparent_agg_empty", TPA, (((5, 2, 4, None),),), "null", None, ONLY),
    Case(
        "tileparent_agg_two_parents",
        TPA,
        (((5, 2, 4, _solid_png(RED)), (5, 4, 4, _solid_png(GREEN))),),
        "raises",
        "do not share one parent",
        ONLY,
    ),
    Case(
        "tileparent_agg_null_position",
        TPA,
        (((5, None, 4, _solid_png(RED)),),),
        "raises",
        "give every tile its",
        ONLY,
    ),
    Case(
        "tileparent_agg_duplicate_position",
        TPA,
        (((5, 2, 4, _solid_png(RED)), (5, 2, 4, _solid_png(GREEN))),),
        "raises",
        "two children at",
        ONLY,
    ),
    # the aggregate's own refusal: the array twin has no zoom to compare
    Case(
        "tileparent_agg_mixed_zooms",
        TPA,
        (((5, 2, 4, _solid_png(RED)), (6, 4, 8, _solid_png(RED))),),
        "raises",
        "more than one zoom",
        ONLY,
    ),
    # --- pmtiles_agg: one archive per group
    Case(
        "pmtiles_agg_png",
        PMA,
        (TILES, '{"name":"t"}'),
        "pmtiles_archive",
        {
            "tile_type": "png",
            "metadata": {"name": "t"},
            "tiles": {(z, x, y): b for b, z, x, y in TILES},
        },
        ONLY,
    ),
    Case(
        "pmtiles_agg_no_metadata",
        PMA,
        (TILES,),
        "pmtiles_archive",
        {
            "tile_type": "png",
            "metadata": {},
            "tiles": {(z, x, y): b for b, z, x, y in TILES},
        },
        ONLY,
    ),
    Case(
        "pmtiles_agg_jpeg",
        PMA,
        (((_payload(JPEG, 0), 0, 0, 0),), "{}"),
        "pmtiles_archive",
        {"tile_type": "jpeg", "metadata": {}, "tiles": {(0, 0, 0): _payload(JPEG, 0)}},
        ONLY,
    ),
    # a NULL payload is skipped; a group with no payload is NULL
    Case(
        "pmtiles_agg_null_payload",
        PMA,
        (((TILES[0]), (None, 1, 0, 0)), "{}"),
        "pmtiles_archive",
        {"tile_type": "png", "metadata": {}, "tiles": {(0, 0, 0): TILES[0][0]}},
        ONLY,
    ),
    Case(
        "pmtiles_agg_empty",
        PMA,
        (((None, 0, 0, 0), (None, 1, 0, 0)), "{}"),
        "null",
        None,
        ONLY,
    ),
)

# Unity Catalog serves tilexyz for a materialized tile: a virtual tile is refused with a Fix, a tile that is NULL, an error
# or unreadable is the transparent image (as in the session), and an image too big to render in memory is refused.
WEB_TILES = share(
    _SESSION_ROWS,
    "tilexyz_covered", "tilexyz_partial", "tilexyz_out_of_extent", "tilexyz_jpeg", "tilexyz_size",
    "tilexyz_null_tile", "tilexyz_error_tile", "tilexyz_corrupt_tile", "tilexyz_null_coordinate",
    "tilexyz_rescale_pair", "tilexyz_rescale_reversed", "tilexyz_bad_format", "tilexyz_bad_size",
    "xyzpyramid_z8_9", "xyzpyramid_size", "xyzpyramid_null_tile", "xyzpyramid_error_tile", "xyzpyramid_corrupt_tile",
    "xyzpyramid_bad_zoom_range", "xyzpyramid_bad_format",
    *(c.cid for c in _SESSION_ROWS if c.fn in (TERX, TERP, TERD) and c.cid != "terrainxyz_virtual"),
) + edges(_not_null=("tilexyz",), tilexyz=(11, 1020, 678)) + edges(  # the corrupt tile is a shared session row; only the virtual refusals are added
    _not_null=("terrainxyz", "terrainpyramid"), terrainxyz=TILE_ZXY, terrainpyramid=(9, 10)
) + (
    Case("uc_tilexyz_size_over_cap_refused", TXYZ, (TILE, 11, 1020, 678, "PNG", 4096), "uc_refused", None, ("uc",)),
    # the pyramid renders through the tilexyz kernel, so it keeps the 64 MiB pixel cap and the render-size cap; a virtual
    # tile is refused with a Fix, and a tile that cannot be read gives no rows
    Case("uc_xyzpyramid_virtual_refused", PYR, (VIRT, 8, 9), "uc_refused", None, ("uc",)),
    Case("uc_xyzpyramid_input_over_cap_refused", PYR, (Build("rg_over_cap"), 8, 9), "raises", "decoded, over the 64 MiB", ("uc",)),
    Case("uc_xyzpyramid_size_over_cap_refused", PYR, (TILE, 8, 8, "PNG", 4096), "uc_refused", None, ("uc",)),
    # the terrain functions keep the same caps: a tile over the pixel cap, a size too big to render (the working set is
    # float64 heights, a fill and a mask) and an image too big to decode are refused with a Fix
    Case("uc_terrainxyz_input_over_cap_refused", TERX, (Build("rg_over_cap"), *TILE_ZXY), "raises", "decoded, over the 64 MiB", ("uc",)),
    Case("uc_terrainxyz_size_over_cap_refused", TERX, (PLANE, *TILE_ZXY, "terrain-rgb", "PNG", 4096), "uc_refused", None, ("uc",)),
    Case("uc_terrainpyramid_input_over_cap_refused", TERP, (Build("rg_over_cap"), 9, 10), "raises", "decoded, over the 64 MiB", ("uc",)),
    Case("uc_terrainpyramid_size_over_cap_refused", TERP, (PLANE, 9, 9, "terrain-rgb", "PNG", 4096), "uc_refused", None, ("uc",)),
    Case("uc_terraindecode_image_over_cap_refused", TERD, (PNG_HUGE, *TILE_ZXY), "uc_refused", None, ("uc",)),
)  # fmt: skip

# gbx_rst_tileparent is the array twin of the aggregate: the group's members become one array of (x, y, bytes) structs, and
# the same rows hold on UC (the mixed-zoom refusal belongs to the aggregate: the array has no zoom)
WEB_TILES += twin(
    _SESSION_ROWS,
    TPU,
    Adapt(
        args=collect_group(lambda m: {"x": m[1], "y": m[2], "bytes": m[3]}),
    ),
    *(
        c.cid
        for c in _SESSION_ROWS
        if c.fn == TPA and c.cid != "tileparent_agg_mixed_zooms"
    ),
)
