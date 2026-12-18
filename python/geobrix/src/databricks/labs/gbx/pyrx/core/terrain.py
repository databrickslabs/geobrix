"""Terrain-RGB and Terrarium height codecs (Spark-free).

A terrain tile stores one height per pixel in the three colour bytes of a PNG or lossless WebP.
Both encodings pack a 24-bit integer ``v = R*65536 + G*256 + B``:

* ``terrain-rgb`` (TileJSON ``encoding: "mapbox"``): ``height = v / 10 - 10000`` metres,
  step 0.1 m, range -10000 .. 1667721.5.
* ``terrarium``: ``height = v / 256 - 32768`` metres (``R*256 + G + B/256 - 32768``),
  step 1/256 m, range -32768 .. 32767.99609375.

Encoding rounds to the nearest step, so a round trip is within half a step. Heights outside the
range are clamped and counted. Callers fill NoData before encoding: heights must be finite. The renderers fill a pixel with no
source height with ``nodata_height`` and count it.

# RUST-REVISIT: per-pixel encode arithmetic; see the rust-revisit register, section 7 ("terrain encode").
"""

import io
import math
import warnings
from typing import Iterator, Optional, Tuple

import morecantile
import numpy as np

from databricks.labs.gbx.pyrx.core import xyz

ENCODINGS = ("terrain-rgb", "terrarium")
TILEJSON_ENCODING = {"terrain-rgb": "mapbox", "terrarium": "terrarium"}
TERRAIN_FORMATS = ("PNG", "WEBP")
STEP = {"terrain-rgb": 0.1, "terrarium": 1 / 256}
RANGE = {
    "terrain-rgb": (-10000.0, 1667721.5),
    "terrarium": (-32768.0, 32767.99609375),
}

_OFFSET = {"terrain-rgb": 10000.0, "terrarium": 32768.0}
_PER_METRE = {"terrain-rgb": 10.0, "terrarium": 256.0}
_MAX_V = float(2**24 - 1)

_DEFAULT_ENCODING = "terrain-rgb"
_DEFAULT_FORMAT = "PNG"
_DEFAULT_SIZE = 256
_DEFAULT_RESAMPLING = "bilinear"
_MAX_SIZE = 4096

_PNG_MAGIC = b"\x89PNG\r\n\x1a\n"


def _check_encoding(encoding: str) -> None:
    if encoding not in _PER_METRE:
        raise ValueError(
            f"unknown terrain encoding {encoding!r}. Fix: use 'terrain-rgb' or 'terrarium'"
        )


def in_grid(z, x, y) -> bool:
    """True when ``(z, x, y)`` names a tile of the web-mercator grid at a zoom the tiling functions allow."""
    z, x, y = int(z), int(x), int(y)
    return 0 <= z <= xyz.MAX_ZOOM and 0 <= x < 2**z and 0 <= y < 2**z


# Measured with tracemalloc (numpy allocations) on one render_terrain_tile call, terrain-rgb, PNG, bilinear: 24.0 bytes
# per output pixel for output sizes 512 and 1024 on both warp backends (rio-tiler and the rasterio fallback), whatever
# the source; and, on the rasterio fallback only, 17.0 bytes per source pixel for Float32 sources of 1024 x 1024 to
# 4096 x 4096 (the float64 copies of the window it reads; rio-tiler reads a decimated window, nothing source-sized).
# Each is raised by 25% as a margin. The slack allows for what tracemalloc cannot see (GDAL's and the PNG / WebP
# writer's own buffers); it is an allowance, not a measurement.
_OUT_BYTES_PER_PIXEL = 30
_SRC_BYTES_PER_PIXEL = 22
_WORKING_SLACK = 1 << 20


def render_working_bytes(size: int, source_pixels: int = 0) -> int:
    """An upper estimate of the memory :func:`render_terrain_tile` holds at its peak for a ``size`` x ``size`` tile
    read from a source of ``source_pixels`` pixels (0 when only the output is bounded): the measured 24 bytes an
    output pixel and 17 bytes a source pixel (see the constants above), each with a 25% margin, and a fixed slack.
    """
    size = int(size)
    return (
        size * size * _OUT_BYTES_PER_PIXEL
        + int(source_pixels) * _SRC_BYTES_PER_PIXEL
        + _WORKING_SLACK
    )


def decode_working_bytes(width: int, height: int) -> int:
    """An upper estimate of the memory :func:`decode_to_gtiff` holds at its peak for a ``width`` x ``height`` image:
    the 8-bit image and its copy, three float64 channels and the float64 arithmetic on them, and the float32 tile.
    """
    return int(width) * int(height) * 64


def image_size(data) -> Optional[Tuple[int, int]]:
    """``(width, height)`` of a PNG or WebP image from its header, without decoding the pixels; None when ``data`` is
    not such an image."""
    if not isinstance(data, (bytes, bytearray, memoryview)):
        return None
    head = bytes(data[:12])
    if not (head[:8] == _PNG_MAGIC or (head[:4] == b"RIFF" and head[8:12] == b"WEBP")):
        return None
    try:
        from PIL import Image

        with Image.open(io.BytesIO(bytes(data))) as img:
            return int(img.size[0]), int(img.size[1])
    except Exception:
        return None


def encode(heights: np.ndarray, encoding: str) -> Tuple[np.ndarray, int]:
    """Pack finite heights (metres, ``(h, w)``) into ``(3, h, w)`` uint8 RGB.

    Returns ``(rgb, clamped)`` where ``clamped`` counts pixels outside the encoding's range.
    """
    _check_encoding(encoding)
    h = np.asarray(heights, dtype=np.float64)
    if not np.isfinite(h).all():
        raise ValueError(
            "heights must be finite; got NaN or infinite values. "
            "Fix: fill NoData before encoding (nodata_height)"
        )
    # in place on one float64 array and one uint32 array: the peak is about 27 bytes a pixel, not a copy per step
    v = h + _OFFSET[encoding]
    v *= _PER_METRE[encoding]
    v += 0.5
    np.floor(v, out=v)
    clamped = int(np.count_nonzero(v < 0.0)) + int(np.count_nonzero(v > _MAX_V))
    np.clip(v, 0.0, _MAX_V, out=v)
    q = v.astype(np.uint32)
    del v
    rgb = np.empty((3,) + q.shape, dtype=np.uint8)
    rgb[0] = q >> 16
    rgb[1] = (q >> 8) & 255
    rgb[2] = q & 255
    return rgb, clamped


def decode(rgb: np.ndarray, encoding: str) -> np.ndarray:
    """Unpack ``(3|4, h, w)`` uint8 RGB(A) into ``(h, w)`` float64 heights; alpha is ignored."""
    _check_encoding(encoding)
    r, g, b = (np.asarray(rgb[i], dtype=np.float64) for i in range(3))
    v = r * 65536.0 + g * 256.0 + b
    return v / _PER_METRE[encoding] - _OFFSET[encoding]


def write_image(rgb: np.ndarray, fmt: str) -> bytes:
    """Encode ``(3, h, w)`` uint8 as PNG or lossless WebP bytes."""
    from PIL import Image

    fmt_u = str(fmt).upper()
    if fmt_u not in TERRAIN_FORMATS:
        raise ValueError(
            f"unsupported terrain image format {fmt!r}. Fix: use PNG or WEBP"
        )
    img = Image.fromarray(np.ascontiguousarray(np.moveaxis(rgb, 0, -1)), "RGB")
    buf = io.BytesIO()
    if fmt_u == "WEBP":
        img.save(buf, "WEBP", lossless=True)
    else:
        img.save(buf, "PNG")
    return buf.getvalue()


def read_image(data: bytes) -> Optional[np.ndarray]:
    """Decode PNG / WebP bytes to ``(bands, h, w)`` uint8 (3 or 4 bands); None if not such an image."""
    if not isinstance(data, (bytes, bytearray, memoryview)):
        return None
    head = bytes(data[:12])
    is_png = head[:8] == _PNG_MAGIC
    is_webp = head[:4] == b"RIFF" and head[8:12] == b"WEBP"
    if not (is_png or is_webp):
        return None
    try:
        from PIL import Image

        with Image.open(io.BytesIO(bytes(data))) as img:
            img.load()
            if img.mode not in ("RGB", "RGBA"):
                img = img.convert("RGBA" if "A" in img.getbands() else "RGB")
            return np.ascontiguousarray(np.moveaxis(np.asarray(img), -1, 0))
    except Exception:
        return None


def _finite(value, name: str, default: float) -> float:
    if value is None:
        return default
    try:
        f = float(value)
    except (TypeError, ValueError):
        f = float("nan")
    if not math.isfinite(f):
        raise ValueError(
            f"{name} must be a finite number; got {value!r}. Fix: pass a finite {name}"
        )
    return f


def terrain_args(
    encoding, format, size, resampling, nodata_height, vertical_scale  # noqa: A002
) -> tuple:
    """Default (NULL), validate and normalise the terrain arguments.

    Returns ``(encoding, FORMAT, size, resampling_name, nodata_height, vertical_scale)``. The
    resampling name is the rasterio name, as ``gbx_rst_tilexyz`` resolves it. Raises ``ValueError``
    ending in ``Fix: ...`` on a bad value.
    """
    enc = _DEFAULT_ENCODING if encoding is None else encoding
    if enc not in ENCODINGS:
        raise ValueError(
            f"unknown terrain encoding {encoding!r}. Fix: use 'terrain-rgb' or 'terrarium'"
        )

    fmt = _DEFAULT_FORMAT if format is None else str(format).upper()
    if fmt in ("JPEG", "JPG"):
        raise ValueError(
            f"format {format!r} is not allowed: lossy compression corrupts heights. "
            "Fix: use PNG or WEBP"
        )
    if fmt not in TERRAIN_FORMATS:
        raise ValueError(
            f"unsupported terrain image format {format!r}. Fix: use PNG or WEBP"
        )

    try:
        sz_f = float(_DEFAULT_SIZE if size is None else size)
        sz = int(sz_f) if math.isfinite(sz_f) and sz_f == int(sz_f) else 0
    except (TypeError, ValueError, OverflowError):
        sz = 0
    if not (0 < sz <= _MAX_SIZE):
        raise ValueError(
            f"size must be in 1..{_MAX_SIZE}; got {size!r}. Fix: pass a size from 1 to {_MAX_SIZE}"
        )

    res = _DEFAULT_RESAMPLING if resampling is None else str(resampling).lower()
    if res not in xyz._RESAMPLING_MAP:
        raise ValueError(
            f"unsupported resampling {resampling!r}. "
            f"Fix: use one of {', '.join(sorted(xyz._RESAMPLING_MAP))}"
        )

    nodata = _finite(nodata_height, "nodata_height", 0.0)
    scale = _finite(vertical_scale, "vertical_scale", 1.0)
    if scale == 0.0:
        raise ValueError(
            "vertical_scale must not be 0: every height would flatten to 0. Fix: pass a non-zero vertical_scale"
        )
    return enc, fmt, sz, xyz._RESAMPLING_MAP[res], nodata, scale


# ---------------------------------------------------------------------------------------------------------------------
# Render: float heights warped into a web-mercator tile, then encoded
# ---------------------------------------------------------------------------------------------------------------------

_PYRAMID = "gbx_rst_terrainpyramid"


def _tile(x, y, z):
    return morecantile.Tile(int(x), int(y), int(z))


# The warp sees raw values, so a negative band scale swaps the words that pick an end of the distribution.
_FLIPPED = {"max": "min", "min": "max", "q1": "q3", "q3": "q1"}


def _heights_riotiler(ds, z, x, y, size, resampling):
    """Band 1 of ``ds`` in the tile via rio-tiler: scaled floats and the validity mask (None if outside).

    ``reproject_method`` is what resamples the warp; ``resampling_method`` alone leaves the warp nearest.
    The warp runs in float64 (an Int16 source would otherwise round every resampled height to a whole metre) and
    the band scale and offset are applied afterwards in float64, as the rasterio path does.
    """
    from rio_tiler.errors import TileOutsideBounds
    from rio_tiler.io import Reader

    try:
        with Reader(None, dataset=ds) as cog:
            img = cog.tile(
                int(x),
                int(y),
                int(z),
                tilesize=size,
                indexes=1,
                unscale=False,
                resampling_method=(
                    resampling if resampling in xyz._READ_RESAMPLING else "nearest"
                ),
                reproject_method=resampling,
                vrt_options={"dtype": "float64"},
            )
    except TileOutsideBounds:
        return None
    arr = np.ma.asarray(img.array)[0]
    scale = float(ds.scales[0]) if ds.scales else 1.0
    offset = float(ds.offsets[0]) if ds.offsets else 0.0
    heights = np.asarray(np.ma.getdata(arr), dtype=np.float64) * scale + offset
    valid = ~np.ma.getmaskarray(arr)
    return heights, valid


def _heights_rasterio(ds, z, x, y, size, resampling):
    """Band 1 of ``ds`` in the tile via a windowed read and ``reproject``: scaled floats and the validity mask.

    The window is the source footprint of the tile plus a halo as wide as the resampling kernel. NoData, NaN and
    masked pixels are NaN in a float64 copy and ``reproject`` is told NaN is the source NoData, so a resampling
    kernel never blends a valid height with a fill value.
    """
    from rasterio.enums import Resampling
    from rasterio.transform import from_bounds
    from rasterio.warp import reproject, transform_bounds
    from rasterio.windows import Window
    from rasterio.windows import from_bounds as window_from_bounds

    west, south, east, north = xyz._TMS.xy_bounds(_tile(x, y, z))
    sw, ss, se, sn = transform_bounds("EPSG:3857", ds.crs, west, south, east, north)
    win = window_from_bounds(sw, ss, se, sn, ds.transform)
    # The halo is the resampling kernel's reach: 3 output pixels (lanczos), each as many source pixels as one
    # output pixel spans when the tile is a downsample.
    halo = 1 + 3 * int(np.ceil(max(1.0, win.width / size, win.height / size)))
    col0 = max(0, int(np.floor(win.col_off)) - halo)
    row0 = max(0, int(np.floor(win.row_off)) - halo)
    col1 = min(ds.width, int(np.ceil(win.col_off + win.width)) + halo)
    row1 = min(ds.height, int(np.ceil(win.row_off + win.height)) + halo)
    col, row, wid, hei = col0, row0, col1 - col0, row1 - row0
    if wid <= 0 or hei <= 0:
        return None
    window = Window(col, row, wid, hei)
    raw = ds.read(1, window=window, masked=True).astype(np.float64)
    src = np.ma.filled(raw, np.nan)
    src[~np.isfinite(src)] = np.nan
    dst = np.full((size, size), np.nan, dtype=np.float64)
    reproject(
        source=src,
        destination=dst,
        src_transform=ds.window_transform(window),
        src_crs=ds.crs,
        src_nodata=np.nan,
        dst_transform=from_bounds(west, south, east, north, size, size),
        dst_crs="EPSG:3857",
        dst_nodata=np.nan,
        resampling=Resampling[resampling],
    )
    scale = float(ds.scales[0]) if ds.scales else 1.0
    offset = float(ds.offsets[0]) if ds.offsets else 0.0
    dst = dst * scale + offset
    return dst, np.isfinite(dst)


def render_heights(
    ds, z, x, y, size, resampling
) -> Optional[Tuple[np.ndarray, np.ndarray]]:
    """Band 1 of the open dataset ``ds`` warped into the web-mercator tile ``(z, x, y)``, as heights.

    Returns ``(heights, valid)``: ``heights`` is float64 ``(size, size)`` with the band's scale and offset applied,
    ``valid`` is the boolean ``(size, size)`` mask of pixels that hold a source height (NoData, masked and NaN
    pixels, and pixels outside the source, are not valid). Returns None when the tile is wholly outside the
    source, when no pixel in it is valid, and when the source has no CRS (it cannot be placed on the map).
    ``resampling`` is the rasterio name (``terrain_args`` returns it). Backend: rio-tiler, or rasterio when
    rio-tiler cannot be imported; both resample the floats, never an 8-bit copy.
    """
    if ds.crs is None:
        return None
    scale = float(ds.scales[0]) if ds.scales else 1.0
    if scale < 0:
        # the warp sees raw values: the largest height is the smallest raw value
        resampling = _FLIPPED.get(resampling, resampling)
    if xyz._riotiler_available():
        out = _heights_riotiler(ds, z, x, y, int(size), resampling)
    else:
        out = _heights_rasterio(ds, z, x, y, int(size), resampling)
    if out is None:
        return None
    heights, valid = out
    valid = valid & np.isfinite(heights)
    if not valid.any():
        return None
    return heights, valid


# GDAL's failure to read a source's pixels: the one definition is the web-tile module's
is_unreadable_source = xyz.is_unreadable_source


NODATA_FIX = "Fix: lay a coarser DEM under the source (mint_vrt with it first) so every pixel has a height, or pass nodata_height"


def nodata_message(fn, filled, pixels, nodata_height) -> str:
    """The line said when ``filled`` of ``pixels`` rendered pixels had no source height and took ``nodata_height``."""
    return f"{fn}: {filled} pixels of {pixels} had no height and took nodata_height={float(nodata_height)} m. {NODATA_FIX}"


def render_terrain_tile(
    ds,
    z,
    x,
    y,
    encoding,
    fmt,
    size,
    resampling,
    nodata_height,
    vertical_scale,
    counts=False,
):
    """Render tile ``(z, x, y)`` of the DEM ``ds`` as a terrain image: ``(bytes, clamped)``, or with ``counts``
    ``(bytes, clamped, filled)``.

    Height (m) = (raw x band scale + band offset) x ``vertical_scale``; pixels without a source height get
    ``nodata_height`` (never scaled). ``clamped`` counts pixels outside the encoding's range, ``filled`` the pixels that
    took ``nodata_height``. ``(None, 0)`` (``(None, 0, 0)``) when :func:`render_heights` is None: nothing to draw, not
    an empty image.
    """
    out = render_heights(ds, z, x, y, size, resampling)
    if out is None:
        return (None, 0, 0) if counts else (None, 0)
    heights, valid = out
    # in place: the warp's array is ours, and one copy fewer is held
    heights *= float(vertical_scale)
    valid &= np.isfinite(heights)
    np.putmask(heights, ~valid, float(nodata_height))
    rgb, clamped = encode(heights, encoding)
    if counts:
        return write_image(rgb, fmt), clamped, int(valid.size - np.count_nonzero(valid))
    return write_image(rgb, fmt), clamped


def iter_terrain_pyramid(
    ds,
    min_z,
    max_z,
    encoding,
    fmt,
    size,
    resampling,
    nodata_height,
    vertical_scale,
    on_unreadable=None,
    root=None,
) -> Iterator[Tuple[int, int, int, bytes]]:
    """Render every tile of ``ds`` across ``[min_z, max_z]``, streaming ``(z, x, y, bytes)``.

    Only non-empty tiles are yielded. A tile whose source pixels cannot be read (GDAL I/O error, as a truncated file
    gives after it opened) is skipped and the next one is rendered, when ``on_unreadable`` is given: it is called
    with the error. Without it the error raises. The zoom range and the tile count are checked before the first tile is
    rendered. One ``UserWarning`` at the end (or when the consumer closes the generator early) gives the number of
    clamped pixels rendered, when it is above zero, and one more the number of pixels that had no source height and took
    ``nodata_height`` (of all the pixels rendered), when any did.
    A source with no CRS yields nothing. Arguments are as ``terrain_args`` returns them.
    ``root`` (``'z/x/y'`` or a triple) restricts the pyramid to the tiles at or below that tile, as for
    ``xyz.iter_pyramid``.
    """
    lo, hi = xyz._validate_zoom_range(min_z, max_z, fn=_PYRAMID, fix=True)
    root = xyz.parse_root(root, fn=_PYRAMID)
    _check_encoding(encoding)
    if str(fmt).upper() not in TERRAIN_FORMATS:
        raise ValueError(
            f"unsupported terrain image format {fmt!r}. Fix: use PNG or WEBP"
        )
    if ds.crs is None:
        return
    west, south, east, north = xyz._wgs84_bounds(ds)
    total = 0
    for z in range(lo, hi + 1):
        total += xyz._zoom_tile_count(west, south, east, north, z, root)
        if total > xyz.MAX_TILE_COUNT:
            xyz._raise_count(lo, hi, fn=_PYRAMID, fix=True)
    clamped_total = filled_total = pixels_total = 0
    try:
        for z in range(lo, hi + 1):
            for t in xyz._zoom_tiles(west, south, east, north, z, root):
                try:
                    data, clamped, filled = render_terrain_tile(
                        ds,
                        t.z,
                        t.x,
                        t.y,
                        encoding,
                        fmt,
                        size,
                        resampling,
                        nodata_height,
                        vertical_scale,
                        counts=True,
                    )
                except Exception as exc:  # noqa: BLE001
                    # only GDAL's failure to read the source is skipped
                    if on_unreadable is None or not is_unreadable_source(exc):
                        raise
                    on_unreadable(exc)
                    continue
                if data is None:
                    continue
                clamped_total += clamped
                filled_total += filled
                pixels_total += int(size) * int(size)
                yield (t.z, t.x, t.y, data)
    finally:
        # also when the consumer stops early: the warning counts what was rendered
        if clamped_total > 0:
            warnings.warn(
                f"{_PYRAMID}: {clamped_total} pixels were outside the {encoding} height range "
                f"{RANGE[encoding][0]} to {RANGE[encoding][1]} m and were clamped. "
                "Fix: use the other encoding or a smaller vertical_scale",
                UserWarning,
                stacklevel=2,
            )
        if filled_total > 0:
            warnings.warn(
                nodata_message(_PYRAMID, filled_total, pixels_total, nodata_height),
                UserWarning,
                stacklevel=2,
            )


def decode_to_gtiff(data, z, x, y, encoding) -> Optional[bytes]:
    """Decode a terrain image into a 1-band Float32 GTiff placed on web-mercator tile ``(z, x, y)``.

    The raster is in EPSG:3857 with the tile's bounds and the image's size; each value is a height in
    metres. Returns None when ``data`` is not a PNG or WebP image.
    """
    _check_encoding(encoding)
    img = read_image(data)
    if img is None:
        return None
    heights = decode(img, encoding).astype(np.float32)
    from rasterio.transform import from_bounds

    from databricks.labs.gbx.core.crs import resolve_crs
    from databricks.labs.gbx.pyrx.core.compression import write_gtiff

    h, w = heights.shape
    west, south, east, north = xyz._TMS.xy_bounds(_tile(x, y, z))
    profile = dict(
        driver="GTiff",
        width=w,
        height=h,
        count=1,
        dtype="float32",
        crs=resolve_crs(3857),
        transform=from_bounds(west, south, east, north, w, h),
    )
    return write_gtiff(profile, heights[np.newaxis])
