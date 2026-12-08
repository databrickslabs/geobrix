"""Terrain-RGB and Terrarium height codecs (Spark-free).

A terrain tile stores one height per pixel in the three colour bytes of a PNG or lossless WebP.
Both encodings pack a 24-bit integer ``v = R*65536 + G*256 + B``:

* ``terrain-rgb`` (TileJSON ``encoding: "mapbox"``): ``height = v / 10 - 10000`` metres,
  step 0.1 m, range -10000 .. 1667721.5.
* ``terrarium``: ``height = v / 256 - 32768`` metres (``R*256 + G + B/256 - 32768``),
  step 1/256 m, range -32768 .. 32767.99609375.

Encoding rounds to the nearest step, so a round trip is within half a step. Heights outside the
range are clamped and counted. Callers fill NoData before encoding: heights must be finite.

# RUST-REVISIT: per-pixel encode arithmetic; see the rust-revisit register, section 7 ("terrain encode").
"""

import io
import math
from typing import Optional, Tuple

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
    v = np.floor((h + _OFFSET[encoding]) * _PER_METRE[encoding] + 0.5)
    clamped = int(np.count_nonzero((v < 0.0) | (v > _MAX_V)))
    v = np.clip(v, 0.0, _MAX_V).astype(np.uint32)
    rgb = np.stack([(v >> 16) & 255, (v >> 8) & 255, v & 255]).astype(np.uint8)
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
