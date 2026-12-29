"""Build one parent web tile from up to four child tiles: decode, compose 2 x 2, downsample, encode.

The children are ``(x, y, bytes)`` at one zoom; child ``(x, y)`` fills the parent's quadrant ``(x & 1, y & 1)`` (XYZ:
y grows southward). Imagery (PNG, JPEG, WebP) averages alpha-weighted by default; terrain images (``encoding``)
average the decoded heights, never the encoded channels. RUST-REVISIT tile-parent kernel: see the register, section 7.
"""

from __future__ import annotations

import io
import re
import warnings
from typing import Optional, Sequence, Tuple

import numpy as np

RESAMPLINGS = ("average", "nearest", "mode")
MAX_TILE_SIZE = 4096  # the longest side of a child tile: a header may claim far more pixels than its bytes hold
_PNG = b"\x89PNG\r\n\x1a\n"
_GROUP_FIX = (
    "group the children by the parent key (z - 1, shiftright(x, 1), shiftright(y, 1))"
)


def _refuse(fn: str, what: str, fix: str) -> ValueError:
    return ValueError(f"{fn}: {what}. Fix: {fix}")


def image_format(data) -> Optional[str]:
    """``PNG``, ``JPEG`` or ``WEBP`` from the magic bytes; None for anything else."""
    head = bytes(data[:12])
    if head[:8] == _PNG:
        return "PNG"
    if head[:3] == b"\xff\xd8\xff":
        return "JPEG"
    if head[:4] == b"RIFF" and head[8:12] == b"WEBP":
        return "WEBP"
    return None


def _webp_size(data: bytes) -> Tuple[int, int]:
    """``(width, height)`` of a WebP image from its RIFF container, with no image library: Pillow allocates a WebP's
    canvas when it opens the file, so the size is read here first. Raises ValueError for any header it cannot read.
    """
    if len(data) < 30:
        raise ValueError("the WebP header is truncated")
    kind = bytes(data[12:16])
    if (
        kind == b"VP8 "
    ):  # lossy: a 3-byte frame tag, the start code, then two 14-bit sizes
        if bytes(data[23:26]) != b"\x9d\x01\x2a":
            raise ValueError("the WebP lossy frame has no start code")
        return (
            int.from_bytes(data[26:28], "little") & 0x3FFF,
            int.from_bytes(data[28:30], "little") & 0x3FFF,
        )
    if (
        kind == b"VP8L"
    ):  # lossless: the signature 0x2f, then two 14-bit sizes minus one in 4 packed bytes
        if data[20] != 0x2F:
            raise ValueError("the WebP lossless frame has no signature")
        bits = int.from_bytes(data[21:25], "little")
        return (bits & 0x3FFF) + 1, ((bits >> 14) & 0x3FFF) + 1
    if kind == b"VP8X":  # extended: the canvas size minus one, as 24-bit little-endian
        return (
            int.from_bytes(data[24:27], "little") + 1,
            int.from_bytes(data[27:30], "little") + 1,
        )
    raise ValueError(f"the WebP chunk {bytes(kind)!r} is not an image")


def _side(fn: str, data: bytes, fmt: str) -> int:
    """The side in pixels of a square child tile, read from its header without decoding a pixel: a tile that is not
    square, or is over ``MAX_TILE_SIZE``, is refused here, before any pixel is allocated. PNG and JPEG headers are
    read by Pillow, which allocates nothing for them; a WebP's size is read from its container by hand first, because
    Pillow allocates a WebP's canvas on open."""
    from PIL import Image

    raw = bytes(data)

    def unreadable(exc):
        return _refuse(
            fn,
            f"a child {fmt} image cannot be decoded ({exc})",
            "pass the tiles a pyramid function wrote",
        )

    try:
        webp = _webp_size(raw) if fmt == "WEBP" else None
    except ValueError as exc:
        raise unreadable(exc)
    if webp is not None:
        width, height = webp
        _check_side(fn, width, height)  # before Pillow sees the file
    try:
        with Image.open(io.BytesIO(raw)) as img:  # the header only: no load()
            width, height = int(img.size[0]), int(img.size[1])
    except (
        Exception
    ) as exc:  # noqa: BLE001 - a broken header is refused with its reason
        raise unreadable(exc)
    _check_side(fn, width, height)
    return width


def _check_side(fn: str, width: int, height: int) -> None:
    if width != height:
        raise _refuse(
            fn,
            f"a child tile is {width} x {height} pixels, not square",
            "use square tiles, as a pyramid function writes",
        )
    if width > MAX_TILE_SIZE:
        raise _refuse(
            fn,
            f"a child tile is {width} x {height} pixels, over the {MAX_TILE_SIZE} a parent is built from",
            f"use tiles of {MAX_TILE_SIZE} pixels or fewer",
        )


def _rgb_of(fn: str, background: Optional[str]) -> Optional[Tuple[int, int, int]]:
    if background is None:
        return None
    text = str(background)
    if not re.fullmatch(r"#[0-9a-fA-F]{6}", text):
        raise _refuse(
            fn,
            f"background {background!r} is not a #rrggbb colour",
            "pass a colour such as '#000000'",
        )
    return tuple(int(text[i : i + 2], 16) for i in (1, 3, 5))


def _decode(fn: str, data: bytes, fmt: str) -> np.ndarray:
    from PIL import Image

    try:
        with Image.open(io.BytesIO(bytes(data))) as img:
            img = img.convert("RGB" if fmt == "JPEG" else "RGBA")
            arr = np.asarray(img)
    except Exception as exc:  # noqa: BLE001 - a broken image is refused with its reason
        raise _refuse(
            fn,
            f"a child {fmt} image cannot be decoded ({exc})",
            "pass the tiles a pyramid function wrote",
        )
    return np.ascontiguousarray(np.moveaxis(arr, -1, 0))


def check_settings(
    resampling: Optional[str],
    encoding: Optional[str],
    nodata_height: Optional[float],
    background: Optional[str],
    *,
    fn: str = "gbx_rst_tileparent",
):
    """The one check of a parent's settings, run by ``build_parent`` for every call and by ``gbx_tiles_build_overviews``
    on the driver before it writes anything. Returns ``(resampling, colour, fill)``: the lower-cased resampling, the
    ``background`` as an RGB tuple (None when unset) and the terrain fill height; raises ValueError with a ``Fix:``.
    """
    from databricks.labs.gbx.pyrx.core import terrain

    resampling = "average" if resampling is None else str(resampling).lower()
    if resampling not in RESAMPLINGS:
        raise _refuse(
            fn, f"unknown resampling {resampling!r}", "use average, nearest or mode"
        )
    if encoding is None and nodata_height not in (None, 0.0):
        raise _refuse(
            fn,
            "nodata_height applies to terrain tiles",
            "pass encoding='terrain-rgb' or 'terrarium'",
        )
    if encoding is not None:
        terrain._check_encoding(encoding)
        if resampling == "mode":
            raise _refuse(
                fn,
                "mode resampling is for categorical imagery, not heights",
                "use average or nearest",
            )
        if background is not None:
            raise _refuse(
                fn,
                "terrain fills a missing quadrant with nodata_height",
                "leave background unset",
            )
    fill = terrain._finite(nodata_height, "nodata_height", 0.0)
    return resampling, _rgb_of(fn, background), fill


def _check(fn: str, children, encoding: Optional[str]):
    kids = []
    for x, y, b in children or ():
        if b is None:
            continue
        if x is None or y is None:
            raise _refuse(
                fn, "a child tile has no x or y", "give every tile its x and y"
            )
        kids.append((int(x), int(y), bytes(b)))
    if len(kids) > 4:
        raise _refuse(fn, f"more than 4 children ({len(kids)})", _GROUP_FIX)
    seen = set()
    for x, y, _ in kids:
        if (x, y) in seen:
            raise _refuse(
                fn, f"two children at x={x}, y={y}", "drop the duplicate tile"
            )
        seen.add((x, y))
    if len({(x >> 1, y >> 1) for x, y, _ in kids}) > 1:
        raise _refuse(fn, "the children do not share one parent", _GROUP_FIX)
    fmts = set()
    for _, _, b in kids:
        f = image_format(b)
        if f is None:
            raise _refuse(
                fn,
                "a child is not a PNG, JPEG or WebP image",
                "pass raster tiles (MVT overviews are not built from children)",
            )
        fmts.add(f)
    if len(fmts) > 1:
        raise _refuse(
            fn,
            f"mixed tile types {sorted(fmts)}",
            "build each tile set from one tile type",
        )
    fmt = fmts.pop() if fmts else None
    if encoding is not None and fmt == "JPEG":
        raise _refuse(
            fn,
            "a terrain encoding cannot be read from a JPEG child",
            "write terrain tiles as PNG or WebP",
        )
    sides = {_side(fn, b, fmt) for _, _, b in kids}  # headers only, before any decode
    if len(sides) > 1:
        raise _refuse(
            fn,
            f"mixed tile sizes {sorted(sides)}",
            "build each tile set from one tile size",
        )
    return kids, fmt


def working_bytes(
    children: Sequence[Tuple[int, int, Optional[bytes]]],
    *,
    fn: str = "gbx_rst_tileparent",
) -> int:
    """An upper bound of the bytes a parent of these children holds while it is built, from their headers alone: a
    canvas twice the tile size of four float64 bands, plus each child decoded to four bytes a pixel. The canvas is
    smaller in fact (four uint8 bands for imagery, one float64 band for terrain), so the bound is conservative. Refuses
    a child that is no image, not square or over ``MAX_TILE_SIZE`` as ``build_parent`` does, so nothing is decoded first.
    """
    kids = [(x, y, b) for x, y, b in children if b is not None]
    for _, _, b in kids:
        if image_format(b) is None:
            raise _refuse(
                fn,
                "a child is not a PNG, JPEG or WebP image",
                "pass raster tiles (MVT overviews are not built from children)",
            )
    side = max((_side(fn, b, image_format(b)) for _, _, b in kids), default=0)
    return 4 * (2 * side) ** 2 * 8 + len(kids) * 4 * side * side


def _place(canvas: np.ndarray, x: int, y: int, arr: np.ndarray, s: int) -> None:
    qx, qy = x & 1, y & 1
    canvas[..., qy * s : (qy + 1) * s, qx * s : (qx + 1) * s] = arr


def _blocks(canvas: np.ndarray, s: int) -> np.ndarray:
    """(..., 2s, 2s) -> (..., s, s, 4): the 4 pixels of each 2 x 2 block, top-left, top-right, bottom-left, bottom-right."""
    lead = canvas.shape[:-2]
    b = canvas.reshape(lead + (s, 2, s, 2))
    b = np.moveaxis(b, -3, -2)  # (..., s, s, 2, 2)
    return b.reshape(lead + (s, s, 4))


def _average(canvas: np.ndarray) -> np.ndarray:
    """The 2 x 2 average of a uint8 canvas on integer sums, rounding half up as ``floor(v + 0.5)`` did on float64.

    RGBA is alpha-weighted (a transparent pixel does not darken its neighbours): colour is ``sum(c * a) / sum(a)`` and
    alpha is ``sum(a) / 4``; a block with no alpha is black. ``floor(n / d + 0.5) == (2n + d) // (2d)`` for integers,
    and a quotient of sums under 1020 is never within float error of a half, so the bytes equal the float64 form's.
    """
    quarters = [canvas[:, i::2, j::2] for i in (0, 1) for j in (0, 1)]  # TL, TR, BL, BR
    out = np.empty(quarters[0].shape, dtype=np.uint8)
    if canvas.shape[0] != 4:
        total = quarters[0].astype(np.uint32)
        for q in quarters[1:]:
            total += q
        out[:] = (total + 2) // 4
        return out
    alpha = [q[3].astype(np.uint32) for q in quarters]
    wsum = alpha[0] + alpha[1] + alpha[2] + alpha[3]
    den = np.maximum(
        wsum, 1
    )  # wsum 0 has numerator 0, so the quotient is 0: black, as before
    for band in range(3):
        num = quarters[0][band] * alpha[0]
        for q, a in zip(quarters[1:], alpha[1:]):
            num += q[band] * a
        out[band] = (2 * num + den) // (2 * den)
    out[3] = (wsum + 2) // 4
    return out


def _imagery(canvas: np.ndarray, s: int, resampling: str) -> np.ndarray:
    # RUST-REVISIT: compose + average (see the register, section 7): the average is a numpy integer-sum compose now
    if resampling == "nearest":
        return np.ascontiguousarray(canvas[:, ::2, ::2])
    if resampling == "mode":
        blocks = _blocks(canvas, s)  # (bands, s, s, 4)
        nb = canvas.shape[0]
        codes = np.zeros(blocks.shape[1:], dtype=np.uint64)
        for band in range(nb):
            codes = (codes << np.uint64(8)) | blocks[band].astype(np.uint64)
        counts = (codes[..., :, None] == codes[..., None, :]).sum(axis=-1)  # (s, s, 4)
        pick = np.argmax(counts, axis=-1)  # first max = first in block order on a tie
        return np.take_along_axis(blocks, pick[None, ..., None], axis=-1)[..., 0]
    return _average(canvas)


def build_parent(
    children: Sequence[Tuple[int, int, Optional[bytes]]],
    *,
    resampling: str = "average",
    encoding: Optional[str] = None,
    nodata_height: Optional[float] = 0.0,
    background: Optional[str] = None,
    fn: str = "gbx_rst_tileparent",
) -> Optional[bytes]:
    """The parent tile of up to four sibling children ``(x, y, bytes)``; None when no child has bytes."""
    from databricks.labs.gbx.pyrx.core import terrain

    resampling, colour, fill = check_settings(
        resampling, encoding, nodata_height, background, fn=fn
    )
    kids, fmt = _check(fn, children, encoding)
    if not kids:
        return None
    if encoding is not None:
        heights = []
        for x, y, b in kids:
            rgb = terrain.read_image(b)
            if rgb is None:
                raise _refuse(
                    fn,
                    "a child terrain image cannot be decoded",
                    "pass terrain tiles as PNG or WebP",
                )
            heights.append((x, y, terrain.decode(rgb, encoding)))
        sizes = {h.shape for _, _, h in heights}
        if len(sizes) > 1 or any(a != b for a, b in sizes):
            raise _refuse(
                fn,
                f"mixed tile sizes {sorted(sizes)}",
                "build each tile set from one tile size",
            )
        s = heights[0][2].shape[0]
        canvas = np.full((2 * s, 2 * s), fill, dtype=np.float64)
        for x, y, h in heights:
            _place(canvas, x, y, h, s)
        # RUST-REVISIT: terrain compose + average (4-22% of a parent by format; see the register, section 7)
        out = (
            canvas[::2, ::2]
            if resampling == "nearest"
            else _blocks(canvas, s).mean(axis=-1)
        )
        rgb, _ = terrain.encode(out, encoding)
        return terrain.write_image(rgb, fmt)
    from databricks.labs.gbx.pyrx.core import xyz

    arrays = [(x, y, _decode(fn, b, fmt)) for x, y, b in kids]
    sizes = {a.shape[1:] for _, _, a in arrays}
    if len(sizes) > 1 or any(h != w for h, w in sizes):
        raise _refuse(
            fn,
            f"mixed tile sizes {sorted(sizes)}",
            "build each tile set from one tile size",
        )
    nb, s = arrays[0][2].shape[0], arrays[0][2].shape[1]
    canvas = np.zeros((nb, 2 * s, 2 * s), dtype=np.uint8)
    if colour is not None:
        canvas[:3] = np.asarray(colour, dtype=np.uint8)[:, None, None]
        if nb == 4:
            canvas[3] = 255
    for x, y, a in arrays:
        _place(canvas, x, y, a, s)
    from rasterio.errors import NotGeoreferencedWarning

    with warnings.catch_warnings():  # _encode stages the pixels in an in-memory GTiff without a georeference
        warnings.simplefilter("ignore", NotGeoreferencedWarning)
        return xyz._encode(_imagery(canvas, s, resampling), fmt)
