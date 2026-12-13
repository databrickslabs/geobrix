"""Spark-free web-mercator XYZ slippy-map tiling (rio-tiler + morecantile).

Mirrors the heavyweight rasterx ``RST_TileXYZ`` semantics:

  * ``render_tile`` renders a single (z, x, y) web-mercator tile to PNG / JPEG /
    WEBP bytes. Out-of-extent or empty tiles return a transparent PNG (RGBA,
    alpha=0) of the requested size — NEVER null — because slippy-map servers
    need a 200-status non-empty body outside source coverage. On ANY hard
    failure we likewise return a transparent PNG.
  * ``pyramid`` enumerates every intersecting (z, x, y) tile across a zoom range
    and renders each, returning a list of ``{"z","x","y","bytes"}`` dicts.

Primary backend: rio-tiler (lazy import, checked at call time via
``_riotiler_available``).  Fallback backend: rasterio warp + GDAL CreateCopy
(always available; used when rio-tiler cannot be imported on the executor).
Public API is identical for both backends.
"""

import morecantile
import numpy as np
from rasterio._err import (
    CPLE_BaseError,
    CPLE_IllegalArgError,
    CPLE_NotSupportedError,
    CPLE_OutOfMemoryError,
    CPLE_UserInterruptError,
)
from rasterio.errors import RasterioIOError, StatisticsError
from rasterio.warp import transform_bounds

from databricks.labs.gbx._gdal_policy import open_bytes

# NOTE: rio_tiler is imported LAZILY (inside _transparent_png_riotiler /
# _render_tile_riotiler), not at module top. rio-tiler 9.x defines
# TypedDict(extra_items=...) (PEP 728), which needs typing_extensions>=4.13; a
# runtime that keeps an older typing_extensions (Serverless env 5, DBR 17.3 and 18
# ship 4.12.2 until GeoBrix's typing_extensions floor raises it) cannot import it.
# Keeping the import lazy means `import pyrx` — and every rst_* function that
# does NOT use XYZ tiling — still works there; only rst_tilexyz /
# rst_xyzpyramid fall back to the rasterio backend at call time.  See the
# typing_extensions floor in pyproject's base dependencies and envs/env<N>/core.txt.

# --- constants (mirror heavyweight) -----------------------------------------
MAX_ZOOM = 20
MAX_TILE_COUNT = 1_000_000

ALLOWED_FORMATS = {"PNG", "JPEG", "WEBP"}

# Heavyweight gdalwarp resampling name -> rasterio.enums.Resampling name.
_RESAMPLING_MAP = {
    "near": "nearest",
    "bilinear": "bilinear",
    "cubic": "cubic",
    "cubicspline": "cubic_spline",
    "lanczos": "lanczos",
    "average": "average",
    "mode": "mode",
    "max": "max",
    "min": "min",
    "med": "med",
    "q1": "q1",
    "q3": "q3",
}

# The resampling names rasterio accepts for a read; the others in _RESAMPLING_MAP are warp-only.
_READ_RESAMPLING = frozenset(
    {"nearest", "bilinear", "cubic", "cubic_spline", "lanczos", "average", "mode"}
)

_TMS = morecantile.tms.get("WebMercatorQuad")

# Sentinel: iter_pyramid uses this to distinguish "no rescale by design (mode=none)"
# from "in_range not yet computed (None)". render_tile maps it back to None so that
# no in_range parameter is passed to img.post_process / _to_uint8.
_NO_RESCALE = object()

# --- backend availability probe ---------------------------------------------

_RIOTILER_OK = None  # module-level cache; None = not yet checked


def _riotiler_available() -> bool:
    """True if rio-tiler imports cleanly (primary backend). Cached. Any import
    failure — ImportError OR the TypeError from a typing_extensions older than 4.13
    (PEP 728 ``extra_items``) — selects the rasterio fallback."""
    global _RIOTILER_OK
    if _RIOTILER_OK is None:
        try:
            import rio_tiler.io  # noqa: F401
            import rio_tiler.models  # noqa: F401

            _RIOTILER_OK = True
        except Exception:
            _RIOTILER_OK = False
    return _RIOTILER_OK


# --- rasterio fallback helpers ----------------------------------------------


def _to_uint8(dst, in_range):
    """Scale ``dst`` (nb, s, s) to uint8 per the resolved ``in_range``.

    - ``in_range is None`` and dtype uint8 → pass through unchanged.
    - ``in_range is None`` and integer dtype → linear map ``[0, dtype_max] → [0, 255]``
      (matches "rescale=none" full-range-mapped / crushed behavior).
    - ``in_range is None`` and float dtype → per-band data ``[min, max] → [0, 255]``.
    - ``in_range`` list of ``(lo, hi)`` → per-band clip-linear map.
    """
    dtype = dst.dtype
    if in_range is None:
        if dtype == np.uint8:
            return dst
        nb = dst.shape[0]
        out = np.zeros_like(dst, dtype="uint8")
        for i in range(nb):
            band = dst[i].astype("float64")
            if np.issubdtype(dtype, np.integer):
                lo, hi = 0.0, float(np.iinfo(dtype).max)
            else:
                lo = float(band.min())
                hi = float(band.max())
                if lo == hi:
                    hi = lo + 1.0
            out[i] = np.clip((band - lo) / (hi - lo) * 255, 0, 255).astype("uint8")
        return out
    # in_range is a list of (lo, hi) per band
    nb = dst.shape[0]
    out = np.zeros_like(dst, dtype="uint8")
    for i in range(nb):
        band = dst[i].astype("float64")
        lo, hi = float(in_range[i][0]), float(in_range[i][1])
        out[i] = np.clip((band - lo) / (hi - lo) * 255, 0, 255).astype("uint8")
    return out


def _encode(arr_u8, driver):
    """Encode ``arr_u8`` (bands, height, width) uint8 to bytes via GDAL CreateCopy.

    CreateCopy is the version-safe path for drivers that only support that mode
    (e.g. JPEG, WEBP on some GDAL builds).
    """
    import rasterio.shutil as rasterio_shutil
    from rasterio.io import MemoryFile

    n = arr_u8.shape[0]
    with MemoryFile() as src_m:
        with src_m.open(
            driver="GTiff",
            width=arr_u8.shape[2],
            height=arr_u8.shape[1],
            count=n,
            dtype="uint8",
        ) as src:
            src.write(arr_u8)
        with open_bytes(src_m) as src_ds, MemoryFile(ext="." + driver.lower()) as dst_m:
            rasterio_shutil.copy(src_ds, dst_m.name, driver=driver)
            return dst_m.read()


# --- transparent PNG (two backends) -----------------------------------------


def _transparent_png_riotiler(size: int) -> bytes:
    """Transparent RGBA PNG via rio-tiler (primary backend)."""
    from rio_tiler.models import ImageData  # lazy: see module-top note

    s = int(size)
    arr = np.zeros((4, s, s), dtype="uint8")
    return ImageData(arr).render(add_mask=False, img_format="PNG")


def _transparent_png_rasterio(size: int) -> bytes:
    """Transparent RGBA PNG via rasterio (fallback backend, no rio-tiler)."""
    s = int(size)
    arr = np.zeros((4, s, s), dtype="uint8")
    return _encode(arr, "PNG")


def transparent_png(size: int) -> bytes:
    """Return a fully transparent RGBA PNG of ``size`` x ``size`` (alpha=0)."""
    if _riotiler_available():
        return _transparent_png_riotiler(size)
    return _transparent_png_rasterio(size)


def _validate(fmt: str, size: int, resampling: str) -> tuple:
    """Validate + normalize (fmt upper, resampling -> rasterio name). Raises ValueError."""
    fmt_u = str(fmt).upper()
    if fmt_u not in ALLOWED_FORMATS:
        raise ValueError(
            f"rst_tilexyz: format must be one of {', '.join(sorted(ALLOWED_FORMATS))}; "
            f"got '{fmt}'"
        )
    resamp_l = str(resampling).lower()
    if resamp_l not in _RESAMPLING_MAP:
        raise ValueError(
            f"rst_tilexyz: unsupported resampling '{resampling}'; allowed: "
            f"{', '.join(sorted(_RESAMPLING_MAP))}"
        )
    s = int(size)
    if not (0 < s <= 4096):
        raise ValueError(f"rst_tilexyz: size must be in (0, 4096]; got {s}")
    return fmt_u, s, _RESAMPLING_MAP[resamp_l]


def _validate_rescale(rescale):
    """Normalize/validate the rescale arg.

    Returns the string ``"auto"`` / ``"none"``, or a normalized ``(min, max)``
    float tuple. ``None`` -> ``"auto"``. Raises ValueError on anything else.
    """
    if rescale is None:
        return "auto"
    if isinstance(rescale, str):
        r = rescale.strip().lower()
        if r in ("auto", "none"):
            return r
        parts = [q.strip() for q in rescale.split(",")]
        if len(parts) == 2:  # the SQL form of a pair: 'min,max'
            try:
                rescale = (float(parts[0]), float(parts[1]))
            except ValueError:
                raise ValueError(
                    f"rst_tilexyz: rescale (min,max) must be two numbers; got '{rescale}'"
                )
            lo, hi = rescale
            if not (lo < hi):
                raise ValueError(
                    f"rst_tilexyz: rescale (min, max) must have min < max; got ({lo}, {hi})"
                )
            return rescale
        raise ValueError(
            f"rst_tilexyz: rescale must be 'auto', 'none', or a (min, max) pair; "
            f"got string '{rescale}'"
        )
    # Sequence -> (min, max)
    try:
        lo, hi = rescale  # unpacks exactly two; else ValueError
    except (TypeError, ValueError):
        raise ValueError(
            f"rst_tilexyz: rescale tuple must have exactly two numbers (min, max); "
            f"got {rescale!r}"
        )
    lo, hi = float(lo), float(hi)
    if not (lo < hi):
        raise ValueError(
            f"rst_tilexyz: rescale (min, max) must have min < max; got ({lo}, {hi})"
        )
    return (lo, hi)


def is_unreadable_source(exc) -> bool:
    """True when ``exc`` is GDAL failing to read the source's pixels: a source that opened but is damaged (a
    truncated file) raises ``RasterioIOError`` or a GDAL ``CPLE_*`` error as a window is read.

    Memory, an interrupt, a bad argument and an unsupported request are not a damaged source, and neither is
    any error that is not GDAL's: those are the render's own failures and stay raised.
    """
    if isinstance(exc, RasterioIOError):
        return True
    return isinstance(exc, CPLE_BaseError) and not isinstance(
        exc,
        (
            CPLE_OutOfMemoryError,
            CPLE_UserInterruptError,
            CPLE_IllegalArgError,
            CPLE_NotSupportedError,
        ),
    )


# What an "auto" rescale finds when the source gives no statistics: nothing to rescale, or nothing readable.
_BLANK = object()  # every pixel is NoData: the tiles are transparent
_UNREADABLE = object()  # the source opened but its pixels cannot be read


def _resolve_or_outcome(ds, rescale):
    """:func:`_resolve_in_range`, or ``_BLANK`` / ``_UNREADABLE`` when "auto" has no statistics to take.

    GDAL reports both an all-NoData band and a damaged one as "No valid pixels found in sampling", so a block
    read tells them apart: a read that fails is a damaged source. A bad rescale argument and any other error raise.
    """
    try:
        return _resolve_in_range(ds, rescale)
    except StatisticsError:
        try:
            for b in range(1, ds.count + 1):
                for _, window in ds.block_windows(b):
                    ds.read(b, window=window, masked=True)
        except Exception as exc:  # noqa: BLE001
            # only GDAL's failure to read the source is a damaged source
            if not is_unreadable_source(exc):
                raise
            return _UNREADABLE
        return _BLANK
    except Exception as exc:  # noqa: BLE001
        # the statistics read fails before it finds no pixels
        if is_unreadable_source(exc):
            return _UNREADABLE
        raise


def _resolve_in_range(ds, rescale):
    """Resolve the per-band ``in_range`` for rio-tiler render, or None for no rescale.

    - ``"none"`` -> None (today's full-dtype-range behavior).
    - explicit ``(min, max)`` -> that pair repeated for every band.
    - ``"auto"``:
        * uint8 source -> None (already display-ready; pass through unchanged).
        * non-uint8 -> per-band whole-dataset (min, max) via rasterio statistics.
          A constant band (min == max) is widened to (min, min + 1).
    """
    mode = _validate_rescale(rescale)
    if mode == "none":
        return None
    nbands = ds.count
    if isinstance(mode, tuple):
        return [mode] * nbands
    # mode == "auto"
    if np.dtype(ds.dtypes[0]) == np.uint8:
        return None
    out = []
    for b in range(1, nbands + 1):
        stats = ds.statistics(b, approx=False)
        lo, hi = float(stats.min), float(stats.max)
        if not (lo < hi):
            hi = lo + 1.0
        out.append((lo, hi))
    return out


# --- render_tile (two backends) ---------------------------------------------


def _grey_as_rgb(img):
    """A one-band image as three equal bands, so a web tile is display RGB(A) (PNG and WebP RGBA, JPEG RGB) whatever the
    band count of the source; the NoData mask is kept and becomes the alpha band."""
    if img.count != 1:
        return img
    from rio_tiler.models import ImageData

    return ImageData(
        np.ma.concatenate([img.array] * 3),
        assets=img.assets,
        crs=img.crs,
        bounds=img.bounds,
        metadata=img.metadata,
    )


def _render_tile_riotiler(ds, z, x, y, fmt_u, s, resamp_name, in_range) -> bytes:
    """Render a single XYZ tile via rio-tiler (primary backend).

    Receives already-validated args; does NOT re-validate. Returns
    ``transparent_png(s)`` on out-of-extent or any hard failure.
    """
    from rio_tiler.errors import TileOutsideBounds  # lazy: see module-top note
    from rio_tiler.io import Reader

    try:
        with Reader(None, dataset=ds) as cog:
            # reproject_method is what resamples the warp (it is nearest when absent); resampling_method only
            # resamples a read, and rasterio refuses the warp-only names (max, min, med, q1, q3) there.
            # rio-tiler warps only when the source CRS is not EPSG:3857 or vrt_options is set, so a warp-only
            # word passes vrt_options (the source's own dtype, a no-op) to force the warp for a 3857 source too.
            read_word = resamp_name in _READ_RESAMPLING
            img = cog.tile(
                int(x),
                int(y),
                int(z),
                tilesize=s,
                resampling_method=resamp_name if read_word else "nearest",
                reproject_method=resamp_name,
                vrt_options=None if read_word else {"dtype": ds.dtypes[0]},
            )
            if in_range is not None:
                img = img.post_process(in_range=in_range)
            out = _grey_as_rgb(img).render(img_format=fmt_u)
        if not out:
            return transparent_png(s)
        return out
    except TileOutsideBounds:
        return transparent_png(s)
    except Exception:
        # Slippy-map servers need a non-null 200 body even on failure.
        return transparent_png(s)


def _render_tile_rasterio(ds, z, x, y, fmt_u, s, resamp_name, in_range) -> bytes:
    """Render a single XYZ tile via rasterio warp (fallback backend, no rio-tiler).

    Reads only the source window intersecting the tile (not the whole raster) and derives
    alpha from the source validity mask, so NoData renders transparent — matching the
    rio-tiler backend. Receives already-validated args. Any failure / no coverage →
    ``transparent_png(s)``.
    """
    from rasterio.enums import Resampling
    from rasterio.transform import from_bounds
    from rasterio.warp import reproject, transform_bounds
    from rasterio.windows import Window
    from rasterio.windows import from_bounds as window_from_bounds

    try:
        tile = morecantile.Tile(int(x), int(y), int(z))
        west, south, east, north = _TMS.xy_bounds(tile)  # EPSG:3857 metres
        dst_transform = from_bounds(west, south, east, north, s, s)
        nb = ds.count
        # Source window intersecting this tile (windowed read — not the full raster).
        sw, ss, se, sn = transform_bounds("EPSG:3857", ds.crs, west, south, east, north)
        win = window_from_bounds(sw, ss, se, sn, ds.transform)
        # Round outward + a 1-px halo (resampling support), then clip to the raster.
        col = max(0, int(np.floor(win.col_off)) - 1)
        row = max(0, int(np.floor(win.row_off)) - 1)
        wid = min(int(np.ceil(win.width)) + 2, ds.width - col)
        hei = min(int(np.ceil(win.height)) + 2, ds.height - row)
        if wid <= 0 or hei <= 0:
            return transparent_png(s)  # tile misses the source
        window = Window(col, row, wid, hei)
        src = ds.read(window=window)  # (nb, hei, wid) — windowed
        src_mask = ds.read_masks(window=window)  # 255 valid / 0 nodata, per band
        src_transform = ds.window_transform(window)
        dst = np.zeros((nb, s, s), dtype=ds.dtypes[0])
        reproject(
            source=src,
            destination=dst,
            src_transform=src_transform,
            src_crs=ds.crs,
            dst_transform=dst_transform,
            dst_crs="EPSG:3857",
            resampling=Resampling[resamp_name],
        )
        # Alpha = reprojected validity mask (all-bands-valid = opaque; NoData -> 0).
        valid = src_mask.min(axis=0).astype("uint8")[np.newaxis]  # (1, hei, wid)
        alpha = np.zeros((1, s, s), dtype="uint8")
        reproject(
            source=valid,
            destination=alpha,
            src_transform=src_transform,
            src_crs=ds.crs,
            dst_transform=dst_transform,
            dst_crs="EPSG:3857",
            resampling=Resampling.nearest,
        )
        if int(alpha.max()) == 0:
            return transparent_png(s)  # no valid source pixels here
        u8 = _to_uint8(dst, in_range)
        a = alpha[0]
        if fmt_u == "JPEG":
            out_arr = np.repeat(u8, 3, axis=0) if nb == 1 else u8[: min(nb, 3)]
        elif nb == 1:
            out_arr = np.stack([u8[0], u8[0], u8[0], a], axis=0)  # RGBA of a grey
        elif nb == 3:
            out_arr = np.concatenate([u8, a[np.newaxis]], axis=0)  # RGBA
        else:
            out_arr = u8  # already carries alpha
        driver = {"JPEG": "JPEG", "WEBP": "WEBP"}.get(fmt_u, "PNG")
        return _encode(out_arr, driver)
    except Exception:
        return transparent_png(s)


def render_args(format, size, resampling, rescale):
    """The arguments of ``rst_tilexyz`` with each NULL as its default (PNG, 256, bilinear, auto), validated:
    ``(format, size, resampling, rescale)``. ValueError, naming the value, for one that is wrong.
    """
    sz = int(size) if size is not None else 256
    fmt = str(format) if format is not None else "PNG"
    resamp = str(resampling) if resampling is not None else "bilinear"
    rsc = rescale if rescale is not None else "auto"
    validate_render_args(fmt, sz, resamp, rsc)
    return fmt, sz, resamp, rsc


def render_working_bytes(size: int, bands: int) -> int:
    """An upper estimate of the memory :func:`render_tile` holds at its peak: the warped samples, their 8-bit copy and
    the RGBA image, 10 bytes a sample of each band and 8 a pixel besides."""
    return int(size) * int(size) * (10 * max(1, int(bands)) + 8)


def validate_render_args(fmt, size, resampling, rescale) -> None:
    """Raise ValueError, naming the value, for a bad format, size, resampling or rescale: the arguments of a render
    are parameters, not data, so they are checked before any tile is opened."""
    _validate(fmt, size, resampling)
    _validate_rescale(rescale)


def render_tile(
    ds,
    z,
    x,
    y,
    fmt="PNG",
    size=256,
    resampling="bilinear",
    rescale="auto",
    in_range=None,
) -> bytes:
    """Render a single web-mercator (z, x, y) tile from open dataset ``ds``.

    Validates inputs (raises ValueError on bad format/size/resampling/rescale).
    Out-of-extent / empty tiles, or any hard render failure, return a transparent
    PNG of ``size`` x ``size`` (mirrors heavyweight: PNG regardless of ``fmt``).

    ``rescale`` controls 8-bit encoding contrast (see _resolve_in_range): "auto"
    (default) rescales non-8-bit rasters by whole-dataset min/max and passes uint8
    through unchanged; "none" keeps the raw full-dtype-range mapping; a (min, max)
    pair sets explicit bounds. ``in_range`` (internal) lets the pyramid path pass a
    precomputed per-band range so stats are read once, not per tile; when given it
    overrides ``rescale``.

    Dispatches to ``_render_tile_riotiler`` (primary) or ``_render_tile_rasterio``
    (fallback when rio-tiler is unavailable/broken on this executor).
    """
    fmt_u, s, resamp_name = _validate(fmt, size, resampling)
    if in_range is None:
        in_range = _resolve_or_outcome(
            ds, rescale
        )  # may raise ValueError on bad rescale
        if in_range is _BLANK or in_range is _UNREADABLE:
            # no statistics to rescale by: a source with no valid pixel or no readable pixel is a transparent tile
            return transparent_png(s)
    # _NO_RESCALE sentinel: iter_pyramid passes this to signal "rescale=none, no scaling".
    # Map it back to None here so neither post_process nor _to_uint8 sees it.
    if in_range is _NO_RESCALE:
        in_range = None
    if _riotiler_available():
        return _render_tile_riotiler(ds, z, x, y, fmt_u, s, resamp_name, in_range)
    return _render_tile_rasterio(ds, z, x, y, fmt_u, s, resamp_name, in_range)


def _wgs84_bounds(ds) -> tuple:
    """Source extent as (west, south, east, north) in EPSG:4326."""
    return transform_bounds(ds.crs, "EPSG:4326", *ds.bounds)


def parse_root(root, fn="rst_xyzpyramid"):
    """``(z, x, y)`` of the ``root`` argument of a pyramid, or None for no root.

    A root is the tile whose subtree is rendered: ``'z/x/y'`` (the web-tile address), or a ``(z, x, y)`` triple. ValueError,
    ending with a Fix, for anything else, and for a tile outside the grid of its zoom. The SQL function takes it as three
    integers (:func:`root_of`).
    """
    if root is None:
        return None
    fix = f"Fix: pass root_z, root_x and root_y of one tile (for example 15, 6932, 13306), with 0 <= z <= {MAX_ZOOM} and x, y inside the grid of z, or none for the whole pyramid"
    try:
        parts = (
            [int(p) for p in str(root).strip().split("/")]
            if isinstance(root, str)
            else [int(p) for p in root]
        )
    except (TypeError, ValueError):
        raise ValueError(
            f"{fn}: root must be a tile 'z/x/y'; got {root!r}. {fix}"
        ) from None
    if len(parts) != 3:
        raise ValueError(f"{fn}: root must be a tile 'z/x/y'; got {root!r}. {fix}")
    z, x, y = parts
    if not (0 <= z <= MAX_ZOOM and 0 <= x < 2**z and 0 <= y < 2**z):
        raise ValueError(f"{fn}: root {z}/{x}/{y} is not a tile of the grid. {fix}")
    return z, x, y


def root_of(root_z, root_x, root_y, fn="rst_xyzpyramid"):
    """``(z, x, y)`` of the three ``root_*`` arguments of a pyramid, or None when all three are NULL. ValueError, with a
    Fix, for some NULL and some not, and for a tile outside the grid (:func:`parse_root`).
    """
    parts = (root_z, root_x, root_y)
    if all(p is None for p in parts):
        return None
    if any(p is None for p in parts):
        raise ValueError(
            f"{fn}: root_z, root_x and root_y go together; got {parts}. Fix: pass all three, or none for the whole pyramid"
        )
    return parse_root(tuple(int(p) for p in parts), fn)


def _zoom_tiles(west, south, east, north, z, root=None):
    """The tiles of zoom ``z`` that meet the box, in the order of the grid; with a ``root`` (z, x, y), only those at or below it.

    A root keeps the search to the root's own box, so a pyramid under one tile never walks the tiles beside it.
    """
    z = int(z)
    if root is None:
        yield from _TMS.tiles(west, south, east, north, [z])
        return
    rz, rx, ry = root
    if z < rz:
        return
    b = _TMS.bounds(morecantile.Tile(rx, ry, rz))
    w, s, e, n = (
        max(west, b.left),
        max(south, b.bottom),
        min(east, b.right),
        min(north, b.top),
    )
    if (
        w >= e or s >= n
    ):  # a root that only shares an edge with the box has no tile of the old pyramid
        return
    shift = z - rz
    for t in _TMS.tiles(w, s, e, n, [z]):
        if (t.x >> shift) == rx and (t.y >> shift) == ry:
            yield t


def _zoom_tile_count(west, south, east, north, z, root=None) -> int:
    return sum(1 for _ in _zoom_tiles(west, south, east, north, z, root))


def tile_count(ds, min_z, max_z) -> int:
    """Total intersecting tiles across [min_z, max_z]. Validates the zoom guards."""
    lo, hi = _validate_zoom_range(min_z, max_z)
    west, south, east, north = _wgs84_bounds(ds)
    total = 0
    for z in range(lo, hi + 1):
        total += _zoom_tile_count(west, south, east, north, z)
        if total > MAX_TILE_COUNT:
            _raise_count(lo, hi)
    return total


def intersecting_tiles(ds, min_z, max_z) -> list:
    """List of (z, x, y) tuples intersecting the source extent across the range."""
    lo, hi = _validate_zoom_range(min_z, max_z)
    west, south, east, north = _wgs84_bounds(ds)
    out = []
    for z in range(lo, hi + 1):
        for t in _TMS.tiles(west, south, east, north, [z]):
            out.append((t.z, t.x, t.y))
    return out


def iter_pyramid(
    ds,
    min_z,
    max_z,
    fmt="PNG",
    size=256,
    resampling="bilinear",
    rescale="auto",
    root=None,
):
    """Render every intersecting (z, x, y) tile across [min_z, max_z], streaming.

    ``root`` (``'z/x/y'`` or a triple) restricts the pyramid to the tiles at or below that tile: a window read with a
    margin (so its edge tiles have the pixels around them) renders only the tiles it owns, not the margin's.

    Yields ``(z, x, y, bytes)`` tuples one tile at a time — never buffers the full
    pyramid (large-fan-out OOM guard). Validates zoom guards, the render args, the
    rescale arg, and the tile-count guard BEFORE rendering any tile. The rescale
    ``in_range`` is resolved ONCE so every tile shares one 8-bit mapping (no seams)
    and source statistics are read a single time.
    """
    lo, hi = _validate_zoom_range(min_z, max_z)
    # Validate render args up front (so bad format/size fails fast, not per-tile).
    _validate(fmt, size, resampling)
    root = parse_root(root)
    in_range = _resolve_or_outcome(ds, rescale)  # once; also validates rescale
    # _resolve_in_range returns None for both "none" (no scaling) and uint8-auto
    # (pass-through). To distinguish "no scaling by design" from "not yet computed",
    # replace None with _NO_RESCALE sentinel so render_tile won't re-resolve rescale.
    if in_range is None:
        in_range = _NO_RESCALE
    west, south, east, north = _wgs84_bounds(ds)

    # Count guard first — never materialize a giant list to count.
    total = 0
    for z in range(lo, hi + 1):
        total += _zoom_tile_count(west, south, east, north, z, root)
        if total > MAX_TILE_COUNT:
            _raise_count(lo, hi)

    if in_range is _UNREADABLE:
        return  # a source whose pixels cannot be read has no tiles to render
    blank = transparent_png(int(size)) if in_range is _BLANK else None
    for z in range(lo, hi + 1):
        for t in _zoom_tiles(west, south, east, north, z, root):
            if blank is not None:
                # no valid pixel: every tile that would render is transparent, as a tile with no valid pixel is
                yield (t.z, t.x, t.y, blank)
                continue
            b = render_tile(ds, t.z, t.x, t.y, fmt, size, resampling, in_range=in_range)
            yield (t.z, t.x, t.y, b)


def pyramid(
    ds,
    min_z,
    max_z,
    fmt="PNG",
    size=256,
    resampling="bilinear",
    rescale="auto",
    root=None,
) -> list:
    """Render every intersecting (z, x, y) tile across [min_z, max_z].

    Returns a list of ``{"z","x","y","bytes"}`` dicts. List-materializing wrapper
    around :func:`iter_pyramid`.
    """
    return [
        {"z": z, "x": x, "y": y, "bytes": b}
        for z, x, y, b in iter_pyramid(
            ds, min_z, max_z, fmt, size, resampling, rescale, root
        )
    ]


def _validate_zoom_range(min_z, max_z, fn="rst_xyzpyramid", fix=False) -> tuple:
    """The zoom range as ints, or ValueError naming ``fn``; ``fix`` ends each message with a ``Fix:`` sentence."""
    lo, hi = int(min_z), int(max_z)
    if lo < 0:
        raise ValueError(
            f"{fn}: min_z must be >= 0; got {lo}"
            + (f". Fix: pass a min_z from 0 to {MAX_ZOOM}" if fix else "")
        )
    if hi < lo:
        raise ValueError(
            f"{fn}: max_z ({hi}) must be >= min_z ({lo})"
            + (". Fix: pass a max_z that is at least min_z" if fix else "")
        )
    if hi > MAX_ZOOM:
        raise ValueError(
            f"{fn}: max_z must be <= {MAX_ZOOM} "
            f"(cell-count explosion at higher zooms); got {hi}"
            + (f". Fix: pass a max_z of {MAX_ZOOM} or less" if fix else "")
        )
    return lo, hi


def _raise_count(lo, hi, fn="rst_xyzpyramid", fix=False):
    raise ValueError(
        f"{fn}: tile-count across zoom range [{lo}, {hi}] exceeds "
        f"{MAX_TILE_COUNT} (raster extent is too large for that pyramid depth). "
        + (
            "Fix: lower max_z, pass root_z, root_x and root_y to render one subtree, or upstream-resample the raster before pyramidizing"
            if fix
            else "Lower max_z, pass root_z, root_x and root_y to render one subtree, or upstream-resample the raster before pyramidizing."
        )
    )
