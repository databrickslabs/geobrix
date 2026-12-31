"""Pure (Spark-free) per-tile XYZ mosaic core for the pmtiles_gbx raster reader.

Enumerate slippy-map tiles for an AOI (morecantile WebMercatorQuad) and render each
tile by compositing the covering source rasters with rio-tiler's mosaic_reader. No
full mosaic is built: each tile reads only its 256x256 window, so memory is bounded
per tile and the work distributes one (z,x,y) at a time.
"""

from __future__ import annotations

from typing import List, Optional, Sequence, Tuple

from databricks.labs.gbx._gdal_policy import open_data

BBox = Tuple[float, float, float, float]


def _tms():
    import morecantile

    return morecantile.tms.get("WebMercatorQuad")


def enumerate_tiles(bbox: BBox, min_z: int, max_z: int) -> List[Tuple[int, int, int]]:
    """Every (z, x, y) WebMercatorQuad tile intersecting bbox (EPSG:4326) across z."""
    tms = _tms()
    w, s, e, n = bbox
    out: List[Tuple[int, int, int]] = []
    for z in range(int(min_z), int(max_z) + 1):
        for t in tms.tiles(w, s, e, n, [z]):
            out.append((int(t.z), int(t.x), int(t.y)))
    return out


def source_bounds_union(paths: Sequence[str]) -> BBox:
    """EPSG:4326 union of the source rasters' bounds."""
    from rasterio.warp import transform_bounds

    ws = ss = es = ns = None
    for p in paths:
        with open_data(p) as ds:
            w, s, e, n = transform_bounds(ds.crs, "EPSG:4326", *ds.bounds)
        ws = w if ws is None else min(ws, w)
        ss = s if ss is None else min(ss, s)
        es = e if es is None else max(es, e)
        ns = n if ns is None else max(ns, n)
    if ws is None:
        raise ValueError("source_bounds_union: no source rasters")
    return (ws, ss, es, ns)


def render_tile(
    z, x, y, paths: Sequence[str], tile_format: str = "PNG"
) -> Optional[bytes]:
    """Composite the source rasters at `paths` for tile (z,x,y); PNG bytes or None.

    Opens each source fresh per call via rio-tiler Reader so that concurrent
    executor tasks are isolated.  Uses mosaic_reader serially (threads=0) to avoid
    concurrent reads on shared file handles.  Returns None when no source covers
    the tile (caller skips it).
    """
    from rio_tiler.errors import EmptyMosaicError
    from rio_tiler.io import Reader
    from rio_tiler.mosaic import mosaic_reader

    from databricks.labs.gbx._gdal_policy import open_data

    def _read(path, tx, ty, tz):
        # The source is opened through open_data (the driver policy) and handed to rio-tiler, which would otherwise
        # open it by name with GDAL's whole driver registry.
        with open_data(path) as ds, Reader(path, dataset=ds) as cog:
            return cog.tile(tx, ty, tz)

    try:
        img, _ = mosaic_reader(list(paths), _read, int(x), int(y), int(z), threads=0)
    except EmptyMosaicError:
        return None
    return bytes(img.render(img_format=tile_format))


def _has_alpha_band(src) -> bool:
    from rasterio.enums import ColorInterp

    return ColorInterp.alpha in src.colorinterp


def picture_bands(src) -> Optional[List[int]]:
    """``[1, 2, 3]`` for a scene of more than three bands whose picture is its red, green and blue (it has an alpha band, or
    its first three bands are the colour bands and the rest, such as near-infrared, are not part of the picture); else None:
    take the bands as they are."""
    from rasterio.enums import ColorInterp

    if src.count < 4:
        return None
    colour = list(src.colorinterp[:3]) == [
        ColorInterp.red,
        ColorInterp.green,
        ColorInterp.blue,
    ]
    return [1, 2, 3] if (_has_alpha_band(src) or colour) else None


def to_render_rgb(path: str) -> str:
    """Return a render-ready RGB raster path: a 3-band view of the picture bands, else passthrough.

    Imagery with more than three bands is a picture of its first three plus bands that are not
    part of it. This writes ``<path>.rgb.vrt``, a VRT of bands 1-3, and returns its path, for:

    - **an alpha band** (NAIP cut to a window is RGBA). After a windowed/decimated download the
      alpha band can read ~0 even though the RGB is fully valid; rio-tiler then treats that alpha
      as the tile mask and renders the imagery TRANSPARENT (the "only-NE / blank basemap" bug).
      The tile mask should come from the read FOOTPRINT, so the view drops the alpha band and
      the NoData with it.
    - **a fourth band that is no alpha** under red, green and blue bands (NAIP as published is
      red, green, blue and near-infrared). A tile of four bands is not an image a web client
      shows (WebP and JPEG refuse it, and PNG would take the infrared as its alpha), so the view
      is the three colour bands, with the source's own NoData.

    The VRT only points at ``path``: no pixel is read or copied, so a 440 MB quad costs a few KB
    more on the disk, not another 440 MB. A source with no more than three bands, or with more and
    no colour bands to take, is returned unchanged. A source's own (per-dataset) mask band is a real
    mask, so the view carries it and its masked pixels stay invalid.

    ``path`` is a LOCAL path (a VRT names its source by path, and rasterio does random-access
    reads): callers stage Volume bytes to local disk SEQUENTIALLY first (FUSE-safe), then call
    this, and keep the VRT beside the source it names.
    """
    import shutil

    from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir

    with open_data(path) as src:
        picture = picture_bands(src)
        if picture is None:
            return path
        has_alpha = _has_alpha_band(src)

    from databricks.labs.gbx.ds.cog_writer import _build_mosaic_vrt, _tile_meta

    meta = _tile_meta(path)
    if has_alpha:
        meta["nodatavals"] = (None,) * meta["count"]  # the footprint is the mask
    work = new_local_temp_dir("gbx_rgb_")
    try:
        built = _build_mosaic_vrt(
            [path], work, vrt_paths="absolute", metas=[meta], bands=picture
        )
        out = path + ".rgb.vrt"
        shutil.move(built, out)
    finally:
        shutil.rmtree(work, ignore_errors=True)
    return out


_WINDOW_PAD_PX = 16  # source pixels kept round a window: a resampling kernel reads past the tile it renders


def stage_window(source: str, local: str, bbox: BBox, max_z: int) -> str:
    """Write the part of *source* that tiles inside *bbox* (EPSG:4326, up to zoom *max_z*) read, as a small GeoTIFF at *local*.

    A quad of imagery is hundreds of MB and a worker's disk may hold one: the render needs the few MB under its tiles.
    The copy is the window the box covers with a margin of pixels, the picture bands of the scene (:func:`picture_bands`),
    the source's CRS, georeferencing, NoData (not for an alpha scene, whose footprint is its mask) and own mask band.
    A tile of a zoom coarser than the source's pixel is read from the source's own overview, so the copy is decimated by
    the power of two that stays finer than the tile's pixel (the file's overviews make that read cheap), and a window the
    size of a county costs a few MB too. Strips of at most ``budget.STRIP_BYTES`` are read and written at a time, whatever the box.

    Returns *local*.
    """
    import math

    import numpy as np
    from rasterio.enums import ColorInterp, Resampling
    from rasterio.transform import Affine
    from rasterio.warp import transform_bounds
    from rasterio.windows import Window, from_bounds

    from databricks.labs.gbx.pyrx._env import capped_block_cache
    from databricks.labs.gbx.pyrx.core import _nodata
    from databricks.labs.gbx.pyrx.core import compression as _comp
    from databricks.labs.gbx.pyrx.core.budget import strip_cache_bytes, strip_rows

    with open_data(source) as src:
        win = from_bounds(
            *transform_bounds("EPSG:4326", src.crs, *bbox, densify_pts=21),
            transform=src.transform,
        )
        col0 = max(0, int(math.floor(win.col_off)) - _WINDOW_PAD_PX)
        row0 = max(0, int(math.floor(win.row_off)) - _WINDOW_PAD_PX)
        col1 = min(src.width, int(math.ceil(win.col_off + win.width)) + _WINDOW_PAD_PX)
        row1 = min(
            src.height, int(math.ceil(win.row_off + win.height)) + _WINDOW_PAD_PX
        )
        # a box that only touches the source (its bounds met the tiles' on an edge) keeps one pixel: it renders nothing
        col0 = min(col0, src.width - 1)
        row0 = min(row0, src.height - 1)
        col1 = max(col1, col0 + 1)
        row1 = max(row1, row0 + 1)
        # source pixels in one pixel of a tile of the finest zoom (the box's extent over its pixels)
        tile_px_deg = 360.0 / (2 ** int(max_z)) / 256.0
        src_px_deg = (bbox[2] - bbox[0]) / max(win.width, 1.0)
        ratio = tile_px_deg / src_px_deg if src_px_deg > 0 else 1.0
        f = 1 << int(math.floor(math.log2(ratio))) if ratio >= 1 else 1
        col0, row0 = (col0 // f) * f, (
            row0 // f
        ) * f  # the copy's grid is the overview's
        # whole decimated pixels that stay inside the source: a read window cut at the source's edge would be stretched
        out_w = max(1, min(-(-(col1 - col0) // f), (src.width - col0) // f))
        out_h = max(1, min(-(-(row1 - row0) // f), (src.height - row0) // f))
        bands = picture_bands(src) or list(range(1, src.count + 1))
        own_mask = _nodata.has_own_mask(src)
        item = np.dtype(src.dtypes[0]).itemsize
        profile = _comp.source_profile(src.profile)
        for key in ("blockxsize", "blockysize", "tiled"):
            profile.pop(key, None)
        if _has_alpha_band(src):
            profile.pop("nodata", None)  # the footprint is the mask
        if bands == [1, 2, 3]:
            profile["photometric"] = "RGB"
        profile.update(
            count=len(bands),
            width=out_w,
            height=out_h,
            transform=src.transform * Affine.translation(col0, row0) * Affine.scale(f),
        )
        profile.update(
            _comp.creation_opts(
                src.dtypes[0],
                decoded_bytes=out_w * out_h * len(bands) * item,
                compress="auto",
            )
        )
        rows = strip_rows(out_w, len(bands), item)
        extent = Window(0, 0, src.width, src.height)
        with _comp.internal_mask_env(True if own_mask else None), capped_block_cache(
            strip_cache_bytes(col1 - col0, len(bands), item, src.block_shapes[0][0])
        ), open_data(local, "w", **profile) as dst:
            for r in range(0, out_h, rows):
                n = min(rows, out_h - r)
                read = Window(col0, row0 + r * f, out_w * f, n * f).intersection(extent)
                out = Window(0, r, out_w, n)
                dst.write(
                    src.read(
                        bands,
                        window=read,
                        out_shape=(len(bands), n, out_w),
                        resampling=Resampling.nearest,
                    ),
                    window=out,
                )
                if own_mask:
                    dst.write_mask(
                        src.read_masks(
                            1,
                            window=read,
                            out_shape=(n, out_w),
                            resampling=Resampling.nearest,
                        ),
                        window=out,
                    )
            dst.colorinterp = (
                [ColorInterp.red, ColorInterp.green, ColorInterp.blue]
                if bands == [1, 2, 3]
                else [src.colorinterp[b - 1] for b in bands]
            )
    return local
