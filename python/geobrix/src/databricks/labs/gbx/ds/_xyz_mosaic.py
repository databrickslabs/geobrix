"""Pure (Spark-free) per-tile XYZ mosaic core for the pmtiles_gbx raster reader.

Enumerate slippy-map tiles for an AOI (morecantile WebMercatorQuad) and render each
tile by compositing the covering source rasters with rio-tiler's mosaic_reader. No
full mosaic is built: each tile reads only its 256x256 window, so memory is bounded
per tile and the work distributes one (z,x,y) at a time.
"""

from __future__ import annotations

import os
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


def to_render_rgb(path: str) -> str:
    """Return a render-ready RGB raster path: a 3-band view without a masking alpha band, else passthrough.

    NAIP "image" assets are 4-band RGBA. After a windowed/decimated download the alpha
    band can read ~0 even though the RGB is fully valid; rio-tiler then treats that alpha
    as the tile mask and renders the imagery TRANSPARENT (the "only-NE / blank basemap"
    bug). For an imagery pyramid we want the tile mask to come from the read FOOTPRINT,
    not a per-pixel alpha, so when the source is RGBA this writes ``<path>.rgb.vrt``, a VRT
    of its bands 1-3 with no NoData, and returns its path. The VRT only points at ``path``:
    no pixel is read or copied, so a 170 MB quad costs a few KB more on the disk, not another
    170 MB. Non-alpha sources (1/3-band, or a 4th band that isn't tagged alpha) are returned
    unchanged.

    The alpha band is the only thing dropped on purpose: a source's own (per-dataset) mask
    band is a real mask, so the view carries it and its masked pixels stay invalid.

    ``path`` is a LOCAL path (a VRT names its source by path, and rasterio does random-access
    reads): callers stage Volume bytes to local disk SEQUENTIALLY first (FUSE-safe), then call
    this, and keep the VRT beside the source it names.
    """
    import shutil
    import tempfile

    from rasterio.enums import ColorInterp

    with open_data(path) as src:
        if src.count < 4 or ColorInterp.alpha not in src.colorinterp:
            return path

    from databricks.labs.gbx.ds.cog_writer import _build_mosaic_vrt, _tile_meta

    meta = _tile_meta(path)
    meta["nodatavals"] = (None,) * meta["count"]  # the footprint is the mask
    work = tempfile.mkdtemp(prefix=".rgb_", dir=os.path.dirname(path) or ".")
    try:
        built = _build_mosaic_vrt(
            [path], work, vrt_paths="absolute", metas=[meta], bands=[1, 2, 3]
        )
        out = path + ".rgb.vrt"
        os.replace(built, out)
    finally:
        shutil.rmtree(work, ignore_errors=True)
    return out
