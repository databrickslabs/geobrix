"""Read a window of an open raster, clipped to a polygon, as GTiff bytes.

One implementation for the Python and Unity Catalog levels of ``gbx_rst_fromfile``: both read the window of the
geometry's envelope and clip it with the kernel ``gbx_rst_clip`` runs (``edit.clip_to_geom``), so the two levels give
the same pixels.
"""

from __future__ import annotations

from typing import Optional

import numpy as np


class UngeoreferencedRaster(ValueError):
    """A window was asked of a raster that cannot place one: it has no geotransform, or no CRS to match the geometry's.

    The file is the defect, the same every time it is read, so the answer is the reason with its Fix: an error tile at the
    session and Python levels, a ``Fix:`` error at the Unity Catalog level (which has no error tile). It is not NULL, which
    stays for a file that cannot be read, and not an unexplained failure of the whole job.
    """


def _decoded_bytes(ds, w, h) -> int:
    return int(ds.count) * int(w) * int(h) * int(np.dtype(ds.dtypes[0]).itemsize)


def check_georeferenced(ds, geom_crs: Optional[str] = None) -> None:
    """Raise ``UngeoreferencedRaster`` (with a Fix) when a window of *ds* cannot be placed: it has no geotransform, or it has no
    CRS while the geometry is given in one (*geom_crs*). A raster with a geotransform and no CRS takes a geometry with no CRS in
    its own coordinates, as it always did."""
    if ds.transform.is_identity:
        raise UngeoreferencedRaster(
            "gbx_rst_fromfile: the raster has no geotransform, so a window of it cannot be placed. "
            "Fix: write the file georeferenced, or read it without a geom."
        )
    if ds.crs is None and geom_crs is not None:
        raise UngeoreferencedRaster(
            f"gbx_rst_fromfile: the raster has no CRS, so the geometry in {geom_crs} cannot be matched to it. "
            "Fix: give the raster a CRS (gbx_rst_setcrs or a georeferenced copy), or pass a geom with no CRS in the raster's own coordinates."
        )


def check_window_cap(ds, width: int, height: int, cap_bytes: Optional[int]) -> None:
    """Raise ``StageTooLargeError`` with a Fix when a ``width`` x ``height`` window of *ds* decodes to more than
    *cap_bytes* (None: no cap). It reads no pixel, so a caller can refuse before it fetches a byte of the window.
    """
    from databricks.labs.gbx.pyrx.core.budget import StageTooLargeError

    decoded = _decoded_bytes(ds, width, height)
    if cap_bytes is not None and decoded > cap_bytes:
        raise StageTooLargeError(
            f"gbx_rst_fromfile: the window is {decoded} bytes decoded, over the {cap_bytes}-byte cap. "
            "Fix: pass a coarser resolution or a smaller geom."
        )


def read_clip(
    ds,
    geom=None,
    geom_crs: Optional[str] = None,
    all_touched: bool = False,
    cap_bytes: Optional[int] = None,
    window_check=None,
) -> Optional[bytes]:
    """GTiff bytes of the window of the open dataset *ds* that covers *geom* (all of *ds* when ``geom`` is None),
    clipped to *geom* when it is given.

    *geom* is a shapely geometry in *geom_crs* (the raster's CRS when None; an SRID the geometry carries wins).
    Returns None when *geom* misses the raster. Raises ``StageTooLargeError`` with a Fix when the window decodes to more than *cap_bytes*; the check runs
    before any pixel is read. *window_check* ``(ds, window, cap_bytes)`` judges the window as well, before any pixel is
    read: a VRT at an overview level counts what its sources decode (``vrt_decode.level_check``).
    """
    from rasterio.windows import Window

    from databricks.labs.gbx._gdal_policy import open_bytes
    from databricks.labs.gbx.pyrx.core import _nodata
    from databricks.labs.gbx.pyrx.core._window import window_for_geom
    from databricks.labs.gbx.pyrx.core.budget import strip_cache_bytes, strip_rows
    from databricks.labs.gbx.pyrx.core.compression import RowStrips, write_gtiff
    from databricks.labs.gbx.pyrx.core.edit import clip_to_geom

    if geom is not None:
        # an SRID the geometry carries (EWKB, EWKT) wins over the caller's CRS, as it does in the clip kernel: the
        # window is cut in the CRS the clip will use
        import shapely

        from databricks.labs.gbx.pyrx.core.crs import resolve_source_crs

        geom_crs = resolve_source_crs(shapely.get_srid(geom), crs=geom_crs)
    if geom is not None:
        check_georeferenced(ds, geom_crs)
    win = (
        Window(0, 0, ds.width, ds.height)
        if geom is None
        else window_for_geom(ds, geom, geom_crs)
    )
    if win is None:
        return None
    check_window_cap(ds, win.width, win.height, cap_bytes)
    if window_check is not None:
        window_check(ds, win, cap_bytes)
    profile = {
        **ds.profile,
        "width": int(win.width),
        "height": int(win.height),
        "transform": ds.window_transform(win),
    }
    # a whole-raster read keeps the file's own mask band, as the materialized read does; a clip keeps the parity of
    # gbx_rst_clip, which takes the mask from the geometry
    mask = (
        ds.read_masks(1, window=win)
        if geom is None and _nodata.has_own_mask(ds)
        else None
    )
    # the window is read and written a band of rows at a time, so it is never in memory whole beside the file written
    col0, row0, width, height = (
        int(v) for v in (win.col_off, win.row_off, win.width, win.height)
    )
    dtype = ds.dtypes[0]
    rows = strip_rows(width, ds.count, np.dtype(dtype).itemsize, ds.block_shapes[0][0])

    def parts(band=None):
        for top in range(0, height, rows):
            window = Window(col0, row0 + top, width, min(rows, height - top))
            if band is None:
                yield top, ds.read(window=window)
            else:
                yield top, ds.read(band, window=window)[None]

    itemsize = np.dtype(dtype).itemsize
    data = RowStrips(
        (ds.count, height, width),
        dtype,
        parts,
        cache_bytes=strip_cache_bytes(width, ds.count, itemsize, ds.block_shapes[0][0]),
    )
    window_bytes = write_gtiff(
        profile, data, alpha_like=ds.colorinterp, all_labels=True, mask=mask
    )
    if geom is None:
        return window_bytes
    with open_bytes(window_bytes) as wds:
        return clip_to_geom(wds, geom, bool(all_touched), geom_crs=geom_crs)
