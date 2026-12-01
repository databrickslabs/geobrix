"""Read a window of an open raster, clipped to a polygon, as GTiff bytes.

One implementation for the Python and Unity Catalog levels of ``gbx_rst_fromfile``: both read the window of the
geometry's envelope and clip it with the kernel ``gbx_rst_clip`` runs (``edit.clip_to_geom``), so the two levels give
the same pixels.
"""

from __future__ import annotations

from typing import Optional

import numpy as np


def _decoded_bytes(ds, w, h) -> int:
    return int(ds.count) * int(w) * int(h) * int(np.dtype(ds.dtypes[0]).itemsize)


def check_window_cap(ds, width: int, height: int, cap_bytes: Optional[int]) -> None:
    """Raise ``StageTooLargeError`` with a Fix when a ``width`` x ``height`` window of *ds* decodes to more than
    *cap_bytes* (None: no cap). It reads no pixel, so a caller can refuse before it fetches a byte of the window.
    """
    from databricks.labs.gbx.ds.file_gbx import StageTooLargeError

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
) -> Optional[bytes]:
    """GTiff bytes of the window of the open dataset *ds* that covers *geom* (all of *ds* when ``geom`` is None),
    clipped to *geom* when it is given.

    *geom* is a shapely geometry in *geom_crs* (the raster's CRS when None; an SRID the geometry carries wins).
    Returns None when *geom* misses the raster. Raises ``StageTooLargeError`` with a Fix when the window decodes to more than *cap_bytes*; the check runs
    before any pixel is read.
    """
    from rasterio.windows import Window

    from databricks.labs.gbx._gdal_policy import open_bytes
    from databricks.labs.gbx.ds._window import window_for_geom
    from databricks.labs.gbx.pyrx._env import capped_block_cache
    from databricks.labs.gbx.pyrx.core import _nodata
    from databricks.labs.gbx.pyrx.core.budget import block_cache_bytes, strip_rows
    from databricks.labs.gbx.pyrx.core.compression import RowStrips, write_gtiff
    from databricks.labs.gbx.pyrx.core.edit import clip_to_geom

    if geom is not None:
        # an SRID the geometry carries (EWKB, EWKT) wins over the caller's CRS, as it does in the clip kernel: the
        # window is cut in the CRS the clip will use
        import shapely

        from databricks.labs.gbx.pyrx.core.crs import resolve_source_crs

        geom_crs = resolve_source_crs(shapely.get_srid(geom), crs=geom_crs)
    win = (
        Window(0, 0, ds.width, ds.height)
        if geom is None
        else window_for_geom(ds, geom, geom_crs)
    )
    if win is None:
        return None
    check_window_cap(ds, win.width, win.height, cap_bytes)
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

    def parts():
        for top in range(0, height, rows):
            n = min(rows, height - top)
            yield top, ds.read(window=Window(col0, row0 + top, width, n))

    data = RowStrips((ds.count, height, width), dtype, parts)
    with capped_block_cache(
        block_cache_bytes("auto")
    ):  # the window is read a band of rows at a time
        window_bytes = write_gtiff(
            profile, data, alpha_like=ds.colorinterp, all_labels=True, mask=mask
        )
    if geom is None:
        return window_bytes
    with open_bytes(window_bytes) as wds:
        return clip_to_geom(wds, geom, bool(all_touched), geom_crs=geom_crs)
