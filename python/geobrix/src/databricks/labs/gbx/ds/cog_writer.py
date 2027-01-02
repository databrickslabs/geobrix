"""cog_gbx writer — master-COG file preparation. Two modes:

DEFAULT (per-partition, ``driverMode=false``):
  Accepts PATH-bearing rows (from file_gbx) and converts each source to ONE
  master COG via cog_write (rasterio.shutil.copy driver="COG") on the EXECUTOR.
  The source is read once, in sequence, and GDAL writes the COG, overviews built
  in the same pass, in memory (a source over the memory budget: a local temp
  file); the COG is validated, then copied bytes-only, as a whole file, to the
  output Volume. Pixels never ride a Spark column (accumulation-proof).
  CEILING: a single very large source (~1+ GiB) cannot be converted inside the
  Serverless DS-V2 write task — the worker's tight per-task memory envelope
  (~1 GB per-PySpark-UDF cap) is exhausted by GDAL's overview-build transient
  (confirmed: Python copyfileobj / GDAL-direct read both OOM; WorkspaceClient/
  dbutils cannot even be constructed in a worker). Inherent to the DS-V2 write
  sandbox. So the default mode is for MODERATE files.

driverMode (``driverMode=true``):
  write() on executors gathers only the source path strings (cap-safe, no GDAL,
  no pixels); commit() on the DRIVER runs prepare_cogs over the full list. The
  driver is NOT under the ~1 GB per-UDF cap, so this handles large single files
  and large batches one-at-a-time.

  MEMORY FOOTPRINT (why standard Serverless is enough):
    COG generation streams block-by-block (bounded GDAL cache) and processes one
    file at a time, so peak memory is dominated by GDAL's overview-build transient
    and is essentially FLAT regardless of source size OR batch count — measured
    ~2.0-2.1 GiB RSS for 1.5 GiB, 10x1.5 GiB, and a single 10 GiB source alike.
    That fits comfortably under a STANDARD Serverless driver (~16 GiB), so no
    special compute is needed. A HIGH-MEMORY Serverless driver (~32 GiB) only buys
    extra headroom for much larger single files / more margin — useful, not
    required. Crucially there is NO memory tier that helps the SPARK (worker)
    profile: worker tasks are capped at ~1 GB per PySpark UDF regardless of
    instance size — which is exactly why the distributed paths (this writer's
    default per-partition mode, and a scalar-UDF approach) OOM on large files
    while DRIVER-orchestrated preparation does not.

  ⚠ COMMIT TIMEOUT — Spark Connect channel cancellation:
    commit() runs the conversion INSIDE the ``.save()`` gRPC call. On Databricks
    Serverless (Spark Connect), a commit() that blocks for many minutes can have
    its channel cancelled — surfacing as
    ``UnknownException: (java.nio.channels.CancelledKeyException)`` and a FAILED
    run — even though nothing is wrong with the conversion itself. Risk grows
    with corpus size / per-file convert time (rough throughput ~1 GB/min).
    HOW TO AVOID IT: skip the writer and call the lower-level driver function
    directly from your notebook — it is plain Python on the driver with NO Spark
    RPC, so there is no channel to cancel:

        from databricks.labs.gbx.pyrx.core.preparer import prepare_cogs
        # `sources` = a dir, a file, or a list mixing both (file_gbx not required)
        summary = prepare_cogs(sources, out_dir, blocksize=512, verbose=True)

    prepare_cogs is the robust path for large / long-running preparation; the
    driverMode writer is a convenience wrapper best used for smaller/faster
    batches where the .save() call completes well within the channel timeout.
    prepare_cogs is idempotent (skip_if_exists), so re-running after a timeout
    only fills the gaps.
"""

from __future__ import annotations

import glob
import hashlib
import logging
import math
import os
import re
from dataclasses import dataclass, field
from typing import Any, Dict, Iterator, List, Optional, Sequence, Tuple

from pyspark.sql.datasource import DataSourceWriter, WriterCommitMessage
from pyspark.sql.types import StructType

from databricks.labs.gbx._gdal_policy import open_bytes, open_data
from databricks.labs.gbx.ds import _listing
from databricks.labs.gbx.ds.file_gbx import (
    _COG_DRIVER_MAX_BYTES,
    StageTooLargeError,
    _connect_aware_lru_sizing,
    materialize_decision,
)
from databricks.labs.gbx.pyrx._env import open_raster
from databricks.labs.gbx.pyrx.core.virtual_tile import BAND_METADATA_KEY
from databricks.labs.gbx.zarr._tiles import is_zarr_tile  # stdlib + numpy only

_logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Mosaic-mode tile grid helpers
# ---------------------------------------------------------------------------

#: Default tile edge length (pixels) when MosaicOptions.tile_size is None.
_MOSAIC_DEFAULT_TILE_SIZE = 1024


def _tile_grid_windows(
    src_width: int, src_height: int, tile_size: int, overlap_pct: float
):
    """Yield ``(row_idx, col_idx, Window)`` for each tile in the native pixel grid.

    Parameters
    ----------
    src_width, src_height:
        Source raster dimensions in pixels.
    tile_size:
        Tile edge length in pixels (square grid cells).
    overlap_pct:
        Tile-edge overlap as a percentage of tile_size (0 = non-overlapping).
        A positive value expands each tile's read window by
        ``ceil(tile_size * overlap_pct / 100)`` pixels on every side (halo),
        clamped to the source bounds.

    Yields
    ------
    (row_idx, col_idx, rasterio.windows.Window)
        Row-major order (row 0 col 0, row 0 col 1, ...).  The Window is
        pixel-aligned to the source and clamped to [0, src_*) on every edge.
    """
    from rasterio.windows import Window

    n_cols = math.ceil(src_width / tile_size)
    n_rows = math.ceil(src_height / tile_size)
    halo = int(math.ceil(tile_size * overlap_pct / 100.0)) if overlap_pct > 0 else 0

    for r in range(n_rows):
        for c in range(n_cols):
            base_col = c * tile_size
            base_row = r * tile_size
            base_w = min(tile_size, src_width - base_col)
            base_h = min(tile_size, src_height - base_row)

            # Expand with halo (clamped to source bounds on every edge).
            exp_col = max(0, base_col - halo)
            exp_row = max(0, base_row - halo)
            exp_right = min(src_width, base_col + base_w + halo)
            exp_bottom = min(src_height, base_row + base_h + halo)
            exp_w = exp_right - exp_col
            exp_h = exp_bottom - exp_row

            yield r, c, Window(exp_col, exp_row, exp_w, exp_h)


def _source_discriminator(src_path: str) -> str:
    """Return a short, stable, filesystem-safe discriminator for *src_path*.

    Mosaic tiles from every source in a write land in the same flat ``out_dir``.
    Naming them ``tile_<row>_<col>.tif`` with no source component means two source
    rasters in one write (the normal multi-file input, or two partitions sharing
    ``out_dir``) collide on identical tile names — ``cog_skip_if_exists`` skips one
    or the other silently overwrites it, losing pixels and leaving a VRT that
    presents one source as the whole mosaic.

    This discriminator namespaces the tile name
    (``tile_<disc>_<row>_<col>.tif``):

    - **Stable / deterministic** — the same source path always yields the same
      discriminator, so an idempotent re-run (``skip_if_exists``) and any partition
      that reprocesses the same source line up on identical names.
    - **Distinct per source** — different source paths (even the same basename in
      different directories) yield different discriminators via the path hash, so
      distinct sources never collide, even across partitions writing one
      ``out_dir``.
    - **Single alnum token** — contains no ``_``, so ``tile_<disc>_<row>_<col>``
      parses unambiguously (row/col are always the final two ``_``-separated
      tokens).

    The human-readable stem prefix is a convenience for eyeballing the output
    directory; correctness rests on the 8-hex sha1 suffix of the full path.
    """
    digest = hashlib.sha1(src_path.encode("utf-8")).hexdigest()[:8]
    stem = os.path.splitext(os.path.basename(src_path))[0]
    safe = re.sub(r"[^0-9A-Za-z]+", "", stem)[:16]
    return f"{safe}{digest}" if safe else digest


def _tile_name_key(vt) -> str:
    """Return a short, stable content key that tells sibling tiles apart.

    Retile-family tiles carry their parent's ``cellid`` (and often its source
    path), so neither can name a tile on its own: every window of one parent
    would resolve to the same file, and the later writes overwrite (or, with
    ``cogSkipIfExists``, are silently skipped in favor of) the first.

    The key hashes the tile's bytes (a virtual tile has none, so its path
    instead) together with the fields that say which part of the source it is:
    window, clip polygon / CRS, target CRS and the 1-based ``band`` marker. Two
    windows of one parent therefore differ even when their pixels are identical
    (all-NoData windows, duplicated bands).

    A Zarr tile also says which variable and which step of the other dimensions it is
    (``zarr_array``, ``sliceDims``, ``zarr_band_index``): its path is the whole store, so
    the steps and variables that share a window are told apart by those keys. They are
    in the key only when the tile has them, so no other tile's name changes.

    The key is a pure function of the tile, so a re-run writes the same names.
    """
    h = hashlib.sha1()
    if vt.raster is not None:
        h.update(bytes(vt.raster))
    clip = vt.clip_polygon
    md = vt.metadata or {}
    parts = (
        str(vt.path) if vt.raster is None else "",
        str(vt.window),
        bytes(clip).hex() if clip is not None else "",
        str(vt.clip_crs),
        str(vt.crs),
        str(md.get(BAND_METADATA_KEY)),
        *(md[k] for k in ("zarr_array", "sliceDims", "zarr_band_index") if md.get(k)),
    )
    h.update("|".join(parts).encode("utf-8"))
    return h.hexdigest()[:12]


def _nodata_pixels(data, nodata):
    """Boolean array shaped like *data*: True where a value is *nodata* (NaN-aware)."""
    import numpy as np

    if isinstance(nodata, float) and math.isnan(nodata):
        return np.isnan(data)
    return data == nodata


def _cell_gtiff_bytes(profile, dst_data, colorinterp, mask, tags, prune_empty):
    """Intermediate GTiff bytes of a reprojected cell: the pixels, the labels of the source
    (``match_alpha``), the mask band (when there is one) and the tags; ``None`` for ``pruneEmpty``
    when no pixel of it is valid, by the rule of both tiers (``_nodata.valid_mask``).

    The cell is checked as it will be read, from its own bytes, so a cell that is entirely NoData,
    transparent or masked is not converted to a COG, whichever of the three says so.
    """
    from rasterio.io import MemoryFile

    from databricks.labs.gbx.pyrx.core import _nodata
    from databricks.labs.gbx.pyrx.core import compression as _comp

    with _comp.internal_mask_env(mask), MemoryFile() as mf:
        with mf.open(**profile) as dst_ds:
            _comp.match_alpha(dst_ds, colorinterp)
            dst_ds.write(dst_data)
            if mask is not None:
                dst_ds.write_mask(mask)
            dst_ds.update_tags(**tags)
        raw = mf.read()
    if prune_empty:
        with MemoryFile(raw) as mf, open_bytes(mf) as ds:
            if not _nodata.valid_mask(ds).any():
                return None
    return raw


def _cell_own_mask(
    src, src_win, dst_crs, dst_transform, width, height, dst_data, nodata
):
    """The mask band to write with a reprojected cell of *src*, or ``None``.

    A source with its own (per-dataset) mask band (``_nodata.has_own_mask``) has it warped
    to the cell's grid with its pixels (``warp.warped_own_mask``, over *src_win* only).
    GDAL reads the mask band of a raster ahead of its NoData, so where the cell declares
    *nodata* the pixels the cell already fills with it (outside the source, or outside a
    hexagon) are marked invalid in the mask as well.
    """
    from databricks.labs.gbx.pyrx.core import _nodata, warp

    if not _nodata.has_own_mask(src):
        return None
    mask = warp.warped_own_mask(
        src,
        dst_crs=dst_crs,
        transform=dst_transform,
        width=width,
        height=height,
        window=src_win,
    )
    if nodata is not None:
        mask[_nodata_pixels(dst_data, nodata).all(axis=0)] = 0
    return mask


def _mask_masked_source_pixels(src, src_win, src_data, src_nodata) -> None:
    """Set the masked pixels of *src_data* (a window of *src*) to its declared NoData, in place.

    A reprojection averages or copies the pixels it is given, so a pixel the source's own
    mask hides must not reach it as data; a warp ignores a mask band once a NoData is set,
    and with a NoData the masked pixels take it. Does nothing for a source without an own
    mask or without a declared NoData.
    """
    from databricks.labs.gbx.pyrx.core import _nodata

    if (
        src_nodata is not None
        and _nodata.has_own_mask(src)
        and not _nodata.has_alpha(src)  # an alpha band marks its own transparent pixels
    ):
        src_data[:, src.read_masks(1, window=src_win) == 0] = src_nodata


def _average_reproject(
    src, src_win, src_data, src_nodata, dst_data, dst_transform, dst_crs
):
    """Reproject *src_data* (a window of *src*) onto *dst_data* with average resampling, in place.

    A source with its own mask band and no declared NoData cannot hand the masked pixels to
    the warp as NoData, and a plain average would mix their values into the valid pixels beside
    them. Its output pixel is then the average of the valid source pixels only (the average
    of ``value * valid`` over the average of ``valid``), as GDAL weights a source by an
    alpha band. A pixel that source pixels reach but no valid one keeps the plain average, i.e.
    the values the mask hides.

    Returns ``None``, or for the masked path the ``(rows, cols)`` bool array of those pixels: the
    cell's mask band must hide them too, since its nearest-neighbour warp can call one valid
    where the average found no valid pixel.

    Memory on the masked path, per pixel of the SOURCE window: the validity as one byte (``bool``), the
    ones of the coverage warp as one byte, and the masked band as one more copy at the source dtype
    (``np.where``, so a NaN under the mask is zero, not NaN * 0). The weights, sums and coverage are
    float64 but cell-sized.
    """
    import numpy as np
    from rasterio.warp import Resampling, reproject

    from databricks.labs.gbx.pyrx.core import _nodata

    warp = dict(
        src_transform=src.window_transform(src_win),
        src_crs=src.crs,
        dst_transform=dst_transform,
        dst_crs=dst_crs,
        resampling=Resampling.average,
    )
    reproject(
        source=src_data,
        destination=dst_data,
        src_nodata=src_nodata,
        dst_nodata=src_nodata,
        **warp,
    )
    if not (
        src_nodata is None and _nodata.has_own_mask(src) and not _nodata.has_alpha(src)
    ):
        return None
    valid = src.read_masks(1, window=src_win) != 0
    share = np.zeros(dst_data.shape[1:], dtype="float64")
    reproject(source=valid.view("uint8"), destination=share, **warp)
    reached = share > 0
    covered = np.zeros(share.shape, dtype="float64")
    reproject(source=np.ones(valid.shape, dtype="uint8"), destination=covered, **warp)
    dtype = dst_data.dtype
    for band in range(dst_data.shape[0]):
        total = np.zeros(share.shape, dtype="float64")
        reproject(
            source=np.where(valid, src_data[band], 0).astype(
                src_data.dtype, copy=False
            ),
            destination=total,
            **warp,
        )
        mean = total[reached] / share[reached]
        if np.issubdtype(dtype, np.integer):
            info = np.iinfo(dtype)
            mean = np.clip(np.rint(mean), info.min, info.max)
        dst_data[band][reached] = mean.astype(dtype)
    return (covered > 0) & ~reached


# ---------------------------------------------------------------------------
# Mosaic-mode option model
# ---------------------------------------------------------------------------

_DGGS_SYSTEMS = frozenset({"quadbin", "bng", "h3"})
_VALID_GRID_SYSTEMS = frozenset({"none"}) | _DGGS_SYSTEMS
_VALID_MERGE_STRATEGIES = frozenset({"none", "min", "max", "avg", "first", "last"})
_VALID_VRT_PATHS = frozenset({"relative", "absolute"})

# ---------------------------------------------------------------------------
# VRT mosaic index builder (pure Python + rasterio — no osgeo dependency)
# ---------------------------------------------------------------------------

#: Mapping from rasterio dtype string to GDAL VRT dataType attribute name.
_RASTERIO_TO_GDAL_DTYPE: Dict[str, str] = {
    "uint8": "Byte",
    "int8": "Int8",
    "uint16": "UInt16",
    "int16": "Int16",
    "uint32": "UInt32",
    "int32": "Int32",
    "float32": "Float32",
    "float64": "Float64",
    "complex64": "CFloat32",
    "complex128": "CFloat64",
}


#: GDAL's names of the colour interpretations a VRT band carries (the rule of which band carries
#: which label is ``_nodata.carried_labels``).
_VRT_COLOR_INTERP = {
    "gray": "Gray",
    "undefined": "Undefined",
    "red": "Red",
    "green": "Green",
    "blue": "Blue",
    "alpha": "Alpha",
}


def _vrt_color_interp(colorinterp, index: int):
    """GDAL name of the colour interpretation of band *index* (0-based) of a mosaic of tiles
    labelled *colorinterp*, or ``None`` to leave the VRT band's to GDAL: the label the copy rule
    (``_nodata.carried_labels``) gives the band."""
    from databricks.labs.gbx.pyrx.core import _nodata

    label = _nodata.carried_labels(colorinterp, all_labels=True)[index]
    return None if label is None else _VRT_COLOR_INTERP.get(label.name)


def _tile_meta(path: str, overviews: bool = False) -> dict:
    """The header facts of one mosaic member that ``_build_mosaic_vrt`` reads (no pixel is read). ``overviews``: also
    the overview factors of band 1 (``"overviews"``), for a mosaic that lists the levels every member has.
    """
    from databricks.labs.gbx.pyrx.core import _nodata

    with open_raster(
        path
    ) as ds:  # the folder's sidecar look-up chosen per file (pyrx._env.readdir_mode)
        meta = {
            "path": path,
            "width": ds.width,
            "height": ds.height,
            "transform": ds.transform,
            "crs": ds.crs,
            "dtypes": ds.dtypes,  # tuple, one per band
            "count": ds.count,
            "nodatavals": ds.nodatavals,  # tuple, one per band (None where unset)
            "colorinterp": list(ds.colorinterp),
            "own_mask": _nodata.has_own_mask(ds),
            "alpha": _nodata.has_alpha(ds),
        }
        if overviews:
            meta["overviews"] = tuple(ds.overviews(1))
        return meta


def _common_overviews(metas: List[dict]) -> Tuple[int, ...]:
    """The overview factors every member has, ascending; ``()`` when one member has none of the others'.

    A VRT of two or more sources shows GDAL no overview unless it lists the levels (``<OverviewList>``). A level read
    downsamples each member, and a member decodes at its own overview of that factor, or at full resolution where it
    has none. So only the factors every member has are listed: the finest common ones.
    """
    common = set(metas[0].get("overviews") or ())
    for m in metas[1:]:
        if not common:
            break
        common &= set(m.get("overviews") or ())
    return tuple(sorted(common))


def _bands_taken(bands, metas, ref) -> List[int]:
    """The 1-based source bands a mosaic takes: *bands* as ints, or every band of the first tile. A ValueError with a Fix for
    bands that are not numbers from 1, or that name a band a tile does not have."""
    if bands is None:
        return list(range(1, ref["count"] + 1))
    taken = [int(b) for b in bands]
    if not taken or min(taken) < 1:
        raise ValueError(
            f"_build_mosaic_vrt: bands {list(bands)!r} is not a list of source band numbers from 1. "
            "Fix: pass bands such as [1, 2, 3]"
        )
    few = [m for m in metas if m["count"] < max(taken)]
    if few:
        counts = "; ".join(f"{os.path.basename(m['path'])}: {m['count']}" for m in few)
        raise ValueError(
            f"_build_mosaic_vrt: bands {taken} name band {max(taken)}, and these tiles have fewer bands: "
            f"{counts}. Fix: take only bands every tile has"
        )
    return taken


def _build_mosaic_vrt(
    tile_paths: List[str],
    out_dir: str,
    vrt_paths: str = "relative",
    carry_mask: bool = True,
    windows: Optional[List[Optional[Tuple[int, int, int, int]]]] = None,
    metas: Optional[List[dict]] = None,
    nodata: Optional[float] = None,
    refs: Optional[List[Optional[str]]] = None,
    overview_factors: Sequence[int] = (),
    bands: Optional[Sequence[int]] = None,
) -> str:
    """Build a GDAL VRT mosaic index at ``<out_dir>/mosaic.vrt``.

    Pure Python + rasterio — no ``osgeo`` / native GDAL Python bindings
    required (light-tier / Serverless safe).

    Algorithm
    ---------
    1. Open each tile to read its affine transform, width, height, CRS, band
       count, dtype, and nodata value.
    2. Compute the mosaic bounding box as the union of all tile extents.
    3. Derive the mosaic ``rasterXSize`` / ``rasterYSize`` and
       ``GeoTransform``.
    4. For each band, emit one ``<SimpleSource>`` per tile.  The
       ``<DstRect>`` offset is computed from the tile's spatial position
       relative to the mosaic origin.
    5. ``vrt_paths="relative"`` (default) writes bare filenames and sets
       ``relativeToVRT="1"`` so the VRT is portable.
       ``vrt_paths="absolute"`` writes full paths with ``relativeToVRT="0"``.

    6. Each band carries the colour interpretation of the first tile (the alpha band
       only where the tile's alpha rule names it, ``_nodata.alpha_index``), so a mosaic
       of RGBA tiles has its alpha band and a 4th data band stays data.
    7. When a tile has its own (per-dataset) mask band the mosaic gets a mask band: the
       union of the tiles' masks (``mask,1`` of each tile), a pixel no tile covers being
       invalid. GDAL reads that mask ahead of the NoData, as it does for any raster.
       A tile with a mask band of its own, or an alpha band, has one mask for all its bands.
       A tile WITHOUT one has a mask per band (its NoData), and is valid at a pixel where ANY
       band is (the rule of ``_nodata.valid_mask``), so each of its bands is a source of the
       mosaic's mask band: a pixel is invalid only where every band of every tile that covers
       it is NoData. Masked and unmasked tiles do mix: the writer's commit step builds one
       index over the cells of every source it was given.

    Assumptions (valid for Phase A native-pixel tiling):
    - All tiles share the same CRS, pixel size, band count, and dtype.
    - The source uses a north-up affine transform (no rotation).

    Parameters
    ----------
    tile_paths:
        Absolute paths to the mini-COG tiles to include in the VRT.
    out_dir:
        Directory where ``mosaic.vrt`` will be written (same directory as
        the tiles, so relative paths are bare filenames).
    vrt_paths:
        ``"relative"`` (default) or ``"absolute"``.
    carry_mask:
        ``True`` (default): when a tile has its own mask band the mosaic gets the union of the tiles'
        masks as its mask band. ``False``: tiles with a mask band are still composited by it
        (``UseMaskBand``) but the mosaic has none.
    windows:
        One entry per tile: ``None`` for the whole file, else the ``(col_off, row_off, width, height)``
        window of it the mosaic takes (the source rectangle of its ``ComplexSource``; nothing is read
        or copied to cut it). ``None`` (default): every tile whole.
    metas:
        The :func:`_tile_meta` of each tile, when the caller has read them already (``mint_vrt`` reads each
        header once, to decide whether a source needs a warp). ``None`` (default): read them here.
    nodata:
        The NoData of every band of the mosaic, where the first tile's own is not the one it should have
        (a mosaic of warped members fills outside them with it). Each tile still skips its OWN NoData when
        compositing. The alpha band keeps its own. ``None`` (default): the first tile's, per band.
    refs:
        One entry per tile: ``None`` for the tile's path as *vrt_paths* writes it, else the text to write
        for it, a path relative to the folder of the VRT (``relativeToVRT="1"``). ``None`` (default): every
        tile as *vrt_paths* says.
    overview_factors:
        Overview factors every tile has (``2 4 8``). Non-empty: the VRT lists them in ``<OverviewList>``, so GDAL
        reports them as the mosaic's overviews and reads a level from each tile's own overview at that factor. GDAL
        exposes no overview of a VRT of two or more sources otherwise. ``()`` (default): no list, the VRT as before.
    bands:
        The 1-based source bands the mosaic takes, in the order it gives them (``[1, 2, 3]`` for the red, green and blue of
        a four-band scene). Each is a band of the mosaic, with the data type, NoData and colour interpretation of that
        source band, and every tile must have them. A mosaic mask band is judged over the bands taken. ``None`` (default):
        every band of the first tile, as before.

    Returns
    -------
    str
        Absolute path to the written ``mosaic.vrt``.
    """
    import copy
    import xml.etree.ElementTree as ET

    from rasterio import Affine

    from databricks.labs.gbx.pyrx.core import _nodata

    vrt_out = os.path.join(out_dir, "mosaic.vrt")

    # ── Step 1: collect tile metadata ─────────────────────────────────────
    if metas is None:
        metas = [_tile_meta(path) for path in tile_paths]

    if not metas:
        _logger.warning("_build_mosaic_vrt: no tile paths supplied; VRT not written.")
        return vrt_out

    # A window of a file: the tile is that part of it (its own origin and size) and its source rectangle starts
    # at the window; the rest of the metadata is the file's.
    for meta, win in zip(metas, windows or [None] * len(metas)):
        meta["src_off"] = (0, 0)
        if win is not None:
            col_off, row_off, win_w, win_h = (int(v) for v in win)
            t = meta[
                "transform"
            ]  # the origin moves by the window's offset (spelled out: Affine's operators differ by version)
            meta["transform"] = Affine(
                t.a,
                t.b,
                t.c + col_off * t.a + row_off * t.b,
                t.d,
                t.e,
                t.f + col_off * t.d + row_off * t.e,
            )
            meta["width"], meta["height"] = win_w, win_h
            meta["src_off"] = (col_off, row_off)

    # ── Step 2: compute mosaic envelope ───────────────────────────────────
    # Use the first tile as the reference for CRS / pixel size.
    ref = metas[0]
    # The mosaic has the first tile's bands and each tile is a source of every one of them, so a
    # tile with fewer has no band to give: name the counts rather than fail on a band index
    # below. A tile with more is allowed: its extra bands still feed the mask band of the mosaic
    # (a tile without a mask band of its own is valid where any of its bands is).
    taken = _bands_taken(bands, metas, ref)
    short = [m for m in metas if bands is None and m["count"] < ref["count"]]
    if short:
        counts = "; ".join(
            f"{os.path.basename(m['path'])}: {m['count']}" for m in short
        )
        raise ValueError(
            f"_build_mosaic_vrt: the mosaic has the {ref['count']} bands of "
            f"{os.path.basename(ref['path'])}, the first tile, and these tiles have fewer: "
            f"{counts}. Fix: mosaic tiles with the same number of bands (select the same "
            "bands from each source before mosaicking)"
        )
    pixel_x = ref["transform"].a  # positive (east)
    pixel_y = ref["transform"].e  # negative (north-up)
    crs = ref["crs"]
    dtypes = ref["dtypes"]
    nodatavals = ref["nodatavals"]
    alpha_band = _nodata.alpha_index(ref["colorinterp"])  # keeps its own NoData

    def member_ref(idx: int, meta: dict) -> Tuple[str, str]:
        """(text, relativeToVRT) of the path of member *idx*."""
        if refs is not None and refs[idx] is not None:
            return refs[idx], "1"
        if vrt_paths == "relative":
            return os.path.basename(meta["path"]), "1"
        return meta["path"], "0"

    mosaic_left = min(m["transform"].c for m in metas)
    mosaic_top = max(m["transform"].f for m in metas)
    mosaic_right = max(m["transform"].c + m["width"] * pixel_x for m in metas)
    mosaic_bottom = min(m["transform"].f + m["height"] * pixel_y for m in metas)

    mosaic_width = int(round((mosaic_right - mosaic_left) / pixel_x))
    mosaic_height = int(round((mosaic_top - mosaic_bottom) / abs(pixel_y)))

    # ── Step 3: build VRT XML tree ─────────────────────────────────────────
    root = ET.Element(
        "VRTDataset",
        {
            "rasterXSize": str(mosaic_width),
            "rasterYSize": str(mosaic_height),
        },
    )

    # SRS (WKT)
    srs_el = ET.SubElement(root, "SRS")
    from databricks.labs.gbx.core.crs import crs_to_exact_canonical

    srs_el.text = crs_to_exact_canonical(crs) if crs else ""

    # GeoTransform: x_origin, pixel_x, rot_x, y_origin, rot_y, pixel_y
    gt_text = (
        f" {mosaic_left:.15g},"
        f"  {pixel_x:.15g},"
        f"  0,"
        f"  {mosaic_top:.15g},"
        f"  0,"
        f"  {pixel_y:.15g}"
    )
    ET.SubElement(root, "GeoTransform").text = gt_text

    # ── Step 4: per-band VRTRasterBand with one SimpleSource per tile ──────
    for out_idx, band_idx in enumerate(
        taken, 1
    ):  # the mosaic's band out_idx is source band band_idx
        dtype_name = _RASTERIO_TO_GDAL_DTYPE.get(str(dtypes[band_idx - 1]), "Float32")
        band_el = ET.SubElement(
            root, "VRTRasterBand", {"dataType": dtype_name, "band": str(out_idx)}
        )
        # Per-band NoData: rasterio's ``nodatavals`` is a tuple with one entry
        # per band (None where unset), so differing per-band nodata is honored.
        # Behavior-identical to the old single ``nodata`` for the common uniform
        # case. (rasterio's high-level API cannot WRITE differing per-band nodata
        # without osgeo, which the light tier forbids, so only uniform nodata is
        # unit-tested.)
        band_nodata = (
            nodatavals[band_idx - 1]
            if nodata is None or band_idx - 1 == alpha_band
            else nodata
        )
        if band_nodata is not None:
            ET.SubElement(band_el, "NoDataValue").text = repr(float(band_nodata))
        # Colour interpretation: GDAL labels band 4 of a 4-band uint8 raster alpha when it
        # creates one, and a VRT band with none loses the tile's alpha band.
        label = _vrt_color_interp(ref["colorinterp"], band_idx - 1)
        if label is not None:
            ET.SubElement(band_el, "ColorInterp").text = label

        for idx, meta in enumerate(metas):
            t = meta["transform"]
            tile_w = meta["width"]
            tile_h = meta["height"]

            # Pixel offset of this tile within the mosaic coordinate frame.
            dst_x = int(round((t.c - mosaic_left) / pixel_x))
            dst_y = int(round((mosaic_top - t.f) / abs(pixel_y)))

            fn_text, rel_attr = member_ref(idx, meta)

            # ComplexSource (not SimpleSource): with a <NODATA> child GDAL SKIPS
            # source pixels equal to nodata when compositing. Hex mini-COGs are
            # bbox tiles whose corners (outside the hexagon) are nodata and whose
            # bboxes OVERLAP neighbours; SimpleSource copies those nodata corners
            # over a neighbour's real data → interior holes/seams. ComplexSource
            # makes nodata transparent so the neighbour's data shows through.
            src_el = ET.SubElement(band_el, "ComplexSource")
            fn_el = ET.SubElement(src_el, "SourceFilename", {"relativeToVRT": rel_attr})
            fn_el.text = fn_text
            ET.SubElement(src_el, "SourceBand").text = str(band_idx)
            ET.SubElement(
                src_el,
                "SrcRect",
                {
                    "xOff": str(meta["src_off"][0]),
                    "yOff": str(meta["src_off"][1]),
                    "xSize": str(tile_w),
                    "ySize": str(tile_h),
                },
            )
            ET.SubElement(
                src_el,
                "DstRect",
                {
                    "xOff": str(dst_x),
                    "yOff": str(dst_y),
                    "xSize": str(tile_w),
                    "ySize": str(tile_h),
                },
            )
            # Skip this tile's nodata pixels when compositing (transparent overlap): the tile's
            # OWN NoData, as the in-RAM merge reads each source by its own, not that of the
            # first tile (a tile with none would otherwise paint its fill over its neighbour,
            # and a valid pixel equal to the first tile's NoData would be skipped).
            tile_nodata = meta["nodatavals"][band_idx - 1]
            if tile_nodata is not None:
                ET.SubElement(src_el, "NODATA").text = repr(float(tile_nodata))
            # A tile with its own mask band is composited by it: its masked pixels (the
            # corners of an h3 cell's bounding box, for a cell of an alpha source, which
            # declares no NoData) do not overwrite a neighbour's pixels.
            if meta["own_mask"]:
                ET.SubElement(src_el, "UseMaskBand").text = "true"

    # ── Step 4b: the union of the tiles' own masks, when any tile has one ──
    if carry_mask and any(m["own_mask"] for m in metas):
        mask_el = ET.SubElement(root, "MaskBand")
        mask_band = ET.SubElement(mask_el, "VRTRasterBand", {"dataType": "Byte"})
        for idx, meta in enumerate(metas):
            t = meta["transform"]
            src_el = ET.SubElement(mask_band, "ComplexSource")
            fn_text, rel_attr = member_ref(idx, meta)
            ET.SubElement(
                src_el, "SourceFilename", {"relativeToVRT": rel_attr}
            ).text = fn_text
            ET.SubElement(src_el, "SourceBand").text = f"mask,{taken[0]}"
            rect = {
                "xOff": str(meta["src_off"][0]),
                "yOff": str(meta["src_off"][1]),
                "xSize": str(meta["width"]),
                "ySize": str(meta["height"]),
            }
            ET.SubElement(src_el, "SrcRect", rect)
            ET.SubElement(
                src_el,
                "DstRect",
                {
                    **rect,
                    "xOff": str(int(round((t.c - mosaic_left) / pixel_x))),
                    "yOff": str(int(round((mosaic_top - t.f) / abs(pixel_y)))),
                },
            )
            # an invalid pixel of one tile does not hide a valid pixel of another
            ET.SubElement(src_el, "NODATA").text = "0"
            # a tile with a mask band per band: each of its other bands can make a pixel valid
            if not (meta["own_mask"] or meta["alpha"]):
                others = (
                    range(2, meta["count"] + 1)
                    if bands is None
                    else dict.fromkeys(b for b in taken if b != taken[0])
                )
                for band in others:
                    more = copy.deepcopy(src_el)
                    more.find("SourceBand").text = f"mask,{band}"
                    mask_band.append(more)

    # ── Step 4c: the overview levels every tile has ────────────────────────
    if overview_factors:
        # nearest: each level is read from the tiles' own overviews at that factor, so it only fills the part of a
        # pixel by which a tile's overview size and its share of the level differ (1252 vs 1251.5) without blending
        ET.SubElement(root, "OverviewList", {"resampling": "nearest"}).text = " ".join(
            str(int(f)) for f in overview_factors
        )

    # ── Step 5: write XML to disk ──────────────────────────────────────────
    tree = ET.ElementTree(root)
    with open(vrt_out, "wb") as fh:
        tree.write(fh, xml_declaration=True, encoding="utf-8")

    _logger.debug("_build_mosaic_vrt: wrote %s (%d members)", vrt_out, len(metas))
    return vrt_out


@dataclass
class MosaicOptions:
    """Validated options for cog_gbx mosaic mode (native mini-COG + VRT tiling).

    Constructed only by :func:`parse_mosaic_options`; never instantiated directly.
    ``None`` returned by that function means single-COG mode (unchanged behaviour).

    Attributes
    ----------
    grid_system:
        ``"none"`` = native pixel-tiling (Phase A).  DGGS systems (``quadbin``,
        ``bng``, ``h3``) are reserved for later phases and are rejected by the
        parser until that support lands.
    tile_size:
        Tile edge length in pixels (native tiling only).  ``None`` = use writer
        default.
    overlap_percent:
        Tile-edge overlap as a percentage of tile_size (native tiling only).
    merge_strategy:
        Pixel-merge rule for overlapping tiles.  ``"none"`` = last-write wins.
    prune_empty:
        When ``True`` (default) skip writing tiles that contain only NoData.
    write_vrt:
        When ``True`` (default) emit a ``.vrt`` mosaic index alongside the tiles.
    vrt_paths:
        Controls tile paths embedded inside the VRT: ``"relative"`` (default) or
        ``"absolute"``.
    grid_min_resolution / grid_max_resolution / grid_step_resolution:
        DGGS-only resolution range options.  Must be ``None`` when
        ``grid_system="none"``.
    """

    grid_system: str = "none"
    tile_size: Optional[int] = None
    overlap_percent: float = 0.0
    merge_strategy: str = "none"
    prune_empty: bool = True
    write_vrt: bool = True
    vrt_paths: str = "relative"
    grid_resolution: Optional[int] = None
    grid_min_resolution: Optional[int] = None
    grid_max_resolution: Optional[int] = None
    grid_step_resolution: Optional[int] = None


def _parse_bool(value, default: bool) -> bool:
    """Coerce *value* (string or bool) to bool.  Strings ``'false'/'0'/'no'`` are
    ``False``; anything else truthy is ``True``.  ``None`` returns *default*."""
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    return str(value).lower() not in ("false", "0", "no", "")


def _parse_grid_resolution(grid_system: str, opts: Dict[str, object]) -> Optional[int]:
    """Parse and validate ``gridResolution`` from *opts*.

    - Required for ``gridSystem='bng'``, ``'quadbin'``, or ``'h3'``; raises if absent.
    - Must be absent for ``gridSystem='none'``; raises if present.
    - For bng: accepts an integer index (±1..±6) or a string key (e.g. ``'1km'``);
      rejects metres-as-int (e.g. 1000) via ``pygx._bng.get_resolution``.
    """
    grid_res_raw = opts.get("gridResolution")
    if grid_system == "bng":
        if grid_res_raw is None:
            raise ValueError(
                "gridResolution is required when gridSystem='bng'; "
                "supply an integer resolution index (1–6) or a string key "
                "(e.g. '1km', '100m')."
            )
        from databricks.labs.gbx.pygx._bng import get_resolution

        # Spark options arrive as strings; try int conversion first so "3" → 3.
        # Non-numeric strings (e.g. "1km") stay as-is for the key lookup.
        try:
            _res: Any = int(grid_res_raw)
        except (ValueError, TypeError):
            _res = grid_res_raw
        return get_resolution(_res)
    if grid_system in ("quadbin", "h3"):
        if grid_res_raw is None:
            raise ValueError(
                f"gridResolution is required when gridSystem={grid_system!r}; "
                "supply an integer resolution level."
            )
        return int(grid_res_raw)
    if grid_res_raw is not None:
        raise ValueError(
            "gridResolution is only valid with a DGGS gridSystem "
            f"(quadbin, bng, h3); got gridSystem={grid_system!r}"
        )
    return None


def _check_quadbin_incompatible_opts(
    grid_system: str,
    opts: Dict[str, object],
    grid_min: Optional[int],
    grid_max: Optional[int],
    grid_step: Optional[int],
) -> None:
    """Raise ``ValueError`` for options that are not yet supported with quadbin."""
    if grid_system != "quadbin":
        return
    if opts.get("downsampleFactor") is not None:
        raise ValueError(
            "downsampleFactor is not supported with gridSystem='quadbin'; "
            "quadbin mosaic uses cell-based resolution, not pixel downsampling."
        )
    for _name, _val in (
        ("gridMinResolution", grid_min),
        ("gridMaxResolution", grid_max),
        ("gridStepResolution", grid_step),
    ):
        if _val is not None:
            raise ValueError(
                f"{_name}: DGGS resolution pyramid not yet implemented "
                f"(deferred to a follow-on release)."
            )


def _check_h3_incompatible_opts(
    grid_system: str,
    grid_min: Optional[int],
    grid_max: Optional[int],
    grid_step: Optional[int],
) -> None:
    """Raise ValueError for options that are not supported with h3.

    Unlike quadbin, h3 ALLOWS downsampleFactor (documented in spec).
    Only the resolution pyramid options are deferred.
    """
    if grid_system != "h3":
        return
    for _name, _val in (
        ("gridMinResolution", grid_min),
        ("gridMaxResolution", grid_max),
        ("gridStepResolution", grid_step),
    ):
        if _val is not None:
            raise ValueError(
                f"{_name}: DGGS resolution pyramid not yet implemented "
                f"(deferred to a follow-on release)."
            )


def _check_bng_incompatible_opts(
    grid_system: str,
    opts: Dict[str, object],
    grid_min: Optional[int],
    grid_max: Optional[int],
    grid_step: Optional[int],
) -> None:
    """Raise ``ValueError`` for options that are not supported with bng.

    BNG is cell-based (like quadbin), so downsampleFactor is not applicable.
    BNG resolution pyramids are deferred to a follow-on release.
    """
    if grid_system != "bng":
        return
    if opts.get("downsampleFactor") is not None:
        raise ValueError(
            "downsampleFactor is not supported with gridSystem='bng'; "
            "bng mosaic uses cell-based resolution, not pixel downsampling."
        )
    for _name, _val in (
        ("gridMinResolution", grid_min),
        ("gridMaxResolution", grid_max),
        ("gridStepResolution", grid_step),
    ):
        if _val is not None:
            raise ValueError(
                f"{_name}: DGGS resolution pyramid not yet implemented "
                f"(deferred to a follow-on release)."
            )


def parse_mosaic_options(opts: Dict[str, object]) -> Optional[MosaicOptions]:
    """Parse and validate mosaic-mode options from a raw options mapping.

    *opts* is typically the ``self.options`` dict from a Spark DataSource V2
    ``DataSource.writer()`` call (all values are strings), but the function also
    accepts Python-typed values for direct unit-test use.

    Returns
    -------
    ``None``
        When mosaic mode is NOT triggered (neither ``vrtMosaic`` nor ``gridSystem``
        is present in *opts*, or ``vrtMosaic`` is explicitly false).
    :class:`MosaicOptions`
        A fully-validated mosaic configuration.

    Raises
    ------
    ValueError
        When a supplied option combination is invalid or unsupported in this
        release (e.g. a DGGS grid system, contradictory ``driverMode``, or a
        native-only option combined with a DGGS system).
    """
    mosaic_raw = opts.get("vrtMosaic")
    grid_system_raw = opts.get("gridSystem")

    # ── mosaic-mode trigger ──────────────────────────────────────────────────
    # Triggered when `vrtMosaic` is truthy OR `gridSystem` is explicitly supplied.
    if mosaic_raw is None and grid_system_raw is None:
        return None  # single-COG mode — existing path unchanged

    # Explicit opt-out: vrtMosaic=false with no gridSystem.
    if grid_system_raw is None and not _parse_bool(mosaic_raw, True):
        return None

    # ── gridSystem ───────────────────────────────────────────────────────────
    grid_system = (
        str(grid_system_raw).lower() if grid_system_raw is not None else "none"
    )
    if grid_system not in _VALID_GRID_SYSTEMS:
        raise ValueError(
            f"gridSystem={grid_system!r} is not a recognised value; "
            f"must be one of {sorted(_VALID_GRID_SYSTEMS)}"
        )

    is_dggs = grid_system in _DGGS_SYSTEMS

    # ── gridResolution (required for quadbin; invalid for 'none') ────────────
    grid_resolution: Optional[int] = _parse_grid_resolution(grid_system, opts)

    # ── driverMode contradiction ─────────────────────────────────────────────
    # driverMode produces a single driver-side COG; mosaic mode produces many
    # per-tile mini-COGs on executors.  The two are mutually exclusive.
    driver_mode_raw = opts.get("driverMode")
    if driver_mode_raw is not None:
        if _parse_bool(driver_mode_raw, False):
            raise ValueError(
                "driverMode=True and mosaic mode are contradictory: driverMode "
                "produces a single driver-side COG while mosaic mode produces "
                "per-tile mini-COGs on executors. "
                "Use one or the other, not both."
            )

    # ── tileSize (native only) ────────────────────────────────────────────────
    tile_size_raw = opts.get("tileSize")
    tile_size: Optional[int] = int(tile_size_raw) if tile_size_raw is not None else None
    if is_dggs and tile_size is not None:
        raise ValueError(
            f"tileSize is only valid with gridSystem='none' (native tiling); "
            f"got gridSystem={grid_system!r}"
        )

    # ── overlapPercent (native only) ──────────────────────────────────────────
    overlap_raw = opts.get("overlapPercent")
    overlap_percent: float = float(overlap_raw) if overlap_raw is not None else 0.0
    if is_dggs and overlap_raw is not None:
        raise ValueError(
            f"overlapPercent is only valid with gridSystem='none' (native tiling); "
            f"got gridSystem={grid_system!r}"
        )

    # ── mergeStrategy ─────────────────────────────────────────────────────────
    merge_raw = opts.get("mergeStrategy", "none")
    merge_strategy = str(merge_raw).lower()
    if merge_strategy not in _VALID_MERGE_STRATEGIES:
        raise ValueError(
            f"mergeStrategy={merge_raw!r} is not recognised; "
            f"must be one of {sorted(_VALID_MERGE_STRATEGIES)}"
        )

    # ── pruneEmpty / writeVrt / vrtPaths ──────────────────────────────────────
    prune_empty = _parse_bool(opts.get("pruneEmpty"), True)
    write_vrt = _parse_bool(opts.get("writeVrt"), True)

    vrt_paths_raw = opts.get("vrtPaths", "relative")
    vrt_paths = str(vrt_paths_raw).lower()
    if vrt_paths not in _VALID_VRT_PATHS:
        raise ValueError(f"vrtPaths={vrt_paths_raw!r} must be 'relative' or 'absolute'")

    # ── DGGS-only resolution options ──────────────────────────────────────────
    grid_min_raw = opts.get("gridMinResolution")
    grid_max_raw = opts.get("gridMaxResolution")
    grid_step_raw = opts.get("gridStepResolution")

    grid_min: Optional[int] = int(grid_min_raw) if grid_min_raw is not None else None
    grid_max: Optional[int] = int(grid_max_raw) if grid_max_raw is not None else None
    grid_step: Optional[int] = int(grid_step_raw) if grid_step_raw is not None else None

    if not is_dggs:
        if grid_min is not None:
            raise ValueError(
                f"gridMinResolution is only valid with a DGGS gridSystem "
                f"(quadbin, bng, h3); got gridSystem={grid_system!r}"
            )
        if grid_max is not None:
            raise ValueError(
                f"gridMaxResolution is only valid with a DGGS gridSystem "
                f"(quadbin, bng, h3); got gridSystem={grid_system!r}"
            )
        if grid_step is not None:
            raise ValueError(
                f"gridStepResolution is only valid with a DGGS gridSystem "
                f"(quadbin, bng, h3); got gridSystem={grid_system!r}"
            )

    # Resolution pyramid + downsampleFactor are deferred for quadbin/bng.
    _check_quadbin_incompatible_opts(grid_system, opts, grid_min, grid_max, grid_step)
    _check_h3_incompatible_opts(grid_system, grid_min, grid_max, grid_step)
    _check_bng_incompatible_opts(grid_system, opts, grid_min, grid_max, grid_step)

    return MosaicOptions(
        grid_system=grid_system,
        tile_size=tile_size,
        overlap_percent=overlap_percent,
        merge_strategy=merge_strategy,
        prune_empty=prune_empty,
        write_vrt=write_vrt,
        vrt_paths=vrt_paths,
        grid_resolution=grid_resolution,
        grid_min_resolution=grid_min,
        grid_max_resolution=grid_max,
        grid_step_resolution=grid_step,
    )


@dataclass
class CogCommitMessage(WriterCommitMessage):
    paths: List[str]
    # Source paths deferred to driver-side conversion (auto-routed by size gate).
    # These are NOT output paths — never remove them on abort().
    pending_paths: List[str] = field(default_factory=list)


def _is_v2_envelope(schema: StructType) -> bool:
    """True when *schema* is a (source, tile) envelope whose ``tile`` is a struct.

    Accepts either the v1 tile struct (``cellid, raster, metadata``) or the v2
    virtual struct (8 fields). ``_to_virtual_tile`` normalizes both, so the
    writer only needs to know it is receiving a tile envelope (not a top-level
    ``path`` column).
    """
    names = [f.name for f in schema.fields]
    if names != ["source", "tile"]:
        return False
    return isinstance(schema["tile"].dataType, StructType)


def assert_path_schema(schema: StructType) -> None:
    """cog_gbx writer accepts EITHER a top-level 'path' column (file_gbx output)
    OR a (source, tile) v1/v2 envelope (a virtual-tile DataFrame)."""
    names = [f.name for f in schema.fields]
    if "path" in names:
        return
    if _is_v2_envelope(schema):
        return
    raise ValueError(
        "cog_gbx writer requires a top-level 'path' column (file_gbx output) "
        f"or a (source, tile) tile envelope; got {names}"
    )


class CogGbxWriter(DataSourceWriter):
    def __init__(
        self,
        path,
        schema,
        overwrite,
        cog_blocksize=512,
        cog_overview_resampling="AVERAGE",
        # Unified compression surface.
        # ``compress`` = "auto" | "zstd" | "deflate" | "lzw" | "none".
        # Deprecated: ``cog_compression`` is the old option; maps to ``compress``.
        # When compress == "auto", resolves to "ZSTD" (the spec ZSTD baseline).
        # If BOTH are given, compress wins.
        compress="auto",
        compress_level=None,
        predictor=None,
        cog_compression=None,
        name_col=None,
        ext="tif",
        cog_subdataset=None,
        cog_skip_if_exists=True,
        driver_mode=False,
        driver_mode_verbose=True,
        cog_bigtiff="YES",
        # Mosaic mode (Phase A: native mini-COG + VRT).  ``None`` = single-COG
        # mode (default, unchanged behaviour).  Set by CogGbxDataSource.writer()
        # after calling parse_mosaic_options(); the mosaic write path reads self.mosaic_opts.
        mosaic_opts: Optional[MosaicOptions] = None,
    ):
        assert_path_schema(schema)
        self.tile_envelope = _is_v2_envelope(schema)
        self.out_dir = _listing.to_local_path(path)
        self.overwrite = overwrite
        self.cog_blocksize = int(cog_blocksize)
        self.cog_overview_resampling = cog_overview_resampling
        # Resolve compress: explicit compress wins over deprecated cog_compression.
        if compress == "auto" and cog_compression is not None:
            self.compress = cog_compression.lower()
        else:
            self.compress = compress
        self.compress_level = compress_level
        self.predictor = predictor
        self.name_col = name_col
        self.ext = ext
        self.cog_subdataset = cog_subdataset
        self.cog_skip_if_exists = cog_skip_if_exists
        self.driver_mode = driver_mode
        self.driver_mode_verbose = driver_mode_verbose
        self.cog_bigtiff = cog_bigtiff
        # Mosaic mode: None = single-COG (unchanged); read by the mosaic write path.
        self.mosaic_opts = mosaic_opts
        # Driver-capture the connect-aware materialize cap. __init__ runs on the
        # DRIVER (DataSource V2 contract) where a live session is present; the
        # instance is pickled to workers, so self._cap travels to write(). Resolving
        # the cap inside write() — which runs per-partition on a session-less
        # Serverless worker — would fall back to the 256 MiB classic cap and
        # mis-route a 64-256 MiB source to executor conversion → OOM. Use
        # _resolve_session_for_cap() (getActiveSession → getOrCreate fallback) so
        # that threading contexts where getActiveSession() returns None still resolve
        # to the live Connect session. Mirrors file_ref_arg / rst_fromfile's driver
        # capture (parity with those read-gate surfaces).
        from databricks.labs.gbx.ds.file_gbx import _resolve_session_for_cap

        self._cap = _connect_aware_lru_sizing(_resolve_session_for_cap())[0]
        if overwrite and os.path.isdir(self.out_dir):
            # Sweep stale outputs. Include the mosaic index (*.vrt): a prior
            # mosaic write leaves mosaic.vrt behind, and globbing only *.<ext>
            # would strand it — a reader pointed at the dir/vrt would then see a
            # stale index referencing tiles this overwrite may not reproduce.
            stale_paths = glob.glob(os.path.join(self.out_dir, f"*.{ext}"))
            stale_paths += glob.glob(os.path.join(self.out_dir, "*.vrt"))
            for stale in stale_paths:
                try:
                    os.remove(stale)
                except OSError:
                    pass

    def _resolved_cog_compression(self) -> str:
        """Return the compression string for cog_convert_file / prepare_cogs.

        ``cog_convert_file`` expects a codec name that rio-cogeo recognises (e.g.
        ``"DEFLATE"``, ``"LZW"``, ``"ZSTD"``). When the writer's compress is
        ``"auto"``, resolve to ``"ZSTD"`` — the spec ZSTD baseline applies to
        COG outputs as well as GTiff outputs.  (``cog_convert_file`` routes
        "ZSTD" through the compression authority, which uses the balanced default
        level since decoded_bytes is unavailable in the streaming path.)
        """
        c = str(self.compress).lower()
        if c == "auto":
            return "ZSTD"
        if c == "none":
            return "RAW"
        return c.upper()

    def write(self, iterator: Iterator) -> WriterCommitMessage:
        # Mosaic mode: branch before tile_envelope check so that path-column
        # inputs produce a mini-COG grid instead of a single output file.
        if self.mosaic_opts is not None:
            if self.tile_envelope:
                raise ValueError(
                    "cog_gbx mosaic mode requires a top-level 'path' column "
                    "(file_gbx output); tile envelope input is not yet supported "
                    "with mosaic mode."
                )
            return self._write_mosaic(iterator)

        if self.tile_envelope:
            # v2 (source, tile) envelope. driverMode over v2 tiles is a follow-on
            # (see module docstring): the path-gather-then-driver-convert
            # path only makes sense for whole-file virtual tiles, and windowed/
            # clipped/materialized tiles would need bytes on the driver. For now
            # v2-tile input runs in DEFAULT (per-partition) mode only.
            if self.driver_mode:
                raise ValueError(
                    "cog_gbx driverMode does not yet support (source, tile) tile "
                    "input; use a top-level 'path' column (file_gbx) with "
                    "driverMode, or DEFAULT mode with a tile DataFrame."
                )
            return self._write_tiles(iterator)

        if self.driver_mode:
            # Gather source path strings only — NO conversion on the executor
            # (cap-safe: no GDAL, no pixels). Conversion happens on driver.
            paths = [str(row["path"]) for row in iterator]
            return CogCommitMessage(paths=paths)

        # Use the DRIVER-captured cap (see __init__); NEVER resolve it here — write()
        # runs on a session-less Serverless worker where the connect-aware detection
        # would wrongly return the 256 MiB classic cap.
        _executor_cap_bytes = self._cap

        os.makedirs(self.out_dir, exist_ok=True)
        written: List[str] = []
        # Source paths deferred to driver-side conversion by the size gate.
        pending: List[str] = []
        for row in iterator:
            src_volume = _listing.to_local_path(str(row["path"]))
            # output name: derive from source basename (or name_col if given)
            if self.name_col and row[self.name_col] is not None:
                base = os.path.basename(str(row[self.name_col]))
            else:
                base = os.path.basename(src_volume)
            stem = os.path.splitext(base)[0]
            out_path = os.path.join(self.out_dir, f"{stem}.{self.ext}")

            # Skip when the output already exists (idempotent resume).
            if self.cog_skip_if_exists and os.path.exists(out_path):
                written.append(out_path)
                continue

            # Size gate: check source size before committing to executor conversion.
            # COG overview-build transient can use 2–3× source RAM on the executor;
            # a large source blows the ~1 GiB Serverless per-task cap.
            try:
                src_size: Optional[int] = os.path.getsize(src_volume)
            except OSError:
                src_size = None  # unknown size → "stream" (safe default)

            decision = materialize_decision(src_size, "cog_write", cap_bytes=self._cap)
            if decision == "error":
                size_mib = (
                    f"{src_size // (1024 ** 2)} MiB" if src_size else "unknown size"
                )
                raise StageTooLargeError(
                    f"Source {src_volume!r} ({size_mib}) exceeds the driver "
                    f"COG-conversion budget ({_COG_DRIVER_MAX_BYTES // (1024 ** 3)} GiB). "
                    f"Split with sizeInMB= or use a classic cluster."
                )
            if decision == "driver":
                # Auto-route: defer conversion to driver-side (commit() → prepare_cogs).
                # GDAL COG conversion has a flat ~2 GiB RSS profile on the driver
                # regardless of source size; this avoids the executor per-task cap.
                size_mib = f"{src_size // (1024 ** 2)}" if src_size else "?"
                cap_mib = _executor_cap_bytes // (1024**2)
                _logger.info(
                    "cog_gbx: auto-routing %s (%s MiB) to driver-side COG conversion "
                    "(source exceeds executor cap %d MiB; commit() will run prepare_cogs)",
                    src_volume,
                    size_mib,
                    cap_mib,
                )
                pending.append(src_volume)
                continue

            # "stream": source fits within executor cap — convert on executor (default path).

            # Build a NetCDF subdataset URI when requested.
            conv_src = src_volume
            if self.cog_subdataset:
                conv_src = f'NETCDF:"{src_volume}":{self.cog_subdataset}'

            # One pass (cog_write): the source is read once, in sequence, then GDAL's COG driver writes
            # the COG with its overviews from memory (a source over the in-memory budget goes through a
            # local temp file); the COG is validated before it is published, as a whole file, to out_path.
            self._cog_write(out_path, src_path=conv_src)
            written.append(out_path)
        return CogCommitMessage(paths=written, pending_paths=pending)

    def _write_mosaic(self, iterator: Iterator) -> WriterCommitMessage:
        """Mosaic-mode write: tile each source into bounded, non-overlapping mini-COGs.

        Dispatches to :meth:`_write_mosaic_quadbin` when ``gridSystem='quadbin'``;
        otherwise runs the native pixel-tiling path (Phase A).

        For each input path row the source is NEVER fully materialised in RAM.
        Instead, the source is opened once with rasterio and each tile window is
        read independently (``src.read(window=…)``).  Each window's decoded size
        is bounded by ``tile_size × tile_size × bands × itemsize`` — small by
        design.  If a window exceeds the connect-aware cap (rare), it falls back
        to ``_windowed_materialize_bytes`` (block-streaming, no full-array in RAM).

        Output (native):
          ``<out_dir>/tile_<row>_<col>.tif`` — a mini-COG (driver=COG, internal
          tiling + overviews) for each non-empty tile cell.

        Output (quadbin):
          ``<out_dir>/cell_<disc>_<cellid>.tif`` — one mini-COG per overlapping
          quadbin cell, reprojected to EPSG:3857 and tagged with
          ``GBX_CELLID=<cellid>`` and ``GBX_GRIDSYSTEM=quadbin``.

        The returned :class:`CogCommitMessage` carries all written paths in
        ``msg.paths``; ``pending_paths`` is always empty (mosaic write never
        defers to driver-side ``prepare_cogs``).

        commit() reads ``msg.paths`` from all partition messages and builds the
        ``.vrt`` mosaic index.
        """
        if self.mosaic_opts.grid_system == "quadbin":
            return self._write_mosaic_quadbin(iterator)
        if self.mosaic_opts.grid_system == "h3":
            return self._write_mosaic_h3(iterator)
        if self.mosaic_opts.grid_system == "bng":
            return self._write_mosaic_bng(iterator)
        import numpy as np

        from databricks.labs.gbx.pyrx.core import _nodata
        from databricks.labs.gbx.pyrx.core import compression as _comp

        opts = self.mosaic_opts
        tile_size = (
            opts.tile_size if opts.tile_size is not None else _MOSAIC_DEFAULT_TILE_SIZE
        )
        overlap_pct = opts.overlap_percent
        prune_empty = opts.prune_empty

        os.makedirs(self.out_dir, exist_ok=True)
        written: List[str] = []

        for row in iterator:
            src_path = _listing.to_local_path(str(row["path"]))
            # Per-source discriminator: namespaces tile names so two source
            # rasters in one write (or across partitions sharing out_dir) never
            # collide on identical tile_<row>_<col>.tif names (silent data loss).
            srcdisc = _source_discriminator(src_path)

            with open_data(src_path) as src:
                src_width, src_height = src.width, src.height
                count = src.count
                out_dtype = src.dtypes[0]

                for tile_row, tile_col, window in _tile_grid_windows(
                    src_width, src_height, tile_size, overlap_pct
                ):
                    out_name = f"tile_{srcdisc}_{tile_row}_{tile_col}.tif"
                    out_path = os.path.join(self.out_dir, out_name)

                    if self.cog_skip_if_exists and os.path.exists(out_path):
                        written.append(out_path)
                        continue

                    # Compute decoded window size before reading (cheap, header-only).
                    decoded_size = (
                        count
                        * int(window.width)
                        * int(window.height)
                        * np.dtype(out_dtype).itemsize
                    )

                    if decoded_size > self._cap:
                        # Large tile (rare by design): block-streaming path via
                        # _windowed_materialize_bytes — at most one block in RAM
                        # at a time.  Skip pruneEmpty for large tiles (reading a
                        # down-sampled proxy to check nodata is not worth the
                        # complexity for a case that should never occur in practice).
                        _logger.info(
                            "cog_gbx mosaic: tile %d,%d decoded size %d bytes "
                            "exceeds cap %d bytes; using block-streaming path",
                            tile_row,
                            tile_col,
                            decoded_size,
                            self._cap,
                        )
                        from databricks.labs.gbx.pyrx.core.open_tile import (
                            _windowed_materialize_bytes,
                        )
                        from databricks.labs.gbx.pyrx.core.virtual_tile import (
                            VirtualTile,
                        )

                        vt = VirtualTile(
                            cellid=0,
                            path=src_path,
                            window=(
                                int(window.col_off),
                                int(window.row_off),
                                int(window.width),
                                int(window.height),
                            ),
                        )
                        window_bytes = _windowed_materialize_bytes(vt)
                        self._bytes_to_cog(window_bytes, out_path)
                        written.append(out_path)
                        continue

                    # Normal path: read whole window (bounded ≤ cap), check prune,
                    # build GTiff bytes from already-read data (single read pass).
                    data = src.read(window=window)

                    # pruneEmpty: skip tiles with no valid pixel (all NoData, all
                    # transparent, or all hidden by the mask): the rule of both tiers.
                    if prune_empty and not _nodata.valid_mask(src, window).any():
                        continue

                    # The source's own (non-alpha) mask band is not carried by the
                    # pixels: it travels with the window as the tile's mask band.
                    mask = (
                        src.read_masks(1, window=window)
                        if _nodata.has_own_mask(src)
                        else None
                    )

                    # Build GTiff bytes for this window.  Profile mirrors
                    # _window_dataset_bytes / materialize_to_bytes for fidelity:
                    # same driver, height, width, count, transform, compression.
                    profile = _comp.source_profile(src.profile)
                    # A tiled/COG source carries tiled=True + blockxsize/blockysize
                    # (e.g. 512) and possibly interleave. A partial-edge tile whose
                    # dims are smaller than those block dims conflicts when written
                    # as an intermediate GTiff, so drop the source's block layout and
                    # let the encoder pick blocks for the actual tile dims (the final
                    # COG re-tiles via _bytes_to_cog regardless).
                    for _blk in ("tiled", "blockxsize", "blockysize", "interleave"):
                        profile.pop(_blk, None)
                    profile.update(
                        driver="GTiff",
                        height=int(window.height),
                        width=int(window.width),
                        count=count,
                        transform=src.window_transform(window),
                    )
                    window_bytes = _comp.write_gtiff(
                        profile, data, alpha_like=src.colorinterp, mask=mask
                    )

                    self._bytes_to_cog(window_bytes, out_path)
                    written.append(out_path)

        return CogCommitMessage(paths=written)

    def _write_mosaic_quadbin(self, iterator: Iterator) -> WriterCommitMessage:
        """Quadbin mosaic-mode write: one mini-COG per overlapping quadbin cell.

        For each source path row:

        1. Compute the source bounds in EPSG:4326.
        2. Enumerate overlapping quadbin cells via
           :func:`~databricks.labs.gbx.ds._quadbin_grid.quadbin_cells_for_bounds`.
        3. For each cell:

           a. Compute the destination grid (CRS=EPSG:3857) from the cell's
              west/south/east/north extent at the source's native GSD.
           b. Find the intersecting source window; read only those pixels.
           c. Reproject with ``Resampling.average`` (continuous data default).
           d. Route decoded destination size through ``materialize_decision``
              (Serverless per-task cap guard).
           e. Skip if all-nodata (``pruneEmpty``).
           f. Write a mini-COG tagged with ``GBX_CELLID`` and
              ``GBX_GRIDSYSTEM="quadbin"``.

        Output:  ``<out_dir>/cell_<disc>_<cellid>.tif``

        Returns
        -------
        :class:`CogCommitMessage`
            Written paths in ``msg.paths``; ``pending_paths`` is always empty.
        """
        import numpy as np
        from rasterio.transform import from_bounds as transform_from_bounds
        from rasterio.warp import calculate_default_transform, transform_bounds
        from rasterio.windows import Window

        from databricks.labs.gbx.ds._quadbin_grid import quadbin_cells_for_bounds
        from databricks.labs.gbx.pyrx.core import compression as _comp

        opts = self.mosaic_opts
        prune_empty = opts.prune_empty
        from databricks.labs.gbx.core.crs import resolve_crs

        dst_crs = resolve_crs(3857)

        os.makedirs(self.out_dir, exist_ok=True)
        written: List[str] = []

        for row in iterator:
            src_path = _listing.to_local_path(str(row["path"]))
            srcdisc = _source_discriminator(src_path)

            with open_data(src_path) as src:
                count = src.count
                out_dtype = src.dtypes[0]
                src_nodata = src.nodata
                src_full_window = Window(0, 0, src.width, src.height)

                # Source bounds in EPSG:4326 for cell enumeration.
                bounds_4326 = transform_bounds(src.crs, "EPSG:4326", *src.bounds)

                # Native pixel size in EPSG:3857 — used to size all destination
                # grids consistently (one calculate_default_transform per source).
                native_tf, _, _ = calculate_default_transform(
                    src.crs, dst_crs, src.width, src.height, *src.bounds
                )
                native_px = abs(native_tf.a)  # metres/pixel in 3857

                cells = quadbin_cells_for_bounds(bounds_4326, opts.grid_resolution)

                for cell in cells:
                    out_name = f"cell_{srcdisc}_{cell.cellid}.tif"
                    out_path = os.path.join(self.out_dir, out_name)

                    if self.cog_skip_if_exists and os.path.exists(out_path):
                        written.append(out_path)
                        continue

                    # ── Destination grid (cell-aligned, EPSG:3857) ───────────
                    # Both dimensions use the same native_px: calculate_default_transform
                    # yields square pixels, quadbin cells in EPSG:3857 are square, and
                    # dst_transform is rebuilt from cell bounds — so one pixel size is
                    # correct for both axes.  Do NOT substitute native_tf.e for height:
                    # native_tf.e is negative (south-pointing) and would produce cell_h <= 0.
                    cell_w = max(1, int(round((cell.east - cell.west) / native_px)))
                    cell_h = max(1, int(round((cell.north - cell.south) / native_px)))
                    dst_transform = transform_from_bounds(
                        cell.west, cell.south, cell.east, cell.north, cell_w, cell_h
                    )

                    # ── Serverless cap gate ───────────────────────────────────
                    decoded_size = (
                        count * cell_w * cell_h * np.dtype(out_dtype).itemsize
                    )
                    decision = materialize_decision(
                        decoded_size, "cog_write", cap_bytes=self._cap
                    )
                    if decision in ("error", "driver"):
                        size_mib = decoded_size // (1024**2)
                        raise StageTooLargeError(
                            f"quadbin cell {cell.cellid} at gridResolution="
                            f"{opts.grid_resolution} decodes to {size_mib} MiB, "
                            f"over the per-task memory cap; use a finer gridResolution."
                        )

                    # ── Find source window that overlaps this cell ────────────
                    # Transform cell 3857 bounds to source CRS; read only those
                    # pixels (never the full source — per-cell-window contract).
                    try:
                        src_bounds = transform_bounds(
                            dst_crs,
                            src.crs,
                            cell.west,
                            cell.south,
                            cell.east,
                            cell.north,
                        )
                        src_win = src.window(*src_bounds)
                        src_win = src_win.intersection(src_full_window)
                    except Exception:
                        _logger.debug(
                            "Cell geometry degenerate or out of bounds; skipping cell.",
                            exc_info=True,
                        )
                        continue  # degenerate geometry — skip cell

                    if src_win.width <= 0 or src_win.height <= 0:
                        continue  # cell does not overlap source

                    # ── Reproject source window → cell's 3857 extent ─────────
                    src_data = src.read(window=src_win)
                    if src_data.shape[1] == 0 or src_data.shape[2] == 0:
                        continue  # the window rounds to no pixel: the cell misses the source
                    _mask_masked_source_pixels(src, src_win, src_data, src_nodata)

                    fill = (
                        src_nodata
                        if src_nodata is not None
                        else (
                            0 if np.issubdtype(np.dtype(out_dtype), np.integer) else 0.0
                        )
                    )
                    dst_data = np.full((count, cell_h, cell_w), fill, dtype=out_dtype)
                    only_hidden = _average_reproject(
                        src,
                        src_win,
                        src_data,
                        src_nodata,
                        dst_data,
                        dst_transform,
                        dst_crs,
                    )
                    mask = _cell_own_mask(
                        src,
                        src_win,
                        dst_crs,
                        dst_transform,
                        cell_w,
                        cell_h,
                        dst_data,
                        src_nodata,
                    )
                    if only_hidden is not None and mask is not None:
                        mask[only_hidden] = 0

                    # ── Build intermediate GTiff bytes with GBX_CELLID tag ───
                    # GBX_CELLID and GBX_GRIDSYSTEM travel through
                    # rasterio.shutil.copy (cog_convert_file) via GDAL's
                    # GDALCreateCopy metadata copy, so the tag is present on
                    # the final COG without a separate post-write step.
                    profile = {
                        "driver": "GTiff",
                        "height": cell_h,
                        "width": cell_w,
                        "count": count,
                        "dtype": out_dtype,
                        "crs": dst_crs,
                        "transform": dst_transform,
                    }
                    if src_nodata is not None:
                        profile["nodata"] = src_nodata
                    profile.update(
                        _comp.creation_opts(
                            out_dtype, decoded_bytes=decoded_size, compress="auto"
                        )
                    )
                    # ── pruneEmpty: None when no pixel of the cell is valid ───
                    window_bytes = _cell_gtiff_bytes(
                        profile,
                        dst_data,
                        src.colorinterp,
                        mask,
                        {
                            "GBX_CELLID": str(cell.cellid),
                            "GBX_GRIDSYSTEM": "quadbin",
                        },
                        prune_empty,
                    )
                    if window_bytes is None:
                        continue

                    self._bytes_to_cog(window_bytes, out_path)
                    written.append(out_path)

        return CogCommitMessage(paths=written)

    def _write_mosaic_h3(self, iterator: Iterator) -> WriterCommitMessage:
        """h3 mosaic-mode write: one mini-COG per overlapping h3 cell.

        For each source path row:
        1. Compute source bounds in EPSG:4326.
        2. Enumerate h3 cells via h3_cells_for_bounds.
        3. Per cell:
           a. Determine destination grid (CRS=EPSG:4326) from the cell's bbox at
              the source's native GSD in EPSG:4326 degrees.
           b. Find intersecting source window; read only those pixels.
           c. Reproject with Resampling.nearest (pixel statistics must not interpolate).
           d. Derive an out_nodata sentinel unconditionally:
              - src.nodata if set; else np.nan for float dtypes; else dtype max for int.
           e. Rasterize the hex boundary via rasterio.features.geometry_mask; set pixels
              outside the hexagon to out_nodata ALWAYS (never gated on src_nodata).
           f. Route decoded size through materialize_decision (cap guard).
           g. Skip if all-nodata (pruneEmpty).
           h. Write a mini-COG tagged GBX_CELLID=<h3index> + GBX_GRIDSYSTEM="h3".

        Output: <out_dir>/cell_<disc>_<h3index>.tif
        """
        import h3
        import numpy as np
        from rasterio.features import geometry_mask
        from rasterio.transform import from_bounds as transform_from_bounds
        from rasterio.warp import (
            Resampling,
            calculate_default_transform,
            reproject,
            transform_bounds,
        )
        from rasterio.windows import Window

        from databricks.labs.gbx.ds._h3_grid import h3_cells_for_bounds
        from databricks.labs.gbx.pyrx.core import _nodata
        from databricks.labs.gbx.pyrx.core import compression as _comp

        opts = self.mosaic_opts
        prune_empty = opts.prune_empty
        from databricks.labs.gbx.core.crs import resolve_crs

        dst_crs = resolve_crs(4326)

        os.makedirs(self.out_dir, exist_ok=True)
        written: List[str] = []

        for row in iterator:
            src_path = _listing.to_local_path(str(row["path"]))
            srcdisc = _source_discriminator(src_path)

            with open_data(src_path) as src:
                count = src.count
                out_dtype = src.dtypes[0]
                src_nodata = src.nodata
                src_full_window = Window(0, 0, src.width, src.height)

                # Derive out_nodata unconditionally — h3 output MUST
                # always carry a nodata value so the hex-clip contract is honoured
                # even when the source has none.
                # A source with an alpha band that declares no NoData is the exception: a
                # NoData declared over the alpha band would shadow it, so its pixels outside
                # the hexagon (and outside the source) are written 0, alpha 0, and no NoData
                # is declared. A NoData the source declares itself is kept (first branch), so
                # the cell is valid exactly where the source is (NoData and opacity).
                if src_nodata is not None:
                    out_nodata = src_nodata
                elif _nodata.has_alpha(src):
                    out_nodata = None
                elif np.issubdtype(np.dtype(out_dtype), np.floating):
                    out_nodata = float("nan")
                else:
                    out_nodata = int(np.iinfo(out_dtype).max)
                fill = 0 if out_nodata is None else out_nodata

                # Source bounds in EPSG:4326 for cell enumeration.
                bounds_4326 = transform_bounds(src.crs, "EPSG:4326", *src.bounds)

                # Native pixel size in EPSG:4326 degrees — used to size all
                # destination grids consistently (one transform per source).
                native_tf, _, _ = calculate_default_transform(
                    src.crs, dst_crs, src.width, src.height, *src.bounds
                )
                native_px = abs(native_tf.a)  # degrees/pixel in EPSG:4326

                cells = h3_cells_for_bounds(bounds_4326, opts.grid_resolution)

                for cell in cells:
                    out_name = f"cell_{srcdisc}_{cell.cellid}.tif"
                    out_path = os.path.join(self.out_dir, out_name)

                    if self.cog_skip_if_exists and os.path.exists(out_path):
                        written.append(out_path)
                        continue

                    # ── Destination grid (cell-bbox-aligned, EPSG:4326) ──────
                    cell_w = max(1, int(round((cell.east - cell.west) / native_px)))
                    cell_h = max(1, int(round((cell.north - cell.south) / native_px)))
                    dst_transform = transform_from_bounds(
                        cell.west, cell.south, cell.east, cell.north, cell_w, cell_h
                    )

                    # ── Decoded size for cap gate ────────────────────────────
                    decoded_size = (
                        count * cell_w * cell_h * np.dtype(out_dtype).itemsize
                    )

                    # ── Serverless cap gate ──────────────────────────────────
                    # Both "error" and "driver" raise: per-cell reprojection
                    # cannot be deferred to the driver path, and proceeding on
                    # executor risks Serverless OOM.  Use a finer gridResolution.
                    decision = materialize_decision(
                        decoded_size, "cog_write", cap_bytes=self._cap
                    )
                    if decision in ("error", "driver"):
                        size_mib = decoded_size // (1024**2)
                        raise StageTooLargeError(
                            f"h3 cell {cell.cellid!r} at gridResolution="
                            f"{opts.grid_resolution} decodes to {size_mib} MiB, "
                            f"over the per-task memory cap; use a finer gridResolution."
                        )

                    # ── Find source window overlapping this cell ─────────────
                    try:
                        src_bounds = transform_bounds(
                            dst_crs,
                            src.crs,
                            cell.west,
                            cell.south,
                            cell.east,
                            cell.north,
                        )
                        src_win = src.window(*src_bounds)
                        src_win = src_win.intersection(src_full_window)
                    except Exception:
                        continue  # degenerate geometry — skip cell

                    if src_win.width <= 0 or src_win.height <= 0:
                        continue  # cell does not overlap source

                    # ── Reproject source window → cell's EPSG:4326 bbox ─────
                    src_data = src.read(window=src_win)
                    if src_data.shape[1] == 0 or src_data.shape[2] == 0:
                        continue  # the window rounds to no pixel: the cell misses the source
                    _mask_masked_source_pixels(src, src_win, src_data, src_nodata)
                    src_win_transform = src.window_transform(src_win)

                    dst_data = np.full((count, cell_h, cell_w), fill, dtype=out_dtype)
                    reproject(
                        source=src_data,
                        destination=dst_data,
                        src_transform=src_win_transform,
                        src_crs=src.crs,
                        dst_transform=dst_transform,
                        dst_crs=dst_crs,
                        resampling=Resampling.nearest,
                        src_nodata=src_nodata,
                        dst_nodata=out_nodata,
                    )

                    # ── Hex-clip: ALWAYS set pixels outside the hexagon to
                    # out_nodata (unconditional).
                    # h3.cell_to_boundary returns [(lat, lon), ...]; swap to
                    # (lon, lat) for rasterio (geographic CRS: x=lon, y=lat).
                    boundary = h3.cell_to_boundary(cell.cellid)
                    hex_coords = [(lon, lat) for lat, lon in boundary]
                    # Close the ring (geometry_mask requires a closed polygon).
                    hex_geojson = {
                        "type": "Polygon",
                        "coordinates": [hex_coords + [hex_coords[0]]],
                    }
                    outside_mask = geometry_mask(
                        [hex_geojson],
                        transform=dst_transform,
                        out_shape=(cell_h, cell_w),
                        invert=False,  # True = outside polygon
                        # all_touched: keep every pixel the hexagon TOUCHES (not just
                        # center-inside). Each cell reprojects on its own grid, so with
                        # center-based masking the misaligned grids drop a thin band of
                        # boundary pixels on BOTH sides of a shared edge → honeycomb
                        # nodata seams between abutting hexes. Touch-based masking makes
                        # neighbours overlap ~1px at edges so the VRT composite closes
                        # the seams (the intended full-hex-overlap behaviour).
                        all_touched=True,
                    )
                    for b in range(count):
                        dst_data[b][outside_mask] = fill
                    mask = _cell_own_mask(
                        src,
                        src_win,
                        dst_crs,
                        dst_transform,
                        cell_w,
                        cell_h,
                        dst_data,
                        out_nodata,
                    )
                    if mask is not None:
                        mask[outside_mask] = 0
                    elif out_nodata is None:
                        # A cell of an alpha source declares no NoData (it would shadow the
                        # alpha band), so the hexagon is its own mask band: the mosaic VRT
                        # composites a cell by it, as it does by NoData for any other cell
                        # (``_build_mosaic_vrt``: ``UseMaskBand``). The pixels outside are
                        # 0, alpha 0, as well.
                        mask = np.where(outside_mask, 0, 255).astype("uint8")

                    # ── Build intermediate GTiff bytes with GBX_CELLID tag ───
                    profile = {
                        "driver": "GTiff",
                        "height": cell_h,
                        "width": cell_w,
                        "count": count,
                        "dtype": out_dtype,
                        "crs": dst_crs,
                        "transform": dst_transform,
                        "nodata": out_nodata,  # set, except over an alpha band
                    }
                    profile.update(
                        _comp.creation_opts(
                            out_dtype, decoded_bytes=decoded_size, compress="auto"
                        )
                    )
                    # ── pruneEmpty: None when no pixel of the cell is valid ───
                    window_bytes = _cell_gtiff_bytes(
                        profile,
                        dst_data,
                        src.colorinterp,
                        mask,
                        {"GBX_CELLID": cell.cellid, "GBX_GRIDSYSTEM": "h3"},
                        prune_empty,
                    )
                    if window_bytes is None:
                        continue

                    self._bytes_to_cog(window_bytes, out_path)
                    written.append(out_path)

        return CogCommitMessage(paths=written)

    def _write_mosaic_bng(self, iterator: Iterator) -> WriterCommitMessage:
        """BNG mosaic-mode write: one mini-COG per overlapping BNG cell.

        For each source path row:

        1. Compute the source bounds in EPSG:27700.
        2. Enumerate overlapping BNG cells via
           :func:`~databricks.labs.gbx.ds._bng_grid.bng_cells_for_bounds`.
        3. For each cell:

           a. Compute the destination grid (CRS=EPSG:27700) from the cell's
              west/south/east/north extent at the source's native GSD in 27700.
           b. Find the intersecting source window; read only those pixels.
           c. Reproject with ``Resampling.nearest`` (analytical default).
           d. Route decoded destination size through ``materialize_decision``
              (Serverless per-task cap guard).
           e. Skip if all-nodata (``pruneEmpty``).
           f. Write a mini-COG tagged with ``GBX_CELLID`` (BNG string id) and
              ``GBX_GRIDSYSTEM="bng"``.

        No hex-clip is applied (BNG cells are square; the full bbox is the tile).
        Nodata is inherited from the source (no derived sentinel).

        Output:  ``<out_dir>/cell_<disc>_<cellid>.tif``

        Returns
        -------
        :class:`CogCommitMessage`
            Written paths in ``msg.paths``; ``pending_paths`` is always empty.
        """
        import numpy as np
        from rasterio.transform import from_bounds as transform_from_bounds
        from rasterio.warp import (
            Resampling,
            calculate_default_transform,
            reproject,
            transform_bounds,
        )
        from rasterio.windows import Window

        from databricks.labs.gbx.ds._bng_grid import bng_cells_for_bounds
        from databricks.labs.gbx.pyrx.core import compression as _comp

        opts = self.mosaic_opts
        prune_empty = opts.prune_empty
        from databricks.labs.gbx.core.crs import resolve_crs

        dst_crs = resolve_crs(27700)

        os.makedirs(self.out_dir, exist_ok=True)
        written: List[str] = []

        for row in iterator:
            src_path = _listing.to_local_path(str(row["path"]))
            srcdisc = _source_discriminator(src_path)

            with open_data(src_path) as src:
                count = src.count
                out_dtype = src.dtypes[0]
                src_nodata = src.nodata
                src_full_window = Window(0, 0, src.width, src.height)

                # Source bounds in EPSG:27700 for cell enumeration.
                bounds_27700 = transform_bounds(src.crs, "EPSG:27700", *src.bounds)

                # Native pixel size in EPSG:27700 (metres/pixel) — used to size all
                # destination grids consistently (one calculate_default_transform per source).
                native_tf, _, _ = calculate_default_transform(
                    src.crs, dst_crs, src.width, src.height, *src.bounds
                )
                native_px = abs(native_tf.a)  # metres/pixel in EPSG:27700

                cells = bng_cells_for_bounds(bounds_27700, opts.grid_resolution)

                for cell in cells:
                    out_name = f"cell_{srcdisc}_{cell.cellid}.tif"
                    out_path = os.path.join(self.out_dir, out_name)

                    if self.cog_skip_if_exists and os.path.exists(out_path):
                        written.append(out_path)
                        continue

                    # ── Destination grid (cell-aligned, EPSG:27700) ───────────
                    cell_w = max(1, int(round((cell.east - cell.west) / native_px)))
                    cell_h = max(1, int(round((cell.north - cell.south) / native_px)))
                    dst_transform = transform_from_bounds(
                        cell.west, cell.south, cell.east, cell.north, cell_w, cell_h
                    )

                    # ── Serverless cap gate ───────────────────────────────────
                    decoded_size = (
                        count * cell_w * cell_h * np.dtype(out_dtype).itemsize
                    )
                    decision = materialize_decision(
                        decoded_size, "cog_write", cap_bytes=self._cap
                    )
                    if decision in ("error", "driver"):
                        size_mib = decoded_size // (1024**2)
                        raise StageTooLargeError(
                            f"BNG cell {cell.cellid!r} at gridResolution="
                            f"{opts.grid_resolution} decodes to {size_mib} MiB, "
                            f"over the per-task memory cap; use a finer gridResolution."
                        )

                    # ── Find source window that overlaps this cell ────────────
                    try:
                        src_bounds = transform_bounds(
                            dst_crs,
                            src.crs,
                            cell.west,
                            cell.south,
                            cell.east,
                            cell.north,
                        )
                        src_win = src.window(*src_bounds)
                        src_win = src_win.intersection(src_full_window)
                    except Exception:
                        _logger.debug(
                            "BNG cell geometry degenerate or out of bounds; skipping.",
                            exc_info=True,
                        )
                        continue  # degenerate geometry — skip cell

                    if src_win.width <= 0 or src_win.height <= 0:
                        continue  # cell does not overlap source

                    # ── Reproject source window → cell's 27700 extent ────────
                    src_data = src.read(window=src_win)
                    if src_data.shape[1] == 0 or src_data.shape[2] == 0:
                        continue  # the window rounds to no pixel: the cell misses the source
                    _mask_masked_source_pixels(src, src_win, src_data, src_nodata)
                    src_win_transform = src.window_transform(src_win)

                    fill = (
                        src_nodata
                        if src_nodata is not None
                        else (
                            0 if np.issubdtype(np.dtype(out_dtype), np.integer) else 0.0
                        )
                    )
                    dst_data = np.full((count, cell_h, cell_w), fill, dtype=out_dtype)
                    reproject(
                        source=src_data,
                        destination=dst_data,
                        src_transform=src_win_transform,
                        src_crs=src.crs,
                        dst_transform=dst_transform,
                        dst_crs=dst_crs,
                        resampling=Resampling.nearest,
                        src_nodata=src_nodata,
                        dst_nodata=src_nodata,
                    )
                    mask = _cell_own_mask(
                        src,
                        src_win,
                        dst_crs,
                        dst_transform,
                        cell_w,
                        cell_h,
                        dst_data,
                        src_nodata,
                    )

                    # ── Build intermediate GTiff bytes with GBX_CELLID tag ───
                    profile = {
                        "driver": "GTiff",
                        "height": cell_h,
                        "width": cell_w,
                        "count": count,
                        "dtype": out_dtype,
                        "crs": dst_crs,
                        "transform": dst_transform,
                    }
                    if src_nodata is not None:
                        profile["nodata"] = src_nodata
                    profile.update(
                        _comp.creation_opts(
                            out_dtype, decoded_bytes=decoded_size, compress="auto"
                        )
                    )
                    # ── pruneEmpty: None when no pixel of the cell is valid ───
                    window_bytes = _cell_gtiff_bytes(
                        profile,
                        dst_data,
                        src.colorinterp,
                        mask,
                        {"GBX_CELLID": str(cell.cellid), "GBX_GRIDSYSTEM": "bng"},
                        prune_empty,
                    )
                    if window_bytes is None:
                        continue

                    self._bytes_to_cog(window_bytes, out_path)
                    written.append(out_path)

        return CogCommitMessage(paths=written)

    def _out_path_for(self, vt, row) -> str:
        """Output COG path for a v2 tile row.

        Name precedence: nameCol > tile.path > source > ``<cellid>_<key>``.
        A name taken from a source file is shared by every piece cut from that
        file, so a tile that is only part of it (a sub-window or a clip) gets
        ``_<key>`` appended; the last-resort cellid name always carries the key,
        because retile-family tiles share their parent's cellid. A whole-file
        tile keeps the plain source stem. See :func:`_tile_name_key`.
        """
        base = None
        from_source = False
        if self.name_col and row[self.name_col] is not None:
            base = os.path.basename(str(row[self.name_col]))
        elif vt.path:
            base = os.path.basename(str(vt.path))
            from_source = True
        elif "source" in row and row["source"]:
            base = os.path.basename(str(row["source"]))
            from_source = True
        stem = os.path.splitext(base)[0] if base else ""
        if not stem:
            stem = f"{vt.cellid}_{_tile_name_key(vt)}"
        elif from_source and self._is_sub_extent(vt):
            stem = f"{stem}_{_tile_name_key(vt)}"
        return os.path.join(self.out_dir, f"{stem}.{self.ext}")

    def _is_sub_extent(self, vt) -> bool:
        """True when the tile is a PART of its source rather than the whole file.

        A part carries one of: a clip polygon, a band marker (``rst_separatebands``),
        or a window that is not the whole extent. The window is read like this:

        - virtual tile: compared with the reader-stamped source dims;
        - materialized tile WITH a path (a reader's tile, one per path): whole
          only when it is ``(0, 0, own width, own height)``, the own dims read
          from the bytes header (the readers stamp no dims metadata);
        - materialized tile WITHOUT a path: cut from a parent by a tile function
          (readers always stamp the path), so ANY window marks a part. Every
          parent's first child has window ``(0, 0, tw, th)``, equal to its own
          extent, so the own-dims test cannot be applied to it. The one output
          that covers its whole input does not get a fresh window: the tile
          functions give it the input's own provenance.

        A pending reprojection alone still leaves one tile per source, so ``crs``
        is not considered.

        A Zarr tile is always a part: one variable and one step of a cube, never the
        whole store, even when its window is the whole plane or it is the origin window of
        the grid. It is a part whether it is virtual or holds its bytes
        (``virtual_tiles=False``), so the test is the ``zarr_array`` both carry, not
        ``is_zarr_tile``.
        """
        if vt.clip_polygon is not None or (vt.metadata or {}).get("zarr_array"):
            return True
        if (vt.metadata or {}).get(BAND_METADATA_KEY) is not None:
            return True
        if vt.window is None:
            return False
        if vt.is_virtual():
            return not self._window_is_full_extent(vt)
        if not vt.path:
            return True
        own = self._own_dims(vt)
        col_off, row_off, width, height = vt.window
        return own is None or (col_off, row_off, width, height) != (0, 0, *own)

    @staticmethod
    def _own_dims(vt):
        """``(width, height)`` of a materialized tile read from its bytes header
        (no pixel read), or None if the bytes cannot be opened."""
        from databricks.labs.gbx.pyrx.core.open_tile import open_header

        try:
            with open_header(vt) as ds:
                return ds.width, ds.height
        except Exception:  # noqa: BLE001 - unreadable bytes: treat as a part
            return None

    def _is_whole_file_virtual(self, vt) -> bool:
        """A virtual tile that covers the FULL source extent with no pending
        clip or reprojection.

        Whole-file ⟺ raster is None AND clip_polygon is None AND crs is None
        (a pending warp would be silently dropped by a path-direct convert)
        AND the window is None (implicit whole-file) OR equals (0, 0, srcW, srcH).
        Such a tile can be path-direct converted (no pixels through the Python
        heap). A sub-window, a clip, or a pending warp must be materialized first
        so the output honors it.

        Source dims come from the reader-stamped ``metadata["width"]/["height"]``
        (strings) — NO staging/opening of the source just to read dims. If those
        are absent (a non-reader-produced virtual tile), we conservatively return
        False (materialize) so a windowed tile is never wrongly path-converted.
        """
        if not vt.is_virtual() or vt.clip_polygon is not None or vt.crs is not None:
            return False
        if is_zarr_tile(vt):
            return False  # its path is a store of chunks, not a file to convert
        return self._window_is_full_extent(vt)

    @staticmethod
    def _window_is_full_extent(vt) -> bool:
        """True when ``vt.window`` is absent (implicit whole file) or equals
        ``(0, 0, srcW, srcH)``. Source dims come from the reader-stamped
        ``metadata["width"]/["height"]``; if they are missing a windowed tile is
        conservatively NOT full-extent."""
        if vt.window is None:
            return True
        col_off, row_off, width, height = vt.window
        if col_off != 0 or row_off != 0:
            return False
        meta = vt.metadata or {}
        try:
            src_w = int(meta["width"])
            src_h = int(meta["height"])
        except (KeyError, TypeError, ValueError):
            # Dims unknown → do NOT path-direct; materialize is always safe.
            return False
        return width == src_w and height == src_h

    def _cog_write(self, out_path: str, *, src_path=None, raster_bytes=None) -> None:
        """One raster, a file or bytes, as a COG at *out_path* (FUSE-safe): see ``analysis.cog_write``."""
        from databricks.labs.gbx.pyrx.core.analysis import cog_write

        cog_write(
            out_path,
            src_path=src_path,
            raster_bytes=raster_bytes,
            compression=self._resolved_cog_compression(),
            blocksize=self.cog_blocksize,
            overview_resampling=self.cog_overview_resampling,
            bigtiff=self.cog_bigtiff,
            compress_level=self.compress_level,
            predictor=self.predictor,
            memory_budget=self._cap,
            ext=self.ext,
        )

    def _bytes_to_cog(self, raster_bytes: bytes, out_path: str) -> None:
        """Convert in-memory raster bytes to a COG at *out_path* (FUSE-safe)."""
        self._cog_write(out_path, raster_bytes=raster_bytes)

    def _write_tiles(self, iterator: Iterator) -> WriterCommitMessage:
        """DEFAULT-mode conversion for a v2 (source, tile) envelope.

        Whole-file virtual tile → PATH-DIRECT convert (cog_convert_file on the
        source path, no bytes round-trip). Windowed/clipped virtual tile →
        materialize the window/clip to bytes, then convert those bytes.
        Materialized tile (raster set) → materialize_to_bytes is a no-op; convert
        its bytes.
        """
        from databricks.labs.gbx.pyrx.core.open_tile import (
            _to_virtual_tile,
            materialize_to_bytes,
        )

        os.makedirs(self.out_dir, exist_ok=True)
        written: List[str] = []
        for row in iterator:
            vt = _to_virtual_tile(row["tile"])
            out_path = self._out_path_for(vt, row)

            if self.cog_skip_if_exists and os.path.exists(out_path):
                written.append(out_path)
                continue

            if self._is_whole_file_virtual(vt):
                # PATH-DIRECT: GDAL reads the source natively block-by-block; no
                # pixels touch the Python heap (same as the file_gbx path).
                src_local = _listing.to_local_path(str(vt.path))
                self._cog_write(out_path, src_path=src_local)
            else:
                # Windowed/clipped virtual → materialize the window/clip; a
                # materialized tile → materialize_to_bytes is a no-op. Convert
                # the resulting bytes to a COG.
                raster_bytes = materialize_to_bytes(vt).raster
                self._bytes_to_cog(raster_bytes, out_path)

            written.append(out_path)
        return CogCommitMessage(paths=written)

    def commit(self, messages: List[Optional[WriterCommitMessage]]) -> None:
        # NOTE: this runs INSIDE the .save() Spark Connect RPC. A long-blocking
        # commit (large corpus / big files, ~1 GB/min) can have its channel
        # cancelled → java.nio.channels.CancelledKeyException + a FAILED run.
        # If you hit that, bypass the writer and call prepare_cogs directly on
        # the driver (plain Python, no Spark RPC) — see this module's docstring.
        from databricks.labs.gbx.ds._listing import to_local_path
        from databricks.labs.gbx.pyrx.core.preparer import prepare_cogs

        if self.driver_mode:
            # explicit driverMode=True: m.paths holds source paths gathered by write()
            all_pending = []
            for m in messages:
                if isinstance(m, CogCommitMessage):
                    all_pending.extend(to_local_path(p) for p in m.paths)
        else:
            # default mode: m.pending_paths holds sources auto-routed by the size gate
            all_pending = []
            for m in messages:
                if isinstance(m, CogCommitMessage):
                    all_pending.extend(to_local_path(p) for p in m.pending_paths)

        if all_pending:
            prepare_cogs(
                all_pending,
                self.out_dir,
                blocksize=self.cog_blocksize,
                resampling=self.cog_overview_resampling,
                compression=self._resolved_cog_compression(),
                compress_level=self.compress_level,
                predictor=self.predictor,
                subdataset=self.cog_subdataset,
                skip_if_exists=self.cog_skip_if_exists,
                verbose=self.driver_mode_verbose,
                bigtiff=self.cog_bigtiff,
            )

        # ── Mosaic VRT index ──────────────────────────────────────
        # Collect all mini-COG paths written by _write_mosaic() across all
        # partitions and build a single portable VRT index file.
        # Guarded by write_vrt=True (default); mosaic_opts=None (single-COG
        # mode) skips this block entirely.
        if self.mosaic_opts is not None and self.mosaic_opts.write_vrt:
            all_tile_paths: List[str] = []
            for m in messages:
                if isinstance(m, CogCommitMessage):
                    all_tile_paths.extend(m.paths)
            if all_tile_paths:
                # one header open per tile, as the builder made before; the overview factors come from it, and the
                # index lists the ones every tile has, as mint_vrt does
                metas = [_tile_meta(p, overviews=True) for p in all_tile_paths]
                _build_mosaic_vrt(
                    all_tile_paths,
                    self.out_dir,
                    vrt_paths=self.mosaic_opts.vrt_paths,
                    metas=metas,
                    overview_factors=_common_overviews(metas),
                )

        return None

    def abort(self, messages: List[Optional[WriterCommitMessage]]) -> None:
        if self.driver_mode:
            # In driverMode, CogCommitMessage.paths holds SOURCE paths (write()
            # gathered references; commit() does the conversion via prepare_cogs).
            # Removing them would delete user input.  Do nothing on abort —
            # prepare_cogs is idempotent (skip_if_exists) so a re-run is cheap.
            return None
        for msg in messages:
            if isinstance(msg, CogCommitMessage):
                for p in msg.paths:
                    try:
                        os.remove(p)
                    except OSError:
                        pass
