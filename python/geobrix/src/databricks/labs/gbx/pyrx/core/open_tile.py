"""The single v1/v2/virtual chokepoint.

open_tile(tile) yields an open rasterio dataset regardless of tile shape:
  - raster present  -> open the bytes (v1 / materialized). Provenance fields
    (window/clip/crs) are informational; the bytes ARE the result.
  - raster None      -> stage path local, read exactly `window` (may span >1
    block), lazy-warp to `crs` if set & different, clip to `clip_polygon` if set.
Function bodies never branch on tile shape — they call open_tile and operate on
an open dataset. This is the ONLY place that knows the three tile shapes.

Lifecycle: the yielded dataset is backed by a rasterio MemoryFile (and possibly
a staged temp file). All layers are held open on a single contextlib.ExitStack
so the dataset stays valid for the caller's entire ``with`` block; the stack
unwinds in reverse (close dataset, close MemoryFile, remove staged temp) only
after the caller exits. This avoids the "dataset closed" trap of yielding out of
a nested ``with`` that has already closed.
"""

import atexit
import math
import os
import shutil
import uuid
import warnings
from contextlib import ExitStack, contextmanager
from typing import Iterator, Optional, Tuple

import numpy as np
import rasterio
import rasterio.features
import rasterio.warp
import rasterio.windows
from affine import Affine
from rasterio.coords import BoundingBox
from rasterio.io import DatasetReader, MemoryFile
from rasterio.transform import TransformMethodsMixin
from rasterio.vrt import WarpedVRT
from rasterio.windows import Window

from databricks.labs.gbx._gdal_policy import (
    dataset_barrier,
    detach_barrier,
    open_bytes,
    open_data,
    refusals_named,
)
from databricks.labs.gbx.ds._listing import to_local_path
from databricks.labs.gbx.pyrx import _serde
from databricks.labs.gbx.pyrx._env import note_tile_hints, open_raster
from databricks.labs.gbx.pyrx.core import _clip
from databricks.labs.gbx.pyrx.core import _nodata as _nd
from databricks.labs.gbx.pyrx.core import compression as _comp
from databricks.labs.gbx.pyrx.core import edit as _edit
from databricks.labs.gbx.pyrx.core import tiling as _tiling
from databricks.labs.gbx.pyrx.core import warp as _warp
from databricks.labs.gbx.pyrx.core.budget import (
    grid_bytes,
    refuse_window_over_cap,
    tile_read_cap,
)
from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_file, remove_staged
from databricks.labs.gbx.pyrx.core.preparer import _stage_local_if_needed
from databricks.labs.gbx.pyrx.core.virtual_tile import VirtualTile
from databricks.labs.gbx.zarr import _tiles as _zarr_tiles  # stdlib + numpy only

# ---------------------------------------------------------------------------
# Pending-instruction metadata keys
# These keys in a virtual tile's metadata map record cheap ops (band-select,
# nodata assign, CRS relabel) that are applied together at the next open_tile
# call, avoiding a pixel read just to record the intent.
# Apply order (fixed, order-independent of call order):
#   band-select -> nodata -> setsrid -> window -> clip -> reproject
# ---------------------------------------------------------------------------

PENDING_NODATA = "pending_nodata"
# Token recorded in PENDING_NODATA by rst_initnodata: "stamp the dtype's fallback
# no-data value when the source declares none" (resolved per dtype at apply time).
# Tiles carrying a numeric value (older producers, hand-built) keep that value.
PENDING_NODATA_AUTO = "auto"
PENDING_SRID = "pending_srid"
PENDING_BANDS = "pending_bands"
PENDING_CRS = "pending_crs"

_PENDING_KEYS = (PENDING_NODATA, PENDING_SRID, PENDING_BANDS, PENDING_CRS)

# ---------------------------------------------------------------------------
# Metadata-key helpers for tile size information (informational, not pending)
# These keys are NOT pending instructions: they persist through operations
# that don't change size, and are refreshed when a tile is re-minted.
# ---------------------------------------------------------------------------


def _read_size_key(metadata, key) -> Optional[int]:
    """Parse a size key from tile metadata.

    Returns the int value if present and parseable, None otherwise.
    Useful for reading ``path_file_size`` (underlying source file size in bytes)
    or ``tile_size`` (materialized raster bytes) from the metadata map.
    """
    if not metadata:
        return None
    value = metadata.get(key)
    if value is None:
        return None
    try:
        return int(value)
    except (ValueError, TypeError):
        return None


def _parse_pending(metadata):
    """Return (bands|None, nodata|None, srid|None, crs_str|None) from tile metadata.

    ``nodata`` is a float, or the string ``PENDING_NODATA_AUTO`` (``"auto"``) meaning
    "the dtype's fallback value" (see ``_pending_nodata_value``).

    ``pending_crs`` (a canonical CRS string e.g. 'ESRI:54008') supersedes
    ``pending_srid`` when both are present — the caller should prefer
    ``pending_crs`` for CRS relabelling to support non-EPSG targets.
    """
    md = metadata or {}
    bands = None
    if md.get(PENDING_BANDS):
        bands = [int(b) for b in str(md[PENDING_BANDS]).split(",") if b.strip()]
    nodata = None
    if md.get(PENDING_NODATA) not in (None, ""):
        raw = md[PENDING_NODATA]
        nodata = PENDING_NODATA_AUTO if raw == PENDING_NODATA_AUTO else float(raw)
    srid = int(md[PENDING_SRID]) if md.get(PENDING_SRID) not in (None, "") else None
    crs_str = md[PENDING_CRS] if md.get(PENDING_CRS) not in (None, "") else None
    return bands, nodata, srid, crs_str


def _has_pending(metadata) -> bool:
    """True when the tile metadata records a pending band-select, nodata, SRID or CRS
    instruction (see :func:`_parse_pending`)."""
    return any(v is not None for v in _parse_pending(metadata))


def _pending_nodata_value(nodata, dtype_str) -> Optional[float]:
    """Value to stamp for a pending nodata on a source that declares none.

    ``"auto"`` resolves to the dtype's fallback (``_nodata.fallback_nodata``, the
    heavyweight tier's ``getNoDataConstant``); a numeric value is used as given.
    Returns None when the value does not fit the dtype (nodata stays unset).
    """
    value = _nd.fallback_nodata(dtype_str) if nodata == PENDING_NODATA_AUTO else nodata
    return value if _nd.nodata_fits_dtype(value, dtype_str) else None


def _without_pending(metadata):
    """Metadata map with all pending_* keys removed (consumed on materialization)."""
    return {k: v for k, v in (metadata or {}).items() if k not in _PENDING_KEYS}


def _epsg_of(crs) -> Optional[int]:
    """Parse 'EPSG:3857' / '3857' -> 3857; None if not a plain EPSG code."""
    s = str(crs).strip().upper()
    if s.startswith("EPSG:"):
        s = s[5:]
    try:
        return int(s)
    except ValueError:
        return None


def _selected_labels(src, indexes):
    """The colour interpretation a window of *src* is written with: its own for all its bands,
    or for the band subset *indexes* (1-based) by the band-subset rule
    (``_nodata.subset_colorinterp``)."""
    if not indexes:
        return list(src.colorinterp)
    return _nd.subset_colorinterp(src.colorinterp, indexes)


def _own_mask_use(src, profile, pending_nodata):
    """How a window of *src* carries the source's own mask band: ``(has_mask, as_nodata)``.

    ``has_mask`` is True for a source masked by its own per-dataset mask band, an internal
    or external mask as JPEG/YCbCr imagery often has (``_nodata.has_own_mask``); an alpha
    band is an ordinary band and needs nothing. Pixels alone do not carry that mask, so a
    window written without it returns every masked pixel as valid.

    ``as_nodata`` is True when a NoData is stamped on the window by a pending
    ``rst_initnodata`` (*pending_nodata* set and *profile* holds a NoData): the masked
    pixels then take that value and no mask is written, as eager ``edit.init_nodata``
    does. Otherwise the mask is written with the window as its own mask band (the
    source's mask, as the bytes of the whole file hold it).
    """
    if not _nd.has_own_mask(src):
        return False, False
    return True, pending_nodata is not None and profile.get("nodata") is not None


def _window_mask(src, window, data, profile, pending_nodata, mark_masked=False):
    """The window's mask band to write with *data*, or None; marks NoData in place.

    See :func:`_own_mask_use`. A pending ``rst_initnodata`` that stamps a NoData sets the
    masked pixels of *data* to it (and returns None). ``mark_masked`` also sets them to
    the NoData the window declares, where a mask is written: a warp ignores a mask band
    once a NoData is set, so the pixels themselves must say they are NoData.
    """
    has_mask, as_nodata = _own_mask_use(src, profile, pending_nodata)
    if not has_mask:
        return None
    # Memory: an own-mask source costs one uint8 per window pixel for the mask, and the
    # boolean ``mask == 0`` below is a second one, next to the window's pixels. A source
    # without an own mask pays nothing.
    mask = src.read_masks(1, window=window)
    if as_nodata or (mark_masked and profile.get("nodata") is not None):
        data[:, mask == 0] = profile["nodata"]
    return None if as_nodata else mask


def _window_dataset_bytes(
    src, window: Window, pending=(None, None, None, None), mark_masked: bool = False
) -> bytes:
    """Read one window into standalone GTiff bytes, applying pending instructions.

    The window is decoded whole into memory, so it is refused over the read cap
    (``budget.WindowOverReadCap``, a ``ValueError`` with the reason and Fix every level gives)
    before a pixel is read.

    pending = (bands|None, nodata|None, srid|None, crs_str|None); applied in
    fixed order: band-select -> nodata -> CRS relabel (crs_str supersedes srid).

    Nodata "ensure/preserve" semantics (matches edit.init_nodata):
    - If the source already carries a nodata value, PRESERVE it (do not override
      with the pending default).
    - If the source has no nodata AND the pending default fits the output dtype
      range, set it.
    - If the source has no nodata AND the pending default does NOT fit the dtype
      (e.g. -9999 for uint16), leave nodata unset rather than writing an invalid
      value.

    A source's own mask band (``_nodata.has_own_mask``) comes with the window, as the
    bytes of the whole file hold it, so a masked pixel stays invalid. Where a pending
    ``rst_initnodata`` stamps a NoData the masked pixels take it instead, as in eager
    ``edit.init_nodata`` (see :func:`_own_mask_use`). ``mark_masked``, for a window that is
    about to be warped, also sets the masked pixels to a declared NoData.
    """
    # Unpack — tolerate the legacy 3-tuple form (srid only, no crs_str).
    if len(pending) == 4:
        bands, nodata, srid, crs_str = pending
    else:
        bands, nodata, srid = pending
        crs_str = None
    indexes = bands if bands else None  # rasterio: 1-based band list or None=all
    # The window is about to be decoded whole into memory: a virtual tile carries no bytes for the read cap's gate
    # (``_serde.open_tile``) to judge, so it is judged here, from the header, for the bands that are read.
    for b in bands or ():
        # a band the file lacks is refused as rasterio's read refuses it, before the cap indexes the header with it
        # (band 0 or a negative one would index from the end, and 9 of 3 would end in "tuple index out of range")
        if not 1 <= b <= src.count:
            raise IndexError(f"band index {b} out of range (not in {src.indexes})")
    refuse_window_over_cap(
        window.width,
        window.height,
        [src.dtypes[b - 1] for b in bands] if bands else src.dtypes,
    )
    # src.read with indexes as a list always returns 3D (bands, h, w); the
    # 2D-collapse path is unreachable here and has been removed.
    data = src.read(window=window, indexes=indexes)
    profile = _comp.source_profile(src.profile)
    count = len(bands) if bands else src.count
    profile.update(
        driver="GTiff",
        height=int(window.height),
        width=int(window.width),
        count=count,
        transform=src.window_transform(window),
    )
    if nodata is not None:
        if src.nodata is not None:
            # Source already has a nodata value: preserve it (pending_nodata
            # means "ensure exists", not "force override").
            profile["nodata"] = src.nodata
        else:
            # Source has no nodata: apply the pending value ("auto" -> the dtype's
            # fallback) only if it fits.
            out_dtype = profile.get("dtype", src.dtypes[0])
            value = _pending_nodata_value(nodata, out_dtype)
            if value is not None:
                profile["nodata"] = value
            # else: value doesn't fit the dtype; leave nodata unset.
    # CRS relabel: pending_crs (full string) supersedes pending_srid.
    if crs_str is not None:
        from databricks.labs.gbx.pyrx.core.crs import resolve_crs

        profile["crs"] = resolve_crs(crs_str)
    elif srid is not None:
        from databricks.labs.gbx.pyrx.core.crs import resolve_crs as _resolve

        profile["crs"] = _resolve(
            srid
        )  # epsg/esri classification, not lenient from_epsg
    mask = _window_mask(src, window, data, profile, nodata, mark_masked)
    # Route through the compression authority: ZSTD + dtype-predictor baseline.
    return _comp.write_gtiff(
        profile, data, alpha_like=_selected_labels(src, indexes), mask=mask
    )


def _warped_mask(wds, vrt):
    """The own mask band of *wds* warped like the pixels of *vrt*: ``(rows, cols)`` uint8.

    See :func:`warp.warped_own_mask`: the mask is warped as data onto the grid of *vrt*,
    so it lands where the pixels do, and a pixel no source pixel maps to stays valid.
    """
    return _warp.warped_own_mask(
        wds,
        dst_crs=vrt.crs,
        transform=vrt.transform,
        width=vrt.width,
        height=vrt.height,
    )


def _warp_bytes(win_bytes: bytes, want_crs) -> bytes:
    """Reproject standalone window bytes to *want_crs*; return GTiff bytes.

    *want_crs* is anything ``WarpedVRT`` takes: an ``"EPSG:n"`` string or a rasterio CRS.
    The window's own mask band (see :func:`_window_dataset_bytes`) goes through the warp
    with the pixels: where the window declares a NoData its masked pixels were set to it
    and the warp carries it; without one the mask is warped to the output grid and
    written as the output's own mask band.
    """
    with MemoryFile(win_bytes) as mf, open_bytes(mf) as wds:
        mask_band = _nd.has_own_mask(wds) and wds.nodata is None
        with WarpedVRT(wds, crs=want_crs) as vrt:
            prof = _comp.source_profile(vrt.profile)
            prof.update(driver="GTiff")
            data = vrt.read()
            mask = _warped_mask(wds, vrt) if mask_band else None
            # Route through the compression authority for the reprojected output.
            return _comp.write_gtiff(prof, data, alpha_like=wds.colorinterp, mask=mask)


def _warp_window_bytes(
    src, window: Window, want_epsg: int, pending=(None, None, None)
) -> bytes:
    """Materialize a window, lazily reproject it to want_epsg, return GTiff bytes."""
    win_bytes = _window_dataset_bytes(src, window, pending=pending, mark_masked=True)
    return _warp_bytes(win_bytes, f"EPSG:{want_epsg}")


def _warp_window_bytes_crs(
    src, window: Window, want_crs, pending=(None, None, None, None)
) -> bytes:
    """Materialize a window, lazily reproject it to a CRS object, return GTiff bytes.

    Like ``_warp_window_bytes`` but accepts any rasterio CRS object (not just an
    EPSG int), so non-EPSG targets (ESRI:54008, WKT, PROJ4) work correctly.
    ``want_crs`` must be a ``rasterio.crs.CRS`` instance.
    """
    win_bytes = _window_dataset_bytes(src, window, pending=pending, mark_masked=True)
    return _warp_bytes(win_bytes, want_crs)


def _warp_pending(tile: VirtualTile, src) -> bool:
    """True when *tile*'s target ``crs`` asks for a reprojection of its source *src*.

    The rule ``open_tile`` applies: the target is compared with the source's CRS, or with
    the CRS a pending ``rst_setsrid`` relabels it to; a target the source already has
    asks for nothing.
    """
    if not tile.crs:
        return False
    from databricks.labs.gbx.core.crs import authority_srid_of

    _, _, pending_srid, _ = _parse_pending(tile.metadata)
    want = _epsg_of(tile.crs)
    if want is not None:
        effective = (
            pending_srid if pending_srid is not None else authority_srid_of(src.crs)
        )
        return want != effective
    from databricks.labs.gbx.pyrx.core.crs import resolve_crs

    effective_crs = resolve_crs(pending_srid) if pending_srid is not None else src.crs
    return effective_crs is None or effective_crs != resolve_crs(tile.crs)


def _tile_window_bytes(tile: VirtualTile, src, window: Window, pending) -> bytes:
    """GTiff bytes of *window* of *src* with *tile*'s pending instructions applied,
    reprojected to the tile's target ``crs`` when :func:`_warp_pending` says it differs.

    The one place that decides between the plain, EPSG-warp and CRS-object-warp reads.
    """
    if not _warp_pending(tile, src):
        return _window_dataset_bytes(src, window, pending=pending)
    want = _epsg_of(tile.crs)
    if want is not None:
        return _warp_window_bytes(src, window, want, pending=pending)
    # Non-EPSG target (e.g. 'ESRI:54008', WKT, PROJ4): resolve to a CRS object.
    from databricks.labs.gbx.pyrx.core.crs import resolve_crs

    return _warp_window_bytes_crs(src, window, resolve_crs(tile.crs), pending=pending)


def _zarr_tile_bytes(tile: VirtualTile, pending) -> bytes:
    """GTiff bytes of a Zarr-backed tile with its pending instructions applied (not its clip).

    The store's window is decoded into standalone GTiff bytes (``zarr_tile_dataset_bytes``);
    from there the tile is a window of a file: pending band-select / NoData / SRID
    instructions and a target ``crs`` apply to those bytes as :func:`_tile_window_bytes`
    applies them to a window of a source.
    """
    data = _zarr_tiles.zarr_tile_dataset_bytes(tile)
    if not _has_pending(tile.metadata) and not tile.crs:
        return data  # nothing to apply
    with MemoryFile(data) as mf, open_bytes(mf) as src:
        window = Window(0, 0, src.width, src.height)
        return _tile_window_bytes(tile, src, window, pending)


def _clip_bytes(tile_bytes: bytes, tile: VirtualTile) -> bytes:
    """``tile_bytes`` clipped to the tile's ``clip_polygon`` (a disjoint clip: a 1x1 NoData)."""
    with MemoryFile(tile_bytes) as mf, open_bytes(mf) as wds:
        clipped = _clip.clip_dataset(wds, tile.clip_polygon, tile.clip_crs)
        return _empty_dataset_bytes(wds) if clipped is None else clipped


def _empty_dataset_bytes(ref) -> bytes:
    """A valid 1x1 NoData GTiff mirroring ref's band count / dtype (disjoint clip).

    Built from a CLEAN minimal profile — the source's tiling keys
    (tiled/blockxsize/blockysize) make no sense at 1x1 and copying them risks a
    GDAL GTiff-creation warning/error, so they are deliberately dropped.
    """
    # An alpha band marks the pixel transparent (0) by itself: a NoData declared over it
    # would shadow it.
    nodata = (
        ref.nodata if ref.nodata is not None else (None if _nd.has_alpha(ref) else 0)
    )
    dtype = ref.dtypes[0]
    profile = dict(
        driver="GTiff",
        width=1,
        height=1,
        count=ref.count,
        dtype=dtype,
        crs=ref.crs,
        nodata=nodata,
        transform=ref.transform,  # source origin; valid georeference for the 1x1
    )
    # 1x1 tile: decoded_bytes is tiny; auto picks the highest level (fast, negligible).
    decoded_bytes = ref.count * 1 * 1 * np.dtype(dtype).itemsize
    profile.update(
        _comp.creation_opts(dtype, decoded_bytes=decoded_bytes, compress="auto")
    )
    arr = np.full((ref.count, 1, 1), 0 if nodata is None else nodata, dtype=dtype)
    with MemoryFile() as mf:
        with mf.open(**profile) as dst:
            _comp.match_alpha(dst, ref.colorinterp)
            dst.write(arr)
        return mf.read()


def _open_bytes(stack: ExitStack, raster_bytes: bytes) -> DatasetReader:
    """Open standalone raster bytes on the stack so it lives until the stack exits."""
    mf = stack.enter_context(MemoryFile(raster_bytes))
    return stack.enter_context(open_bytes(mf))


@contextmanager
def open_tile(
    tile: VirtualTile, file_ref=None, gate: bool = True
) -> Iterator[DatasetReader]:
    # 1. raster present: the bytes ARE the result; provenance fields are ignored
    #    (including any bogus path). Delegate to the v1 bytes contextmanager.
    #    ``gate=False`` lifts the decoded-size gate of the bytes open (see ``_serde.open_tile``).
    if tile.raster is not None:
        with _serde.open_tile(tile.raster, gate=gate) as ds:
            yield ds
        return

    # 2. virtual: try FILE windowed-read first (if file_ref provided), else stage
    #    path locally and read the window with optional warp + clip.
    with ExitStack() as stack:
        pending = _parse_pending(tile.metadata)

        # Zarr-backed tile: its window is decoded from the store (tile.path is the store,
        # not a raster to open), then the pending instructions and the clip apply as for a
        # window of a file.
        if _zarr_tiles.is_zarr_tile(tile):
            data = _zarr_tile_bytes(tile, pending)
            if tile.clip_polygon is not None:
                data = _clip_bytes(data, tile)
            yield _open_bytes(stack, data)
            return

        # FILE branch: try windowed read via FileRef (avoids staging the full file).
        # A FileRef is a handle to the same source file — it does NOT reproject
        # or clip.  This fast-path only applies for the no-clip AND no-warp case:
        #   - clip_polygon is not None → fall through; local-path branch clips.
        #   - warp needed → open_windowed_via_fileref raises FileRefReadError → fall through.
        # On any FileRefReadError fall through to the local-path branch below.
        if file_ref is not None and tile.clip_polygon is None:
            try:
                from databricks.labs.gbx.pyrx._file_ref import (
                    FileRefReadError,
                    open_windowed_via_fileref,
                )

                with open_windowed_via_fileref(
                    file_ref, tile.window, pending, tile_crs=tile.crs
                ) as ds:
                    yield ds
                return
            except FileRefReadError:
                pass  # fall through to local-path branch

        # Local-path branch: shared helper handles file_ref degradation
        # (as_local_file → tile.path) and today's plain tile.path read (file_ref=None).
        local_path = _resolve_local_or_windowed(
            tile, file_ref, stack, held_ok=file_ref is None
        )

        # a VRT in a Spark worker is the task's held source (_held_vrt): its header and the members GDAL opened stay
        # open for the next tile of the same mosaic
        held = _held_vrt(local_path) if file_ref is None else None
        with held if held is not None else open_raster(local_path) as src:
            # Resolve window=None → full extent, mirroring open_header() semantics.
            if tile.window is None:
                window = Window(0, 0, src.width, src.height)
            else:
                c, r, w, h = tile.window
                window = Window(c, r, w, h)
            # The pending_srid relabel counts as the source's CRS in the warp
            # decision (see _warp_pending): a tile with pending_srid=3857 and
            # crs=4326 is warped although the file itself is 4326.
            # a pixel read is where GDAL stops a raw band or a pipeline nested in the VRT: its refusal names the reason
            with refusals_named(f"the tile {tile.path}"):
                tile_bytes = _tile_window_bytes(tile, src, window, pending)
        # src is closed here; we hold only standalone bytes.

        wds = _open_bytes(stack, tile_bytes)
        if tile.clip_polygon is None:
            yield wds
            return

        clipped = _clip.clip_dataset(wds, tile.clip_polygon, tile.clip_crs)
        if clipped is None:  # disjoint -> valid empty NoData dataset, not an error
            yield _open_bytes(stack, _empty_dataset_bytes(wds))
        else:
            yield _open_bytes(stack, clipped)


def _resolve_local_or_windowed(
    tile: VirtualTile, file_ref, stack: ExitStack, held_ok: bool = False
) -> str:
    """Shared local-path resolver for open_tile, _open, and open_header.

    Returns a staged local path ready for rasterio.open, registering cleanup on
    ``stack`` if ``_stage_local_if_needed`` produced a temp file:

    - ``file_ref`` provided: try ``file_ref.as_local_file()`` first; fall back to
      ``tile.path`` if ``as_local_file`` raises.
    - ``file_ref`` is None: ``tile.path`` directly (today's behavior, unchanged).

    This helper covers the *fallback / degradation* path.  The FILE-first windowed
    read (``open_windowed_via_fileref``) is handled inline by ``open_tile`` before
    this helper is called; if the FILE attempt succeeds, this helper is never
    reached.

    ``held_ok``: the caller opens a VRT through its held source (:func:`_held_vrt`), so a VRT path is returned as it
    is, without the probe a Volume path gets here.
    """
    raw = None
    # the reader's count of files in the tile's folder: lets open_raster skip listing a
    # folder past GDAL's listing limit (a hint only; see _env.note_folder_files)
    note_tile_hints(tile.path, tile.metadata)
    if file_ref is not None:
        try:
            raw = file_ref.as_local_file()
        except Exception:
            raw = None
    if raw is None:
        # the dbfs:/ and file:/ spellings name the local (FUSE) path GDAL opens; the path is data, so the opener
        # (open_raster -> open_data, or the engine's virtual_source) judges it with the remote-path gate
        raw = to_local_path(tile.path)
    if held_ok and _is_vrt_path(raw) and _holds_vrts():
        # the caller reads a VRT here through its held source (_held_vrt), whose opener checks it (and stages it
        # where it must) once: no probe a call
        return raw
    local_path, is_temp = _stage_local_if_needed(raw)
    if is_temp:
        stack.callback(remove_staged, local_path)
    return local_path


def _to_virtual_tile(tile) -> VirtualTile:
    """Normalize any tile shape to VirtualTile.

    Accepted shapes:
    - ``VirtualTile`` → passthrough.
    - ``bytes`` / ``bytearray`` → materialized tile with ``cellid=0``.
    - dict/Row with a ``path`` or ``window`` key → v2 struct (``VirtualTile.from_row``).
    - dict/Row with a ``raster`` key (no ``path``) → v1 struct (``VirtualTile.from_v1``).
    """
    if isinstance(tile, VirtualTile):
        return tile
    if isinstance(tile, (bytes, bytearray)):
        return VirtualTile(cellid=0, raster=bytes(tile))
    d = tile.asDict() if hasattr(tile, "asDict") else dict(tile)
    if "path" in d or "window" in d:
        return VirtualTile.from_row(d)
    return VirtualTile.from_v1(d.get("cellid", 0), d["raster"], d.get("metadata"))


@contextmanager
def _open(tile, file_ref=None, gate=True):
    """Context manager that yields an open ``DatasetReader`` for any tile shape.

    Accepts a ``VirtualTile``, raw bytes/bytearray, a v1 dict/Row
    ``{cellid, raster, metadata}``, or a v2 dict/Row (9-field struct).
    Normalises to ``VirtualTile`` via ``_to_virtual_tile`` then delegates to
    ``open_tile``; all lifecycle management (MemoryFile, staged temps) is
    handled there.

    ``file_ref``: optional FileRef for FILE-type windowed reads; threaded through
    to ``open_tile``.  Defaults to None (today's behaviour, unchanged).

    ``gate``: False lifts the decoded-size gate of a materialized tile's bytes (see ``_serde.open_tile``): for
    a caller that never decodes the whole tile. It does not lift the gate of a virtual tile, whose window is
    decoded here whatever the caller does with it (see ``_window_dataset_bytes``); a caller that cuts windows
    from a virtual tile opens it with :func:`open_tile_windows`.
    """
    with open_tile(_to_virtual_tile(tile), file_ref=file_ref, gate=gate) as ds:
        yield ds


@contextmanager
def open_source(tile):
    """Yield the dataset a tile *is*, as GDAL opens it: a virtual tile's file whole, a materialized tile's bytes as
    their own driver. No window, clip or pending instruction is applied, and nothing is copied to GeoTIFF, so a
    container (a NetCDF or HDF file) keeps its subdatasets. For the one op that reads them (``rst_getsubdataset``).
    """
    import warnings

    from rasterio.errors import NotGeoreferencedWarning

    vt = _to_virtual_tile(tile)
    with warnings.catch_warnings():
        # a container has no georeferencing of its own (its subdatasets have): the warning on opening it is noise
        warnings.simplefilter("ignore", NotGeoreferencedWarning)
        if vt.raster is not None:
            with _serde.open_tile(vt.raster) as ds:
                yield ds
            return
        with ExitStack() as stack:
            with open_raster(_resolve_local_or_windowed(vt, None, stack)) as src:
                yield src


# What :func:`with_plain_window` returns for a tile it does not take.
NOT_PLAIN = object()


def with_plain_window(tile, file_ref, fn):
    """``fn(src, window)`` for a virtual tile that is nothing but a window of a file, else ``NOT_PLAIN``.

    ``src`` is the open source file and ``window`` the tile's ``rasterio`` window of it (the
    whole file for a tile without one). Nothing is copied out of the file first: the
    ordinary open (:func:`open_tile`) reads the window whole, encodes it as GeoTIFF bytes and
    opens those again, which holds the window three times over (as pixels, as bytes and as
    the second open's copy) and spends the encode, before the function has used one pixel.
    A function that can work from ``src`` and a window (a warp) calls this instead.

    A tile is plain when it has pixels to read from a file and no instruction to apply to
    them: no bytes, no FILE reference, no clip, no target ``crs``, no pending instruction,
    and not a Zarr tile; and when its window lies inside the file and ``warp.window_reprojectable``
    holds for it. For any other tile the result is ``NOT_PLAIN`` and the caller opens the
    tile with :func:`_open`, as it did.
    """
    vt = _to_virtual_tile(tile)
    if (
        vt.raster is not None
        or file_ref is not None
        or vt.clip_polygon is not None
        or vt.crs
        or _has_pending(vt.metadata)
        or _zarr_tiles.is_zarr_tile(vt)
    ):
        return NOT_PLAIN
    with ExitStack() as stack:
        local_path = _resolve_local_or_windowed(vt, None, stack)
        with open_raster(local_path) as src:
            if vt.window is None:
                window = Window(0, 0, src.width, src.height)
            else:
                c, r, w, h = vt.window
                window = Window(c, r, w, h)
                if (
                    min(c, r) < 0
                    or min(w, h) <= 0
                    or c + w > src.width
                    or r + h > src.height
                ):
                    return NOT_PLAIN
            if not _warp.window_reprojectable(src, window):
                return NOT_PLAIN
            # a pixel read is where GDAL stops a raw band or a pipeline nested in the VRT: its refusal names the reason
            with refusals_named(f"the tile {vt.path}"):
                return fn(src, window)


@contextmanager
def _open_all(tiles):
    """Context manager that yields a list of open ``DatasetReader`` objects.

    Opens each tile in *tiles* under a single ``ExitStack`` so all datasets
    stay valid for the caller's entire ``with`` block and are closed together
    on exit. Useful for multi-input operations (map-algebra, aggregation).
    """
    with ExitStack() as stack:
        yield [stack.enter_context(_open(t)) for t in tiles]


class _WindowHeaderView(TransformMethodsMixin):
    """Read-free header view of a source dataset restricted to a sub-window.

    Presents the window-varying fields (``width``, ``height``, ``transform``,
    ``bounds``, ``profile``) as the sub-window's values, computed purely from the
    source header + the window offset/size (no pixel I/O). Every other attribute
    (``crs``, ``count``, ``nodata``, ``dtypes``, ``driver``, ``tags()``,
    ``subdatasets``, ...) proxies straight through to the source dataset via
    ``__getattr__`` — those are window-invariant. ``xy`` and ``index`` are the window's own
    (they map through the window's ``transform``, not the source's), so a coordinate
    accessor answers for the window as it does for the window's bytes. ``read`` is intentionally NOT
    proxied: this view exists precisely to avoid materialising pixels.

    Optional ``pending_count``, ``pending_crs``, and ``pending_nodata`` override
    ``count``, ``crs``, and ``nodata`` to reflect pending band-select, setsrid,
    and init_nodata instructions recorded on the tile.

    For ``pending_nodata``: the same ensure/preserve+dtype-fit logic as
    open_tile applies — if the source already has nodata, source value is
    preserved; if the source has no nodata and the pending value fits the dtype,
    it is shown; otherwise source nodata (None) is preserved.
    """

    def __init__(
        self,
        src,
        window: Window,
        pending_count=None,
        pending_crs=None,
        pending_nodata=None,
    ):
        self._src = src
        self._window = window
        self._transform = src.window_transform(window)
        # Bounds of the window in the source CRS, derived from the source
        # transform + window (no read).
        left, bottom, right, top = rasterio.windows.bounds(window, src.transform)
        self._bounds = BoundingBox(left, bottom, right, top)
        self._pending_count = pending_count
        self._pending_crs = pending_crs
        # Resolve nodata once at construction (no pixel I/O needed).
        if src.nodata is not None:
            # Source already has nodata: preserve it.
            self._resolved_nodata = src.nodata
        elif pending_nodata is not None:
            # Source has no nodata: apply the pending value ("auto" -> the
            # dtype's fallback) only if it fits.
            self._resolved_nodata = _pending_nodata_value(pending_nodata, src.dtypes[0])
        else:
            self._resolved_nodata = None
        self._has_nodata_override = pending_nodata is not None and src.nodata is None

    @property
    def width(self) -> int:
        return int(self._window.width)

    @property
    def height(self) -> int:
        return int(self._window.height)

    @property
    def transform(self):
        return self._transform

    @property
    def bounds(self) -> BoundingBox:
        return self._bounds

    @property
    def count(self) -> int:
        if self._pending_count is not None:
            return self._pending_count
        return self._src.count

    @property
    def crs(self):
        if self._pending_crs is not None:
            return self._pending_crs
        return self._src.crs

    @property
    def nodata(self):
        if self._has_nodata_override:
            return self._resolved_nodata
        return self._src.nodata

    @property
    def profile(self):
        prof = self._src.profile.copy()
        prof.update(
            width=int(self._window.width),
            height=int(self._window.height),
            transform=self._transform,
        )
        if self._pending_count is not None:
            prof["count"] = self._pending_count
        if self._pending_crs is not None:
            prof["crs"] = self._pending_crs
        if self._has_nodata_override:
            prof["nodata"] = self._resolved_nodata
        return prof

    def __getattr__(self, name):
        # Window-invariant attributes/methods proxy to the source dataset. Guard
        # against read to keep the view header-only.
        if name == "read":
            raise AttributeError(
                "_WindowHeaderView is header-only; pixel reads are not supported"
            )
        return getattr(self._src, name)


def _is_full_extent(window, src) -> bool:
    """True if ``window`` (col, row, w, h) covers the full source extent."""
    c, r, w, h = window
    return c == 0 and r == 0 and w == src.width and h == src.height


def _header_pending(metadata):
    """``(bands|None, pending_crs|None, pending_nodata|None)``: what a view of a source
    presents for the tile's pending instructions (see :class:`_WindowHeaderView`).

    ``pending_crs`` is the resolved CRS a pending ``rst_setsrid`` relabels the source to
    (``pending_crs`` supersedes ``pending_srid``). ``pending_nodata`` is the raw pending
    value: the view applies the same ensure/preserve and dtype-fit rule as
    ``_window_dataset_bytes``, so a view and the window's pixels agree on NoData.
    """
    bands, nodata, srid, crs_str = _parse_pending(metadata)
    pending_crs = None
    if crs_str is not None or srid is not None:
        from databricks.labs.gbx.pyrx.core.crs import resolve_crs

        pending_crs = resolve_crs(crs_str if crs_str is not None else srid)
    return bands, pending_crs, nodata


@contextmanager
def open_header(tile, file_ref=None) -> Iterator[DatasetReader]:
    """Context manager yielding an open dataset for **header/metadata access only**.

    Unlike ``open_tile`` / ``_open``, this function never materialises a pixel
    window.  Callers may safely inspect ``.width``, ``.height``, ``.crs``,
    ``.transform``, ``.bounds``, ``.profile``, etc.  They must NOT call
    ``ds.read()`` — that would materialise pixels and defeats the purpose.

    Accepted tile shapes:
    - bytes / bytearray / v1 dict (``raster`` set) → open the bytes via the
      MemoryFile path (``_open``).  The bytes already contain the full result so
      header is trivially available; no window read is performed by this call.
    - virtual dict / v2 struct / VirtualTile (``raster`` None) → resolve local
      path via ``_resolve_local_or_windowed`` (uses ``file_ref.as_local_file()``
      if provided, else ``tile.path``; handles staging for /Volumes paths), then
      open the source file with a plain ``rasterio.open`` (lazy, no pixel I/O).
      If the tile carries a sub-window (present AND not the full source extent),
      yield a read-free ``_WindowHeaderView`` whose
      ``width``/``height``/``transform``/``bounds``/``profile`` reflect the WINDOW
      (consistent with the pixel path and the materialized-equivalent tile) while
      other fields proxy the source. For a whole-file window (None or == full
      extent) yield the source dataset directly. The ExitStack cleans up the
      staged temp on exit.

    ``file_ref``: optional FileRef for FILE-type reads.  For header-only reads,
    ``file_ref.as_local_file()`` is tried (avoids re-implementing pixel
    materialisation); falls back to ``tile.path`` if that raises.  Defaults to
    None (today's behaviour, unchanged).
    """
    vt = _to_virtual_tile(tile)

    if not vt.is_virtual():
        # Bytes path: no pixel read is performed here, so the decoded-size gate (a pixel reader's) does not apply:
        # a tile too large to read still has a width, a CRS and a format.
        with open_tile(vt, gate=False) as ds:
            yield ds
        return

    # Virtual path: open the source header — no window read in either branch.
    with ExitStack() as stack:
        if _zarr_tiles.is_zarr_tile(vt):
            # the header of the tile's plane, from its metadata: no chunk is read, and
            # vt.window below picks the tile's part of it, as for a file
            src = _zarr_tiles.zarr_tile_header_view(vt)
        else:
            local_path = _resolve_local_or_windowed(
                vt, file_ref, stack, held_ok=file_ref is None
            )
            held = _held_vrt(local_path) if file_ref is None else None
            src = stack.enter_context(
                held if held is not None else open_raster(local_path)
            )

        # Parse pending instructions to reflect band-select / setsrid / nodata in header.
        bands, pending_crs, pending_nodata = _header_pending(vt.metadata)
        pending_count = len(bands) if bands else None

        any_pending = (
            pending_count is not None
            or pending_crs is not None
            or pending_nodata is not None
        )

        if vt.window is None or _is_full_extent(vt.window, src):
            # Whole-file: yield a view that reflects pending overrides but
            # otherwise proxies the source directly.
            if not any_pending:
                yield src
            else:
                # Re-use _WindowHeaderView with the full-source window to get
                # the pending overrides; width/height/transform/bounds are
                # identical to the source for a whole-file window.
                full_window = Window(0, 0, src.width, src.height)
                yield _WindowHeaderView(
                    src,
                    full_window,
                    pending_count=pending_count,
                    pending_crs=pending_crs,
                    pending_nodata=pending_nodata,
                )
        else:
            # Sub-window: present the window's dims/extent + pending overrides.
            c, r, w, h = vt.window
            yield _WindowHeaderView(
                src,
                Window(c, r, w, h),
                pending_count=pending_count,
                pending_crs=pending_crs,
                pending_nodata=pending_nodata,
            )


# ---------------------------------------------------------------------------
# Point reads: the pixels of a virtual tile at a few points (rst_sample)
# ---------------------------------------------------------------------------


def _task_attempt_id():
    """The attempt id of the Spark task this code runs in, or None outside a task."""
    try:
        from pyspark import TaskContext

        ctx = TaskContext.get()
    except Exception:  # noqa: BLE001 - no pyspark, or not in a Spark task
        return None
    return None if ctx is None else ctx.taskAttemptId()


def _in_spark_worker() -> bool:
    """Whether this process is a PySpark Python worker (``pyspark.worker`` runs its UDFs), not a driver."""
    import sys

    return "pyspark.worker" in sys.modules


def _file_identity(path: str):
    """``(st_ino, st_size, st_mtime_ns, st_ctime_ns)`` of *path*, or None when it cannot be stat'ed (a URL, a vsi path):
    a held source is used again only while its file is the same one. The inode catches an atomic replace, and the
    change time a rewrite that kept the size and set the modification time back (``cp -p``, ``rsync -t``): no user
    can set it."""
    try:
        st = os.stat(path)
    except (OSError, ValueError):
        return None
    return st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns


class _TaskSources:
    """The open sources of virtual tiles, shared by the point reads of one Spark task.

    A scalar UDF is called once a row, so ``rst_sample`` over N points of one file opens
    the file N times unless something outlives the call. Within one task attempt the opened
    sources are held in an ``OpenResourceLRU`` (``ds.file_gbx``: the per-partition LRU of
    the grouped ops, with its opener, which opens a FUSE path once and stages it when direct
    reads fail), keyed by path. A new task attempt closes the last one's sources first. A
    Python worker that sees no task context holds them for the process instead.

    - **Same file only.** A held source is used again only while its file has the same inode, size, modification time
      and change time (one ``os.stat`` a call), so a rewritten or replaced file is opened again. A path that cannot be
      stat'ed is held for a task (the task boundary bounds it) but not for the process: there it is opened per call.
    - **Bounded.** The identities are kept for the held sources only, so they stay as few as the LRU's entries.
    - **Staged copies.** A staged copy of a single-handle file (GTiff, COG) is removed from disk as soon as it is open
      (``unlink_staged``): a PySpark worker ends with ``os._exit``, which runs no ``atexit`` handler, and the operating
      system then releases the handle. A copy of any other driver (netCDF, HDF) must stay on disk while open, so in
      the process scope it is not held: it is closed, and its copy removed, at the end of the call. An eviction and a
      task change close their sources and remove their copies; ``atexit`` does the same at a normal exit.
    - **Threads.** One re-entrant lock is held for a call, from the lookup to the end of the read, so a thread never
      reads a source another thread evicts. A PySpark worker calls its UDF on one thread, so the lock is uncontended.

    Outside a worker (a driver call) each read opens the source and closes it.
    """

    _PROCESS = "process"

    def __init__(self):
        import threading

        self._task = None
        self._lru = None
        self._opener = None
        self._ids = {}
        self._lock = threading.RLock()

    @contextmanager
    def source(self, path: str):
        """Yield the open source at *path*: from the held LRU, or opened for this call. A held source outlives the
        read, so GDAL's network barrier (the scope judged at its open) is this read's (``dataset_barrier``), not one
        the open held for the source's life (``detach_barrier``)."""
        with self._lock:
            with self._source(path) as src:
                detach_barrier(src)
                with dataset_barrier(src):
                    yield src

    @contextmanager
    def _source(self, path: str):
        from databricks.labs.gbx.ds.file_gbx import (
            OpenResourceLRU,
            _lru_sizing,
            _OpenerContext,
        )

        task = _task_attempt_id()
        if task is None and _in_spark_worker():
            task = self._PROCESS
        if task != self._task:
            self.reset()
        ident = _file_identity(path)
        if task is None or (task == self._PROCESS and ident is None):
            opener = _OpenerContext()
            src = opener.open(path)
            try:
                yield src
            finally:
                opener.close(src)
            return
        if self._lru is None:
            from databricks.labs.gbx.pyrx.core.budget import runtime_kind

            # a staged copy comes off the disk once open: the handle outlives the task
            self._opener = _OpenerContext(unlink_staged=True)
            _, max_bytes, max_count = _lru_sizing(runtime_kind() == "serverless")
            self._lru = OpenResourceLRU(
                max_bytes=max_bytes,
                max_count=max_count,
                opener=self._opener.open,
                closer=self._opener.close,
                weigher=self._opener.weigh,
            )
            self._task = task
        if path in self._ids and self._ids[path] != ident:
            self._lru.discard(path)  # the file changed on disk: open it again
        src = self._lru.get(path)
        self._ids[path] = ident
        if len(self._ids) > len(self._lru._store):
            # the evicted sources' identities go with them
            self._ids = {k: v for k, v in self._ids.items() if k in self._lru._store}
        try:
            yield src
        finally:
            if task == self._PROCESS and self._opener.holds_copy_on_disk(src):
                # a staged netCDF/HDF copy stays on disk while open: no task boundary would release it here
                self._lru.discard(path)
                self._ids.pop(path, None)

    def reset(self) -> None:
        """Close every held source (a new task, the end of the worker)."""
        with self._lock:
            if self._lru is not None:
                self._lru.close_all()
            self._lru = None
            self._opener = None
            self._task = None
            self._ids = {}


_TASK_SOURCES = _TaskSources()
atexit.register(_TASK_SOURCES.reset)


def _is_vrt_path(path) -> bool:
    return isinstance(path, str) and path.lower().endswith(".vrt")


def _holds_vrts() -> bool:
    """Whether a VRT read here is held (:func:`_held_vrt`): only in a Spark task, whose end bounds the hold. A Python
    worker with no task context would hold it for its whole life, so it opens the VRT per call instead.
    """
    return _task_attempt_id() is not None


def _held_vrt(local_path):
    """The held open source of the VRT at *local_path* (``_TASK_SOURCES.source``), or None to open it per call.

    A mosaic VRT names many files. Opened per call, each tile of it parses the XML again and opens again the members
    its window reads (their headers and overviews, over FUSE on a Volume): a cost per tile that is not the tile's. A
    VRT read in a Spark task is held for the task instead, as the point reads hold their sources, so the next tile
    of the same mosaic reads from the open dataset: the members GDAL opened stay open in its dataset pool. The held source is used again only while the VRT file has the same
    inode, size, modification time and change time (``_file_identity``); a new task opens it again, so a member
    rewritten in place during a task is read anew only by the next task. With no task context (a driver call, a
    worker outside a task) it is None: opened per call.
    """
    if not _is_vrt_path(local_path) or not _holds_vrts():
        return None
    return _TASK_SOURCES.source(local_path)


class _SizeEstimate:
    """The size ``rst_maketiles`` splits a virtual tile by, for a dataset that reads the tile window by window.

    The split keys on the encoded size of the tile's raster. Where the tile's window and its raster fit the read cap that is
    measured as it always was: the window (and its reprojection) is materialized (``_whole_bytes``) and encoded. Over the cap nothing of the
    kind can happen, so the header bounds it: the decoded size of the raster is no less than its encoded one, so each
    piece of the split stays under the limit (a compressible raster may split into more pieces than its encoded size
    asks for). ``_source_decoded`` is the decoded size of the window as it is read out of its file.
    """

    _whole_bytes = None
    _source_decoded = 0

    def encoded_size_estimate(self) -> int:
        decoded = grid_bytes(self.width, self.height, self.dtypes)
        if (
            self._whole_bytes is None
            or max(self._source_decoded, decoded) > tile_read_cap()
        ):
            return decoded
        with MemoryFile(self._whole_bytes()) as mf, open_bytes(mf) as ds:
            return _tiling._encoded_size_bytes(ds)


class _WindowPointView(_SizeEstimate, _WindowHeaderView):
    """The dataset ``open_tile`` yields for a virtual tile, for reads of a few pixels.

    The header is the window's (``_WindowHeaderView``: dims, transform, and the pending
    band-select / NoData / SRID), ``index`` maps a point to the window's row and column, and
    ``read`` / ``sample`` read the pixels from the source, offset by the window and mapped to
    the selected bands. GDAL then decodes only the blocks that hold the points, where
    ``open_tile`` decodes the whole window and encodes it again as a GeoTIFF. Unmasked reads
    only: a source with its own mask band is not given this view (see :func:`_point_view`).
    """

    def __init__(self, src, window: Window, bands=None, pending_crs=None, nodata=None):
        super().__init__(
            src,
            window,
            pending_count=len(bands) if bands else None,
            pending_crs=pending_crs,
            pending_nodata=nodata,
        )
        self._bands = list(bands) if bands else list(src.indexes)
        self._refusal_what: Optional[str] = None

    @property
    def source_offset(self):
        """``(row_off, col_off, source_width)``: where this view's window starts in the source, and the source's
        width, so a reader can group pixels by the source's blocks."""
        return (
            int(self._window.row_off),
            int(self._window.col_off),
            int(self._src.width),
        )

    @property
    def colorinterp(self):
        # the labels of the selected bands, as the window's own bytes would carry them
        return tuple(_selected_labels(self._src, self._bands))

    def window_transform(self, window):
        """The transform of *window*, a window of THIS view (the source's would place it from the source's origin)."""
        return rasterio.windows.transform(window, self.transform)

    @property
    def indexes(self):
        return tuple(range(1, len(self._bands) + 1))

    @property
    def dtypes(self):
        return tuple(self._src.dtypes[b - 1] for b in self._bands)

    def read(self, indexes=None, window=None, masked=False):
        if masked:
            raise NotImplementedError("_WindowPointView reads unmasked pixels only")
        one = isinstance(indexes, int)
        wanted = self.indexes if indexes is None else [indexes] if one else indexes
        win = window or Window(0, 0, self.width, self.height)
        with ExitStack() as stack:
            if self._refusal_what is not None:
                # a pixel read is where GDAL stops a raw band or a pipeline nested in the VRT
                stack.enter_context(refusals_named(self._refusal_what))
            data = self._src.read(
                [self._bands[i - 1] for i in wanted],
                window=Window(
                    self._window.col_off + win.col_off,
                    self._window.row_off + win.row_off,
                    win.width,
                    win.height,
                ),
            )
        return data[0] if one else data

    def sample(self, xy, indexes=None, masked=False):
        from rasterio.sample import sample_gen

        if masked:
            raise NotImplementedError("_WindowPointView samples unmasked pixels only")
        return sample_gen(self, xy, indexes=indexes)


def _point_view(tile: VirtualTile, src) -> Optional[_WindowPointView]:
    """A :class:`_WindowPointView` of *tile*'s window of the open *src*, or None when the
    window must be materialised: a reprojection is pending (the pixels are a warp's), the
    source has its own mask band (a pending NoData marks its masked pixels), or the window
    is not inside the source."""
    if _warp_pending(tile, src) or _nd.has_own_mask(src):
        return None
    c, r, w, h = tile.window or (0, 0, src.width, src.height)
    if c < 0 or r < 0 or c + w > src.width or r + h > src.height:
        return None
    bands, pending_crs, nodata = _header_pending(tile.metadata)
    return _WindowPointView(src, Window(c, r, w, h), bands, pending_crs, nodata)


def _held_window_bytes(vt: VirtualTile, src) -> bytes:
    """The GTiff bytes of *vt*'s window read from the open *src*, with its pending instructions and warp, as
    :func:`open_tile`'s local-path branch makes them (a clipped tile does not come here).
    """
    pending = _parse_pending(vt.metadata)
    if vt.window is None:
        window = Window(0, 0, src.width, src.height)
    else:
        c, r, w, h = vt.window
        window = Window(c, r, w, h)
    with refusals_named(f"the tile {vt.path}"):
        return _tile_window_bytes(vt, src, window, pending)


@contextmanager
def open_tile_points(tile) -> Iterator:
    """``open_tile`` for an op that reads the pixels at a few points (``rst_sample``).

    Yields what ``open_tile`` would, with the same pixel values at every point: for a
    virtual tile of a file (no clip; no pending reprojection), a :class:`_WindowPointView`
    of its window of the source, so a point costs the read of the block holding it, and the
    source is opened once per Spark task (:class:`_TaskSources`); for one whose window must be
    materialised (a pending warp, an own mask band, a window past the source), that window, read
    from the same held source; for any other tile (materialized, Zarr-backed, clipped),
    ``open_tile`` itself.
    """
    vt = _to_virtual_tile(tile)
    if (
        not vt.is_virtual()
        or _zarr_tiles.is_zarr_tile(vt)
        or vt.clip_polygon is not None
    ):
        with open_tile(vt) as ds:
            yield ds
        return
    note_tile_hints(vt.path, vt.metadata)
    with _TASK_SOURCES.source(vt.path) as src:
        view = _point_view(vt, src)
        if view is not None:
            yield view
            return
        # a pending warp, an own mask band or a window past the source: the window is materialised as open_tile
        # does it, from the held source (no second open of the file per call)
        with ExitStack() as stack:
            yield _open_bytes(stack, _held_window_bytes(vt, src))


def _open_window_source(vt: VirtualTile, file_ref, stack: ExitStack):
    """The open source file of a virtual tile, for reads of its window as they are asked for.

    With a ``file_ref`` the file is read through its stream, as :func:`open_tile`'s FILE branch does (no copy of it
    is staged); a stream that cannot seek, or any failure to open it, takes the local path (``tile.path``, or the
    reference's local file), as there.
    """
    if file_ref is not None:
        try:
            stream = file_ref.open()
            if stream.seekable():
                if hasattr(stream, "close"):
                    stack.callback(stream.close)
                return stack.enter_context(open_data(stream))
        except Exception:  # noqa: BLE001 - the local path below is the degraded read
            pass
    return stack.enter_context(
        open_raster(_resolve_local_or_windowed(vt, file_ref, stack))
    )


class _PieceView(_SizeEstimate):
    """The dataset ``open_tile_windows`` yields for a virtual tile whose raster is made by a pipeline over its window:
    clipped, reprojected, or read from a file with its own mask band.

    It has the tile's final grid (``width`` / ``height``) and makes each window the retile family asks for by running
    the pipeline on that window alone (``piece``: ``Window`` -> GTiff bytes), so no step holds the tile's window whole.
    ``cut_window`` is what ``tiling.cut_window`` calls for it.
    """

    def __init__(self, width: int, height: int, dtypes, piece):
        self.width = int(width)
        self.height = int(height)
        self.dtypes = tuple(dtypes)
        self._piece = piece

    def cut_window(self, win) -> bytes:
        col, row, w, h = (int(v) for v in win)
        with (
            MemoryFile(self._piece(Window(col, row, w, h))) as mf,
            open_bytes(mf) as ds,
        ):
            return _tiling.cut_window(ds, (0, 0, ds.width, ds.height))


def _warp_to_grid(win_bytes: bytes, want_crs, transform, width: int, height: int):
    """``_warp_bytes`` onto a given grid: GTiff bytes of the window bytes reprojected to *want_crs*, laid out as
    *transform*, *width* and *height* say (a piece of the output grid the whole window would be warped onto).
    """
    with MemoryFile(win_bytes) as mf, open_bytes(mf) as wds:
        mask_band = _nd.has_own_mask(wds) and wds.nodata is None
        with WarpedVRT(
            wds, crs=want_crs, transform=transform, width=width, height=height
        ) as vrt:
            prof = _comp.source_profile(vrt.profile)
            prof.update(driver="GTiff")
            data = vrt.read()
            mask = _warped_mask(wds, vrt) if mask_band else None
            return _comp.write_gtiff(prof, data, alpha_like=wds.colorinterp, mask=mask)


def _source_region(piece: Window, grid, dst_crs, src_crs, src_transform, size):
    """The part of a window ``size`` = ``(width, height)`` that a warp onto *piece* of the output grid *grid* reads:
    the piece's footprint in the source, a few pixels wider; a 1 x 1 window where it misses the source (the piece is
    all fill). The whole window when the footprint cannot be worked out."""
    width, height = size
    try:
        left, bottom, right, top = rasterio.warp.transform_bounds(
            dst_crs,
            src_crs,
            *rasterio.windows.bounds(piece, grid),
            densify_pts=21,
        )
        win = rasterio.windows.from_bounds(left, bottom, right, top, src_transform)
        c0 = max(0, math.floor(win.col_off) - 2)
        r0 = max(0, math.floor(win.row_off) - 2)
        c1 = min(width, math.ceil(win.col_off + win.width) + 2)
        r1 = min(height, math.ceil(win.row_off + win.height) + 2)
    except (
        Exception
    ):  # noqa: BLE001 - a footprint that cannot be worked out is read whole (and judged)
        return Window(0, 0, width, height)
    if c1 <= c0 or r1 <= r0:
        return Window(0, 0, 1, 1)
    return Window(c0, r0, c1 - c0, r1 - r0)


def _staged_view(vt: VirtualTile, src) -> Optional[_PieceView]:
    """A :class:`_PieceView` of *vt* over the open *src*, or None when the tile cannot be made window by window.

    The pipeline is the one :func:`open_tile` runs on the whole window, run on a window of its output: read the
    tile's window (band-select, NoData, CRS relabel, own mask band), warp it to the tile's target ``crs``, clip it to
    the tile's polygon. Each step reads a window that depends only on the piece asked for, so the piece costs its own
    pixels (plus the margin a warp reads around them):

    - a reprojection is the warp of the part of the source window the piece covers, onto the piece of the output
      grid (``calculate_default_transform`` of the window, the grid the whole warp is laid out on);
    - a clip is cropped as a whole (the window of the polygon in the grid it clips, from the header) and each piece
      is masked by the polygon alone; a polygon that misses the raster gives the one NoData pixel ``open_tile`` gives.

    None (the caller opens the tile whole, and the read cap judges it) for a tile the read cap lets be decoded whole
    (its source window, and its reprojected grid, fit under it: the result is then the route's own, whatever is
    pending), for a window that is not inside the source, or a reprojection of a source with no CRS, ground control
    points or a rotated transform.
    """
    c, r, w, h = vt.window or (0, 0, src.width, src.height)
    if min(c, r) < 0 or min(w, h) <= 0 or c + w > src.width or r + h > src.height:
        return None
    window = Window(c, r, w, h)
    pending = _parse_pending(vt.metadata)
    bands, _, srid, crs_str = pending
    warp = _warp_pending(vt, src)
    if warp and (
        src.crs is None
        or _warp.gcp_georef(src) is not None
        or src.transform.b != 0
        or src.transform.d != 0
    ):
        return None
    dtypes = [src.dtypes[b - 1] for b in bands] if bands else list(src.dtypes)
    cap = tile_read_cap()
    over = grid_bytes(w, h, dtypes) > cap
    if not (over or warp):
        return None  # fits: decoded whole, as ever (a clip or an own mask band alone adds no memory)
    what = f"the tile {vt.path}"

    def read_window(part: Window, mark_masked: bool) -> bytes:
        """GTiff bytes of *part* of the tile's window, its pending instructions applied."""
        absolute = Window(c + part.col_off, r + part.row_off, part.width, part.height)
        # a pixel read is where GDAL stops a raw band or a pipeline nested in the VRT: its refusal names the reason
        with refusals_named(what):
            return _window_dataset_bytes(
                src, absolute, pending=pending, mark_masked=mark_masked
            )

    transform = src.window_transform(window)
    out_w, out_h = w, h

    def plain_piece(win: Window) -> bytes:
        return read_window(win, False)

    piece = plain_piece
    if warp:
        from databricks.labs.gbx.pyrx.core.crs import resolve_crs

        src_crs = (
            resolve_crs(crs_str if crs_str is not None else srid)
            if (crs_str is not None or srid is not None)
            else src.crs
        )
        epsg = _epsg_of(vt.crs)
        want = f"EPSG:{epsg}" if epsg is not None else resolve_crs(vt.crs)
        grid, out_w, out_h = _warp._cached_default_transform(
            src_crs, want, w, h, rasterio.windows.bounds(window, src.transform)
        )

        def warp_piece(win, grid=grid, want=want, src_crs=src_crs, window_t=transform):
            region = _source_region(win, grid, want, src_crs, window_t, (w, h))
            return _warp_to_grid(
                read_window(region, True),
                want,
                grid * Affine.translation(win.col_off, win.row_off),
                int(win.width),
                int(win.height),
            )

        piece, transform = warp_piece, grid
        if not (over or grid_bytes(out_w, out_h, dtypes) > cap):
            return None  # the source window and its warped grid both fit: warped whole, as ever
    if vt.clip_polygon is not None:
        geom = _clip.clip_geom(vt.clip_polygon, vt.clip_crs)
        crop = shape = None
        touch = False
        # one pixel of the stage the polygon clips: its CRS puts the polygon on the grid, and it is the reference of
        # the NoData pixel a polygon that misses the raster gives
        with MemoryFile(piece(Window(0, 0, 1, 1))) as mf, open_bytes(mf) as ref:
            if geom is not None:
                shape = _edit.clip_shape(ref.crs, geom)
                touch = _edit.holds_no_pixel_centre(shape, transform, out_w, out_h)
                try:
                    crop = rasterio.features.geometry_window(
                        _GridHeader(transform, out_w, out_h), [shape]
                    )
                except rasterio.windows.WindowError:
                    crop = None  # the polygon misses the raster
                if crop is not None and (crop.width <= 0 or crop.height <= 0):
                    crop = None
            empty = _empty_dataset_bytes(ref) if crop is None else None
        if crop is None:
            return _PieceView(1, 1, dtypes, lambda win: empty)
        crop = Window(
            int(crop.col_off), int(crop.row_off), int(crop.width), int(crop.height)
        )
        inner, out_w, out_h = piece, crop.width, crop.height
        # the transform of the clipped raster, as `window_transform(crop)` gives it: a piece is placed from it
        crop_transform = transform * Affine.translation(crop.col_off, crop.row_off)

        def clip_piece(
            win,
            inner=inner,
            crop=crop,
            shape=shape,
            origin=crop_transform,
            touch=touch,
        ):
            data = inner(
                Window(
                    crop.col_off + win.col_off,
                    crop.row_off + win.row_off,
                    win.width,
                    win.height,
                )
            )
            with MemoryFile(data) as mf, open_bytes(mf) as ds:
                with warnings.catch_warnings():
                    # a piece the polygon does not reach is filled whole (rasterio says so in a warning)
                    warnings.simplefilter("ignore")
                    return _edit.clip_masked(
                        ds,
                        shape,
                        all_touched=touch,
                        crop=False,
                        transform=origin * Affine.translation(win.col_off, win.row_off),
                    )

        piece = clip_piece

    return _PieceView(out_w, out_h, dtypes, piece)


class _GridHeader:
    """The header of a grid (transform, width, height): all ``rasterio.features.geometry_window`` asks of a dataset."""

    def __init__(self, transform, width: int, height: int):
        self.transform, self.width, self.height = transform, int(width), int(height)


def _sized_by_window(view, vt: VirtualTile, src, window: Window, pending, dtypes):
    """*view*, with what :class:`_SizeEstimate` needs to size the tile: the window as ``open_tile`` materializes it."""

    def whole() -> bytes:
        with refusals_named(f"the tile {vt.path}"):
            data = _tile_window_bytes(vt, src, window, pending)
        return data if vt.clip_polygon is None else _clip_bytes(data, vt)

    view._whole_bytes = whole
    view._source_decoded = grid_bytes(window.width, window.height, dtypes)
    return view


@contextmanager
def open_tile_windows(tile, file_ref=None) -> Iterator:
    """``open_tile`` for an op that cuts a tile into windows and reads each as it goes (``rst_retile``,
    ``rst_tooverlappingtiles``, ``rst_maketiles``).

    Yields what ``open_tile`` would, with the same pixels in every window, and the tile's window is never decoded whole.
    A virtual tile of a file yields a view of the open source: a :class:`_WindowPointView` when it is nothing but a
    window with band-select / NoData / SRID instructions (a piece costs the read of its own blocks), a
    :class:`_PieceView` when it is also clipped, reprojected, or the file has its own mask band (a piece runs the
    pipeline on its own part of the window; see :func:`_staged_view`). Any other tile (materialized: not gated here, the op never decodes it whole; Zarr-backed;
    a reprojection of a source with no CRS or a rotated one) is ``open_tile`` itself, and a virtual window it has to
    decode is gated (see :func:`_window_dataset_bytes`).
    """
    vt = _to_virtual_tile(tile)
    if not vt.is_virtual():
        with open_tile(vt, file_ref=file_ref, gate=False) as ds:
            yield ds
        return
    if not _zarr_tiles.is_zarr_tile(vt):
        with ExitStack() as stack:
            src = _open_window_source(vt, file_ref, stack)
            view = _point_view(vt, src) if vt.clip_polygon is None else None
            if view is not None:
                view._refusal_what = f"the tile {vt.path}"
                window, dtypes = view._window, view.dtypes
            else:
                view = _staged_view(vt, src)
                c, r, w, h = vt.window or (0, 0, src.width, src.height)
                window = Window(c, r, w, h)
                bands = _parse_pending(vt.metadata)[0]
                dtypes = [src.dtypes[b - 1] for b in bands] if bands else src.dtypes
            if view is not None:
                yield _sized_by_window(
                    view, vt, src, window, _parse_pending(vt.metadata), dtypes
                )
                return
    with open_tile(vt, file_ref=file_ref) as ds:
        yield ds


def _dataset_gtiff_bytes(ds) -> bytes:
    """GTiff bytes of the whole of *ds*, through the compression authority (ZSTD + dtype predictor)."""
    data = ds.read()
    profile = _comp.source_profile(ds.profile)
    profile.update(driver="GTiff")
    # A source's own mask band travels with the bytes (the heavy tier reads them).
    mask = ds.read_masks(1) if _nd.has_own_mask(ds) else None
    return _comp.write_gtiff(profile, data, alpha_like=ds.colorinterp, mask=mask)


def _whole_file_bytes(tile: VirtualTile) -> Optional[bytes]:
    """GTiff bytes of a virtual tile that is its whole file with nothing to apply but, maybe, a warp; None otherwise.

    ``open_tile`` writes the window it cuts to GeoTIFF bytes and reopens them, so that its caller holds a standalone
    dataset. For a tile with no window, clip or pending instruction that window is the whole source and the
    intermediate write is redundant: the source itself holds everything the output is made from (pixels, the own mask
    band, the profile, the alpha label), so it goes to the one write directly. Anything else is None (the caller takes
    the ``open_tile`` path, unchanged).

    Whether the target ``crs`` asks for a warp is known only from the source's CRS, so the source is opened first. A tile
    that needs one is warped from that same open dataset (``open_tile``'s steps, in the same order, on the one open)
    rather than returned as None to be opened a second time.
    """
    if (
        tile.raster is not None
        or tile.window is not None
        or tile.clip_polygon is not None
        or _has_pending(tile.metadata)
    ):
        return None
    with ExitStack() as stack:
        local_path = _resolve_local_or_windowed(tile, None, stack)
        with open_raster(local_path) as src:
            # a pixel read is where GDAL stops a raw band or a pipeline nested in the VRT: its refusal names the reason
            if not _warp_pending(tile, src):
                # the whole source is decoded in one read: judged first, as a window is
                refuse_window_over_cap(src.width, src.height, src.dtypes)
                with refusals_named(f"the tile {tile.path}"):
                    return _dataset_gtiff_bytes(src)
            with refusals_named(f"the tile {tile.path}"):
                tile_bytes = _tile_window_bytes(
                    tile,
                    src,
                    Window(0, 0, src.width, src.height),
                    _parse_pending(tile.metadata),
                )
        return _dataset_gtiff_bytes(_open_bytes(stack, tile_bytes))


def materialize_to_bytes(tile: VirtualTile) -> VirtualTile:
    """Convert a (possibly virtual) tile to a v2-materialized tile: run open_tile
    on the light side (which CAN read /Volumes), capture the window+warp+clip
    result into `raster`, keep provenance. Output is heavy-consumable. This is
    the single sanctioned light->heavy crossing for virtual tiles.
    """
    if _zarr_tiles.is_zarr_tile(tile):
        return _materialize_zarr(tile)
    raster = _whole_file_bytes(tile)
    if raster is None:
        with open_tile(tile) as ds:
            raster = _dataset_gtiff_bytes(ds)
    # Pending keys are baked into the produced bytes; strip them so the
    # materialized tile's metadata stays honest (no double-application).
    meta = _without_pending(tile.metadata)
    # Stamp tile_byte_size (materialized raster byte length) into metadata.
    meta["tile_byte_size"] = str(len(raster))
    return VirtualTile(
        cellid=tile.cellid,
        raster=raster,
        path=tile.path,
        window=tile.window,
        clip_polygon=tile.clip_polygon,
        clip_crs=tile.clip_crs,
        crs=tile.crs,
        metadata=meta,
    )


def _materialize_zarr(tile: VirtualTile) -> VirtualTile:
    """``materialize_to_bytes`` of a Zarr-backed tile.

    The window is decoded from the store once (``zarr_tile_dataset_bytes``, whose size check
    is ``materialize_decision``), the pending instructions and the clip are applied to
    those bytes, and the provenance stays: ``path``, ``window``, ``sliceDims``,
    ``zarr_array``, ``zarr_version``, the CF attributes in ``zarr_meta``. The bytes are a
    GeoTIFF, which is what a writer reads from the ``driver`` and ``format`` keys.
    """
    raster = _tile_to_bytes(tile)
    meta = _without_pending(tile.metadata)
    meta["tile_byte_size"] = str(len(raster))
    meta["driver"] = meta["format"] = "GTiff"
    return VirtualTile(
        cellid=tile.cellid,
        raster=raster,
        path=tile.path,
        window=tile.window,
        clip_polygon=tile.clip_polygon,
        clip_crs=tile.clip_crs,
        crs=tile.crs,
        metadata=meta,
    )


def _windowed_materialize_bytes(tile: VirtualTile) -> bytes:
    """Block-streaming equivalent of ``materialize_to_bytes(tile).raster``.

    Opens the source file lazily and writes the output GTiff block-by-block,
    so the full pixel array is never held in RAM.  Returns encoded GTiff bytes
    that are **pixel-array-equal and profile-equal** to ``materialize_to_bytes``
    for the common (no-warp, no-clip) case.

    Profile building exactly mirrors ``_window_dataset_bytes`` / ``materialize_to_bytes``:
    - Same driver, height, width, count, transform.
    - Same nodata ensure/preserve+dtype-fit logic.
    - Same CRS relabel (pending_crs supersedes pending_srid).
    - Same compression authority (``_comp.creation_opts``, "auto", full decoded_bytes).

    **Fallback for warp / clip:**  Reprojection and clipping require full-window
    context that cannot be assembled block-by-block safely.  These cases delegate
    to ``materialize_to_bytes(tile).raster``.  Tests exercise the no-warp / no-clip
    path only and assert ``materialize_to_bytes`` is NOT called there.

    A Zarr-backed tile has no file to stream from; it is decoded a window at a time by the
    store engine, so it takes ``materialize_to_bytes``.
    """
    if _zarr_tiles.is_zarr_tile(tile):
        return materialize_to_bytes(tile).raster
    with ExitStack() as stack:
        pending = _parse_pending(tile.metadata)
        bands, nodata, srid, crs_str = pending

        # Resolve the local path — same as open_tile's local-path branch.
        local_path = _resolve_local_or_windowed(tile, None, stack)

        with open_raster(local_path) as src:
            # Resolve window → same semantics as open_tile.
            if tile.window is None:
                window = Window(0, 0, src.width, src.height)
            else:
                c, r, w, h = tile.window
                window = Window(c, r, w, h)

            # Detect whether reprojection is needed.  Warp and clip cannot be
            # done block-by-block (they need full-window context), so fall back.
            needs_warp = _warp_pending(tile, src)
            needs_clip = tile.clip_polygon is not None

            if needs_warp or needs_clip:
                # Warp / clip require full-window context; delegate to the
                # standard materializer.  This branch is not exercised by the
                # size-gate test suite (test tiles are no-warp / no-clip).
                return materialize_to_bytes(tile).raster

            # --- Block-streaming path: no warp, no clip ---
            indexes = bands if bands else None
            count = len(bands) if bands else src.count

            # Build the exact profile that _window_dataset_bytes / materialize_to_bytes
            # would produce.
            profile = _comp.source_profile(src.profile)
            profile.update(
                driver="GTiff",
                height=int(window.height),
                width=int(window.width),
                count=count,
                transform=src.window_transform(window),
            )

            # Nodata: same ensure/preserve + dtype-fit logic as _window_dataset_bytes.
            if nodata is not None:
                if src.nodata is not None:
                    # Source already carries nodata → preserve it.
                    profile["nodata"] = src.nodata
                else:
                    out_dtype_nd = profile.get("dtype", src.dtypes[0])
                    value = _pending_nodata_value(nodata, out_dtype_nd)
                    if value is not None:
                        profile["nodata"] = value

            # CRS relabel: pending_crs (full string) supersedes pending_srid.
            if crs_str is not None:
                from databricks.labs.gbx.pyrx.core.crs import resolve_crs

                profile["crs"] = resolve_crs(crs_str)
            elif srid is not None:
                from databricks.labs.gbx.pyrx.core.crs import resolve_crs

                profile["crs"] = resolve_crs(srid)

            # Compression: same authority as materialize_to_bytes (full decoded size).
            out_dtype = profile.get("dtype", src.dtypes[0])
            decoded_bytes = (
                count
                * int(window.width)
                * int(window.height)
                * np.dtype(out_dtype).itemsize
            )
            profile.update(
                _comp.creation_opts(
                    out_dtype, decoded_bytes=decoded_bytes, compress="auto"
                )
            )

            # A source's own mask band: written block by block as the output's mask, or
            # (a pending rst_initnodata stamping a NoData) set into the pixels, exactly
            # as _window_dataset_bytes does for the whole window.
            has_mask, as_nodata = _own_mask_use(src, profile, nodata)

            # Write block-by-block — at most one output block in RAM at a time.
            # (The mask goes in as an internal mask band; without the option GDAL
            # would put it in a sidecar file a MemoryFile cannot hold on to.)
            with rasterio.Env(GDAL_TIFF_INTERNAL_MASK=True):
                with MemoryFile() as mf:
                    with mf.open(**profile) as dst:
                        _comp.match_alpha(dst, _selected_labels(src, indexes))
                        for _, block_window in dst.block_windows(1):
                            # Translate the output-local (0-based) block_window to
                            # source-file coordinates (offset by the tile window origin).
                            src_block = Window(
                                col_off=int(block_window.col_off) + int(window.col_off),
                                row_off=int(block_window.row_off) + int(window.row_off),
                                width=int(block_window.width),
                                height=int(block_window.height),
                            )
                            data = src.read(window=src_block, indexes=indexes)
                            if has_mask:
                                mask = src.read_masks(1, window=src_block)
                                if as_nodata:
                                    data[:, mask == 0] = profile["nodata"]
                                else:
                                    dst.write_mask(mask, window=block_window)
                            dst.write(data, window=block_window)
                    return mf.read()


def _tile_to_bytes(vt: VirtualTile) -> Optional[bytes]:
    """Return GTiff bytes for a tile, avoiding the double-encode of materialize_to_bytes.

    For materialized tiles (``raster`` set), returns ``bytes(vt.raster)`` unchanged.
    For virtual tiles (``raster`` None), produces bytes via the local-path pipeline
    (``_window_dataset_bytes`` / ``_warp_window_bytes`` / clip) and returns them
    **directly** — without the ``_open_bytes`` → ``ds.read()`` → re-encode cycle
    that ``materialize_to_bytes`` performs.

    Compared to ``materialize_to_bytes(vt).raster``, this saves one ZSTD compress
    + one ZSTD decompress per virtual input tile in the common case (no clip / no
    warp).  The bytes returned are semantically identical: same pixels, same
    georeference, same nodata, same compression.

    **Constraints**:
    - ``file_ref=None`` only (local-path branch; the FILE path is not needed here
      because callers that use FILE already go through ``_uf_*`` variants).
    - Use when only the pixel bytes matter and the full ``VirtualTile`` provenance
      returned by ``materialize_to_bytes`` is not needed.
    """
    if not vt.is_virtual():
        return bytes(vt.raster) if vt.raster is not None else None

    if _zarr_tiles.is_zarr_tile(vt):
        data = _zarr_tile_bytes(vt, _parse_pending(vt.metadata))
        return data if vt.clip_polygon is None else _clip_bytes(data, vt)

    with ExitStack() as stack:
        pending = _parse_pending(vt.metadata)
        local_path = _resolve_local_or_windowed(vt, None, stack)
        with open_raster(local_path) as src:
            # Resolve window=None → full extent, mirroring open_tile() semantics.
            # A deferred whole-file virtual tile carries window=None;
            # materialising it must produce the same bytes as an explicit full window.
            if vt.window is None:
                window = Window(0, 0, src.width, src.height)
            else:
                c, r, w, h = vt.window
                window = Window(c, r, w, h)
            tile_bytes = _tile_window_bytes(vt, src, window, pending)

        if vt.clip_polygon is None:
            return tile_bytes

        # Clip path: open tile_bytes temporarily to clip, return clipped bytes directly.
        with MemoryFile(tile_bytes) as mf:
            with open_bytes(mf) as wds:
                clipped = _clip.clip_dataset(wds, vt.clip_polygon, vt.clip_crs)
                if clipped is None:
                    return _empty_dataset_bytes(wds)
                return clipped


def materialize_array(tile: VirtualTile) -> Tuple[np.ndarray, "rasterio.Affine", dict]:
    """Convenience wrapper: (array, transform, profile) from open_tile."""
    with open_tile(tile) as ds:
        return ds.read(), ds.transform, ds.profile.copy()


def shape_output(
    tile,
    *,
    virtualize_dir: Optional[str] = None,
    virtualize_prefix: Optional[str] = None,
    materialize: Optional[bool] = None,
) -> VirtualTile:
    """Force the output shape of a tile.

    Accepted input: any tile shape (VirtualTile, bytes, v1/v2 dict/Row);
    normalised via ``_to_virtual_tile`` before processing.

    Rules
    -----
    ``virtualize_dir`` and ``materialize=True`` are mutually exclusive.

    ``virtualize_dir`` set:
      - The tile is already a REFERENCE to backing pixels (``raster`` is None —
        header reads, reader selection): return as-is.
        ``virtualize_dir`` has no meaningful effect here because the tile already
        references real, self-consistent bytes on a backing store.
      - The tile carries PRODUCED pixels (``raster`` set — a pixel-producing op
        such as reproject/merge/combineavg/frombands materialized its result):
        write bytes to
        ``<dir>/[<prefix>_]<cellid>_<col>_<row>_<w>_<h>_<id>.tif`` (``<id>`` random,
        so two results of one cell and size never share a file),
        FUSE-safe (local temp -> shutil.copyfile), return a VirtualTile with
        ``raster=None`` referencing the written file. This is the ONLY way a
        pixel-producer returns a virtual tile. The returned ``window`` is the
        written file's full extent ``(0, 0, width, height)``; an input
        ``window`` (a part's position in its parent) only names the file. The input's
        ``clip_polygon`` / ``clip_crs`` / ``crs`` are provenance (already applied to
        make its bytes) and are not carried: on the virtual tile they would be
        instructions, applied again on every read.

    ``materialize=True``:
      - Tile virtual → read via ``open_tile`` (lazy), capture bytes,
        return a materialized VirtualTile (delegates to
        ``materialize_to_bytes``).
      - Tile already materialized → no-op (return as-is).

    Neither → return the tile as-is (auto).
    """
    vt = _to_virtual_tile(tile)

    if virtualize_dir is not None and materialize:
        raise ValueError(
            "shape_output: virtualize_dir and materialize=True are mutually exclusive"
        )

    if virtualize_dir is not None:
        # Already virtual — nothing to do.
        if vt.is_virtual():
            return vt

        # The written file's own size (header read only: no pixel is decoded, so a mosaic over the read cap is
        # still written, and a result is no member of the group the gate judged).
        with _serde.open_tile(vt.raster, gate=False) as ds:
            own_w, own_h = ds.width, ds.height

        # (col, row, w, h) names the file. A part cut from a parent carries its
        # position in the PARENT as ``window``; that tells sibling parts of one
        # cellid apart, so it stays in the name.
        if vt.window is not None:
            col, row, w, h = vt.window
        else:
            col, row, w, h = 0, 0, own_w, own_h

        # The random id keeps two results of one cell and size in one directory apart: the cell and the size are
        # all a pixel-producing function knows of its result, and equal for two outputs of the same shape.
        parts = [
            str(vt.cellid),
            str(col),
            str(row),
            str(w),
            str(h),
            uuid.uuid4().hex[:12],
        ]
        base = "_".join(parts) + ".tif"
        if virtualize_prefix:
            base = f"{virtualize_prefix}_{base}"

        os.makedirs(virtualize_dir, exist_ok=True)
        out_path = os.path.join(virtualize_dir, base)

        # FUSE-safe write: write to a local temp, then copy into place.
        tmp = new_local_temp_file(suffix=".tif")
        try:
            with open(tmp, "wb") as f:
                f.write(vt.raster)
            shutil.copyfile(tmp, out_path)
        finally:
            if os.path.exists(tmp):
                os.remove(tmp)

        # Pending keys were applied when open_tile read the bytes above; strip
        # them so the produced tile's metadata is pending-free (keys are baked
        # into the written file, no longer pending).
        meta = _without_pending(vt.metadata)
        meta["shape_output"] = "virtualized"
        # Stamp path_file_size (underlying source file size in bytes) into metadata.
        file_size = os.path.getsize(out_path)
        meta["path_file_size"] = str(file_size)
        return VirtualTile(
            cellid=vt.cellid,
            raster=None,
            path=out_path,
            # The window addresses the file just written, which holds only this
            # tile: its full extent. The parent position is not carried over; it
            # would point outside the file.
            window=(0, 0, own_w, own_h),
            # On the materialized input clip_polygon / clip_crs / crs record what was
            # already applied to make its bytes; on this virtual tile they would be
            # instructions, applied a second time to the file just written.
            clip_polygon=None,
            clip_crs=None,
            crs=None,
            metadata=meta,
        )

    if materialize:
        if not vt.is_virtual():
            return vt
        return materialize_to_bytes(vt)

    # Auto: return as-is.
    return vt
