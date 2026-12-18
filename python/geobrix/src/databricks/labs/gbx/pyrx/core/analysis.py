"""Spark-free RasterX *Analysis* ports: proximity (distance-to-source) and COG conversion.

Faithful ports of the heavyweight ``gbx_rst_proximity`` (``gdal.ComputeProximity``) and
``gbx_rst_cog_convert`` (``gdal.Translate -of COG``) expressions, implemented without the JAR:

  * ``proximity`` uses ``scipy.ndimage.distance_transform_edt`` (scipy is already
    a pyrx dependency) instead of GDAL's ComputeProximity.
  * ``cog_convert`` uses GDAL's native ``driver="COG"`` via rasterio instead of
    ``gdal_translate -of COG``. This approach writes directly from the decoded
    array without re-decoding (unlike rio-cogeo's ``cog_translate``), keeping
    peak RSS at ~2.8× the decoded tile size — safe under Databricks Serverless's
    1 GB Python UDF cap.

The viewshed and the contour lines are GDAL specs (``raster viewshed``, ``raster contour``, run by the engine); this
module holds no copy of them.
"""

import math
import os
import shutil
import threading
import time

import numpy as np
from rasterio.io import MemoryFile

from databricks.labs.gbx._gdal_policy import open_data
from databricks.labs.gbx.pyrx._env import capped_block_cache
from databricks.labs.gbx.pyrx.core import compression as _comp
from databricks.labs.gbx.pyrx.core.budget import (
    STREAMING_BLOCK_CACHE_MAX,
    block_cache_bytes,
)
from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_file

# NoData sentinel for the proximity output — mirrors the heavyweight, which sets
# NODATA=-1.0 so beyond-max / unreachable pixels are distinguishable from
# zero-distance (source) pixels.
_PROXIMITY_NODATA = -1.0


def _target_values(target_values) -> list:
    """The source pixel values of a comma-separated ``target_values`` (empty when there are none); a ValueError that
    names the argument when an entry is not a number."""
    if target_values is None or str(target_values).strip() == "":
        return []
    vals = []
    for v in str(target_values).split(","):
        if v.strip() == "":
            continue
        try:
            vals.append(int(round(float(v))))
        except (ValueError, OverflowError):
            raise ValueError(
                f"rst_proximity: target_values must be comma-separated numbers; got '{target_values}'"
            ) from None
    return vals


def check_proximity(
    *, target_values=None, distunits=None, max_distance=None, **_
) -> None:
    """The arguments of ``rst_proximity``: a wrong one raises a ``ValueError`` that names it."""
    _target_values(target_values)
    distunits = "GEO" if distunits is None else str(distunits)
    if distunits not in ("GEO", "PIXEL"):
        raise ValueError(
            f"rst_proximity: distunits must be 'GEO' or 'PIXEL'; got '{distunits}'"
        )
    # NaN is the absent sentinel of the heavy tier (no cap), so only a real value is checked
    if max_distance is not None and not math.isnan(float(max_distance)):
        max_distance = float(max_distance)
        if not (max_distance > 0.0) or math.isinf(max_distance):
            raise ValueError(
                f"rst_proximity: max_distance must be > 0 and finite; got {max_distance}"
            )


def proximity(ds, target_values, distunits, max_distance):
    """Compute a Float32 proximity raster: each pixel holds the distance to the
    nearest source pixel.

    Mirrors the heavyweight ``gbx_rst_proximity`` semantics:

      * ``target_values``: optional comma-separated string of source pixel
        values, matched in GDAL's integer domain (each pixel is rounded to the
        nearest integer, half away from zero, before the comparison). When given,
        source pixels are those whose rounded value is in that set. When
        None/empty, the GDAL default applies: source = pixels whose rounded value
        is ``!= 0``.
      * ``distunits``: ``"GEO"`` (default) measures distance in CRS ground units
        (scaled by the pixel size from the GeoTransform); ``"PIXEL"`` measures in
        pixel counts. Any other value raises ``ValueError``.
      * ``max_distance``: optional cap; must be ``> 0`` and finite when given.
        Pixels whose distance exceeds it become NoData.

    The output is a single-band Float32 GTiff at the same extent/CRS as ``ds``,
    with ``nodata = -1.0``. Source pixels get distance 0.

    Args:
        ds:            Open rasterio DatasetReader.
        target_values: Optional comma-separated source-value string, or None.
        distunits:     ``"GEO"`` or ``"PIXEL"``.
        max_distance:  Optional positive distance cap, or None.

    Returns:
        Single-band Float32 GTiff bytes (nodata = -1.0).
    """
    check_proximity(
        target_values=target_values, distunits=distunits, max_distance=max_distance
    )
    if max_distance is not None:
        max_distance = float(max_distance)
        if math.isnan(max_distance):
            max_distance = None  # NaN is "no cap", as on the heavy tier

    # scipy is a pyrx dependency; import lazily so module import stays cheap.
    from scipy import ndimage

    band1 = ds.read(1)

    # GDAL ComputeProximity compares targets in the INTEGER domain: it copies the
    # source scanline into a GInt32 buffer (GDALCopyWords rounds float->int half
    # away from zero), so VALUES are matched against the *rounded* pixel value and
    # the default "non-zero" rule is "rounded value != 0". A continuous float band
    # therefore has many targets (e.g. every pixel in [0.5, 1.5) matches VALUES=1),
    # not only pixels exactly equal to an integer. Round the same way for parity.
    band1_int = np.floor(np.abs(band1) + 0.5).astype(np.int64) * np.where(
        band1 < 0, -1, 1
    )

    # Build the source mask in the integer domain.
    if target_values is not None and str(target_values).strip() != "":
        vals = _target_values(target_values)
        source_mask = np.isin(band1_int, np.array(vals, dtype=np.int64))
    else:
        # GDAL default: any pixel whose rounded value is non-zero is a source.
        source_mask = band1_int != 0

    # distance_transform_edt computes, for every True (non-zero) cell of its
    # input, the distance to the nearest False (zero) cell. We want the distance
    # to the nearest SOURCE pixel, so invert the source mask: source pixels are
    # the "background" (0 distance) and everything else measures distance to it.
    if distunits == "GEO":
        # Pixel ground size from the GeoTransform. sampling = (row spacing,
        # col spacing) = (pixel height, pixel width).
        px_w = abs(ds.transform.a)
        px_h = abs(ds.transform.e)
        sampling = (px_h, px_w)
    else:
        sampling = 1.0

    if not source_mask.any():
        # No source pixels at all: every pixel is unreachable -> all NoData.
        dist = np.full(band1.shape, _PROXIMITY_NODATA, dtype="float32")
    else:
        dist = ndimage.distance_transform_edt(~source_mask, sampling=sampling)
        dist = dist.astype("float32")
        if max_distance is not None:
            dist = np.where(dist > max_distance, _PROXIMITY_NODATA, dist).astype(
                "float32"
            )

    decoded_bytes = dist.nbytes
    profile = _comp.source_profile(ds.profile)
    profile.update(
        driver="GTiff",
        count=1,
        dtype="float32",
        nodata=_PROXIMITY_NODATA,
    )
    profile.update(
        _comp.creation_opts("float32", decoded_bytes=decoded_bytes, compress="auto")
    )
    with MemoryFile() as mf:
        with mf.open(**profile) as dst:
            dst.write(dist, 1)
        return mf.read()


def check_cog_args(compression, blocksize, overview_resampling):
    """The validated ``(compression upper-cased with NONE read as RAW, blocksize, overview resampling upper-cased,
    is-AUTO)`` of a cog_convert call; ValueError, naming the value, for an unusable one.
    """
    blocksize = int(blocksize)
    if blocksize <= 0 or blocksize % 16:
        raise ValueError(
            f"rst_cog_convert: blocksize must be a positive multiple of 16; got {blocksize}"
        )
    if compression is None or str(compression).strip() == "":
        raise ValueError("rst_cog_convert: compression must be non-empty")
    if overview_resampling is None or str(overview_resampling).strip() == "":
        raise ValueError("rst_cog_convert: overview_resampling must be non-empty")
    compression = str(compression).upper()
    if compression == "NONE":
        compression = "RAW"  # the rio-cogeo profile table calls "no compression" raw
    overview_resampling = str(overview_resampling).upper()

    # "AUTO" is a special sentinel meaning "size-adaptive ZSTD" — it bypasses
    # the profile-name validation (which has no "auto" entry) and routes through
    # creation_opts(compress="auto", decoded_bytes=...) so size-adaptive level +
    # predictor are preserved, matching the GTiff path's ZSTD baseline.
    is_auto = compression == "AUTO"
    # Validate compression against rio-cogeo's profile names (compression.COG_PROFILES, a
    # local copy: rio-cogeo itself is not needed), so callers passing profile names (e.g.
    # "deflate", "lzw", "raw") still work. "raw" (and "none", read as "raw" above) means no
    # compression: the authority emits compress=none below, since the COG driver compresses
    # with LZW when none is named.
    if not is_auto and compression.lower() not in _comp.COG_PROFILES:
        raise ValueError(
            f"rst_cog_convert: unknown compression '{compression}'; "
            f"valid profiles: {', '.join(sorted(_comp.COG_PROFILES))}"
        )
    return compression, blocksize, overview_resampling, is_auto


def cog_convert(ds, compression, blocksize, overview_resampling):
    """Convert a raster to a Cloud Optimized GeoTIFF (COG) layout.

    Mirrors the heavyweight ``gbx_rst_cog_convert`` (``gdal.Translate -of COG``)
    using GDAL's native ``driver="COG"`` via rasterio.

      * ``compression`` (default ``"DEFLATE"``): GDAL COG compression name.
        Accepted values are the same profile names accepted by rio-cogeo:
        ``deflate``, ``lzw``, ``zstd``, ``jpeg``, ``webp``, ``packbits``,
        ``lzma``, ``lerc``, ``lerc_deflate``, ``lerc_zstd``, ``raw``; ``none`` is read as
        ``raw`` (no compression). Unknown values raise ``ValueError``.
      * ``blocksize`` (default 512): internal tile size; must be ``> 0``.
      * ``overview_resampling`` (default ``"AVERAGE"``): downsampling algorithm
        for the auto-generated overview pyramid (e.g. ``"AVERAGE"``,
        ``"NEAREST"``, ``"BILINEAR"``).

    Uses GDAL's ``driver="COG"`` directly (not rio-cogeo's ``cog_translate``).
    This writes from the already-decoded array without a re-decode pass, keeping
    peak RSS at ~2.8× the decoded tile size.  Output is spec-valid COG
    (cog_validate=True) — GDAL's COG driver orders IFDs correctly by construction.

    The result is COG-layout GTiff bytes that reopen with rasterio.

    Args:
        ds:                  Open rasterio DatasetReader.
        compression:         COG compression name (case-insensitive).
        blocksize:           Internal tile size in pixels (square).
        overview_resampling: Overview resampling algorithm name.

    Returns:
        COG-layout GTiff bytes.
    """
    compression, blocksize, overview_resampling, _is_auto = check_cog_args(
        compression, blocksize, overview_resampling
    )

    # Read decoded data from the source dataset FIRST, then free it after
    # writing to minimise concurrent-buffer overlap.
    data = ds.read()

    # Route compression through the authority for codec/level/predictor.
    # Map "RAW" -> "none": the authority emits compress=none (the COG driver
    # would otherwise default to LZW).
    # "AUTO" is passed through directly so creation_opts picks size-adaptive
    # ZSTD level from decoded_bytes (the ZSTD baseline, same as the GTiff path).
    _comp_arg = "none" if compression == "RAW" else compression.lower()
    _comp_opts = _comp.creation_opts(
        str(ds.dtypes[0]), decoded_bytes=data.nbytes, compress=_comp_arg, driver="COG"
    )

    # The source's layout and codec keys are not the COG driver's (cog_profile); merge the authority
    # options (codec + level + predictor); for RAW that is compress=none alone.
    profile = _comp.cog_profile(ds.profile)
    profile.update(
        driver="COG",
        blocksize=blocksize,
        overview_resampling=overview_resampling,
    )
    profile.update(_comp_opts)

    tmp = new_local_temp_file(suffix=".tif")
    try:
        with open_data(tmp, "w", **profile) as dst:
            _comp.match_alpha(dst, ds.colorinterp, all_labels=True)
            dst.write(data)
        # Free the decoded array before reading the output bytes back so
        # the peak is capped at max(data, cog_file_bytes), not their sum.
        del data
        with open(tmp, "rb") as fh:
            return fh.read()
    finally:
        os.unlink(tmp)


# Allowed BIGTIFF creation-option values (GDAL). Default YES: every GeoBrix
# COG is BigTIFF (one predictable format, no ~4 GiB boundary risk, universally
# readable by GDAL/rasterio). IF_SAFER = Classic for small outputs, BigTIFF when
# size needs it. NO = force Classic (fails past ~4 GiB — advanced/compat only).
_BIGTIFF_VALUES = frozenset({"YES", "NO", "IF_NEEDED", "IF_SAFER"})


def cog_convert_file(
    src_path: str,
    dst_path: str,
    compression: str = "DEFLATE",
    blocksize: int = 512,
    overview_resampling: str = "AVERAGE",
    bigtiff: str = "YES",
    compress_level: int = None,
    predictor: int = None,
) -> None:
    """Convert a raster file to COG layout using streaming block-by-block copy.

    Unlike ``cog_convert`` (which decodes the whole raster into a Python array),
    this function uses ``rasterio.shutil.copy`` with ``driver="COG"`` inside a
    bounded GDAL cache.  GDAL streams block-by-block so peak RSS stays at ~GDAL
    cache size regardless of file size — safe for large files under Databricks
    Serverless's 1 GB Python UDF cap.

    Uses rasterio only — does NOT import osgeo.gdal.

    Args:
        src_path:            Source raster path (local or FUSE-mounted Volume).
        dst_path:            Destination path for the output COG (must be local;
                             caller is responsible for FUSE-safe staging if needed).
        compression:         COG compression name (case-insensitive, e.g. "DEFLATE").
        blocksize:           Internal tile size in pixels (square, must be > 0).
        overview_resampling: Overview resampling algorithm (e.g. "AVERAGE").
        bigtiff:             GDAL BIGTIFF creation option (case-insensitive):
                             ``YES`` (default — always BigTIFF), ``IF_SAFER`` /
                             ``IF_NEEDED`` (size-adaptive), or ``NO`` (force
                             Classic TIFF, which FAILS for outputs past ~4 GiB).
                             A COG exceeding ~4 GiB overflows the Classic TIFF
                             32-bit directory-offset limit and MUST be BigTIFF.
        compress_level:      Optional compression level (for ZSTD/DEFLATE). Ignored
                             when compression is "none" or unknown.
        predictor:           Optional TIFF predictor tag (1-3). Ignored when
                             compression is "none" or unknown codecs.
    """
    blocksize, bigtiff_val = _check_cog_file_args(
        blocksize, compression, overview_resampling, bigtiff
    )

    import rasterio.shutil as rio_shutil

    # The source is copied from an open_data dataset (the driver policy), not by name: GDAL's copy would open the name
    # with GDAL's whole driver registry. A streaming copy's block cache is kept small, because the memory of this
    # copy (and of the streamed merge built on it) grows with it.
    with open_data(src_path) as _src:
        creation = _cog_creation(
            _src,
            compression,
            blocksize,
            overview_resampling,
            bigtiff_val,
            compress_level,
            predictor,
        )
    with (
        open_data(src_path) as _src,
        capped_block_cache(
            block_cache_bytes("auto", ceiling=STREAMING_BLOCK_CACHE_MAX)
        ),
    ):
        rio_shutil.copy(_src, dst_path, driver="COG", **creation)


def _check_cog_file_args(blocksize, compression, overview_resampling, bigtiff):
    """The checked ``(blocksize, bigtiff)`` of a COG file conversion; a bad argument raises a ``ValueError``."""
    blocksize = int(blocksize)
    if blocksize <= 0:
        raise ValueError(f"cog_convert_file: blocksize must be > 0; got {blocksize}")
    if compression is None or str(compression).strip() == "":
        raise ValueError("cog_convert_file: compression must be non-empty")
    if overview_resampling is None or str(overview_resampling).strip() == "":
        raise ValueError("cog_convert_file: overview_resampling must be non-empty")
    bigtiff_val = str(bigtiff).upper()
    if bigtiff_val not in _BIGTIFF_VALUES:
        raise ValueError(
            f"cog_convert_file: bigtiff must be one of {sorted(_BIGTIFF_VALUES)}; "
            f"got {bigtiff!r}"
        )
    return blocksize, bigtiff_val


def _cog_creation(
    src,
    compression,
    blocksize,
    overview_resampling,
    bigtiff_val,
    compress_level,
    predictor,
) -> dict:
    """The COG driver's creation options for a copy of the open dataset ``src``."""
    # Source dtype (predictor) and sample depth: a band tagged NBITS (e.g. 15-bit
    # Sentinel-2 uint16) is carried into the copy, and the authority must account
    # for it when choosing a predictor.
    _src_dtype = src.dtypes[0]
    _src_nbits = src.tags(1, ns="IMAGE_STRUCTURE").get("NBITS")

    # Route compression through the authority for codec/level/predictor.
    # Map "RAW" -> "none": the authority emits compress=none (the COG driver
    # would otherwise default to LZW).
    _comp_arg = (
        "none" if str(compression).upper() == "RAW" else str(compression).lower()
    )
    _comp_opts = _comp.creation_opts(
        _src_dtype,
        decoded_bytes=None,
        compress=_comp_arg,
        level=compress_level,
        predictor=predictor,
        driver="COG",
        nbits=_src_nbits,
    )

    creation = dict(
        blocksize=int(blocksize),
        overview_resampling=str(overview_resampling).upper(),
        bigtiff=bigtiff_val,
    )
    # Merge authority options (codec + level + predictor); RAW is compress=none alone.
    creation.update(_comp_opts)
    return creation


# A source that is one TIFF file by itself: GDAL reads nothing next to it.
_TIFF_MAGICS = (b"II*\x00", b"MM\x00*", b"II+\x00", b"MM\x00+")
# What GDAL's GTiff driver reads from beside a file, by name: the file's own (``<name>.tif`` + the suffix) and the
# stem's (``<name>`` without its extension + the suffix): an overview, a mask, metadata, a world file (``.tfw``,
# ``.tifw``, ``.wld``, and the first and last letter of the file's extension with ``w``), RPC and IMD files, a tile
# index. Names are matched without regard to case.
_SIDECARS = (".msk", ".ovr", ".aux.xml", ".aux")
_STEM_SIDECARS = (
    ".tfw",
    ".tifw",
    ".tfwx",
    ".wld",
    ".rpb",
    "_rpc.txt",
    ".imd",
    ".til",
)


def _sidecar_names(path: str) -> set:
    """The lower-case names a file beside the TIFF at ``path`` could have, for GDAL to read with it."""
    base = os.path.basename(path)
    stem, ext = os.path.splitext(base)
    names = {(base + e).lower() for e in _SIDECARS}
    names |= {(stem + e).lower() for e in _STEM_SIDECARS}
    if len(ext) > 1:
        # GDAL's world file rule: the first and last letter of the file's own extension and "w" (.tif: .tfw, .cog: .cgw)
        names.add((stem + "." + ext[1] + ext[-1] + "w").lower())
    return names


# A file's sidecars are found from ONE listing of its folder, kept for a few seconds and shared by the tiles of that
# folder a task writes: on a Volume's FUSE mount each name looked up by itself costs about 0.1 s (20 names are 2.5 s a tile),
# and a folder listing costs about one lookup. The listing is stale by at most the time kept.
_LISTING_KEPT_S = 10.0
_LISTINGS: dict = {}
_LISTINGS_LOCK = threading.Lock()


def _folder_names(folder: str):
    """The lower-case names in ``folder``, from a listing kept ``_LISTING_KEPT_S`` seconds; None when it cannot be listed."""
    now = time.monotonic()
    with _LISTINGS_LOCK:
        hit = _LISTINGS.get(folder)
        if hit is not None and now - hit[0] < _LISTING_KEPT_S:
            return hit[1]
    try:
        names = frozenset(n.lower() for n in os.listdir(folder))
    except OSError:
        return None
    with _LISTINGS_LOCK:
        if len(_LISTINGS) > 64:
            _LISTINGS.clear()
        _LISTINGS[folder] = (time.monotonic(), names)
    return names


def _has_sidecar(path: str) -> bool:
    """True when a file beside the TIFF at ``path`` is one GDAL would read with it."""
    wanted = _sidecar_names(path)
    names = _folder_names(os.path.dirname(os.path.abspath(path)))
    if names is None:  # the folder cannot be listed: look the names up one by one
        folder = os.path.dirname(os.path.abspath(path))
        return any(os.path.exists(os.path.join(folder, n)) for n in wanted)
    return bool(wanted & names)


def _plain_tiff(path: str) -> bool:
    """True when ``path`` is a TIFF file with no file beside it that GDAL would read with it."""
    try:
        with open(path, "rb") as fh:
            if fh.read(4) not in _TIFF_MAGICS:
                return False
    except OSError:
        return False
    return not _has_sidecar(path)


def cog_write(
    dst_path: str,
    *,
    src_path: str = None,
    raster_bytes: bytes = None,
    compression: str = "DEFLATE",
    blocksize: int = 512,
    overview_resampling: str = "AVERAGE",
    bigtiff: str = "YES",
    compress_level: int = None,
    predictor: int = None,
    memory_budget: int = None,
    ext: str = "tif",
    stage_local: bool = True,
) -> dict:
    """Write one raster, given as a file (``src_path``) or as bytes (``raster_bytes``), as a COG at ``dst_path``.

    One pass, no GeoTIFF intermediate and no re-read of the result from ``dst_path``:

    * The source is read ONCE, in sequence (a Volume's FUSE mount is slow at the many small reads GDAL makes of a file
      by name), into GDAL's memory; the COG driver reads it there and writes the COG there, overviews in the same
      pass. The in-memory form is used when the source is a plain TIFF of at most ``budget.cog_inmemory_limit(
      memory_budget)`` bytes (a share of the writer's memory cap; by default the cap ``materialize_decision`` uses). A
      larger source is copied (``shutil.copyfile``, in sequence) to a local temp file and converted from and to temp
      files there; with ``stage_local=False`` (the driver, for a source over the executor cap, which may not fit the
      local disk twice) it is converted by name instead. A source that is no plain TIFF file (a NetCDF subdataset, a
      VRT, a TIFF with a sidecar file beside it: overview, mask, metadata, world file, RPC or IMD) is converted by
      ``cog_convert_file`` by name into a temp file, so GDAL reads the sidecar.
    * The COG is validated (``cog.validate_cog``: GDAL's COG layout rules on the structure of the whole file and each block's
      leader and trailer, never its pixels, so a file cut short fails, plus the GeoTIFF checks: ``LAYOUT=COG``, tiled at ``blocksize``, overviews) on its in-memory bytes or its
      local temp file, before anything is published.
    * It is published as the writers do: a local scratch file, then a whole-file copy to ``dst_path`` whose size is
      checked (a partial file is removed and the write fails, so is a copy that raises).

    Returns ``{"mode": "memory" | "disk" | "file", "bytes": <size of the COG>, "overviews": <count>}``.
    """
    from databricks.labs.gbx._gdal_policy import open_bytes
    from databricks.labs.gbx.pyrx.core import cog as _cog

    if (src_path is None) == (raster_bytes is None):
        raise ValueError("cog_write: pass exactly one of src_path and raster_bytes")
    blocksize, bigtiff_val = _check_cog_file_args(
        blocksize, compression, overview_resampling, bigtiff
    )
    from databricks.labs.gbx.pyrx.core.budget import cog_inmemory_limit

    limit = cog_inmemory_limit(memory_budget)

    import rasterio.shutil as rio_shutil

    args = (compression, blocksize, overview_resampling, bigtiff_val)
    knobs = dict(compress_level=compress_level, predictor=predictor)
    size = len(raster_bytes) if raster_bytes is not None else None
    if raster_bytes is None:
        plain = _plain_tiff(src_path)
        if plain:
            size = os.path.getsize(src_path)
    else:
        plain = True
    scratch = [new_local_temp_file(suffix=f".{ext}")]
    try:
        if plain and size <= limit:
            if raster_bytes is None:
                with open(src_path, "rb") as fh:
                    raster_bytes = fh.read()
            with (
                open_bytes(raster_bytes) as src,
                capped_block_cache(
                    block_cache_bytes("auto", ceiling=STREAMING_BLOCK_CACHE_MAX)
                ),
                MemoryFile() as out,
            ):
                creation = _cog_creation(src, *args, **knobs)
                rio_shutil.copy(src, out.name, driver="COG", **creation)
                data = out.read()
            raster_bytes = None
            info = _cog.validate_cog(data, blocksize=blocksize)
            with open(scratch[0], "wb") as fh:
                fh.write(data)
            mode = "memory"
        else:
            if plain and (stage_local or raster_bytes is not None):
                # over the in-memory budget: copy it to the local disk in one sequential read, convert there
                local_src = new_local_temp_file(suffix=f".{ext}")
                scratch.append(local_src)
                if raster_bytes is None:
                    shutil.copyfile(src_path, local_src)
                else:
                    with open(local_src, "wb") as fh:
                        fh.write(raster_bytes)
                    raster_bytes = None
                from_path = local_src
                mode = "disk"
            else:
                from_path = src_path
                mode = "file"
            cog_convert_file(
                from_path,
                scratch[0],
                compression=compression,
                blocksize=blocksize,
                overview_resampling=overview_resampling,
                bigtiff=bigtiff_val,
                compress_level=compress_level,
                predictor=predictor,
            )
            info = _cog.validate_cog(scratch[0], blocksize=blocksize)
        publish_whole_file(scratch[0], dst_path)
        return {
            "mode": mode,
            "bytes": os.path.getsize(scratch[0]),
            "overviews": info.overview_levels,
        }
    finally:
        for t in scratch:
            if os.path.exists(t):
                os.remove(t)


def publish_whole_file(tmp_path: str, target: str) -> None:
    """A whole-file copy of the local ``tmp_path`` to ``target`` (content only: a FUSE mount takes no chmod or rename),
    then a check that the target has the size of the temp file. A copy that raises, or ends short, removes the partial
    target (a half-written COG is never left behind) and the call raises."""

    def _remove():
        if os.path.exists(target):
            try:
                os.remove(target)
            except OSError:
                pass

    try:
        shutil.copyfile(tmp_path, target)
    except BaseException:
        _remove()
        raise
    if not os.path.exists(target) or os.path.getsize(target) != os.path.getsize(
        tmp_path
    ):
        _remove()
        raise ValueError(
            f"cog_write: {target} is not the size of its COG after the copy; "
            f"removed. Fix: run the write again."
        )


# ---------------------------------------------------------------------------
# The bundled libgdal
# ---------------------------------------------------------------------------


def _load_libgdal():
    """Locate and return the bundled libgdal CDLL (no osgeo, light-tier safe)."""
    import ctypes
    import glob as _glob
    import os as _os

    from databricks.labs.gbx import _native

    # An activated env-wheel payload: rasterio is the payload's, and so is its libgdal (the hashed
    # name from the payload's MANIFEST.json); dlopen returns the copy rasterio already mapped.
    native = _native.libgdal_path() if _native.activated_by() else None
    if native:
        return ctypes.CDLL(native)

    import rasterio

    rp = _os.path.dirname(rasterio.__file__)
    sp = _os.path.dirname(rp)
    for d in (_os.path.join(rp, ".dylibs"), _os.path.join(sp, "rasterio.libs")):
        if _os.path.isdir(d):
            hits = _glob.glob(_os.path.join(d, "*gdal*"))
            if hits:
                return ctypes.CDLL(hits[0])
    # last resort: symbol may be global after rasterio dlopened libgdal
    lib = ctypes.CDLL(None)
    if hasattr(lib, "CPLSetThreadLocalConfigOption"):
        return lib
    raise RuntimeError("libgdal not found in the bundled GDAL")


# --- per-tower viewshed pipeline guards ------------------------------------
# These back the public ``rst_viewshed_towers`` DataFrame pipeline in
# ``pyrx/functions.py``. They are pure driver-side helpers (no raster I/O): the
# validation guard raises before any Spark work is scheduled, and the
# observer-height resolver turns the scalar-or-column argument into a Column.


def _validate_towers_inputs(tiles_cols, radius_m):
    """Validate the DSM-tiles frame and analysis radius for ``rst_viewshed_towers``.

    Args:
        tiles_cols: Column names of the DSM-tiles DataFrame.
        radius_m:   Viewshed analysis radius in projected metres.

    Raises:
        ValueError: when the DSM-tiles frame lacks a ``path`` column (the remedy
            names the DSM COG directory, because a *materialized* DSM STRUCT
            table carries a NULL ``.path`` and would silently yield no tiles),
            lacks the ``tx``/``ty`` grid-index columns, or when ``radius_m`` is
            not strictly positive.
    """
    cols = set(tiles_cols)
    if "path" not in cols:
        raise ValueError(
            "dsm_tiles_df must have a 'path' column of absolute DSM COG file "
            "paths. A materialized DSM STRUCT table (e.g. wc_surface_dsm*) "
            "carries a NULL .path, so path-based windowing would read nothing; "
            "point dsm_tiles_df at the DSM COG directory instead (e.g. "
            "/Volumes/.../lidar-surfaces/dsm with dsm_<tx>_<ty>.tif tiles) and "
            "parse tx/ty from the basenames."
        )
    missing = [c for c in ("tx", "ty") if c not in cols]
    if missing:
        raise ValueError(
            "dsm_tiles_df must have integer grid-index columns "
            f"{missing} (used to select the in-radius tiles for each tower)."
        )
    if radius_m is None or radius_m <= 0:
        raise ValueError(f"radius_m must be > 0 (got {radius_m!r}).")


def _observer_height_col(observer_height):
    """Resolve ``observer_height`` (a column-name str, or a scalar int/float) to a Column.

    A ``str`` names a per-tower height column; a number is a constant mast
    height applied to every tower. Returns a ``pyspark.sql.Column`` either way.
    """
    from pyspark.sql import functions as _F

    if isinstance(observer_height, str):
        return _F.col(observer_height)
    return _F.lit(float(observer_height))
