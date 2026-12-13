"""Decode-free COG detection + format-metadata stamping.

One header-sniff core (`sniff_header`) is the single source of format truth,
shared by `detect_cog` (read/route) and `stamp_format_metadata` (write/heal) so
the two can never disagree. Sniffing parses only the TIFF header + IFDs (a few
hundred bytes); it never decodes pixels.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass
from typing import Dict, Optional

GBX_FORMAT = "gbx_format"
GBX_BLOCKSIZE = "gbx_blocksize"
GBX_OVERVIEW_LEVELS = "gbx_overview_levels"

_TAG_TILE_WIDTH = 322
_TAG_SUBFILE_TYPE = 254  # bit 0 = reduced-resolution (overview)
_TYPE_SIZES = {
    1: 1,
    2: 1,
    3: 2,
    4: 4,
    5: 8,
    6: 1,
    7: 1,
    8: 2,
    9: 4,
    10: 8,
    11: 4,
    12: 8,
}


@dataclass(frozen=True)
class CogInfo:
    is_cog: bool
    tiled: bool
    blocksize: Optional[int]
    overview_levels: int


_NON_COG = CogInfo(is_cog=False, tiled=False, blocksize=None, overview_levels=0)


def _read_ifd(buf, off, endian):
    """Return (tags: dict[tag]->(type,count,value_or_offset), next_ifd_off)."""
    (n,) = struct.unpack_from(endian + "H", buf, off)
    tags = {}
    p = off + 2
    for _ in range(n):
        tag, typ, count = struct.unpack_from(endian + "HHI", buf, p)
        (value,) = struct.unpack_from(endian + "I", buf, p + 8)
        tags[tag] = (typ, count, value)
        p += 12
    (next_off,) = struct.unpack_from(endian + "I", buf, p)
    return tags, next_off


def _read_ifd_big(buf, off, endian):
    """BigTIFF variant of _read_ifd: 8-byte entry count, 20-byte entries
    (tag:2, type:2, count:8, value/offset:8), 8-byte next-IFD offset.

    Returns (tags: dict[tag]->(type,count,value_or_offset), next_ifd_off).
    The inline value is read as an 8-byte word; for SHORT/LONG values stored
    inline this yields the correct number on little-endian (GDAL's output).
    """
    (n,) = struct.unpack_from(endian + "Q", buf, off)
    tags = {}
    p = off + 8
    for _ in range(n):
        tag, typ = struct.unpack_from(endian + "HH", buf, p)
        (count,) = struct.unpack_from(endian + "Q", buf, p + 4)
        (value,) = struct.unpack_from(endian + "Q", buf, p + 12)
        tags[tag] = (typ, count, value)
        p += 20
    (next_off,) = struct.unpack_from(endian + "Q", buf, p)
    return tags, next_off


def sniff_header(raster_bytes: bytes) -> CogInfo:
    """Classify raster bytes by TIFF header/IFD structure only (no pixel decode).

    A COG here = internally tiled AND has >=1 reduced-resolution overview IFD.
    Both Classic TIFF (magic 42) and BigTIFF (magic 43, used for COG outputs
    larger than ~4 GiB) are walked. Any parse failure (non-TIFF, truncated) ->
    non-COG.

    **Heuristic limitation:** "tiled + >=1 overview IFD" is a necessary but NOT
    sufficient condition for a spec-valid COG.  A GeoTIFF built with
    ``build_overviews`` passes this sniffer (overviews present) but FAILS
    GDAL's COG validator because the overview IFDs are written AFTER
    the full-resolution image IFD, which violates the COG IFD-order requirement.

    GeoBrix PRODUCERS always emit COGs via GDAL's ``driver="COG"``
    (``analysis.cog_convert``), which orders IFDs correctly by construction and
    is spec-valid.  Strict spec-validation (IFD order check) is the job of
    GDAL's ``validate_cloud_optimized_geotiff``; this sniffer is a fast read-path heuristic
    only.
    """
    try:
        buf = bytes(raster_bytes)
        if len(buf) < 8:
            return _NON_COG
        bo = buf[:2]
        if bo == b"II":
            endian = "<"
        elif bo == b"MM":
            endian = ">"
        else:
            return _NON_COG
        (magic,) = struct.unpack_from(endian + "H", buf, 2)
        if magic == 42:  # Classic TIFF: 32-bit offsets, 12-byte entries
            big = False
            (ifd_off,) = struct.unpack_from(endian + "I", buf, 4)
        elif magic == 43:  # BigTIFF: 64-bit offsets, 20-byte entries
            big = True
            # bytes 4-5 = offset bytesize (8), 6-7 = 0; first IFD offset at byte 8.
            (ifd_off,) = struct.unpack_from(endian + "Q", buf, 8)
        else:
            return _NON_COG

        tiled = False
        blocksize = None
        overview_levels = 0
        ifd_index = 0
        while ifd_off != 0 and ifd_index < 64:
            if big:
                tags, ifd_off = _read_ifd_big(buf, ifd_off, endian)
            else:
                tags, ifd_off = _read_ifd(buf, ifd_off, endian)
            if ifd_index == 0:
                if _TAG_TILE_WIDTH in tags:
                    tiled = True
                    blocksize = int(tags[_TAG_TILE_WIDTH][2])
            else:
                subfile = tags.get(_TAG_SUBFILE_TYPE)
                if subfile and (int(subfile[2]) & 0x1):
                    overview_levels += 1
            ifd_index += 1

        is_cog = tiled and overview_levels >= 1
        return CogInfo(
            is_cog=is_cog,
            tiled=tiled,
            blocksize=blocksize,
            overview_levels=overview_levels,
        )
    except Exception:
        return _NON_COG


def detect_cog(metadata: Optional[Dict[str, str]], raster_bytes: bytes) -> CogInfo:
    """R1 resolver: trust the metadata flag when present, else sniff the bytes."""
    if metadata:
        flag = metadata.get(GBX_FORMAT)
        if flag is not None:
            is_cog = str(flag).lower() == "cog"
            try:
                ovr = int(metadata.get(GBX_OVERVIEW_LEVELS, "0"))
            except (TypeError, ValueError):
                ovr = 0
            try:
                blk = (
                    int(metadata[GBX_BLOCKSIZE])
                    if metadata.get(GBX_BLOCKSIZE)
                    else None
                )
            except (TypeError, ValueError):
                blk = None
            return CogInfo(
                is_cog=is_cog,
                tiled=is_cog or blk is not None,
                blocksize=blk,
                overview_levels=ovr,
            )
    return sniff_header(raster_bytes)


def stamp_format_metadata(
    raster_bytes: bytes, existing_metadata: Optional[Dict[str, str]]
) -> Dict[str, str]:
    """R2 writer/healer: re-derive gbx_* from ACTUAL bytes, merged over existing."""
    info = sniff_header(raster_bytes)
    md = dict(existing_metadata or {})
    md[GBX_FORMAT] = "cog" if info.is_cog else "gtiff"
    md[GBX_OVERVIEW_LEVELS] = str(info.overview_levels)
    if info.blocksize is not None:
        md[GBX_BLOCKSIZE] = str(info.blocksize)
    return md


class CogValidationError(ValueError):
    """A raster that is to be a COG is not one."""


def validate_cog(src, blocksize: Optional[int] = None) -> CogInfo:
    """Check the structure of a COG from its header, no pixel decode: ``src`` is the bytes of the file or an open
    rasterio dataset (a local file the caller opened). A COG here is a GeoTIFF that GDAL reports in the COG layout
    (``LAYOUT=COG``: the IFDs of every level, then the data, as its COG driver writes them), tiled at ``blocksize`` in
    every band (when given), with overviews when the raster is larger than one block. The IFDs of bytes are walked too
    (``sniff_header``): it must find the same overviews as GDAL.

    Returns the :class:`CogInfo`; raises :class:`CogValidationError`, naming what is wrong.
    """
    if isinstance(src, (bytes, bytearray, memoryview)):
        from databricks.labs.gbx._gdal_policy import open_bytes

        raw = bytes(src)
        with open_bytes(raw) as ds:
            info = _validate_open(ds, blocksize)
        walked = sniff_header(raw)
        if walked.overview_levels != info.overview_levels:
            raise CogValidationError(
                f"not a COG: GDAL reads {info.overview_levels} overviews, the IFDs hold {walked.overview_levels}"
            )
        return info
    return _validate_open(src, blocksize)


def _validate_open(ds, blocksize: Optional[int]) -> CogInfo:
    if ds.driver != "GTiff":
        raise CogValidationError(f"not a COG: the driver is {ds.driver}, not GTiff")
    layout = ds.tags(ns="IMAGE_STRUCTURE").get("LAYOUT")
    if layout != "COG":
        raise CogValidationError(
            f"not a COG: LAYOUT is {layout!r}, not 'COG' (the IFDs are not before the data)"
        )
    shapes = set(ds.block_shapes)
    if blocksize is not None and shapes != {(int(blocksize), int(blocksize))}:
        raise CogValidationError(
            f"not a COG: blocks are {sorted(shapes)}, not {blocksize} x {blocksize}"
        )
    levels = len(ds.overviews(1))
    if levels == 0 and max(ds.width, ds.height) > (blocksize or 512):
        raise CogValidationError(
            f"not a COG: no overviews on a {ds.width} x {ds.height} raster"
        )
    only = next(iter(shapes)) if len(shapes) == 1 else None
    return CogInfo(
        is_cog=True,
        tiled=True,
        blocksize=only[1] if only else None,
        overview_levels=levels,
    )
