"""Decode-free COG detection + format-metadata stamping.

One header-sniff core (`sniff_header`) is the single source of format truth,
shared by `detect_cog` (read/route) and `stamp_format_metadata` (write/heal) so
the two can never disagree. Sniffing parses only the TIFF header + IFDs (a few
hundred bytes); it never decodes pixels.
"""

from __future__ import annotations

import mmap
import os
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
                # a reduced-resolution image (bit 0) that is no transparency mask (bit 2): the mask IFD
                # beside each overview of a masked COG is no overview
                if subfile and (int(subfile[2]) & 0x1) and not (int(subfile[2]) & 0x4):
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


_TAG_TILE_OFFSETS = 324
_TAG_TILE_BYTE_COUNTS = 325
_TAG_STRIP_OFFSETS = 273
_TAG_STRIP_BYTE_COUNTS = 279
_TYPE_CODES = {3: ("H", 2), 4: ("I", 4), 16: ("Q", 8)}
_GHOST = "GDAL_STRUCTURAL_METADATA_SIZE=%06d bytes\n"


class _Ifd:
    """One IFD of a TIFF: where it is, what it holds, and where its data blocks are."""

    def __init__(self, offset, end, subfile, offsets, counts, region_end):
        self.offset = offset
        self.end = end  # the byte after the IFD itself
        self.region_end = (
            region_end  # the byte after the IFD and the tag values stored beside it
        )
        self.subfile = subfile
        self.offsets = offsets
        self.counts = counts

    @property
    def is_mask(self):
        return bool(self.subfile & 0x4)

    @property
    def is_overview(self):
        return bool(self.subfile & 0x1) and not self.is_mask

    def first_block(self):
        nz = [o for o in self.offsets if o > 0]
        return min(nz) if nz else 0


def _walk_ifds(buf):
    """The IFDs of a TIFF buffer in chain order: ``(endian, big, [_Ifd])``. Raises ``CogValidationError``."""
    if len(buf) < 16:
        raise CogValidationError("not a COG: too short for a TIFF header")
    bo = bytes(buf[:2])
    if bo not in (b"II", b"MM"):
        raise CogValidationError("not a COG: not a TIFF")
    e = "<" if bo == b"II" else ">"
    (magic,) = struct.unpack_from(e + "H", buf, 2)
    if magic == 42:
        big, nfmt, nsize, esize, vsize = False, "H", 2, 12, 4
        (off,) = struct.unpack_from(e + "I", buf, 4)
    elif magic == 43:
        big, nfmt, nsize, esize, vsize = True, "Q", 8, 20, 8
        (off,) = struct.unpack_from(e + "Q", buf, 8)
    else:
        raise CogValidationError("not a COG: not a TIFF")
    ptr = "Q" if big else "I"
    psize = 8 if big else 4
    ifds, seen = [], set()
    while off:
        if off in seen or off + nsize > len(buf):
            raise CogValidationError("not a COG: the IFD chain is broken")
        seen.add(off)
        (n,) = struct.unpack_from(e + nfmt, buf, off)
        p = off + nsize
        end = p + n * esize + psize
        if end > len(buf):
            raise CogValidationError("not a COG: an IFD runs past the end of the file")
        tags, region_end = {}, end
        for k in range(n):
            q = p + k * esize
            tag, typ = struct.unpack_from(e + "HH", buf, q)
            (count,) = struct.unpack_from(e + ("Q" if big else "I"), buf, q + 4)
            field = q + (12 if big else 8)
            size = _TYPE_CODES.get(typ, (None, 1))[1] * count
            if size > vsize:
                (where,) = struct.unpack_from(e + ptr, buf, field)
                region_end = max(region_end, where + size)
                field = where
            tags[tag] = (typ, count, field)
        (nxt,) = struct.unpack_from(e + ptr, buf, p + n * esize)

        def values(tag):
            if tag not in tags:
                return ()
            typ, count, field = tags[tag]
            if typ not in _TYPE_CODES:
                raise CogValidationError(
                    f"not a COG: unreadable type {typ} of tag {tag}"
                )
            code, size = _TYPE_CODES[typ]
            if field + count * size > len(buf):
                raise CogValidationError(
                    "not a COG: tag values run past the end of the file"
                )
            return struct.unpack_from(f"{e}{count}{code}", buf, field)

        sub = values(_TAG_SUBFILE_TYPE)
        offsets = values(_TAG_TILE_OFFSETS) or values(_TAG_STRIP_OFFSETS)
        counts = values(_TAG_TILE_BYTE_COUNTS) or values(_TAG_STRIP_BYTE_COUNTS)
        if len(offsets) != len(counts):
            raise CogValidationError(
                "not a COG: block offsets and sizes differ in number"
            )
        ifds.append(_Ifd(off, end, sub[0] if sub else 0, offsets, counts, region_end))
        if nxt and nxt <= off:
            raise CogValidationError("not a COG: the IFDs are not in increasing order")
        off = nxt
    if not ifds:
        raise CogValidationError("not a COG: no IFD")
    return e, big, ifds


def _check_structure(buf) -> int:
    """GDAL's COG layout rules (``validate_cloud_optimized_geotiff`` with ``full_check``) on the whole file buffer:
    the ghost header names the IFDs-before-data layout; the main IFD sits right after it; the IFDs are in increasing
    order and hold no data after their first block; the data runs from the smallest overview to the main image; the
    blocks of each IFD are in increasing order; every block lies inside the file, with the size leader and the repeated
    trailer bytes that the ghost header declares. A file cut short fails here. Returns the number of overviews
    (reduced-resolution IFDs that are no mask)."""
    e, big, ifds = _walk_ifds(buf)
    pos = 16 if big else 8
    pattern = _GHOST % 0
    head = bytes(buf[pos : pos + len(pattern)]).decode("latin1")
    if not head.startswith("GDAL_STRUCTURAL_METADATA_SIZE="):
        raise CogValidationError(
            "not a COG: no GDAL structural metadata (ghost header) after the TIFF header"
        )
    size = int(head[len("GDAL_STRUCTURAL_METADATA_SIZE=") :][:6])
    meta = bytes(buf[pos + len(pattern) : pos + len(pattern) + size]).decode("latin1")
    if "LAYOUT=IFDS_BEFORE_DATA" not in meta:
        raise CogValidationError("not a COG: the layout is not IFDS_BEFORE_DATA")
    if "KNOWN_INCOMPATIBLE_EDITION=YES" in meta:
        raise CogValidationError(
            "not a COG: KNOWN_INCOMPATIBLE_EDITION=YES is declared in the file"
        )
    expected = pos + len(pattern) + size
    expected += expected % 2
    if ifds[0].offset != expected:
        raise CogValidationError(
            f"not a COG: the main IFD is at {ifds[0].offset}, it should be at {expected}"
        )
    leader = "BLOCK_LEADER=SIZE_AS_UINT4" in meta
    trailer = "BLOCK_TRAILER=LAST_4_BYTES_REPEATED" in meta
    row_major = "BLOCK_ORDER=ROW_MAJOR" in meta
    ifd_end = max(i.region_end for i in ifds)
    firsts = []
    for k, ifd in enumerate(ifds):
        if ifd.is_mask:
            continue
        firsts.append((k, ifd.first_block()))
    for ifd in ifds:
        last = 0
        for off, cnt in zip(ifd.offsets, ifd.counts):
            if off == 0:
                continue
            if off < ifd_end:
                raise CogValidationError(
                    "not a COG: image data starts before the last IFD ends"
                )
            if row_major and off < last:
                raise CogValidationError(
                    "not a COG: the blocks of an IFD are not in increasing order"
                )
            last = off
            end = off + cnt + (4 if trailer else 0)
            if end > len(buf):
                raise CogValidationError(
                    f"not a COG: a block ends at {end}, past the end of the file ({len(buf)} bytes): the file is cut short"
                )
            if leader and struct.unpack_from(e + "I", buf, off - 4)[0] != cnt:
                raise CogValidationError(
                    "not a COG: the size in a block's leader bytes is wrong"
                )
            if (
                trailer
                and cnt >= 4
                and bytes(buf[off + cnt - 4 : off + cnt])
                != bytes(buf[off + cnt : off + cnt + 4])
            ):
                raise CogValidationError("not a COG: a block's trailer bytes are wrong")
    # data order: the smallest overview first, the main image last
    blocks = [f for _, f in firsts if f]
    if any(a < b for a, b in zip(blocks, blocks[1:])):
        raise CogValidationError(
            "not a COG: the image data is not ordered from the smallest overview to the main image"
        )
    return sum(1 for i in ifds if i.is_overview)


def validate_cog(src, blocksize: Optional[int] = None) -> CogInfo:
    """Check that ``src`` is a COG as GDAL's COG driver writes it, with the rules of GDAL's
    ``validate_cloud_optimized_geotiff`` (``full_check``): the layout and block rules of ``_check_structure`` on every
    byte of the file (an IFD walk, no pixel decode), and, through GDAL, a GeoTIFF with ``LAYOUT=COG``, tiled at
    ``blocksize`` in every band when it is given, with overviews when the raster is larger than one block. The overview
    count GDAL reads must equal the IFDs' (a mask IFD beside an overview is no overview).

    ``src`` is the bytes of the file, or the path of a local file (mapped, not read whole). Returns the
    :class:`CogInfo`; raises :class:`CogValidationError`, naming what is wrong.
    """
    from databricks.labs.gbx._gdal_policy import open_bytes, open_data

    if isinstance(src, (bytes, bytearray, memoryview)):
        raw = bytes(src) if not isinstance(src, bytes) else src
        try:
            walked = _check_structure(raw)
        except CogValidationError:
            raise
        except (
            Exception
        ) as exc:  # a cut or damaged file: struct.error, IndexError, UnicodeError
            raise CogValidationError(
                f"not a COG: {type(exc).__name__}: {exc}"
            ) from None
        with open_bytes(raw) as ds:
            return _validate_open(ds, blocksize, walked)
    path = os.fspath(src)
    try:
        with open(path, "rb") as fh, mmap.mmap(
            fh.fileno(), 0, access=mmap.ACCESS_READ
        ) as buf:
            walked = _check_structure(buf)
    except CogValidationError:
        raise
    except Exception as exc:
        raise CogValidationError(f"not a COG: {type(exc).__name__}: {exc}") from None
    with open_data(path) as ds:
        return _validate_open(ds, blocksize, walked)


def _validate_open(ds, blocksize: Optional[int], walked: int) -> CogInfo:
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
    if levels != walked:
        raise CogValidationError(
            f"not a COG: GDAL reads {levels} overviews, the IFDs hold {walked}"
        )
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
