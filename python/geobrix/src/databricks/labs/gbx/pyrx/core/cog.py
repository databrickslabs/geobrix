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


_TAG_IMAGE_WIDTH = 256
_TAG_IMAGE_LENGTH = 257
_TAG_STRIP_OFFSETS = 273
_TAG_SAMPLES_PER_PIXEL = 277
_TAG_STRIP_BYTE_COUNTS = 279
_TAG_PLANAR_CONFIG = 284
_TAG_TILE_OFFSETS = 324
_TAG_TILE_BYTE_COUNTS = 325
_TYPE_CODES = {3: ("H", 2), 4: ("I", 4), 16: ("Q", 8)}
_GHOST = "GDAL_STRUCTURAL_METADATA_SIZE=%06d bytes\n"
# A COG has one IFD for the image and one for each overview, and as many for their masks: no real file has
# more than a few dozen, so a chain longer than this is not one.
_MAX_IFDS = 128


class _Ifd:
    """One IFD of a TIFF: where it is, what it says, and (read when asked) where its data blocks are."""

    def __init__(self, buf, e, offset, end, region_end, subfile, tags):
        self._buf, self._e = buf, e
        self.offset = offset
        self.end = end  # the byte after the IFD itself
        self.region_end = (
            region_end  # the byte after the IFD and the tag values stored beside it
        )
        self.subfile = subfile
        self.tags = tags  # tag -> (type, count, position of its values)
        self._arrays = {}

    def number(self, tag, default=None):
        """The first value of a tag, or ``default``."""
        vals = self._values(tag)
        return vals[0] if vals else default

    def _values(self, tag):
        if tag not in self.tags:
            return ()
        typ, count, field = self.tags[tag]
        code, size = _TYPE_CODES[typ]
        if field + count * size > len(self._buf):
            raise CogValidationError(
                "not a COG: tag values run past the end of the file"
            )
        return struct.unpack_from(f"{self._e}{count}{code}", self._buf, field)

    def _array(self, key, tiles, strips):
        if key not in self._arrays:
            self._arrays[key] = self._values(tiles) or self._values(strips)
        return self._arrays[key]

    @property
    def offsets(self):
        return self._array("o", _TAG_TILE_OFFSETS, _TAG_STRIP_OFFSETS)

    @offsets.setter
    def offsets(self, value):
        self._arrays["o"] = value

    @property
    def counts(self):
        return self._array("c", _TAG_TILE_BYTE_COUNTS, _TAG_STRIP_BYTE_COUNTS)

    @counts.setter
    def counts(self, value):
        self._arrays["c"] = value

    def array_at(self, which):
        """``(position, struct format, count)`` of the offsets (``"o"``) or the byte counts (``"c"``) in the file."""
        tag = _TAG_TILE_OFFSETS if which == "o" else _TAG_TILE_BYTE_COUNTS
        if tag not in self.tags:
            tag = _TAG_STRIP_OFFSETS if which == "o" else _TAG_STRIP_BYTE_COUNTS
        typ, count, field = self.tags[tag]
        return field, self._e + _TYPE_CODES[typ][0], count

    @property
    def is_mask(self):
        return bool(self.subfile & 0x4)

    @property
    def is_overview(self):
        return bool(self.subfile & 0x1) and not self.is_mask

    @property
    def width(self):
        return self.number(_TAG_IMAGE_WIDTH, 0)

    @property
    def length(self):
        return self.number(_TAG_IMAGE_LENGTH, 0)

    def first_block(self):
        nz = [o for o in self.offsets if o > 0]
        return min(nz) if nz else 0


def _walk_ifds(buf):
    """The IFDs of a TIFF buffer in chain order: ``(endian, big, [_Ifd])``. Only the IFDs are read; the arrays of block
    offsets and sizes are read later, per IFD, when asked. What a file declares is bounded by its size first: the number
    of IFDs, of tag entries and of array values, so a crafted file cannot make this allocate more than the file holds.
    Raises ``CogValidationError``."""
    if len(buf) < 16:
        raise CogValidationError("not a COG: too short for a TIFF header")
    bo = bytes(buf[:2])
    if bo == b"MM":
        raise CogValidationError(
            "not a COG: a big-endian TIFF (GDAL's COG driver writes little-endian)"
        )
    if bo != b"II":
        raise CogValidationError("not a COG: not a TIFF")
    e = "<"
    (magic,) = struct.unpack_from("<H", buf, 2)
    if magic == 42:
        big, nfmt, nsize, esize, vsize = False, "H", 2, 12, 4
        (off,) = struct.unpack_from("<I", buf, 4)
    elif magic == 43:
        big, nfmt, nsize, esize, vsize = True, "Q", 8, 20, 8
        (off,) = struct.unpack_from("<Q", buf, 8)
    else:
        raise CogValidationError("not a COG: not a TIFF")
    ptr = "Q" if big else "I"
    psize = 8 if big else 4
    ifds, seen = [], set()
    entries_left = len(buf) // esize
    declared = 0  # bytes of the offset and size arrays the IFDs declare
    while off:
        if off in seen or off + nsize > len(buf):
            raise CogValidationError("not a COG: the IFD chain is broken")
        if len(ifds) >= _MAX_IFDS:
            raise CogValidationError(f"not a COG: more than {_MAX_IFDS} IFDs")
        seen.add(off)
        (n,) = struct.unpack_from(e + nfmt, buf, off)
        p = off + nsize
        end = p + n * esize + psize
        entries_left -= n
        if end > len(buf) or entries_left < 0:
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
            if typ in _TYPE_CODES:
                tags[tag] = (typ, count, field)
            if tag in (
                _TAG_TILE_OFFSETS,
                _TAG_TILE_BYTE_COUNTS,
                _TAG_STRIP_OFFSETS,
                _TAG_STRIP_BYTE_COUNTS,
            ):
                declared += size
        if declared > len(buf):
            raise CogValidationError(
                "not a COG: the IFDs declare more block offsets and sizes than the file can hold"
            )
        (nxt,) = struct.unpack_from(e + ptr, buf, p + n * esize)
        sub = tags.get(_TAG_SUBFILE_TYPE)
        subfile = 0
        if sub is not None and sub[1] >= 1:
            subfile = struct.unpack_from(e + _TYPE_CODES[sub[0]][0], buf, sub[2])[0]
        ifds.append(_Ifd(buf, e, off, end, region_end, subfile, tags))
        if nxt and nxt <= off:
            raise CogValidationError("not a COG: the IFDs are not in increasing order")
        off = nxt
    if not ifds:
        raise CogValidationError("not a COG: no IFD")
    return e, big, ifds


def _ghost_header(buf, big, first_ifd):
    """The ghost header's text, after the checks that name a COG: it is there, the layout is IFDs-before-data, the
    edition is not known incompatible, and the main IFD sits right after it."""
    pos = 16 if big else 8
    pattern = _GHOST % 0
    head = bytes(buf[pos : pos + len(pattern)]).decode("latin1")
    if not head.startswith("GDAL_STRUCTURAL_METADATA_SIZE="):
        raise CogValidationError(
            "not a COG: no GDAL structural metadata (ghost header) after the TIFF header"
        )
    try:
        size = int(head[len("GDAL_STRUCTURAL_METADATA_SIZE=") :][:6])
    except ValueError:
        raise CogValidationError(
            "not a COG: the ghost header's size is not a number"
        ) from None
    meta = bytes(buf[pos + len(pattern) : pos + len(pattern) + size]).decode("latin1")
    if "LAYOUT=IFDS_BEFORE_DATA" not in meta:
        raise CogValidationError("not a COG: the layout is not IFDS_BEFORE_DATA")
    if "KNOWN_INCOMPATIBLE_EDITION=YES" in meta:
        raise CogValidationError(
            "not a COG: KNOWN_INCOMPATIBLE_EDITION=YES is declared in the file"
        )
    expected = pos + len(pattern) + size
    expected += expected % 2
    if first_ifd.offset != expected:
        raise CogValidationError(
            f"not a COG: the main IFD is at {first_ifd.offset}, it should be at {expected}"
        )
    return meta


def _increasing(offsets):
    """True when the non-zero values never decrease."""
    last = 0
    for o in offsets:
        if o == 0:
            continue
        if o < last:
            return False
        last = o
    return True


def _blocks_in_order(ifd):
    """True when the blocks of an IFD are in increasing order of offset. Pixel-interleaved and single-band images keep
    one array in that order. Band-interleaved ones list the blocks band by band (so the array increases), and
    tile-interleaved ones list them the same way but lay them out tile by tile (so the array taken tile by tile
    increases); either is in order."""
    offsets = ifd.offsets
    planar = ifd.number(_TAG_PLANAR_CONFIG, 1)
    bands = ifd.number(_TAG_SAMPLES_PER_PIXEL, 1)
    if _increasing(offsets):
        return True
    if planar == 2 and bands > 1 and len(offsets) % bands == 0:
        per = len(offsets) // bands
        return _increasing(
            [offsets[b * per + t] for t in range(per) for b in range(bands)]
        )
    return False


def _check_structure(buf) -> int:
    """GDAL's COG layout rules (``validate_cloud_optimized_geotiff`` with ``full_check``) on the file's structure: the
    IFDs, and the size leader and trailer bytes of each block, that is the structure of the whole file and about eight
    bytes of each block, never its pixels. The ghost header and the IFD count are checked before any array of block
    offsets is read. The rules:

    * the ghost header names the IFDs-before-data layout; the main IFD sits right after it; the IFDs are in increasing
      order, and no data starts before the last of them ends;
    * each overview is no larger than the one before it, the first no larger than the main image;
    * the data runs from the smallest overview to the main image;
    * the blocks of each IFD are in increasing order, each lies inside the file, and has the size leader and the
      repeated trailer bytes the ghost header declares (a file cut short fails);
    * with the mask interleaved with the imagery (pixel-interleaved images), each mask block follows its image block.

    Returns the number of overviews (reduced-resolution IFDs that are no mask)."""
    e, big, ifds = _walk_ifds(buf)
    meta = _ghost_header(buf, big, ifds[0])
    leader = "BLOCK_LEADER=SIZE_AS_UINT4" in meta
    trailer = "BLOCK_TRAILER=LAST_4_BYTES_REPEATED" in meta
    row_major = "BLOCK_ORDER=ROW_MAJOR" in meta
    interleaved_mask = "MASK_INTERLEAVED_WITH_IMAGERY=YES" in meta
    ifd_end = max(i.region_end for i in ifds)
    images = [i for i in ifds if not i.is_mask]
    masks = [i for i in ifds if i.is_mask]
    # overviews by descending size
    for prev, cur in zip(images, images[1:]):
        if cur.width > prev.width or cur.length > prev.length:
            raise CogValidationError(
                "not a COG: an overview is larger than the image before it"
            )
    for ifd in ifds:
        if row_major and not _blocks_in_order(ifd):
            raise CogValidationError(
                "not a COG: the blocks of an IFD are not in increasing order"
            )
        for off, cnt in zip(ifd.offsets, ifd.counts):
            if off == 0:
                continue
            if off < ifd_end:
                raise CogValidationError(
                    "not a COG: image data starts before the last IFD ends"
                )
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
    firsts = [i.first_block() for i in images]
    blocks = [f for f in firsts if f]
    if any(a < b for a, b in zip(blocks, blocks[1:])):
        raise CogValidationError(
            "not a COG: the image data is not ordered from the smallest overview to the main image"
        )
    # a mask interleaved with the imagery: each mask block follows its image block (leader, data, trailer)
    if interleaved_mask:
        # the mask of the main image, then those of the overviews, in the order of the images
        paired = [m for m in masks if not m.subfile & 1] + [
            m for m in masks if m.subfile & 1
        ]
        for image, mask in zip(images, paired):
            if image.number(_TAG_PLANAR_CONFIG, 1) != 1:
                continue
            gap = (4 if leader else 0) + (4 if trailer else 0)
            for off, cnt, moff in zip(image.offsets, image.counts, mask.offsets):
                if off > 0 and moff > 0 and moff != off + cnt + gap:
                    raise CogValidationError(
                        "not a COG: a mask block is not right after its image block"
                    )
    return sum(1 for i in ifds if i.is_overview)


def validate_cog(src, blocksize: Optional[int] = None) -> CogInfo:
    """Check that ``src`` is a COG as GDAL's COG driver writes it, by the layout rules of GDAL's
    ``validate_cloud_optimized_geotiff`` with ``full_check`` (see ``_check_structure``) and, through GDAL, a GeoTIFF
    with ``LAYOUT=COG``, tiled at ``blocksize`` in every band when it is given, with overviews when the raster is larger
    than one block. The overview count GDAL reads must equal the IFDs' (a mask IFD beside an overview is no overview).

    It reads the structure of the whole file and the leader and trailer of each block. It does not read the pixels: a
    byte that is corrupt inside a block's data is not detected (GDAL's validator does not detect it either).

    ``src`` is the bytes of the file, or the path of a local file (mapped, not read whole). Returns the
    :class:`CogInfo`; raises :class:`CogValidationError`, naming what is wrong.
    """
    from databricks.labs.gbx._gdal_policy import open_bytes, open_data

    try:
        from rasterio.errors import RasterioIOError
    except ImportError:  # pragma: no cover - rasterio is a dependency

        class RasterioIOError(Exception):
            pass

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
        try:
            with open_bytes(raw) as ds:
                return _validate_open(ds, blocksize, walked)
        except RasterioIOError as exc:
            raise CogValidationError(f"not a COG: GDAL cannot read it: {exc}") from None
    path = os.fspath(src)
    try:
        with (
            open(path, "rb") as fh,
            mmap.mmap(fh.fileno(), 0, access=mmap.ACCESS_READ) as buf,
        ):
            walked = _check_structure(buf)
    except CogValidationError:
        raise
    except Exception as exc:
        raise CogValidationError(f"not a COG: {type(exc).__name__}: {exc}") from None
    try:
        with open_data(path) as ds:
            return _validate_open(ds, blocksize, walked)
    except RasterioIOError as exc:
        raise CogValidationError(f"not a COG: GDAL cannot read it: {exc}") from None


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
