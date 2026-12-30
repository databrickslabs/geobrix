"""Tile-archive backends: turn one shard's sorted (tileid, bytes) stream into a
container file. ``PMTilesBackend`` is the first; MBTiles/MVT-dir slot in later."""

from __future__ import annotations

import errno
import gzip
import hashlib
import json
import os
import shutil
from typing import Callable, Iterable, Iterator, Optional, Protocol, Tuple, Union

from databricks.labs.gbx.ds.tiles._header import HeaderInfo

SortedTiles = Iterator[Tuple[int, bytes]]  # ascending tileid
#: What a backend takes: a factory that yields a fresh ascending stream per call (read twice,
#: nothing staged), a re-iterable, or one single-use iterator (spooled once beside the output).
TileSource = Union[Callable[[], SortedTiles], Iterable[Tuple[int, bytes]]]

#: PMTiles v3 header size; the root directory starts right after it.
_HEADER_LEN = 127
#: The root directory + header must fit the first 16 KiB, so a reader gets both in one request.
_ROOT_TARGET = 16384 - _HEADER_LEN


class ArchiveSpaceError(OSError):
    """The archive does not fit where it is written. The message names the size and a ``Fix:``."""


class TileArchiveBackend(Protocol):
    def assemble(
        self, sorted_tiles: TileSource, header_info: HeaderInfo, out_path: str
    ) -> None: ...


def _gzip_fixed(blob: bytes) -> bytes:
    """``blob`` (one gzip member) with its MTIME field zeroed.

    ``gzip.compress`` stamps the wall-clock second into every member, so two writes of the same
    tiles a second apart differ in those four bytes. Zeroing them (and nothing else, so the rest of the
    header stays what ``pmtiles`` writes) makes the archive a pure function of the tiles.
    """
    return blob[:4] + b"\x00\x00\x00\x00" + blob[8:]


def _serialize_directory(entries) -> bytes:
    from pmtiles.tile import serialize_directory

    return _gzip_fixed(serialize_directory(entries))


def _optimize_directories(entries, target_root_len: int):
    """``pmtiles.writer.optimize_directories`` with clock-free (MTIME 0) directories.

    Same split as the Writer (a root that fits ``target_root_len``, else leaf directories of 4096
    entries, doubling until it does); the byte-identity tests hold the two together.
    """
    from pmtiles.tile import Entry

    whole = _serialize_directory(entries)
    if len(whole) < target_root_len:
        return whole, b""
    leaf_size = 4096
    while True:
        leaves = bytearray()
        root_entries = []
        for i in range(0, len(entries), leaf_size):
            chunk = _serialize_directory(entries[i : i + leaf_size])
            root_entries.append(Entry(entries[i].tile_id, len(leaves), len(chunk), 0))
            leaves += chunk
        root = _serialize_directory(root_entries)
        if len(root) < target_root_len:
            return root, bytes(leaves)
        leaf_size *= 2


def _human(n: int) -> str:
    return f"{n / 1024**3:.2f} GiB" if n >= 1024**3 else f"{n / 1024**2:.1f} MiB"


def _space_error(out_path: str, need: int, free: Optional[int]) -> ArchiveSpaceError:
    have = f" and {_human(free)} is free" if free is not None else ""
    return ArchiveSpaceError(
        errno.ENOSPC,
        f"the PMTiles archive needs {_human(need)} at {out_path}{have}. "
        "Fix: write it to a Volume or folder with that much room (the archive is streamed "
        "there, never staged on the driver's local disk), or export fewer tiles "
        "(a tileset, a time slice or a zoom range) into smaller archives",
    )


def _free_bytes(path: str) -> Optional[int]:
    """Free bytes of the filesystem holding ``path``; ``None`` when it does not say (some FUSE mounts report 0)."""
    probe = path
    while probe and not os.path.exists(probe):
        parent = os.path.dirname(probe)
        if parent == probe:
            break
        probe = parent
    try:
        usage = shutil.disk_usage(probe or ".")
    except OSError:
        return None
    return usage.free if usage.total > 0 else None


def _check_room(out_path: str, need: int) -> None:
    """Refuse before writing when the destination reports less free space than the archive needs."""
    free = _free_bytes(out_path)
    if free is not None and free < need:
        raise _space_error(out_path, need, free)


class PMTilesBackend:
    """Assemble a single ``.pmtiles`` archive from ascending-tileid tiles.

    The PMTiles v3 layout is header, root directory, metadata, leaf directories, then tile data, so the
    directories must be known before the first tile byte is written. Two passes over the tile stream do
    that with no staging: pass 1 reads each tile once to work out its content id, offset and length (it
    keeps the directory entries and a digest per distinct tile, never the bytes); pass 2 writes the
    header and directories, then streams each distinct tile straight to the output. The backend itself stages
    nothing on the local disk, and memory holds the directory plus one tile. Where the output goes is the caller's choice:
    a series write makes it local only for a step a quarter of its local-disk budget holds (``ds.pmtiles._LocalStage``),
    and a bigger step is assembled on the Volume, so the size of a step is never limited by the local disk.

    The output is byte-identical to the ``pmtiles`` package's ``Writer`` (the same de-duplication of
    identical tiles, run lengths, directory split and header), which buffers every tile in a local
    temporary file and copies it to the output at the end: an archive larger than the driver's local
    disk (Serverless) failed there with ``No space left on device``.
    """

    def assemble(
        self, sorted_tiles: TileSource, header_info: HeaderInfo, out_path: str
    ) -> None:
        if callable(sorted_tiles):
            factory = sorted_tiles
            return self._two_pass(factory, header_info, out_path)
        if (
            iter(sorted_tiles) is sorted_tiles
        ):  # single use: spool it beside the output, once
            return self._spooled(sorted_tiles, header_info, out_path)
        return self._two_pass(lambda: iter(sorted_tiles), header_info, out_path)

    # ---- pass 1: directory ----
    @staticmethod
    def _index(stream: SortedTiles):
        """Directory entries, a per-tile flag (1 = the tile's bytes are new), and the counts of the Writer."""
        from pmtiles.tile import Entry

        entries: list = []
        seen: dict = {}
        fresh = bytearray()
        offset = 0
        addressed = 0
        clustered = True
        for tileid, data in stream:
            if entries and tileid < entries[-1].tile_id:
                clustered = False
            key = hashlib.blake2b(data, digest_size=16).digest()
            found = seen.get(key)
            if found is not None:
                last = entries[-1]
                if tileid == last.tile_id + last.run_length and last.offset == found:
                    last.run_length += 1
                else:
                    entries.append(Entry(tileid, found, len(data), 1))
                fresh.append(0)
            else:
                entries.append(Entry(tileid, offset, len(data), 1))
                seen[key] = offset
                offset += len(data)
                fresh.append(1)
            addressed += 1
        return entries, fresh, offset, addressed, len(seen), clustered

    def _prefix(
        self,
        header_info: HeaderInfo,
        entries: list,
        data_len,
        addressed,
        contents,
        clustered,
    ) -> bytes:
        """Header + root directory + metadata + leaf directories, as ``Writer.finalize`` lays them out."""
        from pmtiles.tile import Compression, serialize_header, tileid_to_zxy

        header = header_info.header_dict()
        header["addressed_tiles_count"] = addressed
        header["tile_entries_count"] = len(entries)
        header["tile_contents_count"] = contents
        entries = sorted(entries, key=lambda e: e.tile_id)
        header["min_zoom"] = tileid_to_zxy(entries[0].tile_id)[0]
        header["max_zoom"] = tileid_to_zxy(entries[-1].tile_id)[0]
        root, leaves = _optimize_directories(entries, _ROOT_TARGET)
        meta = _gzip_fixed(gzip.compress(json.dumps(header_info.metadata).encode()))
        header["clustered"] = clustered
        header["internal_compression"] = Compression.GZIP
        header["root_offset"] = _HEADER_LEN
        header["root_length"] = len(root)
        header["metadata_offset"] = header["root_offset"] + len(root)
        header["metadata_length"] = len(meta)
        header["leaf_directory_offset"] = header["metadata_offset"] + len(meta)
        header["leaf_directory_length"] = len(leaves)
        header["tile_data_offset"] = header["leaf_directory_offset"] + len(leaves)
        header["tile_data_length"] = data_len
        return serialize_header(header) + root + meta + leaves

    def _two_pass(
        self, factory: Callable[[], SortedTiles], header_info: HeaderInfo, out_path: str
    ) -> None:
        entries, fresh, data_len, addressed, contents, clustered = self._index(
            factory()
        )
        if not entries:
            raise ValueError("no tiles to write into the PMTiles archive")
        prefix = self._prefix(
            header_info, entries, data_len, addressed, contents, clustered
        )
        _check_room(out_path, len(prefix) + data_len)
        try:
            with open(out_path, "wb") as f:
                f.write(prefix)
                k = written = 0
                for _tileid, data in factory():
                    if k >= len(fresh):
                        break
                    if fresh[k]:
                        f.write(data)
                        written += len(data)
                    k += 1
                if k != len(fresh) or written != data_len:
                    raise RuntimeError(
                        f"the tile stream changed between passes ({k} tiles / {written} bytes, "
                        f"then {len(fresh)} / {data_len}); the archive is not written"
                    )
        except OSError as exc:
            self._drop(out_path)
            if exc.errno == errno.ENOSPC:
                raise _space_error(
                    out_path, len(prefix) + data_len, _free_bytes(out_path)
                ) from exc
            raise
        except BaseException:
            self._drop(out_path)
            raise

    def _spooled(
        self, stream: SortedTiles, header_info: HeaderInfo, out_path: str
    ) -> None:
        """One-shot stream: the tile data goes to a file beside the output (never the local disk), then is copied."""
        from databricks.labs.gbx.ds import _scratch

        scratch = _scratch.new_scratch_dir(os.path.dirname(out_path) or ".")
        os.makedirs(scratch, exist_ok=True)
        spool = os.path.join(scratch, "tiles.bin")
        try:
            raw: list = []
            try:
                with open(spool, "wb") as sp:
                    for tileid, data in stream:
                        raw.append((tileid, len(data)))
                        sp.write(data)
            except OSError as exc:
                if exc.errno == errno.ENOSPC:
                    raise _space_error(
                        out_path, 2 * sum(n for _, n in raw), _free_bytes(out_path)
                    ) from exc
                raise

            def again() -> SortedTiles:
                with open(spool, "rb") as fh:
                    for tileid, length in raw:
                        yield tileid, fh.read(length)

            self._two_pass(again, header_info, out_path)
        finally:
            _scratch.remove_scratch_dir(scratch)

    @staticmethod
    def _drop(path: str) -> None:
        try:
            os.remove(path)
        except OSError:
            pass
