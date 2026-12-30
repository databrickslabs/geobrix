"""Entries-driven sharding. ``write()`` (executor) appends tile bytes to a
per-partition indexed scratch (bytes file + entries index) with NO shard
assignment. ``commit()`` (driver) reads only the entries metadata, assigns each
tile to a shard (fixed or adaptive), then streams each shard's bytes back in
tileid order — tile bytes never load on the driver in bulk."""

from __future__ import annotations

import json
import os
import uuid
from collections import defaultdict
from dataclasses import dataclass
from typing import Dict, Iterator, List, Optional, Tuple

from databricks.labs.gbx.ds.tiles.grid import Grid, TileKey

OVERVIEW = "overview"
_MAX_SHARD_ZOOM = 14  # cap adaptive subdivision depth


@dataclass
class Entry:
    z: int
    x: int
    y: int
    tileid: int
    offset: int
    length: int
    bin_path: str
    step: Optional[int] = (
        None  # a series step (microseconds since 1970, tiles._time.micros), else None
    )
    blob: Optional[bytes] = (
        None  # the tile itself, for a task that holds its tiles in memory (no bin to read)
    )


class ScratchWriter:
    """Append tile bytes to one partition's scratch bin + collect an index."""

    def __init__(self, scratch_dir: str):
        os.makedirs(scratch_dir, exist_ok=True)
        uid = uuid.uuid4().hex
        self.bin_path = os.path.join(scratch_dir, f"part-{uid}.bin")
        self.idx_path = os.path.join(scratch_dir, f"part-{uid}.idx")
        self._f = open(self.bin_path, "wb")
        # six fields, or seven with a series step
        self._entries: List[Tuple[int, ...]] = []
        self._offset = 0

    def add(
        self,
        z: int,
        x: int,
        y: int,
        tileid: int,
        data: bytes,
        step: Optional[int] = None,
    ) -> None:
        self._f.write(data)
        e = (z, x, y, tileid, self._offset, len(data))
        self._entries.append(e if step is None else e + (step,))
        self._offset += len(data)

    def close(self) -> Tuple[str, str]:
        self._f.close()
        self._compact()
        with open(self.idx_path, "w") as fh:
            json.dump(
                {"bin": os.path.basename(self.bin_path), "entries": self._entries},
                fh,
            )
        return self.bin_path, self.idx_path

    def _compact(self) -> None:
        """Merge the rows of one tile id this partition holds, so the driver indexes tiles.

        A vector pyramid (``gbx_st_asmvt_pyramid``) has one row per feature and tile. Left as
        rows, the driver would hold an index entry for each of them (about 300 bytes a row)
        and merge every tile there. Each partition folds its own rows of a tile first: the
        driver then sees at most one entry per tile and partition. The merged tiles go to a
        new bin (no rename, as a FUSE Volume does not rename reliably) and the old one goes.
        """
        by_key: Dict[Tuple[Optional[int], int], List[int]] = defaultdict(list)
        for k, e in enumerate(self._entries):
            by_key[(e[6] if len(e) > 6 else None, e[3])].append(k)
        if len(by_key) == len(self._entries):
            return  # one row per tile id (and step): nothing to fold
        from databricks.labs.gbx.ds.tiles.merge import is_mvt, merge_mvt_blobs

        old_path = self.bin_path
        self.bin_path = old_path[: -len(".bin")] + "-c.bin"
        entries: List[Tuple[int, ...]] = []
        offset = 0
        with open(old_path, "rb") as src, open(self.bin_path, "wb") as dst:

            def read(k: int) -> bytes:
                off, length = self._entries[k][4:6]
                src.seek(off)
                return src.read(length)

            def put(k: int, data: bytes, step: Optional[int]) -> None:
                nonlocal offset
                z, x, y, tileid = self._entries[k][:4]
                dst.write(data)
                e = (z, x, y, tileid, offset, len(data))
                entries.append(e if step is None else e + (step,))
                offset += len(data)

            for (step, _tileid), rows in sorted(
                by_key.items(), key=lambda kv: (kv[0][0] or 0, kv[0][1])
            ):
                payloads = [read(k) for k in rows]
                if len(rows) > 1 and all(is_mvt(b) for b in payloads):
                    put(rows[0], merge_mvt_blobs(payloads, strict=True), step)
                elif len(rows) > 1 and step is not None:
                    # a series: raster repeats of one tile and step stay separate entries, so the driver sees them
                    for k, data in zip(rows, payloads):
                        put(k, data, step)
                else:
                    put(rows[0], payloads[0], step)
        os.remove(old_path)
        self._entries = entries


def read_entries(idx_path: str, scratch_dir: str) -> List[Entry]:
    with open(idx_path) as fh:
        doc = json.load(fh)
    bin_path = os.path.join(scratch_dir, doc["bin"])
    return [
        Entry(*e[:6], bin_path, e[6] if len(e) > 6 else None) for e in doc["entries"]
    ]


def assign_shards(
    entries: List[Entry],
    shard_zoom: int,
    grid: Grid,
    target_tiles_per_shard: Optional[int] = None,
) -> Dict[object, List[Entry]]:
    """Group entries into shards. ``z < shard_zoom`` go to OVERVIEW; the rest are
    keyed by fixed parent or adaptively subdivided. Keys are (sz,sx,sy) tuples."""
    overview = [e for e in entries if e.z < shard_zoom]
    body = [e for e in entries if e.z >= shard_zoom]

    if target_tiles_per_shard is None:
        groups: Dict[object, List[Entry]] = defaultdict(list)
        for e in body:
            groups[grid.parent(e.z, e.x, e.y, shard_zoom)].append(e)
        result: Dict[object, List[Entry]] = dict(groups)
    else:
        result = _adaptive(body, shard_zoom, grid, target_tiles_per_shard)

    if overview:
        result[OVERVIEW] = overview
    return result


def _adaptive(
    entries: List[Entry], base_zoom: int, grid: Grid, target: int
) -> Dict[object, List[Entry]]:
    result: Dict[object, List[Entry]] = {}

    def recurse(zoom: int, cell_entries: List[Entry]) -> None:
        if len(cell_entries) <= target or zoom >= _MAX_SHARD_ZOOM:
            e0 = cell_entries[0]
            result[grid.parent(e0.z, e0.x, e0.y, zoom)] = cell_entries
            return
        buckets: Dict[TileKey, List[Entry]] = defaultdict(list)
        for e in cell_entries:
            buckets[grid.parent(e.z, e.x, e.y, zoom + 1)].append(e)
        # If subdivision did not actually split (all entries clamp to <= zoom),
        # keep them here to avoid infinite recursion.
        if len(buckets) == 1 and zoom + 1 > max(e.z for e in cell_entries):
            e0 = cell_entries[0]
            result[grid.parent(e0.z, e0.x, e0.y, zoom)] = cell_entries
            return
        for sub in buckets.values():
            recurse(zoom + 1, sub)

    base: Dict[TileKey, List[Entry]] = defaultdict(list)
    for e in entries:
        base[grid.parent(e.z, e.x, e.y, base_zoom)].append(e)
    for cell in base.values():
        recurse(base_zoom, cell)
    return result


def stream_sorted(entries: List[Entry]) -> Iterator[Tuple[int, bytes]]:
    """Yield (tileid, bytes) in ascending tileid order, reading from scratch bins.

    Rows sharing a tile id are one tile: vector (MVT) payloads are merged into a
    single multi-feature tile (``gbx_st_asmvt_pyramid`` emits one row per feature and
    tile); raster payloads cannot be combined, so the first one is kept, as in
    ``gbx_pmtiles_agg``.
    """
    from databricks.labs.gbx.ds.tiles.merge import is_mvt, merge_mvt_blobs

    ordered = sorted(entries, key=lambda e: e.tileid)
    handles: Dict[str, object] = {}

    def read(e: Entry) -> bytes:
        if e.blob is not None:
            return e.blob
        fh = handles.get(e.bin_path)
        if fh is None:
            fh = handles[e.bin_path] = open(e.bin_path, "rb")
        fh.seek(e.offset)
        return fh.read(e.length)

    try:
        i = 0
        while i < len(ordered):
            j = i + 1
            while j < len(ordered) and ordered[j].tileid == ordered[i].tileid:
                j += 1
            first = read(ordered[i])
            if j - i > 1:
                payloads = [first] + [read(e) for e in ordered[i + 1 : j]]
                # every payload is sniffed: images (also gzip-wrapped) keep the first
                if all(is_mvt(b) for b in payloads):
                    yield ordered[i].tileid, merge_mvt_blobs(payloads, strict=True)
                else:
                    yield ordered[i].tileid, first
            else:
                yield ordered[i].tileid, first
            i = j
    finally:
        for fh in handles.values():
            fh.close()
