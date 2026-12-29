"""``xyz_gbx``: write a tile pyramid as ``{z}/{x}/{y}.{ext}`` files (write-only).

Input is exactly ``z, x, y, bytes``, the ``pmtiles_gbx`` contract. Executors write one file per row; the driver writes
the marker ``.gbx-xyz.json`` (and an optional catalog file) last, so a reader can tell a finished tree from a partial
one. The marker is first written before any task runs, with ``"status": "writing"``: a first write that is killed leaves
that marker, and both modes accept such a folder (``append`` skips tiles that are there, ``overwrite`` clears it). The
commit replaces it with the final marker, ``"status": "complete"``. An ``append`` into a complete tree also sets
``"writing"`` first, so a killed append shows as partial; a commit after a ``"writing"`` marker counts the tiles and zooms
from the folder. A failed task removes its own files; an aborted job removes the files of the tasks that finished (and
an aborted append puts the complete marker back). On commit, every catalog file in the folder is refreshed.

Options: ``scheme`` (``xyz``, the default, or ``tms``: the y of the file name is flipped), ``tileCompression``
(``none``, the default, or ``gzip``; MVT only, and a payload that is gzip already is written as it is) and ``catalog``
(``none``, the default, ``tilejson`` or ``metadata``: a small document next to the tree). Save modes are ``append`` and
``overwrite``; Spark refuses a write with no mode (its default, ``errorifexists``, is not supported for a Python data
source). Both modes refuse a non-empty folder the writer did not make (no marker), so a folder with other files in it is
never touched. ``append`` skips a raster tile that already holds the same bytes (a retry or a rerun) and refuses one with other
bytes; it also refuses a ``scheme`` that differs from the tree's. A repeated MVT tile keeps its last write. The path must
be local or a ``/Volumes`` path (other schemes are refused).
"""

from __future__ import annotations

import gzip
import json
import os
import re
import shutil
import time
import zlib
from dataclasses import dataclass, field
from typing import Dict, Iterator, List, Optional

from pyspark.sql.datasource import DataSource, DataSourceWriter, WriterCommitMessage
from pyspark.sql.types import StructType

from databricks.labs.gbx.ds._listing import to_local_path
from databricks.labs.gbx.ds.pmtiles import INPUT_SCHEMA

MARKER = ".gbx-xyz.json"
CATALOG = {"tilejson": "tilejson.json", "metadata": "metadata.json"}
# Clock skew between the driver, the executors and the Volume: a skipped file newer than the job start minus this
# margin may have been written by an earlier attempt of this job.
_CLOCK_SKEW_MARGIN_S = 120
EXT = {"png": "png", "jpeg": "jpg", "webp": "webp", "mvt": "pbf", "avif": "avif"}


def _refuse(what: str, fix: str) -> ValueError:
    return ValueError(f"xyz_gbx: {what}. Fix: {fix}")


def _is_gzip(data: bytes) -> bool:
    return data[:2] == b"\x1f\x8b"


def _same_bytes(path: str, payload: bytes) -> bool:
    if os.path.getsize(path) != len(payload):
        return False
    with open(path, "rb") as fh:
        return fh.read() == payload


def _tile_type(data: bytes) -> str:
    """The tile type name of one payload (``png``, ``jpeg``, ``webp``, ``avif`` or ``mvt``); gzip is looked through."""
    from databricks.labs.gbx.ds.tiles._header import sniff_tile_type

    head = data
    if _is_gzip(data):
        try:
            head = zlib.decompressobj(31).decompress(data, 32)
        except zlib.error:
            head = b""
    return sniff_tile_type(head).name.lower()


_EXT_KIND = {ext: kind for kind, ext in EXT.items()}


def _scan(root: str):
    """``(tiles, minzoom, maxzoom, kinds)`` of the ``{z}/{x}/{y}.{ext}`` files under ``root``, read from the folder."""
    tiles, zooms, kinds = 0, [], set()
    for z in os.listdir(root):
        zdir = os.path.join(root, z)
        if not (z.isdigit() and os.path.isdir(zdir)):
            continue
        for x in os.listdir(zdir):
            xdir = os.path.join(zdir, x)
            if not (x.isdigit() and os.path.isdir(xdir)):
                continue
            for name in os.listdir(xdir):
                stem, _, ext = name.rpartition(".")
                if stem.isdigit() and ext in _EXT_KIND:
                    tiles += 1
                    zooms.append(int(z))
                    kinds.add(_EXT_KIND[ext])
    return (
        tiles,
        (min(zooms) if zooms else None),
        (max(zooms) if zooms else None),
        kinds,
    )


@dataclass
class XyzCommitMessage(WriterCommitMessage):
    paths: List[str] = field(default_factory=list)
    # identical files that were already there: from an earlier attempt of this job (new) or from an earlier write (old)
    skipped_new: List[str] = field(default_factory=list)
    skipped_old: List[str] = field(default_factory=list)
    tile_type: Optional[str] = None
    minzoom: Optional[int] = None
    maxzoom: Optional[int] = None


class XyzGbxDataSource(DataSource):
    @classmethod
    def name(cls) -> str:
        return "xyz_gbx"

    def schema(self) -> StructType:
        return INPUT_SCHEMA

    def writer(self, schema: StructType, overwrite: bool) -> DataSourceWriter:
        got = [f"{f.name}:{f.dataType.simpleString()}" for f in schema.fields]
        if got != ["z:int", "x:int", "y:int", "bytes:binary"]:
            raise _refuse(
                f"got columns {', '.join(got)}",
                "select exactly (z:int, x:int, y:int, bytes:binary)",
            )
        path = self.options.get("path")
        if not path:
            raise _refuse("no output path", "call .save(<folder>)")
        local = to_local_path(path)
        if re.match(r"^[A-Za-z][A-Za-z0-9+.\-]*:", local):
            raise _refuse(
                f"{path} is not a local or Volume path",
                "write to a UC Volume path (/Volumes/<catalog>/<schema>/<volume>/<folder>)",
            )
        return XyzGbxWriter(local, dict(self.options), overwrite)


class XyzGbxWriter(DataSourceWriter):
    def __init__(self, root: str, options: Dict[str, str], overwrite: bool):
        # PySpark lowercases option keys (tileCompression -> tilecompression); normalise once.
        opts = {k.lower(): v for k, v in options.items()}
        self.root = root.rstrip("/") or "/"
        self.scheme = opts.get("scheme", "xyz").lower()
        if self.scheme not in ("xyz", "tms"):
            raise _refuse(f"scheme {self.scheme!r}", "use xyz or tms")
        compression = opts.get("tilecompression", "none").lower()
        if compression not in ("none", "gzip"):
            raise _refuse(f"tileCompression {compression!r}", "use none or gzip")
        self.gzip = compression == "gzip"
        self.catalog = opts.get("catalog", "none").lower()
        if self.catalog not in ("tilejson", "metadata", "none"):
            raise _refuse(f"catalog {self.catalog!r}", "use tilejson, metadata or none")
        # internal (the tiles export sets it): the ``gbx:time`` block of the one time step the folder holds
        step_time = opts.get("steptime")
        try:
            self.step_time = json.loads(step_time) if step_time else None
        except ValueError as exc:
            raise _refuse(
                f"stepTime is not JSON ({type(exc).__name__})", "leave stepTime unset"
            ) from exc
        self.append = not overwrite
        marker = os.path.join(self.root, MARKER)
        populated = os.path.isdir(self.root) and bool(os.listdir(self.root))
        if populated and not os.path.isfile(marker):
            raise _refuse(
                f"{self.root} is not empty and not a GeoBrix tile folder",
                "write to an empty or new folder",
            )
        self.previous = None
        self.job_start = (
            time.time()
        )  # tasks tell a file of an earlier attempt of this job from an older one
        self.leftover = False  # a provisional marker from a write that did not finish
        if self.append and os.path.isfile(marker):
            try:
                with open(marker) as fh:
                    self.previous = json.load(fh)
                previous_scheme = self.previous["scheme"]
            except (ValueError, KeyError, TypeError) as exc:
                raise _refuse(
                    f"{marker} cannot be read ({type(exc).__name__})",
                    f"delete {marker}, or the folder",
                ) from exc
            self.leftover = self.previous.get("status", "complete") == "writing"
            if previous_scheme != self.scheme:
                raise _refuse(
                    f"{self.root} holds a {previous_scheme} tree and scheme={self.scheme} was given",
                    f"pass scheme={previous_scheme}, or use mode('overwrite')",
                )
        if overwrite and populated:
            shutil.rmtree(self.root)
        os.makedirs(self.root, exist_ok=True)
        # Before any task writes: a write that is killed from here on leaves a folder both modes accept, marked partial.
        if not os.path.isfile(marker):
            self._write_marker({"status": "writing"})
        elif self.previous is not None and not self.leftover:
            # An append into a complete tree: a killed append leaves "writing", so its rerun reads the folder (commit).
            # An aborted one puts the complete marker back (abort).
            kept = {
                k: v
                for k, v in self.previous.items()
                if k not in ("writer", "version", "scheme")
            }
            self._write_marker({**kept, "status": "writing"})

    def _write_marker(self, fields: Dict) -> None:
        from databricks.labs.gbx import __version__

        doc = {
            "writer": "xyz_gbx",
            "version": __version__,
            "scheme": self.scheme,
            **fields,
        }
        with open(os.path.join(self.root, MARKER), "w") as fh:
            json.dump(doc, fh)

    def _file(self, z: int, x: int, y: int, ext: str) -> str:
        row = (2**z - 1 - y) if self.scheme == "tms" else y
        return os.path.join(self.root, str(z), str(x), f"{row}.{ext}")

    def write(self, iterator: Iterator) -> WriterCommitMessage:
        msg = XyzCommitMessage()
        made: List[str] = (
            []
        )  # directories this task created, so a failure leaves none behind
        # a pre-existing file (an MVT tile written over) is never in msg.paths, so a failure never deletes it
        try:
            for row in iterator:
                z, x, y, data = int(row[0]), int(row[1]), int(row[2]), row[3]
                if data is None:
                    raise _refuse(
                        f"tile {z}/{x}/{y} has no bytes",
                        "filter out NULL tiles before the write",
                    )
                if not (0 <= z <= 30 and 0 <= x < 2**z and 0 <= y < 2**z):
                    raise _refuse(
                        f"tile {z}/{x}/{y} is outside the grid",
                        "z is 0 to 30 and x, y are 0 to 2^z - 1",
                    )
                data = bytes(data)
                kind = _tile_type(data)
                if msg.tile_type is not None and kind != msg.tile_type:
                    raise _refuse(
                        f"mixed tile types ({msg.tile_type}, {kind})",
                        "write one tile type per folder",
                    )
                msg.tile_type = kind
                target = self._file(z, x, y, EXT[kind])
                payload = (
                    gzip.compress(data)
                    if self.gzip and kind == "mvt" and not _is_gzip(data)
                    else data
                )
                msg.minzoom = z if msg.minzoom is None else min(msg.minzoom, z)
                msg.maxzoom = z if msg.maxzoom is None else max(msg.maxzoom, z)
                existed = os.path.exists(target)
                if existed and kind != "mvt":
                    if _same_bytes(target, payload):
                        # counted at commit, never removed
                        if (
                            os.path.getmtime(target)
                            >= self.job_start - _CLOCK_SKEW_MARGIN_S
                        ):
                            msg.skipped_new.append(target)
                        else:
                            msg.skipped_old.append(target)
                        continue  # a retry or a rerun: the tile is already there
                    raise _refuse(
                        f"{target} already exists with different bytes",
                        "write to a new folder, or use mode('overwrite')",
                    )
                self._make_dirs(os.path.dirname(target), made)
                if not existed:
                    msg.paths.append(
                        target
                    )  # only files this task made are removed when it fails
                with open(
                    target, "wb"
                ) as fh:  # one sequential write: no rename on a Volume
                    fh.write(payload)
        except BaseException:
            for p in msg.paths:
                if os.path.exists(p):
                    os.remove(p)
            for d in reversed(made):
                try:
                    os.rmdir(d)  # only when empty: another task may share it
                except OSError:
                    pass
            raise
        return msg

    def _make_dirs(self, directory: str, made: List[str]) -> None:
        missing = []
        d = directory
        while d != self.root and not os.path.isdir(d):
            missing.append(d)
            d = os.path.dirname(d)
        for d in reversed(missing):
            try:
                os.mkdir(d)
            except FileExistsError:  # another task made it first
                continue
            made.append(d)

    def commit(self, messages: List[Optional[WriterCommitMessage]]) -> None:
        # A task that skipped every tile (a retry of a killed task) still counts: its files are on disk.
        msgs = [
            m
            for m in messages
            if isinstance(m, XyzCommitMessage)
            and (m.paths or m.skipped_new or m.skipped_old)
        ]
        kinds = {m.tile_type for m in msgs}
        # Read the folder after a killed first write (its counts were never written), and for an append into a
        # complete tree when a task found a file of an earlier attempt of this job (it is not in the earlier count).
        # A file older than the job is in the earlier count already: an identical rerun needs no scan.
        rescan = bool(
            self.leftover or (self.previous and any(m.skipped_new for m in msgs))
        )
        if rescan:
            tiles, minzoom, maxzoom, found = _scan(self.root)
            kinds |= found
        if not rescan and self.previous:
            kinds.add(self.previous["tile_type"])
        kinds.discard(None)
        if len(kinds) > 1:
            self.abort(messages)
            raise _refuse(
                f"mixed tile types {sorted(kinds)}", "write one tile type per folder"
            )
        if not kinds:
            self._drop_provisional_marker()
            return
        if rescan:
            zooms = [minzoom, maxzoom]
        else:
            zooms = [m.minzoom for m in msgs] + [m.maxzoom for m in msgs]
            # distinct files, not rows; of an append, a file older than the job is in the earlier count
            tiles = len(
                {
                    p
                    for m in msgs
                    for p in (
                        *m.paths,
                        *m.skipped_new,
                        *(() if self.previous else m.skipped_old),
                    )
                }
            )
            if self.previous:
                zooms += [self.previous["minzoom"], self.previous["maxzoom"]]
                tiles += int(self.previous["tiles"])
        marker = {
            "tile_type": kinds.pop(),
            "minzoom": min(zooms),
            "maxzoom": max(zooms),
            "tiles": tiles,
            "status": "complete",
        }
        if self.step_time is not None:
            marker["gbx:time"] = self.step_time
        # The catalog asked for, and any catalog an earlier write left, so none keeps an old zoom range.
        names = {CATALOG[c] for c in CATALOG if c == self.catalog}
        names |= {
            n for n in CATALOG.values() if os.path.isfile(os.path.join(self.root, n))
        }
        for name in sorted(names):
            self._write_catalog(name, {"scheme": self.scheme, **marker})
        self._write_marker(marker)

    def _write_catalog(self, name: str, marker: Dict) -> None:
        # TileJSONCatalog describes PMTiles shards (a shards array), not a {z}/{x}/{y} template, so the document is
        # built here.
        doc = {
            "tilejson": "3.0.0",
            "scheme": marker["scheme"],
            "minzoom": marker["minzoom"],
            "maxzoom": marker["maxzoom"],
            "tiles": ["{z}/{x}/{y}." + EXT[marker["tile_type"]]],
        }
        if "gbx:time" in marker:
            doc["gbx:time"] = marker["gbx:time"]
        with open(os.path.join(self.root, name), "w") as fh:
            json.dump(doc, fh)

    def abort(self, messages: List[Optional[WriterCommitMessage]]) -> None:
        for m in messages:
            if isinstance(m, XyzCommitMessage):
                for p in m.paths:
                    if os.path.exists(p):
                        os.remove(p)
        self._prune_empty_dirs()
        if self.previous is not None and not self.leftover:
            # an append into a complete tree: its files are gone, so the tree is the complete one it was
            with open(os.path.join(self.root, MARKER), "w") as fh:
                json.dump(self.previous, fh)
        else:
            self._drop_provisional_marker()

    def _drop_provisional_marker(self) -> None:
        """Remove the provisional marker when it is all the folder holds, as the folder was before the write."""
        marker = os.path.join(self.root, MARKER)
        try:
            with open(marker) as fh:
                status = json.load(fh).get("status", "complete")
        except (OSError, ValueError, AttributeError):
            return
        if status == "writing" and os.listdir(self.root) == [MARKER]:
            os.remove(marker)

    def _prune_empty_dirs(self) -> None:
        for dirpath, _, _ in sorted(os.walk(self.root), key=lambda t: -len(t[0])):
            if dirpath != self.root and not os.listdir(dirpath):
                os.rmdir(dirpath)
