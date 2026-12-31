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
(``none``, the default, or ``gzip``; MVT and GeoJSON only, and a payload that is gzip already is written as it is) and ``catalog``
(``none``, the default, ``tilejson`` or ``metadata``: a small document next to the tree). Save modes are ``append`` and
``overwrite``; Spark refuses a write with no mode (its default, ``errorifexists``, is not supported for a Python data
source). Both modes refuse a non-empty folder the writer did not make (no marker), so a folder with other files in it is
never touched. ``append`` skips a raster tile that already holds the same bytes (a retry or a rerun) and refuses one with other
bytes; it also refuses a ``scheme`` that differs from the tree's. A repeated MVT or GeoJSON tile keeps its last write (merge the rows of a tile upstream). The path must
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
from databricks.labs.gbx.ds._series_rows import series_options_given
from databricks.labs.gbx.ds.pmtiles import INPUT_SCHEMA

MARKER = ".gbx-xyz.json"
CATALOG = {"tilejson": "tilejson.json", "metadata": "metadata.json"}
# Clock skew between the driver, the executors and the Volume: a skipped file newer than the job start minus this
# margin may have been written by an earlier attempt of this job.
_CLOCK_SKEW_MARGIN_S = 300
EXT = {
    "png": "png",
    "jpeg": "jpg",
    "webp": "webp",
    "mvt": "pbf",
    "avif": "avif",
    "geojson": "geojson",
}
#: Vector tile types: rows of one tile are merged upstream, the tile may be gzipped, and a repeated file of the same write
#: is overwritten (a tile another write made is refused).
VECTOR_TYPES = ("mvt", "geojson")
# a folder-series step holds one ``.gbx-part.{write id}.json`` per write that put tiles in it: a task writes it before its
# first tile there (so a second write knows the step is shared), and the commit fills it with that write's extent. The
# step marker is the union of the parts, so two writes of one new step both land in its extent.
_PART = ".gbx-part."


def _refuse(what: str, fix: str) -> ValueError:
    return ValueError(f"xyz_gbx: {what}. Fix: {fix}")


def _metadata_option(opts: Dict[str, str]) -> Dict:
    """The ``metadata`` option (JSON object: ``name``, ``description``, ``attribution``, ``vector_layers``...)."""
    from databricks.labs.gbx.ds._series_rows import metadata_option

    return metadata_option("xyz_gbx", opts)


def _scheme_and_compression(opts: Dict[str, str]):
    """``(scheme, gzip)`` of the lower-cased options of either writer."""
    from databricks.labs.gbx.tiles import _series as S

    return S.scheme_and_compression(opts)


def _grow(rect: List[int], x0: int, x1: int, y0: int, y1: int) -> None:
    """Widen ``rect`` ([xmin, xmax, ymin, ymax]) to hold the given x and y range."""
    rect[0], rect[1] = min(rect[0], x0), max(rect[1], x1)
    rect[2], rect[3] = min(rect[2], y0), max(rect[3], y1)


def _prune_empty_dirs(top: str) -> None:
    """Remove the empty directories below ``top`` (not ``top`` itself)."""
    for dirpath, _, _ in sorted(os.walk(top), key=lambda t: -len(t[0])):
        if dirpath != top and not os.listdir(dirpath):
            os.rmdir(dirpath)


def _tilejson_doc(marker: Dict, metadata: Dict) -> Dict:
    """A TileJSON 3.0 document for one ``{z}/{x}/{y}`` tree, from its marker. TileJSONCatalog describes PMTiles shards (a
    shards array), not a template, so the document is built here."""
    doc = {
        "tilejson": "3.0.0",
        "scheme": marker["scheme"],
        "minzoom": marker["minzoom"],
        "maxzoom": marker["maxzoom"],
        "tiles": ["{z}/{x}/{y}." + EXT[marker["tile_type"]]],
    }
    if "bounds" in marker:
        doc["bounds"] = marker["bounds"]
    if "gbx:time" in marker:
        doc["gbx:time"] = marker["gbx:time"]
    doc.update({k: v for k, v in metadata.items() if k not in doc})
    return doc


def _is_gzip(data: bytes) -> bool:
    return data[:2] == b"\x1f\x8b"


def _same_bytes(path: str, payload: bytes) -> bool:
    if os.path.getsize(path) != len(payload):
        return False
    with open(path, "rb") as fh:
        return fh.read() == payload


def _tile_type(data: bytes) -> str:
    """The tile type name of one payload (``png``, ``jpeg``, ``webp``, ``avif``, ``mvt`` or ``geojson``); gzip is
    looked through. A payload whose first byte that is not white space is ``{`` is GeoJSON.
    """
    from databricks.labs.gbx.ds.tiles._header import sniff_tile_type

    head = data
    if _is_gzip(data):
        try:
            head = zlib.decompressobj(31).decompress(data, 32)
        except zlib.error:
            head = b""
    if head.lstrip()[:1] == b"{":
        return "geojson"
    return sniff_tile_type(head).name.lower()


_EXT_KIND = {ext: kind for kind, ext in EXT.items()}


REPEAT_FIX = "one mosaic per step: combine the step's rasters (mint_vrt or a VRT per step) before the pyramid"


def _remove_own_tiles(rec: dict) -> None:
    """Remove the tiles a task message says it created, each only while it holds the bytes the task wrote (``sums``): a
    tile another write put over it in the meantime stays. A message with no sums (no tile written) removes what it names.
    """
    sums = rec.get("sums") or {}
    for p in rec["paths"]:
        want = sums.get(p)
        try:
            if want is not None:
                if os.path.getsize(p) != want[0]:
                    continue
                with open(p, "rb") as fh:
                    if zlib.crc32(fh.read()) != want[1]:
                        continue
            os.remove(p)
        except FileNotFoundError:
            continue


def _covers(outer: Dict, bounds, minzoom: int, maxzoom: int) -> bool:
    """Whether the TileJSON-like ``outer`` (a root or a step marker) holds ``bounds`` and the zooms. A side with no
    bounds to compare (none is written so) is judged by its zooms alone."""
    ob = outer.get("bounds")
    held = (
        not (isinstance(bounds, list) and len(bounds) == 4)
        or not (isinstance(ob, list) and len(ob) == 4)
        or (
            ob[0] <= bounds[0]
            and ob[1] <= bounds[1]
            and ob[2] >= bounds[2]
            and ob[3] >= bounds[3]
        )
    )
    return (
        held
        and outer.get("minzoom", minzoom) <= minzoom
        and outer.get("maxzoom", maxzoom) >= maxzoom
    )


def _part_path(step_dir: str, write_id: str) -> str:
    return os.path.join(step_dir, f"{_PART}{write_id}.json")


def _parts(step_dir: str) -> Dict[str, dict]:
    """The parts of a folder-series step by write id (a part whose name is no write id is skipped)."""
    from databricks.labs.gbx.tiles import _series as S

    out: Dict[str, dict] = {}
    try:
        names = os.listdir(step_dir)
    except OSError:
        return out
    for n in names:
        if not (n.startswith(_PART) and n.endswith(".json")):
            continue
        w = n[len(_PART) : -len(".json")]
        doc = S._read_json(os.path.join(step_dir, n)) if S.safe_write(w) else None
        if doc is not None:
            out[w] = doc
    return out


def _check_in_grid(z: int, x: int, y: int) -> None:
    if not (0 <= z <= 30 and 0 <= x < 2**z and 0 <= y < 2**z):
        raise _refuse(
            f"tile {z}/{x}/{y} is outside the grid",
            "z is 0 to 30 and x, y are 0 to 2^z - 1",
        )


def _file_row(scheme: str, z: int, y: int) -> int:
    """The row of a tile's file name: y, flipped for ``tms``."""
    return (2**z - 1 - y) if scheme == "tms" else y


def _payload(data: bytes, kind: str, gzip_on: bool) -> bytes:
    """The bytes written for a tile: an MVT or GeoJSON payload gzipped when asked, unless it is gzip already."""
    return (
        gzip.compress(data)
        if gzip_on and kind in VECTOR_TYPES and not _is_gzip(data)
        else data
    )


def _make_dirs(root: str, directory: str, made: List[str]) -> None:
    """Create ``directory`` below ``root``; the directories this call made are added to ``made``."""
    missing = []
    d = directory
    while d != root and not os.path.isdir(d):
        missing.append(d)
        d = os.path.dirname(d)
    for d in reversed(missing):
        try:
            os.mkdir(d)
        except FileExistsError:  # another task made it first
            continue
        made.append(d)


def _undo_dirs(made: List[str]) -> None:
    for d in reversed(made):
        try:
            os.rmdir(d)  # only when empty: another task may share it
        except OSError:
            pass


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

    def _local_path(self) -> str:
        path = self.options.get("path")
        if not path:
            raise _refuse("no output path", "call .save(<folder>)")
        local = to_local_path(path)
        if re.match(r"^[A-Za-z][A-Za-z0-9+.\-]*:", local):
            raise _refuse(
                f"{path} is not a local or Volume path",
                "write to a UC Volume path (/Volumes/<catalog>/<schema>/<volume>/<folder>)",
            )
        return local

    def writer(self, schema: StructType, overwrite: bool) -> DataSourceWriter:
        if any(k.lower() == "timecol" for k in self.options):
            return XyzSeriesWriter(
                self._local_path(), dict(self.options), overwrite, schema
            )
        found = series_options_given(self.options)
        if found:
            raise _refuse(
                f"{', '.join(found)} apply to a time series, and no timeCol is set",
                "pass timeCol",
            )
        got = [f"{f.name}:{f.dataType.simpleString()}" for f in schema.fields]
        if got != ["z:int", "x:int", "y:int", "bytes:binary"]:
            raise _refuse(
                f"got columns {', '.join(got)}",
                "select exactly (z:int, x:int, y:int, bytes:binary)",
            )
        return XyzGbxWriter(self._local_path(), dict(self.options), overwrite)


class XyzGbxWriter(DataSourceWriter):
    def __init__(self, root: str, options: Dict[str, str], overwrite: bool):
        # PySpark lowercases option keys (tileCompression -> tilecompression); normalise once.
        opts = {k.lower(): v for k, v in options.items()}
        self.root = root.rstrip("/") or "/"
        self.scheme, self.gzip = _scheme_and_compression(opts)
        self.catalog = opts.get("catalog", "none").lower()
        if self.catalog not in ("tilejson", "metadata", "none"):
            raise _refuse(f"catalog {self.catalog!r}", "use tilejson, metadata or none")
        self.metadata = _metadata_option(opts)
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
        return os.path.join(
            self.root, str(z), str(x), f"{_file_row(self.scheme, z, y)}.{ext}"
        )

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
                _check_in_grid(z, x, y)
                data = bytes(data)
                kind = _tile_type(data)
                if msg.tile_type is not None and kind != msg.tile_type:
                    raise _refuse(
                        f"mixed tile types ({msg.tile_type}, {kind})",
                        "write one tile type per folder",
                    )
                msg.tile_type = kind
                target = self._file(z, x, y, EXT[kind])
                payload = _payload(data, kind, self.gzip)
                msg.minzoom = z if msg.minzoom is None else min(msg.minzoom, z)
                msg.maxzoom = z if msg.maxzoom is None else max(msg.maxzoom, z)
                existed = os.path.exists(target)
                if existed and kind not in VECTOR_TYPES:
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
                _make_dirs(self.root, os.path.dirname(target), made)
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
            _undo_dirs(made)
            raise
        return msg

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
        with open(os.path.join(self.root, name), "w") as fh:
            json.dump(_tilejson_doc(marker, self.metadata), fh)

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
        _prune_empty_dirs(self.root)


@dataclass
class XyzSeriesCommit(WriterCommitMessage):
    # token -> {value, complete, paths, skipped, tile_type, rects: {z: [xmin, xmax, ymin, ymax]}}
    steps: Dict[str, dict] = field(default_factory=dict)


class XyzSeriesWriter(DataSourceWriter):
    """``root/{token}/{z}/{x}/{y}.{ext}`` per step plus ``root/tilejson.json``. Each step folder is a C folder with its own
    ``.gbx-xyz.json`` (``writing`` from its first tile, ``complete`` at commit) and its own ``tilejson.json`` (written
    with the complete marker). An executor names a step's folder before the driver has seen every value, so ``period`` is
    required. A first write marks the root (provisional) before any task writes, so a killed driver leaves a root that
    append and overwrite accept. Every option is checked in ``__init__``, before a tile is written. ``commit`` and
    ``abort`` run on separate copies of the writer, so ``abort`` decides from the disk (a step whose marker says complete
    is kept), never from state ``commit`` set."""

    def __init__(
        self, root: str, options: Dict[str, str], overwrite: bool, schema: StructType
    ):
        from databricks.labs.gbx.ds._series_rows import series_columns
        from databricks.labs.gbx.tiles import _series as S

        opts = {k.lower(): v for k, v in options.items()}
        self.time_col = opts["timecol"]
        self.idx, self.kind = series_columns("xyz_gbx", schema, self.time_col)
        # internal: the token unit of a tile-table export (its regular period when none was declared)
        unit = opts.get("timeunit")
        if not opts.get("period") and not unit:
            raise _refuse(
                "a folder series needs period: each step's folder is named while the tiles are written",
                "pass .option('period', 'PT1H') (the step of the time column); gbx_tiles_to_folder passes the table's",
            )
        self.root = root.rstrip("/") or "/"
        self.scheme, self.gzip = _scheme_and_compression(opts)
        self.catalog = S.check_writer_options("folder", opts, self.kind)
        self.retain = opts.get("retain")
        period = opts.get("period")
        self.metadata = _metadata_option(opts)
        time_format = opts.get("timeformat")
        if (
            not overwrite
        ):  # an existing series is checked before anything is cleared or written
            S.check_existing(
                self.root,
                "folder",
                self.kind,
                period=period,
                time_format=time_format,
                scheme=self.scheme,
                unit=unit,
            )
        marker = S.prepare_root(self.root, overwrite, opts.get("clearedwith"))
        if marker is None and overwrite:
            # before the settings are read: the old marker is replaced in one write, so the old settings are gone
            S.begin(
                self.root,
                "folder",
                self.kind,
                period=period,
                time_format=time_format,
                scheme=self.scheme,
                replace=True,
            )
        self.s = S.settings_for(
            self.root,
            "folder",
            [],
            kind=self.kind,
            period=period,
            time_format=time_format,
            scheme=self.scheme,
            unit=unit,
        )
        if marker is None and not overwrite:
            S.begin(
                self.root,
                "folder",
                self.kind,
                period=period,
                time_format=time_format,
                scheme=self.scheme,
            )
        self.write_id = (
            S.new_write_id()
        )  # in the marker of every step this write completes
        self.note_id = S.note_id_for(
            opts
        )  # the export call that reads this write's notes names them
        S.mark_write(self.root, self.write_id)
        try:
            # internal: how many steps a tile-table export writes, for the status line of a long export
            total = opts.get("steptotal")
            if total and str(total).isdigit():
                from databricks.labs.gbx import progress

                progress.export_started(
                    self.root,
                    int(total),
                    "folder",
                    write=self.write_id,
                    note=self.note_id,
                    export=self.note_id or self.write_id,
                )  # the write: its publish marks what it waits for under this id
        except BaseException:  # a write that never began leaves no mark
            S.unmark_write(self.root, self.write_id)
            S.end_unfinished(self.root)
            raise

    def write(self, iterator: Iterator) -> WriterCommitMessage:
        from databricks.labs.gbx.ds._series_rows import row_value
        from databricks.labs.gbx.tiles import _series as S
        from databricks.labs.gbx.tiles import _time as T

        iz, ix, iy, ib, it = self.idx
        msg = XyzSeriesCommit()
        made: List[str] = (
            []
        )  # directories this task created, so a failure leaves none behind
        written: List[str] = []  # step folders whose "writing" marker this task wrote
        complete: Dict[str, bool] = (
            {}
        )  # a step is complete when its marker says so (read once per task)
        joined: set = set()  # steps whose part file this task saw or wrote
        try:
            for row in iterator:
                v = row_value(row[it], self.kind)
                if v is None:
                    raise _refuse(
                        f"a row has a NULL {self.time_col}",
                        "filter rows without a time",
                    )
                tok = S.step_token(v, self.s)
                step_dir = os.path.join(self.root, tok)
                z, x, y, data = int(row[iz]), int(row[ix]), int(row[iy]), row[ib]
                if data is None:
                    raise _refuse(
                        f"tile {z}/{x}/{y} has no bytes",
                        "filter out NULL tiles before the write",
                    )
                _check_in_grid(z, x, y)
                data = bytes(data)
                kind = _tile_type(data)
                if tok not in complete:
                    complete[tok] = S.folder_step(step_dir)  # None, or the step
                    if complete[tok] is not None and T.micros(
                        T.from_iso(complete[tok]["value"])
                    ) != T.micros(
                        v
                    ):  # one token, one value, across writes too
                        raise T.same_token_error(
                            tok,
                            T.from_iso(complete[tok]["value"]),
                            v,
                            self.s.time_format,
                        )
                rec = msg.steps.setdefault(
                    tok,
                    {
                        "value": T.iso(v),
                        "complete": complete[tok] is not None,
                        "paths": [],
                        "skipped": [],
                        "tile_type": kind,
                        "rects": {},
                    },
                )
                if rec["value"] != T.iso(
                    v
                ):  # two steps, one token (a timeFormat that is too coarse)
                    raise T.same_token_error(
                        tok, T.from_iso(rec["value"]), v, self.s.time_format
                    )
                if rec["tile_type"] != kind:
                    raise _refuse(
                        f"mixed tile types in step {tok} ({rec['tile_type']}, {kind})",
                        "write one tile type per series",
                    )
                # a skipped (already written) tile still counts in the extent
                _grow(rec["rects"].setdefault(z, [x, x, y, y]), x, x, y, y)
                target = os.path.join(
                    step_dir,
                    str(z),
                    str(x),
                    f"{_file_row(self.scheme, z, y)}.{EXT[kind]}",
                )
                payload = _payload(data, kind, self.gzip)
                if os.path.exists(target):
                    if _same_bytes(target, payload):
                        # a task retry or a rerun: the tile is there. Counted at commit for a step that is not complete
                        # yet; a step is only complete after some job's commit, so no mtime test is needed (unlike C).
                        rec["skipped"].append(target)
                        continue
                    if complete[tok]:
                        raise _refuse(
                            f"step {tok} is complete and {target} holds other bytes",
                            "write the series again with mode('overwrite'), or delete that step's folder first",
                        )
                    if (
                        kind not in VECTOR_TYPES
                    ):  # vector rows of one tile are merged upstream; the last wins
                        raise _refuse(
                            f"the tile {z}/{x}/{y} is repeated at {T.iso(v)} (or left by a stopped write)",
                            REPEAT_FIX,
                        )
                    if self._shared(step_dir):
                        # the file may be another write's: a vector tile is never written over across writes
                        raise _refuse(
                            f"the tile {z}/{x}/{y} of step {tok} exists: another write put it there",
                            "write each tile of a step in one write (merge the rows of a tile upstream), or delete that "
                            "step's folder first",
                        )
                elif complete[tok]:
                    raise _refuse(
                        f"step {tok} is complete and this write adds {z}/{x}/{y} to it",
                        "write the series again with mode('overwrite'), or delete that step's folder first",
                    )
                if not os.path.isfile(os.path.join(step_dir, MARKER)):
                    _make_dirs(self.root, step_dir, made)
                    with open(os.path.join(step_dir, MARKER), "w") as fh:
                        json.dump(
                            {
                                "writer": "xyz_gbx",
                                "scheme": self.scheme,
                                "status": "writing",
                                # whose step this is: a publish removes it once that write has been gone a day
                                "write": self.write_id,
                            },
                            fh,
                        )
                    written.append(step_dir)
                if tok not in joined:
                    # before this task's first tile in the step: another write that meets the step sees this one
                    part = _part_path(step_dir, self.write_id)
                    if not os.path.exists(part):
                        S.write_json(part, {"write": self.write_id})
                    joined.add(tok)
                existed = os.path.exists(target)
                _make_dirs(self.root, os.path.dirname(target), made)
                if not existed:
                    rec["paths"].append(target)
                    # what this task put there: a failure removes the file only while it still holds these bytes
                    rec.setdefault("sums", {})[target] = [
                        len(payload),
                        zlib.crc32(payload),
                    ]
                with open(
                    target, "wb"
                ) as fh:  # one sequential write: no rename on a Volume
                    fh.write(payload)
            made.clear()  # nothing to undo: the files stay
        except BaseException:
            self._undo(msg, made, written)
            raise
        return msg

    def _undo(self, msg: XyzSeriesCommit, made: List[str], written: List[str]) -> None:
        """A failed task leaves what it found: its files, the directories it made, and the markers it wrote on a step that
        holds nothing else."""
        for rec in msg.steps.values():
            _remove_own_tiles(rec)
        _undo_dirs([d for d in made if d not in written])
        for step_dir in written:
            self._drop_empty_step(step_dir)

    def _shared(self, step_dir: str) -> bool:
        """Whether another write has a hand in the step: its ``writing`` marker names another write, or another write's
        part is there. Read only when a vector tile is already on the disk with other bytes.
        """
        from databricks.labs.gbx.tiles import _series as S

        m = S._read_json(os.path.join(step_dir, MARKER)) or {}
        return m.get("write") != self.write_id or any(
            w != self.write_id for w in _parts(step_dir)
        )

    def _drop_empty_step(self, step_dir: str) -> None:
        """Remove a step folder that holds only its ``writing`` marker (and this write's part)."""
        marker = os.path.join(step_dir, MARKER)
        own = f"{_PART}{self.write_id}.json"
        try:
            names = set(os.listdir(step_dir))
            if MARKER in names and names - {MARKER, own} == set():
                with open(marker) as fh:
                    status = json.load(fh).get("status")
                if status == "writing":
                    if own in names:
                        os.remove(os.path.join(step_dir, own))
                    os.remove(marker)
                    os.rmdir(step_dir)
        except (OSError, ValueError, AttributeError):
            pass

    def _merge(self, messages: List[Optional[WriterCommitMessage]]) -> Dict[str, dict]:
        """The steps of every task message, merged by token; refuses a token two values share and a tile two tasks both
        made (each claims it created the file: a repeat, which the check-then-write in ``write`` cannot see across tasks).
        """
        from databricks.labs.gbx.tiles import _time as T

        merged: Dict[str, dict] = {}
        for m in messages:
            if not isinstance(m, XyzSeriesCommit):
                continue
            for tok, rec in m.steps.items():
                into = merged.setdefault(
                    tok,
                    {
                        "value": rec["value"],
                        "complete": rec["complete"],
                        "made": set(),
                        "paths": set(),
                        "tile_type": rec["tile_type"],
                        "rects": {},
                    },
                )
                if into["value"] != rec["value"]:
                    raise T.same_token_error(
                        tok,
                        T.from_iso(into["value"]),
                        T.from_iso(rec["value"]),
                        self.s.time_format,
                    )
                if rec["tile_type"] not in VECTOR_TYPES:
                    both = into["made"] & set(rec["paths"])
                    if both:
                        raise _refuse(
                            f"the tile {sorted(both)[0]} is repeated at {rec['value']}",
                            REPEAT_FIX,
                        )
                into["made"] |= set(rec["paths"])
                into["paths"] |= set(rec["paths"]) | set(
                    rec["skipped"]
                )  # a killed task's files, kept by its retry, count
                for z, r in rec["rects"].items():
                    _grow(into["rects"].setdefault(int(z), list(r)), *r)
        return merged

    def commit(self, messages: List[Optional[WriterCommitMessage]]) -> None:
        from databricks.labs.gbx.tiles import _series as S

        try:
            self._commit(messages)
        finally:
            S.unmark_write(self.root, self.write_id)

    def _commit(self, messages: List[Optional[WriterCommitMessage]]) -> None:
        from databricks.labs.gbx.tiles import _series as S

        try:
            merged = self._merge(messages)
            types = {r["tile_type"] for r in merged.values()}
            ext = EXT.get(next(iter(types)), next(iter(types))) if types else None
            if types - set(EXT):
                raise _refuse(
                    "an unknown tile type",
                    "write png, jpeg, webp, avif, mvt or geojson tiles",
                )
            if len(types) > 1:
                raise _refuse(
                    f"mixed tile types {sorted(types)} across steps",
                    "write one tile type per series",
                )
            if ext is not None and self.s.ext not in (None, ext):
                raise _refuse(
                    f"the series at {self.root} holds .{self.s.ext} tiles and this write has {next(iter(types))}",
                    "write one tile type per series",
                )
        except ValueError:
            self.abort(messages)
            raise
        if not merged:
            self._end_progress()
            S.end_unfinished(self.root)
            return
        self.s.ext = self.s.ext or ext

        recorded = S.recorded_steps(self.root)

        def complete(item):
            tok, rec = item
            step_dir = os.path.join(self.root, tok)
            # re-read: a concurrent writer may have completed this step since a task looked
            have = S.folder_step(step_dir)
            if not rec["paths"]:
                return None
            if have is not None and not rec["made"]:
                if tok in recorded or have.get("write") == self.write_id:
                    return None
                # complete, no record names it, and this write made no tile in it: a write that was killed after its
                # step markers, or one still running. The tiles are the same bytes (a task refuses others), so this write
                # publishes the step as it stands. The marker keeps the other write's stamp: if this write fails, the
                # step stays for that write's publish.
                return tok, have
            self._complete_step(step_dir, tok, rec)
            return tok, S.folder_step(step_dir)

        try:
            # each step is a few small files on a FUSE Volume: a pool, not a loop
            touched = dict(r for r in S.pmap(complete, merged.items()) if r is not None)
            from databricks.labs.gbx import progress

            progress.export_phase(
                self.root, "writing the root", export=self.note_id or self.write_id
            )
            # always rebuilt, at least once: a rerun after a kill between the step markers and the root finds the root
            # missing, and a rerun whose tiles are all there still applies the window and settings it names
            deadline = time.monotonic() + S.CHANGE_WAIT
            first = True
            while first or touched:
                first = False
                S.publish(
                    self.root,
                    self.s,
                    base=self.metadata,
                    touched=touched,
                    retain=self.retain,
                    catalog=self.catalog,
                    write_id=self.write_id,
                    note=self.note_id is not None,
                    note_id=self.note_id,
                )
                # another write's merge, from a listing that did not show this write's part yet, may have left a step
                # marker without this write's tiles: such a step is merged again from this write's own extent
                self._restore_own_extents(merged)
                # another write may have merged its tiles into one of these steps after this write read the step: the
                # record and the root are read back against the step markers, for every step this write has tiles in
                # (a rerun's too, whose tiles a failed write left), and a step they describe otherwise is published again
                touched = self._stale_steps(list(merged))
                if touched and time.monotonic() > deadline:
                    raise _refuse(
                        f"the series at {self.root} does not describe the steps {sorted(touched)[:5]} as their markers "
                        f"do, after {S.CHANGE_WAIT:.0f} s of publishing: other writes keep adding tiles to them",
                        f"rerun the write to {self.root}: it rebuilds the root from the steps on disk",
                    )
        except BaseException:
            self._remove_own_steps(list(merged))
            raise
        finally:
            self._end_progress()

    def _complete_step(self, step_dir: str, tok: str, rec: dict) -> None:
        """Complete a step this write made tiles in. This write's part gets its extent first; then the step's TileJSON and
        marker are written as the union of every part (and of a marker already there), and read back: while another
        write changed them meanwhile, they are merged and written again. Each write's part is on the disk before its
        first marker write, and every write reads back after its last one, so the last marker written holds every part.
        """
        from databricks.labs.gbx.tiles import _series as S
        from databricks.labs.gbx.tiles import _time as T

        S.write_json(
            _part_path(step_dir, self.write_id),
            {
                "write": self.write_id,
                "rects": {str(z): list(r) for z, r in rec["rects"].items()},
                "made": len(rec["made"]),
                "paths": len(rec["paths"]),
            },
        )
        deadline, k, wrote = time.monotonic() + S.CHANGE_WAIT, 0, None
        while True:
            cur = S._read_json(os.path.join(step_dir, MARKER))
            if cur is not None and cur.get("status") != "complete":
                cur = None  # a ``writing`` marker: no extent yet
            if cur is not None and isinstance(cur.get("gbx:time"), dict):
                was = cur["gbx:time"].get("value")
                if was is not None and T.micros(T.from_iso(was)) != T.micros(
                    T.from_iso(rec["value"])
                ):
                    raise T.same_token_error(
                        tok,
                        T.from_iso(was),
                        T.from_iso(rec["value"]),
                        self.s.time_format,
                    )
            want = self._step_marker(tok, rec, _parts(step_dir), cur)
            fields = ("minzoom", "maxzoom", "bounds", "tiles", "tile_type")
            if cur is not None and all(cur.get(f) == want[f] for f in fields):
                return
            if wrote is not None and cur != wrote:
                # another write wrote the marker since this one did: spread out before merging again
                if time.monotonic() > deadline:
                    raise _refuse(
                        f"step {tok} at {self.root} kept changing for {S.CHANGE_WAIT:.0f} s while this write merged "
                        "its tiles into it",
                        f"rerun the write to {self.root}: the rerun skips the tiles that are there and merges again",
                    )
                k = S._back_off(k)
            # the step's own TileJSON first, the marker last: the marker is the commit point of the step. Each is
            # written whole (a temporary name moved over it), so a reader never finds half a marker
            S.write_json(
                os.path.join(step_dir, "tilejson.json"),
                _tilejson_doc(want, self.metadata),
            )
            S.write_json(os.path.join(step_dir, MARKER), want)
            wrote = json.loads(json.dumps(want))

    def _step_marker(
        self, tok: str, rec: dict, parts: Dict[str, dict], cur: Optional[dict]
    ) -> dict:
        """The complete marker of a step: the union of the parts' extents, this write's and the marker ``cur`` holds."""
        from databricks.labs.gbx import __version__
        from databricks.labs.gbx.tiles import _contract as C

        rects: Dict[int, List[int]] = {int(z): list(r) for z, r in rec["rects"].items()}
        made = {self.write_id: len(rec["made"])}
        paths = [len(rec["paths"])]
        for w, part in parts.items():
            for z, r in (part.get("rects") or {}).items():
                _grow(rects.setdefault(int(z), list(r)), *r)
            if w != self.write_id:
                made[w] = int(part.get("made") or 0)
                paths.append(int(part.get("paths") or 0))
        rows = [
            {"z": z, "xmin": r[0], "xmax": r[1], "ymin": r[2], "ymax": r[3]}
            for z, r in rects.items()
        ]
        bounds = list(C.leaf_bounds(rows))
        zooms = list(rects)
        tiles = max(sum(made.values()), max(paths))
        if cur is not None:
            b = cur.get("bounds")
            if isinstance(b, list) and len(b) == 4:
                bounds = [min(bounds[0], b[0]), min(bounds[1], b[1]),
                          max(bounds[2], b[2]), max(bounds[3], b[3])]  # fmt: skip
            zooms += [cur["minzoom"], cur["maxzoom"]]
            tiles = max(tiles, int(cur.get("tiles") or 0))
        # which write completed it first: only that write publishes it from outside the record
        stamp = (
            cur.get("write") if cur is not None and cur.get("write") else self.write_id
        )
        return {
            "writer": "xyz_gbx", "version": __version__, "scheme": self.scheme, "status": "complete",
            "tile_type": rec["tile_type"], "minzoom": min(zooms), "maxzoom": max(zooms),
            "tiles": tiles, "bounds": bounds,
            "gbx:time": {"value": rec["value"], "token": tok, "period": self.s.period},
            "write": stamp,
        }  # fmt: skip

    def _restore_own_extents(self, merged: Dict[str, dict]) -> None:
        """Merge again each step whose marker does not cover this write's own tiles (made or found there)."""
        from databricks.labs.gbx.tiles import _contract as C
        from databricks.labs.gbx.tiles import _series as S

        def short(item):
            tok, rec = item
            if not rec["paths"] or not rec["rects"]:
                return None
            step_dir = os.path.join(self.root, tok)
            m = S.folder_step(step_dir)
            if m is None:
                return None  # dropped by a window, or not complete: nothing to describe
            rows = [
                {"z": z, "xmin": r[0], "xmax": r[1], "ymin": r[2], "ymax": r[3]}
                for z, r in rec["rects"].items()
            ]
            zooms = [int(z) for z in rec["rects"]]
            if _covers(m, list(C.leaf_bounds(rows)), min(zooms), max(zooms)):
                return None
            self._complete_step(step_dir, tok, rec)
            return tok

        S.pmap(short, merged.items())

    def _stale_steps(self, tokens: List[str]) -> Dict[str, dict]:
        """The steps among ``tokens`` that the record or the root describe otherwise than their markers now do, as the
        markers describe them (the ``touched`` of another publish)."""
        from databricks.labs.gbx.tiles import _series as S

        now = dict(
            r
            for r in S.pmap(
                lambda t: (t, S.folder_step(os.path.join(self.root, t))), tokens
            )
            if r[1] is not None
        )
        if not now:
            return {}
        try:
            recorded = S.recorded_steps(self.root)
        except ValueError:
            return {}
        top = S._read_json(os.path.join(self.root, "tilejson.json")) or {}
        out = {}
        for t, e in now.items():
            r = recorded.get(t)
            if r is None:
                continue  # dropped by a window, or deleted by an overwrite: not this write's to bring back
            same = all(r.get(f) == e.get(f) for f in ("minzoom", "maxzoom", "bounds"))
            inside = _covers(top, e.get("bounds"), e["minzoom"], e["maxzoom"])
            if not (same and inside):
                out[t] = e
        return out

    def _remove_own_steps(self, tokens: List[str]) -> None:
        """After a failure, remove the steps among ``tokens`` that this write completed and no record names: a later write
        must not publish what this one could not. A step the record names stays."""
        from databricks.labs.gbx.tiles import _series as S

        try:
            recorded = S.recorded_steps(self.root)
        except ValueError:
            return
        for tok in tokens:
            have = S.folder_step(os.path.join(self.root, tok))
            if (
                have is not None
                and have.get("write") == self.write_id
                and tok not in recorded
                and not any(
                    w != self.write_id and p.get("rects")
                    for w, p in _parts(os.path.join(self.root, tok)).items()
                )  # another write's tiles are in it too: that write publishes it
            ):
                S._delete_steps(self.root, self.s, [tok])

    def _end_progress(self) -> None:
        from databricks.labs.gbx import progress

        progress.export_finished(
            self.root, export=self.note_id or self.write_id, write=self.write_id
        )

    def abort(self, messages: List[Optional[WriterCommitMessage]]) -> None:
        """Remove this write's leftovers from steps that are not complete on the disk; a complete step (this job's own
        commit marked it, or an earlier write did) is kept whole."""
        from databricks.labs.gbx.tiles import _series as S

        self._end_progress()
        self._remove_own_steps(
            [tok for m in messages if isinstance(m, XyzSeriesCommit) for tok in m.steps]
        )
        for m in messages:
            if isinstance(m, XyzSeriesCommit):
                for tok, rec in m.steps.items():
                    step_dir = os.path.join(self.root, tok)
                    part = _part_path(step_dir, self.write_id)
                    if S.folder_step(step_dir) is not None:
                        if (S._read_json(part) or {}).get("rects"):
                            continue  # this write's extent is in the step's: its tiles stay with it
                        # another write completed the step without this write's tiles in its extent: they go
                        _remove_own_tiles(rec)
                        if os.path.exists(part):
                            os.remove(part)
                        continue
                    _remove_own_tiles(rec)
                    _prune_empty_dirs(step_dir)
                    self._drop_empty_step(step_dir)
        S.unmark_write(self.root, self.write_id)
        S.end_unfinished(self.root)
