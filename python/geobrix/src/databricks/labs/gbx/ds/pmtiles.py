"""``pmtiles_gbx`` — pure-Python DataSource V2 PMTiles writer on the shared
tiled-output framework. Write-only. Default = sharded (shardZoom=6) with a
separate overview.pmtiles + a STAC manifest; shardZoom=0 = single archive."""

from __future__ import annotations

import gzip
import json
import os
import shutil
import threading
import uuid
import zlib
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Dict, Iterator, List, Optional

from pyspark.sql.datasource import (
    DataSource,
    DataSourceReader,
    DataSourceWriter,
    WriterCommitMessage,
)
from pyspark.sql.types import BinaryType, IntegerType, StructField, StructType

from databricks.labs.gbx.ds import _scratch
from databricks.labs.gbx.ds.tiles import shard as _shard
from databricks.labs.gbx.ds.tiles._header import build_header_info, sniff_tile_type
from databricks.labs.gbx.ds.tiles.backend import PMTilesBackend
from databricks.labs.gbx.ds.tiles.catalog import (
    ShardInfo,
    STACManifestCatalog,
    TileJSONCatalog,
)
from databricks.labs.gbx.ds.tiles.grid import SlippyGrid
from databricks.labs.gbx.ds.tiles.merge import is_geojson, is_gzip
from databricks.labs.gbx.ds.vector import _resolve_single_file_output
from databricks.labs.gbx.pyrx.core.local_temp import local_temp_root, new_local_temp_dir

if TYPE_CHECKING:
    # Runtime uses of TileType are function-local (pmtiles is optional); this import
    # only resolves the name in the module-level annotation on _tile_type(). Lazy at
    # runtime via `from __future__ import annotations`.
    from pmtiles.tile import Compression, TileType

INPUT_SCHEMA = StructType(
    [
        StructField("z", IntegerType(), nullable=False),
        StructField("x", IntegerType(), nullable=False),
        StructField("y", IntegerType(), nullable=False),
        StructField("bytes", BinaryType(), nullable=False),
    ]
)

_CATALOGS = {"stac": STACManifestCatalog, "tilejson": TileJSONCatalog}


def assert_input_schema(schema: StructType) -> None:
    names = [f.name for f in schema.fields]
    if names != ["z", "x", "y", "bytes"]:
        raise ValueError(
            "pmtiles_gbx requires exactly columns (z:int, x:int, y:int, "
            f"bytes:binary); got {names}"
        )


def _tiletype_names() -> Dict[str, "TileType"]:
    """The ``tileType`` option values by name (``pmtiles`` is imported only when a PMTiles write starts)."""
    from pmtiles.tile import TileType

    return {
        "png": TileType.PNG,
        "jpeg": TileType.JPEG,
        "jpg": TileType.JPEG,
        "webp": TileType.WEBP,
        "avif": TileType.AVIF,
        "mvt": TileType.MVT,
    }


def _compression_names() -> Dict[str, "Compression"]:
    """The ``tileCompression`` option values by name."""
    from pmtiles.tile import Compression

    return {
        "none": Compression.NONE,
        "gzip": Compression.GZIP,
        "brotli": Compression.BROTLI,
        "zstd": Compression.ZSTD,
    }


def _tile_options(opts: Dict[str, str]):
    """``(tileType override or None, compression)`` of the lower-cased options; an unknown name is refused with the
    accepted ones."""
    from databricks.labs.gbx.ds._series_rows import choice

    types, compressions = _tiletype_names(), _compression_names()
    tt = opts.get("tiletype")
    override = types[choice("pmtiles_gbx", "tileType", tt, types)] if tt else None
    return (
        override,
        compressions[
            choice(
                "pmtiles_gbx",
                "tileCompression",
                opts.get("tilecompression", "none"),
                compressions,
            )
        ],
    )


def _series_bounds(opts: Dict[str, str]):
    """The ``bounds`` option of a series writer (a JSON list of four numbers) as a tuple, or None when unset."""
    if not opts.get("bounds"):
        return None
    try:
        out = tuple(float(v) for v in json.loads(opts["bounds"]))
    except (ValueError, TypeError) as exc:
        raise ValueError(
            f"pmtiles_gbx: bounds is not a JSON list of four numbers ({type(exc).__name__}). Fix: pass [west, south, east, north]"
        ) from exc
    if len(out) != 4:
        raise ValueError(
            f"pmtiles_gbx: bounds has {len(out)} values, not four. Fix: pass [west, south, east, north]"
        )
    return out


def check_series_options(opts: Dict[str, str]) -> None:
    """The refusals of a PMTiles series writer that need no data (shardZoom, tileType, tileCompression, bounds), for its
    lower-cased options: ``S.check_writer_options`` runs it, so an overwrite is refused before it clears a step.
    """
    if str(opts.get("shardzoom", "0")) != "0":
        raise ValueError(
            "pmtiles_gbx: a series writes one archive per step, so shardZoom must be 0. Fix: leave shardZoom unset"
        )
    _tile_options(opts)
    _series_bounds(opts)


def _refuse_geojson(sample: bytes) -> None:
    """PMTiles has no GeoJSON tile type: a GeoJSON payload (gzip looked through) is refused with a Fix."""
    try:
        raw = gzip.decompress(sample) if is_gzip(sample) else sample
    except (
        OSError,
        EOFError,
        zlib.error,
    ):  # a corrupt gzip is not GeoJSON: the archive step names it
        return
    if is_geojson(raw):
        raise ValueError(
            "pmtiles_gbx: PMTiles has no GeoJSON tile type, and these tiles are GeoJSON. "
            "Fix: encode MVT for PMTiles (gbx_st_asmvt_pyramid), or write the GeoJSON tiles as a folder (xyz_gbx)"
        )


@dataclass
class PMTilesCommitMessage(WriterCommitMessage):
    bin_path: str
    idx_path: str


class PMTilesGbxDataSource(DataSource):
    @classmethod
    def name(cls) -> str:
        return "pmtiles_gbx"

    def schema(self) -> StructType:
        return INPUT_SCHEMA

    def reader(self, schema: StructType) -> DataSourceReader:
        # Per-branch (lazy) imports so the raster reader works before the archive
        # reader exists.
        source = self.options.get("source", "raster").lower()
        if source == "raster":
            from databricks.labs.gbx.ds._pmtiles_read import PMtilesRasterReader

            return PMtilesRasterReader(self.options)
        if source == "archive":
            from databricks.labs.gbx.ds._pmtiles_read import PMtilesArchiveReader

            return PMtilesArchiveReader(self.options)
        raise ValueError(
            f"pmtiles_gbx: unknown source={source!r} (use 'raster' or 'archive')"
        )

    def writer(self, schema: StructType, overwrite: bool) -> DataSourceWriter:
        path = self.options.get("path")
        if any(k.lower() == "timecol" for k in self.options):
            if not path:
                raise ValueError(
                    "pmtiles_gbx writer requires an output path (.save(path))."
                )
            return PMTilesSeriesWriter(path, dict(self.options), overwrite, schema)
        from databricks.labs.gbx.ds._series_rows import series_options_given

        found = series_options_given(self.options)
        if found:
            raise ValueError(
                f"pmtiles_gbx: {', '.join(found)} apply to a time series, and no timeCol is set. Fix: pass timeCol"
            )
        assert_input_schema(schema)
        if not path:
            raise ValueError(
                "pmtiles_gbx writer requires an output path (.save(path))."
            )
        return PMTilesGbxWriter(path, dict(self.options), overwrite)


class PMTilesGbxWriter(DataSourceWriter):
    def __init__(self, path: str, options: Dict[str, str], overwrite: bool):
        # Lazy import: pmtiles is only needed when actually writing PMTiles output.
        # Keeping it at module level would force the pmtiles package to be installed
        # even on raster-only paths that register the data sources (e.g. a bench run that
        # never writes PMTiles). The import is cheap after the first call (cached by
        # the Python module system) and only runs when a PMTiles write is initiated.
        # PySpark DataSource V2 lowercases all option keys (e.g. shardZoom → shardzoom).
        # Normalise once so the rest of the class uses consistent names.
        from databricks.labs.gbx.ds._listing import to_local_path

        opts = {k.lower(): v for k, v in options.items()}
        # The output path may arrive dbfs:-qualified; strip the scheme once so all
        # os.path.{exists,isfile,isdir,join} + writes operate on the bare FUSE path.
        raw_path = to_local_path(path)
        self.overwrite = overwrite
        self.shard_zoom = int(opts.get("shardzoom", "6"))
        tps = opts.get("targettilespershard")
        self.target_tiles_per_shard = int(tps) if tps else None
        self.catalog_kind = opts.get("catalog", "stac").lower()
        if self.catalog_kind not in _CATALOGS and self.catalog_kind != "none":
            raise ValueError(f"unknown catalog {self.catalog_kind!r}")
        self.tile_type_override, self.tile_compression = _tile_options(opts)
        self.metadata = json.loads(opts["metadata"]) if opts.get("metadata") else {}
        self.bounds = (
            tuple(float(v) for v in json.loads(opts["bounds"]))
            if opts.get("bounds")
            else None
        )
        if self.bounds is not None and self.shard_zoom != 0:
            raise ValueError(
                "bounds applies to one archive: set shardZoom=0 (gbx_tiles_to_pmtiles always does)"
            )
        self.grid = SlippyGrid()
        # Adaptive naming: single-archive -> .pmtiles file; sharded -> directory unit.
        # fileName option (case-insensitively received as 'filename') lets callers
        # control the output name independently of the path argument.
        file_name = opts.get("filename")
        if self.shard_zoom == 0:
            # Single-archive mode: name a .pmtiles FILE via the 3-case single-file
            # naming contract (parent dir / after-dir / file-like).
            self.path = _resolve_single_file_output(raw_path, file_name, ".pmtiles")
        else:
            # Sharded mode: the save path IS the output-root DIRECTORY -- tileset/,
            # overview.pmtiles, and the catalog live directly under it. Do NOT route
            # through _resolve_single_file_output: its existing-dir naming (case 2)
            # would nest the output under an extra <basename> subdir (a user's
            # .save("/out") would land at /out/out/tileset/... instead of
            # /out/tileset/...). fileName, if given, names a subdirectory root.
            root = raw_path.rstrip("/")
            self.path = os.path.join(root, file_name) if file_name else root
            os.makedirs(self.path, exist_ok=True)
        # For single-archive mode path is a .pmtiles file; scratch must live
        # beside it (in parent dir), not inside it. Use a per-write unique scratch
        # dir under the hidden, self-GC'ing .gbx_scratch container so concurrent
        # jobs/users writing the same target can't share (and corrupt) one
        # another's fragments -- a fixed "_scratch" name let two writes' commit
        # rmtree and read_entries cross-contaminate. See ds/_scratch.py.
        _scratch_base = (
            os.path.dirname(self.path) or "." if self.shard_zoom == 0 else self.path
        )
        self.scratch_dir = _scratch.new_scratch_dir(_scratch_base)
        _scratch.gc_stale_scratch(_scratch_base)

        if not self.overwrite and self._target_exists():
            raise ValueError(
                "pmtiles_gbx does not support append; a finalized archive cannot be "
                "appended to. Use .mode('overwrite')."
            )
        if self.overwrite:
            self._clear_target()

    # ---- driver-side path helpers (no Spark internals; pure os) ----
    def _is_single(self) -> bool:
        return self.shard_zoom == 0

    def _target_exists(self) -> bool:
        return os.path.exists(self.path) and (
            os.path.isfile(self.path) or bool(os.listdir(self.path))
        )

    def _clear_target(self) -> None:
        if os.path.isfile(self.path):
            os.remove(self.path)
        elif os.path.isdir(self.path):
            shutil.rmtree(self.path)

    # ---- executor: stream bytes to indexed scratch ----
    def write(self, iterator: Iterator) -> WriterCommitMessage:
        from pmtiles.tile import zxy_to_tileid

        writer = _shard.ScratchWriter(self.scratch_dir)
        for row in iterator:
            z, x, y, data = int(row[0]), int(row[1]), int(row[2]), bytes(row[3])
            writer.add(z, x, y, zxy_to_tileid(z, x, y), data)
        bin_path, idx_path = writer.close()
        return PMTilesCommitMessage(bin_path=bin_path, idx_path=idx_path)

    # ---- driver: assemble shards + catalog from entries ----
    def commit(self, messages: List[Optional[WriterCommitMessage]]) -> None:
        entries: List[_shard.Entry] = []
        for msg in messages:
            if isinstance(msg, PMTilesCommitMessage):
                entries.extend(_shard.read_entries(msg.idx_path, self.scratch_dir))
        try:
            if not entries:
                return
            if self._is_single():
                self._assemble_single(entries)
            else:
                self._assemble_sharded(entries)
        finally:
            _scratch.remove_scratch_dir(self.scratch_dir)

    def _tile_type(self, sample: bytes) -> TileType:
        _refuse_geojson(sample)
        return self.tile_type_override or sniff_tile_type(sample)

    def _assemble_single(self, entries: List[_shard.Entry]) -> None:
        # PySpark DataSource V2 creates self.path as a directory before commit();
        # single-archive mode needs it to be a file. Clear the Spark-created dir
        # first, then assemble DIRECTLY to self.path. We avoid a tmp-file +
        # os.rename because FUSE-mounted shared filesystems (DBFS, UC Volumes) do
        # not reliably support rename; the backend writes its output file purely
        # sequentially and stages nothing on the driver's local disk (it reads the
        # scratch bins twice: once for the directory, once for the tile data), so a
        # direct sequential write to a FUSE path is safe at any archive size.
        parent = os.path.dirname(self.path) or "."
        os.makedirs(parent, exist_ok=True)
        if os.path.isdir(self.path):
            shutil.rmtree(self.path)
        elif os.path.isfile(self.path):
            os.remove(self.path)
        tiles = [(e.z, e.x, e.y) for e in entries]
        sample = next(iter(_shard.stream_sorted(entries[:1])))[1]
        info = build_header_info(
            tiles,
            self.grid,
            self._tile_type(sample),
            self.tile_compression,
            self.metadata,
            self.bounds,
        )
        PMTilesBackend().assemble(
            lambda: _shard.stream_sorted(entries), info, self.path
        )

    def _assemble_sharded(self, entries: List[_shard.Entry]) -> None:
        tileset = os.path.join(self.path, "tileset")
        os.makedirs(tileset, exist_ok=True)
        groups = _shard.assign_shards(
            entries, self.shard_zoom, self.grid, self.target_tiles_per_shard
        )
        shard_infos: List[ShardInfo] = []
        for key, group in groups.items():
            sample = next(iter(_shard.stream_sorted(group[:1])))[1]
            tiles = [(e.z, e.x, e.y) for e in group]
            info = build_header_info(
                tiles,
                self.grid,
                self._tile_type(sample),
                self.tile_compression,
                self.metadata,
            )
            if key == _shard.OVERVIEW:
                rel = "overview.pmtiles"
            else:
                sz, sx, sy = key
                rel = os.path.join(str(sz), str(sx), f"{sy}.pmtiles")
            out_path = os.path.join(tileset, rel)
            os.makedirs(os.path.dirname(out_path), exist_ok=True)
            PMTilesBackend().assemble(
                lambda g=group: _shard.stream_sorted(g), info, out_path
            )
            shard_infos.append(ShardInfo(rel, info.min_zoom, info.max_zoom, info.bbox))
        if self.catalog_kind != "none":
            _CATALOGS[self.catalog_kind]().write(shard_infos, tileset)

    def abort(self, messages: List[Optional[WriterCommitMessage]]) -> None:
        _scratch.remove_scratch_dir(self.scratch_dir)
        self._clear_target()


@dataclass
class PMTilesSeriesCommit(WriterCommitMessage):
    bin_path: str
    idx_path: str
    steps: List[int] = field(
        default_factory=list
    )  # the steps this task holds (tiles._time.micros)
    #: a task that wrote its steps' archives itself (``stepsWhole``): for each step its micros, token and archive info
    done: List[tuple] = field(default_factory=list)


# A thread pool gains nothing past about this many writes at once on a FUSE Volume (measured: 4, 8 and 16 workers took
# the same time), so a step is staged on the local disk only when this many steps of its size fit in the budget.
_STAGE_SHARE = 4


def local_stage_budget(tasks: int = 1) -> int:
    """Bytes of local disk a series write may hold in staged archives at once: half of what the disk has free, shared by
    ``tasks`` tasks that run on one node. ``GBX_SERIES_LOCAL_MB`` sets it (per process, as set).
    """
    given = os.environ.get("GBX_SERIES_LOCAL_MB", "").strip()
    if given:
        return int(float(given) * 1024 * 1024)
    free = shutil.disk_usage(local_temp_root()).free
    return free // 2 // max(1, tasks)


def _archive_bound(entries) -> int:
    """An upper bound of the archive of ``entries`` (the tiles, their directory entries, the header, root and metadata),
    known before the archive is made: the entries carry their lengths."""
    return sum(e.length for e in entries) + 32 * len(entries) + (32 << 10)


def _task_hold_cap() -> int:
    """Worker side: the bytes of tiles a task keeps in memory before it spools them to a scratch bin: half of the decoded
    bytes a task may hold (``decoded_budget_bytes``), the rest being for the archives it assembles.
    """
    from databricks.labs.gbx.pyrx.core.budget import decoded_budget_bytes

    return decoded_budget_bytes("auto") // 2


class _TaskTiles:
    """The tiles a task that writes its own steps holds, by step. They stay in memory up to ``cap`` bytes (a step is then
    assembled with no read of a scratch bin, and a FUSE Volume answers a read in tens of milliseconds), and go to a
    scratch bin on the Volume past it, as a driver-assembled write's always do."""

    def __init__(self, cap: int, scratch_dir: str):
        self._cap = cap
        self._scratch_dir = scratch_dir
        self._held: List[_shard.Entry] = []
        self._bytes = 0
        self._writer: Optional[_shard.ScratchWriter] = None

    def add(self, z, x, y, tileid, data: bytes, step: int) -> None:
        if self._writer is not None:
            self._writer.add(z, x, y, tileid, data, step=step)
            return
        self._held.append(
            _shard.Entry(z, x, y, tileid, 0, len(data), "", step, blob=data)
        )
        self._bytes += len(data)
        if (
            self._bytes > self._cap
        ):  # over the budget: everything so far goes to the bin
            self._writer = _shard.ScratchWriter(self._scratch_dir)
            for e in self._held:
                self._writer.add(e.z, e.x, e.y, e.tileid, e.blob, step=e.step)
            self._held = []

    def entries(self) -> List[_shard.Entry]:
        """Every tile as an entry: in memory, or read from the scratch bin (which is then removed with its index)."""
        if self._writer is None:
            return self._held
        bin_path, idx_path = self._writer.close()
        got = _shard.read_entries(idx_path, self._scratch_dir)
        self._removable = (bin_path, idx_path)
        return got

    def release(self) -> None:
        for path in getattr(self, "_removable", ()):
            try:
                os.remove(path)
            except OSError:
                pass
        self._held = []


def _counted(counter, got: dict) -> dict:
    """Count a finished step for the status of the export (``counter`` is None when the tasks keep no count)."""
    if counter is not None:
        counter.step_done(got["token"], (got.get("sig") or [0])[0])
    return got


def _read_back(got: dict, path: str) -> dict:
    """The step at ``path`` as the file is now, with its size and modification time. Another machine's write of the same
    new step can land on a Volume after this one's (an exclusive create holds on one machine only), so publish records
    the file that won, not the one this task meant to write. The header is read between two stats that agree, so the
    extent and the ``sig`` are of one file. When no read settles (another write is still copying), ``got`` goes with a
    ``sig`` no file has, so publish stats the step and opens it again.
    """
    from databricks.labs.gbx.tiles import _series as S

    for _ in range(3):
        a = os.stat(path)
        info = S.pmtiles_step(path)
        b = os.stat(path)
        sig = [b.st_size, b.st_mtime_ns]
        if info is not None and [a.st_size, a.st_mtime_ns] == sig:
            return {**info, "sig": sig}
    return {**got, "sig": []}


def _stamp(path: str) -> Optional[str]:
    """The write stamp in the metadata of the PMTiles file at ``path``, also of one cut short (the metadata comes before
    the tiles); None when it cannot be read."""
    from pmtiles.reader import MmapSource, Reader

    try:
        with open(path, "rb") as fh:
            meta = Reader(MmapSource(fh)).metadata()
        return (meta.get("gbx:time") or {}).get("write")
    except Exception:  # noqa: BLE001 - too short for its metadata, or no PMTiles file
        return None


class _LocalStage:
    """The local disk a series write holds at once. A step whose archive is a quarter of the budget or less is assembled
    here, many at a time up to the budget (a thread waits for room); a bigger one is assembled on the Volume, so the local
    disk never limits the size of a step. The folder is made when the first step needs it.
    """

    def __init__(self, budget: int):
        self.budget = budget
        self._held = 0
        self._dir: Optional[str] = None
        self._cv = threading.Condition()

    def small(self, bound: int) -> bool:
        return bound <= self.budget // _STAGE_SHARE

    def path(self, name: str) -> str:
        with self._cv:
            if self._dir is None:
                self._dir = new_local_temp_dir("gbx_series_")
        return os.path.join(self._dir, name)

    @contextmanager
    def hold(self, bound: int):
        with self._cv:
            self._cv.wait_for(
                lambda: self._held == 0 or self._held + bound <= self.budget
            )
            self._held += bound
        try:
            yield
        finally:
            with self._cv:
                self._held -= bound
                self._cv.notify_all()

    def close(self) -> None:
        if self._dir is not None:
            shutil.rmtree(self._dir, ignore_errors=True)
            self._dir = None


class PMTilesSeriesWriter(DataSourceWriter):
    """``root/{token}.pmtiles`` per step plus ``root/series.json`` (``tiles._series``). Executors stream tiles to one
    scratch bin per task, each entry tagged with its step; the driver assembles each step's archive (on the local disk
    when it is small, else on the Volume under a temporary name, then a move), checks repeated tiles, and publishes the
    root. A tile-table export cuts its frame by step (``stepsWhole``, internal): each task then holds whole steps and
    writes their archives itself, and the driver only publishes the root. A first write marks the root (provisional) before any task
    writes, so a killed driver leaves a root that append and overwrite accept. Every option is checked in ``__init__``,
    before a tile is written: a refusal in ``publish`` would leave steps with no root. ``commit`` and ``abort`` run on
    separate copies of the writer, so ``abort`` works from the messages and the disk, never from state ``commit`` set.
    """

    def __init__(
        self,
        path: str,
        options: Dict[str, str],
        overwrite: bool,
        schema: StructType,
    ):
        from databricks.labs.gbx.ds._listing import to_local_path
        from databricks.labs.gbx.ds._series_rows import metadata_option, series_columns
        from databricks.labs.gbx.tiles import _series as S

        opts = {k.lower(): v for k, v in options.items()}
        self.time_col = opts["timecol"]
        self.idx, self.kind = series_columns("pmtiles_gbx", schema, self.time_col)
        self.root = to_local_path(path).rstrip("/")
        self.period = opts.get("period")  # declared by the user; never an inferred one
        # internal: the token unit of a tile-table export (its regular period when none was declared), see settings_for
        self.unit = opts.get("timeunit")
        self.write_id = S.new_write_id()  # in this write's temporary names
        self.note_id = S.note_id_for(
            opts
        )  # the export call that reads this write's notes names them
        self.time_format = opts.get("timeformat")
        self.retain = opts.get("retain")
        self.catalog = S.check_writer_options("pmtiles", opts, self.kind)
        self.metadata = metadata_option("pmtiles_gbx", opts)
        self.bounds = _series_bounds(opts)
        self.tile_type_override, self.compression = _tile_options(opts)
        self.grid = SlippyGrid()
        if (
            not overwrite
        ):  # an existing series is checked before anything is cleared or written
            S.check_existing(
                self.root,
                "pmtiles",
                self.kind,
                period=self.period,
                time_format=self.time_format,
                unit=self.unit,
            )
        if (
            S.prepare_root(
                self.root,
                overwrite,
                opts.get("clearedwith"),
            )
            is None
        ):
            S.begin(
                self.root,
                "pmtiles",
                self.kind,
                period=self.period,
                time_format=self.time_format,
                replace=overwrite,
            )
        S.mark_write(self.root, self.write_id)
        try:
            self.scratch_dir = _scratch.new_scratch_dir(self.root)
            _scratch.gc_stale_scratch(self.root)
            # internal: the export cut its frame by step, so each task holds all the tiles of the steps it holds and writes
            # their archives itself; the driver only publishes the root
            self.whole = str(opts.get("stepswhole", "")).lower() == "true"
            if self.whole and self.period is None and self.unit is None:
                raise ValueError(
                    "pmtiles_gbx: a task cannot name a step it holds alone without the series unit. Fix: pass period or timeUnit"
                )
            # internal: how many steps a tile-table export writes, for the status line of a long export
            total = opts.get("steptotal")
            if total and str(total).isdigit():
                from databricks.labs.gbx import progress

                progress.export_started(
                    self.root,
                    int(total),
                    "pmtiles",
                    progress.PHASE_ARCHIVES if self.whole else progress.PHASE_GATHERING,
                    write=self.write_id if self.whole else None,
                    note=self.note_id,
                    export=self.note_id or self.write_id,
                )  # one record per export: another export to this root keeps its own
        except BaseException:  # a write that never began leaves no mark
            S.unmark_write(self.root, self.write_id)
            S.end_unfinished(self.root)
            raise

    def write(self, iterator: Iterator) -> WriterCommitMessage:
        from pmtiles.tile import zxy_to_tileid

        from databricks.labs.gbx.ds._series_rows import row_value
        from databricks.labs.gbx.tiles import _time as T

        iz, ix, iy, ib, it = self.idx
        held = _TaskTiles(_task_hold_cap(), self.scratch_dir) if self.whole else None
        writer = None if self.whole else _shard.ScratchWriter(self.scratch_dir)
        steps = set()
        for row in iterator:
            v = row_value(row[it], self.kind)
            if v is None:
                raise ValueError(
                    f"pmtiles_gbx: a row has a NULL {self.time_col}. Fix: filter rows without a time"
                )
            z, x, y = int(row[iz]), int(row[ix]), int(row[iy])
            if row[ib] is None:
                raise ValueError(
                    f"pmtiles_gbx: tile {z}/{x}/{y} has no bytes. Fix: filter out NULL tiles before the write"
                )
            step = T.micros(v)
            steps.add(step)
            sink = held if held is not None else writer
            sink.add(z, x, y, zxy_to_tileid(z, x, y), bytes(row[ib]), step=step)
        if held is not None:
            if not steps:  # a task with no row writes nothing
                return PMTilesSeriesCommit(bin_path="", idx_path="", steps=[])
            return self._write_steps(held, sorted(steps))
        bin_path, idx_path = writer.close()
        return PMTilesSeriesCommit(
            bin_path=bin_path, idx_path=idx_path, steps=sorted(steps)
        )

    def _write_steps(self, held: "_TaskTiles", steps: List[int]) -> WriterCommitMessage:
        """A task that holds whole steps writes their archives, on the node that holds the tiles, so the Volume's writes
        are spread over the cluster and not queued on the driver."""
        from collections import defaultdict

        from databricks.labs.gbx.tiles import _series as S
        from databricks.labs.gbx.tiles import _time as T

        by_step: Dict[int, List[_shard.Entry]] = defaultdict(list)
        for e in held.entries():
            by_step[e.step].append(e)
        values = {k: T.from_micros(k, self.kind) for k in sorted(by_step)}
        kinds = self._check_steps(by_step, values)
        s = S.settings_for(
            self.root,
            "pmtiles",
            list(values.values()),
            kind=self.kind,
            period=self.period,
            time_format=self.time_format,
            unit=self.unit,
        )
        T.tokens(
            list(values.values()), s.unit, s.time_format
        )  # two steps, one token: refused
        toks = {k: S.step_token(v, s) for k, v in values.items()}
        stage = _LocalStage(local_stage_budget(tasks=os.cpu_count() or 1))
        tag = uuid.uuid4().hex[:8]
        from databricks.labs.gbx import progress

        counter = progress.TaskProgress(self.root, self.write_id, tag)
        try:
            got = self._build_steps(
                by_step, values, toks, kinds, s, stage, tag=tag, counter=counter
            )
        finally:
            counter.close()
            stage.close()
            held.release()  # the tiles are in their archives now
        return PMTilesSeriesCommit(
            bin_path="",
            idx_path="",
            steps=steps,
            done=[(k, toks[k], got[toks[k]]) for k in sorted(by_step)],
        )

    def commit(self, messages: List[Optional[WriterCommitMessage]]) -> None:
        from collections import defaultdict

        from databricks.labs.gbx.tiles import _series as S
        from databricks.labs.gbx.tiles import _time as T

        published = False
        try:
            if any(isinstance(m, PMTilesSeriesCommit) and m.done for m in messages):
                touched, s = self._merge_done(messages)
            else:
                by_step: Dict[int, List[_shard.Entry]] = defaultdict(list)
                for msg in messages:
                    if isinstance(msg, PMTilesSeriesCommit):
                        for e in _shard.read_entries(msg.idx_path, self.scratch_dir):
                            by_step[e.step].append(e)
                if not by_step:
                    return
                self._phase("writing archives")
                values = {k: T.from_micros(k, self.kind) for k in sorted(by_step)}
                kinds = self._check_steps(by_step, values)
                s = S.settings_for(
                    self.root,
                    "pmtiles",
                    list(values.values()),
                    period=self.period,
                    time_format=self.time_format,
                    unit=self.unit,
                )
                T.tokens(
                    list(values.values()), s.unit, s.time_format
                )  # two steps, one token: refused
                toks = {
                    k: S.step_token(v, s) for k, v in values.items()
                }  # a value finer than the unit: refused
                stage = _LocalStage(local_stage_budget())
                try:
                    touched = self._build_steps(by_step, values, toks, kinds, s, stage)
                finally:
                    stage.close()
            self._phase("writing the root")
            S.publish(
                self.root,
                s,
                base=self.metadata,
                touched=touched,
                retain=self.retain,
                catalog=self.catalog,
                write_id=self.write_id,
                note=self.note_id is not None,
                note_id=self.note_id,
            )
            published = True
        except BaseException:
            self._clean_partials(messages)
            self._remove_own_steps()
            raise
        finally:
            _scratch.remove_scratch_dir(self.scratch_dir)
            self._end_progress()
            S.unmark_write(self.root, self.write_id)
            if not published:
                S.end_unfinished(self.root)

    def _merge_done(self, messages: List[Optional[WriterCommitMessage]]):
        """The steps the tasks wrote: ``({token: archive info}, settings)``. A step two tasks wrote, or two values cut to
        one token, is refused."""
        from databricks.labs.gbx.tiles import _series as S
        from databricks.labs.gbx.tiles import _time as T

        done = [
            d for m in messages if isinstance(m, PMTilesSeriesCommit) for d in m.done
        ]
        seen: Dict[int, str] = {}
        for k, tok, _ in done:
            if k in seen:
                raise ValueError(
                    f"pmtiles_gbx: the tiles of the step {T.iso(T.from_micros(k, self.kind))} reached two tasks. "
                    "Fix: cut the frame by the time column before the write (repartition(n, time_col))"
                )
            seen[k] = tok
        values = [T.from_micros(k, self.kind) for k in sorted(seen)]
        s = S.settings_for(
            self.root,
            "pmtiles",
            values,
            kind=self.kind,
            period=self.period,
            time_format=self.time_format,
            unit=self.unit,
        )
        T.tokens(
            values, s.unit, s.time_format
        )  # two steps in two tasks, one token: refused
        return {tok: got for _, tok, got in done}, s

    def _check_steps(self, by_step, values) -> Dict[int, "TileType"]:
        """The tile type of each step of ``by_step`` (``{micros: entries}``), after checking that no step holds a GeoJSON
        tile or a repeated raster tile: every step is checked before any archive is written.
        """
        from pmtiles.tile import TileType

        from databricks.labs.gbx.tiles import _series as S
        from databricks.labs.gbx.tiles import _time as T

        def check(item):
            k, entries = item
            sample = next(iter(_shard.stream_sorted(entries[:1])))[1]
            _refuse_geojson(sample)
            kind = self.tile_type_override or sniff_tile_type(sample)
            if kind != TileType.MVT:
                ids = sorted(e.tileid for e in entries)
                dup = next((a for a, b in zip(ids, ids[1:]) if a == b), None)
                if dup is not None:
                    e = next(e for e in entries if e.tileid == dup)
                    raise ValueError(
                        f"pmtiles_gbx: the tile {e.z}/{e.x}/{e.y} is repeated at {T.iso(values[k])}. "
                        "Fix: one mosaic per step: combine the step's rasters (mint_vrt or a VRT per step) before the pyramid"
                    )
            return k, kind

        # the steps are independent files and each costs a few file system round trips: a pool, not a loop
        return dict(S.pmap(check, sorted(by_step.items())))

    def _build_steps(
        self,
        by_step,
        values,
        toks,
        kinds,
        s,
        stage: _LocalStage,
        tag: str = "",
        counter=None,
    ):
        """Assemble and put the archive of each step of ``by_step`` (``{micros: entries}``) on a pool; returns
        ``{token: archive info}``. A step another write made with another value is refused, before it is replaced.
        """
        from databricks.labs.gbx.tiles import _series as S
        from databricks.labs.gbx.tiles import _time as T

        on_disk = set(os.listdir(self.root))  # one listing, not a stat for each step

        def same_token(k, listed=True):  # one token, one value, across writes too
            if listed and f"{toks[k]}.pmtiles" not in on_disk:
                return
            have = S.pmtiles_step(S.step_path(self.root, s, toks[k]))
            if have is not None and T.micros(T.from_iso(have["value"])) != T.micros(
                values[k]
            ):
                raise T.same_token_error(
                    toks[k], T.from_iso(have["value"]), values[k], s.time_format
                )

        S.pmap(same_token, sorted(by_step))
        period = s.period  # a step's own period is the declared one, else none

        def build(item):
            k, entries = item
            tok = toks[k]
            meta = {
                **self.metadata,
                "gbx:time": {
                    "value": T.iso(values[k]),
                    "token": tok,
                    "period": period,
                    "write": self.write_id,  # which write made it: only that write may publish it from outside the record
                },
            }
            info = build_header_info(
                [(e.z, e.x, e.y) for e in entries],
                self.grid,
                kinds[k],
                self.compression,
                meta,
                self.bounds,
            )
            final = S.step_path(self.root, s, tok)
            stream = lambda g=entries: _shard.stream_sorted(g)  # noqa: E731
            recheck = lambda: same_token(k, listed=False)  # noqa: E731
            bound = _archive_bound(entries)
            if stage.small(bound):
                # assembled on the local disk (many small writes), then put on the Volume in one write: a FUSE Volume
                # makes a file in about 70 ms and a rename in about 150 ms, whatever the thread count
                with stage.hold(bound):
                    local = stage.path(f"{tok}.pmtiles")
                    try:
                        PMTilesBackend().assemble(stream, info, local)
                        got = S.pmtiles_step(local)
                        self._put_step(local, final, tok, recheck, tag)
                    finally:
                        if os.path.exists(local):
                            os.remove(local)
                return tok, _counted(counter, _read_back(got, final))
            # a step too big for the local disk is assembled on the Volume, under a temporary name, then moved
            partial = self._partial(tok, tag)
            try:
                PMTilesBackend().assemble(stream, info, partial)
                got = S.pmtiles_step(partial)
                self._replace_step(partial, final, tok, recheck)
            finally:
                if os.path.exists(partial):
                    os.remove(partial)
            return tok, _counted(counter, _read_back(got, final))

        return dict(S.pmap(build, sorted(by_step.items())))

    def _put_step(
        self, local: str, final: str, tok: str, recheck=None, tag: str = ""
    ) -> None:
        """Put the assembled archive ``local`` at ``final``. A new step is created under its final name in one exclusive
        write: it is no step until the file is whole (``S.pmtiles_step`` checks where it ends), so a kill leaves nothing
        a listing takes, and no rename is needed. A write that fails part way removes the file when it holds this write's
        stamp (see ``_ours``); a shorter one stays for the sweep. A step that exists
        is replaced the careful way (``_replace_step``)."""
        size = os.path.getsize(local)
        try:
            out = open(final, "xb")
        except FileExistsError:
            partial = self._partial(tok, tag)
            try:
                with open(local, "rb") as src, open(partial, "wb") as dst:
                    shutil.copyfileobj(src, dst, 8 << 20)
                self._replace_step(partial, final, tok, recheck)
            finally:
                if os.path.exists(partial):
                    os.remove(partial)
            return
        try:
            with out, open(local, "rb") as src:
                shutil.copyfileobj(src, out, 8 << 20)
                if out.tell() != size:
                    raise OSError(f"{final}: wrote {out.tell()} of {size} bytes")
        except BaseException:
            # the exclusive create holds on one machine only: another machine's write of this step may have landed since,
            # so the file goes only when it is this write's (see ``_ours``)
            if self._ours(final):
                try:
                    os.remove(final)
                except OSError:
                    pass
            raise

    def _ours(self, final: str) -> bool:
        """Whether the file at ``final`` is this write's: it carries this write's stamp. A file too short to hold its
        metadata proves nothing (another machine's file can be empty or just begun, with the same first bytes), so it
        stays; it is no complete step, so no root names it, and the sweep removes it after an hour.
        """
        return _stamp(final) == self.write_id

    def _replace_step(self, partial: str, final: str, tok: str, recheck=None) -> None:
        """Move the whole archive ``partial`` over ``final``. A guard stays while a step the root may name is replaced,
        until publish has checked the step, so a kill or a failure before then leaves it and the next publish checks that
        step. The step's token is checked once more first: another writer may have made it since the listing.
        """
        from databricks.labs.gbx.tiles import _series as S

        if recheck is not None:
            recheck()
        S.begin_replace(self.root, tok, self.write_id)
        try:
            os.replace(partial, final)
        except (
            OSError
        ):  # a file system with no rename: copy, then drop the temporary file
            shutil.copyfile(partial, final)
            os.remove(partial)

    def _phase(self, name: str) -> None:
        from databricks.labs.gbx import progress

        progress.export_phase(self.root, name, export=self.note_id or self.write_id)

    def _end_progress(self) -> None:
        from databricks.labs.gbx import progress

        progress.export_finished(
            self.root, export=self.note_id or self.write_id, write=self.write_id
        )

    def _partial(self, token: str, tag: str = "") -> str:
        """This write's temporary name for a step's archive (its own id: a concurrent write of the same step has another;
        ``tag`` tells apart the tasks of one write that hold the same step, as a retry does).
        """
        from databricks.labs.gbx.tiles import _series as S

        return S.partial_path(self.root, token, f"{self.write_id}{tag}")

    def _clean_partials(self, messages: List[Optional[WriterCommitMessage]]) -> None:
        """Remove the temporary archives this job would have made: one name per step in the messages (never a glob, so
        another writer's archives stay). Works from the messages and the disk."""
        from databricks.labs.gbx.tiles import _series as S
        from databricks.labs.gbx.tiles import _time as T

        self._clean_task_partials()
        found = sorted(
            {k for m in messages if isinstance(m, PMTilesSeriesCommit) for k in m.steps}
        )
        if not found:
            return
        values = [T.from_micros(k, self.kind) for k in found]
        try:
            s = S.settings_for(
                self.root,
                "pmtiles",
                values,
                period=self.period,
                time_format=self.time_format,
                unit=self.unit,
            )
            names = [self._partial(S.step_token(v, s)) for v in values]
        except ValueError:  # no step was named, so no archive was started
            return
        for p in names:
            if os.path.exists(p):
                os.remove(p)

    def _clean_task_partials(self) -> None:
        """Remove the temporary archives of this write's tasks (``.{token}.{write id}{task tag}.pmtiles.partial``): the
        tag is each task's own, so the names come from the listing, and only a name with this write's id goes.
        """
        from databricks.labs.gbx.tiles import _series as S

        try:
            names = os.listdir(self.root)
        except OSError:
            return
        mark = f".{self.write_id}"
        for n in names:
            if n.startswith(".") and n.endswith(f".pmtiles{S.PARTIAL}") and mark in n:
                try:
                    os.remove(os.path.join(self.root, n))
                except OSError:
                    pass

    def _remove_own_steps(self) -> None:
        """Remove the complete archives this write made that no record vouches for, after a failure: the tasks of a write
        that failed have put steps in place, and a later write must not publish them. A step the record names (an
        existing step this write replaced) stays: its guard makes the next publish check it.
        """
        from databricks.labs.gbx.tiles import _series as S

        try:
            vouched = S.recorded_steps(self.root)
            names = [
                n
                for n in os.listdir(self.root)
                if n.endswith(".pmtiles")
                and not n.startswith(".")
                and n[: -len(".pmtiles")] not in vouched
            ]
        except (OSError, ValueError):
            return

        def own(name):
            info = S.pmtiles_step(os.path.join(self.root, name))
            return name if info and info.get("write") == self.write_id else None

        for name in S.pmap(own, names):
            if name:
                try:
                    os.remove(os.path.join(self.root, name))
                except OSError:
                    pass

    def abort(self, messages: List[Optional[WriterCommitMessage]]) -> None:
        from databricks.labs.gbx.tiles import _series as S

        _scratch.remove_scratch_dir(self.scratch_dir)
        self._end_progress()
        self._clean_partials(messages)
        self._remove_own_steps()
        S.unmark_write(self.root, self.write_id)
        S.end_unfinished(self.root)
