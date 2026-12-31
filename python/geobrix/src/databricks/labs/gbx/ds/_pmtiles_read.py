"""DataSourceReaders for pmtiles_gbx: raster (per-tile mosaic pyramid) + archive.

Both readers need random access to their inputs (rio-tiler window reads of the
source rasters; per-tile range reads of the archive), which UC Volume FUSE
serves poorly. Each input is therefore copied to worker-local disk once per
worker process, sequentially, through a bounded :class:`StageCache` and shared
by every partition that worker reads. Archive planning reads only the header
and directories, straight from the source.
"""

from __future__ import annotations

import contextlib
import logging
import os
from functools import lru_cache
from typing import Callable, Dict, Iterator, List, Optional, Sequence, Tuple

from pyspark.sql.datasource import DataSourceReader, InputPartition

from databricks.labs.gbx._gdal_policy import open_data
from databricks.labs.gbx.ds import _listing, _quarantine, _xyz_mosaic
from databricks.labs.gbx.pmtiles._directory import (
    _iter_entries,
    _read_directory,
    _read_header,
)
from databricks.labs.gbx.pyrx.core.local_temp import (
    StageCache,
    copy_source_sequential,
    retried_source_signature,
    stage_cap_for,
)

_LOG = logging.getLogger(__name__)

_MAX_DEPTH = 4  # directory nesting the PMTiles v3 spec allows (root + leaves)
_DIR_CACHE = 8  # deserialized directories kept per partition read


# ---------------------------------------------------------------------------
# Worker-local staging (process-global; see local_temp.StageCache)
# ---------------------------------------------------------------------------


def _stage_render_source(source_path: str, local_path: str) -> List[str]:
    """Stage a source raster render-ready: copy it, then (RGBA imagery) add its RGB view,
    a VRT beside the copy, so tile masks come from the footprint, not an alpha band that
    reads ~0 after decimation (see ``to_render_rgb``). Returns the files staged with the copy,
    which the cache sizes and removes with it. No second copy of the source is made."""
    copy_source_sequential(source_path, local_path)
    try:
        rgb = _xyz_mosaic.to_render_rgb(local_path)
    except BaseException:
        for leftover in (local_path, local_path + ".rgb.vrt"):
            with contextlib.suppress(OSError):
                os.remove(leftover)
        raise
    return [] if rgb == local_path else [rgb]


_WINDOW_KEY = "#win="


def _window_key(source: str, window, max_z: int) -> str:
    """The name of one window of a source in the window cache: ``<source>#win=<w>,<s>,<e>,<n>,<zoom>.tif``."""
    box = ",".join(f"{v:.9f}" for v in window)
    return f"{source}{_WINDOW_KEY}{box},{int(max_z)}.tif"


def _stage_window_source(key: str, local_path: str) -> List[str]:
    """Stage the window a key names (``_window_key``): the part of the source its tiles read, as a small RGB GeoTIFF read
    from the source in place (a COG's blocks are range reads), not a copy of a quad that a worker's disk may not hold.
    """
    source, spec = key.rsplit(_WINDOW_KEY, 1)
    *box, zoom = spec[: -len(".tif")].split(",")
    try:
        _listing._retry_transient(
            lambda: _xyz_mosaic.stage_window(
                source, local_path, tuple(float(v) for v in box), int(zoom)
            )
        )
    except BaseException:
        with contextlib.suppress(OSError):
            os.remove(local_path)
        raise
    return []


def _window_signature(key: str):
    return retried_source_signature(key.split(_WINDOW_KEY, 1)[0])


# A source is staged whole when the cache can hold it four times over; a bigger one (a 440 MB quad on a 1 GiB /tmp) is
# staged as the windows its partitions read, so the footprint is what the tiles use and not what the sources weigh.
_WHOLE_FRACTION = 4


def _render_path(local_path: str) -> str:
    """The raster to render from for a staged source: its RGB view when it has one."""
    view = local_path + ".rgb.vrt"
    return view if os.path.exists(view) else local_path


# Each archive / source raster is copied to local disk once per worker process
# and shared by every partition read there, within a bounded cache.
_ARCHIVE_STAGE = StageCache(
    "gbx_pmtiles_arc_", copy_source_sequential, retried_source_signature
)
_RENDER_STAGE = StageCache(
    "gbx_pmtiles_rst_", _stage_render_source, retried_source_signature
)
_WINDOW_STAGE = StageCache("gbx_pmtiles_win_", _stage_window_source, _window_signature)


# ---------------------------------------------------------------------------
# PMTiles range reads
# ---------------------------------------------------------------------------


def _range_source(fh) -> Callable[[int, int], bytes]:
    """``get_bytes(offset, length)`` over an open binary file (seek + read). A
    range past the end of the file is cut at it (fewer bytes, or none): a
    garbled header or directory entry can hold any offset and length, and a read
    of that length would try to allocate it."""
    size = os.fstat(fh.fileno()).st_size

    def get_bytes(offset: int, length: int) -> bytes:
        if offset < 0 or length <= 0 or offset >= size:
            return b""
        fh.seek(offset)
        return fh.read(min(length, size - offset))

    return get_bytes


def _list_tiles(path: str) -> List[Tuple[int, int, int]]:
    """Every addressed tile of an archive, from its header and directories
    (a few sequential section reads, no tile data)."""
    with _listing._retry_transient(lambda: open(path, "rb")) as fh:
        get_bytes = _range_source(fh)
        header = _read_header(get_bytes)
        return [
            zxy
            for zxy, _entry in _iter_entries(
                get_bytes, header, header["root_offset"], header["root_length"]
            )
        ]


class _TileLookup:
    """Tile bytes by (z, x, y) over ``get_bytes``, with the header read once and
    the last few directories kept deserialized. ``pmtiles.reader.Reader.get``
    re-reads and re-parses the header, root and leaf directory for every tile;
    this resolves tiles by the same search (``find_tile``, leaf descent up to
    the spec's depth) but reads each directory once while a partition's
    consecutive tiles fall in it."""

    def __init__(self, get_bytes):
        self._get_bytes = get_bytes
        self._header = _read_header(get_bytes)
        self._directory = lru_cache(maxsize=_DIR_CACHE)(
            lambda offset, length: _read_directory(
                get_bytes, self._header, offset, length
            )
        )

    def get(self, z: int, x: int, y: int) -> Optional[bytes]:
        found = self.lookup(z, x, y)
        return None if found is None else found[0]

    def lookup(self, z: int, x: int, y: int) -> Optional[Tuple[bytes, int]]:
        """``(tile bytes, length its directory entry declares)``, or None."""
        from pmtiles.tile import find_tile, zxy_to_tileid

        h = self._header
        tile_id = zxy_to_tileid(z, x, y)
        offset, length = h["root_offset"], h["root_length"]
        for _ in range(_MAX_DEPTH):
            entry = find_tile(self._directory(offset, length), tile_id)
            if entry is None:
                return None
            if entry.run_length == 0:  # leaf directory pointer
                offset = h["leaf_directory_offset"] + entry.offset
                length = entry.length
                continue
            data = self._get_bytes(h["tile_data_offset"] + entry.offset, entry.length)
            return data, entry.length
        return None


class _TilesPartition(InputPartition):
    """Tiles to read and the sources they come from. ``bounds`` (one WGS84 box per
    source) lets a raster read stage, per tile, only the sources that tile touches."""

    def __init__(
        self,
        tiles: List[Tuple[int, int, int]],
        sources: List[str],
        bounds: Optional[List[Tuple[float, float, float, float]]] = None,
        window: Optional[Tuple[float, float, float, float]] = None,
    ):
        self.tiles = tiles
        self.sources = sources
        self.bounds = bounds
        self.window = window  # the WGS84 box of the tiles: the part of a big source this partition reads


def _chunk(seq, n):
    for i in range(0, len(seq), n):
        yield seq[i : i + n]


class PMtilesRasterReader(DataSourceReader):
    def __init__(self, options: Dict[str, str]):
        self.path = options.get("path")
        if not self.path:
            raise ValueError(
                "pmtiles_gbx raster reader requires a 'path' (dir of COGs)."
            )
        self.filter_regex = options.get("filterRegex", r".*\.tif$")
        self.min_z = int(options.get("minZoom", "0"))
        self.max_z = int(options.get("maxZoom", "0"))
        self.tiles_per_partition = int(options.get("tilesPerPartition", "64"))
        self.tile_format = options.get("tileFormat", "png").upper()
        ps = options.get("pixelSelection", "first").lower()
        if ps != "first":
            raise ValueError(
                f"pmtiles_gbx v1 supports pixelSelection='first' only; got {ps!r}"
            )
        bbox_opt = options.get("bbox")
        self.bbox = tuple(float(v) for v in bbox_opt.split(",")) if bbox_opt else None
        if self.bbox is not None and len(self.bbox) != 4:
            raise ValueError("pmtiles_gbx bbox must be 'minx,miny,maxx,maxy'")

    def partitions(self) -> Sequence[InputPartition]:
        import morecantile
        from rasterio.warp import transform_bounds

        sources = _listing.list_files(self.path, self.filter_regex, skip_hidden=True)
        if not sources:
            raise ValueError(f"pmtiles_gbx raster reader: no rasters under {self.path}")
        bbox = self.bbox or _xyz_mosaic.source_bounds_union(sources)
        # per-source WGS84 bounds, to attach only intersecting sources to each chunk
        src_bounds = []
        for p in sources:
            with open_data(p) as ds:
                src_bounds.append(
                    (p, transform_bounds(ds.crs, "EPSG:4326", *ds.bounds))
                )
        tiles = _xyz_mosaic.enumerate_tiles(bbox, self.min_z, self.max_z)
        if not tiles:
            _LOG.warning(
                "pmtiles_gbx raster reader: AOI/bbox intersects zero tiles for zoom %s..%s under %s"
                " — emitting empty result",
                self.min_z,
                self.max_z,
                self.path,
            )
        # sort by (z, x, y) for spatial contiguity within each zoom
        tiles.sort()
        parts: List[InputPartition] = []
        tms = _xyz_mosaic._tms()
        for chunk in _chunk(tiles, self.tiles_per_partition):
            # combined WGS84 bbox of the chunk's tiles
            cb = [tms.bounds(morecantile.Tile(x, y, z)) for z, x, y in chunk]
            cw = min(b.left for b in cb)
            cs = min(b.bottom for b in cb)
            ce = max(b.right for b in cb)
            cn = max(b.top for b in cb)
            needed = [
                (p, (w, s, e, n))
                for p, (w, s, e, n) in src_bounds
                if not (e < cw or w > ce or n < cs or s > cn)
            ]
            if not needed:  # open water: nothing to render, nothing to stage
                continue
            parts.append(
                _TilesPartition(
                    chunk,
                    [p for p, _ in needed],
                    [b for _, b in needed],
                    (cw, cs, ce, cn),
                )
            )
        return parts

    def read(self, partition: "_TilesPartition") -> Iterator[Tuple]:
        if _listing.is_empty_plan(partition):
            return
        from databricks.labs.gbx.pyrx import _env

        _env.configure_gdal_env()
        # FUSE-safe + vsimem-bug-safe: each source is staged (sequential copy, made
        # render-ready RGB) to NODE-LOCAL disk once per worker process -- local disk
        # supports the random window seeks rio-tiler needs; UC-Volume FUSE does not
        # -- and render_tile gets the local PATHS. render_tile takes paths (NOT open
        # datasets): on rasterio 1.5.0 / rio-tiler 9.0.6, passing open in-memory
        # MemoryFile datasets to mosaic_reader corrupts a sibling dataset's vsimem
        # bytes (TIFFReadDirectory failure).
        #
        # A tile pins only the sources it touches (a partition can span many): the rest stay
        # unpinned, so the cache can evict them and the bytes on disk stay within its budget.
        import morecantile

        tms = _xyz_mosaic._tms()
        stage = {src: self._stage_of(partition, src) for src in partition.sources}
        pinned: Dict[str, Tuple[object, str]] = {}  # source -> (its pin, local path)
        try:
            for z, x, y in partition.tiles:
                need = self._sources_of_tile(partition, tms, morecantile, z, x, y)
                for src in [k for k in pinned if k not in need]:
                    pinned.pop(src)[0].__exit__(None, None, None)
                for src in need:
                    if src not in pinned:
                        cache, key = stage[src]
                        pin = cache.use(key)
                        pinned[src] = (pin, _render_path(pin.__enter__()))
                png = _xyz_mosaic.render_tile(
                    z, x, y, [pinned[k][1] for k in need], tile_format=self.tile_format
                )
                if png is not None:
                    yield (z, x, y, png)
        finally:
            for pin, _local in pinned.values():
                pin.__exit__(None, None, None)

    @staticmethod
    def _stage_of(partition, source: str):
        """``(cache, key)`` to stage *source* for this partition: the whole file, or when the cache cannot hold it
        comfortably (a quad on a small disk) the window its tiles read."""
        if partition.window is not None:
            try:
                size = os.path.getsize(source)
            except (
                OSError
            ):  # a Volume that lags: stage whole, as a source of unknown size
                size = 0
            if size > stage_cap_for(_RENDER_STAGE._prefix) // _WHOLE_FRACTION:
                max_z = max(z for z, _x, _y in partition.tiles)
                return _WINDOW_STAGE, _window_key(source, partition.window, max_z)
        return _RENDER_STAGE, source

    @staticmethod
    def _sources_of_tile(partition, tms, morecantile, z, x, y) -> List[str]:
        """The partition's sources whose bounds reach tile (z, x, y), in partition order."""
        if not partition.bounds:
            return list(partition.sources)
        b = tms.bounds(morecantile.Tile(x, y, z))
        return [
            p
            for p, (w, s, e, n) in zip(partition.sources, partition.bounds)
            if not (e < b.left or w > b.right or n < b.bottom or s > b.top)
        ]


class PMtilesArchiveReader(DataSourceReader):
    def __init__(self, options: Dict[str, str]):
        self.path = options.get("path")
        if not self.path:
            raise ValueError(
                "pmtiles_gbx archive reader requires a 'path' (.pmtiles file)."
            )
        self.path = _listing.to_local_path(self.path)
        self.tiles_per_partition = int(options.get("tilesPerPartition", "2048"))

    def partitions(self) -> Sequence[InputPartition]:
        # Header + directories only: planning never reads tile data.
        entries = _list_tiles(self.path)
        return [
            _TilesPartition(list(c), [self.path])
            for c in _chunk(entries, self.tiles_per_partition)
        ]

    def read(self, partition: "_TilesPartition") -> Iterator[Tuple]:
        if _listing.is_empty_plan(partition):
            return
        # Range reads on a worker-local copy (staged once per worker process): a
        # partition reads the header, the directories its tiles fall in and its
        # own tiles -- not the whole archive.
        # With read_paths' on_error="skip" (a hook on the reader) a tile whose
        # bytes are shorter than its directory entry (a truncated archive) is a
        # bad record; without one it is returned as read.
        hook = _quarantine.hook_of(self)
        with (
            _ARCHIVE_STAGE.use(partition.sources[0]) as local,
            open(local, "rb") as fh,
        ):
            tiles = _TileLookup(_range_source(fh))
            for z, x, y in partition.tiles:
                found = tiles.lookup(z, x, y)
                if found is None:
                    continue
                data, declared = found
                if hook is not None and len(data) != declared:
                    hook(
                        f"tile={z}/{x}/{y}",
                        _quarantine.SHORT_TILE,
                        f"tile has {len(data)} of the {declared} bytes its "
                        "directory entry declares: the archive is truncated",
                    )
                    continue
                yield (z, x, y, bytes(data))
