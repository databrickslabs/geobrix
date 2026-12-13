"""The engine's Spark UDFs: level L3 of a manifest row with a `gdal` block.

- c0 (``c0(sql_name)``): a row-wise UDF over the whole tile (or array of tiles) and the other arguments, returning a
  tile. Its rows cross as Arrow batches on Spark 4.1+ and as pickles on Spark 4.0 (``databricks.labs.gbx._transport``).
  It takes virtual tiles (materialized through ``open_tile``) and materialized ones.
  With ``file_ref=True`` it takes a FILE reference as its second argument (one per tile for an array input).
- forced_c0 (``forced_c0(sql_name)``): the Python API's force-output form of c0: the same engine run, its tile
  shaped by the force-output keywords (``virtualize_dir``, ``virtualize_prefix``, ``materialize``).
- A row whose output is features (``gdal.out.kind``) returns an array of structs (``return_type``), NULL for a NULL,
  empty, error or unreadable tile and for a call GDAL fails (the reason is logged once per function and reason in the
  process); it has no c1 (``c1`` refuses it), so its batch form is c0.
- A row whose output is JSON (``gdal.out.kind``) returns GDAL's text as a STRING, NULL in the same cases; it has no c1 either.
- c1 (``c1(sql_name)``): a batch UDF over the raster bytes and the other arguments, returning
  ``struct<raster, error, command>`` (no MAP field, so neither pandas nor Arrow has to carry one); the SQL wrapper
  the manager installs (``sqlwrap.engine_dispatch``) builds the tile, and sends virtual tiles to c0.

Both run ``engine.run`` on each row: the same argv, the same GDAL, the same error map. pyrx Serverless rules hold: no ``spark.conf``, ``_jvm`` or ``.rdd`` here.
"""

from __future__ import annotations

import contextlib
import dataclasses
import errno
import inspect
import logging
import threading
from collections import OrderedDict
from typing import Optional, Tuple

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    DataType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from databricks.labs.gbx import _gdal_policy, _native_out, manifest
from databricks.labs.gbx.engine import _tile as tile_checks
from databricks.labs.gbx.engine import run
from databricks.labs.gbx.engine.spec import sql_default
from databricks.labs.gbx.pyrx._serde import V2_TILE_SCHEMA

RESULT = StructType(
    [
        StructField("raster", BinaryType()),
        StructField("error", StringType()),
        StructField("command", StringType()),
    ]
)
RESULT_SQL = RESULT.simpleString()


_FIELD_TYPES = {
    "DOUBLE": DoubleType(),
    "INT": IntegerType(),
    "BIGINT": LongType(),
    "STRING": StringType(),
}
_LOGGED_MAX = 1024
_logged: "OrderedDict" = (
    OrderedDict()
)  # (function, reason) -> None, least recently logged first
_logged_lock = threading.Lock()


def return_type(fn) -> DataType:
    """The Spark type a row's engine UDF returns: a tile, or for a features output an array of structs (the geometry
    as WKB, then the declared fields), or for a JSON output a string."""
    if fn.gdal.out_kind == "raster":
        return V2_TILE_SCHEMA
    if fn.gdal.out_kind == "json":
        return StringType()
    if fn.gdal.out_kind == "features":
        return ArrayType(
            StructType(
                [StructField("geom_wkb", BinaryType())]
                + [StructField(n, _FIELD_TYPES[t]) for n, t, _ in fn.gdal.out_fields]
            )
        )
    raise ValueError(
        f"{fn.sql_name}: the {fn.gdal.out_kind} output is not built in this release"
    )


def _log_once(sql_name: str, reason: str) -> None:
    """A failed call of a non-raster row is NULL; its reason is logged once per function and reason in the process. The
    reasons kept are the last ``_LOGGED_MAX``: a reason that has been evicted is logged again if it recurs.
    """
    key = (sql_name, reason)
    with _logged_lock:
        if key in _logged:
            _logged.move_to_end(key)
            return
        _logged[key] = None
        while len(_logged) > _LOGGED_MAX:
            _logged.popitem(last=False)
    logging.getLogger("databricks.labs.gbx.engine").warning(
        "%s: NULL, %s", sql_name, reason
    )


def _stamp_srid(fn, res) -> int:
    """The SRID a native session stamps on the geometry of ``res``'s features: the input's integer code, 0 in a ``wkb`` session and
    for an input with no CRS. A CRS with no integer code is refused with a Fix to register with ``geometry="wkb"``.
    """
    if res is None or not _native_out.stamping():
        return 0
    if res.crs_without_code:
        close = getattr(
            res.features, "close", None
        )  # the feature stream holds a scratch file the caller removes
        if close is not None:
            close()
        raise _native_out.NativeOutputError(_native_out.no_srid_text(fn.sql_name))
    return res.srid


def _stamped(rows, srid: int):
    """The feature tuples ``rows`` with their geometry (the first value) as EWKB with ``srid``: what a native session gets
    (``_native_out.stamping``); in ``wkb`` mode a feature's geometry is plain WKB, as it was.
    """
    from databricks.labs.gbx._geom import ewkb_from_wkb

    for row in rows:
        row = tuple(row)
        yield (row[0] if row[0] is None else ewkb_from_wkb(row[0], srid),) + row[1:]


def _value(fn, res: Optional[run.Result], srid: int = 0):
    """A features or JSON result as SQL sees it: a list of structs or GDAL's text, or None for a NULL result or a failed
    call. A positive ``srid`` stamps each feature's geometry (a native session)."""
    if res is None:
        return None
    if res.error is not None:
        _log_once(fn.sql_name, res.error)
        return None
    if fn.gdal.out_kind == "json":
        return res.text
    names = ["geom_wkb"] + [n for n, _, _ in fn.gdal.out_fields]
    rows = _stamped(res.features, srid) if srid else res.features
    return [dict(zip(names, row)) for row in rows]


def metadata(res: run.Result) -> dict:
    """The metadata of an engine tile (``_tile.engine_metadata``), the same on every level."""
    return tile_checks.engine_metadata(res)


def _tile(res: Optional[run.Result], cellid) -> Optional[dict]:
    return tile_checks.engine_tile(res, cellid)


def _setup(grid_dirs: Tuple[str, ...]) -> None:
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env(list(grid_dirs))


_chain_text = (
    _gdal_policy.chain_text
)  # the shared mapping (engine and light tier read one chain)


class _Settled(Exception):
    """A failure of a virtual-tile read that is not a missing file: it leaves the transient retry as it is."""

    def __init__(self, exc: BaseException):
        super().__init__(str(exc))
        self.exc = exc


def _is_missing(exc: BaseException) -> bool:
    """Whether a read failed because the tile's file is not there: a FileNotFoundError or ENOENT anywhere in the
    chain, or GDAL's own "No such file or directory". A refusal of the driver policy (GDAL reports a refused
    driver's connection string as missing) is not a missing file."""
    if run.policy_reason(_chain_text(exc)) is not None:
        return False
    cur, depth = exc, 0
    while cur is not None and depth < 8:
        if isinstance(cur, FileNotFoundError) or (
            isinstance(cur, OSError) and cur.errno == errno.ENOENT
        ):
            return True
        cur, depth = cur.__cause__ or cur.__context__, depth + 1
    return _gdal_policy._MISSING in _chain_text(exc)


def _virtual_raster(
    fn,
    tile,
    read_cap: Optional[int],
    file_ref=None,
    decimate=None,
    sizes_out=None,
    stack=None,
):
    """A virtual tile's window as GeoTIFF bytes, read under the engine's input rules: its file (and a VRT's
    sources) must open with a driver the virtual-tile policy allows, and its decoded window must fit this compute's
    read cap, judged from the header before any pixel is read. A corrupt or refused file is a DataError (an error
    tile). A file that is not there is not data: it is retried as transient (``_retry_transient``, the limits of
    every Volume read; a UC Volume can lag a write) and, still missing, raises ``MissingSourceError`` with a Fix.
    ``file_ref`` is the tile's FILE reference: a read through it is not staged through the path as well.
    ``decimate`` (``_decimation``) reads a plain window at its target size, which an overview serves where the file has
    one; the window's own size is then appended to ``sizes_out``.

    For a row that reads by path (``in_read: "path"``) and a `stack` to hold the file, a tile that is nothing but a whole
    file is not read at all: the result is ``run.PathSource`` of its local file (the FILE reference's, else its path),
    which stays until the stack closes. The read cap does not apply: GDAL reads the file block by block.
    """
    from databricks.labs.gbx.core._retry import _retry_transient
    from databricks.labs.gbx.pyrx.core import open_tile as ot
    from databricks.labs.gbx.zarr import _tiles as zarr_tiles

    vt = ot._to_virtual_tile(tile)
    try:
        with (
            contextlib.nullcontext(stack)
            if stack is not None
            else contextlib.ExitStack()
        ) as held:  # the caller's stack keeps a file GDAL reads by its path until the call ends
            is_zarr = zarr_tiles.is_zarr_tile(
                vt
            )  # a Zarr tile is decoded by GeoBrix, not opened by a GDAL driver
            if not is_zarr:
                # the path GDAL opens, resolved once as every light read resolves it (the remote-path gate, the
                # dbfs:/ and file:/ spellings, /Volumes staging, which retries a Volume file on its own); the
                # policy and the reads below judge that path
                vt = dataclasses.replace(
                    vt,
                    path=ot._resolve_local_or_windowed(
                        vt, file_ref, held, held_ok=file_ref is None
                    ),
                )  # a VRT is then read through the task's held source (``open_tile._held_vrt``)

            def attempt() -> bytes:
                try:
                    if not is_zarr:
                        run.virtual_source(fn.sql_name, vt.path)
                    if (
                        fn.gdal.in_read == "path"
                        and stack is not None
                        and _is_whole_file(vt)
                    ):
                        return run.PathSource(_staged_for_path_read(vt.path, held))
                    return _read_virtual(
                        fn, vt, read_cap, file_ref, decimate, sizes_out
                    )
                except (MemoryError, RecursionError):
                    raise
                except (
                    Exception
                ) as exc:  # noqa: BLE001 - sorted: a missing file is retried, the rest settles
                    if _is_missing(exc):
                        raise FileNotFoundError(str(exc)) from exc
                    raise _Settled(exc) from None

            failure = None
            try:
                return _retry_transient(attempt, path=vt.path)
            except _Settled as settled:
                failure = settled.exc
            raise failure  # the failure itself, for the classification below
    except (MemoryError, RecursionError):
        raise
    except _gdal_policy.RemotePathError as exc:
        raise run.DataError(f"{fn.sql_name}: {exc}") from None
    except (
        Exception
    ) as exc:  # noqa: BLE001 - an unreadable virtual tile is data, as on every light function
        if _is_missing(exc):
            raise run.MissingSourceError(
                f"{fn.sql_name}: the virtual tile's file {vt.path} is missing or unreadable, still after the "
                f"retries for a file a Volume has not caught up with ({exc}). "
                "Fix: check the path exists and is readable from the workers"
            ) from None
        # a source the policy stopped while GDAL read the tile: GDAL's message is in the chain (rasterio's read
        # failure, or the DataError the read raised), so the reason is judged on the whole chain
        text = _chain_text(exc)
        what = run.policy_reason(text)
        if what is not None:
            raise run.DataError(
                f"{fn.sql_name}: the virtual tile reads {what}, which GeoBrix does not open for a virtual tile "
                f"(GDAL: {text})"
            ) from None
        if isinstance(
            exc, run.DataError
        ):  # a refusal the engine already named (the file, the read cap)
            raise
        raise run.DataError(
            f"{fn.sql_name}: the virtual tile could not be read ({exc})"
        ) from None


def _stage_copy(source_path: str, local_path: str):
    """The copy a staged path read makes (``local_temp.copy_source_with_sidecars``: one sequential pass, and the
    sidecars beside it found in the folder's listing, as the cache's signature finds them: the ~50 stats a source a
    lookup by name makes took 44 s for 25 cold Volume tiles on Serverless)."""
    from databricks.labs.gbx.pyrx.core.local_temp import copy_source_with_sidecars

    return copy_source_with_sidecars(source_path, local_path, listed=True)


_path_stage_cache = None
_path_stage_lock = threading.Lock()


def _path_stage():
    """The worker's cache of the Volume files GDAL reads by their path (``local_temp.StageCache``, as the raster reader
    stages its sources): each file is copied once a process and reused by every call that reads it.
    """
    global _path_stage_cache
    with _path_stage_lock:
        if _path_stage_cache is None:
            from databricks.labs.gbx.pyrx.core.local_temp import (
                StageCache,
                retried_raster_source_signature,
            )

            _path_stage_cache = StageCache(
                "gbx_pathstage_",
                lambda src, dst: _stage_copy(src, dst),
                retried_raster_source_signature,
            )
        return _path_stage_cache


def _staged_for_path_read(path: str, stack) -> str:
    """The local file GDAL reads in place of `path`, a whole file the engine reads by its path. A file on a Volume (and
    each Volume source of a VRT) is copied to local disk in one sequential pass first (``_path_stage``), and a VRT is
    rewritten to name the copies; the copies are held until `stack` closes. GDAL reads a striped or tiled file a few
    rows at a time, and each read of a cold Volume file is a round trip: 25 striped DSM tiles took 259 s that way on
    Serverless, and their sequential copy 4 s (the uc-volumes rule: no seeks on a Volume file, sequential I/O). A file
    off a Volume, and one over the staging limit (``file_gbx.stage_max_bytes``), is read where it is.
    """
    from databricks.labs.gbx.ds.file_gbx import _is_fuse_path, stage_max_bytes

    if path.lower().endswith(".vrt"):
        return _staged_vrt(path, stack)
    if not _is_fuse_path(path) or _size(path) > stage_max_bytes():
        return path
    return stack.enter_context(_path_stage().use(path))


def _size(path: str) -> int:
    import os

    try:
        return os.path.getsize(path)
    except OSError:
        return 0


def _staged_vrt(path: str, stack) -> str:
    """`path`, a VRT, rewritten to name local copies of its sources on a Volume (``_staged_for_path_read``), in a folder
    of local disk removed when `stack` closes; `path` itself when none of its sources is on a Volume. A source that is
    itself a VRT is left as it is."""
    import os
    import shutil
    import xml.etree.ElementTree as ET

    from databricks.labs.gbx.ds.file_gbx import _is_fuse_path, stage_max_bytes
    from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir

    try:
        with open(path, "rb") as fh:
            root = ET.fromstring(fh.read())
    except (OSError, ET.ParseError):
        return path  # GDAL opens it and gives its own reason
    folder = os.path.dirname(os.path.abspath(path))
    elements, sources = [], []
    for el in root.iter("SourceFilename"):
        name = (el.text or "").strip()
        if el.get("relativeToVRT") == "1":
            name = os.path.join(folder, name)
        if name and _is_fuse_path(name) and not name.lower().endswith(".vrt"):
            elements.append(el)
            sources.append(name)
    if not sources or sum(_size(s) for s in set(sources)) > stage_max_bytes():
        return path
    cache = _path_stage()
    local = {s: stack.enter_context(cache.use(s)) for s in dict.fromkeys(sources)}
    for el, name in zip(elements, sources):
        el.text = local[name]
        el.set("relativeToVRT", "0")
    out = new_local_temp_dir("gbx_pathvrt_")
    stack.callback(shutil.rmtree, out, True)
    staged = os.path.join(out, os.path.basename(path))
    ET.ElementTree(root).write(staged, encoding="utf-8")
    return staged


def _is_whole_file(vt) -> bool:
    """True when the virtual tile (its path already the local file) is nothing but its whole file: no bytes, clip, target
    CRS, pending instruction or Zarr store, and a window that is absent or the file's own size.
    """
    from databricks.labs.gbx.pyrx.core import open_tile as ot
    from databricks.labs.gbx.zarr import _tiles as zarr_tiles

    if (
        vt.raster is not None
        or vt.clip_polygon is not None
        or vt.crs
        or ot._has_pending(vt.metadata)
        or zarr_tiles.is_zarr_tile(vt)
    ):
        return False
    if vt.window is None:
        return True
    with ot.open_raster(
        vt.path
    ) as src:  # the file itself: a header of the tile would read the window's size
        return tuple(int(v) for v in vt.window) == (0, 0, src.width, src.height)


# resampling words only a warp applies: a decimated read refuses them
_WARP_ONLY_WORDS = frozenset({"max", "min", "med", "q1", "q3", "sum"})


def _decimation(fn, values):
    """``(factor, rasterio resampling)`` when a virtual tile of this row is read at its target size: the row reads a
    factor (``in_read: "factor"``) below 1 and a resampling word that a read applies (not max, min, med, q1 or q3).
    None otherwise; a wrong factor or word is left to the argument check, which raises.
    """
    if values is None or fn.gdal.in_read != "factor":
        return None
    size_arg = next((a for a in fn.gdal.args if a.type == "size_from_factor"), None)
    word_arg = next(
        (a for a in fn.gdal.args if a.arg == "resampling" and a.source), None
    )
    if size_arg is None or word_arg is None:
        return None
    try:
        factor = float(values.get(size_arg.source))
        word = values.get(word_arg.source)
        from databricks.labs.gbx.pyrx.core._util import resampling_enum

        resampling = resampling_enum(str(word))
    except (TypeError, ValueError):
        return None
    if resampling.name in _WARP_ONLY_WORDS:
        return None  # the reproject applies it; a decimated read cannot (rasterio refuses it on a read)
    return (factor, resampling) if 0.0 < factor < 1.0 and word is not None else None


def _decimated_window(fn, src, window, decimate, read_cap):
    """``(GeoTIFF bytes, (width, height))`` of ``window`` of the open file ``src`` read at its target size (an overview
    serves the read where the file has one), with the window's own size. The read cap is judged on the decimated
    size. ``open_tile.NOT_PLAIN`` for a file whose own mask band the plain read would drop.
    """
    from affine import Affine

    from databricks.labs.gbx.ds.file_gbx import materialize_decision
    from databricks.labs.gbx.engine.argv import _ITEMSIZE
    from databricks.labs.gbx.pyrx.core import compression as comp
    from databricks.labs.gbx.pyrx.core import open_tile as ot
    from databricks.labs.gbx.pyrx.core._nodata import has_own_mask

    _refuse_no_band(fn, src.count)
    if has_own_mask(src):
        return ot.NOT_PLAIN
    factor, resampling = decimate
    w, h = int(window.width), int(window.height)
    tw, th = max(1, round(w * factor)), max(1, round(h * factor))
    dtype = str(src.dtypes[0])
    size = tw * th * src.count * _ITEMSIZE.get(_GDAL_TYPE.get(dtype, dtype), 8)
    if materialize_decision(size, "ingest", cap_bytes=read_cap) == "error":
        raise run.DataError(
            f"{fn.sql_name}: the virtual tile is {size // 2**20} MiB decoded at its target size, over this "
            "compute's read cap. Fix: retile it first (gbx_rst_retile) so each tile is smaller"
        )
    data = src.read(window=window, out_shape=(src.count, th, tw), resampling=resampling)
    profile = comp.source_profile(src.profile)
    profile.update(
        driver="GTiff",
        width=tw,
        height=th,
        count=src.count,
        transform=src.window_transform(window) * Affine.scale(w / tw, h / th),
    )
    return comp.write_gtiff(profile, data, alpha_like=src.colorinterp), (w, h)


def _refuse_no_band(fn, count: int) -> None:
    """DataError when a virtual tile's file has no band (a netCDF or HDF container of subdatasets): a virtual tile is
    read into a GeoTIFF of its window, and a container has no window to read."""
    if count == 0:
        raise run.DataError(
            f"{fn.sql_name}: the virtual tile's file has no band to read (a container of subdatasets). "
            "Fix: take one of its subdatasets first (gbx_rst_getsubdataset)"
        )


def _read_virtual(
    fn, vt, read_cap: Optional[int], file_ref=None, decimate=None, sizes_out=None
) -> bytes:
    """The window of a virtual tile whose path is resolved, as GeoTIFF bytes, under this compute's read cap. With
    ``decimate`` a plain window is read at its target size instead (``_decimated_window``).
    """
    from databricks.labs.gbx.ds.file_gbx import materialize_decision
    from databricks.labs.gbx.engine.argv import _ITEMSIZE
    from databricks.labs.gbx.pyrx import functions as prx
    from databricks.labs.gbx.pyrx.core import open_tile as ot

    with run.engine_settings():
        if decimate is not None and sizes_out is not None:
            # vt.path is the local path the FILE reference resolved to (`_virtual_raster`), so a tile that arrives with a
            # FILE reference is still a plain window of a file here
            got = ot.with_plain_window(
                vt,
                None,
                lambda src, window: _decimated_window(
                    fn, src, window, decimate, read_cap
                ),
            )
            if got is not ot.NOT_PLAIN:
                sizes_out.append(got[1])
                return got[0]
        with ot.open_header(vt, file_ref=file_ref) as h:
            _refuse_no_band(fn, h.count)
            dtype = str(h.dtypes[0])
            size = (
                h.width
                * h.height
                * h.count
                * _ITEMSIZE.get(_GDAL_TYPE.get(dtype, dtype), 8)
            )
        if materialize_decision(size, "ingest", cap_bytes=read_cap) == "error":
            raise run.DataError(
                f"{fn.sql_name}: the virtual tile is {size // 2**20} MiB decoded, over this compute's read "
                "cap. Fix: retile it first (gbx_rst_retile) so each tile is smaller"
            )
        with ot._open(vt, file_ref=file_ref) as ds:
            return prx._dataset_to_gtiff_bytes(ds)


# numpy dtype names -> GDAL type names, for the item size of a header's band type
_GDAL_TYPE = {
    "uint8": "Byte",
    "int8": "Int8",
    "uint16": "UInt16",
    "int16": "Int16",
    "uint32": "UInt32",
    "int32": "Int32",
    "uint64": "UInt64",
    "int64": "Int64",
    "float32": "Float32",
    "float64": "Float64",
    "complex64": "CFloat32",
    "complex128": "CFloat64",
}


def _inputs(
    fn,
    first,
    read_cap: Optional[int] = None,
    file_refs=None,
    sizes_out=None,
    values=None,
    stack=None,
):
    """(rasters, passthrough, cellid): the rasters to run on, or (None, what to return as it is, None) for a
    NULL, empty or error input (an error tile comes out unchanged; NULL and an empty tile give NULL). A virtual
    tile is read by ``_virtual_raster`` (DataError when it is refused or unreadable). ``file_refs`` is one FILE
    reference, or for an array input a list with one per tile. For a row that reads a virtual tile at its target
    size (``in_read: "factor"``, with the call's ``values``), ``sizes_out`` is filled with one ``(width, height)`` or
    None per raster: the window's own size where it was read decimated. `read_cap` judges a virtual tile's window where
    the registration carried no read cap; a carried one wins (``budget.carried_or``), so a window is judged by the
    cap a tile's bytes are (on standard access mode the driver's connect-aware `read_cap` is Serverless's).
    """
    from databricks.labs.gbx.pyrx.core.budget import carried_or

    read_cap = carried_or(read_cap)
    tiles = [first] if fn.gdal.inputs[0][1] == "raster" else list(first or ())
    if first is None or not tiles:
        return None, None, None
    for t in tiles:
        err = tile_checks.error_tile_of(t)
        if err is not None:
            return None, err, None
        if t is None or tile_checks.is_empty(t):
            return None, None, None
    rasters = []
    decimate = _decimation(fn, values)
    for i, t in enumerate(tiles):
        d = t.asDict() if hasattr(t, "asDict") else dict(t)
        raw = d.get("raster")
        ref = file_refs[i] if isinstance(file_refs, (list, tuple)) else file_refs
        if raw is not None:
            rasters.append(bytes(raw))
            if sizes_out is not None:
                sizes_out.append(None)
            continue
        box: list = []
        rasters.append(_virtual_raster(fn, t, read_cap, ref, decimate, box, stack))
        if sizes_out is not None:
            sizes_out.append(box[0] if box else None)
    return rasters, None, tile_checks.cellid(tiles[0])


def _function(sql_name: str, fn_ref: Optional[str]):
    """The manifest row `sql_name`, or the Function object `fn_ref` ('module:attr') names (a spec that is not a
    SQL function, such as the bench's floor). A UDF captures only these names: a worker looks the row up itself.
    """
    return (
        manifest.resolve_ref(fn_ref) if fn_ref else manifest.load().functions[sql_name]
    )


def _section(section_ref: Optional[str]):
    """The allowlist the engine checks against: the manifest's `gdal` section, or the one `section_ref` names (the
    bench's, which adds its floor's algorithm)."""
    return manifest.resolve_ref(section_ref) if section_ref else None


def c0(
    sql_name: str,
    grid_dirs: Tuple[str, ...] = (),
    fn_ref: Optional[str] = None,
    read_cap: Optional[int] = None,
    section_ref: Optional[str] = None,
    file_ref: bool = False,
):
    """The row-wise engine UDF of `sql_name`: (tile or tiles, the other arguments...) -> tile. Registered on its
    own (no SQL wrapper), it is called with the arguments the caller wrote: the rest take the manifest's
    defaults. `read_cap` is the decoded size a virtual tile may have here (the driver's connect-aware cap,
    ``ds.file_gbx.report_detected_cap``); a worker cannot measure it itself. With `file_ref` the UDF takes
    ``(first, file_ref, <every other param>)``: the FILE reference of the tile (an array of them, one per tile,
    for a `rasters` input), so a FILE-backed virtual tile is read through it."""
    fn = _function(sql_name, fn_ref)
    names = [p.name for p in fn.params[1:]]
    defaults = [sql_default(p.default) for p in fn.params[1:]]
    raster_out = fn.gdal.out_kind == "raster"

    def _c0(first, *args):
        _setup(grid_dirs)
        refs = None
        if file_ref:
            refs, args = args[0], args[1:]
        values = dict(zip(names, list(args) + defaults[len(args) :]))
        sizes: list = []
        with (
            contextlib.ExitStack() as stack
        ):  # holds the file of a tile GDAL reads by its path, until the call ends
            try:
                rasters, passthrough, cellid = _inputs(
                    fn, first, read_cap, refs, sizes, values, stack
                )
            except run.DataError as exc:
                if not raster_out:
                    _log_once(fn.sql_name, str(exc))
                    return None
                return _tile(run.Result(None, str(exc), None), _cellid_of(fn, first))
            if rasters is None:
                return passthrough if raster_out else None
            res = run.run(fn, rasters, values, _section(section_ref), src_sizes=sizes)
            if raster_out:
                return _tile(res, cellid)
            return _value(fn, res, _stamp_srid(fn, res))

    return _session_udf(fn, _c0, return_type(fn))


def udtf(
    sql_name: str,
    grid_dirs: Tuple[str, ...] = (),
    read_cap: Optional[int] = None,
    arrow: bool = False,
):
    """The engine's table function for a generator row whose output is features: one output row per feature, the
    geometry as WKB then the declared fields, in layer order. A Python UDTF over the whole tile and the other
    arguments; it takes virtual tiles (read as c0 reads them) and materialized ones. A NULL, empty, error or unreadable
    tile, a NULL result and a call GDAL fails (the reason is logged once per function and reason) give no rows; a
    parameter mistake raises, and so does a virtual tile whose file is missing, after the retries. With ``arrow`` it is
    registered as an Arrow-optimized UDTF (the same class and schema).

    A table function cannot sit behind a SQL wrapper, so it has no FILE form: a virtual tile is read through its path.
    The features come from a file GDAL wrote on the worker's local disk, read back one row at a time: only what GDAL itself holds
    stays in memory, a few bytes for each region.

    The result is never silently partial. Before the first row the file is opened and its feature count read; a file that
    fails that check gives no rows and logs its reason once. A read that fails after that, or a file that ends short of its
    count, raises (naming the function and the features read) so that the Spark task fails and is retried; the file is
    removed either way. Any other error propagates as it is.
    """
    fn = _function(sql_name, None)
    if fn.kind != "generator" or fn.gdal is None or fn.gdal.out_kind != "features":
        raise ValueError(
            f"{sql_name}: a table function runs a generator row with a features output"
        )
    names = [p.name for p in fn.params[1:]]
    defaults = [sql_default(p.default) for p in fn.params[1:]]
    row_type = return_type(fn).elementType
    tile_name = fn.params[0].name

    class _EngineUDTF:
        def eval(self, first=None, *args, **named):
            _setup(grid_dirs)
            if tile_name in named:  # `tile => t`: the first parameter by its name
                first = named.pop(tile_name)
            values = dict(zip(names, list(args) + defaults[len(args) :]))
            for key, val in named.items():  # `band => 2`
                if key not in names:
                    raise TypeError(f"{sql_name}: unknown argument '{key}'")
                values[key] = val
            for key in names:  # an argument left out takes its default
                if key not in values:
                    values[key] = defaults[names.index(key)]
            try:
                rasters, _passthrough, _cellid = _inputs(
                    fn, first, read_cap, None, None, values
                )
            except run.DataError as exc:
                _log_once(fn.sql_name, str(exc))
                return
            if rasters is None:
                return
            res = run.run(fn, rasters, values)
            if res is None:
                return
            if res.error is not None:
                _log_once(fn.sql_name, res.error)
                return
            stream = res.features
            srid = _stamp_srid(fn, res)
            try:
                yield from (_stamped(stream, srid) if srid else stream)
            except run.DataError as exc:
                if getattr(stream, "expected", None) is None:
                    # the output file failed its check before any row: the tile gives no rows, as an unreadable tile does
                    _log_once(fn.sql_name, str(exc))
                    return
                # rows are out: a result is never silently partial, so the task fails and Spark retries it
                raise RuntimeError(
                    f"{fn.sql_name}: the read of its local output failed after "
                    f"{stream.read} of {stream.expected} features ({exc}); the task is retried"
                ) from exc
            finally:
                close = getattr(res.features, "close", None)
                if close is not None:  # a streamed output removes its file
                    close()

    params = [
        inspect.Parameter("self", inspect.Parameter.POSITIONAL_OR_KEYWORD),
        inspect.Parameter(fn.params[0].name, inspect.Parameter.POSITIONAL_OR_KEYWORD),
    ] + [
        inspect.Parameter(n, inspect.Parameter.POSITIONAL_OR_KEYWORD, default=None)
        for n in names
    ]
    _EngineUDTF.eval.__signature__ = inspect.Signature(params)
    _EngineUDTF.__name__ = _EngineUDTF.__qualname__ = f"_{sql_name}_engine"
    return F.udtf(_EngineUDTF, returnType=row_type, useArrow=arrow)


def forced_c0(
    sql_name: str,
    grid_dirs: Tuple[str, ...] = (),
    read_cap: Optional[int] = None,
):
    """The Python API's force-output form of an engine row: the engine's result, shaped by the light tier's
    force-output keywords, so every engine row keeps them. The UDF takes ``(first, <every other param>,
    virtualize_dir, virtualize_prefix, materialize)`` and returns a tile."""
    fn = _function(sql_name, None)
    names = [p.name for p in fn.params[1:]]
    defaults = [sql_default(p.default) for p in fn.params[1:]]

    def _forced(first, *rest):
        _setup(grid_dirs)
        args, (vdir, vprefix, mat) = rest[:-3], rest[-3:]
        values = dict(zip(names, list(args) + defaults[len(args) :]))
        sizes: list = []
        with contextlib.ExitStack() as stack:
            try:
                rasters, passthrough, cellid = _inputs(
                    fn, first, read_cap, None, sizes, values, stack
                )
            except run.DataError as exc:
                return _tile(run.Result(None, str(exc), None), _cellid_of(fn, first))
            if rasters is None:
                return passthrough
            res = run.run(fn, rasters, values, src_sizes=sizes)
            if res is not None and res.raster is not None:
                from databricks.labs.gbx.pyrx import functions as prx

                return prx._shaped_result_row(res.raster, cellid, vdir, vprefix, mat)
            return _tile(res, cellid)

    return _session_udf(fn, _forced, V2_TILE_SCHEMA)


def _session_udf(fn, body, returns):
    """*body* as a row UDF whose transport the session chooses (``_transport.SessionTileUdf``): Arrow batches on
    Spark 4.1+, pickles on Spark 4.0, which hands an Arrow UDF a BIGINT cell id as a float when a NULL rides in the
    batch. The first argument is the tile, or for a ``rasters`` input the array of tiles.
    """
    from databricks.labs.gbx._transport import SessionTileUdf

    many = fn.gdal.inputs[0][1] != "raster"
    return SessionTileUdf(
        body,
        returns,
        tiles=() if many else (0,),
        tile_arrays=(0,) if many else (),
    )


def _cellid_of(fn, first) -> int:
    """The cell id of the (first) input tile, for an error tile."""
    t = (
        first
        if fn.gdal.inputs[0][1] == "raster"
        else (list(first)[0] if first else None)
    )
    return tile_checks.cellid(t) if t is not None else 0


def _batch(fn, names, rasters, args, section=None):
    """The engine over a batch. A NULL input is a NULL result: Spark runs a UDF it lifted out of the wrapper's
    CASE on every row, with NULL for the rows another branch serves."""
    out = {"raster": [], "error": [], "command": []}
    for i, r in enumerate(rasters):
        res = None
        if r is not None:
            tiles = [r] if fn.gdal.inputs[0][1] == "raster" else list(r)
            values = {n: a[i] for n, a in zip(names, args)}
            res = run.run(fn, [bytes(t) for t in tiles], values, section)
        out["raster"].append(None if res is None else res.raster)
        out["error"].append(None if res is None else res.error)
        out["command"].append(None if res is None else res.command)
    return out


def c1(
    sql_name: str,
    grid_dirs: Tuple[str, ...] = (),
    fn_ref: Optional[str] = None,
    section_ref: Optional[str] = None,
):
    """The batch engine UDF of `sql_name`: (raster bytes or an array of them, the other arguments...) ->
    struct<raster, error, command>; all three NULL for a NULL result. PySpark 4.1+ `arrow_udf` where present
    (no pandas hop), else `pandas_udf`. The caller sends only materialized rasters (the wrapper's CASE).
    """
    fn = _function(sql_name, fn_ref)
    if fn.gdal.out_kind != "raster":
        raise ValueError(
            f"{sql_name}: a {fn.gdal.out_kind} output has no batch form; use c0"
        )
    names = [p.name for p in fn.params[1:]]
    arrow_udf = getattr(F, "arrow_udf", None)
    if arrow_udf is not None:
        import pyarrow as pa

        def _c1_arrow(rasters, *args):
            _setup(grid_dirs)
            cols = _batch(
                fn,
                names,
                rasters.to_pylist(),
                [a.to_pylist() for a in args],
                _section(section_ref),
            )
            return pa.StructArray.from_arrays(
                [
                    pa.array(cols["raster"], pa.binary()),
                    pa.array(cols["error"], pa.string()),
                    pa.array(cols["command"], pa.string()),
                ],
                names=["raster", "error", "command"],
            )

        return arrow_udf(RESULT)(_c1_arrow)

    def _c1(rasters: pd.Series, *args: pd.Series) -> pd.DataFrame:
        _setup(grid_dirs)
        vals = [
            [None if pd.isna(v) else v for v in a] if a.dtype.kind == "f" else list(a)
            for a in args
        ]
        return pd.DataFrame(
            _batch(fn, names, list(rasters), vals, _section(section_ref))
        )

    return F.pandas_udf(_c1, RESULT)
