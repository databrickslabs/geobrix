"""pyrx implementation: the light kernels and UDFs behind ``databricks.labs.gbx.rasterx``.

The API is ``databricks.labs.gbx.rasterx.functions`` (SQL functions) and ``databricks.labs.gbx.rasterx.helpers``
(the Python-only DataFrame functions). A public name that used to be defined here raises with a ``Fix:`` that
names its new module (see ``__getattr__`` at the end of this file).
"""

# Before the pyspark imports: one clear error when PySpark is missing.
from databricks.labs.gbx import _pyspark  # noqa: F401

# isort: split

import contextlib
import dataclasses
import functools
import itertools
import json
import os
import threading
import warnings
from typing import Optional

import pandas as pd
from pyspark.sql import Column
from pyspark.sql import functions as f
from pyspark.sql.functions import pandas_udf
from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
)

from databricks.labs.gbx import _gdal_policy, _native_out
from databricks.labs.gbx._arrow_default import udf, udtf
from databricks.labs.gbx._gdal_policy import (
    DriverPolicyError,
    carrying_call,
    data_path,
    driver_switch,
    open_bytes,
    open_data,
)
from databricks.labs.gbx._transport import (  # noqa: F401  (re-exported)
    _ARRAY_FIX,
    _SCALAR_FIX,
    SessionTileUdf,
)
from databricks.labs.gbx._transport import SessionTileUdtf as _SessionTileUdtf
from databricks.labs.gbx._transport import (  # noqa: F401  (re-exported)
    _exact_member,
    _LossyCellId,
)
from databricks.labs.gbx._transport import tile_udf as _tile_udf
from databricks.labs.gbx._transport import tile_udtf as _tile_udtf
from databricks.labs.gbx.engine._tile import cellid as _tile_cellid  # noqa: F401
from databricks.labs.gbx.engine._tile import (  # noqa: F401
    error_tile_of as _error_tile_of,
)
from databricks.labs.gbx.engine._tile import is_empty as _tile_is_empty  # noqa: F401
from databricks.labs.gbx.pyrx import _serde
from databricks.labs.gbx.pyrx._udf import ColLike, _col, _crs_col
from databricks.labs.gbx.pyrx.core import _nodata, accessors
from databricks.labs.gbx.pyrx.core import agg as agg_core
from databricks.labs.gbx.pyrx.core import analysis as analysis_core
from databricks.labs.gbx.pyrx.core import arrays as arrays_core
from databricks.labs.gbx.pyrx.core import binning
from databricks.labs.gbx.pyrx.core import budget as budget_mod
from databricks.labs.gbx.pyrx.core import cellraster as cellraster_core
from databricks.labs.gbx.pyrx.core import chm as chm_core
from databricks.labs.gbx.pyrx.core import coords
from databricks.labs.gbx.pyrx.core import derivedband as derivedband_core
from databricks.labs.gbx.pyrx.core import edit, features, focal, gridagg, h3fit
from databricks.labs.gbx.pyrx.core import land_cover as land_cover_core
from databricks.labs.gbx.pyrx.core import open_tile as ot
from databricks.labs.gbx.pyrx.core import ops as ops_core
from databricks.labs.gbx.pyrx.core import stretch, terrain
from databricks.labs.gbx.pyrx.core import tessellate as tessellate_core
from databricks.labs.gbx.pyrx.core import tiling
from databricks.labs.gbx.pyrx.core import tin as tin_core
from databricks.labs.gbx.pyrx.core import warp, xyz
from databricks.labs.gbx.pyrx.core._util import check_grid as _check_grid
from databricks.labs.gbx.pyrx.core.budget import WindowOverReadCap
from databricks.labs.gbx.pyrx.core.compression import (
    internal_mask_env,
    match_alpha,
    source_profile,
    write_gtiff,
)
from databricks.labs.gbx.pyrx.core.virtual_tile import (
    BAND_METADATA_KEY,
    V2_TILE_SCHEMA,
    VirtualTile,
)

# --- Virtual-aware tile helpers (the empty / cell id / error checks come from engine/_tile.py, so a worker that
# only runs the engine need not import this module) ---------------------------------------------
# These let a UDF body consume a v1 tile struct, a v2 tile struct, a virtual
# (bytes-free) tile, or raw bytes uniformly, and shape a tile-returning result
# via the shared ``open_tile.shape_output`` force-output helper. The operation
# math is never touched — only how the input dataset is opened and how the
# result is shaped.


class _UnreadableTile(Exception):
    """A tile an op cannot process: it cannot be opened (corrupt bytes, a driver the policy refuses, decoded over
    the read cap), or it has no CRS to reproject from, or the target names no CRS.

    Carries the reason. :func:`_tile_op` turns it into the tile's error tile; an error in the op's own
    arguments is not one, and fails the call naming the value.
    """


def _is_gdal_io_error(exc) -> bool:
    """True for the error rasterio raises when GDAL cannot open or read a dataset (an ``OSError`` subclass)."""
    from rasterio.errors import RasterioIOError

    return isinstance(exc, RasterioIOError)


@contextlib.contextmanager
def _open_op(tile, file_ref=None, source=False, header=False):
    """:func:`ot._open` for a tile op: opening the tile fails as :class:`_UnreadableTile`, the op's own errors pass.
    ``source`` opens the tile's file whole, as GDAL does (:func:`ot.open_source`), for an op on a container.
    ``header`` opens it for its header only (:func:`ot.open_header`: CRS, size, transform; no window is read and the
    read cap's decoded-size gate does not apply), for a tile an op reads no pixel of.

    A file that cannot be reached is not an unreadable tile: an ``OSError`` that is not GDAL's (a
    ``FileNotFoundError`` from a UC Volume that has not caught up, once the staging retries are spent) fails
    the task so that Spark retries it, instead of becoming an error tile that stays.
    """
    with contextlib.ExitStack() as stack:
        try:
            if source:
                opened = ot.open_source(tile)
            elif header:
                opened = ot.open_header(tile, file_ref=file_ref)
            else:
                opened = ot._open(tile, file_ref=file_ref)
            ds = stack.enter_context(opened)
        except (MemoryError, RecursionError):
            raise
        except OSError as exc:
            if not _is_gdal_io_error(exc):
                raise
            raise _UnreadableTile(str(exc)) from exc
        except (
            Exception
        ) as exc:  # noqa: BLE001 - what GDAL or the policy says is the tile's reason
            raise _UnreadableTile(str(exc)) from exc
        yield ds


def _over_cap(exc, fn):
    """The error to raise for an :class:`_UnreadableTile` that is a tile decoded over the read cap, else None.

    A tile too big to decode is neither damaged nor outside the raster, so a function that renders web tiles must not
    take it for an empty one: a pyramid would give no rows and a single tile a transparent image, and the caller would
    see a blank map instead of the reason. The refusal is the one every level gives (the reason and its Fix), with the
    way to render a raster that big: cut it into windows first.
    """
    cause = exc.__cause__
    if isinstance(cause, WindowOverReadCap):
        return WindowOverReadCap(
            f"{fn}: {cause}, or read a window of the file with "
            "gbx_rst_fromfile(path, 'GTiff', geom, clip_crs) and render each window"
        )
    return None


def _tile_op(*required, check=None, tiles=()):
    """Decorator for a tile-returning UDF body ``(tile, ..., <named parameters>)``.

    The checks run in this order. NULL in is NULL out: a NULL ``tile`` or a NULL argument named in ``required``
    gives NULL. A tile with neither bytes nor a path goes out as itself when it is an error tile (so the upstream
    reason survives) and is NULL otherwise. ``check``, when given, is then called with every argument by name and
    raises a ``ValueError`` that names a wrong one: that fails the call, also for a tile that cannot be opened.
    A tile the body cannot open is its error tile, with the reason (:class:`_UnreadableTile`).

    ``tiles`` names the other tile parameters of a function that takes more than one (``rst_align_to``'s
    reference): a NULL one is NULL, and an empty one goes out as the first error tile among them, as the first does.
    """

    def wrap(func):
        import inspect

        sig = list(inspect.signature(func).parameters.values())
        names = [p.name for p in sig]
        at = [names.index(n) for n in required]
        tile_at = [0] + [names.index(n) for n in tiles]

        @functools.wraps(func)
        def run(*args):
            # a SQL call that leaves optional arguments out binds fewer: each takes its own default here
            if len(args) < len(sig) and all(
                p.default is not p.empty for p in sig[len(args) :]
            ):
                args = args + tuple(p.default for p in sig[len(args) :])
            tile = args[0]
            if tile is None or any(args[i] is None for i in at + tile_at):
                return None
            empties = [
                _empty_tile_out(args[i]) for i in tile_at if _tile_is_empty(args[i])
            ]
            if (
                empties
            ):  # one per empty tile: an error tile out as itself, NULL for any other
                return next((e for e in empties if e is not None), None)
            if check is not None:
                check(**dict(zip(names, args)))
            try:
                return func(*args)
            except _UnreadableTile as exc:
                return _serde.build_error_tile(str(exc), _tile_cellid(tile))
            except OSError as exc:
                if not _is_gdal_io_error(
                    exc
                ):  # not GDAL's: the file is unreachable, fail the task
                    raise
                # GDAL failing to read the pixels of a tile that opened (truncated, corrupt)
                return _serde.build_error_tile(str(exc), _tile_cellid(tile))

        return run

    return wrap


def _dataset_to_gtiff_bytes(ds) -> bytes:
    """Encode an open rasterio dataset to standalone GTiff bytes (full extent).

    Used by multi-input ops (``rst_merge``) that consume their inputs through
    the ``_open_all`` front-door but need raster bytes for the core reducer.
    """
    from rasterio.io import MemoryFile

    data = ds.read()
    profile = source_profile(ds.profile, unless_jpeg=True)
    profile.update(driver="GTiff")
    # The source's own mask band (not an alpha band) is part of the raster: carry it.
    mask = ds.read_masks(1) if _nodata.has_own_mask(ds) else None
    with internal_mask_env(mask), MemoryFile() as mf:
        with mf.open(**profile) as dst:
            match_alpha(dst, ds.colorinterp)
            dst.write(data)
            if mask is not None:
                dst.write_mask(mask)
        return mf.read()


def _force_output_requested(virtualize_dir, virtualize_prefix, materialize) -> bool:
    """True when any force-output param was supplied (dispatch to the v2 UDF)."""
    return (
        virtualize_dir is not None
        or virtualize_prefix is not None
        or materialize is not None
    )


def _validate_force_output(virtualize_dir, materialize) -> None:
    """Eager Python-side guard for the mutually-exclusive force-output combo."""
    if virtualize_dir is not None and materialize:
        raise ValueError("virtualize_dir and materialize=True are mutually exclusive")


def _force_output_lits(virtualize_dir, virtualize_prefix, materialize):
    """The 3 trailing force-output literal Columns for a v2 UDF invocation."""
    return (
        f.lit(virtualize_dir),
        f.lit(virtualize_prefix),
        f.lit(materialize),
    )


def _shaped_result_row(
    new_bytes, cellid, virtualize_dir, virtualize_prefix, materialize
):
    """Wrap produced bytes as a VirtualTile, apply shape_output, return its Row.

    Runs on the worker inside a force-output (v2) UDF. ``virtualize_dir`` writes
    the bytes to a durable path (FUSE-safe) and returns a light virtual row;
    ``materialize=True`` keeps the bytes; neither returns the natural (bytes)
    shape. Returns a dict matching ``V2_TILE_SCHEMA``.
    """
    if new_bytes is None:
        return None
    # Fresh VirtualTile with empty metadata — no source metadata copied, so the
    # produced tile carries no pending_* keys (they were consumed into the bytes).
    vt = VirtualTile(cellid=int(cellid), raster=bytes(new_bytes))
    shaped = ot.shape_output(
        vt,
        virtualize_dir=virtualize_dir,
        virtualize_prefix=virtualize_prefix,
        materialize=materialize,
    )
    return shaped.to_row()


# --- Virtual-aware accessor UDF factories -----------------------------------
# Accessors take the FULL tile struct (not just the raster subfield) so a
# virtual tile's ``path`` is reachable. HEADER-ONLY accessors answer from the
# file header via ``open_header`` (no pixel read; window-correct for windowed
# virtual tiles); PIXEL accessors materialise the window via ``_open``. The
# core accessor math is never touched.
def _header_accessor_udf(core_fn, return_type):
    """Struct-accepting header-only accessor UDF (open_header, no pixel read)."""
    from databricks.labs.gbx.core import proj_grids
    from databricks.labs.gbx.pyrx import _env

    _grid_dirs = tuple(proj_grids.get_registered_dirs())  # captured at build → pickled

    @_tile_udf(returns=return_type)
    def _udf(tile):
        if _tile_is_empty(tile):
            return None
        try:
            _env.configure_gdal_env(extra_proj_dirs=_grid_dirs)
            with ot.open_header(tile) as ds:
                return core_fn(ds)
        except _native_out.NativeOutputError:
            raise  # a native session's refusal (a CRS with no integer SRID) is a Fix for the user, never NULL
        except Exception:  # noqa: BLE001
            return None

    return _udf


def _pixel_accessor_udf(core_fn, return_type, on_empty=None):
    """Struct-accepting pixel accessor UDF (_open, materialises the window). `on_empty` is the answer for an error tile (neither
    bytes nor a path, its reason in the metadata); a NULL tile, and any other tile with nothing in it, is NULL.
    """
    from databricks.labs.gbx.core import proj_grids
    from databricks.labs.gbx.pyrx import _env

    _grid_dirs = tuple(proj_grids.get_registered_dirs())  # captured at build → pickled

    @_tile_udf(returns=return_type)
    def _udf(tile):
        if _tile_is_empty(tile):
            return on_empty if _error_tile_of(tile) is not None else None
        try:
            _env.configure_gdal_env(extra_proj_dirs=_grid_dirs)
            with ot._open(tile) as ds:
                return core_fn(ds)
        except Exception:  # noqa: BLE001
            return None

    return _udf


# --- FILE-aware 2-arg UDF factories ------------------
# These produce UDFs with signature (tile: Struct, file_ref: FileRef|null).
# The SQL registry keeps pointing at the single-arg ``_u_*`` UDFs (fallback path,
# no FILE acceleration for SQL); only the public Python Column bindings use ``_uf_*``.
def _header_accessor_udf_file(core_fn, return_type):
    """Struct + FileRef accepting header-only accessor UDF (2-arg).

    Signature: (tile: Struct, file_ref: FileRef|null) → return_type
    Calls open_header(tile, file_ref=file_ref) internally.  When file_ref is
    None the open_header front-door falls back to the plain-path read path.
    """
    from databricks.labs.gbx.core import proj_grids
    from databricks.labs.gbx.pyrx import _env

    _grid_dirs = tuple(proj_grids.get_registered_dirs())  # captured at build → pickled

    @_tile_udf(returns=return_type)
    def _udf(tile, file_ref):
        if _tile_is_empty(tile):
            return None
        try:
            _env.configure_gdal_env(extra_proj_dirs=_grid_dirs)
            with ot.open_header(tile, file_ref=file_ref) as ds:
                return core_fn(ds)
        except _native_out.NativeOutputError:
            raise  # a native session's refusal (a CRS with no integer SRID) is a Fix for the user, never NULL
        except Exception:  # noqa: BLE001
            return None

    return _udf


def _pixel_accessor_udf_file(core_fn, return_type, on_empty=None):
    """Struct + FileRef accepting pixel accessor UDF (2-arg). `on_empty` is as for `_pixel_accessor_udf`.

    Signature: (tile: Struct, file_ref: FileRef|null) → return_type
    Calls _open(tile, file_ref=file_ref) internally.  When file_ref is None
    the _open front-door falls back to the plain-path read path.
    """
    from databricks.labs.gbx.core import proj_grids
    from databricks.labs.gbx.pyrx import _env

    _grid_dirs = tuple(proj_grids.get_registered_dirs())  # captured at build → pickled

    @_tile_udf(returns=return_type)
    def _udf(tile, file_ref):
        if _tile_is_empty(tile):
            return on_empty if _error_tile_of(tile) is not None else None
        try:
            _env.configure_gdal_env(extra_proj_dirs=_grid_dirs)
            with ot._open(tile, file_ref=file_ref) as ds:
                return core_fn(ds)
        except Exception:  # noqa: BLE001
            return None

    return _udf


# --- Module-level UDF singletons (built once at import) ---------------------
# Header-only accessors (open_header — answer from the header, no pixel read;
# a virtual tile is resolved from its ``path``).
_u_height = _header_accessor_udf(accessors.height, IntegerType())
_u_numbands = _header_accessor_udf(accessors.numbands, IntegerType())
_u_srid = _header_accessor_udf(accessors.srid, IntegerType())
_u_crs = _header_accessor_udf(accessors.crs, StringType())
_u_pixelwidth = _header_accessor_udf(accessors.pixelwidth, DoubleType())
_u_pixelheight = _header_accessor_udf(accessors.pixelheight, DoubleType())
_u_upperleftx = _header_accessor_udf(accessors.upperleftx, DoubleType())
_u_upperlefty = _header_accessor_udf(accessors.upperlefty, DoubleType())
_u_boundingbox = _header_accessor_udf(accessors.boundingbox, BinaryType())
_u_scalex = _header_accessor_udf(accessors.scalex, DoubleType())
_u_scaley = _header_accessor_udf(accessors.scaley, DoubleType())
_u_type = _header_accessor_udf(accessors.type, ArrayType(StringType()))
_u_getnodata = _header_accessor_udf(accessors.getnodata, ArrayType(DoubleType()))
# Pixel accessors (_open — materialise the window).
_u_isempty = _pixel_accessor_udf(accessors.isempty, BooleanType(), on_empty=True)


# metadata: HEADER-ONLY accessor. Struct-accepting (so a virtual tile's ``path``
# is reachable) and MapType-returning (plain @f.udf; pandas_udf rejects MapType
# on some Arrow builds).
@_tile_udf(returns=MapType(StringType(), StringType()))
def _metadata_udf(tile):
    if _tile_is_empty(tile):
        return None
    try:
        from databricks.labs.gbx.pyrx import _env

        _env.configure_gdal_env()
        with ot.open_header(tile) as ds:
            return accessors.metadata(ds)
    except Exception:  # noqa: BLE001
        return None


# --- FILE-aware 2-arg UDF singletons ----------------
# Used by the public Python Column bindings; SQL registry still uses ``_u_*``.
# Header-only (open_header — no pixel read):
_uf_height = _header_accessor_udf_file(accessors.height, IntegerType())
_uf_numbands = _header_accessor_udf_file(accessors.numbands, IntegerType())
_uf_srid = _header_accessor_udf_file(accessors.srid, IntegerType())
_uf_crs = _header_accessor_udf_file(accessors.crs, StringType())
_uf_width = _header_accessor_udf_file(accessors.width, IntegerType())
_uf_boundingbox = _header_accessor_udf_file(accessors.boundingbox, BinaryType())
# Pixel-reading (_open — materialises the window):
_uf_isempty = _pixel_accessor_udf_file(accessors.isempty, BooleanType(), on_empty=True)

# The mergeable state of each band (count, sum, m2, min, max): one pass, the whole band as the group of the grid partial.
_STATS_PARTIAL_SCHEMA = ArrayType(
    StructType(
        [
            StructField("band", IntegerType(), True),
            StructField("count", DoubleType(), True),
            StructField("sum", DoubleType(), True),
            StructField("m2", DoubleType(), True),
            StructField("min", DoubleType(), True),
            StructField("max", DoubleType(), True),
        ]
    )
)
# Group 1 pixel accessors — FILE-aware 2-arg singletons.
_uf_avg = _pixel_accessor_udf_file(accessors.avg, ArrayType(DoubleType()))
_uf_min = _pixel_accessor_udf_file(accessors.minimum, ArrayType(DoubleType()))
_uf_max = _pixel_accessor_udf_file(accessors.maximum, ArrayType(DoubleType()))
_uf_median = _pixel_accessor_udf_file(accessors.median, ArrayType(DoubleType()))
_uf_stats_partial = _pixel_accessor_udf_file(
    accessors.stats_partial, _STATS_PARTIAL_SCHEMA
)
_uf_pixelcount = _pixel_accessor_udf_file(accessors.pixelcount, ArrayType(LongType()))

# Group 1 header accessors — FILE-aware 2-arg singletons.
_uf_type = _header_accessor_udf_file(accessors.type, ArrayType(StringType()))
_uf_getnodata = _header_accessor_udf_file(accessors.getnodata, ArrayType(DoubleType()))


# metadata: HEADER-ONLY, MapType return (plain @f.udf; pandas_udf rejects
# MapType on some Arrow builds).  2-arg FILE-aware variant for Python bindings.
@_tile_udf(returns=MapType(StringType(), StringType()))
def _uf_metadata_udf(tile, file_ref):
    if _tile_is_empty(tile):
        return None
    try:
        from databricks.labs.gbx.pyrx import _env

        _env.configure_gdal_env()
        with ot.open_header(tile, file_ref=file_ref) as ds:
            return accessors.metadata(ds)
    except Exception:  # noqa: BLE001
        return None


# histogram: PIXEL accessor, MapType return.  2-arg FILE-aware variant.
@_tile_udf(returns=MapType(StringType(), ArrayType(LongType())))
def _uf_histogram_udf(tile, file_ref, n_buckets, min_val, max_val, include_nodata):
    accessors.check_n_buckets(n_buckets)
    if _tile_is_empty(tile):
        return None
    try:
        from databricks.labs.gbx.pyrx import _env

        _env.configure_gdal_env()
        nb = 256 if n_buckets is None else int(n_buckets)
        lo = None if min_val is None else float(min_val)
        hi = None if max_val is None else float(max_val)
        inc = bool(include_nodata) if include_nodata is not None else False
        with ot._open(tile, file_ref=file_ref) as ds:
            return accessors.histogram(ds, nb, lo, hi, inc)
    except Exception:  # noqa: BLE001
        return None


# Coordinate transforms are HEADER-ONLY (ds.xy / ds.index — no pixel read), so
# build them like the other header accessors: struct-accepting (a virtual tile's
# ``path`` is reachable) + open_header. The pre-sweep tile_scalar_udf2 builders
# took only the raster subfield, which is None for a virtual tile -> silent NULL.
def _header_accessor_udf2(core_fn, return_type):
    """Struct-accepting header-only 2-arg accessor UDF (open_header, no pixel read)."""

    @_tile_udf(returns=return_type)
    def _udf(tile, a, b):
        if _tile_is_empty(tile):
            return None
        try:
            from databricks.labs.gbx.pyrx import _env

            _env.configure_gdal_env()
            with ot.open_header(tile) as ds:
                return core_fn(ds, a, b)
        except Exception:  # noqa: BLE001
            return None

    return _udf


def _header_accessor_udf3_file(core_fn, return_type):
    """Struct + FileRef + 2 scalar args header-only accessor UDF (4 args total)."""

    @_tile_udf(returns=return_type)
    def _udf(tile, file_ref, a, b):
        if _tile_is_empty(tile):
            return None
        try:
            from databricks.labs.gbx.pyrx import _env

            _env.configure_gdal_env()
            with ot.open_header(tile, file_ref=file_ref) as ds:
                return core_fn(ds, a, b)
        except Exception:  # noqa: BLE001
            return None

    return _udf


_u_r2w_x = _header_accessor_udf2(coords.raster_to_world_x, DoubleType())
_u_r2w_y = _header_accessor_udf2(coords.raster_to_world_y, DoubleType())
_u_w2r_x = _header_accessor_udf2(coords.world_to_raster_x, IntegerType())
_u_w2r_y = _header_accessor_udf2(coords.world_to_raster_y, IntegerType())

_uf_r2w_x = _header_accessor_udf3_file(coords.raster_to_world_x, DoubleType())
_uf_r2w_y = _header_accessor_udf3_file(coords.raster_to_world_y, DoubleType())
_uf_w2r_x = _header_accessor_udf3_file(coords.world_to_raster_x, IntegerType())
_uf_w2r_y = _header_accessor_udf3_file(coords.world_to_raster_y, IntegerType())


# --- Group 1: per-band statistics & accessor UDFs ---------------------------
# PIXEL accessors (_open — need the window pixels).
_u_min = _pixel_accessor_udf(accessors.minimum, ArrayType(DoubleType()))
_u_max = _pixel_accessor_udf(accessors.maximum, ArrayType(DoubleType()))
_u_median = _pixel_accessor_udf(accessors.median, ArrayType(DoubleType()))
_u_pixelcount = _pixel_accessor_udf(accessors.pixelcount, ArrayType(LongType()))
_u_avg = _pixel_accessor_udf(accessors.avg, ArrayType(DoubleType()))
_u_stats_partial = _pixel_accessor_udf(accessors.stats_partial, _STATS_PARTIAL_SCHEMA)
# HEADER-only accessors (open_header — answer from the header, no pixel read).
_u_rotation = _header_accessor_udf(accessors.rotation, DoubleType())
_u_skewx = _header_accessor_udf(accessors.skewx, DoubleType())
_u_skewy = _header_accessor_udf(accessors.skewy, DoubleType())
_u_format = _header_accessor_udf(accessors.format, StringType())
_u_width = _header_accessor_udf(accessors.width, IntegerType())

# Back-compat aliases: these names once pointed at explicit UDF singletons; they now
# point at the factory-built virtual-aware UDFs.
_width_header_udf = _u_width
_avg_pixel_udf = _u_avg


# memsize: works off the raw raster bytes (no rasterio open needed) — mirror
# heavyweight which returns the in-memory buffer length.
@_tile_udf(returns=LongType(), tiles=())
def _memsize_udf(raster):
    if raster is None:
        return None
    return int(len(bytes(raster)))


# Struct-accepting memsize for SQL registration: returns byte length for a
# materialized tile; estimated decoded window footprint for a virtual tile
# (count * width * height * itemsize via open_header — no pixel read).
@_tile_udf(returns=LongType())
def _memsize_struct_udf(tile):
    if _tile_is_empty(tile):
        return None
    vt = ot._to_virtual_tile(tile)
    if not vt.is_virtual():
        return int(len(bytes(vt.raster)))
    # virtual: estimate decoded window footprint from the header (no pixel read)
    import numpy as np

    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    with ot.open_header(tile) as ds:
        itemsize = np.dtype(ds.dtypes[0]).itemsize
        return int(ds.count * ds.width * ds.height * itemsize)


# MapType return paths use plain @f.udf (pandas_udf rejects MapType on some
# Arrow builds), matching the existing _metadata_udf fallback.
# georeference / bandmetadata / subdatasets: HEADER-ONLY accessors (open_header,
# no pixel read). MapType returns use plain @f.udf (pandas_udf rejects MapType
# on some Arrow builds).
@_tile_udf(returns=MapType(StringType(), DoubleType()))
def _georeference_udf(tile):
    if _tile_is_empty(tile):
        return None
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    with ot.open_header(tile) as ds:
        return accessors.georeference(ds)


@_tile_udf(returns=MapType(StringType(), StringType()))
def _bandmetadata_udf(tile, band):
    if _tile_is_empty(tile) or band is None:
        return None
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    with ot.open_header(tile) as ds:
        return accessors.bandmetadata(ds, int(band))


@_tile_udf(returns=MapType(StringType(), StringType()))
def _subdatasets_udf(tile):
    if _tile_is_empty(tile):
        return None
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    with ot.open_header(tile) as ds:
        return accessors.subdatasets(ds)


# histogram / getsubdataset: PIXEL accessors (_open — need the window).
@_tile_udf(returns=MapType(StringType(), ArrayType(LongType())))
def _histogram_udf(tile, n_buckets, min_val, max_val, include_nodata):
    accessors.check_n_buckets(n_buckets)
    if _tile_is_empty(tile):
        return None
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    nb = 256 if n_buckets is None else int(n_buckets)
    lo = None if min_val is None else float(min_val)
    hi = None if max_val is None else float(max_val)
    inc = bool(include_nodata) if include_nodata is not None else False
    with ot._open(tile) as ds:
        return accessors.histogram(ds, nb, lo, hi, inc)


@_tile_udf
@_tile_op("name")
def _getsubdataset_udf(tile, name):
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    vt = ot._to_virtual_tile(tile)
    edits = [
        what
        for what, on in (
            ("a window", vt.window is not None),
            ("a clip", vt.clip_polygon is not None),
            ("pending edits", any(str(k).startswith("pending_") for k in vt.metadata)),
        )
        if on
    ]
    if edits:
        # a container has no pixel grid of its own for a window, a clip or an edit to apply to: the subdataset
        # of the whole file would silently ignore them
        raise _UnreadableTile(
            f"rst_getsubdataset: the tile carries {' and '.join(edits)}, which do not apply to the subdatasets of "
            "its container file. Fix: call gbx_rst_getsubdataset on the tile as read from the file (no window, clip "
            "or edits), then apply them to the subdataset it returns"
        )
    with _open_op(tile, source=True) as ds:
        new_bytes = accessors.getsubdataset(ds, str(name))
    return _serde.build_tile(new_bytes, "GTiff", _tile_cellid(tile))


# --- Group 2: struct coordinate UDFs ----------------------------------------
_R2W_COORD_SCHEMA = StructType(
    [
        StructField("x", DoubleType(), True),
        StructField("y", DoubleType(), True),
    ]
)
_W2R_COORD_SCHEMA = StructType(
    [
        StructField("x", IntegerType(), True),
        StructField("y", IntegerType(), True),
    ]
)

_GRID_SCHEMA = StructType(
    [
        StructField("xmin", DoubleType()),
        StructField("ymin", DoubleType()),
        StructField("xmax", DoubleType()),
        StructField("ymax", DoubleType()),
        StructField("pixel_size", DoubleType()),
        StructField("width", IntegerType()),
        StructField("height", IntegerType()),
        StructField("srid", IntegerType()),
    ]
)

_BBOX_SCHEMA = StructType(
    [
        StructField("xmin", DoubleType()),
        StructField("ymin", DoubleType()),
        StructField("xmax", DoubleType()),
        StructField("ymax", DoubleType()),
    ]
)


@_tile_udf(returns=_R2W_COORD_SCHEMA)
def _rastertoworldcoord_udf(tile, x, y):
    # a NULL coordinate is NULL, as the JVM gives
    if _tile_is_empty(tile) or x is None or y is None:
        return None
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    with ot._open(tile) as ds:
        return coords.raster_to_world_coord(ds, int(x), int(y))


@_tile_udf(returns=_W2R_COORD_SCHEMA)
def _worldtorastercoord_udf(tile, x, y):
    # a NULL coordinate is NULL, as the JVM gives
    if _tile_is_empty(tile) or x is None or y is None:
        return None
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    with ot._open(tile) as ds:
        return coords.world_to_raster_coord(ds, float(x), float(y))


# --- Constructor ------------------------------------------------------------
@_tile_udf(tiles=())
def _fromcontent_udf(raster, drv):
    if raster is None or drv is None:
        return None
    drv = ops_core.known_driver(drv, "rst_fromcontent")
    try:
        return _serde.build_tile(bytes(raster), drv)
    except (MemoryError, RecursionError):
        raise
    except (
        Exception
    ) as exc:  # noqa: BLE001 - what GDAL or the policy says is the content's reason
        return _serde.build_error_tile(ops_core.content_refusal(exc), 0)


def _fromfile_extra(path, driver, geom, clip_crs, resolution, materialize):
    """The Python entry of ``rst_fromfile``: columns in, a tile Column out. ``materialize`` unset (None) or ``False`` is
    a virtual tile of the file (no pixel is read), as the light API always returned; ``True`` reads the pixels now, as
    the SQL name does, with the driver's materialize cap carried in (a worker cannot measure it). A ``geom`` or a
    ``resolution`` reads only that window or overview, and gives a materialized tile whatever ``materialize`` says.
    """
    from databricks.labs.gbx.ds.file_gbx import (
        _connect_aware_lru_sizing,
        _resolve_session_for_cap,
    )

    _cap = _connect_aware_lru_sizing(_resolve_session_for_cap())[0]
    udf = carrying_call(_fromfile_udf, driver_switch())
    col = f.col(path) if isinstance(path, str) else path
    envelope = f.to_json(f.struct(col.alias("p")))
    return udf(envelope, driver, materialize, f.lit(_cap), geom, clip_crs, resolution)


# rst_fromfile: reference a raster on disk as a tile. LIGHT-TIER DEFAULT is a
# VIRTUAL tile — the source file IS the durable backing store, so the tile just
# points at the path (plus the whole-file window + metadata read from the header,
# no pixel I/O). ``materialize=True`` reads the pixels now and returns a
# materialized (bytes) tile. Because the path is already durable there is no
# ``virtualize_dir``/``virtualize_prefix`` (those exist only for functions that
# COMPUTE new pixels and need somewhere to write them).
# A bad/missing path yields NULL (matching the heavyweight's Option(...).orNull).
_RASTER_SUFFIXES = (
    ".tif",
    ".tiff",
    ".nc",
    ".png",
    ".jpg",
    ".jpeg",
    ".jp2",
    ".img",
    ".hdf",
    ".h5",
    ".grib",
    ".grb",
    ".grb2",
    ".asc",
    ".bil",
    ".dem",
)


def _names_a_vrt(local) -> bool:
    """Whether the file at ``local`` is a VRT: by its name, or because it starts with the VRT root element (after
    optional whitespace and an XML declaration). A file named for a known raster format is not opened to look.
    """
    name = str(local).lower()
    if (
        "://" in name
    ):  # a URL: its query string and fragment are no part of the file's name
        name = name.split("#", 1)[0].split("?", 1)[0]
    if name.endswith(".vrt"):
        return True
    if name.endswith(_RASTER_SUFFIXES):
        return False
    try:
        with open(local, "rb") as fh:
            head = fh.read(4096).lstrip()
    except OSError:
        return False
    if head.startswith(b"<?xml"):
        head = head[head.find(b"?>") + 2 :].lstrip() if b"?>" in head else b""
    return head.startswith(b"<VRTDataset")


def _fromfile_render_vrt(path, local, drv, cap_bytes):
    """``rst_fromfile(<a VRT>, materialize=True)``: render the VRT into a self-contained GTiff tile.

    A VRT's file holds XML that names its sources, and a tile's bytes may not (the policy refuses VRT bytes), so the
    VRT is opened by its path (where its relative sources resolve) and its pixels are written as GTiff by
    ``write_gtiff``, the canonical writer. The rendered size is gated first, from the header, through
    ``materialize_decision`` (kind ``read``): over the cap is an error tile, not a read. Every refusal is the
    tile's reason with a Fix: NULL is for a path that does not exist.
    """
    import os

    import numpy as np

    from databricks.labs.gbx.ds.file_gbx import materialize_decision

    if "://" in str(
        local
    ):  # an object-store or http URL: GDAL cannot resolve a VRT's relative sources there
        return _serde.build_error_tile(
            f"rst_fromfile materialize=True unsuccessful: the VRT {path} is not on local or FUSE-mounted "
            "storage, and a VRT must be on local or FUSE-mounted storage to render. Fix: use a virtual tile "
            "(omit materialize=True), or copy the VRT and its sources to a Volume.",
            0,
        )
    if not os.path.exists(local):
        return None
    try:
        with open_data(local) as src:
            decoded = (
                src.width
                * src.height
                * sum(int(np.dtype(dt).itemsize) for dt in src.dtypes)
            )
            if materialize_decision(decoded, "read", cap_bytes=cap_bytes) != "stream":
                mib = f"{decoded / 1024 ** 2:.1f} MiB"
                return _serde.build_error_tile(
                    f"rst_fromfile materialize=True unsuccessful: the VRT {path} renders to {mib} decoded, "
                    "over this compute's materialize cap. Fix: omit materialize=True (a virtual tile of the "
                    "VRT reads it in windows), or retile the VRT into smaller VRTs first.",
                    0,
                )
            data = src.read()
            mask = src.read_masks(1) if _nodata.has_own_mask(src) else None
            new_bytes = write_gtiff(
                src.profile, data, alpha_like=src.colorinterp, mask=mask
            )
    except DriverPolicyError as exc:
        return _serde.build_error_tile(str(exc), 0)
    except (
        Exception
    ) as exc:  # noqa: BLE001 — an unreadable VRT (a missing source) is the tile's reason
        return _serde.build_error_tile(
            f"rst_fromfile materialize=True unsuccessful: the VRT {path} could not be rendered: {exc}. "
            "Fix: check that every source file the VRT names exists and is readable here.",
            0,
        )
    return _serde.build_tile(new_bytes, drv, 0)


def _remote_vrt_refusal(path) -> str:
    """The reason (with its Fix) a materialized read refuses a VRT at a remote location."""
    return (
        f"rst_fromfile materialize=True unsuccessful: the VRT {path} is a remote location, and a VRT "
        "names its own sources, which the remote-path gate does not check. Fix: read the VRT as a virtual "
        "tile (omit materialize=True), or copy the VRT and its sources to a Volume."
    )


def _refuse_remote_vrt(src, url):
    """Raise ``DriverPolicyError`` when the opened remote ``src`` is a VRT, or a driver the byte-open policy refuses
    because it can name other files."""
    if src.driver == "VRT" or src.driver in _gdal_policy.bytes_refused_light_names():
        raise DriverPolicyError(_remote_vrt_refusal(url))


def _fromfile_read_remote(url, drv, cap_bytes):
    """``rst_fromfile`` materialized over a remote location the driver's switch allows: open it through GDAL, gate the
    DECODED size by the same cap as a local file (header only, before any pixel), then read and re-encode it.
    """
    import numpy as _np_cap

    from databricks.labs.gbx.ds.file_gbx import StageTooLargeError, materialize_decision

    with open_data(url) as src:
        # the name says nothing of what a remote file is (``a.vrt?token=x``, a VRT served as ``.tif``): the opened
        # driver does. A VRT, or any driver the byte-open policy refuses because it can name other files, names its
        # own sources, which the remote-path gate never sees: refused before any pixel is read
        _refuse_remote_vrt(src, url)
        decoded = (
            src.count
            * src.width
            * src.height
            * int(_np_cap.dtype(src.dtypes[0]).itemsize)
        )
        if materialize_decision(decoded, "ingest", cap_bytes=cap_bytes) == "error":
            raise StageTooLargeError(
                f"rst_fromfile materialize=True unsuccessful: {decoded / 1024 ** 2:.1f} MiB decoded exceeds the "
                f"Serverless materialize cap. Omit materialize=True (the virtual default is Serverless-safe) or "
                f"split the source (sizeInMB=)."
            )
        data = src.read()
        mask = src.read_masks(1) if _nodata.has_own_mask(src) else None
        new_bytes = write_gtiff(
            src.profile, data, alpha_like=src.colorinterp, mask=mask
        )
    return _serde.build_tile(new_bytes, drv, 0)


@contextlib.contextmanager
def _sidecar_folder(local, sides):
    """The path of ``local`` copied, with its sidecars and under their own names, to one local folder (a sequential read
    of each, as every Volume read is); the folder is removed when the block ends."""
    import os
    import shutil

    from databricks.labs.gbx.ds import _listing
    from databricks.labs.gbx.pyrx.core.local_temp import (
        new_local_temp_dir,
        retried_source_signature,
    )

    retried_source_signature(
        local
    )  # a miss on a Volume's mount is retried here, once, before any copy
    folder = new_local_temp_dir("gbx_sidecars_")
    try:
        for src in [local, *sides]:
            dest = os.path.join(folder, os.path.basename(src))

            def _copy(src=src, dest=dest):
                with open(src, "rb") as fin, open(dest, "wb") as fout:
                    shutil.copyfileobj(fin, fout, length=8 * 1024 * 1024)

            _listing._retry_transient(_copy)
        yield os.path.join(folder, os.path.basename(local))
    finally:
        shutil.rmtree(folder, ignore_errors=True)


def _fromfile_read_with_sidecars(local, sides, drv, cap_bytes):
    """``rst_fromfile`` materialized for a file with sidecars: the file and its sidecars are copied, under their own
    names, to one local folder (a sequential read of each, as every Volume read is), opened there by path under the
    driver policy, and written as a GeoTIFF with the CRS, NoData and georeferencing GDAL reads from them. The decoded
    size is gated first, from the header, as for a file with none."""
    import numpy as _np_cap

    from databricks.labs.gbx.ds.file_gbx import StageTooLargeError, materialize_decision

    with _sidecar_folder(local, sides) as copied:
        with open_data(copied) as src:
            decoded = (
                src.count
                * src.width
                * src.height
                * int(_np_cap.dtype(src.dtypes[0]).itemsize)
            )
            if materialize_decision(decoded, "ingest", cap_bytes=cap_bytes) == "error":
                raise StageTooLargeError(
                    f"rst_fromfile materialize=True unsuccessful: {decoded / 1024 ** 2:.1f} MiB decoded exceeds the "
                    f"Serverless materialize cap. Omit materialize=True (the virtual default is Serverless-safe) or "
                    f"split the source (sizeInMB=)."
                )
            data = src.read()
            mask = src.read_masks(1) if _nodata.has_own_mask(src) else None
            new_bytes = write_gtiff(
                src.profile, data, alpha_like=src.colorinterp, mask=mask
            )
    return _serde.build_tile(new_bytes, drv, 0)


def _file_span(value):
    """``(offset, size)`` of a FILE value (a mapping or an object with ``uri``): the bytes ``[offset, offset + size)``
    of its object the value names. ``offset`` is 0 when absent; ``size`` is None when absent.
    """
    from collections.abc import Mapping

    get = value.get if isinstance(value, Mapping) else lambda k: getattr(value, k, None)
    offset = get("offset") or 0
    size = get("size")
    return int(offset), (None if size is None else int(size))


def _slice_of(span, path, local):
    """How ``rst_fromfile`` reads a FILE value of ``span`` ``(offset, size)``, as the Unity Catalog body does (it reads
    ``[offset, offset + size)``, and only ``CASE WHEN path.size > 0``): ``"null"`` for a size of 0 or less, or a
    non-zero offset with no size; the span for a non-zero offset, or a size smaller than the local object; None (the
    plain path) for a whole object: offset 0 with no size, or with the object's own size. A remote object's size is
    not looked up: offset 0 reads it whole. A path that is no FILE value (``span`` None) is the plain path.
    """
    if span is None:
        return None
    remote = _gdal_policy.remote_location(str(path)) is not None
    offset, size = span
    if size is not None and size <= 0:
        return "null"
    if offset:
        return "null" if size is None else span
    if size is None or remote:
        return None
    try:
        whole = os.path.getsize(local)
    except OSError:
        return None  # a missing file is the plain path's NULL
    return span if size < whole else None


def _subfile(target, offset, size):
    """GDAL's name for the bytes ``[offset, offset + size)`` of ``target`` (to its end when ``size`` is None):
    ``/vsisubfile/<offset>[_<size>],<target>``, the target in its GDAL form (a URL as ``/vsicurl/...``). The
    remote-path gate judges the wrapped target, so a slice of a remote file is refused as the file is.
    """
    from rasterio._path import _parse_path

    span = str(int(offset)) if size is None else f"{int(offset)}_{int(size)}"
    return f"/vsisubfile/{span},{_parse_path(str(target)).as_vsi()}"


def _fromfile_cutline(geom, clip_crs):
    """The ``geom`` of ``rst_fromfile`` as a shapely geometry (an empty value is None). An unreadable geometry, or a
    ``clip_crs`` that names no CRS, raises ``ValueError`` with a Fix. An SRID the geometry carries wins over
    ``clip_crs``."""
    import shapely

    from databricks.labs.gbx._geom import parse_geom
    from databricks.labs.gbx.pyrx.core.crs import resolve_source_crs

    try:
        # a native GEOMETRY / GEOGRAPHY value keeps its SRID through parse_geom, as EWKB and EWKT do
        cut = parse_geom(geom)
        if cut is not None:
            resolve_source_crs(shapely.get_srid(cut), crs=clip_crs)
    except Exception as exc:  # noqa: BLE001 - the reason is the answer
        reason = (
            str(exc).split(" Fix:")[0].rstrip(".")
        )  # the parser's own Fix is replaced by this one
        raise ValueError(
            f"gbx_rst_fromfile: the geom cannot be used: {reason}. Fix: pass the polygon as WKB, EWKB, WKT, EWKT or a "
            "GEOMETRY / GEOGRAPHY value, and clip_crs as EPSG:<code>, ESRI:<code>, WKT or an integer code."
        ) from exc
    return cut


def _fromfile_clip_target(target, drv, cutline, clip_crs, resolution, cap_bytes):
    """The tile of the window ``cutline`` covers in the raster at ``target``, read from the coarsest overview that is
    still at least ``resolution`` fine (full resolution when None), or None when the cutline misses the raster.

    A remote target is opened as few times as it can be, and each open is judged: the first (the header, which
    ``pick_overview`` reads) is refused when it is a VRT; the reopen at an overview level is pinned to the driver the
    first open reported and judged again, so a source that changed between the opens is never read. A read in place on a Volume
    is read again when the mount fails it for a while (:func:`databricks.labs.gbx.pyrx._env.retry_fuse_read`).
    """
    cap = cap_bytes
    if cap is None:
        from databricks.labs.gbx.ds.file_gbx import (
            _connect_aware_lru_sizing,
            _resolve_session_for_cap,
        )

        # the cap ``materialize_decision`` resolves when it is carried none: the connect-aware stream cap
        cap = _connect_aware_lru_sizing(_resolve_session_for_cap())[0]
    remote = _gdal_policy.remote_location(str(target)) is not None
    if remote:
        return _fromfile_clip_read(
            target, drv, cutline, clip_crs, resolution, cap, remote
        )
    from databricks.labs.gbx.pyrx._env import retry_fuse_read

    # a read in place on a Volume that fails for a while (an I/O error, a timeout, a miss of a file that is there) is read again
    return retry_fuse_read(
        lambda: _fromfile_clip_read(
            target, drv, cutline, clip_crs, resolution, cap, remote
        ),
        target,
    )


def _decoded_size(path):
    """The decoded size in bytes of the raster at ``path``, from its header: count x width x height x the type size of band 1."""
    import numpy as np

    with open_data(path) as src:
        return (
            src.count * src.width * src.height * int(np.dtype(src.dtypes[0]).itemsize)
        )


def _file_bytes(path):
    """The bytes of the file at ``path``, read sequentially."""
    with open(path, "rb") as fh:
        return fh.read()


def _fromfile_clip_read(target, drv, cutline, clip_crs, resolution, cap, remote):
    """One read of the window of :func:`_fromfile_clip_target` (the part a Volume read retries)."""
    from databricks.labs.gbx.pyrx.core.clip_read import read_clip
    from databricks.labs.gbx.pyrx.core.cog_ranges import pick_overview

    with open_data(target) as head:
        if remote:
            _refuse_remote_vrt(head, target)
        level = pick_overview(head, resolution)
        if level is None:
            out = read_clip(head, cutline, clip_crs, False, cap)
            return None if out is None else _serde.build_tile(out, drv, 0)
        driver = head.driver
        native = (head.width, head.height)
    check = None
    if driver == "VRT":
        # a level of a VRT can hold no pixel (an <OverviewList> level): its read decodes each source at the source's
        # own overview, or at full resolution where it has none, so the cap judges what the sources decode
        from databricks.labs.gbx.pyrx.core.vrt_decode import level_check

        check = level_check(str(target), level, native)
    with open_data(target, driver=driver, overview_level=level) as src:
        if remote:
            _refuse_remote_vrt(src, target)
        out = read_clip(src, cutline, clip_crs, False, cap, window_check=check)
    return None if out is None else _serde.build_tile(out, drv, 0)


def _fromfile_clip(path, local, drv, cap_bytes, geom, clip_crs, resolution, span=None):
    """``rst_fromfile`` with a ``geom`` or a ``resolution``: a materialized tile of only the window the geometry covers
    (clipped by it, as ``rst_clip`` does), read from the overview ``resolution`` picks. A file on a Volume is read in
    place where it can be (see ``_stage_local_if_needed``); a VRT is opened by its path, where its sources resolve.
    ``span`` is the ``(offset, size)`` of a FILE value that names a slice of its object (None: the whole object): the
    slice is read as the raster (``/vsisubfile/``), with no sidecars, as Unity Catalog reads it.
    """
    from databricks.labs.gbx.ds.file_gbx import (
        StageTooLargeError,
        _stage_local_if_needed,
    )
    from databricks.labs.gbx.pyrx import _env
    from databricks.labs.gbx.pyrx.core.clip_read import UngeoreferencedRaster

    try:
        cutline = None if geom is None else _fromfile_cutline(geom, clip_crs)
    except ValueError as exc:
        return _serde.build_error_tile(str(exc), 0)
    if geom is not None and cutline is None:
        return None  # an empty geometry clips to nothing
    try:
        if span is not None:
            return _fromfile_clip_slice(
                path, local, drv, cap_bytes, cutline, clip_crs, resolution, span
            )
        if _gdal_policy.remote_location(str(path)) is not None:
            # the driver's remote-path switch is on (data_path refused it otherwise): GDAL reads the URL's own blocks
            return _fromfile_clip_target(
                str(path), drv, cutline, clip_crs, resolution, cap_bytes
            )
        if _names_a_vrt(local):
            return _fromfile_clip_target(
                local, drv, cutline, clip_crs, resolution, cap_bytes
            )
        # a window read asks for the same file's sidecars at every job of a worker: they come from the folder's listing, held
        # for the process, not from about fifty stats of names that are not there (1.6 s of a 2 s read on a Serverless Volume)
        sides = _env.copied_sidecar_files(local, listed=True)
        if sides:
            if (
                resolution is not None
            ):  # a coarser read needs the external overviews too
                # by name, never from the listing: an overview file written since the folder was listed would be left out,
                # and the read would be at full resolution with no error
                seen = {
                    os.path.realpath(side) for side in sides
                }  # one file under both spellings on a case-blind folder
                for ovr in (local + ".ovr", local + ".OVR"):
                    if os.path.isfile(ovr) and os.path.realpath(ovr) not in seen:
                        seen.add(os.path.realpath(ovr))
                        sides.append(ovr)
            with _sidecar_folder(local, sides) as copied:
                return _fromfile_clip_target(
                    copied, drv, cutline, clip_crs, resolution, cap_bytes
                )
        staged, is_temp = _stage_local_if_needed(local)
        try:
            if is_temp and resolution is not None:
                # the staged copy leaves the external overviews out, and a coarser read needs them
                from databricks.labs.gbx.pyrx.core.local_temp import copy_overviews

                copy_overviews(local, staged)
            return _fromfile_clip_target(
                staged, drv, cutline, clip_crs, resolution, cap_bytes
            )
        finally:
            if is_temp:
                from databricks.labs.gbx.pyrx.core.local_temp import remove_staged

                remove_staged(staged)
    except StageTooLargeError:
        raise  # an actionable, user-visible refusal, not a bad path
    except (DriverPolicyError, UngeoreferencedRaster) as exc:
        return _serde.build_error_tile(str(exc), 0)
    except OSError:
        # a bad or missing path, a file that is no raster, an unreadable block (rasterio's RasterioIOError is an OSError) is
        # NULL, matching the whole-file read. Any other failure is a defect and raises with its own message: a NULL tile would
        # look like a raster with nothing in it.
        return None


@contextlib.contextmanager
def _staged_slice(local, span):
    """A local copy of only the bytes ``span`` of ``local`` (one sequential read), removed when the block ends. A
    slice over ``GBX_STAGE_MAX_BYTES`` raises ``StageTooLargeError``."""
    from databricks.labs.gbx.ds.file_gbx import StageTooLargeError, stage_max_bytes
    from databricks.labs.gbx.pyrx.core.local_temp import (
        new_staged_local_file,
        remove_staged,
    )

    offset, size = span
    if size > stage_max_bytes():
        raise StageTooLargeError(
            f"rst_fromfile: the slice of {local!r} is {size:,} bytes, over GBX_STAGE_MAX_BYTES={stage_max_bytes():,}. "
            "Fix: read it in place from a path GDAL can open directly, or raise GBX_STAGE_MAX_BYTES."
        )
    copy = new_staged_local_file(os.path.basename(str(local)) or "slice.tif")
    try:
        with open(local, "rb") as fin, open(copy, "wb") as fout:
            fin.seek(offset)
            left = size
            while left > 0:
                chunk = fin.read(min(left, 8 * 1024 * 1024))
                if not chunk:
                    break
                fout.write(chunk)
                left -= len(chunk)
        yield copy
    finally:
        remove_staged(copy)


def _on_slice(local, span, read):
    """``read(target, whole)`` over the slice ``span`` of the local or FUSE file ``local``: in place first, with
    ``target`` the ``/vsisubfile/`` name and ``whole`` None; for a FUSE path whose in-place read fails with an I/O
    error, once more on a local copy of the slice alone (``target`` and ``whole`` both that copy). The raw object is
    never probed or copied whole: its first bytes are no raster.

    On a FUSE path the in-place read is retried (``core._retry._retry_transient``) only on a missing file
    (``_retry._is_missing``: the mount's eventual consistency); a slice that is no raster fails at once, never waiting
    out the retries."""
    from databricks.labs.gbx.core._retry import _is_missing, _retry_transient
    from databricks.labs.gbx.ds.file_gbx import _is_fuse_path

    fuse = _is_fuse_path(local)
    target = _subfile(local, *span)

    def in_place():
        try:
            return read(target, None), None
        except (
            OSError
        ) as exc:  # RasterioIOError is one; a policy refusal or a cap error is not
            if fuse and _is_missing(exc):
                raise  # a transient miss of the mount: retried
            return None, exc

    out, error = _retry_transient(in_place, path=local) if fuse else in_place()
    if error is None:
        return out
    if not fuse:
        raise error
    with _staged_slice(local, span) as copy:
        return read(copy, copy)


def _fromfile_clip_slice(
    path, local, drv, cap_bytes, cutline, clip_crs, resolution, span
):
    """The clip of ``_fromfile_clip`` over the slice ``span`` of a file: a remote one through GDAL's own reads (its
    switch is on), a local or Volume one in place, else from a local copy of the slice.
    """
    if _gdal_policy.remote_location(str(path)) is not None:
        return _fromfile_clip_target(
            _subfile(path, *span), drv, cutline, clip_crs, resolution, cap_bytes
        )
    return _on_slice(
        local,
        span,
        lambda target, _whole: _fromfile_clip_target(
            target, drv, cutline, clip_crs, resolution, cap_bytes
        ),
    )


def _fromfile_slice(path, local, drv, materialize, cap_bytes, span):
    """``rst_fromfile`` of the whole slice ``span`` of a file (a FILE value that names a slice). Virtual: a tile that
    points at the slice (``/vsisubfile/``), its header read. Materialized: the slice's decoded size is gated by the
    cap from its header, read in place, then its bytes are read and re-encoded. A remote file is read by GDAL (its
    switch is on)."""
    from databricks.labs.gbx.ds.file_gbx import StageTooLargeError, materialize_decision

    remote = _gdal_policy.remote_location(str(path)) is not None
    try:
        if not materialize:
            target = _subfile(path if remote else local, *span)
            with open_data(target) as src:
                if remote:
                    _refuse_remote_vrt(src, target)
                width, height, count = src.width, src.height, src.count
            meta = {
                "sourcePath": str(path),
                "driver": drv,
                "width": str(width),
                "height": str(height),
                "count": str(count),
            }
            return VirtualTile(
                cellid=0,
                raster=None,
                path=target,
                window=(0, 0, width, height),
                metadata=meta,
            ).to_row()
        if remote:
            return _fromfile_read_remote(_subfile(path, *span), drv, cap_bytes)

        def _read(target, whole):
            import numpy as _np_cap

            with open_data(target) as head:
                decoded = (
                    head.count
                    * head.width
                    * head.height
                    * int(_np_cap.dtype(head.dtypes[0]).itemsize)
                )
            if materialize_decision(decoded, "ingest", cap_bytes=cap_bytes) == "error":
                raise StageTooLargeError(
                    f"rst_fromfile materialize=True unsuccessful: {decoded / 1024 ** 2:.1f} MiB decoded exceeds the "
                    f"Serverless materialize cap. Omit materialize=True (the virtual default is Serverless-safe) or "
                    f"split the source (sizeInMB=)."
                )
            offset, size = (0, span[1]) if whole else span
            with open(whole or local, "rb") as fh:  # the slice, one sequential read
                fh.seek(offset)
                return fh.read(size)

        blob = _on_slice(local, span, _read)
        from rasterio.io import MemoryFile

        with MemoryFile(blob) as mf, open_bytes(mf) as src:
            data = src.read()
            mask = src.read_masks(1) if _nodata.has_own_mask(src) else None
            new_bytes = write_gtiff(
                src.profile, data, alpha_like=src.colorinterp, mask=mask
            )
        return _serde.build_tile(new_bytes, drv, 0)
    except StageTooLargeError:
        raise  # an actionable, user-visible refusal, not a bad path
    except DriverPolicyError as exc:
        return _serde.build_error_tile(str(exc), 0)
    except OSError:
        # a bad or missing path, a file that is no raster, an unreadable block (rasterio's RasterioIOError is an OSError) is
        # NULL, matching the whole-file read. Any other failure is a defect and raises with its own message: a NULL tile would
        # look like a raster with nothing in it.
        return None


def _fromfile_impl(
    path,
    driver,
    materialize,
    cap_bytes=None,
    geom=None,
    clip_crs=None,
    resolution=None,
):
    """Shared body of the Python-binding UDF (``_fromfile_udf``) and the SQL UDF
    (``_build_fromfile_sql_materialized_udf``). Returns a v2 tile row (virtual by default,
    materialized when asked), or None on a bad/missing path.

    ``cap_bytes`` is the DRIVER-captured connect-aware materialize cap (baked by
    ``rst_fromfile`` at Column-build time and carried in as an f.lit). It is used
    ONLY on the materialize=True path. _fromfile_impl runs inside a UDF on a
    session-less Serverless worker, so it must NOT re-resolve the cap from a live
    session (that would wrongly use the 256 MiB classic cap). When ``cap_bytes`` is
    None (the SQL UDF paths, which do not bake a driver cap), materialize_decision
    falls back to session resolution.

    ``path`` is a path or a FILE value (anything ``path_of`` reads). A FILE value that names a slice of its object
    (a non-zero ``offset``, or a ``size`` smaller than the object) reads ``[offset, offset + size)`` as the raster, as
    on Unity Catalog; a size of 0 or less, or an offset with no size, is NULL (see ``_slice_of``).
    ``geom`` (WKB, EWKB, WKT, EWKT or a GEOMETRY value,
    its SRID winning
    over ``clip_crs``) and ``resolution`` (a pixel size in the raster's CRS units) each make the result a materialized
    tile of only the window read: clipped by ``geom``, from the overview ``resolution`` picks. A geometry that misses
    the raster is None."""
    if path is None:
        return None
    from databricks.labs.gbx.ds.file_gbx import (
        _stage_local_if_needed,
        path_of,
        to_local_path,
    )

    span = None
    if not isinstance(path, str):
        span = _file_span(path)
        path = path_of(path)
    from databricks.labs.gbx.pyrx import _env

    # a column's path is data: a remote URL is refused here, at once, unless the driver's switch was carried in
    data_path(str(path), "rst_fromfile")
    _env.configure_gdal_env()
    drv = ops_core.known_driver("GTiff" if driver is None else driver, "rst_fromfile")
    local = to_local_path(str(path))
    span = _slice_of(span, path, local)
    if span == "null":
        return None  # as Unity Catalog: a FILE value whose slice has no positive size

    if geom is not None or resolution is not None:
        return _fromfile_clip(
            path, local, drv, cap_bytes, geom, clip_crs, resolution, span
        )
    if span is not None:
        return _fromfile_slice(path, local, drv, materialize, cap_bytes, span)

    if materialize and _names_a_vrt(local):
        if _gdal_policy.remote_location(str(path)) is not None:
            # the switch is on (data_path above refused it otherwise), but a VRT names its own sources and the
            # remote-path gate never sees them: a remote VRT would open whatever it names, from this worker
            return _serde.build_error_tile(_remote_vrt_refusal(path), 0)
        return _fromfile_render_vrt(str(path), local, drv, cap_bytes)

    if materialize:
        # Eager path: read the source bytes SEQUENTIALLY (FUSE-safe) and re-encode
        # via an in-memory MemoryFile — a tiled/COG GTiff over a UC Volume seeks to
        # block offsets on read, which Volume FUSE can't serve, so we read the whole
        # file then open from memory rather than rasterio.open() on the path.
        # _stage_local_if_needed handles the probe→stage for eventual-consistency
        # on /Volumes paths (returns a temp local copy when staging is needed).
        from rasterio.io import MemoryFile

        from databricks.labs.gbx.ds.file_gbx import (
            StageTooLargeError,
            materialize_decision,
        )

        try:
            if _gdal_policy.remote_location(str(path)) is not None:
                # the driver's remote-path switch is on (data_path above refused it otherwise): GDAL reads the URL
                # (/vsicurl/ and friends) and the pixels are decoded under the same cap as a local file
                return _fromfile_read_remote(str(path), drv, cap_bytes)
            # an .ovr holds overviews, not values the full-resolution read needs: it neither changes the pixels nor is
            # worth a copy, so a file with only that takes the plain path
            sides = _env.copied_sidecar_files(
                local, listed=True
            )  # the folder's listing, not about fifty stats
            if sides:
                # sidecars beside the file (an .aux.xml with its NoData, an ESRI .hdr): the bytes of the one file are
                # not the raster, so it is opened with them and written as a GeoTIFF that holds their values
                return _fromfile_read_with_sidecars(local, sides, drv, cap_bytes)
            staged, is_temp = _stage_local_if_needed(local)
            try:
                # Serverless-cap guard: gate on the DECODED size (the RAM-relevant
                # quantity — the read below decodes the WHOLE raster into memory),
                # NOT the compressed on-disk size (getsize), which under-estimates
                # RAM for a highly-compressible source and would let a large-decoded
                # tile slip past the guard and OOM a ~1 GiB Serverless task. Read the
                # header only (cheap; no pixel decode) to compute
                # count*width*height*itemsize, then fail fast with an actionable error
                # BEFORE reading the file. kind="ingest" → "error" over cap. The cap
                # is the DRIVER-captured cap_bytes (baked by rst_fromfile); this runs
                # inside a UDF on a session-less worker, so resolving the cap here
                # would wrongly use the 256 MiB classic cap. The virtual default
                # (materialize=False) never reaches this branch.
                # a Volume read that fails for a while (an I/O error, a timeout, a miss of a file that is there) is read again
                _decoded_bytes = _env.retry_fuse_read(
                    lambda: _decoded_size(staged), staged
                )
                if (
                    materialize_decision(_decoded_bytes, "ingest", cap_bytes=cap_bytes)
                    == "error"
                ):
                    raise StageTooLargeError(
                        f"rst_fromfile materialize=True unsuccessful: "
                        f"{_decoded_bytes / 1024 ** 2:.1f} MiB decoded exceeds the "
                        f"Serverless materialize cap. Omit materialize=True (the "
                        f"virtual default is Serverless-safe) or split the source "
                        f"(sizeInMB=)."
                    )
                _src_bytes = _env.retry_fuse_read(lambda: _file_bytes(staged), staged)
            finally:
                if is_temp:
                    from databricks.labs.gbx.pyrx.core.local_temp import remove_staged

                    remove_staged(staged)
            with MemoryFile(_src_bytes) as _src_mf, open_bytes(_src_mf) as src:
                data = src.read()
                # The file's own mask band (not an alpha band) is part of its bytes;
                # carry it, as a virtual tile of this file reads it.
                mask = src.read_masks(1) if _nodata.has_own_mask(src) else None
                new_bytes = write_gtiff(
                    src.profile, data, alpha_like=src.colorinterp, mask=mask
                )
        except StageTooLargeError:
            # Cap-guard error: propagate — this is an actionable, user-visible error,
            # not a bad-path that should silently null out. The UDF boundary converts
            # it to a task failure on Spark, but direct callers (e.g. tests) see it.
            raise
        except DriverPolicyError as exc:
            # the policy refused this file's format: the reason (and its Fix) is the answer, never NULL
            return _serde.build_error_tile(str(exc), 0)
        except OSError:
            # a bad or missing path, a file that is no raster, a block GDAL cannot read is NULL, matching heavyweight; any other
            # failure is a defect and raises (see _fromfile_clip)
            return None
        return _serde.build_tile(new_bytes, drv, 0)

    # Default (virtual): open the HEADER only (no pixel read; header reads don't
    # seek block offsets, so FUSE is fine) to record width/height/count, and
    # return a bytes-free tile that points at the path over its whole-file window.
    # Like the raster reader's passthrough tile, ``crs`` is intentionally left
    # NULL: that field doubles as open_tile's warp-target, so setting it to the
    # source CRS would make a later rst_setsrid see pending_srid != crs and warp
    # spuriously. The source CRS stays implicit in the path.

    try:
        with open_data(local) as src:
            width, height, count = src.width, src.height, src.count
    except DriverPolicyError as exc:
        # a refusal by the driver policy is the answer (reason and Fix), never NULL
        return _serde.build_error_tile(str(exc), 0)
    except (
        OSError
    ):  # a bad or missing path, or a file that is no raster, is NULL, matching heavyweight
        return None
    meta = {
        "sourcePath": str(path),
        "driver": drv,
        "width": str(width),
        "height": str(height),
        "count": str(count),
    }
    # Store the BARE (scheme-free) path, exactly like the raster reader's virtual
    # passthrough tile (raster.py stores partition.file_path). Downstream staging
    # (_stage_local_if_needed) triggers on a bare "/Volumes"/"/dbfs" prefix and
    # does NOT strip a "dbfs:" scheme, so a to_spark_uri()-qualified path would
    # never stage and rasterio.open("dbfs:/Volumes/...") would fail on Databricks.
    return VirtualTile(
        cellid=0,
        raster=None,
        path=local,
        window=(0, 0, width, height),
        metadata=meta,
    ).to_row()


def _unwrap_path(value):
    """The path or FILE value inside the envelope ``rst_fromfile`` sends: JSON text of a struct with one field ``p``.

    A FILE argument reaches a Python UDF as a FileRef, and the platform first copies the whole file to local disk (24 to
    32 s for a 1.1 GB COG). A FILE inside a struct stays a FileRef, so the envelope is text: ``to_json`` turns the FILE
    into its fields (uri, offset, size), which ``path_of`` and ``_file_span`` read, and the read stays ranged. A NULL
    path or FILE leaves the field out (``{}``).
    """
    if value is None:
        return None
    return json.loads(value).get("p")


@_tile_udf(tiles=())
def _fromfile_udf(
    envelope, driver, materialize, cap_bytes, geom=None, clip_crs=None, resolution=None
):
    """Python-binding UDF: (envelope, driver, materialize, cap_bytes, geom, clip_crs, resolution).

    ``envelope`` is the JSON text of ``struct(p)`` around the path or FILE column (see ``_unwrap_path``).

    ``cap_bytes`` is the DRIVER-captured connect-aware materialize cap baked by
    ``rst_fromfile`` as an f.lit — passed through so the worker-side cap guard
    uses the correct 64 MiB Serverless cap instead of re-resolving (session-less
    worker → wrong 256 MiB classic cap)."""
    return _fromfile_impl(
        _unwrap_path(envelope),
        driver,
        bool(materialize),
        cap_bytes=cap_bytes,
        geom=geom,
        clip_crs=clip_crs,
        resolution=resolution,
    )


def _build_fromfile_sql_materialized_udf(cap_bytes=None):
    """The SQL UDF behind ``gbx_rst_fromfile``: (path, driver, geom, clip_crs, resolution) → a MATERIALIZED tile (bytes present). Same call
    text as the light registration; the heavyweight tier reads the pixels because JVM/heavy expressions cannot use a
    virtual path-only tile. Whichever tier's register() ran last wins.

    ``cap_bytes`` is the driver's connect-aware materialize cap (64 MiB on Serverless), which the registrar captures
    (``factory_args: read_cap``): a worker has no session to measure it, and would use the classic 256 MiB.
    """

    @_tile_udf(tiles=())
    def fromfile_sql_materialized_udf(
        path, driver="GTiff", geom=None, clip_crs=None, resolution=None
    ):
        return _fromfile_impl(
            path,
            driver,
            True,
            cap_bytes=cap_bytes,
            geom=geom,
            clip_crs=clip_crs,
            resolution=resolution,
        )

    return fromfile_sql_materialized_udf


_fromfile_sql_materialized_udf = _build_fromfile_sql_materialized_udf()


# rst_merge: single ARRAY<tile struct> arg in one row -> mosaic tile.
def _refusal_as_error_tile(func):
    """A tile-returning UDF body whose group has a member decoded over the read cap answers that group's error tile with
    the refusal (reason and Fix), never a result built from the other members."""

    @functools.wraps(func)
    def run(*args, **kwargs):
        try:
            return func(*args, **kwargs)
        except agg_core.ReadCapRefused as exc:
            return _serde.build_error_tile(str(exc), 0)

    return run


def _array_without_members(tiles):
    """What an array function answers when no member can be used: the first error tile when every element is one (as
    it is, so the upstream reason survives), else NULL."""
    return _error_tile_of_group(_only_error_tiles(tiles))


# Mirrors gbx_rst_merge: extract each element's raster bytes and mosaic by
# extent (reuses core.agg.merge_tiles, the same union-extent reducer the
# heavyweight RST_MergeAgg uses). cellid = 0 (no aggregate group key here).
def _merge_bytes(tiles):
    """Shared merge body: take each input tile as a member of the one merge core, mosaic by extent.
    Returns ``(merged_bytes, dropped)`` where ``dropped`` is the count of members skipped (bytes that do
    not open, a file that cannot be read), or ``None`` on an empty/all-dropped array.

    CRITICAL — materialized inputs pass their ORIGINAL bytes verbatim.
    ``agg_core.merge_members`` sorts bytes members on their RAW GTiff bytes to pick a
    deterministic, tier-agreeing last-wins overlap winner (bitwise-identical
    across light/heavy — see ``agg_core.merge_tiles``). Re-encoding a materialized tile
    (full read -> re-write) would change that sort key and diverge from heavy
    for overlapping tiles, so materialized bytes are NEVER round-tripped. A VIRTUAL input (raster
    None) is a reference: the core takes it as its path and window, never as bytes held here.
    """
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    elems = [t for t in tiles if t is not None and not _tile_is_empty(t)]
    if not elems:
        return None
    spool, dropped = agg_core._MemberSpool(spill=False), 0
    try:
        for t in elems:
            member = _group_member(t)
            # a member that cannot be made or opened is skipped (and counted), as the session does
            if member is None or not spool.add(member, drop_bytes=True, drop_refs=True):
                dropped += 1
        if not len(spool):
            return None
        return spool.result(), dropped
    finally:
        spool.close()


@_tile_udf(tiles=(), tile_arrays=(0,))
def _merge_udf(tiles):
    if not tiles:
        return None
    try:
        result = _merge_bytes(tiles)
    except (agg_core.MosaicTooLarge, agg_core.ReadCapRefused) as exc:
        return _serde.build_error_tile(
            str(exc), 0
        )  # this row's answer, not the query's failure
    if result is None:
        return _array_without_members(
            tiles
        )  # NULL unless every element is an error tile
    new_bytes, dropped = result
    tile = _serde.build_tile(new_bytes, "GTiff", 0)
    if dropped:
        tile["metadata"][
            "last_error"
        ] = f"gbx_rst_merge: skipped {dropped} corrupt input tile(s)"
    return tile


@_tile_udf(tiles=(), tile_arrays=(0,))
def _merge_v2_udf(tiles, virtualize_dir, virtualize_prefix, materialize):
    # Force-output variant (Python API only): same mosaic via shape_output.
    if not tiles:
        return None
    try:
        result = _merge_bytes(tiles)
    except (agg_core.MosaicTooLarge, agg_core.ReadCapRefused) as exc:
        return _serde.build_error_tile(str(exc), 0)
    if result is None:
        return _array_without_members(tiles)
    new_bytes, dropped = result
    row = _shaped_result_row(
        new_bytes,
        0,
        virtualize_dir,
        virtualize_prefix,
        materialize,
    )
    if row is not None and dropped:
        row["metadata"][
            "last_error"
        ] = f"gbx_rst_merge: skipped {dropped} corrupt input tile(s)"
    return row


def _file_ref_member(tile, fref):
    """A member of a FILE-aware merge (the tile and its FileRef, or None), the form the merge core takes: the bytes of
    a materialized tile verbatim (no re-encode: they are the sort key); a virtual tile with nothing to apply as a
    ``Ref`` to the file its FileRef names locally (``as_local_file``), or to its own path without one, so the
    merge reads it as a file and never into memory; any other virtual tile (a clip, a CRS, a pending instruction), or one
    whose FileRef has no local file, is read through the front door with the FileRef, as bytes.
    """
    vt = ot._to_virtual_tile(tile)
    if not vt.is_virtual():
        return bytes(vt.raster)
    if fref is None:
        return agg_core.Ref(vt)
    if (
        vt.clip_polygon is None
        and not vt.crs
        and not ot._has_pending(vt.metadata)
        and not ot._zarr_tiles.is_zarr_tile(vt)
    ):
        try:
            # the FileRef is kept with the member: a local copy it made lives as long as the object does
            return agg_core.Ref(
                dataclasses.replace(vt, path=str(fref.as_local_file())), hold=fref
            )
        except Exception:  # noqa: BLE001 - no local file: the FileRef reads it
            pass
    with ot._open(tile, file_ref=fref) as ds:
        return _dataset_to_gtiff_bytes(ds)


@_tile_udf(tiles=(), tile_arrays=(0,))
def _uf_merge(tiles, file_refs):
    """FILE-aware rst_merge: reads each input via its per-element FileRef.

    ``tiles`` is ARRAY<tile struct>; ``file_refs`` is a parallel ARRAY<FileRef|null>
    (same length) minted in the plan via F.transform.  Materialized elements have
    file_refs[i]=None (try_to_file on NULL returns NULL); they fall through to verbatim
    bytes to preserve the sort-key invariant (no re-encode of materialized tiles).
    """
    if not tiles:
        return None
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    frefs = list(file_refs) if file_refs else []
    while len(frefs) < len(tiles):
        frefs.append(None)

    spool, dropped = agg_core._MemberSpool(spill=False), 0
    try:
        for t, fref in zip(tiles, frefs):
            if t is None or _tile_is_empty(t):
                continue
            try:
                member = _file_ref_member(t, fref)
                # an unreadable member is skipped (and counted): the others are merged
                if not spool.add(member, drop_bytes=True, drop_refs=True):
                    dropped += 1
            except Exception:  # noqa: BLE001
                dropped += 1
        if not len(spool):
            return _array_without_members(tiles)
        try:
            new_bytes = spool.result()
        except (agg_core.MosaicTooLarge, agg_core.ReadCapRefused) as exc:
            return _serde.build_error_tile(str(exc), 0)
    finally:
        spool.close()
    tile = _serde.build_tile(new_bytes, "GTiff", 0)
    if dropped:
        tile["metadata"][
            "last_error"
        ] = f"gbx_rst_merge: skipped {dropped} corrupt input tile(s)"
    return tile


def _array_member_bytes(tile):
    """The GTiff bytes of one member of an array: a materialized member passes its ORIGINAL bytes verbatim (no
    re-encode); only a VIRTUAL one (path, no bytes) is materialized through the front door.
    """
    vt = ot._to_virtual_tile(tile)
    return ot.materialize_to_bytes(vt).raster if vt.is_virtual() else bytes(vt.raster)


def _group_udf(fn):
    """A tile UDF over a whole group (``ARRAY<tile>`` first, one tile out) whose rows cross the JVM <-> Python boundary
    as Arrow buffers on every runtime.

    ``gbx_rst_combine*(collect_list(tile))`` hands Python a group of N tiles of tens of MB as ONE row. A scalar
    (pickled) UDF makes the executor JVM pickle the rows on its heap (about 100 rows per pickle, copied as the buffer
    grows), and at the default shuffle width that exhausted the heap (JVM OutOfMemoryError, executors lost) over
    1000 groups x 2 tiles x 13 MB. Arrow keeps the same rows in off-heap buffers. On Spark 4.1+ it is the session's
    ``arrow`` form (an ``arrow_udf``: the members' integers exact); on Spark 4.0, which has no ``arrow_udf``, it is the
    Arrow-optimized row UDF (``arrow_row``), which restores a member's integers below 2**53 and refuses a larger cell id
    (see :func:`_exact_member`) rather than pickle the group. The tiles of every group of the task's partition still
    arrive in one batch (up to 10000 rows), so a group the executor cannot hold needs ``combine_by_key``, which streams
    a key's members.
    """
    return SessionTileUdf(
        fn, V2_TILE_SCHEMA, tiles=(), tile_arrays=(0,), fallback="arrow_row"
    )


# rst_combineavg: single ARRAY<tile struct> arg -> per-pixel mean tile.
# Mirrors gbx_rst_combineavg: NoData-aware per-pixel mean across the stack
# (reuses core.agg.combineavg_tiles). cellid follows the heavyweight rule —
# head's cellid if every element shares it, else -1.
def _combineavg_bytes(tiles):
    """Shared combineavg body: collect each input's GTiff bytes + resolve cellid.

    Materialized inputs pass their ORIGINAL bytes verbatim (no re-encode); only
    a VIRTUAL input (raster None) is materialized via the front-door. Returns
    ``(new_bytes, cellid, dropped)`` where ``dropped`` is the count of corrupt
    members skipped, or ``None`` on an empty/all-corrupt array."""
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    elems = [t for t in tiles if t is not None and not _tile_is_empty(t)]
    if not elems:
        return None
    # Validate openability before collecting: corrupt bytes are dropped here, not inside agg_core, which opens all
    # of them at once.
    rasters, good_elems, dropped = arrays_core.collect_members(
        elems, _array_member_bytes
    )
    if not rasters:
        return None
    cellid = arrays_core.shared_cellid([_tile_cellid(t) for t in good_elems])
    return agg_core.combineavg_tiles(rasters), cellid, dropped


@_group_udf
@_refusal_as_error_tile
def _combineavg_udf(tiles):
    if not tiles:
        return None
    result = _combineavg_bytes(tiles)
    if result is None:
        return _array_without_members(tiles)
    new_bytes, cellid, dropped = result
    tile = _serde.build_tile(new_bytes, "GTiff", cellid)
    if dropped:
        tile["metadata"][
            "last_error"
        ] = f"gbx_rst_combineavg: skipped {dropped} corrupt input tile(s)"
    return tile


@_group_udf
@_refusal_as_error_tile
def _combineavg_v2_udf(tiles, virtualize_dir, virtualize_prefix, materialize):
    if not tiles:
        return None
    result = _combineavg_bytes(tiles)
    if result is None:
        return _array_without_members(tiles)
    new_bytes, cellid, dropped = result
    row = _shaped_result_row(
        new_bytes, cellid, virtualize_dir, virtualize_prefix, materialize
    )
    if row is not None and dropped:
        row["metadata"][
            "last_error"
        ] = f"gbx_rst_combineavg: skipped {dropped} corrupt input tile(s)"
    return row


@_tile_udf(tiles=(), tile_arrays=(0,))
@_refusal_as_error_tile
def _uf_combineavg(tiles, file_refs):
    """FILE-aware rst_combineavg: reads each input via its per-element FileRef. A plain (row) UDF on purpose: its tiles
    are references (no bytes cross), and a FILE column's FileRef is a Python object the row transport builds.
    """
    if not tiles:
        return None
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    frefs = list(file_refs) if file_refs else []
    while len(frefs) < len(tiles):
        frefs.append(None)

    rasters = []
    good_elems = []
    dropped = 0
    for t, fref in zip(tiles, frefs):
        if t is None or _tile_is_empty(t):
            continue
        try:
            vt = ot._to_virtual_tile(t)
            if vt.is_virtual():
                with ot._open(t, file_ref=fref) as ds:
                    candidate = _dataset_to_gtiff_bytes(ds)
            else:
                candidate = bytes(vt.raster)
            with _serde.open_tile(
                candidate, gate=False
            ):  # a validity probe: the combine folds a group past the budget window by window
                pass
            rasters.append(candidate)
            good_elems.append(t)
        except Exception:  # noqa: BLE001
            dropped += 1
            continue

    if not rasters:
        return _array_without_members(tiles)
    cellids = {_tile_cellid(t) for t in good_elems}
    cellid = _tile_cellid(good_elems[0]) if len(cellids) == 1 else -1
    new_bytes = agg_core.combineavg_tiles(rasters)
    if new_bytes is None:
        return None
    tile = _serde.build_tile(new_bytes, "GTiff", cellid)
    if dropped:
        tile["metadata"][
            "last_error"
        ] = f"gbx_rst_combineavg: skipped {dropped} corrupt input tile(s)"
    return tile


# ---------------------------------------------------------------------------
# rst_combine{min,max,sum,count,median,stddev}: ARRAY<tile struct> -> tile.
# Mirrors gbx_rst_combine{min,max,median,sum,stddev,count}: per-pixel statistic
# across a stack of aligned tiles, NoData-aware (reuses agg_core.combine_*_tiles).
# Structure mirrors rst_combineavg: shared _bytes body + UDF wrappers + public API.
# ---------------------------------------------------------------------------


def _combine_stat_bytes(tiles, stat: str):
    """Shared body for the combine-family stats (mirrors _combineavg_bytes).

    Collects GTiff bytes from each non-empty, non-corrupt input tile, resolves
    cellid (shared if all match, else -1), then calls the stat-specific reducer.
    Returns ``(new_bytes, cellid, dropped)`` or ``None`` when all inputs are
    empty/corrupt.
    """
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    elems = [t for t in tiles if t is not None and not _tile_is_empty(t)]
    if not elems:
        return None
    # Validate openability before collecting: corrupt bytes are dropped here, not inside agg_core, which opens all
    # of them at once.
    rasters, good_elems, dropped = arrays_core.collect_members(
        elems, _array_member_bytes
    )
    if not rasters:
        return None
    cellid = arrays_core.shared_cellid([_tile_cellid(t) for t in good_elems])
    _reducer = {
        "min": agg_core.combine_min_tiles,
        "max": agg_core.combine_max_tiles,
        "sum": agg_core.combine_sum_tiles,
        "count": agg_core.combine_count_tiles,
        "median": agg_core.combine_median_tiles,
        "stddev": agg_core.combine_stddev_tiles,
    }[stat]
    new_bytes = _reducer(rasters)
    return new_bytes, cellid, dropped


def _make_combine_stat_udf(stat: str):
    """Factory that produces a ``_group_udf`` for the given stat."""

    @_refusal_as_error_tile
    def _udf(tiles):
        if not tiles:
            return None
        result = _combine_stat_bytes(tiles, stat)
        if result is None:
            return _array_without_members(tiles)
        new_bytes, cellid, dropped = result
        tile = _serde.build_tile(new_bytes, "GTiff", cellid)
        if dropped:
            tile["metadata"][
                "last_error"
            ] = f"gbx_rst_combine{stat}: skipped {dropped} corrupt input tile(s)"
        return tile

    _udf.__name__ = f"_combine{stat}_udf"
    return _group_udf(_udf)


def _make_combine_stat_v2_udf(stat: str):
    """Factory for the force-output (v2) variant of a combine-stat UDF."""

    @_refusal_as_error_tile
    def _v2_udf(tiles, virtualize_dir, virtualize_prefix, materialize):
        if not tiles:
            return None
        result = _combine_stat_bytes(tiles, stat)
        if result is None:
            return _array_without_members(tiles)
        new_bytes, cellid, dropped = result
        row = _shaped_result_row(
            new_bytes, cellid, virtualize_dir, virtualize_prefix, materialize
        )
        if row is not None and dropped:
            row["metadata"][
                "last_error"
            ] = f"gbx_rst_combine{stat}: skipped {dropped} corrupt input tile(s)"
        return row

    _v2_udf.__name__ = f"_combine{stat}_v2_udf"
    return _group_udf(_v2_udf)


# Module-level UDF objects for each stat (registered in _sql_tile_ops below).
_combinemin_udf = _make_combine_stat_udf("min")
_combinemax_udf = _make_combine_stat_udf("max")
_combinesum_udf = _make_combine_stat_udf("sum")
_combinecount_udf = _make_combine_stat_udf("count")
_combinemedian_udf = _make_combine_stat_udf("median")
_combinestddev_udf = _make_combine_stat_udf("stddev")

_combinemin_v2_udf = _make_combine_stat_v2_udf("min")
_combinemax_v2_udf = _make_combine_stat_v2_udf("max")
_combinesum_v2_udf = _make_combine_stat_v2_udf("sum")
_combinecount_v2_udf = _make_combine_stat_v2_udf("count")
_combinemedian_v2_udf = _make_combine_stat_v2_udf("median")
_combinestddev_v2_udf = _make_combine_stat_v2_udf("stddev")


# ---------------------------------------------------------------------------
# rst_align_to: warp a tile to match a reference tile's grid.
# Mirrors gbx_rst_align_to: nearest-neighbour resampling, output has exactly
# the same CRS, width, height, and geotransform as the reference tile.
# ---------------------------------------------------------------------------


def _align_to_bytes(tile, reference):
    """Shared align_to body: open both tiles and warp ``tile`` onto the grid of ``reference``.

    An unreadable or refused tile (either one), or ``tile`` over the read cap, is :class:`_UnreadableTile`. The
    reference gives only its CRS, size and transform, so it is opened for its header: no read cap applies to it.
    """
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    with _open_op(tile) as src, _open_op(reference, header=True) as ref:
        return warp.align_datasets(src, ref)


@_tile_udf(tiles=(0, 1))
@_tile_op(tiles=("reference",))
def _align_to_udf(tile, reference):
    new_bytes = _align_to_bytes(tile, reference)
    return _serde.build_tile(new_bytes, "GTiff", _tile_cellid(tile))


@_tile_udf(tiles=(0, 1))
@_tile_op(tiles=("reference",))
def _align_to_v2_udf(tile, reference, virtualize_dir, virtualize_prefix, materialize):
    new_bytes = _align_to_bytes(tile, reference)
    return _shaped_result_row(
        new_bytes, _tile_cellid(tile), virtualize_dir, virtualize_prefix, materialize
    )


# rst_chm: Canopy Height Model = clamp(align(DSM->DEM) - DEM, min=0).
# DSM is warped onto the DEM's grid; negative differences clamp to 0.
# NoData in either input propagates to the output.
# ---------------------------------------------------------------------------


@_tile_udf(tiles=(0, 1))
def _chm_udf(dsm_tile, dem_tile):
    if dsm_tile is None or dem_tile is None:
        return None
    empties = [_empty_tile_out(t) for t in (dsm_tile, dem_tile) if _tile_is_empty(t)]
    if empties:  # an error tile goes out as itself, so the upstream reason survives
        return next((e for e in empties if e is not None), None)
    try:
        vt_dsm = ot._to_virtual_tile(dsm_tile)
        dsm_bytes = (
            ot.materialize_to_bytes(vt_dsm).raster
            if vt_dsm.is_virtual()
            else bytes(vt_dsm.raster)
        )
        vt_dem = ot._to_virtual_tile(dem_tile)
        dem_bytes = (
            ot.materialize_to_bytes(vt_dem).raster
            if vt_dem.is_virtual()
            else bytes(vt_dem.raster)
        )
        new_bytes = chm_core.chm_engine(dsm_bytes, dem_bytes)
    except (MemoryError, RecursionError, chm_core.EngineUnavailable):
        raise
    except (
        Exception
    ) as exc:  # noqa: BLE001 - a tile that cannot be read or aligned is data
        return _serde.build_error_tile(str(exc), _tile_cellid(dsm_tile))
    if new_bytes is None:
        return None
    return _serde.build_tile(new_bytes, "GTiff", _tile_cellid(dsm_tile))


# rst_frombands: single ARRAY<single-band tile> arg -> multi-band tile.
# Mirrors gbx_rst_frombands: array ORDER is band order (element 0 -> band 1).
# Reuses core.agg.frombands_tiles by pairing each element with its 0-based
# position as the band_index, so the reducer's ascending sort preserves order.
def _frombands_bytes(bands):
    """Shared frombands body: pair each input's GTiff bytes with its 0-based
    position (band index), assemble, resolve cellid.

    Materialized inputs pass their ORIGINAL bytes verbatim (no re-encode); only
    a VIRTUAL input (raster None) is materialized via the front-door. Returns
    ``(new_bytes, cellid, dropped)`` where ``dropped`` is the count of corrupt
    members skipped, or ``None`` on an empty/all-corrupt array."""
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    # Validate openability before collecting: corrupt bytes are dropped here, not inside agg_core, which opens all of
    # them at once. Each member is paired with its 0-based position in the array (its band index).
    members = [
        (i, t) for i, t in enumerate(bands) if not (t is None or _tile_is_empty(t))
    ]
    rasters, kept, dropped = arrays_core.collect_members(
        members, lambda it: _array_member_bytes(it[1])
    )
    indexed = [(i, raster) for (i, _), raster in zip(kept, rasters)]
    first_good = kept[0][1] if kept else None
    if not indexed:
        return None
    cellid = _tile_cellid(first_good) if first_good is not None else 0
    return agg_core.frombands_tiles(indexed), cellid, dropped


@_tile_udf(tiles=(), tile_arrays=(0,))
@_refusal_as_error_tile
def _frombands_udf(bands):
    if not bands:
        return None
    result = _frombands_bytes(bands)
    if result is None:
        return _array_without_members(bands)
    new_bytes, cellid, dropped = result
    tile = _serde.build_tile(new_bytes, "GTiff", cellid)
    if dropped:
        tile["metadata"][
            "last_error"
        ] = f"gbx_rst_frombands: skipped {dropped} corrupt input tile(s)"
    return tile


@_tile_udf(tiles=(), tile_arrays=(0,))
@_refusal_as_error_tile
def _frombands_v2_udf(bands, virtualize_dir, virtualize_prefix, materialize):
    if not bands:
        return None
    result = _frombands_bytes(bands)
    if result is None:
        return _array_without_members(bands)
    new_bytes, cellid, dropped = result
    row = _shaped_result_row(
        new_bytes, cellid, virtualize_dir, virtualize_prefix, materialize
    )
    if row is not None and dropped:
        row["metadata"][
            "last_error"
        ] = f"gbx_rst_frombands: skipped {dropped} corrupt input tile(s)"
    return row


@_tile_udf(tiles=(), tile_arrays=(0,))
@_refusal_as_error_tile
def _uf_frombands(bands, file_refs):
    """FILE-aware rst_frombands: reads each input via its per-element FileRef.

    ``bands`` is ARRAY<tile struct>; ``file_refs`` is a parallel ARRAY<FileRef|null>
    (same length) minted in the plan via F.transform.  Materialized elements have
    file_refs[i]=None (try_to_file on NULL returns NULL); they fall through to verbatim
    bytes to preserve the sort-key invariant (no re-encode of materialized tiles).
    """
    if not bands:
        return None
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    frefs = list(file_refs) if file_refs else []
    while len(frefs) < len(bands):
        frefs.append(None)

    indexed = []
    dropped = 0
    first_good = None
    for i, (t, fref) in enumerate(zip(bands, frefs)):
        if t is None or _tile_is_empty(t):
            continue
        try:
            vt = ot._to_virtual_tile(t)
            if vt.is_virtual():
                with ot._open(t, file_ref=fref) as ds:
                    candidate = _dataset_to_gtiff_bytes(ds)
            else:
                candidate = bytes(vt.raster)
            with _serde.open_tile(
                candidate, gate=False
            ):  # a validity probe: the decode gates
                pass
            indexed.append((i, candidate))
            if first_good is None:
                first_good = t
        except Exception:  # noqa: BLE001
            dropped += 1
            continue

    if not indexed:
        return _array_without_members(bands)
    cellid = _tile_cellid(first_good) if first_good is not None else 0
    new_bytes = agg_core.frombands_tiles(indexed)
    tile = _serde.build_tile(new_bytes, "GTiff", cellid)
    if dropped:
        tile["metadata"][
            "last_error"
        ] = f"gbx_rst_frombands: skipped {dropped} corrupt input tile(s)"
    return tile


# --- Tier 1d: tile-returning edit UDFs -------------------------------------
def _read_cutline(geom_wkb, clip_crs):
    """The cutline geometry of a clip (``None`` for an empty one), with its CRS checked.

    A cutline that cannot be read, or a ``clip_crs`` that names no CRS, is data the tile cannot be clipped by:
    the tile's error tile with the reason, not a failed task.
    """
    import shapely

    from databricks.labs.gbx._geom import parse_geom
    from databricks.labs.gbx.pyrx.core.crs import resolve_source_crs

    try:
        geom = parse_geom(geom_wkb)
        if geom is not None:
            resolve_source_crs(shapely.get_srid(geom), crs=clip_crs)
    except Exception as exc:
        raise _UnreadableTile(
            f"gbx_rst_clip: the cutline cannot be used: {exc}"
        ) from exc
    return geom


def _clip_bytes(tile, geom_wkb, all_touched, clip_crs=None):
    """Shared clip body: open the (virtual or materialized) tile, clip to the
    parsed cutline, return the clipped GTiff bytes (or None on no-overlap).

    ``clip_crs`` is a source-CRS override for a plain WKB/WKT cutline (int SRID or
    CRS string incl. ESRI/WKT); an EWKB/EWKT embedded SRID wins per-geom."""
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    # The parsed cutline keeps the SRID (EWKT/EWKB carry it) so clip_to_geom can
    # reproject it to the raster CRS.
    geom = _read_cutline(geom_wkb, clip_crs)
    if geom is None:
        return None
    with _open_op(tile) as ds:
        return edit.clip_to_geom(ds, geom, bool(all_touched), geom_crs=clip_crs)


@_tile_udf
@_tile_op("geom_wkb", "all_touched")
def _clip_udf(tile, geom_wkb, all_touched, clip_crs=None):
    new_bytes = _clip_bytes(tile, geom_wkb, all_touched, clip_crs)
    if new_bytes is None:
        # Cutline does not overlap the raster -> null tile (no crash), mirroring
        # heavy GDAL Warp -cutline producing an empty result.
        return None
    return _serde.build_tile(new_bytes, "GTiff", _tile_cellid(tile))


@_tile_udf
@_tile_op("geom_wkb", "all_touched")
def _clip_v2_udf(
    tile,
    geom_wkb,
    all_touched,
    clip_crs,
    virtualize_dir,
    virtualize_prefix,
    materialize,
):
    # Force-output variant (Python API only): same clip math, but the produced
    # bytes are shaped via shape_output. Returns the 9-field v2 tile envelope.
    new_bytes = _clip_bytes(tile, geom_wkb, all_touched, clip_crs)
    return _shaped_result_row(
        new_bytes, _tile_cellid(tile), virtualize_dir, virtualize_prefix, materialize
    )


@_tile_udf
@_tile_op("geom_wkb", "all_touched")
def _uf_clip(tile, file_ref, geom_wkb, all_touched, clip_crs):
    """FILE-aware clip: reads the input tile through ``file_ref``, then clips.

    The explicit cutline is applied AFTER the tile bytes are read (it is not a tile-level
    ``clip_polygon``).
    """
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    geom = _read_cutline(geom_wkb, clip_crs)
    if geom is None:
        return None
    with _open_op(tile, file_ref=file_ref) as ds:
        new_bytes = edit.clip_to_geom(ds, geom, bool(all_touched), geom_crs=clip_crs)
    if new_bytes is None:
        return None
    return _serde.build_tile(new_bytes, "GTiff", _tile_cellid(tile))


def _build_clip_v2_udf(grid_dirs):
    """Force-output clip UDF factory: captures grid_dirs at build time → pickled."""
    from databricks.labs.gbx.pyrx import _env

    @_tile_udf
    @_tile_op("geom_wkb", "all_touched")
    def _udf(
        tile,
        geom_wkb,
        all_touched,
        clip_crs,
        virtualize_dir,
        virtualize_prefix,
        materialize,
    ):
        _env.configure_gdal_env(extra_proj_dirs=grid_dirs)
        new_bytes = _clip_bytes(tile, geom_wkb, all_touched, clip_crs)
        return _shaped_result_row(
            new_bytes,
            _tile_cellid(tile),
            virtualize_dir,
            virtualize_prefix,
            materialize,
        )

    return _udf


def _build_clip_sql_udf(grid_dirs):
    """SQL-registered (no file_ref) clip UDF factory: captures grid_dirs."""
    from databricks.labs.gbx.pyrx import _env

    @_tile_udf
    @_tile_op("geom_wkb", "all_touched")
    def _udf(tile, geom_wkb, all_touched, clip_crs=None):
        _env.configure_gdal_env(extra_proj_dirs=grid_dirs)
        new_bytes = _clip_bytes(tile, geom_wkb, all_touched, clip_crs)
        if new_bytes is None:
            return None
        return _serde.build_tile(new_bytes, "GTiff", _tile_cellid(tile))

    return _udf


def _update_type_bytes(tile, new_type, file_ref=None):
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    with _open_op(tile, file_ref=file_ref) as ds:
        return edit.update_type(ds, str(new_type))


def _check_update_type(*, new_type, **_):
    edit.gdal_type(new_type)


@_tile_udf
@_tile_op("new_type", check=_check_update_type)
def _update_type_udf(tile, new_type):
    new_bytes = _update_type_bytes(tile, new_type)
    return _serde.build_tile(new_bytes, "GTiff", _tile_cellid(tile))


@_tile_udf
@_tile_op("new_type", check=_check_update_type)
def _update_type_v2_udf(tile, new_type, virtualize_dir, virtualize_prefix, materialize):
    new_bytes = _update_type_bytes(tile, new_type)
    return _shaped_result_row(
        new_bytes, _tile_cellid(tile), virtualize_dir, virtualize_prefix, materialize
    )


@_tile_udf
@_tile_op("new_type", check=_check_update_type)
def _uf_update_type(tile, file_ref, new_type):
    new_bytes = _update_type_bytes(tile, new_type, file_ref=file_ref)
    return _serde.build_tile(new_bytes, "GTiff", _tile_cellid(tile))


def _init_nodata_row(tile, file_ref=None):
    """The ``rst_initnodata`` result: a virtual tile records a pending instruction and stays virtual (no pixel
    read, ``file_ref`` unused); a materialized one is edited now."""
    vt = ot._to_virtual_tile(tile)
    if vt.is_virtual():
        md = dict(vt.metadata or {})
        md.setdefault(ot.PENDING_NODATA, ot.PENDING_NODATA_AUTO)
        vt.metadata = md
        return vt.to_row()
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    with _open_op(tile, file_ref=file_ref) as ds:
        new_bytes = edit.init_nodata(ds)
    # materialized inputs carry no pending_* keys (invariant), so metadata is already clean
    return VirtualTile(
        cellid=_tile_cellid(tile), raster=new_bytes, metadata=dict(vt.metadata or {})
    ).to_row()


def _init_nodata_bytes(tile):
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    with _open_op(tile) as ds:
        return edit.init_nodata(ds)


@_tile_udf
@_tile_op()
def _init_nodata_udf(tile):
    return _init_nodata_row(tile)


@_tile_udf
@_tile_op()
def _init_nodata_v2_udf(tile, virtualize_dir, virtualize_prefix, materialize):
    new_bytes = _init_nodata_bytes(tile)
    return _shaped_result_row(
        new_bytes, _tile_cellid(tile), virtualize_dir, virtualize_prefix, materialize
    )


@_tile_udf
@_tile_op()
def _uf_initnodata(tile, file_ref):
    """FILE-aware rst_initnodata (a virtual tile: a pending instruction; ``file_ref`` unused)."""
    return _init_nodata_row(tile, file_ref=file_ref)


# --- Tier 1d6: operations UDFs (tryopen, setsrid, band, asformat, ----------
# buildoverviews, sample) ----------------------------------------------------
@_tile_udf(returns=BooleanType())
def _tryopen_udf(tile):
    if _tile_is_empty(tile):
        return False
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    # Virtual-aware: a materialized tile validates its bytes directly; a virtual
    # tile is proven openable through the front-door (any failure -> False).
    vt = ot._to_virtual_tile(tile)
    if not vt.is_virtual():
        return ops_core.try_open(bytes(vt.raster))
    try:
        with ot._open(vt):
            return True
    except Exception:
        return False


def _setsrid_bytes(tile, srid, file_ref=None):
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    with _open_op(tile, file_ref=file_ref) as ds:
        return edit.set_srid(ds, int(srid))


def _check_srid(*, srid, **_):
    """``rst_setsrid``'s SRID: not negative, and a positive one an EPSG or ESRI code; ``0`` clears the CRS."""
    s = int(srid)
    if s < 0:
        raise ValueError(f"rst_setsrid: SRID must be >= 0; got {s}")
    if s > 0:
        from databricks.labs.gbx.pyrx.core.crs import resolve_crs

        try:
            resolve_crs(s)
        except (
            Exception
        ) as exc:  # noqa: BLE001 - whatever the resolver says, the SRID is the offender
            raise ValueError(
                f"rst_setsrid: SRID {s} is neither an EPSG nor an ESRI code"
            ) from exc


def _setsrid_row(tile, srid, file_ref=None):
    """The ``rst_setsrid`` result: a virtual tile records a pending instruction and stays virtual (``0``, which
    clears the CRS, cannot be recorded: that tile is read now); a materialized one is stamped now.
    """
    vt = ot._to_virtual_tile(tile)
    s = int(srid)
    if vt.is_virtual() and s > 0:
        md = dict(vt.metadata or {})
        md[ot.PENDING_SRID] = str(s)
        # Remove any stale pending_crs so this int SRID is the sole authority
        # (mirrors _setcrs_udf popping pending_srid). Without this, a prior
        # rst_setcrs's pending_crs would supersede and silently ignore this call.
        md.pop(ot.PENDING_CRS, None)
        vt.metadata = md
        return vt.to_row()
    new_bytes = _setsrid_bytes(tile, s, file_ref=file_ref)
    # a materialized tile carries no pending_* keys (invariant); a virtual one just read had them consumed
    return VirtualTile(
        cellid=_tile_cellid(tile),
        raster=new_bytes,
        metadata=ot._without_pending(vt.metadata),
    ).to_row()


@_tile_udf
@_tile_op("srid", check=_check_srid)
def _setsrid_udf(tile, srid):
    return _setsrid_row(tile, srid)


@_tile_udf
@_tile_op("srid", check=_check_srid)
def _setsrid_v2_udf(tile, srid, virtualize_dir, virtualize_prefix, materialize):
    new_bytes = _setsrid_bytes(tile, srid)
    return _shaped_result_row(
        new_bytes, _tile_cellid(tile), virtualize_dir, virtualize_prefix, materialize
    )


@_tile_udf
@_tile_op("srid", check=_check_srid)
def _uf_setsrid(tile, file_ref, srid):
    """FILE-aware rst_setsrid (pending-instruction path for virtual tiles)."""
    return _setsrid_row(tile, srid, file_ref=file_ref)


# --- rst_setcrs: string-taking CRS relabel (pending-instruction on virtual) --
def _setcrs_bytes(tile, crs_value, file_ref=None):
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    with _open_op(tile, file_ref=file_ref) as ds:
        return edit.set_crs(ds, str(crs_value))


def _check_crs(*, crs_value, **_):
    """``rst_setcrs``'s CRS: one the resolver reads (an authority code, WKT, PROJ4, an integer string)."""
    from databricks.labs.gbx.pyrx.core.crs import resolve_crs

    try:
        resolve_crs(str(crs_value))
    except (
        Exception
    ) as exc:  # noqa: BLE001 - whatever the resolver says, the CRS is the offender
        raise ValueError(
            f"rst_setcrs: {str(crs_value)[:120]!r} is not a CRS: {exc}"
        ) from exc


def _setcrs_row(tile, crs_value, file_ref=None):
    """The ``rst_setcrs`` result: a virtual tile records a pending instruction and stays virtual; a
    materialized one is stamped now."""
    from databricks.labs.gbx.core.crs import crs_to_exact_canonical, resolve_crs

    vt = ot._to_virtual_tile(tile)
    if vt.is_virtual():
        md = dict(vt.metadata or {})
        md[ot.PENDING_CRS] = crs_to_exact_canonical(resolve_crs(str(crs_value)))
        # Remove any stale pending_srid so the canonical CRS string is sole authority.
        md.pop(ot.PENDING_SRID, None)
        vt.metadata = md
        return vt.to_row()
    new_bytes = _setcrs_bytes(tile, crs_value, file_ref=file_ref)
    return VirtualTile(
        cellid=_tile_cellid(tile), raster=new_bytes, metadata=dict(vt.metadata or {})
    ).to_row()


@_tile_udf
@_tile_op("crs_value", check=_check_crs)
def _setcrs_udf(tile, crs_value):
    return _setcrs_row(tile, crs_value)


@_tile_udf
@_tile_op("crs_value", check=_check_crs)
def _uf_setcrs(tile, file_ref, crs_value):
    """FILE-aware rst_setcrs (pending-instruction path for virtual tiles)."""
    return _setcrs_row(tile, crs_value, file_ref=file_ref)


# --- rst_transformcrs: string-taking reproject (non-EPSG targets) -------------
def _transformcrs_bytes(tile, crs_value, file_ref=None):
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    target = str(crs_value)
    # A virtual tile that is only a window of a file is warped from the file itself: the window is
    # not read whole, encoded as GeoTIFF and opened again first (see ot.with_plain_window)
    warped = ot.with_plain_window(
        tile,
        file_ref,
        lambda src, window: warp.reproject_to_crs(src, target, window=window),
    )
    if warped is not ot.NOT_PLAIN:
        return warped
    with ot._open(tile, file_ref=file_ref) as ds:
        return warp.reproject_to_crs(ds, target)


def _transformcrs_tile(tile, crs_value, file_ref=None, grid_dirs=None):
    """One reprojected tile row, or an error tile when the reprojection fails.

    An unreadable tile or an unparseable CRS is data, not a task failure: every route
    (SQL and Column API) returns the error tile the JVM tier returns
    (RST_ErrorHandler.safeEval), with the reason under metadata['last_error']. Like the
    JVM's NonFatal, resource exhaustion is not data: a MemoryError or RecursionError fails
    the task so it can be retried, instead of becoming an error tile.
    """
    try:
        if grid_dirs is not None:
            from databricks.labs.gbx.pyrx import _env

            _env.configure_gdal_env(extra_proj_dirs=grid_dirs)
        new_bytes = _transformcrs_bytes(tile, crs_value, file_ref=file_ref)
        if new_bytes is None:
            return None
        return VirtualTile(
            cellid=_tile_cellid(tile), raster=new_bytes, metadata={}
        ).to_row()
    except (MemoryError, RecursionError):
        raise
    except Exception as e:  # noqa: BLE001
        return _serde.build_error_tile(f"gbx_rst_transformcrs: {e}", _tile_cellid(tile))


def _empty_tile_out(tile):
    """What a function returns for a tile with neither raster nor path.

    An error tile goes out unchanged, so the upstream reason survives every step, as it does on the
    JVM tier; any other empty tile is NULL.
    """
    return _error_tile_of(tile)


def _empty_tile_rows(tile, who):
    """The rows a tile generator emits for a tile with neither raster nor path (call it when
    :func:`_tile_is_empty`); the generator form of :func:`_empty_tile_out`.

    NULL has nothing to split: no rows, as ``explode(NULL)`` gives. An error tile comes out as itself,
    so the upstream reason survives; any other empty tile is one error tile naming *who*.
    """
    if tile is None:
        return []
    err = _error_tile_of(tile)
    return (
        [err]
        if err is not None
        else [_serde.build_error_tile(f"{who}: empty or unreadable tile")]
    )


@_tile_udf
def _transformcrs_udf(tile, crs_value):
    if crs_value is None:
        return None
    if _tile_is_empty(tile):
        return _empty_tile_out(tile)
    return _transformcrs_tile(tile, crs_value)


@_tile_udf
def _uf_transformcrs(tile, file_ref, crs_value):
    if crs_value is None:
        return None
    if _tile_is_empty(tile):
        return _empty_tile_out(tile)
    return _transformcrs_tile(tile, crs_value, file_ref=file_ref)


def _build_uf_transformcrs(grid_dirs):
    """FILE-aware transformcrs UDF factory: captures grid_dirs at build time → pickled."""

    @_tile_udf
    def _udf(tile, file_ref, crs_value):
        if crs_value is None:
            return None
        if _tile_is_empty(tile):
            return _empty_tile_out(tile)
        return _transformcrs_tile(
            tile, crs_value, file_ref=file_ref, grid_dirs=grid_dirs
        )

    return _udf


def _build_transformcrs_sql_udf(grid_dirs):
    """SQL-registered (no file_ref) transformcrs UDF factory: captures grid_dirs."""

    @_tile_udf
    def _udf(tile, crs_value):
        if crs_value is None:
            return None
        if _tile_is_empty(tile):
            return _empty_tile_out(tile)
        return _transformcrs_tile(tile, crs_value, grid_dirs=grid_dirs)

    return _udf


def _band_bytes(tile, band_index):
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    with _open_op(tile) as ds:
        return edit.band(ds, int(band_index))


def _check_band(*, band_index, **_):
    b = int(band_index)
    if b < 1:
        raise ValueError(f"rst_band: band_index {b} out of range (>=1)")


@_tile_udf
@_tile_op("band_index", check=_check_band)
def _band_udf(tile, band_index):
    vt = ot._to_virtual_tile(tile)
    b = int(band_index)
    if vt.is_virtual():
        # Guard: stacking a second band-select on a tile that already carries
        # pending_bands would silently compose indices or error with a confusing
        # out-of-range message.  Raise an explicit error instead.
        if ot.PENDING_BANDS in (vt.metadata or {}):
            raise ValueError(
                "rst_band: tile already has a pending band selection; "
                "materialize before selecting again"
            )
        md = dict(vt.metadata or {})
        md[ot.PENDING_BANDS] = str(b)
        vt.metadata = md
        return vt.to_row()
    # materialized: apply eagerly to bytes, emit v2
    # materialized inputs carry no pending_* keys (invariant), so metadata is already clean
    new_bytes = _band_bytes(tile, b)
    return VirtualTile(
        cellid=_tile_cellid(tile), raster=new_bytes, metadata=dict(vt.metadata or {})
    ).to_row()


@_tile_udf
@_tile_op("band_index", check=_check_band)
def _band_v2_udf(tile, band_index, virtualize_dir, virtualize_prefix, materialize):
    new_bytes = _band_bytes(tile, band_index)
    return _shaped_result_row(
        new_bytes, _tile_cellid(tile), virtualize_dir, virtualize_prefix, materialize
    )


def _asformat_bytes(tile, new_format):
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    with _open_op(tile) as ds:
        return ops_core.as_format(ds, str(new_format))


def _check_asformat(*, new_format, **_):
    ops_core.driver_name(new_format)


@_tile_udf
@_tile_op("new_format", check=_check_asformat)
def _asformat_udf(tile, new_format):
    new_bytes = _asformat_bytes(tile, new_format)
    # metadata.driver is the driver the bytes open as (COG opens as GTiff).
    return _serde.build_tile(
        new_bytes, ops_core.written_driver(new_format), _tile_cellid(tile)
    )


@_tile_udf
@_tile_op("new_format", check=_check_asformat)
def _asformat_v2_udf(tile, new_format, virtualize_dir, virtualize_prefix, materialize):
    new_bytes = _asformat_bytes(tile, new_format)
    return _shaped_result_row(
        new_bytes, _tile_cellid(tile), virtualize_dir, virtualize_prefix, materialize
    )


def _buildoverviews_bytes(tile, levels, resampling):
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    resamp = "average" if resampling is None else str(resampling)
    with _open_op(tile) as ds:
        return ops_core.build_overviews(ds, list(levels), resamp)


def _check_overviews(*, levels, resampling=None, **_):
    ops_core.check_overview_args(levels, resampling)


@_tile_udf
@_tile_op("levels", check=_check_overviews)
def _buildoverviews_udf(tile, levels, resampling="average"):
    new_bytes = _buildoverviews_bytes(tile, levels, resampling)
    return _serde.build_tile(new_bytes, "GTiff", _tile_cellid(tile))


@_tile_udf
@_tile_op("levels", check=_check_overviews)
def _buildoverviews_v2_udf(
    tile, levels, resampling, virtualize_dir, virtualize_prefix, materialize
):
    new_bytes = _buildoverviews_bytes(tile, levels, resampling)
    return _shaped_result_row(
        new_bytes, _tile_cellid(tile), virtualize_dir, virtualize_prefix, materialize
    )


@_tile_udf(returns=ArrayType(DoubleType()))
def _sample_udf(tile, geom_wkb, crs=None):
    # PIXEL accessor: needs pixels, so use the virtual-aware _tile_is_empty guard
    # (a virtual tile has raster None but a path -> NOT empty). A bytes-only guard
    # would drop a virtual input before ever reading it. ot.open_tile_points reads
    # only the pixel at the point from a virtual tile's source (opened once per
    # task), not its whole window: decoding and re-encoding the window per call
    # cost about a second a point on an hourly global GeoTIFF on Databricks.
    if _tile_is_empty(tile) or geom_wkb is None:
        return None
    from databricks.labs.gbx._geom import parse_geom
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    # parse_geom keeps the SRID (EWKT/EWKB carry it) so ops_core.sample can
    # reproject the point to the raster CRS, mirroring heavy intent. `crs` is a
    # source-CRS override for a plain WKB/WKT point (ignored when EWKB carries one).
    geom = parse_geom(geom_wkb)
    if geom is None:
        return None
    with ot.open_tile_points(tile) as ds:
        return ops_core.sample(ds, geom, geom_crs=crs)


def _parse_point_array(points, parse_geom):
    """The geometries of an array of WKB / EWKB or of WKT / EWKT (None for a NULL or empty element), parsed in one shapely call
    where every element is bytes, text with no ``SRID=`` prefix, or a native GEOMETRY / GEOGRAPHY value; any other array
    (EWKT, a mix) element by element with ``parse_geom``. The batch call is half the time of a call per element on 200,000
    points.
    """
    import numpy as np
    import shapely

    from databricks.labs.gbx._geom import native_value

    items = list(points)
    kinds = {type(p) for p in items if p is not None}
    if kinds and kinds <= {bytes, bytearray}:
        arr = np.array(
            [None if p is None or not len(p) else bytes(p) for p in items], dtype=object
        )
        return list(shapely.from_wkb(arr))
    if kinds and not kinds & {str, bytes, bytearray}:
        # native GEOMETRY / GEOGRAPHY values ({srid, wkb}): one from_wkb over the WKBs, one set_srid over the SRIDs
        native = [None if p is None else native_value(p) for p in items]
        if all(n is not None for n, p in zip(native, items) if p is not None):
            wkbs = np.array(
                [None if n is None or n[0] is None else bytes(n[0]) for n in native],
                dtype=object,
            )
            srids = np.array([0 if n is None else int(n[1] or 0) for n in native])
            geoms = shapely.from_wkb(wkbs)
            has = srids > 0
            if has.any():
                geoms[has] = shapely.set_srid(geoms[has], srids[has])
            return list(geoms)
    if kinds == {str} and not any(
        p.lstrip()[:5].upper() == "SRID=" for p in items if p is not None
    ):
        arr = np.array(
            [None if p is None or not p.strip() else p for p in items], dtype=object
        )
        return list(shapely.from_wkt(arr))
    return [parse_geom(p) for p in items]


@_tile_udf(returns=ArrayType(ArrayType(DoubleType())))
def _samplepoints_udf(tile, points_array, crs=None):
    # One call for all the points of a tile: the tile is opened once (ot.open_tile_points, as rst_sample) and the
    # pixels are read once for dense points, else once per block that holds a point (ops_core.sample_points). Element i is what rst_sample gives
    # for point i. RUST-REVISIT: the per-point Python here is the parse and the list build; the pixel work is GDAL's
    # decode and numpy indexing (see the register, rst_samplepoints).
    if tile is None or points_array is None:
        return None
    if len(points_array) == 0:
        return []  # nothing to read: the tile is not opened (as on Unity Catalog)
    if _tile_is_empty(tile):
        return None
    from databricks.labs.gbx._geom import parse_geom
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    geoms = _parse_point_array(points_array, parse_geom)
    with ot.open_tile_points(tile) as ds:
        return ops_core.sample_points(ds, geoms, geom_crs=crs)


def _proximity_bytes(tile, target_values, distunits, max_distance):
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    units = "GEO" if distunits is None else str(distunits)
    tv = None if target_values is None else str(target_values)
    md = None if max_distance is None else float(max_distance)
    with _open_op(tile) as ds:
        return analysis_core.proximity(ds, tv, units, md)


@_tile_udf
@_tile_op(check=analysis_core.check_proximity)
def _proximity_udf(tile, target_values=None, distunits="GEO", max_distance=None):
    new_bytes = _proximity_bytes(tile, target_values, distunits, max_distance)
    return _serde.build_tile(new_bytes, "GTiff", _tile_cellid(tile))


@_tile_udf
@_tile_op(check=analysis_core.check_proximity)
def _proximity_v2_udf(
    tile,
    target_values,
    distunits,
    max_distance,
    virtualize_dir,
    virtualize_prefix,
    materialize,
):
    new_bytes = _proximity_bytes(tile, target_values, distunits, max_distance)
    return _shaped_result_row(
        new_bytes, _tile_cellid(tile), virtualize_dir, virtualize_prefix, materialize
    )


def _path_is_unreachable(tile) -> bool:
    """True for a path-backed tile whose local file is not there (a UC Volume path that has not caught up). Like
    the non-GDAL ``OSError`` that :func:`_open_op` lets through, it is not a tile whose bytes GDAL cannot read.
    A path this cannot test (a remote or ``/vsi`` path) is not called unreachable.
    """
    try:
        vt = ot._to_virtual_tile(tile)
    except Exception:  # noqa: BLE001 - a tile of no known shape has no path to test
        return False
    path = vt.path
    if vt.raster is not None or not path:
        return False
    if path.startswith("file:"):
        path = "/" + path[len("file:") :].lstrip("/")
    if "://" in path or path.startswith("/vsi") or path.startswith("dbfs:"):
        return False
    return not os.path.exists(path)


@contextlib.contextmanager
def _open_or_none(tile):
    """The tile's dataset, or None when its bytes are not a raster GDAL can read (a function that returns an array
    gives NULL for it). A refusal by the read cap or the driver policy is no such case and raises.
    """
    from rasterio.errors import RasterioIOError

    cm = ot._open(tile)
    try:
        ds = cm.__enter__()
    except RasterioIOError:
        if _path_is_unreachable(tile):  # not corrupt bytes: Spark retries the task
            raise
        yield None
        return
    try:
        yield ds
    finally:
        cm.__exit__(None, None, None)


# rst_isoband: tile + breaks (ARRAY<DOUBLE>) ->
# ARRAY<struct(geom_wkb BINARY, band INT, lower DOUBLE, upper DOUBLE)>
_ISOBAND_SCHEMA = ArrayType(
    StructType(
        [
            StructField("geom_wkb", BinaryType(), nullable=True),
            StructField("band", IntegerType(), nullable=True),
            StructField("lower", DoubleType(), nullable=True),
            StructField("upper", DoubleType(), nullable=True),
        ]
    )
)


@_tile_udf(returns=_ISOBAND_SCHEMA)
def _isoband_udf(tile, breaks):
    if breaks is not None:  # a PARAMETER error, as in the JVM: checked before the tile
        features.check_breaks(breaks)
    if _tile_is_empty(tile):
        return None
    if not breaks:
        return None
    with _open_or_none(tile) as ds:
        return None if ds is None else features.isoband(ds, breaks)


def _cog_convert_bytes(tile, compression, blocksize, overview_resampling):
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    comp = "AUTO" if compression is None else str(compression)
    bs = 512 if blocksize is None else int(blocksize)
    resamp = "AVERAGE" if overview_resampling is None else str(overview_resampling)
    with _open_op(tile) as ds:
        return analysis_core.cog_convert(ds, comp, bs, resamp)


def _check_cog_convert(
    *, compression=None, blocksize=None, overview_resampling=None, **_
):
    analysis_core.check_cog_args(
        "AUTO" if compression is None else compression,
        512 if blocksize is None else blocksize,
        "AVERAGE" if overview_resampling is None else overview_resampling,
    )


@_tile_udf
@_tile_op(check=_check_cog_convert)
def _cog_convert_udf(
    tile, compression="AUTO", blocksize=512, overview_resampling="AVERAGE"
):
    new_bytes = _cog_convert_bytes(tile, compression, blocksize, overview_resampling)
    # COG is a GTiff variant on disk; downstream readers see driver "GTiff".
    return _serde.build_tile(new_bytes, "GTiff", _tile_cellid(tile))


@_tile_udf
@_tile_op(check=_check_cog_convert)
def _cog_convert_v2_udf(
    tile,
    compression,
    blocksize,
    overview_resampling,
    virtualize_dir,
    virtualize_prefix,
    materialize,
):
    new_bytes = _cog_convert_bytes(tile, compression, blocksize, overview_resampling)
    return _shaped_result_row(
        new_bytes, _tile_cellid(tile), virtualize_dir, virtualize_prefix, materialize
    )


def _light_rst_transformcrs(
    tile: ColLike,
    target_crs: ColLike,
) -> Column:
    """The light Column composition of ``gbx_rst_transformcrs`` (the bench's light form and the
    light tests). The Python API is ``databricks.labs.gbx.rasterx.functions.rst_transformcrs``.

    Reproject the raster to a string-given target CRS.

    Accepts int EPSG, an int-castable string, an authority string (``"EPSG:3857"``,
    ``"ESRI:54008"``), WKT, PROJJSON or PROJ4 (never a file name or URL, and no grid
    named by path).  Unlike ``rst_transform`` (int EPSG only)
    this supports non-EPSG targets such as ESRI codes or custom projections.

    Pixel-producing: always materializes (a new reprojected tile is emitted).

    Args:
        tile: Tile struct column.
        target_crs: Target CRS descriptor — int EPSG, int-castable string,
              authority string, WKT, or PROJ4.

    Returns:
        Tile reprojected to the target CRS.
    """
    from databricks.labs.gbx.core import proj_grids
    from databricks.labs.gbx.pyrx._file_ref import file_ref_arg

    _grid_dirs = tuple(proj_grids.get_registered_dirs())
    tc = _col(tile)
    return _build_uf_transformcrs(_grid_dirs)(
        tc, file_ref_arg(tc), _crs_col(target_crs)
    )


def _tower_window_paths(tile_map, x0, y0, tile_m, radius):
    """A function (x, y) -> the sorted DSM tile paths in reach of a tower, or None for a tower that stands on
    no tile (it is outside the DSM, or in a grid cell the manifest has no tile for) or has no usable coordinate.
    """

    def window_paths(obs_x, obs_y):
        import math

        from databricks.labs.gbx.pyrx.core.tiling import tile_range

        if obs_x is None or obs_y is None:
            return None
        obs_x, obs_y = float(obs_x), float(obs_y)
        if not (math.isfinite(obs_x) and math.isfinite(obs_y)):
            return None
        own = (math.floor((obs_x - x0) / tile_m), math.floor((obs_y - y0) / tile_m))
        if own not in tile_map:
            return None
        tx_lo, tx_hi = tile_range(obs_x, x0, radius, tile_m)
        ty_lo, ty_hi = tile_range(obs_y, y0, radius, tile_m)
        return sorted(
            {
                tile_map[(tx, ty)]
                for tx in range(tx_lo, tx_hi + 1)
                for ty in range(ty_lo, ty_hi + 1)
                if (tx, ty) in tile_map
            }
        )

    return window_paths


def _raise_if_null(check: Column, message: Column, keep: Column) -> Column:
    """`keep`, or a failed query with `message` where `check` is NULL."""
    return f.when(check.isNull(), f.raise_error(message)).otherwise(keep)


# --- Tier 1d3: focal UDFs ---
def _filter_bytes(tile, kernel_size, operation):
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    with _open_op(tile) as ds:
        return focal.filt(ds, kernel_size, operation)


def _check_filter(*, kernel_size, operation, **_):
    focal.check_filter(kernel_size, operation)


@_tile_udf
@_tile_op("kernel_size", "operation", check=_check_filter)
def _filter_udf(tile, kernel_size, operation):
    new_bytes = _filter_bytes(tile, kernel_size, operation)
    return _serde.build_tile(new_bytes, "GTiff", _tile_cellid(tile))


@_tile_udf
@_tile_op("kernel_size", "operation", check=_check_filter)
def _filter_v2_udf(
    tile, kernel_size, operation, virtualize_dir, virtualize_prefix, materialize
):
    new_bytes = _filter_bytes(tile, kernel_size, operation)
    return _shaped_result_row(
        new_bytes, _tile_cellid(tile), virtualize_dir, virtualize_prefix, materialize
    )


def _convolve_bytes(tile, kernel):
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    with _open_op(tile) as ds:
        return focal.convolve(ds, kernel)


def _check_convolve(*, kernel, **_):
    focal.check_kernel(kernel)


@_tile_udf
@_tile_op("kernel", check=_check_convolve)
def _convolve_udf(tile, kernel):
    new_bytes = _convolve_bytes(tile, kernel)
    return _serde.build_tile(new_bytes, "GTiff", _tile_cellid(tile))


@_tile_udf
@_tile_op("kernel", check=_check_convolve)
def _convolve_v2_udf(tile, kernel, virtualize_dir, virtualize_prefix, materialize):
    new_bytes = _convolve_bytes(tile, kernel)
    return _shaped_result_row(
        new_bytes, _tile_cellid(tile), virtualize_dir, virtualize_prefix, materialize
    )


def _land_cover_bytes(tile, method, n_clusters, smooth):
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    with _open_op(tile) as ds:
        try:
            return land_cover_core.classify_dataset(ds, method, n_clusters, smooth)
        except land_cover_core.TooFewBands as exc:
            raise _UnreadableTile(str(exc)) from exc


def _check_land_cover(*, method, n_clusters, smooth, **_):
    land_cover_core.check_args(method, n_clusters, smooth)


@_tile_udf
@_tile_op("method", "n_clusters", "smooth", check=_check_land_cover)
def _land_cover_udf(tile, method="hybrid", n_clusters=6, smooth=3):
    new_bytes = _land_cover_bytes(tile, method, n_clusters, smooth)
    return _serde.build_tile(new_bytes, "GTiff", _tile_cellid(tile))


@_tile_udf
@_tile_op("method", "n_clusters", "smooth", check=_check_land_cover)
def _land_cover_v2_udf(
    tile, method, n_clusters, smooth, virtualize_dir, virtualize_prefix, materialize
):
    new_bytes = _land_cover_bytes(tile, method, n_clusters, smooth)
    return _shaped_result_row(
        new_bytes, _tile_cellid(tile), virtualize_dir, virtualize_prefix, materialize
    )


def _percentile_stretch_bytes(tile, lo_pct, hi_pct):
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    with _open_op(tile) as ds:
        return stretch.percentile_stretch(ds, float(lo_pct), float(hi_pct))


def _check_percentiles(*, lo_pct, hi_pct, **_):
    stretch.check_percentiles(lo_pct, hi_pct)


@_tile_udf
@_tile_op("lo_pct", "hi_pct", check=_check_percentiles)
def _percentile_stretch_udf(tile, lo_pct, hi_pct):
    new_bytes = _percentile_stretch_bytes(tile, lo_pct, hi_pct)
    return _serde.build_tile(new_bytes, "GTiff", _tile_cellid(tile))


@_tile_udf
@_tile_op("lo_pct", "hi_pct", check=_check_percentiles)
def _percentile_stretch_v2_udf(
    tile, lo_pct, hi_pct, virtualize_dir, virtualize_prefix, materialize
):
    new_bytes = _percentile_stretch_bytes(tile, lo_pct, hi_pct)
    return _shaped_result_row(
        new_bytes, _tile_cellid(tile), virtualize_dir, virtualize_prefix, materialize
    )


# --- Tier 1e: constructor + fill UDFs (vector bridge) -----------------------
@_tile_udf(tiles=())
def _rasterize_udf(
    geom_wkb,
    value,
    xmin,
    ymin,
    xmax,
    ymax,
    width_px,
    height_px,
    out_srid=None,
    out_crs=None,
):
    if any(
        a is None
        for a in (geom_wkb, value, xmin, ymin, xmax, ymax, width_px, height_px)
    ):
        return None
    import shapely

    from databricks.labs.gbx._geom import parse_geom
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    _check_grid("rst_rasterize", xmin, ymin, xmax, ymax, width_px, height_px)
    try:
        geom = parse_geom(geom_wkb)
        if geom is None:  # an empty or blank string parses to nothing
            raise ValueError("it holds no geometry")
    except Exception as exc:  # noqa: BLE001 - shapely's text does not name the value
        raise ValueError(
            f"rst_rasterize: the geometry {str(geom_wkb)[:80]!r} is not WKB, EWKB, WKT or EWKT ({exc})"
        ) from exc
    new_bytes = features.rasterize_geom(
        # EWKB, so the SRID an EWKT or EWKB carries reaches the reprojection
        shapely.to_wkb(geom, include_srid=True),
        value,
        xmin,
        ymin,
        xmax,
        ymax,
        width_px,
        height_px,
        out_srid=out_srid,
        out_crs=out_crs,
    )
    return _serde.build_tile(new_bytes, "GTiff", 0)


# --- Tier 1e3: TIN / IDW constructors (point-array -> tile) -----------------
@_tile_udf(tiles=())
def _gridfrompoints_udf(
    points,
    values,
    xmin,
    ymin,
    xmax,
    ymax,
    width_px,
    height_px,
    srid=None,
    power=None,
    max_pts=None,
    out_crs=None,
):
    if any(
        a is None for a in (points, values, xmin, ymin, xmax, ymax, width_px, height_px)
    ):
        return None
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    _check_grid("rst_gridfrompoints", xmin, ymin, xmax, ymax, width_px, height_px)
    new_bytes = tin_core.grid_from_points(
        points,
        values,
        xmin,
        ymin,
        xmax,
        ymax,
        width_px,
        height_px,
        srid=srid,
        power=power,
        max_pts=max_pts,
        out_crs=out_crs,
    )
    return _serde.build_tile(new_bytes, "GTiff", 0)


# --- Tier 1e4: point-cloud binning (array -> tile) ---------------------------
@_tile_udf(tiles=())
def _binpoints_udf(
    x_arr, y_arr, z_arr, xmin, ymin, xmax, ymax, w, h, srid, statistic=None
):
    """Scalar: bin parallel ARRAY<DOUBLE> columns into a single-band GTiff tile.

    Produces one tile per row. Extent/size/srid/statistic are scalar args.
    NULL or empty input arrays return None.
    """
    if any(a is None for a in (y_arr, z_arr, xmin, ymin, xmax, ymax, w, h, srid)):
        return None
    if not x_arr:
        return None
    _check_grid("rst_binpoints", xmin, ymin, xmax, ymax, w, h)
    binning.check_lengths(x_arr, y_arr, z_arr)
    b = binning.bin_points(
        x_arr,
        y_arr,
        z_arr,
        float(xmin),
        float(ymin),
        float(xmax),
        float(ymax),
        int(w),
        int(h),
        int(srid),
        str(statistic) if statistic is not None else "max",
    )
    return _serde.build_tile(b, "GTiff", 0)


@udf(
    StructType(
        [
            StructField("col", IntegerType(), True),
            StructField("row", IntegerType(), True),
        ]
    )
)
def _binpoints_partial_udf(x, y, xmin, ymin, xmax, ymax, w, h):
    """Scalar: the ``(col, row)`` pixel a point falls in (the key ``rst_binpoints_agg`` bins by), NULL for a point in no
    pixel. NULL when the extent or size is NULL; a wrong extent or size raises. The SQL level of the same name does this
    as one expression.
    """
    if any(a is None for a in (xmin, ymin, xmax, ymax, w, h)):
        return None
    _check_grid("rst_binpoints_partial", xmin, ymin, xmax, ymax, w, h)
    return binning.pixel_key(x, y, xmin, ymin, xmax, ymax, w, h)


@_tile_udf(tiles=())
def _binpoints_finalize_udf(cells, xmin, ymin, xmax, ymax, w, h, srid):
    """Scalar: write an array of per-pixel ``(col, row, value)`` structs (the reduced output of a GROUP BY over the
    ``rst_binpoints_partial`` keys) as the single-band GTiff tile ``rst_binpoints_agg`` makes for the same points.

    NULL cells or any NULL argument return None.
    """
    if any(a is None for a in (cells, xmin, ymin, xmax, ymax, w, h, srid)):
        return None
    _check_grid("rst_binpoints_finalize", xmin, ymin, xmax, ymax, w, h)
    cols, rows, values = binning.cell_arrays(cells)
    b = binning.bin_cells(
        cols,
        rows,
        values,
        float(xmin),
        float(ymin),
        float(xmax),
        float(ymax),
        int(w),
        int(h),
        int(srid),
    )
    return _serde.build_tile(b, "GTiff", 0)


@_tile_udf(tiles=())
def _dtmfromgeoms_udf(
    points,
    breaklines,
    merge_tolerance,
    snap_tolerance,
    xmin,
    ymin,
    xmax,
    ymax,
    width_px,
    height_px,
    srid=None,
    no_data=None,
    out_crs=None,
):
    if any(
        a is None
        for a in (
            points,
            merge_tolerance,
            snap_tolerance,
            xmin,
            ymin,
            xmax,
            ymax,
            width_px,
            height_px,
        )
    ):
        return None
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    _check_grid("rst_dtmfromgeoms", xmin, ymin, xmax, ymax, width_px, height_px)
    new_bytes = tin_core.dtm_from_geoms(
        points,
        breaklines,
        xmin,
        ymin,
        xmax,
        ymax,
        width_px,
        height_px,
        srid=srid,
        no_data=no_data,
        out_crs=out_crs,
    )
    return _serde.build_tile(new_bytes, "GTiff", 0)


# --- Tier 1e2: tiling UDTFs (separatebands, retile, tooverlappingtiles) -----
# All four fan out to ARRAY<tile> in the heavyweight tier; the light tier
# streams one tile struct per row via UDTFs (eval yields each tile dict
# incrementally from the iter_* cores — never buffers the full list).
# Each UDTF row IS the tile struct (V2_TILE_SCHEMA: 9-field v2 tile with cellid, raster, metadata, path_mode, etc).


@_tile_udtf(returnType=V2_TILE_SCHEMA)
class _RstSeparateBandsUDTF:
    """Streaming UDTF: yield one single-band tile struct per band."""

    def eval(self, tile, file_ref=None):
        if _tile_is_empty(tile):
            yield from _empty_tile_rows(tile, "gbx_rst_separatebands")
            return
        from databricks.labs.gbx.pyrx import _env

        _env.configure_gdal_env()
        # NOTE: a mid-iteration failure yields already-emitted good rows + one error row
        # (not exactly 1); accepted because fully-corrupt open-failure is the primary case.
        try:
            with ot._open(tile, file_ref=file_ref) as ds:
                # Parent cellid (null -> 0), matching heavy's getLong stamp.
                cellid = _tile_cellid(tile)
                for band, b in tiling.iter_separate_bands_indexed(ds):
                    # The band number marks this tile as one band of its parent.
                    yield _serde.build_tile(
                        b,
                        "GTiff",
                        cellid,
                        extra_metadata={BAND_METADATA_KEY: str(band)},
                    )
        except Exception as e:  # noqa: BLE001
            yield _serde.build_error_tile(f"gbx_rst_separatebands: {e}")
            return


def _cut_tile(raster_bytes, cellid, window, whole_input_of=None, band=None):
    """One output tile of a retile-family function.

    It records its pixel ``window`` within the INPUT tile, so a writer can tell
    siblings apart, and the input's ``band`` marker (see :func:`_serde.band_marker`)
    when it is a band of its parent, so the pieces of two bands stay apart. The one
    output that covers its whole input (``whole_input_of`` is that input tile) is
    the input itself and keeps the input's provenance instead; see
    :func:`_serde.inherit_provenance`.
    """
    if whole_input_of is not None:
        return _serde.inherit_provenance(
            _serde.build_tile(raster_bytes, "GTiff", cellid), whole_input_of
        )
    return _serde.build_tile(
        raster_bytes,
        "GTiff",
        cellid,
        window=window,
        extra_metadata=None if band is None else {BAND_METADATA_KEY: band},
    )


def _window_source(tile, ds, file_ref):
    """The virtual tile *tile* is when *ds* (its ``open_tile_windows`` view) is nothing but a window of a file: then a piece of
    it can be a window of that file too, with no pixels in it. None otherwise (a materialized, clipped, reprojected or Zarr
    tile, a source with its own mask band, or a FILE stream, whose pieces are cut with their pixels).
    """
    from databricks.labs.gbx.pyrx.core import open_tile as _ot

    if file_ref is not None or not isinstance(ds, _ot._WindowPointView):
        return None
    vt = _ot._to_virtual_tile(tile)
    return vt if vt.is_virtual() and vt.path else None


def _virtual_piece(vt, ds, win, cellid, band=None):
    """A piece of the window view *ds* of the virtual tile *vt*: the same file, its window moved by *win* (a window of the
    view), the same pending instructions, no pixels. It reads as the piece cut with its pixels would.
    """
    from databricks.labs.gbx.pyrx.core.virtual_tile import VirtualTile

    c, r, w, h = (int(v) for v in win)
    row0, col0, _ = ds.source_offset
    meta = dict(vt.metadata or {})
    if band is not None:
        meta[BAND_METADATA_KEY] = band
    return VirtualTile(
        cellid=int(cellid),
        path=vt.path,
        path_mode=vt.path_mode,
        window=(col0 + c, row0 + r, w, h),
        crs=vt.crs,
        metadata=meta,
    ).to_row()


def _split_rows(fn, tile, ds, file_ref, windows, located, cellid, whole, band):
    """The rows of a splitting table function: virtual pieces of a window of a file (none holds a pixel, whatever the size
    of the input), else the pieces with their pixels, for an input whose pieces one call can hold
    (``budget.refuse_split_over_hold`` refuses the rest with a Fix)."""
    vt = None if whole else _window_source(tile, ds, file_ref)
    if vt is not None:
        for win in windows():
            yield _virtual_piece(vt, ds, win, cellid, band)
        return
    if not whole:
        budget_mod.refuse_split_over_hold(ds, fn)
    for win, b in located():
        yield _cut_tile(b, cellid, win, tile if whole else None, band)


@_tile_udtf(returnType=V2_TILE_SCHEMA)
class _RstRetileUDTF:
    """Streaming UDTF: yield one sub-tile struct per non-overlapping window."""

    def eval(self, tile, tile_width, tile_height, file_ref=None):
        tiling.require_window(
            tile_width, tile_height
        )  # a parameter error raises, whatever the tile
        if _tile_is_empty(tile):
            yield from _empty_tile_rows(tile, "gbx_rst_retile")
            return
        from databricks.labs.gbx.pyrx import _env

        _env.configure_gdal_env()
        # NOTE: mid-iteration failure yields already-emitted good rows + one error row.
        try:
            with (
                ot.open_tile_windows(tile, file_ref=file_ref) as ds,
                tiling.windows_block_cache(ds),
            ):
                cellid = _tile_cellid(
                    tile
                )  # parent cellid (null -> 0), as heavy stamps
                band = _serde.band_marker(tile)  # a band of its parent, or None
                whole = tiling.covers_whole_input(ds, tile_width, tile_height)
                tw, th = int(tile_width), int(tile_height)
                yield from _split_rows(
                    "gbx_rst_retile",
                    tile,
                    ds,
                    file_ref,
                    lambda: tiling.plan_grid_windows(ds.width, ds.height, tw, th),
                    lambda: tiling.iter_retile_located(ds, tw, th),
                    cellid,
                    whole,
                    band,
                )
        except budget_mod.SplitOverHold:
            raise  # the refusal and its Fix reach the caller, not an error tile in a long list of rows
        except Exception as e:  # noqa: BLE001
            yield _serde.build_error_tile(f"gbx_rst_retile: {e}")
            return


@_tile_udtf(returnType=V2_TILE_SCHEMA)
class _RstToOverlappingTilesUDTF:
    """Streaming UDTF: yield one sub-tile struct per overlapping window."""

    def eval(self, tile, tile_width, tile_height, overlap, file_ref=None):
        tiling.require_window(tile_width, tile_height, "gbx_rst_tooverlappingtiles")
        overlap = tiling.require_overlap(overlap)  # raises for a bad overlap
        if _tile_is_empty(tile):
            yield from _empty_tile_rows(tile, "gbx_rst_tooverlappingtiles")
            return
        from databricks.labs.gbx.pyrx import _env

        _env.configure_gdal_env()
        # NOTE: mid-iteration failure yields already-emitted good rows + one error row.
        try:
            with (
                ot.open_tile_windows(tile, file_ref=file_ref) as ds,
                tiling.windows_block_cache(ds),
            ):
                cellid = _tile_cellid(
                    tile
                )  # parent cellid (null -> 0), as heavy stamps
                band = _serde.band_marker(tile)  # a band of its parent, or None
                whole = tiling.covers_whole_input(
                    ds, tile_width, tile_height, int(overlap)
                )
                tw, th, ov = int(tile_width), int(tile_height), int(overlap)
                yield from _split_rows(
                    "gbx_rst_tooverlappingtiles",
                    tile,
                    ds,
                    file_ref,
                    lambda: tiling.plan_grid_windows(ds.width, ds.height, tw, th, ov),
                    lambda: tiling.iter_to_overlapping_tiles_located(ds, tw, th, ov),
                    cellid,
                    whole,
                    band,
                )
        except budget_mod.SplitOverHold:
            raise  # the refusal and its Fix reach the caller, not an error tile in a long list of rows
        except Exception as e:  # noqa: BLE001
            yield _serde.build_error_tile(f"gbx_rst_tooverlappingtiles: {e}")
            return


@_tile_udtf(returnType=V2_TILE_SCHEMA)
class _RstMakeTilesUDTF:
    """Streaming UDTF: yield one sub-tile struct per power-of-4 split tile."""

    def eval(self, tile, size_in_mb, file_ref=None):
        if _tile_is_empty(tile):
            yield from _empty_tile_rows(tile, "gbx_rst_maketiles")
            return
        from databricks.labs.gbx.pyrx import _env

        _env.configure_gdal_env()
        # NOTE: mid-iteration failure yields already-emitted good rows + one error row.
        try:
            # Key size_bytes on the materialized raster bytes when present (byte-identical
            # to pre-change behavior for materialized tiles; preserves the encoded byte
            # length the old path used via len(raster)). For virtual tiles (tile.raster
            # is None, whether opened via FILE stream or FUSE path) size_bytes=None and the
            # opened dataset estimates its own (the size rule of the former JVM maketiles): the
            # encoded window where it fits the read cap, else the decoded size from the
            # header, and the tiles are cut as windows of the open file (see
            # ``open_tile.open_tile_windows``), so a window over the cap is never decoded whole.
            # With compressed virtual inputs the estimate may differ slightly from a
            # materialized tile of the same content, so split-count may vary slightly --
            # this divergence is inherent to streaming and expected.
            raster_bytes = tile.raster
            size_bytes = len(raster_bytes) if raster_bytes is not None else None
            with (
                ot.open_tile_windows(tile, file_ref=file_ref) as ds,
                tiling.windows_block_cache(ds),
            ):
                cellid = _tile_cellid(
                    tile
                )  # parent cellid (null -> 0), as heavy stamps
                band = _serde.band_marker(tile)  # a band of its parent, or None
                tile_x, tile_y = tiling.make_tiles_size(
                    ds, float(size_in_mb), size_bytes=size_bytes
                )
                whole = tiling.covers_whole_input(ds, tile_x, tile_y)
                yield from _split_rows(
                    "gbx_rst_maketiles",
                    tile,
                    ds,
                    file_ref,
                    lambda: tiling.plan_grid_windows(
                        ds.width, ds.height, tile_x, tile_y
                    ),
                    lambda: tiling.iter_retile_located(ds, tile_x, tile_y),
                    cellid,
                    whole,
                    band,
                )
        except budget_mod.SplitOverHold:
            raise  # the refusal and its Fix reach the caller, not an error tile in a long list of rows
        except Exception as e:  # noqa: BLE001
            yield _serde.build_error_tile(f"gbx_rst_maketiles: {e}")
            return


class _RstH3TessellateBase:
    """Streaming UDTF: yield one clipped tile struct per overlapping H3 cell."""

    _grid_dirs = None  # the driver's PROJ grid dirs, set by ``_tessellate_udtf``

    def eval(self, tile, resolution, assignment=None, coverage=None, file_ref=None):
        if _tile_is_empty(tile) or resolution is None:
            yield from _empty_tile_rows(tile, "gbx_rst_h3_tessellate")
            return
        effective_mode = assignment if assignment is not None else "centroid"
        if effective_mode not in {"covering", "centroid"}:
            raise ValueError(
                f"rst_h3_tessellate: assignment must be one of covering, centroid; "
                f"got '{effective_mode}'"
            )
        effective_coverage = coverage if coverage is not None else "complete"
        if effective_coverage not in {"sparse", "complete"}:
            raise ValueError(
                f"rst_h3_tessellate: coverage must be one of sparse, complete; "
                f"got '{effective_coverage}'"
            )
        from databricks.labs.gbx.pyrx import _env

        _env.configure_gdal_env(extra_proj_dirs=self._grid_dirs)
        # NOTE: mid-iteration failure yields already-emitted good rows + one error row.
        try:
            with ot._open(tile, file_ref=file_ref) as ds:
                for cellid, raster in tessellate_core.iter_tessellate(
                    ds,
                    int(resolution),
                    "h3",
                    mode=effective_mode,
                    coverage=effective_coverage,
                ):
                    if raster is None:  # defensive: never emit a null-raster tile row
                        continue
                    yield _serde.build_tile(raster, "GTiff", cellid, grid_system="h3")
        except Exception as e:  # noqa: BLE001
            yield _serde.build_error_tile(f"gbx_rst_h3_tessellate: {e}")
            return


def _light_rst_retile(tile: ColLike, tile_width: ColLike, tile_height: ColLike):
    """The light Column composition of ``gbx_rst_retile`` (the bench's light form and the
    light tests). The Python API is ``databricks.labs.gbx.rasterx.functions.rst_retile``.

    Partition a tile into non-overlapping sub-tiles of the given pixel size.

    Edge tiles are narrower/shorter when the raster dimensions are not exact
    multiples of tile_width/tile_height. Each output tile carries the correct
    windowed transform and CRS.

    Light tier is a Python UDTF — invoke as a SQL LATERAL table function::

        SELECT t.* FROM <df>, LATERAL gbx_rst_retile(tile, tile_width, tile_height) t

    Each output row is a tile struct; one row per sub-tile.
    """
    from databricks.labs.gbx.pyrx._file_ref import file_ref_arg

    tc = _col(tile)
    return _RstRetileUDTF(tc, _col(tile_width), _col(tile_height), file_ref_arg(tc))


class _RstQuadbinTessellateBase:
    """Streaming UDTF: yield one clipped tile struct per overlapping quadbin cell."""

    _grid_dirs = None  # the driver's PROJ grid dirs, set by ``_tessellate_udtf``

    def eval(self, tile, resolution, assignment=None, coverage=None, file_ref=None):
        if _tile_is_empty(tile) or resolution is None:
            yield from _empty_tile_rows(tile, "gbx_rst_quadbin_tessellate")
            return
        effective_mode = assignment if assignment is not None else "centroid"
        if effective_mode not in {"covering", "centroid"}:
            raise ValueError(
                f"rst_quadbin_tessellate: assignment must be one of covering, centroid; "
                f"got '{effective_mode}'"
            )
        effective_coverage = coverage if coverage is not None else "complete"
        if effective_coverage not in {"sparse", "complete"}:
            raise ValueError(
                f"rst_quadbin_tessellate: coverage must be one of sparse, complete; "
                f"got '{effective_coverage}'"
            )
        from databricks.labs.gbx.pyrx import _env

        _env.configure_gdal_env(extra_proj_dirs=self._grid_dirs)
        # NOTE: mid-iteration failure yields already-emitted good rows + one error row.
        try:
            with ot._open(tile, file_ref=file_ref) as ds:
                for cellid, raster in tessellate_core.iter_tessellate(
                    ds,
                    int(resolution),
                    "quadbin",
                    mode=effective_mode,
                    coverage=effective_coverage,
                ):
                    if raster is None:  # defensive: never emit a null-raster tile row
                        continue
                    yield _serde.build_tile(
                        raster, "GTiff", cellid, grid_system="quadbin"
                    )
        except Exception as e:  # noqa: BLE001
            yield _serde.build_error_tile(f"gbx_rst_quadbin_tessellate: {e}")
            return


class _RstBngTessellateBase:
    """Streaming UDTF: yield one clipped tile struct per overlapping BNG cell.

    BNG cell ids are Strings (e.g. ``"TQ38SW"``). The tile struct ``cellid``
    field is LongType, so the String id is parsed back to its Long digit-id via
    ``pygx._bng.parse`` (round-trips cleanly for the ±1..±6 resolutions the
    iterator emits); the authoritative cell id is carried in the tile's
    ``cellid`` struct field (as the other grid tessellates do),
    NOT the metadata map.
    """

    _grid_dirs = None  # the driver's PROJ grid dirs, set by ``_tessellate_udtf``

    def eval(self, tile, resolution, assignment=None, coverage=None, file_ref=None):
        if _tile_is_empty(tile) or resolution is None:
            yield from _empty_tile_rows(tile, "gbx_rst_bng_tessellate")
            return
        effective_mode = assignment if assignment is not None else "centroid"
        if effective_mode not in {"covering", "centroid"}:
            raise ValueError(
                f"rst_bng_tessellate: assignment must be one of covering, centroid; "
                f"got '{effective_mode}'"
            )
        effective_coverage = coverage if coverage is not None else "complete"
        if effective_coverage not in {"sparse", "complete"}:
            raise ValueError(
                f"rst_bng_tessellate: coverage must be one of sparse, complete; "
                f"got '{effective_coverage}'"
            )
        from databricks.labs.gbx.pygx import _bng
        from databricks.labs.gbx.pygx.functions import _norm_res
        from databricks.labs.gbx.pyrx import _env

        resolution = _norm_res(resolution)  # as the grid explodes read it
        _bng.get_resolution(
            resolution
        )  # a resolution BNG does not define is a parameter error: it raises
        _env.configure_gdal_env(extra_proj_dirs=self._grid_dirs)
        # NOTE: mid-iteration failure yields already-emitted good rows + one error row.
        try:
            with ot._open(tile, file_ref=file_ref) as ds:
                for cellid_str, raster in tessellate_core.iter_tessellate(
                    ds,
                    resolution,
                    "bng",
                    mode=effective_mode,
                    coverage=effective_coverage,
                ):
                    if raster is None:  # defensive: never emit a null-raster tile row
                        continue
                    out = _serde.build_tile(
                        raster, "GTiff", _bng.parse(cellid_str), grid_system="bng"
                    )
                    yield out
        except Exception as e:  # noqa: BLE001
            yield _serde.build_error_tile(f"gbx_rst_bng_tessellate: {e}")
            return


# --- Custom-grid tessellate UDTF -------------------------------------------
# SQL arg order: (tile, grid, resolution, [assignment], [coverage])
# grid is the custom-grid struct (produced by gbx_custom_grid(...)).
# cellID is LONG (custom cell IDs are signed int64 by construction).


class _RstCustomTessellateBase:
    """Streaming UDTF: yield one clipped tile struct per overlapping custom-grid cell."""

    _grid_dirs = None  # the driver's PROJ grid dirs, set by ``_tessellate_udtf``

    def eval(
        self,
        tile,
        grid_struct,
        resolution,
        assignment=None,
        coverage=None,
        file_ref=None,
    ):
        if _tile_is_empty(tile):
            yield from _empty_tile_rows(tile, "gbx_rst_custom_tessellate")
            return
        if resolution is None or grid_struct is None:
            yield _serde.build_error_tile(
                "gbx_rst_custom_tessellate: empty tile or missing grid/resolution"
            )
            return
        effective_mode = assignment if assignment is not None else "centroid"
        if effective_mode not in {"covering", "centroid"}:
            raise ValueError(
                f"rst_custom_tessellate: assignment must be one of covering, centroid; "
                f"got '{effective_mode}'"
            )
        effective_coverage = coverage if coverage is not None else "complete"
        if effective_coverage not in {"sparse", "complete"}:
            raise ValueError(
                f"rst_custom_tessellate: coverage must be one of sparse, complete; "
                f"got '{effective_coverage}'"
            )
        from databricks.labs.gbx.pygx import _custom as _custom_mod
        from databricks.labs.gbx.pyrx import _env

        _env.configure_gdal_env(extra_proj_dirs=self._grid_dirs)
        try:
            conf = _custom_mod.conf_from_row(grid_struct)
            with ot._open(tile, file_ref=file_ref) as ds:
                for cellid, raster in tessellate_core.iter_tessellate(
                    ds,
                    int(resolution),
                    "custom",
                    mode=effective_mode,
                    coverage=effective_coverage,
                    conf=conf,
                ):
                    if raster is None:
                        continue
                    yield _serde.build_tile(
                        raster, "GTiff", cellid, grid_system="custom"
                    )
        except Exception as e:  # noqa: BLE001
            yield _serde.build_error_tile(f"gbx_rst_custom_tessellate: {e}")
            return


def _tessellate_udtf(base):
    """The SessionTileUdtf of a tessellate table function whose handler class is ``base``. A registration builds it
    again with the PROJ grid directories of the driver (``with_grid_dirs``), since a worker has no registry; the
    class it ships is a subclass that holds them."""

    def make(dirs=None):
        cls = type(base.__name__, (base,), {"_grid_dirs": dirs})
        return _SessionTileUdtf(cls, V2_TILE_SCHEMA, rebuild=lambda d: make(tuple(d)))

    return make()


_RstH3TessellateUDTF = _tessellate_udtf(_RstH3TessellateBase)
_RstQuadbinTessellateUDTF = _tessellate_udtf(_RstQuadbinTessellateBase)
_RstBngTessellateUDTF = _tessellate_udtf(_RstBngTessellateBase)
_RstCustomTessellateUDTF = _tessellate_udtf(_RstCustomTessellateBase)


# --- Accessors and statistics ----------------------------------------
# Their public Python API is the generated one (``databricks.labs.gbx.rasterx.functions``). The ``_u_*``
# and ``_uf_*`` UDFs above are the manifest's light kernels: a header accessor answers from the file header
# (``open_header``), a pixel accessor reads the window, and the ``_uf_*`` forms also take a FILE reference.


# --- Coordinate transforms -----------------------------------------
# HEADER-ONLY accessors: pass the FULL tile struct (not the raster subfield) so
# a virtual tile's ``path`` is reachable; the UDF resolves via open_header.


# --- Group 1: per-band statistics & accessors -------------------------------


def _light_rst_histogram(
    tile: ColLike,
    n_buckets: ColLike = 256,
    min_val: ColLike = None,
    max_val: ColLike = None,
    include_nodata: ColLike = False,
) -> Column:
    """Per-band histogram as MAP<STRING, ARRAY<LONG>> keyed by ``band_<i>``.

    Args:
        tile:           Tile struct column.
        n_buckets:      Number of equal-width buckets across [min_val, max_val] (default 256).
        min_val:        Lower bound; defaults to the band's valid-pixel minimum.
        max_val:        Upper bound; defaults to the band's valid-pixel maximum.
        include_nodata: Include masked pixels in the binning (default False).

    Values outside [min_val, max_val] are dropped (no out-of-range bucket).
    """
    from databricks.labs.gbx.pyrx._file_ref import file_ref_arg

    tc = _col(tile)
    nb = f.lit(n_buckets) if isinstance(n_buckets, int) else _col(n_buckets)
    lo = f.lit(None) if min_val is None else _col(min_val)
    hi = f.lit(None) if max_val is None else _col(max_val)
    inc = (
        f.lit(include_nodata)
        if isinstance(include_nodata, bool)
        else _col(include_nodata)
    )
    return _uf_histogram_udf(tc, file_ref_arg(tc), nb, lo, hi, inc)


# --- Tier 1d5: derived-band UDF ---------------------------------------------
def _derivedband_bytes(tile, pyfunc, func_name):
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    with _open_op(tile) as ds:
        return derivedband_core.derivedband(ds, str(pyfunc), str(func_name))


def _check_derivedband(*, pyfunc, func_name, **_):
    derivedband_core.check_function(pyfunc, func_name)


@_tile_udf
@_tile_op("pyfunc", "func_name", check=_check_derivedband)
def _derivedband_udf(tile, pyfunc, func_name):
    new_bytes = _derivedband_bytes(tile, pyfunc, func_name)
    return _serde.build_tile(new_bytes, "GTiff", _tile_cellid(tile))


@_tile_udf
@_tile_op("pyfunc", "func_name", check=_check_derivedband)
def _derivedband_v2_udf(
    tile, pyfunc, func_name, virtualize_dir, virtualize_prefix, materialize
):
    new_bytes = _derivedband_bytes(tile, pyfunc, func_name)
    return _shaped_result_row(
        new_bytes, _tile_cellid(tile), virtualize_dir, virtualize_prefix, materialize
    )


# --- Tier 1h: web-mercator XYZ tiling UDFs ---------------------------------
@_tile_udf(returns=BinaryType())
def _tilexyz_udf(
    tile, z, x, y, format="PNG", size=256, resampling="bilinear", rescale="auto"
):
    # A NULL coordinate is NULL. Otherwise rst_tilexyz NEVER returns null: a null, error or unreadable tile, a tile
    # outside the raster and any hard failure yield a transparent image (slippy-map servers need a body). A bad
    # argument raises, also for such a tile.
    if z is None or x is None or y is None:
        return None
    fmt, sz, resamp, rsc = xyz.render_args(format, size, resampling, rescale)
    if _tile_is_empty(tile):
        return xyz.transparent_png(sz)
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    try:
        with _open_op(tile) as ds:
            return xyz.render_tile(
                ds, int(z), int(x), int(y), fmt, sz, resamp, rescale=rsc
            )
    except _UnreadableTile as exc:
        err = _over_cap(exc, "gbx_rst_tilexyz")
        if err is not None:
            raise err from exc
        return xyz.transparent_png(sz)


_XYZPYRAMID_ROW_SCHEMA = StructType(
    [
        StructField("z", IntegerType(), False),
        StructField("x", IntegerType(), False),
        StructField("y", IntegerType(), False),
        StructField("bytes", BinaryType(), True),
    ]
)


@_tile_udtf(returnType=_XYZPYRAMID_ROW_SCHEMA)
class _RstXyzPyramidUDTF:
    """Streaming UDTF: yield one (z, x, y, bytes) row per intersecting XYZ tile.

    Uses ``xyz.iter_pyramid`` (a lazy generator over the zoom range) — never
    buffers the full pyramid (large-fan-out OOM guard). The zoom / render-arg /
    root / tile-count guards fire up front before any tile is rendered or yielded.
    """

    def eval(
        self,
        tile,
        min_z,
        max_z,
        format=None,
        size=None,
        resampling=None,
        rescale=None,
        root_z=None,
        root_x=None,
        root_y=None,
    ):
        # Defaults make format/size/resampling/rescale/root optional in the SQL UDTF call
        # (gbx_rst_xyzpyramid(tile, min_z, max_z)). None maps to PNG/256/bilinear/auto.
        # A NULL tile, an error tile and a tile that cannot be read have no tiles to render: no rows. A bad argument
        # raises, also for such a tile.
        if min_z is None or max_z is None:
            return
        fmt = str(format) if format is not None else "PNG"
        sz = int(size) if size is not None else 256
        resamp = str(resampling) if resampling is not None else "bilinear"
        rsc = rescale if rescale is not None else "auto"
        xyz.validate_render_args(fmt, sz, resamp, rsc)
        xyz._validate_zoom_range(min_z, max_z)
        root = xyz.root_of(root_z, root_x, root_y)
        if _tile_is_empty(tile):
            return
        from databricks.labs.gbx.pyrx import _env

        _env.configure_gdal_env()
        try:
            with _open_op(tile) as ds:
                for z, x, y, b in xyz.iter_pyramid(
                    ds, int(min_z), int(max_z), fmt, sz, resamp, rsc, root
                ):
                    yield (z, x, y, b)
        except _UnreadableTile as exc:
            err = _over_cap(exc, "gbx_rst_xyzpyramid")
            if err is not None:
                raise err from exc
            return


# --- Tier 1h (terrain): DEM web tiles as heights in the colour bytes ---------
# Unlike rst_tilexyz, a NULL, an error or an unreadable tile, a tile outside the raster and a z, x or y outside the
# tile grid are NULL (no row in a pyramid), never a transparent image: a filled image would be served as a real 0 m
# surface. A bad argument raises, also for such a tile.
# The functions that have warned that a tile was unreadable, in this Python worker process.
_TERRAIN_UNREADABLE_WARNED = set()
# The functions that have warned of a clamp, in this Python worker process.
_TERRAIN_CLAMP_WARNED = set()
_TERRAIN_FILL_WARNED = set()


def _warn_terrain_unreadable(fn, exc) -> None:
    """One warning per Python worker process (not per row) that a tile could not be read and gave NULL."""
    if fn in _TERRAIN_UNREADABLE_WARNED:
        return
    _TERRAIN_UNREADABLE_WARNED.add(fn)
    warnings.warn(
        f"{fn}: a tile could not be read and gives NULL, not an image: {str(exc).rstrip('.')}. "
        "Fix: check the tile with gbx_rst_isvalid or read its source again.",
        UserWarning,
        stacklevel=2,
    )


def _warn_terrain_filled(fn, filled, pixels, nodata_height) -> None:
    """One warning per Python worker process (not per row) that pixels had no source height and took nodata_height;
    nothing when none did."""
    if not filled or fn in _TERRAIN_FILL_WARNED:
        return
    _TERRAIN_FILL_WARNED.add(fn)
    warnings.warn(
        terrain.nodata_message(fn, filled, pixels, nodata_height),
        UserWarning,
        stacklevel=2,
    )


def _warn_terrain_clamped(fn, encoding, clamped) -> None:
    """One warning per Python worker process (not per row) that pixels were outside the encoding's range and were
    clamped; nothing when no pixel was."""
    if not clamped or fn in _TERRAIN_CLAMP_WARNED:
        return
    _TERRAIN_CLAMP_WARNED.add(fn)
    warnings.warn(
        f"{fn}: {clamped} pixels were outside the {encoding} height range "
        f"{terrain.RANGE[encoding][0]} to {terrain.RANGE[encoding][1]} m and were clamped. "
        "Fix: use the other encoding or a smaller vertical_scale",
        UserWarning,
        stacklevel=2,
    )


@_tile_udf(returns=BinaryType())
def _terrainxyz_udf(
    tile,
    z,
    x,
    y,
    encoding="terrain-rgb",
    format="PNG",
    size=256,
    resampling="bilinear",
    nodata_height=0.0,
    vertical_scale=1.0,
):
    if z is None or x is None or y is None:
        return None
    enc, fmt, sz, resamp, nodata, scale = terrain.terrain_args(
        encoding, format, size, resampling, nodata_height, vertical_scale
    )
    if not terrain.in_grid(z, x, y) or _tile_is_empty(tile):
        return None
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    try:
        with _open_op(tile) as ds:
            try:
                data, clamped, filled = terrain.render_terrain_tile(
                    ds,
                    int(z),
                    int(x),
                    int(y),
                    enc,
                    fmt,
                    sz,
                    resamp,
                    nodata,
                    scale,
                    counts=True,
                )
            except Exception as exc:  # noqa: BLE001
                # only GDAL's failure to read the source is the tile's reason: a source that opened but fails as
                # its pixels are read (a truncated file) is unreadable too
                if not terrain.is_unreadable_source(exc):
                    raise
                raise _UnreadableTile(str(exc)) from exc
    except _UnreadableTile as exc:
        err = _over_cap(exc, "gbx_rst_terrainxyz")
        if err is not None:
            raise err from exc
        _warn_terrain_unreadable("gbx_rst_terrainxyz", exc)
        return None
    _warn_terrain_clamped("gbx_rst_terrainxyz", enc, clamped)
    _warn_terrain_filled("gbx_rst_terrainxyz", filled, sz * sz, nodata)
    return data


@_tile_udtf(returnType=_XYZPYRAMID_ROW_SCHEMA)
class _RstTerrainPyramidUDTF:
    """Streaming UDTF: yield one (z, x, y, bytes) row per intersecting XYZ tile that holds a height.

    Uses ``terrain.iter_terrain_pyramid`` (a lazy generator over the zoom range): the pyramid is never buffered, the
    zoom-range and tile-count guards fire before any tile is rendered, and an empty tile is no row.
    """

    def eval(
        self,
        tile,
        min_z,
        max_z,
        encoding=None,
        format=None,
        size=None,
        resampling=None,
        nodata_height=None,
        vertical_scale=None,
        root_z=None,
        root_x=None,
        root_y=None,
    ):
        # None is the default of each optional argument. A NULL zoom, a NULL tile, an error tile and a tile that
        # cannot be read have no tiles to render: no rows. A bad argument raises, also for such a tile.
        args = terrain.terrain_args(
            encoding, format, size, resampling, nodata_height, vertical_scale
        )
        if min_z is None or max_z is None:
            return
        xyz._validate_zoom_range(min_z, max_z, fn="gbx_rst_terrainpyramid", fix=True)
        root = xyz.root_of(root_z, root_x, root_y, fn="gbx_rst_terrainpyramid")
        if _tile_is_empty(tile):
            return
        from databricks.labs.gbx.pyrx import _env

        _env.configure_gdal_env()
        try:
            with _open_op(tile) as ds:
                # a tile whose pixels cannot be read is skipped (one warning per process); the others are rendered
                for z, x, y, b in terrain.iter_terrain_pyramid(
                    ds,
                    int(min_z),
                    int(max_z),
                    *args,
                    on_unreadable=lambda exc: _warn_terrain_unreadable(
                        "gbx_rst_terrainpyramid", exc
                    ),
                    root=root,
                ):
                    yield (z, x, y, b)
        except _UnreadableTile as exc:
            err = _over_cap(exc, "gbx_rst_terrainpyramid")
            if err is not None:
                raise err from exc
            _warn_terrain_unreadable("gbx_rst_terrainpyramid", exc)


@_tile_udf(tiles=())
def _terraindecode_udf(bytes, z, x, y, encoding="terrain-rgb"):  # noqa: A002
    enc = terrain.terrain_args(encoding, None, None, None, None, None)[0]
    if bytes is None or z is None or x is None or y is None:
        return None
    if not terrain.in_grid(z, x, y):
        return None
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    raster = terrain.decode_to_gtiff(bytes, int(z), int(x), int(y), enc)
    return None if raster is None else _serde.build_tile(raster, "GTiff", 0)


@pandas_udf(BinaryType())
def _rst_tileparent_agg_udf(
    z: pd.Series,
    x: pd.Series,
    y: pd.Series,
    data: pd.Series,
    resampling: pd.Series = None,
    encoding: pd.Series = None,
    nodata_height: pd.Series = None,
    background: pd.Series = None,
) -> bytes:
    """``gbx_rst_tileparent_agg``: the parent of one group of sibling tiles. The four options are per-group constants
    (the first row's value; NULL or an omitted argument is the default)."""
    from databricks.labs.gbx.pyrx.core.tileparent import build_parent

    fn = "gbx_rst_tileparent_agg"
    # a NULL tile is skipped; a tile with a payload and no position is refused (never dropped without a word)
    kids = [(zz, xx, yy, b) for zz, xx, yy, b in zip(z, x, y, data) if b is not None]
    if any(pd.isna(zz) or pd.isna(xx) or pd.isna(yy) for zz, xx, yy, _ in kids):
        raise ValueError(
            f"{fn}: a tile has no z, x or y. Fix: give every tile its z, x and y"
        )
    if len({int(zz) for zz, _, _, _ in kids}) > 1:
        raise ValueError(
            f"{fn}: the children are at more than one zoom. "
            "Fix: group by the parent key (z - 1, shiftright(x, 1), shiftright(y, 1))"
        )

    def first(s):
        return None if s is None or len(s) == 0 or pd.isna(s.iloc[0]) else s.iloc[0]

    return build_parent(
        [(int(xx), int(yy), bytes(b)) for _, xx, yy, b in kids],
        resampling=first(resampling),
        encoding=first(encoding),
        nodata_height=first(nodata_height),
        background=first(background),
        fn=fn,
    )


@_tile_udf(returns=BinaryType(), tiles=())
def _rst_tileparent_udf(
    children, resampling=None, encoding=None, nodata_height=None, background=None
):
    from databricks.labs.gbx.uc import forms

    return forms.rst_tileparent(
        children, resampling, encoding, nodata_height, background
    )


# --- Tier 1i: raster->grid aggregation UDTFs (h3 + quadbin) -----------------
# Streaming UDTFs: yield flat (band INT, cellID LONG, measure <T>) rows.
# band is 1-based (rasterio convention).  measure type matches Scala heavy:
#   h3 count  -> IntegerType  (INT)
#   quadbin count -> LongType (LONG)
#   avg/max/min/median -> DoubleType (DOUBLE)


def _grid_flat_schema(measure_type, cellid_type=LongType()):
    return StructType(
        [
            StructField("band", IntegerType(), False),
            StructField("cellID", cellid_type, True),
            StructField("measure", measure_type, True),
        ]
    )


_GRID_FLAT_DOUBLE_SCHEMA = _grid_flat_schema(DoubleType())
# BNG renders a formatted BNG string (e.g. "TQ3080") as cellID, matching heavy
# RST_BNG_RasterToGrid* (StringType cellID). All measures -> DOUBLE (count
# changed from INT to DOUBLE for heavy-tier parity).
_GRID_FLAT_STRING_SCHEMA = _grid_flat_schema(DoubleType(), StringType())


def _rastertogrid_rows(
    tile,
    resolution,
    grid,
    agg,
    coverage,
    assignment,
    cellid_is_str,
    grid_struct=None,
    grid_dirs=None,
):
    """The (band, cellID, measure) rows of one raster->grid call. A NULL tile, resolution or grid gives no rows. A
    resolution the grid does not define, or a coverage or assignment word that names none, raises naming it, also
    for a tile that is an error tile or cannot be read. Those tiles give no rows. *grid_dirs* are the PROJ grid
    directories the driver registered, carried to this worker (None: this process's own registry).
    """
    if tile is None or resolution is None or (grid == "custom" and grid_struct is None):
        return
    if grid == "bng":  # a size such as '1km' is its index, as in the grid functions
        from databricks.labs.gbx.pygx.functions import _norm_res

        resolution = _norm_res(resolution)
    coverage, assignment = coverage or "complete", assignment or "centroid"
    gridagg.check_arguments(resolution, grid, agg, coverage, assignment, grid_struct)
    if _tile_is_empty(tile):  # an error tile: nothing to aggregate
        return
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env(extra_proj_dirs=grid_dirs)
    with _open_or_none(tile) as ds:
        if ds is None:  # bytes GDAL cannot read
            return
        bands_data = gridagg.raster_to_grid(
            ds,
            resolution,
            grid,
            agg,
            coverage=coverage,
            assignment=assignment,
            grid_conf=grid_struct,
        )
    # Flat rows (band, cellID, measure), never a nested list of the whole raster. BNG cell ids are formatted
    # strings already; the others are Python ints, so a cell id past 2**53 never meets a float.
    for band_idx, cells in enumerate(bands_data, start=1):
        for cell in cells:
            cid = cell["cellID"] if cellid_is_str else int(cell["cellID"])
            yield (band_idx, cid, cell["measure"])


# The partial state of every cell, per band: ONE pass over the pixels (core.gridagg.raster_to_grid_partial), from which each
# statistic's table function reads its measure. It is a scalar (an array of structs), so it can be grouped and merged in SQL.
def _grid_partial_schema(cellid_type):
    return ArrayType(
        StructType(
            [
                StructField("band", IntegerType(), True),
                StructField("cellid", cellid_type, True),
                StructField("count", DoubleType(), True),
                StructField("sum", DoubleType(), True),
                StructField("m2", DoubleType(), True),
                StructField("min", DoubleType(), True),
                StructField("max", DoubleType(), True),
            ]
        )
    )


_GRID_PARTIAL_SCHEMA = _grid_partial_schema(LongType())
# BNG renders the cell as its formatted string, as the table functions do
_GRID_PARTIAL_STRING_SCHEMA = _grid_partial_schema(StringType())


def _rastertogrid_partial_columns(
    tile, resolution, grid, coverage, assignment, grid_struct=None, grid_dirs=None
):
    """The cells of one raster->grid call as partial-state rows held as columns (a ``StructColumns``), or None: for a NULL
    tile or resolution, an error tile and a tile that cannot be read. The arguments are checked first, as
    :func:`_rastertogrid_rows` checks them, so a wrong word raises also for a tile that has nothing to read.
    *grid_dirs*: as in :func:`_rastertogrid_rows`. The Arrow form of the UDF hands the columns over as one Arrow array;
    every other form takes :func:`_rastertogrid_partial_cells`, the same rows as Python dicts.
    """
    if tile is None or resolution is None or (grid == "custom" and grid_struct is None):
        return None
    if grid == "bng":  # a size such as '1km' is its index, as in the table functions
        from databricks.labs.gbx.pygx.functions import _norm_res

        resolution = _norm_res(resolution)
    coverage, assignment = coverage or "complete", assignment or "centroid"
    gridagg.check_arguments(
        resolution, grid, "count", coverage, assignment, grid_struct
    )
    if _tile_is_empty(tile):
        return None
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env(extra_proj_dirs=grid_dirs)
    with _open_or_none(tile) as ds:
        if ds is None:
            return None
        _refuse_cells_over_budget(ds, resolution, grid, assignment)
        bands = gridagg.raster_to_grid_partial_columns(
            ds,
            resolution,
            grid,
            coverage=coverage,
            assignment=assignment,
            grid_conf=grid_struct,
        )
    return _partial_struct_columns(bands)


def _refuse_cells_over_budget(ds, resolution, grid, assignment):
    """Raise, before the call runs, when its cells (``gridagg.partial_structs_estimate``, from the header) would take more
    than one call may on this compute (``budget.partial_output_cap_bytes``): a many-band tile (a year of daily bands) gives
    a struct per band and cell, bands x cells of them, and the task is killed with no word of which call or why. The Fix
    names the size of tile that fits.
    """
    import math

    from databricks.labs.gbx.pyrx.core import budget

    est = gridagg.partial_structs_estimate(ds, resolution, grid, assignment)
    if est is None:
        return
    cap = budget.partial_output_cap_bytes()
    need = est * budget.PARTIAL_STRUCT_BYTES
    if need <= cap:
        return
    per_pixel = est / max(
        1, ds.width * ds.height
    )  # cells a pixel position gives, all bands
    px = max(1, int(0.8 * math.sqrt(cap / budget.PARTIAL_STRUCT_BYTES / per_pixel)))
    raise ValueError(
        f"gbx_rst_{grid}_rastertogrid_partial: this tile has {ds.count} bands of {ds.width} x {ds.height} pixels and "
        f"would give about {est:,} cells ({budget.size_text(need)}), over the {budget.size_text(cap)} one call may take "
        f"on this compute. Fix: cut the tile first with gbx_rst_retile into tiles of {px} x {px} pixels (the states of "
        "a cell on a tile edge merge by summing count and sum), or use a compute with more memory"
    )


def _partial_struct_columns(bands):
    """One ``StructColumns`` of the ``(band, cellid, count, sum, m2, min, max)`` rows of the bands' ``CellStates`` (band
    numbers from 1): a covered cell that holds no valid pixel has NULL sum, m2, min and max.

    The columns are allocated once and each band is copied in and then released (its entry of *bands* is set to None), so
    the build holds about the output plus one band, not the bands and a joined copy of them as well.
    """
    import numpy as np

    from databricks.labs.gbx._transport import (
        TRIM_EVERY_BYTES,
        StructColumns,
        trim_heap,
    )

    held = [i for i, b in enumerate(bands) if len(b)]
    n = sum(len(bands[i]) for i in held)
    if not held:
        none = np.empty(0)
        return StructColumns(
            {
                "band": np.empty(0, np.int32),
                "cellid": np.empty(0, np.int64),
                **{k: none for k in gridagg.PARTIAL_FIELDS},
            }
        )
    band = np.empty(n, np.int32)
    cellid = np.empty(n, bands[held[0]].ids.dtype)
    fields = {k: np.empty(n) for k in gridagg.PARTIAL_FIELDS}
    empty = None
    at = since = 0
    for i in held:
        b, m = bands[i], len(bands[i])
        band[at : at + m] = i + 1
        cellid[at : at + m] = b.ids
        for j, k in enumerate(gridagg.PARTIAL_FIELDS):
            fields[k][at : at + m] = b.state[:, j]
        if b.empty is not None:
            if empty is None:
                empty = np.zeros(n, bool)
            empty[at : at + m] = b.empty
        bands[i] = None
        at += m
        since += m * 48
        if since >= TRIM_EVERY_BYTES:
            trim_heap()
            since = 0
    columns = {"band": band, "cellid": cellid, **fields}
    nulls = (
        {k: empty for k in ("sum", "m2", "min", "max")}
        if empty is not None and empty.any()
        else {}
    )
    return StructColumns(columns, nulls)


def _rastertogrid_partial_cells(
    tile, resolution, grid, coverage, assignment, grid_struct=None, grid_dirs=None
):
    """The cells of one raster->grid call as partial-state rows (a list of dicts), or None: for a NULL tile or resolution,
    an error tile and a tile that cannot be read (see :func:`_rastertogrid_partial_columns`, whose rows these are).
    """
    cols = _rastertogrid_partial_columns(
        tile, resolution, grid, coverage, assignment, grid_struct, grid_dirs
    )
    return None if cols is None else cols.rows()


def _build_rastertogrid_partial_udf(grid, grid_dirs):
    """The ``gbx_rst_<grid>_rastertogrid_partial`` UDF of a registration: it carries the PROJ grid directories
    registered on the driver (a worker has no registry), as the accessor UDFs do."""
    if grid == "custom":

        @_tile_udf(returns=_GRID_PARTIAL_SCHEMA)
        def _udf(
            tile, grid_struct, resolution, coverage="complete", assignment="centroid"
        ):
            return _rastertogrid_partial_columns(
                tile,
                resolution,
                grid,
                coverage,
                assignment,
                grid_struct,
                grid_dirs=grid_dirs,
            )

        return _udf

    schema = _GRID_PARTIAL_STRING_SCHEMA if grid == "bng" else _GRID_PARTIAL_SCHEMA

    @_tile_udf(returns=schema)
    def _udf(tile, resolution, coverage="complete", assignment="centroid"):
        return _rastertogrid_partial_columns(
            tile, resolution, grid, coverage, assignment, grid_dirs=grid_dirs
        )

    return _udf


def _build_h3_rastertogrid_partial_udf(grid_dirs):
    return _build_rastertogrid_partial_udf("h3", grid_dirs)


def _build_quadbin_rastertogrid_partial_udf(grid_dirs):
    return _build_rastertogrid_partial_udf("quadbin", grid_dirs)


def _build_bng_rastertogrid_partial_udf(grid_dirs):
    return _build_rastertogrid_partial_udf("bng", grid_dirs)


def _build_custom_rastertogrid_partial_udf(grid_dirs):
    return _build_rastertogrid_partial_udf("custom", grid_dirs)


def _build_h3_fitresolution_udf(grid_dirs):
    """``gbx_rst_h3_fitresolution``: the H3 resolution fitted to the centre pixel (header read only). It carries the
    PROJ grid directories registered on the driver, so a CRS that needs a grid file transforms on a worker.
    """

    @_tile_udf(returns=IntegerType())
    def _udf(tile, rule="not_larger"):  # the row's default: no SQL wrapper
        # a bad rule raises, tile or not
        rule = h3fit.check_rule(h3fit.DEFAULT_RULE if rule is None else rule)
        if _tile_is_empty(tile):
            return None
        from databricks.labs.gbx.pyrx import _env

        try:
            _env.configure_gdal_env(extra_proj_dirs=grid_dirs)
            with ot.open_header(tile) as ds:
                return h3fit.fit_resolution_of(ds, rule)
        except Exception:  # noqa: BLE001 - an unreadable or error tile is NULL
            return None

    return _udf


def _make_rastertogrid_udtf(
    grid, agg, flat_schema, cellid_is_str=False, grid_dirs=None
):
    """Factory for raster->grid aggregation UDTFs.

    For ``grid="custom"`` the UDTF eval signature includes a ``grid`` struct arg
    immediately after ``tile`` (SQL arg order: tile, grid, resolution, [coverage],
    [assignment]) — matching the pinned heavy arg order.  All other grids have
    the standard signature (tile, resolution, [coverage], [assignment]).

    *grid_dirs* are the PROJ grid directories the driver registered; the UDTF a registration uses is built again
    with them (:meth:`SessionTileUdtf.with_grid_dirs`), since a worker has no registry. None: this process's own.
    """

    def rebuild(dirs):
        return _make_rastertogrid_udtf(
            grid, agg, flat_schema, cellid_is_str, grid_dirs=tuple(dirs)
        )

    if grid == "custom":

        class _CustomRasterToGridUDTF:
            def eval(
                self, tile, grid_struct, resolution, coverage=None, assignment=None
            ):
                yield from _rastertogrid_rows(
                    tile,
                    resolution,
                    grid,
                    agg,
                    coverage,
                    assignment,
                    cellid_is_str,
                    grid_struct,
                    grid_dirs=grid_dirs,
                )

        return _SessionTileUdtf(_CustomRasterToGridUDTF, flat_schema, rebuild=rebuild)

    class _RasterToGridUDTF:
        def eval(self, tile, resolution, coverage=None, assignment=None):
            yield from _rastertogrid_rows(
                tile,
                resolution,
                grid,
                agg,
                coverage,
                assignment,
                cellid_is_str,
                grid_dirs=grid_dirs,
            )

    return _SessionTileUdtf(_RasterToGridUDTF, flat_schema, rebuild=rebuild)


_RstH3RasterToGridAvgUDTF = _make_rastertogrid_udtf(
    "h3", "avg", _GRID_FLAT_DOUBLE_SCHEMA
)
_RstH3RasterToGridCountUDTF = _make_rastertogrid_udtf(
    "h3", "count", _GRID_FLAT_DOUBLE_SCHEMA
)
_RstH3RasterToGridMaxUDTF = _make_rastertogrid_udtf(
    "h3", "max", _GRID_FLAT_DOUBLE_SCHEMA
)
_RstH3RasterToGridMinUDTF = _make_rastertogrid_udtf(
    "h3", "min", _GRID_FLAT_DOUBLE_SCHEMA
)
_RstH3RasterToGridMedianUDTF = _make_rastertogrid_udtf(
    "h3", "median", _GRID_FLAT_DOUBLE_SCHEMA
)
_RstH3RasterToGridSumUDTF = _make_rastertogrid_udtf(
    "h3", "sum", _GRID_FLAT_DOUBLE_SCHEMA
)
_RstH3RasterToGridVarianceUDTF = _make_rastertogrid_udtf(
    "h3", "variance", _GRID_FLAT_DOUBLE_SCHEMA
)
_RstH3RasterToGridStddevUDTF = _make_rastertogrid_udtf(
    "h3", "stddev", _GRID_FLAT_DOUBLE_SCHEMA
)
_RstQuadbinRasterToGridAvgUDTF = _make_rastertogrid_udtf(
    "quadbin", "avg", _GRID_FLAT_DOUBLE_SCHEMA
)
_RstQuadbinRasterToGridCountUDTF = _make_rastertogrid_udtf(
    "quadbin", "count", _GRID_FLAT_DOUBLE_SCHEMA
)
_RstQuadbinRasterToGridMaxUDTF = _make_rastertogrid_udtf(
    "quadbin", "max", _GRID_FLAT_DOUBLE_SCHEMA
)
_RstQuadbinRasterToGridMinUDTF = _make_rastertogrid_udtf(
    "quadbin", "min", _GRID_FLAT_DOUBLE_SCHEMA
)
_RstQuadbinRasterToGridMedianUDTF = _make_rastertogrid_udtf(
    "quadbin", "median", _GRID_FLAT_DOUBLE_SCHEMA
)
_RstQuadbinRasterToGridSumUDTF = _make_rastertogrid_udtf(
    "quadbin", "sum", _GRID_FLAT_DOUBLE_SCHEMA
)
_RstQuadbinRasterToGridVarianceUDTF = _make_rastertogrid_udtf(
    "quadbin", "variance", _GRID_FLAT_DOUBLE_SCHEMA
)
_RstQuadbinRasterToGridStddevUDTF = _make_rastertogrid_udtf(
    "quadbin", "stddev", _GRID_FLAT_DOUBLE_SCHEMA
)
_RstBngRasterToGridAvgUDTF = _make_rastertogrid_udtf(
    "bng", "avg", _GRID_FLAT_STRING_SCHEMA, cellid_is_str=True
)
_RstBngRasterToGridCountUDTF = _make_rastertogrid_udtf(
    "bng", "count", _GRID_FLAT_STRING_SCHEMA, cellid_is_str=True
)
_RstBngRasterToGridMaxUDTF = _make_rastertogrid_udtf(
    "bng", "max", _GRID_FLAT_STRING_SCHEMA, cellid_is_str=True
)
_RstBngRasterToGridMinUDTF = _make_rastertogrid_udtf(
    "bng", "min", _GRID_FLAT_STRING_SCHEMA, cellid_is_str=True
)
_RstBngRasterToGridMedianUDTF = _make_rastertogrid_udtf(
    "bng", "median", _GRID_FLAT_STRING_SCHEMA, cellid_is_str=True
)
_RstBngRasterToGridSumUDTF = _make_rastertogrid_udtf(
    "bng", "sum", _GRID_FLAT_STRING_SCHEMA, cellid_is_str=True
)
_RstBngRasterToGridVarianceUDTF = _make_rastertogrid_udtf(
    "bng", "variance", _GRID_FLAT_STRING_SCHEMA, cellid_is_str=True
)
_RstBngRasterToGridStddevUDTF = _make_rastertogrid_udtf(
    "bng", "stddev", _GRID_FLAT_STRING_SCHEMA, cellid_is_str=True
)

# --- Tier 1i: custom-grid rastertogrid UDTFs --------------------------------
# SQL arg order: (tile, grid, resolution, [coverage], [assignment])
# grid is a custom-grid struct (produced by gbx_custom_grid(...)).
# cellID is LONG (custom cell ids are always signed int64).
_RstCustomRasterToGridAvgUDTF = _make_rastertogrid_udtf(
    "custom", "avg", _GRID_FLAT_DOUBLE_SCHEMA
)
_RstCustomRasterToGridCountUDTF = _make_rastertogrid_udtf(
    "custom", "count", _GRID_FLAT_DOUBLE_SCHEMA
)
_RstCustomRasterToGridMaxUDTF = _make_rastertogrid_udtf(
    "custom", "max", _GRID_FLAT_DOUBLE_SCHEMA
)
_RstCustomRasterToGridMinUDTF = _make_rastertogrid_udtf(
    "custom", "min", _GRID_FLAT_DOUBLE_SCHEMA
)
_RstCustomRasterToGridMedianUDTF = _make_rastertogrid_udtf(
    "custom", "median", _GRID_FLAT_DOUBLE_SCHEMA
)
_RstCustomRasterToGridSumUDTF = _make_rastertogrid_udtf(
    "custom", "sum", _GRID_FLAT_DOUBLE_SCHEMA
)
_RstCustomRasterToGridVarianceUDTF = _make_rastertogrid_udtf(
    "custom", "variance", _GRID_FLAT_DOUBLE_SCHEMA
)
_RstCustomRasterToGridStddevUDTF = _make_rastertogrid_udtf(
    "custom", "stddev", _GRID_FLAT_DOUBLE_SCHEMA
)


# ---------------------------------------------------------------------------
# Grouped aggregators (rst_*_agg)
# ---------------------------------------------------------------------------
# Spark 4.0 forbids a Python aggregate from returning a StructType, but allows
# a grouped-agg pandas_udf to return BINARY and a scalar UDF to wrap that result
# inside .agg(). So each public aggregator COMPOSES a BINARY grouped-agg UDF
# with a scalar ``as_tile`` UDF, yielding a tile struct transparently while
# preserving the heavyweight call pattern: df.groupBy(k).agg(rx.rst_*_agg(...)).
#
# The grouped-agg UDFs accept the tile STRUCT column directly (Arrow delivers a
# struct column to the pandas_udf as a Series of dict-like rows; we extract each
# member's ``raster`` bytes via row["raster"]). VERIFIED to work for both the
# Python .agg() path and SQL GROUP BY — no raster-bytes fallback needed.


def _tile_raster_bytes(row):
    """Extract raster bytes from a tile-struct row delivered by Arrow.

    Arrow hands a StructType column to a pandas_udf as a Series whose elements
    are dict-like (mapping field name -> value). Returns None for null rows.

    Virtual-aware: a materialized tile yields its bytes verbatim; a virtual tile
    (raster None, path set) is materialized through the front-door so grouped-agg
    reducers never silently drop a bytes-free row. A row missing both raster and
    path is empty -> None.
    """
    if row is None:
        return None
    d = row.asDict() if hasattr(row, "asDict") else row
    raster = d["raster"] if "raster" in d else None
    if raster is not None:
        return bytes(raster)
    # No materialized bytes: a virtual tile carries a path -> materialize it.
    if d.get("path") if hasattr(d, "get") else None:
        return ot.materialize_to_bytes(ot._to_virtual_tile(row)).raster
    return None


def _group_member(tile):
    """A tile as a member of a grouped merge, the form the merge core takes (``agg_core.merge_members``): the
    bytes of a materialized tile verbatim, a ``Ref`` for a virtual tile (a path and no bytes; the core reads it
    where, and as much as, the merge needs, never into the group's memory), or None for a NULL, empty or error
    tile. The same rule as :func:`_tile_raster_bytes` for what is a member, without materializing a virtual one.
    """
    if tile is None:
        return None
    d = tile.asDict() if hasattr(tile, "asDict") else tile
    raster = d["raster"] if "raster" in d else None
    if raster is not None:
        return bytes(raster)
    if d.get("path") if hasattr(d, "get") else None:
        return agg_core.Ref(tile)
    return None


# An aggregate over nothing but error tiles gives the first member's error tile as it is where its result is a
# tile (every key of its metadata, so the upstream diagnostic survives), but the BINARY a grouped-agg UDF returns
# has no place for one. The Python API's variants spell it as this prefix and the tile's cell id and metadata
# (JSON); the scalar that wraps the result turns it back into the error tile. No GTiff starts with a NUL byte (II
# or MM), so a payload is never mistaken for a raster. The SQL variants give NULL instead.
_ERROR_MAGIC = b"\x00GBXERR:"


def _only_error_tiles(tiles):
    """The members of a group as error tiles (:func:`_error_tile_of`) when it has nothing else, NULL members
    aside; else an empty list."""
    members = [t for t in tiles if t is not None]
    errors = [_error_tile_of(t) for t in members]
    return errors if members and all(e is not None for e in errors) else []


def _error_tile_of_group(errors):
    """The first of a group's error tiles (`errors`, from :func:`_error_tile_of`), as it is (the rule is
    ``core.arrays.first_error``). None for no errors."""
    return arrays_core.first_error(errors)


def _error_payload(errors):
    """:data:`_ERROR_MAGIC` payload for a group of nothing but error tiles (`errors`); None for no errors."""
    tile = _error_tile_of_group(errors)
    if tile is None:
        return None
    cellid = tile.get("cellid")
    return _ERROR_MAGIC + json.dumps(
        {
            "cellid": -1 if cellid is None else int(cellid),
            "metadata": dict(tile.get("metadata") or {}),
        }
    ).encode("utf-8")


def _tile_of_error_payload(payload):
    body = json.loads(payload[len(_ERROR_MAGIC) :].decode("utf-8"))
    tile = _serde.build_error_tile("", body["cellid"])
    tile["metadata"] = body["metadata"]
    return tile


# --- scalar as_tile UDFs: wrap an aggregated BINARY result into a tile struct
@_tile_udf(tiles=())
def _as_tile_udf(raster_bytes):
    if raster_bytes is None:
        return None
    rb = bytes(raster_bytes)
    if len(rb) == 0:
        return None
    if rb.startswith(_ERROR_MAGIC):
        return _tile_of_error_payload(rb)
    return _serde.build_tile(rb, "GTiff", 0)


# combineavg must carry the group's first cellid through to the output tile.
# Spark forbids mixing a grouped-agg pandas_udf with another aggregate (e.g.
# f.first) in the same .agg(), so we cannot pass the cellid as a sibling
# aggregate. Instead the grouped-agg UDF prepends an 8-byte big-endian cellid
# envelope onto the raster bytes; this scalar UDF strips it back off.
def _as_tile_cellid_envelope_udf_fn(raster_bytes):
    if raster_bytes is None:
        return None
    rb = bytes(raster_bytes)
    if len(rb) < 8:
        return None
    cellid = int.from_bytes(rb[:8], "big", signed=True)
    if rb[8:].startswith(_ERROR_MAGIC):
        return _tile_of_error_payload(rb[8:])
    return _serde.build_tile(rb[8:], "GTiff", cellid)


_as_tile_cellid_envelope_udf = _tile_udf(tiles=())(_as_tile_cellid_envelope_udf_fn)


# --- grouped-agg pandas_udf(BinaryType()) reducers --------------------------
# Magic marker used by the v2 force-output agg UDF to smuggle a file path
# through the BinaryType() return channel.  GTiff files always start with
# b"II" or b"MM", so a leading null byte unambiguously signals a path payload.
_VTPATH_MAGIC = b"\x00GBXVT:"


def _serverless_task() -> bool:
    """True in a task of a Serverless worker (its own memory budget, not a cap the session carried): the one place a
    group's size is judged before the merge, since the whole group is in the task's process at once.
    """
    from databricks.labs.gbx._gdal_policy import carried_read_cap
    from databricks.labs.gbx.manager import capabilities

    return capabilities.is_serverless() and carried_read_cap() is None


class SessionGroupedAgg:
    """A grouped-aggregate UDF returning BINARY whose FORM is chosen by the session that uses it, not at import.

    One body of work (:func:`_merge_agg_group`), up to three forms: *pandas_body* (Series in; the form of Spark 4.0, so of
    DBR 17.3 and 18, and what every session can run), *arrow_body* (Arrow arrays in; ``arrow_udf`` + ``GROUPED_AGG``) and
    *iter_body* (an iterator of a group's Arrow batches in; ``GROUPED_AGG_ITER``, which streams them into the merge so the
    group is not held whole). Which one runs is the capability registry's answer for the session
    (``capabilities.path(spark, op)``): the arrow forms need ``arrow_grouped_agg`` / ``arrow_grouped_agg_iter``, which
    need the client API AND a server of the right Spark version, and are off by default (``GBX_CAP_ARROW_GROUPED_AGG=1``,
    or the legacy ``GBX_ARROW_AGG=1``, ``GBX_CAP_ARROW_GROUPED_AGG_ITER=1``). The forms are built on first use.

    To the machinery that reads a UDF object (``is_light_udf``, ``carrying``) it looks like the pandas form; a registrar
    and a Column-API call ask for the session's form with :meth:`for_session`.
    """

    def __init__(self, op: str, pandas_body, arrow_body, iter_body):
        self._op = op
        self._bodies = {
            "arrow_iter": iter_body,
            "arrow": arrow_body,
            "pandas": pandas_body,
        }
        self._forms = {"pandas": pandas_udf(pandas_body, BinaryType())}
        self._lock = threading.Lock()

    def form(self, label: str):
        """The UDF of form *label* (``pandas``, ``arrow`` or ``arrow_iter``), built once."""
        with self._lock:
            if label not in self._forms:
                from pyspark.sql.functions import arrow_udf
                from pyspark.sql.pandas.functions import ArrowUDFType

                kind = {
                    "arrow": ArrowUDFType.GROUPED_AGG,
                    "arrow_iter": getattr(ArrowUDFType, "GROUPED_AGG_ITER", None),
                }[label]
                # the function type is spelled out: the body has no type hints to read it from (pyspark warns)
                with warnings.catch_warnings():
                    warnings.simplefilter("ignore", UserWarning)
                    self._forms[label] = arrow_udf(
                        self._bodies[label], BinaryType(), kind
                    )
            return self._forms[label]

    def for_session(self, spark):
        """The UDF form *spark* runs: the registry's choice for this aggregate on that session."""
        from databricks.labs.gbx.manager import capabilities

        return self.form(capabilities.path(spark, self._op).split(":", 1)[1])

    def __call__(self, *cols):
        from databricks.labs.gbx.ds.file_gbx import _resolve_session_for_cap

        spark = _resolve_session_for_cap()
        udf = self._forms["pandas"] if spark is None else self.for_session(spark)
        return udf(*cols)

    def __getattr__(self, name):
        # the pandas form's attributes (func, returnType, evalType, ...): only for a name not found on the instance
        forms = self.__dict__.get("_forms")
        if forms is None or name.startswith("__"):
            raise AttributeError(name)
        return getattr(forms["pandas"], name)


def _grouped_agg_udf(op, pandas_body, arrow_body, iter_body):
    """The grouped-aggregate UDF returning BINARY for aggregate *op*, in the form each session picks (see
    :class:`SessionGroupedAgg`). All the bodies run the one :func:`_merge_agg_group`."""
    return SessionGroupedAgg(op, pandas_body, arrow_body, iter_body)


def _arrow_rows(array):
    """The rows of an Arrow struct array (a group's tile column) one at a time, as dicts (None for a NULL row), their
    map fields (the metadata) as dicts too, as the pandas form gives them: one member's bytes are a Python object at a
    time, never the group's."""
    for i in range(len(array)):
        scalar = array[i]
        if not scalar.is_valid:
            yield None
            continue
        try:
            yield scalar.as_py(maps_as_pydicts="lossy")
        except TypeError:  # pyarrow before 13: a map is a list of pairs
            row = scalar.as_py()
            if isinstance(row.get("metadata"), list):
                row["metadata"] = dict(row["metadata"])
            yield row


def _fill_spool(rows, spool):
    """Feed a group's rows to *spool* as members. Returns ``(errors, others)``: the error tiles among the rows that are
    no members, and the count of rows that are (members, dropped or not). Bytes that do not open are dropped, as the
    aggregate always did; a file that cannot be read stops the query."""
    errors, others = [], 0
    for r in rows:
        if r is None:
            continue
        member = _group_member(r)
        if member is None:
            errors.append(_error_tile_of(r))
            continue
        others += 1
        spool.add(member, drop_bytes=True)
    return errors, others


def _only_errors(errors, others):
    """*errors* when the group has nothing but error tiles among its non-NULL rows, else an empty list."""
    return (
        errors if errors and not others and all(e is not None for e in errors) else []
    )


def _refuse_serverless_bytes(spool):
    """On a Serverless task the group's bytes are all in this process before the merge begins: judge them first (the
    references with nothing to apply cost nothing here; a reference with instructions was written out as bytes and
    is held like any bytes member, so it counts)."""
    if _serverless_task():
        held = [e.hdr.decoded for e in spool.entries if e.kind != "r"]
        agg_core.refuse_group_over_task_cap(len(held), sum(held))


def _merge_agg_group(rows, error_channel: bool, spill: bool = False):
    """The merge of a group of tile rows (the body of ``gbx_rst_merge_agg``): each row is taken as a member of the one
    core, bytes as they are and a virtual tile as its path and window (``agg_core.merge_members``), so a group of
    references costs the task nothing in bytes however many they are. *spill*: the rows are handed over one at a time
    and none is held by the caller (an Arrow array), so bytes members are kept in scratch files past a quarter of the
    merge budget.
    """
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    spool = agg_core._MemberSpool(spill=spill)
    try:
        errors, others = _fill_spool(rows, spool)
        if not len(spool):
            return (
                _error_payload(_only_errors(errors, others)) if error_channel else None
            )
        # NOTE: drop-count has no metadata carrier at this layer (a grouped-agg UDF returns bare bytes;
        # no struct/metadata assembly here). The skip still stops raising.
        try:
            _refuse_serverless_bytes(spool)
            # the bytes come back whole in one row: bounded by the cap the members are
            return spool.result(max_out=agg_core._merge_budget())
        except (agg_core.MosaicTooLarge, agg_core.ReadCapRefused) as exc:
            # Where the result is a tile this group's answer is its error tile. Bytes have no place for a reason and a
            # NULL reads as an empty group, so the aggregate raises with the Fix, never a silent NULL.
            if not error_channel:
                raise
            return _error_payload([_serde.build_error_tile(str(exc), 0)])
    finally:
        spool.close()


def _merge_agg_bytes(tile: pd.Series, error_channel: bool):
    return _merge_agg_group(iter(tile), error_channel)


def _merge_agg_arrow(tile, error_channel: bool):
    return _merge_agg_group(_arrow_rows(tile), error_channel, spill=True)


def _batches_rows(batches):
    """The rows of a group's tile column from an iterator of Arrow arrays (``GROUPED_AGG_ITER``): each batch's rows in
    turn, so only the batch at hand is held besides what the merge keeps (the spool), never the whole group.
    """
    for array in batches:
        yield from _arrow_rows(array)


def _merge_agg_arrow_iter(batches, error_channel: bool):
    return _merge_agg_group(_batches_rows(batches), error_channel, spill=True)


def _merge_agg_pandas(tile: pd.Series) -> bytes:
    return _merge_agg_bytes(tile, False)


def _merge_agg_arrow_sql(tile):
    return _merge_agg_arrow(tile, False)


def _merge_agg_tile_pandas(tile: pd.Series) -> bytes:
    """The Python API's variant of :func:`_merge_agg_udf`: a group of nothing but error tiles is the error payload."""
    return _merge_agg_bytes(tile, True)


def _merge_agg_tile_arrow(tile):
    return _merge_agg_arrow(tile, True)


def _merge_agg_arrow_sql_iter(batches):
    return _merge_agg_arrow_iter(batches, False)


def _merge_agg_tile_arrow_iter(batches):
    return _merge_agg_arrow_iter(batches, True)


_merge_agg_udf = _grouped_agg_udf(
    "merge_agg", _merge_agg_pandas, _merge_agg_arrow_sql, _merge_agg_arrow_sql_iter
)
_merge_agg_tile_udf = _grouped_agg_udf(
    "merge_agg",
    _merge_agg_tile_pandas,
    _merge_agg_tile_arrow,
    _merge_agg_tile_arrow_iter,
)


def _merge_agg_forced_group(rows, vdir, vprefix, spill: bool = False):
    """The force-output merge: the group's mosaic written under *vdir* (``_VTPATH_MAGIC`` + the path) with the same
    members and rules as :func:`_merge_agg_group`. The mosaic is copied from the local scratch straight to the directory
    (``[<prefix>_]0_0_0_<w>_<h>_<id>.tif``), a streamed one's bytes never read back. With no *vdir*
    (``materialize=True`` alone) the merged bytes come back as the natural form returns them.
    """
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    spool = agg_core._MemberSpool(spill=spill, overflow_parent=vdir)
    try:
        errors, others = _fill_spool(rows, spool)
        if not len(spool):
            return _error_payload(_only_errors(errors, others))
        try:
            _refuse_serverless_bytes(spool)
            merged = spool.result(to_dir=vdir, prefix=vprefix)
        except (agg_core.MosaicTooLarge, agg_core.ReadCapRefused) as exc:
            return _error_payload([_serde.build_error_tile(str(exc), 0)])
    finally:
        spool.close()
    if isinstance(
        merged, str
    ):  # written to the directory: the path travels, not the bytes
        return _VTPATH_MAGIC + merged.encode("utf-8")
    return bytes(
        merged
    )  # no directory (``materialize=True`` alone): the bytes, as the natural form returns them


def _first_scalar(values):
    """The first value of a broadcast literal column (a pandas Series or an Arrow array), None for no row."""
    if len(values) == 0:
        return None
    return values.iloc[0] if hasattr(values, "iloc") else values[0].as_py()


def _merge_agg_v2_pandas(
    tile: pd.Series, virtualize_dir: pd.Series, virtualize_prefix: pd.Series
) -> bytes:
    """Force-output variant of ``_merge_agg_udf`` (Python API only): the group's mosaic written to
    ``<virtualize_dir>/<prefix_>*.tif`` and returned as ``_VTPATH_MAGIC + path``; the companion scalar UDF
    ``_as_virtual_tile_from_path_udf`` decodes this back into a V2 tile struct with ``raster=None``.

    Every row in a group carries the same broadcast literal for ``virtualize_dir`` and ``virtualize_prefix``; we
    take the first.
    """
    return _merge_agg_forced_group(
        iter(tile), _first_scalar(virtualize_dir), _first_scalar(virtualize_prefix)
    )


def _merge_agg_v2_arrow(tile, virtualize_dir, virtualize_prefix) -> bytes:
    return _merge_agg_forced_group(
        _arrow_rows(tile),
        _first_scalar(virtualize_dir),
        _first_scalar(virtualize_prefix),
        spill=True,
    )


def _merge_agg_v2_arrow_iter(batches) -> bytes:
    """The iterator form of :func:`_merge_agg_v2_arrow`: each batch is ``(tile, virtualize_dir, virtualize_prefix)``;
    the two literals are read off the first batch (they are the same in every row of the group).
    """
    batches = iter(batches)
    head = next(batches, None)
    if head is None:  # a group with no batch: nothing to merge
        return _merge_agg_forced_group(iter(()), None, None, spill=True)
    rows = itertools.chain.from_iterable(
        _arrow_rows(b[0]) for b in itertools.chain([head], batches)
    )
    return _merge_agg_forced_group(
        rows, _first_scalar(head[1]), _first_scalar(head[2]), spill=True
    )


_merge_agg_v2_udf = _grouped_agg_udf(
    "merge_agg", _merge_agg_v2_pandas, _merge_agg_v2_arrow, _merge_agg_v2_arrow_iter
)


@_tile_udf(tiles=())
def _as_virtual_tile_from_path_udf(encoded):
    """Decode a ``_merge_agg_v2_udf`` BinaryType result into a V2 tile struct.

    When the bytes start with ``_VTPATH_MAGIC`` the payload is a file path
    and the result is a path-only (bytes-free) virtual tile; with
    ``_ERROR_MAGIC`` it is the error tile of a group of nothing but error
    tiles (see :func:`_error_payload`).  Any other
    non-null payload is treated as raw GTiff bytes (fallback, same as
    ``_as_tile_udf``).
    """
    if encoded is None:
        return None
    eb = bytes(encoded)
    if eb.startswith(_ERROR_MAGIC):
        return _tile_of_error_payload(eb)
    if eb.startswith(_VTPATH_MAGIC):
        path = eb[len(_VTPATH_MAGIC) :].decode("utf-8")
        vt = VirtualTile(cellid=0, path=path)
        return vt.to_row()
    # Fallback: plain raster bytes.
    if len(eb) == 0:
        return None
    return _serde.build_tile(eb, "GTiff", 0)


@pandas_udf(BinaryType())
def _combineavg_agg_udf(tile: pd.Series) -> bytes:
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    rasters = []
    cellid = 0
    first = True
    dropped = 0
    for r in tile:
        candidate = _tile_raster_bytes(r)
        if candidate is None:
            continue
        try:
            with _serde.open_tile(
                candidate, gate=False
            ):  # a validity probe: the decode gates
                pass
            if first:
                cid = r["cellid"]
                cellid = int(cid) if cid is not None else 0
                first = False
            rasters.append(candidate)
        except Exception:  # noqa: BLE001
            dropped += 1
            continue
    if not rasters:
        payload = _error_payload(_only_error_tiles(tile))
        return None if payload is None else (0).to_bytes(8, "big") + payload
    # a group the fold cannot cover (a row of the stack over the budget, an encoded result over the cap of a row) RAISES
    # with the Fix: the bytes have no place for a reason, and a NULL reads as an empty group
    out = agg_core.combineavg_tiles(rasters, max_out=agg_core._merge_budget())
    if out is None:
        return None
    # NOTE: drop-count has no metadata carrier at this layer (pandas_udf returns
    # bare bytes; no struct/metadata assembly here). The skip still stops raising.
    # Prepend an 8-byte big-endian cellid envelope (stripped by the scalar UDF).
    return cellid.to_bytes(8, "big", signed=True) + bytes(out)


@pandas_udf(BinaryType())
def _combineavg_agg_sql_udf(tile: pd.Series) -> bytes:
    # SQL registration variant: returns raw GTiff bytes (no cellid envelope), so
    # SQL callers can wrap it directly with gbx_rst_fromcontent(<agg>, 'GTiff').
    # SQL has no tile cellid concept beyond the struct, and the envelope would
    # corrupt fromcontent — so the SQL aggregate drops the cellid (always 0).
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    rasters = []
    dropped = 0
    for r in tile:
        candidate = _tile_raster_bytes(r)
        if candidate is None:
            continue
        try:
            with _serde.open_tile(
                candidate, gate=False
            ):  # a validity probe: the decode gates
                pass
            rasters.append(candidate)
        except Exception:  # noqa: BLE001
            dropped += 1
            continue
    if not rasters:
        return None
    # NOTE: drop-count has no metadata carrier at this layer (pandas_udf returns
    # bare bytes; no struct/metadata assembly here). The skip still stops raising.
    return agg_core.combineavg_tiles(rasters, max_out=agg_core._merge_budget())


@pandas_udf(BinaryType())
def _frombands_agg_udf(tile: pd.Series, band_index: pd.Series) -> bytes:
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    indexed = []
    dropped = 0
    for r, idx in zip(tile, band_index):
        if idx is None:
            continue
        candidate = _tile_raster_bytes(r)
        if candidate is None:
            continue
        try:
            with _serde.open_tile(
                candidate, gate=False
            ):  # a validity probe: the decode gates
                pass
            indexed.append((int(idx), candidate))
        except Exception:  # noqa: BLE001
            dropped += 1
            continue
    if not indexed:
        return None
    # NOTE: drop-count has no metadata carrier at this layer (pandas_udf returns
    # bare bytes; no struct/metadata assembly here). The skip still stops raising.
    return agg_core.frombands_tiles(indexed)


@pandas_udf(BinaryType())
def _frombands_agg_file_udf(
    tile: pd.Series, file_ref: pd.Series, band_index: pd.Series
) -> bytes:
    """FILE-aware frombands aggregator: reads virtual tiles via per-row FileRef."""
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    indexed = []
    dropped = 0
    for r, fref, idx in zip(tile, file_ref, band_index):
        if idx is None or r is None:
            continue
        try:
            vt = ot._to_virtual_tile(r)
            if vt.is_virtual():
                with ot._open(r, file_ref=fref) as ds:
                    candidate = _dataset_to_gtiff_bytes(ds)
            else:
                candidate = bytes(vt.raster)
            with _serde.open_tile(
                candidate, gate=False
            ):  # a validity probe: the decode gates
                pass
            indexed.append((int(idx), candidate))
        except Exception:  # noqa: BLE001
            dropped += 1
            continue
    if not indexed:
        return None
    return agg_core.frombands_tiles(indexed)


def _agg_geom_wkb(g):
    """One aggregate geometry as WKB bytes: WKB and EWKB bytes pass through untouched (the canonical burn order
    sorts on them); WKT and EWKT text is parsed by the shared ``parse_geom``. NULL, blank or unparseable text is
    None, so the row contributes no feature, as on the heavy tier."""
    if g is None:
        return None
    if isinstance(g, (bytes, bytearray, memoryview)):
        return bytes(g)
    from databricks.labs.gbx._geom import geom_to_wkb

    try:
        return geom_to_wkb(g)
    except Exception:  # noqa: BLE001 - text that is not a geometry skips the row
        return None


@pandas_udf(BinaryType())
def _rasterize_agg_udf(
    geom_wkb: pd.Series,
    value: pd.Series,
    xmin: pd.Series,
    ymin: pd.Series,
    xmax: pd.Series,
    ymax: pd.Series,
    width_px: pd.Series,
    height_px: pd.Series,
    srid: pd.Series,
) -> bytes:
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    features_list = [
        (w, float(v))
        for g, v in zip(geom_wkb, value)
        if not pd.isna(v)  # a NULL value arrives as NaN: the row is skipped
        for w in (_agg_geom_wkb(g),)
        if w is not None
    ]
    if not features_list:
        return None
    # Extent/size/srid are per-group constants; read them from the first row.
    return agg_core.rasterize_features(
        features_list,
        xmin.iloc[0],
        ymin.iloc[0],
        xmax.iloc[0],
        ymax.iloc[0],
        width_px.iloc[0],
        height_px.iloc[0],
        srid.iloc[0],
    )


def _derivedband_agg_bytes(
    tile: pd.Series, python_func: pd.Series, func_name: pd.Series, error_channel: bool
):
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    rasters = []
    dropped = 0
    for r in tile:
        candidate = _tile_raster_bytes(r)
        if candidate is None:
            continue
        try:
            with _serde.open_tile(
                candidate, gate=False
            ):  # a validity probe: the decode gates
                pass
            rasters.append(candidate)
        except Exception:  # noqa: BLE001
            dropped += 1
            continue
    if not rasters:
        return _error_payload(_only_error_tiles(tile)) if error_channel else None
    # NOTE: drop-count has no metadata carrier at this layer (pandas_udf returns
    # bare bytes; no struct/metadata assembly here). The skip still stops raising.
    # pyfunc/func_name are per-group constants; read them from the first row.
    try:
        return agg_core.derivedband_tiles(
            rasters, str(python_func.iloc[0]), str(func_name.iloc[0])
        )
    except (
        agg_core.ReadCapRefused
    ) as exc:  # this group's answer: its error tile where there is a channel, else it raises (never a silent NULL)
        if not error_channel:
            raise
        return _error_payload([_serde.build_error_tile(str(exc), 0)])


@pandas_udf(BinaryType())
def _derivedband_agg_udf(
    tile: pd.Series, python_func: pd.Series, func_name: pd.Series
) -> bytes:
    return _derivedband_agg_bytes(tile, python_func, func_name, False)


@pandas_udf(BinaryType())
def _derivedband_agg_tile_udf(
    tile: pd.Series, python_func: pd.Series, func_name: pd.Series
) -> bytes:
    """The Python API's variant of :func:`_derivedband_agg_udf`: a group of nothing but error tiles is the error payload."""
    return _derivedband_agg_bytes(tile, python_func, func_name, True)


@pandas_udf(BinaryType())
def _gridfrompoints_agg_udf(
    point: pd.Series,
    value: pd.Series,
    xmin: pd.Series,
    ymin: pd.Series,
    xmax: pd.Series,
    ymax: pd.Series,
    width_px: pd.Series,
    height_px: pd.Series,
    srid: pd.Series = None,
    power: pd.Series = None,
    max_pts: pd.Series = None,
    out_crs: pd.Series = None,
) -> bytes:
    from databricks.labs.gbx.pyrx import _env
    from databricks.labs.gbx.pyrx.core.tin import _parse_geom_elem

    _env.configure_gdal_env()
    xy = []
    vals = []
    for g, v in zip(point, value):
        if pd.isna(v) or g is None:  # a NULL value arrives as NaN
            continue
        geom = _parse_geom_elem(g)
        if geom is None or geom.is_empty:
            continue
        xy.append((geom.x, geom.y))
        vals.append(float(v))
    if not xy:
        return None
    # Extent/size/out-CRS/power/max_pts are per-group constants; read from row 0.
    srid0 = None if srid is None else srid.iloc[0]
    out_crs0 = None if out_crs is None else out_crs.iloc[0]
    return tin_core.idw_grid(
        xy,
        vals,
        xmin.iloc[0],
        ymin.iloc[0],
        xmax.iloc[0],
        ymax.iloc[0],
        int(width_px.iloc[0]),
        int(height_px.iloc[0]),
        out_srid=None if srid0 is None else int(srid0),
        power=2.0 if power is None else float(power.iloc[0]),
        max_pts=12 if max_pts is None else int(max_pts.iloc[0]),
        out_crs=out_crs0,
    )


@pandas_udf(BinaryType())
def _binpoints_agg_udf(
    x: pd.Series,
    y: pd.Series,
    z: pd.Series,
    xmin: pd.Series,
    ymin: pd.Series,
    xmax: pd.Series,
    ymax: pd.Series,
    w: pd.Series,
    h: pd.Series,
    srid: pd.Series,
    statistic: pd.Series = None,
) -> bytes:
    """Grouped-agg: stream one (x, y, z) scalar point per row into one raster.

    Returns raw GTiff bytes (BINARY). SQL callers wrap via
    gbx_rst_fromcontent(<agg>, 'GTiff') to recover a tile struct; the Python
    public function rst_binpoints_agg wraps automatically via _as_tile_udf.

    Extent/size/srid/statistic are per-group constants; only the first row's
    value is read.  Returns None for an empty group.
    """
    if len(x) == 0:
        return None
    if any(pd.isna(c.iloc[0]) for c in (xmin, ymin, xmax, ymax, w, h, srid)):
        return None  # a NULL extent, size or srid: no raster
    stat = (
        str(statistic.iloc[0])
        if statistic is not None
        and len(statistic) > 0
        and statistic.iloc[0] is not None
        else "max"
    )
    return binning.bin_points(
        x.to_numpy(dtype="float64"),
        y.to_numpy(dtype="float64"),
        z.to_numpy(dtype="float64"),
        float(xmin.iloc[0]),
        float(ymin.iloc[0]),
        float(xmax.iloc[0]),
        float(ymax.iloc[0]),
        int(w.iloc[0]),
        int(h.iloc[0]),
        int(srid.iloc[0]),
        stat,
    )


@pandas_udf(BinaryType())
def _dtmfromgeoms_agg_udf(
    point: pd.Series,
    breaklines: pd.Series,
    merge_tolerance: pd.Series,
    snap_tolerance: pd.Series,
    xmin: pd.Series,
    ymin: pd.Series,
    xmax: pd.Series,
    ymax: pd.Series,
    width_px: pd.Series,
    height_px: pd.Series,
    srid: pd.Series = None,
    no_data: pd.Series = None,
    out_crs: pd.Series = None,
) -> bytes:
    from databricks.labs.gbx.pyrx import _env
    from databricks.labs.gbx.pyrx.core.tin import _parse_geom_elem

    _env.configure_gdal_env()
    pts = []
    for g in point:
        geom = _parse_geom_elem(g)
        if geom is None or geom.is_empty:
            continue
        if not geom.has_z:
            raise ValueError(
                "rst_dtmfromgeoms_agg: point has no Z coordinate — supply 3D WKB "
                "(e.g. 'POINT Z (x y z)')"
            )
        c = geom.coords[0]
        pts.append((c[0], c[1], c[2]))
    if not pts:
        return None
    # breaklines is a per-group constant ARRAY of geoms (WKB/EWKB/WKT/EWKT);
    # read from row 0 and let delaunay_dtm decode each element.
    bl_arr = breaklines.iloc[0]
    bl = [b for b in bl_arr if b is not None] if bl_arr is not None else None
    srid0 = None if srid is None else srid.iloc[0]
    out_crs0 = None if out_crs is None else out_crs.iloc[0]
    return tin_core.delaunay_dtm(
        pts,
        bl,
        xmin.iloc[0],
        ymin.iloc[0],
        xmax.iloc[0],
        ymax.iloc[0],
        int(width_px.iloc[0]),
        int(height_px.iloc[0]),
        out_srid=None if srid0 is None else int(srid0),
        no_data=-9999.0 if no_data is None else float(no_data.iloc[0]),
        out_crs=out_crs0,
    )


_NO_VALUE = cellraster_core._NO_VALUE
_max_value_per_cell = cellraster_core.max_value_per_cell


def _rasterize_agg_body(
    cell_values,
    cells,
    _ad,
    grid_name,
    _srid,
    pixel_size_s,
    xmin_s,
    ymin_s,
    xmax_s,
    ymax_s,
    width_s,
    height_s,
    mode_s,
    kring_pad_s,
):
    """Shared gridspec + burn body for per-grid rasterize_agg UDFs: the per-group constants arrive as Series (or None);
    the work is ``cellraster.rasterize_cells``.

    ``cell_values``: {raw_id: float}; ``cells``: [raw_id, ...]; ``_ad``: the per-grid adapter; ``_srid``: the resolved
    output CRS. Returns raw GTiff bytes or None.
    """

    def _val(s):
        # a NULL arrives as None in an object column and as NaN in a numeric one (an INT or DOUBLE constant)
        return None if s is None or pd.isna(s.iloc[0]) else s.iloc[0]

    return cellraster_core.rasterize_cells(
        cell_values,
        cells,
        _ad,
        grid_name,
        _srid,
        *(
            _val(s)
            for s in (
                pixel_size_s,
                xmin_s,
                ymin_s,
                xmax_s,
                ymax_s,
                width_s,
                height_s,
                mode_s,
                kring_pad_s,
            )
        ),
    )


def _build_rst_h3_rasterize_agg_udf(grid_dirs=None):
    """The ``gbx_rst_h3_rasterize_agg`` UDF of a registration: it carries the PROJ grid directories registered on
    the driver (a worker has no registry); the output CRS may need a grid. None: this process's own.
    """

    @pandas_udf(BinaryType())
    def _rst_h3_rasterize_agg_udf(
        cellid: pd.Series,
        value: pd.Series,
        srid: pd.Series,
        pixel_size: pd.Series,
        xmin: pd.Series,
        ymin: pd.Series,
        xmax: pd.Series,
        ymax: pd.Series,
        width: pd.Series,
        height: pd.Series,
        mode: pd.Series,
        kring_pad: pd.Series,
        out_crs: pd.Series = None,
    ) -> bytes:
        from databricks.labs.gbx.pyrx import _env
        from databricks.labs.gbx.pyrx.core import cellraster as cr

        _env.configure_gdal_env(extra_proj_dirs=grid_dirs)
        # Zip cellid and value TOGETHER first so each value stays paired with its own
        # cellid, then drop pairs whose cellid is null.  Filtering cellid before zipping
        # would misalign values when nulls appear in the middle of the series.
        # pd.notna guards both Python None and float NaN (PySpark delivers a null Long
        # as float('nan') inside the pandas Series, so `c is not None` is insufficient).
        pairs = [(c, v) for c, v in zip(cellid, value) if pd.notna(c)]
        if not pairs:
            return None
        # Guard: if cellid arrived as float64 (a null-containing BIGINT column causes
        # PySpark/Arrow to upcast the Series), any H3 id > 2**53 has already been
        # silently rounded.  Fail loud instead of burning wrong pixels.  The Python
        # wrapper (rst_h3_rasterize_agg) casts to STRING before calling this UDF, so
        # it never triggers this guard.  SQL callers that pass a BIGINT column with
        # nulls should use CAST(cellid AS STRING).
        if pd.api.types.is_float_dtype(cellid) and any(
            abs(float(c)) > 2**53 for c, _ in pairs
        ):
            raise ValueError(
                "rst_h3_rasterize_agg: cellid column contains large H3 ids (> 2**53) "
                "but arrived as float64 — a null in a BIGINT cellid column caused "
                "PySpark/Arrow to upcast the Series, silently rounding cell ids.  "
                "Pass CAST(cellid AS STRING) to the SQL UDF, or use the Python "
                "rst_h3_rasterize_agg() wrapper which applies this cast automatically."
            )
        cells = [int(c) for c, _ in pairs]
        # A null value arrives as None or np.nan (a typed Double column); the helper reads
        # both as null, and resolves a repeated cell by the id the grid stores it under.
        vals = [None if pd.isna(v) else v for _, v in pairs]
        cell_values = _max_value_per_cell(
            cells, vals, cr._adapter("h3").to_key, typed=value.dtype != object
        )
        _srid = _cell_out_srid(
            "gbx_rst_h3_rasterize_agg",
            None if srid is None else srid.iloc[0],
            None if out_crs is None else out_crs.iloc[0],
        )
        return _rasterize_agg_body(
            cell_values,
            cells,
            cr._adapter("h3"),
            "h3",
            _srid,
            pixel_size,
            xmin,
            ymin,
            xmax,
            ymax,
            width,
            height,
            mode,
            kring_pad,
        )

    return _rst_h3_rasterize_agg_udf


_rst_h3_rasterize_agg_udf = _build_rst_h3_rasterize_agg_udf()


def _build_rst_quadbin_rasterize_agg_udf(grid_dirs=None):
    """The ``gbx_rst_quadbin_rasterize_agg`` UDF of a registration: it carries the PROJ grid directories registered on
    the driver (a worker has no registry); the output CRS may need a grid. None: this process's own.
    """

    @pandas_udf(BinaryType())
    def _rst_quadbin_rasterize_agg_udf(
        cellid: pd.Series,
        value: pd.Series,
        srid: pd.Series,
        pixel_size: pd.Series,
        xmin: pd.Series,
        ymin: pd.Series,
        xmax: pd.Series,
        ymax: pd.Series,
        width: pd.Series,
        height: pd.Series,
        mode: pd.Series,
        kring_pad: pd.Series,
        out_crs: pd.Series = None,
    ) -> bytes:
        from databricks.labs.gbx.pyrx import _env
        from databricks.labs.gbx.pyrx.core import cellraster as cr

        _env.configure_gdal_env(extra_proj_dirs=grid_dirs)
        # Zip cellid and value TOGETHER first so each value stays paired with its own
        # cellid, then drop pairs whose cellid is null.  Filtering cellid before zipping
        # would misalign values when nulls appear in the middle of the series.
        # pd.notna guards both Python None and float NaN (PySpark delivers a null Long
        # as float('nan') inside the pandas Series, so `c is not None` is insufficient).
        pairs = [(c, v) for c, v in zip(cellid, value) if pd.notna(c)]
        if not pairs:
            return None
        # Guard: if cellid arrived as float64 (a null-containing BIGINT column causes
        # PySpark/Arrow to upcast the Series), any quadbin id > 2**53 has already been
        # silently rounded.  Fail loud instead of burning wrong pixels.  The Python
        # wrapper (rst_quadbin_rasterize_agg) casts to STRING before calling this UDF,
        # so it never triggers this guard.  SQL callers that pass a BIGINT column with
        # nulls should use CAST(cellid AS STRING).
        if pd.api.types.is_float_dtype(cellid) and any(
            abs(float(c)) > 2**53 for c, _ in pairs
        ):
            raise ValueError(
                "rst_quadbin_rasterize_agg: cellid column contains large quadbin ids "
                "(> 2**53) but arrived as float64 — a null in a BIGINT cellid column "
                "caused PySpark/Arrow to upcast the Series, silently rounding cell ids.  "
                "Pass CAST(cellid AS STRING) to the SQL UDF, or use the Python "
                "rst_quadbin_rasterize_agg() wrapper which applies this cast automatically."
            )
        cells = [int(c) for c, _ in pairs]
        # A null value arrives as None or np.nan (a typed Double column); the helper reads
        # both as null, and resolves a repeated cell by the id the grid stores it under.
        vals = [None if pd.isna(v) else v for _, v in pairs]
        cell_values = _max_value_per_cell(
            cells, vals, cr._adapter("quadbin").to_key, typed=value.dtype != object
        )
        _srid = _cell_out_srid(
            "gbx_rst_quadbin_rasterize_agg",
            None if srid is None else srid.iloc[0],
            None if out_crs is None else out_crs.iloc[0],
        )
        return _rasterize_agg_body(
            cell_values,
            cells,
            cr._adapter("quadbin"),
            "quadbin",
            _srid,
            pixel_size,
            xmin,
            ymin,
            xmax,
            ymax,
            width,
            height,
            mode,
            kring_pad,
        )

    return _rst_quadbin_rasterize_agg_udf


_rst_quadbin_rasterize_agg_udf = _build_rst_quadbin_rasterize_agg_udf()


# The refusal of a non-NULL out_crs: the same text on both tiers (the heavy tier's RST_BNG_RasterizeAgg.OutCrsRefusal).
BNG_OUT_CRS_REFUSAL = (
    "gbx_rst_bng_rasterize_agg: out_crs is not supported; the output is always EPSG:27700. "
    "Fix: pass NULL for out_crs, then reproject the tile with gbx_rst_transformcrs."
)


def _build_rst_bng_rasterize_agg_udf(grid_dirs=None):
    """The ``gbx_rst_bng_rasterize_agg`` UDF of a registration: it carries the PROJ grid directories registered on
    the driver (a worker has no registry); the output CRS may need a grid. None: this process's own.
    """

    @pandas_udf(BinaryType())
    def _rst_bng_rasterize_agg_udf(
        cellid: pd.Series,
        value: pd.Series,
        srid: pd.Series,
        pixel_size: pd.Series,
        xmin: pd.Series,
        ymin: pd.Series,
        xmax: pd.Series,
        ymax: pd.Series,
        width: pd.Series,
        height: pd.Series,
        mode: pd.Series,
        kring_pad: pd.Series,
        out_crs: pd.Series = None,
    ) -> bytes:
        from databricks.labs.gbx.pyrx import _env
        from databricks.labs.gbx.pyrx.core import cellraster as cr

        if out_crs is not None and any(pd.notna(v) for v in out_crs):
            raise ValueError(BNG_OUT_CRS_REFUSAL)
        _env.configure_gdal_env(extra_proj_dirs=grid_dirs)
        # BNG cell ids are STRING on the public surface (e.g. "TQ3080"); the adapter
        # parses each to the internal Long via pygx._bng.parse (single source of truth).
        # Zip cellid and value TOGETHER first so each value stays paired with its own
        # cellid, then drop pairs whose cellid is null.  Filtering cellid before zipping
        # would misalign values when nulls appear in the middle of the series.
        # pd.notna guards both Python None and float NaN consistently across grid types.
        pairs = [(c, v) for c, v in zip(cellid, value) if pd.notna(c)]
        if not pairs:
            return None
        cells = [str(c) for c, _ in pairs]
        # A null value arrives as None or np.nan (a typed Double column); the helper reads
        # both as null, and resolves a repeated cell by the id the grid stores it under.
        vals = [None if pd.isna(v) else v for _, v in pairs]
        cell_values = _max_value_per_cell(
            cells, vals, cr._adapter("bng").to_key, typed=value.dtype != object
        )
        # BNG is EPSG:27700-native; the srid arg is a no-op (forced 27700). The sample
        # points and output raster are both 27700 -- NO WGS84 hop.
        return _rasterize_agg_body(
            cell_values,
            cells,
            cr._adapter("bng"),
            "bng",
            27700,
            pixel_size,
            xmin,
            ymin,
            xmax,
            ymax,
            width,
            height,
            mode,
            kring_pad,
        )

    return _rst_bng_rasterize_agg_udf


_rst_bng_rasterize_agg_udf = _build_rst_bng_rasterize_agg_udf()


# --- custom rasterize_agg (13-arg: cellid, value, grid struct, then options) ---


def _build_rst_custom_rasterize_agg_udf(grid_dirs=None):
    """The ``gbx_rst_custom_rasterize_agg`` UDF of a registration: it carries the PROJ grid directories registered on
    the driver (a worker has no registry); the output CRS may need a grid. None: this process's own.
    """

    @pandas_udf(BinaryType())
    def _rst_custom_rasterize_agg_udf(
        cellid: pd.Series,
        value: pd.Series,
        grid: pd.Series,
        out_srid: pd.Series,
        pixel_size: pd.Series,
        xmin: pd.Series,
        ymin: pd.Series,
        xmax: pd.Series,
        ymax: pd.Series,
        width: pd.Series,
        height: pd.Series,
        mode: pd.Series,
        kring_pad: pd.Series,
    ) -> bytes:
        """Rasterize custom-grid cells onto a regular pixel grid (centroid burn).

        Arg order (pinned, must match heavy RST_Custom_RasterizeAgg):
            cellid, value, grid, out_srid, pixel_size,
            xmin, ymin, xmax, ymax, width, height, mode, kring_pad  -- 13 args.

        ``grid`` is a CUSTOM_GRID_SCHEMA struct column (produced by
        ``gbx_custom_grid(...)``).  All rows in a group carry the same grid conf;
        only the first row is read.  ``out_srid`` defaults to the grid's ``srid``
        when null; if both are absent (grid.srid==-1 and out_srid is null),
        raises ValueError.
        """
        from databricks.labs.gbx.pygx._custom import conf_from_row
        from databricks.labs.gbx.pyrx import _env
        from databricks.labs.gbx.pyrx.core import cellraster as cr

        _env.configure_gdal_env(extra_proj_dirs=grid_dirs)
        # Zip cellid and value TOGETHER first so each value stays paired with its own
        # cellid, then drop pairs whose cellid is null.
        # pd.notna guards both Python None and float NaN (PySpark delivers a null Long
        # as float('nan') inside the pandas Series, so `c is not None` is insufficient).
        pairs = [(c, v) for c, v in zip(cellid, value) if pd.notna(c)]
        if not pairs:
            return None
        # Guard: if cellid arrived as float64 (a null-containing BIGINT column causes
        # PySpark/Arrow to upcast the Series), any custom id > 2**53 has already been
        # silently rounded.  The Python wrapper (rst_custom_rasterize_agg) casts to
        # STRING before calling this UDF, so it never triggers.  SQL callers that pass
        # a BIGINT column with nulls should use CAST(cellid AS STRING).
        if pd.api.types.is_float_dtype(cellid) and any(
            abs(float(c)) > 2**53 for c, _ in pairs
        ):
            raise ValueError(
                "rst_custom_rasterize_agg: cellid column contains large custom ids "
                "(> 2**53) but arrived as float64 — a null in a BIGINT cellid column "
                "caused PySpark/Arrow to upcast the Series, silently rounding cell ids.  "
                "Pass CAST(cellid AS STRING) to the SQL UDF, or use the Python "
                "rst_custom_rasterize_agg() wrapper which applies this cast automatically."
            )
        cells = [int(c) for c, _ in pairs]
        # A null value arrives as None or np.nan (a typed Double column); the helper reads
        # both as null. Custom ids are stored as the int they arrive as, so no key is needed.
        vals = [None if pd.isna(v) else v for _, v in pairs]
        cell_values = _max_value_per_cell(cells, vals, typed=value.dtype != object)

        # Extract the grid conf from the first row (per-group constant).
        conf = conf_from_row(grid.iloc[0])

        # Resolve output CRS: out_srid arg wins; else grid's srid; else error.
        if out_srid is not None and out_srid.iloc[0] is not None:
            _srid = int(out_srid.iloc[0])
        elif conf.srid != -1:
            _srid = conf.srid
        else:
            raise ValueError(
                "rst_custom_rasterize_agg: grid has no CRS (srid=-1); "
                "supply out_srid explicitly."
            )
        # Build a per-call custom adapter; fallback_srid makes _reproject a no-op
        # when the grid has srid==-1 and out_srid was supplied.
        _ad = cr._CustomAdapter(conf, fallback_srid=_srid)
        return _rasterize_agg_body(
            cell_values,
            cells,
            _ad,
            "custom",
            _srid,
            pixel_size,
            xmin,
            ymin,
            xmax,
            ymax,
            width,
            height,
            mode,
            kring_pad,
        )

    return _rst_custom_rasterize_agg_udf


_rst_custom_rasterize_agg_udf = _build_rst_custom_rasterize_agg_udf()


# --- the scalar twins of the cell rasterizers: the group arrives as an array of (cellid, value) structs ------------
# The same answer as the aggregate over the same cells (the rules are `_max_value_per_cell` and `_rasterize_agg_body`),
# for a group that is built in a step of its own (`collect_list(struct(cellid, value))`). A NULL cell id in the array is
# skipped: an array holds the exact ints, so the float64 rounding that makes an aggregate refuse a NULL beside BIGINT ids
# cannot happen here.


def _as_series(v):
    """One per-group constant as the Series the aggregates' bodies read it from."""
    return pd.Series([v], dtype=object)


def _twin_cells(cells):
    """(ids, values) of the array's structs, the NULL cell ids dropped; values stay as they are (None or NaN)."""
    rows = [
        (c["cellid"], c["value"])
        for c in (cells or ())
        if c is not None and c["cellid"] is not None
    ]
    return [r[0] for r in rows], [r[1] for r in rows]


def _twin_burn(
    grid,
    ad,
    key,
    ids,
    values,
    srid,
    pixel_size,
    xmin,
    ymin,
    xmax,
    ymax,
    width,
    height,
    mode,
    kring_pad,
):
    from databricks.labs.gbx.pyrx import _env

    _env.configure_gdal_env()
    vals = [None if v is None or v != v else float(v) for v in values]
    cell_values = _max_value_per_cell(ids, vals, key, typed=True)
    return cellraster_core.rasterize_cells(
        cell_values, ids, ad, grid, srid, pixel_size, xmin, ymin, xmax, ymax,
        width, height, mode, kring_pad,
    )  # fmt: skip


@_tile_udf(returns=BinaryType(), tiles=(), tile_arrays=(0,))
def _rst_bng_rasterize_udf(
    cells,
    out_srid,
    pixel_size,
    xmin,
    ymin,
    xmax,
    ymax,
    width,
    height,
    mode,
    kring_pad,
    out_crs=None,
):
    from databricks.labs.gbx.pyrx.core import cellraster as cr

    if out_crs is not None:
        raise ValueError(BNG_OUT_CRS_REFUSAL.replace("_agg:", ":", 1))
    ids, values = _twin_cells(cells)
    if not ids:
        return None
    ad = cr._adapter("bng")
    return _twin_burn(
        "bng", ad, ad.to_key, [str(c) for c in ids], values, 27700, pixel_size,
        xmin, ymin, xmax, ymax, width, height, mode, kring_pad,
    )  # fmt: skip


_cell_out_srid = cellraster_core.cell_out_srid


def _twin_lonlat(
    grid,
    cells,
    out_srid,
    pixel_size,
    xmin,
    ymin,
    xmax,
    ymax,
    width,
    height,
    mode,
    kring_pad,
    out_crs,
):
    from databricks.labs.gbx.pyrx.core import cellraster as cr

    ids, values = _twin_cells(cells)
    if not ids:
        return None
    ad = cr._adapter(grid)
    srid = _cell_out_srid(f"gbx_rst_{grid}_rasterize", out_srid, out_crs)
    return _twin_burn(
        grid, ad, ad.to_key, [int(c) for c in ids], values, srid, pixel_size,
        xmin, ymin, xmax, ymax, width, height, mode, kring_pad,
    )  # fmt: skip


@_tile_udf(returns=BinaryType(), tiles=(), tile_arrays=(0,))
def _rst_h3_rasterize_udf(
    cells,
    out_srid,
    pixel_size,
    xmin,
    ymin,
    xmax,
    ymax,
    width,
    height,
    mode,
    kring_pad,
    out_crs=None,
):
    return _twin_lonlat(
        "h3",
        cells,
        out_srid,
        pixel_size,
        xmin,
        ymin,
        xmax,
        ymax,
        width,
        height,
        mode,
        kring_pad,
        out_crs,
    )


@_tile_udf(returns=BinaryType(), tiles=(), tile_arrays=(0,))
def _rst_quadbin_rasterize_udf(
    cells,
    out_srid,
    pixel_size,
    xmin,
    ymin,
    xmax,
    ymax,
    width,
    height,
    mode,
    kring_pad,
    out_crs=None,
):
    return _twin_lonlat(
        "quadbin",
        cells,
        out_srid,
        pixel_size,
        xmin,
        ymin,
        xmax,
        ymax,
        width,
        height,
        mode,
        kring_pad,
        out_crs,
    )


@_tile_udf(returns=BinaryType(), tiles=(), tile_arrays=(0,))
def _rst_custom_rasterize_udf(
    cells,
    grid,
    out_srid,
    pixel_size,
    xmin,
    ymin,
    xmax,
    ymax,
    width,
    height,
    mode,
    kring_pad,
):
    from databricks.labs.gbx.pygx._custom import conf_from_row
    from databricks.labs.gbx.pyrx.core import cellraster as cr

    ids, values = _twin_cells(cells)
    if not ids:
        return None
    conf = conf_from_row(grid)
    if out_srid is not None:
        srid = int(out_srid)
    elif conf.srid != -1:
        srid = conf.srid
    else:
        raise ValueError(
            "rst_custom_rasterize: grid has no CRS (srid=-1); supply out_srid explicitly."
        )
    ad = cr._CustomAdapter(conf, fallback_srid=srid)
    return _twin_burn(
        "custom", ad, None, [int(c) for c in ids], values, srid, pixel_size,
        xmin, ymin, xmax, ymax, width, height, mode, kring_pad,
    )  # fmt: skip


# --- the table functions: a grouped merge / rasterize over `TABLE(...) PARTITION BY` --------------------------------
#
# `gbx_rst_merge_tvf` and `gbx_rst_bng_rasterize_tvf` answer what `gbx_rst_merge_agg` and `gbx_rst_bng_rasterize_agg`
# answer, one row per partition, from a table argument a task reads a row at a time. The rasterize keeps only
# cell -> value (bounded by the distinct cells of a partition), so a group of millions of cells never sits in one
# Arrow batch the way an aggregate's group does; the merge holds the partition's tiles, as the aggregate does. A repeated
# cell keeps its largest value, a NULL value (None or NaN) never wins over a number, and a cell of nothing but
# NULLs burns NaN (`_max_value_per_cell`).


def _keep_larger(best, cell, value):
    """Fold one (cell, value) into `best` ({cell: value, or None for null}) by the rule of `_max_value_per_cell`.

    The one place the table function decides what a repeated cell keeps: it sees the group a row at a time.
    """
    v = None if value is None or value != value else float(value)
    cur = best.get(cell, _NO_VALUE)
    if cur is _NO_VALUE or (v is not None and (cur is None or v > cur)):
        best[cell] = v


def _burn_best(best, xmin, ymin, xmax, ymax, width, height):
    """The canvas of `best` ({cell: value or None}) as GTiff bytes: what the aggregate gives for the same cells."""
    ad = cellraster_core._adapter("bng")
    cells = list(best)
    s = _as_series  # _rasterize_agg_body reads .iloc[0]
    return _rasterize_agg_body(
        _max_value_per_cell(cells, [best[c] for c in cells], ad.to_key),
        cells,
        ad,
        "bng",
        27700,
        s(None),
        s(xmin),
        s(ymin),
        s(xmax),
        s(ymax),
        s(width),
        s(height),
        s("centroids"),
        s(0),
    )


def _table_member(tile):
    """The member a table row's tile is for a merge: bytes verbatim, a ``Ref`` for a virtual tile, or None for an
    error tile (it failed upstream) or an empty one. Not a place to fail: the group still has an answer.
    """
    if _error_tile_of(tile) is not None:
        return None
    return _group_member(tile)


def _table_column(row, fn_name, column, columns):
    """`row[column]`, or a ValueError that names the columns the table argument must have."""
    try:
        return row[column]
    except (KeyError, ValueError, AttributeError):
        raise ValueError(
            f"{fn_name}: the table argument has no column {column!r}. "
            f"Fix: pass TABLE(SELECT {', '.join(columns)} FROM ...) PARTITION BY (key)."
        ) from None


def _same_partition(fn_name, rows_seen, held, key):
    """`key`, after checking it is the key the partition holds so far (`rows_seen` says whether it holds one). A
    table function gives one row per partition, so a call not partitioned by `key` would burn or merge rows of
    different keys into one output under the last key: raise instead.
    """
    if rows_seen and held != key:
        raise ValueError(
            f"{fn_name}: one partition holds more than one key ({held!r} and {key!r}). "
            "Fix: call it as TABLE(SELECT key, ... FROM ...) PARTITION BY (key)."
        )
    return key


def _table_tile(row, fn_name, columns):
    """The `tile` column of a table row, which must be a TILE struct: raw BINARY has no cell id or metadata for the
    merge to read, so it raises with the Fix (wrap the bytes with gbx_rst_fromcontent) instead of a TypeError.
    """
    tile = _table_column(row, fn_name, "tile", columns)
    if isinstance(tile, (bytes, bytearray, memoryview)):
        raise ValueError(
            f"{fn_name}: the 'tile' column is BINARY, not a TILE struct. "
            "Fix: pass gbx_rst_fromcontent(<bytes>, 'GTiff') as tile."
        )
    return tile


def _refuse_serverless_partition_by(fn_name, agg_name):
    """Raise on Serverless: its Python table-function engine (`_udtf.py`, `_get_table_arg`) raises an opaque
    `IndexError: list index out of range` on the second row a task passes to ANY `TABLE(...) PARTITION BY` function
    (measured on environments 6 with a plain pyspark UDTF, so not a GeoBrix fault). The aggregate is the
    Serverless form of the same result; a dedicated or standard cluster runs the table function.
    """
    from databricks.labs.gbx.manager.capabilities import is_serverless

    if is_serverless():
        raise RuntimeError(
            f"{fn_name}: Serverless cannot run a table function over TABLE(...) PARTITION BY "
            "(its Python engine fails with IndexError in _udtf.py _get_table_arg once a task holds more than one row). "
            f"Fix: call {agg_name} on Serverless, or run {fn_name} on a dedicated or standard cluster."
        )


@udtf(returnType="key string, raster binary")
class _RstMergeTvf:
    """`gbx_rst_merge_tvf`: the partition's tiles merged into one mosaic (the table function of `gbx_rst_merge_agg`).

    A row at a time goes to the one merge core (``agg_core._MemberSpool``): a virtual tile as its path and window, bytes
    into a local scratch file once they pass a quarter of the merge budget. The task holds no more than that
    however many rows the partition has."""

    def __init__(self):
        from databricks.labs.gbx.pyrx import _env

        _refuse_serverless_partition_by("gbx_rst_merge_tvf", "gbx_rst_merge_agg")
        _env.configure_gdal_env()
        self.key, self.rows = None, 0
        self.spool = agg_core._MemberSpool(spill=True)

    def eval(self, row):
        name, columns = "gbx_rst_merge_tvf", ("key", "tile")
        self.key = _same_partition(
            name, self.rows, self.key, _table_column(row, name, "key", columns)
        )
        self.rows += 1
        member = _table_member(_table_tile(row, name, columns))
        if member is not None:
            self.spool.add(member, drop_bytes=True)

    def terminate(self):
        try:
            if len(self.spool):
                # as the aggregate: a group past what a merge can build raises with the Fix, never a silent missing group
                yield self.key, self.spool.result(max_out=agg_core._merge_budget())
        finally:
            self.spool.close()


@udtf(returnType="key string, raster binary")
class _RstBngRasterizeTvf:
    """`gbx_rst_bng_rasterize_tvf`: the partition's BNG cells burned onto an explicit canvas in EPSG:27700."""

    _COLUMNS = ("key", "cellid", "value")

    def __init__(self):
        from databricks.labs.gbx.pyrx import _env

        _refuse_serverless_partition_by(
            "gbx_rst_bng_rasterize_tvf", "gbx_rst_bng_rasterize_agg"
        )
        _env.configure_gdal_env()
        self.key, self.best, self.canvas, self.rows = None, {}, None, 0

    def eval(self, row, xmin, ymin, xmax, ymax, width, height):
        name = "gbx_rst_bng_rasterize_tvf"
        canvas = dict(
            xmin=xmin, ymin=ymin, xmax=xmax, ymax=ymax, width=width, height=height
        )
        for c, v in canvas.items():
            if v is None or (isinstance(v, float) and v != v):
                raise ValueError(
                    f"{name}: the canvas constant {c!r} is NULL. "
                    "Fix: pass xmin, ymin, xmax, ymax, width and height as plain numbers."
                )
        self.key = _same_partition(
            name, self.rows, self.key, _table_column(row, name, "key", self._COLUMNS)
        )
        self.rows += 1
        cell = _table_column(row, name, "cellid", self._COLUMNS)
        value = _table_column(row, name, "value", self._COLUMNS)
        if cell is None:
            return
        _keep_larger(self.best, cell, value)
        self.canvas = (xmin, ymin, xmax, ymax, width, height)

    def terminate(self):
        if self.best:
            yield self.key, _burn_best(self.best, *self.canvas)


# --- public Column wrappers (compose grouped-agg BINARY + scalar as_tile) ----
def _merge_agg_forced(tile, virtualize_dir, virtualize_prefix, materialize):
    """The force-output form of ``gbx_rst_merge_agg`` that ``rasterx.functions.rst_merge_agg`` runs when
    ``virtualize_dir``, ``virtualize_prefix`` or ``materialize`` is set: the group's mosaic as a tile struct, written
    under ``virtualize_dir`` (a path-only tile) so a large mosaic never travels as Arrow bytes. The arguments are
    Columns (``_api.force_output`` passes the force-output literals as ``lit``)."""
    return _as_virtual_tile_from_path_udf(
        _merge_agg_v2_udf(tile, virtualize_dir, virtualize_prefix)
    )


def _light_rst_merge_agg(
    tile: ColLike,
    virtualize_dir: Optional[str] = None,
    virtualize_prefix: Optional[str] = None,
) -> Column:
    """The light Column composition of ``gbx_rst_merge_agg`` (the bench's light form and the
    light tests). The Python API is ``databricks.labs.gbx.rasterx.functions.rst_merge_agg``.

    Merge a group's tile rasters into one spatial mosaic tile.

    Use inside ``.agg()``::

        df.groupBy(k).agg(prx._light_rst_merge_agg("tile").alias("merged"))

    Each tile carries its own georef/CRS, so the merge is spatial and the output
    spans the union extent. Returns a tile struct (cellid 0).

    FILE tiles are opened via the FUSE path (``tile.path``) — the aggregator
    treats every tile as EXTERNAL.  Using ``try_to_file`` here would inject a
    nondeterministic expression into the aggregate, which Spark 4 rejects with
    ``AGGREGATE_FUNCTION_WITH_NONDETERMINISTIC_EXPRESSION``.

    Args:
        tile:              Column of tile structs to merge.
        virtualize_dir:    Force-output (light-tier, Python API only): write the
            merged result to a durable path and return a light virtual tile
            (``raster=None``, ``path`` set).  Avoids materialising the full
            merged mosaic as Arrow bytes — essential for large mosaics on
            Serverless where the per-task Arrow budget is ~64 MiB.
        virtualize_prefix: Optional filename prefix inside ``virtualize_dir``.

    Returns:
        Tile struct spanning the union extent, or NULL on an empty group.
        With ``virtualize_dir`` the tile is path-only (bytes-free). A group of
        nothing but error tiles gives the first of them as it is (an error tile:
        a NULL raster and its metadata, ``last_error`` included), also with
        ``virtualize_dir``; the SQL function, which returns BINARY, gives NULL.
        Tiles far apart make a mosaic that is nearly all NoData: past what a
        merge can stream (10 GiB decoded) that group is an error tile whose
        ``last_error`` says so with a ``Fix:`` (NULL from the SQL function);
        the other groups still merge.
    """
    tc = _col(tile)
    if virtualize_dir is not None:
        return _as_virtual_tile_from_path_udf(
            _merge_agg_v2_udf(tc, f.lit(virtualize_dir), f.lit(virtualize_prefix))
        )
    return _as_tile_udf(_merge_agg_tile_udf(tc))


def _light_rst_combineavg_agg(tile: ColLike) -> Column:
    """Per-pixel mean across a group's aligned tiles, ignoring NoData.

    Use inside ``.agg()``::

        df.groupBy(k).agg(prx.rst_combineavg_agg("tile").alias("avg"))

    Assumes the group's tiles are aligned (same shape/extent/CRS); raises if
    shapes differ. The output cellid is the group's first tile cellid. Returns a
    tile struct.

    FILE tiles are opened via the FUSE path (``tile.path``) — the aggregator
    treats every tile as EXTERNAL.  See ``rst_merge_agg`` for the Spark 4
    nondeterminism rationale.
    """
    tc = _col(tile)
    return _as_tile_cellid_envelope_udf(_combineavg_agg_udf(tc))


def _light_rst_frombands_agg(tile: ColLike, band_index: ColLike) -> Column:
    """Stack a group's single-band tiles into one multi-band tile.

    Bands are ordered by ``band_index`` ASCENDING (the ordering guarantee).
    Use inside ``.agg()``::

        df.groupBy(k).agg(prx.rst_frombands_agg("tile", "band_index").alias("stacked"))

    Returns a tile struct (cellid 0).
    """
    from databricks.labs.gbx.ds.file_gbx import _resolve_session_for_cap
    from databricks.labs.gbx.manager import capabilities
    from databricks.labs.gbx.pyrx._file_ref import file_ref_arg, file_supported

    tc = _col(tile)
    # the FILE column sits in the arguments of an aggregate here: where the session refuses a non-deterministic
    # FILE mint in an aggregate (Spark 4.2.0: `sql_file_type` absent) the tiles are read by their path
    sess = _resolve_session_for_cap()
    if file_supported(sess) and (
        sess is None or capabilities.has(sess, "sql_file_type")
    ):
        return _as_tile_udf(
            _frombands_agg_file_udf(tc, file_ref_arg(tc), _col(band_index))
        )
    return _as_tile_udf(_frombands_agg_udf(tc, _col(band_index)))


def _light_rst_rasterize_agg(
    geom: ColLike,
    value: ColLike,
    xmin: ColLike,
    ymin: ColLike,
    xmax: ColLike,
    ymax: ColLike,
    width_px: ColLike,
    height_px: ColLike,
    out_srid: ColLike,
) -> Column:
    """Burn a group's ``(geom, value)`` features into ONE tile.

    The extent/size/out_srid args are per-group constants. Overlap is last-wins.
    Use inside ``.agg()``::

        df.groupBy(k).agg(
            prx.rst_rasterize_agg("g", "v", 0, 0, 4, 4, 256, 256, 4326).alias("burned")
        )

    Returns a tile struct (cellid 0).
    """
    return _as_tile_udf(
        _rasterize_agg_udf(
            _col(geom),
            _col(value),
            _col(xmin),
            _col(ymin),
            _col(xmax),
            _col(ymax),
            _col(width_px),
            _col(height_px),
            _col(out_srid),
        )
    )


def _light_rst_derivedband_agg(
    tile: ColLike, python_func: ColLike, func_name: ColLike
) -> Column:
    """Apply a user GDAL VRT pixel function across a group's tiles.

    Each tile contributes one input band; the pyfunc (``func_name`` entry point)
    runs across the N bands to produce a single-band output tile.
    ``python_func``/``func_name`` are per-group constants. Use inside ``.agg()``::

        df.groupBy(k).agg(prx.rst_derivedband_agg("tile", code, "fn").alias("out"))

    SECURITY: ``python_func`` is exec'd in-process without sandboxing — pass only
    trusted code. Returns a tile struct (cellid 0).
    """
    pf = f.lit(python_func) if isinstance(python_func, str) else _col(python_func)
    fn = f.lit(func_name) if isinstance(func_name, str) else _col(func_name)
    return _as_tile_udf(_derivedband_agg_tile_udf(_col(tile), pf, fn))


def _light_rst_gridfrompoints_agg(
    point: ColLike,
    value: ColLike,
    xmin: ColLike,
    ymin: ColLike,
    xmax: ColLike,
    ymax: ColLike,
    width_px: ColLike,
    height_px: ColLike,
    out_srid: ColLike = None,
    power: ColLike = 2.0,
    max_pts: ColLike = 12,
    out_crs: ColLike = None,
) -> Column:
    """Streaming IDW grid per group: one ``(point, value)`` per row -> one tile.

    The extent/size/out-CRS/power/max_pts args are per-group constants. Equal to
    ``rst_gridfrompoints`` over the same points. ``out_crs`` (string) wins over
    the int ``out_srid``; both set -> error; neither -> CRS-less. Use in ``.agg()``::

        df.groupBy(k).agg(
            prx.rst_gridfrompoints_agg("pt", "v", 0, 0, 10, 10, 8, 8, 32633).alias("t")
        )

    Returns a tile struct (cellid 0).
    """
    p = f.lit(power) if isinstance(power, (int, float)) else _col(power)
    m = f.lit(max_pts) if isinstance(max_pts, (int, float)) else _col(max_pts)
    return _as_tile_udf(
        _gridfrompoints_agg_udf(
            _col(point),
            _col(value),
            _col(xmin),
            _col(ymin),
            _col(xmax),
            _col(ymax),
            _col(width_px),
            _col(height_px),
            _col(out_srid) if out_srid is not None else f.lit(None),
            p,
            m,
            f.lit(out_crs) if out_crs is not None else f.lit(None),
        )
    )


def _light_rst_binpoints_agg(
    x: ColLike,
    y: ColLike,
    z: ColLike,
    xmin: ColLike,
    ymin: ColLike,
    xmax: ColLike,
    ymax: ColLike,
    width_px: ColLike,
    height_px: ColLike,
    srid: ColLike,
    statistic: ColLike = "max",
) -> Column:
    """Stream one scalar (x, y, z) point per row into a single-band raster tile.

    Groups the stream by the enclosing ``groupBy`` key and bins each group's
    points into a ``width_px × height_px`` raster over the given extent.
    ``xmin``/``ymin``/``xmax``/``ymax``/``width_px``/``height_px``/``srid``/
    ``statistic`` are per-group constants. Equal to running ``rst_binpoints``
    on a pre-collected ARRAY column.

    Use inside ``.agg()``::

        df.groupBy(k).agg(
            prx._light_rst_binpoints_agg(
                "x", "y", "z", xmin, ymin, xmax, ymax, w, h, srid
            ).alias("dsm")
        )

    Returns a tile struct (cellid 0). The raw BINARY form is available through
    the SQL aggregate ``gbx_rst_binpoints_agg``; wrap it with
    ``gbx_rst_fromcontent(<agg>, 'GTiff')`` to recover a tile struct.

    Args:
        x, y:       Scalar DOUBLE columns of point coordinates in CRS of srid.
        z:          Scalar DOUBLE column of point z-values.
        xmin, ymin,
        xmax, ymax: Spatial extent of the output raster in CRS units (constants).
        width_px,
        height_px:  Output raster dimensions in pixels (constants).
        srid:       EPSG code for the output CRS (constant).
        statistic:  One of ``"max"`` (default), ``"min"``, ``"mean"``,
                    ``"median"``, ``"count"``, or ``"percentile:<p>"``.

    Returns:
        Single-band Float32 tile struct (cellid 0).
    """
    stat = f.lit(statistic) if isinstance(statistic, str) else _col(statistic)
    return _as_tile_udf(
        _binpoints_agg_udf(
            _col(x),
            _col(y),
            _col(z),
            _col(xmin),
            _col(ymin),
            _col(xmax),
            _col(ymax),
            _col(width_px),
            _col(height_px),
            _col(srid),
            stat,
        )
    )


def _light_rst_dtmfromgeoms_agg(
    point: ColLike,
    breaklines: ColLike,
    merge_tolerance: ColLike,
    snap_tolerance: ColLike,
    xmin: ColLike,
    ymin: ColLike,
    xmax: ColLike,
    ymax: ColLike,
    width_px: ColLike,
    height_px: ColLike,
    out_srid: ColLike = None,
    no_data: ColLike = -9999.0,
    out_crs: ColLike = None,
) -> Column:
    """Streaming Delaunay-TIN DTM per group: one Z-point per row -> one tile.

    ``breaklines`` is a per-group constant ARRAY<BINARY>; every other non-point
    arg is a per-group constant. Equal to ``rst_dtmfromgeoms`` over the same
    points. ``out_crs`` (string) wins over the int ``out_srid``; both -> error;
    neither -> CRS-less. Use inside ``.agg()``::

        df.groupBy(k).agg(
            prx.rst_dtmfromgeoms_agg(
                "pt", f.lit(None), 0.0, 0.0, 0, 0, 10, 10, 10, 10, 32633
            ).alias("t")
        )

    PARITY DIVERGENCE: unconstrained Delaunay — ``breaklines`` accepted but not
    enforced; ``merge_tolerance`` / ``snap_tolerance`` accepted but not applied.
    Returns a tile struct (cellid 0).
    """
    nd = f.lit(no_data) if isinstance(no_data, (int, float)) else _col(no_data)
    return _as_tile_udf(
        _dtmfromgeoms_agg_udf(
            _col(point),
            _col(breaklines),
            _col(merge_tolerance),
            _col(snap_tolerance),
            _col(xmin),
            _col(ymin),
            _col(xmax),
            _col(ymax),
            _col(width_px),
            _col(height_px),
            _col(out_srid) if out_srid is not None else f.lit(None),
            nd,
            f.lit(out_crs) if out_crs is not None else f.lit(None),
        )
    )


def _light_rst_h3_rasterize_agg(
    cellid: ColLike,
    value: ColLike = None,
    out_srid: ColLike = None,
    pixel_size: ColLike = None,
    xmin: ColLike = None,
    ymin: ColLike = None,
    xmax: ColLike = None,
    ymax: ColLike = None,
    width: ColLike = None,
    height: ColLike = None,
    mode: ColLike = None,
    kring_pad: ColLike = None,
    out_crs: ColLike = None,
) -> Column:
    """Rasterize a group's H3 cells into one tile (pixel-centroid burn).

    ``value`` omitted -> presence mask (1.0/NoData). Supply an explicit extent
    (xmin..height, e.g. from ``rst_h3_gridspec``) for aligned band stacking;
    else the grid is auto-derived per ``mode``/``kring_pad``. Output CRS:
    ``out_crs`` (string) wins over the int ``out_srid``; both -> error; neither
    -> grid-native EPSG:4326. Use inside ``.agg()``::

        df.groupBy(k).agg(prx.rst_h3_rasterize_agg("cellid").alias("tile"))

    SQL returns BINARY (the raw grouped-agg UDF); Python returns a tile struct
    (wrapped by ``_as_tile_udf``).
    """

    def _c(x, default):
        return _col(x) if x is not None else f.lit(default)

    _cellid_col = _col(cellid)
    if isinstance(_cellid_col, str):
        _cellid_col = f.col(_cellid_col)
    return _as_tile_udf(
        _rst_h3_rasterize_agg_udf(
            _cellid_col.cast("string"),
            _c(value, None),
            _c(out_srid, 4326),
            _c(pixel_size, None),
            _c(xmin, None),
            _c(ymin, None),
            _c(xmax, None),
            _c(ymax, None),
            _c(width, None),
            _c(height, None),
            _c(mode, "centroids"),
            _c(kring_pad, 1),
            _c(out_crs, None),
        )
    )


def _light_rst_quadbin_rasterize_agg(
    cellid: ColLike,
    value: ColLike = None,
    out_srid: ColLike = None,
    pixel_size: ColLike = None,
    xmin: ColLike = None,
    ymin: ColLike = None,
    xmax: ColLike = None,
    ymax: ColLike = None,
    width: ColLike = None,
    height: ColLike = None,
    mode: ColLike = None,
    kring_pad: ColLike = None,
    out_crs: ColLike = None,
) -> Column:
    """Rasterize a group's quadbin cells into one tile (pixel-centroid burn).

    ``value`` omitted -> presence mask (1.0/NoData). Supply an explicit extent
    (xmin..height) for aligned band stacking; else the grid is auto-derived per
    ``mode``/``kring_pad``. Quadbin cells are lon/lat (EPSG:4326). Output CRS:
    ``out_crs`` (string) wins over the int ``out_srid``; both -> error; neither
    -> grid-native EPSG:4326. Use inside ``.agg()``::

        df.groupBy(k).agg(prx.rst_quadbin_rasterize_agg("cellid").alias("tile"))

    SQL returns BINARY (the raw grouped-agg UDF); Python returns a tile struct
    (wrapped by ``_as_tile_udf``).
    """

    def _c(x, default):
        return _col(x) if x is not None else f.lit(default)

    _cellid_col = _col(cellid)
    if isinstance(_cellid_col, str):
        _cellid_col = f.col(_cellid_col)
    return _as_tile_udf(
        _rst_quadbin_rasterize_agg_udf(
            _cellid_col.cast("string"),
            _c(value, None),
            _c(out_srid, 4326),
            _c(pixel_size, None),
            _c(xmin, None),
            _c(ymin, None),
            _c(xmax, None),
            _c(ymax, None),
            _c(width, None),
            _c(height, None),
            _c(mode, "centroids"),
            _c(kring_pad, 1),
            _c(out_crs, None),
        )
    )


def _light_rst_bng_rasterize_agg(
    cellid: ColLike,
    value: ColLike = None,
    out_srid: ColLike = None,
    pixel_size: ColLike = None,
    xmin: ColLike = None,
    ymin: ColLike = None,
    xmax: ColLike = None,
    ymax: ColLike = None,
    width: ColLike = None,
    height: ColLike = None,
    mode: ColLike = None,
    kring_pad: ColLike = None,
    out_crs: ColLike = None,
) -> Column:
    """The light Column composition of ``gbx_rst_bng_rasterize_agg`` (the bench's light form and the
    light tests). The Python API is ``databricks.labs.gbx.rasterx.functions.rst_bng_rasterize_agg``.

    Rasterize a group's BNG cells into one tile (pixel-centroid burn).

    ``cellid`` is a STRING column of BNG cell ids (e.g. ``"TQ3080"``); each id is
    parsed via ``pygx._bng`` (single source of truth). ``value`` omitted ->
    presence mask (1.0/NoData). Supply an explicit extent (xmin..height) for
    aligned band stacking; else the grid is auto-derived per ``mode``/``kring_pad``.
    Use inside ``.agg()``::

        df.groupBy(k).agg(prx._light_rst_bng_rasterize_agg("cellid").alias("tile"))

    BNG is EPSG:27700-native (British National Grid): the output raster is always
    EPSG:27700, and ``out_srid`` is not read. A non-NULL ``out_crs`` is refused on
    both tiers: pass NULL, then reproject with ``rst_transformcrs``.

    SQL returns BINARY (the raw grouped-agg UDF); Python returns a tile struct
    (wrapped by ``_as_tile_udf``).
    """

    def _c(x, default):
        return _col(x) if x is not None else f.lit(default)

    return _as_tile_udf(
        _rst_bng_rasterize_agg_udf(
            _col(cellid),
            _c(value, None),
            _c(out_srid, 27700),
            _c(pixel_size, None),
            _c(xmin, None),
            _c(ymin, None),
            _c(xmax, None),
            _c(ymax, None),
            _c(width, None),
            _c(height, None),
            _c(mode, "centroids"),
            _c(kring_pad, 1),
            _c(out_crs, None),
        )
    )


def _light_rst_custom_rasterize_agg(
    cellid: ColLike,
    grid: ColLike,
    value: ColLike = None,
    out_srid: ColLike = None,
    pixel_size: ColLike = None,
    xmin: ColLike = None,
    ymin: ColLike = None,
    xmax: ColLike = None,
    ymax: ColLike = None,
    width: ColLike = None,
    height: ColLike = None,
    mode: ColLike = None,
    kring_pad: ColLike = None,
) -> Column:
    """Rasterize a group's custom-grid cells into one tile (pixel-centroid burn).

    ``grid`` is a CUSTOM_GRID_SCHEMA struct column (produced by
    ``gbx_custom_grid(...)``).  ``value`` omitted -> presence mask
    (1.0/NoData).  Supply an explicit extent (``xmin`` .. ``height``) for
    aligned band stacking; else the grid is auto-derived per
    ``mode``/``kring_pad``.  Output CRS: ``out_srid`` wins; falls back to the
    grid's own ``srid`` when not supplied.  Use inside ``.agg()``::

        df.groupBy(k).agg(prx.rst_custom_rasterize_agg("cellid", "grid").alias("tile"))

    SQL returns BINARY (the raw grouped-agg UDF); Python returns a tile struct
    (wrapped by ``_as_tile_udf``).
    """

    def _c(x, default):
        return _col(x) if x is not None else f.lit(default)

    _cellid_col = _col(cellid)
    if isinstance(_cellid_col, str):
        _cellid_col = f.col(_cellid_col)
    return _as_tile_udf(
        _rst_custom_rasterize_agg_udf(
            _cellid_col.cast("string"),
            _c(value, None),
            _col(grid),
            _c(out_srid, None),
            _c(pixel_size, None),
            _c(xmin, None),
            _c(ymin, None),
            _c(xmax, None),
            _c(ymax, None),
            _c(width, None),
            _c(height, None),
            _c(mode, "centroids"),
            _c(kring_pad, 1),
        )
    )


# ---------------------------------------------------------------------------
# H3 cell bbox + gridspec helpers
# ---------------------------------------------------------------------------


@udf(_BBOX_SCHEMA)
def _h3_cell_bbox_udf(cellid, srid=4326, mode="centroids", kring_pad=0, out_crs=None):
    """Return STRUCT<xmin,ymin,xmax,ymax> for one H3 cell in the output CRS.

    When *kring_pad* > 0 the cell is expanded to its k-ring neighbourhood
    before computing the bounding box, so the returned bbox covers the full
    padded neighbourhood of that cell. Output CRS: ``out_crs`` (string) wins over
    the int ``srid``; neither -> EPSG:4326.
    """
    if cellid is None:
        return None
    import h3 as _h3

    from databricks.labs.gbx.pyrx.core import cellraster as _cr

    cstr = _cr._h3_str(int(cellid))
    pad = int(kring_pad) if kring_pad is not None else 0
    if pad > 0:
        cells = list(_h3.grid_disk(cstr, pad))
    else:
        cells = [cstr]

    # Output-CRS spec: out_crs string wins over the int srid; else grid-native.
    # _cr._reproject accepts an int SRID or a CRS string interchangeably.
    if out_crs is not None:
        _srid = out_crs
    elif srid is not None:
        _srid = int(srid)
    else:
        _srid = 4326
    _mode = mode or "centroids"

    lons, lats = [], []
    for c in cells:
        if _mode == "centroids":
            la, lo = _h3.cell_to_latlng(c)
            lons.append(lo)
            lats.append(la)
        else:
            for la, lo in _h3.cell_to_boundary(c):
                lons.append(lo)
                lats.append(la)

    xs, ys = _cr._reproject(lons, lats, 4326, _srid)
    return (float(xs.min()), float(ys.min()), float(xs.max()), float(ys.max()))


# A Column-API call on a module-level UDF / UDTF builds its column on the driver, where the session's read cap is known
# (a standard-access worker cannot work it out itself): each call carries the cap to the workers, as a registration does.
# Last, so the registries above hold the plain objects, which a registrar carries through ``carrying_session``.
_gdal_policy.carry_read_cap_in_column_api(globals())


def __getattr__(name):
    """A removed public name: say where it went (no alias keeps working)."""
    from databricks.labs.gbx import _moved

    return _moved.removed_name(__name__, name)
