"""``gbx_zarr_write``: write a Zarr store transactionally, one Delta MERGE per write.

A write has two phases.

1. **Files**, on the cluster (``_write_tasks``). An explode stage cuts each input block
   into the inner chunks it touches (a block that covers a whole chunk is encoded there).
   For a write into an existing store the pieces are joined, in Spark, with the manifest
   rows of the same shards at the base version, and ``repartition(variable, part)`` brings
   each shard's pieces and base rows to one task. That task assembles each chunk. A chunk
   the input covers only in part is read from those base rows and patched
   (read-modify-write); the shard row it was read from becomes a read guard. The task
   appends the encoded chunks to its pack file and returns one small row per chunk, with
   the base ``write_id`` of its key.
2. **Commit**, on the driver. The rows become manifest rows: each replaced key carries
   the ``write_id`` it had at the base (the compare-and-swap expectation), a new key the
   expectation "must not exist", a read guard the expectation "unchanged". The array
   documents the write changes and the dimension-coordinate chunks, rewritten on the
   driver, are metadata. One MERGE commits all of it (``_manifest.commit``), so a write is
   all or nothing.

**How the input is read.** A DataFrame of GeoBrix tiles becomes blocks first
(``_write_tiles``): the driver plans every block from the tiles' headers, so ``create`` and
``append`` need no position pass, and a task decodes each tile once. An ``xarray.Dataset``
is cut into blocks on the driver. A blocks
DataFrame is read once for ``update`` and ``overwrite``: positions, labels and data come
from the same evaluation. ``create`` and ``append`` need the input's extent (and an
append its new labels) before they can lay the chunks out. They make a narrow first pass
over the block positions, which never reads the ``data`` column (an append also reads its
dimension's coordinate blocks), and they check that the write pass saw the same blocks
(a digest of their positions); an input that changed in between is refused.

**Concurrency.** Before each MERGE the writer compares its keys with the latest version
(``changed_since``). A data chunk, or a shard a chunk was read from, that another writer
changed since the base raises ``ZarrWriteConflict`` and nothing of this write becomes
visible. So does a coordinate cell another writer set to a different value. Anything else
that landed meanwhile is rebased:
- shapes become the maximum extent;
- an append grows every array on its dimension, including ones created meanwhile;
- a new array is sized to the latest extents;
- coordinate chunks are read-modified-written again over the latest version;
- the metadata expectations are refreshed.
Then the MERGE is retried, at most ``_ATTEMPTS`` (20) times with jitter. Data files are
never rewritten. Appenders to one array all change the array documents and the time chunk,
so Delta lands one of them per round; each failed attempt means another writer landed, so
N simultaneous appenders need at most N attempts (measured on Databricks: eight need up to
eight and sixteen up to twelve, all landing; a bound of five gave up on three of eight).

**Empty chunks.** A chunk whose every cell is the fill value is not stored, in every mode,
as zarr does by default (``write_empty_chunks=False``). The chunk's row is deleted; under a
live shard row it is replaced by a tombstone. With no row at all it is simply dropped:
dropping is a no-op on an absent key, and the result is the same as this write followed by
any concurrent write of that key.

Everything here is Spark Connect safe: no ``sparkContext``, ``.rdd``, ``_jvm``, ``_jsc``
or ``spark.conf.set``; ``spark.sql.shuffle.partitions`` is read through a guarded
``spark.conf.get``.
"""

from __future__ import annotations

import dataclasses
import itertools
import json
import logging
import math
import os
import random
import time
import uuid
import weakref
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from databricks.labs.gbx.core._arrow import to_spark_df
from databricks.labs.gbx.zarr import _manifest as M
from databricks.labs.gbx.zarr import _write_cells, _write_tiles
from databricks.labs.gbx.zarr._access import bounded_closure, resolve_access
from databricks.labs.gbx.zarr._filemode import FileLayout, require_geobrix_files
from databricks.labs.gbx.zarr._filemode import resolve as resolve_file_mode
from databricks.labs.gbx.zarr._layout import (
    check_shard,
    chunk_layout,
    coordinate_chunks,
)
from databricks.labs.gbx.zarr._meta import (
    ArrayMeta,
    cf_encode,
    decode_coord,
    doc_bytes,
    is_time_coord,
    merge_array,
    parse_v2,
    parse_v3,
    with_shape,
    xarray_fill_form,
)
from databricks.labs.gbx.zarr._pack import (
    PackWriter,
    crc32c_hex,
    encode_inner_chunk,
    require_packs,
)
from databricks.labs.gbx.zarr._plan import unit_key
from databricks.labs.gbx.zarr._write_tasks import (
    PIECES_DDL,
    ROWS_ARROW,
    ROWS_DDL,
    TaskConfig,
    assemble_function,
    block_hash,
    block_is_stored,
    chunk_grid,
    explode_function,
    extent,
    pack_function,
    part_of,
)
from databricks.labs.gbx.zarr.errors import (
    ZarrError,
    ZarrGridMismatch,
    ZarrOwnershipError,
    ZarrReadOnly,
    ZarrUnsupported,
    ZarrWriteConflict,
)

__all__ = ["gbx_zarr_write"]

_LOG = logging.getLogger(__name__)

_MODES = ("create", "append", "update", "overwrite")
_ACCESS = ("auto", "fuse", "direct")
_BLOCK_COLUMNS = ("variable", "dims", "start", "stop", "dtype", "shape", "data")
_MIB = 1 << 20
_BATCH_ROWS = 256
# Rounds a commit may lose to concurrent writers before it gives up. Writers of one array
# land one per round, so N simultaneous appenders need up to N attempts; 20 covers 16 with
# room for maintenance commits. The wait between attempts doubles up to _MAX_WAIT_SECONDS.
_ATTEMPTS = 20
_MAX_WAIT_SECONDS = 16
_HASH_MASK = (1 << 64) - 1
_CF_ATTRS = ("scale_factor", "add_offset", "_FillValue", "missing_value")
_TIME_ATTRS = ("units", "calendar")
_DEFAULT_PARTITIONS = 64  # when spark.sql.shuffle.partitions is "auto" or unreadable
_CHANGED_INPUT_FIX = (
    "the input changed between planning and writing; materialize it as a table first "
    "(write it to Delta, then pass spark.table(...)). For a table of cells written with "
    "complete=True, a storage unit without any cell ends here too: drop complete=True"
)

# Test hooks, never set in production. _FAULT = (array, chunk key): the task that encodes
# that chunk raises (it travels to the task in the closure, read when the write is
# planned). _BEFORE_COMMIT: called with the write_id on the driver after the files are
# written and before the commit, to let another write land in between.
_FAULT = None
# Measurement hook (the bench sets it, never production): each pack-stage task reports in its
# digest row where and when it ran and, for each pack, its bytes and the seconds its copy or
# put took (``_write_tasks._Trace``).
_TRACE = False
_BEFORE_COMMIT = None


# --- small helpers ---------------------------------------------------------------------


def _jsonable(value):
    """``value`` with numpy scalars and arrays as plain Python, non-finite floats as the
    strings Zarr metadata uses (``"NaN"``, ``"Infinity"``, ``"-Infinity"``)."""
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    if isinstance(value, np.ndarray):
        return [_jsonable(v) for v in value.tolist()]
    if isinstance(value, np.generic):
        value = value.item()
    if isinstance(value, float) and not math.isfinite(value):
        return (
            "NaN" if math.isnan(value) else ("Infinity" if value > 0 else "-Infinity")
        )
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return value


def _fill_from_text(text):
    """A blocks ``fill_value`` (JSON text) as a Python value."""
    if text is None:
        return None
    try:
        value = json.loads(text)
    except ValueError:
        return None
    if value in ("NaN", "Infinity", "-Infinity"):
        return float(value.replace("Infinity", "inf"))
    return value


def _default_fill(dtype: np.dtype):
    if dtype.kind in "fc":
        return float("nan")
    if dtype.kind == "b":
        return False
    return 0


def _budget() -> int:
    """Decoded bytes a task may hold (``pyrx.core.budget``, the canonical budget)."""
    from databricks.labs.gbx.pyrx.core.budget import decoded_budget_bytes

    return max(_MIB, decoded_budget_bytes("auto"))


def _sizes() -> dict:
    """Batch, xarray group and pack roll-over sizes, from the budget, capped where they
    were before (32 MiB, 64 MiB and 512 MiB)."""
    budget = _budget()
    return {
        "batch_bytes": min(32 * _MIB, max(_MIB, budget // 4)),
        "group_bytes": min(64 * _MIB, budget),
        "roll_bytes": min(512 * _MIB, budget * 8),
        "budget": budget,
    }


def _shuffle_partitions(spark) -> int | None:
    """``spark.sql.shuffle.partitions`` as a number, or ``None`` for ``auto`` (Serverless)
    or a key the session will not show. Nothing is ever set."""
    try:
        value = spark.conf.get("spark.sql.shuffle.partitions", None)
    except Exception:
        return None
    try:
        n = int(value)
    except (TypeError, ValueError):
        return None
    return n if n > 0 else None


_USERS: weakref.WeakKeyDictionary = weakref.WeakKeyDictionary()


def _current_user(spark):
    """The session's user, which a commit records: asked once per session (``None`` when
    the session cannot say, asked again next time)."""
    try:
        return _USERS[spark]
    except (KeyError, TypeError):
        pass
    try:
        user = spark.sql("SELECT current_user()").first()[0]
    except Exception:
        return None
    try:
        _USERS[spark] = user
    except TypeError:  # a session that cannot be weakly referenced is asked each time
        pass
    return user


def _is_xarray(data) -> bool:
    return (type(data).__module__ or "").startswith("xarray") and hasattr(
        data, "data_vars"
    )


def _is_frame(data) -> bool:
    return hasattr(data, "mapInArrow") and hasattr(data, "columns")


def _cells_equal(a, b) -> np.ndarray:
    """Cell-wise equality, NaN equal to NaN (and NaT to NaT)."""
    a, b = np.asarray(a), np.asarray(b)
    same = a == b
    if a.dtype.kind in "fcM" and b.dtype.kind in "fcM":
        same = same | (np.isnan(a) & np.isnan(b))
    return same


# --- array documents -------------------------------------------------------------------

_CODEC_FIX = (
    "pass codecs as a list of Zarr v3 codec documents (dicts such as "
    "{'name': 'zstd', 'configuration': {'level': 3}}) or zarr codec objects, starting "
    "with a serializer such as {'name': 'bytes'}"
)


def _codec_chain(codecs) -> list[dict] | None:
    """``codecs`` as Zarr v3 codec documents: dicts as given, zarr codec objects through
    their ``to_dict``. Anything else is refused here, before any work."""
    if codecs is None:
        return None
    if isinstance(codecs, (dict, str)) or not hasattr(codecs, "__iter__"):
        raise ZarrUnsupported(
            f"codecs {codecs!r} is not a list of codecs", fix=_CODEC_FIX
        )
    chain = []
    for c in codecs:
        if isinstance(c, dict):
            chain.append(json.loads(json.dumps(c)))
        elif hasattr(c, "to_dict"):
            chain.append(json.loads(json.dumps(c.to_dict())))
        else:
            raise ZarrUnsupported(f"{c!r} is not a codec", fix=_CODEC_FIX)
    if not chain:
        raise ZarrUnsupported("codecs is empty", fix=_CODEC_FIX)
    return chain


def _v3_doc(name, dims, shape, dtype, chunks, shards, fill, attrs, codecs) -> dict:
    """The ``zarr.json`` of a new array, made by zarr itself so it is valid; a float
    ``_FillValue`` attribute is stored in the form xarray reads (``xarray_fill_form``).
    """
    import zarr
    from zarr.codecs import BytesCodec, Crc32cCodec, ZstdCodec
    from zarr.storage import MemoryStore

    store = MemoryStore()
    zarr.create_array(
        store,
        shape=tuple(shape),
        chunks=tuple(chunks) if chunks is not None else None,  # () is a scalar's
        shards=tuple(shards) if shards else None,
        dtype=np.dtype(dtype),
        fill_value=fill,
        attributes=_jsonable(attrs),
        dimension_names=tuple(dims),
        zarr_format=3,
        serializer=BytesCodec(endian="little"),
        compressors=[ZstdCodec(level=3), Crc32cCodec()],
    )
    doc = json.loads(store._store_dict["zarr.json"].to_bytes())
    if codecs is not None:  # the caller's chain for each inner chunk
        if shards:
            doc["codecs"][0]["configuration"]["codecs"] = codecs
        else:
            doc["codecs"] = codecs
    return xarray_fill_form(doc)  # a float _FillValue attribute the way xarray reads it


def _check_doc(meta: ArrayMeta, codecs) -> None:
    """Open the array with zarr and encode one chunk, so a chain zarr cannot use (an
    unknown codec, no serializer) fails here and not inside a Spark task."""
    try:
        encode_inner_chunk(meta, np.zeros(meta.chunks, dtype=np.dtype(meta.dtype)))
    except Exception as e:  # zarr's own errors vary by codec
        raise ZarrUnsupported(
            f"the codecs {codecs} cannot encode array {meta.name!r} "
            f"({type(e).__name__}: {e})",
            fix=_CODEC_FIX,
        ) from None


def _v2_docs(name, dims, shape, dtype, chunks, fill, attrs, separator) -> dict:
    """``.zarray`` and ``.zattrs`` of a new array in a Zarr v2 store."""
    zarray = {
        "zarr_format": 2,
        "shape": list(shape),
        "chunks": list(chunks),
        "dtype": (
            np.dtype(dtype).newbyteorder("<").str
            if np.dtype(dtype).itemsize > 1
            else np.dtype(dtype).str
        ),
        "compressor": {"id": "zstd", "level": 3},
        "fill_value": _jsonable(fill),
        "order": "C",
        "filters": None,
        "dimension_separator": separator,
    }
    zattrs = {**_jsonable(attrs), "_ARRAY_DIMENSIONS": list(dims)}
    return {".zarray": zarray, ".zattrs": zattrs}


@dataclass
class _NewArray:
    """What a write knows about an array it creates."""

    name: str
    dims: tuple[str, ...]
    shape: tuple[int, ...]
    dtype: np.dtype  # the stored dtype
    attrs: dict
    fill: object
    coordinate: bool


def _new_meta(spec: _NewArray, *, fmt, chunks, shards, codecs, separator) -> ArrayMeta:
    """The ``ArrayMeta`` of a new array: coordinates in one unsharded chunk, data arrays
    laid out by ``chunks`` and ``shards`` (``_layout``); an explicit codec chain is checked
    by encoding one chunk with it."""
    dtype = np.dtype(spec.dtype).newbyteorder("=")
    if dtype.kind not in "biufc":
        raise ZarrUnsupported(
            f"variable {spec.name!r} holds {dtype} values; GeoBrix writes numbers, "
            "booleans and CF times",
            fix="convert it to a numeric dtype, or leave it out of variables",
        )
    if not spec.shape:
        inner, outer = (), None
    elif spec.coordinate:
        inner, outer = coordinate_chunks(spec.shape[0], dtype), None
    else:
        inner, outer = chunk_layout(spec.shape, spec.dims, dtype, chunks)
        if shards is not None:
            outer = _explicit_shards(spec, inner, outer, shards)
        if fmt == 2:
            outer = None
    if fmt == 2:
        docs = _v2_docs(
            spec.name,
            spec.dims,
            spec.shape,
            dtype,
            inner,
            spec.fill,
            spec.attrs,
            separator,
        )
        return parse_v2(spec.name, docs[".zarray"], docs[".zattrs"])
    doc = _v3_doc(
        spec.name,
        spec.dims,
        spec.shape,
        dtype,
        inner,
        outer,
        spec.fill,
        spec.attrs,
        codecs,
    )
    try:
        meta = parse_v3(spec.name, doc)
    except (KeyError, TypeError, ValueError, AttributeError) as e:
        raise ZarrUnsupported(
            f"the codecs {codecs} do not make a readable array ({e})", fix=_CODEC_FIX
        ) from None
    if codecs is not None:
        _check_doc(meta, codecs)
    return meta


def _explicit_shards(
    spec: _NewArray, inner, computed, shards
) -> tuple[int, ...] | None:
    if shards is False:
        return None
    if not isinstance(shards, dict):
        raise ValueError(
            f"shards must be None (computed), False (unsharded) or a dict of dimension "
            f"to shard size, got {shards!r}. Fix: pass shards={{'time': 48}} or None."
        )
    out = list(computed)
    for i, d in enumerate(spec.dims):
        if d in shards:
            size = shards[d]
            if (
                isinstance(size, bool)
                or not isinstance(size, int)
                or size < inner[i]
                or size % inner[i]
            ):
                raise ValueError(
                    f"the shard size {size!r} of {d!r} is not a whole multiple of its "
                    f"chunk size {inner[i]}. Fix: pass a multiple of the chunk size."
                )
            out[i] = size
    check_shard(inner, out)
    return tuple(out)


def _doc_keys(meta: ArrayMeta) -> list[str]:
    return ["zarr.json"] if meta.zarr_format == 3 else [".zarray", ".zattrs"]


# --- the input -------------------------------------------------------------------------


@dataclass
class _Var:
    """One variable of the input, in input positions."""

    name: str
    dims: tuple[str, ...]
    dtype: np.dtype  # of the incoming values
    attrs: dict
    fill: object
    lo: tuple[int, ...]
    hi: tuple[int, ...]
    starts: np.ndarray  # (blocks, ndim) start of each block, in input positions
    stops: np.ndarray  # (blocks, ndim) its stop
    values: np.ndarray | None = None  # xarray variables and coordinates
    stored: bool = False  # the values are stored values (coordinate blocks)
    labels: dict = field(default_factory=dict)  # xarray: dim -> the dataset's labels
    encoding: dict | None = None  # xarray: the variable's CF encoding (None for blocks)

    @property
    def coordinate(self) -> bool:
        return len(self.dims) == 1 and self.dims[0] == self.name


@dataclass
class _Input:
    kind: str  # "xarray" | "blocks"
    vars: dict[str, _Var]  # xarray: every variable; blocks: from the position pass
    attrs: dict  # xarray: the dataset attributes
    frame: object = None  # blocks: the blocks to write
    digest: tuple | None = None  # blocks: (count, hash) of the planned blocks
    known: dict = field(default_factory=dict)  # coordinates the driver holds already
    # blocks: {"blocks": data blocks, "partitions": input partitions holding them}, from
    # the position pass; None when the positions came from elsewhere (tiles)
    spread: dict | None = None
    # a table of cells into a new store: variable -> the storage unit its blocks were cut by
    cells_units: dict | None = None
    # the variables whose blocks are single chunks, in order by shard and then chunk (a table
    # of cells whose shard does not fit a task); the other variables' blocks are whole units
    chunk_vars: frozenset = frozenset()


def _wanted(names, variables) -> list[str]:
    if variables is None:
        return list(names)
    chosen = [variables] if isinstance(variables, str) else list(variables)
    unknown = [v for v in chosen if v not in names]
    if unknown:
        raise ValueError(
            f"variables {unknown} are not in the input, which has {sorted(names)}. "
            "Fix: name variables of the input."
        )
    return list(dict.fromkeys(chosen))


def _names(variables) -> list[str] | None:
    if variables is None:
        return None
    names = [variables] if isinstance(variables, str) else list(variables)
    if not names or not all(isinstance(n, str) for n in names):
        raise ValueError(
            "variables must be a name or a non-empty list of names. Fix: pass "
            "variables=['t2m'], or leave it None to write every variable."
        )
    return list(dict.fromkeys(names))


_ENCODING_KEYS = (
    "dtype",
    "_FillValue",
    "missing_value",
    "scale_factor",
    "add_offset",
    "units",
    "calendar",
)


def _cf_encoding(encoding) -> dict:
    """The CF part of an xarray variable's encoding (its stored type, fill, packing, time
    units); the storage keys (chunks, compressors) are GeoBrix's to choose."""
    return {k: encoding[k] for k in _ENCODING_KEYS if k in (encoding or {})}


def _xarray_input(ds, variables) -> _Input:
    names = [str(n) for n in ds.data_vars] + [
        str(n) for n in ds.coords if str(n) not in ds.dims
    ]
    chosen = _wanted(names, variables)
    out: dict[str, _Var] = {}
    dims_needed = set()

    def var_of(name, variable) -> _Var:
        dims = tuple(str(d) for d in variable.dims)
        values = np.asarray(variable.values)
        return _Var(
            name,
            dims,
            values.dtype,
            dict(variable.attrs),
            None,
            (0,) * len(dims),
            tuple(values.shape),
            np.zeros((1, len(dims)), dtype=np.int64),
            np.array([values.shape], dtype=np.int64).reshape(1, len(dims)),
            values,
            encoding=_cf_encoding(variable.encoding),
        )

    for name in chosen:
        out[name] = var_of(name, ds[name].variable)
        dims_needed.update(out[name].dims)
    labels = {}
    for d in sorted(dims_needed):
        if d in ds.coords:
            out[d] = var_of(d, ds.coords[d].variable)
            labels[d] = out[d].values
    for v in out.values():
        v.labels = {d: labels[d] for d in v.dims if d in labels}
    return _Input("xarray", out, dict(ds.attrs))


def _coordinate_condition():
    from pyspark.sql import functions as F

    return (F.size("dims") == 1) & (F.element_at("dims", 1) == F.col("variable"))


def _blocks_frame(df, variables, dims=None):
    """The blocks to write: the blocks DataFrame, narrowed to ``variables`` when given.

    Naming variables never drops their labels: the coordinate blocks (one dimension, named
    like it) stay, all of them, or those of ``dims`` when the dimensions the named
    variables use are known.
    """
    from pyspark.sql import functions as F

    missing = [c for c in _BLOCK_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(
            f"the DataFrame lacks the blocks column(s) {missing}. Fix: pass the "
            "output of gbx_zarr_read(output='blocks'), or a DataFrame in BLOCKS_SCHEMA, or a "
            "table of cells with dim_cols."
        )
    names = _names(variables)
    if names is None:
        return df
    coords = _coordinate_condition()
    if dims is not None:
        coords = coords & F.col("variable").isin(sorted(dims))
    return df.where(F.col("variable").isin(names) | coords)


def _digest_of(vars_: dict) -> tuple[int, int]:
    """``(count, hash)`` of a set of blocks: what the write pass must see again."""
    count, digest = 0, 0
    for name, var in vars_.items():
        for start, stop in zip(var.starts.tolist(), var.stops.tolist()):
            digest = (digest + block_hash(name, start, stop)) & _HASH_MASK
            count += 1
    return count, digest


def _planned_blocks(data, variables, seen=None, known=None) -> _Input:
    """A create's or append's blocks, planned from one position pass. With ``variables``
    the named variables are kept with the coordinates of the dimensions they use; any other
    coordinate block is left out of the frame (and so of the digest) before writing.

    ``seen`` is the positions of the blocks when the caller already holds them (tiles:
    the driver planned every block from the tiles' headers), instead of a pass over the
    frame; ``known`` the coordinate values it holds, which an append then does not read.
    """
    from pyspark.sql import functions as F

    frame = _blocks_frame(data, variables)
    spread: dict = {}
    vars_ = (
        _position_pass(frame, spread) if seen is None else _summarize_positions(seen)
    )
    names = _names(variables)
    if names is not None:
        missing = [n for n in names if n not in vars_]
        if missing:
            raise ValueError(
                f"variables {missing} are not in the input, which has {sorted(vars_)}. "
                "Fix: name variables of the input."
            )
        used = {d for n in names for d in vars_[n].dims}
        keep = [
            n for n, v in vars_.items() if n in names or (v.coordinate and n in used)
        ]
        if len(keep) < len(vars_):
            frame = frame.where(F.col("variable").isin(keep))
            vars_ = {n: vars_[n] for n in keep}
    return _Input(
        "blocks",
        vars_,
        {},
        frame=frame,
        digest=_digest_of(vars_),
        known=known or {},
        spread=spread or None,
    )


_PID = "__gbx_pid"


def _position_pass(frame, spread: dict | None = None) -> dict[str, _Var]:
    """The variables of a blocks frame from one pass over its block positions. Only
    position, type and attribute columns are selected, never ``data``: a staged input is
    not read for its bytes here. ``spread``, when given, gets how many data blocks there are
    and how many input partitions hold them (the same pass: each row's partition id)."""
    from pyspark.sql import functions as F

    cols = [F.col(c) for c in ("variable", "dims", "start", "stop", "dtype", "shape")]
    for opt in ("attrs", "fill_value"):
        cols.append(
            F.col(opt)
            if opt in frame.columns
            else F.lit(None).cast("string").alias(opt)
        )
    seen = frame.select(*cols, F.spark_partition_id().alias(_PID)).toArrow()
    if spread is not None:
        spread.update(_spread_of(seen))
    return _summarize_positions(seen)


def _spread_of(seen: pa.Table) -> dict:
    """``{"blocks", "partitions"}`` of a position pass: its data blocks (not coordinate
    blocks: one dimension, named like it) and the distinct partitions they came from."""
    dims = seen.column("dims")
    one = pc.fill_null(pc.equal(pc.list_value_length(dims), 1), False)
    # the first dimension is taken only of one-dimension blocks: a scalar (dims=[], a CF
    # grid mapping) has none, and is data
    coord = np.zeros(seen.num_rows, dtype=bool)
    idx = np.flatnonzero(one.to_numpy(zero_copy_only=False))
    if idx.size:
        sub = seen.take(pa.array(idx))
        first = pc.list_element(sub.column("dims"), 0)
        coord[idx] = pc.fill_null(
            pc.equal(first, sub.column("variable")), False
        ).to_numpy(zero_copy_only=False)
    data = seen.filter(pa.array(~coord))
    return {
        "blocks": data.num_rows,
        "partitions": len(pc.unique(data.column(_PID))) if data.num_rows else 0,
    }


def _summarize_positions(seen: pa.Table) -> dict[str, _Var]:
    """The variables of a table of block positions (one row per block)."""
    if not seen.num_rows:
        raise ValueError(
            "the blocks DataFrame is empty. Fix: pass the blocks to write."
        )
    out = {}
    for name in pc.unique(seen.column("variable")).to_pylist():
        if name is None:
            raise ValueError(
                "a block has no variable name. Fix: name the variable of every block."
            )
        sub = seen.filter(pc.equal(seen.column("variable"), name))
        out[name] = _summarize_blocks(name, sub)
    return out


def _positions(sub: pa.Table, column: str, ndim: int, name: str) -> np.ndarray:
    """A list column of one variable's blocks as an ``(blocks, ndim)`` int64 array."""
    col = sub.column(column)
    sizes = pc.fill_null(pc.list_value_length(col), -1)
    if not pc.all(pc.equal(sizes, ndim)).as_py() or col.null_count:
        raise ValueError(
            f"a block of {name!r} has a {column} that is not one integer per dimension "
            f"of its {ndim}. Fix: give each block start, stop and shape per dimension."
        )
    if ndim == 0:
        return np.zeros((sub.num_rows, 0), dtype=np.int64)
    flat = pc.list_flatten(col)
    if flat.null_count:
        raise ValueError(
            f"a block of {name!r} has a missing {column} value. Fix: fill them in."
        )
    return np.asarray(flat, dtype=np.int64).reshape(-1, ndim)


def _summarize_blocks(name, sub: pa.Table) -> _Var:
    """One variable's blocks, column by column: their positions as int64 arrays (no Python
    object per block), checked to be boxes of one set of dimensions and one dtype."""
    joined = pc.binary_join(sub.column("dims"), "\x1f")
    if len(pc.unique(joined)) != 1 or len(pc.unique(sub.column("dtype"))) != 1:
        raise ZarrGridMismatch(
            f"the blocks of {name!r} disagree on their dimensions or dtype",
            fix="give every block of a variable the same dims and dtype",
        )
    dims = tuple(sub.column("dims")[0].as_py() or ())
    dtype = np.dtype(sub.column("dtype")[0].as_py())
    ndim = len(dims)
    starts = _positions(sub, "start", ndim, name)
    stops = _positions(sub, "stop", ndim, name)
    shapes = _positions(sub, "shape", ndim, name)
    if (starts < 0).any() or not np.array_equal(stops - starts, shapes):
        raise ValueError(
            f"a block of {name!r} has a start, stop and shape that do not describe a box "
            "(stop - start must equal shape, from 0 up). Fix: correct its positions."
        )
    lo = tuple(int(x) for x in starts.min(axis=0)) if ndim else ()
    hi = tuple(int(x) for x in stops.max(axis=0)) if ndim else ()
    first = sub.slice(0, 1).select(["attrs", "fill_value"]).to_pylist()[0]
    return _Var(
        name,
        dims,
        dtype,
        _attrs_of(first.get("attrs")),
        _fill_from_text(first.get("fill_value")),
        lo,
        hi,
        starts,
        stops,
    )


def _attrs_of(text) -> dict:
    if not text:
        return {}
    try:
        parsed = json.loads(text)
    except ValueError:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _coordinate_values(frame, name) -> tuple[np.ndarray, int, dict, np.dtype]:
    """``(values, start, attrs, dtype)`` of the coordinate blocks of ``name``: the one
    pass over ``data`` an append makes before writing, narrowed to that coordinate."""
    from pyspark.sql import functions as F

    rows = (
        frame.where((F.col("variable") == name) & _coordinate_condition())
        .select(
            "start",
            "stop",
            "dtype",
            "data",
            *(["attrs"] if "attrs" in frame.columns else []),
        )
        .toArrow()
        .to_pylist()
    )
    return _assemble_coordinate(name, rows)


def _assemble_coordinate(name, rows) -> tuple[np.ndarray, int, dict, np.dtype]:
    if not rows:
        return None, 0, {}, None
    dtype = np.dtype(rows[0]["dtype"])
    lo = min(
        r["start"][0] if isinstance(r["start"], list) else r["start"] for r in rows
    )
    hi = max(r["stop"][0] if isinstance(r["stop"], list) else r["stop"] for r in rows)
    values = np.empty(hi - lo, dtype=dtype.newbyteorder("="))
    seen = np.zeros(hi - lo, dtype=bool)
    for r in rows:
        a = (r["start"][0] if isinstance(r["start"], list) else r["start"]) - lo
        block = np.frombuffer(r["data"], dtype=np.dtype(r["dtype"]))
        if seen[a : a + len(block)].any():
            raise ZarrError(
                f"the blocks of the coordinate {name!r} overlap",
                fix="write each label of a coordinate once",
            )
        values[a : a + len(block)] = block
        seen[a : a + len(block)] = True
    if not seen.all():
        raise ValueError(
            f"the blocks of the coordinate {name!r} leave gaps between {lo} and {hi}. "
            "Fix: write the coordinate's labels whole."
        )
    return values, lo, _attrs_of(rows[0].get("attrs")), dtype


def _probe(frame, name) -> dict:
    """dims, dtype, attributes and fill of a variable the store lacks, from its first
    block (``limit(1)``): what creating it takes, without reading the input whole."""
    from pyspark.sql import functions as F

    cols = ["dims", "dtype"] + [
        c for c in ("attrs", "fill_value") if c in frame.columns
    ]
    row = frame.where(F.col("variable") == name).select(*cols).limit(1).toArrow()
    if not row.num_rows:
        raise ValueError(
            f"variables names {name!r}, which has no blocks in the input. Fix: name "
            "variables of the input."
        )
    return row.to_pylist()[0]


# --- the plan --------------------------------------------------------------------------


@dataclass
class _Docs:
    """The documents of a store at one version."""

    metas: dict[str, bytes]
    arrays: dict[str, ArrayMeta]
    unsupported: dict[str, str]
    ids: dict[tuple, str]  # (kind, array, key) -> write_id of the live row


def _docs_at(spark, snap) -> _Docs:
    from databricks.labs.gbx.zarr._read import parse_documents

    metas, ids = {}, {}
    for row in M.read_rows(spark, snap, kinds=["group", "array"]).to_pylist():
        ids[(row["kind"], row["array"], row["key"])] = row["write_id"]
        if row["meta"] is not None:
            metas[M._store_key(row["array"], row["key"])] = row["meta"].encode()
    arrays, unsupported = parse_documents(metas)
    return _Docs(metas, arrays, unsupported, ids)


def _extents_of(arrays: dict) -> dict[str, int]:
    out: dict[str, int] = {}
    for m in arrays.values():
        for d, n in zip(m.dims, m.shape):
            out[d] = max(out.get(d, 0), n)
    return out


@dataclass
class _Patch:
    """Labels of a dimension coordinate this write puts at ``start`` (stored values)."""

    name: str
    start: int
    values: np.ndarray
    base_values: np.ndarray | None = None  # what those cells held at the base


@dataclass
class _Plan:
    mode: str
    table: str
    write_id: str
    root: str  # where this write's files go
    base_root: str | None  # a registered store's own files
    base: object  # Snapshot, or None for a new store
    docs: _Docs | None  # the documents at the base
    arrays: dict[str, ArrayMeta]  # every array as it is after this write
    task_arrays: dict[str, ArrayMeta]  # the data arrays a block may name
    changed: list[str]  # arrays whose documents this write writes
    created: set[str]  # arrays this write creates
    groups: list[str]  # group paths a new store needs ("" is the root)
    group_attrs: dict
    coords: set[str]  # dimension-coordinate arrays of the store
    patches: list[_Patch]
    offsets: dict[str, int]  # dim -> added to an input position
    extents: dict[str, int]  # dim -> length after the write
    fmt: int = 3
    separator: str = "/"
    frame: object = None  # blocks: the blocks to write
    dataset_vars: dict = field(default_factory=dict)  # xarray: the data variables
    boxes: dict = field(
        default_factory=dict
    )  # variable -> (starts, stops), known plans
    digest: tuple | None = None  # (count, hash) the write pass must see
    append_dim: str | None = None
    append_labels: np.ndarray | None = None  # blocks append: the labels planned on
    sizing: set = field(default_factory=set)  # (kind, array, key) new arrays sized from
    single_pass: bool = False
    region: dict = field(default_factory=dict)
    store_labels: dict = field(default_factory=dict)  # decoded coordinates at the base
    new_attrs: dict = field(
        default_factory=dict
    )  # create: attrs of the arrays it makes
    planned: dict | None = None  # name -> ArrayMeta as planned, before any rebase
    access: object = (
        None  # AccessConfig: how the tasks reach the files (holds credentials)
    )
    files: object = None  # FileLayout: how the manifest keeps its files
    fresh: bool = False  # create: this call made the table, nothing is committed to it
    spread: dict | None = None  # create: how the input holds its blocks (_Input.spread)
    coverage: dict = field(default_factory=dict)  # variable -> _coverage of its boxes
    plain: bool = False  # a plain store: the objects of the Zarr store, no manifest
    chunk_vars: frozenset = (
        frozenset()
    )  # variables whose blocks are single chunks (cells)


def _as_numbers(values):
    """``(numbers, missing, exact)``: times and durations as int64 nanoseconds and integers as int64
    (exact), anything else as float64."""
    a = np.asarray(values)
    text = a.dtype.kind in "UST"
    if (
        a.dtype.kind == "O"
    ):  # an object array of numbers (None, Decimal) is still numbers
        text = any(isinstance(x, (str, bytes)) for x in a.reshape(-1).tolist())
    if text:  # text labels have no order or step to place by
        first = a.reshape(-1)[0] if a.size else ""
        raise ZarrGridMismatch(
            f"text labels ({first!r} ...) cannot be placed on the store's numeric coordinate",
            fix="write the integer index of each label (the position in the coordinate's "
            "gbx:labels list), or select the cells by position",
        )
    if a.dtype.kind == "M":
        ns = a.astype("datetime64[ns]")
        return ns.astype("int64"), np.isnat(ns), True
    if a.dtype.kind == "m":
        ns = a.astype("timedelta64[ns]")
        return ns.astype("int64"), np.isnat(ns), True
    if a.dtype.kind in "iub":
        return a.astype("int64"), np.zeros(a.shape, dtype=bool), True
    f = a.astype("float64")
    return f, np.isnan(f), False


def _axis_step(numbers, positions, exact):
    """The constant step of labels ``numbers`` at index ``positions``, or ``None``."""
    d, di = np.diff(numbers), np.diff(positions)
    if not d.size:
        return None
    if exact:
        if (d % di).any():
            return None
        steps = d // di
        ok = (steps == steps[0]).all() and steps[0] > 0
        return int(steps[0]) if ok else None
    steps = d / di
    ok = np.allclose(steps, steps[0], rtol=1e-9, atol=0) and steps[0] > 0
    return float(steps[0]) if ok else None


def _on_step(x, step, exact) -> bool:
    diffs = np.diff(x)
    return bool((diffs == step).all() if exact else np.allclose(diffs, step, rtol=1e-9))


def _step_index(first_valid_pos, first_valid, value, step, exact):
    """The index ``value`` falls on along a regular axis, or ``None`` off the step."""
    off = value - first_valid
    if exact:
        return None if off % step else int(first_valid_pos + off // step)
    pos = first_valid_pos + off / step
    return int(round(pos)) if abs(pos - round(pos)) <= 1e-6 else None


def _derive_append_start(dim, base_vals, new_vals) -> int:
    """Where along ``dim`` the appended labels go: after the base, on its regular step.

    On a regular axis (equal steps between its labels; missing labels are skipped) the new
    labels are placed by value, so an append may skip ahead and leave steps unwritten for a
    later append or update to fill (appends may land out of order). Otherwise, or with fewer
    than two labels to tell the step from, they start at the current length. Times and
    integers are compared exactly.
    """
    n = len(base_vals)
    if not len(new_vals):
        raise ValueError(
            f"the input has no {dim!r} labels to append. Fix: include the new steps."
        )
    b, bmissing, bexact = _as_numbers(base_vals)
    x, xmissing, xexact = _as_numbers(new_vals)
    exact = bexact and xexact
    if xmissing.any():
        raise ValueError(
            f"the {dim!r} labels to append hold missing values. Fix: append labelled steps."
        )
    if len(x) > 1 and not (np.diff(x) > 0).all():
        raise ValueError(
            f"the {dim!r} labels to append do not increase. Fix: sort the input by {dim!r}."
        )
    valid = np.flatnonzero(~bmissing)
    if valid.size and x[0] <= b[valid[-1]]:
        raise ValueError(
            f"the first {dim!r} label to append ({new_vals[0]}) is not after the store's "
            f'last ({base_vals[valid[-1]]}). Fix: use mode="update" to rewrite existing '
            "steps or fill a gap an earlier append left."
        )
    step = _axis_step(b[valid], valid, exact) if valid.size >= 2 else None
    if step is None and valid.size == 1 and len(x) >= 2:
        step = _axis_step(x, np.arange(len(x)), exact)
    if step is None or not valid.size:
        return n
    if len(x) > 1 and not _on_step(x, step, exact):
        raise ZarrGridMismatch(
            f"the {dim!r} labels to append are not spaced like the store's",
            fix=f"append {dim!r} labels on the store's step",
        )
    at = _step_index(valid[0], b[valid[0]], x[0], step, exact)
    if at is None or at < n:
        raise ZarrGridMismatch(
            f"the first {dim!r} label to append, {new_vals[0]}, does not fall on a step "
            "of the store's axis after its end",
            fix=f"append {dim!r} labels on the store's step",
        )
    return at


def _locate(dim, labels, coord_values) -> int:
    """The index where ``labels`` start along ``dim`` in the store's coordinate.

    They must be a contiguous run of the store's labels, in its order; or, on a regular
    axis, steps the store has no labels for yet (a gap an out-of-order append left), which
    the write then labels.
    """
    labels, coord = np.asarray(labels), np.asarray(coord_values)
    n = len(labels)
    if not n:
        return 0
    if coord.dtype.kind == "M" or labels.dtype.kind == "M":
        a, b = coord.astype("datetime64[ns]"), labels.astype("datetime64[ns]")
        hits = np.flatnonzero(a == b[0])
        match = lambda i: np.array_equal(a[i : i + n], b)  # noqa: E731
    elif coord.dtype.kind in "fc" or labels.dtype.kind in "fc":
        ok = coord[~np.isnan(coord.astype("float64"))] if coord.size else coord
        step = (
            float(np.abs(np.diff(ok.astype("float64"))).min()) if ok.size > 1 else 1.0
        )
        tol = 1e-6 * max(step, 1e-12)
        hits = np.flatnonzero(np.abs(coord - labels[0]) <= tol)
        match = lambda i: len(coord[i : i + n]) == n and np.allclose(  # noqa: E731
            coord[i : i + n], labels, rtol=0, atol=tol
        )
    else:
        hits = np.flatnonzero(coord == labels[0])
        match = lambda i: np.array_equal(coord[i : i + n], labels)  # noqa: E731
    for i in hits.tolist():
        if match(i):
            return int(i)
    at = _gap_index(labels, coord)
    if at is not None:
        return at
    beyond = False
    c, cmissing, _ = _as_numbers(coord)
    x, _, _ = _as_numbers(labels)
    valid = np.flatnonzero(~cmissing)
    if valid.size and x[0] > c[valid[-1]]:
        beyond = True
    raise ZarrGridMismatch(
        f"the input's {dim!r} labels ({labels[0]} ... {labels[-1]}, {n} of them) are not "
        f"a contiguous run of the store's {dim!r} coordinate, nor of its unlabelled steps",
        fix=(
            f'use mode="append" to add {dim!r} steps after the store\'s last'
            if beyond
            else f"write {dim!r} labels the store has, in its order (or steps on its "
            "regular axis that it has no labels for yet)"
        ),
    )


def _gap_index(labels, coord) -> int | None:
    """Where ``labels`` fall on a regular axis whose cells there are unlabelled (or equal
    to them), or ``None``."""
    c, cmissing, cexact = _as_numbers(coord)
    x, xmissing, xexact = _as_numbers(labels)
    exact = cexact and xexact
    valid = np.flatnonzero(~cmissing)
    if valid.size < 2 or xmissing.any():
        return None
    step = _axis_step(c[valid], valid, exact)
    if step is None or (len(x) > 1 and not _on_step(x, step, exact)):
        return None
    at = _step_index(valid[0], c[valid[0]], x[0], step, exact)
    if at is None or at < 0 or at + len(x) > len(c):
        return None
    span_missing = cmissing[at : at + len(x)]
    span = c[at : at + len(x)]
    same = (span == x) if exact else np.isclose(span, x, rtol=1e-12, atol=0)
    return at if (span_missing | same).all() else None


def _decoded_coords(spark, docs: _Docs, base, root, base_root, names) -> dict:
    """The decoded labels of the store's coordinate arrays ``names`` at ``base``."""
    from databricks.labs.gbx.zarr._access import FuseRangeReader
    from databricks.labs.gbx.zarr._engine import open_manifest_array, read_box
    from databricks.labs.gbx.zarr._store import ManifestStore

    names = [n for n in names if n in docs.arrays]
    if not names:
        return {}
    if base is None:  # a plain store: the objects are the store's own
        from databricks.labs.gbx.zarr._write_plain import open_plain_array

        return {
            n: decode_coord(
                np.asarray(open_plain_array(root, docs.arrays[n])[...]), docs.arrays[n]
            )
            for n in names
        }
    rows = M.read_rows(spark, base, kinds=["shard", "chunk"], arrays=names).to_pylist()
    store = ManifestStore(
        docs.metas,
        rows,
        FuseRangeReader(root, base_root=base_root),
        {n: docs.arrays[n] for n in names},
    )
    out = {}
    try:
        for n in names:
            raw = read_box(open_manifest_array(store, n), (slice(None),))
            out[n] = decode_coord(raw, docs.arrays[n])
    finally:
        store.close()
    return out


def _new_spec(var: _Var, shape, coordinate: bool) -> _NewArray:
    """The stored type and attributes of a variable the write creates.

    An xarray variable, and any coordinate with its labels, is CF-encoded by xarray (on one
    cell, or the whole of a coordinate or a time variable, whose time units xarray infers
    from the values), which gives its stored dtype and its attributes (units, scale factor,
    fill value). Blocks keep their dtype and attributes; their times are encoded the same
    way.
    """
    attrs = dict(var.attrs)
    dtype = var.dtype
    fill = var.fill
    if var.values is not None and (
        coordinate or dtype.kind in "mM" or var.encoding is not None
    ):
        from xarray import Variable
        from xarray.conventions import encode_cf_variable

        sample = var.values
        if not coordinate and dtype.kind not in "mM" and sample.ndim:
            sample = sample[(slice(0, 1),) * sample.ndim]
        try:
            enc = encode_cf_variable(
                Variable(
                    var.dims, sample, var.attrs, encoding=dict(var.encoding or {})
                ),
                name=var.name,
            )
        except (ValueError, TypeError) as e:
            raise ZarrUnsupported(
                f"variable {var.name!r} cannot be CF-encoded ({e})",
                fix="convert it to numbers or CF times, or leave it out of variables",
            ) from None
        dtype = np.dtype(enc.dtype)
        attrs = dict(enc.attrs)
    elif dtype.kind == "M":
        dtype = np.dtype("int64")
        attrs.setdefault("units", "nanoseconds since 1970-01-01")
        attrs.setdefault("calendar", "proleptic_gregorian")
    if dtype.kind == "m":
        raise ZarrUnsupported(
            f"variable {var.name!r} holds time differences",
            fix="convert it to numbers with units, or leave it out of variables",
        )
    if dtype.kind not in "biufc":
        raise ZarrUnsupported(
            f"variable {var.name!r} holds {dtype} values; GeoBrix writes numbers, "
            "booleans and CF times",
            fix="convert it to a numeric dtype, or leave it out of variables",
        )
    if "_FillValue" in attrs:
        fill = attrs["_FillValue"]
    if fill is None or (dtype.kind not in "fc" and isinstance(fill, float)):
        fill = _default_fill(dtype)
    if coordinate and "units" in attrs and " since " in str(attrs["units"]):
        if dtype.kind == "i" and "_FillValue" not in attrs:
            # a step no append has written reads as NaT, not as the reference date
            attrs["_FillValue"] = int(np.iinfo(dtype).min)
            fill = attrs["_FillValue"]
    return _NewArray(var.name, var.dims, tuple(shape), dtype, attrs, fill, coordinate)


def _new_array_meta(
    plan: _Plan, var: _Var, shape, *, chunks="balanced", shards=None, codecs=None
):
    spec = _new_spec(var, shape, var.coordinate)
    return _new_meta(
        spec,
        fmt=plan.fmt,
        chunks=chunks,
        shards=shards,
        codecs=codecs,
        separator=plan.separator,
    )


def _plan_create(table, write_id, root, inp: _Input, chunks, shards, codecs) -> _Plan:
    offsets: dict[str, int] = {}
    for v in inp.vars.values():
        for d, a in zip(v.dims, v.lo):
            offsets[d] = min(offsets.get(d, a), a)
    extents: dict[str, int] = {}
    for v in inp.vars.values():
        for d, a, b in zip(v.dims, v.lo, v.hi):
            size = b - offsets[d]
            if inp.kind == "xarray" and extents.get(d, size) != size:
                raise ZarrGridMismatch(
                    f"dimension {d!r} has different lengths in the input",
                    fix="write variables whose shared dimensions have one length",
                )
            extents[d] = max(extents.get(d, 0), size)
    offsets = {d: -o for d, o in offsets.items()}
    plan = _Plan(
        mode="create",
        table=table,
        write_id=write_id,
        root=root,
        base_root=None,
        base=None,
        docs=None,
        arrays={},
        task_arrays={},
        changed=[],
        created=set(),
        groups=[],
        group_attrs=_jsonable(inp.attrs),
        coords={n for n, v in inp.vars.items() if v.coordinate},
        patches=[],
        offsets=offsets,
        extents=extents,
        digest=inp.digest,
        spread=inp.spread,
        chunk_vars=inp.chunk_vars,
    )
    chunks_codecs = _codec_chain(codecs)
    for v in inp.vars.values():
        if v.coordinate and inp.kind == "blocks":
            continue  # made at commit, from the labels the write pass carries
        shape = tuple(extents[d] for d in v.dims)
        plan.arrays[v.name] = _new_array_meta(
            plan, v, shape, chunks=chunks, shards=shards, codecs=chunks_codecs
        )
    plan.changed = sorted(plan.arrays)
    plan.created = set(plan.arrays)
    plan.task_arrays = {n: m for n, m in plan.arrays.items() if n not in plan.coords}
    groups = {""}
    for name in inp.vars:
        parts = name.split("/")[:-1]
        for i in range(1, len(parts) + 1):
            groups.add("/".join(parts[:i]))
    plan.groups = sorted(groups)
    if inp.kind == "blocks":
        unlabelled = sorted(
            {d for v in inp.vars.values() for d in v.dims} - set(plan.coords)
        )
        if unlabelled:
            _LOG.warning(
                "%s: the blocks carry no coordinate for %s, so the new store labels "
                "those dimensions by position only (read with variables naming the "
                "coordinates to carry them)",
                table,
                ", ".join(unlabelled),
            )
    _finish_plan(plan, inp)
    for name, unit in (inp.cells_units or {}).items():
        meta = plan.arrays[name]
        got = (
            tuple(meta.chunks)
            if meta.shard is None
            else tuple(c * k for c, k in zip(meta.chunks, meta.shard.cps))
        )
        if got != tuple(unit):  # the cells were cut by another layout than the array's
            raise ZarrError(
                f"the cells of {name!r} were cut into units of {tuple(unit)}, and the new "
                f"array stores {got}",
                fix="report this: the layout of a cells write must equal the array's",
            )
    return plan


def _write_roots(spark, table, props, owner) -> tuple[str, str | None]:
    """``(root, base_root)``: where this write's files go, and a registered store's own
    files. Refuses a read-only registration, and a root whose owner marker is not ours.
    """
    from databricks.labs.gbx.zarr._register import check_owner_marker

    require_geobrix_files(table, props.file_mode, "write")
    if props.kind == "registered":
        if not props.writable or not props.overlay_root:
            raise ZarrReadOnly(
                f"{table} is a read-only registration of {props.root}",
                fix="register the store with writable=True and an overlay_root",
            )
        check_owner_marker(props.overlay_root, owner, "overlay", spark)
        return props.overlay_root, props.root
    check_owner_marker(props.root, owner, "managed", spark)
    return props.root, None


def _check_against_store(table, vars_, docs: _Docs, extents) -> None:
    """Every written variable is one the store decodes, on its dimensions in its order;
    a new one lies on dimensions the store has."""
    for v in vars_:
        if v.name in docs.unsupported:
            raise ZarrUnsupported(
                f"array {v.name!r} of {table} cannot be decoded, so it cannot be "
                f"written: {docs.unsupported[v.name]}",
                fix="write the other variables, or rewrite this array with "
                "mode='overwrite' after converting it",
            )
        meta = docs.arrays.get(v.name)
        if meta is not None and tuple(meta.dims) != tuple(v.dims):
            raise ZarrGridMismatch(
                f"the input's {v.name!r} has dimensions {v.dims}, the store's {meta.dims}",
                fix="write the variable on the store's dimensions, in their order",
            )
        unknown = [d for d in v.dims if d not in extents]
        if meta is None and unknown:
            raise ZarrGridMismatch(
                f"the new variable {v.name!r} has dimension(s) {unknown} the store does "
                "not have",
                fix="create a new store for data on other dimensions, or write it on the "
                "store's dimensions",
            )


def _check_stored_types(path, vars_, docs: _Docs) -> None:
    """A plain append refuses values that would be cut to fit the stored array: floats into
    an integer or boolean array that has no packing to carry them, complex into real, and
    numbers where the array holds CF times (or the reverse). A manifest store casts these
    silently; a plain store's other readers would see the damage with no record of it.
    """
    for v in vars_:
        meta = docs.arrays.get(v.name)
        if meta is None or v.dtype is None:
            continue
        got, stored = np.dtype(v.dtype).kind, np.dtype(meta.dtype).kind
        packed = any(k in meta.attrs for k in ("scale_factor", "add_offset"))
        timed = (
            is_time_coord(meta)
            or "units" in meta.attrs
            and " since " in str(meta.attrs["units"])
        )
        bad = (
            (got in "fc" and stored in "iub" and not packed)
            or (got == "c" and stored == "f")
            or (got == "M" and not timed)
            or (got != "M" and timed and got in "fcSUO")
        )
        if bad:
            raise ZarrGridMismatch(
                f"the input's {v.name!r} holds {np.dtype(v.dtype)} values, the store's "
                f"array {meta.dtype}{' (CF times)' if timed else ''}; they would be cut "
                "to fit",
                fix=f"convert {v.name!r} to the store's type before appending, or write "
                "it to a new store",
            )


def _default_append_dim(vars_, arrays, coords) -> str:
    """The first dimension, among those of the written variables, labelled by CF times."""
    for v in vars_:
        for d in v.dims:
            if d in coords and d in arrays and is_time_coord(arrays[d]):
                return d
    raise ValueError(
        "append needs append_dim: no dimension of the written variables is labelled by "
        "CF times. Fix: pass append_dim='<dimension>'."
    )


def _extents_after(vars_, offsets, extents, mode, append_dim) -> dict:
    """The length of every dimension after the write; only an append grows one."""
    out = dict(extents)
    for v in vars_:
        for d, b in zip(v.dims, v.hi):
            reach = b + offsets.get(d, 0)
            if reach <= extents.get(d, 0):
                continue
            if mode != "append" or d != append_dim:
                raise ZarrGridMismatch(
                    f"the input reaches index {reach} along {d!r}, beyond the store's "
                    f"{extents.get(d, 0)}",
                    fix=(
                        'use mode="append" to extend the store along it'
                        if mode != "append"
                        else f"stay within the store's {d!r} extent"
                    ),
                )
            out[d] = max(out[d], reach)
    return out


def _sizing_docs(plan: _Plan, docs: _Docs, name: str) -> None:
    """Guard the documents a new array was sized from: per dimension, its coordinate's
    document, or else that of the first array on the dimension. A concurrent change to
    them (an append) then rebases this write, which re-sizes the array."""
    meta = plan.arrays[name]
    for d in meta.dims:
        source = d if d in docs.arrays else None
        if source is None:
            source = next(
                (n for n in sorted(docs.arrays) if d in docs.arrays[n].dims), None
            )
        if source is not None:
            plan.sizing.add(("array", source, _doc_keys(docs.arrays[source])[0]))


# what the write sets on the arrays it creates; attrs may not set them (since 0.6.2)
_OWNED_ATTRS = _CF_ATTRS + ("grid_mapping", "dtype")


def _check_attrs(attrs, mode) -> None:
    """``attrs`` is ``None`` or ``{array: {attribute: JSON value}}``, with ``mode="create"``."""
    if attrs is None:
        return
    if not isinstance(attrs, dict) or not all(
        isinstance(k, str) and isinstance(v, dict) for k, v in attrs.items()
    ):
        raise ValueError(
            f"attrs must be a dict of array name to a dict of attributes, got {attrs!r}. "
            "Fix: pass attrs={'lead_time': {'units': 'hours', 'standard_name': 'forecast_period'}}."
        )
    if mode != "create":
        raise ValueError(
            f"attrs sets the attributes of the arrays a create makes, and this write is "
            f"mode={mode!r}: the store keeps the attributes of its arrays. Fix: drop attrs."
        )
    for name, given in attrs.items():
        owned = [k for k in given if k in _OWNED_ATTRS or not isinstance(k, str)]
        if owned:
            raise ValueError(
                f"attrs for {name!r} sets {owned}, which the write sets itself from the data. "
                "Fix: leave them out of attrs."
            )
        ours = [k for k in given if k.startswith("gbx:")]
        if ours:
            raise ValueError(
                f"attrs for {name!r} sets {ours}: attributes named gbx: are GeoBrix's own, and "
                "change how the store is read (gbx:labels makes an axis of names). Fix: leave "
                "them out of attrs."
            )
        try:
            json.dumps(given, allow_nan=False)
        except (TypeError, ValueError):
            raise ValueError(
                f"attrs for {name!r} holds a value that is not a JSON value: {given!r}. "
                "Fix: use strings, numbers, booleans, lists and dicts."
            ) from None


def _apply_attrs(inp: _Input, attrs) -> None:
    """Add ``attrs`` to the attributes of the arrays of a create's input, before they are
    laid out and CF-encoded. The coordinates of a blocks input (tiles, cells) are made at
    the commit, from their blocks: ``_apply_coordinates`` adds theirs (``_Plan.new_attrs``).
    """
    if not attrs:
        return
    unknown = sorted(set(attrs) - set(inp.vars))
    if unknown:
        raise ValueError(
            f"attrs names {unknown}, which this create does not make (it makes "
            f"{sorted(inp.vars)}). Fix: name a dim_cols dimension or a variable."
        )
    for name, given in attrs.items():
        var = inp.vars[name]
        timed = [k for k in given if k in _TIME_ATTRS]
        if timed and var.dtype.kind in "Mm":
            kind = "times" if var.dtype.kind == "M" else "durations"
            raise ValueError(
                f"attrs for {name!r} sets {timed}, and {name!r} holds {kind}: the write sets "
                "their CF units and calendar. Fix: leave them out of attrs."
            )
        var.attrs = {**dict(var.attrs or {}), **given}


def _duration_numbers(labels: dict, docs: _Docs) -> dict:
    """``labels`` with each CF duration coordinate as numbers in its own units: a tile's or a
    cell's ``dim_cols`` value for it is such a number (the store holds the same)."""
    from databricks.labs.gbx.zarr._meta import _duration_unit, is_duration_coord

    out = dict(labels)
    for name, values in labels.items():
        meta = docs.arrays.get(name)
        if (
            meta is None
            or not is_duration_coord(meta)
            or np.asarray(values).dtype.kind != "m"
        ):
            continue
        unit_ns = _duration_unit(meta) * 1000
        ns = np.asarray(values).astype("timedelta64[ns]").astype("int64")
        exact = ns % unit_ns == 0
        out[name] = ns // unit_ns if exact.all() else ns / unit_ns
    return out


def _prepare_tiles(spark, data, tiles, mode, variables, append_dim, store, cells=None):
    """The plan and blocks of a DataFrame of tiles (``_write_tiles``) or of a table of cells
    (``_write_cells``); ``tiles`` is ``(tile column, dim_cols)`` with the column ``None`` for
    cells, ``store`` the existing store or ``None`` for a create.
    """
    column, dim_cols = tiles
    if column is None:
        return _write_cells.prepare(
            data,
            mode=mode,
            dim_cols=dim_cols,
            names=_names(variables),
            append_dim=append_dim,
            store=store,
            schema=_blocks_struct(),
            args=cells or _write_cells.CellsArgs(),
            layout=_cells_layout(cells or _write_cells.CellsArgs()),
            append_start=_derive_append_start,
            parallelism=_shuffle_partitions(spark) or _DEFAULT_PARTITIONS,
            budget=_budget(),
        )
    return _write_tiles.prepare(
        data,
        column,
        mode=mode,
        dim_cols=dim_cols,
        names=_names(variables),
        append_dim=append_dim,
        store=store,
        schema=_blocks_struct(),
    )


def _cells_layout(args):
    """``layout(name, dtype, dims, shape) -> (storage unit, fill, chunk)`` of an array a cells
    write creates: the shard (or the chunk of an unsharded array) the new store would give
    it, and its inner chunk.
    """
    chain = _codec_chain(args.codecs)

    def layout(name, dtype, dims, shape):
        fill = _default_fill(dtype)
        spec = _NewArray(name, dims, tuple(shape), dtype, {}, fill, False)
        meta = _new_meta(
            spec,
            fmt=3,
            chunks=args.chunks,
            shards=args.shards,
            codecs=chain,
            separator="/",
        )
        unit = (
            tuple(meta.chunks)
            if meta.shard is None
            else tuple(c * k for c, k in zip(meta.chunks, meta.shard.cps))
        )
        return unit, fill, tuple(meta.chunks)

    return layout


def _tile_input(data, dim_cols):
    """``(tile column, dim_cols)`` when ``data`` is a DataFrame of tiles, ``(None, dim_cols)``
    when it is a table of cells (``dim_cols`` given, and not the blocks schema), else
    ``None``; ``dim_cols`` with any other input is refused."""
    column = _write_tiles.tile_column(data) if _is_frame(data) else None
    if column is not None:
        return column, _write_tiles.check_dim_cols(dim_cols, data, column)
    if (
        dim_cols is not None
        and _is_frame(data)
        and not all(c in data.columns for c in _BLOCK_COLUMNS)
    ):
        return None, dict(dim_cols) if isinstance(dim_cols, dict) else dim_cols
    if dim_cols is not None:
        raise ValueError(
            "dim_cols places GeoBrix tiles or the cells of a table, and the data holds "
            "neither. Fix: drop dim_cols, or pass a DataFrame with a tile column or one "
            "row per cell."
        )
    return None


def _cells_args(tiles, mode, coords, chunks, shards, codecs, complete=False):
    """The cells write's layout arguments; ``coords`` are a create's labels or an append's new
    steps of the append dimension (the cells writer checks which dimension)."""
    if coords is not None and (tiles is None or tiles[0] is not None):
        raise ValueError(
            "coords gives the labels of a table of cells, and the data is not one. Fix: "
            "drop coords, or pass a table with one row per cell and dim_cols."
        )
    if coords is not None and mode not in ("create", "append"):
        raise ValueError(
            "coords applies to mode='create' (every label) and mode='append' (the new labels "
            "of the append dimension): update and overwrite take the store's labels. Fix: "
            "drop coords."
        )
    if tiles is None or tiles[0] is not None:
        return None
    return _write_cells.CellsArgs(
        coords=coords, chunks=chunks, shards=shards, codecs=codecs, complete=complete
    )


def _create_input(spark, data, tiles, variables, cells=None) -> _Input:
    """The planned input of a create."""
    if _is_xarray(data):
        return _xarray_input(data, variables)
    if tiles is not None:
        prep = _prepare_tiles(
            spark, data, tiles, "create", variables, None, None, cells
        )
        inp = _planned_blocks(_tile_frame(spark, prep), None, seen=prep.seen)
        inp.cells_units = getattr(prep, "units", None)
        inp.chunk_vars = frozenset(getattr(prep, "chunk_vars", ()))
        return inp
    return _planned_blocks(data, variables)


def _tile_frame(spark, prep):
    """The blocks of a prepared tile write: the tiles' blocks, and the coordinate blocks the
    driver made for them (the labels of a new store, an append's new steps)."""
    from databricks.labs.gbx.zarr._read import _BLOCKS_ARROW

    if not prep.coords:
        return prep.frame
    table = pa.Table.from_pylist(prep.coords, schema=_BLOCKS_ARROW)
    return prep.frame.unionByName(to_spark_df(spark, table, _blocks_struct()))


def _plan_existing(
    spark,
    table,
    write_id,
    mode,
    props,
    data,
    variables,
    append_dim,
    owner,
    tiles=None,
    plain: _Docs | None = None,
    cells=None,
) -> _Plan:
    """The plan of a write into an existing store: a manifest table, or (``plain``: the
    documents of the plain store at path ``table``) an append to a plain store."""
    if plain is not None:
        root, base_root, files, base, docs = table, None, None, None, plain
    else:
        root, base_root = _write_roots(spark, table, props, owner)
        files = FileLayout.of(props)
        base = M.snapshot(spark, table, files=files)
        docs = _docs_at(spark, base)
    arrays = dict(docs.arrays)
    fmt = 3 if any(k.endswith("zarr.json") for k in docs.metas) else 2
    separator = next(
        (m.key_encoding.separator for m in arrays.values() if m.zarr_format == 2), "."
    )
    coords = {n for n, m in arrays.items() if len(m.dims) == 1 and m.dims[0] == n}
    extents = _extents_of(arrays)
    plan = _Plan(
        mode=mode,
        table=table,
        write_id=write_id,
        root=root,
        base_root=base_root,
        base=base,
        docs=docs,
        arrays=arrays,
        task_arrays={},
        changed=[],
        created=set(),
        groups=[],
        group_attrs={},
        coords=coords,
        patches=[],
        offsets={},
        extents=extents,
        fmt=fmt,
        separator=separator,
        files=files,
        plain=plain is not None,
    )
    labels = None
    if _is_xarray(data):
        inp = _xarray_input(data, variables)
    elif tiles is not None:
        labels = _duration_numbers(
            _decoded_coords(spark, docs, base, root, base_root, sorted(coords)), docs
        )
        prep = _prepare_tiles(
            spark,
            data,
            tiles,
            mode,
            variables,
            append_dim,
            _write_tiles.StoreView(arrays, labels, docs),
            cells,
        )
        frame = _tile_frame(spark, prep)
        if mode in ("update", "overwrite"):
            return _plan_single_pass(spark, plan, frame, prep.names)
        inp = _planned_blocks(frame, None, seen=prep.seen, known=prep.known)
        plan.digest = inp.digest
        plan.chunk_vars = frozenset(getattr(prep, "chunk_vars", ()))
        append_dim = prep.append_dim
    elif mode in ("update", "overwrite"):
        return _plan_single_pass(spark, plan, data, variables)
    else:
        inp = _planned_blocks(data, variables)
        plan.digest = inp.digest
        plan.spread = inp.spread
    _check_against_store(table, inp.vars.values(), docs, extents)
    if plain is not None:
        _check_stored_types(table, inp.vars.values(), docs)
    dims_in = {d for v in inp.vars.values() for d in v.dims}
    store_labels = (
        {c: labels[c] for c in sorted(coords) if c in dims_in and c in labels}
        if labels is not None
        else _decoded_coords(
            spark,
            docs,
            base,
            root,
            base_root,
            sorted(c for c in coords if c in dims_in),
        )
    )
    plan.store_labels = store_labels
    if mode == "append":
        append_dim = append_dim or _default_append_dim(
            inp.vars.values(), arrays, coords
        )
        if append_dim not in extents:
            raise ValueError(
                f"append_dim {append_dim!r} is not a dimension of {table}, which has "
                f"{sorted(extents)}. Fix: name one of its dimensions."
            )
        labels, lo = _append_labels(inp, append_dim, arrays)
        if append_dim not in store_labels:
            raise ZarrError(
                f"{table} has no coordinate array for {append_dim!r}, so the new labels "
                f"cannot be placed after its {extents[append_dim]} steps",
                fix=f"write the {append_dim!r} labels of the existing steps first "
                f'(mode="update" with the coordinate), then append',
            )
        at = _derive_append_start(append_dim, store_labels[append_dim], labels)
        plan.offsets[append_dim] = at - lo
        plan.append_dim = append_dim
        plan.append_labels = labels
    for d in sorted(dims_in - set(plan.offsets)):
        ref = next((v for v in inp.vars.values() if d in v.labels), None)
        if inp.kind == "xarray" and ref is not None and d in store_labels:
            plan.offsets[d] = _locate(d, ref.labels[d], store_labels[d])
        else:
            plan.offsets[d] = 0
    plan.extents = _extents_after(
        inp.vars.values(), plan.offsets, extents, mode, plan.append_dim
    )
    _grow_arrays(plan)
    for v in inp.vars.values():
        if v.name in arrays or (v.coordinate and inp.kind == "blocks"):
            continue
        shape = tuple(plan.extents[d] for d in v.dims)
        arrays[v.name] = _new_array_meta(plan, v, shape)
        plan.changed.append(v.name)
        plan.created.add(v.name)
        _sizing_docs(plan, docs, v.name)
        _add_parent_groups(plan, docs, v.name)
        if v.coordinate:
            coords.add(v.name)
    plan.changed = sorted(set(plan.changed))
    plan.task_arrays = {
        v.name: arrays[v.name]
        for v in inp.vars.values()
        if not v.coordinate and v.name in arrays
    }
    _finish_plan(plan, inp, store_labels=store_labels)
    return plan


def _add_parent_groups(plan: _Plan, docs: _Docs, name: str) -> None:
    """A new array ``a/b/x`` in an existing store needs the group documents of ``a`` and
    ``a/b`` where the store has none (a document it has is left as it is)."""
    key = "zarr.json" if plan.fmt == 3 else ".zgroup"
    parts = name.split("/")[:-1]
    for i in range(1, len(parts) + 1):
        path = "/".join(parts[:i])
        if ("group", path, key) not in docs.ids and path not in plan.groups:
            plan.groups.append(path)


def _grow_arrays(plan: _Plan) -> None:
    """Every array whose dimensions the write lengthens takes the new lengths."""
    for name, meta in list(plan.arrays.items()):
        shape = tuple(plan.extents.get(d, n) for d, n in zip(meta.dims, meta.shape))
        if shape != meta.shape:
            plan.arrays[name] = with_shape(meta, shape)
            plan.changed.append(name)


def _append_labels(inp: _Input, append_dim, arrays) -> tuple[np.ndarray, int]:
    """The decoded labels an append adds along ``append_dim`` and their input start."""
    cvar = inp.vars.get(append_dim)
    if inp.kind == "blocks" and cvar is not None:
        values, lo, attrs, _ = (
            inp.known[append_dim]
            if append_dim in inp.known
            else _coordinate_values(inp.frame, append_dim)
        )
        cvar.values, cvar.attrs = values, attrs
        cvar.stored = any(k in attrs for k in _CF_ATTRS + _TIME_ATTRS)
    if cvar is None or cvar.values is None:
        raise ValueError(
            f"an append needs the {append_dim!r} labels of the new steps. Fix: include "
            f"the {append_dim!r} coordinate in the input (an xarray coordinate, or "
            "blocks of that variable)."
        )
    labels = (
        decode_coord(cvar.values, arrays[append_dim])
        if cvar.stored and append_dim in arrays
        else cvar.values
    )
    return labels, cvar.lo[0]


def _plan_single_pass(spark, plan: _Plan, data, variables) -> _Plan:
    """An update or overwrite from blocks: no pass before the write. The tasks may meet
    any decodable data array of the store (or those ``variables`` names, with the
    coordinate blocks of their dimensions); a variable the store lacks is created only when
    ``variables`` names it, from its first block."""
    frame = _blocks_frame(data, None)
    docs, names = plan.docs, _names(variables)
    data_arrays = {n: m for n, m in plan.arrays.items() if n not in plan.coords}
    if names is not None:
        for n in names:
            if n in docs.unsupported:
                raise ZarrUnsupported(
                    f"array {n!r} of {plan.table} cannot be decoded, so it cannot be "
                    f"written: {docs.unsupported[n]}",
                    fix="write the other variables",
                )
            if n in data_arrays or n in plan.coords:
                continue
            probe = _probe(frame, n)
            dims = tuple(probe["dims"] or ())
            var = _Var(
                n,
                dims,
                np.dtype(probe["dtype"]),
                _attrs_of(probe.get("attrs")),
                _fill_from_text(probe.get("fill_value")),
                (0,) * len(dims),
                (0,) * len(dims),
                np.zeros((0, len(dims)), dtype=np.int64),
                np.zeros((0, len(dims)), dtype=np.int64),
            )
            if var.coordinate:
                continue  # coordinates are made at commit, from their blocks
            _check_against_store(plan.table, [var], docs, plan.extents)
            shape = tuple(plan.extents[d] for d in dims)
            plan.arrays[n] = data_arrays[n] = _new_array_meta(plan, var, shape)
            plan.changed.append(n)
            plan.created.add(n)
            _sizing_docs(plan, docs, n)
            _add_parent_groups(plan, docs, n)
        data_arrays = {n: m for n, m in data_arrays.items() if n in names}
        dims = {d for n in names if n in plan.arrays for d in plan.arrays[n].dims}
        frame = _blocks_frame(
            data, names, dims | {n for n in names if n in plan.coords}
        )
    plan.task_arrays = data_arrays
    plan.frame = frame
    plan.single_pass = True
    return plan


def _same_labels(name, values, stored, meta: ArrayMeta, labels, start) -> None:
    """Refuse coordinate blocks beside an append that disagree with the store's labels."""
    mine = decode_coord(values, meta) if stored else np.asarray(values)
    theirs = np.asarray(labels)[start : start + len(mine)]
    if len(theirs) != len(mine):
        same = False
    elif theirs.dtype.kind == "M" or mine.dtype.kind == "M":
        same = np.array_equal(
            theirs.astype("datetime64[ns]"), mine.astype("datetime64[ns]")
        )
    elif theirs.dtype.kind in "fc" or mine.dtype.kind in "fc":
        same = np.allclose(theirs, mine, rtol=1e-12, atol=0, equal_nan=True)
    else:
        same = np.array_equal(theirs, mine)
    if not same:
        raise ZarrGridMismatch(
            f"the input's {name!r} labels differ from the store's at the same positions",
            fix=f"append on the store's {name!r} grid, or leave {name!r} out",
        )


def _finish_plan(plan: _Plan, inp: _Input, *, store_labels=None):
    """Target boxes (for sizing the shuffle), and an xarray input's coordinate patches."""
    for v in inp.vars.values():
        shift = np.array([plan.offsets.get(d, 0) for d in v.dims], dtype=np.int64)
        starts, stops = v.starts + shift, v.stops + shift
        if v.coordinate:
            if inp.kind == "xarray":
                _xarray_patch(plan, v, store_labels)
            continue
        meta = plan.arrays[v.name]
        shape = np.array(meta.shape, dtype=np.int64)
        outside = (starts < 0).any(axis=1) | (stops > shape).any(axis=1)
        if outside.any():
            i = int(np.flatnonzero(outside)[0])
            raise ZarrGridMismatch(
                f"a block of {v.name!r} spans {tuple(starts[i].tolist())}.."
                f"{tuple(stops[i].tolist())}, outside the array's shape {meta.shape}",
                fix="write blocks within the store's extent",
            )
        plan.boxes[v.name] = (starts, stops)
    if inp.kind == "blocks":
        plan.frame = inp.frame
    else:
        plan.dataset_vars = {n: inp.vars[n] for n in plan.task_arrays}


def _xarray_patch(plan: _Plan, v: _Var, store_labels) -> None:
    """An xarray coordinate is written where it is new: a new store, an append's labels,
    or steps a gap left unlabelled; where the labels placed the input they are the
    store's already."""
    d = v.dims[0]
    start = v.lo[0] + plan.offsets.get(d, 0)
    meta = plan.arrays[v.name]
    if (
        plan.mode != "create"
        and d != plan.append_dim
        and store_labels
        and d in store_labels
    ):
        theirs = np.asarray(store_labels[d])[start : start + len(v.values)]
        if (
            len(theirs) == len(v.values)
            and _cells_equal(
                (
                    np.asarray(v.values).astype(theirs.dtype, copy=False)
                    if theirs.dtype.kind == "M"
                    else v.values
                ),
                theirs,
            ).all()
        ):
            return
    plan.patches.append(_Patch(v.name, start, cf_encode(v.values, meta, stored=False)))


# --- phase 1: the files ----------------------------------------------------------------


def _coverage(meta: ArrayMeta, starts: np.ndarray, stops: np.ndarray):
    """``(touched, partial)``: the chunks the blocks touch, and those they cover only in
    part. A block inside one chunk (the usual case: blocks read from a store, or cut from a
    dataset) is counted without a Python loop; only a block across chunks is walked."""
    covered: dict[tuple, int] = {}
    n, ndim = starts.shape
    if ndim == 0:
        covered = {(): n} if n else {}
    elif n:
        c = np.array(meta.chunks, dtype=np.int64)
        first, last = starts // c, (stops - 1) // c
        nonempty = (stops > starts).all(axis=1)
        single = nonempty & (first == last).all(axis=1)
        if single.any():
            cells = np.prod(stops[single] - starts[single], axis=1)
            keys, inverse = np.unique(first[single], axis=0, return_inverse=True)
            sums = np.zeros(len(keys), dtype=np.int64)
            np.add.at(sums, inverse.reshape(-1), cells)
            covered = {tuple(k): int(v) for k, v in zip(keys.tolist(), sums.tolist())}
        for i in np.flatnonzero(nonempty & ~single).tolist():
            start, stop = starts[i].tolist(), stops[i].tolist()
            for chunk in chunk_grid(meta, start, stop):
                origin = [k * cc for k, cc in zip(chunk, meta.chunks)]
                ext = extent(meta, chunk)
                cells = 1
                for a, b, o, e in zip(start, stop, origin, ext):
                    cells *= max(0, min(b, o + e) - max(a, o))
                covered[chunk] = covered.get(chunk, 0) + cells
    partial = {k for k, v in covered.items() if v < math.prod(extent(meta, k))}
    return set(covered), partial


def _aligned(plan: _Plan) -> bool:
    """Whether a create's blocks can be packed by the tasks that make them, with no shuffle:
    a blocks input planned ahead, each block starting on the grid of its array's units
    (shards of a sharded array, chunks otherwise) and stopping on it or at the array's edge,
    and no chunk covered by two blocks. Every piece of such a block is a whole chunk, and a
    shard's chunks come from one block, so they share a pack as they do after the shuffle.
    Anything else (blocks across units, overlapping blocks, an empty block) is assembled.
    """
    # a plain store's tasks write whole shards, so an append into fresh units (starting on
    # the grid, after the existing cells) is as aligned as a create; an xarray input is cut
    # by unit, in plain writes (_xarray_frame)
    if plan.mode != "create" and not (plan.plain and plan.mode == "append"):
        return False
    if (
        plan.frame is None and not (plan.plain and plan.dataset_vars)
    ) or not plan.boxes:
        return False
    for name, (starts, stops) in plan.boxes.items():
        meta = plan.task_arrays.get(name)
        if meta is None or not len(starts) or not (stops > starts).all():
            return False
        chunks = np.array(meta.chunks, dtype=np.int64)
        unit = chunks
        if meta.shard is not None:
            unit = chunks * np.array(meta.shard.cps, dtype=np.int64)
        shape = np.array(meta.shape, dtype=np.int64)
        if name in plan.chunk_vars:
            # single chunks, in shard order: each on the chunk grid, together beginning and
            # ending on the grid of the units, so no shard has chunks from an earlier write
            lo, hi = starts.min(axis=0), stops.max(axis=0)
            if (
                (starts % chunks).any()
                or ((stops % chunks != 0) & (stops != shape)).any()
                or (lo % unit).any()
                or ((hi % unit != 0) & (hi != shape)).any()
            ):
                return False
        elif (starts % unit).any() or ((stops % unit != 0) & (stops != shape)).any():
            return False
        # whole chunks only: the blocks are disjoint exactly when their chunk counts add up
        # to the chunks they touch together
        counts = np.prod(-(-stops // chunks) - starts // chunks, axis=1)
        touched, _ = _plan_coverage(plan, name)
        if int(counts.sum()) != len(touched):
            return False
    return True


def _spread_out(spark, plan: _Plan, frame):
    """A planned input's blocks, repartitioned by block when the input holds them in at
    most half the partitions the write could use (the blocks, up to the session's
    parallelism): the first stage runs where the blocks are (an aligned create encodes and
    packs them there, any other write cuts them into chunks and encodes the chunks they
    cover whole), so an input of a few partitions would do all of it in as many tasks, however
    many shards the write touches; on Serverless a repartition by column is how work fans
    out. Hashing the block keys fills about two thirds of the partitions, so an input spread
    wider than half is left where it is, with nothing moved."""
    spread = plan.spread or {}
    blocks, parts = spread.get("blocks", 0), spread.get("partitions", 0)
    want = min(blocks, _shuffle_partitions(spark) or _DEFAULT_PARTITIONS)
    if not parts or parts * 2 > want:
        return frame
    _LOG.info(
        "gbx_zarr_write %s (%s): %d blocks in %d input partition(s), spread over %d",
        plan.table,
        plan.mode,
        blocks,
        parts,
        want,
    )
    return frame.repartition(want, "variable", "start")


def _plan_coverage(plan: _Plan, name: str):
    """``_coverage`` of the planned boxes of ``name``, walked once per write (both the
    alignment check and the shuffle sizing ask for it)."""
    if name not in plan.coverage:
        starts, stops = plan.boxes[name]
        plan.coverage[name] = _coverage(plan.task_arrays[name], starts, stops)
    return plan.coverage[name]


def _planned(plan: _Plan):
    """``(parts, nbytes)`` of a write whose blocks are known ahead: the ``(variable,
    part)`` groups it touches and their decoded bytes; ``(None, None)`` for one pass."""
    if not plan.boxes:
        return None, None
    parts, nbytes = set(), 0
    for name, (starts, stops) in plan.boxes.items():
        meta = plan.task_arrays[name]
        touched, _ = _plan_coverage(plan, name)
        parts.update((name, part_of(meta, c)[0]) for c in touched)
        nbytes += len(touched) * math.prod(meta.chunks) * meta.itemsize
    return parts, nbytes


def _partitions(spark, parts, nbytes, budget: int) -> int | None:
    """The shuffle's partition count: enough for the session's parallelism and for the
    planned bytes (an assemble task's input within the budget), no more than the groups.
    ``None`` when the input was not read ahead (one pass): Spark then sizes the shuffle
    (AQE coalesces it by bytes)."""
    if parts is None:
        return None
    par = _shuffle_partitions(spark) or _DEFAULT_PARTITIONS
    return max(1, min(len(parts), max(par, math.ceil(nbytes / budget))))


def _xarray_frame(spark, plan: _Plan, group_bytes: int):
    """An xarray input's data variables as chunk-aligned blocks, in target positions,
    created in Spark about ``group_bytes`` at a time."""
    from databricks.labs.gbx.zarr._read import _BLOCKS_ARROW

    frames, rows, held = [], [], 0
    schema = _blocks_struct()

    def flush():
        table = pa.Table.from_batches(
            [pa.RecordBatch.from_pylist(rows, schema=_BLOCKS_ARROW)]
        )
        frames.append(to_spark_df(spark, table, schema))

    for name, var in plan.dataset_vars.items():
        meta = plan.arrays[name]
        # asarray, not ascontiguousarray: that one makes a 0-d variable (a CF grid mapping) 1-d
        values = np.asarray(var.values, order="C")
        start = tuple(plan.offsets.get(d, 0) for d in var.dims)
        stop = tuple(a + n for a, n in zip(start, values.shape))
        # a plain store's tasks write whole shards, so its blocks are cut by shard
        unit = meta.chunks
        if plan.plain and meta.shard is not None:
            unit = tuple(c * k for c, k in zip(meta.chunks, meta.shard.cps))
        cells = itertools.product(
            *[
                range(a // u, (b - 1) // u + 1) if b > a else range(0)
                for a, b, u in zip(start, stop, unit)
            ]
        )
        for chunk in cells:
            origin = tuple(k * c for k, c in zip(chunk, unit))
            lo = tuple(max(a, o) for a, o in zip(start, origin))
            hi = tuple(min(b, o + c) for b, o, c in zip(stop, origin, unit))
            block = np.asarray(
                values[tuple(slice(a - s, b - s) for a, b, s in zip(lo, hi, start))],
                order="C",
            )
            if not block.dtype.isnative:
                block = block.astype(block.dtype.newbyteorder("="))
            if rows and held + block.nbytes > group_bytes:
                flush()
                rows, held = [], 0
            rows.append(
                {
                    "variable": name,
                    "dims": list(var.dims),
                    "start": list(lo),
                    "stop": list(hi),
                    "coord_start": None,
                    "coord_stop": None,
                    "dtype": block.dtype.str,
                    "shape": list(block.shape),
                    "data": block.tobytes(),
                    "fill_value": None,
                    "attrs": None,
                }
            )
            held += block.nbytes
    if rows:
        flush()
    if not frames:
        return None
    out = frames[0]
    for f in frames[1:]:
        out = out.unionByName(f)
    return out


def _blocks_struct():
    from pyspark.sql import types as T

    s, b = T.StringType(), T.LongType()
    return T.StructType(
        [
            T.StructField("variable", s),
            T.StructField("dims", T.ArrayType(s)),
            T.StructField("start", T.ArrayType(b)),
            T.StructField("stop", T.ArrayType(b)),
            T.StructField("coord_start", T.ArrayType(s)),
            T.StructField("coord_stop", T.ArrayType(s)),
            T.StructField("dtype", s),
            T.StructField("shape", T.ArrayType(b)),
            T.StructField("data", T.BinaryType()),
            T.StructField("fill_value", s),
            T.StructField("attrs", s),
        ]
    )


def _base_frame(spark, plan: _Plan, names: list[str], parts=None):
    """The live shard and chunk rows of ``names`` at the base version, as pieces of the
    group (``part``) they serve; only those of ``parts`` (``(variable, part)`` pairs) when
    the write knows which groups it touches. Read by the cluster; never collected."""
    from pyspark.sql import functions as F

    # a FILE column is read as its uri; the readers open that as the bare path
    rows = spark.sql(
        f"SELECT kind, array, key, shard_key, {M.file_select(plan.files)}, offset, length, "
        f"origin, identity, write_id "
        f"FROM {M._q(plan.table)} VERSION AS OF {int(plan.base.read_at)} "
        "WHERE tag IS NULL AND kind IN ('shard', 'chunk')"
    ).where(F.col("array").isin(names))
    if parts is not None:
        # the groups' keys as a predicate on the table too (the broadcast join below is exact
        # but reads every row first): Delta skips the files of the manifest clustered away
        wanted_keys = sorted({p[1] for p in parts if p[0] in names})
        if wanted_keys and len(wanted_keys) <= M._IN_LIST_LIMIT:
            rows = rows.where(
                F.col("shard_key").isin(wanted_keys) | F.col("key").isin(wanted_keys)
            )
    part = (
        F.when(F.col("kind") == "shard", F.col("key"))
        .when(F.col("shard_key").isNotNull(), F.col("shard_key"))
        .otherwise(F.col("key"))
    )
    record = F.to_json(
        F.struct(
            "kind",
            "array",
            "key",
            "shard_key",
            "file",
            "offset",
            "length",
            "origin",
            "identity",
            "write_id",
        )
    )
    out = rows.select(
        F.col("array").alias("variable"),
        F.col("key"),
        part.alias("part"),
        F.lit(None).cast("string").alias("shard_key"),
        F.lit(0).cast("int").alias("ord"),
        F.lit(None).cast("array<bigint>").alias("chunk"),
        F.lit("base").alias("kind"),
        F.lit(None).cast("array<bigint>").alias("lo"),
        F.lit(None).cast("array<bigint>").alias("shape"),
        F.lit(None).cast("binary").alias("data"),
        F.lit(None).cast("boolean").alias("empty"),
        record.alias("row"),
    )
    if parts is not None:
        wanted = spark.createDataFrame(
            sorted(p for p in parts if p[0] in names), "variable STRING, part STRING"
        )
        out = out.join(F.broadcast(wanted), ["variable", "part"], "left_semi")
    return out


def _write_files(spark, plan: _Plan) -> pa.Table:
    """Phase 1: the explode and assemble stages, or for an aligned create (``_aligned``)
    the one pack stage. Returns their rows (``ROWS_ARROW``): chunks, guards, deletes,
    coordinate blocks and digests."""
    sizes = _sizes()
    frame = plan.frame
    if frame is None and plan.dataset_vars:
        frame = _xarray_frame(spark, plan, sizes["group_bytes"])
    if frame is None:
        return ROWS_ARROW.empty_table()
    base_names = sorted(
        n for n in plan.task_arrays if plan.docs and n in plan.docs.arrays
    )
    unknown_fix = (
        "name it in variables=[...] so the write creates it, or leave its blocks out"
        if plan.single_pass
        else _CHANGED_INPUT_FIX
    )
    cfg = TaskConfig(
        write_id=plan.write_id,
        mode=plan.mode,
        root=plan.root,
        base_root=plan.base_root,
        arrays=dict(plan.task_arrays),
        offsets=dict(plan.offsets) if plan.frame is not None else {},
        base_docs={
            k: v
            for k, v in (
                plan.docs.metas.items() if plan.docs and not plan.plain else ()
            )
            if k.rpartition("/")[0] in base_names
        },
        base_arrays={n: plan.docs.arrays[n] for n in base_names},
        unknown_fix=unknown_fix,
        unsupported=dict(plan.docs.unsupported) if plan.docs else {},
        batch_rows=_BATCH_ROWS,
        batch_bytes=sizes["batch_bytes"],
        roll_bytes=sizes["roll_bytes"],
        fault=_FAULT,
        trace=_TRACE,
        access=plan.access,
        plain=plan.plain,
        chunk_vars=plan.chunk_vars,
    )
    if _aligned(plan):
        _LOG.info(
            "gbx_zarr_write %s (create): every block is whole units, packed where it is "
            "made (no shuffle)",
            plan.table,
        )
        packed, plan.access = bounded_closure(
            spark,
            plan.access,
            lambda a: pack_function(dataclasses.replace(cfg, access=a)),
        )
        return _spread_out(spark, plan, frame).mapInArrow(packed, ROWS_DDL).toArrow()
    # the explode stage touches no storage: it never carries the credentials
    pieces = _spread_out(spark, plan, frame).mapInArrow(
        explode_function(dataclasses.replace(cfg, access=None)), PIECES_DDL
    )
    parts, nbytes = _planned(plan)
    # base rows of the groups the input touches: those groups when the blocks were planned
    # ahead, else (one pass) every candidate group, narrowed after the shuffle. An
    # overwrite's untouched groups are deleted at commit (_untouched_deletes).
    unscoped = False
    if (
        plan.mode != "create"
        and not plan.plain
        and base_names
        and (parts is None or parts)
    ):
        pieces = pieces.unionByName(_base_frame(spark, plan, base_names, parts))
        unscoped = parts is None
    n = _partitions(spark, parts, nbytes, sizes["budget"])
    _LOG.info(
        "gbx_zarr_write %s (%s): %s shuffle partitions",
        plan.table,
        plan.mode,
        n if n is not None else "adaptive",
    )
    grouped = (
        pieces.repartition("variable", "part")
        if n is None
        else pieces.repartition(n, "variable", "part")
    ).sortWithinPartitions("variable", "part", "ord", "key")
    if unscoped:
        grouped = _touched_groups(grouped)
    assemble, plan.access = bounded_closure(
        spark,
        plan.access,
        lambda a: assemble_function(dataclasses.replace(cfg, access=a)),
    )
    return grouped.mapInArrow(assemble, ROWS_DDL).toArrow()


_HIT = "__gbx_hit"


def _touched_groups(grouped):
    """``grouped`` with only the base rows of the groups that also have a piece or a side
    row. A one-pass write unions every candidate group's base rows, because which groups
    its blocks reach is known only once they are cut; this drops the others in Spark,
    before the assemble stage sees them. The frame is already partitioned and sorted by
    ``(variable, part)``, so the window adds no shuffle and no sort."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    piece = (F.col("kind") != F.lit("base")).cast("int")
    hit = F.max(piece).over(Window.partitionBy("variable", "part"))
    return grouped.withColumn(_HIT, hit).where(F.col(_HIT) == 1).drop(_HIT)


def _untouched_deletes(spark, plan: _Plan, rows: pa.Table, written: set) -> pa.Table:
    """An overwrite replaces whole variables: every base row of a variable it writes goes,
    unless a chunk replaced it. The tasks delete within the groups the input touched (they
    saw only those); this reads the base rows of the written variables in every other
    group (one a task deleted from counts as touched), on the cluster, and returns them as
    delete rows (``ROWS_ARROW``), column by column. Nothing of a variable the write does
    not replace is read, and a variable whose every group the input touched (an overwrite
    of all of it) is not read at all."""
    if plan.mode != "overwrite" or plan.docs is None:
        return ROWS_ARROW.empty_table()
    names = sorted(
        n for n in written if n in plan.task_arrays and n in plan.docs.arrays
    )
    if not names:
        return ROWS_ARROW.empty_table()
    # a group is handled when the input wrote a chunk to it or a task deleted from it (a
    # task deletes within every group it opened, whether or not a chunk came out)
    chunks = rows.filter(
        pc.and_(
            pc.is_in(
                rows.column("rtype"),
                value_set=pa.array(["chunk", "delete"], pa.string()),
            ),
            pc.is_in(
                rows.column("array"),
                value_set=pa.array(names, rows.schema.field("array").type),
            ),
        )
    )
    touched = (
        pa.table(
            {
                "variable": chunks.column("array").cast(pa.string()),
                "part": pc.coalesce(
                    chunks.column("shard_key"), chunks.column("key")
                ).cast(pa.string()),
            }
        )
        .group_by(["variable", "part"])
        .aggregate([])
    )
    per_array = dict(
        zip(
            *touched.group_by("variable")
            .aggregate([("part", "count")])
            .select(["variable", "part_count"])
            .to_pydict()
            .values()
        )
    )
    # the input reaches only groups of the array's grid, so touching as many groups as the
    # grid has means touching all of them: nothing of that variable is left to delete
    left = [n for n in names if per_array.get(n, 0) < _groups(plan.docs.arrays[n])]
    if not left:
        return ROWS_ARROW.empty_table()
    from pyspark.sql import functions as F

    base = spark.sql(
        f"SELECT kind, array, key, shard_key, identity, write_id "
        f"FROM {M._q(plan.table)} VERSION AS OF {int(plan.base.read_at)} "
        "WHERE tag IS NULL AND kind IN ('shard', 'chunk')"
    ).where(F.col("array").isin(left))
    seen = touched.filter(
        pc.is_in(touched.column("variable"), value_set=pa.array(left, pa.string()))
    )
    if seen.num_rows:
        part = (
            F.when(F.col("kind") == "shard", F.col("key"))
            .when(F.col("shard_key").isNotNull(), F.col("shard_key"))
            .otherwise(F.col("key"))
        )
        keys = to_spark_df(spark, seen, "variable STRING, part STRING")
        base = (
            base.withColumn("variable", F.col("array"))
            .withColumn("part", part)
            .join(keys, ["variable", "part"], "left_anti")
            .drop("variable", "part")
        )
    gone = base.toArrow()
    n = gone.num_rows
    if not n:
        return ROWS_ARROW.empty_table()
    columns = {
        "rtype": pa.repeat(pa.scalar("delete", pa.string()), n),
        "kind": gone.column("kind"),
        "array": gone.column("array"),
        "key": gone.column("key"),
        "shard_key": gone.column("shard_key"),
        "identity": gone.column("identity"),
        "expected_write_id": gone.column("write_id"),
    }
    return pa.Table.from_arrays(
        [
            (columns[f.name] if f.name in columns else pa.nulls(n, f.type)).cast(f.type)
            for f in ROWS_ARROW
        ],
        schema=ROWS_ARROW,
    )


def _groups(meta: ArrayMeta) -> int:
    """How many Spark groups (``part_of``) the grid of ``meta`` has: shards, or chunks."""
    per = meta.chunks
    if meta.shard is not None:
        per = tuple(c * k for c, k in zip(meta.chunks, meta.shard.cps))
    return math.prod(-(-n // p) for n, p in zip(meta.shape, per))


# --- after the files: side rows, coordinates ---------------------------------------------


def _side_info(rows: pa.Table) -> dict:
    """What the explode stage reported beside the chunks: the digest of the blocks it saw,
    the region they cover, the variables they hold, and the coordinate blocks."""
    digests = rows.filter(pc.equal(rows.column("rtype"), "digest")).column("info")
    count, digest, region, variables = 0, 0, {}, set()
    for text in digests.to_pylist():
        info = json.loads(text)
        count += info["count"]
        digest = (digest + int(info["hash"])) & _HASH_MASK
        variables.update(info["variables"])
        for d, (a, b) in info["region"].items():
            lo_hi = region.setdefault(d, [a, b])
            lo_hi[0], lo_hi[1] = min(lo_hi[0], a), max(lo_hi[1], b)
    coord = rows.filter(pc.equal(rows.column("rtype"), "coord"))
    coords: dict[str, list] = {}
    for info, data in zip(
        coord.column("info").to_pylist(), coord.column("data").to_pylist()
    ):
        rec = json.loads(info)
        coords.setdefault(rec["variable"], []).append({**rec, "data": data})
    return {
        "count": count,
        "hash": digest,
        "region": region,
        "variables": variables,
        "coords": coords,
    }


def _apply_coordinates(plan: _Plan, coords: dict) -> None:
    """The coordinate blocks of a blocks input, as patches; a coordinate the store lacks is
    created first (its units come from its labels)."""
    for name, recs in sorted(coords.items()):
        values, lo, attrs, dtype = _assemble_coordinate(name, recs)
        start = lo + plan.offsets.get(name, 0)
        meta = plan.arrays.get(name)
        if meta is not None and (start < 0 or start + len(values) > meta.shape[0]):
            raise ZarrGridMismatch(
                f"the {name!r} coordinate blocks span {start}..{start + len(values)}, "
                f"outside the array's {meta.shape[0]} labels",
                fix='write coordinate blocks within the store\'s extent, or use mode="append" '
                "to extend it",
            )
        stored = (
            block_is_stored(json.dumps(attrs), meta)
            if meta is not None
            else any(k in attrs for k in _CF_ATTRS + _TIME_ATTRS)
        )
        if meta is None:
            length = max(plan.extents.get(name, 0), start + len(values))
            var = _Var(
                name,
                (name,),
                dtype,
                {**attrs, **plan.new_attrs.get(name, {})},
                None,
                (lo,),
                (lo + len(values),),
                np.zeros((0, 1), dtype=np.int64),
                np.zeros((0, 1), dtype=np.int64),
                values,
                stored,
            )
            meta = _new_array_meta(plan, var, (length,))
            plan.arrays[name] = meta
            plan.changed = sorted({*plan.changed, name})
            plan.created.add(name)
            plan.coords.add(name)
            if plan.docs is not None:
                _sizing_docs(plan, plan.docs, name)
        elif plan.mode == "append" and name == plan.append_dim:
            got = decode_coord(values, meta) if stored else values
            if not _cells_equal(
                (
                    np.asarray(got).astype("datetime64[ns]")
                    if np.asarray(got).dtype.kind == "M"
                    else got
                ),
                (
                    np.asarray(plan.append_labels).astype("datetime64[ns]")
                    if np.asarray(plan.append_labels).dtype.kind == "M"
                    else plan.append_labels
                ),
            ).all() or len(got) != len(plan.append_labels):
                raise ZarrError(
                    f"the {name!r} labels the write saw differ from those it planned on",
                    fix=_CHANGED_INPUT_FIX,
                )
        elif plan.mode == "append" and name in plan.coords and plan.docs is not None:
            labels = plan.store_labels.get(name)
            if labels is not None:
                _same_labels(name, values, stored, meta, labels, start)
                continue
        plan.patches.append(_Patch(name, start, cf_encode(values, meta, stored=stored)))
        lo_hi = plan.region.setdefault(name, [start, start + len(values)])
        lo_hi[0] = min(lo_hi[0], start)
        lo_hi[1] = max(lo_hi[1], start + len(values))


# --- phase 2: the commit ---------------------------------------------------------------

_SCHEMA = M._COMMIT_SCHEMA


def _empty_rows() -> pa.Table:
    return _SCHEMA.empty_table()


def _rows_table(recs: list[dict]) -> pa.Table:
    return pa.Table.from_pylist(
        [{c: r.get(c) for c in _SCHEMA.names} for r in recs], schema=_SCHEMA
    )


def _typed_rows(columns: dict, n: int) -> pa.Table:
    arrays = []
    for f in _SCHEMA:
        col = columns.get(f.name)
        if col is None:
            arrays.append(pa.nulls(n, f.type))
        else:
            col = col.combine_chunks() if isinstance(col, pa.ChunkedArray) else col
            arrays.append(col.cast(f.type))
    return pa.Table.from_arrays(arrays, schema=_SCHEMA)


def _const(value: str, n: int) -> pa.Array:
    return pa.array([value] * n, pa.string())


def _chunk_rows(chunks: pa.Table, w: str, tomb, delete) -> pa.Table:
    n = chunks.num_rows
    if not n:
        return _empty_rows()
    nulls = pa.nulls(n, pa.string())
    gone = pc.or_(tomb, delete)
    return _typed_rows(
        {
            "kind": _const("chunk", n),
            "array": chunks.column("array"),
            "key": chunks.column("key"),
            "shard_key": chunks.column("shard_key"),
            "file": pc.if_else(gone, nulls, chunks.column("file")),
            "offset": pc.if_else(
                gone, pa.nulls(n, pa.int64()), chunks.column("offset")
            ),
            "length": pc.if_else(
                tomb,
                pa.array(np.zeros(n, dtype=np.int64)),
                pc.if_else(delete, pa.nulls(n, pa.int64()), chunks.column("length")),
            ),
            "checksum": pc.if_else(gone, nulls, chunks.column("checksum")),
            "origin": _const("gbx", n),
            "write_id": _const(w, n),
            "op": pc.if_else(delete, _const("delete", n), _const("upsert", n)),
            "expected_write_id": chunks.column("expected_write_id"),
            "identity": chunks.column("identity"),
        },
        n,
    )


def _commit_data_rows(plan: _Plan, rows: pa.Table, written: set) -> pa.Table:
    """The data rows to commit, column by column (a commit can carry millions):

    - each chunk with the base write_id of its key; a chunk of fill is dropped, or deletes
      its row, or is a tombstone (under a live shard row, or over a base object it hides);
    - one check row per shard a chunk was read from;
    - in an overwrite, the deletes of every base row of the written variables that no
      chunk replaced; a row that hides a base object becomes a tombstone instead.
    """
    w = plan.write_id
    rtype = rows.column("rtype")
    parts = []
    chunks = rows.filter(pc.equal(rtype, "chunk")).combine_chunks()
    if chunks.num_rows:
        empty = pc.fill_null(chunks.column("empty"), False)
        live = pc.is_valid(chunks.column("expected_write_id"))
        held = pc.fill_null(chunks.column("shard_live"), False)
        # an unsharded chunk row that shadows a base object (a registered store's own file)
        # must not simply go: with no row left, the next sync would list that object as new
        # and bring its old values back. It becomes a tombstone that remembers the object.
        shadows = pc.is_valid(chunks.column("identity"))
        tomb = pc.and_(empty, pc.or_(held, shadows))
        delete = pc.and_(pc.and_(empty, pc.invert(tomb)), live)
        keep = pc.invert(pc.and_(pc.and_(empty, pc.invert(tomb)), pc.invert(live)))
        parts.append(
            _chunk_rows(chunks.filter(keep), w, tomb.filter(keep), delete.filter(keep))
        )
    guards = rows.filter(pc.equal(rtype, "guard"))
    if guards.num_rows:
        once = guards.group_by(["array", "key"]).aggregate(
            [("expected_write_id", "min")]
        )
        n = once.num_rows
        parts.append(
            _typed_rows(
                {
                    "kind": _const("shard", n),
                    "array": once.column("array"),
                    "key": once.column("key"),
                    "write_id": _const(w, n),
                    "op": _const("check", n),
                    "expected_write_id": once.column("expected_write_id_min"),
                },
                n,
            )
        )
    deletes = rows.filter(pc.equal(rtype, "delete"))
    if deletes.num_rows:
        deletes = deletes.filter(
            pc.is_in(
                deletes.column("array"),
                value_set=pa.array(sorted(written), pa.string()),
            )
        )
        # a row that hides a base object (a registered store's own file, or an overlay row
        # that remembers one) is not simply deleted: with no row left, the next sync would
        # list the object as new and bring it back. It becomes a tombstone that keeps the
        # object's identity. Any other row is deleted.
        hides = pc.is_valid(deletes.column("identity"))
        plain = deletes.filter(pc.invert(hides))
        hidden = deletes.filter(hides)
        n = plain.num_rows
        if n:
            parts.append(
                _typed_rows(
                    {
                        "kind": plain.column("kind"),
                        "array": plain.column("array"),
                        "key": plain.column("key"),
                        "shard_key": plain.column("shard_key"),
                        "write_id": _const(w, n),
                        "op": _const("delete", n),
                        "expected_write_id": plain.column("expected_write_id"),
                    },
                    n,
                )
            )
        n = hidden.num_rows
        if n:
            is_shard = pc.equal(hidden.column("kind"), "shard")
            parts.append(
                _typed_rows(
                    {
                        "kind": hidden.column("kind"),
                        "array": hidden.column("array"),
                        "key": hidden.column("key"),
                        "shard_key": pc.if_else(
                            is_shard, hidden.column("key"), hidden.column("shard_key")
                        ),
                        "length": pa.array(np.zeros(n, dtype=np.int64)),
                        "origin": _const("gbx", n),
                        "identity": hidden.column("identity"),
                        "write_id": _const(w, n),
                        "op": _const("upsert", n),
                        "expected_write_id": hidden.column("expected_write_id"),
                    },
                    n,
                )
            )
    parts = [p for p in parts if p.num_rows]
    return pa.concat_tables(parts) if parts else _empty_rows()


def _doc_commit_rows(plan: _Plan, ids: dict) -> pa.Table:
    """The group and array documents this write writes, with their expectations, and a
    check row on each document a new array was sized from."""
    w = plan.write_id
    recs = []
    for path in plan.groups:
        if plan.fmt == 3:
            key = "zarr.json"
            doc = {"zarr_format": 3, "node_type": "group", "attributes": {}}
            if path == "":
                doc["attributes"] = plan.group_attrs
        else:
            key, doc = ".zgroup", {"zarr_format": 2}
        recs.append(
            {
                "kind": "group",
                "array": path or None,
                "key": key,
                "origin": "gbx",
                "write_id": w,
                "op": "upsert",
                "expected_write_id": ids.get(("group", path or None, key)),
                "meta": json.dumps(doc, sort_keys=True),
            }
        )
    written = set()
    for name in plan.changed:
        for key, raw in doc_bytes(plan.arrays[name]).items():
            written.add(("array", name, key))
            recs.append(
                {
                    "kind": "array",
                    "array": name,
                    "key": key,
                    "origin": "gbx",
                    "write_id": w,
                    "op": "upsert",
                    "expected_write_id": ids.get(("array", name, key)),
                    "meta": raw.decode(),
                }
            )
    for kind, array, key in sorted(plan.sizing - written):
        recs.append(
            {
                "kind": kind,
                "array": array,
                "key": key,
                "write_id": w,
                "op": "check",
                "expected_write_id": ids.get((kind, array, key)),
            }
        )
    return _rows_table(recs) if recs else _empty_rows()


def _coordinate_rows(spark, plan: _Plan, snap, docs: _Docs | None, *, rebase=False):
    """The coordinate chunks this write rewrites, read-modified-written on the driver over
    ``snap`` (the base, or the latest version in a rebase), in a pack of their own.

    Every touched chunk is read at ``snap`` (they are small), so labels another writer
    added there are kept whatever this write's own view of the shape. At the base the
    cells the write patches are remembered; in a rebase a cell another writer changed
    since, to a value other than this write's, is a conflict.
    """
    if not plan.patches:
        return _empty_rows()
    from databricks.labs.gbx.zarr._access import FuseRangeReader
    from databricks.labs.gbx.zarr._engine import open_manifest_array, read_box
    from databricks.labs.gbx.zarr._store import ManifestStore

    w = plan.write_id
    recs = []
    writers: dict[str, PackWriter] = {}
    try:
        for patch in plan.patches:
            recs += _patch_rows(
                spark,
                plan,
                snap,
                docs,
                patch,
                writers,
                rebase,
                (FuseRangeReader, open_manifest_array, read_box, ManifestStore),
            )
        # one pack per coordinate, each a copy to the store: made side by side
        with ThreadPoolExecutor(max(1, min(16, len(writers)))) as pool:
            list(pool.map(PackWriter.close, writers.values()))
    except BaseException:
        for writer in writers.values():
            writer.abort()
        raise
    for r in recs:
        r["write_id"] = w
    return _rows_table(recs)


def _patch_rows(spark, plan, snap, docs, patch, writers, rebase, tools):
    FuseRangeReader, open_manifest_array, read_box, ManifestStore = tools
    meta = plan.arrays[patch.name]
    c = meta.chunks[0]
    end = patch.start + len(patch.values)
    chunks = list(range(patch.start // c, (end - 1) // c + 1))
    keys = [meta.key_encoding.chunk_key((k,)) for k in chunks]
    native = np.dtype(meta.dtype).newbyteorder("=")
    fill = 0 if meta.fill_value is None else meta.fill_value
    current = {k: np.full(meta.chunks, fill, dtype=native) for k in chunks}
    live: dict[str, str] = {}
    shadowed: dict[str, str | None] = (
        {}
    )  # key -> identity of the base object it shadows
    base_meta = None if docs is None else docs.arrays.get(patch.name)
    if snap is not None and base_meta is not None:
        kw = {"keys": keys}
        if base_meta.shard is not None:
            kw = {"shard_keys": sorted({unit_key(base_meta, (k,)) for k in chunks})}
        rows = M.read_rows(
            spark, snap, kinds=["shard", "chunk"], arrays=[patch.name], **kw
        ).to_pylist()
        live = {r["key"]: r["write_id"] for r in rows if r["kind"] == "chunk"}
        shadowed = {r["key"]: r["identity"] for r in rows if r["kind"] == "chunk"}
        store = ManifestStore(
            docs.metas,
            rows,
            FuseRangeReader(plan.root, base_root=plan.base_root),
            {patch.name: base_meta},
        )
        try:
            arr = open_manifest_array(store, patch.name)
            for k in chunks:
                top = min((k + 1) * c, base_meta.shape[0])
                if top > k * c:
                    current[k][: top - k * c] = read_box(arr, (slice(k * c, top),))
        finally:
            store.close()
    cells = np.concatenate([current[k] for k in chunks])[
        patch.start - chunks[0] * c : end - chunks[0] * c
    ]
    if not rebase:
        patch.base_values = cells.copy()
    else:
        theirs = ~_cells_equal(cells, patch.base_values)
        mine = ~_cells_equal(cells, patch.values)
        if (theirs & mine).any():
            key = keys[0]
            raise _conflict(
                [
                    {
                        "kind": "chunk",
                        "array": patch.name,
                        "key": key,
                        "expected_write_id": None,
                        "write_id": live.get(key),
                    }
                ],
                message=f"another write set the {patch.name!r} labels this write sets, "
                "to different values",
            )
    out = []
    for k, key in zip(chunks, keys):
        values = current[k]
        lo, hi = max(patch.start, k * c), min(end, (k + 1) * c)
        values[lo - k * c : hi - k * c] = patch.values[
            lo - patch.start : hi - patch.start
        ]
        data = encode_inner_chunk(meta, values)
        writer = writers.get(patch.name)
        if writer is None:
            writer = writers[patch.name] = PackWriter(
                os.path.join(plan.root, "data", patch.name, plan.write_id),
                reader_root=plan.root,
                access=plan.access,
            )
        offset, length = writer.add(data)
        out.append(
            {
                "kind": "chunk",
                "array": patch.name,
                "key": key,
                "shard_key": unit_key(meta, (k,)) if meta.shard is not None else None,
                "file": writer.path,
                "offset": offset,
                "length": length,
                "checksum": crc32c_hex(data),
                "origin": "gbx",
                "op": "upsert",
                "expected_write_id": live.get(key),
                "identity": shadowed.get(key),
            }
        )
    return out


def _is_metadata(plan: _Plan, kind, array) -> bool:
    return kind in ("array", "group") or (kind == "chunk" and array in plan.coords)


def _conflict(rows: list[dict], message=None) -> ZarrWriteConflict:
    keys = tuple(M._store_key(r["array"], r["key"]) for r in rows)
    return ZarrWriteConflict(
        message or "another write changed the same chunks",
        keys=keys,
        winner=rows[0].get("write_id") if rows else None,
        conflicts=tuple(rows),
        fix="re-read the region and retry, or write disjoint chunks",
    )


def _rebase(spark, plan: _Plan, latest) -> tuple[pa.Table, pa.Table]:
    """Doc and coordinate rows again, over ``latest``.

    - An array this write changes is rebuilt over the document that is live now
      (``merge_array``): the larger shape, and whatever another writer did to its
      attributes, are kept; a different layout, or an attribute both set differently, is a
      conflict. An array it creates takes the latest extents of its dimensions.
    - An append grows every array on its dimension, including ones created meanwhile.
    - Coordinate chunks are read-modified-written over the latest ones.
    - Every metadata expectation is the latest write_id.
    """
    docs = _docs_at(spark, latest)
    latest_ext = _extents_of(docs.arrays)
    if plan.planned is None:  # the first rebase: the arrays still are as planned
        plan.planned = dict(plan.arrays)
    base_arrays = plan.docs.arrays if plan.docs is not None else {}

    def merged(name: str, shape) -> ArrayMeta:
        theirs, mine = docs.arrays.get(name), plan.planned.get(name)
        if theirs is None:
            return with_shape(mine, shape)
        if mine is None:  # created by another write, not planned by this one
            return with_shape(theirs, shape)
        return merge_array(base_arrays.get(name), mine, theirs, shape)

    for name in list(plan.changed):
        cur, theirs = plan.arrays[name], docs.arrays.get(name)
        same_rank = theirs is not None and len(theirs.shape) == len(cur.shape)
        shape = tuple(
            max(
                n,
                theirs.shape[i] if same_rank else 0,  # another rank: a layout conflict
                latest_ext.get(d, 0) if name in plan.created else 0,
            )
            for i, (d, n) in enumerate(zip(cur.dims, cur.shape))
        )
        plan.arrays[name] = merged(name, shape)
    for patch in plan.patches:
        mine, theirs = plan.arrays[patch.name], docs.arrays.get(patch.name)
        if theirs is not None and theirs.shape[0] > mine.shape[0]:
            plan.arrays[patch.name] = with_shape(mine, theirs.shape)
    if plan.mode == "append" and plan.append_dim:
        d = plan.append_dim
        target = max(plan.extents.get(d, 0), latest_ext.get(d, 0))
        for name, theirs in docs.arrays.items():
            if d not in theirs.dims:
                continue
            cur = plan.arrays.get(name, theirs)
            shape = tuple(
                max(a, b, target if dim == d else 0)
                for dim, a, b in zip(theirs.dims, cur.shape, theirs.shape)
            )
            if name not in plan.arrays or shape != cur.shape or name in plan.changed:
                plan.arrays[name] = merged(name, shape)
            if shape != theirs.shape and name not in plan.changed:
                plan.changed.append(name)
    return (
        _doc_commit_rows(plan, docs.ids),
        _coordinate_rows(spark, plan, latest, docs, rebase=True),
    )


def _pause(seconds: float) -> None:
    """The jittered wait between commit attempts (tests replace it)."""
    time.sleep(seconds)


def _wait(attempt: int) -> float:
    """Seconds to wait after losing attempt number ``attempt`` (from 0): jittered, doubling
    each time, up to ``_MAX_WAIT_SECONDS``."""
    return random.uniform(0.2, 1.0) * min(2**attempt, _MAX_WAIT_SECONDS)


def _require_packs(plan: _Plan, rows: pa.Table) -> None:
    """The pack files the rows point at must still be there (see ``require_packs``)."""
    live = rows.filter(
        pc.and_(pc.equal(rows.column("op"), "upsert"), pc.is_valid(rows.column("file")))
    )
    require_packs(
        plan.root, live.column("file").to_pylist(), what="write", access=plan.access
    )


def _commit(spark, plan: _Plan, data_rows: pa.Table, stats: dict) -> int:
    """Phase 2: the CAS commit, rebasing metadata at most ``_ATTEMPTS`` times."""
    ids = plan.docs.ids if plan.docs is not None else {}
    docs_rows = _doc_commit_rows(plan, ids)
    coord_rows = _coordinate_rows(spark, plan, plan.base, plan.docs)
    meta = {
        "mode": plan.mode,
        "write_id": plan.write_id,
        "variables": sorted(stats.pop("variables", set())),
        "region": {d: list(v) for d, v in sorted(plan.region.items())},
        "user": _current_user(spark),
        **stats,
    }
    sharded = {n: m.shard is not None for n, m in plan.arrays.items()}
    if plan.mode == "create":
        rows = pa.concat_tables([docs_rows, coord_rows, data_rows])
        _require_packs(plan, rows)
        return M.commit(
            spark,
            plan.table,
            rows,
            write_id=plan.write_id,
            meta=meta,
            sharded=sharded,
            files=plan.files,
            fresh=plan.fresh,
        )
    base = plan.base
    for attempt in range(_ATTEMPTS):
        rows = pa.concat_tables([docs_rows, coord_rows, data_rows])
        latest = M.snapshot(spark, plan.table, files=plan.files)
        if latest.version != plan.base.version:
            stale = M.changed_since(spark, plan.table, base, rows).to_pylist()
            data_stale = [
                r for r in stale if not _is_metadata(plan, r["kind"], r["array"])
            ]
            if data_stale:
                raise _conflict(data_stale)
            docs_rows, coord_rows = _rebase(spark, plan, latest)
            sharded = {n: m.shard is not None for n, m in plan.arrays.items()}
            rows = pa.concat_tables([docs_rows, coord_rows, data_rows])
        _require_packs(plan, rows)
        try:
            return M.commit(
                spark,
                plan.table,
                rows,
                write_id=plan.write_id,
                meta=meta,
                sharded=sharded,
                files=plan.files,
            )
        except M.ConcurrentCommit:
            _pause(_wait(attempt))
            base = latest
        except ZarrWriteConflict as e:
            found = list(e.conflicts)
            data = [r for r in found if not _is_metadata(plan, r["kind"], r["array"])]
            if data:
                raise _conflict(data) from e
            if not found:
                raise
            _pause(_wait(attempt))
            base = latest
    raise ZarrWriteConflict(
        f"gave up after {_ATTEMPTS} attempts",
        fix="retry later or reduce concurrent writers to this array",
    )


def _touched_shards(data_rows: pa.Table) -> set:
    """``(array, shard_key)`` of every shard that has a chunk row in ``data_rows``."""
    chunks = data_rows.filter(pc.equal(data_rows.column("kind"), "chunk"))
    chunks = chunks.filter(pc.is_valid(chunks.column("shard_key")))
    return set(
        zip(
            chunks.column("array").to_pylist(),
            chunks.column("shard_key").to_pylist(),
        )
    )


def _absorb(plan: _Plan, rows: pa.Table) -> dict:
    """What the tasks reported beside the chunks, checked against the plan: the digest of the
    blocks they saw, the region they cover, and the coordinate blocks (applied to the plan
    as patches, and as the arrays a new store lacks). Returns the side info."""
    side = _side_info(rows)
    if plan.digest is not None and (side["count"], side["hash"]) != tuple(plan.digest):
        raise ZarrError(
            f"the write pass saw {side['count']} block(s), not the {plan.digest[0]} its "
            "plan was made from, or saw them at other positions",
            fix=_CHANGED_INPUT_FIX,
        )
    plan.region = {d: list(v) for d, v in side["region"].items()}
    for patch in plan.patches:  # an xarray input's coordinates
        lo_hi = plan.region.setdefault(patch.name, [patch.start, patch.start])
        lo_hi[0] = min(lo_hi[0], patch.start)
        lo_hi[1] = max(lo_hi[1], patch.start + len(patch.values))
    _apply_coordinates(plan, side["coords"])
    return side


def _write(spark, plan: _Plan, optimize: bool = False) -> int:
    """Files, then the commit; with ``optimize``, then the fold of the shards it touched."""
    rows = _write_files(spark, plan)
    if _BEFORE_COMMIT is not None:
        _BEFORE_COMMIT(plan.write_id)
    side = _absorb(plan, rows)
    written = set(side["variables"]) | set(plan.dataset_vars)
    gone = _untouched_deletes(spark, plan, rows, written)
    if gone.num_rows:
        rows = pa.concat_tables([rows, gone.cast(rows.schema)])
    data_rows = _commit_data_rows(plan, rows, written)
    chunk_rows = rows.filter(pc.equal(rows.column("rtype"), "chunk"))
    stats = {
        "chunks": chunk_rows.num_rows,
        "rmw": int(
            pc.sum(
                pc.fill_null(chunk_rows.column("rmw"), False).cast(pa.int64())
            ).as_py()
            or 0
        ),
        "variables": written | {p.name for p in plan.patches},
    }
    version = _commit(spark, plan, data_rows, stats)
    if optimize:
        _fold_touched(
            spark, plan.table, version, _touched_shards(data_rows), plan.access
        )
    return version


def _fold_touched(spark, table: str, version: int, shards: set, access=None) -> None:
    """``gbx_zarr_optimize`` for exactly the shards a write touched, right after its commit.

    The write is already committed and stays so; a fold that fails says that, and a write
    retried with the same ``write_id`` is recognised and not repeated."""
    from databricks.labs.gbx.zarr._maint import _optimize

    try:
        _optimize(spark, table, shards=shards, access=access)
    except ZarrError as e:
        raise ZarrError(
            f"the write committed (version {version}) but folding its shards failed: "
            f"{e.message}",
            fix=f"run gbx_zarr_optimize(spark, {table!r}); the write itself is done. {e.fix}",
        ) from e


# --- a plain store -----------------------------------------------------------------------


def _plain_coordinates(plan: _Plan, sink) -> None:
    """The coordinate chunks of a plain write: each patch's labels laid into the chunks they
    fall in (over what the store holds there, for an append), encoded and put in the sink.
    """
    from databricks.labs.gbx.zarr._write_plain import open_plain_array

    for patch in plan.patches:
        meta = plan.arrays[patch.name]
        c = meta.chunks[0]
        end = patch.start + len(patch.values)
        chunks = list(range(patch.start // c, (end - 1) // c + 1))
        native = np.dtype(meta.dtype).newbyteorder("=")
        fill = 0 if meta.fill_value is None else meta.fill_value
        base = plan.docs.arrays.get(patch.name) if plan.docs else None
        arr = open_plain_array(plan.root, base) if base is not None else None
        for k in chunks:
            values = np.full(meta.chunks, fill, dtype=native)
            if arr is not None:
                top = min((k + 1) * c, base.shape[0])
                if top > k * c:
                    values[: top - k * c] = np.asarray(arr[k * c : top])
            lo, hi = max(patch.start, k * c), min(end, (k + 1) * c)
            values[lo - k * c : hi - k * c] = patch.values[
                lo - patch.start : hi - patch.start
            ]
            sink.add(
                meta,
                (k,),
                meta.key_encoding.chunk_key((k,)),
                encode_inner_chunk(meta, values),
                False,
            )
    sink.flush()


def _plain_documents(plan: _Plan) -> dict[str, bytes]:
    """Every metadata document of the plain store after this write: the ones it had (an
    append), the groups and arrays this write creates, and the arrays it grows."""
    docs = dict(plan.docs.metas) if plan.docs else {}
    for path in plan.groups:
        if plan.fmt == 3:
            key = "zarr.json"
            doc = {"zarr_format": 3, "node_type": "group", "attributes": {}}
            if path == "":
                doc["attributes"] = plan.group_attrs
        else:
            key, doc = ".zgroup", {"zarr_format": 2}
        docs[M._store_key(path or None, key)] = json.dumps(doc, sort_keys=True).encode()
    for name in plan.changed:
        for key, raw in doc_bytes(plan.arrays[name]).items():
            docs[M._store_key(name, key)] = raw
    return docs


def _plain_geozarr(plan: _Plan, docs: dict[str, bytes], root: str, geozarr) -> dict:
    """The GeoZarr attributes of each gridded array of the plain store ``docs`` describe. The
    spatial coordinate values are this write's patches where they cover the whole array;
    otherwise the store's own values (read before its documents are replaced) with this
    write's patches laid over them, so an append along a spatial dimension gets the attributes
    of the grid it makes (the write itself keeps a regular axis on its step)."""
    from databricks.labs.gbx.zarr import _read
    from databricks.labs.gbx.zarr._geozarr import coordinate_paths, geo_for, require_all

    paths = coordinate_paths(docs)
    whole = {
        p.name: p.values
        for p in plan.patches
        if p.name in paths
        and p.start == 0
        and len(p.values) == plan.arrays[p.name].shape[0]
    }
    old = plan.docs.arrays if plan.docs else {}
    rest = [p for p in paths if p not in whole and p in old]
    coords = dict(whole)
    if rest:
        source = _read._open_source(None, root, "path", None, None)
        for name, held in _read._read_coordinates(source, rest).items():
            values = np.full(plan.arrays[name].shape[0], np.nan)
            values[: len(held)] = held[: len(values)]
            for p in plan.patches:
                if p.name == name:
                    values[p.start : p.start + len(p.values)] = p.values
            coords[name] = values
    geo, skipped = geo_for(docs, coords)
    require_all(geozarr, skipped)
    return geo


_PLAIN_MODES = ("create", "append")


def _plain_arguments(
    target,
    mode,
    *,
    root,
    chunks,
    shards,
    codecs,
    file_mode,
    retain,
    write_id,
    access,
    optimize,
) -> None:
    """Refuse what a plain store has no use for, each with a Fix."""
    if mode not in _PLAIN_MODES:
        raise ValueError(
            f"transactional=False writes mode 'create' or 'append', got {mode!r}. Fix: "
            "use one of those, or write a manifest table (transactional=True) to update "
            "or overwrite."
        )
    if not isinstance(target, str) or not (
        "/" in target or target.startswith(("dbfs:", "file:"))
    ):
        raise ValueError(
            f"transactional=False writes to a path, and {target!r} looks like a table "
            "name. Fix: pass the store's path, such as '/Volumes/<catalog>/<schema>/"
            "<volume>/<name>.zarr', or drop transactional=False to write a manifest table."
        )
    given = [
        n
        for n, v, default in (
            ("root", root, None),
            ("file_mode", file_mode, None),
            ("retain", retain, "7 days"),
            ("write_id", write_id, None),
            ("optimize", optimize, False),
        )
        if v != default
    ]
    if given:
        raise ValueError(
            f"{', '.join(given)} belong to manifest stores and mean nothing to a plain "
            "store. Fix: drop them, or drop transactional=False."
        )
    if access == "direct":
        raise ValueError(
            "a plain store is written through the mount; access='direct' is for manifest "
            "stores. Fix: drop access, or pass 'auto' or 'fuse'."
        )
    if mode != "create":
        later = [
            n
            for n, v, default in (
                ("chunks", chunks, "balanced"),
                ("shards", shards, None),
                ("codecs", codecs, None),
            )
            if v != default
        ]
        if later:
            raise ValueError(
                f"{', '.join(later)} apply to mode='create' only. Fix: drop them, or "
                "create a new store."
            )


def _plain_write(
    data,
    target,
    *,
    mode,
    variables,
    append_dim,
    dim_cols,
    coords,
    complete=False,
    attrs=None,
    chunks=None,
    shards=None,
    codecs=None,
    geozarr=None,
    spark=None,
) -> dict:
    """``gbx_zarr_write(transactional=False)``: the planning and the task write path of a
    manifest write, with no manifest. The tasks put the store's objects in place; the
    driver puts the coordinate chunks, then, last, every metadata document."""
    from databricks.labs.gbx.zarr._register import _local_root
    from databricks.labs.gbx.zarr._write_plain import (
        PlainSink,
        check_absent,
        check_no_leftovers,
        discard,
        read_plain_docs,
        write_documents,
    )

    if not (_is_xarray(data) or _is_frame(data)):
        raise ValueError(
            f"data must be an xarray.Dataset or a blocks DataFrame, got "
            f"{type(data).__name__}. Fix: pass gbx_zarr_read(output='blocks') output or "
            "an xarray.Dataset."
        )
    spark = _session(data, spark)
    tiles = _tile_input(data, dim_cols)
    cells = _cells_args(tiles, mode, coords, chunks, shards, codecs, complete)
    root = _local_root(target)
    write_id = uuid.uuid4().hex
    existed = os.path.isdir(root)
    if mode == "create":
        check_absent(root)
        inp = _create_input(spark, data, tiles, variables, cells)
        _apply_attrs(inp, attrs)
        plan = _plan_create(root, write_id, root, inp, chunks, shards, codecs)
        plan.new_attrs = dict(attrs or {})
        plan.plain = True
        check_no_leftovers(root, plan.arrays)
    else:
        plan = _plan_existing(
            spark,
            root,
            write_id,
            "append",
            None,
            data,
            variables,
            append_dim,
            None,
            tiles,
            plain=read_plain_docs(root),
            cells=cells,
        )
        if geozarr is True and plan.fmt == 2:
            raise ValueError(
                f"geozarr=True but the store at {root} is Zarr v2, and GeoZarr needs Zarr v3. "
                "Fix: leave geozarr unset to append to the v2 store as it is."
            )
    try:
        rows = _write_files(spark, plan)
        if _BEFORE_COMMIT is not None:
            _BEFORE_COMMIT(plan.write_id)
        _absorb(plan, rows)
        chunk_rows = rows.filter(pc.equal(rows.column("rtype"), "chunk"))
        sink = PlainSink(root, merge=mode == "append")
        _plain_coordinates(plan, sink)
        docs = _plain_documents(plan)
        geo = {} if geozarr is False else _plain_geozarr(plan, docs, root, geozarr)
        write_documents(root, docs, write_id, geo)  # last: now it is a store
    except BaseException:
        if mode == "create":
            discard(root, _written_arrays(plan), remove_root=not existed)
        raise
    return {
        "path": root,
        "mode": mode,
        "arrays": sorted(plan.arrays),
        "chunks": int(chunk_rows.num_rows - _count_nulls(chunk_rows) + sink.chunks),
        "bytes": int(
            (pc.sum(pc.fill_null(chunk_rows.column("length"), 0)).as_py() or 0)
            + sink.bytes
        ),
    }


def _count_nulls(chunk_rows: pa.Table) -> int:
    """Chunk rows of fill that a plain write left out (they hold no bytes)."""
    return int(
        pc.sum(
            pc.equal(pc.fill_null(chunk_rows.column("length"), 0), 0).cast(pa.int64())
        ).as_py()
        or 0
    )


# --- the public function ---------------------------------------------------------------


def _write_access(spark, plan: _Plan, access: str):
    """How this write's tasks reach the store's files (``resolve_access``, on the driver):
    the credentials cover the Volume of ``plan.root`` and a registered store's base."""
    return resolve_access(
        spark,
        plan.root,
        access=access,
        operation="WRITE_VOLUME",
        also=[plan.base_root] if plan.base_root else [],
    )


def _session(data, spark):
    if spark is not None:
        return spark
    if _is_frame(data):
        return data.sparkSession
    from pyspark.sql import SparkSession

    active = SparkSession.getActiveSession()
    if active is None:
        raise ValueError(
            "an xarray.Dataset is written through a Spark session. Fix: pass spark=spark."
        )
    return active


def _check_new_root(root: str, owner: str) -> None:
    """``create`` makes a new data root: an existing root is refused unless it
    is empty or holds this table's own marker (a create of this table that stopped
    before its commit)."""
    from databricks.labs.gbx.core._retry import _retry_transient
    from databricks.labs.gbx.zarr._register import (
        OWNER_LEDGER,
        OWNER_MARKER,
        _check_owner,
    )

    if not os.path.exists(root):
        return
    if not os.path.isdir(root):
        raise ZarrOwnershipError(
            f"{root} exists and is not a directory",
            fix="choose a new root for the store",
        )
    marker = os.path.join(root, OWNER_MARKER)
    if os.path.exists(marker):
        _check_owner(marker, owner, "managed")  # another table's: refused
        return
    # the ownership ledger is not content: a claim that was given back leaves its table
    entries = _retry_transient(
        lambda: sorted(n for n in os.listdir(root) if n != OWNER_LEDGER)
    )
    if entries:
        shown = ", ".join(entries[:3]) + (" ..." if len(entries) > 3 else "")
        raise ZarrOwnershipError(
            f"{root} already exists and is not empty ({shown}); create makes a new store "
            "and never writes into an existing directory",
            fix="choose a new or empty root, or register an existing Zarr store there "
            "with gbx_zarr_register",
        )


def _written_arrays(plan: _Plan) -> set:
    """Every array a write may have put packs of: its arrays (data and coordinates, nested
    names such as ``grp/sub/x`` included) and the coordinates it patches."""
    return (
        set(plan.arrays)
        | set(plan.task_arrays)
        | set(plan.coords)
        | {p.name for p in plan.patches}
    )


def _remove_write_files(root: str, write_id: str, arrays) -> None:
    """Remove the pack files a failed create wrote, ``<root>/data/<array>/<write_id>`` for
    each of ``arrays`` (the write's own, nested names included), and the parent directories
    that leaves empty up to ``data``, so the root is empty again and the same create can run
    again there. Only this write's directories are touched; nothing references them, since
    the create committed nothing. Cleanup: a failure is logged."""
    import shutil

    data = os.path.normpath(os.path.join(root, "data"))
    for name in sorted(set(arrays)):
        target = os.path.normpath(os.path.join(data, name, write_id))
        if not target.startswith(data + os.sep):
            continue  # a name that does not stay under data/ is not a pack directory
        try:
            shutil.rmtree(target)
        except FileNotFoundError:
            continue
        except OSError:
            _LOG.warning("could not remove %s", target, exc_info=True)
            continue
        parent = os.path.dirname(target)
        while parent != data and parent.startswith(data + os.sep):
            try:
                os.rmdir(parent)  # only when now empty
            except OSError:
                break
            parent = os.path.dirname(parent)
    try:
        os.rmdir(data)
    except OSError:
        pass


def _adoptable(spark, table: str, root: str, owner: str) -> bool:
    """Whether an existing ``table`` is this create's own, left empty by a crash: a
    managed manifest of this root, with no commit, whose root marker names it."""
    from databricks.labs.gbx.zarr._register import check_owner_marker

    try:
        props = M.read_props(spark, table)
    except ZarrError:
        return False
    if props.kind != "managed" or os.path.normpath(props.root) != os.path.normpath(
        root
    ):
        return False
    committed = spark.sql(
        f"SELECT 1 FROM {M._q(table)} WHERE kind = 'commit' LIMIT 1"
    ).first()
    if committed is not None:
        return False
    try:
        check_owner_marker(root, owner, "managed")
    except ZarrError:
        return False
    return True


def gbx_zarr_write(
    data,
    target: str,
    *,
    mode: str = "create",
    root: str | None = None,
    variables=None,
    append_dim=None,
    dim_cols=None,
    coords=None,
    complete: bool = False,
    attrs=None,
    chunks="balanced",
    shards=None,
    codecs=None,
    file_mode: str | None = None,
    retain: str = "7 days",
    write_id: str | None = None,
    access: str = "auto",
    optimize: bool = False,
    transactional: bool = True,
    geozarr: bool | None = None,
    spark=None,
) -> int | dict:
    """Write ``data`` to the Zarr store whose manifest table is ``target``; returns the
    store version (the Delta version) the write committed. With ``transactional=False``
    ``target`` is a path, the store is a plain Zarr store and the return is a summary
    (below).

    ``data`` is a blocks DataFrame (``BLOCKS_SCHEMA``, as ``gbx_zarr_read`` returns it), a
    DataFrame with one GeoBrix tile column (below), or an ``xarray.Dataset``
    (driver-sized). Blocks with ``decode=True`` values are CF-encoded
    with the array's attributes (times to its units, packed values to their integer type,
    NaN to the fill value); blocks that still carry the array's packing attributes
    (``decode=False``) are written as the stored values they are.

    ``mode``:

    - ``"create"``: a new managed store, table ``target`` and data root ``root``. The root
      must not exist, or be empty; it gets an ownership ledger (the Delta table
      ``_gbx_owner``, which decides which table owns the root, one winner even when
      several claim it at once) and an owner marker naming the table. ``chunks``
      (``"maps"``, ``"series"``, ``"balanced"``, ``"web"`` (since 0.6.2: 256 x 256 cells, one step per
      chunk, one web map tile) or a dict of dimension to size), ``shards``
      (``None`` computes them, a dict sets some, ``False`` means none) and ``codecs`` (the
      inner chunk's codec chain, as Zarr v3 codec documents or zarr codec objects; default
      ``bytes`` + ``zstd`` level 3 + ``crc32c``) lay out each array; coordinates are one
      unsharded chunk. ``file_mode`` is ``None`` or ``"fuse"`` (the default: the manifest keeps
      path strings, so the store reads on every compute), ``"auto"`` (``"external"`` on a
      runtime with the File type preview, Serverless included, ``"fuse"`` elsewhere) or
      ``"external"`` (FILE EXTERNAL values, governed with the table; needs the preview,
      ``ZarrUnsupported`` otherwise). ``"managed"`` is not available in this release: Delta
      VACUUM does not reclaim a managed file's bytes. ``retain`` is the store's. Later
      writes follow the store's recorded ``file_mode``: pass none, or that one.
    - ``"append"``: extend along ``append_dim`` (default: the first dimension labelled by
      CF times). The input must carry that dimension's labels, all after the store's last;
      on a regular axis they land at their step (so appends may arrive out of order), else
      at the current length.
    - ``"update"``: write into the existing extent. Inner chunks the input covers whole are
      encoded without reading; partly covered ones are read at the base version, patched
      and re-encoded. Blocks are placed by their ``start``/``stop``; an ``xarray.Dataset``
      by its coordinate labels, which may also be steps an out-of-order append left
      unlabelled.
    - ``"overwrite"``: replace the named variables: chunks the input does not cover read as
      the fill value. Older versions stay readable until vacuumed.

    A variable the store lacks is created on the store's dimensions with the default
    layout and codecs; from blocks in an update or overwrite, name it in ``variables``.
    A registered store takes writes only when registered with ``writable=True``; they go
    to its overlay root, in the base arrays' own key encoding, and the base is never
    touched.

    **Tiles.** A DataFrame with a tile column (found by its schema; other columns may
    stay) writes each tile's pixels into the array of its variable, in any mode. A tile cut
    from Zarr by ``gbx_zarr_read(output="tiles")`` still carries its provenance
    (``zarr_array``, ``sliceDims``, ``window``): it goes to the array it came from, whose
    grid (geotransform and CRS, ``crs_equal``) must be the plane it was cut from, else
    ``ZarrGridMismatch``; its other positions are its ``sliceDims``. Most pixel-producing
    ``rst_*`` functions return a fresh tile without provenance; so does a stack of
    GeoTIFFs. Such a tile needs ``dim_cols`` (``{dimension: column}``, a number or time
    column) for every non-spatial dimension, and ``variables="<name>"`` for its variable
    (a new store defaults to ``"data"``). ``dim_cols`` also overrides ``sliceDims``. Tiles
    are placed by their decoded geotransform against the array's grid (so a clip or a
    change of NoData keeps its place); a null tile is skipped.

    - ``create`` derives the grid from the tiles: their CRS, cell size and the extent of
      all of them. A tile with another CRS, another cell size or an origin more than 1e-6
      of a cell off the cell edges raises ``ZarrGridMismatch``. Each ``dim_cols`` column
      gives the sorted labels of its dimension. The latitude/longitude (or ``y``/``x``)
      labels come from the grid; a CRS other than EPSG:4326 is carried by a
      ``spatial_ref`` grid-mapping variable, so ``gbx_zarr_read(output="tiles")`` reads
      the CRS back.
    - ``append`` takes the new labels of the ``append_dim`` (default: the ``dim_cols``
      dimension labelled by CF times) from its column; the other ``dim_cols`` values must
      be labels the store has.
    - ``update`` and ``overwrite`` look the ``dim_cols`` values up in the store's
      coordinates.

    ``attrs`` (since 0.6.2) gives the CF attributes of arrays a ``create`` makes:
    ``{array: {attribute: value}}``, where an array is a ``dim_cols`` dimension's coordinate
    or a variable. A forecast from tiles needs it, as a column cannot say what its values
    mean: ``{"init_time": {"standard_name": "forecast_reference_time"}, "lead_time":
    {"units": "hours", "standard_name": "forecast_period"}}`` makes the run and the lead
    (integer hours) the axes of ``valid_time``. An append's ``dim_cols`` value for a CF
    duration is a number in the coordinate's units, as the create stored it. The write keeps
    setting what it owns: ``_FillValue``, ``missing_value``, ``scale_factor``,
    ``add_offset``, ``grid_mapping`` and ``dtype``, and the ``units`` and ``calendar`` of a
    time or a duration, are refused in ``attrs``, as are attributes named ``gbx:`` (GeoBrix's
    own), an array the create does not make and any other ``mode`` (the store keeps the
    attributes of its arrays). Values must be JSON values.

    Values keep the tile's type in a new store. In an existing array they are cast to the
    array's type (floats to integers round half to even) and the tile's NoData becomes the
    array's ``_FillValue``. Tiles with a pending clip or warp are decoded to know their
    grid. A tile that does not fit is refused on the driver, before any file is written.

    ``write_id`` (32 lowercase hex characters; default a new ``uuid4().hex``) makes a write
    idempotent: writing again with a ``write_id`` that committed returns its version and
    writes nothing.

    One MERGE commits a write, so it is visible whole or not at all. A concurrent write
    that changed the same chunks since this one read them (or a shard a chunk was read
    from, or a coordinate label to another value) raises ``ZarrWriteConflict``, and nothing
    of this write is visible. One that changed only metadata is rebased and the commit
    retried, at most twenty times (every lost round means another writer landed, so the last
    of N simultaneous appenders needs about N attempts; sixteen simultaneous appenders to one
    array were measured to all land, and more than the bound allows can exhaust it). Examples
    are another append's shape, a shared coordinate chunk, or an array created meanwhile.

    A blocks DataFrame is read once for ``update`` and ``overwrite``. ``create`` and
    ``append`` first read its block positions (never the ``data`` column; an append also
    reads its dimension's coordinate blocks), then write; an input that changes in between
    is refused, so give them a deterministic input (a table is best). Errors raised while
    Spark runs the write arrive as ``pyspark.errors.PythonException`` with the GeoBrix
    error name and its ``Fix:`` line in the message; a failed write commits nothing.
    ``access`` is how the tasks reach the store's files: ``"fuse"`` through the Volume mount,
    ``"direct"`` straight against the Volume's cloud storage with temporary credentials Unity
    Catalog vends to the driver for this call (each pack is one ``obstore.put``; raises
    ``ZarrAccessUnavailable`` where the credentials cannot be had), ``"auto"`` direct where
    they can be had and the mount elsewhere (Serverless), without an error. ``optimize=True`` runs ``gbx_zarr_optimize`` on
    exactly the shards the write touched, right after its commit (a few small writes into a
    big shard cost one fold of that shard); the version returned is the write's own, and the
    fold, if it commits, is the next one. Content is the same either way.

    **Plain stores** (``transactional=False``, opt-in). ``target`` is a path (a Volume path,
    or any mounted path), not a manifest table, and the write makes a plain Zarr store
    (Zarr v3) that any Zarr reader opens: no manifest table, no ownership ledger or marker,
    no Delta commit, no versions, no retention, overlay or tombstones. ``mode`` is
    ``"create"`` or ``"append"``; ``data``, ``variables``, ``append_dim``, ``dim_cols``,
    ``chunks``, ``shards`` and ``codecs`` mean what they do above, with the same checks. The
    tasks write the store's objects where the blocks are made (a chunk file per chunk, a
    shard file per shard), with no shuffle when the blocks start and stop on the shard grid;
    other blocks go through the same shuffle as a manifest write. ``create`` refuses a path
    that already holds a store (a ``zarr.json``, ``.zgroup`` or ``.zarray``). ``append``
    needs a plain store there and extends it along ``append_dim``; a chunk or shard the
    append shares with the cells already there keeps those cells. It refuses variables on
    other dimensions, and values that would be cut to fit the stored type. Every metadata
    document is written after every data object, the root group's last, so a write that
    stops part way leaves objects but no store (a failed ``create`` removes them; a
    failed ``append`` can leave objects past the store's extent that no document names, and
    the store reads as it did). Nothing here guards against a second writer: use one writer
    at a time, or write a manifest store. ``file_mode``, ``retain``, ``write_id``,
    ``optimize``, ``root`` and ``access="direct"`` are refused with ``ValueError``, as are
    the modes ``"update"`` and ``"overwrite"`` and a table name as ``target``. Returns
    ``{"path", "mode", "arrays", "chunks", "bytes"}``: the store's local path, the mode, the
    arrays it holds, and the chunks and bytes this call wrote.

    **GeoZarr (since 0.6.2).** A plain write puts GeoZarr 1.0 ``proj:`` and ``spatial:``
    attributes on each gridded array (two spatial dimensions on a regular grid): the CRS (a
    ``proj:code`` where an authority code names it exactly, always ``proj:wkt2``), the affine
    transform, the shape and the bounding box, so GDAL 3.13, QGIS and the GeoZarr web clients
    read the grid without GeoBrix. An ``append`` writes them too, so it adds them to a store
    made before 0.6.2. ``geozarr=None`` (the default) writes them where they apply and logs an
    array that gets none (an irregular grid) at INFO; ``True`` raises ``ValueError`` where
    they cannot apply; ``False`` writes none. ``geozarr=True`` with ``transactional=True`` is
    refused: a manifest store's own documents stay as written, and ``gbx_zarr_export`` adds
    the attributes to a copy.

    Direct access sends short-lived (at most one hour), Volume-scoped credentials to the
    executors. Under memory pressure Spark may write task data, those credentials included,
    to the local disk of the executors and of the driver: turn on local-disk encryption on
    clusters that use direct access. ``access="auto"`` is direct access on dedicated
    compute, where Unity Catalog can issue the credentials, so this applies to the default
    too; ``access="fuse"`` sends no credentials.

    A pack upload that is refused or fails part way can leave an incomplete multipart upload
    in the bucket. GeoBrix does not clean it up: add a bucket lifecycle rule that aborts
    incomplete multipart uploads (``AbortIncompleteMultipartUpload``) to the bucket of the
    Volume.
    """
    from databricks.labs.gbx.zarr._geozarr import check_geozarr_arg
    from databricks.labs.gbx.zarr._register import (
        _discard,
        _local_root,
        _table_exists,
        claim_root,
        qualified_table_name,
        release_root,
    )

    check_geozarr_arg(geozarr)
    _check_attrs(attrs, mode)
    if transactional and geozarr is True:
        raise ValueError(
            "geozarr=True applies to plain writes (transactional=False). Fix: drop "
            "geozarr; a managed store's own documents stay as written, and "
            "gbx_zarr_export(method='copy') adds the attributes to a copy."
        )
    if not transactional:
        _plain_arguments(
            target,
            mode,
            root=root,
            chunks=chunks,
            shards=shards,
            codecs=codecs,
            file_mode=file_mode,
            retain=retain,
            write_id=write_id,
            access=access,
            optimize=optimize,
        )
        if mode == "create":
            _codec_chain(codecs)
        return _plain_write(
            data,
            target,
            mode=mode,
            variables=variables,
            append_dim=append_dim,
            dim_cols=dim_cols,
            coords=coords,
            complete=complete,
            attrs=attrs,
            chunks=chunks,
            shards=shards,
            codecs=codecs,
            geozarr=geozarr,
            spark=spark,
        )
    if mode not in _MODES:
        raise ValueError(f"mode must be one of {_MODES}, got {mode!r}. Fix: pass one.")
    if access not in _ACCESS:
        raise ValueError(
            f"access must be one of {_ACCESS}, got {access!r}. "
            "Fix: pass 'auto', 'fuse' or 'direct'."
        )
    if mode == "create":
        if not root:
            raise ValueError(
                "mode='create' needs root, the directory the store's files go to. Fix: "
                "pass root='/Volumes/<catalog>/<schema>/<volume>/<dir>'."
            )
        M.retain_seconds(retain)
        _codec_chain(codecs)
    else:
        given = [
            n
            for n, v, default in (
                ("root", root, None),
                ("chunks", chunks, "balanced"),
                ("shards", shards, None),
                ("codecs", codecs, None),
                ("retain", retain, "7 days"),
            )
            if v != default
        ]
        if given:
            raise ValueError(
                f"{', '.join(given)} apply to mode='create' only. Fix: drop them, or "
                "create a new store."
            )
    M._q(target)
    write_id = write_id or uuid.uuid4().hex
    M._check_write_id(write_id)
    if not (_is_xarray(data) or _is_frame(data)):
        raise ValueError(
            f"data must be an xarray.Dataset or a blocks DataFrame, got "
            f"{type(data).__name__}. Fix: pass gbx_zarr_read(output='blocks') output or "
            "an xarray.Dataset."
        )
    spark = _session(data, spark)
    tiles = _tile_input(data, dim_cols)
    cells = _cells_args(tiles, mode, coords, chunks, shards, codecs, complete)

    exists = _table_exists(spark, target)
    if exists:
        landed = M.find_commit_version(spark, target, write_id)
        if landed is not None:
            return landed
    owner = qualified_table_name(spark, target)
    if mode != "create":
        if not exists:
            raise ZarrError(
                f"{target} does not exist",
                fix="create the store with mode='create' (or register an existing one)",
            )
        props = M.read_props(spark, target, need_file=True)
        if file_mode is not None and file_mode != props.file_mode:
            raise ValueError(
                f"file_mode applies to mode='create' only: {target} keeps its files in "
                f"file_mode {props.file_mode!r}, and {file_mode!r} was given. Fix: drop "
                "file_mode, or pass the store's own."
            )
        plan = _plan_existing(
            spark,
            target,
            write_id,
            mode,
            props,
            data,
            variables,
            append_dim,
            owner,
            tiles,
            cells=cells,
        )
        plan.access = _write_access(spark, plan, access)
        return _write(spark, plan, optimize)

    data_root = _local_root(root)
    adopt = exists and _adoptable(spark, target, data_root, owner)
    if exists and not adopt:
        raise ZarrOwnershipError(
            f"{target} already exists",
            fix="choose a new table name, or write to it with mode='append', 'update' "
            "or 'overwrite'",
        )
    _check_new_root(data_root, owner)
    # the data root is the filespace of a managed store
    fm = resolve_file_mode(
        spark, "fuse" if file_mode is None else file_mode, has_filespace=True
    )
    require_geobrix_files(target, fm, "write", new=True)  # before a marker is claimed
    inp = _create_input(spark, data, tiles, variables, cells)
    _apply_attrs(inp, attrs)
    plan = _plan_create(target, write_id, data_root, inp, chunks, shards, codecs)
    plan.new_attrs = dict(attrs or {})
    plan.access = _write_access(spark, plan, access)  # before anything is claimed
    new_props = M.StoreProps(
        kind="managed",
        root=data_root,
        overlay_root=None,
        writable=True,
        file_mode=fm,
        retain=retain,
    )
    # an adopted table keeps the mode it was made with
    plan.files = FileLayout.of(
        M.read_props(spark, target, need_file=True) if adopt else new_props
    )
    claimed = made = False
    try:
        claimed = claim_root(spark, data_root, owner, "managed")
        if not adopt:
            M.create_manifest(spark, target, new_props)
            made = plan.fresh = True
        return _write(spark, plan, optimize)
    except BaseException:
        # Only a table this call made, and then dropped, gives its marker back: a table
        # that may hold a commit, or one another call made, relies on it. A CREATE that
        # failed and left no table (another call's, say, would be there) made none, so
        # the marker it claimed goes back at once.
        gone = (
            _discard(spark, target, write_id)
            if made
            else not adopt and not _table_exists(spark, target)
        )
        if claimed and gone:
            _remove_write_files(data_root, write_id, _written_arrays(plan))
            release_root(spark, data_root, owner, "managed")
        raise
