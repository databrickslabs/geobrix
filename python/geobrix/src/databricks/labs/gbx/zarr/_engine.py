"""Engines: how the Zarr readers open arrays and read boxes of values from them.

Two kinds of array, two openers, one reader:

- ``open_manifest_array`` opens an array of a ``ManifestStore``: by default through the
  native engine (``_native.py``), which batches the byte ranges of a box and decodes the
  chunks on a thread pool; or as a read-only ``zarr.Array`` read by zarr-python.
- ``open_plain_array`` opens an array of an ordinary store on a local or FUSE path
  (a Unity Catalog Volume) through tensorstore, or through zarr-python.
- ``read_box`` reads a box of either kind as a ``numpy`` array, and ``read_points`` the
  values at a set of cells (the sampler's read: it decodes only the chunks that hold a cell,
  where a box read would decode every chunk of the box).

The zarrs codec pipeline is a Rust decoder for zarr-python. zarr picks the pipeline when
an array is opened, and ``codec_pipeline.path`` is a setting of the whole process, so the
engines select zarrs only inside a short ``zarr.config.set`` scope around the open, under
a reader-writer gate, and never leave it set. Every open GeoBrix makes holds the gate (a
zarrs scope exclusively, a plain open shared, so plain opens still overlap), so none of
them can run inside a scope. Code outside GeoBrix that opens a zarr array on
another thread is not under the gate: for the duration of a zarrs open (the metadata
read, not the data reads) it would get zarrs too. That is inherent to ``config.set``,
which changes the setting for the whole process. zarrs-python
reads only the stores it knows (local files, object stores, HTTP) and has no way to take a
``ManifestStore``; zarr then quietly uses its own pipeline. So asking for
``pipeline="zarrs"`` on a manifest array is an error rather than a silent no-op, and the
zarrs pipeline only ever decodes plain stores on a local path, which is where
``engine="zarr"`` uses it. (A benchmark found zarr-python over a ``ManifestStore``
many times slower than tensorstore on the same shards, because it opens a file per
chunk; the native engine is the answer.)

``tensorstore`` and ``zarr`` are imported only when they are used, so importing this module stays
light: a task that only reads the coordinates of a plain store through tensorstore never loads
zarr-python (since 0.6.2: 1.5 s of a fresh Serverless task, 2.3 to 3 s the first time).
"""

from __future__ import annotations

import os
import sys
import threading
from contextlib import contextmanager
from typing import TYPE_CHECKING

import numpy as np

from databricks.labs.gbx.zarr.errors import ZarrError, ZarrUnsupported

# zarr-python is imported where an array is opened, not here (see the module docstring)
if TYPE_CHECKING:
    import zarr

__all__ = ["open_manifest_array", "open_plain_array", "read_box", "read_points"]

_ZARRS_PIPELINE = "zarrs.ZarrsCodecPipeline"
_PIPELINE_KEY = "codec_pipeline.path"
_MANIFEST_PIPELINES = ("auto", "native", "zarrs", "default")
_PLAIN_ENGINES = ("auto", "tensorstore", "zarr")
_PLAIN_PIPELINES = ("auto", "zarrs", "default")
# tensorstore: concurrent file reads. A FUSE read costs 40-50 ms of latency, so many
# in flight pay off (the spike's setting).
_TENSORSTORE_FILE_IO = 64
# zarrs decodes on a Rust thread pool (rayon) that has as many threads as the machine has
# cores, built when the first zarrs array opens. Reading a box of a sharded store over a
# Volume is latency-bound (a FUSE read costs 40-50 ms), so the cores sit waiting and a
# whole-grid tile of ~800 inner chunks takes seconds on four cores (measured with a 45 ms
# delay on every file read: 10.4 s on four cores with the default pool, 2.5 s with 32 threads,
# 1.6 s with 64). The pool is sized for the waiting instead, up to a memory bound: each thread holds one decoded inner chunk.
_IO_THREADS_PER_CPU = 8
_IO_THREADS_MAX = 64
_IO_MEMORY_SHARE = 2  # the budget bounds the threads' chunks to 1 / this
_RAYON_ENV = "RAYON_NUM_THREADS"
_INSTALL_FIX = (
    "install the Zarr extra: [zarr] of the env6 wheel on DBR 19 and Serverless environment 6 "
    '("geobrix[zarr] @ <the +env6 wheel>"); the development loop installs geobrix[zarr_dbr19]'
)


class _ConfigGate:
    """A reader-writer lock over ``zarr.config``, which is process-wide state.

    Every open GeoBrix makes holds the gate. A plain open holds it *shared*: any number
    run at once, since none changes the config. A zarrs open holds it *exclusive* for the
    time ``zarr.config.set`` is in force, so no plain open can start inside it and two
    scopes cannot overlap (the later one would restore the earlier one's setting). A
    waiting exclusive request holds back new shared ones, so zarrs scopes are not starved.

    Holds nest per thread. A thread inside its own exclusive scope may take the gate shared
    or exclusive again (the open it makes). A thread that already holds it shared may take
    it shared again without waiting, even while a writer queues: it is already inside, and
    waiting for the writer would wait on itself. It cannot take it exclusive, because the
    writer would wait for the thread's own shared hold; that is refused with a
    ``ZarrError`` instead of deadlocking.
    """

    def __init__(self):
        self._cond = threading.Condition()
        self._shared: dict[int, int] = {}  # thread -> its shared holds
        self._owner: int | None = None  # the thread holding it exclusive
        self._depth = 0
        self._waiting = 0  # exclusive requests waiting

    def held(self) -> bool:
        """Whether the calling thread holds the gate, either way."""
        me = threading.get_ident()
        with self._cond:
            return me in self._shared or self._owner == me

    @contextmanager
    def shared(self):
        me = threading.get_ident()
        with self._cond:
            own = self._owner == me
            if not own:
                if me in self._shared:  # already inside: nothing to wait for
                    self._shared[me] += 1
                else:
                    while self._owner is not None or self._waiting:
                        self._cond.wait()
                    self._shared[me] = 1
        try:
            yield
        finally:
            if not own:
                with self._cond:
                    left = self._shared[me] - 1
                    if left:
                        self._shared[me] = left
                    else:
                        del self._shared[me]
                        self._cond.notify_all()

    @contextmanager
    def exclusive(self):
        me = threading.get_ident()
        with self._cond:
            if self._owner == me:
                self._depth += 1
            else:
                if me in self._shared:
                    raise ZarrError(
                        "this thread holds the zarr config gate shared (it is inside a "
                        "plain open) and asked for it exclusive, which would wait for "
                        "its own shared hold",
                        fix="open the array with the zarrs pipeline before entering a "
                        "plain open, not inside one",
                    )
                self._waiting += 1
                try:
                    while self._owner is not None or self._shared:
                        self._cond.wait()
                finally:
                    self._waiting -= 1
                self._owner, self._depth = me, 1
        try:
            yield
        finally:
            with self._cond:
                self._depth -= 1
                if not self._depth:
                    self._owner = None
                    self._cond.notify_all()


_CONFIG_GATE = _ConfigGate()


@contextmanager
def _zarrs_scope():
    import zarr

    with _CONFIG_GATE.exclusive(), zarr.config.set({_PIPELINE_KEY: _ZARRS_PIPELINE}):
        yield


def _usable_cpus() -> int:
    """Cores this process may run on (its affinity, which zarrs' pool also follows)."""
    try:
        return len(os.sched_getaffinity(0)) or 1
    except AttributeError:  # no affinity call on this platform
        return os.cpu_count() or 1


def plain_io_threads(chunk_bytes: int, budget: int, cpus: int | None = None) -> int:
    """Threads for the zarrs pool of a task that reads arrays whose inner chunk decodes to
    ``chunk_bytes`` within ``budget`` decoded bytes: ``_IO_THREADS_PER_CPU`` per core up to
    ``_IO_THREADS_MAX``, lowered so the chunks the threads hold fit in a share of the budget,
    and never below the core count (what zarrs uses on its own)."""
    cpus = max(1, cpus or _usable_cpus())
    ceiling = min(_IO_THREADS_MAX, cpus * _IO_THREADS_PER_CPU)
    by_memory = int(budget) // max(1, _IO_MEMORY_SHARE * int(chunk_bytes))
    return max(cpus, min(ceiling, by_memory))


def inner_chunk_bytes(meta) -> int:
    """Decoded bytes of one inner chunk, the unit a pool thread decodes (a sharded array
    decodes the inner chunks of a shard one by one)."""
    cells = 1
    for n in meta.chunks:
        cells *= int(n)
    return cells * meta.itemsize


_POOL_LOCK = threading.Lock()
_pool_started = False  # the zarrs thread pool exists: its size can no longer be chosen
_pool_threads: int | None = None  # what it was sized with (``None``: zarrs' own choice)


def zarrs_pool_threads() -> int | None:
    """The thread count this process sized the zarrs pool with, ``None`` if it did not."""
    return _pool_threads


@contextmanager
def _zarrs_pool(threads: int | None):
    """Around the first zarrs open of the process: ``threads`` size its thread pool.

    zarrs builds the pool when an array first opens and takes its size from
    ``RAYON_NUM_THREADS``, so the variable is set for the open and put back after (a
    value the user set is kept and wins). Once a pool exists the size is fixed, so later
    calls change nothing.
    """
    global _pool_started, _pool_threads
    with _POOL_LOCK:
        first = not _pool_started
        sized = first and threads is not None and _RAYON_ENV not in os.environ
        _pool_started = True
        if sized:
            _pool_threads = int(threads)
            os.environ[_RAYON_ENV] = str(_pool_threads)
        try:
            yield
        finally:
            if sized:
                del os.environ[_RAYON_ENV]


def _open_array(*args, **kwargs) -> zarr.Array:
    """``zarr.open_array`` with the gate held shared, like every open GeoBrix makes.

    A default open must not run inside another thread's zarrs scope, or it would get
    zarrs; holding the gate keeps the scopes and the plain opens apart, while plain opens
    still run alongside each other.
    """
    import zarr

    with _CONFIG_GATE.shared():
        return zarr.open_array(*args, **kwargs)


def _zarrs_importable() -> bool:
    try:
        import zarrs  # noqa: F401
    except ImportError:
        return False
    return True


def _pipeline_of(arr: zarr.Array) -> str:
    """``"zarrs"`` when the array decodes through zarrs, else ``"default"``."""
    pipeline = getattr(getattr(arr, "_async_array", None), "codec_pipeline", None)
    engaged = (
        type(pipeline).__name__ == "ZarrsCodecPipeline"
        and getattr(pipeline, "impl", None) is not None
    )
    return "zarrs" if engaged else "default"


# --- manifest arrays ------------------------------------------------------------


def open_manifest_array(store, array: str, *, pipeline: str = "auto"):
    """The array ``array`` of a ``ManifestStore``, for ``read_box``.

    ``pipeline`` picks how the bytes are read and decoded:

    - ``"native"``: batched byte ranges decoded on the store's thread pool
      (``_native.py``); returns an array object with ``shape``, ``dtype`` and ``read``.
      Raises ``ZarrUnsupported`` for codecs it does not decode.
    - ``"default"``: zarr-python's own codec pipeline; returns a read-only ``zarr.Array``.
    - ``"zarrs"``: the zarrs pipeline. zarrs-python cannot read a ``ManifestStore``, so
      this raises ``ZarrUnsupported`` instead of letting zarr quietly fall back.
    - ``"auto"``: ``"native"``, or ``"default"`` for an array native does not decode.
      Either way the result has ``shape``, ``dtype``, ``engine``, ``pipeline`` and
      ``read`` (the zarr fallback is wrapped), so a caller never has to tell them apart.
    """
    if pipeline not in _MANIFEST_PIPELINES:
        raise ValueError(
            f"pipeline must be one of {_MANIFEST_PIPELINES}, got {pipeline!r}"
        )
    if pipeline == "auto":
        try:
            return _open_native(store, array)
        except ZarrUnsupported:
            return _ManifestZarrArray(_open_in_store(store, array))
    if pipeline == "native":
        return _open_native(store, array)
    if pipeline == "default":
        return _open_in_store(store, array)
    if not _zarrs_importable():
        raise ZarrUnsupported(
            "the zarrs pipeline needs the zarrs package, which is not installed",
            fix=_INSTALL_FIX + ", or use pipeline='default'",
        )
    with _zarrs_scope():
        arr = _open_in_store(store, array)
    if _pipeline_of(arr) != "zarrs":
        raise ZarrUnsupported(
            f"the zarrs pipeline cannot read a {type(store).__name__}: zarrs-python "
            "supports local, object and HTTP stores only",
            fix="open the array with pipeline='default' (or 'auto')",
        )
    return arr


def _no_array(store, array: str) -> ZarrError:
    known = sorted(getattr(store, "_arrays", {}))
    return ZarrError(
        f"the store has no array {array!r}",
        fix="use one of its arrays" + (f": {', '.join(known)}" if known else ""),
    )


def _open_native(store, array: str):
    meta = getattr(store, "_arrays", {}).get(array)
    if meta is None:
        raise _no_array(store, array)
    from databricks.labs.gbx.zarr._native import make_decoder

    return _NativeManifestArray(store, meta, make_decoder(meta))


def _open_in_store(store, array: str) -> zarr.Array:
    import zarr

    try:
        return _open_array(store=store, path=array, mode="r")
    except (FileNotFoundError, KeyError, zarr.errors.NodeNotFoundError) as e:
        raise _no_array(store, array) from e


# --- plain stores ---------------------------------------------------------------


class PlainArray:
    """A read-only array behind one of the engines.

    ``shape`` and ``dtype`` describe the array (``dtype`` in native byte order);
    ``engine`` is ``"tensorstore"`` or ``"zarr"`` for a plain store and ``"manifest"``
    for a manifest array; ``pipeline`` is how the bytes are decoded: ``"zarrs"`` or
    ``"default"`` (zarr's own) for the zarr engine and a default manifest array,
    ``"native"`` for the native engine, ``None`` for tensorstore. ``read`` returns the
    box as a ``numpy`` array in native byte order.
    """

    shape: tuple[int, ...]
    dtype: np.dtype
    engine: str
    pipeline: str | None

    def read(self, slices) -> np.ndarray:
        box = _box(self.shape, slices)
        return _native_order(np.asarray(self._read(box)))

    def _read(self, box: list[tuple[int, int]]) -> np.ndarray:
        raise NotImplementedError

    def read_points(self, coords) -> np.ndarray:
        """The values at the cells ``coords`` (one integer array per axis) as a 1-D array
        in that order, in native byte order. Cells may repeat."""
        return _native_order(
            np.asarray(self._read_points(_point_coords(self.shape, coords)))
        )

    def _read_points(self, coords: list[np.ndarray]) -> np.ndarray:
        raise NotImplementedError


def _point_coords(shape: tuple[int, ...], coords) -> list[np.ndarray]:
    """``coords`` as one int64 array per axis, checked to be cells of an array of ``shape``."""
    coords = [np.asarray(c).reshape(-1) for c in coords]
    if len(coords) != len(shape):
        raise ValueError(
            f"read_points got {len(coords)} coordinate arrays for an array of "
            f"{len(shape)} axes"
        )
    if len({c.size for c in coords}) > 1:
        raise ValueError(
            "read_points takes one coordinate array per axis, of one length"
        )
    out = []
    for axis, (c, n) in enumerate(zip(coords, shape)):
        if c.size and c.dtype.kind not in "iu":
            raise ValueError(
                f"read_points takes integer cells; axis {axis} got {c.dtype}"
            )
        c = c.astype(np.int64, copy=False)
        if c.size and (c.min() < 0 or c.max() >= n):
            raise ValueError(
                f"read_points cell out of range on axis {axis} (size {n}): "
                f"{int(c.min())}..{int(c.max())}"
            )
        out.append(c)
    return out


def _native_order(values: np.ndarray) -> np.ndarray:
    """``values`` in native byte order (pyarrow rejects byte-swapped arrays)."""
    if values.dtype.isnative:
        return values
    return values.astype(values.dtype.newbyteorder("="))


class _ZarrPlainArray(PlainArray):
    engine = "zarr"

    def __init__(self, arr: zarr.Array):
        self._arr = arr
        self.shape = tuple(arr.shape)
        self.dtype = np.dtype(arr.dtype).newbyteorder("=")
        self.pipeline = _pipeline_of(arr)

    def _read(self, box):
        return self._arr[tuple(slice(a, b) for a, b in box)]

    def _read_points(self, coords):
        return self._arr.vindex[tuple(coords)]


class _ManifestZarrArray(_ZarrPlainArray):
    """A manifest array read by zarr-python (``auto`` for an array native cannot decode)."""

    engine = "manifest"


class _TensorstorePlainArray(PlainArray):
    engine = "tensorstore"
    pipeline = None

    def __init__(self, store):
        self._store = store
        self.shape = tuple(int(n) for n in store.shape)
        self.dtype = np.dtype(store.dtype.numpy_dtype)

    def _read(self, box):
        return self._store[tuple(slice(a, b) for a, b in box)].read().result()

    def _read_points(self, coords):
        return self._store.vindex[tuple(coords)].read().result()


class _NativeManifestArray(PlainArray):
    engine = "manifest"
    pipeline = "native"

    def __init__(self, store, meta, decode):
        self._store, self._meta, self._decode = store, meta, decode
        from databricks.labs.gbx.zarr._native import native_dtype

        self.shape = tuple(meta.shape)
        self.dtype = native_dtype(meta)

    def _read(self, box):
        from databricks.labs.gbx.zarr._native import read_box_native

        return read_box_native(self._store, self._meta, box, self._decode)

    def _read_points(self, coords):
        from databricks.labs.gbx.zarr._native import read_points_native

        return read_points_native(self._store, self._meta, coords, self._decode)


def open_plain_array(
    path: str,
    array: str,
    *,
    engine: str = "auto",
    pipeline: str = "auto",
    meta=None,
    budget: int | None = None,
    documents=None,
) -> PlainArray:
    """The array ``array`` of the plain Zarr store at ``path`` (a local or FUSE path).

    ``engine`` is ``"tensorstore"``, ``"zarr"`` (zarr-python) or ``"auto"``: tensorstore, and zarr-python
    where tensorstore is not installed or does not read the array's codecs (``tensorstore_reads``, from
    ``meta`` or ``documents`` when given; an open tensorstore refuses falls back too). The ``zarr_gbx`` blocks
    and table tasks pass ``"auto"``: on Serverless tensorstore read a fresh task's 16 MiB unit in less time at
    every chunk count measured (1 to 4096). The tile tasks pass ``"zarr"`` (a spike found tensorstore slower
    on their small reads). ``engine="tensorstore"`` on an array it does not read raises ``ZarrUnsupported``.

    ``pipeline`` is how the zarr engine decodes: ``"zarrs"``, ``"default"`` (zarr's own)
    or ``"auto"`` (zarrs when it is installed). Naming one makes the automatic engine
    zarr; with ``engine="tensorstore"`` it is an error. A benchmark measured zarrs slower than
    zarr's own pipeline for box reads over a Volume, so a reader that depends on it
    should measure.

    ``meta`` (the ``ArrayMeta``) and ``budget`` (decoded bytes a task may hold) let the
    first zarrs open of a process size its thread pool for reads that wait on a Volume
    (``plain_io_threads``); without them the pool keeps zarrs' own size. They size only: a
    ``meta`` may be as old as a job, so it is never taken for what the store holds.

    ``documents`` (an ``ArrayMeta``) is the other opt-in: with ``engine="tensorstore"``, the array's own
    documents as the caller has just read them, which the open then does not read again (a Volume
    request is 40-50 ms). Pass it only where those documents are milliseconds old (the coordinates a
    plan has just parsed): a rewritten chunk grid or dtype under a stale one reads wrong values with
    no error.
    """
    if engine not in _PLAIN_ENGINES:
        raise ValueError(f"engine must be one of {_PLAIN_ENGINES}, got {engine!r}")
    if pipeline not in _PLAIN_PIPELINES:
        raise ValueError(
            f"pipeline must be one of {_PLAIN_PIPELINES}, got {pipeline!r}"
        )
    if pipeline != "auto" and engine == "tensorstore":
        raise ValueError(
            f"pipeline={pipeline!r} applies to the zarr engine, not engine='tensorstore'"
        )
    root = os.path.join(path, array)
    auto = engine == "auto"
    if auto:
        known = documents if documents is not None else meta
        use_ts = (
            pipeline == "auto"
            and (known is None or tensorstore_reads(known))
            and _tensorstore_importable()
        )
        engine = "tensorstore" if use_ts else "zarr"
    if engine == "tensorstore" and auto:
        try:
            import tensorstore  # noqa: F401
        except (
            Exception
        ):  # noqa: BLE001 - installed but broken on import: read around it, as when it is absent
            engine = "zarr"
    if engine == "tensorstore":
        try:
            return _open_tensorstore(root, path, array, documents)
        except (
            ValueError
        ) as e:  # a spec tensorstore refuses (a codec or filter it lacks)
            if not auto:
                raise ZarrUnsupported(
                    f"tensorstore cannot open the array {array!r} of {path} "
                    f"({str(e).splitlines()[0][:200]})",
                    fix="read it with engine='auto' or engine='zarr'",
                ) from None
            engine = "zarr"
    threads = (
        None
        if meta is None or budget is None
        else plain_io_threads(inner_chunk_bytes(meta), budget)
    )
    return _open_zarr(root, path, array, pipeline, threads)


def _tensorstore_importable() -> bool:
    """Whether tensorstore is installed, without importing it: a planner that only decides the engine does not pay
    its import (27 MB, measured locally); the task that opens the array imports it."""
    import importlib.util

    try:
        return importlib.util.find_spec("tensorstore") is not None
    except (ImportError, ValueError):
        return False


def _missing(path: str, array: str) -> ZarrError:
    return ZarrError(
        f"the store at {path} has no array {array!r}",
        fix="check the array name and that the path is a Zarr store",
    )


def _open_tensorstore(root: str, path: str, array: str, documents=None) -> PlainArray:
    """The array at ``root`` through tensorstore.

    With ``documents`` (the ``ArrayMeta`` the caller has just parsed from this array's own documents) the format is
    known and tensorstore is handed the documents as they were read (``assume_metadata``), so the
    open asks the store for no ``zarr.json`` / ``.zarray`` again: on a Volume each is a 40-50 ms
    request, per coordinate, in every task's plan. Without ``documents`` the store is asked which format
    it is, and for its documents. A spec tensorstore does not take falls back to that path.
    """
    try:
        import tensorstore as ts
    except ImportError:
        raise ZarrUnsupported(
            "the tensorstore engine needs the tensorstore package, which is not installed",
            fix=_INSTALL_FIX + ", or use engine='zarr'",
        ) from None
    context = ts.Context({"file_io_concurrency": {"limit": _TENSORSTORE_FILE_IO}})
    kvstore = {"driver": "file", "path": root + "/"}
    known = _known_metadata(documents)
    if known is not None:
        driver, document = known
        spec = {
            "driver": driver,
            "kvstore": kvstore,
            "assume_metadata": True,
            "metadata": document,
        }
        try:
            return _TensorstorePlainArray(
                ts.open(spec, context=context, read=True, write=False).result()
            )
        except ValueError:
            pass  # a document tensorstore will not take as given: let it read the store's own
    if os.path.exists(os.path.join(root, "zarr.json")):
        driver = "zarr3"
    elif os.path.exists(os.path.join(root, ".zarray")):
        driver = "zarr"
    else:
        raise _missing(path, array)
    spec = {"driver": driver, "kvstore": kvstore}
    return _TensorstorePlainArray(
        ts.open(spec, context=context, read=True, write=False).result()
    )


# What tensorstore's zarr drivers decode (checked against tensorstore: a v2 ``filters`` list, and the v2 ``lz4``,
# ``lzma`` and ``shuffle`` and v3 ``numcodecs.*`` codecs, are refused at open with FAILED_PRECONDITION).
_TS_V2_COMPRESSORS = frozenset({"blosc", "zlib", "gzip", "bz2", "zstd"})
_TS_V3_CODECS = frozenset(
    {"bytes", "transpose", "blosc", "gzip", "zstd", "crc32c", "sharding_indexed"}
)


def _v3_codecs_read(codecs) -> bool:
    for c in codecs or ():
        if not isinstance(c, dict) or c.get("name") not in _TS_V3_CODECS:
            return False
        cfg = c.get("configuration") or {}
        if c["name"] == "sharding_indexed" and not (
            _v3_codecs_read(cfg.get("codecs"))
            and _v3_codecs_read(cfg.get("index_codecs"))
        ):
            return False
    return True


def tensorstore_reads(meta) -> bool:
    """Whether tensorstore's zarr driver decodes the array an ``ArrayMeta`` describes: a numeric or boolean
    dtype, and only the codecs it implements (``_TS_V2_COMPRESSORS`` with no v2 ``filters``, ``_TS_V3_CODECS``
    for v3). Read from the parsed documents, so choosing costs no request; a document without them is
    taken as readable and the open itself is the check."""
    try:
        if np.dtype(meta.dtype).kind not in "biufc":
            return False
    except TypeError:
        return False
    doc = getattr(meta, "doc", None)
    if not isinstance(doc, dict):
        return True
    if meta.zarr_format == 3:
        return _v3_codecs_read(doc.get("codecs"))
    zarray = doc.get(".zarray")
    if not isinstance(zarray, dict):
        return True
    if zarray.get("filters"):
        return False
    comp = zarray.get("compressor")
    return comp is None or (
        isinstance(comp, dict) and comp.get("id") in _TS_V2_COMPRESSORS
    )


def _known_metadata(meta) -> tuple[str, dict] | None:
    """``(driver, metadata document)`` of an ``ArrayMeta`` parsed from the array's own documents, or
    ``None`` when there is none to hand over."""
    doc = getattr(meta, "doc", None)
    if not isinstance(doc, dict):
        return None
    if meta.zarr_format == 3:
        return "zarr3", dict(doc)
    zarray = doc.get(".zarray")
    return ("zarr", dict(zarray)) if isinstance(zarray, dict) else None


def _open_zarr(
    root: str, path: str, array: str, pipeline: str, threads: int | None = None
) -> PlainArray:
    if pipeline == "zarrs" and not _zarrs_importable():
        raise ZarrUnsupported(
            "the zarrs pipeline needs the zarrs package, which is not installed",
            fix=_INSTALL_FIX + ", or use pipeline='default'",
        )
    use_zarrs = pipeline == "zarrs" or (pipeline == "auto" and _zarrs_importable())
    import zarr

    try:
        if use_zarrs:
            with _zarrs_scope(), _zarrs_pool(threads):
                arr = _open_array(root, mode="r")
            if not np.dtype(arr.dtype).isnative:
                # zarrs-python refuses to read a non-native byte order
                if pipeline == "zarrs":
                    raise ZarrUnsupported(
                        f"the zarrs pipeline cannot read the big-endian array {array!r}",
                        fix="open it with pipeline='default' (or 'auto')",
                    )
                arr = _open_array(root, mode="r")
        else:
            arr = _open_array(root, mode="r")
    except (FileNotFoundError, KeyError, zarr.errors.NodeNotFoundError) as e:
        raise _missing(path, array) from e
    return _ZarrPlainArray(arr)


# --- reading a box --------------------------------------------------------------


def _box(shape: tuple[int, ...], slices) -> list[tuple[int, int]]:
    """``(start, stop)`` per axis of ``slices`` clamped to ``shape`` as numpy would.

    Fewer slices than axes leave the later axes whole.
    """
    slices = tuple(slices)
    if len(slices) > len(shape):
        raise ValueError(
            f"read_box got {len(slices)} slices for an array of {len(shape)} axes"
        )
    box = []
    for axis, n in enumerate(shape):
        s = slices[axis] if axis < len(slices) else slice(None)
        if not isinstance(s, slice):
            raise ValueError(f"read_box takes slices; axis {axis} got {s!r}")
        start, stop, step = s.indices(n)
        if step != 1:
            raise ValueError(f"read_box takes a step of 1; axis {axis} got {step}")
        box.append((start, max(start, stop)))
    return box


def _is_zarr_array(arr) -> bool:
    """Whether ``arr`` is a ``zarr.Array``. An object cannot be one before zarr-python is imported."""
    module = sys.modules.get("zarr")
    return module is not None and isinstance(arr, module.Array)


def read_box(arr, slices) -> np.ndarray:
    """The box ``slices`` of ``arr`` (an array from either opener) as a ``numpy`` array.

    ``slices`` holds one ``slice`` per leading axis, with a step of 1; a missing trailing
    axis is read whole and bounds are clamped as numpy does.
    """
    if isinstance(arr, PlainArray):
        return arr.read(slices)
    if _is_zarr_array(arr):
        box = _box(tuple(arr.shape), slices)
        return _native_order(np.asarray(arr[tuple(slice(a, b) for a, b in box)]))
    raise TypeError(
        f"read_box reads arrays from open_manifest_array or open_plain_array, not "
        f"{type(arr).__name__}"
    )


def read_points(arr, coords) -> np.ndarray:
    """The values at the cells ``coords`` of ``arr`` (from either opener) as a 1-D array.

    ``coords`` holds one integer array per axis, all of one length; the result has one value
    per cell, in that order, and cells may repeat. A plain store is read with a vectorized
    index (tensorstore or zarr-python ``vindex``) and a manifest array through its native
    engine, so only the chunks that hold a requested cell are read and decoded.
    """
    if isinstance(arr, PlainArray):
        return arr.read_points(coords)
    if _is_zarr_array(arr):
        cells = _point_coords(tuple(arr.shape), coords)
        return _native_order(np.asarray(arr.vindex[tuple(cells)]))
    raise TypeError(
        f"read_points reads arrays from open_manifest_array or open_plain_array, not "
        f"{type(arr).__name__}"
    )
